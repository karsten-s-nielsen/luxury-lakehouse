"""A catalog read of the services (`CatalogReads.read`) retries once when its version object is gone, then raises
`StaleCatalogError` (T3 spec D4; plan round 3 Tasks 6 and 12). Pruning deletes superseded versions after the grace,
so a page that read `CURRENT` just before a publish and its pruning can find its version object deleted; it reads
the new `CURRENT` instead, never an unmapped error. A fresh attach of a deleted version raises `FileNotFoundError`
locally and on HF. On HF, a session whose version object is deleted mid-session raises `duckdb.HTTPException` (HTTP
404 on the version URL) at its next metadata read (Task 12, 2026-10-31; the round-9 spike had seen such a session
complete).

The seam keeps one reader for a process (telemetry spec O15): the reads of one version attach one time, a failed
attachment is not kept, a read leaves nothing behind, and a close removes the private folder."""

from __future__ import annotations

import ast
import tempfile
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Final

import duckdb
import pytest
from lakekit import LakeKit, StubLease, lake_roots
from sourcekit import V2_ROOT

from lakehouse.catalog.publish import version_key
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import load_defaults
from lakehouse.errors import StaleCatalogError
from lakehouse.services.catalog import CatalogReads
from lakehouse.storage.base import ObjectInfo, Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.keys import Root
from lakehouse.storage.local import LocalStorage


class _Gone(LocalStorage):
    """The version object is gone for the first `misses` attaches (a pruning raced the read)."""

    def __init__(self, storage: LocalStorage, seq: int, misses: int) -> None:
        super().__init__(storage.roots)
        self.key = version_key(seq)
        self.misses = misses

    def stat(self, root: Root, key: str) -> ObjectInfo:
        if key == self.key and self.misses > 0:
            self.misses -= 1
            raise FileNotFoundError(f"{root}:{key}")
        return super().stat(root, key)


def _two_versions(kit: LakeKit) -> None:
    for count in (1, 2):
        cat = kit.catalog(f"run-{count}")
        cat.conn.execute("CREATE TABLE IF NOT EXISTS lake.main.t (x INTEGER)")
        cat.conn.execute("INSERT INTO lake.main.t VALUES (?)", [count])
        cat.commit("run_end")
        cat.close()


def _rows(conn: duckdb.DuckDBPyConnection) -> int:
    row = conn.execute("SELECT count(*) FROM lake.main.t").fetchone()
    assert row is not None
    return int(row[0])


def _read[T](storage: Storage, read: Callable[[duckdb.DuckDBPyConnection], T], *, empty: T) -> T:
    """One read through a reader of its own, which is closed after the read."""
    with CatalogReads(storage) as catalog:
        return catalog.read(read, empty=empty)


def test_missing_version_retries_on_new_current(kit: LakeKit) -> None:
    _two_versions(kit)
    storage = _Gone(kit.storage, seq=2, misses=1)
    assert _read(storage, _rows, empty=0) == 2


def test_missing_version_twice_raises_stale(kit: LakeKit) -> None:
    _two_versions(kit)
    storage = _Gone(kit.storage, seq=2, misses=2)
    with pytest.raises(StaleCatalogError, match="reload"):
        _read(storage, _rows, empty=0)


def test_cannot_open_file_still_maps_to_stale(kit: LakeKit) -> None:
    _two_versions(kit)

    def moved(conn: duckdb.DuckDBPyConnection) -> int:
        raise duckdb.IOException('IO Error: Cannot open file "data/bronze/x.parquet": No such file or directory')

    with pytest.raises(StaleCatalogError):
        _read(kit.storage, moved, empty=0)


def test_no_current_reads_empty(tmp_path: Path, kit: LakeKit) -> None:
    assert _read(kit.storage, _rows, empty=-1) == -1


_GONE_MID_SESSION = (
    "HTTP Error: Failed to query most recent snapshot for DuckLake: HTTP GET error on "
    "'https://huggingface.co/buckets/ns/lake-test/resolve/catalog/v/{seq}.ducklake' (HTTP 404 Not Found)"
)  # the exact error of the Task 12 HF run, 2026-10-31: the session's version object was deleted mid-session


def test_version_deleted_mid_session_retries_on_new_current(kit: LakeKit) -> None:
    """On HF the next metadata read of a session whose version object was deleted raises HTTP 404 (Task 12): the
    read retries once on the new `CURRENT`."""
    _two_versions(kit)
    calls: list[int] = []

    def gone_once(conn: duckdb.DuckDBPyConnection) -> int:
        calls.append(1)
        if len(calls) == 1:
            raise duckdb.HTTPException(_GONE_MID_SESSION.format(seq=1))
        return _rows(conn)

    assert _read(kit.storage, gone_once, empty=0) == 2
    assert calls == [1, 1]


def test_version_deleted_mid_session_twice_raises_stale(kit: LakeKit) -> None:
    _two_versions(kit)

    def always_gone(conn: duckdb.DuckDBPyConnection) -> int:
        raise duckdb.HTTPException(_GONE_MID_SESSION.format(seq=2))

    with pytest.raises(StaleCatalogError, match="reload"):
        _read(kit.storage, always_gone, empty=0)


@pytest.mark.parametrize(
    "message",
    [
        _GONE_MID_SESSION.replace("HTTP 404 Not Found", "HTTP 401 Unauthorized").format(seq=2),  # not a missing object
        _GONE_MID_SESSION.replace("HTTP 404 Not Found", "HTTP 503 Service Unavailable").format(seq=2),
        _GONE_MID_SESSION.replace("catalog/v/{seq}.ducklake", "data/bronze/t/{seq}.parquet").format(seq=2),
    ],
    ids=["unauthorized", "unavailable", "not-a-version"],
)
def test_other_http_errors_propagate_unchanged(kit: LakeKit, message: str) -> None:
    _two_versions(kit)
    calls: list[int] = []

    def failing(conn: duckdb.DuckDBPyConnection) -> int:
        calls.append(1)
        raise duckdb.HTTPException(message)

    with pytest.raises(duckdb.HTTPException) as raised:
        _read(kit.storage, failing, empty=0)
    assert not isinstance(raised.value, StaleCatalogError) and str(raised.value) == message
    assert calls == [1]


def test_missing_file_inside_the_read_is_not_retried(kit: LakeKit) -> None:
    """Only a miss while opening the session is a pruned version; a page's own missing file keeps its error."""
    _two_versions(kit)
    calls: list[int] = []

    def missing(conn: duckdb.DuckDBPyConnection) -> int:
        calls.append(1)
        raise FileNotFoundError("a page asset")

    with pytest.raises(FileNotFoundError, match="a page asset"):
        _read(kit.storage, missing, empty=0)
    assert calls == [1]


# --- one kept reader (telemetry spec O15) -----------------------------------------------------------------------------


def test_ten_reads_of_one_version_attach_one_time(kit: LakeKit, reads: CatalogReads) -> None:
    """Rule 1 and the ingestion design §10.4: an attach for each read breaks the budget of a page. Before, each read
    built a reader, attached and closed it."""
    _two_versions(kit)
    assert [reads.read(_rows, empty=0) for _ in range(10)] == [2] * 10
    assert reads.attach_count == 1


def test_a_new_version_attaches_one_more_time(kit: LakeKit, reads: CatalogReads) -> None:
    _two_versions(kit)
    assert reads.read(_rows, empty=0) == 2
    cat = kit.catalog("run-3")
    cat.conn.execute("INSERT INTO lake.main.t VALUES (3)")
    cat.commit("run_end")
    cat.close()
    assert [reads.read(_rows, empty=0) for _ in range(3)] == [3, 3, 3]  # each read reads `CURRENT` first (rule 2)
    assert reads.attach_count == 2


def test_the_read_after_a_duckdb_error_attaches_again_and_gives_its_rows(kit: LakeKit, reads: CatalogReads) -> None:
    """Rule 3: a failed attachment is not kept."""
    _two_versions(kit)
    assert reads.read(_rows, empty=0) == 2

    def broken(conn: duckdb.DuckDBPyConnection) -> int:
        conn.execute("SELECT * FROM lake.main.no_such_table")
        return 0

    with pytest.raises(duckdb.Error):
        reads.read(broken, empty=0)
    assert reads.read(_rows, empty=0) == 2
    assert reads.attach_count == 2


def test_eight_threads_read_through_one_reader(kit: LakeKit, reads: CatalogReads) -> None:
    """Rule 5: the reader is safe for threads. Eight reads start at the same time on a reader with no attachment:
    one of them attaches, the others wait and use that attachment, and each gets its rows."""
    _two_versions(kit)
    start = threading.Barrier(8)

    def one(_: int) -> int:
        start.wait(timeout=60)
        return reads.read(_rows, empty=0)

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(one, range(8)))
    assert results == [2] * 8
    assert reads.attach_count == 1


def test_two_sessions_each_have_their_own_temporary_table(kit: LakeKit, reads: CatalogReads) -> None:
    """Rule 4: a read leaves nothing behind. The Workflows service makes the temporary table `workflow_runs` in its
    session. Two sessions that are open at the same time each have their own table of that name, and a later
    session finds none."""
    _two_versions(kit)
    both_made = threading.Barrier(2)

    def session(value: int) -> list[tuple[int]]:
        def read(conn: duckdb.DuckDBPyConnection) -> list[tuple[int]]:
            conn.execute("CREATE TEMPORARY TABLE workflow_runs AS SELECT ?::INTEGER AS x", [value])
            both_made.wait(timeout=60)  # the other session is open and has made its table
            return conn.execute("SELECT x FROM workflow_runs").fetchall()

        return reads.read(read, empty=[])

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(session, (1, 2))
    assert (first, second) == ([(1,)], [(2,)])

    def left_behind(conn: duckdb.DuckDBPyConnection) -> int:
        row = conn.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'workflow_runs'").fetchone()
        assert row is not None
        return int(row[0])

    assert reads.read(left_behind, empty=-1) == 0
    assert reads.attach_count == 1


_KEY_ENV = {ENCRYPTION_KEY_ENV: "7" * 64}


def test_a_close_removes_the_private_folder(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Rule 6: each builder of a reader closes it, and after a close the private folder of the attachment is gone.
    An encrypted lake has such a folder: the read spills into it."""
    base = tmp_path / "encrypted"
    for name in ("lake", "lake-restricted"):
        (base / name).mkdir(parents=True)
    storage = LocalStorage(lake_roots(base))
    cat = WorkingCatalog.open(storage, load_defaults("laptop"), StubLease(), work_dir=base / "w", env=_KEY_ENV)
    cat.conn.execute("CREATE TABLE lake.main.t AS SELECT range AS x FROM range(3)")
    cat.commit("run_end")
    cat.close()
    made: list[Path] = []
    mkdtemp = tempfile.mkdtemp

    def recording(*, prefix: str) -> str:  # the reader names a prefix, and nothing else
        folder = mkdtemp(prefix=prefix)
        made.append(Path(folder))
        return folder

    monkeypatch.setattr(tempfile, "mkdtemp", recording)
    catalog = CatalogReads(storage, env=_KEY_ENV)
    try:
        assert catalog.read(_rows, empty=0) == 3
        folders = [folder for folder in made if folder.name.startswith("lakehouse-reader-")]
        assert len(folders) == 1 and folders[0].is_dir()
        assert catalog.read(_rows, empty=0) == 3
        assert len([folder for folder in made if folder.name.startswith("lakehouse-reader-")]) == 1
    finally:
        catalog.close()
    assert not folders[0].exists()
    catalog.close()  # a second close is no error


# --- one source of the environment: each composition names the environment of its reader -----------------------------

_READERS: Final = frozenset({"CatalogReads", "CatalogReader"})


def _readers_without_env(source: str) -> list[int]:
    """The line of each construction of a catalog reader that does not name its `env` by keyword (a `**` mapping
    hides it). Such a reader takes the encryption key from the process environment, not from the environment of the
    composition that builds it."""
    found: list[int] = []
    for node in ast.walk(ast.parse(source)):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None
        if name in _READERS and not any(keyword.arg == "env" for keyword in node.keywords):
            found.append(node.lineno)
    return found


def test_each_composition_names_the_environment_of_its_catalog_reader() -> None:
    """One composition has one source of the environment (reviewers A and B, CALT-AM1-IMPL-A-C4 and SKTI-AM1I-C02,
    for the web entry point; the author's finding of plan Task 40, for the other compositions): each construction of
    a catalog reader in the package and in the scripts names its `env`."""
    found = [
        f"{path.relative_to(V2_ROOT).as_posix()}: line {line}"
        for root in (V2_ROOT / "src" / "lakehouse", V2_ROOT / "scripts")
        for path in sorted(root.rglob("*.py"))
        for line in _readers_without_env(path.read_text(encoding="utf-8"))
    ]
    assert found == []


def test_the_scan_sees_a_reader_without_its_environment() -> None:
    without = (
        "def build(storage, env, options):\n"
        "    first = CatalogReads(storage)\n"
        "    second = catalog.CatalogReads(storage)\n"
        "    third = CatalogReader(open_storage(roots, env))\n"
        "    fourth = CatalogReader(storage, **options)\n"
        "    return first, second, third, fourth\n"
    )
    assert _readers_without_env(without) == [2, 3, 4, 5]
    named = (
        "class CatalogReads:\n"
        '    """CatalogReads(storage) in a docstring is no construction."""\n'
        "\n"
        "\n"
        "def build(storage, env):\n"
        "    return CatalogReads(storage, env=env), reader.CatalogReader(storage, env={})\n"
    )
    assert _readers_without_env(named) == []
