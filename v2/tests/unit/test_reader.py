"""Catalog readers (spec §10.4): one attachment per version, re-rooted reads, DuckDB extension folder. A reader
that a process keeps (telemetry spec O15): a failed attachment is not kept, the reader does not go back to an older
version, and a kept session has the caps of a reader."""

from __future__ import annotations

import hashlib
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb
import pytest

from lakehouse.catalog.duck import EXTENSION_DIR_ENV, connect_duckdb
from lakehouse.catalog.publish import (
    CURRENT_KEY,
    VERSION_PREFIX,
    CurrentPointer,
    publish_current,
    read_current,
    roots_record,
)
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import ResourceCaps, load_defaults
from lakehouse.errors import ConfigError, IntegrityError, RootMismatchError
from lakehouse.storage.keys import Root, RootMap, StorageRootInfo
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake


class _Held:
    generation = 1
    run_id = "run-1"

    def assert_held(self) -> None:
        return None


def _roots(base: Path) -> RootMap:
    return RootMap(
        lake=StorageRootInfo(local_path=base / "lake", hf_bucket=None, s3_bucket_path=None),
        restricted=StorageRootInfo(local_path=base / "lake-restricted", hf_bucket=None, s3_bucket_path=None),
    )


def _lake(base: Path) -> LocalStorage:
    init_lake(ResolvedRoots(roots=_roots(base), source="cli"), bootstrap_file=base / "boot.json")
    return LocalStorage(_roots(base))


def _commit(storage: LocalStorage, sql: str, work: Path) -> None:
    cat = WorkingCatalog.open(storage, load_defaults("laptop"), _Held(), work_dir=work)
    cat.conn.execute(sql)
    cat.commit("run_end")
    cat.close()


def test_reader_reuses_attachment(tmp_path: Path) -> None:
    storage = _lake(tmp_path)
    _commit(storage, "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(100)", tmp_path / "w")
    reader = CatalogReader(storage)
    with reader.session() as first:
        assert first.execute("SELECT count(*) FROM lake.t").fetchone() == (100,)
    with reader.session() as second:
        assert second.execute("SELECT sum(i) FROM lake.t").fetchone() == (sum(range(100)),)
    assert reader.attach_count == 1
    reader.close()


def test_reader_reattaches_on_new_current(tmp_path: Path) -> None:
    storage = _lake(tmp_path)
    _commit(storage, "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(100)", tmp_path / "w1")
    reader = CatalogReader(storage)
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (100,)
        _commit(storage, "INSERT INTO lake.t SELECT range FROM range(100, 150)", tmp_path / "w2")
        # a session keeps its version to the end, so one page never mixes two versions
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (100,)
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (150,)
    assert reader.attach_count == 2
    reader.close()


def test_reader_checks_version_size(tmp_path: Path) -> None:
    storage = _lake(tmp_path)
    _commit(storage, "CREATE TABLE lake.main.t AS SELECT 1 AS i", tmp_path / "w")
    current = read_current(storage)
    wrong = CurrentPointer.build(
        seq=current.seq,
        version_key=current.version_key,
        size=current.size + 1,
        sha256=current.sha256,
        parent_seq=current.parent_seq,
        lease_generation=current.lease_generation,
        storage_roots=current.storage_roots,
    )
    publish_current(storage, wrong, expected=current)
    with pytest.raises(IntegrityError, match="size"), CatalogReader(storage).session():
        pass


def test_reader_rerooted_native_files(tmp_path: Path) -> None:
    old = tmp_path / "old"
    storage = _lake(old)
    _commit(storage, "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(5000)", tmp_path / "w")
    new = tmp_path / "new"
    new.mkdir()
    for name in ("lake", "lake-restricted"):
        shutil.move(old / name, new / name)
    moved = LocalStorage(_roots(new))
    current = read_current(moved)
    # the pointer change that `relocate` makes (Task 11); the native files themselves are not touched
    repointed = CurrentPointer.build(
        seq=current.seq,
        version_key=current.version_key,
        size=current.size,
        sha256=current.sha256,
        parent_seq=current.parent_seq,
        lease_generation=current.lease_generation,
        storage_roots=roots_record(moved.roots),
    )
    publish_current(moved, repointed, expected=current)
    assert not (old / "lake").exists()
    with CatalogReader(moved).session() as conn:
        # sum, not count(*): a count can come from catalog statistics without opening any file (spec §25.5)
        assert conn.execute("SELECT sum(i) FROM lake.t").fetchone() == (sum(range(5000)),)


class _RemoteCatalogStorage(LocalStorage):
    """A local lake whose catalog versions are named by an hf:// URI, as on an HF lake. The URI is unreachable, so a
    session works only through the reader's local copy of the version. `tamper` flips one byte of every version read."""

    tamper = False

    def read_uri(self, root: Root, key: str) -> str:
        if key.startswith(VERSION_PREFIX):
            return f"hf://buckets/org/lake/{key}"
        return super().read_uri(root, key)

    def get(self, root: Root, key: str) -> bytes:
        data = super().get(root, key)
        if self.tamper and key.startswith(VERSION_PREFIX):
            return data[:-1] + bytes([data[-1] ^ 1])
        return data


def _remote(base: Path) -> _RemoteCatalogStorage:
    _commit(_lake(base), "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(5000)", base / "w")
    return _RemoteCatalogStorage(_roots(base))


def test_reader_attaches_a_local_copy_of_a_remote_version(tmp_path: Path) -> None:
    """DuckDB 2.0.0 deadlocks a DuckLake scan of many data files when the catalog itself is read over hf:// (measured
    2026-11-24, ADR-001 amendment): the reader reads a remote version through a local, checked copy."""
    reader = CatalogReader(_remote(tmp_path))
    with reader.session() as conn:
        # sum, not count(*): a count can come from catalog statistics without opening any file (spec §25.5)
        assert conn.execute("SELECT sum(i) FROM lake.t").fetchone() == (sum(range(5000)),)
        attached = conn.execute("SELECT path FROM duckdb_databases() WHERE database_name = 'lake'").fetchone()
    assert attached is not None and not str(attached[0]).startswith("hf://")
    reader.close()


def test_reader_refuses_a_remote_version_that_fails_its_checksum(tmp_path: Path) -> None:
    storage = _remote(tmp_path)
    storage.tamper = True
    with pytest.raises(IntegrityError, match="sha256"), CatalogReader(storage).session():
        pass


def test_reader_removes_the_local_copy_when_the_attachment_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spool = tmp_path / "spool"
    spool.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(spool))
    reader = CatalogReader(_remote(tmp_path / "lake-base"))
    with reader.session() as conn:
        conn.execute("SELECT count(*) FROM lake.t").fetchone()
        assert any(spool.rglob("*.ducklake")), "the session reads a local copy of the version"
    reader.close()
    assert not any(spool.iterdir()), "closing the reader removes the copy"


def test_extension_directory_from_env(tmp_path: Path) -> None:
    folder = tmp_path / "duckdb-extensions"
    conn = connect_duckdb(env={EXTENSION_DIR_ENV: str(folder)}, caps=ResourceCaps(), extensions=())
    setting = conn.execute("SELECT current_setting('extension_directory')").fetchone()
    assert setting is not None
    assert Path(setting[0]) == folder
    assert conn.execute("SELECT current_setting('threads')").fetchone() == (4,)
    conn.close()
    default = connect_duckdb(env={}, caps=None, extensions=())
    assert default.execute("SELECT current_setting('extension_directory')").fetchone() != (str(folder),)
    default.close()


# --- a reader that a process keeps (telemetry spec O15, rules 3, 5 and 8) ---------------------------------------------


def _hundred(base: Path) -> LocalStorage:
    storage = _lake(base)
    _commit(storage, "CREATE TABLE lake.main.t AS SELECT range AS i FROM range(100)", base / "w1")
    return storage


def test_a_session_that_raises_a_duckdb_error_releases_its_attachment(tmp_path: Path) -> None:
    """Rule 3. A damaged attachment (a fatal error made the instance invalid; a file of the version is gone) must
    not fail every read until the next publish. The reader cannot tell which DuckDB error damaged an attachment, so
    each one releases it, and the next session attaches again."""
    reader = CatalogReader(_hundred(tmp_path))
    with pytest.raises(duckdb.Error), reader.session() as conn:
        conn.execute("SELECT * FROM lake.main.no_such_table")
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (100,)
    assert reader.attach_count == 2
    reader.close()


def test_an_error_that_is_not_of_duckdb_keeps_the_attachment(tmp_path: Path) -> None:
    reader = CatalogReader(_hundred(tmp_path))
    with pytest.raises(ValueError, match="of the page"), reader.session():
        raise ValueError("an error of the page")
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (100,)
    assert reader.attach_count == 1
    reader.close()


def test_a_release_does_not_close_an_attachment_that_another_session_uses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two sessions use one attachment, and one of them raises a DuckDB error. The attachment is released for new
    sessions. The other session reads on, and the attachment closes when that session ends: its private folder (the
    local copy of a remote version) is the sign."""
    spool = tmp_path / "spool"
    spool.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(spool))
    reader = CatalogReader(_remote(tmp_path / "lake-base"))
    with reader.session() as kept:
        with pytest.raises(duckdb.Error), reader.session() as failing:
            failing.execute("SELECT * FROM lake.main.no_such_table")
        # sum, not count(*): a count can come from catalog statistics without opening any file (spec §25.5)
        assert kept.execute("SELECT sum(i) FROM lake.t").fetchone() == (sum(range(5000)),)
        assert len(list(spool.iterdir())) == 1, "the session still has its attachment"
    assert not any(spool.iterdir()), "a released attachment closes when its last session ends"
    with reader.session() as conn:
        assert conn.execute("SELECT sum(i) FROM lake.t").fetchone() == (sum(range(5000)),)
    assert reader.attach_count == 2
    reader.close()
    assert not any(spool.iterdir())


class _QueuedCurrent(LocalStorage):
    """A storage whose next reads of `CURRENT` give the payloads of `queued`, in their order: a session that read
    `CURRENT` just before a publish, and a pointer that changed between two reads."""

    def __init__(self, roots: RootMap) -> None:
        super().__init__(roots)
        self.queued: list[bytes] = []

    def get_versioned(self, root: Root, key: str) -> tuple[bytes, str]:
        if key == CURRENT_KEY and self.queued:
            data = self.queued.pop(0)
            return data, hashlib.sha256(data).hexdigest()
        return super().get_versioned(root, key)


def _two_versions(base: Path) -> tuple[_QueuedCurrent, bytes]:
    """A lake at its second version (150 rows), and the `CURRENT` of its first version (100 rows)."""
    storage = _hundred(base)
    older = storage.get("lake", CURRENT_KEY)
    _commit(storage, "INSERT INTO lake.t SELECT range FROM range(100, 150)", base / "w2")
    return _QueuedCurrent(_roots(base)), older


def test_a_session_with_an_older_pointer_uses_the_newer_attachment(tmp_path: Path) -> None:
    """Rule 5: the reader does not go back to an older version. A session can read `CURRENT` just before a publish
    and reach the reader after another session attached the new version. It reads `CURRENT` again inside the reader
    and uses what it then names. Before, it attached the older version again and took the newer one away."""
    storage, older = _two_versions(tmp_path)
    reader = CatalogReader(storage)
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (150,)
    storage.queued = [older]
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (150,)
    assert storage.queued == []  # the session read the older pointer
    assert reader.attach_count == 1
    reader.close()


def test_the_checks_run_on_the_pointer_that_the_session_uses(tmp_path: Path) -> None:
    """Rule 5: the checks of the roots and of the encryption run on the pointer that the session uses. So a pointer
    that the reader read again is checked before its attach."""
    storage, older = _two_versions(tmp_path)
    current = read_current(storage)

    def newer(**changed: object) -> bytes:
        fields = {
            "seq": current.seq + 1,
            "version_key": current.version_key,
            "size": current.size,
            "sha256": current.sha256,
            "parent_seq": current.seq,
            "lease_generation": current.lease_generation,
            "storage_roots": current.storage_roots,
            **changed,
        }
        return CurrentPointer.build(**fields).to_bytes()  # type: ignore[arg-type]

    reader = CatalogReader(storage, env={})
    with reader.session() as conn:
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (150,)
    # The first read gives the older pointer, so the reader reads `CURRENT` again. What it then reads is checked.
    storage.queued = [older, newer(storage_roots=roots_record(_roots(tmp_path / "elsewhere")))]
    with pytest.raises(RootMismatchError), reader.session():
        pass
    storage.queued = [older, newer(encrypted=True)]
    with pytest.raises(ConfigError, match="this lake is encrypted"), reader.session():
        pass
    assert storage.queued == []
    assert reader.attach_count == 1
    with reader.session() as conn:  # the reader still has its attachment of the current version
        assert conn.execute("SELECT count(*) FROM lake.t").fetchone() == (150,)
    assert reader.attach_count == 1
    reader.close()


_CAPS_SQL = "SELECT current_setting('threads'), current_setting('memory_limit')"


def test_a_kept_session_has_the_caps_of_a_reader(tmp_path: Path) -> None:
    """Rule 8: the kept instance has the caps of a reader of today, 4 threads and 3 GB. DuckDB gives the memory
    limit back in its own words, so the test compares with an instance that has the same caps."""
    assert (ResourceCaps().threads, ResourceCaps().memory_limit) == (4, "3GB")
    storage = _hundred(tmp_path)

    def settings_of(caps: ResourceCaps | None) -> tuple[object, ...] | None:
        reader = CatalogReader(storage, caps=caps)
        try:
            with reader.session() as conn:
                return conn.execute(_CAPS_SQL).fetchone()
        finally:
            reader.close()

    plain = connect_duckdb(env={}, caps=ResourceCaps(), extensions=())
    try:
        expected = plain.execute(_CAPS_SQL).fetchone()
    finally:
        plain.close()
    assert expected is not None and expected[0] == 4
    assert settings_of(None) == expected
    smaller = settings_of(ResourceCaps(threads=1, memory_limit="1GB"))
    assert smaller is not None and smaller[0] == 1 and smaller != expected  # the session follows the caps


# The web process in small: two requests as greenlets on one thread, `time.sleep` made cooperative as Taipy makes it
# (`taipy/gui/server.py`, `_apply_patch`), and a storage call of the attach that sleeps, as a retry of a call does.
_TWO_GREENLETS = """
import sys
import time
from pathlib import Path

from gevent import joinall, monkey, spawn

monkey.patch_time()

from lakehouse.catalog.publish import VERSION_PREFIX
from lakehouse.catalog.reader import CatalogReader
from lakehouse.storage.keys import RootMap, StorageRootInfo
from lakehouse.storage.local import LocalStorage


class Slow(LocalStorage):
    def stat(self, root, key):
        if key.startswith(VERSION_PREFIX):
            time.sleep(0.3)
        return super().stat(root, key)


base = Path(sys.argv[1])
roots = RootMap(
    lake=StorageRootInfo(local_path=base / "lake", hf_bucket=None, s3_bucket_path=None),
    restricted=StorageRootInfo(local_path=base / "lake-restricted", hf_bucket=None, s3_bucket_path=None),
)
reader = CatalogReader(Slow(roots))


def read():
    with reader.session() as conn:
        return conn.execute("SELECT count(*) FROM lake.t").fetchone()[0]


first = spawn(read)
second = spawn(read)
joinall([first, second], raise_error=True)
print("rows", first.value, second.value, "attaches", reader.attach_count)
reader.close()
"""


def test_a_second_request_does_not_stop_the_server_while_the_first_attaches(tmp_path: Path) -> None:
    """Rule 5, corrected. The requests of the web process are greenlets on one thread, and Taipy makes `time.sleep`
    cooperative. So a read that sleeps inside the attach lets a second request start, and that request meets the
    lock of the reader. A blocking wait for the lock stops the one thread: the first greenlet never wakes, and the
    process hangs (probe of 2026-11-28: a blocking acquire did not get the lock in 1 s, and the holder woke only
    after it). The reader waits with a try and a sleep. A child process runs the two greenlets, because the
    failure is a hang."""
    _hundred(tmp_path)
    try:
        done = subprocess.run(  # noqa: S603 - the interpreter of this test run, and a script that this file holds
            [sys.executable, "-c", _TWO_GREENLETS, str(tmp_path)],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except subprocess.TimeoutExpired:
        pytest.fail("the two greenlets did not end in 60 s: the wait for the lock of the reader stopped the thread")
    assert done.returncode == 0, done.stderr[-2000:]
    assert done.stdout.split() == ["rows", "100", "100", "attaches", "1"]
