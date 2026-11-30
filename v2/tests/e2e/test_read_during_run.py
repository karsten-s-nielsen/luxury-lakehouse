"""Read during a run (spec §23.6 "Read during a run", "Reader across catalog commits").

Process A holds the lease and the working copy and makes 5 catalog commits. This test process (B) reads through
`CatalogReader` between and during them. Every query must return the rows of one consistent version, or raise.

A reader that a process keeps (telemetry spec O15 rule 7) holds its version open between two reads. A run that
publishes and prunes in that time is not blocked, and the next read gives the new version.
"""

from __future__ import annotations

import multiprocessing
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING

import duckdb
from lakekit import LakeKit
from runkit import FakeAdapter, FakeParser, active, entry, save_settings

from lakehouse.catalog.publish import listed_sequences, read_current
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import load_defaults
from lakehouse.errors import IntegrityError
from lakehouse.runs.run import RunResult, run_ingestion
from lakehouse.storage.keys import RootMap, StorageRootInfo
from lakehouse.storage.lease import Lease
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake

if TYPE_CHECKING:
    from multiprocessing.synchronize import Event

COMMITS = 5
ROWS_PER_COMMIT = 200


def _roots(base: Path) -> RootMap:
    return RootMap(
        lake=StorageRootInfo(local_path=base / "lake", hf_bucket=None, s3_bucket_path=None),
        restricted=StorageRootInfo(local_path=base / "lake-restricted", hf_bucket=None, s3_bucket_path=None),
    )


def _expected(commits: int) -> tuple[int, int]:
    rows = commits * ROWS_PER_COMMIT
    return rows, sum(range(rows))


def _writer(base: str, ready: Event, done: Event) -> None:
    storage = LocalStorage(_roots(Path(base)))
    lease = Lease.acquire(storage, holder_id="process-a", run_id="run-a")
    if lease is None:
        raise RuntimeError("the writer did not get the lease")
    cat = WorkingCatalog.open(storage, load_defaults("laptop"), lease, work_dir=Path(base) / "work")
    cat.conn.execute("CREATE TABLE lake.main.t (i BIGINT)")
    cat.commit("in_run")
    ready.set()
    for commit in range(COMMITS):
        start = commit * ROWS_PER_COMMIT
        cat.conn.execute("INSERT INTO lake.t SELECT range FROM range(?, ?)", [start, start + ROWS_PER_COMMIT])
        cat.commit("in_run" if commit < COMMITS - 1 else "run_end")
    cat.close()
    lease.release()
    done.set()


def test_reader_sees_only_consistent_versions(tmp_path: Path) -> None:
    init_lake(ResolvedRoots(roots=_roots(tmp_path), source="cli"), bootstrap_file=tmp_path / "boot.json")
    ctx = multiprocessing.get_context("spawn")
    ready, done = ctx.Event(), ctx.Event()
    writer = ctx.Process(target=_writer, args=(str(tmp_path), ready, done))
    writer.start()
    try:
        assert ready.wait(timeout=60), "the writer did not publish its first version"
        valid = {_expected(n) for n in range(COMMITS + 1)}
        reader = CatalogReader(LocalStorage(_roots(tmp_path)))
        seen: list[tuple[int, int]] = []
        loud: list[str] = []
        while True:
            finished = done.is_set()
            try:
                with reader.session() as conn:
                    row = conn.execute("SELECT count(*), coalesce(sum(i), 0) FROM lake.t").fetchone()
                assert row is not None
                seen.append((int(row[0]), int(row[1])))
            except (IntegrityError, duckdb.IOException, PermissionError) as exc:  # loud failures are allowed
                loud.append(f"{type(exc).__name__}: {exc}")
            if finished:
                break
        reader.close()
    finally:
        writer.join(timeout=60)
    assert writer.exitcode == 0
    inconsistent = [pair for pair in seen if pair not in valid]
    assert inconsistent == [], f"reads returned rows of no published version: {inconsistent[:5]}"
    assert seen, f"no read succeeded; loud failures: {loud[:5]}"
    assert seen[-1] == _expected(COMMITS)
    assert reader.attach_count >= 2


_T0 = datetime(2026, 10, 1, 12, tzinfo=UTC)


def _run(kit: LakeKit, matches: list[str], at: datetime, name: str) -> RunResult:
    payloads = {(match, "events"): b"a\nb" for match in matches}
    adapter = FakeAdapter("idsse_public", "idsse", "public", [entry("idsse_public", m) for m in matches], payloads)
    return run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={"idsse_public": adapter},  # type: ignore[dict-item]
        parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
        now=lambda: at,
        work_dir=kit.base / name,
        dbt=None,
    )


def _matches(conn: duckdb.DuckDBPyConnection) -> int:
    row = conn.execute("SELECT count(*) FROM lake.main.ops_matches").fetchone()
    assert row is not None
    return int(row[0])


def test_a_kept_reader_does_not_block_a_run(kit: LakeKit) -> None:
    """The web process keeps its reader, so between two page reads it holds a version open. Version retention
    deletes that version after 7 days and the grace. On macOS and Linux the delete goes through; on Windows it is
    postponed (T3 spec D4). The run ends `ok` in both cases, and the next read gives the rows of the new version."""
    save_settings(kit.storage, [active("idsse_public")])
    assert _run(kit, ["J03WPY"], _T0, "work-1").status == "ok"
    assert kit.reads.read(_matches, empty=-1) == 1
    held = read_current(kit.storage).seq  # the reader keeps its attachment of this version
    assert kit.reads.attach_count == 1

    # Eight days later a run writes a second match. The held version is past the retention then, and its successor
    # is this run's first version: inside the grace, so the held version stays for now.
    later = _T0 + timedelta(days=8)
    assert _run(kit, ["J03WPY", "J03WMX"], later, "work-2").status == "ok"
    assert held in listed_sequences(kit.storage)
    # Ten minutes later a run publishes and prunes: the grace of the held version is over.
    assert _run(kit, ["J03WPY", "J03WMX"], later + timedelta(minutes=10), "work-3").status == "ok"
    if sys.platform != "win32":
        assert held not in listed_sequences(kit.storage), "the run did not prune the version that the reader holds"

    assert kit.reads.attach_count == 1  # no read since the first one: the reader still had its first attachment
    assert kit.reads.read(_matches, empty=-1) == 2
    assert kit.reads.attach_count == 2
