"""The staging of a step for its jobs (delegation spec D7, D13, D14), which the opening of a fan-out and a proof both
make: the code archive, the parts of a bundle, each with its manifest last, and the job files.

A part is complete when the store holds its manifest. So a part whose upload ended early is not used: a job never
reads it, and a later opening uploads it again. The files of a part go up in batches, because one call for each file
takes most of the time of a small file. Each upload call goes through the private wrapper of the store, which reads the
privacy of the bucket first (`ports.private_ports`).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Final

from lakehouse.delegate.bundle import (
    MANIFEST_NAME,
    Closure,
    FileEntry,
    manifest_bytes,
    run_part,
    staged,
    stored_addresses,
    stored_part,
)
from lakehouse.delegate.layout import RESULT_ROOT, bundle_prefix, code_path, fanout_prefix
from lakehouse.delegate.limits import STAGED_BYTES_PER_PLAYER_ROW, UPLOAD_BATCH_BYTES
from lakehouse.delegate.ports import JobRequest
from lakehouse.delegate.predict import job_timeout_seconds
from lakehouse.delegate.unit import JobFile, JobMatch, JobUnit

if TYPE_CHECKING:
    import duckdb

    from lakehouse.config.model import DelegateHfConfig
    from lakehouse.delegate.plan import MatchPlan, Unit
    from lakehouse.delegate.ports import StagingStore, StoredObject
    from lakehouse.delegate.steps import StepEntry

__all__ = ["Stage", "put_part"]

#: The folder of the job files in the run part of a fan-out.
_JOBS_FOLDER: Final = "jobs/"


def put_part(
    store: StagingStore,
    prefix: str,
    files: Iterable[tuple[FileEntry, bytes]],
    *,
    go_on: Callable[[], bool],
) -> tuple[int, bool]:
    """Upload one part: its files in batches of `UPLOAD_BATCH_BYTES`, then its manifest in a call of its own. It gives
    the uploaded bytes, and whether the part is complete.

    `go_on` is asked before each file is made and before the manifest. When it gives False the upload ends there: the
    files that wait for their batch do not go up, and with no manifest the part is not complete. `go_on` can raise,
    and that exception leaves the call."""
    uploaded = 0
    entries: list[FileEntry] = []
    batch: list[tuple[str, bytes]] = []
    waiting = 0  # the bytes of the batch
    left = iter(files)
    while go_on():
        found = next(left, None)
        if found is not None:
            entry, data = found
            entries.append(entry)
            batch.append((prefix + entry.path, data))
            waiting += len(data)
            if waiting < UPLOAD_BATCH_BYTES:
                continue
        elif not batch:
            manifest = manifest_bytes(entries)
            store.put(prefix + MANIFEST_NAME, manifest)
            return uploaded + len(manifest), True
        store.put_all(batch)
        uploaded += waiting
        batch, waiting = [], 0
    return uploaded, False


class Stage:
    """The staging of one step for the jobs of a fan-out or of a proof. `plans` holds the matches that need a job. What
    `listing` holds is not uploaded again."""

    def __init__(
        self,
        conn: duckdb.DuckDBPyConnection,
        store: StagingStore,
        listing: Sequence[StoredObject],
        closure: Closure,
        *,
        entry: StepEntry,
        code_id: str,
        archive: bytes,
        plans: Mapping[int, MatchPlan],
        match_rows: Mapping[int, int],
        run_id: str,
        labels: Mapping[str, str],
        result_root: str = RESULT_ROOT,
    ) -> None:
        self._conn, self._store, self._closure, self._entry = conn, store, closure, entry
        self._code_id, self._archive, self._plans, self._match_rows = code_id, archive, plans, match_rows
        self._labels, self._result_root = labels, result_root
        # A job hashes its input in the time zone of the connection that made the hashes of the plan.
        [(self._time_zone,)] = conn.execute("SELECT current_setting('TimeZone')").fetchall()
        self._addresses = stored_addresses(conn, plans.values(), closure)
        self._has_code = any(item.path == code_path(code_id) for item in listing)
        self.missing = {key for key in plans if not staged(listing, self._prefix(key))}  # with no whole stored part
        self.run_part = fanout_prefix(run_id, entry.step)
        self._jobs = self.run_part + _JOBS_FOLDER
        names = [item.path[len(self._jobs) :].removesuffix(".json") for item in listing if self._of_jobs(item.path)]
        self._job_number = max((int(name) for name in names if name.isdecimal()), default=0)  # of the newest job file
        self.uploaded = 0  # the bytes that went up

    def _prefix(self, match_key: int) -> str:
        return bundle_prefix(match_key, self._addresses[match_key])

    def _of_jobs(self, path: str) -> bool:
        return path.startswith(self._jobs)

    def planned_bytes(self) -> int:
        """The planned upload (spec D14): the predicted bytes of each missing stored part, from the player rows of its
        match, and those of the code archive when the store does not hold it."""
        rows = sum(self._match_rows[match_key] for match_key in self.missing)
        return STAGED_BYTES_PER_PLAYER_ROW * rows + (0 if self._has_code else len(self._archive))

    def _put_part(self, prefix: str, files: Iterable[tuple[FileEntry, bytes]], go_on: Callable[[], bool]) -> bool:
        uploaded, complete = put_part(self._store, prefix, files, go_on=go_on)
        self.uploaded += uploaded
        return complete

    def put_matches(self, order: Iterable[int], *, start: Callable[[], bool], go_on: Callable[[], bool]) -> list[int]:
        """Upload the code archive and the missing stored parts, in that order of the matches. It gives the matches
        whose stored part is whole now. `start` is asked before each stored part: with False the match is passed over,
        and a later match can have its stored part from an earlier run. `go_on` is that of `put_part`."""
        if not self._has_code:
            self._store.put(code_path(self._code_id), self._archive)
            self.uploaded += len(self._archive)
        ready: list[int] = []
        for match_key in order:
            if match_key in self.missing:
                if not start():
                    continue
                files = stored_part(self._conn, self._plans[match_key], self._closure)
                if not self._put_part(self._prefix(match_key), files, go_on):
                    continue
            ready.append(match_key)
        return ready

    def put_run_part(self, match_keys: Iterable[int], *, go_on: Callable[[], bool]) -> None:
        """Upload the run part for these matches. It has no time limit: the matches that are staged need it for their
        jobs, and it is small. So `go_on` gives True or raises."""
        plans = [self._plans[match_key] for match_key in match_keys]
        self._put_part(self.run_part, run_part(self._conn, self._entry, plans, self._closure), go_on)

    def put_job(
        self,
        config: DelegateHfConfig,
        units: Sequence[Unit],
        attempt: Callable[[Unit], int],
        *,
        max_workers: int | None = None,
    ) -> tuple[JobRequest, JobFile]:
        """Write the job file of `units` into the run part, and give the launch request of the job (spec D14) with the
        file. The caller makes the launch. A match of the file has the expected key of each card that one of its units
        computes. The `timeout` of the request comes from the predicted time of the units."""
        cards: dict[int, set[str]] = {}
        for unit in units:
            cards.setdefault(unit.match_key, set()).update(unit.cards)
        file = JobFile(
            code_id=self._code_id,
            step=self._entry.step,
            time_zone=self._time_zone,
            run_part=self.run_part,
            result_root=self._result_root,
            max_workers=max_workers,
            matches=tuple(
                JobMatch(
                    match_key=match_key,
                    provider=self._plans[match_key].provider,
                    address=self._addresses[match_key],
                    player_rows=self._match_rows[match_key],
                    keys={card: key for card, key in self._plans[match_key].keys.items() if card in of_match},
                )
                for match_key, of_match in cards.items()
            ),
            units=tuple(
                JobUnit(
                    match_key=unit.match_key,
                    period=unit.period,
                    cards=unit.cards,
                    player_rows=unit.player_rows,
                    attempt=attempt(unit),
                )
                for unit in units
            ),
        )
        self._job_number += 1
        path, data = f"{self._jobs}{self._job_number}.json", file.model_dump_json().encode()
        self._store.put(path, data)
        self.uploaded += len(data)
        asked = JobRequest(
            job_file=path,
            code_id=self._code_id,
            flavor=config.flavor,
            timeout_seconds=job_timeout_seconds(units, ceiling=config.job_timeout_seconds),
            scheduling_timeout_seconds=config.scheduling_timeout_seconds,
            labels=dict(self._labels),
        )
        return asked, file
