"""The Runs page's service (spec §17.4, §18, §19.5; plan Task 25): run history, the progress of a run, and "Run now".

History merges three sources, newest first: the run-history rows of the published catalog, the skip records that no
run has folded yet, and the progress objects of runs still running (not yet in history). "Run now" starts a detached
CLI run locally, or triggers the owner's HF scheduled job; a trigger that HF refuses is shown, never lost silently.

A history row with no reason gets its reason here from the run's error rows (local-install spec §6.4). This is the one
place of that rule: `lakehouse status`, `lakehouse doctor` and the Runs page read the reason from this service.
"""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal, Protocol

import duckdb

from lakehouse.catalog.interrupted import INTERRUPTED_OPEN_KIND
from lakehouse.delegate.report import FanoutReport, delegation_report, run_job_spend
from lakehouse.errors import HttpStatusError
from lakehouse.install.taskenv import button_command, default_button_command, without_secrets
from lakehouse.logging import get_logger
from lakehouse.observability import (
    DependencyView,
    JobSpend,
    LogRecord,
    TaskRow,
    dependency_view,
    read_logs,
    read_task_rows,
)
from lakehouse.runs.failures import count_failure_records, newest_failure_records
from lakehouse.runs.history import read_table
from lakehouse.runs.progress import PROGRESS_PREFIX, read_progress
from lakehouse.runs.progress import Progress as RunProgress
from lakehouse.runs.run import RunCounts, Trigger
from lakehouse.services.catalog import CatalogReads
from lakehouse.services.settings import TIMELINE_LIMIT
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import SKIP_PREFIX, SkipRecord, unended_run_states
from lakehouse.wrapper.child import CREATE_NO_WINDOW
from lakehouse.wrapper.winjob import CREATE_BREAKAWAY_FROM_JOB

__all__ = [
    "REASON_LIMIT",
    "HfRunTrigger",
    "HistoryTotals",
    "LocalRunTrigger",
    "Progress",
    "RunService",
    "RunSummary",
    "RunTrigger",
    "TriggerResult",
    "run_counts",
]

_REFUSED: Final = "not started: a run is already active"
#: The most characters of an error message in a reason (local-install spec §6.4). A file error names its cause last,
#: after a path of up to a few hundred characters, so a short limit would hide the cause.
REASON_LIMIT: Final = 1000


@dataclass(frozen=True)
class HistoryTotals:
    """The count of each kind of run that the run history merges (local-install spec §11)."""

    history: int  # the rows of `ops_runs`
    failure_records: int  # runs that failed before their history row, which no run has folded yet (spec §6.2)
    skip_records: int  # skipped runs, which no run has folded yet
    unended: int  # runs with no end: running, or interrupted (their job was killed, or it crashed)


_log = get_logger(__name__)


@dataclass(frozen=True)
class RunSummary:
    run_id: str
    trigger: Trigger
    #: `interrupted`: the run has no history row and holds no live lease. Its job was killed, or it crashed,
    #: before it ended the run. The next run redoes what it did not publish.
    status: Literal["ok", "failed", "skipped", "running", "interrupted"]
    started_at: datetime
    ended_at: datetime | None
    counts: RunCounts
    error_count: int
    #: Why the run failed or was skipped: the history row's reason, or the reason of a skip or failure record that no
    #: run has folded yet (local-install spec §6.2). A history row with no reason has the run's first error here, as
    #: `<kind>: <message>`, and `(and <n> more)` when the run has more errors (spec §6.4). None for a run that needs
    #: none, and for a failed run with no error row.
    reason: str | None = None
    #: The kind of the error that `reason` comes from, when `reason` comes from the run's error rows. Else None. A
    #: page shows this kind in words and never the text of the error, which can hold a match key or a file path.
    reason_kind: str | None = None
    #: How many operations of the run met a file open that the operating system interrupted, and waited for another
    #: try (spec §6.5). The count is no failure: an operation whose every try was interrupted has its own error row.
    #: `doctor` warns on the count.
    interrupted: int = 0


@dataclass(frozen=True)
class Progress:
    run_id: str
    step: str
    module_id: str | None
    match_name: str | None  # the run's progress names no match: no raw id reaches a page
    done: int
    total: int | None
    updated_at: datetime


@dataclass(frozen=True)
class TriggerResult:
    started: bool
    run_id: str | None
    message: str


class RunTrigger(Protocol):
    def start(self) -> TriggerResult: ...


class _Triggerable(Protocol):
    def trigger(self) -> str: ...


class LocalRunTrigger:
    """Starts a Run-button run as a detached process under the process wrapper (local-install spec §6.3): `python -P -m
    lakehouse.mask --log <logs>/button-runs.log -- python -P -m lakehouse.cli run --trigger button` (owner decision
    O16). Its output is masked and kept by the wrapper, never in this process's pipes, so a service restart never waits
    for it. Its environment is this process's without any registry name, so the wrapper and the run load the
    credentials file themselves. The run takes the lease itself."""

    def __init__(
        self,
        *,
        command: Sequence[str] | None = None,
        env: Mapping[str, str] | None = None,
        popen: Callable[..., Any] = subprocess.Popen,
    ) -> None:
        source = os.environ if env is None else env
        self._command = list(command) if command is not None else default_button_command(source)
        self._env = without_secrets(source)
        self._popen = popen

    @classmethod
    def for_install(cls, env: Mapping[str, str], *, popen: Callable[..., Any] = subprocess.Popen) -> LocalRunTrigger:
        """The trigger of this install: the manifest's wrapper command with the button log (`install.taskenv`)."""
        return cls(command=button_command(env), env=env, popen=popen)

    def start(self) -> TriggerResult:
        options: dict[str, Any] = {
            "stdin": subprocess.DEVNULL,
            "stdout": subprocess.DEVNULL,
            "stderr": subprocess.DEVNULL,
            "close_fds": True,
            "env": self._env,
        }
        if sys.platform != "win32":
            options["start_new_session"] = True
            self._popen(self._command, **options)
            return TriggerResult(True, None, "started: the run shows here when it takes the lease")
        # Windows: the run leaves the service's job object (the analog of a new session), so a restart of the web
        # service never ends it; a job that refuses the breakaway keeps it inside, and the log line says so. It gets a
        # console of its own without a window, never a detached start: the command's venv `python.exe` is a launcher,
        # and a detached launcher has no console, so Windows would give the interpreter that it starts a console with
        # a window, which takes the focus (owner decision O8; review LI-I01).
        flags = CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP
        try:
            self._popen(self._command, **options, creationflags=flags | CREATE_BREAKAWAY_FROM_JOB)
        except PermissionError:
            _log.warning("the run started inside the service's job object: a restart of the service ends it")
            self._popen(self._command, **options, creationflags=flags)
        return TriggerResult(True, None, "started: the run shows here when it takes the lease")


class HfRunTrigger:
    """Triggers the owner-created HF scheduled job (§18); it never creates a job."""

    def __init__(self, schedule: _Triggerable) -> None:
        self._schedule = schedule

    def start(self) -> TriggerResult:
        try:
            self._schedule.trigger()
        except HttpStatusError as exc:
            if exc.status == 409:
                return TriggerResult(False, None, _REFUSED)
            return TriggerResult(False, None, f"not started: HF refused the trigger (HTTP {exc.status})")
        return TriggerResult(True, None, "started: the HF job runs now and shows here when it takes the lease")


@dataclass(frozen=True)
class _RunErrors:
    """What `ops_errors` holds for one run."""

    count: int = 0  # the rows of severity `error`
    kind: str | None = None  # the kind of the first of them
    reason: str | None = None  # the first of them as a reason
    interrupted: int = 0  # the warnings of an interrupted file open


_NO_ERRORS: Final = _RunErrors()


def _error_number(error_id: str) -> int:
    """The number at the end of an error id `<run id>.e<n>`. An id of another form gives 0."""
    digits = error_id.rpartition(".e")[2]
    return int(digits) if digits.isascii() and digits.isdigit() else 0


def _first_error(errors: Sequence[Mapping[str, Any]]) -> tuple[str, str]:
    """The kind of a run's first error, and the reason that the error gives (local-install spec §6.4).

    "First" is the order of `recorded_at`, then of the number at the end of the id: the rows of one write have one
    time, and the id sorts as text, so `e10` comes before `e2`. All white space of the message becomes one space (dbt
    writes a file error on two lines). The message is cut at `REASON_LIMIT`; the count of the other errors comes after
    the cut, so it always shows."""
    first = min(errors, key=lambda row: (row["recorded_at"], _error_number(row["error_id"])))
    message = " ".join(str(first["message"]).split())[:REASON_LIMIT]
    more = f" (and {len(errors) - 1} more)" if len(errors) > 1 else ""
    return first["kind"], f"{first['kind']}: {message}{more}"


def _run_errors(rows: Iterable[Mapping[str, Any]]) -> dict[str, _RunErrors]:
    """The error rows of the history, for each run that has an error or a warning of an interrupted file open."""
    errors: dict[str, list[Mapping[str, Any]]] = {}
    interrupted: dict[str, int] = {}
    for row in rows:
        if row["severity"] == "error":
            errors.setdefault(row["run_id"], []).append(row)
        elif row["kind"] == INTERRUPTED_OPEN_KIND:
            interrupted[row["run_id"]] = interrupted.get(row["run_id"], 0) + 1
    found: dict[str, _RunErrors] = {}
    for run_id in errors.keys() | interrupted.keys():
        of_run = errors.get(run_id, [])
        kind, reason = _first_error(of_run) if of_run else (None, None)
        found[run_id] = _RunErrors(len(of_run), kind, reason, interrupted.get(run_id, 0))
    return found


def _trigger(value: str) -> Trigger:
    """A trigger read from a lake object; an unknown one reads as `schedule`."""
    match value:
        case "button" | "cli":
            return value
        case _:
            return "schedule"


def run_counts(row: dict[str, Any]) -> RunCounts:
    """The counts of an `ops_runs` row."""
    return RunCounts(
        added=int(row["added"] or 0),
        changed=int(row["changed"] or 0),
        unchanged=int(row["unchanged"] or 0),
        failed=int(row["failed"] or 0),
        skipped=int(row["skipped"] or 0),
        excluded=int(row["excluded"] or 0),
    )


class RunService:
    def __init__(self, storage: Storage, *, trigger: RunTrigger, catalog: CatalogReads) -> None:
        self._storage = storage
        self._reads = catalog
        self._trigger = trigger

    def _history_rows(self) -> tuple[list[dict[str, Any]], dict[str, _RunErrors]]:
        def read(conn: duckdb.DuckDBPyConnection) -> tuple[list[dict[str, Any]], dict[str, _RunErrors]]:
            return read_table(conn, "ops_runs"), _run_errors(read_table(conn, "ops_errors"))

        return self._reads.read(read, empty=([], {}))

    def delegation(self, run_id: str) -> tuple[FanoutReport, ...]:
        """What the run `run_id` gave to jobs (delegation spec D19): each fan-out with its counts, its end state, its
        job spend and its error kinds. `()` for a run with no fan-out, and for a lake with no table of the
        delegation."""
        return self._reads.read(lambda conn: delegation_report(conn, run_id), empty=())

    def job_spend(self, run_id: str) -> JobSpend | None:
        """The spend of the HF Jobs that the run `run_id` launched (delegation spec D17, D23), from the one SQL text
        of the spend. None for a run that launched no job, for a lake with no table of the delegation, and before
        the first run. A job with no rate or no timeout has no spend: the read then raises `JobSpendUnknownError`,
        and gives no part of the spend."""
        return self._reads.read(lambda conn: run_job_spend(conn, run_id), empty=None)

    def history(self, limit: int = 500) -> list[RunSummary]:
        """The runs, newest first, at most `limit` (a timeline: at most 2000)."""
        return self.history_with_totals(limit)[0]

    def history_with_totals(self, limit: int = 500) -> tuple[list[RunSummary], HistoryTotals]:
        """The runs, newest first, at most `limit`, and the count of each kind of run that the list merges, over all
        of them (local-install spec §11): the history rows, and the failure records, skip records and unended runs
        that no run has folded into the history yet."""
        if not 1 <= limit <= TIMELINE_LIMIT:
            raise ValueError(f"limit must be 1 to {TIMELINE_LIMIT}")
        rows, errors = self._history_rows()
        summaries: list[RunSummary] = []
        for row in rows:
            found = errors.get(row["run_id"], _NO_ERRORS)
            own: str | None = row["reason"]  # the row's own reason stays (a stop request, a skip, a folded record)
            summaries.append(
                RunSummary(
                    run_id=row["run_id"],
                    trigger=row["trigger"] or "schedule",
                    status=row["status"],
                    started_at=row["started_at"],
                    ended_at=row["ended_at"],
                    counts=run_counts(row),
                    error_count=found.count,
                    reason=own if own is not None else found.reason,
                    reason_kind=None if own is not None else found.kind,
                    interrupted=found.interrupted,
                )
            )
        known = {summary.run_id for summary in summaries}
        skips = 0
        for info in self._storage.list("lake", SKIP_PREFIX):
            record = SkipRecord.model_validate_json(self._storage.get("lake", info.key))
            if record.run_id not in known:  # not folded into history yet
                known.add(record.run_id)
                skips += 1
                summaries.append(
                    RunSummary(
                        record.run_id,
                        "schedule",
                        "skipped",
                        record.at,
                        record.at,
                        RunCounts(skipped=1),
                        0,
                        record.reason,
                    )
                )
        # A run that failed before its history row (spec §6.2): only the newest records are read, the cap of the page.
        failures, total = newest_failure_records(self._storage, limit=limit)
        # a folded record is removed, so a record beyond the page is one that waits for the next run, too
        unfolded = total - len(failures)
        for failure in failures:
            if failure.run_id not in known:  # not folded into history yet
                known.add(failure.run_id)
                unfolded += 1
                summaries.append(
                    RunSummary(
                        failure.run_id,
                        _trigger(failure.trigger),
                        "failed",
                        failure.started_at,
                        failure.ended_at,
                        RunCounts(),
                        1,
                        failure.reason,
                    )
                )
        unended: list[RunProgress] = []
        for info in self._storage.list("lake", PROGRESS_PREFIX):
            progress = RunProgress.model_validate_json(self._storage.get("lake", info.key))
            if progress.status == "running" and progress.run_id not in known:
                unended.append(progress)
        # A killed job leaves its progress object at `running` for ever. The lease tells what the progress cannot
        # (telemetry spec B10): `unended_run_states` is the one home of that rule.
        states = unended_run_states(self._storage, [progress.run_id for progress in unended])
        for progress in unended:
            summaries.append(
                RunSummary(
                    progress.run_id,
                    _trigger(progress.trigger),
                    states[progress.run_id],
                    progress.started_at,
                    None,
                    RunCounts(),
                    0,
                )
            )
        summaries.sort(key=lambda s: (s.started_at, s.run_id), reverse=True)
        totals = HistoryTotals(history=len(rows), failure_records=unfolded, skip_records=skips, unended=len(unended))
        return summaries[:limit], totals

    def unfolded_failures(self) -> int:
        """How many runs failed before their history row and wait for the next run to fold them (spec §6.2)."""
        return count_failure_records(self._storage)

    def progress(self, run_id: str) -> Progress:
        found = read_progress(self._storage, run_id)
        return Progress(
            run_id=found.run_id,
            step=found.step,
            module_id=found.module_id,
            match_name=None,
            done=found.done,
            total=found.total,
            updated_at=found.updated_at,
        )

    def trigger(self) -> TriggerResult:
        return self._trigger.start()

    def task_rows(self, run_id: str) -> list[TaskRow]:
        """The run's observability rows, one per step (spec §7.2; plan Task 9 monitoring page). Empty for a run with
        no observability object yet."""
        return read_task_rows(self._storage, run_id)

    def dependency(self, run_id: str) -> DependencyView:
        """The run's inter-layer dependency view: run-step layer edges plus the dbt silver→gold sub-DAG (spec §7.4)."""
        return dependency_view(self._storage, run_id)

    def logs(
        self, run_id: str, *, limit: int = 200, level: str | None = None, text: str | None = None
    ) -> list[LogRecord]:
        """The run's most recent `limit` collected log records, newest first, filtered by level and text (spec §9)."""
        return read_logs(self._storage, run_id, limit, level, text)
