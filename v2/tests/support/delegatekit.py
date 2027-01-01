"""The test kit of the compute delegation (delegation spec D2, D3; plan Tasks 2 to 12).

The first part holds scripted stand-ins of the two seam protocols of `compute/base.py` (`Fanout`, `Delegation`) and
`run_seam`, which runs `run_compute` on one scripted step group with a fake catalog and a writer that keeps each
`Put`. The tests of the loop seam use them, so no test of the seam needs a job, a store or a lake.

The second part holds the folder forms of the two ports of `delegate/ports.py` (spec §5.1, plan decision 13).
`FolderStore` is a staging store over a folder. `FolderExecutor` starts one real child process for a job, the worker
of the release, with the two halves of the folder as its input and its output. So a test of a fan-out runs the code
of a job, and only the HF calls are absent.

The third part holds the lake of the planner and fan-out tests (plan decision 31): `delegate_lake`, one run with
three IDSSE matches (the fixture match and two copies of it under other ids), one SkillCorner match and one Gradient
Sports match. Its helpers change a working copy of that lake, which no test publishes.

The fourth part holds what the unit tests of the fan-out use (plan Task 9): a small in-memory lake with the form of
the real one (bronze tables, the pointer table and views over them), `FakeTime`, and `ScriptedExecutor`, which starts
no process: a test ends a job itself and writes the results of its units with `write_results`.
"""

from __future__ import annotations

import hashlib
import logging
import os
import subprocess
import sys
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import IO, Any, Final, Self, cast

import duckdb
import pyarrow as pa
import pytest
from computekit import lake_with_one_run, read_fixture
from driverkit import (
    CLOCK,
    KEY_SCHEMA,
    RUN_LOGGER,
    Produce,
    Recorded,
    Row,
    Writer,
    collected_lines,
    collected_spans,
    eintr,
)
from idssekit import FILES_BY_ARTIFACT
from lakekit import LakeKit
from opentelemetry.sdk.trace import ReadableSpan
from runkit import ListingAdapter, entry

from lakehouse.bronze.arrow import write_parquet_bytes
from lakehouse.card_rows import CardRowBuffer
from lakehouse.compute.base import (
    ComputeOutcome,
    ComputeStep,
    ComputeStepGroup,
    FanoutAnswer,
    GroupMember,
    GroupResult,
    LocalResult,
    NotMine,
    run_compute,
    run_per_match_group,
)
from lakehouse.compute.control import UNBOUNDED, ComputeControl
from lakehouse.compute.recorder import Visit
from lakehouse.config.model import DelegateConfig, DelegateHfConfig, ModuleId
from lakehouse.credentials import SECRET_REGISTRY
from lakehouse.delegate.bundle import MANIFEST_NAME as PART_MANIFEST
from lakehouse.delegate.bundle import FileEntry
from lakehouse.delegate.bundle import manifest_bytes as part_manifest
from lakehouse.delegate.layout import result_prefix, result_under
from lakehouse.delegate.plan import MatchPlan, Unit, match_units, period_facts
from lakehouse.delegate.ports import EndClass, JobRequest, JobState, StoredObject
from lakehouse.delegate.results import MANIFEST_NAME, ROWS_NAME, CountEntry, ResultManifest, manifest_bytes
from lakehouse.delegate.steps import StepEntry, entry_for
from lakehouse.delegate.unit import JobFile, JobUnit
from lakehouse.observability import RATE_TABLE_DATE
from lakehouse.runs import history
from lakehouse.storage.base import validate_key, validate_prefix
from lakehouse.telemetry import current_trace_ids

__all__ = [
    "DELEGATE_MODULES",
    "FANOUT_TEST_CONFIG",
    "IDSSE_COPIES",
    "IDSSE_SOURCE",
    "SMALL_AWAY",
    "SMALL_HOME",
    "SMALL_LAKE_TABLES",
    "SMALL_LAKE_VIEWS",
    "TEST_CPU",
    "FakeTime",
    "FolderExecutor",
    "FolderStore",
    "PutWriter",
    "ScriptedDelegation",
    "ScriptedExecutor",
    "ScriptedFanout",
    "SeamRun",
    "add_small_match",
    "change_input_row",
    "delegate_lake",
    "delegate_rows",
    "entry_of",
    "idsse_copies",
    "job_environment",
    "match_keys",
    "no_sleep",
    "remove_output_rows",
    "run_seam",
    "small_lake",
    "stage_part",
    "synthetic_rows",
    "write_results",
]

#: The folder that a worker process of a test has first on its path.
_JOB_SITE: Final = Path(__file__).with_name("jobsite")


def entry_of(step: ComputeStep | ComputeStepGroup) -> StepEntry:
    """The entry of a step that the delegation knows."""
    found = entry_for(step)
    assert found is not None
    return found


def no_sleep(seconds: float) -> None:
    """The `sleep` of a call that must not wait."""
    raise AssertionError(f"a wait of {seconds} s that no test asked for")


class ScriptedFanout:
    """A stand-in of the `Fanout` protocol for the tests of the loop seam. `answers` gives the answer of a match; a
    match with no entry is `NotMine()`. Each call is kept in `calls` as (name, arguments).

    `raises` names one method that raises `error`: at every call, or only for the match `at`. `observe` is called at
    each `compared`, and its value is the last argument of that record: a test reads the state of its writer there.
    """

    def __init__(
        self,
        answers: Mapping[int, FanoutAnswer],
        *,
        raises: str | None = None,
        error: BaseException | None = None,
        at: int | None = None,
        check_seconds: float = 0.0,
        reverse: bool = False,
        observe: Callable[[], Any] | None = None,
    ) -> None:
        self.answers = dict(answers)
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self._raises = raises
        self._error = error if error is not None else RuntimeError("scripted")
        self._at = at
        self._check_seconds = check_seconds
        self._reverse = reverse
        self._observe = observe

    def named(self, name: str) -> list[tuple[Any, ...]]:
        """The arguments of each call of the method `name`, in order."""
        return [arguments for called, arguments in self.calls if called == name]

    def _maybe_raise(self, name: str, match_key: int | None) -> None:
        if self._raises == name and (self._at is None or self._at == match_key):
            raise self._error

    def order(self, matches: Sequence[Any], match_key_of: Callable[[Any], int]) -> Sequence[Any]:
        self.calls.append(("order", (tuple(match_key_of(match) for match in matches),)))
        self._maybe_raise("order", None)
        return list(reversed(matches)) if self._reverse else matches

    def check_seconds(self, match_key: int) -> float:
        self.calls.append(("check_seconds", (match_key,)))
        self._maybe_raise("check_seconds", match_key)
        return self._check_seconds

    def ask(self, match_key: int, should_stop: Callable[[], bool]) -> FanoutAnswer:
        self.calls.append(("ask", (match_key, should_stop)))
        self._maybe_raise("ask", match_key)
        return self.answers.get(match_key, NotMine())

    def compared(self, match_key: int, local: Mapping[str, LocalResult]) -> None:
        observed = self._observe() if self._observe is not None else None
        self.calls.append(("compared", (match_key, dict(local), observed)))
        self._maybe_raise("compared", match_key)


class ScriptedDelegation:
    """A stand-in of the `Delegation` protocol: `open` gives `fanout` (None: the step has no fan-out) and keeps its
    arguments in `opened`; `close` keeps its arguments in `closed`. `raises` names `open` or `close`."""

    def __init__(
        self, fanout: ScriptedFanout | None, *, raises: str | None = None, error: BaseException | None = None
    ) -> None:
        self.fanout = fanout
        self.opened: list[dict[str, Any]] = []
        self.closed: list[dict[str, Any]] = []
        self._raises = raises
        self._error = error if error is not None else RuntimeError("scripted")

    def open(
        self, step: Any, cat: Any, *, run_id: str, control: Any, error: Any, now: Any, record_now: Any
    ) -> ScriptedFanout | None:
        self.opened.append(
            {
                "step": step,
                "cat": cat,
                "run_id": run_id,
                "control": control,
                "error": error,
                "now": now,
                "record_now": record_now,
                "span_id": current_trace_ids()[1],
            }
        )
        if self._raises == "open":
            raise self._error
        return self.fanout

    def close(self, fanout: Any, *, failed: bool, unasked: Sequence[int], no_ask: Sequence[int]) -> None:
        self.closed.append({"fanout": fanout, "failed": failed, "unasked": tuple(unasked), "no_ask": tuple(no_ask)})
        if self._raises == "close":
            raise self._error


class PutWriter(Writer):
    """A bronze writer that stores nothing and keeps each `Put` as (table, match key, put). `fail` gives the
    exception of a write for a table name."""

    def __init__(self, fail: Mapping[str, Exception] | None = None) -> None:
        super().__init__()
        self.puts: list[tuple[str, int, Any]] = []
        self._fail = dict(fail) if fail is not None else {}

    def write_table(self, put: Any, *, match_key: int, **_: Any) -> tuple[str, int]:
        table = str(put.table)
        if table in self._fail:
            raise self._fail[table]
        self.puts.append((table, match_key, put))
        return ("written", match_key)

    def rows(self) -> list[tuple[str, int, str, int]]:
        """Each write as (table, match key, source hash, row count)."""
        return [(table, match_key, str(put.source_hash), put.data.num_rows) for table, match_key, put in self.puts]


class _LookupConn:
    """The connection of the loop: its only query is the visibility lookup. The lookup of a match of `interrupted`
    is an interrupted file open at each try."""

    def __init__(self, interrupted: Collection[int]) -> None:
        self._interrupted = frozenset(interrupted)

    def execute(self, sql: str, params: Any = None) -> Row:
        if params and params[0] in self._interrupted:
            raise eintr()
        return Row([False])


class _SeamGroup:
    """One step group for `run_compute`: its loop calls the test's `produce` and keeps the match key of each call."""

    layer = 1
    input_select = "+fct_tracking_frames"

    def __init__(
        self,
        names: Sequence[str],
        matches: Sequence[int],
        produce: Produce,
        writer: PutWriter,
        produced: list[int],
        sleeps: list[float],
        step_raises: BaseException | None,
    ) -> None:
        self.names = tuple(names)
        self.output_tables = tuple(f"{name}_values" for name in names)
        self.code_modules = dict.fromkeys(names, ("lakehouse.compute.control",))
        self._matches = list(matches)
        self._produce = produce
        self._writer = writer
        self._produced = produced
        self._sleeps = sleeps
        self._step_raises = step_raises

    def _counted(self, row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        self._produced.append(match_key)
        return self._produce(row, match_key, visit)

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: ComputeControl = UNBOUNDED
    ) -> tuple[ComputeOutcome, ...]:
        if self._step_raises is not None:
            raise self._step_raises
        return run_per_match_group(
            cat,
            step="+".join(self.names),
            members=tuple(GroupMember(name, f"{name}_values", KEY_SCHEMA) for name in self.names),
            matches=self._matches,
            match_key_of=int,
            produce=self._counted,
            run_id=run_id,
            now=now,
            error=error,
            writer=cast("Any", self._writer),
            control=control,
            sleep=self._sleeps.append,
        )


@dataclass
class SeamRun(Recorded):
    """What one `run_compute` of `run_seam` left behind."""

    outcomes: dict[str, ComputeOutcome]
    errors: list[dict[str, Any]]
    spans: list[Any]
    lines: list[logging.LogRecord]
    writer: PutWriter
    produced: list[int]  # the match key of each call of `produce`
    sleeps: list[float]
    checkpoints: list[int]  # one entry for each `on_written` of the control
    control: ComputeControl
    step: Any

    def kinds(self) -> list[str]:
        return [str(error["kind"]) for error in self.errors]

    def outcome_of(self, card: str) -> list[str]:
        """The outcome of each result event of `card`, in order."""
        return [str(event["lakehouse.outcome"]) for event in self.results().get(card, [])]

    def match_lines(self) -> list[logging.LogRecord]:
        """The `compute match` lines of the run's logger, in order."""
        return [record for record in self.lines if record.getMessage() == "compute match"]

    def step_span(self) -> Any:
        (span,) = [span for span in self.spans if span.name == "lakehouse.compute.step"]
        return span


#: `run_seam(delegation=OMITTED)` calls `run_compute` without the parameter `delegation`.
OMITTED: Any = object()


def run_seam(
    produce: Produce,
    *,
    members: Sequence[str] = ("a",),
    matches: Sequence[int] = (1,),
    delegation: Any = OMITTED,
    record_now: Callable[[], None] | None = None,
    writer: PutWriter | None = None,
    stop: Callable[[], bool] | None = None,
    lookup_interrupted: Collection[int] = (),
    step_raises: BaseException | None = None,
) -> SeamRun:
    """Run one layer of `run_compute` on one scripted step group, with the telemetry of a run.

    `delegation` is the delegation object of the call (the parameter is left out when the argument is). `stop` is
    the stop flag of the control. `lookup_interrupted` names the matches whose visibility lookup is an interrupted
    file open at each try. `step_raises` is raised by the step before its loop.
    """
    errors: list[dict[str, Any]] = []
    produced: list[int] = []
    sleeps: list[float] = []
    checkpoints: list[int] = []
    kept = writer if writer is not None else PutWriter()
    group = _SeamGroup(members, matches, produce, kept, produced, sleeps, step_raises)
    control = ComputeControl(
        soft_deadline=None,
        hard_deadline=None,
        now=lambda: CLOCK,
        stop=stop if stop is not None else (lambda: False),
        on_written=lambda: checkpoints.append(1),
    )
    cat = type("_Cat", (), {"conn": _LookupConn(lookup_interrupted), "storage": None})()

    def record(**told: Any) -> None:
        errors.append(told)

    more: dict[str, Any] = {}
    if delegation is not OMITTED:
        more["delegation"] = delegation
    if record_now is not None:
        more["record_now"] = record_now
    ran = SeamRun({}, errors, [], [], kept, produced, sleeps, checkpoints, control, group)
    with collected_spans() as spans, collected_lines(RUN_LOGGER) as lines:
        ran.spans, ran.lines = spans, lines
        result = run_compute(
            cast("Any", cat),
            run_id="run-seam",
            caps=cast("Any", None),
            now=lambda: CLOCK,
            steps=[cast("Any", group)],
            layer=1,
            error=cast("Any", record),
            control_for=lambda _layer: control,
            sleep=sleeps.append,
            **more,
        )
    ran.outcomes = {outcome.step: outcome for outcome in result.outcomes}
    return ran


# --- the folder forms of the two ports ------------------------------------------------------------------------------


class FolderStore:
    """A staging store over a folder (`delegate.ports.StagingStore`).

    `private_now` is the answer of `private`; a test can change it after an opening. `hide` leaves a path out of each
    listing, as a write that the store lost. `calls` holds each call as its name and its path or prefix. `raises`
    names a method that raises: an exception, or a function of the path or prefix of the call that gives an
    exception or None. A call that raises is in `calls`, and it changes nothing.
    """

    def __init__(self, root: Path, *, private: bool = True, hide: Callable[[str], bool] | None = None) -> None:
        self.root = root
        self.private_now = private
        self.calls: list[tuple[str, str]] = []
        self.raises: dict[str, BaseException | Callable[[str], BaseException | None]] = {}
        self._hide = hide
        root.mkdir(parents=True, exist_ok=True)

    def _call(self, name: str, path: str) -> None:
        self.calls.append((name, path))
        found = self.raises.get(name)
        error = found(path) if callable(found) else found
        if error is not None:
            raise error

    def _file(self, path: str) -> Path:
        return self.root.joinpath(*validate_key(path).split("/"))

    def private(self) -> bool:
        self._call("private", "")
        return self.private_now

    def put(self, path: str, data: bytes) -> None:
        target = self._file(path)
        self._call("put", path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        """Each file through `put`, so `calls`, `raises` and a changed `put` hold for a batch too."""
        for path, data in files:
            self.put(path, data)

    def list(self, prefix: str) -> Sequence[StoredObject]:
        validate_prefix(prefix)
        self._call("list", prefix)
        return [
            StoredObject(path, self._file(path).stat().st_size)
            for path in self.paths(prefix)
            if self._hide is None or not self._hide(path)
        ]

    def paths(self, prefix: str = "") -> list[str]:
        """What the folder holds, for a test: each path below `prefix`, sorted. It is no call of the store."""
        found = (file.relative_to(self.root).as_posix() for file in self.root.rglob("*") if file.is_file())
        return sorted(path for path in found if path.startswith(prefix))

    def puts(self) -> list[str]:
        """The path of each `put`, in order."""
        return [path for name, path in self.calls if name == "put"]

    def read(self, path: str) -> bytes:
        target = self._file(path)
        self._call("read", path)
        return target.read_bytes()

    def delete(self, paths: Sequence[str]) -> None:
        for path in paths:
            target = self._file(path)
            self._call("delete", path)
            target.unlink(missing_ok=True)


def stage_part(store: FolderStore, prefix: str, files: Sequence[tuple[FileEntry, bytes]]) -> None:
    """Put one part of a bundle into the store: each file, then its manifest, which is last."""
    for found, data in files:
        store.put(prefix + found.path, data)
    store.put(prefix + PART_MANIFEST, part_manifest([found for found, _data in files]))


@dataclass
class _FolderJob:
    job_id: str
    request: JobRequest
    created_at: datetime
    process: subprocess.Popen[bytes] | None = None
    log: IO[bytes] | None = None
    started: float | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    end_class: EndClass | None = None


def job_environment(job_id: str) -> dict[str, str]:
    """The environment of a worker process: that of the test without the secret names of the registry, with the job
    id, and with no installed `lakehouse`, as in a real job (`jobsite/sitecustomize.py`)."""
    env = {name: value for name, value in os.environ.items() if name not in SECRET_REGISTRY}
    path = [str(_JOB_SITE), *([env["PYTHONPATH"]] if env.get("PYTHONPATH") else [])]
    return {**env, "PYTHONPATH": os.pathsep.join(path), "HF_JOB_ID": job_id}


class FolderExecutor:
    """An executor over one `FolderStore` (`delegate.ports.Executor`): one child process for a job, the worker of
    the release (`python -m lakehouse.delegate.worker`), with `in/` and `out/` of the folder as its two folders.

    `ends` gives the launch with that number (from 1) an end class and starts no process for it. `hold` leaves each
    job in the stage `waiting`. `others_active` is the number of active jobs of other programs in the account, and
    `storage_used` the storage use of the account. `cores`, `memory_bytes` and `write_check_wait_seconds` go to the
    worker as its three test options, because a test host has no cgroup of a job (plan decision 13).

    A child gets the environment of `job_environment`: without the secret names of the registry, because a job has
    no token (spec D11), and with no installed `lakehouse`, because a job installs the packages without the project
    (spec D20). It gets its job id in `HF_JOB_ID`, as HF Jobs gives it (`delegate.unit.JOB_ID_VARIABLE`). A child that
    passes the `timeout` of its request is killed and ends as `timed_out`. Use the executor as a context manager, or
    call `close`: it kills each child that still runs. `requests` holds each launch request and `cancelled` each
    cancelled job id. The log of a job is the file `<store folder>-jobs/<job id>.log`.
    """

    def __init__(
        self,
        store: FolderStore,
        *,
        ends: Mapping[int, EndClass] | None = None,
        hold: bool = False,
        others_active: int = 0,
        storage_used: int = 0,
        cores: float = 2.0,
        memory_bytes: int = 8 * 2**30,
        write_check_wait_seconds: float = 0.0,
    ) -> None:
        self.store = store
        self.requests: list[JobRequest] = []
        self.cancelled: list[str] = []
        self.others_active = others_active
        self.storage_used = storage_used
        self.logs = store.root.with_name(store.root.name + "-jobs")
        self._ends: dict[int, EndClass] = dict(ends or {})
        self._hold = hold
        self._options = (
            "--cores",
            str(cores),
            "--memory-bytes",
            str(memory_bytes),
            "--write-check-wait-seconds",
            str(write_check_wait_seconds),
        )
        self._jobs: dict[str, _FolderJob] = {}

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()

    def close(self) -> None:
        """Kill each child that still runs, and close each log."""
        for job in self._jobs.values():
            self._end(job, "cancelled")

    def launch(self, request: JobRequest) -> str:
        number = len(self.requests) + 1
        self.requests.append(request)
        job = _FolderJob(f"job-{number}", request, datetime.now(UTC))
        self._jobs[job.job_id] = job
        if number in self._ends:
            job.end_class = self._ends[number]
            job.ended_at = job.created_at
        elif not self._hold:
            self._start(job)
        return job.job_id

    def _start(self, job: _FolderJob) -> None:
        for half in ("in", "out"):
            (self.store.root / half).mkdir(parents=True, exist_ok=True)
        self.logs.mkdir(parents=True, exist_ok=True)
        job.log = (self.logs / f"{job.job_id}.log").open("wb")
        command = [
            sys.executable,
            "-m",
            "lakehouse.delegate.worker",
            "--in",
            str(self.store.root / "in"),
            "--out",
            str(self.store.root / "out"),
            *self._options,
            job.request.job_file.removeprefix("in/"),
        ]
        env = job_environment(job.job_id)
        job.process = subprocess.Popen(command, env=env, stdout=job.log, stderr=subprocess.STDOUT)  # noqa: S603
        job.started = time.monotonic()
        job.started_at = datetime.now(UTC)

    def _end(self, job: _FolderJob, end_class: EndClass) -> None:
        """End a job that has not ended: kill its child when one runs. A job that has ended keeps its class."""
        process = job.process
        if process is not None and process.poll() is None:
            process.kill()
            process.wait()
        if job.log is not None:
            job.log.close()
            job.log = None
        if job.end_class is None:
            job.end_class = end_class
            job.ended_at = datetime.now(UTC)

    def _settle(self, job: _FolderJob) -> None:
        """Read the child of a running job: its exit, or its timeout."""
        process = job.process
        if job.end_class is not None or process is None or job.started is None:
            return
        code = process.poll()
        if code is not None:
            self._end(job, "completed" if code == 0 else "other")
        elif time.monotonic() - job.started > job.request.timeout_seconds:
            self._end(job, "timed_out")

    def _state(self, job: _FolderJob) -> JobState:
        self._settle(job)
        if job.end_class is not None:
            stage = "ended"
        elif job.process is None:
            stage = "waiting"
        else:
            stage = "running"
        return JobState(
            job_id=job.job_id,
            stage=stage,
            end_class=job.end_class,
            labels=dict(job.request.labels),
            created_at=job.created_at,
            started_at=job.started_at,
            ended_at=job.ended_at,
        )

    def state(self, job_id: str) -> JobState | None:
        job = self._jobs.get(job_id)
        return None if job is None else self._state(job)

    def cancel(self, job_id: str) -> None:
        self.cancelled.append(job_id)
        job = self._jobs.get(job_id)
        if job is not None:
            self._settle(job)
            self._end(job, "cancelled")

    def active(self) -> Sequence[JobState]:
        own = [state for state in map(self._state, self._jobs.values()) if state.stage != "ended"]
        now = datetime.now(UTC)
        others = [
            JobState(f"other-{number}", "running", None, {"program": "other"}, now, now, None)
            for number in range(1, self.others_active + 1)
        ]
        return [*own, *others]

    def storage_used_bytes(self) -> int:
        return self.storage_used


# --- the lake of the planner and fan-out tests (plan decision 31) ---------------------------------------------------

#: The native id of the IDSSE fixture match.
IDSSE_SOURCE: Final = "J03WPY"
#: The native ids of the two copies in `delegate_lake`.
IDSSE_COPIES: Final = ("X00001", "X00002")
#: The modules of `delegate_lake`: each provider that has tracking rows.
DELEGATE_MODULES: Final[tuple[ModuleId, ...]] = ("idsse_public", "skillcorner_public", "gradientsports_public")

#: The block `delegate` of the fan-out tests: the delegation is on, and one match is enough for a fan-out. Every
#: other key has its default.
FANOUT_TEST_CONFIG: Final = DelegateConfig(
    mode="hf", min_matches=1, hf=DelegateHfConfig(namespace="test", bucket="test")
)


def idsse_copies(*natives: str) -> ListingAdapter:
    """An adapter of `idsse_public` that lists the fixture match `J03WPY` and one copy of it for each name.

    A copy has the three fixture files of `J03WPY` with each occurrence of that id text replaced by the name. So the
    lake gets several IDSSE matches with equal rows under different match keys, and no new fixture file."""
    entries = [
        entry(
            "idsse_public",
            native,
            signals=dict.fromkeys(FILES_BY_ARTIFACT, "s1"),
            competition=("DFL-COM-000002", "DFL-SEA-0001K6"),
        )
        for native in (IDSSE_SOURCE, *natives)
    ]
    raw = {
        (native, artifact): read_fixture("idsse", name).replace(IDSSE_SOURCE.encode(), native.encode())
        for native in (IDSSE_SOURCE, *natives)
        for artifact, name in FILES_BY_ARTIFACT.items()
    }
    return ListingAdapter("idsse_public", "idsse", "public", entries, raw, listings={})


def delegate_lake(tmp_path_factory: pytest.TempPathFactory) -> LakeKit:
    """A lake with one run of `DELEGATE_MODULES` and the default compute steps: three IDSSE matches (`IDSSE_SOURCE`
    and `IDSSE_COPIES`), one SkillCorner match and one Gradient Sports match. A fixture of the module scope calls
    this; a test changes only a working copy (`LakeKit.catalog`), which it does not publish."""
    return lake_with_one_run(tmp_path_factory, DELEGATE_MODULES, adapters={"idsse_public": idsse_copies(*IDSSE_COPIES)})


def match_keys(conn: duckdb.DuckDBPyConnection, provider: str) -> dict[str, int]:
    """The match key of each match of a provider in the lake, by native id."""
    rows = conn.execute(
        "SELECT native_match_id, match_key FROM lake.main.ops_matches WHERE provider = ? ORDER BY match_key",
        [provider],
    ).fetchall()
    return {str(native): int(key) for native, key in rows}


def remove_output_rows(conn: duckdb.DuckDBPyConnection, table: str, match_key: int) -> int:
    """Remove the rows of one match from an output table of a compute step. It gives the number of removed rows."""
    removed = conn.execute(
        f"DELETE FROM lake.main.{table} WHERE canonical_match_key = ?",  # noqa: S608 - a table name of the test
        [match_key],
    ).fetchone()
    assert removed is not None and int(removed[0]) > 0, f"match {match_key} had no row in {table}"
    return int(removed[0])


def change_input_row(conn: duckdb.DuckDBPyConnection, match_key: int) -> None:
    """Move one player of one frame of an IDSSE match by one millimetre: one changed input row of the frame reads."""
    first = conn.execute(
        "SELECT period, frame, player_key FROM lake.main.idsse_tracking_players WHERE match_key = ? "
        "ORDER BY period, frame, player_key LIMIT 1",
        [match_key],
    ).fetchone()
    assert first is not None, f"match {match_key} has no IDSSE player row"
    changed = conn.execute(
        "UPDATE lake.main.idsse_tracking_players SET x_mm = x_mm + 1 "
        "WHERE match_key = ? AND period = ? AND frame = ? AND player_key = ?",
        [match_key, *first],
    ).fetchone()
    assert changed is not None and int(changed[0]) == 1, f"the change reached {changed} rows"


_VISIT_SPAN: Final = "lakehouse.compute.match"
_VISIT_TABLES: Final = ("ops_card_matches", "ops_card_counts")


def delegate_rows(
    spans: Sequence[ReadableSpan], run_id: str = "run-1", *, visits: bool = False
) -> dict[str, list[dict[str, Any]]]:
    """The rows of the four delegate tables that a drain makes of the finished spans, by the table name. With `visits`
    it takes the visit spans too, and it gives the rows of `ops_card_matches` and `ops_card_counts` with them. A span
    that the card rows refuse fails the test."""
    conn = duckdb.connect()
    try:
        conn.execute("ATTACH ':memory:' AS lake")
        buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date=RATE_TABLE_DATE)
        for span in spans:
            if span.name.startswith("lakehouse.delegate.") or (visits and span.name == _VISIT_SPAN):
                buffer.add_span(span)
        assert buffer.take_refusals() == []
        buffer.drain(conn, run_id=run_id)
        tables = (*history.DELEGATE_TABLES, *(_VISIT_TABLES if visits else ()))
        return {table: history.read_table(conn, table) for table in tables}
    finally:
        conn.close()


# --- the small lake, the clock and the scripted executor of the fan-out unit tests (plan Task 9) --------------------

SMALL_LAKE_TABLES: Final[tuple[str, ...]] = (
    "CREATE TABLE idsse_tracking_players "
    "(match_key BIGINT, period TINYINT, frame INTEGER, player_key BIGINT, team_key BIGINT, x_mm INTEGER)",
    "CREATE TABLE idsse_tracking_frames (match_key BIGINT, period TINYINT, frame INTEGER, ball_x_mm INTEGER)",
    "CREATE TABLE idsse_tracking_roster (match_key BIGINT, period TINYINT, player_key BIGINT, team_key BIGINT)",
    "CREATE TABLE idsse_match_information (match_key BIGINT, home_team_key BIGINT, kickoff TIMESTAMPTZ)",
    "CREATE TABLE idsse_persons (match_key BIGINT, player_key BIGINT, team_key BIGINT, is_keeper BOOLEAN)",
    "CREATE TABLE skillcorner_tracking_players "
    "(match_key BIGINT, period TINYINT, frame INTEGER, player_key BIGINT, team_key BIGINT, x_mm INTEGER)",
    "CREATE TABLE skillcorner_tracking_frames (match_key BIGINT, period TINYINT, frame INTEGER, ball_x_mm INTEGER)",
    "CREATE TABLE ops_canonical_pointers (entity VARCHAR, record_key BIGINT, canonical_key BIGINT)",
    "CREATE TABLE ops_matches (match_key BIGINT, provider VARCHAR, visibility VARCHAR)",
    "CREATE TABLE spadl_actions (canonical_match_key BIGINT, match_key BIGINT, period_id INTEGER, action_id INTEGER)",
    "CREATE TABLE pitch_control_values (canonical_match_key BIGINT, _source_hash VARCHAR)",
)
# Each view names `main.<relation>`, as the views of dbt do in the lake.
SMALL_LAKE_VIEWS: Final[tuple[str, ...]] = (
    "CREATE VIEW stg_idsse__tracking_players AS "
    "SELECT p.match_key, p.period, p.frame, p.player_key, r.team_key, p.x_mm FROM main.idsse_tracking_players AS p "
    "LEFT JOIN main.idsse_tracking_roster AS r "
    "ON r.match_key = p.match_key AND r.period = p.period AND r.player_key = p.player_key",
    "CREATE VIEW stg_skillcorner__tracking_players AS "
    "SELECT match_key, period, frame, player_key, team_key, x_mm FROM main.skillcorner_tracking_players",
    "CREATE VIEW tracking_cross_provider AS WITH core AS ("
    "SELECT 'idsse' AS provider, * FROM main.stg_idsse__tracking_players UNION ALL "
    "SELECT 'skillcorner' AS provider, * FROM main.stg_skillcorner__tracking_players) "
    "SELECT coalesce(k.canonical_key, c.match_key) AS canonical_match_key, c.* FROM core AS c "
    "LEFT JOIN main.ops_canonical_pointers AS k ON k.entity = 'match' AND k.record_key = c.match_key",
    "CREATE VIEW fct_tracking_frames AS SELECT canonical_match_key, match_key, provider, period, frame, "
    "player_key AS canonical_player_key, team_key AS canonical_team_key, x_mm FROM main.tracking_cross_provider",
    "CREATE VIEW fct_tracking_ball AS WITH ball AS ("
    "SELECT match_key, period, frame, ball_x_mm FROM main.idsse_tracking_frames UNION ALL "
    "SELECT match_key, period, frame, ball_x_mm FROM main.skillcorner_tracking_frames) "
    "SELECT coalesce(k.canonical_key, b.match_key) AS canonical_match_key, b.* FROM ball AS b "
    "LEFT JOIN main.ops_canonical_pointers AS k ON k.entity = 'match' AND k.record_key = b.match_key",
    "CREATE VIEW fct_match_params AS "
    "SELECT coalesce(k.canonical_key, m.match_key) AS canonical_match_key, 'idsse' AS provider, m.home_team_key, "
    "m.kickoff FROM main.idsse_match_information AS m "
    "LEFT JOIN main.ops_canonical_pointers AS k ON k.entity = 'match' AND k.record_key = m.match_key",
    "CREATE VIEW fct_roster_gk AS "
    "SELECT coalesce(k.canonical_key, r.match_key) AS canonical_match_key, r.team_key AS canonical_team_key, "
    "r.player_key AS canonical_player_key FROM main.idsse_persons AS r "
    "LEFT JOIN main.ops_canonical_pointers AS k ON k.entity = 'match' AND k.record_key = r.match_key "
    "WHERE r.is_keeper",
    "CREATE VIEW stg__spadl_actions AS SELECT canonical_match_key, period_id, action_id FROM main.spadl_actions",
    "CREATE VIEW fct_actions AS SELECT canonical_match_key, period_id, action_id FROM main.stg__spadl_actions",
)
#: The two teams of each match of the small lake.
SMALL_HOME, SMALL_AWAY = 100, 200
#: The CPU model of a scripted result.
TEST_CPU: Final = "AMD EPYC 7R13"


def small_lake() -> duckdb.DuckDBPyConnection:
    """An in-memory lake with the tables and the views of `SMALL_LAKE_TABLES` and `SMALL_LAKE_VIEWS`, and no row: the
    form of the real lake, so the declared reads, the view closure and the bundle work on it. `lake` is the current
    database. The caller closes the connection."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS lake")
    conn.execute("USE lake")
    for statement in (*SMALL_LAKE_TABLES, *SMALL_LAKE_VIEWS):
        conn.execute(statement)
    return conn


def add_small_match(
    conn: duckdb.DuckDBPyConnection,
    key: int,
    *,
    frames: int = 2,
    periods: Sequence[int] = (1, 2),
    actions: Sequence[int] = (1, 2),
    whole: bool = False,
) -> None:
    """One IDSSE match of the small lake. Each period has `frames` frames with the keeper of each team and one ball
    row, so the match has `2 * frames` player rows in each period. `actions` gives the period of each action. With
    `whole`, one ball row has no period: the match then goes as one whole-match unit (spec D6 condition 5)."""
    conn.execute("INSERT INTO ops_matches VALUES (?, 'idsse', 'public')", [key])
    conn.execute("INSERT INTO idsse_match_information VALUES (?, ?, '2026-08-01 18:30:00+00')", [key, SMALL_HOME])
    for player, team in ((1, SMALL_HOME), (11, SMALL_AWAY)):
        conn.execute("INSERT INTO idsse_persons VALUES (?, ?, ?, true)", [key, player, team])
        for period in periods:
            conn.execute("INSERT INTO idsse_tracking_roster VALUES (?, ?, ?, ?)", [key, period, player, team])
    for period in periods:
        for frame in range(frames):
            conn.execute("INSERT INTO idsse_tracking_frames VALUES (?, ?, ?, ?)", [key, period, frame, frame])
            for player in (1, 11):
                conn.execute(
                    "INSERT INTO idsse_tracking_players VALUES (?, ?, ?, ?, NULL, ?)",
                    [key, period, frame, player, key + 10 * period + frame],
                )
    if whole:
        conn.execute("INSERT INTO idsse_tracking_frames VALUES (?, NULL, 9, 9)", [key])
    for action, period in enumerate(actions):
        conn.execute("INSERT INTO spadl_actions VALUES (?, ?, ?, ?)", [key, key, period, action])


class FakeTime:
    """The clock and the sleep of a fan-out in a test. `sleep` adds its seconds to the clock, keeps them in
    `sleeps`, and then calls `on_sleep` with the number of the sleep (from 1): a test ends a job there."""

    def __init__(self, start: datetime = CLOCK) -> None:
        self.start = start
        self.seconds = 0.0
        self.sleeps: list[float] = []
        self.on_sleep: Callable[[int], None] | None = None

    def clock(self) -> float:
        return self.seconds

    def now(self) -> datetime:
        """The time of the control: the start plus the seconds of the clock."""
        return self.start + timedelta(seconds=self.seconds)

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.seconds += seconds
        if self.on_sleep is not None:
            self.on_sleep(len(self.sleeps))


def synthetic_rows(
    schema: pa.Schema, match_key: int, period: int | None, *, rows: int = 2, fraction: float = 0.5
) -> pa.Table:
    """Rows of a card for one unit of a match, with the columns of the card: the match key, the period in each other
    whole-number column, `fraction` in each float column, and fixed values in the others."""

    def values(field: pa.Field[Any]) -> list[Any]:
        if field.name == "canonical_match_key":
            return [match_key] * rows
        if pa.types.is_integer(field.type):
            return [period or 0] * rows
        if pa.types.is_floating(field.type):
            return [fraction] * rows
        if pa.types.is_boolean(field.type):
            return [True] * rows
        return ["x"] * rows

    return pa.table({field.name: pa.array(values(field), field.type) for field in schema}, schema=schema)


def write_results(
    store: FolderStore,
    job: JobFile,
    job_id: str,
    schemas: Mapping[str, pa.Schema],
    *,
    outcome: str | Callable[[JobUnit, str], str | None] = "rows",
    cpu_model: str = TEST_CPU,
    fraction: float = 0.5,
    key: Callable[[JobUnit, str], str] | None = None,
    rows: Callable[[JobUnit, str], pa.Table] | None = None,
) -> list[str]:
    """Write the result of each card of each unit of a job into the folder of the store, as a worker does: the rows
    file when the card has rows, then the manifest. It gives the path of each manifest. The files are not written
    through `store.put`, so `store.calls` holds the calls of the coordinator only.

    `outcome` is one outcome for each result, or a function of the unit and the card; None from it writes no result
    for that card (a lost unit). `schemas` gives the output schema of each card. `key` gives another key than that
    of the job file. `rows` gives the rows of a card of a unit in place of the synthetic rows."""
    written: list[str] = []
    for unit in job.units:
        for card in unit.cards:
            chosen = outcome if isinstance(outcome, str) else outcome(unit, card)
            if chosen is None:
                continue
            data = None
            table = None
            if chosen == "rows":
                table = (
                    rows(unit, card)
                    if rows is not None
                    else synthetic_rows(schemas[card], unit.match_key, unit.period, fraction=fraction)
                )
                data = write_parquet_bytes(table)
            manifest = ResultManifest(
                key=key(unit, card) if key is not None else job.match(unit.match_key).keys[card],
                code_id=job.code_id,
                card=card,
                match_key=unit.match_key,
                unit=job.unit_of(unit).name,
                attempt=unit.attempt,
                job_id=job_id,
                outcome=cast("Any", chosen),
                error_type="ValueError" if chosen == "raised" else None,
                rows=table.num_rows if table is not None else 0,
                size=len(data) if data is not None else 0,
                sha256=hashlib.sha256(data).hexdigest() if data is not None else None,
                counts=(CountEntry(kind="input", reason="", items=4),),
                seconds={"check": 0.25, "build": 1.5, "score": 2.5},
                peak_bytes=123_000_000,
                cpu_model=cpu_model,
                library_versions={"numpy": "2.5.4"},
            )
            folder = result_under(
                job.result_root,
                result_prefix(
                    manifest.code_id, manifest.card, manifest.match_key, manifest.key, manifest.unit, manifest.attempt
                ),
            )
            target = store.root.joinpath(*folder.split("/"))
            target.mkdir(parents=True, exist_ok=True)
            if data is not None:
                (target / ROWS_NAME).write_bytes(data)
            (target / MANIFEST_NAME).write_bytes(manifest_bytes(manifest))
            written.append(folder + MANIFEST_NAME)
    return written


@dataclass
class _ScriptedJob:
    job_id: str
    request: JobRequest
    created_at: datetime
    stage: str = "running"
    end_class: EndClass | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None


class ScriptedExecutor:
    """An executor that starts no process (`delegate.ports.Executor`). A launched job runs until the test ends it
    (`end`), the fan-out cancels it, or the test makes the executor forget it (`forget`).

    `requests` holds each launch request, `cancelled` each cancelled job id, and `calls` each call as its name and
    its job id. `others` holds the active jobs of other programs and of other runs. `raises` names a method that
    raises: an exception, or a function of the argument of the call that gives an exception or None. `time` gives
    the times of a job; `hold` leaves each new job in the stage `waiting`.
    """

    def __init__(
        self,
        store: FolderStore,
        *,
        time: FakeTime | None = None,
        others: Sequence[JobState] = (),
        storage_used: int = 0,
        hold: bool = False,
    ) -> None:
        self.store = store
        self.time = time if time is not None else FakeTime()
        self.others: list[JobState] = list(others)
        self.storage_used = storage_used
        self.hold = hold
        self.requests: list[JobRequest] = []
        self.cancelled: list[str] = []
        self.calls: list[tuple[str, str]] = []
        self.raises: dict[str, BaseException | Callable[[Any], BaseException | None]] = {}
        self._jobs: dict[str, _ScriptedJob] = {}

    def _raise(self, name: str, argument: Any) -> None:
        found = self.raises.get(name)
        error = found(argument) if callable(found) else found
        if error is not None:
            raise error

    def job_file(self, job_id: str) -> JobFile:
        """The job file of a launched job, read from the folder of the store."""
        path = self._jobs[job_id].request.job_file
        return JobFile.model_validate_json(self.store.root.joinpath(*path.split("/")).read_bytes())

    def job_ids(self) -> list[str]:
        return list(self._jobs)

    def end(self, job_id: str, end_class: EndClass = "completed") -> None:
        """End a job that runs or waits. A job that never started (`not_scheduled`) has no start time."""
        job = self._jobs[job_id]
        if job.stage == "ended":
            return
        job.stage, job.end_class, job.ended_at = "ended", end_class, self.time.now()

    def forget(self, job_id: str) -> None:
        """The executor does not know the job any more: `state` gives None."""
        del self._jobs[job_id]

    def launch(self, request: JobRequest) -> str:
        self._raise("launch", request)
        self.requests.append(request)
        job_id = f"job-{len(self.requests)}"
        now = self.time.now()
        job = _ScriptedJob(job_id, request, now)
        if self.hold:
            job.stage = "waiting"
        else:
            job.started_at = now
        self._jobs[job_id] = job
        self.calls.append(("launch", job_id))
        return job_id

    def _state(self, job: _ScriptedJob) -> JobState:
        return JobState(
            job_id=job.job_id,
            stage=cast("Any", job.stage),
            end_class=job.end_class,
            labels=dict(job.request.labels),
            created_at=job.created_at,
            started_at=job.started_at,
            ended_at=job.ended_at,
        )

    def state(self, job_id: str) -> JobState | None:
        self.calls.append(("state", job_id))
        self._raise("state", job_id)
        for other in self.others:
            if other.job_id == job_id:
                return other
        job = self._jobs.get(job_id)
        return None if job is None else self._state(job)

    def cancel(self, job_id: str) -> None:
        self.calls.append(("cancel", job_id))
        self.cancelled.append(job_id)
        self._raise("cancel", job_id)
        for index, other in enumerate(self.others):
            if other.job_id == job_id and other.stage != "ended":
                self.others[index] = JobState(
                    job_id, "ended", "cancelled", other.labels, other.created_at, other.started_at, self.time.now()
                )
        if job_id in self._jobs:
            self.end(job_id, "cancelled")

    def active(self) -> Sequence[JobState]:
        self.calls.append(("active", ""))
        self._raise("active", None)
        own = [self._state(job) for job in self._jobs.values() if job.stage != "ended"]
        return [*own, *(other for other in self.others if other.stage != "ended")]

    def storage_used_bytes(self) -> int:
        self.calls.append(("storage_used_bytes", ""))
        self._raise("storage_used_bytes", None)
        return self.storage_used


def units_of(conn: duckdb.DuckDBPyConnection, entry: StepEntry, plan: MatchPlan) -> tuple[Unit, ...]:
    """The units of the stale cards of one match, from one read of its facts."""
    return match_units(entry, plan, period_facts(conn, plan))
