"""The run-written observability object (spec §7.2; plan Task 2).

One `TaskRow` per run step, written by the run only (never the web app, OBS-B32), read by the Ops pages. It is a
small per-run object outside the DuckLake catalog, like `runs/progress.py`. The OTel exporter in `telemetry_export.py`
turns finished spans into rows and hands them to a `SpanSink`; `ObservabilityWriter` is the sink that persists them.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from itertools import pairwise
from pathlib import Path
from typing import Any, Final, Protocol, cast, runtime_checkable

from lakehouse.logging import active_masker, record_to_payload
from lakehouse.platform_info import HF_JOB_CONTEXT, HF_JOBS, LOCAL, platform_of_context
from lakehouse.storage.base import Root

__all__ = [
    "LOG_FLUSH_INTERVAL_SECONDS",
    "RATES_USD_PER_HOUR",
    "RATE_TABLE_DATE",
    "RUN_LAYER_ORDER",
    "DependencyView",
    "InMemorySink",
    "JobSpend",
    "JobSpendUnknownError",
    "LogRecord",
    "ObservabilityWriter",
    "SpanSink",
    "TaskRow",
    "collect_logs",
    "dbt_manifest_key",
    "dbt_model_dag",
    "dependency_view",
    "log_object_key",
    "observability_key",
    "platform_rate",
    "read_logs",
    "read_task_rows",
    "retry_failed_writes",
    "row_visibility",
    "run_cost",
    "telemetry_write_failures",
    "write_task_rows",
]

# The run-step layers in execution order (cycle 1 §17.2). The dbt step contains the silver→gold sub-DAG (§7.4).
RUN_LAYER_ORDER: Final = ("bronze", "resolution", "dbt")

# The one rate table: USD per hour by (platform, instance type). HF Jobs prices, cycle 1 §22.2, dated 2026-10-26.
# The run's spend and the card cost read the same row (telemetry spec B12). A `local` run is free on every machine,
# so it has no row. A rate that is not known is a visible error, never a silent 0 (§7.3).
RATES_USD_PER_HOUR: Final[dict[tuple[str, str], float]] = {
    (HF_JOBS, "cpu-basic"): 0.01,
    (HF_JOBS, "cpu-upgrade"): 0.03,
}
RATE_TABLE_DATE: Final = "2026-10-26"


@dataclass(frozen=True)
class JobSpend:
    """The spend of the jobs that one run launched for the compute delegation (delegation spec D17), by the rates of
    the table above. `final` is False while a job has no recorded run time: `usd` is then the most that the jobs can
    cost, and a reader shows it as "at most". `delegate/report.py` has the one SQL text that gives it."""

    usd: float
    final: bool
    jobs: int  # the jobs that the run launched


class JobSpendUnknownError(ValueError):
    """A job of a run has no spend: its row has no rate or no timeout. A read of the job spend raises it, so a
    spend that is not known is never shown as 0 and never as a sum of the other jobs. A page that shows the spend
    of a run catches this class only, and says in words that the spend is not known."""


#: The values of the run span's `execution_context` that a run can have a spend for (ADR-012).
_PRICED_CONTEXTS: Final = (LOCAL, HF_JOB_CONTEXT)


def platform_rate(platform: str, instance_type: str | None) -> tuple[float | None, str | None]:
    """The rate in USD per hour for a platform and an instance type: `(rate, None)`, or `(None, <error>)` for a
    platform or an instance type that the table does not hold. `local` is free."""
    if platform == LOCAL:
        return (0.0, None)
    if not any(name == platform for name, _instance in RATES_USD_PER_HOUR):
        return (None, f"unknown platform {platform!r} (not in the rate table dated {RATE_TABLE_DATE})")
    if instance_type is None:
        return (None, f"missing instance type for an {platform} run")
    rate = RATES_USD_PER_HOUR.get((platform, instance_type))
    if rate is None:
        problem = f"unknown instance type {instance_type!r} on {platform}"
        return (None, f"{problem} (not in the rate table dated {RATE_TABLE_DATE})")
    return (rate, None)


def run_cost(
    execution_context: str | None, flavour: str | None, duration_hours: float
) -> tuple[float | None, str | None]:
    """The run's spend (spec §7.3). A local run is free; an HF Job costs the rate of its flavour times
    `duration_hours`. A missing or unknown `execution_context` or `flavour` returns `(None, <error>)` — never a silent
    0 (OBS-B16). This function does not default a missing context: the platform resolver of the run gives every run a
    context, `local` by default (OBS-B24 as amended by the owner's ruling of 2026-11-24, ADR-012; observability spec
    §7.3). The rate is that of `platform_rate` for the platform that the context names: the rate of a platform and an
    instance type has one home (telemetry spec O6). The messages keep the words of the run span
    (`execution_context`, `flavour`)."""
    if execution_context not in _PRICED_CONTEXTS:
        return (None, f"missing or unknown execution_context {execution_context!r}")
    platform = platform_of_context(execution_context)
    if platform != LOCAL and flavour is None:
        return (None, f"missing flavour for an {execution_context} run")
    rate, _problem = platform_rate(platform, flavour)
    if rate is None:
        return (None, f"unknown flavour {flavour!r} (not in the rate table dated {RATE_TABLE_DATE})")
    return (round(rate * duration_hours, 6), None)


@dataclass(frozen=True)
class TaskRow:
    """One run step. `cost_usd`/`cost_error`/`execution_context`/`flavour` carry the run-level spend (plan Task 3);
    `visibility` is `public`, `private` or `None` (a run-level step), and §6.4 never shows `None`/`private` to anon."""

    run_id: str
    task: str
    parent_task: str | None
    layer: str | None
    started_at: str
    duration_seconds: float
    row_count: int | None
    state: str
    visibility: str | None
    execution_context: str | None
    flavour: str | None
    cost_usd: float | None
    cost_error: str | None
    #: The class name of the error that ended the step, and (the run span) its masked message (local-install spec
    #: §6.1). The defaults keep the observability objects of older runs readable.
    error_type: str | None = None
    error: str | None = None


def row_visibility(module_id: str | None, match_private: bool | None) -> str | None:
    """A step's visibility (spec §7.2, OBS-B22 / D2-SPEC-07). A step touching any private match is `private`; a
    module-level step (no match) of a `*_pining` module is `private` because pining modules mix public and private
    entries (cycle 1 §9); a public direct module is `public`; a run-level step with no module is `None`."""
    if match_private:
        return "private"
    if module_id is None:
        return None
    return "private" if module_id.endswith("_pining") else "public"


class _Store(Protocol):
    """The slice of `Storage` the writer and readers need (both the real `Storage` and a test fake satisfy it). It
    uses `get`, the real `Storage` method, not `read`."""

    def put(self, root: Root, key: str, data: bytes | Path) -> None: ...
    def get(self, root: Root, key: str) -> bytes: ...


def observability_key(run_id: str) -> str:
    return f"runs/observability/{run_id}.json"


def write_task_rows(storage: _Store, run_id: str, rows: list[TaskRow]) -> None:
    """Write the run's task rows to its observability object (overwrites; the full set each time, as the span
    processor exports incrementally)."""
    data = json.dumps([asdict(row) for row in rows]).encode("utf-8")
    storage.put("lake", observability_key(run_id), data)


def read_task_rows(storage: _Store, run_id: str) -> list[TaskRow]:
    try:
        raw = storage.get("lake", observability_key(run_id))
    except (KeyError, OSError):
        return []  # a run with no observability object yet (older runs, or before the first step)
    records: list[dict[str, object]] = json.loads(raw)
    return [TaskRow(**record) for record in records]  # type: ignore[arg-type] - json gives the row's own fields


@runtime_checkable
class SpanSink(Protocol):
    """Where the exporter sends the rows it builds from finished spans."""

    def export(self, rows: list[TaskRow]) -> None: ...


class InMemorySink:
    """A `SpanSink` that keeps the rows in memory (tests, and the clean-extension swap of plan Task 11)."""

    def __init__(self) -> None:
        self.rows: list[TaskRow] = []

    def export(self, rows: list[TaskRow]) -> None:
        self.rows.extend(rows)


def _cause(exc: BaseException) -> str:
    """The cause of a failed write of a per-run object, for the run's warning and its log line: the error's type and
    text. The stdout masker is applied, as for every field of a collected log line."""
    text = f"{type(exc).__name__}: {exc}"
    masker = active_masker()
    return masker.mask_text(text) if masker is not None else text


class ObservabilityWriter:
    """A `SpanSink` that persists the rows to the run's observability object. Invoked only from the run entrypoint
    (never the web app, OBS-B32); it buffers the run's rows and rewrites the object on each export.

    A write that fails never fails the run (telemetry spec B9). Its cause is kept in `write_error` and the rows stay,
    so the next export writes them with its own. A good write clears the cause. The run asks for it
    (`telemetry_write_failures`) and records the warning."""

    def __init__(self, storage: _Store, run_id: str) -> None:
        self._storage = storage
        self._run_id = run_id
        self._rows: list[TaskRow] = []
        self.write_error: str | None = None  # the cause of the last write, when that write failed

    @property
    def write_failed(self) -> bool:
        """Whether the last write of the object failed."""
        return self.write_error is not None

    def export(self, rows: list[TaskRow]) -> None:
        self._rows.extend(rows)
        try:
            write_task_rows(self._storage, self._run_id, self._rows)
        except Exception as exc:  # noqa: BLE001 - telemetry never fails a run; the run records the cause (spec B9)
            self.write_error = _cause(exc)
            return
        self.write_error = None


def dbt_manifest_key(run_id: str) -> str:
    """Where the run retains dbt's `manifest.json`, beside its `run_results.json` (spec §21). `runs/dbt.py` writes
    it here; `dependency_view` reads it, so the DAG logic stays in this module and never imports `lakehouse.runs`."""
    return f"runs/dbt/{run_id}/manifest.json"


def _dag_from_manifest(manifest: Mapping[str, Any]) -> list[tuple[str, str]]:
    """The model→model edges of a dbt manifest: a staging (silver) model feeding a mart (gold) model (§7.4)."""
    nodes = cast("Mapping[str, Mapping[str, Any]]", manifest.get("nodes", {}))
    model_names = {uid: str(node["name"]) for uid, node in nodes.items() if node.get("resource_type") == "model"}
    edges: set[tuple[str, str]] = set()
    for uid, node in nodes.items():
        if uid not in model_names:
            continue
        for dep in node.get("depends_on", {}).get("nodes", []):
            if dep in model_names:
                edges.add((model_names[dep], model_names[uid]))
    return sorted(edges)


def dbt_model_dag(manifest_path: Path) -> list[tuple[str, str]]:
    """The silver→gold edges parsed from a dbt `manifest.json` on disk (spec §7.4, plan Task 4)."""
    return _dag_from_manifest(json.loads(Path(manifest_path).read_text(encoding="utf-8")))


@dataclass(frozen=True)
class DependencyView:
    """A run's inter-layer dependencies (spec §7.4). `run_edges` are the consecutive run-step layers in execution
    order (`bronze → resolution → dbt`); `dbt_edges` is the dbt step's silver→gold sub-DAG; `note` carries a visible
    reason when the sub-DAG is empty (no dbt step, or no manifest retained) instead of a crash."""

    run_edges: list[tuple[str, str]]
    dbt_edges: list[tuple[str, str]]
    note: str | None


def dependency_view(storage: _Store, run_id: str) -> DependencyView:
    """Build the run's dependency view from its task rows and retained dbt manifest. An absent manifest gives an
    empty `dbt_edges` and a visible `note` (Review Focus 5), never a crash."""
    rows = read_task_rows(storage, run_id)
    present = [layer for layer in RUN_LAYER_ORDER if any(row.layer == layer for row in rows)]
    run_edges = list(pairwise(present))
    try:
        raw = storage.get("lake", dbt_manifest_key(run_id))
    except (KeyError, OSError):
        return DependencyView(run_edges=run_edges, dbt_edges=[], note="no dbt manifest retained for this run")
    return DependencyView(run_edges=run_edges, dbt_edges=_dag_from_manifest(json.loads(raw)), note=None)


_LOG_KNOWN_FIELDS: Final[frozenset[str]] = frozenset(
    {"ts", "level", "logger", "msg", "trace_id", "span_id", "visibility"}
)


def log_object_key(run_id: str) -> str:
    """Where the run's collected log copy lives, one object per run in the §7.2 run-written object family (spec §9)."""
    return f"runs/logs/{run_id}.json"


@dataclass(frozen=True)
class LogRecord:
    """One collected log line (spec §9). `trace_id`/`span_id` correlate to the span (present only with the SDK on);
    `visibility` lets a later public view redact private-match records (§12); `extra` holds every other field."""

    ts: str
    level: str
    logger: str
    msg: str
    trace_id: str | None
    span_id: str | None
    visibility: str | None
    extra: dict[str, Any]


def _log_visibility(record: logging.LogRecord) -> str | None:
    """The record's visibility from its step's `module_id` (spec §9). Match-level privacy is set by the run in
    Task 10, as for the span exporter; a record with no module is run-level (`None`)."""
    module_id = getattr(record, "module_id", None)
    return row_visibility(module_id if isinstance(module_id, str) else None, None)


#: Inside the compute match loop, a tick writes the log object when its oldest held line is older than this
#: (telemetry spec B8). Measured on the Mac lake on 2026-11-26: the log object of a run held 826 to 928 records
#: (318 to 356 kB), and one write of it took 1.9 ms on local disk (13.5 ms for 9280 records, 61.5 ms for 46 400).
#: With 30 s a compute loop of 3.4 hours makes at most about 410 writes beside its publishes, where a write for each
#: line made one for each match visit. A viewer of a live run waits at most this long for a line of the loop. On an
#: HF lake a write is one upload of the object, so the bound on the number of writes is what matters there.
LOG_FLUSH_INTERVAL_SECONDS: Final = 30.0

#: The record that the standard library's error report of a handler names when a write of HELD lines fails. A tick,
#: a publish and the loop's end have no line of their own.
_HELD_WRITE: Final = logging.makeLogRecord({"name": __name__, "msg": "write of the held lines of the run's log object"})


class _LogCollector(logging.Handler):
    """A log handler that collects a masked copy of every record into the run's log object (spec §9). The stdout
    masker is applied to **every** field, not only the message, so a secret in an extra field or a traceback never
    reaches the object or the viewer (Reviewer B OBS-B02).

    A write holds the whole object. Outside the compute match loop each line is written when it arrives: no tick
    comes there, and a long step can follow a line. Inside the loop (`hold` to `end_hold`) a line waits. A tick of the
    loop writes the object when its oldest held line is older than `LOG_FLUSH_INTERVAL_SECONDS`. A catalog publish
    writes the held lines first (`write_held`), and so does the loop's end. So a loop over N matches makes a number
    of writes that depends on its duration, not on N (telemetry spec B8). Every write runs under the handler's own
    lock, so two writes cannot overlap and a later write never loses a line.

    A write that fails never raises out of the handler, and it is reported as the standard library reports the error
    of a handler (`handleError`: a traceback on stderr). Its cause is kept in `write_error` and the lines stay, so
    the next write holds them. A good write clears the cause (telemetry spec B9). The handler never logs from inside
    itself: the run asks for the cause (`telemetry_write_failures`) and records the warning on its own thread.

    It is the `LogHolder` of `lakehouse.telemetry`. The end of a hold is `end_hold`, because `release` is the lock
    method of `logging.Handler`."""

    def __init__(self, storage: _Store, run_id: str, *, clock: Callable[[], float] = time.monotonic) -> None:
        super().__init__()
        self._storage = storage
        self._run_id = run_id
        self._clock = clock
        self._records: list[dict[str, Any]] = []
        self._holding = False
        self._oldest_held: float | None = None  # when the oldest line arrived that no write holds yet
        self.write_error: str | None = None  # the cause of the last write, when that write failed

    @property
    def write_failed(self) -> bool:
        """Whether the last write of the object failed."""
        return self.write_error is not None

    def emit(self, record: logging.LogRecord) -> None:
        try:
            payload = record_to_payload(record)
            payload["visibility"] = _log_visibility(record)
            masker = active_masker()
            if masker is not None:
                payload = {
                    key: (masker.mask_text(value) if isinstance(value, str) else value)
                    for key, value in payload.items()
                }
            self._records.append(payload)
            if self._holding:
                if self._oldest_held is None:
                    self._oldest_held = self._clock()
                return
            self._write()
        except Exception:  # noqa: BLE001 - a logging handler must never raise from emit (JsonLineHandler's contract)
            self.handleError(record)

    def hold(self) -> None:
        """The compute match loop starts: hold the lines from here on."""
        with self._locked():
            self._holding = True

    def end_hold(self) -> None:
        """The compute match loop ends: write the held lines. A later line is written when it arrives."""
        with self._locked():
            self._holding = False
            self._write_held()

    def tick(self) -> None:
        """The loop's regular call: write the held lines when the oldest one is older than the interval."""
        with self._locked():
            waiting = self._oldest_held
            if waiting is None or self._clock() - waiting < LOG_FLUSH_INTERVAL_SECONDS:
                return
            self._write_held()
            if self.write_failed:
                # While the bucket does not answer, a tick asks it once for an interval, not at every stop check.
                self._oldest_held = self._clock()

    def write_held(self) -> None:
        """A catalog publish is next: write the held lines first, so each visit that the published version shows has
        its lines in the object."""
        with self._locked():
            self._write_held()

    @contextmanager
    def _locked(self) -> Generator[None, None, None]:
        """The handler's own lock: the one that `handle` holds around `emit`."""
        self.acquire()
        try:
            yield
        finally:
            self.release()

    def _write_held(self) -> None:
        """Write the object when a line waits or the last write failed. It never raises: a failed write of the log
        object must not stop the loop or the publish that asked for it."""
        if self._oldest_held is None and not self.write_failed:
            return
        try:
            self._write()
        except Exception:  # noqa: BLE001 - never out of a handler; `_write` kept the cause for the run (spec B9)
            self.handleError(_HELD_WRITE)

    def _write(self) -> None:
        """One write of the whole object. The caller holds the handler's lock."""
        try:
            data = json.dumps(self._records, default=str).encode("utf-8")
            self._storage.put("lake", log_object_key(self._run_id), data)
        except Exception as exc:
            self.write_error = _cause(exc)
            raise
        self.write_error = None
        self._oldest_held = None


def collect_logs(storage: _Store, run_id: str, *, clock: Callable[[], float] = time.monotonic) -> _LogCollector:
    """A logging handler that persists a masked, trace-correlated copy of the run's logs to its log object. The run
    adds it to the `lakehouse` logger (plan Task 10); `read_logs` reads it back. `clock` times the held lines of the
    compute match loop (telemetry spec B8)."""
    return _LogCollector(storage, run_id, clock=clock)


def telemetry_write_failures(collector: _LogCollector, writer: ObservabilityWriter) -> dict[str, str]:
    """The per-run objects whose last write failed, each with its cause: `log` (the collector of `collect_logs`) and
    `steps` (the writer). The run records one `telemetry_failed` warning for each (telemetry spec B9)."""
    failed: dict[str, str] = {}
    if collector.write_error is not None:
        failed["log"] = collector.write_error
    if writer.write_error is not None:
        failed["steps"] = writer.write_error
    return failed


def retry_failed_writes(collector: _LogCollector, writer: ObservabilityWriter) -> dict[str, str]:
    """The run end: one more write of each per-run object whose last write failed (telemetry spec B9). It returns
    what still fails, as `telemetry_write_failures` does. An object whose last write was good is not written."""
    if collector.write_failed:
        collector.write_held()
    if writer.write_failed:
        writer.export([])
    return telemetry_write_failures(collector, writer)


def read_logs(
    storage: _Store,
    run_id: str,
    limit: int,
    level: str | None = None,
    text: str | None = None,
    span_id: str | None = None,
) -> list[LogRecord]:
    """The run's most recent `limit` collected records, newest first, filtered by `level` (exact), `text`
    (substring over the message and logger name) and `span_id` (exact: the lines of one span, for example of one
    match visit). A missing log object returns no records (spec §9)."""
    try:
        raw = storage.get("lake", log_object_key(run_id))
    except (KeyError, OSError):
        return []
    records = cast("list[dict[str, Any]]", json.loads(raw))
    needle = text.lower() if text is not None else None
    out: list[LogRecord] = []
    for record in reversed(records):
        if level is not None and record.get("level") != level:
            continue
        if span_id is not None and record.get("span_id") != span_id:
            continue
        if needle is not None and needle not in f"{record.get('msg', '')} {record.get('logger', '')}".lower():
            continue
        out.append(_to_log_record(record))
        if len(out) >= limit:
            break
    return out


def _to_log_record(record: Mapping[str, Any]) -> LogRecord:
    return LogRecord(
        ts=str(record.get("ts", "")),
        level=str(record.get("level", "")),
        logger=str(record.get("logger", "")),
        msg=str(record.get("msg", "")),
        trace_id=record.get("trace_id"),
        span_id=record.get("span_id"),
        visibility=record.get("visibility"),
        extra={key: value for key, value in record.items() if key not in _LOG_KNOWN_FIELDS},
    )
