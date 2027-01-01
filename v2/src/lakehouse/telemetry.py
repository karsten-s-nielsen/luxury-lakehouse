"""The OpenTelemetry API seam (spec §21, ADR-009; telemetry spec B6).

Cycle 1 calls only the OpenTelemetry API. Without an SDK every call is a no-op. Span, event, metric, attribute and
resource attribute names are stable once chosen: add a name here before any code uses it, and never rename one.

A step opens its span with `step_span`, which also writes the step's JSON log line (source, row or byte count, elapsed
time, status). A unit of work that has its own log line already opens `unit_span`: the same span, and no log line. A
unit that another tool timed (a dbt model) is recorded with `record_span`, which takes its start and its end. The
object that the two span functions give takes span events (`event`) and the failure of a unit whose code caught the
error itself (`fail`). `count_items` adds to the one counter.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import AbstractContextManager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final, Literal, Protocol, get_args

from opentelemetry import metrics, trace
from opentelemetry.trace import StatusCode

if TYPE_CHECKING:
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

SpanName = Literal[
    "lakehouse.run",
    "lakehouse.run.lease",
    "lakehouse.run.config",
    "lakehouse.run.visibility_check",
    "lakehouse.run.list",
    "lakehouse.run.fetch",
    "lakehouse.run.archive",
    "lakehouse.run.parse",
    "lakehouse.run.write",
    "lakehouse.run.move",
    "lakehouse.run.move_batch",
    "lakehouse.run.commit",
    "lakehouse.run.resolve",
    "lakehouse.run.dbt",
    "lakehouse.run.compute",
    "lakehouse.run.merge",
    "lakehouse.run.cleanup",
    "lakehouse.restore",
    "lakehouse.relocate",
    "lakehouse.sweep",
    "lakehouse.compute.step",
    "lakehouse.compute.match",
    "lakehouse.dbt.model",
    "lakehouse.delegate.fanout",
    "lakehouse.delegate.match",
    "lakehouse.delegate.jobs",
]
#: Span events (telemetry spec B3): the result of one card for one match, a count of items with a reason, and the
#: totals of one card for one step run. The three events of a fan-out (delegation spec D17): where the rows of one
#: card of one match came from, one unit result that the run read, and one row of a job.
EventName = Literal[
    "lakehouse.compute.result",
    "lakehouse.compute.count",
    "lakehouse.compute.summary",
    "lakehouse.delegate.source",
    "lakehouse.delegate.unit",
    "lakehouse.delegate.job",
]
#: Metrics (telemetry spec B1): one counter of items by card, kind and reason.
MetricName = Literal["lakehouse.compute.items"]
AttributeName = Literal[
    "lakehouse.run_id",
    "lakehouse.trigger",
    "lakehouse.module_id",
    "lakehouse.provider",
    "lakehouse.channel",
    "lakehouse.match_key",
    "lakehouse.rows",
    "lakehouse.bytes",
    "lakehouse.catalog_seq",
    "lakehouse.lease_generation",
    "lakehouse.layer",
    "lakehouse.state",
    "lakehouse.execution_context",
    "lakehouse.flavour",
    "lakehouse.visibility",
    "lakehouse.card",
    "lakehouse.step",
    "lakehouse.model",
    "lakehouse.outcome",
    "lakehouse.kind",
    "lakehouse.reason",
    "lakehouse.items",
    "lakehouse.matches",
    "lakehouse.empty_matches",
    "lakehouse.failed_matches",
    "lakehouse.deferred_matches",
    "lakehouse.check_ms",
    "lakehouse.build_ms",
    "lakehouse.score_ms",
    "lakehouse.write_ms",
    "lakehouse.backend",
    "lakehouse.library_versions",
    "lakehouse.error_type",
    "lakehouse.error",
    "lakehouse.code_digest",
    "lakehouse.platform_source",
    # The columns of the four delegate tables that no name above holds (delegation spec D17): a fan-out row, a
    # source row, a unit row and a job row. A time is an ISO 8601 text, because an attribute holds no time.
    "lakehouse.delegate.code_id",
    "lakehouse.delegate.budget_seconds",
    "lakehouse.delegate.stale_matches",
    "lakehouse.delegate.job_matches",
    "lakehouse.delegate.units",
    "lakehouse.delegate.jobs",
    "lakehouse.delegate.served_matches",
    "lakehouse.delegate.compared_matches",
    "lakehouse.delegate.local_matches",
    "lakehouse.delegate.no_plan_matches",
    "lakehouse.delegate.plan_seconds",
    "lakehouse.delegate.stage_seconds",
    "lakehouse.delegate.wait_seconds",
    "lakehouse.delegate.uploaded_bytes",
    "lakehouse.delegate.comparisons",
    "lakehouse.delegate.largest_difference",
    "lakehouse.delegate.differences",
    "lakehouse.delegate.end_state",
    "lakehouse.delegate.source",
    "lakehouse.delegate.unit_seconds",
    "lakehouse.delegate.period",
    "lakehouse.delegate.attempt",
    "lakehouse.delegate.job_id",
    "lakehouse.delegate.check_seconds",
    "lakehouse.delegate.build_seconds",
    "lakehouse.delegate.score_seconds",
    "lakehouse.delegate.peak_bytes",
    "lakehouse.delegate.cpu_model",
    "lakehouse.delegate.row_kind",
    "lakehouse.delegate.launched_run_id",
    "lakehouse.delegate.flavor",
    "lakehouse.delegate.timeout_seconds",
    "lakehouse.delegate.created_at",
    "lakehouse.delegate.started_at",
    "lakehouse.delegate.ended_at",
    "lakehouse.delegate.end_class",
    "lakehouse.delegate.rate_usd_per_hour",
    "lakehouse.delegate.rate_table_date",
]
#: Attributes of the resource: the process that makes the telemetry (telemetry spec B12). `host.arch`,
#: `host.cpu.model.name` and `os.type` are standard OpenTelemetry names.
ResourceAttributeName = Literal[
    "service.name",
    "service.version",
    "lakehouse.platform",
    "lakehouse.platform_source",
    "lakehouse.instance_type",
    "lakehouse.cpu_count",
    "host.arch",
    "host.cpu.model.name",
    "os.type",
]
#: A float is for a time in seconds, a rate and a difference of a comparison (the delegate rows).
AttributeValue = str | int | float

SPAN_NAMES: Final[frozenset[str]] = frozenset(get_args(SpanName))
EVENT_NAMES: Final[frozenset[str]] = frozenset(get_args(EventName))
METRIC_NAMES: Final[frozenset[str]] = frozenset(get_args(MetricName))
ATTRIBUTE_NAMES: Final[frozenset[str]] = frozenset(get_args(AttributeName))
RESOURCE_ATTRIBUTE_NAMES: Final[frozenset[str]] = frozenset(get_args(ResourceAttributeName))
_PREFIX: Final = "lakehouse."
_ITEMS: Final[MetricName] = "lakehouse.compute.items"
_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)

tracer: Final[trace.Tracer] = trace.get_tracer("lakehouse")
meter: Final[metrics.Meter] = metrics.get_meter("lakehouse")

__all__ = [
    "ATTRIBUTE_NAMES",
    "EVENT_NAMES",
    "METRIC_NAMES",
    "RESOURCE_ATTRIBUTE_NAMES",
    "SPAN_NAMES",
    "AttributeName",
    "AttributeValue",
    "EventName",
    "LogHolder",
    "MetricName",
    "ResourceAttributeName",
    "SpanName",
    "Step",
    "TelemetryProviders",
    "count_items",
    "current_trace_ids",
    "held_log_lines",
    "hex_ids",
    "install_providers",
    "last_ok_step",
    "meter",
    "record_skipped",
    "record_span",
    "set_log_holder",
    "span_moment",
    "span_nanoseconds",
    "step_span",
    "tick",
    "tracer",
    "unit_span",
    "write_held_log_lines",
]


def current_trace_ids() -> tuple[str | None, str | None]:
    """The active span's `trace_id`/`span_id` as hex, or `(None, None)` when no SDK span is current (spec §7.1). With
    the API-only no-op provider the current span context is invalid, so logs carry the ids only when an SDK is on."""
    context = trace.get_current_span().get_span_context()
    if not context.is_valid:
        return (None, None)
    return hex_ids(context)


def hex_ids(context: trace.SpanContext) -> tuple[str, str]:
    """The trace id and the span id of a span context as hex text of a fixed length: 32 and 16 characters. It is the
    one form of the two ids in a log line, in a row of the per-run object and in a card row (telemetry spec O12)."""
    return (format(context.trace_id, "032x"), format(context.span_id, "016x"))


@dataclass
class TelemetryProviders:
    """The tracer, the meter and the item counter the run records to. `install_providers` sets them; the span
    functions and `count_items` read them. `off` is the cycle-1 no-op (the API without an SDK); `memory` keeps an
    in-memory span exporter for tests; `export` sends finished spans to the run's observability writer (plan Task 2).
    """

    tracer: trace.Tracer
    meter: metrics.Meter
    items: metrics.Counter
    span_exporter: InMemorySpanExporter | None = None


_NOOP_PROVIDERS: Final = TelemetryProviders(tracer=tracer, meter=meter, items=meter.create_counter(_ITEMS))
_providers: TelemetryProviders = _NOOP_PROVIDERS


def install_providers(
    mode: Literal["off", "memory", "export"],
    *,
    exporter: object | None = None,
    resource: Mapping[ResourceAttributeName, AttributeValue] | None = None,
    metric_reader: object | None = None,
) -> TelemetryProviders:
    """Install the telemetry providers for this process. `off` restores the cycle-1 no-op; `memory` records spans to
    an in-memory exporter (tests read `span_exporter`); `export` sends finished spans to `exporter` (a `SpanExporter`,
    the run's observability writer). It does not use the one-shot global `set_tracer_provider`, so a test can switch
    modes freely.

    `resource` names the process on every span and metric (telemetry spec B12); its names must be in
    `RESOURCE_ATTRIBUTE_NAMES`. The SDK adds the attributes of an operator's `OTEL_RESOURCE_ATTRIBUTES` to the
    resource, for a Collector. `metric_reader` (a `MetricReader`) is where the counter goes; with none, the counter
    keeps nothing."""
    global _providers
    given: dict[str, AttributeValue] = {str(name): value for name, value in (resource or {}).items()}
    unknown = sorted(set(given) - RESOURCE_ATTRIBUTE_NAMES)
    if unknown:
        raise ValueError(f"resource attribute names {unknown} are not in RESOURCE_ATTRIBUTE_NAMES")
    if mode == "off":
        _providers = _NOOP_PROVIDERS
        return _providers
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter as _InMemory

    described = Resource.create(given)
    tracer_provider = TracerProvider(resource=described)
    span_exporter: InMemorySpanExporter | None = None
    if mode == "memory":
        span_exporter = _InMemory()
        tracer_provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    else:  # export
        if exporter is None:
            raise ValueError("install_providers('export') needs an exporter")
        tracer_provider.add_span_processor(SimpleSpanProcessor(exporter))  # type: ignore[arg-type] - a SpanExporter
    readers = [] if metric_reader is None else [metric_reader]
    installed_meter = MeterProvider(resource=described, metric_readers=readers).get_meter("lakehouse")  # type: ignore[arg-type] - MetricReaders
    _providers = TelemetryProviders(
        tracer=tracer_provider.get_tracer("lakehouse"),
        meter=installed_meter,
        items=installed_meter.create_counter(_ITEMS),
        span_exporter=span_exporter,
    )
    return _providers


def record_skipped(
    name: SpanName, attributes: Mapping[AttributeName, AttributeValue] | None = None, *, log: logging.Logger
) -> None:
    """Record a step that did not run: a zero-duration span with `lakehouse.state="skipped"` and one JSON log line.
    A skipped step has no body, so this gives the `skipped` state a carrier (spec §7.1)."""
    if name not in SPAN_NAMES:
        raise ValueError(f"span name {name!r} is not in SPAN_NAMES")
    given = _checked((attributes or {}).items())
    with _providers.tracer.start_as_current_span(name, attributes={**given, "lakehouse.state": "skipped"}):
        pass
    _log_line(log, name, given, elapsed_ms=0, status="skipped", state="skipped")


def record_span(
    name: SpanName,
    attributes: Mapping[AttributeName, AttributeValue],
    *,
    start: datetime,
    end: datetime,
    log: logging.Logger,
) -> None:
    """Record a unit of work that another tool timed (a dbt model): a finished span from `start` to `end`, a child of
    the current span, and one JSON log line. A `lakehouse.state` of `failed` in `attributes` gives the span the error
    status and the log line the status `error`; any other given state is the line's status."""
    if name not in SPAN_NAMES:
        raise ValueError(f"span name {name!r} is not in SPAN_NAMES")
    given = _checked(attributes.items())
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("record_span needs a start and an end with a time zone")
    state = str(given.get("lakehouse.state", "ok"))
    span = _providers.tracer.start_span(name, attributes=given, start_time=_nanoseconds(start))
    if state == "failed":
        span.set_status(StatusCode.ERROR)
    span.end(end_time=_nanoseconds(end))
    elapsed_ms = (end - start) // timedelta(milliseconds=1)
    _log_line(log, name, given, elapsed_ms=elapsed_ms, status="error" if state == "failed" else state)


def count_items(card: str, kind: str, reason: str, items: int) -> None:
    """Add `items` to the counter `lakehouse.compute.items` for one card, kind and reason (telemetry spec B4)."""
    _providers.items.add(items, {"lakehouse.card": card, "lakehouse.kind": kind, "lakehouse.reason": reason})


class LogHolder(Protocol):
    """What holds the lines of the run's log object inside the compute match loop (telemetry spec B8): the run's log
    collector. The names keep clear of `logging.Handler.acquire` and `release`, which are the handler's lock."""

    def hold(self) -> None:
        """The loop starts: hold the lines from here on."""
        ...

    def end_hold(self) -> None:
        """The loop ends: write the held lines."""
        ...

    def tick(self) -> None:
        """The loop's regular call: write the held lines when the oldest one is old enough."""
        ...

    def write_held(self) -> None:
        """A catalog publish is next: write the held lines first."""
        ...


_log_holder: LogHolder | None = None


def set_log_holder(holder: LogHolder | None) -> None:
    """Name the holder of the run's log lines, or none. The run entrypoint sets it for the run and clears it after;
    with none, the three functions below do nothing (a test, a library call, the web app)."""
    global _log_holder
    _log_holder = holder


@contextmanager
def held_log_lines() -> Generator[None, None, None]:
    """The compute match loop: the log object's lines are held from here to the end of the block, also when the
    block raises. A loop over many matches then makes a number of writes of the object that depends on its
    duration, not on the number of matches (telemetry spec B8)."""
    holder = _log_holder
    if holder is not None:
        holder.hold()
    try:
        yield
    finally:
        if holder is not None:
            holder.end_hold()


def tick() -> None:
    """A regular call from inside the match loop (after each visit, and from the stop check that a scorer calls
    between its chunks): the holder writes the held lines when the oldest one is old enough."""
    if _log_holder is not None:
        _log_holder.tick()


def write_held_log_lines() -> None:
    """Before a catalog publish: write the held lines, so each visit that the published version shows has its lines
    in the log object."""
    if _log_holder is not None:
        _log_holder.write_held()


def _nanoseconds(moment: datetime) -> int:
    """`moment` as whole nanoseconds since the epoch, with no float step (a datetime holds whole microseconds)."""
    return ((moment - _EPOCH) // timedelta(microseconds=1)) * 1000


def span_moment(nanoseconds: int | None) -> datetime:
    """The time of a span (whole nanoseconds since the epoch) as a UTC time, exact to the microsecond. It is the other
    direction of `_nanoseconds`, also with no float step: a float has too few digits for a time in nanoseconds, so
    `nanoseconds / 1e9` can give the next microsecond, and at the end of a second the next second. A span with no
    time gives the epoch. It is the one home of the time of a span (telemetry spec O12)."""
    return _EPOCH + timedelta(microseconds=(nanoseconds or 0) // 1000)


def span_nanoseconds(start: int | None, end: int | None) -> int:
    """The length of a span in nanoseconds: its end less its start. A time that the span does not have counts as 0.
    Each reader of a span turns the length into its own unit: the card rows keep whole milliseconds, and the per-run
    object keeps seconds. It is the one home of the length of a span (telemetry spec O12)."""
    return (end or 0) - (start or 0)


def _checked(items: Iterable[tuple[str, AttributeValue]]) -> dict[str, AttributeValue]:
    attributes = dict(items)
    unknown = sorted(set(attributes) - ATTRIBUTE_NAMES)
    if unknown:
        raise ValueError(f"attribute names {unknown} are not in ATTRIBUTE_NAMES")
    return attributes


def _log_line(
    log: logging.Logger, name: str, found: Mapping[str, AttributeValue], *, elapsed_ms: int, status: str, **more: str
) -> None:
    """The JSON log line of one span: `msg` (the span name), `source` (the module id, else the provider, else
    `lakehouse`), each attribute under its name without the `lakehouse.` prefix, `elapsed_ms` and `status`."""
    source = found.get("lakehouse.module_id", found.get("lakehouse.provider", "lakehouse"))
    fields = {key.removeprefix(_PREFIX): value for key, value in found.items()}
    log.info(name, extra={"source": source, **fields, **more, "elapsed_ms": elapsed_ms, "status": status})


class Step:
    """What a unit of work learns while it runs, on its span. `set` gives an attribute (a row count, a catalog
    sequence): the span function puts it on the span and in the log line when the unit ends. `event` adds a span
    event. `fail` marks a unit whose code caught the error itself: the unit goes on and its span ends failed."""

    def __init__(self, span: trace.Span = trace.INVALID_SPAN) -> None:
        self.attributes: dict[str, AttributeValue] = {}
        self.failed = False
        self._span = span

    def set(self, name: AttributeName, value: AttributeValue) -> None:
        self.attributes.update(_checked([(name, value)]))

    def event(self, name: EventName, attributes: Mapping[AttributeName, AttributeValue]) -> None:
        """Add the span event `name` with `attributes`; both must be registered names."""
        if name not in EVENT_NAMES:
            raise ValueError(f"event name {name!r} is not in EVENT_NAMES")
        self._span.add_event(name, attributes=_checked(attributes.items()))

    def fail(self, error_type: str) -> None:
        """Mark the unit failed with the class name of its error. It does not raise: the caller has the error."""
        self.set("lakehouse.error_type", error_type)
        self.failed = True
        self._span.set_status(StatusCode.ERROR)


#: The name of the last step span (one with a log line) that ended ok in this context: a failure record's stage
#: (local-install spec §6.2). `last_ok_step` scopes it to one run.
_LAST_OK_STEP: ContextVar[str | None] = ContextVar("lakehouse_last_ok_step", default=None)


@contextmanager
def last_ok_step() -> Generator[Callable[[], str | None], None, None]:
    """Follow the step spans of one run: it gives a function that names the last step span that ended ok in this
    context since the block began, or gives None before the first one."""
    token = _LAST_OK_STEP.set(None)
    try:
        yield _LAST_OK_STEP.get
    finally:
        _LAST_OK_STEP.reset(token)


@contextmanager
def _span(
    name: SpanName, attributes: Mapping[AttributeName, AttributeValue] | None, log: logging.Logger | None
) -> Generator[Step, None, None]:
    """The one body of `step_span` and `unit_span`, so the two differ in the log line only."""
    if name not in SPAN_NAMES:
        raise ValueError(f"span name {name!r} is not in SPAN_NAMES")
    given = _checked((attributes or {}).items())
    step = Step()
    started = time.perf_counter()
    status = "error"
    try:
        with _providers.tracer.start_as_current_span(name, attributes=given) as span:
            step = Step(span)
            try:
                yield step
                span.set_attributes(step.attributes)
                span.set_attribute("lakehouse.state", "failed" if step.failed else "ok")
                status = "error" if step.failed else "ok"
                if log is not None and not step.failed:
                    _LAST_OK_STEP.set(name)
            except BaseException:
                # what the step learnt before it raised (the run span: the error, spec §6.1) stays on its span
                span.set_attributes(step.attributes)
                span.set_attribute("lakehouse.state", "failed")
                raise
    finally:
        if log is not None:
            elapsed_ms = round((time.perf_counter() - started) * 1000)
            _log_line(log, name, {**given, **step.attributes}, elapsed_ms=elapsed_ms, status=status)


def step_span(
    name: SpanName, attributes: Mapping[AttributeName, AttributeValue] | None = None, *, log: logging.Logger
) -> AbstractContextManager[Step]:
    """One step: an OpenTelemetry span with `attributes`, and one JSON log line when the step ends.

    The log line has `msg` (the span name), `source` (the module id, else the provider, else `lakehouse`), each
    attribute under its name without the `lakehouse.` prefix (`rows`, `bytes`, `catalog_seq`, ...), `elapsed_ms` and
    `status` (`ok`, or `error` when the step raised or called `fail`; an exception propagates).
    """
    return _span(name, attributes, log)


def unit_span(
    name: SpanName, attributes: Mapping[AttributeName, AttributeValue] | None = None
) -> AbstractContextManager[Step]:
    """One unit of work that has its own log line already (the visit of a match): the span of `step_span`, and no
    log line."""
    return _span(name, attributes, None)
