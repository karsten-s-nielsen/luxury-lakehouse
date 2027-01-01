"""The card rows: the calc-layer telemetry that a run stores in the lake (telemetry spec B7).

The span exporter gives each finished card span to a `CardRowBuffer`. The buffer makes one row for each result, count
and summary event and for each dbt model span that names a card, and holds the rows until the run drains them into
three tables, before each catalog publish:

- `ops_card_matches`: one row for each card of each visited match of a run (a result event with its visit span);
- `ops_card_counts`: the item counts of a visit by card, kind and reason (a count event);
- `ops_card_runs`: one row for each finished card unit of a run: a card's part of one step run (a summary event with
  its step span), or one dbt model build of a card.

The buffer also makes the rows of the four delegate tables (delegation spec D17), from the three kinds of span that
a fan-out makes (`delegate/records.py`): `ops_delegate_matches` and `ops_delegate_units` from a match span,
`ops_delegate_jobs` from a jobs span, and `ops_delegate_fanouts` from a fan-out span. A drain writes the seven tables.

The rows hold match keys, a visibility, counts, names and times: no data value. Only registered names are read. An
attribute that the registries of `lakehouse.telemetry` do not hold (an operator's `OTEL_RESOURCE_ATTRIBUTES`, a span
event that the SDK adds for an exception) is never stored.

This module reads the names that a producer wrote. It holds each one with the type of its register (`SpanName`,
`EventName`, `AttributeName`, `ResourceAttributeName`): a name that no register holds fails the type check here,
where a plain text would only give a row with no value (telemetry spec O8).
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime
from typing import TYPE_CHECKING, Any, Final

from lakehouse.runs import history
from lakehouse.telemetry import hex_ids, span_moment, span_nanoseconds

if TYPE_CHECKING:
    import duckdb
    from opentelemetry.sdk.trace import ReadableSpan

    from lakehouse.telemetry import AttributeName, EventName, ResourceAttributeName, SpanName

__all__ = ["CARD_SPAN_NAMES", "CardRowBuffer"]

_STEP: Final[SpanName] = "lakehouse.compute.step"
_VISIT: Final[SpanName] = "lakehouse.compute.match"
_MODEL: Final[SpanName] = "lakehouse.dbt.model"
_FANOUT: Final[SpanName] = "lakehouse.delegate.fanout"
_FANOUT_MATCH: Final[SpanName] = "lakehouse.delegate.match"
_FANOUT_JOBS: Final[SpanName] = "lakehouse.delegate.jobs"
#: The spans whose facts go to the card tables and the delegate tables, and to no other place of the lake (telemetry
#: spec B8, delegation spec D17).
CARD_SPAN_NAMES: Final[frozenset[str]] = frozenset({_STEP, _VISIT, _MODEL, _FANOUT, _FANOUT_MATCH, _FANOUT_JOBS})
_RESULT: Final[EventName] = "lakehouse.compute.result"
_COUNT: Final[EventName] = "lakehouse.compute.count"
_SUMMARY: Final[EventName] = "lakehouse.compute.summary"
_SOURCE: Final[EventName] = "lakehouse.delegate.source"
_UNIT: Final[EventName] = "lakehouse.delegate.unit"
_JOB: Final[EventName] = "lakehouse.delegate.job"
#: The run context of an `ops_card_runs` row: column -> the resource attribute that gives it, and whether a run row
#: can be made without it. The context comes from the resource of the run's tracer provider (telemetry spec B12).
_CONTEXT: Final[tuple[tuple[str, ResourceAttributeName, bool], ...]] = (
    ("platform", "lakehouse.platform", True),
    ("platform_source", "lakehouse.platform_source", True),
    ("instance_type", "lakehouse.instance_type", False),
    ("cpu_model", "host.cpu.model.name", False),
    ("cpu_arch", "host.arch", True),
    ("os_type", "os.type", True),
    ("cpu_count", "lakehouse.cpu_count", True),
    ("service_version", "service.version", True),
)


def _ids(span: ReadableSpan) -> dict[str, str]:
    context = span.get_span_context()
    if context is None:
        raise ValueError(f"the span {span.name!r} has no span context")
    trace_id, span_id = hex_ids(context)
    return {"trace_id": trace_id, "span_id": span_id}


def _attribute(told: Mapping[str, Any], name: AttributeName) -> Any:
    """The attribute `name` of a span or of an event. A missing one is a `KeyError`: the span cannot give its rows."""
    return told[name]


def _optional(told: Mapping[str, Any], name: AttributeName, default: Any = None) -> Any:
    """As `_attribute`, for an attribute that a span or an event can lack."""
    return told.get(name, default)


def _moment(text: Any) -> datetime | None:
    """A time that a producer wrote as an ISO 8601 text, or None for a time that the record lacks."""
    return None if text is None else datetime.fromisoformat(str(text))


class CardRowBuffer:
    """The rows of the finished card spans of one run, until the run drains them into the lake.

    `rate_usd_per_hour` is the rate of the run's platform and instance type from the dated rate table, or None when
    the table does not hold it; `rate_table_date` is that table's date. Each `ops_card_runs` row keeps both, so a
    card cost can be read later at the rate of its own run. `add_span` is called from the thread that ends a span;
    `drain` and `take_refusals` from the run's thread, between two units of work."""

    def __init__(self, *, rate_usd_per_hour: float | None, rate_table_date: str) -> None:
        self._rate = rate_usd_per_hour
        self._rate_date = rate_table_date
        self._matches: list[dict[str, Any]] = []
        self._counts: list[dict[str, Any]] = []
        self._runs: list[dict[str, Any]] = []
        self._fanouts: list[dict[str, Any]] = []
        self._sources: list[dict[str, Any]] = []
        self._units: list[dict[str, Any]] = []
        self._jobs: list[dict[str, Any]] = []
        self._refused: list[str] = []

    def add_span(self, span: ReadableSpan) -> None:
        """Make the rows of one finished card span. A span of another kind is the caller's error: a `ValueError`.

        A card span that cannot give its rows (an event without a needed attribute, a resource without the run
        context) gives NO row: a span with a part of its rows would be a wrong fact. The buffer keeps the refusal
        with its cause, and the run asks for it at its next drain and records it (`take_refusals`; telemetry spec
        B9). The error does not leave this method. Its caller in a run is the span processor of the SDK, which
        catches every error of an exporter and writes it to its own logger, where the run does not see it."""
        if span.name not in CARD_SPAN_NAMES:
            raise ValueError(f"{span.name!r} is not a card span ({', '.join(sorted(CARD_SPAN_NAMES))})")
        matches: list[dict[str, Any]] = []
        counts: list[dict[str, Any]] = []
        runs: list[dict[str, Any]] = []
        fanouts: list[dict[str, Any]] = []
        sources: list[dict[str, Any]] = []
        units: list[dict[str, Any]] = []
        jobs: list[dict[str, Any]] = []
        try:
            if span.name == _VISIT:
                matches, counts = self._visit_rows(span)
            elif span.name == _STEP:
                runs = self._step_rows(span)
            elif span.name == _MODEL:
                runs = self._model_rows(span)
            elif span.name == _FANOUT_MATCH:
                sources, units = _fanout_match_rows(span)
            elif span.name == _FANOUT_JOBS:
                jobs = _job_rows(span)
            else:
                fanouts = [_fanout_row(span)]
        except Exception as exc:  # noqa: BLE001 - kept for the run, which records it as a warning (spec B9)
            self._refused.append(f"{span.name}: {type(exc).__name__}: {exc}")
            return
        self._matches.extend(matches)
        self._counts.extend(counts)
        self._runs.extend(runs)
        self._fanouts.extend(fanouts)
        self._sources.extend(sources)
        self._units.extend(units)
        self._jobs.extend(jobs)

    def _tables(self) -> tuple[tuple[str, list[dict[str, Any]]], ...]:
        """Each table of a drain with its held rows."""
        return (
            ("ops_card_matches", self._matches),
            ("ops_card_counts", self._counts),
            ("ops_card_runs", self._runs),
            ("ops_delegate_fanouts", self._fanouts),
            ("ops_delegate_matches", self._sources),
            ("ops_delegate_units", self._units),
            ("ops_delegate_jobs", self._jobs),
        )

    def pending(self) -> int:
        """The number of rows that the next drain writes."""
        return sum(len(rows) for _table, rows in self._tables())

    def take_refusals(self) -> list[str]:
        """The card spans that gave no row since the last call, each as its span name and its cause. They are given
        once: the buffer then forgets them."""
        refused, self._refused = self._refused, []
        return refused

    def drain(self, conn: duckdb.DuckDBPyConnection, *, run_id: str) -> int:
        """Insert the held rows into the seven tables as rows of `run_id`, then forget them. It returns the number of
        rows. A table gets one insert statement, so one data file, for a drain. A table with no row is still made,
        so a lake has each of the seven after its first drain (plan decision 7)."""
        written = 0
        for table, rows in self._tables():
            history.write_card_rows(conn, table, [{"run_id": run_id, **row} for row in rows])
            written += len(rows)
            rows.clear()
        return written

    def _visit_rows(self, span: ReadableSpan) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """The match rows and the count rows of one visit span."""
        matches: list[dict[str, Any]] = []
        counts: list[dict[str, Any]] = []
        visit = dict(span.attributes or {})
        match_key = int(_attribute(visit, "lakehouse.match_key"))  # type: ignore[arg-type] - an integer attribute of the driver
        shared = {
            "step": str(_attribute(visit, "lakehouse.step")),
            "match_key": match_key,
            "visibility": str(_attribute(visit, "lakehouse.visibility")),
            "started_at": span_moment(span.start_time),
            **_ids(span),
        }
        for event in span.events:
            told = dict(event.attributes or {})
            if event.name == _RESULT:
                error_type = _optional(told, "lakehouse.error_type")
                matches.append(
                    {
                        **shared,
                        "card": str(_attribute(told, "lakehouse.card")),
                        "outcome": str(_attribute(told, "lakehouse.outcome")),
                        "rows": _attribute(told, "lakehouse.rows"),
                        "check_ms": _attribute(told, "lakehouse.check_ms"),
                        "build_ms": _attribute(told, "lakehouse.build_ms"),
                        "score_ms": _attribute(told, "lakehouse.score_ms"),
                        "write_ms": _attribute(told, "lakehouse.write_ms"),
                        "error_type": None if error_type is None else str(error_type),
                    }
                )
            elif event.name == _COUNT:
                counts.append(
                    {
                        "card": str(_attribute(told, "lakehouse.card")),
                        "match_key": match_key,
                        "kind": str(_attribute(told, "lakehouse.kind")),
                        "reason": str(_attribute(told, "lakehouse.reason")),
                        "items": _attribute(told, "lakehouse.items"),
                    }
                )
        return matches, counts

    def _step_rows(self, span: ReadableSpan) -> list[dict[str, Any]]:
        """One run row for each summary event of a step span."""
        runs: list[dict[str, Any]] = []
        step = dict(span.attributes or {})
        unit = self._unit(
            span, name=str(_attribute(step, "lakehouse.step")), state=str(_optional(step, "lakehouse.state", "ok"))
        )
        for event in span.events:
            if event.name != _SUMMARY:
                continue
            told = dict(event.attributes or {})
            runs.append(
                {
                    **unit,
                    "card": str(_attribute(told, "lakehouse.card")),
                    "unit": "step",
                    "layer": _optional(step, "lakehouse.layer"),
                    "matches": _attribute(told, "lakehouse.matches"),
                    "rows": _attribute(told, "lakehouse.rows"),
                    "empty_matches": _attribute(told, "lakehouse.empty_matches"),
                    "failed_matches": _attribute(told, "lakehouse.failed_matches"),
                    "deferred_matches": _attribute(told, "lakehouse.deferred_matches"),
                    "backend": _optional(step, "lakehouse.backend"),
                    "library_versions": _optional(step, "lakehouse.library_versions"),
                    "code_digest": _optional(told, "lakehouse.code_digest"),  # none: the step failed before its digest
                }
            )
        return runs

    def _model_rows(self, span: ReadableSpan) -> list[dict[str, Any]]:
        """The run row of a dbt model span that names a card."""
        model = dict(span.attributes or {})
        card = _optional(model, "lakehouse.card")
        if card is None:
            return []  # a model that is not a card of the page has its span in the trace, and no card row
        unit = self._unit(
            span, name=str(_attribute(model, "lakehouse.model")), state=str(_optional(model, "lakehouse.state", "ok"))
        )
        without = dict.fromkeys(
            ("layer", "matches", "rows", "empty_matches", "failed_matches", "deferred_matches"), None
        ) | dict.fromkeys(("backend", "library_versions", "code_digest"), None)
        return [{**unit, **without, "card": str(card), "unit": "dbt_model"}]

    def _unit(self, span: ReadableSpan, *, name: str, state: str) -> dict[str, Any]:
        """The columns that every `ops_card_runs` row of one span shares: its name, state and times, the run context
        of the span's resource, the rate and the span's ids."""
        return {
            "name": name,
            "state": state,
            "started_at": span_moment(span.start_time),
            "duration_ms": span_nanoseconds(span.start_time, span.end_time) // 1_000_000,
            **_run_context(span.name, span.resource.attributes),
            "rate_usd_per_hour": self._rate,
            "rate_table_date": self._rate_date,
            **_ids(span),
        }


def _fanout_match_rows(span: ReadableSpan) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The source rows and the unit rows of one match span of a fan-out."""
    sources: list[dict[str, Any]] = []
    units: list[dict[str, Any]] = []
    match = dict(span.attributes or {})
    shared = {
        "step": str(_attribute(match, "lakehouse.step")),
        "match_key": int(_attribute(match, "lakehouse.match_key")),
        **_ids(span),
    }
    for event in span.events:
        told = dict(event.attributes or {})
        if event.name == _SOURCE:
            reason = _optional(told, "lakehouse.reason")
            unit_seconds = _optional(told, "lakehouse.delegate.unit_seconds")
            cpu_model = _optional(told, "lakehouse.delegate.cpu_model")
            sources.append(
                {
                    **shared,
                    "card": str(_attribute(told, "lakehouse.card")),
                    "source": str(_attribute(told, "lakehouse.delegate.source")),
                    "reason": None if reason is None else str(reason),
                    "unit_seconds": None if unit_seconds is None else float(unit_seconds),
                    "cpu_model": None if cpu_model is None else str(cpu_model),
                }
            )
        elif event.name == _UNIT:
            error_type = _optional(told, "lakehouse.error_type")
            units.append(
                {
                    **shared,
                    "card": str(_attribute(told, "lakehouse.card")),
                    "period": _optional(told, "lakehouse.delegate.period"),
                    "attempt": _attribute(told, "lakehouse.delegate.attempt"),
                    "job_id": str(_attribute(told, "lakehouse.delegate.job_id")),
                    "outcome": str(_attribute(told, "lakehouse.outcome")),
                    "rows": _attribute(told, "lakehouse.rows"),
                    "check_seconds": _attribute(told, "lakehouse.delegate.check_seconds"),
                    "build_seconds": _attribute(told, "lakehouse.delegate.build_seconds"),
                    "score_seconds": _attribute(told, "lakehouse.delegate.score_seconds"),
                    "peak_bytes": _optional(told, "lakehouse.delegate.peak_bytes"),
                    "cpu_model": str(_attribute(told, "lakehouse.delegate.cpu_model")),
                    "error_type": None if error_type is None else str(error_type),
                }
            )
    return sources, units


def _job_rows(span: ReadableSpan) -> list[dict[str, Any]]:
    """One job row for each job event of a jobs span of a fan-out. A row names the step of its own job."""
    jobs: list[dict[str, Any]] = []
    ids = _ids(span)
    for event in span.events:
        if event.name != _JOB:
            continue
        told = dict(event.attributes or {})
        jobs.append(
            {
                "row_kind": str(_attribute(told, "lakehouse.delegate.row_kind")),
                "job_id": str(_attribute(told, "lakehouse.delegate.job_id")),
                "launched_run_id": _optional(told, "lakehouse.delegate.launched_run_id"),
                "step": _optional(told, "lakehouse.step"),
                "flavor": _optional(told, "lakehouse.delegate.flavor"),
                "timeout_seconds": _optional(told, "lakehouse.delegate.timeout_seconds"),
                "created_at": _moment(_optional(told, "lakehouse.delegate.created_at")),
                "started_at": _moment(_optional(told, "lakehouse.delegate.started_at")),
                "ended_at": _moment(_optional(told, "lakehouse.delegate.ended_at")),
                "end_class": _optional(told, "lakehouse.delegate.end_class"),
                "rate_usd_per_hour": _optional(told, "lakehouse.delegate.rate_usd_per_hour"),
                "rate_table_date": str(_attribute(told, "lakehouse.delegate.rate_table_date")),
                **ids,
            }
        )
    return jobs


def _fanout_row(span: ReadableSpan) -> dict[str, Any]:
    """The fan-out row of a fan-out span. Its opening time is the start of the span."""
    told = dict(span.attributes or {})
    return {
        "step": str(_attribute(told, "lakehouse.step")),
        "code_id": _optional(told, "lakehouse.delegate.code_id"),
        "opened_at": span_moment(span.start_time),
        "budget_seconds": _optional(told, "lakehouse.delegate.budget_seconds"),
        "stale_matches": _attribute(told, "lakehouse.delegate.stale_matches"),
        "job_matches": _attribute(told, "lakehouse.delegate.job_matches"),
        "units": _attribute(told, "lakehouse.delegate.units"),
        "jobs": _attribute(told, "lakehouse.delegate.jobs"),
        "served_matches": _attribute(told, "lakehouse.delegate.served_matches"),
        "compared_matches": _attribute(told, "lakehouse.delegate.compared_matches"),
        "local_matches": _attribute(told, "lakehouse.delegate.local_matches"),
        "no_plan_matches": _attribute(told, "lakehouse.delegate.no_plan_matches"),
        "plan_seconds": _attribute(told, "lakehouse.delegate.plan_seconds"),
        "stage_seconds": _attribute(told, "lakehouse.delegate.stage_seconds"),
        "wait_seconds": _attribute(told, "lakehouse.delegate.wait_seconds"),
        "uploaded_bytes": _attribute(told, "lakehouse.delegate.uploaded_bytes"),
        "comparisons": _attribute(told, "lakehouse.delegate.comparisons"),
        "largest_difference": _optional(told, "lakehouse.delegate.largest_difference"),
        "differences": str(_attribute(told, "lakehouse.delegate.differences")),
        "end_state": str(_attribute(told, "lakehouse.delegate.end_state")),
        **_ids(span),
    }


def _run_context(span_name: str, resource: Mapping[str, Any]) -> dict[str, Any]:
    """The run-context columns from the resource. A resource without a needed attribute cannot give a run row: an
    invented platform would be a wrong fact."""
    context: dict[str, Any] = {}
    for column, attribute, needed in _CONTEXT:
        value = resource.get(attribute)
        if value is None and needed:
            raise ValueError(f"the resource of the span {span_name!r} has no {attribute!r}; a card run row needs it")
        context[column] = value
    return context
