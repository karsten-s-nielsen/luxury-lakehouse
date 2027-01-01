"""The records of a fan-out: three kinds of span, which the card buffer turns into the rows of the four delegate
tables (delegation spec D17; plan decision 5).

The SDK drops an event that is added to a span after its end. So no row waits for the visit span of its match: the
fan-out makes each span itself, when the facts of the span are complete.

- `lakehouse.delegate.match` (`record_match`): the step and the key of one match, with one source event for each card
  whose rows the span accounts for, and one unit event for each unit result that was read for the match.
- `lakehouse.delegate.jobs` (`record_jobs`): job events, each one row of `ops_delegate_jobs`.
- `lakehouse.delegate.fanout` (`FanoutSpan`): it lasts from the opening to the close and holds the fan-out row.

The SDK keeps 128 events of a span and drops the others with no error. So a span of the first two kinds gets at most
`MAX_EVENTS` events, and a further span of the same name takes the next ones.

A record holds match keys, names, counts and times. It holds no value of the data.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

from lakehouse.observability import RATE_TABLE_DATE, platform_rate
from lakehouse.platform_info import HF_JOBS
from lakehouse.telemetry import unit_span

if TYPE_CHECKING:
    from datetime import datetime

    from lakehouse.delegate.results import UnitResult
    from lakehouse.telemetry import AttributeName, AttributeValue

__all__ = [
    "END_STATES",
    "MAX_EVENTS",
    "Difference",
    "FanoutRow",
    "FanoutSpan",
    "JobRow",
    "Reason",
    "Source",
    "SourceRow",
    "UnitRow",
    "end_state",
    "record_jobs",
    "record_match",
]

#: The most events of one span of the match kind or of the jobs kind. The SDK keeps 128 by its default
#: (`opentelemetry-sdk` 1.46.2), and `telemetry.py` sets no other limit.
MAX_EVENTS: Final = 100

#: Where the rows of one card of one match came from (spec D17).
Source = Literal["served", "compared", "local"]
#: Why the rows of a card came from the local loop (spec D17).
Reason = Literal[
    "no_plan", "not_staged", "no_job", "unit_lost", "unit_raised", "job_failed", "wait_limit", "ended", "no_ask"
]
#: The end states of a fan-out. A fan-out has the first that applies (plan decision 23).
END_STATES: Final[tuple[str, ...]] = (
    "not_private",
    "wrong_lake",
    "blocked",
    "mismatch",
    "refused",
    "failed",
    "unavailable",
    "stopped",
    "below_min",
    "no_time",
    "wait_limit",
    "complete",
)


def end_state(states: Collection[str]) -> str:
    """The end state of a fan-out to which each of `states` applies: the first of `END_STATES`, and `complete` when
    none applies. A name that is no end state is the caller's error."""
    unknown = sorted(set(states) - set(END_STATES))
    if unknown:
        raise ValueError(f"{', '.join(unknown)}: not an end state of a fan-out ({', '.join(END_STATES)})")
    return next((state for state in END_STATES if state in states), "complete")


@dataclass(frozen=True)
class SourceRow:
    """Where the rows of one card of the match of a span came from. `reason` is for `local` only. `unit_seconds` and
    `cpu_model` are for `served` only: the compute time and the processor of the rows, which the pages show for the
    visit. They are here and not only in the unit rows, so the view of the visits needs one join."""

    card: str
    source: Source
    reason: Reason | None = None
    unit_seconds: float | None = None
    cpu_model: str | None = None

    @classmethod
    def served(cls, card: str, units: Sequence[UnitRow]) -> SourceRow:
        """The row of a served card. `units` are the unit rows of the served results, one for each unit and card."""
        of_card = [unit for unit in units if unit.card == card]
        return cls(
            card,
            "served",
            unit_seconds=sum(unit.check_seconds + unit.build_seconds + unit.score_seconds for unit in of_card),
            cpu_model=", ".join(sorted({unit.cpu_model for unit in of_card})),
        )


@dataclass(frozen=True)
class UnitRow:
    """One unit result that a run read, for one card."""

    card: str
    period: int | None  # None: the whole match
    attempt: int
    job_id: str
    outcome: str
    rows: int
    check_seconds: float
    build_seconds: float
    score_seconds: float
    peak_bytes: int | None
    cpu_model: str
    error_type: str | None

    @classmethod
    def of(cls, result: UnitResult) -> UnitRow:
        """The row of a unit result, from its manifest."""
        manifest = result.manifest
        seconds = manifest.seconds
        return cls(
            card=result.card,
            period=result.unit.period,
            attempt=manifest.attempt,
            job_id=manifest.job_id,
            outcome=manifest.outcome,
            rows=manifest.rows,
            check_seconds=seconds.get("check", 0.0),
            build_seconds=seconds.get("build", 0.0),
            score_seconds=seconds.get("score", 0.0),
            peak_bytes=manifest.peak_bytes,
            cpu_model=manifest.cpu_model,
            error_type=manifest.error_type,
        )


@dataclass(frozen=True)
class JobRow:
    """One row of a job. A `launched` row is made at the launch and has no time. An `ended` row is made by the run
    that first reads the final state of the job."""

    row_kind: Literal["launched", "ended"]
    job_id: str
    launched_run_id: str | None
    step: str | None
    flavor: str | None
    timeout_seconds: int | None
    created_at: datetime | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    end_class: str | None = None


@dataclass(frozen=True)
class Difference:
    """The largest difference of one comparison (spec D9)."""

    match_key: int
    card: str
    largest_difference: float


@dataclass(frozen=True)
class FanoutRow:
    """What one opening of a fan-out did. `code_id` and `budget_seconds` are None for a fan-out that ended before
    it had them."""

    code_id: str | None
    budget_seconds: float | None
    stale_matches: int = 0
    job_matches: int = 0
    units: int = 0
    jobs: int = 0
    served_matches: int = 0
    compared_matches: int = 0
    local_matches: int = 0
    no_plan_matches: int = 0
    plan_seconds: float = 0.0
    stage_seconds: float = 0.0
    wait_seconds: float = 0.0
    uploaded_bytes: int = 0
    differences: tuple[Difference, ...] = ()
    end_state: str = "complete"


def _without_none(told: dict[AttributeName, AttributeValue | None]) -> dict[AttributeName, AttributeValue]:
    """An attribute has no null: a value that a record lacks is left out, and its reader gives None for it."""
    return {name: value for name, value in told.items() if value is not None}


def _time(moment: datetime | None) -> str | None:
    if moment is None:
        return None
    if moment.tzinfo is None:
        raise ValueError("a time of a job row needs a time zone")
    return moment.isoformat()


def _source(row: SourceRow) -> dict[AttributeName, AttributeValue]:
    told: dict[AttributeName, AttributeValue | None] = {
        "lakehouse.card": row.card,
        "lakehouse.delegate.source": row.source,
        "lakehouse.reason": row.reason,
        "lakehouse.delegate.unit_seconds": row.unit_seconds,
        "lakehouse.delegate.cpu_model": row.cpu_model,
    }
    return _without_none(told)


def _unit(row: UnitRow) -> dict[AttributeName, AttributeValue]:
    told: dict[AttributeName, AttributeValue | None] = {
        "lakehouse.card": row.card,
        "lakehouse.delegate.period": row.period,
        "lakehouse.delegate.attempt": row.attempt,
        "lakehouse.delegate.job_id": row.job_id,
        "lakehouse.outcome": row.outcome,
        "lakehouse.rows": row.rows,
        "lakehouse.delegate.check_seconds": float(row.check_seconds),
        "lakehouse.delegate.build_seconds": float(row.build_seconds),
        "lakehouse.delegate.score_seconds": float(row.score_seconds),
        "lakehouse.delegate.peak_bytes": row.peak_bytes,
        "lakehouse.delegate.cpu_model": row.cpu_model,
        "lakehouse.error_type": row.error_type,
    }
    return _without_none(told)


def _job(row: JobRow) -> dict[AttributeName, AttributeValue]:
    rate = None if row.flavor is None else platform_rate(HF_JOBS, row.flavor)[0]
    told: dict[AttributeName, AttributeValue | None] = {
        "lakehouse.delegate.row_kind": row.row_kind,
        "lakehouse.delegate.job_id": row.job_id,
        "lakehouse.delegate.launched_run_id": row.launched_run_id,
        "lakehouse.step": row.step,
        "lakehouse.delegate.flavor": row.flavor,
        "lakehouse.delegate.timeout_seconds": row.timeout_seconds,
        "lakehouse.delegate.created_at": _time(row.created_at),
        "lakehouse.delegate.started_at": _time(row.started_at),
        "lakehouse.delegate.ended_at": _time(row.ended_at),
        "lakehouse.delegate.end_class": row.end_class,
        "lakehouse.delegate.rate_usd_per_hour": None if rate is None else float(rate),
        "lakehouse.delegate.rate_table_date": RATE_TABLE_DATE,
    }
    return _without_none(told)


def record_match(step: str, match_key: int, sources: Sequence[SourceRow], units: Sequence[UnitRow]) -> None:
    """Make the span of one match, at once: the source rows of its cards, and the unit rows of the results that were
    read for it. With no row it makes no span."""
    events: list[tuple[bool, dict[AttributeName, AttributeValue]]] = [(True, _source(row)) for row in sources]
    events.extend((False, _unit(row)) for row in units)
    for start in range(0, len(events), MAX_EVENTS):
        attributes: dict[AttributeName, AttributeValue] = {"lakehouse.step": step, "lakehouse.match_key": match_key}
        with unit_span("lakehouse.delegate.match", attributes) as span:
            for is_source, told in events[start : start + MAX_EVENTS]:
                if is_source:
                    span.event("lakehouse.delegate.source", told)
                else:
                    span.event("lakehouse.delegate.unit", told)


def record_jobs(step: str, rows: Sequence[JobRow]) -> None:
    """Make the span of some job rows, at once. `step` is the step of the fan-out that makes the span; a row names
    the step of its own job. With no row it makes no span."""
    for start in range(0, len(rows), MAX_EVENTS):
        attributes: dict[AttributeName, AttributeValue] = {"lakehouse.step": step}
        with unit_span("lakehouse.delegate.jobs", attributes) as span:
            for row in rows[start : start + MAX_EVENTS]:
                span.event("lakehouse.delegate.job", _job(row))


class FanoutSpan:
    """The span of one fan-out, from its opening to its close. `end` gives it the fan-out row and ends it, once.

    The span is the current span of its context while it is open, as every span of the seam is. So the spans that the
    fan-out and the loop make in that time are its children. No reader of a card span reads the parent of a span.
    """

    def __init__(self, step: str) -> None:
        self._stack = ExitStack()
        attributes: dict[AttributeName, AttributeValue] = {"lakehouse.step": step}
        self._span = self._stack.enter_context(unit_span("lakehouse.delegate.fanout", attributes))
        self.ended = False

    def end(self, row: FanoutRow, *, error_type: str | None = None) -> None:
        """End the span with the fan-out row. `error_type` is the class name of the error that ended the fan-out: the
        span then ends failed. A second call does nothing."""
        if self.ended:
            return
        self.ended = True
        differences = [
            {"match_key": found.match_key, "card": found.card, "largest_difference": found.largest_difference}
            for found in row.differences
        ]
        largest = max((found.largest_difference for found in row.differences), default=None)
        told: dict[AttributeName, AttributeValue | None] = {
            "lakehouse.delegate.code_id": row.code_id,
            "lakehouse.delegate.budget_seconds": None if row.budget_seconds is None else float(row.budget_seconds),
            "lakehouse.delegate.stale_matches": row.stale_matches,
            "lakehouse.delegate.job_matches": row.job_matches,
            "lakehouse.delegate.units": row.units,
            "lakehouse.delegate.jobs": row.jobs,
            "lakehouse.delegate.served_matches": row.served_matches,
            "lakehouse.delegate.compared_matches": row.compared_matches,
            "lakehouse.delegate.local_matches": row.local_matches,
            "lakehouse.delegate.no_plan_matches": row.no_plan_matches,
            "lakehouse.delegate.plan_seconds": float(row.plan_seconds),
            "lakehouse.delegate.stage_seconds": float(row.stage_seconds),
            "lakehouse.delegate.wait_seconds": float(row.wait_seconds),
            "lakehouse.delegate.uploaded_bytes": row.uploaded_bytes,
            "lakehouse.delegate.comparisons": len(row.differences),
            "lakehouse.delegate.largest_difference": None if largest is None else float(largest),
            "lakehouse.delegate.differences": json.dumps(differences),
            "lakehouse.delegate.end_state": row.end_state,
        }
        try:
            for name, value in _without_none(told).items():
                self._span.set(name, value)
            if error_type is not None:
                self._span.fail(error_type)
        finally:
            self._stack.close()
