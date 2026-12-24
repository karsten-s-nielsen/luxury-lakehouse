"""The compute phase: the `ComputeStep` contract and the `run_compute` driver (spec D2/D6; plan Task 1).

`run_compute(layer=N)` runs the registered steps of layer N in order (spec D9). The run's `finish` calls it once per
layer with a dbt build between: full build -> layer 1 (the five spadl_actions steps, and pitch_control and
shape_graphs as one group) -> `+fct_actions` build -> layer 2 (line_breaking, reads `fct_actions`) ->
`+fct_tracking_metrics` build. A step reads its dbt input
view(s) per match, calls a scorer, and writes one bronze table; it catches **per match**, records a failing match
through the run's `ErrorSink`
(`kind="compute_failed"`, the match key in the message, `native=None` — the canonical key is not the provider's
native id), and keeps going. A step that raises as a whole is recorded the same way and the remaining steps still
run (the §12.3 "a unit fails, the run goes on" rule). Both a failing match and a failing step set the run failed
through the `ErrorSink` (its `severity="error"`), exactly like every other run error. A `FATAL` control error
(lost lease, catalog conflict, guard stop) propagates.

The mart build that follows the phase (`+fct_tracking_metrics`, `COMPUTE_MART_SELECT`) repopulates the staging and
mart views from the bronze the steps wrote.

A file open that the operating system interrupted is tried again in three places (local-install spec §6.5): the visit
of a match, the visibility lookup of a match, and the call of a step whose discovery query was interrupted. A bronze
write is not repeated. After its last try, each of these operations that an interrupted open made wait leaves one
`interrupted_open` warning, with the number of its tries, and one log line.

The phase reports through the telemetry seam (telemetry spec B2 to B4), and this module is the only compute module
that does: one `lakehouse.compute.step` span for each step or step group of a layer, with one summary event for each
card; one `lakehouse.compute.match` span for each match that a step visits, with one result event for each card and
one count event for each item count of the visit. The events hold what the `"compute step"` and `"compute match"`
log lines hold. A step counts its items and times its phases on the visit recorder (`compute/recorder.py`) and never
calls the seam itself.
"""

from __future__ import annotations

import dataclasses
import gc
import tempfile
import time
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol, runtime_checkable

import duckdb
import pyarrow as pa

from lakehouse.bronze.schemas import bronze_table
from lakehouse.bronze.writer import Visibility
from lakehouse.bronze.writers import BronzeWriter, Put, select_writer
from lakehouse.catalog.interrupted import (
    INTERRUPTED_OPEN_KIND,
    INTERRUPTED_WAITS,
    is_interrupted_open,
    repeat_interrupted,
)
from lakehouse.compute.backend import pitch_control_backend
from lakehouse.compute.control import UNBOUNDED, ComputeAbandoned, ComputeControl
from lakehouse.compute.recorder import Visit
from lakehouse.logging import get_logger
from lakehouse.runs._common import FATAL, ErrorSink
from lakehouse.telemetry import (
    AttributeName,
    AttributeValue,
    Step,
    count_items,
    held_log_lines,
    step_span,
    tick,
    unit_span,
)

if TYPE_CHECKING:
    from lakehouse.catalog.working import WorkingCatalog
    from lakehouse.config.model import ResourceCaps

__all__ = [
    "COMPUTE_L1_SELECT",
    "COMPUTE_MART_SELECT",
    "MATCH_RECORD_KEYS_SQL",
    "MATCH_VISIBILITY_SQL",
    "ComputeOutcome",
    "ComputeResult",
    "ComputeStep",
    "ComputeStepGroup",
    "GroupMember",
    "GroupResult",
    "MatchBronze",
    "SkipReason",
    "run_compute",
    "run_per_match_bronze",
    "run_per_match_group",
]

#: The middle build's selector (spec D9). After the layer-1 compute writes `spadl_actions` bronze, this build
#: materialises `fct_actions` (its `+` upstream prefix also rebuilds `stg__spadl_actions` off the populated bronze,
#: not its empty `lake_table_present` branch) so the layer-2 step (line_breaking) can read it. It names ONLY
#: `fct_actions`; the pitch_control/shape_graphs staging views have no layer-2 consumer and build in the final
#: `COMPUTE_MART_SELECT` pass, so no model is built by two of the three builds (CALC-A2-01/02).
COMPUTE_L1_SELECT: Final = "+fct_actions"

#: The final build's selector (spec D2 / CALC-SPEC-11): the `+` upstream prefix rebuilds the pitch_control +
#: shape_graphs + line_breaking staging views as well as the mart, so they pick up the bronze the compute wrote.
#: The FIRST build is the run's full build (no selector), so dimensions and every non-compute model still build
#: (plan ruling R1).
COMPUTE_MART_SELECT: Final = "+fct_tracking_metrics"

#: The provider record keys that point to a canonical match (a CONTROL read; perf spec §7.4a item 4).
MATCH_RECORD_KEYS_SQL: Final = (
    "SELECT record_key FROM lake.main.ops_canonical_pointers WHERE entity = 'match' AND canonical_key = ?"
)

#: The per-match visibility lookup (a CONTROL read: it routes the write, it never shapes output; perf spec §7.4).
MATCH_VISIBILITY_SQL: Final = (
    "SELECT bool_or(visibility = 'private') FROM lake.main.ops_matches WHERE match_key = ? OR match_key IN "  # noqa: S608 - a module constant, no outside input
    f"({MATCH_RECORD_KEYS_SQL})"
)

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run


@dataclass(frozen=True)
class ComputeOutcome:
    """One step's result. `failed_matches` counts matches the step recorded as `compute_failed` (it keeps going).
    `deferred_matches` counts matches NOT REACHED this run (the soft deadline passed, the run was asked to stop, or a
    scorer was abandoned at the hard deadline): their skip state is unchecked, and the next run continues (§7.5)."""

    step: str
    matches: int
    rows: int
    empty_matches: int
    failed_matches: int
    deferred_matches: int = 0


@dataclass(frozen=True)
class ComputeResult:
    outcomes: list[ComputeOutcome]


@dataclass(frozen=True)
class MatchBronze:
    """One match's computed bronze: the arrow table to persist + its deterministic source hash (idempotency +
    skip-guard + `content_version`). A step's `produce` callback returns this to write, or a `SkipReason` to skip."""

    data: pa.Table
    source_hash: str


class SkipReason(Enum):
    """Why `run_per_match_bronze` wrote nothing for a match (both skip the write; they differ only in the tally)."""

    EMPTY = "empty"  # the scorer produced no rows for this match -> counted in `empty_matches`
    DONE = "done"  # the skip-guard matched an identical prior write -> silent (an idempotent re-run)


def _match_visibility(cat: WorkingCatalog, match_key: int) -> Visibility:
    """The match's visibility, for the bronze write (the writer routes a `private` match to the restricted bucket).

    `match_key` is the step's iterated key — the provider surrogate for the SPADL steps, the CANONICAL key for the
    tracking steps — so resolve BOTH: the direct `ops_matches` row, OR, when the key is a canonical key, every
    contributing surrogate (via `ops_canonical_pointers`). Take the MOST RESTRICTIVE (`private` if any contributor is
    private) and FAIL CLOSED to `private` when no row is found — a missed lookup must never write private data to the
    public bucket (security: fail-open visibility leaks a restricted match)."""
    row = cat.conn.execute(MATCH_VISIBILITY_SQL, [match_key, match_key]).fetchone()
    any_private = row[0] if row is not None else None
    return "public" if any_private is False else "private"


def _write_match_bronze(
    cat: WorkingCatalog,
    writer: BronzeWriter,
    table: Any,
    schema: pa.Schema,
    bronze: MatchBronze,
    *,
    match_key: int,
    visibility: Visibility,
    run_id: str,
    now: Callable[[], datetime],
) -> None:
    """Write one match's bronze through the writer and swap it in (the write+swap incantation shared by every step).

    The bronze writer keys one file per match on a `match_key` column (`writer._check_rows`: every row must equal the
    `match_key` arg). The pure scorers emit only canonical keys, so the per-match write key is injected here — equal to
    the step's iterated key (the canonical key for the tracking steps, the provider surrogate for the SPADL step). The
    staging views read `canonical_match_key`, not this column. `visibility` is the match's visibility from
    `_match_visibility`; the driver looks it up once for a visit.
    """
    mk_field = pa.field("match_key", pa.int64(), nullable=False)
    data = bronze.data.append_column(mk_field, pa.array([match_key] * bronze.data.num_rows, pa.int64()))
    # pyarrow's stubs type Schema.append's field param as Field[Unknown]; the call is correct, the type is just noisy.
    schema = schema.append(mk_field)  # pyright: ignore[reportUnknownMemberType]
    with tempfile.TemporaryDirectory() as tmp:
        put = Put(table=table, data=data, is_tracking=False, schema=schema, source_hash=bronze.source_hash)
        written = writer.write_table(
            put,
            match_key=match_key,
            visibility=visibility,
            content_version=bronze.source_hash[:16],
            run_id=run_id,
            out_dir=Path(tmp),
            ingested_at=now(),
        )
        writer.swap(match_key, [written], {table}, also=lambda: None)


def _record_deferred(error: ErrorSink, step: str, deferred: int) -> None:
    """One warning per step with matches not reached: not a failure (the run stays ok), visible in ops (§7.5)."""
    if deferred:
        error(
            kind="compute_deferred",
            message=f"{step}: {deferred} matches not reached this run (skip state unchecked); the next run continues",
            severity="warning",
            native=None,
        )


#: What one card did in one visit: `written`, `done` (the skip key matched), `empty`, `failed`, or `abandoned` (the
#: hard deadline or a stop ended the scorer; the match counts as deferred).
_Outcome = Literal["written", "done", "empty", "failed", "abandoned"]


def _tell_match(
    span: Step,
    card: str,
    match_key: int,
    started: float,
    visit: Visit,
    outcome: _Outcome,
    *,
    rows: int = 0,
    error: BaseException | None = None,
) -> _Outcome:
    """Report what one card did in one visit, twice with the same values: the per-match timing line (perf spec §6:
    worst-match and steady-state calibration read it) and the result event of the visit span (telemetry spec B3). Both
    hold the card's time split for the visit: the skip check, the input build, the scorer, the write. The line is
    written while the visit span is open, so it holds the span's id. A failed card also gives the event the class
    name of its error and marks the span failed; the message stays in `ops_errors`."""
    times = visit.milliseconds(card)
    _log.info(
        "compute match",
        extra={
            "step": card,
            "match_key": match_key,
            "seconds": round(time.perf_counter() - started, 3),
            "rows": rows,
            "outcome": outcome,
            "check_ms": times["check"],
            "build_ms": times["build"],
            "score_ms": times["score"],
            "write_ms": times["write"],
        },
    )
    result: dict[AttributeName, AttributeValue] = {
        "lakehouse.card": card,
        "lakehouse.outcome": outcome,
        "lakehouse.rows": rows,
        "lakehouse.check_ms": times["check"],
        "lakehouse.build_ms": times["build"],
        "lakehouse.score_ms": times["score"],
        "lakehouse.write_ms": times["write"],
    }
    if error is not None:
        result["lakehouse.error_type"] = type(error).__name__
        span.fail(type(error).__name__)
    span.event("lakehouse.compute.result", result)
    return outcome


def _tell_counts(span: Step, visit: Visit, warned: dict[tuple[str, str], int], cards: Collection[str]) -> None:
    """Report the item counts of `cards` in one try of a visit: one count event on the visit span and one addition to
    the counter for each (telemetry spec B4), so the two hold the same sums. `warned` gathers the library warnings by
    card and class for the step's `"compute warnings"` lines.

    `cards` are the cards that this try settled. A card counts from the try that settled it, so the counts of a match
    that needed a repeat equal those of a match with no repeat (local-install spec §6.5)."""
    for count in visit.counts():
        if count.card not in cards:
            continue
        span.event(
            "lakehouse.compute.count",
            {
                "lakehouse.card": count.card,
                "lakehouse.kind": count.kind,
                "lakehouse.reason": count.reason,
                "lakehouse.items": count.items,
            },
        )
        count_items(count.card, count.kind, count.reason, count.items)
        if count.kind == "warning":
            warned[(count.card, count.reason)] = warned.get((count.card, count.reason), 0) + count.items


def run_per_match_bronze(
    cat: WorkingCatalog,
    *,
    step: str,
    output_table: str,
    schema: pa.Schema,
    matches: Sequence[Any],
    match_key_of: Callable[[Any], int],
    produce: Callable[[Any, int, Visit], MatchBronze | SkipReason],
    run_id: str,
    now: Callable[[], datetime],
    error: ErrorSink,
    writer: BronzeWriter | None = None,
    control: ComputeControl = UNBOUNDED,
) -> ComputeOutcome:
    """The per-match bronze write loop shared by every compute step (spec D6/D9; plan Task 4 DRY extraction).

    For each row in `matches`, `produce(row, match_key, visit)` returns the match's `MatchBronze` (written + counted in
    `rows`)
    or a `SkipReason` (`EMPTY` -> `empty_matches`; `DONE` -> silent). A per-match exception is recorded through `error`
    (`kind="compute_failed"`, `severity="error"` -> the run fails) and the loop goes on (§12.3); a `FATAL` control
    error propagates. The only variation between steps — the match-discovery query (its rows become `matches`), how to
    read the match key from a row (`match_key_of`), and the per-match scorer (`produce`) — is injected by the caller.

    `control` (perf spec §7.5): no match starts once `may_start_match()` is False — that match and every later one are
    NOT REACHED (`deferred_matches`, one `compute_deferred` warning); a `ComputeAbandoned` from `produce` writes nothing
    and counts as not reached; each written match calls `on_written()` (the run's checkpoint policy). The writer is
    created on the first write, so a run whose matches all skip never opens one.

    A single step is a group of one member: the loop is `run_per_match_group`, so the two cannot drift apart.
    """

    def produce_one(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        return {step: produce(row, match_key, visit)}

    (outcome,) = run_per_match_group(
        cat,
        step=step,
        members=(GroupMember(step, output_table, schema),),
        matches=matches,
        match_key_of=match_key_of,
        produce=produce_one,
        run_id=run_id,
        now=now,
        error=error,
        writer=writer,
        control=control,
    )
    return outcome


def _failed(error: ErrorSink, step: str, match_key: int, exc: BaseException) -> None:
    error(
        kind="compute_failed",
        message=f"{step}: match_key={match_key} failed: {type(exc).__name__}: {exc}",
        severity="error",
        native=None,
    )


def _then_tick(matches: Sequence[Any]) -> Iterator[Any]:
    """The matches of a loop, one by one, with a tick of the run's log object when the loop's body has ended for a
    match, however that visit ended (telemetry spec B8). A match that the loop does not reach gives no tick, and
    neither does a visit that raises: the end of the hold writes the held lines then."""
    for row in matches:
        yield row
        tick()


@dataclass(frozen=True)
class GroupMember:
    """One output of a step group (perf spec §7.3): its outcome name, its bronze table and that table's schema."""

    step: str
    output_table: str
    schema: pa.Schema


#: What a group's `produce` returns per member: rows to write, a skip, or the exception that member's scorer raised.
GroupResult = MatchBronze | SkipReason | Exception


#: The message of the log line of an interrupted open. It is a fixed text: the Logs table of the Runs page shows the
#: message of each line, and DuckDB's text holds a file path that starts with the match key. The text is in a field.
_INTERRUPTED_LINE: Final = "a file open was interrupted by the operating system"


def _tell_interrupted(
    error: ErrorSink, name: str, tries: int, text: str, *, step: str, match_key: int | None = None
) -> None:
    """Record that an operation met an interrupted file open (local-install spec §6.5): one warning in `ops_errors`,
    which does not fail the run, and one log line at WARNING. `name` names the operation in the row, `tries` is the
    number of its tries, and `text` is DuckDB's text of the first interrupted open."""
    error(kind=INTERRUPTED_OPEN_KIND, message=f"{name}: {tries} tries: {text}", severity="warning", native=None)
    extra: dict[str, Any] = {"step": step, "tries": tries, "error": text}
    if match_key is not None:
        extra["match_key"] = match_key
    _log.warning(_INTERRUPTED_LINE, extra=extra)


@dataclass
class _GroupVisits:
    """The visits of one call of `run_per_match_group`: what they share, and the visit of one match with its tries."""

    cat: WorkingCatalog
    step: str
    members: Sequence[GroupMember]
    produce: Callable[[Any, int, Visit], Mapping[str, GroupResult]]
    run_id: str
    now: Callable[[], datetime]
    error: ErrorSink
    writer: BronzeWriter | None
    control: ComputeControl
    sleep: Callable[[float], None]
    tally: dict[str, dict[str, int]]
    warned: dict[tuple[str, str], int]

    def visit(self, row: Any, match_key: int) -> int:
        """Visit one match in its `lakehouse.compute.match` span. It returns the number of members whose rows were
        written, for the checkpoints that the caller asks after the span has ended."""
        started = time.perf_counter()
        visibility, lookup_error = self._visibility(match_key)  # one lookup for the span and for every write
        attributes: dict[AttributeName, AttributeValue] = {
            "lakehouse.step": self.step,
            "lakehouse.match_key": match_key,
            "lakehouse.visibility": visibility,
        }
        with unit_span("lakehouse.compute.match", attributes) as span:
            if lookup_error is not None:
                self._fail(span, self.members, match_key, started, self._recorder(), lookup_error)
                return 0
            written, tries, interrupted = self._tries(span, row, match_key, started, visibility)
            if interrupted is not None:
                name = f"{self.step}: match_key={match_key}"
                _tell_interrupted(self.error, name, tries, interrupted, step=self.step, match_key=match_key)
            return written

    def _recorder(self) -> Visit:
        """The recorder of one try: the time split and the item counts of that try (telemetry spec B5)."""
        return Visit([member.step for member in self.members])

    def _visibility(self, match_key: int) -> tuple[Visibility, Exception | None]:
        """The match's visibility, and the error of a lookup that could not give it (None for a good lookup).

        The lookup is outside the failure handling of a visit, so an interrupted open here ended the whole step. It is
        tried again by itself. When its last try is interrupted too, the answer is `private` (the rule of the lookup
        for a match that it cannot resolve) with that error, and the match alone fails. Every other error goes on, as
        before."""

        def told(tries: int, text: str) -> None:
            name = f"{self.step}: match_key={match_key}"
            _tell_interrupted(self.error, name, tries, text, step=self.step, match_key=match_key)

        try:
            found: Visibility = repeat_interrupted(
                lambda: _match_visibility(self.cat, match_key), told=told, sleep=self.sleep
            )
        except duckdb.IOException as exc:
            if not is_interrupted_open(exc):
                raise
            return "private", exc.with_traceback(None)  # without its traceback: it holds this frame
        return found, None

    def _tries(
        self, span: Step, row: Any, match_key: int, started: float, visibility: Visibility
    ) -> tuple[int, int, str | None]:
        """The tries of one visit: the number of members written, the number of tries, and the text of the first
        interrupted open (None when there was none).

        A try settles each member whose result is not an interrupted open. A repeat is for the other members only:
        the repeated `produce` finds a written result current and skips it. The order before a repeat is: settle,
        free, wait, ask for a stop. The stop is asked after the wait, so a stop request or a hard deadline that comes
        during the wait counts; the members that are not settled then count as not reached."""
        pending = list(self.members)
        waits = iter(INTERRUPTED_WAITS)
        written = tries = 0
        interrupted: str | None = None
        while pending:
            tries += 1
            wait = next(waits, None)
            pending, wrote, text = self._one_try(span, row, match_key, started, visibility, pending, last=wait is None)
            written += wrote
            interrupted = interrupted if interrupted is not None else text
            if not pending or wait is None:
                break
            # A frame build is the memory peak of a run (ADR-017), so the frame of this try must be gone before the
            # next build. `produce` stores a scorer's exception in its own results, and the exception's traceback
            # holds `produce` with the results and the frame: a reference cycle, which only a collection frees. This
            # frame holds no result and no exception now, only the text of the error.
            gc.collect()
            self.sleep(wait)
            if self.control.should_stop():
                self._abandon(span, pending, match_key, started, self._recorder())
                break
        return written, tries, interrupted

    def _one_try(
        self,
        span: Step,
        row: Any,
        match_key: int,
        started: float,
        visibility: Visibility,
        pending: Sequence[GroupMember],
        *,
        last: bool,
    ) -> tuple[list[GroupMember], int, str | None]:
        """One call of `produce` for the members `pending`: the members that need another try, the number of members
        written, and the text of the interrupted open that asks for that try. The last try settles every member.

        Each try has its own recorder, and a member's phase times and item counts come from the try that settled it.
        A member that an earlier try settled is not in `pending`: when the repeated `produce` scores it again (it
        failed or was empty, so no written result is current), that result is ignored."""
        visit = self._recorder()
        try:
            results = self.produce(row, match_key, visit)
        except FATAL:
            raise
        except ComputeAbandoned:
            self._abandon(span, pending, match_key, started, visit)
            return [], 0, None
        except Exception as exc:  # noqa: BLE001 - a shared-phase failure fails the match for every member (§12.3)
            if not last and is_interrupted_open(exc):
                return list(pending), 0, str(exc)
            self._fail(span, pending, match_key, started, visit, exc)
            _tell_counts(span, visit, self.warned, [member.step for member in pending])
            return [], 0, None
        again: list[GroupMember] = []
        settled: list[str] = []
        written = 0
        text: str | None = None
        for member in pending:
            result = results[member.step]
            if not last and isinstance(result, Exception) and is_interrupted_open(result):
                text = text if text is not None else str(result)
                again.append(member)
                continue
            written += self._settle(span, member, result, match_key, started, visit, visibility)
            settled.append(member.step)
        _tell_counts(span, visit, self.warned, settled)
        return again, written, text

    def _settle(
        self,
        span: Step,
        member: GroupMember,
        result: GroupResult,
        match_key: int,
        started: float,
        visit: Visit,
        visibility: Visibility,
    ) -> int:
        """Record what one member did in a try, and write its rows. It returns 1 when the rows were written, else 0.
        A bronze write is not repeated: a write that fails is this member's failure."""
        counts = self.tally[member.step]
        counts["matches"] += 1
        if result is SkipReason.DONE:
            _tell_match(span, member.step, match_key, started, visit, "done")
            return 0
        if result is SkipReason.EMPTY:
            counts["empty"] += 1
            _tell_match(span, member.step, match_key, started, visit, "empty")
            return 0
        if isinstance(result, Exception):
            counts["failed"] += 1
            _failed(self.error, member.step, match_key, result)
            _tell_match(span, member.step, match_key, started, visit, "failed", error=result)
            return 0
        try:
            with visit.phase("write", member.step):
                # created on the first write, so a run whose matches all skip never opens a writer
                self.writer = self.writer if self.writer is not None else select_writer(self.cat, self.cat.storage)
                _write_match_bronze(
                    self.cat,
                    self.writer,
                    bronze_table(member.output_table),
                    member.schema,
                    result,
                    match_key=match_key,
                    visibility=visibility,
                    run_id=self.run_id,
                    now=self.now,
                )
        except FATAL:
            raise
        except Exception as exc:  # noqa: BLE001 - this member's write failed; the others stand (§12.3)
            counts["failed"] += 1
            _failed(self.error, member.step, match_key, exc)
            _tell_match(span, member.step, match_key, started, visit, "failed", error=exc)
            return 0
        counts["rows"] += result.data.num_rows
        _tell_match(span, member.step, match_key, started, visit, "written", rows=result.data.num_rows)
        return 1

    def _fail(
        self,
        span: Step,
        members: Sequence[GroupMember],
        match_key: int,
        started: float,
        visit: Visit,
        exc: BaseException,
    ) -> None:
        """The match failed for each of `members`: a failure before any scorer (the shared frame build, the lookup)."""
        for member in members:
            self.tally[member.step]["matches"] += 1
            self.tally[member.step]["failed"] += 1
            _failed(self.error, member.step, match_key, exc)
            _tell_match(span, member.step, match_key, started, visit, "failed", error=exc)

    def _abandon(
        self, span: Step, members: Sequence[GroupMember], match_key: int, started: float, visit: Visit
    ) -> None:
        """A stop or the hard deadline ended the visit: each of `members` counts as not reached. The item counts of
        the try are not told: the counts of a part of a match would read as a whole match."""
        for member in members:
            self.tally[member.step]["deferred"] += 1
            _tell_match(span, member.step, match_key, started, visit, "abandoned")


def run_per_match_group(
    cat: WorkingCatalog,
    *,
    step: str,
    members: Sequence[GroupMember],
    matches: Sequence[Any],
    match_key_of: Callable[[Any], int],
    produce: Callable[[Any, int, Visit], Mapping[str, GroupResult]],
    run_id: str,
    now: Callable[[], datetime],
    error: ErrorSink,
    writer: BronzeWriter | None = None,
    control: ComputeControl = UNBOUNDED,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[ComputeOutcome, ...]:
    """The per-match loop of a step GROUP: several scorers share one per-match input (one frame build), and each
    member keeps the semantics of a separate step (perf spec §7.3).

    `produce(row, match_key, visit)` returns one `GroupResult` per member name; `visit` is the recorder of the try
    (the step times its phases and counts its items on it, telemetry spec B5). A member's `MatchBronze` is written and
    swapped on its own; its `Exception` is recorded as that member's `compute_failed` (the other members are not
    affected); `SkipReason.EMPTY` counts as empty; `SkipReason.DONE` is silent. An exception raised by `produce`
    itself (before any scorer, e.g. the shared frame build) fails the match for every member. `FATAL` propagates.
    `control` works as in `run_per_match_bronze`; a `ComputeAbandoned` (from either scorer) writes NOTHING for the match
    and counts it as not reached for every member that is not settled. The returned outcomes are in `members` order,
    one per member name (the run records and logs them per name).

    A visit whose `produce` meets a file open that the operating system interrupted is tried again, after 1 s and
    after 5 s (local-install spec §6.5, `_GroupVisits`): `produce` must be safe to call again for the same match.
    `sleep` is the clock of those waits.

    `step` names the step or the group on the spans; a group's name is its member names joined with `+`. Each visited
    match is one `lakehouse.compute.match` span with the match's visibility (telemetry spec B2); the span holds every
    try of the visit and the waits. The visit reports one result for each member, and its item counts unless it was
    abandoned: the counts of a part of a match would read as a whole match. The run's checkpoint
    (`control.on_written`) is asked after the visit span has ended, once for each written member, so a publish that
    it makes holds the telemetry of the match that it holds (spec B7). A match that is not reached has no span.

    The loop holds the lines of the run's log object and ticks after each visit; the hold ends with the loop, also
    when the loop raises (telemetry spec B8). So the number of writes of that object depends on the loop's duration,
    not on the number of matches."""
    tally = {m.step: {"matches": 0, "rows": 0, "empty": 0, "failed": 0, "deferred": 0} for m in members}
    visits = _GroupVisits(
        cat=cat,
        step=step,
        members=members,
        produce=produce,
        run_id=run_id,
        now=now,
        error=error,
        writer=writer,
        control=control,
        sleep=sleep,
        tally=tally,
        warned={},
    )
    with held_log_lines():
        for index, row in enumerate(_then_tick(matches)):
            if not control.may_start_match():
                for member in members:
                    tally[member.step]["deferred"] += len(matches) - index
                break
            written = visits.visit(row, match_key_of(row))
            for _ in range(written):  # after the visit span has ended (spec B7)
                control.on_written()
    for (card, kind), count in sorted(visits.warned.items()):
        _log.info("compute warnings", extra={"step": step, "card": card, "warning": kind, "count": count})
    for member in members:
        _record_deferred(error, member.step, tally[member.step]["deferred"])
    return tuple(
        ComputeOutcome(
            step=m.step,
            matches=tally[m.step]["matches"],
            rows=tally[m.step]["rows"],
            empty_matches=tally[m.step]["empty"],
            failed_matches=tally[m.step]["failed"],
            deferred_matches=tally[m.step]["deferred"],
        )
        for m in members
    )


@runtime_checkable
class ComputeStepGroup(Protocol):
    """Several per-match computes that share one per-match input (perf spec §7.3): one frame build per match.

    The run sees one outcome per member name (`names`, in order), exactly as if they were separate steps."""

    @property
    def names(self) -> tuple[str, ...]: ...
    @property
    def output_tables(self) -> tuple[str, ...]: ...
    @property
    def layer(self) -> int: ...
    @property
    def input_select(self) -> str: ...
    @property
    def code_modules(self) -> Mapping[str, tuple[str, ...]]:
        """Each member's name -> the modules whose code its skip key digests (the summary event names the digest)."""
        ...

    def __call__(
        self,
        cat: WorkingCatalog,
        *,
        run_id: str,
        caps: ResourceCaps,
        now: Callable[[], datetime],
        error: ErrorSink,
        control: ComputeControl = UNBOUNDED,
    ) -> tuple[ComputeOutcome, ...]: ...


class ComputeStep(Protocol):
    """A per-match compute: reads `input_select`'s view(s), writes `output_table` bronze, returns its outcome.

    `layer` places the step in the run's build/compute alternation (spec D9): `layer=1` reads only layer-0 input
    views (`run_compute` runs it before the `+fct_actions` build); `layer=2` reads a layer-1 output view
    (`fct_actions`) and runs after that build. Only line_breaking is `layer=2` this cycle.

    The four attributes are read-only (properties): a step is immutable config, so the concrete steps are frozen
    dataclasses. A writable-attribute Protocol would reject a frozen dataclass (pyright reportAssignmentType), so
    they are declared as read-only here; a class attribute on a test fake satisfies a read-only property too.
    """

    @property
    def name(self) -> str: ...
    @property
    def output_table(self) -> str: ...
    @property
    def layer(self) -> int: ...
    @property
    def input_select(self) -> str: ...
    @property
    def code_modules(self) -> Mapping[str, tuple[str, ...]]:
        """The step's name -> the modules whose code its skip key digests (the summary event names the digest)."""
        ...

    def __call__(
        self,
        cat: WorkingCatalog,
        *,
        run_id: str,
        caps: ResourceCaps,
        now: Callable[[], datetime],
        error: ErrorSink,
        control: ComputeControl = UNBOUNDED,
    ) -> ComputeOutcome: ...


def _summary(outcome: ComputeOutcome, code_digest: str | None) -> dict[AttributeName, AttributeValue]:
    """The summary event of one card for one step run: what the `"compute step"` line holds, and the digest of the
    code that the card's skip key uses (it shows why a run recomputes every match). A step that failed before its
    digest was made has none, and the event then names none."""
    told: dict[AttributeName, AttributeValue] = {
        "lakehouse.card": outcome.step,
        "lakehouse.matches": outcome.matches,
        "lakehouse.rows": outcome.rows,
        "lakehouse.empty_matches": outcome.empty_matches,
        "lakehouse.failed_matches": outcome.failed_matches,
        "lakehouse.deferred_matches": outcome.deferred_matches,
    }
    if code_digest is not None:
        told["lakehouse.code_digest"] = code_digest
    return told


def _call_step(
    step: ComputeStep | ComputeStepGroup,
    cat: WorkingCatalog,
    *,
    run_id: str,
    caps: ResourceCaps,
    now: Callable[[], datetime],
    error: ErrorSink,
    control: ComputeControl,
    sleep: Callable[[float], None],
) -> tuple[ComputeOutcome, ...]:
    """Call one step or step group, and call it again when an interrupted file open left it before it asked for its
    first match: its discovery query (local-install spec §6.5). The step has written nothing then.

    The step gets a copy of `control` whose `stop` notes that the loop asked for a match (`may_start_match` asks
    `stop` before each match). After that note the step has written results, counts and telemetry, so an interrupted
    open that leaves it is the step's failure and the step is not called again."""
    names = "+".join(step.names if isinstance(step, ComputeStepGroup) else (step.name,))
    asked: list[bool] = []

    def stop() -> bool:
        asked.append(True)
        return control.stop()

    watched = dataclasses.replace(control, stop=stop)

    def call() -> tuple[ComputeOutcome, ...] | duckdb.IOException:
        try:
            if isinstance(step, ComputeStepGroup):
                return step(cat, run_id=run_id, caps=caps, now=now, error=error, control=watched)
            return (step(cat, run_id=run_id, caps=caps, now=now, error=error, control=watched),)
        except duckdb.IOException as exc:
            if asked and is_interrupted_open(exc):
                return exc  # as a value, so that it is not tried again; it is raised below
            raise

    def told(tries: int, text: str) -> None:
        _tell_interrupted(error, names, tries, text, step=names)

    produced = repeat_interrupted(call, told=told, sleep=sleep)
    if isinstance(produced, duckdb.IOException):
        raise produced
    return produced


def run_compute(
    cat: WorkingCatalog,
    *,
    run_id: str,
    caps: ResourceCaps,
    now: Callable[[], datetime],
    steps: Sequence[ComputeStep | ComputeStepGroup],
    layer: int,
    error: ErrorSink,
    control_for: Callable[[int], ComputeControl] = lambda _layer: UNBOUNDED,
    sleep: Callable[[float], None] = time.sleep,
) -> ComputeResult:
    """Run the steps whose `step.layer == layer`; a step that raises is recorded via `error` (and the run fails) and
    the rest of the layer still run (spec D9 layered seam). A step group reports one outcome per member name, and a
    group that raises records one `compute_failed` per member name (perf spec §7.3).

    A step that an interrupted file open leaves before it asked for its first match is called again (`_call_step`);
    `sleep` is the clock of those waits.

    Each step or group is one `lakehouse.compute.step` span with the step name, the layer, the backend and the
    library versions (telemetry spec B2), and one summary event for each card. A step that raises as a whole still
    gives each of its cards a summary, with zero counts, and its span ends failed: the card then shows a failed run,
    not no run."""
    # at call time: `input_key` imports this module for the two control reads
    from lakehouse.compute import input_key as ik

    outcomes: list[ComputeOutcome] = []
    libraries = ik.library_versions(ik.TRACKING_LIBRARIES)
    for step in steps:
        if step.layer != layer:
            continue
        names = step.names if isinstance(step, ComputeStepGroup) else (step.name,)
        attributes: dict[AttributeName, AttributeValue] = {
            "lakehouse.step": "+".join(names),
            "lakehouse.layer": layer,
            "lakehouse.backend": pitch_control_backend(),
            "lakehouse.library_versions": libraries,
        }
        with step_span("lakehouse.compute.step", attributes, log=_log) as span:
            digests: dict[str, str] = {}
            try:
                # Inside the step's failure handling: a digest that cannot be made is a failed step, as every other
                # failure of a step is. The step then does not run: it has no skip key without its digest.
                digests.update({name: ik.code_digest(step.code_modules[name]) for name in names})
                produced = _call_step(
                    step, cat, run_id=run_id, caps=caps, now=now, error=error, control=control_for(layer), sleep=sleep
                )
            except FATAL:
                raise
            except Exception as exc:  # noqa: BLE001 - a failing step is recorded (ops_errors) and the run goes on (§12.3)
                for name in names:
                    error(
                        kind="compute_failed",
                        message=f"{name}: {type(exc).__name__}: {exc}",
                        severity="error",
                        native=None,
                    )
                    _log.warning("compute step failed", extra={"step": name, "kind": type(exc).__name__})
                    summary = _summary(ComputeOutcome(name, 0, 0, 0, 0), digests.get(name))
                    span.event("lakehouse.compute.summary", summary)
                span.fail(type(exc).__name__)
                continue
            for outcome in produced:
                outcomes.append(outcome)
                _log.info(
                    "compute step",
                    extra={
                        "step": outcome.step,
                        "matches": outcome.matches,
                        "rows": outcome.rows,
                        "empty_matches": outcome.empty_matches,
                        "failed_matches": outcome.failed_matches,
                        "deferred_matches": outcome.deferred_matches,
                    },
                )
                span.event("lakehouse.compute.summary", _summary(outcome, digests[outcome.step]))
    return ComputeResult(outcomes=outcomes)
