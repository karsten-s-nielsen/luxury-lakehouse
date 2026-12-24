"""A file open that the operating system interrupted is tried again (local-install spec §6.5, owner decision O20; plan
Task 29).

The nightly of 2026-12-22 ended `failed` because DuckDB got `EINTR` ("Interrupted system call") when it opened a 12 KB
Parquet file on the external volume. Python repeats such a call by itself (PEP 475). DuckDB raises
`duckdb.IOException`, and the same connection then reads the same file.

The breaks these tests catch: a repeat that counts the items or the phase times of a match twice; a repeat that throws
the good result of the other member away, or writes it twice; a first match frame that is still alive when the second
one is built (two frames are twice the memory peak of a run); a repeat that goes on after a stop request; a repeat of
an error that is not an interrupted open; and an interrupted read before a visit, or before the first match of a step,
that ends the whole step for the night.
"""

from __future__ import annotations

import errno
import gc
import logging
import weakref
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast

import duckdb
import pyarrow as pa
import pytest
from driverkit import Row, StoringWriter, collected_lines, collected_spans, fake_catalog, tracking_lake
from lakekit import LakeKit

import lakehouse.catalog.working as working_module
from lakehouse.catalog.interrupted import INTERRUPTED, INTERRUPTED_WAITS, is_interrupted_open, repeat_interrupted
from lakehouse.compute import base
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import (
    ComputeOutcome,
    GroupMember,
    GroupResult,
    MatchBronze,
    SkipReason,
    run_compute,
    run_per_match_group,
)
from lakehouse.compute.control import ComputeAbandoned, ComputeControl
from lakehouse.compute.pitch_control import PITCH_CONTROL_SCHEMA
from lakehouse.compute.recorder import PhaseName, Visit
from lakehouse.compute.shape_graphs import SHAPE_GRAPH_SCHEMA
from lakehouse.errors import ConfigError

if TYPE_CHECKING:
    from lakehouse.bronze.writers import BronzeWriter

NOW = datetime(2026, 12, 22, 11, 47, tzinfo=UTC)
#: DuckDB's text of 2026-12-22 in its real form: the lake's folder, a DuckLake data file, the cause last. The file
#: name is not a real one.
EINTR_TEXT = (
    'IO Error: Cannot open file "/Volumes/Development/lakehouse/lake/data/main/gradientsports_matches/'
    'ducklake-00000000-0000-7000-8000-000000000001.parquet": Interrupted system call'
)
MISSING_TEXT = 'IO Error: Cannot open file "/lake/data/main/idsse_matches/x.parquet": No such file or directory'
_SCHEMA = pa.schema([pa.field("canonical_match_key", pa.int64())])
_RUN_LOGGER = "lakehouse.runs.run"


def _eintr() -> duckdb.IOException:
    return duckdb.IOException(EINTR_TEXT)


def _eintr_at(path: str) -> duckdb.IOException:
    """An interrupted open of the file `path`, so that each try of a test can have its own text."""
    return duckdb.IOException(f'IO Error: Cannot open file "{path}": {INTERRUPTED}')


def _bronze(rows: int) -> MatchBronze:
    table = pa.table({"canonical_match_key": pa.array([0] * rows, pa.int64())})
    return MatchBronze(data=table, source_hash="h" * 16)


class _Writes:
    """A bronze writer that stores nothing and keeps each (table, match) that was swapped in, in order."""

    def __init__(self) -> None:
        self.swapped: list[tuple[str, int]] = []
        self._pending: dict[int, str] = {}

    def write_table(self, put: Any, *, match_key: int, **_: Any) -> tuple[str, int]:
        self._pending[match_key] = str(put.table)
        return ("written", match_key)

    def swap(self, match_key: int, parts: Any, tables: Any, *, also: Any) -> None:
        also()
        self.swapped.append((self._pending.pop(match_key), match_key))


class _Clock:
    """The clock of the visit recorders of a test: it moves only when the test spends time."""

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def spend(self, seconds: float) -> None:
        self.now += seconds


@dataclass
class _Ran:
    """What one call of the loop left behind."""

    outcomes: dict[str, ComputeOutcome]
    errors: list[dict[str, Any]]
    sleeps: list[float]
    writer: _Writes
    spans: list[Any]
    lines: list[logging.LogRecord]
    written_after: list[int] = field(default_factory=list[int])  # the count of ended spans at each `on_written`

    def of(self, kind: str) -> list[dict[str, Any]]:
        return [error for error in self.errors if error["kind"] == kind]

    def results(self) -> dict[str, list[dict[str, Any]]]:
        """Each card's result events of the visit spans. One result event gives one row of `ops_card_matches`."""
        found: dict[str, list[dict[str, Any]]] = {}
        for event in self._events("lakehouse.compute.result"):
            found.setdefault(str(event["lakehouse.card"]), []).append(event)
        return found

    def counts(self) -> list[tuple[str, str, str, int]]:
        """Each count event of the visit spans as (card, kind, reason, items), sorted."""
        return sorted(
            (
                str(event["lakehouse.card"]),
                str(event["lakehouse.kind"]),
                str(event["lakehouse.reason"]),
                int(event["lakehouse.items"]),
            )
            for event in self._events("lakehouse.compute.count")
        )

    def visits(self) -> list[Any]:
        return [span for span in self.spans if span.name == "lakehouse.compute.match"]

    def _events(self, name: str) -> list[dict[str, Any]]:
        return [dict(event.attributes or {}) for span in self.visits() for event in span.events if event.name == name]


Produce = Callable[[Any, int, Visit], Mapping[str, GroupResult]]


def _loop(
    produce: Produce,
    *,
    members: Sequence[str] = ("demo",),
    matches: Sequence[int] = (1,),
    cat: Any = None,
    writer: _Writes | None = None,
    stop: Callable[[], bool] | None = None,
    hard_deadline: datetime | None = None,
    now: Callable[[], datetime] = lambda: NOW,
    sleep: Callable[[float], None] | None = None,
) -> _Ran:
    """Run the loop of a step or a step group on a fake catalog, with a clock of the waits that does not wait."""
    ran = _Ran({}, [], [], writer if writer is not None else _Writes(), [], [])

    def record(**told: Any) -> None:
        ran.errors.append(told)

    with collected_spans() as spans, collected_lines(_RUN_LOGGER) as lines:
        control = ComputeControl(
            soft_deadline=None,
            hard_deadline=hard_deadline,
            now=now,
            stop=stop if stop is not None else (lambda: False),
            on_written=lambda: ran.written_after.append(len(spans)),
        )
        outcomes = run_per_match_group(
            cat if cat is not None else fake_catalog(),
            step="+".join(members),
            members=tuple(GroupMember(name, f"{name}_values", _SCHEMA) for name in members),
            matches=list(matches),
            match_key_of=int,
            produce=produce,
            run_id="run-eintr",
            now=lambda: NOW,
            error=cast("Any", record),
            writer=cast("BronzeWriter", ran.writer),
            control=control,
            sleep=sleep if sleep is not None else ran.sleeps.append,
        )
        ran.spans, ran.lines = spans, lines
    ran.outcomes = {outcome.step: outcome for outcome in outcomes}
    return ran


def _tally(outcome: ComputeOutcome) -> tuple[int, int, int, int, int]:
    """(matches, rows, empty, failed, deferred) of one outcome."""
    return (
        outcome.matches,
        outcome.rows,
        outcome.empty_matches,
        outcome.failed_matches,
        outcome.deferred_matches,
    )


# --- the test of the error, and the repeat of one call ---------------------------------------------------------------


def test_only_duckdbs_io_error_with_the_text_is_an_interrupted_open() -> None:
    assert INTERRUPTED == "Interrupted system call"
    assert is_interrupted_open(_eintr())
    assert not is_interrupted_open(duckdb.IOException(MISSING_TEXT))  # a missing file fails at once, as before
    assert not is_interrupted_open(duckdb.InvalidInputException(f"Wrong encryption key: {INTERRUPTED}"))
    # Python repeats its own interrupted call (PEP 475): one that reaches this code is not DuckDB's open
    assert not is_interrupted_open(InterruptedError(errno.EINTR, INTERRUPTED))
    assert not is_interrupted_open(ValueError(INTERRUPTED))


def test_a_call_is_repeated_after_one_second_and_after_five() -> None:
    calls, told, sleeps = list[int](), list[tuple[int, str]](), list[float]()

    def call() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise _eintr()
        return "read"

    assert repeat_interrupted(call, told=lambda tries, text: told.append((tries, text)), sleep=sleeps.append) == "read"
    assert sleeps == [1.0, 5.0] == list(INTERRUPTED_WAITS)
    assert told == [(3, EINTR_TEXT)]  # once, after the last try, with the number of tries


def test_the_error_of_the_last_try_goes_to_the_caller() -> None:
    calls, told, sleeps = list[int](), list[tuple[int, str]](), list[float]()

    def call() -> str:
        calls.append(1)
        raise _eintr()

    with pytest.raises(duckdb.IOException, match=INTERRUPTED):
        repeat_interrupted(call, told=lambda tries, text: told.append((tries, text)), sleep=sleeps.append)
    assert len(calls) == 3 and sleeps == [1.0, 5.0] and told == [(3, EINTR_TEXT)]


def test_a_call_with_no_repeat_tells_nothing() -> None:
    told, sleeps = list[tuple[int, str]](), list[float]()
    assert repeat_interrupted(lambda: 7, told=lambda tries, text: told.append((tries, text)), sleep=sleeps.append) == 7

    def missing() -> int:
        raise duckdb.IOException(MISSING_TEXT)

    with pytest.raises(duckdb.IOException, match="No such file"):
        repeat_interrupted(missing, told=lambda tries, text: told.append((tries, text)), sleep=sleeps.append)
    assert told == [] and sleeps == []


def test_another_error_in_the_second_try_ends_the_repeat_and_is_told() -> None:
    calls, told, sleeps = list[int](), list[tuple[int, str]](), list[float]()

    def call() -> int:
        calls.append(1)
        if len(calls) == 1:
            raise _eintr()
        raise duckdb.IOException(MISSING_TEXT)

    with pytest.raises(duckdb.IOException, match="No such file"):
        repeat_interrupted(call, told=lambda tries, text: told.append((tries, text)), sleep=sleeps.append)
    assert len(calls) == 2 and sleeps == [1.0] and told == [(2, EINTR_TEXT)]


def test_the_told_text_is_that_of_the_first_interrupted_open() -> None:
    """The tries of one call can be interrupted at different files. The text that is told is the first one: it names
    the file where the trouble began."""
    paths = iter(["/lake/first.parquet", "/lake/second.parquet"])
    told, sleeps = list[tuple[int, str]](), list[float]()

    def call() -> str:
        path = next(paths, None)
        if path is not None:
            raise _eintr_at(path)
        return "read"

    assert repeat_interrupted(call, told=lambda tries, text: told.append((tries, text)), sleep=sleeps.append) == "read"
    assert told == [(3, str(_eintr_at("/lake/first.parquet")))]


# --- the visit of a match ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize("where", ["check", "build", "score"])
def test_an_interrupted_open_in_a_visit_succeeds_on_the_second_try(where: str) -> None:
    """The skip check and the frame build are shared phases: `produce` raises. A scorer's error is that member's
    result. In each place the second try gives the result, with one warning and no error."""
    calls: list[int] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        calls.append(match_key)
        first = len(calls) == 1
        if where == "score":
            return {"demo": _eintr() if first else _bronze(2)}
        with visit.phase(cast("PhaseName", where), "demo"):
            if first:
                raise _eintr()
        return {"demo": _bronze(2)}

    ran = _loop(produce, matches=[5662])
    assert calls == [5662, 5662] and ran.sleeps == [1.0]
    assert _tally(ran.outcomes["demo"]) == (1, 2, 0, 0, 0)
    assert ran.writer.swapped == [("demo_values", 5662)] and ran.written_after == [1]
    assert ran.errors == [
        {
            "kind": "interrupted_open",
            "severity": "warning",
            "native": None,
            "message": f"demo: match_key=5662: 2 tries: {EINTR_TEXT}",
        }
    ]
    assert [told["lakehouse.outcome"] for told in ran.results()["demo"]] == ["written"]
    # One line at WARNING. Its message is a fixed text, because the Logs table of the Runs page shows the message:
    # the file path and the match key are in the fields of the line.
    [line] = [record for record in ran.lines if record.levelno == logging.WARNING]
    message = line.getMessage()
    assert "/" not in message and "5662" not in message and INTERRUPTED not in message
    assert (line.__dict__["step"], line.__dict__["match_key"], line.__dict__["tries"]) == ("demo", 5662, 2)
    assert line.__dict__["error"] == EINTR_TEXT


@pytest.mark.parametrize("where", ["raised", "result"])
def test_three_interrupted_tries_fail_the_match_with_one_error(where: str) -> None:
    calls: list[int] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        calls.append(match_key)
        if where == "raised":
            raise _eintr()
        return {"demo": _eintr()}

    ran = _loop(produce)
    assert len(calls) == 3 and ran.sleeps == [1.0, 5.0]  # the waits are 1 s and 5 s: three tries, never a fourth
    [failed] = ran.of("compute_failed")
    assert failed["severity"] == "error"
    assert failed["message"] == f"demo: match_key=1 failed: IOException: {EINTR_TEXT}"
    [warning] = ran.of("interrupted_open")
    assert warning["severity"] == "warning" and warning["message"] == f"demo: match_key=1: 3 tries: {EINTR_TEXT}"
    assert len(ran.errors) == 2
    assert _tally(ran.outcomes["demo"]) == (1, 0, 0, 1, 0)
    [told] = ran.results()["demo"]
    assert (told["lakehouse.outcome"], told["lakehouse.error_type"]) == ("failed", "IOException")
    assert ran.writer.swapped == []


@pytest.mark.parametrize("where", ["raised", "result"])
def test_the_warning_of_a_visit_has_the_text_of_the_first_interrupted_open(where: str) -> None:
    """The tries of a visit can be interrupted at different files, and so can the members of one try. The warning and
    the log line have the first text: that of the first try, and in it that of the first member."""
    calls: list[int] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        calls.append(match_key)
        if len(calls) == 1 and where == "raised":
            raise _eintr_at("/lake/try-1.parquet")
        if len(calls) == 1:
            return {"one": _eintr_at("/lake/try-1.parquet"), "two": _eintr_at("/lake/try-1-member-2.parquet")}
        if len(calls) == 2:
            return {"one": _eintr_at("/lake/try-2.parquet"), "two": _bronze(1)}
        return {"one": _bronze(1), "two": _bronze(1)}

    ran = _loop(produce, members=("one", "two"))
    first = str(_eintr_at("/lake/try-1.parquet"))
    assert len(calls) == 3 and ran.of("compute_failed") == []
    [warning] = ran.of("interrupted_open")
    assert warning["message"] == f"one+two: match_key=1: 3 tries: {first}"
    [line] = [record for record in ran.lines if record.levelno == logging.WARNING]
    assert (line.__dict__["tries"], line.__dict__["error"]) == (3, first)


# Each case makes its own error. One error object for every case of a parameter would keep the traceback of each
# raise, and with it the frames and their catalogs, until the test process ends.
@pytest.mark.parametrize(
    "make",
    [
        lambda: duckdb.IOException(MISSING_TEXT),
        lambda: InterruptedError(errno.EINTR, INTERRUPTED),
        lambda: ValueError(f"bad frame: {INTERRUPTED}"),
    ],
    ids=["missing_file", "pythons_own_eintr", "another_class"],
)
@pytest.mark.parametrize("where", ["raised", "result"])
def test_an_error_that_is_not_an_interrupted_open_is_tried_once(make: Callable[[], Exception], where: str) -> None:
    error = make()
    calls: list[int] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        calls.append(match_key)
        if where == "raised":
            raise error
        return {"demo": error}

    ran = _loop(produce)
    assert calls == [1] and ran.sleeps == []
    [failed] = ran.errors
    assert failed["kind"] == "compute_failed" and type(error).__name__ in failed["message"]
    assert _tally(ran.outcomes["demo"]) == (1, 0, 0, 1, 0)


def _two_members(
    clock: _Clock,
    writer: _Writes,
    b_results: Sequence[GroupResult],
    *,
    a_result: GroupResult | None = None,
    scored: list[str] | None = None,
    written_before: list[list[tuple[str, int]]] | None = None,
) -> Produce:
    """The `produce` of a group of the members `a` and `b`, in the form of the real one (`tracking_steps`): one shared
    skip check, one shared build for the members that are not current, one scorer for each of those.

    `a` gives `a_result` in every try, or two rows when `a_result` is None. `b` gives `b_results` in the order of the
    tries. A member whose rows were swapped in is current in a later try: `produce` then skips it and names only the
    other member in the build, so that member has the whole build time.
    """
    tries: list[int] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        tries.append(match_key)
        number = len(tries)
        if written_before is not None:
            written_before.append(list(writer.swapped))
        results: dict[str, GroupResult] = {}
        with visit.phase("check", "a", "b"):
            clock.spend(0.010)
            for name in ("a", "b"):
                if (f"{name}_values", match_key) in writer.swapped:
                    results[name] = SkipReason.DONE
        stale = [name for name in ("a", "b") if name not in results]
        with visit.phase("build", *stale):
            clock.spend(0.300 if number == 1 else 0.020)
        for name in stale:
            with visit.phase("score", name):
                clock.spend(0.050 if name == "a" else 0.070)
                visit.count(name, "input", "", 7 if name == "a" else 9)
                if scored is not None:
                    scored.append(name)
            if name == "a":
                results[name] = a_result if a_result is not None else _bronze(2)
            else:
                results[name] = b_results[number - 1]
        return results

    return produce


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    """The clock of every visit recorder that the loop makes."""
    fake = _Clock()

    def visit(cards: Sequence[str]) -> Visit:
        return Visit(cards, clock=fake)

    monkeypatch.setattr(base, "Visit", visit)
    return fake


def test_a_member_that_finished_is_written_before_the_repeat_and_counts_once(clock: _Clock) -> None:
    """Member `a` finished in the first try, and member `b` was interrupted. The loop writes `a` before it repeats,
    so the repeated `produce` skips `a`: its score is not lost and not done twice. The item counts of both members are
    those of a match with no repeat. The phase times of each member are those of the try that settled it."""
    writer, scored, written_before = _Writes(), list[str](), list[list[tuple[str, int]]]()
    produce = _two_members(clock, writer, [_eintr(), _bronze(3)], scored=scored, written_before=written_before)
    ran = _loop(produce, members=("a", "b"), writer=writer)

    assert written_before == [[], [("a_values", 1)]]  # `a` was swapped in before the second `produce`
    assert scored == ["a", "b", "b"]  # the scorer of `a` ran once
    assert writer.swapped == [("a_values", 1), ("b_values", 1)]
    assert (_tally(ran.outcomes["a"]), _tally(ran.outcomes["b"])) == ((1, 2, 0, 0, 0), (1, 3, 0, 0, 0))
    assert ran.sleeps == [1.0] and ran.of("compute_failed") == []
    [warning] = ran.errors
    assert warning["message"] == f"a+b: match_key=1: 2 tries: {EINTR_TEXT}"
    # the counts of a match with no repeat: 7 for `a` and 9 for `b`, each one time (not 18 for `b`)
    assert ran.counts() == [("a", "input", "", 7), ("b", "input", "", 9)]
    [a], [b] = ran.results()["a"], ran.results()["b"]
    assert (a["lakehouse.outcome"], b["lakehouse.outcome"]) == ("written", "written")
    # `a` from the first try: half of the shared check (10 ms) and of the shared build (300 ms), its own score
    assert (a["lakehouse.check_ms"], a["lakehouse.build_ms"], a["lakehouse.score_ms"]) == (5, 150, 50)
    # `b` from the second try only: half of that try's check, the whole build of 20 ms (not 150 + 20), one score
    assert (b["lakehouse.check_ms"], b["lakehouse.build_ms"], b["lakehouse.score_ms"]) == (5, 20, 70)
    assert len(ran.visits()) == 1  # one visit span holds every try
    assert ran.written_after == [1, 1]  # the checkpoint is asked after the visit span has ended, for each write


def test_the_written_member_stands_when_the_repeats_fail_too(clock: _Clock) -> None:
    writer = _Writes()
    ran = _loop(_two_members(clock, writer, [_eintr(), _eintr(), _eintr()]), members=("a", "b"), writer=writer)
    assert ran.sleeps == [1.0, 5.0]
    assert writer.swapped == [("a_values", 1)]
    assert (_tally(ran.outcomes["a"]), _tally(ran.outcomes["b"])) == ((1, 2, 0, 0, 0), (1, 0, 0, 1, 0))
    [failed] = ran.of("compute_failed")
    assert failed["message"] == f"b: match_key=1 failed: IOException: {EINTR_TEXT}"
    [warning] = ran.of("interrupted_open")
    assert ": 3 tries: " in warning["message"]
    assert [told["lakehouse.outcome"] for told in ran.results()["a"]] == ["written"]
    assert [told["lakehouse.outcome"] for told in ran.results()["b"]] == ["failed"]
    assert ran.counts() == [("a", "input", "", 7), ("b", "input", "", 9)]


@pytest.mark.parametrize(
    ("a_result", "tally", "outcome"),
    [(ValueError("bad frame"), (1, 0, 0, 1, 0), "failed"), (SkipReason.EMPTY, (1, 0, 1, 0, 0), "empty")],
    ids=["failed", "empty"],
)
def test_a_member_that_was_settled_with_no_rows_has_one_result_after_the_repeat(
    clock: _Clock, a_result: GroupResult, tally: tuple[int, int, int, int, int], outcome: str
) -> None:
    """A member that failed or was empty in the first try has no written result, so the repeated `produce` scores it
    again. The loop ignores that second result: the member has one error, one count and one result."""
    writer, scored = _Writes(), list[str]()
    produce = _two_members(clock, writer, [_eintr(), _bronze(3)], a_result=a_result, scored=scored)
    ran = _loop(produce, members=("a", "b"), writer=writer)
    assert scored == ["a", "b", "a", "b"]  # the repeat scored `a` again
    assert (_tally(ran.outcomes["a"]), _tally(ran.outcomes["b"])) == (tally, (1, 3, 0, 0, 0))
    assert len(ran.of("compute_failed")) == (1 if outcome == "failed" else 0)
    assert [told["lakehouse.outcome"] for told in ran.results()["a"]] == [outcome]
    assert [told["lakehouse.outcome"] for told in ran.results()["b"]] == ["written"]
    assert ran.counts() == [("a", "input", "", 7), ("b", "input", "", 9)]
    assert writer.swapped == [("b_values", 1)]


@pytest.mark.parametrize("how", ["stop", "hard_deadline"])
def test_a_stop_during_the_wait_ends_the_visit_and_the_written_member_stands(clock: _Clock, how: str) -> None:
    """The stop is asked after the wait, so a stop request or a hard deadline that comes during the wait counts. The
    member that is not settled is not reached; the written one has one count and one row."""
    writer, scored, waited = _Writes(), list[str](), list[float]()
    produce = _two_members(clock, writer, [_eintr(), _bronze(3)], scored=scored)
    ran = _loop(
        produce,
        members=("a", "b"),
        writer=writer,
        sleep=waited.append,  # the stop request, or the deadline, comes during this wait
        stop=(lambda: bool(waited)) if how == "stop" else None,
        hard_deadline=NOW + timedelta(seconds=0.5) if how == "hard_deadline" else None,
        now=lambda: NOW + timedelta(seconds=sum(waited)),
    )
    assert waited == [1.0] and scored == ["a", "b"]  # no second try
    assert writer.swapped == [("a_values", 1)]
    assert (_tally(ran.outcomes["a"]), _tally(ran.outcomes["b"])) == ((1, 2, 0, 0, 0), (0, 0, 0, 0, 1))
    assert [told["lakehouse.outcome"] for told in ran.results()["a"]] == ["written"]
    assert [told["lakehouse.outcome"] for told in ran.results()["b"]] == ["abandoned"]
    assert ran.of("compute_failed") == []
    assert ran.counts() == [("a", "input", "", 7)]  # the counts of a part of a match are not sent
    [warning] = ran.of("interrupted_open")  # the interrupted open is told, also with no second try
    assert warning["message"] == f"a+b: match_key=1: 1 tries: {EINTR_TEXT}"


def test_a_scorer_that_is_abandoned_in_the_second_try_leaves_the_written_member(clock: _Clock) -> None:
    writer = _Writes()
    first = _two_members(clock, writer, [_eintr()])
    tries: list[int] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        tries.append(match_key)
        if len(tries) == 2:
            raise ComputeAbandoned("the hard deadline")
        return first(row, match_key, visit)

    ran = _loop(produce, members=("a", "b"), writer=writer)
    assert tries == [1, 1] and ran.sleeps == [1.0]
    assert writer.swapped == [("a_values", 1)]
    assert (_tally(ran.outcomes["a"]), _tally(ran.outcomes["b"])) == ((1, 2, 0, 0, 0), (0, 0, 0, 0, 1))
    assert [told["lakehouse.outcome"] for told in ran.results()["a"]] == ["written"]
    assert [told["lakehouse.outcome"] for told in ran.results()["b"]] == ["abandoned"]
    assert ran.of("compute_failed") == [] and ran.counts() == [("a", "input", "", 7)]


# --- the first frame is freed before the second build ----------------------------------------------------------------

_MK, _HOME, _AWAY = 7, 100, 200


def _frame() -> Any:
    import pandas as pd  # pyright: ignore[reportMissingTypeStubs]

    return pd.DataFrame(
        {
            "game_id": [_MK, _MK, _MK],
            "team_id": [_HOME, _AWAY, None],
            "is_ball": [False, False, True],
            "frame_id": [0, 0, 0],
        }
    )


def _pitch_rows() -> pa.Table:
    return pa.table(
        {
            "canonical_match_key": pa.array([_MK, _MK], pa.int64()),
            "period": pa.array([1, 1], pa.int32()),
            "frame": pa.array([0, 0], pa.int32()),
            "canonical_team_key": pa.array([_HOME, _AWAY], pa.int64()),
            "control_fraction": pa.array([0.6, 0.4], pa.float64()),
        },
        schema=PITCH_CONTROL_SCHEMA,
    )


def _shape_rows() -> pa.Table:
    return pa.table(
        {
            "canonical_match_key": pa.array([_MK], pa.int64()),
            "period": pa.array([1], pa.int32()),
            "frame": pa.array([0], pa.int32()),
            "canonical_player_key": pa.array([2], pa.int64()),
            "position_label": pa.array(["RCB"], pa.string()),
        },
        schema=SHAPE_GRAPH_SCHEMA,
    )


def test_the_first_frame_is_not_alive_when_the_second_build_starts(monkeypatch: pytest.MonkeyPatch) -> None:
    """A frame build is the memory peak of a run (ADR-017), so two frames at a time must not happen. This is the real
    step group, and the interrupted read is inside its scorer: the real `produce` stores that exception in its results,
    and the exception's traceback holds `produce` with the results and the frame. That is a reference cycle, which
    only a collection frees. The automatic collection is off in the test, so a loop that only drops its own references
    fails here."""
    monkeypatch.setattr(base, "INTERRUPTED_WAITS", (0.0, 0.0))  # the group gives the loop no clock: do not wait
    conn = tracking_lake()
    try:
        writer = StoringWriter(conn)
        frames: list[weakref.ReferenceType[Any]] = []
        alive_at_build: list[int] = []
        scores: list[str] = []
        errors: list[dict[str, Any]] = []

        def build(cat: Any, match_key: int, **_: Any) -> Any:
            alive_at_build.append(sum(1 for frame in frames if frame() is not None))
            frame = _frame()
            frames.append(weakref.ref(frame))
            return frame

        def pitch(frame: Any, **_: Any) -> pa.Table:
            return _pitch_rows()

        def shape(frame: Any, **_: Any) -> pa.Table:
            scores.append("shape")
            if len(scores) == 1:
                raise _eintr()  # raised inside the scorer: its traceback holds `produce` and the frame
            return _shape_rows()

        def record(**told: Any) -> None:
            errors.append(told)

        group = ts.TrackingFrameMetrics(
            frame_builder=build,
            pitch_scorer=pitch,
            shape_scorer=shape,
            writer=cast("Any", writer),
        )
        cat: Any = type("_Cat", (), {"conn": conn, "storage": None})()
        gc.disable()
        try:
            outcomes = group(cat, run_id="run-eintr", caps=cast("Any", None), now=lambda: NOW, error=record)
        finally:
            gc.enable()
    finally:
        conn.close()
    assert alive_at_build == [0, 0]  # two builds, and the first frame was gone before the second one started
    assert [outcome.rows for outcome in outcomes] == [2, 1]
    assert writer.writes == [("pitch_control_values", _MK), ("shape_graph_labels", _MK)]
    assert [error["kind"] for error in errors] == ["interrupted_open"]


# --- the visibility lookup of a match, and the discovery query of a step ---------------------------------------------


class _FlakyLookups:
    """A connection for the write loop whose only query is the visibility lookup. The lookup of a match is
    interrupted as many times as `failures` gives for it."""

    def __init__(self, failures: Mapping[int, int]) -> None:
        self._left = dict(failures)
        self.lookups: list[int] = []

    def execute(self, sql: str, params: Any = None) -> Row:
        match_key = int(params[0])
        self.lookups.append(match_key)
        if self._left.get(match_key, 0) > 0:
            self._left[match_key] -= 1
            raise _eintr()
        return Row([False])


class _Step:
    """A single step for `run_compute`. `discover` stands for the step's discovery query, and `after` for what the
    step does after its loop."""

    name = "demo"
    output_table = "demo_values"
    layer = 1
    input_select = "+fct_tracking_frames"
    code_modules: Mapping[str, tuple[str, ...]] = {"demo": ("lakehouse.compute.control",)}

    def __init__(
        self,
        matches: Sequence[int],
        sleep: Callable[[float], None],
        *,
        discover: Callable[[int], None] | None = None,
        after: Callable[[], None] | None = None,
    ) -> None:
        self._matches, self._sleep, self._discover, self._after = list(matches), sleep, discover, after
        self.calls = 0
        self.visited: list[int] = []
        self.writer = _Writes()

    def _produce(self, row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        self.visited.append(match_key)
        return {"demo": _bronze(2)}

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: ComputeControl
    ) -> ComputeOutcome:
        self.calls += 1
        if self._discover is not None:
            self._discover(self.calls)
        (outcome,) = run_per_match_group(
            cat,
            step=self.name,
            members=(GroupMember(self.name, self.output_table, _SCHEMA),),
            matches=self._matches,
            match_key_of=int,
            produce=self._produce,
            run_id=run_id,
            now=now,
            error=error,
            writer=cast("BronzeWriter", self.writer),
            control=control,
            sleep=self._sleep,
        )
        if self._after is not None:
            self._after()
        return outcome


@dataclass
class _Computed:
    outcomes: list[ComputeOutcome]
    errors: list[dict[str, Any]]
    sleeps: list[float]
    spans: list[Any]
    lines: list[logging.LogRecord] = field(default_factory=list[logging.LogRecord])

    def of(self, kind: str) -> list[dict[str, Any]]:
        return [error for error in self.errors if error["kind"] == kind]


def _compute(make: Callable[[Callable[[float], None]], _Step], *, conn: Any = None) -> tuple[_Step, _Computed]:
    """`run_compute` on one step that `make` builds with the clock of the waits."""
    computed = _Computed([], [], [], [])

    def record(**told: Any) -> None:
        computed.errors.append(told)

    step = make(computed.sleeps.append)
    cat: Any = fake_catalog() if conn is None else type("_Cat", (), {"conn": conn, "storage": None})()
    with collected_spans() as spans, collected_lines(_RUN_LOGGER) as lines:
        result = run_compute(
            cat,
            run_id="run-eintr",
            caps=cast("Any", None),
            now=lambda: NOW,
            steps=[cast("Any", step)],
            layer=1,
            error=cast("Any", record),
            sleep=computed.sleeps.append,
        )
        computed.spans, computed.lines = spans, lines
    computed.outcomes = result.outcomes
    return step, computed


def test_an_interrupted_visibility_lookup_is_repeated_and_every_match_is_visited() -> None:
    """The loop reads the visibility of a match before the visit, outside the failure handling of the match. One
    interrupted open there ended the whole step for the night."""
    conn = _FlakyLookups({2: 1})
    step, computed = _compute(lambda sleep: _Step([1, 2, 3, 4], sleep), conn=conn)
    assert step.visited == [1, 2, 3, 4]
    assert conn.lookups == [1, 2, 2, 3, 4] and computed.sleeps == [1.0]
    [outcome] = computed.outcomes
    assert _tally(outcome) == (4, 8, 0, 0, 0)
    [warning] = computed.errors
    assert (warning["kind"], warning["severity"]) == ("interrupted_open", "warning")
    assert warning["message"] == f"demo: match_key=2: 2 tries: {EINTR_TEXT}"


def test_a_lookup_that_stays_interrupted_fails_that_match_alone() -> None:
    conn = _FlakyLookups({2: 3})
    step, computed = _compute(lambda sleep: _Step([1, 2, 3, 4], sleep), conn=conn)
    assert step.visited == [1, 3, 4]  # the third and the fourth match are visited
    assert conn.lookups == [1, 2, 2, 2, 3, 4] and computed.sleeps == [1.0, 5.0]
    [outcome] = computed.outcomes
    assert _tally(outcome) == (4, 6, 0, 1, 0)
    [failed] = computed.of("compute_failed")
    assert failed["message"] == f"demo: match_key=2 failed: IOException: {EINTR_TEXT}"
    [warning] = computed.of("interrupted_open")
    assert warning["message"] == f"demo: match_key=2: 3 tries: {EINTR_TEXT}"
    assert len(computed.errors) == 2
    # the telemetry of that match says `private`: the rule of the lookup for a match that it cannot resolve
    [visit] = [
        span
        for span in computed.spans
        if span.name == "lakehouse.compute.match" and (span.attributes or {})["lakehouse.match_key"] == 2
    ]
    assert (visit.attributes or {})["lakehouse.visibility"] == "private"
    [told] = [dict(event.attributes or {}) for event in visit.events]
    assert (told["lakehouse.outcome"], told["lakehouse.error_type"]) == ("failed", "IOException")
    assert step.writer.swapped == [("demo_values", 1), ("demo_values", 3), ("demo_values", 4)]


def test_another_error_of_the_lookup_ends_the_step_as_before() -> None:
    class _Missing:
        def execute(self, sql: str, params: Any = None) -> Row:
            raise duckdb.IOException(MISSING_TEXT)

    step, computed = _compute(lambda sleep: _Step([1, 2], sleep), conn=_Missing())
    assert step.visited == [] and computed.sleeps == [] and computed.outcomes == []
    [failed] = computed.errors
    assert failed["kind"] == "compute_failed" and failed["message"] == f"demo: IOException: {MISSING_TEXT}"


def test_an_interrupted_discovery_query_calls_the_step_again() -> None:
    def discover(call: int) -> None:
        if call == 1:
            raise _eintr()

    step, computed = _compute(lambda sleep: _Step([1, 2], sleep, discover=discover))
    assert step.calls == 2 and step.visited == [1, 2] and computed.sleeps == [1.0]
    [outcome] = computed.outcomes
    assert _tally(outcome) == (2, 4, 0, 0, 0)
    assert computed.errors == [
        {"kind": "interrupted_open", "severity": "warning", "native": None, "message": f"demo: 2 tries: {EINTR_TEXT}"}
    ]
    [line] = [record for record in computed.lines if record.levelno == logging.WARNING]
    assert "/" not in line.getMessage() and INTERRUPTED not in line.getMessage()  # the text is in the fields
    assert (line.__dict__["step"], line.__dict__["tries"], line.__dict__["error"]) == ("demo", 2, EINTR_TEXT)


def test_a_discovery_query_that_stays_interrupted_fails_the_step() -> None:
    def discover(call: int) -> None:
        raise _eintr()

    step, computed = _compute(lambda sleep: _Step([1, 2], sleep, discover=discover))
    assert step.calls == 3 and step.visited == [] and computed.sleeps == [1.0, 5.0] and computed.outcomes == []
    [failed] = computed.of("compute_failed")
    assert failed["message"] == f"demo: IOException: {EINTR_TEXT}"
    [warning] = computed.of("interrupted_open")
    assert warning["message"] == f"demo: 3 tries: {EINTR_TEXT}"


def test_an_interrupted_open_after_the_first_match_does_not_call_the_step_again() -> None:
    """After the loop asked for its first match the step has written results, counts and telemetry. The run does not
    call it again: the error is the step's failure, as before."""

    def after() -> None:
        raise _eintr()

    step, computed = _compute(lambda sleep: _Step([1, 2], sleep, after=after))
    assert step.calls == 1 and step.visited == [1, 2] and computed.sleeps == []
    [failed] = computed.errors
    assert failed["kind"] == "compute_failed" and failed["message"] == f"demo: IOException: {EINTR_TEXT}"


# --- the ATTACH of the working copy -----------------------------------------------------------------------------------


def _flaky_attach(monkeypatch: pytest.MonkeyPatch, errors: Sequence[Exception]) -> list[str]:
    """Make the next `ATTACH` calls of the working copy raise `errors` in order; later calls are the real one. It
    returns the list of the attach calls."""
    real, left, calls = working_module.attach_or_config_error, list(errors), list[str]()

    def attach(conn: duckdb.DuckDBPyConnection, attach_sql: str, *, key_present: bool) -> None:
        calls.append("ATTACH")
        if left:
            raise left.pop(0)
        real(conn, attach_sql, key_present=key_present)

    monkeypatch.setattr(working_module, "attach_or_config_error", attach)
    return calls


def test_an_interrupted_attach_succeeds_on_the_second_try_with_a_log_line(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A run attaches its working copy again after each commit and after each dbt build. An interrupted open of the
    catalog file there ended the run."""
    cat = kit.catalog(run_id="attach-eintr")
    try:
        cat.conn.execute("CREATE TABLE lake.main.kept AS SELECT 7 AS n")
        cat.detach()
        calls, sleeps = _flaky_attach(monkeypatch, [_eintr()]), list[float]()
        with collected_lines("lakehouse.catalog.working") as lines:
            cat.attach(sleep=sleeps.append)
        assert calls == ["ATTACH", "ATTACH"] and sleeps == [1.0]
        assert cat.conn.execute("SELECT n FROM lake.main.kept").fetchall() == [(7,)]  # attached: the copy reads
        # an attach has no catalog to hold a row, so the repeat leaves its log line only
        [line] = [record for record in lines if record.levelno == logging.WARNING]
        assert "/" not in line.getMessage() and INTERRUPTED not in line.getMessage()
        assert (line.__dict__["tries"], line.__dict__["error"]) == (2, EINTR_TEXT)
    finally:
        cat.close()


@pytest.mark.parametrize(
    "make",
    [
        lambda: ConfigError("cannot open the encrypted lake: the encryption key is wrong"),
        lambda: duckdb.IOException(MISSING_TEXT),
    ],
    ids=["wrong_key", "missing_file"],
)
def test_an_attach_error_that_is_not_an_interrupted_open_is_tried_once(
    kit: LakeKit, monkeypatch: pytest.MonkeyPatch, make: Callable[[], Exception]
) -> None:
    error = make()  # its own error: a shared one would keep this test's catalog alive through its traceback
    cat = kit.catalog(run_id="attach-once")
    try:
        cat.detach()
        calls, sleeps = _flaky_attach(monkeypatch, [error]), list[float]()
        with pytest.raises(type(error)):
            cat.attach(sleep=sleeps.append)
        assert calls == ["ATTACH"] and sleeps == []
        cat.attach(sleep=sleeps.append)  # the copy attaches for the close
    finally:
        cat.close()
