"""The seam of the per-match loop for the compute delegation (delegation spec D2, D3; plan Task 2).

`run_compute` opens a fan-out before a step. The loop lets it order the matches and asks it once for each visit,
before `produce`. A served result is settled by the code that settles a produced one. The breaks these tests catch:
a served match that is also computed; a served card that is written with another key; a wait that loses a finished
local row; a failure of the delegation code that fails a match; and a run with no delegation object that does not
compute as before.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import pytest
from delegatekit import (
    PutWriter,
    ScriptedDelegation,
    ScriptedFanout,
    SeamRun,
    run_seam,
)
from driverkit import bronze, eintr, tally
from opentelemetry.trace import StatusCode

from lakehouse.compute import base
from lakehouse.compute.base import (
    DELEGATE_FAILED_KIND,
    Compare,
    GroupResult,
    LocalFailure,
    MatchBronze,
    NotMine,
    Served,
    SkipReason,
)
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.compute.recorder import ItemCount, Visit
from lakehouse.errors import ConflictError, GuardStopError, LeaseLostError
from lakehouse.runs._common import FATAL

_STANDARD = frozenset(logging.LogRecord("", 0, "", 0, "", (), None).__dict__)
#: Fields that hold a time of the real clock, and the id of a span: they differ between two equal runs.
_CLOCKED = frozenset({"seconds", "write_ms", "span_id", "lakehouse.write_ms"})


def _every(results: Mapping[str, GroupResult]) -> Any:
    """A `produce` that gives the same results for each match and each try."""

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        return dict(results)

    return produce


def _by_try(script: Sequence[Mapping[str, GroupResult] | BaseException]) -> Any:
    """A `produce` that gives the entries of `script` in order: the results of a call, or what the call raises."""
    calls = iter(script)

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        given = next(calls)
        if isinstance(given, BaseException):
            raise given
        return dict(given)

    return produce


def _lines(ran: SeamRun, *, without: frozenset[str] = frozenset()) -> list[dict[str, Any]]:
    """The fields of each `compute match` line that do not come from the real clock."""
    drop = _STANDARD | _CLOCKED | without
    return [{key: value for key, value in vars(line).items() if key not in drop} for line in ran.match_lines()]


def _spans(ran: SeamRun) -> list[tuple[str, dict[str, Any], list[tuple[str, dict[str, Any]]]]]:
    """Each finished span as (name, attributes, events), without the times of the real clock."""
    told: list[tuple[str, dict[str, Any], list[tuple[str, dict[str, Any]]]]] = []
    for span in ran.spans:
        events = [
            (event.name, {key: value for key, value in dict(event.attributes or {}).items() if key not in _CLOCKED})
            for event in span.events
        ]
        told.append((span.name, dict(span.attributes or {}), events))
    return told


def _failed_step(ran: SeamRun) -> bool:
    return ran.step_span().status.status_code is StatusCode.ERROR


# --- a served match ---------------------------------------------------------------------------------------------------


def test_served_match_is_settled_like_a_produced_one() -> None:
    """T1: the rows, the result, the counts and the checkpoint asks of a served match are those of a produced one."""
    served = Served(
        results={"a": bronze(3, "k" * 64), "b": bronze(2, "m" * 64)},
        counts=(ItemCount("a", "input", "", 40), ItemCount("b", "rejected", "no_ball", 2)),
    )
    fanout = ScriptedFanout({1: served})
    ran = run_seam(_every({"a": bronze(9), "b": bronze(9)}), members=("a", "b"), delegation=ScriptedDelegation(fanout))
    assert ran.produced == []
    assert ran.writer.rows() == [("a_values", 1, "k" * 64, 3), ("b_values", 1, "m" * 64, 2)]
    assert ran.writer.swaps == [1, 1]
    results = ran.results()
    assert [(event["lakehouse.outcome"], event["lakehouse.rows"]) for event in results["a"]] == [("written", 3)]
    assert [(event["lakehouse.outcome"], event["lakehouse.rows"]) for event in results["b"]] == [("written", 2)]
    assert ran.counts() == [("a", "input", "", 40), ("b", "rejected", "no_ball", 2)]
    assert len(ran.checkpoints) == 2  # one ask of the checkpoint policy for each written card
    assert tally(ran.outcomes["a"]) == (1, 3, 0, 0, 0)
    assert tally(ran.outcomes["b"]) == (1, 2, 0, 0, 0)
    assert ran.errors == []


def test_served_done_and_empty_cards() -> None:
    """T1: a served `DONE` card and a served `EMPTY` card have the results of today."""
    served = Served(results={"a": SkipReason.DONE, "b": SkipReason.EMPTY}, counts=())
    ran = run_seam(
        _every({"a": bronze(9), "b": bronze(9)}),
        members=("a", "b"),
        delegation=ScriptedDelegation(ScriptedFanout({1: served})),
    )
    local = run_seam(_every({"a": SkipReason.DONE, "b": SkipReason.EMPTY}), members=("a", "b"))
    assert ran.produced == [] and ran.writer.puts == [] and ran.checkpoints == []
    assert ran.outcome_of("a") == ["done"] and ran.outcome_of("b") == ["empty"]
    assert ran.results() == local.results()
    assert tally(ran.outcomes["a"]) == tally(local.outcomes["a"]) == (1, 0, 0, 0, 0)
    assert tally(ran.outcomes["b"]) == tally(local.outcomes["b"]) == (1, 0, 1, 0, 0)


def test_served_match_has_one_try() -> None:
    """A served card whose write meets an interrupted open fails as a local write failure does: no write is
    repeated, so the visit has one try."""
    fanout = ScriptedFanout({1: Served(results={"a": bronze(2)}, counts=())})
    ran = run_seam(
        _every({"a": bronze(9)}), writer=PutWriter({"a_values": eintr()}), delegation=ScriptedDelegation(fanout)
    )
    local = run_seam(_every({"a": bronze(2)}), writer=PutWriter({"a_values": eintr()}))
    assert ran.produced == []
    assert len(fanout.named("ask")) == 1
    assert ran.sleeps == []
    assert ran.outcome_of("a") == ["failed"]
    assert ran.errors == local.errors
    assert ran.kinds() == ["compute_failed"]


def test_served_write_failure_fails_the_card() -> None:
    """Review focus 1: the card fails for that match as a local write failure does, and the other card stands. The
    loop tells the fan-out nothing after the ask, so the stored result stays for the next run."""
    fanout = ScriptedFanout({1: Served(results={"a": bronze(2), "b": bronze(2)}, counts=())})
    ran = run_seam(
        _every({"a": bronze(9), "b": bronze(9)}),
        members=("a", "b"),
        writer=PutWriter({"a_values": OSError("no space left on device")}),
        delegation=ScriptedDelegation(fanout),
    )
    local = run_seam(
        _every({"a": bronze(2), "b": bronze(2)}),
        members=("a", "b"),
        writer=PutWriter({"a_values": OSError("no space left on device")}),
    )
    assert ran.errors == local.errors
    assert ran.kinds() == ["compute_failed"]
    assert tally(ran.outcomes["a"]) == (1, 0, 0, 1, 0)
    assert tally(ran.outcomes["b"]) == (1, 2, 0, 0, 0)
    assert {name for name, _arguments in fanout.calls} == {"order", "check_seconds", "ask"}


def test_served_answer_without_a_card_is_a_failure_of_the_delegation() -> None:
    """An answer that does not hold each card of the step is not settled: the match goes to `produce`, and no card
    fails (spec D3: a match is served whole or not at all)."""
    fanout = ScriptedFanout({1: Served(results={"a": bronze(2)}, counts=())})
    ran = run_seam(_every({"a": bronze(4), "b": bronze(5)}), members=("a", "b"), delegation=ScriptedDelegation(fanout))
    assert ran.kinds() == [DELEGATE_FAILED_KIND]
    assert ran.produced == [1]
    assert tally(ran.outcomes["a"]) == (1, 4, 0, 0, 0)
    assert tally(ran.outcomes["b"]) == (1, 5, 0, 0, 0)


# --- no delegation, and a match that is not the fan-out's ------------------------------------------------------------


def test_no_delegation_calls_only_produce() -> None:
    """T2: with no delegation object the loop computes as before, and its lines have no new field."""
    with_none = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=None)
    without = run_seam(_every({"a": bronze(2)}), matches=(1, 2))
    assert with_none.produced == without.produced == [1, 2]
    assert _spans(with_none) == _spans(without)
    assert _lines(with_none) == _lines(without)
    assert all(not hasattr(line, "waited_seconds") for line in with_none.match_lines())
    assert with_none.errors == []


def test_not_mine_calls_produce() -> None:
    """T2: `NotMine` gives one `produce` call and the settle of today."""
    fanout = ScriptedFanout({})
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=ScriptedDelegation(fanout))
    local = run_seam(_every({"a": bronze(2)}), matches=(1, 2))
    assert ran.produced == [1, 2]
    assert [arguments[0] for arguments in fanout.named("ask")] == [1, 2]
    assert ran.writer.rows() == local.writer.rows()
    assert _spans(ran) == _spans(local)
    assert _lines(ran, without=frozenset({"waited_seconds"})) == _lines(local)
    assert tally(ran.outcomes["a"]) == tally(local.outcomes["a"]) == (2, 4, 0, 0, 0)
    assert ran.errors == []


def test_a_step_without_a_fanout_is_untouched() -> None:
    """`open` gives None: the delegation object gets no further call, and the loop computes as before."""
    delegation = ScriptedDelegation(None)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=delegation)
    assert len(delegation.opened) == 1 and delegation.closed == []
    assert ran.produced == [1, 2]
    assert all(not hasattr(line, "waited_seconds") for line in ran.match_lines())


def test_fanout_orders_the_matches() -> None:
    fanout = ScriptedFanout({}, reverse=True)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3), delegation=ScriptedDelegation(fanout))
    assert fanout.named("order") == [((1, 2, 3),)]
    assert ran.produced == [3, 2, 1]


class _WrongOrder(ScriptedFanout):
    """A fan-out whose order does not hold each match once: it loses the first match, or it gives it twice."""

    def __init__(self, *, twice: bool) -> None:
        super().__init__({})
        self._twice = twice

    def order(self, matches: Sequence[Any], match_key_of: Callable[[Any], int]) -> Sequence[Any]:
        super().order(matches, match_key_of)
        return [matches[0], *matches] if self._twice else list(matches[1:])


@pytest.mark.parametrize("twice", [False, True])
def test_order_that_does_not_hold_each_match_once_is_not_used(twice: bool) -> None:
    """A wrong order is a failure of the delegation code: the loop visits each match once, in the order of the step,
    so no match is lost and no match is computed twice."""
    fanout = _WrongOrder(twice=twice)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3), delegation=ScriptedDelegation(fanout))
    assert ran.kinds() == [DELEGATE_FAILED_KIND]
    assert "order" in ran.errors[0]["message"]
    assert ran.produced == [1, 2, 3]
    assert fanout.named("ask") == []


def test_ask_is_made_once_for_a_visit() -> None:
    fanout = ScriptedFanout({})
    ran = run_seam(_by_try([eintr(), {"a": bronze(2)}]), delegation=ScriptedDelegation(fanout))
    assert len(fanout.named("ask")) == 1
    assert ran.produced == [1, 1]
    assert ran.sleeps == [1.0]
    assert ran.outcome_of("a") == ["written"]


def test_ask_gets_the_stop_of_the_control() -> None:
    """The ask can wait for the jobs, so it gets the stop question of the layer's control (spec D15)."""
    asked: list[int] = []

    def stop() -> bool:
        asked.append(1)
        return False

    fanout = ScriptedFanout({})
    run_seam(_every({"a": bronze(2)}), stop=stop, delegation=ScriptedDelegation(fanout))
    ((_match_key, should_stop),) = fanout.named("ask")
    before = len(asked)
    assert should_stop() is False
    assert len(asked) == before + 1


# --- the times of a visit ---------------------------------------------------------------------------------------------


def test_check_seconds_go_to_the_check_phase() -> None:
    """The hash time of the planner is `check` time of the visit, divided between the cards (spec D4)."""
    two = run_seam(
        _every({"a": bronze(2), "b": bronze(2)}),
        members=("a", "b"),
        delegation=ScriptedDelegation(ScriptedFanout({}, check_seconds=2.0)),
    )
    assert [event["lakehouse.check_ms"] for event in two.results()["a"]] == [1000]
    assert [event["lakehouse.check_ms"] for event in two.results()["b"]] == [1000]
    one = run_seam(_every({"a": bronze(2)}), delegation=ScriptedDelegation(ScriptedFanout({}, check_seconds=2.0)))
    assert [event["lakehouse.check_ms"] for event in one.results()["a"]] == [2000]
    assert [vars(line)["check_ms"] for line in one.match_lines()] == [2000]


def test_check_seconds_reach_a_card_of_a_second_try() -> None:
    """A card is settled in one try, and its times come from that try: each card has its share once."""
    script = [{"a": bronze(2), "b": eintr()}, {"a": SkipReason.DONE, "b": bronze(3)}]
    ran = run_seam(
        _by_try(script), members=("a", "b"), delegation=ScriptedDelegation(ScriptedFanout({}, check_seconds=2.0))
    )
    assert ran.produced == [1, 1]
    assert [(event["lakehouse.outcome"], event["lakehouse.check_ms"]) for event in ran.results()["a"]] == [
        ("written", 1000)
    ]
    assert [(event["lakehouse.outcome"], event["lakehouse.check_ms"]) for event in ran.results()["b"]] == [
        ("written", 1000)
    ]


def test_waited_seconds_are_a_field_of_their_own() -> None:
    """The wait of an ask is outside every phase of the visit (spec D3)."""
    answers = {
        1: NotMine(waited_seconds=3.0),
        2: Served(results={"a": bronze(2)}, counts=(), waited_seconds=4.5),
    }
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=ScriptedDelegation(ScriptedFanout(answers)))
    first, second = (vars(line) for line in ran.match_lines())
    assert first["waited_seconds"] == 3.0 and second["waited_seconds"] == 4.5
    for line in (first, second):
        assert (line["check_ms"], line["build_ms"], line["score_ms"]) == (0, 0, 0)
        assert line["write_ms"] < 1000


# --- a match that is compared -----------------------------------------------------------------------------------------


def test_compare_settles_then_tells_the_fanout() -> None:
    """T3: the local rows of a `Compare` match are written before the fan-out is told, so no wait can lose them."""
    writer = PutWriter()
    fanout = ScriptedFanout({1: Compare()}, observe=lambda: len(writer.puts))
    local_a, local_b = bronze(2, "a" * 16), bronze(3, "b" * 16)
    ran = run_seam(
        _every({"a": local_a, "b": local_b}), members=("a", "b"), writer=writer, delegation=ScriptedDelegation(fanout)
    )
    assert ran.produced == [1]
    ((match_key, local, puts_then),) = fanout.named("compared")
    assert match_key == 1
    assert puts_then == 2
    assert set(local) == {"a", "b"}
    assert local["a"] is local_a and local["b"] is local_b


def test_compare_after_two_tries() -> None:
    """Each card is told with the result of the try that settled it."""
    first_a, second_b = bronze(2, "a" * 16), bronze(3, "b" * 16)
    script = [{"a": first_a, "b": eintr()}, {"a": SkipReason.DONE, "b": second_b}]
    fanout = ScriptedFanout({1: Compare()})
    ran = run_seam(_by_try(script), members=("a", "b"), delegation=ScriptedDelegation(fanout))
    assert ran.produced == [1, 1]
    ((_match_key, local, _observed),) = fanout.named("compared")
    assert set(local) == {"a", "b"}
    assert local["a"] is first_a and local["b"] is second_b
    assert all(isinstance(result, MatchBronze) for result in local.values())


def test_compare_tells_a_failure_and_an_abandoned_visit() -> None:
    """A failure is told as its class name, never as the exception: a traceback holds the frame build of the match."""
    fanout = ScriptedFanout({1: Compare()})
    kept = bronze(1)
    results: dict[str, GroupResult] = {"a": ValueError("bad"), "b": eintr(), "c": kept}
    run_seam(_every(results), members=("a", "b", "c"), delegation=ScriptedDelegation(fanout))
    ((_match_key, local, _observed),) = fanout.named("compared")
    assert local == {"a": LocalFailure("ValueError", False), "b": LocalFailure("IOException", True), "c": kept}
    assert not any(isinstance(result, BaseException) for result in local.values())

    whole = ScriptedFanout({1: Compare()})
    run_seam(_by_try([RuntimeError("no frame")]), members=("a", "b"), delegation=ScriptedDelegation(whole))
    ((_match_key, local, _observed),) = whole.named("compared")
    assert local == {"a": LocalFailure("RuntimeError", False), "b": LocalFailure("RuntimeError", False)}

    # a stop request in the wait before the second try: card b is abandoned and has no entry
    stopped = ScriptedFanout({1: Compare()})
    flag: list[bool] = []

    def produce(row: Any, match_key: int, visit: Visit) -> Mapping[str, GroupResult]:
        flag.append(True)
        return {"a": kept, "b": eintr()}

    ran = run_seam(produce, members=("a", "b"), stop=lambda: bool(flag), delegation=ScriptedDelegation(stopped))
    ((_match_key, local, _observed),) = stopped.named("compared")
    assert local == {"a": kept}
    assert ran.outcome_of("b") == ["abandoned"]

    # a visit that is abandoned as a whole settled no card: the loop tells nothing (plan decision 5)
    none = ScriptedFanout({1: Compare()})
    run_seam(_by_try([ComputeAbandoned()]), members=("a", "b"), delegation=ScriptedDelegation(none))
    assert none.named("compared") == []


def test_stop_in_a_later_ask_loses_no_local_row() -> None:
    """T43: the rows of a compared match are in the lake when a later ask ends with a stop."""
    fanout = ScriptedFanout({1: Compare()}, raises="ask", error=ComputeAbandoned(), at=2)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=ScriptedDelegation(fanout))
    assert ran.writer.rows() == [("a_values", 1, "h" * 16, 2)]
    assert [arguments[0] for arguments in fanout.named("compared")] == [1]
    assert ran.produced == [1]  # match 2 is abandoned before its `produce`, as a stop inside `produce` abandons it
    assert ran.outcome_of("a") == ["written", "abandoned"]
    assert tally(ran.outcomes["a"]) == (1, 2, 0, 0, 1)
    assert ran.kinds() == ["compute_deferred"]


# --- a failure of the delegation code ---------------------------------------------------------------------------------


@pytest.mark.parametrize("call", ["open", "order", "check_seconds", "ask", "compared", "close"])
def test_exception_in_each_call(call: str) -> None:
    """T31: an exception that leaves a call into the delegation object fails no match. It is recorded once, and
    `produce` computes that match and each later one."""
    of_delegation = call in ("open", "close")
    fanout = ScriptedFanout({1: Compare()}, raises=None if of_delegation else call)
    delegation = ScriptedDelegation(fanout, raises=call if of_delegation else None)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3), delegation=delegation)
    assert ran.kinds() == [DELEGATE_FAILED_KIND]
    (error,) = ran.errors
    assert error["severity"] == "error" and error["native"] is None
    assert call in error["message"] and "RuntimeError" in error["message"]
    assert ran.produced == [1, 2, 3]
    assert [match_key for _table, match_key, _put in ran.writer.puts] == [1, 2, 3]
    assert tally(ran.outcomes["a"]) == (3, 6, 0, 0, 0)
    assert not _failed_step(ran)


def test_matches_after_a_guarded_failure_go_to_close() -> None:
    fanout = ScriptedFanout({}, raises="ask", at=2)
    delegation = ScriptedDelegation(fanout)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3, 4), delegation=delegation)
    # `failed`: a call into the fan-out failed, so its row does not say `complete` (spec D17)
    assert delegation.closed == [{"fanout": fanout, "failed": True, "unasked": (2, 3, 4), "no_ask": ()}]
    assert [arguments[0] for arguments in fanout.named("ask")] == [1, 2]  # after the failure the loop asks no more
    assert ran.produced == [1, 2, 3, 4]

    quiet = ScriptedDelegation(ScriptedFanout({}))
    run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3, 4), delegation=quiet)
    assert quiet.closed[0]["unasked"] == () and quiet.closed[0]["no_ask"] == ()
    assert quiet.closed[0]["failed"] is False


def test_visit_that_ends_before_its_first_try_goes_to_close() -> None:
    """T51: a visibility lookup that fails after its repeats ends the visit before the loop can ask."""
    fanout = ScriptedFanout({})
    delegation = ScriptedDelegation(fanout)
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3), lookup_interrupted=(2,), delegation=delegation)
    assert ran.outcome_of("a") == ["written", "failed", "written"]
    called_for = [arguments[0] for name, arguments in fanout.calls if name != "order"]
    assert 2 not in called_for  # no call into the fan-out is made for match 2
    assert [arguments[0] for arguments in fanout.named("ask")] == [1, 3]
    assert delegation.closed == [{"fanout": fanout, "failed": False, "unasked": (), "no_ask": (2,)}]

    # after a guarded failure the key of such a match is in `unasked` only
    ended = ScriptedFanout({}, raises="ask", at=1)
    after = ScriptedDelegation(ended)
    run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3), lookup_interrupted=(2,), delegation=after)
    assert after.closed == [{"fanout": ended, "failed": True, "unasked": (1, 2, 3), "no_ask": ()}]


def test_fatal_and_abandoned_pass() -> None:
    """T31: each type of `FATAL` leaves the call, and a `ComputeAbandoned` of an ask abandons the visit, as each
    does from `produce` today."""
    assert set(FATAL) == {LeaseLostError, ConflictError, GuardStopError}
    for fatal in FATAL:
        for call in ("open", "order", "check_seconds", "ask", "compared", "close"):
            of_delegation = call in ("open", "close")
            fanout = ScriptedFanout({1: Compare()}, raises=None if of_delegation else call, error=fatal("lost"))
            delegation = ScriptedDelegation(fanout, raises=call if of_delegation else None, error=fatal("lost"))
            with pytest.raises(fatal):
                run_seam(_every({"a": bronze(2)}), delegation=delegation)
            assert base._FANOUT.get() is None  # pyright: ignore[reportPrivateUsage] - the step left no fan-out behind

    for call in ("check_seconds", "ask"):
        fanout = ScriptedFanout({}, raises=call, error=ComputeAbandoned())
        ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=ScriptedDelegation(fanout))
        assert ran.produced == []
        assert ran.outcome_of("a") == ["abandoned", "abandoned"]
        assert tally(ran.outcomes["a"]) == (0, 0, 0, 0, 2)
        assert ran.kinds() == ["compute_deferred"]


@pytest.mark.parametrize("call", ["open", "order", "compared", "close"])
def test_abandoned_outside_a_try_ends_only_that_call(call: str) -> None:
    """A `ComputeAbandoned` that leaves a call outside a try of a visit is no failure: the loop goes on, and its
    control decides what is reached."""
    of_delegation = call in ("open", "close")
    fanout = ScriptedFanout({1: Compare()}, raises=None if of_delegation else call, error=ComputeAbandoned())
    delegation = ScriptedDelegation(fanout, raises=call if of_delegation else None, error=ComputeAbandoned())
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2, 3), delegation=delegation)
    made = {"open": delegation.opened, "close": delegation.closed}.get(call, fanout.named(call))
    assert len(made) == 1  # the call that raises was made
    assert ran.errors == []
    assert ran.produced == [1, 2, 3]
    assert tally(ran.outcomes["a"]) == (3, 6, 0, 0, 0)
    assert not _failed_step(ran)


# --- the opening and the close ----------------------------------------------------------------------------------------


def test_open_failure_does_not_fail_the_step() -> None:
    delegation = ScriptedDelegation(ScriptedFanout({}), raises="open")
    ran = run_seam(_every({"a": bronze(2)}), matches=(1, 2), delegation=delegation)
    assert tally(ran.outcomes["a"]) == (2, 4, 0, 0, 0)
    assert not _failed_step(ran)
    assert delegation.closed == []  # an opening that raises gives no fan-out, so no close follows
    assert ran.kinds() == [DELEGATE_FAILED_KIND]


def test_close_gets_failed_when_the_step_raised() -> None:
    fanout = ScriptedFanout({})
    delegation = ScriptedDelegation(fanout)
    ran = run_seam(_every({"a": bronze(2)}), delegation=delegation, step_raises=ValueError("no discovery"))
    assert delegation.closed == [{"fanout": fanout, "failed": True, "unasked": (), "no_ask": ()}]
    assert ran.kinds() == ["compute_failed"]
    assert base._FANOUT.get() is None  # pyright: ignore[reportPrivateUsage] - the step left no fan-out behind

    good = ScriptedDelegation(fanout)
    run_seam(_every({"a": bronze(2)}), delegation=good)
    assert len(good.opened) == 1
    assert good.closed == [{"fanout": fanout, "failed": False, "unasked": (), "no_ask": ()}]

    fatal = ScriptedDelegation(fanout)
    with pytest.raises(LeaseLostError):
        run_seam(_every({"a": bronze(2)}), delegation=fatal, step_raises=LeaseLostError("lost"))
    assert fatal.closed == [{"fanout": fanout, "failed": True, "unasked": (), "no_ask": ()}]


def test_opening_gets_the_step_and_its_control() -> None:
    """The opening is inside the step span, and it gets the control that the loop of the step uses."""
    delegation = ScriptedDelegation(None)
    ran = run_seam(_every({"a": bronze(2)}), delegation=delegation)
    (opened,) = delegation.opened
    assert opened["step"] is ran.step
    assert opened["control"] is ran.control
    assert opened["run_id"] == "run-seam"
    assert opened["span_id"] == format(ran.step_span().context.span_id, "016x")


def test_record_now_reaches_the_opening() -> None:
    called: list[int] = []

    def record_now() -> None:
        called.append(1)

    delegation = ScriptedDelegation(None)
    run_seam(_every({"a": bronze(2)}), delegation=delegation, record_now=record_now)
    assert delegation.opened[0]["record_now"] is record_now

    other = ScriptedDelegation(None)
    run_seam(_every({"a": bronze(2)}), delegation=other)
    assert other.opened[0]["record_now"]() is None  # with no `record_now` the opening gets a function that does nothing
    assert called == []
