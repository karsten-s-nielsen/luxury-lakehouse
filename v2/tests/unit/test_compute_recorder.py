"""The visit recorder: the time split and the item counts of one match visit (telemetry spec B3, B4, B5)."""

from __future__ import annotations

import warnings

import pytest
from lakekit import SecondsClock

from lakehouse.compute.recorder import NO_VISIT, ItemCount, Visit


def test_a_shared_phase_is_split_equally_among_its_cards() -> None:
    clock = SecondsClock()
    visit = Visit(("pitch_control", "shape_graphs"), clock=clock)
    with visit.phase("build", "pitch_control", "shape_graphs"):
        clock.now += 0.100
    assert visit.milliseconds("pitch_control")["build"] == 50
    assert visit.milliseconds("shape_graphs")["build"] == 50


def test_the_four_times_of_a_card_are_its_process_time() -> None:
    clock = SecondsClock()
    visit = Visit(("line_breaking",), clock=clock)
    for name, seconds in (("check", 0.010), ("build", 0.200), ("score", 0.300), ("write", 0.040)):
        with visit.phase(name, "line_breaking"):  # type: ignore[arg-type] - the four literal phase names
            clock.now += seconds
    assert visit.milliseconds("line_breaking") == {"check": 10, "build": 200, "score": 300, "write": 40}


def test_a_phase_that_did_not_run_is_zero() -> None:
    visit = Visit(("a",))
    assert visit.milliseconds("a") == {"check": 0, "build": 0, "score": 0, "write": 0}


def test_a_phase_that_raises_still_counts_its_time() -> None:
    clock = SecondsClock()
    visit = Visit(("a",), clock=clock)
    with pytest.raises(RuntimeError), visit.phase("score", "a"):
        clock.now += 0.020
        raise RuntimeError("scorer failed")
    assert visit.milliseconds("a")["score"] == 20


def test_counts_add_by_card_kind_and_reason() -> None:
    visit = Visit(("spadl_actions:idsse",))
    visit.count("spadl_actions:idsse", "input", "", 1500)
    visit.count("spadl_actions:idsse", "rejected", "unrecognized_event", 2)
    visit.count("spadl_actions:idsse", "rejected", "unrecognized_event", 3)
    assert visit.counts() == (
        ItemCount("spadl_actions:idsse", "input", "", 1500),
        ItemCount("spadl_actions:idsse", "rejected", "unrecognized_event", 5),
    )


def test_a_zero_sum_is_kept_for_input_only() -> None:
    visit = Visit(("a",))
    visit.count("a", "input", "", 0)
    visit.count("a", "rejected", "unrecognized_event", 0)
    assert visit.counts() == (ItemCount("a", "input", "", 0),)


def test_a_card_outside_the_visit_is_refused() -> None:
    visit = Visit(("a",))
    with pytest.raises(ValueError, match="not a card of this visit"):
        visit.count("b", "input", "", 1)
    with pytest.raises(ValueError, match="not a card of this visit"), visit.phase("score", "b"):
        pass


def test_no_visit_accepts_every_card_and_keeps_nothing() -> None:
    with NO_VISIT.phase("score", "any_card"):
        pass
    NO_VISIT.count("another_card", "input", "", 7)
    assert NO_VISIT.counts() == ()


# --- the library warnings of a phase (telemetry spec B4; telemetry plan Task 14) -------------------------------------


def test_a_warning_raised_twice_from_one_location_counts_twice() -> None:
    visit = Visit(("a", "b"))
    with visit.phase("build", "a", "b"):
        for _ in range(2):
            warnings.warn("slow path", RuntimeWarning, stacklevel=1)  # one code location
    assert ItemCount("a", "warning", "RuntimeWarning", 2) in visit.counts()
    assert ItemCount("b", "warning", "RuntimeWarning", 2) in visit.counts()


def test_a_warning_that_the_step_filters_itself_is_not_counted() -> None:
    visit = Visit(("a",))
    with visit.phase("score", "a"), warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="expected dtype")
        warnings.warn("expected dtype", UserWarning, stacklevel=1)
    assert visit.counts() == ()


def test_a_warning_of_a_phase_that_raises_is_still_counted() -> None:
    visit = Visit(("a",))
    with pytest.raises(ValueError, match="boom"), visit.phase("score", "a"):
        warnings.warn("slow path", RuntimeWarning, stacklevel=1)
        raise ValueError("boom")
    assert visit.counts() == (ItemCount("a", "warning", "RuntimeWarning", 1),)


def test_a_phase_leaves_the_warning_filters_as_they_were() -> None:
    before = list(warnings.filters)
    with Visit(("a",)).phase("score", "a"):
        pass
    assert list(warnings.filters) == before


def test_no_visit_counts_no_warning_and_shows_none() -> None:
    with warnings.catch_warnings(record=True) as shown:
        warnings.simplefilter("always")
        with NO_VISIT.phase("score", "a"):
            warnings.warn("slow path", RuntimeWarning, stacklevel=1)
    assert NO_VISIT.counts() == ()
    assert [str(w.message) for w in shown] == ["slow path"]  # outside a run, a library warning is shown as before


def test_add_puts_seconds_on_a_phase() -> None:
    """A time that another process measured goes on a phase, divided between the cards as `phase` divides it."""
    visit = Visit(("a", "b"))
    visit.add("check", 2.0, "a", "b")
    assert visit.milliseconds("a") == {"check": 1000, "build": 0, "score": 0, "write": 0}
    assert visit.milliseconds("b") == {"check": 1000, "build": 0, "score": 0, "write": 0}
    visit.add("check", 0.5, "a")
    assert visit.milliseconds("a")["check"] == 1500
    with pytest.raises(ValueError, match="not a card of this visit"):
        visit.add("check", 1.0, "c")


def test_no_visit_add_does_nothing() -> None:
    NO_VISIT.add("check", 2.0)
    NO_VISIT.add("check", 2.0, "a")
    assert NO_VISIT.milliseconds("a") == {"check": 0, "build": 0, "score": 0, "write": 0}
