"""line_breaking compute — the pure actions x frames core (spec D9; plan Task 5).

Builds a canonical LTR frame the real way and a small SPADL actions frame, then scores with `line_breaking_values`,
asserting the per-action bronze shape and that the canonical keys are carried. The match-iterating layer-2 ComputeStep
(reads fct_actions + writes bronze) is covered by the seeded e2e (Task 11).
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

import warnings
from typing import Any

import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pytest
from silly_kicks.spadl import config as spadlconfig  # pyright: ignore[reportMissingTypeStubs]
from trackingkit import canonical_frame

from lakehouse.compute import line_breaking
from lakehouse.compute.line_breaking import (
    LINE_BREAKING_SCHEMA,
    MIN_LINK_RATE,
    FrameKeyError,
    TimeBaseError,
    line_breaking_values,
)
from lakehouse.compute.recorder import ItemCount, Visit

HOME, AWAY = 100, 200
HOME_GK, AWAY_GK = 1, 11
CARD = "line_breaking"
_PLAYERS = [
    (HOME_GK, HOME, -50_000, 0),
    (2, HOME, -20_000, 12_000),
    (3, HOME, -20_000, -12_000),
    (4, HOME, 0, 0),
    (AWAY_GK, AWAY, 50_000, 0),
    (12, AWAY, 20_000, 12_000),
    (13, AWAY, 20_000, -12_000),
    (14, AWAY, 5_000, 0),
]


def _frame() -> pd.DataFrame:
    return canonical_frame(6, players=_PLAYERS, match_key=5, step_mm=200)


def _actions() -> pd.DataFrame:
    pass_id = spadlconfig.actiontype_id["pass"]
    rows = [
        {
            "game_id": 5,
            "team_id": HOME,
            "player_id": 4,
            "period_id": 1,
            "time_seconds": 0.08,
            "action_id": 0,
            "start_x": 40.0,
            "start_y": 34.0,
            "end_x": 75.0,
            "end_y": 34.0,
            "type_id": pass_id,
            "result_id": 1,
            "bodypart_id": 0,
        },
        {
            "game_id": 5,
            "team_id": HOME,
            "player_id": 2,
            "period_id": 1,
            "time_seconds": 0.16,
            "action_id": 1,
            "start_x": 30.0,
            "start_y": 46.0,
            "end_x": 55.0,
            "end_y": 40.0,
            "type_id": pass_id,
            "result_id": 1,
            "bodypart_id": 0,
        },
    ]
    return pd.DataFrame(rows).astype({"player_id": "Int64", "team_id": "Int64"})


def test_line_breaking_values_shape() -> None:
    table = line_breaking_values(_actions(), _frame())
    assert table.schema.equals(LINE_BREAKING_SCHEMA)
    assert table.num_rows == 2  # one row per action
    df = table.to_pandas()
    assert (df["canonical_match_key"] == 5).all()
    assert set(df["action_id"]) == {0, 1}


def test_overlapping_actions_and_frames_link_cleanly() -> None:
    """Guard the D9 time-base anti-goal (review B-CALC-IMPL-08). When the action clock and the frame clock share a time
    range — the real, correct case — the scorer links actions to frames with a HEALTHY link_rate and does NOT warn
    about a near-disjoint time base. The actions here (0.08 s, 0.16 s) fall inside the frames' span (0.0-0.20 s). A
    regression that made the two clocks disjoint (the e2e's short-tracking-slice artifact: link_rate 0.24, 16/21
    unlinked) would drop the link_rate below silly-kicks floor and trip this test, which the e2e's tolerant
    `line_breaking_results may be 0` assertion cannot."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        table = line_breaking_values(_actions(), _frame())
    assert table.num_rows == 2  # both actions produce a result row
    disjoint = [w for w in caught if "link_rate" in str(w.message) and "below" in str(w.message)]
    assert not disjoint, (
        f"actions did not link to frames — near-disjoint time base: {[str(w.message) for w in disjoint]}"
    )


# --- the two-sided time-base guard and the coverage-aware link rate (v1 ADR-040; owner 2026-11-07) ---------------


def test_an_absolute_action_clock_fails() -> None:
    # The 2026-11-06 Mac lake: GS period-2 actions sat on the match clock (2700 s+) against period-relative frames.
    actions = _actions()
    actions["time_seconds"] = actions["time_seconds"] + 2700.0
    with pytest.raises(TimeBaseError, match=r"period 1 actions start at 2700\.08 s"):
        line_breaking_values(actions, _frame())


def test_an_absolute_frame_clock_fails() -> None:
    frame = _frame()
    frame["time_seconds"] = frame["time_seconds"] + 2700.0
    with pytest.raises(TimeBaseError, match=r"period 1 frames start at 2700\.00 s"):
        line_breaking_values(_actions(), frame)


def test_covered_actions_that_do_not_link_fail() -> None:
    # Frames every 0.8 s (continuous coverage: no gap over 1 s): actions at 0.4 s and 1.2 s sit 0.4 s from any frame,
    # beyond the 0.2 s link tolerance, so the frames cover them but do not link them.
    frame = _frame()
    frame["time_seconds"] = frame["frame_id"] * 0.8
    actions = _actions()
    actions["time_seconds"] = [0.4, 1.2]
    with pytest.raises(TimeBaseError, match=r"period 1 link rate 0\.00 \(0 of 2 covered actions\)"):
        line_breaking_values(actions, frame)


def test_actions_outside_a_short_tracking_slice_do_not_fail() -> None:
    # A fixture slice covers seconds of a half; the actions after it are not covered, so they do not count.
    actions = _actions()
    actions.loc[1, "time_seconds"] = 1000.0
    table = line_breaking_values(actions, _frame())
    assert table.num_rows == 2


def _gap_clock(frame_id: Any) -> float:
    return 0.0 if frame_id == 0 else 10.0 + float(frame_id)


def test_an_action_in_a_tracking_gap_does_not_count() -> None:
    # A sparse slice (the idsse fixture): frames at 0 s and 11-15 s. The 5 s and 6 s actions sit in a gap with no
    # tracking, so they are not covered; the action at 11.1 s is covered and links, so the match passes.
    frame = _frame()
    frame["time_seconds"] = frame["frame_id"].map(_gap_clock)
    actions = pd.concat([_actions(), _actions().iloc[[1]]], ignore_index=True)
    actions["action_id"] = [0, 1, 2]
    actions["time_seconds"] = [5.0, 6.0, 11.1]
    assert line_breaking_values(actions, frame).num_rows == 3


# --- the action keys must match the frame keys (owner 2026-11-08: fail loud) ---------------------------------------


def test_action_team_keys_that_match_no_frame_row_fail_the_match() -> None:
    # The 2026-11-08 Mac lake: rounded GS team keys linked by time, but no action (period, team) matched a frame row,
    # so silly-kicks resolved no direction and wrote every result null while the run reported success.
    rounded = _actions().assign(team_id=HOME + 1)
    expected = r"period 1: no linked action's team key \(2 actions\) matches a frame team"
    with pytest.raises(FrameKeyError, match=expected):
        line_breaking_values(rounded, _frame())


def test_a_null_actor_alone_does_not_fail_the_match() -> None:
    # A GS null-actor action has no team key: it cannot match, and it is not evidence of a key mismatch.
    actions = _actions()
    actions.loc[0, "team_id"] = pd.NA
    table = line_breaking_values(actions, _frame())
    assert table.num_rows == 2


# --- the pointers join to the actions on `action_row`; the link counts (telemetry spec A5, B4) -----------------------


def _two_period_frame() -> pd.DataFrame:
    first = _frame()
    return pd.concat([first, first.assign(period_id=2)], ignore_index=True)


def _passes(times: list[float]) -> pd.DataFrame:
    """One pass per time, in period 1, with the action ids 0, 1, ..."""
    rows = pd.concat([_actions().iloc[[0]]] * len(times), ignore_index=True)
    rows["action_id"] = range(len(times))
    rows["time_seconds"] = times
    return rows


def test_the_pointers_join_on_action_row() -> None:
    # Two actions hold one `action_id` in two periods. The first links to a frame. The second is after the tracking
    # slice of its period, so it has no frame, and its team key is in no frame row. A join on `action_id` takes the
    # second for a linked action and fails the match on its key. The join on `action_row` keeps the two rows apart.
    actions = _actions()
    actions["action_id"] = [0, 0]
    actions["period_id"] = [1, 2]
    actions.loc[1, "time_seconds"] = 1000.0
    actions.loc[1, "team_id"] = HOME + 1
    table = line_breaking_values(actions, _two_period_frame())
    assert table.num_rows == 2


def test_the_link_rate_counts_rows_not_action_ids() -> None:
    # One `action_id` in two periods again. The first action links. The frames of the second period cover the second
    # action and do not link it. A count by `action_id` takes the second action for a linked one and lets it pass.
    frame = _two_period_frame()
    second = frame["period_id"] == 2
    frame.loc[second, "time_seconds"] = frame.loc[second, "frame_id"] * 0.8
    actions = _actions()
    actions["action_id"] = [0, 0]
    actions["period_id"] = [1, 2]
    actions.loc[1, "time_seconds"] = 0.4
    with pytest.raises(TimeBaseError, match=r"period 2 link rate 0\.00 \(0 of 1 covered actions\)"):
        line_breaking_values(actions, frame)


def test_link_counts_are_recorded() -> None:
    # Frames every 0.8 s from 0 s to 4 s. Five actions: two on a frame, one 0.4 s from the nearest frame (the frames
    # cover it and do not link it), and two after the slice.
    frame = _frame()
    frame["time_seconds"] = frame["frame_id"] * 0.8
    visit = Visit((CARD,))
    line_breaking_values(_passes([0.0, 0.8, 1.2, 100.0, 200.0]), frame, visit=visit)
    assert visit.counts() == (
        ItemCount(CARD, "excluded", "outside_frame_coverage", 2),
        ItemCount(CARD, "input", "", 5),
        ItemCount(CARD, "rejected", "unlinked_action", 1),
    )


def test_a_match_that_fails_the_link_check_still_has_its_counts() -> None:
    # The counts say why the match failed: the frames cover both actions and link none.
    frame = _frame()
    frame["time_seconds"] = frame["frame_id"] * 0.8
    visit = Visit((CARD,))
    with pytest.raises(TimeBaseError, match="link rate"):
        line_breaking_values(_passes([0.4, 1.2]), frame, visit=visit)
    assert visit.counts() == (ItemCount(CARD, "input", "", 2), ItemCount(CARD, "rejected", "unlinked_action", 2))


def test_on_low_coverage_stays_ignore(monkeypatch: pytest.MonkeyPatch) -> None:
    # v2 calls the linker with one match and decides on coverage with its own, stricter check (telemetry spec A5).
    seen: list[dict[str, Any]] = []
    real = line_breaking.link_actions_to_frames

    def recording(*args: Any, **kwargs: Any) -> Any:
        seen.append(kwargs)
        return real(*args, **kwargs)

    monkeypatch.setattr(line_breaking, "link_actions_to_frames", recording)
    frame = _frame()
    frame["time_seconds"] = frame["frame_id"] * 0.8
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        with pytest.raises(TimeBaseError, match=r"period 1 link rate 0\.00 \(0 of 2 covered actions\)"):
            line_breaking_values(_passes([0.4, 1.2]), frame)
    assert [call["on_low_coverage"] for call in seen] == ["ignore"]
    assert [call["min_link_rate"] for call in seen] == [MIN_LINK_RATE]
    assert not [w for w in caught if "link" in str(w.message) and "below" in str(w.message)]  # the linker is silent
