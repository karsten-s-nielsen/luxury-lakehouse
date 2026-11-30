"""shape_graphs compute — the pure frame -> shape_graph_labels core (spec D3/D8; telemetry spec A7).

Builds a canonical frame the real way and labels each outfield player's tactical position with `shape_graph_values`,
asserting the bronze shape, that goalkeepers are excluded, and that every label is a non-empty 5x5 position string.
The scorer calls `compute_shape_graphs` on chunks of whole frames: the rows are the same at every chunk size, the
labels are relative to the goal that the team attacks, and a team-frame that gets no label is counted by its reason.
The match-iterating ComputeStep (catalog read + bronze write) is covered by the seeded e2e.
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

from typing import Any

import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pytest
from silly_kicks.tracking import (  # pyright: ignore[reportMissingTypeStubs]
    SHAPE_GRAPH_SOURCE_VALUES,
    compute_shape_graphs,
)
from trackingkit import canonical_frame

from lakehouse.compute import shape_graphs
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.compute.recorder import Visit
from lakehouse.compute.shape_graphs import REJECTED_SOURCES, SHAPE_GRAPH_SCHEMA, shape_graph_values

CARD = "shape_graphs"
HOME, AWAY = 100, 200
HOME_GK, AWAY_GK = 1, 11
N_FRAMES = 6
# One keeper + four outfield per team (Delaunay needs >= 3 outfield), spread across the pitch. The home team starts
# on the left, so it attacks left to right; the away team defends the goal at x = 105 and attacks right to left.
_PLAYERS = [
    (HOME_GK, HOME, -50_000, 0),
    (2, HOME, -25_000, 15_000),
    (3, HOME, -25_000, -15_000),
    (4, HOME, 0, 8_000),
    (5, HOME, 10_000, -8_000),
    (AWAY_GK, AWAY, 50_000, 0),
    (12, AWAY, 25_000, 15_000),
    (13, AWAY, 25_000, -15_000),
    (14, AWAY, 0, 8_000),
    (15, AWAY, -10_000, -8_000),
]
_OUTFIELD = {pid for pid, _team, _x, _y in _PLAYERS} - {HOME_GK, AWAY_GK}
#: The home back with the high-y touchline on his left as he faces x = 105.
LTR_LEFT_BACK = 2
#: The away back with the low-y touchline on his left as he faces x = 0 (ADR-137 rule R14).
RTL_LEFT_BACK = 13
#: `shape_frame`: the away team has two outfield players in the last two frames, so those two team-frames get no graph.
SHORT_FRAMES = (4, 5)
SHORT_ABSENT = (14, 15)
SHAPE_FIXTURE_TEAM_FRAMES = N_FRAMES * 2
SHAPE_FIXTURE_TOO_FEW = len(SHORT_FRAMES)
SHAPE_FIXTURE_OK_PLAYERS = (SHAPE_FIXTURE_TEAM_FRAMES - SHAPE_FIXTURE_TOO_FEW) * 4


def _canonical_frame(absent: frozenset[tuple[int, int]] = frozenset()) -> pd.DataFrame:
    """The canonical frame of `N_FRAMES` frames; `absent` names the (frame, player) rows that tracking lost."""
    return canonical_frame(N_FRAMES, players=_PLAYERS, match_key=9, step_mm=200, absent=absent)


@pytest.fixture
def shape_frame() -> pd.DataFrame:
    return _canonical_frame(frozenset((frame_id, pid) for frame_id in SHORT_FRAMES for pid in SHORT_ABSENT))


@pytest.fixture
def rtl_frame() -> pd.DataFrame:
    frame = _canonical_frame()
    away: Any = frame[frame["team_id"] == AWAY]
    assert set(away["team_attacking_direction"]) == {"rtl"}  # the frame builder says that the away team attacks x = 0
    return frame


def _labels_by_player(table: Any) -> list[tuple[int, str]]:
    df = table.to_pandas()
    first: Any = df[df["frame"] == 0]
    return list(zip(first["canonical_player_key"].tolist(), first["position_label"].tolist(), strict=True))


def _rows(table: Any) -> list[tuple[Any, ...]]:
    return sorted(table.to_pandas().itertuples(index=False, name=None))


def test_shape_graph_values_labels_outfield_players() -> None:
    table = shape_graph_values(_canonical_frame(), chunk_frames=5000)
    assert table.schema.equals(SHAPE_GRAPH_SCHEMA)
    df = table.to_pandas()
    assert table.num_rows == 4 * 2 * N_FRAMES  # four outfield players, two teams, six frames
    assert set(df["canonical_player_key"].unique()) == _OUTFIELD  # no goalkeeper row
    assert (df["position_label"].str.len() > 0).all()
    verticals = {"B", "DM", "M", "AM", "F"}
    assert df["position_label"].str[-1].isin(verticals).all()  # the trailing token is the vertical level


def test_match_key_carried() -> None:
    df = shape_graph_values(_canonical_frame(), chunk_frames=5000).to_pandas()
    assert (df["canonical_match_key"] == 9).all()


def test_only_ok_team_frames_give_rows_and_the_rest_are_counted(shape_frame: pd.DataFrame) -> None:
    visit = Visit((CARD,))
    table = shape_graph_values(shape_frame, chunk_frames=5000, visit=visit)
    counts = {(c.kind, c.reason): c.items for c in visit.counts()}
    assert counts[("input", "")] == SHAPE_FIXTURE_TEAM_FRAMES
    assert counts[("rejected", "too_few_players")] == SHAPE_FIXTURE_TOO_FEW
    assert ("rejected", "direction_unresolved") not in counts
    assert table.num_rows == SHAPE_FIXTURE_OK_PLAYERS
    short: Any = table.to_pandas()
    short = short[short["frame"].isin(SHORT_FRAMES)]
    assert set(short["canonical_player_key"]) == {2, 3, 4, 5}  # the away players of a team-frame with no graph: no row


def test_a_team_that_attacks_right_to_left_gets_team_relative_labels(rtl_frame: pd.DataFrame) -> None:
    # ADR-137 rule R14: "L" is the left of a player who faces the goal that the team attacks.
    labels = dict(_labels_by_player(shape_graph_values(rtl_frame, chunk_frames=5000)))
    assert labels[RTL_LEFT_BACK] == "LB"
    assert labels[LTR_LEFT_BACK] == "LB"


def test_the_chunk_size_does_not_change_the_rows(shape_frame: pd.DataFrame) -> None:
    assert shape_graph_values(shape_frame, chunk_frames=1).equals(shape_graph_values(shape_frame, chunk_frames=10**9))


def test_the_rows_of_a_frame_stay_in_one_chunk_when_they_are_apart(shape_frame: pd.DataFrame) -> None:
    # The canonical frame holds the ball rows after every player row, and a converter is free to order the rows in
    # another way. A chunk must hold whole frames, or a team-frame would lose players and its graph.
    shuffled: Any = shape_frame.sample(frac=1.0, random_state=3)
    one_call = shape_graph_values(shape_frame, chunk_frames=10**9)
    assert _rows(shape_graph_values(shuffled, chunk_frames=1)) == _rows(one_call)
    assert one_call.num_rows == SHAPE_FIXTURE_OK_PLAYERS


def test_a_stop_between_chunks_abandons_with_no_rows(shape_frame: pd.DataFrame) -> None:
    calls = iter([False, True])
    with pytest.raises(ComputeAbandoned):
        shape_graph_values(shape_frame, chunk_frames=1, should_stop=lambda: next(calls))


def test_the_stop_check_runs_once_before_each_chunk(shape_frame: pd.DataFrame) -> None:
    checks: list[int] = []

    def never() -> bool:
        checks.append(1)
        return False

    plain = shape_graph_values(shape_frame, chunk_frames=4)
    checked = shape_graph_values(shape_frame, chunk_frames=4, should_stop=never)
    assert len(checks) == 2  # six frames in chunks of four
    assert plain.equals(checked)  # a check that stays false never changes the output
    assert plain.equals(shape_graph_values(shape_frame, chunk_frames=4, should_stop=None))


def test_an_abandoned_match_records_no_count(shape_frame: pd.DataFrame) -> None:
    visit = Visit((CARD,))
    calls = iter([False, True])
    with pytest.raises(ComputeAbandoned):
        shape_graph_values(shape_frame, chunk_frames=1, should_stop=lambda: next(calls), visit=visit)
    assert visit.counts() == ()  # the counts of a part of a match would look like a whole match


def test_the_reasons_are_the_closed_list_of_the_library() -> None:
    # A new silly-kicks source must get a reason here before it can reach a run.
    assert {"ok", *REJECTED_SOURCES} == set(SHAPE_GRAPH_SOURCE_VALUES)


def test_a_source_that_is_not_in_the_list_fails_the_match(
    shape_frame: pd.DataFrame, monkeypatch: pytest.MonkeyPatch
) -> None:
    def other_source(frames: pd.DataFrame) -> Any:
        batch: Any = compute_shape_graphs(frames)
        batch.frames_summary["shape_graph_source"] = "new_source"
        return batch

    monkeypatch.setattr(shape_graphs, "compute_shape_graphs", other_source)
    with pytest.raises(ValueError, match="new_source"):
        shape_graph_values(shape_frame, chunk_frames=5000)


def test_a_labelled_player_without_a_key_fails_the_match(shape_frame: pd.DataFrame) -> None:
    # A label row with no player key cannot reach the mart: the match fails loud, as it did before.
    frame: Any = shape_frame.copy()
    target = frame.index[(frame["player_id"] == LTR_LEFT_BACK) & (frame["frame_id"] == 0)]
    frame.loc[target, "player_id"] = pd.NA
    with pytest.raises(ValueError, match="no player key"):
        shape_graph_values(frame, chunk_frames=5000)


@pytest.mark.parametrize("chunk_frames", [0, -1])
def test_a_chunk_size_below_one_is_refused(shape_frame: pd.DataFrame, chunk_frames: int) -> None:
    with pytest.raises(ValueError, match="chunk_frames must be 1 or more"):
        shape_graph_values(shape_frame, chunk_frames=chunk_frames)


def test_the_chunk_size_has_no_default(shape_frame: pd.DataFrame) -> None:
    scorer: Any = shape_graph_values
    with pytest.raises(TypeError, match="chunk_frames"):
        scorer(shape_frame)
