"""shape_graphs compute (spec D3/D8; plan Task 6; telemetry spec A7): a layer-1 tracking compute.

Per match the step builds the canonical silly-kicks frame (`frames.build_match_frame`) and, per team per frame,
silly-kicks computes the Delaunay shape graph over the team's OUTFIELD players and infers each player's tactical
position label (the 5x5 vertical x horizontal decomposition). A label is relative to the goal that the team attacks:
the direction of each team comes from the frame's own `team_attacking_direction` label. The per-player label is
written to the `shape_graph_labels` bronze, keyed per `(canonical_match_key, period, frame, canonical_player_key)`.
The layer-2 mart aggregates it to each player's modal position + time-in-position (spec D-open-1).

`shape_graph_values()` is the PURE core (frame -> arrow rows), unit-tested on a fixture frame. This module holds only
output logic: it is digested into the compute input key (`input_key.TRACKING_CODE_MODULES`). The per-match driver that
reads the catalog and writes bronze is `tracking_steps.TRACKING_FRAME_METRICS` (perf spec §7.3).
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

from collections import Counter
from itertools import pairwise
from typing import TYPE_CHECKING, Any, Final

import numpy as np
import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pyarrow as pa
from silly_kicks.tracking import compute_shape_graphs  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.compute.control import ComputeAbandoned
from lakehouse.compute.recorder import NO_VISIT, Visit

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ["REJECTED_SOURCES", "SHAPE_GRAPH_SCHEMA", "shape_graph_values"]

SHAPE_GRAPH_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("canonical_match_key", pa.int64()),
        pa.field("period", pa.int32()),
        pa.field("frame", pa.int32()),
        pa.field("canonical_player_key", pa.int64()),
        pa.field("position_label", pa.string()),
    ]
)
#: The card of this compute in the item counts (telemetry spec B4).
_CARD: Final = "shape_graphs"
#: The source of a team-frame that has labels.
_OK: Final = "ok"
#: The sources of a team-frame that gets no label; each is a `rejected` reason of the card. With `"ok"` they are the
#: closed list of silly-kicks (`SHAPE_GRAPH_SOURCE_VALUES`): fewer than three outfield players, a Delaunay failure or
#: a graph with no edge, and a team with no direction label.
REJECTED_SOURCES: Final[tuple[str, ...]] = ("too_few_players", "degenerate", "direction_unresolved")


def shape_graph_values(
    frame: pd.DataFrame,
    *,
    chunk_frames: int,
    should_stop: Callable[[], bool] | None = None,
    visit: Visit = NO_VISIT,
) -> pa.Table:
    """Infer each outfield player's tactical position label per frame (PURE; no catalog, no bronze write).

    `frame` is one match's canonical `TRACKING_FRAMES_COLUMNS` (from `build_match_frame`). `compute_shape_graphs`
    selects each team's outfield (non-ball, non-goalkeeper) positions per frame, computes the shape graph and labels
    each player (e.g. "RCB") relative to the goal that the team attacks. A row is written for each player of a
    team-frame whose `shape_graph_source` is `"ok"`. Goalkeepers get no row, and neither does a team-frame with
    another source: the scorer never invents a position (spec D3).

    The frames go to the library in chunks of at most `chunk_frames` whole frames. A team-frame depends only on its
    own rows, so the chunk size bounds the memory and the time between two stop checks, and never changes a row. The
    caller gives it (`compute/tuning.py`).

    `should_stop` (perf spec §7.5) is called once before each chunk; when it returns True the scorer raises
    `ComputeAbandoned` and returns nothing. It never changes the output of a finished call.

    The counts of a finished call go to `visit` (telemetry spec B4): the team-frames read, and the team-frames with
    no label by their source.
    """
    if chunk_frames < 1:
        raise ValueError(f"chunk_frames must be 1 or more, got {chunk_frames}")
    match_key = int(frame["game_id"].iloc[0])
    order, bounds = _whole_frame_bounds(frame, chunk_frames)
    sources: Counter[str] = Counter()
    labelled: list[pd.DataFrame] = []
    for number, (low, high) in enumerate(pairwise(bounds)):
        if should_stop is not None and should_stop():
            raise ComputeAbandoned(f"shape_graphs: match {match_key} stopped at chunk {number}")
        batch: Any = compute_shape_graphs(frame.iloc[order[low:high]])
        sources.update(batch.frames_summary["shape_graph_source"].tolist())
        players: Any = batch.players
        labelled.append(
            players.loc[players["shape_graph_source"] == _OK, ["period_id", "frame_id", "player_id", "position_label"]]
        )
    unknown = sorted(set(sources) - {_OK, *REJECTED_SOURCES})
    if unknown:
        raise ValueError(f"shape_graphs: match {match_key}: no reason is defined for the sources {unknown}")
    rows: Any = pd.concat(labelled, ignore_index=True)
    without_key = int(rows["player_id"].isna().sum())
    if without_key:
        raise ValueError(f"shape_graphs: match {match_key}: {without_key} labelled rows have no player key")
    visit.count(_CARD, "input", "", sum(sources.values()))
    for reason in REJECTED_SOURCES:
        visit.count(_CARD, "rejected", reason, sources[reason])
    return pa.table(
        {
            "canonical_match_key": pa.array(np.full(len(rows), match_key, dtype="int64"), pa.int64()),
            "period": pa.array(rows["period_id"], pa.int32()),
            "frame": pa.array(rows["frame_id"], pa.int32()),
            "canonical_player_key": pa.array(rows["player_id"].astype("int64"), pa.int64()),
            "position_label": pa.array(rows["position_label"].astype("string"), pa.string()),
        },
        schema=SHAPE_GRAPH_SCHEMA,
    )


def _whole_frame_bounds(frame: pd.DataFrame, chunk_frames: int) -> tuple[Any, list[int]]:
    """The row order that puts the rows of each (period, frame) frame together, and the bounds, in that order, of
    chunks of at most `chunk_frames` whole frames.

    The function takes a frame in any row order. `build_match_frame` gives the rows of a frame together
    (`frames.in_row_order`), and the sort then moves no row; a frame from another caller can hold them apart, with
    the ball rows after every player row. The sort is stable, so the rows of a frame keep their order, and the
    library selects the players of a team-frame in the frame's own row order. A chunk of whole frames holds whole
    team-frames, so the rows that the library returns do not depend on the chunk size.
    """
    period = frame["period_id"].to_numpy()
    ident = frame["frame_id"].to_numpy()
    order = np.lexsort((ident, period))  # a stable sort; the last key is the primary one
    period, ident = period[order], ident[order]
    first = np.flatnonzero(np.concatenate(([True], (period[1:] != period[:-1]) | (ident[1:] != ident[:-1]))))
    return order, [*first[::chunk_frames].tolist(), len(order)]
