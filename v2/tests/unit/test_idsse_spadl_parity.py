"""idsse SPADL parity: v2's chain against the silly-kicks parser path, action for action (telemetry spec A4, §8 item 4).

The unit test runs on the repository fixture. The same comparison runs on every public idsse match of the Mac lake in
the telemetry plan's Task 22.
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

from typing import Any, Literal

import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pytest
from idssekit import FIXTURES, bronze_frames
from silly_kicks.providers.sportec import (  # pyright: ignore[reportMissingTypeStubs]
    derive_idsse_home_team_start_left,
    parse_dfl_events,
    parse_dfl_match_info,
    shape_events_to_native,
)
from silly_kicks.spadl.sportec import convert_to_actions  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.compute.spadl_actions import idsse_spadl_actions

#: The one fixture match whose events file has KickOff events. The six `*_cover` files have none, so every row of
#: them has no period and both paths give no action: a comparison of them proves nothing.
PARITY_MATCHES = ("J03WPY",)
PARITY_COLUMNS = (
    "period_id",
    "time_seconds",
    "type_id",
    "result_id",
    "bodypart_id",
    "start_x",
    "start_y",
    "end_x",
    "end_y",
    "player_id",
    "team_id",
)


def _v2_bronze_of(
    match_id: str, read: Literal["lake", "arrow"]
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """The frames that the idsse step's reads return, from the v2 parse of the same fixture files."""
    assert match_id == "J03WPY"  # `idssekit` holds this match's deliveries
    tables = bronze_frames(read)
    return (
        tables["idsse_events"],
        tables["idsse_match_information"],
        tables["idsse_teams"],
        tables["idsse_persons"],
    )


# `lake` is the read of the step (through DuckDB). `arrow` gives other pandas types for the same rows; the result
# must not depend on them.
@pytest.mark.parametrize("read", ["lake", "arrow"])
@pytest.mark.parametrize("match_id", PARITY_MATCHES)
def test_v2_spadl_equals_the_silly_kicks_parser_path(match_id: str, read: Literal["lake", "arrow"]) -> None:
    info = parse_dfl_match_info(str(FIXTURES / f"matchinformation_{match_id}.xml"))
    bronze: Any = parse_dfl_events(str(FIXTURES / f"events_{match_id}_slice.xml"), match_info=info, match_id=match_id)
    # one orientation source for both paths, so the test compares the adapter chain and nothing else
    start_left = derive_idsse_home_team_start_left(bronze, info.home_team_id)
    native = shape_events_to_native(bronze[bronze["period"].notna()])
    expected, _ = convert_to_actions(native, "home", home_team_start_left=start_left)
    assert len(expected) > 0  # a reference with no action would pass for any adapter

    actual: Any = idsse_spadl_actions(
        *_v2_bronze_of(match_id, read), home_team_start_left=start_left, home_team_start_left_extratime=None
    ).to_pandas()

    assert len(actual) == len(expected)
    pd.testing.assert_frame_equal(
        actual[list(PARITY_COLUMNS)].reset_index(drop=True),
        expected[list(PARITY_COLUMNS)].reset_index(drop=True),
        check_dtype=False,
    )
