"""SPADL actions — the gradientsports events -> SPADL adapter (spec D9; plan Task 4b).

The adapter's key correctness property is COMPLETENESS: it must produce exactly the converter's
`EXPECTED_INPUT_COLUMNS` (a missing/misnamed source column makes `convert_to_actions` raise). This test builds a
column-complete gradientsports_events fixture and asserts the mapping covers the contract, and that
`gradientsports_spadl_actions` runs through `convert_to_actions` + `validate_spadl` without error. Non-empty-action
behaviour on real GS type tokens is exercised by the seeded e2e (Task 11).
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# A unit test OF the private SPADL adapter internals, so reportPrivateUsage is relaxed (as test_taipy_shape does).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
# pyright: reportPrivateUsage=false
from __future__ import annotations

import datetime as dt
import warnings
from collections.abc import Mapping
from decimal import Decimal
from functools import cache
from typing import Any, Final

import numpy as np
import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pyarrow as pa
import pytest
from idssekit import FIXTURES, bronze_frames, fixture_bytes, parse_with
from silly_kicks.providers.sportec import (  # pyright: ignore[reportMissingTypeStubs]
    DflPeriodReport,
    MatchInfo,
    complete_dfl_event_bronze,
    dfl_actor_columns,
    dfl_event_column,
    parse_dfl_events,
    parse_dfl_match_info,
)
from silly_kicks.spadl import ConversionReport  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl import config as spadlconfig  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl.gradientsports import EXPECTED_INPUT_COLUMNS  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl.statsbomb import EXPECTED_INPUT_COLUMNS as _SB_EXPECTED  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl.wyscout import EXPECTED_INPUT_COLUMNS as _WS_EXPECTED  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.compute import spadl_actions
from lakehouse.compute.recorder import ItemCount, Visit
from lakehouse.compute.registry import STEP_OUTPUTS
from lakehouse.compute.spadl_actions import (
    _GS_DIRECT,
    _GS_POSSESSION_QUALIFIERS,
    _IDSSE_EVENT_LEVEL,
    SPADL_ACTIONS_IDSSE,
    SPADL_ACTIONS_SCHEMA,
    Pointers,
    _canonicalize_gradientsports,
    _canonicalize_idsse,
    _canonicalize_statsbomb,
    _canonicalize_wyscout,
    _count_period_report,
    _count_report,
    _count_skillcorner_report,
    _gradientsports_actions_df,
    _gradientsports_spadl_input,
    _idsse_actions_df,
    _idsse_columns_by_level,
    _idsse_completed_events,
    _idsse_contract_events,
    _idsse_match_info,
    _idsse_team_ids,
    _skillcorner_spadl_input,
    _statsbomb_actions_df,
    _statsbomb_home_team_id,
    _statsbomb_spadl_input,
    _timestamp_text,
    _wyscout_spadl_input,
    gradientsports_spadl_actions,
    statsbomb_spadl_actions,
    wyscout_spadl_actions,
)
from lakehouse.errors import UnexpectedPayloadError
from lakehouse.ids.keys import player_key, team_key
from lakehouse.ids.native import PROVIDERS

HOME, AWAY = 100, 200


#: The kickoff game event of period 1 (silly-kicks `spadl/gradientsports.py` `_KICKOFF_GAME_EVENT`). Its `start_time`
#: is the anchor of the period's clock (ADR-133).
GS_KICKOFF_TYPE = "FIRSTKICKOFF"
GS_PERIOD_1_KICKOFF_START_TIME = 100.0
GS_FIRST_EVENT_TIME = 112.5


def _events() -> pd.DataFrame:
    """Two gradientsports_events rows with every v2 source column that the adapter reads (values mostly null): the
    kickoff game event of period 1, and one pass 12.5 s after it."""
    source_cols = [
        *_GS_DIRECT.values(),
        *(f"possession_events_{q}" for q in _GS_POSSESSION_QUALIFIERS),
        "possession_events_non_event",
        "event_index",
    ]
    kickoff: dict[str, Any] = dict.fromkeys(source_cols)
    kickoff.update(
        {
            "event_index": 0,
            "game_id": 1,
            "game_event_id": 9,
            "game_events_period": 1,
            "event_time": GS_PERIOD_1_KICKOFF_START_TIME,
            "start_time": GS_PERIOD_1_KICKOFF_START_TIME,
            "game_events_game_event_type": GS_KICKOFF_TYPE,
        }
    )
    play: dict[str, Any] = dict.fromkeys(source_cols)
    play.update(
        {
            "event_index": 1,
            "game_id": 1,
            "game_event_id": 10,
            "possession_event_id": 100,
            "game_events_period": 1,
            "event_time": GS_FIRST_EVENT_TIME,
            "start_time": 112.0,
            "game_events_team_id": HOME,
            "game_events_player_id": 7,
            "game_events_game_event_type": "OTB",
            "possession_events_possession_event_type": "PA",
        }
    )
    return pd.DataFrame([kickoff, play])


def _ball_objects() -> pd.DataFrame:
    return pd.DataFrame([{"event_index": 1, "object_kind": "ball", "x_mm": 1_000, "y_mm": -2_000}])


def test_adapter_covers_the_converter_input_contract() -> None:
    shaped = _gradientsports_spadl_input(_events(), _ball_objects())
    assert set(EXPECTED_INPUT_COLUMNS) <= set(shaped.columns)  # every required column is produced
    assert shaped["ball_x"].iloc[1] == 1.0  # x_mm 1000 -> centred metres
    assert shaped["period_id"].iloc[1] == 1


def test_the_gs_input_has_the_two_times_and_keeps_the_kickoff_game_events() -> None:
    events = _events()
    shaped = _gradientsports_spadl_input(events, _ball_objects())
    assert {"event_time", "start_time"} <= set(shaped.columns)
    assert "time_seconds" not in shaped.columns  # the converter derives it (ADR-133)
    kickoffs = shaped[shaped["game_event_type"] == GS_KICKOFF_TYPE]
    assert len(kickoffs) == events["game_events_period"].nunique()  # one kickoff anchor for each period


def test_the_old_clock_helpers_are_gone() -> None:
    for name in ("_gs_period_relative", "_gs_nominal_start", "_GS_NOMINAL_PERIOD_START_SECONDS"):
        assert not hasattr(spadl_actions, name)


def test_gs_time_is_event_time_minus_the_kickoff_start_time() -> None:
    # ADR-133: GS time is event_time minus the period kickoff start_time; `startGameClock` is not read.
    actions, _report = _gradientsports_actions_df(
        _events(), _ball_objects(), home_team_id=HOME, home_team_start_left=True
    )
    first: Any = actions.sort_values(["period_id", "time_seconds"]).iloc[0]
    assert first["time_seconds"] == pytest.approx(GS_FIRST_EVENT_TIME - GS_PERIOD_1_KICKOFF_START_TIME, abs=1e-6)


def test_a_period_without_its_kickoff_event_fails_loud() -> None:
    events = _events()
    without: Any = events[events["game_events_game_event_type"] != GS_KICKOFF_TYPE].reset_index(drop=True)
    with pytest.raises(ValueError, match="no kickoff event for period 1"):
        _gradientsports_actions_df(without, _ball_objects(), home_team_id=HOME, home_team_start_left=True)


def test_a_pre_match_period_zero_marker_does_not_break_the_conversion() -> None:
    # The real lake (2026-11-08, match 59944652302746553): one period-0 event of type `G`, no team, no player, before
    # FIRSTKICKOFF. The converter excludes that game marker; period 0 needs no kickoff anchor.
    events = _events()
    marker: dict[str, Any] = dict.fromkeys(events.columns)
    marker.update(
        {
            "event_index": 2,
            "game_id": 1,
            "game_event_id": 8,
            "game_events_period": 0,
            "event_time": 0.0,
            "start_time": 0.0,
            "game_events_game_event_type": "G",
        }
    )
    with_marker = pd.DataFrame([*events.to_dict("records"), marker])
    actions, report = _gradientsports_actions_df(
        with_marker, _ball_objects(), home_team_id=HOME, home_team_start_left=True
    )
    assert len(actions) == 1
    assert report.total_events == 3


def test_non_event_supplied_so_the_converter_excludes_voided_plays() -> None:
    """The adapter supplies the voided-event flag under the converter's EXACT camelCase `nonEvent` name, so Component-4
    excludes voided possession events (disallowed goals, annulled plays) instead of warning they are NOT excluded. The
    converter checks `"nonEvent" in events.columns` — the snake_case `non_event` was silently ignored (review
    A-IMPL-02)."""
    shaped = _gradientsports_spadl_input(_events(), _ball_objects())
    assert "nonEvent" in shaped.columns  # the EXACT name Component-4 checks, not the snake_case non_event
    # The DuckDB-read column is NULLABLE boolean (pd.NA for a live event), not Python None; the converter's bool
    # coercion raises "boolean value of NA is ambiguous" on pd.NA, so the adapter must normalise it. The e2e caught
    # this where the plain-None fixture did not.
    events = _events()
    events["possession_events_non_event"] = events["possession_events_non_event"].astype("boolean")  # None -> pd.NA
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        gradientsports_spadl_actions(events, _ball_objects(), home_team_id=HOME, home_team_start_left=True)
    assert not any("nonEvent" in str(w.message) and "not supplied" in str(w.message) for w in caught)  # Component-4 on


def test_gradientsports_spadl_actions_runs_and_validates() -> None:
    # The adapter -> convert_to_actions -> validate_spadl plumbing holds (validate raises on a bad SPADL frame).
    table = gradientsports_spadl_actions(_events(), _ball_objects(), home_team_id=HOME, home_team_start_left=True)
    cols = set(table.column_names)
    assert {"game_id", "period_id", "time_seconds", "type_id", "start_x", "start_y"} <= cols


def _pointers() -> Pointers:
    """The match's pointers as the step's `pointers` read returns them: the match/player/team records resolve to
    DIVERGENT canonical keys (record_key != canonical_key), so a pass-through of the raw key is caught."""
    frame = pd.DataFrame(
        {"entity": ["match", "player", "team"], "record_key": [5, 50, 60], "canonical_key": [999, 7, 100]}
    )
    return Pointers.of(frame)


def _one_action() -> pd.DataFrame:
    """One GS-native SPADL action row (player/team are the native ids the adapter emits)."""
    return pd.DataFrame(
        [
            {
                "period_id": 1,
                "action_id": 0,
                "original_event_id": "e1",
                "player_id": 42,  # native game_events_player_id
                "team_id": 84,  # native game_events_team_id
                "time_seconds": 12.0,
                "start_x": 50.0,
                "start_y": 34.0,
                "end_x": 60.0,
                "end_y": 30.0,
                "type_id": 0,
                "result_id": 1,
                "bodypart_id": 0,
                "cross_native": None,  # the provider has no "crossed" label for this action
            }
        ]
    )


# --- idsse: the DFL event contract of silly-kicks 4.145.0 (telemetry plan Task 8; telemetry spec A4) ------------------

#: The v2 columns that the rename map holds (the plan's Step 1 inventory): the 382 keys of EVENTS_ATTRIBUTES less 13
#: event-level keys, 5 keys of the file header and 29 deeper paths that the silly-kicks parser never reads.
IDSSE_MAPPED_COLUMNS = 335
#: A parser-bronze column that v2 does not give, with the reason (the plan's Step 1). No later stage reads it.
EXEMPT_PARSER_COLUMNS: Final[Mapping[str, str]] = {
    "shot_outcome_assist_fouled_player": (
        "EVENTS_ATTRIBUTES has no depth-2 key ShotAtGoal/<outcome>@AssistFouledPlayer: the attribute does not occur "
        "there in the ingested data. silly-kicks 4.145.0 only lists the column (providers/sportec/parse.py:1563) and "
        "recognizes it (spadl/sportec.py:237); no stage reads its value."
    ),
}
IDSSE_CARD = "spadl_actions:idsse"


@cache
def _idsse_bronze() -> dict[str, pd.DataFrame]:
    """The v2 bronze of the J03WPY fixture, by table name, with the pandas types that a step reads from the lake."""
    return bronze_frames("lake")


@cache
def _parser_bronze() -> pd.DataFrame:
    """The event bronze that the silly-kicks parser makes from the same fixture files, by event id."""
    info = parse_dfl_match_info(str(FIXTURES / "matchinformation_J03WPY.xml"))
    bronze: Any = parse_dfl_events(str(FIXTURES / "events_J03WPY_slice.xml"), match_info=info, match_id="J03WPY")
    return bronze.set_index("event_id")


def _idsse_info() -> MatchInfo:
    bronze = _idsse_bronze()
    return _idsse_match_info(bronze["idsse_match_information"], bronze["idsse_teams"], bronze["idsse_persons"])


def _idsse_fixture_actions() -> tuple[pd.DataFrame, ConversionReport]:
    bronze = _idsse_bronze()
    return _idsse_actions_df(
        bronze["idsse_events"],
        bronze["idsse_match_information"],
        bronze["idsse_teams"],
        bronze["idsse_persons"],
        home_team_start_left=True,
        home_team_start_left_extratime=None,
    )


def test_the_map_follows_the_parsers_bronze_rule() -> None:
    type_level, nested_level = _idsse_columns_by_level()
    assert "tackling_game_winner" in {c.source for c in type_level}
    assert "kick_off_play_height" in {c.source for c in nested_level}
    columns = {c.source: c.contract for c in (*type_level, *nested_level)}
    assert columns["tackling_game_winner"] == dfl_event_column("TacklingGame", "Winner") == "tackle_winner"
    assert columns["kick_off_play_height"] == dfl_event_column("KickOff", "Height", nested="Play") == "play_height"
    assert "free_kick_play_cross_side" not in columns  # a deeper path: the parser never reads it
    assert len(columns) == IDSSE_MAPPED_COLUMNS


def test_a_mapped_column_has_one_of_the_five_value_forms() -> None:
    # A new kind in the field table (for example a coordinate) must get a value form here before a run meets it.
    forms = {c.form for level in _idsse_columns_by_level() for c in level}
    assert forms == {"as_is", "bool_text", "int_text", "float_text", "ts_text"}


def test_a_timestamp_column_has_the_offset_column_of_the_v2_parser() -> None:
    stamps = [c for level in _idsse_columns_by_level() for c in level if c.form == "ts_text"]
    assert len(stamps) == 7
    for column in stamps:
        assert column.offset == f"{column.source}_utc_offset_min"
        assert column.offset in _idsse_bronze()["idsse_events"].columns


def test_the_event_level_columns_are_the_thirteen_of_the_parser() -> None:
    assert {contract for contract, _form in _IDSSE_EVENT_LEVEL.values()} == {
        "match_id_raw",
        "event_id",
        "event_time",
        "start_frame",
        "end_frame",
        "calculated_frame",
        "calculated_timestamp",
        "x",
        "y",
        "x_source_position",
        "y_source_position",
        "x_position_from_tracking",
        "y_position_from_tracking",
    }


def test_the_match_info_is_what_the_silly_kicks_parser_reads() -> None:
    reference = parse_dfl_match_info(str(FIXTURES / "matchinformation_J03WPY.xml"))
    assert _idsse_info() == reference


def test_a_position_goes_back_to_metres() -> None:
    events = _idsse_bronze()["idsse_events"]
    contract = _idsse_contract_events(events)
    first = int(events["x_position_mm"].first_valid_index())  # type: ignore[arg-type]
    assert contract["x"].iloc[first] == events["x_position_mm"].iloc[first] / 1000.0


def _same_number(ours: str, theirs: str) -> bool:
    return Decimal(ours) == Decimal(theirs)


def test_the_contract_values_are_the_values_of_the_parser_bronze() -> None:
    # The silly-kicks parser passes each attribute through as the text of the XML, and the later stages are written
    # for that form. v2 keeps typed values. So each mapped column goes back to its text: exactly for a string, a
    # boolean and a timestamp; as the plain decimal text of the same number for an integer and a decimal number.
    reference = _parser_bronze()
    contract: Any = _idsse_contract_events(_idsse_bronze()["idsse_events"]).set_index("event_id")
    assert list(contract.index) == list(reference.index)
    numbers = {c.contract for level in _idsse_columns_by_level() for c in level if c.form in ("int_text", "float_text")}
    typed_by_the_parser = {"x", "y", "x_source_position", "y_source_position", "x_position_from_tracking"}
    typed_by_the_parser |= {"y_position_from_tracking", "start_frame", "end_frame", "calculated_frame"}
    compared = 0
    for column in sorted(set(reference.columns) & set(contract.columns) - {"event_time", "match_id"}):
        for ours, theirs in zip(contract[column].tolist(), reference[column].tolist(), strict=True):
            if pd.isna(theirs):
                assert pd.isna(ours), (column, ours)
                continue
            compared += 1
            if column in typed_by_the_parser:
                assert float(ours) == float(theirs), (column, ours, theirs)
            elif column in numbers:
                assert isinstance(ours, str) and _same_number(ours, theirs), (column, ours, theirs)
            else:
                assert isinstance(ours, str) and ours == theirs, (column, ours, theirs)
    assert compared > 1000  # 69 events with their qualifiers: the comparison is not empty


def test_the_event_time_is_the_instant_of_the_parser_text() -> None:
    reference = _parser_bronze()
    contract: Any = _idsse_contract_events(_idsse_bronze()["idsse_events"]).set_index("event_id")
    ours = contract["event_time"]
    theirs = pd.to_datetime(reference["event_time"], utc=True)
    assert str(ours.dt.tz) == "UTC"
    assert (ours.to_numpy() == theirs.to_numpy()).all()


@pytest.mark.parametrize(
    ("instant", "offset", "text"),
    [
        ("2022-10-15T11:01:28.310+00:00", 120, "2022-10-15T13:01:28.310+02:00"),
        ("2022-10-15T23:30:00.007+00:00", 120, "2022-10-16T01:30:00.007+02:00"),  # the local day is the next one
        ("2022-10-15T11:01:28.000+00:00", -210, "2022-10-15T07:31:28.000-03:30"),
        ("2022-10-15T11:01:28.999+00:00", 0, "2022-10-15T11:01:28.999+00:00"),
    ],
)
def test_a_timestamp_goes_back_to_the_text_of_the_source(instant: str, offset: int, text: str) -> None:
    # The v2 parser keeps the instant and the UTC offset of the source, so the text can be made again (xmlmap).
    instants = pd.Series(pd.to_datetime([instant, None], utc=True))
    offsets = pd.Series([offset, None], dtype="Int16")
    assert _timestamp_text(instants, offsets).tolist() == [text, None]
    # the lake read gives the instant in the session's time zone: the text does not depend on it
    assert _timestamp_text(instants.dt.tz_convert("America/New_York"), offsets).tolist() == [text, None]


def test_an_instant_without_its_offset_fails_loud() -> None:
    instants = pd.Series(pd.to_datetime(["2022-10-15T11:01:28.310+00:00"], utc=True))
    with pytest.raises(ValueError, match="UTC offset"):
        _timestamp_text(instants, pd.Series([None], dtype="Int16"))


def test_the_event_id_is_the_text_of_the_stored_integer() -> None:
    # The silly-kicks parser passes the EventId attribute through as text, and the converter joins a suffix to it for
    # a synthesized action. An integer column would give `original_event_id` two types in one column.
    events: Any = _idsse_bronze()["idsse_events"]
    contract = _idsse_contract_events(events)
    assert contract["event_id"].tolist() == [str(v) for v in events.sort_values("event_index")["event_id"]]


def test_a_missing_event_id_does_not_turn_the_others_into_decimal_text() -> None:
    # DuckDB gives a nullable integer column as float64: the text of an id must not gain ".0".
    events: Any = _idsse_bronze()["idsse_events"].sort_values("event_index").reset_index(drop=True)
    expected = str(events["event_id"].iloc[1])
    ids = events["event_id"].astype("float64")
    ids.iloc[0] = float("nan")
    events["event_id"] = ids
    contract = _idsse_contract_events(events)
    assert contract["event_id"].iloc[0] is None
    assert contract["event_id"].iloc[1] == expected


@pytest.mark.parametrize("column", ["tackling_game_winner", "has_shot_at_goal_saved_shot", "kick_off_play_player"])
def test_a_bronze_table_without_a_column_of_the_field_table_fails_loud(column: str) -> None:
    # The v2 parser writes every column of its field table for every match. A table that lacks one was written by
    # another field table: a null made here would hide that, so the match fails and names the column.
    events: Any = _idsse_bronze()["idsse_events"].drop(columns=[column])
    with pytest.raises(ValueError, match=f"idsse_events has no column .*{column}"):
        _idsse_contract_events(events)


def test_a_nested_value_wins_over_a_type_value_on_one_contract_name() -> None:
    events: Any = _idsse_bronze()["idsse_events"].head(1).copy()
    events["play_height"] = "flat"  # the event type Play
    events["kick_off_play_height"] = "high"  # the nested Play of a KickOff: the parser writes it last
    assert _idsse_contract_events(events)["play_height"].tolist() == ["high"]


def _events_with_two_plays_in_the_kickoff() -> bytes:
    raw = fixture_bytes("events")
    start = raw.index(b"<Play", raw.index(b"<KickOff"))
    end = raw.index(b"</Play>", start) + len(b"</Play>")
    return raw[:end] + raw[start:end] + raw[end:]


def test_the_v2_parser_refuses_a_repeated_nested_tag() -> None:
    # So a match in the lake has at most one of each nested tag, and the parser's rule "a later one overwrites an
    # earlier one" cannot differ on a lake match.
    with pytest.raises(UnexpectedPayloadError, match="more than one"):
        parse_with(events=_events_with_two_plays_in_the_kickoff())


def test_the_completed_events_hold_every_column_of_the_parser_bronze() -> None:
    info = parse_dfl_match_info(str(FIXTURES / "matchinformation_J03WPY.xml"))
    reference = parse_dfl_events(str(FIXTURES / "events_J03WPY_slice.xml"), match_info=info, match_id="J03WPY")
    completed, _report = complete_dfl_event_bronze(_idsse_contract_events(_idsse_bronze()["idsse_events"]), info)
    assert set(reference.columns) - set(EXEMPT_PARSER_COLUMNS) <= set(completed.columns)


def test_the_contract_events_keep_document_order_and_a_utc_event_time() -> None:
    shuffled: Any = _idsse_bronze()["idsse_events"].sample(frac=1.0, random_state=7)
    contract = _idsse_contract_events(shuffled)
    assert contract["event_index"].is_monotonic_increasing
    assert str(contract["event_time"].dtype).endswith("UTC]")
    assert set(dfl_actor_columns("KickOff")) <= set(contract.columns)
    assert contract["match_id"].unique().tolist() == ["J03WPY"]  # the bare id that the converter requires


def test_rows_without_a_period_are_dropped_and_counted() -> None:
    events: Any = _idsse_bronze()["idsse_events"].copy()
    kickoff = events.loc[events["event_type"] == "KickOff", "event_time"].iloc[0].to_pydatetime()
    target = events.index[events["event_type"] == "Play"][0]
    # one event 30 s before the kickoff of the first half: the contract gives it no period (the rule is by time)
    early = kickoff - dt.timedelta(seconds=30)
    events["event_time"] = [
        early if index == target else time.to_pydatetime()
        for index, time in zip(events.index, events["event_time"], strict=True)
    ]
    completed, periods = _idsse_completed_events(events, _idsse_info())
    assert periods.n_pre_kickoff == 1
    assert len(completed) == len(events) - 1
    assert bool(completed["period"].notna().all())


def test_the_period_report_becomes_item_counts() -> None:
    visit = Visit((IDSSE_CARD,))
    _count_period_report(visit, IDSSE_CARD, DflPeriodReport({}, 3, 1, 2, (), ()))
    assert visit.counts() == (
        ItemCount(IDSSE_CARD, "excluded", "pre_kickoff", 3),
        ItemCount(IDSSE_CARD, "rejected", "incomparable_time", 2),
        ItemCount(IDSSE_CARD, "rejected", "unparseable_time", 1),
    )


def test_the_team_side_becomes_the_club_id() -> None:
    actions = pd.DataFrame({"team_id": ["home", "away", "unknown", None]})
    mapped = _idsse_team_ids(actions, _idsse_info())
    info = _idsse_info()
    assert mapped["team_id"].tolist()[:2] == [info.home_team_id, info.away_team_id]
    assert bool(mapped["team_id"].iloc[2:].isna().all())  # a side that is not known gives no club


def test_the_old_idsse_helpers_and_the_frame_read_are_gone() -> None:
    for name in (
        "_IDSSE_PLAYER_COLS",
        "_IDSSE_TEAM_COLS",
        "_coalesce_first",
        "_idsse_spadl_input",
        "PeriodBounds",
    ):
        assert not hasattr(spadl_actions, name)
    assert "idsse_period_bounds" not in {read.name for read in SPADL_ACTIONS_IDSSE.reads}
    assert all("idsse_tracking_frames" not in read.sql for read in SPADL_ACTIONS_IDSSE.reads)
    assert all("frame_rate" not in read.sql for read in SPADL_ACTIONS_IDSSE.reads)


def test_skillcorner_input_formats_time_start_ms() -> None:
    """Bronze stores `time_start_ms` as int64 milliseconds on every write path (ADR-018, no-duration spec). The adapter
    formats it into the converter's `M:SS.sss` broadcast-clock string (the old duration column surfaced as a Timedelta
    on encrypted lakes and as numeric ms elsewhere — the two-type trap this replaces)."""
    events = pd.DataFrame(
        {
            "event_type": ["pass"],
            "player_id": [1],
            "team_id": [10],
            "period": [1],
            "time_start_ms": [83_500],  # 83.5 s -> "1:23.500"
            "x_start_mm": [10_000],
            "y_start_mm": [20_000],
            "x_end_mm": [30_000],
            "y_end_mm": [40_000],
            "player_targeted_x_reception_mm": [55_000],
            "player_targeted_y_reception_mm": [33_000],
        }
    )
    out = _skillcorner_spadl_input(events)
    assert out["time_start"].iloc[0] == "1:23.500"  # int ms -> M:SS.sss
    assert out["x_start"].iloc[0] == 10.0  # x_start_mm 10000 -> centred metres (the *_mm reshaping still holds)


def _skillcorner_events() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "event_type": ["pass"],
            "player_id": [1],
            "team_id": [10],
            "period": [1],
            "time_start_ms": [83_500],  # 83.5 s -> "1:23.500"
            "time_end_ms": [85_250],  # 85.25 s -> "1:25.250"
            "x_start_mm": [10_000],
            "y_start_mm": [20_000],
            "x_end_mm": [30_000],
            "y_end_mm": [40_000],
        }
    )


def test_the_skillcorner_input_has_time_end_in_the_clock_format() -> None:
    # ADR-133: SkillCorner rows move from the reception to the kick, so the converter needs `time_end`, `x_end` and
    # `y_end`.
    out = _skillcorner_spadl_input(_skillcorner_events())
    assert {"time_end", "x_end", "y_end"} <= set(out.columns)
    assert out["time_end"].iloc[0] == "1:25.250"  # int ms -> M:SS.sss, as `time_start`
    assert (out["x_end"].iloc[0], out["y_end"].iloc[0]) == (30.0, 40.0)


def test_a_null_time_end_stays_null() -> None:
    events = _skillcorner_events()
    events["time_end_ms"] = pd.array([None], dtype="Int64")
    assert _skillcorner_spadl_input(events)["time_end"].iloc[0] is None


def test_time_start_and_time_end_use_one_format() -> None:
    events = _skillcorner_events()
    events["time_end_ms"] = events["time_start_ms"]
    out = _skillcorner_spadl_input(events)
    assert out["time_end"].iloc[0] == out["time_start"].iloc[0] == "1:23.500"


def test_idsse_events_convert_to_spadl() -> None:
    # The idsse chain -> sportec.convert_to_actions -> validate_spadl plumbing holds on the J03WPY fixture.
    actions, report = _idsse_fixture_actions()
    cols = set(actions.columns)
    assert {"game_id", "period_id", "time_seconds", "type_id", "start_x", "start_y", "cross_native"} <= cols
    assert len(actions) == 49
    assert report.total_events == 69
    assert sum(report.excluded_counts.values()) == 12
    assert sum(report.unrecognized_counts.values()) == 8
    # One type in the id column. The fixture has a synthesized keeper pass, whose id is the event's id and a suffix.
    # A dribble that the converter adds between two actions has no source event, so it has no id.
    with_id: Any = actions[actions["original_event_id"].notna()]
    ids = with_id["original_event_id"].tolist()
    assert all(isinstance(value, str) for value in ids)
    assert sum(value.endswith("_synth_pass") for value in ids) >= 1
    without_id: Any = actions[actions["original_event_id"].isna()]
    assert set(without_id["type_id"]) == {spadlconfig.actiontype_id["dribble"]}


def test_native_id_validate_suppresses_the_expected_id_dtype_warning() -> None:
    """idsse SPADL actions carry DFL string ids (canonicalised to int64 keys downstream, where line_breaking joins), so
    validate_spadl's int64-id dtype warning is EXPECTED and is suppressed — it must not reach the logs and bury a real
    validate_spadl warning (review A-IMPL-03 / B-CALC-IMPL-03)."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _idsse_fixture_actions()
    assert not any("expected 'int64'" in str(w.message) for w in caught)  # the known id-dtype warning is suppressed


def test_canonicalize_resolves_the_match_key_not_just_player_and_team() -> None:
    # The bronze `canonical_match_key` must be the RESOLVED canonical key (999), never the raw surrogate match_key (5)
    # — else a GS match that clusters cross-provider mislabels its actions and line_breaking's canonical join misses.
    events = pd.DataFrame([{"game_events_player_id": 42, "player_key": 50, "game_events_team_id": 84, "team_key": 60}])
    arrow = _canonicalize_gradientsports(_one_action(), events, _pointers(), match_key=5)
    row: Any = arrow.to_pylist()[0]
    assert row["canonical_match_key"] == 999  # resolved, not the raw 5
    assert row["canonical_player_key"] == 7
    assert row["canonical_team_key"] == 100


# 64-bit canonical keys above 2**53: a float64 round-trip cannot hold them (the 2026-11-08 Mac lake: every GS action
# key was rounded, e.g. -3933577190176248734 -> -3933577190176248832, so no action key matched a frame or a dim row).
_BIG_PLAYER, _BIG_TEAM = -3933577190176248734, 5121372762300994708


def _big_key_pointers() -> Pointers:
    frame = pd.DataFrame(
        {
            "entity": ["match", "player", "team"],
            "record_key": [5, 50, 60],
            "canonical_key": [999, _BIG_PLAYER, _BIG_TEAM],
        }
    )
    return Pointers.of(frame)


def test_canonical_keys_stay_exact_with_a_null_actor() -> None:
    # A GS null-actor action (no player, no team) next to a normal one: the null must not turn the keys into floats.
    actions = pd.concat(
        [_one_action(), _one_action().assign(action_id=1, player_id=pd.NA, team_id=pd.NA)], ignore_index=True
    )
    events = pd.DataFrame([{"game_events_player_id": 42, "player_key": 50, "game_events_team_id": 84, "team_key": 60}])
    rows: Any = _canonicalize_gradientsports(actions, events, _big_key_pointers(), match_key=5).to_pylist()
    assert (rows[0]["canonical_player_key"], rows[0]["canonical_team_key"]) == (_BIG_PLAYER, _BIG_TEAM)
    assert (rows[1]["canonical_player_key"], rows[1]["canonical_team_key"]) == (None, None)


def test_a_native_id_with_no_canonical_key_fails_the_match() -> None:
    # A non-null native actor that maps to no canonical key would write an orphan (null) key: fail loud instead.
    events = pd.DataFrame([{"game_events_player_id": 41, "player_key": 50, "game_events_team_id": 84, "team_key": 60}])
    with pytest.raises(ValueError, match=r"no canonical player key for native id\(s\) \[42\]"):
        _canonicalize_gradientsports(_one_action(), events, _big_key_pointers(), match_key=5)


def test_an_idsse_action_with_no_player_gets_a_null_player_key() -> None:
    # A DFL set piece can have no player. Seen on the Mac lake on 2026-11-25: seven ThrowIn and FreeKick events, in
    # four of the seven idsse matches. silly-kicks gives such an action the empty string as its player id, and its own
    # parser path gives the same on the raw files. The empty string is not a DFL id, so the key rule refused it and
    # the whole match failed ("invalid IDSSE player id: ''"). Such an action is written with a null player key, as a
    # Gradient Sports action with no actor is. Its team is known: the set piece names it.
    club = "DFL-CLU-000008"
    actions = pd.concat(
        [
            _one_action().assign(player_id="DFL-OBJ-00008K", team_id=club),
            _one_action().assign(action_id=1, player_id="", team_id=club),
            _one_action().assign(action_id=2, player_id="  ", team_id=club),
        ],
        ignore_index=True,
    )
    rows: Any = _canonicalize_idsse(actions, _pointers(), match_key=5).to_pylist()
    assert [row["action_id"] for row in rows] == [0, 1, 2]  # no action is dropped
    assert rows[0]["canonical_player_key"] == player_key("idsse", "DFL-OBJ-00008K")
    assert [row["canonical_player_key"] for row in rows[1:]] == [None, None]
    assert {row["canonical_team_key"] for row in rows} == {team_key("idsse", club)}
    assert {row["canonical_match_key"] for row in rows} == {999}
    # Only "no player" is accepted. A text that is not empty and is not a DFL id still fails the match.
    unknown = _one_action().assign(player_id="unknown", team_id=club)
    with pytest.raises(ValueError, match="invalid IDSSE player id: 'unknown'"):
        _canonicalize_idsse(unknown, _pointers(), match_key=5)


# --- statsbomb (spec D9 amendment, 2026-11-05: SPADL for every ingested provider) ---------------------------------
def _statsbomb_events() -> pd.DataFrame:
    """Two statsbomb_events rows (a Pass + a Carry) carrying every v2 flat source column the adapter reads. `timestamp`
    is a pandas Timedelta — the real encrypted-lake `.df()` surfaces the v2 `pa.duration('ms')` column that way (the
    skillcorner-timedelta class of trap), and the converter does `pd.to_timedelta(timestamp).dt.total_seconds()`."""
    base: dict[str, Any] = dict.fromkeys(
        (
            "pass_type_name",
            "pass_height_name",
            "pass_cross",
            "pass_outcome_name",
            "pass_body_part_name",
            "pass_end_location",
            "shot_type_name",
            "shot_outcome_name",
            "shot_body_part_name",
            "shot_end_location",
            "dribble_outcome_name",
            "goalkeeper_type_name",
            "goalkeeper_outcome_name",
            "goalkeeper_body_part_name",
            "foul_committed_card_name",
            "duel_type_name",
            "duel_outcome_name",
            "interception_outcome_name",
            "clearance_body_part_name",
            "carry_end_location",
            "block_offensive",
        )
    )
    rows = [
        {
            **base,
            "match_key": 1,
            "event_id": "e1",
            "period": 1,
            "team_id": HOME,
            "player_id": 7,
            "player_key": 7001,
            "team_key": 7100,
            "type_name": "Pass",
            "location": [60.0, 40.0],
            "related_events": ["e2"],
            "pass_height_name": "Ground Pass",
            "pass_body_part_name": "Right Foot",
            "pass_cross": False,
            "pass_end_location": [80.0, 45.0],
        },
        {
            **base,
            "match_key": 1,
            "event_id": "e2",
            "period": 1,
            "team_id": HOME,
            "player_id": 7,
            "player_key": 7001,
            "team_key": 7100,
            "type_name": "Carry",
            "location": [80.0, 45.0],
            "related_events": ["e1"],
            "carry_end_location": [85.0, 44.0],
        },
    ]
    df = pd.DataFrame(rows)
    df["timestamp_ms"] = [12_000, 13_500]  # bronze int64 milliseconds (ADR-018)
    return df


def test_statsbomb_adapter_covers_the_converter_input_contract() -> None:
    shaped = _statsbomb_spadl_input(_statsbomb_events())
    assert set(_SB_EXPECTED) <= set(shaped.columns)  # every required column is produced
    assert shaped["period_id"].iloc[0] == 1
    # `extra` is rebuilt as the nested dict the converter's _flatten_extra reads, from v2's flat _TYPE_OBJECTS columns.
    extra0: Any = shaped["extra"].iloc[0]
    assert extra0["pass"]["height"]["name"] == "Ground Pass"
    assert extra0["pass"]["body_part"]["name"] == "Right Foot"
    assert extra0["related_events"] == ["e2"]


def test_statsbomb_input_converts_timestamp_ms() -> None:
    # Bronze stores `timestamp_ms` as int64 milliseconds (ADR-018). The adapter hands the converter a Timedelta built
    # with an explicit unit: `pd.to_timedelta(int64)` WITHOUT `unit=` reads nanoseconds (12000 ms -> 1.2e-05 s), the
    # silent 10^6 error the old pass-through had on register-path lakes.
    shaped = _statsbomb_spadl_input(_statsbomb_events())
    timestamp: Any = shaped["timestamp"]
    assert pd.to_timedelta(timestamp).dt.total_seconds().tolist() == [12.0, 13.5]


def test_statsbomb_spadl_actions_runs_and_validates() -> None:
    # The statsbomb adapter -> statsbomb.convert_to_actions -> validate_spadl plumbing holds on a Pass + Carry.
    table = statsbomb_spadl_actions(_statsbomb_events(), home_team_id=HOME)
    cols = set(table.column_names)
    assert {"game_id", "period_id", "time_seconds", "type_id", "start_x", "start_y", "original_event_id"} <= cols
    assert table.num_rows > 0


def _home_team_sources(
    *, metadata: list[int | None] | None, listing: list[int | None] | None
) -> dict[str, list[tuple[int | None]] | None]:
    """The rows of `statsbomb_match_metadata` (the owner tier) and `statsbomb_matches` (the public listing) for match
    1, as the step's declared reads hand them over. `None` is an absent table: a lake whose tier never wrote it."""
    return {
        "statsbomb_match_metadata": None if metadata is None else [(home,) for home in metadata],
        "statsbomb_matches": None if listing is None else [(home,) for home in listing],
    }


def test_statsbomb_home_team_from_the_owner_metadata() -> None:
    assert _statsbomb_home_team_id(_home_team_sources(metadata=[771], listing=None), 1) == 771


def test_statsbomb_home_team_from_the_public_listing() -> None:
    # The public open-data tier has no `metadata` artifact, so `statsbomb_match_metadata` does not exist; the
    # matches listing carries the same provider fact (guard 3 found every public match failing on the missing table).
    assert _statsbomb_home_team_id(_home_team_sources(metadata=None, listing=[771]), 1) == 771


def test_statsbomb_home_team_sources_that_agree() -> None:
    assert _statsbomb_home_team_id(_home_team_sources(metadata=[771], listing=[771, None]), 1) == 771


def test_statsbomb_home_team_sources_that_disagree_fail() -> None:
    with pytest.raises(ValueError, match="disagree"):
        _statsbomb_home_team_id(_home_team_sources(metadata=[771], listing=[772]), 1)


@pytest.mark.parametrize(("metadata", "listing"), [(None, None), ([None], None), (None, [None]), ([None], [None])])
def test_statsbomb_home_team_missing_fails(metadata: list[int | None] | None, listing: list[int | None] | None) -> None:
    with pytest.raises(ValueError, match="no statsbomb home_team_id"):
        _statsbomb_home_team_id(_home_team_sources(metadata=metadata, listing=listing), 1)


def test_canonicalize_statsbomb_resolves_native_ids() -> None:
    # statsbomb native player/team ids resolve to canonical keys via the event bronze's player_key/team_key surrogate
    # columns (the _native_to_canonical path — statsbomb ids are numeric, so _string_canonical_map's str path is wrong).
    events = pd.DataFrame([{"player_id": 42, "player_key": 50, "team_id": 84, "team_key": 60}])
    arrow = _canonicalize_statsbomb(_one_action(), events, _pointers(), match_key=5)
    row: Any = arrow.to_pylist()[0]
    assert row["canonical_match_key"] == 999
    assert row["canonical_player_key"] == 7
    assert row["canonical_team_key"] == 100


# --- wyscout (spec D9 amendment, 2026-11-05: SPADL for every ingested provider) -----------------------------------
def _wyscout_events() -> pd.DataFrame:
    """Two wyscout_events rows (a Pass + a Shot) with v2's event columns. v2 keeps `positions`/`tags` NESTED; here they
    are Python lists of dicts (the shape the converter needs). The v2 `id` is the unique event id, `event_id` is the
    Wyscout TYPE id, `sub_event_id` is text."""
    rows = [
        {
            "id": 111,
            "event_id": 8,
            "event_name": "Pass",
            "sub_event_id": "85",
            "sub_event_name": "Simple pass",
            "event_sec": 1.0,
            "match_id": 1,
            "match_period": "1H",
            "player_id": 7,
            "team_id": HOME,
            "player_key": 7001,
            "team_key": 7100,
            "positions": [{"x": 50, "y": 50}, {"x": 60, "y": 55}],
            "tags": [{"id": 1801}],
        },
        {
            "id": 112,
            "event_id": 10,
            "event_name": "Shot",
            "sub_event_id": "100",
            "sub_event_name": "Shot on target",
            "event_sec": 5.0,
            "match_id": 1,
            "match_period": "1H",
            "player_id": 7,
            "team_id": HOME,
            "player_key": 7001,
            "team_key": 7100,
            "positions": [{"x": 90, "y": 50}, {"x": 100, "y": 50}],
            "tags": [{"id": 101}],
        },
    ]
    return pd.DataFrame(rows)


def test_wyscout_adapter_covers_the_converter_input_contract() -> None:
    shaped = _wyscout_spadl_input(_wyscout_events())
    assert set(_WS_EXPECTED) <= set(shaped.columns)  # every required column is produced
    assert shaped["period_id"].iloc[0] == 1  # "1H" -> 1
    assert shaped["milliseconds"].iloc[0] == 1000.0  # event_sec 1.0 s -> ms
    assert shaped["type_id"].iloc[0] == 8  # v2 `event_id` (the Wyscout TYPE id) -> type_id
    assert shaped["subtype_id"].iloc[0] == 85
    assert shaped["event_id"].iloc[0] == 111  # v2 `id` (unique) -> event_id -> original_event_id


def test_wyscout_positions_and_tags_normalise_to_plain_dict_lists() -> None:
    # The encrypted-lake read can surface a list<struct> as a numpy ARRAY of dict-likes; the converter checks
    # `isinstance(p, list)` and `isinstance(p[0], dict)`, so the adapter MUST hand it a Python list of plain dicts
    # (the skillcorner-timedelta class of trap — a numpy array would be silently treated as no positions).
    events = _wyscout_events()
    events["positions"] = pd.Series(
        [np.array([{"x": 50, "y": 50}], dtype=object), np.array([{"x": 90, "y": 50}], dtype=object)],
        index=events.index,
    )
    shaped = _wyscout_spadl_input(events)
    p0: Any = shaped["positions"].iloc[0]
    assert isinstance(p0, list) and isinstance(p0[0], dict) and p0[0]["x"] == 50


def test_wyscout_missing_subtype_becomes_zero() -> None:
    events = _wyscout_events()
    events.loc[0, "sub_event_id"] = ""  # Wyscout writes "" for an event without a subtype
    shaped = _wyscout_spadl_input(events)
    assert shaped["subtype_id"].iloc[0] == 0


def test_wyscout_spadl_actions_runs_and_validates() -> None:
    # The wyscout adapter -> wyscout.convert_to_actions -> validate_spadl plumbing holds on a Pass + Shot.
    table = wyscout_spadl_actions(_wyscout_events(), home_team_id=HOME)
    cols = set(table.column_names)
    assert {"game_id", "period_id", "time_seconds", "type_id", "start_x", "original_event_id"} <= cols
    assert table.num_rows > 0


def test_canonicalize_wyscout_resolves_native_ids() -> None:
    events = pd.DataFrame([{"player_id": 42, "player_key": 50, "team_id": 84, "team_key": 60}])
    arrow = _canonicalize_wyscout(_one_action(), events, _pointers(), match_key=5)
    row: Any = arrow.to_pylist()[0]
    assert row["canonical_match_key"] == 999
    assert row["canonical_player_key"] == 7
    assert row["canonical_team_key"] == 100


def test_every_ingested_provider_has_a_spadl_step() -> None:
    # Owner scope (spec D9 amendment, 2026-11-05): SPADL runs for EVERY provider v2 ingests — "do not skip any". A new
    # provider must get a SPADL adapter + its DEFAULT_COMPUTE_STEPS entry, or this guard fails (it was RED at 3/5).
    spadl_providers = {name.split(":", 1)[1] for name, _table in STEP_OUTPUTS if name.startswith("spadl_actions:")}
    assert spadl_providers == set(PROVIDERS), spadl_providers.symmetric_difference(PROVIDERS)


# --- telemetry plan Task 5: cross_native, the kept reports and the item counts (telemetry spec A4, B4) ---------------


def test_the_schema_ends_with_cross_native() -> None:
    assert SPADL_ACTIONS_SCHEMA.names[-1] == "cross_native"
    assert len(SPADL_ACTIONS_SCHEMA.names) == 15
    assert SPADL_ACTIONS_SCHEMA.field("cross_native").type == pa.bool_()


def test_the_converter_gives_cross_native_and_its_report() -> None:
    # silly-kicks 4.144.0 (ADR-133): every converter emits `cross_native`, and `validate_spadl` raises without it.
    # `_statsbomb_actions_df` runs `validate_spadl`, so a missing column fails here.
    actions, report = _statsbomb_actions_df(_statsbomb_events(), home_team_id=HOME)
    assert "cross_native" in actions.columns
    assert isinstance(report, ConversionReport)
    assert report.total_events == len(_statsbomb_events())


@pytest.mark.parametrize("label", [True, False, None])
def test_cross_native_reaches_the_canonical_table_as_the_converter_gave_it(label: bool | None) -> None:
    events = pd.DataFrame([{"player_id": 42, "player_key": 50, "team_id": 84, "team_key": 60}])
    actions = _one_action().assign(cross_native=pd.array([label], dtype="boolean"))
    arrow = _canonicalize_statsbomb(actions, events, _pointers(), match_key=5)
    assert arrow.schema.names[-1] == "cross_native"
    assert arrow.column("cross_native").to_pylist() == [label]  # v2 derives no value


def test_the_conversion_report_becomes_item_counts() -> None:
    visit = Visit(("spadl_actions:wyscout",))
    report = ConversionReport(
        provider="Wyscout",
        total_events=10,
        total_actions=7,
        mapped_counts={"1": 7},
        excluded_counts={"2": 2},
        unrecognized_counts={"99": 1},
    )
    _count_report(visit, "spadl_actions:wyscout", report)
    assert visit.counts() == (
        ItemCount("spadl_actions:wyscout", "excluded", "excluded_event", 2),
        ItemCount("spadl_actions:wyscout", "input", "", 10),
        ItemCount("spadl_actions:wyscout", "rejected", "unrecognized_event", 1),
    )


def test_the_skillcorner_card_counts_every_event_row_as_its_input() -> None:
    # The skillcorner converter reports only the player-possession rows as its events (silly-kicks 4.145.0,
    # `spadl/skillcorner.py`: `total_events=total_pp`), and the rows of every other event type as excluded. Seen on
    # the Mac lake on 2026-11-25 (98 matches): 106 346 "events" and 424 344 excluded rows, of 530 690 event rows. With
    # the converter's number as the input, the excluded share was 399 %. The card read every event row, so its input
    # is the sum of the two, and a share cannot pass 100 %.
    card = "spadl_actions:skillcorner"
    report = ConversionReport(
        provider="skillcorner",
        total_events=1494,
        total_actions=2226,
        mapped_counts={"pass": 1494},
        excluded_counts={"passing_option": 4000, "off_ball_run": 1000, "on_ball_engagement": 1312},
        unrecognized_counts={},
    )
    visit = Visit((card,))
    _count_skillcorner_report(visit, report)
    assert visit.counts() == (ItemCount(card, "excluded", "excluded_event", 6312), ItemCount(card, "input", "", 7806))
    # a match with player possessions only: the input is the converter's number
    alone = Visit((card,))
    _count_skillcorner_report(alone, ConversionReport("skillcorner", 5, 5, {"pass": 5}, {}, {}))
    assert alone.counts() == (ItemCount(card, "input", "", 5),)


def test_a_report_with_nothing_left_out_records_the_input_only() -> None:
    visit = Visit(("spadl_actions:statsbomb",))
    report = ConversionReport(
        provider="StatsBomb",
        total_events=3,
        total_actions=3,
        mapped_counts={"Pass": 3},
        excluded_counts={},
        unrecognized_counts={},
    )
    _count_report(visit, "spadl_actions:statsbomb", report)
    assert visit.counts() == (ItemCount("spadl_actions:statsbomb", "input", "", 3),)
