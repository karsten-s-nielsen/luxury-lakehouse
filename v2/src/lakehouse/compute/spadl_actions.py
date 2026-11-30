"""SPADL actions layer (spec D9; plan Task 4b): events -> SPADL actions, per provider.

Each provider's flattened event bronze is shaped into that provider's silly-kicks SPADL converter input, converted,
and validated (`validate_spadl`) into the `spadl_actions` bronze (0-105/0-68 coords, period-relative `time_seconds`).
`line_breaking` (Task 5) reads the `fct_actions` gold view over it. gradientsports is built first (direct converter);
idsse (the silly-kicks DFL event contract, then `spadl.sportec`) and skillcorner (`spadl.skillcorner`, inference)
follow.

`gradientsports_spadl_actions()` is the PURE core (bronze rows -> validated SPADL arrow), unit round-trip-tested; the
match-iterating ComputeStep that reads the catalog and writes bronze wraps it (seeded e2e).

Every step is one `SpadlStep`: its per-match reads are declared (`SpadlRead`), and it skips a match whose exact input
key (the in-DuckDB hash of those reads, the code digest of `SPADL_CODE_MODULES` and the library versions) matches the
`_source_hash` of its `spadl_actions` rows (owner rule 2026-11-06: every per-match step has a skip guard).
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

import warnings
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from functools import cache
from typing import TYPE_CHECKING, Any, Final, Literal, cast

import numpy as np
import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pyarrow as pa
from silly_kicks.providers.sportec import (  # pyright: ignore[reportMissingTypeStubs]
    DFL_EVENT_TYPE_PREFIX,
    DFL_NESTED_PREFIX,
    MatchInfo,
    complete_dfl_event_bronze,
    dfl_actor_columns,
    dfl_event_column,
    shape_events_to_native,
)
from silly_kicks.spadl import gradientsports as _gs_spadl  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl import skillcorner as _sk_spadl  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl import sportec as _sportec_spadl  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl import statsbomb as _sb_spadl  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl import validate_spadl  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.spadl import wyscout as _ws_spadl  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.compute import input_key as ik
from lakehouse.compute.base import ComputeOutcome, MatchBronze, SkipReason, run_per_match_bronze
from lakehouse.compute.control import UNBOUNDED, ComputeControl
from lakehouse.compute.reads import InputRead
from lakehouse.ids.keys import player_key, team_key
from lakehouse.ids.native import (
    Provider,
    idsse_native_player_id,
    idsse_native_team_id,
    skillcorner_native_player_id,
    skillcorner_native_team_id,
)
from lakehouse.parsers import xmlmap
from lakehouse.parsers.idsse_fields import EVENTS_ATTRIBUTES

if TYPE_CHECKING:
    from datetime import datetime

    from silly_kicks.providers.sportec import DflPeriodReport  # pyright: ignore[reportMissingTypeStubs]
    from silly_kicks.spadl import ConversionReport  # pyright: ignore[reportMissingTypeStubs]

    from lakehouse.catalog.working import WorkingCatalog
    from lakehouse.compute.recorder import Visit
    from lakehouse.config.model import ResourceCaps
    from lakehouse.runs._common import ErrorSink

__all__ = [
    "SPADL_ACTIONS_GRADIENTSPORTS",
    "SPADL_ACTIONS_IDSSE",
    "SPADL_ACTIONS_SCHEMA",
    "SPADL_ACTIONS_SKILLCORNER",
    "SPADL_ACTIONS_STATSBOMB",
    "SPADL_ACTIONS_WYSCOUT",
    "Pointers",
    "SpadlRead",
    "SpadlStep",
    "gradientsports_spadl_actions",
    "idsse_spadl_actions",
    "skillcorner_spadl_actions",
    "statsbomb_spadl_actions",
    "wyscout_spadl_actions",
]

#: The canonical-keyed `spadl_actions` bronze schema (audit columns added by the bronze writer). One row per action.
SPADL_ACTIONS_SCHEMA: pa.Schema = pa.schema(
    [
        pa.field("canonical_match_key", pa.int64()),
        pa.field("period_id", pa.int32()),
        pa.field("action_id", pa.int32()),
        pa.field("original_event_id", pa.string()),
        pa.field("canonical_player_key", pa.int64()),
        pa.field("canonical_team_key", pa.int64()),
        pa.field("time_seconds", pa.float64()),
        pa.field("start_x", pa.float64()),
        pa.field("start_y", pa.float64()),
        pa.field("end_x", pa.float64()),
        pa.field("end_y", pa.float64()),
        pa.field("type_id", pa.int32()),
        pa.field("result_id", pa.int32()),
        pa.field("bodypart_id", pa.int32()),
        # the provider's own "crossed" label (silly-kicks 4.144.0, ADR-133); null where the provider has none
        pa.field("cross_native", pa.bool_()),
    ]
)

#: EXPECTED_INPUT_COLUMNS qualifiers that are v2 `possession_events_<name>` with the prefix stripped (spec D9).
_GS_POSSESSION_QUALIFIERS: tuple[str, ...] = (
    "possession_event_type",
    "body_type",
    "ball_height_type",
    "pass_outcome_type",
    "pass_type",
    "incompletion_reason_type",
    "cross_outcome_type",
    "cross_type",
    "cross_zone_type",
    "shot_outcome_type",
    "shot_type",
    "shot_nature_type",
    "shot_initial_height_type",
    "save_height_type",
    "save_rebound_type",
    "carry_type",
    "ball_carry_outcome",
    "carry_intent",
    "carry_defender_player_id",
    "challenge_type",
    "challenge_outcome_type",
    "challenger_player_id",
    "challenge_winner_player_id",
    "tackle_attempt_type",
    "clearance_outcome_type",
    "rebound_outcome_type",
    "keeper_touch_type",
    "touch_outcome_type",
    "touch_type",
)
#: game-level + foul fields: EXPECTED name -> v2 gradientsports_events column.
_GS_DIRECT: dict[str, str] = {
    "game_id": "game_id",
    "event_id": "game_event_id",
    "possession_event_id": "possession_event_id",
    "period_id": "game_events_period",
    "event_time": "event_time",  # the possession event's own video time (GS `eventTime`); see the adapter
    "start_time": "start_time",
    "team_id": "game_events_team_id",
    "player_id": "game_events_player_id",
    "game_event_type": "game_events_game_event_type",
    "set_piece_type": "game_events_setpiece_type",
    "foul_type": "fouls_foul_type",
    "on_field_offense_type": "fouls_on_field_offense_type",
    "final_offense_type": "fouls_final_offense_type",
    "on_field_foul_outcome_type": "fouls_on_field_foul_outcome_type",
    "final_foul_outcome_type": "fouls_final_foul_outcome_type",
}


# validate_spadl checks the SPADL schema AND that the id columns are int64. At this stage the ids are provider-NATIVE —
# DFL string ids for idsse, nullable Int64 for gradientsports/skillcorner — because `_canonicalize_<provider>` resolves
# them to int64 canonical keys only AFTER conversion, and line_breaking joins `fct_actions` x frames on those int64
# canonical keys (not these native ids). So this one int64-id dtype warning is EXPECTED; `_validate_spadl_native_ids`
# suppresses exactly it and nothing else (review A-IMPL-03 / B-CALC-IMPL-03).
_SPADL_ID_DTYPE_WARNING = r"Column '\w+' has dtype '(object|Int64)', expected 'int64'"


def _count_report(visit: Visit, card: str, report: ConversionReport) -> None:
    """The converter's report as item counts of the visit (telemetry spec B4): the events it read, the events that the
    method leaves out by design, and the events it did not recognize. So an unrecognized event is counted, never
    silent. The visit keeps a zero sum for `input` only."""
    visit.count(card, "input", "", int(report.total_events))
    visit.count(card, "excluded", "excluded_event", sum(int(n) for n in report.excluded_counts.values()))
    visit.count(card, "rejected", "unrecognized_event", sum(int(n) for n in report.unrecognized_counts.values()))


def _count_skillcorner_report(visit: Visit, report: ConversionReport) -> None:
    """The skillcorner converter's report as item counts. Its `total_events` is the player-possession rows only, and
    its excluded counts are the rows of every other event type (silly-kicks 4.145.0, `spadl/skillcorner.py`). The card
    read all of them, so its input is their sum. With the converter's number alone, the excluded share was 399 % on
    the Mac lake (2026-11-25: 106 346 possession rows and 424 344 other rows, of 530 690 event rows)."""
    card = "spadl_actions:skillcorner"
    _count_report(visit, card, report)
    visit.count(card, "input", "", sum(int(n) for n in report.excluded_counts.values()))


def _validate_spadl_native_ids(actions: pd.DataFrame) -> None:
    """Run `validate_spadl` on provider-native-id actions, suppressing ONLY the expected int64-id dtype warning (the
    ids become int64 canonical keys downstream). Any OTHER `validate_spadl` warning — a real schema regression — still
    propagates."""
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message=_SPADL_ID_DTYPE_WARNING, category=UserWarning)
        validate_spadl(actions)


def _gradientsports_spadl_input(events: pd.DataFrame, event_objects: pd.DataFrame) -> pd.DataFrame:
    """Map v2 `gradientsports_events` (+ the per-event ball object) to the SPADL converter's EXPECTED_INPUT_COLUMNS.

    The converter's Component-4 excludes voided possession events (`possessionEvents.nonEvent` — disallowed goals,
    annulled plays) only when the column is supplied under the EXACT raw camelCase name `nonEvent` (it checks
    `"nonEvent" in events.columns`, NOT the snake_case `non_event`); otherwise it warns "nonEvent column not supplied"
    and emits the voided plays as SPADL actions, which line_breaking / VAEP / xT would then score (review A-IMPL-02).

    The adapter gives the converter `event_time` and `start_time`, and keeps the kickoff game events in the input.
    The converter derives `time_seconds` itself: `event_time` minus the `start_time` of the period's kickoff game event
    (silly-kicks 4.144.0, ADR-133). It does not read `startGameClock`. A period that has a converted event and no
    kickoff game event makes the converter raise; the driver records that match as `compute_failed`.
    """
    ball: Any = event_objects[event_objects["object_kind"] == "ball"][["event_index", "x_mm", "y_mm"]]
    merged: Any = events.merge(ball, on="event_index", how="left")
    columns: dict[str, Any] = {out: merged[src] for out, src in _GS_DIRECT.items()}
    columns["ball_x"] = merged["x_mm"] / 1000.0  # centred metres (the converter offsets to 0-105/0-68)
    columns["ball_y"] = merged["y_mm"] / 1000.0
    for qualifier in _GS_POSSESSION_QUALIFIERS:
        columns[qualifier] = merged[f"possession_events_{qualifier}"]
    # Component-4 voided-event exclusion: the converter wants the raw camelCase `nonEvent` name, not snake_case. Fill
    # NA -> False (a null nonEvent is NOT a voided event) as a PLAIN bool: the converter's bool coercion chokes on
    # `pd.NA` (`bool(pd.NA)` raises "boolean value of NA is ambiguous"), which the DuckDB-read nullable-boolean column
    # carries — the e2e caught this where the unit fixture's Python `None` did not.
    columns["nonEvent"] = merged["possession_events_non_event"].astype("boolean").fillna(False).astype(bool)
    # Challenge team affiliation is a roster join the converter tolerates as null this cycle (spec D9 note).
    columns["challenger_team_id"] = pd.NA
    columns["challenge_winner_team_id"] = pd.NA
    return pd.DataFrame(columns)


def _gradientsports_actions_df(
    events: pd.DataFrame,
    event_objects: pd.DataFrame,
    *,
    home_team_id: object,
    home_team_start_left: bool,
    home_team_start_left_extratime: bool | None = None,
) -> tuple[pd.DataFrame, ConversionReport]:
    """The validated SPADL actions (GS-native ids) for one match (PURE), with the converter's report.
    `home_team_start_left_extratime` is required by the converter when the match has extra-time periods (period_id in
    {3, 4}); None is fine for a match with none."""
    spadl_input = _gradientsports_spadl_input(events, event_objects)
    actions, report = _gs_spadl.convert_to_actions(
        spadl_input,
        cast("Any", home_team_id),
        home_team_start_left,
        home_team_start_left_extratime=home_team_start_left_extratime,
    )
    _validate_spadl_native_ids(actions)
    return actions, report


def gradientsports_spadl_actions(
    events: pd.DataFrame,
    event_objects: pd.DataFrame,
    *,
    home_team_id: object,
    home_team_start_left: bool,
    home_team_start_left_extratime: bool | None = None,
) -> pa.Table:
    """Convert a gradientsports match's flattened event bronze to validated SPADL actions (PURE; no catalog)."""
    actions, _report = _gradientsports_actions_df(
        events,
        event_objects,
        home_team_id=home_team_id,
        home_team_start_left=home_team_start_left,
        home_team_start_left_extratime=home_team_start_left_extratime,
    )
    return pa.Table.from_pandas(actions, preserve_index=False)


# --- idsse: the DFL event contract of silly-kicks (telemetry spec A4) ------------------------------------------------
#
# v2 follows the silly-kicks parser's own path into the converter. The v2 bronze columns get the names of the parser's
# bronze; `complete_dfl_event_bronze` adds the period, the time, the actor and the team; the rows without a period go,
# as in the parser; `shape_events_to_native` resolves the team and the player of set-piece and foul events; the sportec
# converter makes the actions. The rename follows the parser's bronze rule (silly-kicks `providers/sportec/parse.py`
# at 4.145.0: the event-level table at lines 156 to 170, and the row builder at lines 739 to 795):
#
# 1. An attribute of the `Event` element: `_IDSSE_EVENT_LEVEL`.
# 2. An attribute of the event-type element (the first child): mapped only when the type has a prefix in the public
#    `DFL_EVENT_TYPE_PREFIX`; its name is `dfl_event_column(event_type, attribute)`.
# 3. An attribute of a direct child of the event-type element: mapped only when the child's tag has a prefix in the
#    public `DFL_NESTED_PREFIX`; its name is `dfl_event_column(event_type, attribute, nested=tag)`.
# 4. A deeper path is not mapped: the parser never reads it.
# 5. When a type-level column and a nested column of one row give one name, the nested value wins when it is not
#    null: the parser writes the nested attributes last.
# 6. `shot_outcome_type` comes from the nested outcome tag of a `ShotAtGoal`; v2 holds the presence of each tag.
# 7. The VALUES get the form of the parser's bronze too. The parser passes an attribute through as the text of the
#    XML, and the later stages are written for that form (a flag is the text `true`). v2 keeps a typed value, and its
#    parser accepts a text only when the value can give the text back (`parsers/xmlmap`). So a mapped column goes
#    back to its text (`_Form`): a boolean and a timestamp exactly, an integer and a decimal number as the plain
#    decimal text of the same number. This also makes the result independent of the pandas types of the read: a
#    nullable boolean column is `boolean` from DuckDB and `object` from Arrow.
#
# A repeated nested tag needs no rule: the v2 parser refuses an event with two children of one tag (`parsers/xmlmap`).

_IDSSE_CARD: Final = "spadl_actions:idsse"
_IDSSE_EVENT_ROOT: Final = "PutDataRequest/Event"

#: The value form of a contract column (rule 7). `as_is`: a string, and a value that the parser types itself.
#: `bool_text`, `int_text`, `float_text`, `ts_text`: the text of the attribute. `metres`: a position, which v2 stores
#: in millimetres and the parser casts to a float in metres. `utc_time`: `event_time` as a timezone-aware UTC series,
#: which the contract accepts in place of the text (telemetry spec A4, step 3).
_Form = Literal["as_is", "bool_text", "int_text", "float_text", "ts_text", "metres", "utc_time"]

#: Rule 1: the v2 bronze column of an `Event` attribute -> the column of the parser's bronze and its value form. The
#: parser casts the positions to float and the three frame numbers to int, and passes the rest through as text.
_IDSSE_EVENT_LEVEL: Final[Mapping[str, tuple[str, _Form]]] = {
    "match_id": ("match_id_raw", "as_is"),
    "event_id": ("event_id", "int_text"),
    "event_time": ("event_time", "utc_time"),
    "start_frame": ("start_frame", "as_is"),
    "end_frame": ("end_frame", "as_is"),
    "calculated_frame": ("calculated_frame", "as_is"),
    "calculated_timestamp": ("calculated_timestamp", "ts_text"),
    "x_position_mm": ("x", "metres"),
    "y_position_mm": ("y", "metres"),
    "x_source_position_mm": ("x_source_position", "metres"),
    "y_source_position_mm": ("y_source_position", "metres"),
    "x_position_from_tracking_mm": ("x_position_from_tracking", "metres"),
    "y_position_from_tracking_mm": ("y_position_from_tracking", "metres"),
}

#: Rules 2 and 3: the value form of each kind of the v2 field table. A kind with no entry (a coordinate) has no
#: mapped attribute today; one would stop the import of this module, so it cannot pass in silence.
_FORM_OF_KIND: Final[Mapping[str, _Form]] = {
    "str": "as_is",
    "bool": "bool_text",
    "int": "int_text",
    "float": "float_text",
    "ts": "ts_text",
}

#: Rule 6: the v2 presence column of a nested outcome tag of a `ShotAtGoal` -> the parser's `shot_outcome_type`.
_IDSSE_SHOT_OUTCOMES: Final[Mapping[str, str]] = {
    "has_shot_at_goal_successful_shot": "successful",
    "has_shot_at_goal_saved_shot": "saved",
    "has_shot_at_goal_shot_wide": "wide",
    "has_shot_at_goal_shot_wood_work": "woodwork",
    "has_shot_at_goal_blocked_shot": "blocked",
    "has_shot_at_goal_other_shot": "other",
}

#: The v2 columns of the Play nested in a KickOff: its presence and its player. The contract's KickOff actor columns
#: come from them (`dfl_actor_columns("KickOff")`).
_IDSSE_KICKOFF_PLAY: Final = ("has_kick_off_play", "kick_off_play_player")


@dataclass(frozen=True)
class _DflColumn:
    """One mapped DFL attribute: its v2 bronze column, its contract column, the value form, and for a timestamp the
    v2 column of the UTC offset that the source wrote."""

    source: str
    contract: str
    form: _Form
    offset: str | None = None


@cache
def _idsse_columns_by_level() -> tuple[tuple[_DflColumn, ...], tuple[_DflColumn, ...]]:
    """The mapped attributes of the event-type element (rule 2) and of its direct children (rule 3). A deeper path,
    and a tag with no entry in the public prefix tables, is not mapped (rule 4)."""
    type_level: list[_DflColumn] = []
    nested_level: list[_DflColumn] = []
    for key, kind in EVENTS_ATTRIBUTES.items():
        path, _, attribute = key.partition("@")
        if not path.startswith(_IDSSE_EVENT_ROOT + "/"):
            continue  # an attribute of the Event element (rule 1) or of the file header
        parts = path[len(_IDSSE_EVENT_ROOT) + 1 :].split("/")
        names = xmlmap.attribute_column("/".join(parts) + "@" + attribute, kind)
        offset = names[1] if kind == "ts" else None
        if len(parts) == 1 and parts[0] in DFL_EVENT_TYPE_PREFIX:
            contract = dfl_event_column(parts[0], attribute)
            type_level.append(_DflColumn(names[0], contract, _FORM_OF_KIND[kind], offset))
        elif len(parts) == 2 and parts[1] in DFL_NESTED_PREFIX:
            contract = dfl_event_column(parts[0], attribute, nested=parts[1])
            nested_level.append(_DflColumn(names[0], contract, _FORM_OF_KIND[kind], offset))
    return tuple(type_level), tuple(nested_level)


def _in_form(rows: Any, source: str, form: _Form, offset: str | None = None) -> Any:
    """The column `source` of `rows` in the value form `form` (rule 7). A null stays a null."""
    value = rows[source]
    if form == "as_is":
        return value
    if form == "metres":
        return value.astype("float64") / 1000.0
    if form == "utc_time":
        return pd.to_datetime(value, utc=True)
    if form == "int_text":
        return _integer_text(value)
    if form == "bool_text":
        return _text_or_none(value.astype("boolean").map({True: "true", False: "false"}))
    if form == "float_text":
        return _text_or_none(value.astype("float64").map(_decimal_text, na_action="ignore"))
    return _timestamp_text(value, rows[offset if offset is not None else f"{source}_utc_offset_min"])


def _decimal_text(number: float) -> str:
    """The shortest decimal text that gives the same float64. The v2 parser accepts a decimal number only when a
    float64 holds it exactly, so this text names the number of the source."""
    return repr(float(number))


def _text_or_none(text: Any) -> Any:
    """`text` as an object column of strings, with None for a null."""
    plain: Any = text.astype("object")
    return plain.where(plain.notna(), None)


def _timestamp_text(instants: Any, offsets: Any) -> Any:
    """Timestamps as the text of the source: the ISO 8601 local time with milliseconds and the UTC offset, made again
    from the instant and the offset in minutes that the v2 parser kept (`parsers/xmlmap`). A null instant is None; an
    instant with no offset cannot give its text and raises."""
    utc: Any = pd.to_datetime(instants, utc=True)
    texts: list[str | None] = []
    for instant, offset in zip(utc.tolist(), offsets.tolist(), strict=True):
        if pd.isna(instant):
            texts.append(None)
            continue
        if pd.isna(offset):
            raise ValueError(f"an idsse timestamp ({instant}) has no UTC offset: its source text cannot be made again")
        minutes = int(offset)
        local = instant.to_pydatetime().replace(tzinfo=None) + timedelta(minutes=minutes)
        sign, (hours, rest) = ("-" if minutes < 0 else "+"), divmod(abs(minutes), 60)
        texts.append(f"{local:%Y-%m-%dT%H:%M:%S}.{local.microsecond // 1000:03d}{sign}{hours:02d}:{rest:02d}")
    return pd.Series(texts, index=instants.index, dtype="object")


def _idsse_contract_events(events: pd.DataFrame) -> pd.DataFrame:
    """The v2 `idsse_events` rows in document order, under the names and in the value forms of the silly-kicks
    parser's bronze (rules 1 to 7), with `event_time` as a timezone-aware UTC series and the KickOff actor columns of
    the contract. PURE."""
    type_level, nested_level = _idsse_columns_by_level()
    mapped = (*type_level, *nested_level)
    needed = {
        "event_index",
        "event_type",
        "native_match_id",
        *_IDSSE_EVENT_LEVEL,
        "calculated_timestamp_utc_offset_min",
        *(column.source for column in mapped),
        *(column.offset for column in mapped if column.offset is not None),
        *_IDSSE_SHOT_OUTCOMES,
        *_IDSSE_KICKOFF_PLAY,
    }
    absent = sorted(needed - set(events.columns))
    if absent:
        # the v2 parser writes every column of its field table for every match, so another field table wrote this one
        raise ValueError(f"idsse_events has no column {absent[0]!r} ({len(absent)} of the field table are absent)")
    ordered: Any = events.sort_values("event_index", kind="stable").reset_index(drop=True)
    columns: dict[str, Any] = {
        "event_index": ordered["event_index"],
        "event_type": ordered["event_type"],
        "match_id": ordered["native_match_id"],  # the bare match id that the converter requires
    }
    for source, (contract, form) in _IDSSE_EVENT_LEVEL.items():
        columns[contract] = _in_form(ordered, source, form)
    for level in (type_level, nested_level):  # the type level first: the nested value wins (rule 5)
        for column in level:
            value = _in_form(ordered, column.source, column.form, column.offset)
            held = columns.get(column.contract)
            columns[column.contract] = value if held is None else value.where(value.notna(), held)
    is_shot = ordered["event_type"] == "ShotAtGoal"
    outcome: Any = pd.Series([None] * len(ordered), dtype="object")
    for presence, name in _IDSSE_SHOT_OUTCOMES.items():
        outcome = outcome.mask(is_shot & ordered[presence].astype("boolean").fillna(False).astype(bool), name)
    columns["shot_outcome_type"] = outcome
    play_present, first_play_player, own_player = dfl_actor_columns("KickOff")
    has_play, play_player = _IDSSE_KICKOFF_PLAY
    columns[play_present] = ordered[has_play].astype("boolean").fillna(False).astype(bool)
    columns[first_play_player] = ordered[play_player]  # v2 holds at most one Play, so it is the first
    if own_player not in columns:  # the v2 field table has no KickOff@Player: the source never has it
        columns[own_player] = pd.Series([None] * len(ordered), dtype="object")
    return pd.DataFrame(columns)


def _idsse_match_info(match_information: pd.DataFrame, teams: pd.DataFrame, persons: pd.DataFrame) -> MatchInfo:
    """The silly-kicks `MatchInfo` of one match from the v2 metadata bronze, as its own parser reads it
    (`_parse_teams`): the home and the guest team by `role`, the players by side, the keepers by position `TW`."""
    if len(match_information) != 1:
        raise ValueError(f"idsse_match_information has {len(match_information)} rows for the match; one is needed")
    row: Any = match_information.iloc[0]
    by_role = {str(role): str(team) for role, team in zip(teams["role"], teams["team_id"], strict=True)}
    if "home" not in by_role or "guest" not in by_role:
        raise ValueError(f"idsse_teams has no home or no guest team for the match (roles: {sorted(by_role)})")
    home, away = by_role["home"], by_role["guest"]
    side = {home: "home", away: "away"}
    players: Any = persons[persons["person_kind"] == "player"]
    return MatchInfo(
        home_team_id=home,
        away_team_id=away,
        player_team_map={
            str(person): side[str(team)]
            for person, team in zip(players["person_id"], players["team_id"], strict=True)
            if str(team) in side
        },
        gk_player_ids=frozenset(str(p) for p in players.loc[players["playing_position"] == "TW", "person_id"]),
        competition_id=_text_or_empty(row["general_competition_id"]),
        season_id=_text_or_empty(row["general_season_id"]),
        pitch_x=_metres_or_none(row["environment_pitch_x_mm"]),
        pitch_y=_metres_or_none(row["environment_pitch_y_mm"]),
    )


def _integer_text(integers: Any) -> Any:
    """An integer column as the text of each integer, with None for a null. The silly-kicks parser passes the event id
    through as the text of the attribute, and the converter joins a suffix to it for a synthesized action: an integer
    would give `original_event_id` two types in one column. DuckDB gives a nullable integer column as float64; the
    nullable integer type keeps the text free of a decimal point."""
    text: Any = integers.astype("Int64").astype("string").astype("object")
    return text.where(text.notna(), None)


def _text_or_empty(value: Any) -> str:
    return "" if value is None or pd.isna(value) else str(value)


def _metres_or_none(millimetres: Any) -> float | None:
    return None if millimetres is None or pd.isna(millimetres) else float(millimetres) / 1000.0


def _idsse_completed_events(events: pd.DataFrame, match_info: MatchInfo) -> tuple[pd.DataFrame, DflPeriodReport]:
    """The contract events with the period, the time, the actor and the team that `complete_dfl_event_bronze` adds,
    less the rows without a period (the silly-kicks parser drops them too). The report says how many rows had no
    period and why."""
    completed, report = complete_dfl_event_bronze(_idsse_contract_events(events), match_info)
    kept: Any = completed[completed["period"].notna()]
    return kept, report


def _count_period_report(visit: Visit, card: str, report: DflPeriodReport) -> None:
    """The rows that got no period, as item counts of the visit (telemetry spec B4): a row before the kickoff is left
    out by design; a row whose time cannot be read or compared is a row that the card could not use."""
    visit.count(card, "excluded", "pre_kickoff", int(report.n_pre_kickoff))
    visit.count(card, "rejected", "unparseable_time", int(report.n_unparseable_time))
    visit.count(card, "rejected", "incomparable_time", int(report.n_incomparable_time))


def _idsse_actions(
    completed: pd.DataFrame, *, home_team_start_left: bool, home_team_start_left_extratime: bool | None
) -> tuple[pd.DataFrame, ConversionReport]:
    """The validated SPADL actions of the completed events, with the converter's report. The `team` column of the
    chain holds the side labels `home` and `away`, so the home team of the converter is `"home"`."""
    actions, report = _sportec_spadl.convert_to_actions(
        shape_events_to_native(completed),
        "home",
        home_team_start_left=home_team_start_left,
        home_team_start_left_extratime=home_team_start_left_extratime,
    )
    _validate_spadl_native_ids(actions)
    return actions, report


def _idsse_actions_df(
    events: pd.DataFrame,
    match_information: pd.DataFrame,
    teams: pd.DataFrame,
    persons: pd.DataFrame,
    *,
    home_team_start_left: bool,
    home_team_start_left_extratime: bool | None = None,
) -> tuple[pd.DataFrame, ConversionReport]:
    """The validated SPADL actions (DFL-native player ids, the team as a side label) for one match (PURE), with the
    converter's report: the whole chain of telemetry spec A4, steps 1 to 7."""
    completed, _periods = _idsse_completed_events(events, _idsse_match_info(match_information, teams, persons))
    return _idsse_actions(
        completed,
        home_team_start_left=home_team_start_left,
        home_team_start_left_extratime=home_team_start_left_extratime,
    )


def idsse_spadl_actions(
    events: pd.DataFrame,
    match_information: pd.DataFrame,
    teams: pd.DataFrame,
    persons: pd.DataFrame,
    *,
    home_team_start_left: bool,
    home_team_start_left_extratime: bool | None = None,
) -> pa.Table:
    """Convert an idsse match's event and metadata bronze to validated SPADL actions (PURE; no catalog)."""
    actions, _report = _idsse_actions_df(
        events,
        match_information,
        teams,
        persons,
        home_team_start_left=home_team_start_left,
        home_team_start_left_extratime=home_team_start_left_extratime,
    )
    return pa.Table.from_pandas(actions, preserve_index=False)


def _idsse_team_ids(actions: pd.DataFrame, match_info: MatchInfo) -> pd.DataFrame:
    """The actions with the team as the DFL club id, not the side label that the converter gives. A side that is not
    `home` or `away` has no club."""
    acts: Any = actions
    clubs = {"home": match_info.home_team_id, "away": match_info.away_team_id}
    return acts.assign(team_id=acts["team_id"].map(clubs))


@dataclass(frozen=True)
class Pointers:
    """The canonical pointers of one match's own match, player and team surrogate keys (`record_key` ->
    `canonical_key`). A key with no pointer resolves to itself. A step reads them through its declared `pointers`
    read (`_pointer_read`), so the skip key covers exactly the pointers the output uses, and a pointer of another
    match never re-computes this one."""

    match: Mapping[int, int]
    player: Mapping[int, int]
    team: Mapping[int, int]

    @classmethod
    def of(cls, frame: pd.DataFrame) -> Pointers:
        by: dict[str, dict[int, int]] = {"match": {}, "player": {}, "team": {}}
        for entity, record, canonical in zip(frame["entity"], frame["record_key"], frame["canonical_key"], strict=True):
            by[str(entity)][int(record)] = int(canonical)
        return cls(match=by["match"], player=by["player"], team=by["team"])

    def match_key(self, match_key: int) -> int:
        """The canonical key of the surrogate `match_key`. The actions must carry the SAME `canonical_match_key` the
        tracking views carry, so a match that clusters cross-provider joins `fct_match_params`/`fct_tracking_frames`."""
        return self.match.get(match_key, match_key)


def _native_to_canonical(
    events: pd.DataFrame, native_col: str, key_col: str, canonical: Mapping[int, int]
) -> dict[int, int]:
    """Map a provider-native id (e.g. game_events_player_id) to its canonical key via the event's surrogate key column
    (`key_col`); a surrogate with no pointer stays itself."""
    pairs: Any = events[[native_col, key_col]].dropna().drop_duplicates()
    return {
        int(native): canonical.get(int(key), int(key))
        for native, key in zip(pairs[native_col], pairs[key_col], strict=True)
    }


def _string_canonical_map(
    provider: Provider, ids: Any, native_fn: Any, key_fn: Any, canonical: Mapping[int, int]
) -> dict[str, int]:
    """Map a provider-native id STRING (e.g. idsse 'DFL-OBJ-1', a skillcorner numeric id) to its canonical key: compute
    the surrogate key from the string (`key_fn(provider, native_fn(id))`), then resolve it through `canonical` (a
    surrogate with no pointer stays itself). The converters emit native ids only, so the surrogate is computed here."""
    unique = {str(v) for v in ids if v is not None and not pd.isna(v)}
    out: dict[str, int] = {}
    for sid in unique:
        surrogate = key_fn(provider, native_fn(sid))
        if surrogate is None:
            continue
        key = int(surrogate)
        out[sid] = canonical.get(key, key)
    return out


def _canonical_keys(native: Any, canonical: Mapping[Any, int], entity: str, canonical_match_key: int) -> pa.Int64Array:
    """The canonical int64 key of each native id, built as Python ints, never through a float column.

    `Series.map(dict)` returns float64 when a native id is null (a gradientsports null-actor action), and float64
    rounds a 64-bit key: the 2026-11-08 Mac lake had every GS action key rounded, so no action matched a frame or a
    dim row. A null native id stays a null key. A non-null native id with no canonical key raises (owner 2026-11-08:
    an orphan key fails the match, it is never written)."""
    keys: list[int | None] = []
    missing: set[Any] = set()
    for value in native:
        if value is None or pd.isna(value):
            keys.append(None)
            continue
        key = canonical.get(value)
        if key is None:
            missing.add(value)
        keys.append(key)
    if missing:
        raise ValueError(
            f"no canonical {entity} key for native id(s) {sorted(missing, key=str)[:10]} in match {canonical_match_key}"
        )
    return pa.array(keys, pa.int64())


def _canonical_table(
    actions: pd.DataFrame, canonical_match_key: int, players: Mapping[Any, int], teams: Mapping[Any, int]
) -> pa.Table:
    """The provider-native SPADL actions reshaped into the canonical-keyed `SPADL_ACTIONS_SCHEMA`."""
    acts: Any = actions
    n = len(acts)
    return pa.table(
        {
            "canonical_match_key": pa.array([canonical_match_key] * n, pa.int64()),
            "period_id": pa.array(acts["period_id"], pa.int32()),
            "action_id": pa.array(acts["action_id"], pa.int32()),
            "original_event_id": pa.array(acts["original_event_id"].astype("string"), pa.string()),
            "canonical_player_key": _canonical_keys(acts["player_id"], players, "player", canonical_match_key),
            "canonical_team_key": _canonical_keys(acts["team_id"], teams, "team", canonical_match_key),
            "time_seconds": pa.array(acts["time_seconds"], pa.float64()),
            "start_x": pa.array(acts["start_x"], pa.float64()),
            "start_y": pa.array(acts["start_y"], pa.float64()),
            "end_x": pa.array(acts["end_x"], pa.float64()),
            "end_y": pa.array(acts["end_y"], pa.float64()),
            "type_id": pa.array(acts["type_id"], pa.int32()),
            "result_id": pa.array(acts["result_id"], pa.int32()),
            "bodypart_id": pa.array(acts["bodypart_id"], pa.int32()),
            # copied as the converter gave it: v2 derives no value (telemetry spec A4)
            "cross_native": pa.array(acts["cross_native"].astype("boolean"), pa.bool_(), from_pandas=True),
        },
        schema=SPADL_ACTIONS_SCHEMA,
    )


def _canonicalize_gradientsports(
    actions: pd.DataFrame, events: pd.DataFrame, pointers: Pointers, match_key: int
) -> pa.Table:
    """Reshape GS-native SPADL actions into the canonical-keyed `SPADL_ACTIONS_SCHEMA` (match + player + team)."""
    players = _native_to_canonical(events, "game_events_player_id", "player_key", pointers.player)
    teams = _native_to_canonical(events, "game_events_team_id", "team_key", pointers.team)
    return _canonical_table(actions, pointers.match_key(match_key), players, teams)


def _canonicalize_statsbomb(
    actions: pd.DataFrame, events: pd.DataFrame, pointers: Pointers, match_key: int
) -> pa.Table:
    """Reshape statsbomb-native SPADL actions into the canonical-keyed `SPADL_ACTIONS_SCHEMA` (match + player + team).
    statsbomb ids are numeric and the event bronze carries `player_key`/`team_key` surrogate columns, so the
    native->canonical map goes through `_native_to_canonical` (the gradientsports path), NOT `_string_canonical_map`
    (whose `str(id)` would raise in `_positive_int`)."""
    players = _native_to_canonical(events, "player_id", "player_key", pointers.player)
    teams = _native_to_canonical(events, "team_id", "team_key", pointers.team)
    return _canonical_table(actions, pointers.match_key(match_key), players, teams)


def _canonicalize_wyscout(actions: pd.DataFrame, events: pd.DataFrame, pointers: Pointers, match_key: int) -> pa.Table:
    """Reshape wyscout-native SPADL actions into the canonical-keyed `SPADL_ACTIONS_SCHEMA` (match + player + team).
    wyscout ids are numeric and the event bronze carries `player_key`/`team_key` surrogate columns, so native->canonical
    goes through `_native_to_canonical` (the gradientsports path), NOT `_string_canonical_map`."""
    players = _native_to_canonical(events, "player_id", "player_key", pointers.player)
    teams = _native_to_canonical(events, "team_id", "team_key", pointers.team)
    return _canonical_table(actions, pointers.match_key(match_key), players, teams)


def _is_blank_text(value: object) -> bool:
    return isinstance(value, str) and not value.strip()


def _no_player_as_null(player_ids: Any) -> Any:
    """The idsse player ids with a null for an action that has no player. A DFL set piece can have no player (seen
    on the Mac lake on 2026-11-25: seven ThrowIn and FreeKick events in four of the seven idsse matches). silly-kicks
    gives such an action the empty string as its player id, in the contract path and in its own parser path. The
    empty string is not a DFL id, so the key rule would fail the whole match on it."""
    ids: Any = player_ids.astype("object")
    return ids.mask(ids.map(_is_blank_text), None)


def _canonicalize_idsse(actions: pd.DataFrame, pointers: Pointers, match_key: int) -> pa.Table:
    """Reshape idsse DFL-native SPADL actions into the canonical-keyed `SPADL_ACTIONS_SCHEMA` (match/player/team).
    An action with no player gets a null player key (`_no_player_as_null`), as a Gradient Sports action with no actor
    does. A player id that is not empty and has no canonical key still fails the match."""
    acts: Any = actions.assign(player_id=_no_player_as_null(actions["player_id"]))
    players = _string_canonical_map("idsse", acts["player_id"], idsse_native_player_id, player_key, pointers.player)
    teams = _string_canonical_map("idsse", acts["team_id"], idsse_native_team_id, team_key, pointers.team)
    return _canonical_table(acts, pointers.match_key(match_key), players, teams)


def _canonicalize_skillcorner(actions: pd.DataFrame, pointers: Pointers, match_key: int) -> pa.Table:
    """Reshape skillcorner-native SPADL actions into the canonical-keyed `SPADL_ACTIONS_SCHEMA` (match/player/team)."""
    acts: Any = actions
    players = _string_canonical_map(
        "skillcorner", acts["player_id"], skillcorner_native_player_id, player_key, pointers.player
    )
    teams = _string_canonical_map("skillcorner", acts["team_id"], skillcorner_native_team_id, team_key, pointers.team)
    return _canonical_table(actions, pointers.match_key(match_key), players, teams)


# The statsbomb tables that carry a match's home team, a provider fact on each tier: the owner (pining) tier's
# per-match `metadata` artifact, and the public open-data `matches` listing. A tier writes only its own table.
_STATSBOMB_HOME_TEAM_SOURCES: Final = ("statsbomb_match_metadata", "statsbomb_matches")


def _statsbomb_home_team_id(sources: Mapping[str, Sequence[tuple[Any, ...]] | None], match_key: int) -> int:
    """The match's statsbomb `home_team_id` from the rows of every source table (`None`: the lake has no such table).
    Strict: two different non-null values (the sources disagree) or no value at all raise `ValueError`; nothing is
    defaulted."""
    found: dict[str, set[int]] = {}
    for table in _STATSBOMB_HOME_TEAM_SOURCES:
        values = {int(row[0]) for row in sources.get(table) or () if row[0] is not None}
        if values:
            found[table] = values
    values = set[int]().union(*found.values())
    if not values:
        raise ValueError(
            f"no statsbomb home_team_id for match {match_key} in {' or '.join(_STATSBOMB_HOME_TEAM_SOURCES)}"
        )
    if len(values) > 1:
        raise ValueError(f"statsbomb home_team_id sources disagree for match {match_key}: {found}")
    return values.pop()


# skillcorner dynamic-events coordinate columns the converter reads in centred METRES; the v2 bronze stores the exact
# `*_mm` variant, so the adapter adds the metre column from `<base>_mm / 1000`.
_SKILLCORNER_MM_COORDS: tuple[str, ...] = (
    "x_start",
    "y_start",
    "x_end",
    "y_end",
    "player_targeted_x_reception",
    "player_targeted_y_reception",
)


def _sk_clock_text(milliseconds: Any) -> list[str | None]:
    """int64 milliseconds -> the converter's broadcast-clock text `M:SS.sss`. A null (a row with no such time) stays
    None. One function for `time_start` and `time_end`, so the two cannot differ."""
    secs = milliseconds.astype("float64") / 1000.0
    minutes = secs // 60
    rem = secs - minutes * 60
    return [f"{int(m)}:{r:.3f}" if pd.notna(m) else None for m, r in zip(minutes, rem, strict=True)]


def _skillcorner_spadl_input(events: pd.DataFrame) -> pd.DataFrame:
    """Shape the v2 `skillcorner_dynamic_events` bronze into the `silly_kicks.spadl.skillcorner` converter input.

    The converter consumes the raw dynamic-events columns (`event_type`, `player_id`, `team_id`, `period`, `time_start`
    and `time_end`, the continuous broadcast clock it parses to period-relative seconds, and the pass/shot qualifier
    columns) plus
    centred-metre coordinates. The v2 bronze keeps those raw columns as-is and stores coords as exact `*_mm`, so the
    adapter adds the metre coord columns and passes the rest through (the converter selects what it needs; spec D9)."""
    out: Any = events.copy()
    for base in _SKILLCORNER_MM_COORDS:
        mm = f"{base}_mm"
        if mm in out.columns:
            out[base] = (out[mm] / 1000.0).astype("float64")
    # The converter parses `time_start` and `time_end` as broadcast-clock STRINGS (`.str.split(":")`); bronze stores
    # them as int64 milliseconds on every write path (ADR-018). `time_end` (with `x_end` and `y_end`) places a native
    # row at the kick (silly-kicks 4.144.0, ADR-133).
    for clock in ("time_start", "time_end"):
        if f"{clock}_ms" in out.columns:
            out[clock] = _sk_clock_text(out[f"{clock}_ms"])
    return out


def _skillcorner_actions_df(
    events: pd.DataFrame, match_metadata: dict[str, Any]
) -> tuple[pd.DataFrame, ConversionReport]:
    """The validated SPADL actions (skillcorner-native ids) for one match (PURE). The skillcorner converter already
    carries `original_event_id` in its canonical schema, so `preserve_native` is left off (passing it raises on the
    overlapping column)."""
    spadl_input = _skillcorner_spadl_input(events)
    actions, report = _sk_spadl.convert_to_actions(spadl_input, match_metadata)
    _validate_spadl_native_ids(actions)
    return actions, report


def skillcorner_spadl_actions(events: pd.DataFrame, match_metadata: dict[str, Any]) -> pa.Table:
    """Convert a skillcorner match's dynamic-events bronze to validated SPADL actions (PURE; no catalog)."""
    actions, _report = _skillcorner_actions_df(events, match_metadata)
    return pa.Table.from_pandas(actions, preserve_index=False)


# The statsbomb converter's `_flatten_extra` reads these nested `extra` paths; v2 flattened each into a typed column
# (parsers/statsbomb.py `_TYPE_OBJECTS`). The adapter rebuilds exactly these paths so `convert_to_actions` dispatches
# every mapped event type — a missing path silently drops that type's qualifier. Dotted path -> v2 flat column.
_STATSBOMB_EXTRA_PATHS: dict[str, str] = {
    "pass.type.name": "pass_type_name",
    "pass.height.name": "pass_height_name",
    "pass.cross": "pass_cross",
    "pass.outcome.name": "pass_outcome_name",
    "pass.body_part.name": "pass_body_part_name",
    "pass.end_location": "pass_end_location",
    "shot.type.name": "shot_type_name",
    "shot.outcome.name": "shot_outcome_name",
    "shot.body_part.name": "shot_body_part_name",
    "shot.end_location": "shot_end_location",
    "dribble.outcome.name": "dribble_outcome_name",
    "goalkeeper.type.name": "goalkeeper_type_name",
    "goalkeeper.outcome.name": "goalkeeper_outcome_name",
    "goalkeeper.body_part.name": "goalkeeper_body_part_name",
    "foul_committed.card.name": "foul_committed_card_name",
    "duel.type.name": "duel_type_name",
    "duel.outcome.name": "duel_outcome_name",
    "interception.outcome.name": "interception_outcome_name",
    "clearance.body_part.name": "clearance_body_part_name",
    "carry.end_location": "carry_end_location",
    "related_events": "related_events",
    "block.offensive": "block_offensive",
}


def _is_na_scalar(value: Any) -> bool:
    """True for a scalar null (NaN / None / pd.NA); False for a list/array (a coordinate pair is never a null leaf)."""
    return value is None or (np.isscalar(value) and bool(pd.isna(value)))


def _set_nested(target: dict[str, Any], keys: list[str], value: Any) -> None:
    node = target
    for key in keys[:-1]:
        node = node.setdefault(key, {})
    node[keys[-1]] = value


def _statsbomb_extra(events: pd.DataFrame) -> list[dict[str, Any]]:
    """Rebuild the converter's nested `extra` dict per row from v2's flat statsbomb columns (reverse of the parser's
    `_TYPE_OBJECTS` flattening). An absent flat column, or a scalar null, becomes a null leaf."""
    columns = {
        column: (events[column].tolist() if column in events.columns else [None] * len(events))
        for column in set(_STATSBOMB_EXTRA_PATHS.values())
    }
    rebuilt: list[dict[str, Any]] = []
    for i in range(len(events)):
        extra: dict[str, Any] = {}
        for dotted, column in _STATSBOMB_EXTRA_PATHS.items():
            value = columns[column][i]
            _set_nested(extra, dotted.split("."), None if _is_na_scalar(value) else value)
        rebuilt.append(extra)
    return rebuilt


def _statsbomb_spadl_input(events: pd.DataFrame) -> pd.DataFrame:
    """Shape v2 `statsbomb_events` bronze into the `silly_kicks.spadl.statsbomb` converter input (spec D9 amendment).

    The converter reads a single nested `extra` dict (pass/shot/dribble/goalkeeper/foul/duel/interception/clearance/
    carry/related_events/block) that v2 flattened into typed columns — the adapter rebuilds it (`_statsbomb_extra`).
    `timestamp` is built from bronze `timestamp_ms` (int64 milliseconds, ADR-018) as a Timedelta with an EXPLICIT unit
    (the converter does `pd.to_timedelta(timestamp).dt.total_seconds()`, and an int64 without `unit=` reads as
    nanoseconds — a silent 10^6 error). GK actions are
    marked natively by the `Goal Keeper` type (the converter's `goalkeeper_ids` is a documented no-op for StatsBomb)."""
    out: Any = events
    return pd.DataFrame(
        {
            "game_id": out["match_key"],
            "event_id": out["event_id"].astype("string"),
            "period_id": out["period"],
            "timestamp": pd.to_timedelta(out["timestamp_ms"], unit="ms"),
            "team_id": out["team_id"],
            "player_id": out["player_id"],
            "type_name": out["type_name"].astype("string"),
            "location": out["location"],
            "extra": pd.Series(_statsbomb_extra(events), index=events.index, dtype="object"),
        }
    )


def _statsbomb_actions_df(events: pd.DataFrame, home_team_id: object) -> tuple[pd.DataFrame, ConversionReport]:
    """The validated SPADL actions (statsbomb-native ids) for one match (PURE). The converter carries
    `original_event_id`/`game_id`/`period_id` in its output, so `preserve_native` is left off."""
    spadl_input = _statsbomb_spadl_input(events)
    actions, report = _sb_spadl.convert_to_actions(spadl_input, cast("Any", home_team_id))
    _validate_spadl_native_ids(actions)
    return actions, report


def statsbomb_spadl_actions(events: pd.DataFrame, home_team_id: object) -> pa.Table:
    """Convert a statsbomb match's flattened event bronze to validated SPADL actions (PURE; no catalog)."""
    actions, _report = _statsbomb_actions_df(events, home_team_id)
    return pa.Table.from_pandas(actions, preserve_index=False)


#: Wyscout `matchPeriod` codes -> SPADL integer period_id (1H/2H regulation, E1/E2 extra time, P penalties).
_WS_PERIOD_IDS: dict[str, int] = {"1H": 1, "2H": 2, "E1": 3, "E2": 4, "P": 5}


def _ws_dict_list(cell: Any, keys: tuple[str, ...]) -> list[dict[str, Any]]:
    """Normalise a DuckLake `list<struct>` cell (positions / tags) to a Python list of PLAIN dicts with int values. The
    encrypted-lake `.df()` read can surface the list as a numpy array of dict-likes; the wyscout converter checks
    `isinstance(p, list)` and `isinstance(p[0], dict)`, so a numpy array would be silently treated as empty (the
    skillcorner-timedelta class of trap)."""
    if cell is None:
        return []
    return [{key: (None if item[key] is None else int(item[key])) for key in keys} for item in cell]


def _wyscout_spadl_input(events: pd.DataFrame) -> pd.DataFrame:
    """Shape v2 `wyscout_events` bronze into the `silly_kicks.spadl.wyscout` converter input (spec D9 amendment).

    v2 keeps `positions` (`list<struct(x,y)>`) and `tags` (`list<struct(id)>`) NESTED, so they pass through —
    normalised to Python lists of plain dicts (`_ws_dict_list`). Column remapping: v2 `id` is the unique event id
    (-> `event_id` -> `original_event_id`); v2 `event_id` is the Wyscout TYPE id (-> `type_id`); `sub_event_id` is text
    ("" for no subtype -> `subtype_id` 0, matching the converter's take-on sentinel); `match_period` -> integer
    `period_id`; `event_sec` seconds -> `milliseconds`."""
    out: Any = events
    # pandas' to_numeric stub types a Series input's result as a scalar union; pin it so `.fillna` type-checks.
    subtype: Any = pd.to_numeric(out["sub_event_id"], errors="coerce")
    return pd.DataFrame(
        {
            "game_id": out["match_id"],
            "event_id": out["id"],
            "period_id": out["match_period"].map(_WS_PERIOD_IDS).astype("int64"),
            "milliseconds": (out["event_sec"] * 1000.0).astype("float64"),
            "team_id": out["team_id"],
            "player_id": out["player_id"],
            "type_id": out["event_id"].astype("int64"),
            "subtype_id": subtype.fillna(0).astype("int64"),
            "positions": pd.Series(
                [_ws_dict_list(cell, ("x", "y")) for cell in out["positions"]], index=events.index, dtype="object"
            ),
            "tags": pd.Series(
                [_ws_dict_list(cell, ("id",)) for cell in out["tags"]], index=events.index, dtype="object"
            ),
        }
    )


def _wyscout_actions_df(
    events: pd.DataFrame, home_team_id: object, goalkeeper_ids: set[int] | None = None
) -> tuple[pd.DataFrame, ConversionReport]:
    """The validated SPADL actions (wyscout-native ids) for one match (PURE). The converter carries
    `original_event_id`/`game_id`/`period_id` in its output. `goalkeeper_ids` only reclassifies aerial duels by known
    keepers to `keeper_claim`; None this cycle (wyscout is events-only, no roster-GK wiring — spec D9 note)."""
    spadl_input = _wyscout_spadl_input(events)
    actions, report = _ws_spadl.convert_to_actions(spadl_input, cast("Any", home_team_id), goalkeeper_ids)
    _validate_spadl_native_ids(actions)
    return actions, report


def wyscout_spadl_actions(
    events: pd.DataFrame, home_team_id: object, goalkeeper_ids: set[int] | None = None
) -> pa.Table:
    """Convert a wyscout match's flattened event bronze to validated SPADL actions (PURE; no catalog)."""
    actions, _report = _wyscout_actions_df(events, home_team_id, goalkeeper_ids)
    return pa.Table.from_pandas(actions, preserve_index=False)


# --- the SPADL steps: declared reads, an exact skip key, one driver -------------------------------------------------


@dataclass(frozen=True)
class SpadlRead(InputRead):
    """One declared per-match read of a SPADL step (one `?` parameter: the provider surrogate `match_key`).

    `fetch` is how the driver hands the rows to the converter: `df` a DataFrame, `one` the first row tuple (or None),
    `all` the row tuples. `optional_table` names a table a lake may not have (a tier that never wrote it): when it is
    absent, the read is not run, its key part is `absent`, and the converter gets `None`."""

    fetch: Literal["df", "one", "all"] = "df"
    optional_table: str | None = None


def _read(name: str, sql: str, *, fetch: Literal["df", "one", "all"] = "df", optional: str | None = None) -> SpadlRead:
    return SpadlRead(name, sql, with_provider=False, fetch=fetch, optional_table=optional)


def _match_keys_sql(column: str, table: str) -> str:
    """A SELECT of one surrogate-key column of the match's rows of `table` (over the `k` parameter CTE)."""
    return f"SELECT e.{column} FROM lake.main.{table} AS e, k WHERE e.match_key = k.mk"  # noqa: S608 - constant names


def _pointer_read(*, player_keys: str, team_keys: str) -> SpadlRead:
    """The canonical pointers of the match itself and of its own player and team surrogate keys (`Pointers.of`)."""
    return _read(
        "pointers",
        "WITH k AS (SELECT CAST(? AS BIGINT) AS mk) "  # noqa: S608 - the subqueries are this module's constant SQL
        "SELECT p.entity, p.record_key, p.canonical_key FROM lake.main.ops_canonical_pointers AS p "
        "WHERE (p.entity = 'match' AND p.record_key = (SELECT mk FROM k)) "
        f"OR (p.entity = 'player' AND p.record_key IN ({player_keys})) "
        f"OR (p.entity = 'team' AND p.record_key IN ({team_keys}))",
    )


def _event_pointer_read(events_table: str) -> SpadlRead:
    """The pointer read of a provider whose event bronze carries `player_key`/`team_key` surrogate columns."""
    return _pointer_read(
        player_keys=_match_keys_sql("player_key", events_table), team_keys=_match_keys_sql("team_key", events_table)
    )


#: Inputs of one match, by read name (see `SpadlRead.fetch`).
SpadlInputs = Mapping[str, Any]


def _frame(inputs: SpadlInputs, name: str) -> pd.DataFrame:
    frame: Any = inputs[name]
    return cast("pd.DataFrame", frame)


def _convert_gradientsports(inputs: SpadlInputs, match_key: int, visit: Visit) -> pa.Table | None:
    events = _frame(inputs, "gradientsports_events")
    mrow = inputs["gradientsports_matches"]
    if mrow is None:
        raise ValueError(f"no gradientsports_matches row for match {match_key}")
    extratime = None if mrow[2] is None else bool(mrow[2])
    actions, report = _gradientsports_actions_df(
        events,
        _frame(inputs, "gradientsports_event_objects"),
        home_team_id=mrow[0],
        home_team_start_left=bool(mrow[1]),
        home_team_start_left_extratime=extratime,
    )
    _count_report(visit, "spadl_actions:gradientsports", report)
    if len(actions) == 0:
        return None
    return _canonicalize_gradientsports(actions, events, Pointers.of(_frame(inputs, "pointers")), match_key)


def _convert_statsbomb(inputs: SpadlInputs, match_key: int, visit: Visit) -> pa.Table | None:
    events = _frame(inputs, "statsbomb_events")
    sources = {table: inputs[table] for table in _STATSBOMB_HOME_TEAM_SOURCES}
    actions, report = _statsbomb_actions_df(events, home_team_id=_statsbomb_home_team_id(sources, match_key))
    _count_report(visit, "spadl_actions:statsbomb", report)
    if len(actions) == 0:
        return None
    return _canonicalize_statsbomb(actions, events, Pointers.of(_frame(inputs, "pointers")), match_key)


def _convert_wyscout(inputs: SpadlInputs, match_key: int, visit: Visit) -> pa.Table | None:
    events = _frame(inputs, "wyscout_events")
    mrow = inputs["wyscout_match_teams"]
    if mrow is None or mrow[0] is None:
        raise ValueError(f"no wyscout_match_teams home side for match {match_key}")
    actions, report = _wyscout_actions_df(events, home_team_id=int(mrow[0]))
    _count_report(visit, "spadl_actions:wyscout", report)
    if len(actions) == 0:
        return None
    return _canonicalize_wyscout(actions, events, Pointers.of(_frame(inputs, "pointers")), match_key)


def _convert_idsse(inputs: SpadlInputs, match_key: int, visit: Visit) -> pa.Table | None:
    events = _frame(inputs, "idsse_events")
    info = _idsse_match_info(
        _frame(inputs, "idsse_match_information"), _frame(inputs, "idsse_teams"), _frame(inputs, "idsse_persons")
    )
    prow = inputs["fct_match_params"]
    if prow is None or prow[0] is None:
        raise ValueError(f"no fct_match_params.home_team_start_left for idsse match {match_key}")
    completed, periods = _idsse_completed_events(events, info)
    _count_period_report(visit, _IDSSE_CARD, periods)
    # the card read every event: the converter's report counts only the rows that have a period
    visit.count(_IDSSE_CARD, "input", "", len(events) - len(completed))
    actions, report = _idsse_actions(
        completed,
        home_team_start_left=bool(prow[0]),
        home_team_start_left_extratime=None if prow[1] is None else bool(prow[1]),
    )
    _count_report(visit, _IDSSE_CARD, report)
    if len(actions) == 0:
        return None
    return _canonicalize_idsse(_idsse_team_ids(actions, info), Pointers.of(_frame(inputs, "pointers")), match_key)


def _convert_skillcorner(inputs: SpadlInputs, match_key: int, visit: Visit) -> pa.Table | None:
    events = _frame(inputs, "skillcorner_dynamic_events")
    mrow = inputs["skillcorner_matches"]
    if mrow is None or mrow[0] is None or mrow[1] is None or mrow[2] is None:
        raise ValueError(f"no skillcorner_matches pitch/home-team metadata for match {match_key}")
    metadata: dict[str, Any] = {
        "pitch_length": float(mrow[0]),
        "pitch_width": float(mrow[1]),
        "home_team": {"id": str(mrow[2])},
    }
    actions, report = _skillcorner_actions_df(events, metadata)
    _count_skillcorner_report(visit, report)
    if len(actions) == 0:
        return None
    return _canonicalize_skillcorner(actions, Pointers.of(_frame(inputs, "pointers")), match_key)


def _table_present(conn: Any, table: str) -> bool:
    row = conn.execute(ik.TABLE_PRESENT_SQL, [table]).fetchone()
    return bool(row and row[0])


def _fetch(conn: Any, read: SpadlRead, match_key: int) -> Any:
    result = conn.execute(read.sql, [match_key])
    if read.fetch == "one":
        return result.fetchone()
    if read.fetch == "all":
        return result.fetchall()
    return result.df()


@dataclass(frozen=True)
class SpadlStep:
    """A `spadl_actions:<provider>` layer-1 ComputeStep (spec D9): the provider's events -> canonical SPADL actions.

    Per match, the step computes its exact input key BEFORE it reads any rows into Python (perf spec §7.4, the
    tracking-step key): the in-DuckDB hash of each declared read in `reads`, the code digest of `SPADL_CODE_MODULES`
    and the library versions. A match whose `spadl_actions` rows were written from that key is skipped (`DONE`).
    Otherwise the driver runs the same reads and hands their rows to `convert`; `convert` gets nothing else from the
    catalog, so the key covers every input by construction. The key is the rows' `_source_hash`."""

    name: str
    events_table: str
    reads: tuple[SpadlRead, ...]
    convert: Callable[[SpadlInputs, int, Visit], pa.Table | None]
    output_table: str = "spadl_actions"
    layer: int = 1
    input_select: str = "+fct_actions"

    @property
    def code_modules(self) -> Mapping[str, tuple[str, ...]]:
        """The step's name -> the modules whose code its skip key digests."""
        return {self.name: ik.SPADL_CODE_MODULES}

    def __call__(
        self,
        cat: WorkingCatalog,
        *,
        run_id: str,
        caps: ResourceCaps,
        now: Callable[[], datetime],
        error: ErrorSink,
        control: ComputeControl = UNBOUNDED,
    ) -> ComputeOutcome:
        conn = cat.conn
        # A run that did not ingest the provider has no event bronze: the step visits no match (registry contract).
        matches = (
            conn.execute(ik.spadl_discovery_sql(self.events_table)).fetchall()
            if _table_present(conn, self.events_table)
            else []
        )
        static = ik.static_part(ik.SPADL_CODE_MODULES)
        provider = self.name.split(":", 1)[1]

        def produce(row: Any, match_key: int, visit: Visit) -> MatchBronze | SkipReason:
            with visit.phase("check", self.name):
                present = {
                    r.name: r.optional_table is None or _table_present(conn, r.optional_table) for r in self.reads
                }
                hashes = [
                    (r.name, ik.read_content_hash(conn, r, match_key, provider) if present[r.name] else "absent")
                    for r in self.reads
                ]
                key = ik.combine_key(hashes, static)
                done = (
                    _table_present(conn, self.output_table)
                    and conn.execute(ik.SPADL_SKIP_SQL, [match_key, key]).fetchone() is not None
                )
            if done:
                return SkipReason.DONE
            with visit.phase("build", self.name):
                inputs = {r.name: _fetch(conn, r, match_key) if present[r.name] else None for r in self.reads}
            with visit.phase("score", self.name):
                arrow = self.convert(inputs, match_key, visit)
            if arrow is None or arrow.num_rows == 0:
                return SkipReason.EMPTY
            return MatchBronze(data=arrow, source_hash=key)

        return run_per_match_bronze(
            cat,
            step=self.name,
            output_table=self.output_table,
            schema=SPADL_ACTIONS_SCHEMA,
            matches=matches,
            match_key_of=lambda r: int(r[0]),
            produce=produce,
            run_id=run_id,
            now=now,
            error=error,
            control=control,
        )


_GS_EVENTS: Final = "gradientsports_events"
_SB_EVENTS: Final = "statsbomb_events"
_WS_EVENTS: Final = "wyscout_events"
_IDSSE_EVENTS: Final = "idsse_events"
_SK_EVENTS: Final = "skillcorner_dynamic_events"

#: The gradientsports SPADL step: events + ball objects + the match's orientation.
SPADL_ACTIONS_GRADIENTSPORTS = SpadlStep(
    name="spadl_actions:gradientsports",
    events_table=_GS_EVENTS,
    reads=(
        _read(_GS_EVENTS, "SELECT * FROM lake.main.gradientsports_events WHERE match_key = ?"),
        _read(
            "gradientsports_event_objects", "SELECT * FROM lake.main.gradientsports_event_objects WHERE match_key = ?"
        ),
        _read(
            "gradientsports_matches",
            "SELECT home_team_id, home_team_start_left, home_team_start_left_extra_time "
            "FROM lake.main.gradientsports_matches WHERE match_key = ?",
            fetch="one",
        ),
        _event_pointer_read(_GS_EVENTS),
    ),
    convert=_convert_gradientsports,
)

#: The statsbomb SPADL step (spec D9 amendment, 2026-11-05: SPADL for every ingested provider). statsbomb is
#: events-only in v2 (no tracking), so it contributes actions to `fct_actions` but no frames for `line_breaking`.
SPADL_ACTIONS_STATSBOMB = SpadlStep(
    name="spadl_actions:statsbomb",
    events_table=_SB_EVENTS,
    reads=(
        _read(_SB_EVENTS, "SELECT * FROM lake.main.statsbomb_events WHERE match_key = ?"),
        *(
            _read(
                table,
                f"SELECT DISTINCT home_team_id FROM lake.main.{table} "  # noqa: S608 - constant table names
                "WHERE match_key = ? AND home_team_id IS NOT NULL",
                fetch="all",
                optional=table,
            )
            for table in _STATSBOMB_HOME_TEAM_SOURCES
        ),
        _event_pointer_read(_SB_EVENTS),
    ),
    convert=_convert_statsbomb,
)

#: The wyscout SPADL step (spec D9 amendment, 2026-11-05). wyscout is events-only in v2 (no tracking).
SPADL_ACTIONS_WYSCOUT = SpadlStep(
    name="spadl_actions:wyscout",
    events_table=_WS_EVENTS,
    reads=(
        _read(_WS_EVENTS, "SELECT * FROM lake.main.wyscout_events WHERE match_key = ?"),
        _read(
            "wyscout_match_teams",
            "SELECT team_id FROM lake.main.wyscout_match_teams WHERE match_key = ? AND side = 'home'",
            fetch="one",
        ),
        _event_pointer_read(_WS_EVENTS),
    ),
    convert=_convert_wyscout,
)

#: The idsse SPADL step (spec D9; telemetry spec A4). The event bronze goes through the silly-kicks DFL event
#: contract, which gives the period, the time, the actor and the team. So the step reads the events, the match facts
#: that the contract needs (the teams by role, the players by side and position, the competition, the season, the
#: pitch) and the derived orientation off `fct_match_params` (R9). It reads no tracking frame. Its player and team
#: pointers come from the match's persons and teams.
SPADL_ACTIONS_IDSSE = SpadlStep(
    name="spadl_actions:idsse",
    events_table=_IDSSE_EVENTS,
    reads=(
        _read(_IDSSE_EVENTS, "SELECT * FROM lake.main.idsse_events WHERE match_key = ?"),
        _read(
            "idsse_match_information",
            "SELECT general_competition_id, general_season_id, environment_pitch_x_mm, environment_pitch_y_mm "
            "FROM lake.main.idsse_match_information WHERE match_key = ?",
        ),
        _read("idsse_teams", "SELECT team_id, role FROM lake.main.idsse_teams WHERE match_key = ?"),
        _read(
            "idsse_persons",
            "SELECT person_id, person_kind, team_id, playing_position FROM lake.main.idsse_persons WHERE match_key = ?",
        ),
        _read(
            "fct_match_params",
            "WITH k AS (SELECT CAST(? AS BIGINT) AS mk) "
            "SELECT m.home_team_start_left, m.home_team_start_left_extra_time "
            "FROM lake.main.fct_match_params AS m, k WHERE m.canonical_match_key = coalesce("
            "(SELECT p.canonical_key FROM lake.main.ops_canonical_pointers AS p "
            "WHERE p.entity = 'match' AND p.record_key = k.mk), k.mk)",
            fetch="one",
        ),
        _pointer_read(
            player_keys=_match_keys_sql("player_key", "idsse_persons"),
            team_keys=_match_keys_sql("team_key", "idsse_teams"),
        ),
    ),
    convert=_convert_idsse,
)

#: The skillcorner SPADL step (spec D9). The converter is inference-based: it reads the dynamic-events bronze largely
#: as-is plus the match's pitch size + home-team id (off `skillcorner_matches`).
SPADL_ACTIONS_SKILLCORNER = SpadlStep(
    name="spadl_actions:skillcorner",
    events_table=_SK_EVENTS,
    reads=(
        _read(_SK_EVENTS, "SELECT * FROM lake.main.skillcorner_dynamic_events WHERE match_key = ?"),
        _read(
            "skillcorner_matches",
            "SELECT pitch_length, pitch_width, home_team_id FROM lake.main.skillcorner_matches WHERE match_key = ?",
            fetch="one",
        ),
        _event_pointer_read(_SK_EVENTS),
    ),
    convert=_convert_skillcorner,
)
