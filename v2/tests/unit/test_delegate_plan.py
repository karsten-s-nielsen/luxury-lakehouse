"""The step entries, the planner and the unit form (delegation spec D4, D6; tests T5, T7, T32; plan Task 5).

Each test names the break it catches: a key of the coordinator that is not the key of the step (a served result
would then never be current), a private name of the step module that changed under the delegation, a period split
of a match that the whole-match path treats in another way, and a planner that fails a fan-out for one bad match.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb
import pyarrow as pa
import pytest
from delegatekit import entry_of, no_sleep, units_of
from driverkit import (
    CountingCall,
    StoringWriter,
    answering_control,
    collected_lines,
    eintr,
    tracking_frame,
    tracking_lake,
)
from lakekit import CountingConnection

from lakehouse.catalog.interrupted import INTERRUPTED_WAITS
from lakehouse.compute import input_key as ik
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import GroupMember
from lakehouse.compute.control import UNBOUNDED, ComputeAbandoned
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.compute.line_breaking import LINE_BREAKING_SCHEMA
from lakehouse.compute.spadl_actions import SPADL_ACTIONS_IDSSE
from lakehouse.delegate import steps as steps_module
from lakehouse.delegate.plan import (
    UNIT_FACTS_SQL,
    MatchPlan,
    PeriodFacts,
    Unit,
    period_facts,
    plan_step,
    plan_units,
    unit_form,
)
from lakehouse.delegate.steps import StepEntry, current, entry_for, read_hashes
from lakehouse.errors import GuardStopError, LeaseLostError

NOW = datetime(2026, 12, 29, tzinfo=UTC)
HOME, AWAY = 100, 200
FRAME_READS = ["fct_tracking_frames", "fct_tracking_ball", "fct_match_params", "fct_roster_gk"]

# The private names of `compute/tracking_steps.py` that `delegate/steps.py` uses, and the signature of each function
# (test T5). A change of one of them is a change of the delegation: it must come here first.
PINNED_SIGNATURES = {
    "_read_hashes": (
        "(conn: 'duckdb.DuckDBPyConnection', reads: 'Sequence[InputRead]', match_key: 'int', provider: 'str', "
        "record_keys: 'tuple[int, ...]') -> 'dict[str, str]'"
    ),
    "_key": "(hashes: 'Mapping[str, str]', reads: 'Sequence[InputRead]', static: 'str') -> 'str'",
    "_frame_metric_keys": "(hashes: 'Mapping[str, str]', pitch_static: 'str', shape_static: 'str') -> 'dict[str, str]'",
    "_already_computed": "(conn: 'duckdb.DuckDBPyConnection', table: 'str', match_key: 'int', key: 'str') -> 'bool'",
}
PINNED_VALUES = ("_PITCH", "_SHAPE", "_PITCH_READS", "_LINE_BREAKING_READS")


def _one_row(schema: pa.Schema) -> pa.Table:
    """One row of a scorer: the values do not matter here, the step only counts and writes them."""
    values: dict[str, Any] = {"string": "x", "bool": True, "double": 0.5}
    return pa.table(
        {field.name: pa.array([values.get(str(field.type), 7)], field.type) for field in schema}, schema=schema
    )


def _run(step: Any, conn: duckdb.DuckDBPyConnection) -> None:
    errors: list[dict[str, Any]] = []

    def record(**kw: Any) -> None:
        errors.append(kw)

    cat: Any = SimpleNamespace(conn=conn, storage=None)
    step(cat, run_id="run-plan", caps=cast("Any", None), now=lambda: NOW, error=record)
    assert errors == []


def _cat(conn: Any) -> Any:
    return SimpleNamespace(conn=conn, storage=None)


@pytest.fixture
def conn() -> Iterator[duckdb.DuckDBPyConnection]:
    c = tracking_lake()
    yield c
    c.close()


def _frame_entry() -> StepEntry:
    return entry_of(ts.TRACKING_FRAME_METRICS)


def _line_entry() -> StepEntry:
    return entry_of(ts.LINE_BREAKING)


# --- the entries ----------------------------------------------------------------------------------------------------


def test_private_names_and_signatures() -> None:
    for name, text in PINNED_SIGNATURES.items():
        assert str(inspect.signature(getattr(ts, name))) == text, name
    for name in PINNED_VALUES:
        assert hasattr(ts, name), name
    pitch, shape = cast("GroupMember", getattr(ts, "_PITCH")), cast("GroupMember", getattr(ts, "_SHAPE"))  # noqa: B009
    assert isinstance(pitch, GroupMember) and isinstance(shape, GroupMember)
    assert (pitch.step, pitch.output_table) == ("pitch_control", "pitch_control_values")
    assert (shape.step, shape.output_table) == ("shape_graphs", "shape_graph_labels")
    assert [read.name for read in getattr(ts, "_PITCH_READS")] == [*FRAME_READS, "home_team_key"]  # noqa: B009
    assert [read.name for read in getattr(ts, "_LINE_BREAKING_READS")] == [*FRAME_READS, "fct_actions"]  # noqa: B009


def test_steps_module_uses_the_pinned_private_names_and_no_other() -> None:
    """`delegate/steps.py` reaches the step module through the name `ts`. Each private name that it takes from there
    is one of the pinned names, and each pinned name is used: the list above is the whole contract."""
    tree = ast.parse(Path(inspect.getfile(steps_module)).read_text(encoding="utf-8"))
    used = {
        node.attr
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "ts"
        and node.attr.startswith("_")
    }
    assert used == {*PINNED_SIGNATURES, *PINNED_VALUES}
    imported = {
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module == "lakehouse.compute.tracking_steps"
        for alias in node.names
    }
    assert not {name for name in imported if name.startswith("_")}  # a private name comes only through `ts`


def test_entry_for() -> None:
    frame = _frame_entry()
    assert frame.step == "pitch_control+shape_graphs"
    assert [(card.step, card.output_table) for card in frame.cards] == [
        ("pitch_control", "pitch_control_values"),
        ("shape_graphs", "shape_graph_labels"),
    ]
    assert frame.discovery_sql == ik.TRACKING_DISCOVERY_SQL
    assert [read.name for read in frame.reads] == [*FRAME_READS, "home_team_key"]
    # The home team read is kept. The actions read is no read of the group.
    assert [read.name for read in frame.kept_reads] == ["home_team_key"]
    assert frame.registered is ts.TRACKING_FRAME_METRICS

    line = _line_entry()
    assert line.step == "line_breaking"
    assert [(card.step, card.output_table) for card in line.cards] == [("line_breaking", "line_breaking_results")]
    assert line.discovery_sql == ik.LINE_BREAKING_DISCOVERY_SQL
    assert [read.name for read in line.reads] == [*FRAME_READS, "fct_actions"]
    assert [read.name for read in line.kept_reads] == ["fct_actions"]
    assert line.registered is ts.LINE_BREAKING

    for entry in (frame, line):
        assert set(entry.kept_reads) <= set(entry.reads)
        assert len({read.name for read in entry.reads}) == len(entry.reads)  # a name gives one read of the entry
    assert entry_for(SPADL_ACTIONS_IDSSE) is None

    other = ts.TrackingFrameMetrics(
        frame_builder=CountingCall(tracking_frame())
    )  # a step of the same class with another builder
    found = entry_for(other)
    assert found is not None and found.registered is other


def test_entry_keys_equal_the_step_keys(conn: duckdb.DuckDBPyConnection) -> None:
    """T5: the planner and the step compute one key for a card of a match."""
    record_keys = ik.match_record_keys(conn, 7)
    frame = _frame_entry()
    keys = frame.keys(read_hashes(conn, frame, 7, "idsse", record_keys))
    assert keys == ts.match_keys(conn, 7, "idsse", record_keys)
    assert set(keys) == {"pitch_control", "shape_graphs"}

    writer = StoringWriter(conn)
    step = ts.LineBreaking(
        frame_builder=CountingCall(tracking_frame()),
        scorer=CountingCall(_one_row(LINE_BREAKING_SCHEMA)),
        writer=cast("Any", writer),
    )
    _run(step, conn)
    stored = conn.execute("SELECT _source_hash FROM lake.main.line_breaking_results").fetchall()
    line = _line_entry()
    key = line.keys(read_hashes(conn, line, 7, "idsse", record_keys))
    assert stored == [(key["line_breaking"],)]  # the key that `LineBreaking` gave to its writer
    assert current(conn, "line_breaking_results", 7, key["line_breaking"]) is True
    assert current(conn, "line_breaking_results", 7, "another key") is False
    assert current(conn, "pitch_control_values", 7, keys["pitch_control"]) is False  # no such table yet


def test_entry_keys_need_each_read_of_the_entry() -> None:
    with pytest.raises(KeyError):
        _frame_entry().keys({"fct_tracking_frames": "h"})


# --- the unit form --------------------------------------------------------------------------------------------------


def _facts(period: int | None, **changes: Any) -> PeriodFacts:
    """A period that passes every condition: two teams, a keeper of each, ball rows and actions."""
    base = PeriodFacts(
        period=period,
        player_rows=44,
        team_ids=frozenset({HOME, AWAY}),
        ball_rows=2,
        repeated_ball_frames=0,
        keeper_teams=frozenset({HOME, AWAY}),
        actions=3,
        actions_without_period=0,
    )
    return dataclasses.replace(base, **changes)


def _null(**changes: Any) -> PeriodFacts:
    """The rows of a match that have a null period: none of each kind, then the changes."""
    none: dict[str, Any] = {
        "player_rows": 0,
        "team_ids": frozenset[int](),
        "ball_rows": 0,
        "keeper_teams": frozenset[int](),
        "actions": 0,
    }
    return _facts(None, **{**none, **changes})


GOOD = (_facts(1), _facts(2))


@pytest.mark.parametrize("provider", ["idsse", "gradientsports", "skillcorner"])
def test_unit_form_of_a_match_that_passes(provider: str) -> None:
    for entry in (_frame_entry(), _line_entry()):
        assert unit_form(entry, provider, GOOD) == "period"
        assert unit_form(entry, provider, (*GOOD, _facts(3), _facts(4), _facts(5))) == "period"  # a fifth period
        assert unit_form(entry, provider, (*GOOD, _null())) == "period"  # a null group with no row changes nothing


def test_unit_form_conditions() -> None:
    """T7: one case for each failed condition 1 to 5 of spec D6 gives the whole match."""
    frame, line = _frame_entry(), _line_entry()
    # 1. more than one period
    assert unit_form(frame, "idsse", (_facts(1),)) == "match"
    assert unit_form(frame, "idsse", ()) == "match"
    # 2. the player rows of each period hold exactly the same two team ids
    assert unit_form(frame, "idsse", (_facts(1), _facts(2, team_ids=frozenset({HOME})))) == "match"
    assert unit_form(frame, "idsse", (_facts(1), _facts(2, team_ids=frozenset({HOME, 300})))) == "match"
    assert unit_form(frame, "idsse", (_facts(1), _facts(2, team_ids=frozenset({HOME, AWAY, 300})))) == "match"
    assert unit_form(frame, "idsse", (_facts(1), _facts(2, team_ids=frozenset({HOME, None})))) == "match"
    no_team = frozenset({HOME, None})  # in each period: one team, and player rows with no team
    assert unit_form(frame, "idsse", (_facts(1, team_ids=no_team), _facts(2, team_ids=no_team))) == "match"
    one_team = frozenset({HOME})
    assert unit_form(frame, "idsse", (_facts(1, team_ids=one_team), _facts(2, team_ids=one_team))) == "match"
    # 3. for SkillCorner: each team has a keeper of the roster in each period
    no_keeper = (_facts(1), _facts(2, keeper_teams=frozenset({HOME})))
    assert unit_form(frame, "skillcorner", no_keeper) == "match"
    assert unit_form(frame, "idsse", no_keeper) == "period"  # the condition is of SkillCorner only
    assert unit_form(frame, "gradientsports", no_keeper) == "period"
    # 4. for `line_breaking`: each action has a period, and each period with actions has tracking rows
    no_frames = (*GOOD, _facts(3, player_rows=0, team_ids=frozenset(), keeper_teams=frozenset(), ball_rows=0))
    assert unit_form(line, "gradientsports", no_frames) == "match"
    assert unit_form(frame, "gradientsports", no_frames) == "period"  # the frame group reads no action
    # 5. no row with a null period that the whole-match path refuses
    assert unit_form(frame, "idsse", (*GOOD, _null(player_rows=1, team_ids=frozenset({HOME})))) == "match"
    assert unit_form(frame, "nobody", GOOD) == "match"  # a provider that this code does not know goes whole


def test_null_period_cases() -> None:
    """T7 and spec D6 condition 5, for each provider."""
    frame = _frame_entry()
    player = _null(player_rows=1, team_ids=frozenset({HOME}))
    for provider in ("idsse", "gradientsports", "skillcorner"):
        assert unit_form(frame, provider, (*GOOD, player)) == "match"  # a player row with a null period
    ball = _null(ball_rows=2)
    assert unit_form(frame, "gradientsports", (*GOOD, ball)) == "match"
    assert unit_form(frame, "idsse", (*GOOD, ball)) == "match"
    assert unit_form(frame, "skillcorner", (*GOOD, ball)) == "period"  # different frame numbers: they join no row
    repeated = _null(ball_rows=2, repeated_ball_frames=1)
    assert unit_form(frame, "skillcorner", (*GOOD, repeated)) == "match"  # two ball rows with one frame number


def test_a_period_with_ball_rows_and_no_player_row_goes_whole() -> None:
    """A unit is a period with player rows. A load of the periods would drop the ball rows of a period without
    player rows, and the whole-match path reads them. So such a match is not split."""
    ball_only = _facts(3, player_rows=0, team_ids=frozenset(), keeper_teams=frozenset(), actions=0)
    assert unit_form(_frame_entry(), "idsse", (*GOOD, ball_only)) == "match"


def test_line_breaking_units() -> None:
    """T7: the two rules of `line_breaking` on the facts."""
    line = _line_entry()
    assert unit_form(line, "idsse", (_facts(1), _facts(2, actions=0))) == "period"  # a period with no action is legal
    without = tuple(dataclasses.replace(facts, actions_without_period=1) for facts in GOOD)
    assert unit_form(line, "idsse", without) == "match"  # an action with no period
    assert unit_form(_frame_entry(), "idsse", without) == "period"


# --- the facts and the units of a match ---------------------------------------------------------------------------


def _facts_lake() -> duckdb.DuckDBPyConnection:
    """An in-memory lake whose plain tables have the columns that the facts read uses. The caller closes it."""
    c = duckdb.connect()
    c.execute("ATTACH ':memory:' AS lake")
    c.execute(
        "CREATE TABLE lake.main.fct_tracking_frames (canonical_match_key BIGINT, match_key BIGINT, provider VARCHAR, "
        "period TINYINT, frame INTEGER, canonical_team_key BIGINT, canonical_player_key BIGINT)"
    )
    c.execute(
        "CREATE TABLE lake.main.fct_tracking_ball "
        "(canonical_match_key BIGINT, match_key BIGINT, period TINYINT, frame INTEGER)"
    )
    c.execute(
        "CREATE TABLE lake.main.fct_match_params (canonical_match_key BIGINT, provider VARCHAR, home_team_key BIGINT)"
    )
    c.execute(
        "CREATE TABLE lake.main.fct_roster_gk "
        "(canonical_match_key BIGINT, canonical_team_key BIGINT, canonical_player_key BIGINT)"
    )
    c.execute("CREATE TABLE lake.main.fct_actions (canonical_match_key BIGINT, action_id INTEGER, period_id INTEGER)")
    c.execute("CREATE TABLE lake.main.ops_canonical_pointers (entity VARCHAR, record_key BIGINT, canonical_key BIGINT)")
    return c


def _add_match(
    c: duckdb.DuckDBPyConnection,
    key: int,
    provider: str = "idsse",
    *,
    periods: tuple[int | None, ...] = (1, 2),
    frames: int = 2,
    actions: tuple[int | None, ...] = (1, 1, 2),
) -> None:
    """One match: in each period `frames` frames with a keeper and a second player of each team and one ball row."""
    players = ((HOME, 1), (HOME, 2), (AWAY, 11), (AWAY, 12))
    for period in periods:
        for frame in range(frames):
            for team, player in players:
                c.execute(
                    "INSERT INTO lake.main.fct_tracking_frames VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [key, key, provider, period, frame, team, player],
                )
            c.execute("INSERT INTO lake.main.fct_tracking_ball VALUES (?, ?, ?, ?)", [key, key, period, frame])
    c.execute("INSERT INTO lake.main.fct_match_params VALUES (?, ?, ?)", [key, provider, HOME])
    c.execute("INSERT INTO lake.main.fct_roster_gk VALUES (?, ?, 1), (?, ?, 11)", [key, HOME, key, AWAY])
    for number, period in enumerate(actions):
        c.execute("INSERT INTO lake.main.fct_actions VALUES (?, ?, ?)", [key, number, period])


@pytest.fixture
def lake() -> Iterator[duckdb.DuckDBPyConnection]:
    c = _facts_lake()
    yield c
    c.close()


def _plan(conn: duckdb.DuckDBPyConnection, entry: StepEntry, key: int, provider: str = "idsse") -> MatchPlan:
    found = [item for item in plan_step(_cat(conn), entry, control=UNBOUNDED, sleep=no_sleep).matches]
    (plan,) = [item for item in found if item.match_key == key]
    assert plan.provider == provider
    return plan


def test_period_facts_of_a_match(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7)
    _add_match(lake, 8, frames=5)  # another match of the lake: none of its rows is counted
    lake.execute("INSERT INTO lake.main.fct_roster_gk VALUES (7, 100, 1)")  # a keeper that the roster holds twice
    facts = period_facts(lake, _plan(lake, _frame_entry(), 7))
    assert facts == (
        PeriodFacts(1, 8, frozenset({HOME, AWAY}), 2, 0, frozenset({HOME, AWAY}), 2, 0),
        PeriodFacts(2, 8, frozenset({HOME, AWAY}), 2, 0, frozenset({HOME, AWAY}), 1, 0),
    )


def test_period_facts_hold_the_rows_with_a_null_period(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7, actions=(1, None, None, 3))
    lake.execute("INSERT INTO lake.main.fct_tracking_ball VALUES (7, 7, NULL, 5), (7, 7, NULL, 5), (7, 7, NULL, 6)")
    lake.execute("INSERT INTO lake.main.fct_tracking_frames VALUES (7, 7, 'idsse', NULL, 0, 100, 2)")
    lake.execute("DELETE FROM lake.main.fct_roster_gk WHERE canonical_team_key = 200")
    # A keeper of the home roster with the key of an away player: the away team still has no keeper of its roster.
    lake.execute("INSERT INTO lake.main.fct_roster_gk VALUES (7, 100, 12)")
    facts = period_facts(lake, _plan(lake, _frame_entry(), 7))
    assert facts == (
        # the null group first: one player row, three ball rows of which one frame number is there twice, two actions
        PeriodFacts(None, 1, frozenset({HOME}), 3, 1, frozenset(), 2, 2),
        PeriodFacts(1, 8, frozenset({HOME, AWAY}), 2, 0, frozenset({HOME}), 1, 2),
        PeriodFacts(2, 8, frozenset({HOME, AWAY}), 2, 0, frozenset({HOME}), 0, 2),
        PeriodFacts(3, 0, frozenset(), 0, 0, frozenset(), 1, 2),  # a period of an action with no tracking row
    )


def test_period_facts_mark_a_player_row_with_no_team(lake: duckdb.DuckDBPyConnection) -> None:
    """A player row with no team is in the team set of its period as None, so the match fails condition 2."""
    _add_match(lake, 7)
    lake.execute("INSERT INTO lake.main.fct_tracking_frames VALUES (7, 7, 'idsse', 2, 0, NULL, 99)")
    plan = _plan(lake, _frame_entry(), 7)
    first, second = period_facts(lake, plan)
    assert first.team_ids == frozenset({HOME, AWAY})
    assert second.team_ids == frozenset({HOME, AWAY, None}) and second.player_rows == 9
    assert unit_form(_frame_entry(), "idsse", (first, second)) == "match"
    assert [unit.name for unit in units_of(lake, _frame_entry(), plan)] == ["match"]


def test_period_facts_read_only_the_record_keys_of_the_match(lake: duckdb.DuckDBPyConnection) -> None:
    """The facts are of the rows that the frame build reads: the canonical match, through its record keys."""
    _add_match(lake, 7)
    lake.execute("INSERT INTO lake.main.ops_canonical_pointers VALUES ('match', 70, 7)")
    lake.execute("INSERT INTO lake.main.fct_tracking_frames VALUES (7, 70, 'idsse', 1, 0, 100, 3)")  # a second record
    lake.execute("INSERT INTO lake.main.fct_tracking_frames VALUES (7, 71, 'idsse', 1, 0, 100, 4)")  # not a record
    facts = period_facts(lake, _plan(lake, _frame_entry(), 7))
    assert [item.player_rows for item in facts] == [9, 8]


def test_units_of_a_match(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7)
    frame, line = _frame_entry(), _line_entry()
    plan = _plan(lake, frame, 7)
    assert plan.stale == ("pitch_control", "shape_graphs")
    assert units_of(lake, frame, plan) == (
        Unit(7, "idsse", 1, ("pitch_control", "shape_graphs"), 8),
        Unit(7, "idsse", 2, ("pitch_control", "shape_graphs"), 8),
    )
    assert [unit.name for unit in units_of(lake, frame, plan)] == ["p1", "p2"]
    line_plan = _plan(lake, line, 7)
    assert units_of(lake, line, line_plan) == (
        Unit(7, "idsse", 1, ("line_breaking",), 8),
        Unit(7, "idsse", 2, ("line_breaking",), 8),
    )


def test_a_match_with_no_stale_card_has_no_unit(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7)
    frame = _frame_entry()
    assert units_of(lake, frame, dataclasses.replace(_plan(lake, frame, 7), stale=())) == ()


def test_units_have_only_the_stale_cards(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7)
    frame = _frame_entry()
    plan = dataclasses.replace(_plan(lake, frame, 7), stale=("shape_graphs",))
    assert [unit.cards for unit in units_of(lake, frame, plan)] == [("shape_graphs",), ("shape_graphs",)]


def test_units_of_a_match_that_goes_whole(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7, periods=(1,))
    frame = _frame_entry()
    (unit,) = units_of(lake, frame, _plan(lake, frame, 7))
    assert unit == Unit(7, "idsse", None, ("pitch_control", "shape_graphs"), 8)
    assert unit.name == "match"


def test_line_breaking_gives_no_unit_to_a_period_without_an_action(lake: duckdb.DuckDBPyConnection) -> None:
    """T7 and spec D6 condition 4: the step finds no match of an action in such a period, so it adds no row."""
    _add_match(lake, 7, periods=(1, 2, 3), actions=(1, 3))
    line = _line_entry()
    assert [unit.period for unit in units_of(lake, line, _plan(lake, line, 7))] == [1, 3]
    frame = _frame_entry()
    assert [unit.period for unit in units_of(lake, frame, _plan(lake, frame, 7))] == [1, 2, 3]


def test_line_breaking_action_without_a_period_goes_whole(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7, actions=(1, None))
    line = _line_entry()
    (unit,) = units_of(lake, line, _plan(lake, line, 7))
    assert (unit.period, unit.player_rows, unit.cards) == (None, 16, ("line_breaking",))


# --- the planner ----------------------------------------------------------------------------------------------------


def test_planner_finds_the_stale_cards_of_each_match(lake: duckdb.DuckDBPyConnection) -> None:
    """T6 on plain tables: a card is stale when the lake holds no row of its key for the match."""
    for key in (7, 8, 9):
        _add_match(lake, key)
    frame = _frame_entry()
    first = plan_step(_cat(lake), frame, control=UNBOUNDED, sleep=no_sleep)
    assert first.entry is frame and first.no_plan == ()
    assert sorted(item.match_key for item in first.matches) == [7, 8, 9]
    assert all(item.stale == ("pitch_control", "shape_graphs") for item in first.matches)
    by_key = {item.match_key: item for item in first.matches}
    assert by_key[8].record_keys == (8,) and by_key[8].row[0] == 8
    assert set(by_key[8].hashes) == {*FRAME_READS, "home_team_key"}
    assert by_key[8].keys == ts.match_keys(lake, 8, "idsse", (8,))

    lake.execute("CREATE TABLE lake.main.pitch_control_values (canonical_match_key BIGINT, _source_hash VARCHAR)")
    lake.execute("CREATE TABLE lake.main.shape_graph_labels (canonical_match_key BIGINT, _source_hash VARCHAR)")
    for key in (7, 8):
        lake.execute(
            "INSERT INTO lake.main.pitch_control_values VALUES (?, ?)", [key, by_key[key].keys["pitch_control"]]
        )
    lake.execute("INSERT INTO lake.main.shape_graph_labels VALUES (7, ?)", [by_key[7].keys["shape_graphs"]])
    lake.execute("INSERT INTO lake.main.shape_graph_labels VALUES (9, 'the key of an older input')")
    second = {
        item.match_key: item.stale for item in plan_step(_cat(lake), frame, control=UNBOUNDED, sleep=no_sleep).matches
    }
    assert second == {7: (), 8: ("shape_graphs",), 9: ("pitch_control", "shape_graphs")}


def test_planner_leaves_out_a_match_whose_plan_raises(lake: duckdb.DuckDBPyConnection) -> None:
    """T32: a match whose plan raises is left out. Every other match has its plan. The planner has no error sink,
    so it records nothing: it leaves one log line, and the loop records the failure when it visits the match."""
    for key in (7, 8, 9):
        _add_match(lake, key)

    def fail(sql: str, params: Any) -> Exception | None:
        return ValueError("a broken pointer") if sql == ik.MATCH_RECORD_KEYS_SQL and params == [8] else None

    with collected_lines() as lines:
        found = plan_step(_cat(CountingConnection(lake, fail)), _frame_entry(), control=UNBOUNDED, sleep=no_sleep)
    assert sorted(item.match_key for item in found.matches) == [7, 9]
    assert found.no_plan == (8,)
    (line,) = [item for item in lines if item.getMessage() == "a match has no plan"]
    assert (vars(line)["step"], vars(line)["match_key"], vars(line)["kind"]) == (
        "pitch_control+shape_graphs",
        8,
        "ValueError",
    )
    assert vars(line)["error"] == "a broken pointer"


@pytest.mark.parametrize("kind", [GuardStopError, LeaseLostError, ComputeAbandoned])
def test_planner_lets_a_control_error_pass(lake: duckdb.DuckDBPyConnection, kind: type[Exception]) -> None:
    """A type of `FATAL` and a `ComputeAbandoned` are no failure of one match: they leave the planner, and the guard
    of the seam treats them (`base._guard`)."""
    for key in (7, 8):
        _add_match(lake, key)

    def fail(sql: str, params: Any) -> Exception | None:
        return kind("a control error") if sql == ik.MATCH_RECORD_KEYS_SQL else None

    with pytest.raises(kind):
        plan_step(_cat(CountingConnection(lake, fail)), _frame_entry(), control=UNBOUNDED, sleep=no_sleep)


def test_planner_repeats_an_interrupted_open(lake: duckdb.DuckDBPyConnection) -> None:
    """T32: an interrupted file open is tried again with the waits of the loop, and the match has its plan."""
    for key in (7, 8):
        _add_match(lake, key)
    seen = {"n": 0}

    def fail(sql: str, params: Any) -> Exception | None:
        if sql != ik.MATCH_RECORD_KEYS_SQL or params != [8]:
            return None
        seen["n"] += 1
        return eintr() if seen["n"] == 1 else None

    waits: list[float] = []
    found = plan_step(_cat(CountingConnection(lake, fail)), _frame_entry(), control=UNBOUNDED, sleep=waits.append)
    assert sorted(item.match_key for item in found.matches) == [7, 8] and found.no_plan == ()
    assert waits == [INTERRUPTED_WAITS[0]]


def test_planner_gives_up_an_open_that_stays_interrupted(lake: duckdb.DuckDBPyConnection) -> None:
    for key in (7, 8):
        _add_match(lake, key)

    def fail(sql: str, params: Any) -> Exception | None:
        return eintr() if sql == ik.MATCH_RECORD_KEYS_SQL and params == [8] else None

    waits: list[float] = []
    found = plan_step(_cat(CountingConnection(lake, fail)), _frame_entry(), control=UNBOUNDED, sleep=waits.append)
    assert [item.match_key for item in found.matches] == [7] and found.no_plan == (8,)
    assert waits == list(INTERRUPTED_WAITS)


def test_planner_repeats_an_interrupted_discovery(lake: duckdb.DuckDBPyConnection) -> None:
    _add_match(lake, 7)
    errors = iter([eintr()])  # the first statement of the planner is the discovery

    def fail(sql: str, params: Any) -> Exception | None:
        return next(errors, None)

    waits: list[float] = []
    found = plan_step(_cat(CountingConnection(lake, fail)), _frame_entry(), control=UNBOUNDED, sleep=waits.append)
    assert [item.match_key for item in found.matches] == [7]
    assert waits == [INTERRUPTED_WAITS[0]]


def test_planner_stops_between_two_matches(lake: duckdb.DuckDBPyConnection) -> None:
    """T32: at the soft deadline the plan ends, and the matches without a plan are "not mine"."""
    for key in (7, 8, 9, 10):
        _add_match(lake, key)
    found = plan_step(
        _cat(lake), _frame_entry(), control=answering_control(may_start=[True, True, False]), sleep=no_sleep
    )
    assert len(found.matches) == 2 and len(found.no_plan) == 2
    assert sorted([*(item.match_key for item in found.matches), *found.no_plan]) == [7, 8, 9, 10]


def test_the_planner_issues_only_declared_reads(lake: duckdb.DuckDBPyConnection) -> None:
    """Spec D4, D6: the planner uses the reads of the step, and one declared facts read for a match. Each SQL text
    is the hash form of an input read of the entry, a control read of the step modules, or the facts read."""
    _add_match(lake, 7)
    recording = CountingConnection(lake)
    for entry in (_frame_entry(), _line_entry()):
        plan = plan_step(_cat(recording), entry, control=UNBOUNDED, sleep=no_sleep)
        assert plan_units(_cat(recording), plan, control=UNBOUNDED, sleep=no_sleep).units[7]
    reads = (*FRAME_INPUT_READS, ik.HOME_TEAM_READ, ik.ACTIONS_INPUT_READ)
    declared = {ik.sums_sql(read) for read in reads} | set(ik.CONTROL_READS)
    assert set(recording.executed) - declared == {UNIT_FACTS_SQL}
    assert recording.executed.count(UNIT_FACTS_SQL) == 2  # one facts read for a match of an entry
    assert UNIT_FACTS_SQL not in ik.CONTROL_READS  # plan decision 22: the list of the step modules does not change
    for read in (*FRAME_INPUT_READS[:2], FRAME_INPUT_READS[3], ik.ACTIONS_INPUT_READ):
        assert read.sql in UNIT_FACTS_SQL  # the facts are of the rows that the declared reads give (R42)


def test_planner_stops_at_a_stop_request(lake: duckdb.DuckDBPyConnection) -> None:
    for key in (7, 8, 9):
        _add_match(lake, key)
    found = plan_step(_cat(lake), _frame_entry(), control=answering_control(stop=[False, True]), sleep=no_sleep)
    assert len(found.matches) == 1 and len(found.no_plan) == 2


def test_plan_keeps_the_hash_time(lake: duckdb.DuckDBPyConnection) -> None:
    """Spec D4: the planner keeps the time of the hash pass of each match, and the loop adds it to the `check` phase
    of the visit. The clock is read once before and once after the pass of a match."""
    for key in (7, 8):
        _add_match(lake, key)
    ticks = iter([10.0, 12.5, 20.0, 27.0])
    found = plan_step(_cat(lake), _frame_entry(), control=UNBOUNDED, sleep=no_sleep, clock=lambda: next(ticks))
    assert [item.check_seconds for item in found.matches] == [2.5, 7.0]
    assert inspect.signature(plan_step).parameters["clock"].default is time.perf_counter


# --- the units of a plan --------------------------------------------------------------------------------------------


def _facts_fail(error_of: Callable[[int], Exception | None]) -> Any:
    """A `fail` function of `CountingConnection`: `error_of(n)` gives the error of the n-th facts read."""
    seen = {"n": 0}

    def fail(sql: str, params: Any) -> Exception | None:
        if sql != UNIT_FACTS_SQL:
            return None
        seen["n"] += 1
        return error_of(seen["n"])

    return fail


def test_plan_units_of_the_stale_matches(lake: duckdb.DuckDBPyConnection) -> None:
    """Each stale match has its units and the player rows of the whole match, from one facts read. A match with no
    stale card has no entry, and its facts are not read."""
    _add_match(lake, 7)
    _add_match(lake, 8, frames=3)
    _add_match(lake, 9, periods=(1, 2, None))  # player rows with no period: the match goes whole
    frame = _frame_entry()
    keys = _plan(lake, frame, 8).keys
    lake.execute("CREATE TABLE lake.main.pitch_control_values (canonical_match_key BIGINT, _source_hash VARCHAR)")
    lake.execute("CREATE TABLE lake.main.shape_graph_labels (canonical_match_key BIGINT, _source_hash VARCHAR)")
    lake.execute("INSERT INTO lake.main.pitch_control_values VALUES (8, ?)", [keys["pitch_control"]])
    lake.execute("INSERT INTO lake.main.shape_graph_labels VALUES (8, ?)", [keys["shape_graphs"]])
    plan = plan_step(_cat(lake), frame, control=UNBOUNDED, sleep=no_sleep)
    assert {item.match_key: item.stale for item in plan.matches}[8] == ()
    recording = CountingConnection(lake)
    found = plan_units(_cat(recording), plan, control=UNBOUNDED, sleep=no_sleep)
    cards = ("pitch_control", "shape_graphs")
    assert found.units == {
        7: (Unit(7, "idsse", 1, cards, 8), Unit(7, "idsse", 2, cards, 8)),
        9: (Unit(9, "idsse", None, cards, 24),),
    }
    assert found.player_rows == {7: 16, 9: 24}
    assert found.no_plan == ()
    assert recording.executed == [UNIT_FACTS_SQL, UNIT_FACTS_SQL]


def test_plan_units_leaves_out_a_match_whose_facts_raise(lake: duckdb.DuckDBPyConnection) -> None:
    """A match whose facts read raises has no plan: the loop visits it. Every other match has its units."""
    for key in (7, 8, 9):
        _add_match(lake, key)
    plan = plan_step(_cat(lake), _frame_entry(), control=UNBOUNDED, sleep=no_sleep)
    second = plan.matches[1].match_key
    fail = _facts_fail(lambda n: ValueError("a broken view") if n == 2 else None)
    with collected_lines() as lines:
        found = plan_units(_cat(CountingConnection(lake, fail)), plan, control=UNBOUNDED, sleep=no_sleep)
    assert found.no_plan == (second,)
    assert sorted(found.units) == sorted(found.player_rows) == sorted({7, 8, 9} - {second})
    (line,) = [item for item in lines if item.getMessage() == "a match has no plan"]
    assert (vars(line)["step"], vars(line)["match_key"], vars(line)["kind"]) == (
        "pitch_control+shape_graphs",
        second,
        "ValueError",
    )


@pytest.mark.parametrize("kind", [GuardStopError, LeaseLostError, ComputeAbandoned])
def test_plan_units_lets_a_control_error_pass(lake: duckdb.DuckDBPyConnection, kind: type[Exception]) -> None:
    for key in (7, 8):
        _add_match(lake, key)
    plan = plan_step(_cat(lake), _frame_entry(), control=UNBOUNDED, sleep=no_sleep)
    fail = _facts_fail(lambda n: kind("a control error"))
    with pytest.raises(kind):
        plan_units(_cat(CountingConnection(lake, fail)), plan, control=UNBOUNDED, sleep=no_sleep)


def test_plan_units_repeats_an_interrupted_open(lake: duckdb.DuckDBPyConnection) -> None:
    for key in (7, 8):
        _add_match(lake, key)
    plan = plan_step(_cat(lake), _frame_entry(), control=UNBOUNDED, sleep=no_sleep)
    waits: list[float] = []
    fail = _facts_fail(lambda n: eintr() if n == 1 else None)
    found = plan_units(_cat(CountingConnection(lake, fail)), plan, control=UNBOUNDED, sleep=waits.append)
    assert sorted(found.units) == [7, 8] and found.no_plan == ()
    assert waits == [INTERRUPTED_WAITS[0]]


def test_plan_units_stops_between_two_matches(lake: duckdb.DuckDBPyConnection) -> None:
    """At the soft deadline and at a stop request the read of the facts ends: the matches that are left have no
    plan."""
    for key in (7, 8, 9):
        _add_match(lake, key)
    plan = plan_step(_cat(lake), _frame_entry(), control=UNBOUNDED, sleep=no_sleep)
    order = [item.match_key for item in plan.matches]
    soft = plan_units(_cat(lake), plan, control=answering_control(may_start=[True, False]), sleep=no_sleep)
    assert sorted(soft.units) == order[:1] and soft.no_plan == tuple(order[1:])
    stop = plan_units(_cat(lake), plan, control=answering_control(stop=[False, False, True]), sleep=no_sleep)
    assert sorted(stop.units) == sorted(order[:2]) and stop.no_plan == tuple(order[2:])
