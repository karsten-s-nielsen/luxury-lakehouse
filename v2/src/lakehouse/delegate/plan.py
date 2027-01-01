"""The planner, the unit facts and the units of a match (delegation spec D4 to D6; plan Task 5).

The planner reads the matches of a step and finds the stale cards of each match, with the key functions of the step
(`delegate/steps.py`). It treats each match alone: a match whose plan raises is left out, and the loop visits it and
records its failure as it does today.

The unit of a match is the period when every condition of spec D6 holds, and the whole match otherwise. The
conditions are decided on facts that one declared read gives for a match (`UNIT_FACTS_SQL`). A whole-match unit is
always valid, so each doubt goes to the whole match.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial
from typing import Any, Final, Literal

import duckdb

from lakehouse.catalog.interrupted import repeat_interrupted
from lakehouse.compute import input_key as ik
from lakehouse.compute.control import ComputeAbandoned, ComputeControl
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.delegate.steps import StepEntry, current, read_hashes
from lakehouse.logging import get_logger
from lakehouse.runs._common import FATAL

__all__ = [
    "UNIT_FACTS_SQL",
    "MatchPlan",
    "PeriodFacts",
    "StepPlan",
    "StepUnits",
    "Unit",
    "UnitForm",
    "match_rows",
    "match_units",
    "period_facts",
    "plan_step",
    "plan_units",
    "unit_form",
]

#: How a match goes to its jobs (spec D6): one unit for each period, or one unit for the whole match.
UnitForm = Literal["period", "match"]

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run

_FRAME_READS: Final = {read.name: read for read in FRAME_INPUT_READS}
_FRAMES: Final = _FRAME_READS["fct_tracking_frames"]
_BALL: Final = _FRAME_READS["fct_tracking_ball"]
_KEEPERS: Final = _FRAME_READS["fct_roster_gk"]
_ACTIONS: Final = ik.ACTIONS_INPUT_READ

#: The facts of spec D6 for one match: one row for each period that a player row, a ball row or an action of the
#: match has, and one row for the rows with a null period. It reads the views of the frame build through the declared
#: reads of the step, never a bronze table (R42), so it counts exactly the rows that a frame build gets. A control
#: read: it decides the unit of a match, never an output row.
UNIT_FACTS_SQL: Final[str] = f"""
WITH frames AS ({_FRAMES.sql}),
     ball AS ({_BALL.sql}),
     keepers AS (SELECT DISTINCT canonical_team_key, canonical_player_key FROM ({_KEEPERS.sql})),
     actions AS ({_ACTIONS.sql}),
     of_players AS MATERIALIZED (
         SELECT f.period AS period,
                count(*) AS player_rows,
                count(*) FILTER (WHERE f.canonical_team_key IS NULL) AS rows_without_team,
                list(DISTINCT f.canonical_team_key) FILTER (WHERE f.canonical_team_key IS NOT NULL) AS team_ids,
                list(DISTINCT f.canonical_team_key) FILTER (WHERE k.canonical_player_key IS NOT NULL) AS keeper_teams
         FROM frames AS f LEFT JOIN keepers AS k
           ON k.canonical_team_key = f.canonical_team_key AND k.canonical_player_key = f.canonical_player_key
         GROUP BY f.period),
     of_ball AS MATERIALIZED (
         SELECT period, sum(n) AS ball_rows, count(*) FILTER (WHERE n > 1) AS repeated_ball_frames
         FROM (SELECT period, frame, count(*) AS n FROM ball GROUP BY period, frame)
         GROUP BY period),
     of_actions AS MATERIALIZED (SELECT period_id AS period, count(*) AS actions FROM actions GROUP BY period_id),
     periods AS (
         SELECT period FROM of_players UNION SELECT period FROM of_ball UNION SELECT period FROM of_actions)
SELECT p.period,
       coalesce(pl.player_rows, 0),
       coalesce(pl.rows_without_team, 0),
       coalesce(pl.team_ids, CAST([] AS BIGINT[])),
       coalesce(b.ball_rows, 0),
       coalesce(b.repeated_ball_frames, 0),
       coalesce(pl.keeper_teams, CAST([] AS BIGINT[])),
       coalesce(a.actions, 0)
FROM periods AS p
LEFT JOIN of_players AS pl ON pl.period IS NOT DISTINCT FROM p.period
LEFT JOIN of_ball AS b ON b.period IS NOT DISTINCT FROM p.period
LEFT JOIN of_actions AS a ON a.period IS NOT DISTINCT FROM p.period
ORDER BY p.period NULLS FIRST
"""  # noqa: S608 - the parts are the SQL constants of the declared reads; no outside input

#: A provider whose match can go in periods, and whether a ball row with a null period fails its whole match
#: (spec D6 condition 5, R20, R40). A provider that is not named here always goes as a whole match.
_BALL_NULL_PERIOD_FAILS: Final[Mapping[str, bool]] = {"gradientsports": True, "idsse": True, "skillcorner": False}
#: The provider whose frame build takes the keepers from the roster (spec D6 condition 3).
_ROSTER_KEEPERS: Final = "skillcorner"


@dataclass(frozen=True)
class MatchPlan:
    """What the planner found for one match."""

    row: Any  # the row of the discovery query
    match_key: int
    provider: str
    record_keys: tuple[int, ...]
    hashes: Mapping[str, str]
    keys: Mapping[str, str]  # card -> key
    stale: tuple[str, ...]  # cards, in the order of the entry
    check_seconds: float


@dataclass(frozen=True)
class StepPlan:
    """The plan of a step: the matches with a plan, and the matches without one."""

    entry: StepEntry
    matches: tuple[MatchPlan, ...]
    no_plan: tuple[int, ...]  # match keys: the plan of the match raised, or the plan ended before the match


@dataclass(frozen=True)
class Unit:
    """One piece of work of a job: a period of a match, or a whole match."""

    match_key: int
    provider: str
    period: int | None  # None: the whole match
    cards: tuple[str, ...]
    player_rows: int

    @property
    def name(self) -> str:
        """`p<period>` or `match`: the unit part of a result path."""
        return "match" if self.period is None else f"p{self.period}"

    @property
    def form(self) -> UnitForm:
        """The form of its match: each unit of a match has the same."""
        return "match" if self.period is None else "period"


@dataclass(frozen=True)
class PeriodFacts:
    """The facts of spec D6 for one period of a match."""

    period: int | None  # None: the rows with a null period
    player_rows: int
    team_ids: frozenset[int | None]  # None is in the set when a player row has no team
    ball_rows: int
    repeated_ball_frames: int  # frame numbers with more than one ball row, for the null period
    keeper_teams: frozenset[int]  # teams with a keeper of the roster in the period (SkillCorner)
    actions: int  # for `line_breaking`
    actions_without_period: int  # of the match: the same number in each period


def _told(step: str, match_key: int | None) -> Callable[[int, str], None]:
    """The log line of a plan read that an interrupted file open made wait. The planner records no error row."""

    def told(tries: int, text: str) -> None:
        extra: dict[str, Any] = {"step": step, "tries": tries, "error": text}
        if match_key is not None:
            extra["match_key"] = match_key
        _log.warning("a file open was interrupted while the fan-out made its plan", extra=extra)

    return told


def _visit[M, R](
    step: str,
    matches: Sequence[M],
    key: Callable[[M], int],
    read: Callable[[M], R],
    *,
    control: ComputeControl,
    sleep: Callable[[float], None],
) -> tuple[list[tuple[M, R]], tuple[int, ...]]:
    """Each match with what `read` gives for it, and the match keys with no plan (spec D4).

    Before each match it asks the control: a stop request or the soft deadline ends the reads, and the matches that
    are left have no plan. An interrupted file open is tried again with the waits of the loop. A match whose read
    raises has no plan either: nothing is recorded for it, and the loop visits it. A type of `FATAL` and a
    `ComputeAbandoned` leave the call."""
    found: list[tuple[M, R]] = []
    no_plan: list[int] = []
    for index, match in enumerate(matches):
        if control.should_stop() or not control.may_start_match():
            no_plan.extend(key(left) for left in matches[index:])
            break
        match_key = key(match)
        try:
            answer = repeat_interrupted(partial(read, match), told=_told(step, match_key), sleep=sleep)
        except (*FATAL, ComputeAbandoned):
            raise
        except Exception as exc:  # noqa: BLE001 - one bad match fails no fan-out: the loop visits it and records it
            no_plan.append(match_key)
            _log.warning(
                "a match has no plan",
                extra={"step": step, "match_key": match_key, "kind": type(exc).__name__, "error": str(exc)},
            )
        else:
            found.append((match, answer))
    return found, tuple(no_plan)


def _plan_match(conn: duckdb.DuckDBPyConnection, entry: StepEntry, row: Any, clock: Callable[[], float]) -> MatchPlan:
    """The plan of one match: the record keys, the read hashes, the key of each card and its skip lookup. It changes
    nothing, so it is safe to repeat."""
    started = clock()
    match_key, provider = int(row[0]), str(row[1])
    record_keys = ik.match_record_keys(conn, match_key)
    hashes = read_hashes(conn, entry, match_key, provider, record_keys)
    keys = entry.keys(hashes)
    stale = tuple(card.step for card in entry.cards if not current(conn, card.output_table, match_key, keys[card.step]))
    return MatchPlan(row, match_key, provider, record_keys, hashes, keys, stale, clock() - started)


def plan_step(
    cat: Any,
    entry: StepEntry,
    *,
    control: ComputeControl,
    sleep: Callable[[float], None],
    clock: Callable[[], float] = time.perf_counter,
) -> StepPlan:
    """The plan of a step on the catalog `cat` (spec D4): each match of the discovery query with its stale cards, by
    the rule of `_visit`. An interrupted file open of the discovery query is tried again too. It opens no
    `kept_hashes` block: its caller does."""
    conn = cat.conn

    def discover() -> list[Any]:
        return conn.execute(entry.discovery_sql).fetchall()

    rows = repeat_interrupted(discover, told=_told(entry.step, None), sleep=sleep)

    def read(row: Any) -> MatchPlan:
        return _plan_match(conn, entry, row, clock)

    found, no_plan = _visit(entry.step, rows, lambda row: int(row[0]), read, control=control, sleep=sleep)
    return StepPlan(entry, tuple(plan for _row, plan in found), no_plan)


def period_facts(conn: duckdb.DuckDBPyConnection, plan: MatchPlan) -> tuple[PeriodFacts, ...]:
    """The facts of spec D6 for the match of a plan: the rows with a null period first, then each period."""
    params = [
        *_FRAMES.params(plan.match_key, plan.provider, plan.record_keys),
        *_BALL.params(plan.match_key, plan.provider, plan.record_keys),
        *_KEEPERS.params(plan.match_key, plan.provider),
        *_ACTIONS.params(plan.match_key, plan.provider),
    ]
    rows = conn.execute(UNIT_FACTS_SQL, params).fetchall()
    without_period = sum(int(row[7]) for row in rows if row[0] is None)
    return tuple(
        PeriodFacts(
            period=None if row[0] is None else int(row[0]),
            player_rows=int(row[1]),
            team_ids=frozenset[int | None]({*(int(team) for team in row[3]), *([None] if row[2] else [])}),
            ball_rows=int(row[4]),
            repeated_ball_frames=int(row[5]),
            keeper_teams=frozenset(int(team) for team in row[6]),
            actions=int(row[7]),
            actions_without_period=without_period,
        )
        for row in rows
    )


def match_rows(facts: Sequence[PeriodFacts]) -> int:
    """The player rows of the whole match with these facts."""
    return sum(item.player_rows for item in facts)


def _reads_actions(entry: StepEntry) -> bool:
    """Whether a key of the step uses the actions of the match (`line_breaking`)."""
    return _ACTIONS in entry.reads


def unit_form(entry: StepEntry, provider: str, facts: Sequence[PeriodFacts]) -> UnitForm:
    """`period` when every condition of spec D6 holds for the match, else `match`.

    A period of the match is a period with a player row or a ball row. A period that only an action has is judged by
    condition 4, and only for a step that reads the actions."""
    ball_null_fails = _BALL_NULL_PERIOD_FAILS.get(provider)
    if ball_null_fails is None:
        return "match"  # no rule of condition 5 is proven for this provider
    periods = [item for item in facts if item.period is not None and (item.player_rows or item.ball_rows)]
    # 5. No row with a null period that the whole-match path refuses.
    for item in facts:
        if item.period is not None:
            continue
        if item.player_rows or item.repeated_ball_frames or (ball_null_fails and item.ball_rows):
            return "match"
    # 1. More than one period.
    if len(periods) < 2:
        return "match"
    # 2. The player rows of each period hold exactly the same two team ids.
    teams = periods[0].team_ids
    if len(teams) != 2 or None in teams or any(item.team_ids != teams for item in periods):
        return "match"
    # 3. For SkillCorner: each team has a keeper of the roster in each period.
    if provider == _ROSTER_KEEPERS and any(item.keeper_teams != teams for item in periods):
        return "match"
    # 4. For `line_breaking`: each action has a period, and each period with actions has tracking rows.
    if _reads_actions(entry):
        if any(item.actions_without_period for item in facts):
            return "match"
        if any(item.actions and not item.player_rows for item in facts if item.period is not None):
            return "match"
    return "period"


def match_units(entry: StepEntry, plan: MatchPlan, facts: Sequence[PeriodFacts]) -> tuple[Unit, ...]:
    """The units of a match from its facts: one for each period, or one whole-match unit (spec D6). The cards of a
    unit are the stale cards of the plan, so a match with no stale card has no unit. A period with tracking rows and
    no action gets no unit of a step that reads the actions: the step finds no match of an action in it."""
    if not plan.stale:
        return ()
    if unit_form(entry, plan.provider, facts) == "match":
        return (Unit(plan.match_key, plan.provider, None, plan.stale, match_rows(facts)),)
    needs_action = _reads_actions(entry)
    return tuple(
        Unit(plan.match_key, plan.provider, item.period, plan.stale, item.player_rows)
        for item in facts
        if item.period is not None and item.player_rows and (item.actions or not needs_action)
    )


@dataclass(frozen=True)
class StepUnits:
    """The units of the stale matches of a plan."""

    units: Mapping[int, tuple[Unit, ...]]  # match key -> its units; a stale match can have none
    player_rows: Mapping[int, int]  # match key -> the player rows of the whole match
    no_plan: tuple[int, ...]  # stale matches whose facts were not read: they have no plan


def plan_units(cat: Any, plan: StepPlan, *, control: ComputeControl, sleep: Callable[[float], None]) -> StepUnits:
    """The units of each stale match of a plan, with one facts read for a match (spec D6), by the rule of `_visit`."""
    stale = [match for match in plan.matches if match.stale]
    found, no_plan = _visit(
        plan.entry.step,
        stale,
        lambda match: match.match_key,
        partial(period_facts, cat.conn),
        control=control,
        sleep=sleep,
    )
    return StepUnits(
        units={match.match_key: match_units(plan.entry, match, facts) for match, facts in found},
        player_rows={match.match_key: match_rows(facts) for match, facts in found},
        no_plan=no_plan,
    )
