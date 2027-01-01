"""The records of the AI/ML Workflows page (telemetry spec C1, C2): one typed record for each workflow card.

The page holds no query. This service reads the two read-model views (`fct_workflow_runs`, `fct_workflow_matches`),
the item counts, the run history and the dimensions of the published catalog, and the run's lease.

- **Which card gets which facts** (C2). A compute card, and a card that dbt builds (the view, the mart and the two
  tracking sources), read `fct_workflow_runs`. An event-source card reads the module runs of its provider
  (`ops_module_runs`). The publish sink is planned and has no run.
- **One read of the catalog for a page refresh.** `overview` gives the records and the stats bar from one session, and
  `detail` reads everything of one card in one session. A session evaluates the runs view once, into a temporary
  table that its other queries read.
- **Each page read is one catalog session.** The session is on the attachment of the one kept reader of the process
  (telemetry spec O15), so a repeat refresh on one version attaches nothing; the service keeps no result of a read.
  What can change with no new version is read at every call too: the lease of an open run, the steps object of the
  timeline's run, and the saved settings.
- **Sums are exact, lists are capped** (C1). The 30-day cost, the mean and the figures of the stats bar are computed
  in SQL over the whole window. A list has a cap (`RUN_LIST_CAP`, `MATCH_LIST_CAP`); its query asks for one row more,
  so the service can tell that a list was cut.
- **Running or interrupted** (B10). Match rows with no finished step are a step that is still running, or the last
  step of a killed job. The lease tells them apart: `running` under a live lease, `interrupted` after it.
- **No silent value.** A figure that a card does not have is `None`, never 0, and the record says why (`missing`,
  `cost_note`, `limit_notes`). A match is named by its teams and date; no match key leaves the service as text.

A lake that an earlier release wrote has no card table and no view. Every card then reads as "not run".
"""

from __future__ import annotations

import statistics
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Final, Literal

import duckdb

from lakehouse.cards import SLICE_CARDS, CardLimits, WorkflowCard
from lakehouse.clock import utc_now
from lakehouse.config.store import ConfigStore
from lakehouse.observability import LogRecord, read_logs, read_task_rows
from lakehouse.runs.limits import LimitBreach, breach_message, check_limits
from lakehouse.services.catalog import CatalogReads
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import UnendedState, unended_run_states

if TYPE_CHECKING:
    from lakehouse.telemetry import SpanName

__all__ = [
    "MATCH_LIST_CAP",
    "RUN_LIST_CAP",
    "WINDOW_DAYS",
    "CardDetail",
    "CardRecord",
    "CardRun",
    "CardRunState",
    "CardVisit",
    "Freshness",
    "ItemSum",
    "LimitBreach",
    "Missing",
    "StepCompleteness",
    "TimelineItem",
    "WorkflowOverview",
    "WorkflowPage",
    "WorkflowService",
    "WorkflowStats",
    "breach_message",
]

# `LimitBreach` and `breach_message` are named here for the page: a UI module reaches the run packages only through
# the services layer (the import contract in pyproject.toml).

#: The last runs of a card that the detail view lists.
RUN_LIST_CAP: Final = 30
#: The match visits of one run of a card that the detail view lists.
MATCH_LIST_CAP: Final = 500
#: The window of the cost sums, on the start time of a run, inclusive at its edge, in UTC.
WINDOW_DAYS: Final = 30
#: The log lines of one visit that the detail view shows at most.
VISIT_LOG_CAP: Final = 2000

CardRunState = Literal["ok", "partial", "failed", "running", "interrupted"]
#: Why a card has no last run: it never ran, it is planned, or the newest run built it and left no timing.
Missing = Literal["not run", "planned", "no telemetry for this run"]
#: `never run`: no run of the card has ended with no failure yet; a card with no run at all is one such card.
#: `no limit`: the card has such a run, and it declares no freshness limit to hold its age to.
Freshness = Literal["fresh", "stale", "never run", "no limit"]

NOT_PRICED: Final = "not priced"
NO_LOCAL_CHARGE: Final = "no charge for a local run"
NO_RUN_IN_WINDOW: Final = f"no run in the last {WINDOW_DAYS} days"
UNNAMED_MATCH: Final = "a match with no name in the lake"

#: The flags of `fct_workflow_runs` in its column order, with the words that the page shows for each.
_FLAG_WORDS: Final = (
    ("changed_library_versions", "library versions"),
    ("changed_backend", "backend"),
    ("changed_platform", "platform"),
    ("changed_instance_type", "instance type"),
    ("changed_processor", "processor"),
    ("changed_service_version", "lakehouse version"),
    ("changed_code_digest", "code"),
)


@dataclass(frozen=True)
class CardRun:
    """One run of one card. A field that the card's kind does not have is None: a dbt model visits no match, an
    event source has no process time, and an unfinished step has no run context yet."""

    run_id: str
    started_at: datetime
    state: CardRunState
    trigger: str | None  # schedule, button or cli; None when the run has no history row (yet)
    platform: str | None
    platform_is_default: bool  # nothing named the platform, so it is `local` by default
    instance_type: str | None
    processor: str | None  # the model name, else the architecture
    matches: Mapping[str, int]  # by outcome: written, done, empty, failed, deferred; a source: written, done, failed
    rows: int | None
    check_seconds: float | None  # the checks whether stored results are current
    work_seconds: float | None  # build, score and write; for a dbt model, its builds
    first_written_seconds: float | None
    median_written_seconds: float | None
    p90_written_seconds: float | None
    cost_usd: float | None
    cost_note: str | None
    changed: tuple[str, ...]  # what differs from the card's previous finished run, as words
    duration_seconds: float | None = None  # wall time of the card's step, of its builds, or of its module runs
    builds: int = 0  # finished units of the card in the run
    layer: int | None = None
    backend: str | None = None
    library_versions: str | None = None
    rate_usd_per_hour: float | None = None
    rate_table_date: str | None = None
    median_done_check_seconds: float | None = None  # the check of a match whose stored result was current
    # What HF Jobs did for the card in the run (delegation spec D23). Each of the three is None on a lake that the
    # release before wrote ("not recorded"); `served_matches` is also None for a card that visits no match.
    served_matches: int | None = None  # the matches whose rows jobs computed: the run did not build or score them
    job_spend_usd: float | None = None  # the card's share of the spend of the jobs; never a part of `cost_usd`
    #: False while a job has no end: the spend is then the most that the jobs can cost. False with no spend: a job
    #: has no rate, so the spend is not known.
    job_spend_final: bool | None = None


@dataclass(frozen=True)
class CardRecord:
    card: WorkflowCard
    last_run: CardRun | None
    missing: Missing | None  # None when `last_run` is set
    cost_30d_usd: float | None
    mean_cost_usd: float | None  # for a run in the window
    cost_note: str | None  # why the cost is None or zero
    freshness: Freshness
    freshness_hours: float | None  # the age of the card's last run with no failure
    breaches: tuple[LimitBreach, ...]  # of the last run
    limit_notes: Mapping[str, str]  # measure -> "no baseline yet (2 of 3 runs)" or "no value this run (<reason>)"
    # The job spend of the card over the runs of the window, beside the process cost and never added to it. Each is
    # None for a card that is not a compute card, for a card with no run in the window, and on a lake of the release
    # before. A sum of None that is not final is a spend that is not known.
    job_spend_30d_usd: float | None = None
    mean_job_spend_usd: float | None = None  # over every run of the window: a run with no job has a spend of 0
    job_spend_final: bool | None = None


@dataclass(frozen=True)
class CardVisit:
    """One match visit of the last run of a card. `match` is a name for a reader, never a key; `span_id` is the
    handle of the visit's log lines (`WorkflowService.visit_log_lines`)."""

    match: str
    outcome: str
    rows: int
    check_ms: int
    build_ms: int
    score_ms: int
    write_ms: int
    process_ms: int  # the process time of the visit, as the view gives it (the one home of that time, spec O3)
    error_type: str | None
    started_at: datetime
    span_id: str
    rejected_items: int = 0  # the input items of the match that the card could not use
    # Where the rows of the visit were computed (delegation spec D23): `run` or `job`. None on a lake that the
    # release before wrote. A visit from a job has the seconds and the CPU model of its units, when the lake holds
    # their rows.
    computed_in: str | None = None
    unit_seconds: float | None = None  # check, build and score of the units
    cpu_model: str | None = None


@dataclass(frozen=True)
class ItemSum:
    kind: str
    reason: str
    items: int
    share: float | None  # of the input items, for an excluded or a rejected sum; None for the input and for warnings


@dataclass(frozen=True)
class CardDetail:
    record: CardRecord
    runs: tuple[CardRun, ...]  # the newest first
    runs_cut: bool
    visits: tuple[CardVisit, ...]  # of the last run, in the order of the run
    visits_cut: bool
    item_sums: tuple[ItemSum, ...]  # of the last run
    reads: tuple[str, ...]  # the names of the cards that it reads
    read_by: tuple[str, ...]  # the names of the cards that read it
    #: The compute budget of the saved settings, in seconds by name; empty before the first save.
    budget: Mapping[str, int] = field(default_factory=dict[str, int])


@dataclass(frozen=True)
class TimelineItem:
    """One bar of the timeline: one time that a step of the run ran, or one card. A step that ran several times (a
    listing of each competition, a fetch of each match) has an item for each time, with the same label."""

    label: str
    kind: Literal["step", "card"]
    started_at: datetime
    seconds: float
    state: str


@dataclass(frozen=True)
class WorkflowStats:
    """The six figures of the stats bar (spec C3). A figure with nothing to show is None, never 0."""

    cards_by_type: Mapping[str, int]
    freshness: Mapping[str, int]  # fresh, stale, never run, no limit
    cost_30d_usd: float | None  # the compute cards together: an estimate at the dated rate
    rate_table_date: str | None
    last_full_run_at: datetime | None  # the newest run in which every active compute card had no failure and no defer
    median_first_match_seconds: float | None  # over the compute cards of the last run
    breaches_last_run: int | None
    # The job spend of the compute cards over the window: not a part of `cost_30d_usd`. Both are None when no card
    # has a job figure; a sum of None that is not final is a spend that is not known.
    job_spend_30d_usd: float | None = None
    job_spend_final: bool | None = None
    served_matches_last_run: int | None = None  # over the compute cards of the last run; None: not recorded


@dataclass(frozen=True)
class WorkflowOverview:
    """The table and the stats bar of the page, from one read of the catalog."""

    records: list[CardRecord]
    stats: WorkflowStats


@dataclass(frozen=True)
class WorkflowPage:
    """Everything of one refresh of the page, from one read of the catalog: the overview, the detail of one card,
    and the timeline of the last run."""

    overview: WorkflowOverview
    detail: CardDetail
    timeline: tuple[TimelineItem, ...]


#: The limit check of one card run: its breaches, and a note for each measure that had no check.
@dataclass(frozen=True)
class StepCompleteness:
    """How far one compute card got with the matches of one provider (local-install spec §11). Each match counts by
    its newest visit of the card, in one of the five counts: they add up to `total`."""

    card: str  # the card id
    name: str  # the card's name, for a reader
    provider: str
    total: int  # the provider's matches in the lake
    done: int  # the newest visit left a current result: written, done (current already) or empty (no rows)
    #: The newest visit left a good result, but from other code, other library versions or another backend than the
    #: card's newest run, so the next run computes the match again (owner decision O20).
    outdated: int
    failed: int  # the newest visit failed
    deferred: int  # the newest visit was stopped (a deadline or a stop ended it); the next run continues
    not_computed: int  # never visited: not reached in time, or new since the card's newest run


_Verdict = tuple[tuple[LimitBreach, ...], Mapping[str, str]]


@dataclass(frozen=True)
class _Lake:
    """What one session of the published catalog gave for the records of every card."""

    last: Mapping[str, Mapping[str, Any]]  # card -> its newest row of `fct_workflow_runs`
    newest_run: str | None  # the newest run that has a row for any card
    in_newest: Mapping[str, Mapping[str, Any]]  # card -> its row in that run
    costs: Mapping[str, Mapping[str, Any]]  # card -> the sums of the window
    sources: Mapping[str, Mapping[str, Any]]  # provider -> its newest module runs, as one row
    modules: Mapping[str, str]  # each module that has a run in the lake -> its provider
    triggers: Mapping[str, str | None]
    checks: Mapping[str, _Verdict]
    last_full_run_at: datetime | None


_EMPTY: Final = _Lake(
    last={},
    newest_run=None,
    in_newest={},
    costs={},
    sources={},
    modules={},
    triggers={},
    checks={},
    last_full_run_at=None,
)

# The runs view is evaluated once in a session. A view with window functions over every match row would be computed
# again for each of the queries below; the temporary table holds its few hundred rows (one for a run and a card).
_SNAPSHOT_SQL: Final = "CREATE OR REPLACE TEMP TABLE workflow_runs AS SELECT * FROM lake.main.fct_workflow_runs"
# The columns of the runs view that the release before did not have (delegation plan, decision 30). Between the
# deploy of this release and its first run the view of the lake is the older one: the snapshot then gets each
# column with null values, so each query below can name it. A null is "not recorded", never a zero.
_SNAPSHOT_COLUMNS_SQL: Final = (
    "ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS served_matches BIGINT",
    "ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS job_spend_usd DOUBLE",
    "ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS job_spend_final BOOLEAN",
)
_LAST_SQL: Final = """
SELECT * FROM (
    SELECT *, row_number() OVER (PARTITION BY card ORDER BY started_at DESC, run_id DESC) AS newest
    FROM workflow_runs
) WHERE newest = 1
"""
_NEWEST_RUN_SQL: Final = """
SELECT run_id FROM workflow_runs GROUP BY run_id ORDER BY min(started_at) DESC, run_id DESC LIMIT 1
"""
_IN_RUN_SQL: Final = "SELECT * FROM workflow_runs WHERE run_id = ?"
# The completeness of each compute card for each provider (local-install spec §11). Each match counts by its newest
# visit of the card. A provider counts for a card once the card visited one of its matches: a tracking card never
# visits an events-only provider, which then is not "not computed" for it.
#
# A good newest visit is `done` only when the next run does not compute the match again (owner decision O20). A run
# computes a match again when the step's code digest, its library versions or its backend differ from those of the
# match's stored result. `step_runs` holds those three for each step run that has a digest, and `current` is the
# newest of them for the card. A run writes its match rows during the step and its step row at the end, so a visit of
# a live or killed run has no step row: it is `done` when it is newer than `current`, else `outdated` (the safe
# side). A card with no step run that has a digest has no outdated match.
_COMPLETENESS_SQL: Final = """
WITH step_runs AS (
    SELECT run_id, card, started_at, code_digest, library_versions, backend
    FROM lake.main.ops_card_runs
    WHERE unit = 'step' AND code_digest IS NOT NULL
    QUALIFY row_number() OVER (PARTITION BY run_id, card ORDER BY started_at DESC) = 1
),
current AS (
    SELECT * FROM step_runs
    QUALIFY row_number() OVER (PARTITION BY card ORDER BY started_at DESC, run_id DESC) = 1
),
newest AS (
    SELECT run_id, card, match_key, outcome, started_at
    FROM lake.main.ops_card_matches
    QUALIFY row_number() OVER (PARTITION BY card, match_key ORDER BY started_at DESC, run_id DESC) = 1
),
visited AS (
    SELECT
        n.card,
        m.provider,
        n.outcome,
        coalesce(
            CASE
                WHEN r.run_id IS NULL THEN n.started_at < c.started_at
                ELSE (r.code_digest, r.library_versions, r.backend)
                    IS DISTINCT FROM (c.code_digest, c.library_versions, c.backend)
            END,
            false
        ) AS old
    FROM newest AS n
    JOIN lake.main.ops_matches AS m USING (match_key)
    LEFT JOIN step_runs AS r ON r.run_id = n.run_id AND r.card = n.card
    LEFT JOIN current AS c ON c.card = n.card
),
totals AS (
    SELECT provider, count(DISTINCT match_key) AS total FROM lake.main.ops_matches GROUP BY provider
)
SELECT
    v.card,
    v.provider,
    any_value(t.total) AS total,
    count(*) AS visited,
    count(*) FILTER (WHERE v.outcome IN ('written', 'done', 'empty') AND NOT v.old) AS done,
    count(*) FILTER (WHERE v.outcome IN ('written', 'done', 'empty') AND v.old) AS outdated,
    count(*) FILTER (WHERE v.outcome = 'failed') AS failed,
    count(*) FILTER (WHERE v.outcome = 'abandoned') AS deferred
FROM visited AS v JOIN totals AS t USING (provider)
GROUP BY v.card, v.provider
"""
# The sums of the window, exact over every run in it, and the cost and note of the newest run in the window. The
# job spend has a sum and a mean of its own. One spend of the window that is not known (null) makes both null: a sum
# of the other runs would read as the whole spend.
_COSTS_SQL: Final = """
WITH in_window AS (
    SELECT *, row_number() OVER (PARTITION BY card ORDER BY started_at DESC, run_id DESC) AS newest
    FROM workflow_runs
    WHERE started_at >= $start
),
good AS (
    SELECT card, max(started_at) AS last_good_at
    FROM workflow_runs
    WHERE state IN ('ok', 'partial')
    GROUP BY card
)
SELECT
    every.card,
    c.cost_30d,
    c.mean_cost,
    c.job_spend_30d,
    c.mean_job_spend,
    c.job_spend_final,
    n.cost_note AS newest_note,
    g.last_good_at
FROM (SELECT DISTINCT card FROM workflow_runs) AS every
LEFT JOIN (
    SELECT
        card,
        sum(cost_usd) AS cost_30d,
        avg(cost_usd) AS mean_cost,
        CASE WHEN count(*) = count(job_spend_usd) THEN sum(job_spend_usd) END AS job_spend_30d,
        CASE WHEN count(*) = count(job_spend_usd) THEN avg(job_spend_usd) END AS mean_job_spend,
        bool_and(job_spend_final) AS job_spend_final
    FROM in_window
    GROUP BY card
) AS c ON c.card = every.card
LEFT JOIN in_window AS n ON n.card = every.card AND n.newest = 1
LEFT JOIN good AS g ON g.card = every.card
"""
_RUNS_SQL: Final = """
SELECT * FROM workflow_runs WHERE card = ? ORDER BY started_at DESC, run_id DESC LIMIT ?
"""
_VISITS_SQL: Final = """
SELECT v.*, coalesce(r.rejected, 0) AS rejected_items
FROM lake.main.fct_workflow_matches AS v
LEFT JOIN (
    SELECT match_key, sum(items)::BIGINT AS rejected
    FROM lake.main.ops_card_counts
    WHERE run_id = $run_id AND card = $card AND kind = 'rejected'
    GROUP BY match_key
) AS r ON r.match_key = v.match_key
WHERE v.run_id = $run_id AND v.card = $card
ORDER BY v.started_at, v.match_key
LIMIT $rows
"""
_LABELS_SQL: Final = """
SELECT m.match_key, home.team_name AS home, away.team_name AS away, m.match_date
FROM lake.main.dim_matches AS m
LEFT JOIN lake.main.dim_teams AS home ON home.team_key = m.home_team_key
LEFT JOIN lake.main.dim_teams AS away ON away.team_key = m.away_team_key
WHERE list_contains(?, m.match_key)
"""
_ITEMS_SQL: Final = """
SELECT kind, reason, sum(items)::BIGINT
FROM lake.main.ops_card_counts
WHERE run_id = ? AND card = ?
GROUP BY kind, reason
"""
# The modules that have a run in the lake. The service gives each its provider (`_provider_of`).
_MODULE_IDS_SQL: Final = "SELECT DISTINCT module_id FROM lake.main.ops_module_runs ORDER BY module_id"
# The module runs of a provider in one run are one row: a provider can have more than one channel. The provider of a
# module comes in as a parameter (`$modules` and `$providers`, one provider for each module): the SQL holds no rule
# for it (telemetry spec O14).
_MODULE_RUNS: Final = """
    SELECT
        named.provider,
        r.run_id,
        min(r.started_at) AS started_at,
        max(r.ended_at) AS ended_at,
        bool_or(r.status <> 'ok') AS not_ok,
        sum(coalesce(r.added, 0) + coalesce(r.changed, 0))::BIGINT AS written,
        sum(coalesce(r.unchanged, 0))::BIGINT AS done,
        sum(coalesce(r.failed, 0))::BIGINT AS failed
    FROM lake.main.ops_module_runs AS r
    JOIN (
        SELECT unnest($modules::VARCHAR[]) AS module_id, unnest($providers::VARCHAR[]) AS provider
    ) AS named ON named.module_id = r.module_id
    GROUP BY 1, 2
"""
# The newest run of each provider, with the start of the provider's newest run that had no failure (`last_good_at`).
_GOOD_RUNS: Final = (
    "SELECT *, max(started_at) FILTER (WHERE NOT not_ok) OVER (PARTITION BY provider) AS last_good_at FROM ("  # noqa: S608 - constant text
    + _MODULE_RUNS
    + ")"
)
_SOURCES_SQL: Final = (
    "SELECT DISTINCT ON (provider) * FROM (" + _GOOD_RUNS + ") ORDER BY provider, started_at DESC, run_id DESC"  # noqa: S608 - constant text
)
# The last runs of one provider, the newest first.
_SOURCE_RUNS_SQL: Final = (
    "SELECT * FROM (" + _MODULE_RUNS + ") WHERE provider = $provider ORDER BY started_at DESC, run_id DESC LIMIT $rows"  # noqa: S608 - constant text
)
_TRIGGERS_SQL: Final = "SELECT run_id, trigger FROM lake.main.ops_runs WHERE list_contains(?, run_id)"
# The run of the timeline: the newest run that finished a card. A run whose first step has not ended has no card bar.
# Both queries read the session's table of the runs view: the view is the one home of the state of a card in a run
# (spec O1), so a card has one state in the table, in the graph and in the timeline. A card whose step has not ended
# (`open`) has no bar.
_TIMELINE_RUN_SQL: Final = """
SELECT run_id FROM workflow_runs WHERE state <> 'open'
GROUP BY run_id ORDER BY min(started_at) DESC, run_id DESC LIMIT 1
"""
_CARD_UNITS_SQL: Final = """
SELECT card, started_at, duration_ms, state FROM workflow_runs WHERE run_id = ? AND state <> 'open'
"""
# A run is full when each of the named cards finished its step in it with no failure and no deferred match.
_FULL_RUN_SQL: Final = """
SELECT run_id, min(started_at) AS started_at
FROM workflow_runs
WHERE list_contains($cards, card)
GROUP BY run_id
HAVING count(*) FILTER (WHERE state = 'ok') = $count
ORDER BY started_at DESC, run_id DESC
LIMIT 1
"""
_ITEM_ORDER: Final = {"input": 0, "excluded": 1, "rejected": 2, "warning": 3}
_SHARED_KINDS: Final = frozenset({"excluded", "rejected"})


def _rows(conn: duckdb.DuckDBPyConnection, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
    """The rows of a query as dictionaries. A relation that the lake does not have gives no row: an earlier release
    wrote no card table, and a lake with no dbt build has no view."""
    try:
        cursor = conn.execute(sql, parameters) if parameters is not None else conn.execute(sql)
    except duckdb.CatalogException:
        return []
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def _snapshot_runs(conn: duckdb.DuckDBPyConnection) -> None:
    """Evaluate the runs view once for this session, into the temporary table that the run queries read. A lake of an
    earlier release has no such view: the run queries then find no table and give no row."""
    with suppress(duckdb.CatalogException):
        conn.execute(_SNAPSHOT_SQL)
        for add_column in _SNAPSHOT_COLUMNS_SQL:
            conn.execute(add_column)


def _triggers(conn: duckdb.DuckDBPyConnection, run_ids: Sequence[str]) -> dict[str, str | None]:
    """The trigger of each run that has a history row (schedule, button or cli)."""
    wanted = sorted(set(run_ids))
    if not wanted:
        return {}
    return {str(row["run_id"]): row["trigger"] for row in _rows(conn, _TRIGGERS_SQL, [wanted])}


#: What the detail view reads in its one session: the run rows, the visits, the item sums and the triggers.
_Detail = tuple[list[dict[str, Any]], list["CardVisit"], list["ItemSum"], dict[str, str | None]]
_NO_DETAIL: Final[_Detail] = ([], [], [], {})


#: The name of the span of a whole run. Its row in the per-run object is the run, not a step of it. The name has
#: the type of the register of span names, so a renamed span fails the type check here (telemetry spec O8).
_RUN_SPAN: Final[SpanName] = "lakehouse.run"

#: The run of the timeline and the finished cards of that run: (card, start, milliseconds, state).
_Units = tuple[str | None, list[tuple[Any, ...]]]
_NO_UNITS: Final[_Units] = (None, [])


def _read_units(conn: duckdb.DuckDBPyConnection) -> _Units:
    """The newest run that finished a card, and its finished cards, each with the state that the runs view gives
    it. It reads the session's table of the view, so the session holds that table already (`_snapshot_runs`)."""
    found = _rows(conn, _TIMELINE_RUN_SQL)
    if not found:
        return _NO_UNITS
    run_id = str(found[0]["run_id"])
    return run_id, [tuple(row.values()) for row in _rows(conn, _CARD_UNITS_SQL, [run_id])]


def _kind(card: WorkflowCard) -> Literal["compute", "model", "events", "sink"]:
    """Where a card's run facts come from (spec C2)."""
    if card.type == "compute":
        return "compute"
    if card.type == "sink":
        return "sink"
    if card.type == "source" and card.outputs.tables:
        return "events"  # an event bronze: the run history of its provider's modules
    return "model"  # a view that dbt builds: the view, the mart and the two tracking sources


def _last_row(card: WorkflowCard, lake: _Lake) -> Mapping[str, Any] | None:
    """The row of `fct_workflow_runs` that is the card's last run. A compute card: its own newest run. A card that dbt
    builds: its row in the newest run of the lake, because dbt builds the model in every run; an older run is not
    shown in place of a build that left no timing."""
    return lake.in_newest.get(card.id) if _kind(card) == "model" else lake.last.get(card.id)


def _provider_of(name: str) -> str:
    """The provider of a module or of a bronze table: the text before the first underscore of its name. The module
    `statsbomb_public` and the table `statsbomb_events` are both of `statsbomb`. It is the one home of that rule
    (telemetry spec O14): the SQL of the module runs takes the provider of each module as a parameter."""
    return name.split("_", 1)[0]


def _provider(card: WorkflowCard) -> str:
    """The provider of an event-source card: the provider of its table."""
    return _provider_of(card.outputs.tables[0])


def _module_providers(lake_modules: Mapping[str, str]) -> dict[str, list[str]]:
    """The two parameters of the SQL of the module runs: the modules, and the provider of each."""
    return {"modules": list(lake_modules), "providers": list(lake_modules.values())}


def _seconds(milliseconds: int | None) -> float | None:
    return None if milliseconds is None else milliseconds / 1000


class WorkflowService:
    def __init__(
        self,
        storage: Storage,
        *,
        catalog: CatalogReads,
        cards: Sequence[WorkflowCard] = SLICE_CARDS,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._storage = storage
        self._reads = catalog
        self._cards = tuple(cards)
        self._by_id = {card.id: card for card in self._cards}
        self._clock = clock
        self._verdicts: dict[str, tuple[str, _Verdict]] = {}  # card id -> (run id, the kept verdict of that run)

    # --- the catalog read ------------------------------------------------------------------------------------------

    def _read(self, card: WorkflowCard | None) -> tuple[_Lake, _Detail, _Units]:
        """The catalog read of a page refresh, in one catalog session: the lake, the card units of the timeline's run
        and, with `card`, the detail of that card. The session reads one version, so the detail and the table are of
        the same version."""

        def read(conn: duckdb.DuckDBPyConnection) -> tuple[_Lake, _Detail, _Units]:
            lake = self._read_lake(conn)
            detail = self._read_detail(conn, card, lake) if card is not None else _NO_DETAIL
            return lake, detail, _read_units(conn)

        return self._reads.read(read, empty=(_EMPTY, _NO_DETAIL, _NO_UNITS))

    # --- the records -------------------------------------------------------------------------------------------

    def page(self, card_id: str | None = None) -> WorkflowPage:
        """Everything of one page refresh, from one catalog session. `card_id`
        names the card of the detail view; with no id, or an id that names no card, it is the first card."""
        card = self._by_id.get(card_id or "", self._cards[0])
        lake, found, units = self._read(card)
        states = self._lease_states(self._open_runs([*lake.last.values(), *found[0]]))
        records = [self._record(each, lake, states) for each in self._cards]
        overview = WorkflowOverview(records, self._stats(lake, records))
        return WorkflowPage(overview, self._detail(card, lake, found, states), self._timeline(units))

    def overview(self) -> WorkflowOverview:
        """The records of every card and the stats bar, from one catalog session."""
        lake = self._read(None)[0]
        records = self._records(lake)
        return WorkflowOverview(records, self._stats(lake, records))

    def records(self) -> list[CardRecord]:
        """One record for each card, in the order of the cards."""
        return self.overview().records

    def completeness(self) -> list[StepCompleteness]:
        """How far each compute card got with the matches of each provider, from one read of the catalog
        (local-install spec §11), in the order of the cards."""
        rows = self._reads.read(lambda conn: _rows(conn, _COMPLETENESS_SQL), empty=[])
        order = {card.id: index for index, card in enumerate(self._cards)}
        found = [
            StepCompleteness(
                card=str(row["card"]),
                name=self._by_id[str(row["card"])].name if str(row["card"]) in self._by_id else str(row["card"]),
                provider=str(row["provider"]),
                total=int(row["total"]),
                done=int(row["done"]),
                outdated=int(row["outdated"]),
                failed=int(row["failed"]),
                deferred=int(row["deferred"]),
                not_computed=int(row["total"]) - int(row["visited"]),
            )
            for row in rows
        ]
        return sorted(found, key=lambda item: (order.get(item.card, len(order)), item.card, item.provider))

    def _records(self, lake: _Lake) -> list[CardRecord]:
        states = self._lease_states(self._open_runs(lake.last.values()))
        return [self._record(card, lake, states) for card in self._cards]

    def _read_lake(self, conn: duckdb.DuckDBPyConnection) -> _Lake:
        _snapshot_runs(conn)
        last = {str(row["card"]): row for row in _rows(conn, _LAST_SQL)}
        newest = _rows(conn, _NEWEST_RUN_SQL)
        newest_run = str(newest[0]["run_id"]) if newest else None
        in_newest = (
            {str(row["card"]): row for row in _rows(conn, _IN_RUN_SQL, [newest_run])} if newest_run is not None else {}
        )
        start = self._clock() - timedelta(days=WINDOW_DAYS)
        costs = {str(row["card"]): row for row in _rows(conn, _COSTS_SQL, {"start": start})}
        modules = {str(row["module_id"]): _provider_of(str(row["module_id"])) for row in _rows(conn, _MODULE_IDS_SQL)}
        sources = {str(row["provider"]): row for row in _rows(conn, _SOURCES_SQL, _module_providers(modules))}
        triggers = _triggers(conn, [str(row["run_id"]) for row in (*last.values(), *sources.values())])
        checks = self._verdicts_of(conn, last)
        active = [card.id for card in self._cards if card.type == "compute" and card.status == "active"]
        full = _rows(conn, _FULL_RUN_SQL, {"cards": active, "count": len(active)}) if active else []
        return _Lake(
            last,
            newest_run,
            in_newest,
            costs,
            sources,
            modules,
            triggers,
            checks,
            full[0]["started_at"] if full else None,
        )

    def _verdicts_of(
        self, conn: duckdb.DuckDBPyConnection, last: Mapping[str, Mapping[str, Any]]
    ) -> dict[str, _Verdict]:
        """The limit check of each card's last run. The verdict of a finished card run cannot change: the card
        tables are append-only, and a baseline is of earlier runs. So the service keeps it for the card and the run,
        also across catalog versions. A step that has not ended has no verdict yet, so nothing is kept for it. The
        check is asked once for the cards of one run: a call reads each card table once for all its cards."""
        checks: dict[str, _Verdict] = {}
        asked: dict[str, list[WorkflowCard]] = {}  # run id -> the cards whose last run it is, with no kept verdict
        for card in self._cards:
            row = last.get(card.id)
            if row is None or card.monitoring == CardLimits():
                continue
            run_id = str(row["run_id"])
            kept = self._verdicts.get(card.id)
            if kept is not None and kept[0] == run_id:
                checks[card.id] = kept[1]
            else:
                asked.setdefault(run_id, []).append(card)
        for run_id, cards in asked.items():
            report = check_limits(conn, run_id=run_id, limits={card.id: card.monitoring for card in cards})
            for card in cards:
                breaches = tuple(breach for breach in report.breaches if breach.card == card.id)
                notes = {measure: note for (name, measure), note in report.notes.items() if name == card.id}
                checks[card.id] = (breaches, notes)
                if last[card.id]["state"] != "open":
                    self._verdicts[card.id] = (run_id, checks[card.id])
        return checks

    @staticmethod
    def _open_runs(rows: Any) -> list[str]:
        """The runs whose card step has not ended. A row of the run history (an event source) has no such state."""
        return sorted({str(row["run_id"]) for row in rows if row.get("state") == "open"})

    def _lease_states(self, run_ids: Sequence[str]) -> dict[str, UnendedState]:
        """The state of each run whose card step has not ended: `running` or `interrupted`, from its lease."""
        return unended_run_states(self._storage, run_ids, clock=self._clock)

    def _record(self, card: WorkflowCard, lake: _Lake, states: Mapping[str, CardRunState]) -> CardRecord:
        kind = _kind(card)
        last_run: CardRun | None = None
        missing: Missing | None = None
        if card.status == "planned":
            missing = "planned"
        elif kind == "events":
            source = lake.sources.get(_provider(card))
            if source is None:
                missing = "not run"
            else:
                last_run = self._source_run(source, lake.triggers)
        else:
            row = _last_row(card, lake)
            if row is not None:
                last_run = self._run(row, lake.triggers, states)
            elif kind == "model" and lake.newest_run is not None:
                missing = "no telemetry for this run"  # the newest run built the model and left no timing
            else:
                missing = "not run"
        cost_30d, mean_cost, cost_note = self._cost(card, lake)
        freshness, hours = self._freshness(card, lake)
        breaches, notes = lake.checks.get(card.id, ((), {}))
        return CardRecord(
            card,
            last_run,
            missing,
            cost_30d,
            mean_cost,
            cost_note,
            freshness,
            hours,
            breaches,
            notes,
            *self._job_spend(card, lake),
        )

    def _run(
        self, row: Mapping[str, Any], triggers: Mapping[str, str | None], states: Mapping[str, CardRunState]
    ) -> CardRun:
        """A row of `fct_workflow_runs` as a card run."""
        run_id = str(row["run_id"])
        is_open = row["state"] == "open"
        # each caller asks the lease state of every open run that it shows: a run with none is a fault, not a state
        state: CardRunState = states[run_id] if is_open else row["state"]
        matches = {
            outcome: int(row[f"matches_{outcome}"])
            for outcome in ("written", "done", "empty", "failed", "deferred")
            if row[f"matches_{outcome}"] is not None
        }
        is_model = row["matches_written"] is None
        duration = _seconds(row["duration_ms"])
        work = None if is_model else (row["build_ms"] + row["score_ms"] + row["write_ms"]) / 1000
        return CardRun(
            run_id=run_id,
            started_at=row["started_at"],
            state=state,
            trigger=triggers.get(run_id),
            platform=row["platform"],
            platform_is_default=row["platform_source"] == "default",
            instance_type=row["instance_type"],
            processor=row["cpu_model"] or row["cpu_arch"],
            matches=matches,
            rows=row["rows"],
            check_seconds=_seconds(row["check_ms"]),
            work_seconds=duration if is_model else work,
            first_written_seconds=row["first_written_seconds"],
            median_written_seconds=row["median_written_seconds"],
            p90_written_seconds=row["p90_written_seconds"],
            cost_usd=row["cost_usd"],
            cost_note=row["cost_note"],
            changed=tuple(words for flag, words in _FLAG_WORDS if row[flag]),
            duration_seconds=duration,
            builds=int(row["builds"]),
            layer=row["layer"],
            backend=row["backend"],
            library_versions=row["library_versions"],
            rate_usd_per_hour=row["rate_usd_per_hour"],
            rate_table_date=row["rate_table_date"],
            median_done_check_seconds=row["median_done_check_seconds"],
            served_matches=row["served_matches"],
            job_spend_usd=row["job_spend_usd"],
            job_spend_final=row["job_spend_final"],
        )

    @staticmethod
    def _source_run(source: Mapping[str, Any], triggers: Mapping[str, str | None]) -> CardRun:
        """The newest module runs of a provider as the run of its event-source card. A written match is one that the
        run added or changed; a match that it left unchanged is `done`."""
        run_id = str(source["run_id"])
        ended = source["ended_at"]
        duration = None if ended is None else (ended - source["started_at"]).total_seconds()
        matches = {"written": int(source["written"]), "done": int(source["done"]), "failed": int(source["failed"])}
        return CardRun(
            run_id=run_id,
            started_at=source["started_at"],
            state="failed" if source["not_ok"] else "ok",
            trigger=triggers.get(run_id),
            platform=None,
            platform_is_default=False,
            instance_type=None,
            processor=None,
            matches=matches,
            rows=None,
            check_seconds=None,
            work_seconds=duration,
            first_written_seconds=None,
            median_written_seconds=None,
            p90_written_seconds=None,
            cost_usd=None,
            cost_note=NOT_PRICED,
            changed=(),
            duration_seconds=duration,
        )

    @staticmethod
    def _cost(card: WorkflowCard, lake: _Lake) -> tuple[float | None, float | None, str | None]:
        """The 30-day sum, the mean for a run, and why the sum is None or zero."""
        sums = lake.costs.get(card.id)
        if _kind(card) != "compute" or sums is None:
            return None, None, NOT_PRICED  # not a compute card, or a card with no run
        total, mean, newest_note = sums["cost_30d"], sums["mean_cost"], sums["newest_note"]
        if total is None:
            # no run in the window has a cost: the newest one says why, or no run started in the window
            return None, None, newest_note or NO_RUN_IN_WINDOW
        if total == 0:
            # the view gives a zero for a step that visited no match (with its note) and for the platform `local`
            return 0.0, 0.0, newest_note or NO_LOCAL_CHARGE
        return float(total), float(mean), None

    @staticmethod
    def _job_spend(card: WorkflowCard, lake: _Lake) -> tuple[float | None, float | None, bool | None]:
        """The 30-day sum of the card's job spend, its mean for a run, and whether the sum is final. Each is None for
        a card that is not a compute card, for a card with no run in the window, and on a lake of the release before
        (not recorded). A sum of None that is not final is a spend that is not known: a job of the window has no
        rate."""
        sums = lake.costs.get(card.id)
        if _kind(card) != "compute" or sums is None:
            return None, None, None
        total, mean, final = sums["job_spend_30d"], sums["mean_job_spend"], sums["job_spend_final"]
        if final is None:  # no run in the window, or a runs view of the release before
            return None, None, None
        if total is None:
            return None, None, False
        return float(total), float(mean), bool(final)

    def _freshness(self, card: WorkflowCard, lake: _Lake) -> tuple[Freshness, float | None]:
        """The age of the card's last run with no failure, held to the card's limit. It is not always the card's
        newest run: a card whose newest run failed keeps the age of the last run before it that had no failure. An
        event source reads the runs of its provider's modules."""
        found = lake.sources.get(_provider(card)) if _kind(card) == "events" else lake.costs.get(card.id)
        good_at = found["last_good_at"] if found is not None else None
        if good_at is None:
            return "never run", None
        hours = (self._clock() - good_at).total_seconds() / 3600
        limit = card.monitoring.freshness_hours
        if limit is None:
            return "no limit", hours
        return ("fresh" if hours <= limit else "stale"), hours

    # --- the stats bar -------------------------------------------------------------------------------------------

    def stats(self) -> WorkflowStats:
        """The six figures of the stats bar."""
        return self.overview().stats

    def _stats(self, lake: _Lake, records: Sequence[CardRecord]) -> WorkflowStats:
        by_type: dict[str, int] = {}
        for card in self._cards:
            by_type[card.type] = by_type.get(card.type, 0) + 1
        freshness: dict[str, int] = dict.fromkeys(("fresh", "stale", "never run", "no limit"), 0)
        for record in records:
            freshness[record.freshness] += 1
        computes = [record for record in records if record.card.type == "compute"]
        costs = [record.cost_30d_usd for record in computes if record.cost_30d_usd is not None]
        dates = sorted({r.last_run.rate_table_date for r in computes if r.last_run and r.last_run.rate_table_date})
        newest = lake.newest_run
        in_last = [r for r in computes if r.last_run is not None and r.last_run.run_id == newest]
        firsts = [r.last_run.first_written_seconds for r in in_last if r.last_run and r.last_run.first_written_seconds]
        served = [r.last_run.served_matches for r in in_last if r.last_run and r.last_run.served_matches is not None]
        job_spend, job_spend_final = self._job_spend_of(computes)
        return WorkflowStats(
            cards_by_type=by_type,
            freshness=freshness,
            cost_30d_usd=sum(costs) if costs else None,
            rate_table_date=dates[-1] if dates else None,
            last_full_run_at=lake.last_full_run_at,
            median_first_match_seconds=statistics.median(firsts) if firsts else None,
            breaches_last_run=sum(len(r.breaches) for r in in_last) if newest is not None else None,
            job_spend_30d_usd=job_spend,
            job_spend_final=job_spend_final,
            served_matches_last_run=sum(served) if served else None,
        )

    @staticmethod
    def _job_spend_of(computes: Sequence[CardRecord]) -> tuple[float | None, bool | None]:
        """The job spend of the compute cards together, and whether it is final. A card with no job figure is not in
        it; with no such card both are None. One card whose spend is not known makes the sum not known."""
        figures = [(r.job_spend_30d_usd, r.job_spend_final) for r in computes if r.job_spend_final is not None]
        if not figures:
            return None, None
        spends = [spend for spend, _final in figures if spend is not None]
        if len(spends) < len(figures):
            return None, False
        return sum(spends), all(final for _spend, final in figures)

    # --- the detail of one card -----------------------------------------------------------------------------------

    def detail(self, card_id: str) -> CardDetail:
        """Everything of one card, from one catalog session: its record, its last runs, and
        the visits and the item sums of its last run."""
        card = self._by_id.get(card_id)
        if card is None:
            raise KeyError(f"no workflow card has the id {card_id!r}")
        lake, found, _units = self._read(card)
        states = self._lease_states(self._open_runs([*lake.last.values(), *found[0]]))
        return self._detail(card, lake, found, states)

    def _read_detail(self, conn: duckdb.DuckDBPyConnection, card: WorkflowCard, lake: _Lake) -> _Detail:
        """The run rows of a card, and the visits and the item sums of its last run. An event-source card has its
        runs in the run history of its provider's modules, and no visit. A planned card has nothing."""
        kind = _kind(card)
        if kind == "events":
            asked = {**_module_providers(lake.modules), "provider": _provider(card), "rows": RUN_LIST_CAP + 1}
            rows = _rows(conn, _SOURCE_RUNS_SQL, asked)
            return rows, [], [], _triggers(conn, [str(row["run_id"]) for row in rows])
        if kind == "sink":
            return _NO_DETAIL
        rows = _rows(conn, _RUNS_SQL, [card.id, RUN_LIST_CAP + 1])
        triggers = _triggers(conn, [str(row["run_id"]) for row in rows])
        row = _last_row(card, lake)
        if row is None:
            return rows, [], [], triggers
        run_id = str(row["run_id"])
        return rows, self._visits(conn, run_id, card.id), self._item_sums(conn, run_id, card.id), triggers

    def _detail(
        self, card: WorkflowCard, lake: _Lake, found: _Detail, states: Mapping[str, CardRunState]
    ) -> CardDetail:
        rows, visits, sums, triggers = found
        if _kind(card) == "events":
            runs = [self._source_run(row, triggers) for row in rows]
        else:
            runs = [self._run(row, triggers, states) for row in rows]
        return CardDetail(
            record=self._record(card, lake, states),
            runs=tuple(runs[:RUN_LIST_CAP]),
            runs_cut=len(runs) > RUN_LIST_CAP,
            visits=tuple(visits[:MATCH_LIST_CAP]),
            visits_cut=len(visits) > MATCH_LIST_CAP,
            item_sums=tuple(sums),
            reads=tuple(self._by_id[name].name for name in card.depends_on if name in self._by_id),
            read_by=tuple(other.name for other in self._cards if card.id in other.depends_on),
            budget=self._budget(),
        )

    def _budget(self) -> dict[str, int]:
        """The compute budget of the saved settings, in seconds by name; empty before the first save. A run on a
        platform with a time limit of its own can use a smaller budget (`runs/budget.py`); its log says so."""
        try:
            compute = ConfigStore(self._storage).load()[0].compute
        except FileNotFoundError:
            return {}
        return {
            "budget": compute.budget_seconds,
            "startup allowance": compute.startup_allowance_seconds,
            "finish reserve": compute.finish_reserve_seconds,
            "layer 2 reserve": compute.layer2_reserve_seconds,
            "worst match": compute.worst_match_seconds,
        }

    @staticmethod
    def _visits(conn: duckdb.DuckDBPyConnection, run_id: str, card_id: str) -> list[CardVisit]:
        rows = _rows(conn, _VISITS_SQL, {"run_id": run_id, "card": card_id, "rows": MATCH_LIST_CAP + 1})
        keys = sorted({int(row["match_key"]) for row in rows})
        labels: dict[int, str] = {}
        for named in _rows(conn, _LABELS_SQL, [keys]) if keys else []:
            home, away, played = named["home"], named["away"], named["match_date"]
            if home and away:
                labels[int(named["match_key"])] = (
                    f"{home} v {away}, {played:%Y-%m-%d}" if played else f"{home} v {away}"
                )
        return [
            CardVisit(
                match=labels.get(int(row["match_key"]), UNNAMED_MATCH),
                outcome=str(row["outcome"]),
                rows=int(row["rows"]),
                check_ms=int(row["check_ms"]),
                build_ms=int(row["build_ms"]),
                score_ms=int(row["score_ms"]),
                write_ms=int(row["write_ms"]),
                process_ms=int(row["process_ms"]),
                error_type=row["error_type"],
                started_at=row["started_at"],
                span_id=str(row["span_id"]),
                rejected_items=int(row["rejected_items"]),
                # a view of the release before has none of the three columns
                computed_in=row.get("computed_in"),
                unit_seconds=row.get("unit_seconds"),
                cpu_model=row.get("cpu_model"),
            )
            for row in rows
        ]

    @staticmethod
    def _item_sums(conn: duckdb.DuckDBPyConnection, run_id: str, card_id: str) -> list[ItemSum]:
        found = [tuple(row.values()) for row in _rows(conn, _ITEMS_SQL, [run_id, card_id])]
        input_items = sum(int(items) for kind, _, items in found if kind == "input")
        sums = [
            ItemSum(
                kind=str(kind),
                reason=str(reason),
                items=int(items),
                share=int(items) / input_items if kind in _SHARED_KINDS and input_items else None,
            )
            for kind, reason, items in found
        ]
        return sorted(sums, key=lambda item: (_ITEM_ORDER.get(item.kind, len(_ITEM_ORDER)), item.reason))

    # --- the timeline of the last run -----------------------------------------------------------------------------

    def timeline(self) -> tuple[TimelineItem, ...]:
        """Each step of the last run (a row of its per-run object) and each of its cards (from the runs view), in
        time order. The last run is the newest run that finished a card. The card units come from the catalog read
        of the version; the steps object is read at every call, because it grows while its run is live."""
        return self._timeline(self._read(None)[2])

    def _timeline(self, units: _Units) -> tuple[TimelineItem, ...]:
        run_id, cards = units
        if run_id is None:
            return ()
        items = [
            TimelineItem(
                label=self._by_id[str(card)].name if str(card) in self._by_id else str(card),
                kind="card",
                started_at=started,
                seconds=int(milliseconds) / 1000,
                state=str(state),
            )
            for card, started, milliseconds, state in cards
        ]
        # A step is known by its own name. A row has no parent name when the parent ended after it, and the run
        # ends after each of its steps, so `parent_task` cannot tell which rows are the steps of the run.
        for row in read_task_rows(self._storage, run_id):
            if row.task != _RUN_SPAN:  # the run itself is the axis, not a bar on it
                started = datetime.fromisoformat(row.started_at)
                items.append(TimelineItem(row.task, "step", started, float(row.duration_seconds), row.state))
        return tuple(sorted(items, key=lambda item: (item.started_at, item.kind, item.label)))

    # --- the log lines of one visit ---------------------------------------------------------------------------------

    def visit_log_lines(self, run_id: str, span_id: str) -> list[LogRecord]:
        """The log lines of the run that were written inside the span of one visit, in the order of the run. The
        filter is on the whole log object, so a visit early in a long run has its lines too."""
        lines = read_logs(self._storage, run_id, limit=VISIT_LOG_CAP, span_id=span_id)  # the newest first
        return list(reversed(lines))
