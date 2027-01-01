"""The texts of the AI/ML Workflows page (telemetry spec C3, C4, C8): the records of `WorkflowService` as table rows,
as the figures of the stats bar and as the texts of the detail view.

Pure functions (records in, text out) with no Taipy import, so they are tested directly, like `_monitoring_data`.

The rules of every text (spec C8 and C9.6, and the UI rule of the repository):

- **No empty cell and no bare zero.** A value that a card does not have is told in words with its reason: "not run",
  "planned", "no telemetry for this run", "not priced", "no match visited". A number has its unit.
- **Every figure can be read without the code.** `HELP` has one text for each table header and `STAT_HELP` one for
  each stat: what the figure is, its unit, and which direction is good.
- **A text is content, not structure.** The page config gives each text its place and its title (a `Section`, a
  stat card). So a text of this module is a paragraph or a list: it holds no title, no label line before a list, and
  no word for the place of another element.
- **One form for a time, a duration and a cost.** Each comes from `lakehouse.formats`.
- **Work of an HF Job never reads as work of the run** (delegation spec D23). A match whose rows a job computed
  has no build time and no score time in the run: its cells say `in a job`, the match times and the distribution
  chart leave it out, and each cost names the job spend beside the process cost.
- **Text from data cannot add markup.** A text of the detail view is Markdown (CommonMark; the page shows a raw
  HTML tag as text). `plain` makes a text from the lake inert in running text, and `code` puts it in a code span. A
  table cell and a figure of the stats bar are plain text and need neither. The text of a card (its name,
  description, note and references) is written in the code, so it is used as it is.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from lakehouse.formats import duration_text, spend_text, usd_text, utc_text
from lakehouse.services.workflows import (
    MATCH_LIST_CAP,
    RUN_LIST_CAP,
    WINDOW_DAYS,
    CardDetail,
    CardRecord,
    CardRun,
    CardVisit,
    TimelineItem,
    WorkflowStats,
    breach_message,
)
from lakehouse.ui.pages._workflows_charts import TimelineBar
from lakehouse.ui.text import code, plain

__all__ = [
    "ALL",
    "FRESHNESS_FILTER",
    "HELP",
    "RUN_HEADERS",
    "STATS",
    "STAT_HELP",
    "TABLE_HEADERS",
    "VISIT_HEADERS",
    "DetailTexts",
    "StatFigure",
    "card_row",
    "detail_texts",
    "filter_records",
    "match_seconds",
    "node_marks",
    "run_rows",
    "stats_cells",
    "timeline_bars",
    "trend_points",
    "visit_rows",
]

TABLE_HEADERS: Final = (
    "Name",
    "Type",
    "Platform",
    "Trigger",
    "Status",
    "Last Run",
    "First match",
    "Guard Duration",
    "Workflow Duration",
    "Entities",
    "Cost (30d)",
    "Avg/Run",
    "Freshness",
    "Note",
)
#: The labels of the six figures of the stats bar, in their order (spec C9.1).
STATS: Final = (
    "Workflows",
    "Freshness",
    f"Compute cost ({WINDOW_DAYS} days)",
    "Last full run",
    "Median first match",
    "Limits breached",
)
RUN_HEADERS: Final = (
    "Started",
    "Status",
    "Duration",
    "Entities",
    "First match",
    "Median",
    "90th pct",
    "From jobs",
    "Cost",
    "Changed",
)
VISIT_HEADERS: Final = (
    "Match",
    "Outcome",
    "Rows",
    "Check",
    "Build",
    "Score",
    "Write",
    "Computed in",
    "Rejected",
    "Error",
)
#: The filter value that keeps every card.
ALL: Final = "all"
FRESHNESS_FILTER: Final = (ALL, "fresh", "stale", "never run", "no limit")

#: What each cost help says about the jobs part of a cost figure (delegation plan, Task 13).
_JOBS_HELP: Final = (
    "The jobs part is the card's share of the run time of its HF Jobs at the rate of each job. "
    '"At most" means that the end of a job is not known yet, so its whole time limit counts.'
)
#: The match times are of the matches that the run computed.
_JOB_MATCH_LEFT_OUT: Final = "A match whose rows an HF Job computed is left out: the run did not compute it."

#: One text for each table header: what the figure is, its unit, and the good direction (spec C8).
HELP: Final[Mapping[str, str]] = {
    "Name": "The workflow card, with its lifecycle status when it is not active (planned, excluded, incomplete).",
    "Type": "source (input data), compute (a calculation step), view, mart (the result table) or sink (a publication).",
    "Platform": (
        "Where the card's last run executed: the platform, the instance type and the processor. `(default)` means "
        "that nothing named the platform, so it is `local`. A slower processor explains a slower run."
    ),
    "Trigger": "What started the card's last run: schedule (the nightly job), button (Run now) or cli (a command).",
    "Status": (
        "The state of the card in its last run. ok is good. partial: the run left matches for the next run. failed: "
        "a match or a build failed. running: its step has not ended. interrupted: the job stopped before the step "
        "ended (killed or crashed); the next run does the work again."
    ),
    "Last Run": "When the card's last run started, in UTC. A recent time is good.",
    "First match": (
        "The time for the first match that the card wrote in its last run, with its unit (ms, s, min or h). It holds "
        "one-time start cost: the compile of numba code for the first card of the process that uses it, and cold "
        "caches. A later card of the same run has warm caches. Lower is better; it is often above the median. "
        f"{_JOB_MATCH_LEFT_OUT}"
    ),
    "Guard Duration": (
        "The time spent on the checks whether stored results are current (the skip checks), over the last run, with "
        "its unit (ms, s, min or h). It is what a night with no new data costs. Lower is better."
    ),
    "Workflow Duration": (
        "The time of work in the last run, with its unit (ms, s, min or h): build, score and write for a compute "
        "card; the model builds for a view or the mart; the module runs for a source. Lower is better. A match "
        "from an HF Job adds only its write time: the cell then says how many matches came from jobs."
    ),
    "Entities": (
        "Matches of the last run by outcome. written: new rows. done: the stored result was current (skipped work: "
        "good). empty: no input. failed: an error (bad). deferred: left for the next run at the deadline."
    ),
    "Cost (30d)": (
        f"The sum of the card's cost estimates over the last {WINDOW_DAYS} days in USD: its process time at the dated "
        "rate of the platform. An estimate, not a bill. Only a compute card is priced. Lower is better. A card "
        f"with HF Jobs has two parts, named apart and never added: process and jobs. {_JOBS_HELP}"
    ),
    "Avg/Run": (
        f"The mean cost estimate of one run of the card in the last {WINDOW_DAYS} days, in USD. Lower is better. A "
        "card with HF Jobs has two parts, named apart and never added: process and jobs. The process part is the "
        f"mean over the runs with a known cost; the jobs part is the mean over every run. {_JOBS_HELP}"
    ),
    "Freshness": (
        "The age of the card's last run with no failure, with its unit (s, min or h), against the card's limit. "
        "fresh: inside the limit (good). stale: older than the limit. never run: no run with no failure yet. no "
        "limit: the card has no limit set yet."
    ),
    "Note": "Why a card is not plainly active, and what is missing.",
}
#: One text for each figure of the stats bar: what the figure is, its unit, and the good direction (spec C8).
STAT_HELP: Final[Mapping[str, str]] = {
    "Workflows": "The number of workflow cards in the graph, with the number of each type.",
    "Freshness": (
        "The cards that are fresh, of the cards that are fresh or stale; then the cards that are stale, never run "
        "(no run with no failure yet), or with no freshness limit. Stale is bad."
    ),
    f"Compute cost ({WINDOW_DAYS} days)": (
        f"The sum of the cost estimates of the compute cards over the last {WINDOW_DAYS} days in USD, at the rates of "
        "the dated rate table. An estimate; the spend of a whole run is on the Monitoring page. Lower is better. "
        "With HF Jobs the figure is the process cost plus the job spend, and the line under it names the two parts. "
        f"{_JOBS_HELP}"
    ),
    "Last full run": (
        "The start (UTC) of the newest run in which every active compute card ended with no failed and no deferred "
        "match. A recent time is good."
    ),
    "Median first match": (
        "The median over the compute cards of the time for the first written match of the last run, with its unit "
        f"(ms, s, min or h). Lower is better. {_JOB_MATCH_LEFT_OUT}"
    ),
    "Limits breached": "The number of card limits that the last run broke (a rejected share, or a time). None is good.",
}
_NOT_COMPUTE: Final = "not a compute card"
_NO_VISIT: Final = "no match visited"
#: A value of a lake that the release before the compute delegation wrote (delegation plan, decision 30).
_NOT_RECORDED: Final = "not recorded"
_NO_WRITE: Final = "no match written"
#: A run that wrote matches and computed none of them: HF Jobs computed their rows.
_NOT_COMPUTED_HERE: Final = "no match computed in this run"
_IN_A_JOB: Final = "in a job"


def _seconds(value: float | None, missing: str) -> str:
    """A duration with its unit (the page has one format for a duration), or why there is none."""
    return missing if value is None else duration_text(value)


def _usd(value: float | None, note: str | None) -> str:
    """A cost estimate with its unit, or the reason that there is none. A zero has its reason beside it."""
    if value is None:
        return note or "not known"
    if value == 0 and note:
        return f"{usd_text(value)} ({note})"
    return usd_text(value)


def _with_jobs(process: str, spend: float | None, final: bool | None) -> str:
    """A cost figure with the spend of HF Jobs beside its process part (delegation spec D23). The two parts are
    named apart and never added: the mean of each part has its own runs. With no job spend the figure is the process
    part alone, as before the delegation. A spend that is not final is the most that the jobs can cost. A spend that
    is not known (a job with no rate) is said in words: the process part alone would read as the whole cost."""
    if spend is None and final is False:
        return f"{process} process + a job spend that is not known"
    if not spend:
        return process
    return f"{process} process + {spend_text(spend, final=final)} jobs"


def _stored(run: CardRun) -> int:
    """The matches of a run with a stored result: written or empty. A match from a job is one of them."""
    return run.matches.get("written", 0) + run.matches.get("empty", 0)


def _from_jobs(run: CardRun, *, compute: bool) -> str:
    """How many matches of the run came from HF Jobs, of the matches with a stored result."""
    if not compute:
        return _NOT_COMPUTE
    if run.served_matches is None:
        return _NOT_RECORDED
    if not run.served_matches:
        return "none"
    return f"{run.served_matches} of {_stored(run)} matches"


def _no_match_time(run: CardRun, *, compute: bool) -> str:
    """Why a run has no time of a written match. A run that wrote matches from jobs only computed none itself."""
    if not compute:
        return _NOT_COMPUTE
    return _NOT_COMPUTED_HERE if run.served_matches and run.matches.get("written") else _NO_WRITE


def _entities(run: CardRun) -> str:
    """The matches of a run by outcome; an outcome with no match is left out."""
    if not run.matches:
        return "not counted for this card"
    told = [f"{number} {outcome}" for outcome, number in run.matches.items() if number]
    return ", ".join(told) if told else _NO_VISIT


def _platform(run: CardRun) -> str:
    if run.platform is None:
        return "not known yet" if run.state in ("running", "interrupted") else "not recorded for this card"
    parts = [f"{run.platform} (default)" if run.platform_is_default else run.platform]
    if run.instance_type:
        parts.append(run.instance_type)
    if run.processor:
        parts.append(run.processor)
    return " · ".join(parts)


def _freshness(record: CardRecord) -> str:
    hours, limit = record.freshness_hours, record.card.monitoring.freshness_hours
    if hours is None:
        if record.missing == "planned":
            return "planned"
        # `never run` covers a card with no run with no failure yet. A card that ran says so: its Status cell
        # shows the failed run, and "never run" alone would be a false statement beside it.
        return "never run" if record.last_run is None else "never run without a failure"
    age = duration_text(hours * 3600)
    if limit is None:
        return f"{age} old, no limit set"
    return f"{record.freshness} ({age} old, limit {duration_text(limit * 3600)})"


def _name(record: CardRecord) -> str:
    card = record.card
    return card.name if card.status == "active" else f"{card.name} ({card.status})"


def card_row(record: CardRecord) -> dict[str, str]:
    """One card as a row of the table: a text for every header, never an empty cell or a bare zero."""
    card, run = record.card, record.last_run
    compute = card.type == "compute"
    final = record.job_spend_final
    cost = _with_jobs(_usd(record.cost_30d_usd, record.cost_note), record.job_spend_30d_usd, final)
    mean = _with_jobs(_usd(record.mean_cost_usd, record.cost_note), record.mean_job_spend_usd, final)
    row = {
        "Name": _name(record),
        "Type": card.type,
        "Cost (30d)": cost,
        "Avg/Run": mean,
        "Freshness": _freshness(record),
        "Note": card.note or "none",
    }
    if run is None:
        missing = record.missing or "not run"
        for header in ("Platform", "Trigger", "Status", "Last Run", "First match", "Guard Duration", "Entities"):
            row[header] = missing
        row["Workflow Duration"] = missing
        return {header: row[header] for header in TABLE_HEADERS}
    # A compute card that visited no match (its provider has no match, or the deadline left every match for the next
    # run) has two durations of zero. The cells give the reason, not a bare zero.
    idle = compute and not sum(number for outcome, number in run.matches.items() if outcome != "deferred")
    row |= {
        "Platform": _platform(run),
        "Trigger": run.trigger or "not known yet",
        "Status": run.state,
        "Last Run": utc_text(run.started_at),
        "First match": _seconds(run.first_written_seconds, _no_match_time(run, compute=compute)),
        "Guard Duration": _NO_VISIT if idle else _seconds(run.check_seconds, "no skip check for this card"),
        "Workflow Duration": _NO_VISIT if idle else _work(run, compute=compute),
        "Entities": _entities(run),
    }
    return {header: row[header] for header in TABLE_HEADERS}


def _work(run: CardRun, *, compute: bool) -> str:
    """The work time of a run of a card. A compute card that found every match current did no work: the cell says
    so, because a zero with no reason reads as a missing value. It is the usual case of a night with no new match.

    A match from an HF Job adds only its write time to the work time. Beside the count of written matches that reads
    as a fast compute of the run, so the cell names the matches from jobs."""
    visited = {outcome: number for outcome, number in run.matches.items() if outcome != "deferred" and number}
    if compute and not run.work_seconds and set(visited) == {"done"}:
        return f"{duration_text(0.0)} (every match was current)"
    work = _seconds(run.work_seconds, "not known yet")
    if compute and run.served_matches:
        return f"{work} ({run.served_matches} of {_stored(run)} matches from jobs)"
    return work


@dataclass(frozen=True)
class StatFigure:
    """One figure of the stats bar: its label, its value, and the second line of the card (empty: the figure has
    none). The value and the detail are plain text: the template binds them to a text with no markup."""

    label: str
    value: str
    detail: str = ""


_IN_THE_LAST_RUN: Final = "in the last run"


def stats_cells(stats: WorkflowStats) -> list[StatFigure]:
    """The six figures of the stats bar, in the order of `STATS` (spec C9.1). A figure with nothing to show says so
    in words."""
    total = sum(stats.cards_by_type.values())
    by_type = ", ".join(f"{number} {kind}" for kind, number in stats.cards_by_type.items())
    fresh = stats.freshness
    judged = fresh.get("fresh", 0) + fresh.get("stale", 0)  # the cards with a limit and a run with no failure
    freshness = f"{fresh.get('fresh', 0)} of {judged} fresh" if judged else "no card to check yet"
    others = (
        f"{fresh.get('stale', 0)} stale, {fresh.get('never run', 0)} never run, "
        f"{fresh.get('no limit', 0)} with no limit"
    )
    cost = _stat_cost(stats)
    full = "no full run yet" if stats.last_full_run_at is None else utc_text(stats.last_full_run_at)
    # with no match time and matches from jobs, "no match written" is false: the run wrote those matches
    no_first = "matches came from jobs" if stats.served_matches_last_run else _NO_WRITE
    first = _seconds(stats.median_first_match_seconds, no_first)
    if stats.breaches_last_run is None:
        breached = ("no run to check", "")
    else:
        breached = (str(stats.breaches_last_run) if stats.breaches_last_run else "none", _IN_THE_LAST_RUN)
    figures = ((str(total), by_type), (freshness, others), cost, (full, ""), (first, _IN_THE_LAST_RUN), breached)
    return [StatFigure(label, value, detail) for label, (value, detail) in zip(STATS, figures, strict=True)]


def _stat_cost(stats: WorkflowStats) -> tuple[str, str]:
    """The cost figure of the stats bar and the line under it. With a job spend the figure is one number, the
    process cost plus the job spend, and the line names the two parts. A process cost of None counts as 0 in the
    number. A job spend that is not final makes the number an upper limit. A job spend that is not known is not in
    the number: the line says that the number is the process cost only."""
    if stats.cost_30d_usd is None:
        process, estimate = "no priced run", ""
    else:
        dated = f" at the rates of {stats.rate_table_date}" if stats.rate_table_date else ""
        process, estimate = usd_text(stats.cost_30d_usd), f"estimate{dated}"
    spend = stats.job_spend_30d_usd
    if spend is None and stats.job_spend_final is False:
        return process, ", ".join(part for part in ("process only: a job spend is not known", estimate) if part)
    if not spend:
        return process, estimate
    total = spend_text((stats.cost_30d_usd or 0.0) + spend, final=stats.job_spend_final)
    parts = f"{process} process + {usd_text(spend)} jobs"
    return total, ", ".join(part for part in (parts, estimate) if part)


def filter_records(
    records: Sequence[CardRecord], *, card_type: str = ALL, status: str = ALL, freshness: str = ALL
) -> list[CardRecord]:
    """The records that pass the three filters of the page: the type, the lifecycle status and the freshness."""
    return [
        record
        for record in records
        if card_type in (ALL, record.card.type)
        and status in (ALL, record.card.status)
        and freshness in (ALL, record.freshness)
    ]


def node_marks(records: Sequence[CardRecord]) -> dict[str, tuple[str, str]]:
    """For the graph: card id -> (the state of its last run, or why it has none; its freshness)."""
    return {
        record.card.id: (record.last_run.state if record.last_run else (record.missing or "not run"), record.freshness)
        for record in records
    }


def timeline_bars(items: Sequence[TimelineItem]) -> list[TimelineBar]:
    """The service's timeline items as chart bars: the offset of a bar is from the start of the first item."""
    if not items:
        return []
    start = min(item.started_at for item in items)
    return [
        TimelineBar(item.label, (item.started_at - start).total_seconds(), item.seconds, item.state, item.kind)
        for item in items
    ]


def trend_points(detail: CardDetail) -> list[tuple[str, float]]:
    """The points of the trend chart: the median time of a written match of each run that wrote one, the oldest run
    first. A run is named by its start in UTC, in the one form of a time."""
    return [
        (utc_text(run.started_at), run.median_written_seconds)
        for run in reversed(detail.runs)
        if run.median_written_seconds is not None
    ]


def run_rows(detail: CardDetail) -> list[dict[str, str]]:
    """The last runs of a card as table rows (`RUN_HEADERS`), the newest first."""
    compute = detail.record.card.type == "compute"
    return [
        {
            "Started": utc_text(run.started_at),
            "Status": run.state,
            "Duration": _seconds(run.duration_seconds, "not ended"),
            "Entities": _entities(run),
            "First match": _seconds(run.first_written_seconds, _no_match_time(run, compute=compute)),
            "Median": _seconds(run.median_written_seconds, _no_match_time(run, compute=compute)),
            "90th pct": _seconds(run.p90_written_seconds, _no_match_time(run, compute=compute)),
            "From jobs": _from_jobs(run, compute=compute),
            "Cost": _with_jobs(_usd(run.cost_usd, run.cost_note), run.job_spend_usd, run.job_spend_final),
            "Changed": ", ".join(run.changed) if run.changed else "nothing",
        }
        for run in detail.runs
    ]


def _computed_in(visit: CardVisit) -> str:
    """Where the rows of a visit were computed. A visit from a job has the compute time of its units and their
    processor: the lake holds them when the run read the results of the units."""
    if visit.computed_in is None:
        return _NOT_RECORDED
    if visit.computed_in != "job":
        return "this run"
    seconds = "compute time not recorded" if visit.unit_seconds is None else duration_text(visit.unit_seconds)
    return f"a job ({seconds}, {visit.cpu_model or 'processor not recorded'})"


def _run_part(visit: CardVisit, milliseconds: int) -> str:
    """The build time or the score time of a visit. A visit from a job has none in the run: a zero would read as a
    fast compute of the run."""
    return _IN_A_JOB if visit.computed_in == "job" else duration_text(milliseconds / 1000)


def match_seconds(detail: CardDetail) -> list[float]:
    """The match times of the distribution chart: the process time of each written match that the last run
    computed. A failed visit has no match time. A match from an HF Job has only the time of its check and its
    write: as a bar of the chart it would read as a fast compute of the run."""
    return [
        visit.process_ms / 1000 for visit in detail.visits if visit.outcome == "written" and visit.computed_in != "job"
    ]


def visit_rows(detail: CardDetail) -> list[dict[str, str]]:
    """The match visits of the card's last run as table rows (`VISIT_HEADERS`), in the order of the run."""
    return [
        {
            "Match": visit.match,
            "Outcome": visit.outcome,
            "Rows": f"{visit.rows} rows" if visit.rows else "no row",
            "Check": duration_text(visit.check_ms / 1000),
            "Build": _run_part(visit, visit.build_ms),
            "Score": _run_part(visit, visit.score_ms),
            "Write": duration_text(visit.write_ms / 1000),
            "Computed in": _computed_in(visit),
            "Rejected": f"{visit.rejected_items} items" if visit.rejected_items else "none",
            "Error": visit.error_type or "none",
        }
        for visit in detail.visits
    ]


@dataclass(frozen=True)
class DetailTexts:
    """The texts of the detail view of one card: one for each `Text` element of the view. The page binds the field
    `<name>` to its variable `workflows_detail_<name>`, and the page config gives each text its `Section`. A text is
    a paragraph or a list, and it is empty when the card does not have it."""

    name: str  # the title of the view: the name of the card, as plain text
    overview: str
    flow_reads: str  # the tables and the views that the card reads
    flow_writes: str
    execution: str  # the facts of the last run, and what the run table shows
    charts: str  # what the two charts show; empty for a card with no match time
    measures: str
    breaches: str
    limit_notes: str  # the limits that had no check, each with its reason
    failed_visits: str  # by error type; empty for a card that visits no match, as the two texts after it
    slowest_visits: str
    rejected_matches: str
    visits_note: str  # what the visit table shows, or why the card has none
    cost: str
    provenance: str
    reads: str  # the cards that it reads
    read_by: str
    source: str


def detail_texts(detail: CardDetail) -> DetailTexts:
    """The texts of the detail view of a card."""
    card = detail.record.card
    compute = card.type == "compute"
    measured = compute and detail.record.last_run is not None
    # only a compute card visits a match: the page hides the three lists of visits of another card
    failed_visits, slowest_visits, rejected_matches = _visit_lists(detail) if compute else ("", "", "")
    return DetailTexts(
        name=card.name,
        overview=_overview(detail),
        flow_reads=_bullets(_relations(card.inputs.tables, card.inputs.views), "nothing in the lake: it is an input"),
        flow_writes=_bullets(_relations(card.outputs.tables, card.outputs.views), "nothing yet"),
        execution=_execution(detail),
        charts=_charts(detail) if measured else "",
        measures=_bullets(_measures(detail), "the card declares no measure"),
        breaches=_bullets([plain(breach_message(breach)) for breach in detail.record.breaches], "none"),
        limit_notes=_bullets(
            [f"{code(measure)}: {plain(note)}" for measure, note in detail.record.limit_notes.items()], "none"
        ),
        failed_visits=failed_visits,
        slowest_visits=slowest_visits,
        rejected_matches=rejected_matches,
        visits_note=_visits_note(detail),
        cost=_cost(detail),
        provenance=_provenance(detail),
        reads=_bullets(detail.reads, "no card: it is an input"),
        read_by=_bullets(detail.read_by, "no card"),
        source=_source(detail),
    )


def _visit_lists(detail: CardDetail) -> tuple[str, str, str]:
    """Three lists of the visits of the card's last run: the failed visits by error type (the most frequent type
    first), the five slowest visits that the run computed, and the five matches with the most rejected items."""
    failed = Counter(visit.error_type or "no error type" for visit in detail.visits if visit.outcome == "failed")
    computed = [visit for visit in detail.visits if visit.computed_in != "job"]
    slow = sorted(computed, key=lambda visit: visit.process_ms, reverse=True)[:5]
    slowest = [f"{plain(visit.match)}: {duration_text(visit.process_ms / 1000)}" for visit in slow]
    # A visit from a job has only the time of its check and its write. In this list it would read as a fast compute
    # of the run, so the list leaves it out and says so.
    if slowest and len(computed) < len(detail.visits):
        slowest.append("A match from a job is not in this list: the run did not compute it.")
    rejected = sorted(
        (visit for visit in detail.visits if visit.rejected_items), key=lambda visit: visit.rejected_items, reverse=True
    )[:5]
    return (
        _bullets([f"{code(kind)}: {number} visits" for kind, number in failed.most_common()], "none"),
        _bullets(slowest, "none: each match came from a job" if detail.visits else "no visit"),
        _bullets([f"{plain(visit.match)}: {visit.rejected_items} items" for visit in rejected], "none"),
    )


def _blocks(*blocks: str | None) -> str:
    """The blocks of a text (a paragraph, or a list), with one empty line between two blocks. In Markdown a text
    line directly after a list item is a part of that item, so a list and the text around it must be separate
    blocks. A block that is `None` or empty is left out."""
    return "\n\n".join(block for block in blocks if block)


def _bullets(items: Sequence[str], none: str) -> str:
    return "\n".join(f"- {item}" for item in items) if items else f"- {none}"


def _relations(tables: Sequence[str], views: Sequence[str]) -> list[str]:
    return [f"`{name}` (table)" for name in tables] + [f"`{name}` (view)" for name in views]


def _overview(detail: CardDetail) -> str:
    card = detail.record.card
    return _blocks(
        f"**{card.name}** — type `{card.type}`, lifecycle status `{card.status}`.",
        card.description or "This card has no description.",
        f"Note: {card.note}" if card.note else "Note: none. The card is plainly active.",
    )


#: What the two charts of the Execution section show. A chart has no title of its own, so the sentence names each by
#: its kind.
_CHARTS: Final = (
    "The distribution chart shows the match times of the last run. The trend chart shows the median match time over "
    "the last runs; lower is better."
)
#: What the text of the charts adds when a visit of the last run came from a job.
_CHART_JOBS: Final = "A match from a job is not in the distribution chart: the run did not compute it."


def _charts(detail: CardDetail) -> str:
    served = any(visit.computed_in == "job" for visit in detail.visits)
    return f"{_CHARTS} {_CHART_JOBS}" if served else _CHARTS


def _execution(detail: CardDetail) -> str:
    record = detail.record
    run = record.last_run
    if run is None:
        return f"The card has no last run: {record.missing or 'not run'}."
    budget = ", ".join(f"{name} {duration_text(seconds)}" for name, seconds in detail.budget.items())
    facts = [
        f"Layer: {run.layer}" if run.layer is not None else "Layer: not a compute layer",
        f"Backend: {code(run.backend)}" if run.backend else "Backend: not recorded for this card",
        f"Library versions: {code(run.library_versions)}"
        if run.library_versions
        else "Library versions: not recorded for this card",
        f"Platform of the last run: {plain(_platform(run))}",
        f"Compute budget in force (saved settings): {budget}" if budget else "Compute budget in force: not readable",
        f"Last run: started {utc_text(run.started_at)}, status {run.state}, {_entities(run)}.",
        f"Changed since the card's previous finished run: {', '.join(run.changed) if run.changed else 'nothing'}.",
    ]
    cut = (
        f"The run table shows the newest {RUN_LIST_CAP} runs; the card has more."
        if detail.runs_cut
        else "The run table shows every run of the card."
    )
    if record.card.type != "compute":
        columns = (
            "In the run table, Duration is the time of the card's part of the run: its builds, or the module runs "
            "of its provider. The match times are of a compute card only."
        )
    else:
        columns = (
            "In the run table, First match, Median and 90th pct are the time for one written match: lower is "
            "better. From jobs is the number of matches whose rows HF Jobs computed, of the matches with a stored "
            "result. The three match times leave those matches out: the run did not compute them. Cost is an "
            "estimate in USD; with HF Jobs it names the process part and the jobs part. Changed names what differs "
            "from the card's previous finished run (for example the instance type, the code or a library version), "
            "so it can explain a slower run."
        )
    return _blocks(_bullets(facts, "no fact"), cut, columns)


def _share(value: float) -> str:
    return f"{value * 100:.2f} %"


def _measures(detail: CardDetail) -> list[str]:
    """Each measure of the card's last run with its value and its limit."""
    record = detail.record
    limits = record.card.monitoring
    measures: list[str] = []
    shares = {(item.kind, item.reason): item for item in detail.item_sums}
    for item in detail.item_sums:
        if item.kind == "input":
            measures.append(f"Input items: {item.items}.")
        elif item.kind == "warning":
            measures.append(f"Warnings of class {code(item.reason)}: {item.items}. None is good.")
        else:
            share = _share(item.share) if item.share is not None else "no share (no input)"
            limit = limits.rejected_share.get(item.reason) if item.kind == "rejected" else None
            held = f"; limit {_share(limit)}" if limit is not None else "; no limit set"
            good = " Lower is better." if item.kind == "rejected" else " By design, not a defect."
            measures.append(f"{item.kind.capitalize()} {code(item.reason)}: {item.items} items, {share}{held}.{good}")
    for reason, limit in limits.rejected_share.items():
        if ("rejected", reason) not in shares:
            measures.append(f"Rejected {code(reason)}: none in the last run; limit {_share(limit)}.")
    run = record.last_run
    if limits.written_process_factor is not None:
        value = _seconds(run.median_written_seconds if run else None, "no value")
        measures.append(
            f"Median process time of a written match: {value}; "
            f"limit {limits.written_process_factor:g} times the baseline."
        )
    if limits.done_check_factor is not None:
        value = _seconds(run.median_done_check_seconds if run else None, "no value")
        measures.append(
            f"Median check time of a current match: {value}; limit {limits.done_check_factor:g} times the baseline."
        )
    measures.append(f"Freshness: {_freshness(record)}.")
    return measures


def _visits_note(detail: CardDetail) -> str:
    """What the visit table shows, and whether it is cut; or why the card has no visit."""
    if detail.record.card.type != "compute":
        return "This card visits no match: it is not a compute card."
    columns = (
        "The visit table lists the match visits of the last run, in the order of the run. Check, Build, Score and "
        "Write are the four parts of the time of a visit: the skip check, the build of the input, the calculation, "
        "and the write of the result. Computed in says where the rows of a visit were computed: this run, or an HF "
        "Job with the compute time of its units and their processor. A visit from a job reads `in a job` for Build "
        "and Score: the run did not do that work. Rejected is the number of input items that the card did not use: "
        "none is good."
        if detail.visits
        else ""
    )
    cut = (
        f"The visit list shows the first {MATCH_LIST_CAP} visits of the run; the run has more."
        if detail.visits_cut
        else ""
    )
    return _blocks(columns, cut)


def _cost(detail: CardDetail) -> str:
    record = detail.record
    run = record.last_run
    if record.card.type != "compute":
        return (
            "This card is not priced. Only a compute card has a cost estimate: the time of a view, of the mart and of "
            "a source is a part of the run's dbt or ingestion step. The spend of a whole run is on the Monitoring page."
        )
    rate = (
        f"{usd_text(run.rate_usd_per_hour)} an hour (rate table of {plain(run.rate_table_date or 'no date')})"
        if run and run.rate_usd_per_hour is not None
        else "no rate: the platform `local` is free, or the instance type is not in the rate table"
    )
    final = record.job_spend_final
    last = _with_jobs(_usd(run.cost_usd, run.cost_note), run.job_spend_usd, run.job_spend_final) if run else "no run"
    figures = [
        f"Cost estimate of the last run: {plain(last)}",
        f"Sum over the last {WINDOW_DAYS} days: "
        f"{plain(_with_jobs(_usd(record.cost_30d_usd, record.cost_note), record.job_spend_30d_usd, final))}",
        f"Mean for a run: "
        f"{plain(_with_jobs(_usd(record.mean_cost_usd, record.cost_note), record.mean_job_spend_usd, final))}",
        f"Rate: {rate}",
    ]
    return _blocks(
        _bullets(figures, "no figure"),
        "The process part is the card's process time at a dated rate. It is an estimate, not billed cost. "
        f"{_JOBS_HELP} The spend of a whole run is on the Monitoring page.",
    )


def _provenance(detail: CardDetail) -> str:
    card = detail.record.card
    if card.references:
        return _bullets(
            [f"{ref.citation} — {ref.role} (copied from `{ref.source}`)" for ref in card.references],
            "none",
        )
    if card.no_reference_note:
        return card.no_reference_note
    return "This card has no method of its own, so it has no reference."


def _source(detail: CardDetail) -> str:
    card = detail.record.card
    if card.source is None:
        return card.idempotency or "This card has no code of its own: dbt builds it, or a source delivers it."
    return _blocks(
        card.idempotency, _bullets([f"Module: `{card.source.module}`", f"Test: `{card.source.test}`"], "no code")
    )
