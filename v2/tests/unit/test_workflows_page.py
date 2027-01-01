"""The AI/ML Workflows page (telemetry spec C3, C4, C8): the stats bar, the graph, the run timeline, the card table
with its filters, and the detail view of one card. The page reads `services.workflows` only; these tests give it a
fake service with typed records."""

from __future__ import annotations

import math
from collections.abc import Iterable, Iterator
from dataclasses import fields, replace
from datetime import UTC, datetime, timedelta, timezone
from html import escape
from itertools import pairwise
from types import SimpleNamespace
from typing import Any, cast, get_args

import defusedxml.ElementTree
import pytest
from colourkit import LINE_MINIMUM, TEXT_MINIMUM, contrast
from lakekit import LakeKit
from workflowkit import as_release_before, create_views, seed, unit, visit

from lakehouse.cards import SLICE_CARDS, CardLimits, WorkflowCard
from lakehouse.observability import LogRecord
from lakehouse.services.workflows import (
    CardDetail,
    CardRecord,
    CardRun,
    CardRunState,
    CardVisit,
    Freshness,
    ItemSum,
    LimitBreach,
    TimelineItem,
    WorkflowOverview,
    WorkflowPage,
    WorkflowService,
    WorkflowStats,
)
from lakehouse.ui import filter_state
from lakehouse.ui.cells import cell_class
from lakehouse.ui.pages import workflows
from lakehouse.ui.pages._workflows_charts import TimelineBar, build_timeline_svg, svg_height
from lakehouse.ui.pages._workflows_dag import build_dag_html
from lakehouse.ui.pages._workflows_data import (
    ALL,
    HELP,
    RUN_HEADERS,
    STAT_HELP,
    STATS,
    TABLE_HEADERS,
    VISIT_HEADERS,
    DetailTexts,
    card_row,
    detail_texts,
    filter_records,
    node_marks,
    run_rows,
    stats_cells,
    timeline_bars,
    trend_points,
    visit_rows,
)
from lakehouse.ui.palette import PALETTE, TYPE_FILL, state_colour
from lakehouse.ui.shell import ANON_VIEWABLE_ROUTES, PAGE_MODULES
from lakehouse.ui.template import (
    Content,
    Control,
    Expandable,
    PageConfig,
    Prose,
    RawHtml,
    Section,
    Table,
    Text,
    build_page,
    frame_height,
    iter_elements,
)
from lakehouse.ui.text import code, plain

T0 = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
#: The cards of the slice with no limit: a test sets the limits that it needs, so that no test of the page
#: depends on the measured values of `cards/slice.py`.
_BY_ID = {card.id: card.model_copy(update={"monitoring": CardLimits()}) for card in SLICE_CARDS}


def _run(**changes: Any) -> CardRun:
    base = CardRun(
        run_id="r1",
        started_at=T0,
        state="ok",
        trigger="schedule",
        platform="hf_jobs",
        platform_is_default=False,
        instance_type="cpu-basic",
        processor="AMD EPYC 7R13",
        matches={"written": 2, "done": 1, "empty": 0, "failed": 0, "deferred": 0},
        rows=100,
        check_seconds=0.26,
        work_seconds=3.85,
        first_written_seconds=3.0,
        median_written_seconds=2.0,
        p90_written_seconds=2.8,
        cost_usd=0.0012,
        cost_note=None,
        changed=(),
        duration_seconds=60.0,
        builds=1,
        layer=1,
        backend="numba",
        library_versions="silly-kicks=4.145.0",
        rate_usd_per_hour=0.01,
        rate_table_date="2026-10-26",
        median_done_check_seconds=0.05,
        served_matches=0,
        job_spend_usd=0.0,
        job_spend_final=True,
    )
    return replace(base, **changes)


def _record(
    card_id: str = "pitch_control", *, run: CardRun | None = None, card: WorkflowCard | None = None, **changes: Any
) -> CardRecord:
    base = CardRecord(
        card=card or _BY_ID[card_id],
        last_run=run if run is not None else _run(),
        missing=None,
        cost_30d_usd=0.036,
        mean_cost_usd=0.0012,
        cost_note=None,
        freshness="no limit",
        freshness_hours=24.0,
        breaches=(),
        limit_notes={},
        job_spend_30d_usd=0.0,
        mean_job_spend_usd=0.0,
        job_spend_final=True,
    )
    return replace(base, **changes)


def _missing(card_id: str, missing: str) -> CardRecord:
    return _record(
        card_id,
        last_run=None,
        missing=missing,
        cost_30d_usd=None,
        mean_cost_usd=None,
        cost_note="not priced",
        freshness="never run",
        freshness_hours=None,
        job_spend_30d_usd=None,
        mean_job_spend_usd=None,
        job_spend_final=None,
    )


def _visit(match: str, outcome: str = "written", **changes: Any) -> CardVisit:
    """A visit as the service gives it. The process time is what the view gives: the sum of the four parts, unless
    the test names another value to show which of the two a reader takes."""
    base = CardVisit(
        match=match,
        outcome=outcome,
        rows=10 if outcome == "written" else 0,
        check_ms=5,
        build_ms=100,
        score_ms=800,
        write_ms=95,
        process_ms=0,
        error_type=None,
        started_at=T0,
        span_id="a" * 16,
        rejected_items=0,
        computed_in="run",
        unit_seconds=None,
        cpu_model=None,
    )
    made = replace(base, **changes)
    if "process_ms" in changes:
        return made
    return replace(made, process_ms=made.check_ms + made.build_ms + made.score_ms + made.write_ms)


def _detail(record: CardRecord | None = None, **changes: Any) -> CardDetail:
    base = CardDetail(
        record=record or _record(),
        runs=(_run(),),
        runs_cut=False,
        visits=(_visit("Germany v Scotland, 2024-06-14"),),
        visits_cut=False,
        item_sums=(ItemSum("input", "", 1000, None),),
        reads=("Tracking frames", "Tracking ball + possession"),
        read_by=("Tracking metrics mart",),
        budget={
            "budget": 21300,
            "startup allowance": 300,
            "finish reserve": 450,
            "layer 2 reserve": 7200,
            "worst match": 105,
        },
    )
    return replace(base, **changes)


def _stats(**changes: Any) -> WorkflowStats:
    base = WorkflowStats(
        cards_by_type={"source": 7, "compute": 8, "view": 1, "mart": 1, "sink": 1},
        freshness={"fresh": 3, "stale": 1, "never run": 10, "no limit": 4},
        cost_30d_usd=0.42,
        rate_table_date="2026-10-26",
        last_full_run_at=T0,
        median_first_match_seconds=4.5,
        breaches_last_run=1,
        job_spend_30d_usd=0.0,
        job_spend_final=True,
        served_matches_last_run=0,
    )
    return replace(base, **changes)


#: The eight sections of the detail view, in the v1 order (telemetry spec C4).
_DETAIL_SECTIONS = (
    "Overview",
    "Data Flow",
    "Execution",
    "Monitoring",
    "Cost Transparency",
    "Academic Provenance",
    "Dependencies",
    "Idempotency & Source Code",
)
#: The variable of a text of the detail view is this prefix and the name of its field in `DetailTexts`.
_DETAIL = "workflows_detail_"


def _distribution_words(detail: CardDetail) -> list[str]:
    """The texts of the distribution chart of the page, for `pitch_control` with this detail."""
    fake, state = _Workflows(_all_records(), details={"pitch_control": detail}), _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "pitch_control")
    chart = defusedxml.ElementTree.fromstring(str(state.workflows_distribution_html))
    return [node.text or "" for node in chart.iter() if node.tag.endswith("text")]


def _detail_view() -> Section:
    """The detail view of the page: the section whose title is the name of the selected card."""
    [view] = [
        element
        for element in workflows.CONFIG.body
        if isinstance(element, Section) and element.subtitle_var == f"{_DETAIL}name"
    ]
    return view


def _part(section: str) -> Section:
    """One of the eight sections of the detail view."""
    [part] = [item for item in _detail_view().items if isinstance(item, Section) and item.subtitle == section]
    return part


def _shown(items: Iterable[object], texts: DetailTexts) -> Iterator[str]:
    """What a reader sees of the elements, from top to bottom: the title of each section inside them, and each text
    of the detail view that is not empty."""
    for item in items:
        if isinstance(item, Section):
            yield item.subtitle
            yield from _shown(item.items, texts)
        elif isinstance(item, Text) and item.var.startswith(_DETAIL):
            value: str = getattr(texts, item.var.removeprefix(_DETAIL))
            if value:
                yield value


def _texts_of(detail: CardDetail, section: str) -> str:
    """One section of the detail view of a card as the page shows it: the texts of its `Section` of the page config,
    in their order, with the title of each section inside it."""
    return "\n\n".join(_shown(_part(section).items, detail_texts(detail)))


def _no_empty_cell_and_no_bare_zero(row: dict[str, str]) -> None:
    assert list(row) == list(TABLE_HEADERS)
    for header, cell in row.items():
        assert cell.strip(), header
        assert cell.strip() not in ("0", "0.0", "-", "—", "None", "nan"), (header, cell)


# --- the table --------------------------------------------------------------------------------------------------------


def test_the_table_has_the_v1_columns_and_the_note() -> None:
    assert TABLE_HEADERS == (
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
    assert list(card_row(_record())) == list(TABLE_HEADERS)


def test_every_header_and_every_stat_has_help_text() -> None:
    assert set(HELP) == set(TABLE_HEADERS) and set(STAT_HELP) == set(STATS)
    assert len(STATS) == 6
    for name, help_text in (*HELP.items(), *STAT_HELP.items()):
        assert len(help_text.split()) >= 8, name  # a sentence, not a label
    for name in ("First match", "Guard Duration", "Workflow Duration", "Cost (30d)", "Avg/Run"):
        assert "ower is better" in HELP[name], name  # which direction is good
    for name in ("First match", "Guard Duration", "Workflow Duration"):
        assert "(ms, s, min or h)" in HELP[name], name  # the units that a duration can have
    first = STAT_HELP["Median first match"]
    assert "ower is better" in first and "(ms, s, min or h)" in first
    assert "USD" in HELP["Cost (30d)"] and "USD" in HELP["Avg/Run"]
    assert "numba" in HELP["First match"] and "warm caches" in HELP["First match"]  # what the first match includes
    for state in ("ok", "partial", "failed", "running", "interrupted"):
        assert state in HELP["Status"], state


def test_the_column_help_is_one_closed_panel_with_14_entries() -> None:
    # Spec C8: each column has its help text on the page. A table header has no tooltip in Taipy, so the texts are
    # in a panel directly under the table. The panel is closed when the page loads (spec C9.3).
    [cards] = [
        element for element in workflows.CONFIG.body if isinstance(element, Section) and element.subtitle == "Cards"
    ]
    items = list(cards.items)
    [table] = [
        index
        for index, element in enumerate(items)
        if isinstance(element, Table) and element.var == "workflows_cards_rows"
    ]
    panel = items[table + 1]  # directly under the table
    assert isinstance(panel, Expandable)
    assert (panel.title, panel.expanded) == ("What the columns show", False)
    entries = [entry.markdown for entry in panel.items if isinstance(entry, Prose)]
    assert entries == [f"**{header}**: {HELP[header]}" for header in TABLE_HEADERS]
    assert len(panel.items) == len(TABLE_HEADERS) == 14
    assert [panel] == [element for element in iter_elements(workflows.CONFIG.body) if isinstance(element, Expandable)]


def test_a_time_is_shown_in_utc_whatever_zone_the_lake_session_has() -> None:
    # DuckDB gives a time with a zone in the zone of its session, which is the machine's. On the Mac lake (New York
    # time) the page showed "2026-11-25 20:55 UTC" for a run that started at 2026-11-26 01:55 UTC (seen 2026-11-26).
    eastern = datetime(2026, 11, 25, 20, 55, tzinfo=timezone(timedelta(hours=-5)))
    run = _run(started_at=eastern, median_written_seconds=2.0)
    assert card_row(_record(run=run))["Last Run"] == "2026-11-26 01:55 UTC"
    values = {cell.label: cell.value for cell in stats_cells(_stats(last_full_run_at=eastern))}
    assert values["Last full run"] == "2026-11-26 01:55 UTC"
    detail = _detail(_record(run=run), runs=(run,))
    assert run_rows(detail)[0]["Started"] == "2026-11-26 01:55 UTC"
    assert "started 2026-11-26 01:55 UTC" in detail_texts(detail).execution
    # the label of a run in the trend chart: the one form of a time (spec O9), as everywhere on the page
    assert trend_points(detail) == [("2026-11-26 01:55 UTC", 2.0)]


def test_the_trend_points_are_the_runs_that_wrote_a_match_the_oldest_first() -> None:
    older = _run(run_id="r1", started_at=T0, median_written_seconds=3.0)
    idle = _run(run_id="r2", started_at=T0 + timedelta(days=1), median_written_seconds=None)
    newer = _run(run_id="r3", started_at=T0 + timedelta(days=2), median_written_seconds=2.5)
    detail = _detail(_record(run=newer), runs=(newer, idle, older))  # the service gives the newest first
    assert trend_points(detail) == [("2026-11-25 03:00 UTC", 3.0), ("2026-11-27 03:00 UTC", 2.5)]


def test_a_time_with_no_zone_is_refused() -> None:
    # "UTC" under a time that names no zone would be a guess
    with pytest.raises(ValueError, match="no zone"):
        card_row(_record(run=_run(started_at=datetime(2026, 11, 25, 20, 55))))  # a time with no zone: the case


def test_a_run_with_every_match_current_gives_the_reason_for_its_zero_work_time() -> None:
    # The usual night has no new match: the card checks every match and works on none. Seen on the Mac lake on
    # 2026-11-26: the cell said "0 s" beside "169 done", with no reason.
    current = {"written": 0, "done": 169, "empty": 0, "failed": 0, "deferred": 0}
    quiet = _run(matches=current, work_seconds=0.0, check_seconds=101.3, first_written_seconds=None)
    row = card_row(_record(run=quiet))
    _no_empty_cell_and_no_bare_zero(row)
    assert row["Workflow Duration"] == "0 s (every match was current)"
    assert (row["Guard Duration"], row["First match"], row["Entities"]) == ("101.3 s", "no match written", "169 done")
    # a run that worked on a match keeps its time, also when it wrote none
    failed = _run(matches={"written": 0, "done": 3, "empty": 0, "failed": 1, "deferred": 0}, work_seconds=2.5)
    assert card_row(_record(run=failed))["Workflow Duration"] == "2.5 s"
    # a view has no match: its time is the time of its builds, as before
    assert card_row(_record("fct_actions", run=_run(matches={}, work_seconds=0.327)))["Workflow Duration"] == "327 ms"


def test_a_row_of_a_compute_card_has_its_figures_with_units() -> None:
    row = card_row(_record())
    _no_empty_cell_and_no_bare_zero(row)
    assert (row["Name"], row["Type"], row["Trigger"], row["Status"]) == ("Pitch control", "compute", "schedule", "ok")
    assert row["Platform"] == "hf_jobs · cpu-basic · AMD EPYC 7R13"
    assert row["Last Run"] == "2026-11-25 03:00 UTC"
    assert (row["First match"], row["Guard Duration"], row["Workflow Duration"]) == ("3.0 s", "260 ms", "3.9 s")
    assert row["Entities"] == "2 written, 1 done"  # an outcome with no match is left out
    assert (row["Cost (30d)"], row["Avg/Run"]) == ("0.0360 USD", "0.0012 USD")
    assert row["Freshness"] == "24.0 h old, no limit set"
    assert row["Note"] == "none"


@pytest.mark.parametrize(
    ("record", "header", "cell"),
    [
        (_missing("shape_graphs", "not run"), "Status", "not run"),
        (_missing("publish", "planned"), "Status", "planned"),
        (_missing("fct_tracking_metrics", "no telemetry for this run"), "Status", "no telemetry for this run"),
        (_missing("shape_graphs", "not run"), "Cost (30d)", "not priced"),
        (
            _record(
                run=_run(
                    state="running",
                    platform=None,
                    processor=None,
                    instance_type=None,
                    trigger=None,
                    cost_usd=None,
                    cost_note="run not finished",
                    duration_seconds=None,
                )
            ),
            "Status",
            "running",
        ),
        (
            _record(run=_run(state="interrupted", platform=None, processor=None, instance_type=None)),
            "Status",
            "interrupted",
        ),
    ],
)
def test_a_missing_value_shows_its_reason(record: CardRecord, header: str, cell: str) -> None:
    row = card_row(record)
    assert row[header] == cell
    _no_empty_cell_and_no_bare_zero(row)


def test_a_card_with_no_run_says_why_in_every_run_cell() -> None:
    row = card_row(_missing("shape_graphs", "not run"))
    for header in (
        "Platform",
        "Trigger",
        "Status",
        "Last Run",
        "First match",
        "Guard Duration",
        "Workflow Duration",
        "Entities",
    ):
        assert row[header] == "not run", header
    assert row["Freshness"] == "never run"
    planned = card_row(_missing("publish", "planned"))
    # the page adds the status of a card that is not active; the name of the card does not hold it too
    assert planned["Freshness"] == "planned" and planned["Name"] == "HF publish (planned)"


def test_an_unfinished_run_says_what_is_not_known_yet() -> None:
    run = _run(state="running", platform=None, processor=None, instance_type=None, trigger=None, duration_seconds=None)
    row = card_row(_record(run=run))
    assert (row["Platform"], row["Trigger"]) == ("not known yet", "not known yet")


def test_a_default_platform_is_marked() -> None:
    run = _run(platform="local", platform_is_default=True, instance_type=None, processor="Apple M4")
    assert card_row(_record(run=run))["Platform"] == "local (default) · Apple M4"
    named = _run(platform="local", platform_is_default=False, instance_type=None, processor="Apple M4")
    assert card_row(_record(run=named))["Platform"] == "local · Apple M4"


def test_a_compute_card_with_no_visit_says_no_match_visited_and_another_card_says_not_priced() -> None:
    unvisited = _run(
        matches={"written": 0, "done": 0, "empty": 0, "failed": 0, "deferred": 0},
        rows=0,
        check_seconds=0.0,
        work_seconds=0.0,
        first_written_seconds=None,
        median_written_seconds=None,
        p90_written_seconds=None,
        cost_usd=0.0,
        cost_note="no match visited",
    )
    row = card_row(_record(run=unvisited, cost_30d_usd=0.0, mean_cost_usd=0.0, cost_note="no match visited"))
    _no_empty_cell_and_no_bare_zero(row)
    assert row["Entities"] == "no match visited" and row["First match"] == "no match written"
    # a duration of zero has its reason, not a bare "0 s"
    assert (row["Guard Duration"], row["Workflow Duration"]) == ("no match visited", "no match visited")
    deferred = replace(unvisited, matches={"written": 0, "done": 0, "empty": 0, "failed": 0, "deferred": 7})
    late = card_row(_record(run=deferred))
    assert (late["Entities"], late["Guard Duration"]) == ("7 deferred", "no match visited")
    assert row["Cost (30d)"] == "0 USD (no match visited)" and row["Avg/Run"] == "0 USD (no match visited)"
    model = _run(
        matches={}, rows=None, check_seconds=None, first_written_seconds=None, cost_usd=None, cost_note="not priced"
    )
    view = card_row(_record("fct_actions", run=model, cost_30d_usd=None, mean_cost_usd=None, cost_note="not priced"))
    _no_empty_cell_and_no_bare_zero(view)
    assert (view["Cost (30d)"], view["Avg/Run"]) == ("not priced", "not priced")
    assert view["First match"] == "not a compute card" and view["Entities"] == "not counted for this card"
    local = card_row(_record(cost_30d_usd=0.0, mean_cost_usd=0.0, cost_note="no charge for a local run"))
    assert local["Cost (30d)"] == "0 USD (no charge for a local run)"


def test_a_freshness_cell_gives_the_age_and_the_limit() -> None:
    card = _BY_ID["pitch_control"].model_copy(update={"monitoring": CardLimits(freshness_hours=36.0)})
    fresh = card_row(_record(card=card, freshness="fresh", freshness_hours=24.0))
    stale = card_row(_record(card=card, freshness="stale", freshness_hours=40.0))
    assert (fresh["Freshness"], stale["Freshness"]) == (
        "fresh (24.0 h old, limit 36.0 h)",
        "stale (40.0 h old, limit 36.0 h)",
    )
    # An age is a duration, so it has the one form of a duration (spec O9). With whole hours, a run of 24 minutes
    # ago showed as "0 h old".
    new = card_row(_record(card=card, freshness="fresh", freshness_hours=0.4))
    assert new["Freshness"] == "fresh (24.0 min old, limit 36.0 h)"


def test_a_card_that_ran_and_has_no_run_without_a_failure_does_not_say_never_run_alone() -> None:
    # The card ran: its Status cell says `failed`. So "never run" alone would be a false statement beside it.
    failed = _record(run=_run(state="failed"), freshness="never run", freshness_hours=None)
    assert card_row(failed)["Freshness"] == "never run without a failure"
    assert "- Freshness: never run without a failure." in detail_texts(_detail(failed)).measures.splitlines()
    assert card_row(_missing("spadl_actions:idsse", "not run"))["Freshness"] == "never run"  # a card with no run
    for help_text in (HELP["Freshness"], STAT_HELP["Freshness"]):
        assert "no run with no failure yet" in help_text  # what the word `never run` covers


def test_a_card_that_is_not_active_says_so_in_its_name_and_its_note() -> None:
    card = _BY_ID["pitch_control"].model_copy(update={"status": "incomplete", "note": "one provider is missing"})
    row = card_row(_record(card=card))
    assert (row["Name"], row["Note"]) == ("Pitch control (incomplete)", "one provider is missing")


# --- the stats bar and the filters ------------------------------------------------------------------------------------


def test_the_stats_bar_has_six_figures_with_words_for_a_figure_that_is_missing() -> None:
    """Spec C9.1: a figure has a value and, under it, a detail. The words of a figure are those of the page before
    the split; the freshness is new: the fresh cards of the cards that are fresh or stale."""
    cells = stats_cells(_stats())
    assert [cell.label for cell in cells] == list(STATS)
    shown = {cell.label: (cell.value, cell.detail) for cell in cells}
    assert shown["Workflows"] == ("18", "7 source, 8 compute, 1 view, 1 mart, 1 sink")
    assert shown["Freshness"] == ("3 of 4 fresh", "1 stale, 10 never run, 4 with no limit")
    assert shown["Compute cost (30 days)"] == ("0.4200 USD", "estimate at the rates of 2026-10-26")
    assert shown["Last full run"] == ("2026-11-25 03:00 UTC", "")
    assert shown["Median first match"] == ("4.5 s", "in the last run")
    assert shown["Limits breached"] == ("1", "in the last run")
    empty = _stats(cost_30d_usd=None, last_full_run_at=None, median_first_match_seconds=None, breaches_last_run=None)
    missing = {cell.label: (cell.value, cell.detail) for cell in stats_cells(empty)}
    assert missing["Compute cost (30 days)"] == ("no priced run", "")
    assert missing["Last full run"] == ("no full run yet", "")
    assert missing["Median first match"] == ("no match written", "in the last run")
    assert missing["Limits breached"] == ("no run to check", "")
    [breached] = [cell for cell in stats_cells(_stats(breaches_last_run=0)) if cell.label == "Limits breached"]
    assert (breached.value, breached.detail) == ("none", "in the last run")  # never a bare zero
    undated = {cell.label: cell.detail for cell in stats_cells(_stats(rate_table_date=None))}
    assert undated["Compute cost (30 days)"] == "estimate"
    # no card has a limit and a run with no failure: "0 of 0 fresh" would be two bare zeros
    unjudged = _stats(freshness={"fresh": 0, "stale": 0, "never run": 14, "no limit": 4})
    [freshness] = [cell for cell in stats_cells(unjudged) if cell.label == "Freshness"]
    assert (freshness.value, freshness.detail) == ("no card to check yet", "0 stale, 14 never run, 4 with no limit")


def test_the_page_declares_six_stat_cards_each_with_a_help_text() -> None:
    """Spec C9.1: the stats bar is the template's. The page gives each figure its label, its variables and its help
    text. The page built the bar as one Markdown text before, with a bold label and an italic help line."""
    cards = workflows.CONFIG.stats
    assert [card.label for card in cards] == list(STATS)
    assert [card.label for card in cards] == [
        "Workflows",
        "Freshness",
        "Compute cost (30 days)",
        "Last full run",
        "Median first match",
        "Limits breached",
    ]
    for card in cards:
        assert card.help_text == STAT_HELP[card.label], card.label
    # a figure with a second line has a variable for it: no second line is made and then not shown
    for card, figure in zip(cards, stats_cells(_stats()), strict=True):
        assert bool(card.detail_var) == bool(figure.detail), card.label
    assert [card.label for card in cards if not card.detail_var] == ["Last full run"]


def test_a_stat_value_from_data_is_plain_text() -> None:
    # The template binds the value and the detail of a figure to a text with no markup. So a text from the lake
    # shows as it is written, and it can add no markup. (As one Markdown text, the bar needed an escape.)
    figures = {cell.label: cell for cell in stats_cells(_stats(rate_table_date="2026-10-26 *x*"))}
    assert figures["Compute cost (30 days)"].detail == "estimate at the rates of 2026-10-26 *x*"
    markup = build_page(workflows.CONFIG)
    for card in workflows.CONFIG.stats:
        assert f"<|{{{card.var}}}|text|>" in markup, card.var
        if card.detail_var:
            assert f"<|{{{card.detail_var}}}|text|>" in markup, card.detail_var


def test_the_filters_are_type_status_and_freshness() -> None:
    planned = _missing("publish", "planned")
    records = [
        _record("pitch_control", freshness="fresh"),
        _record("shape_graphs", freshness="stale"),
        _record("fct_actions", freshness="no limit"),
        planned,
    ]
    assert filter_records(records) == records
    assert [r.card.id for r in filter_records(records, card_type="compute")] == ["pitch_control", "shape_graphs"]
    assert [r.card.id for r in filter_records(records, status="planned")] == ["publish"]
    assert [r.card.id for r in filter_records(records, freshness="stale")] == ["shape_graphs"]
    assert [r.card.id for r in filter_records(records, card_type="compute", freshness="fresh")] == ["pitch_control"]
    assert filter_records(records, card_type="mart") == []
    assert filter_records(records, card_type=ALL, status=ALL, freshness=ALL) == records
    controls = {control.var: control for control in workflows.CONFIG.sidebar_widgets}
    assert {"workflows_type", "workflows_status", "workflows_freshness", "workflows_selected"} <= set(controls)
    assert all(control.help for control in controls.values())  # each filter says what it does


def test_warnings_are_shown_by_card_and_never_summed_over_cards() -> None:
    # A warning in a build that two cards share counts for each of them (plan decision 6). A sum over cards would
    # count it twice, so the page has no such sum: warnings are in the detail of one card only.
    for label in (*TABLE_HEADERS, *STATS):
        assert "arning" not in label
    figures = " ".join(f"{cell.value} {cell.detail}" for cell in stats_cells(_stats()))
    shown = figures + " ".join(card_row(_record()).values())
    assert "arning" not in shown
    sums = (ItemSum("input", "", 100, None), ItemSum("warning", "RuntimeWarning", 4, None))
    assert "Warnings of class `RuntimeWarning`: 4" in detail_texts(_detail(item_sums=sums)).measures


# --- the detail view --------------------------------------------------------------------------------------------------


def test_the_detail_view_has_one_section_for_each_of_the_eight() -> None:
    """Spec C9.2: the detail view is one section with the name of the card as its title. It holds one section for
    each of the eight sections of v1, in the v1 order, and nothing else. No page code writes a heading."""
    view = _detail_view()
    assert all(isinstance(item, Section) for item in view.items)
    assert [item.subtitle for item in view.items if isinstance(item, Section)] == list(_DETAIL_SECTIONS)
    detail = _detail()
    assert detail_texts(detail).name == _BY_ID["pitch_control"].name  # the title of the view
    texts = {section: _texts_of(detail, section) for section in _DETAIL_SECTIONS}
    assert all(len(shown.split()) >= 5 for shown in texts.values())
    card = _BY_ID["pitch_control"]
    assert card.description in texts["Overview"] and "`compute`" in texts["Overview"]
    assert (
        "`fct_tracking_frames` (view)" in texts["Data Flow"] and "`pitch_control_values` (table)" in texts["Data Flow"]
    )
    assert "Backend: `numba`" in texts["Execution"]
    # the budget of the saved settings, each time in the one form of a duration (spec O9)
    assert (
        "Compute budget in force (saved settings): budget 5.9 h, startup allowance 5.0 min, finish reserve 7.5 min, "
        "layer 2 reserve 2.0 h, worst match 105.0 s"
    ) in texts["Execution"]
    assert (
        "Spearman (2017)" in texts["Academic Provenance"]
        and "workflow-cards/wf-pitch-control.yaml" in texts["Academic Provenance"]
    )
    assert "- Tracking frames" in texts["Dependencies"] and "- Tracking metrics mart" in texts["Dependencies"]
    assert "src/lakehouse/compute/pitch_control.py" in texts["Idempotency & Source Code"]
    assert "input key" in texts["Idempotency & Source Code"]
    assert "not billed cost" in texts["Cost Transparency"] and "Monitoring page" in texts["Cost Transparency"]
    assert "0.0100 USD an hour (rate table of 2026-10-26)" in texts["Cost Transparency"]


def test_each_text_of_the_detail_view_has_one_place_on_the_page() -> None:
    """The data module gives one text for each `Text` of the detail view, by the name of its variable. A text with
    no element would be made and never shown; an element with no text would stay empty."""
    bound = [
        element.var.removeprefix(_DETAIL)
        for element in iter_elements(_detail_view().items)
        if isinstance(element, Text) and element.var.startswith(_DETAIL)
    ]
    assert len(set(bound)) == len(bound)  # no text is on the page two times
    assert sorted([*bound, "name"]) == sorted(field.name for field in fields(DetailTexts))
    for field in fields(DetailTexts):
        assert getattr(workflows, f"{_DETAIL}{field.name}") == "", field.name  # declared, and empty before a refresh


def test_each_labelled_group_is_a_nested_section() -> None:
    """Spec C9.6, the owner's decision of 2026-11-28: a label with a list under it is a nested `Section`. The label
    is the title of the section, and the list is its text. There are two in Data Flow, six in Monitoring and two in
    Dependencies. The page wrote each as a label line before a list ("Limits breached:")."""

    def groups(section: str) -> list[tuple[str, list[str]]]:
        return [
            (item.subtitle, [inner.var for inner in item.items if isinstance(inner, Text)])
            for item in _part(section).items
            if isinstance(item, Section) and all(isinstance(inner, Text) for inner in item.items)
        ]

    assert groups("Data Flow") == [
        ("Reads", ["workflows_detail_flow_reads"]),
        ("Writes", ["workflows_detail_flow_writes"]),
    ]
    assert groups("Monitoring") == [
        ("Measures of the last run", ["workflows_detail_measures"]),
        ("Limits breached", ["workflows_detail_breaches"]),
        ("Limits with no check", ["workflows_detail_limit_notes"]),
        ("Failed visits by error type", ["workflows_detail_failed_visits"]),
        ("Slowest visits", ["workflows_detail_slowest_visits"]),
        ("Matches with rejected items", ["workflows_detail_rejected_matches"]),
    ]
    assert groups("Dependencies") == [
        ("Reads", ["workflows_detail_reads"]),
        ("Read by", ["workflows_detail_read_by"]),
    ]
    # the text of a group is its list and nothing else: no label line stands before the list
    texts = detail_texts(_detail())
    listed = (
        "flow_reads",
        "flow_writes",
        "measures",
        "breaches",
        "limit_notes",
        "failed_visits",
        "slowest_visits",
        "rejected_matches",
        "reads",
        "read_by",
    )
    for name in listed:
        lines = getattr(texts, name).splitlines()
        assert lines and all(line.startswith("- ") for line in lines), name
    # a list with no item says so in one item
    bare = detail_texts(_detail(_missing("spadl_actions:idsse", "not run"), runs=(), visits=(), reads=(), read_by=()))
    assert (bare.reads, bare.read_by) == ("- no card: it is an input", "- no card")
    assert (bare.breaches, bare.limit_notes) == ("- none", "- none")
    assert (bare.failed_visits, bare.slowest_visits, bare.rejected_matches) == ("- none", "- no visit", "- none")


def test_the_detail_view_shows_what_changed() -> None:
    changed = _run(run_id="r2", started_at=T0 + timedelta(days=1), changed=("instance type", "code"))
    detail = _detail(_record(run=changed), runs=(changed, _run()))
    assert "- Changed since the card's previous finished run: instance type, code." in (
        detail_texts(detail).execution.splitlines()
    )
    rows = run_rows(detail)
    assert [row["Changed"] for row in rows] == ["instance type, code", "nothing"]
    assert list(rows[0]) == list(RUN_HEADERS)
    assert (
        rows[0]["Started"] == "2026-11-26 03:00 UTC" and rows[0]["Median"] == "2.0 s" and rows[0]["90th pct"] == "2.8 s"
    )
    assert rows[0]["Cost"] == "0.0012 USD" and rows[0]["Duration"] == "60.0 s"


def test_the_detail_view_lists_failed_visits_by_error_type() -> None:
    visits = (
        _visit("A v B, 2024-06-14", "failed", error_type="KeyError", score_ms=10),
        _visit("C v D, 2024-06-15", "failed", error_type="KeyError", score_ms=20),
        _visit("E v F, 2024-06-16", "failed", error_type="ValueError", score_ms=30),
        _visit("G v H, 2024-06-17", score_ms=90_000, rejected_items=12),
    )
    texts = detail_texts(_detail(visits=visits))
    assert texts.failed_visits.splitlines() == ["- `KeyError`: 2 visits", "- `ValueError`: 1 visits"]  # most first
    assert texts.slowest_visits.splitlines()[0] == "- G v H, 2024-06-17: 90.2 s"
    assert "- G v H, 2024-06-17: 12 items" in texts.rejected_matches.splitlines()
    rows = visit_rows(_detail(visits=visits))
    assert list(rows[0]) == list(VISIT_HEADERS)
    assert (rows[0]["Error"], rows[3]["Error"], rows[3]["Rejected"], rows[0]["Rejected"]) == (
        "KeyError",
        "none",
        "12 items",
        "none",
    )


def test_the_monitoring_section_gives_each_measure_its_value_and_its_limit() -> None:
    limits = CardLimits(
        rejected_share={"unlinked_action": 0.02, "never_seen": 0.01},
        written_process_factor=1.5,
        done_check_factor=2.0,
        freshness_hours=36.0,
    )
    card = _BY_ID["line_breaking"].model_copy(update={"monitoring": limits})
    sums = (
        ItemSum("input", "", 1000, None),
        ItemSum("excluded", "outside_frame_coverage", 100, 0.1),
        ItemSum("rejected", "unlinked_action", 50, 0.05),
    )
    breach = LimitBreach("line_breaking", "rejected_share:unlinked_action", 0.05, 0.02)
    record = _record(
        card=card,
        breaches=(breach,),
        limit_notes={"written_process_seconds": "no baseline yet (2 of 3 runs)"},
        freshness="fresh",
        freshness_hours=12.0,
    )
    text = _texts_of(_detail(record, item_sums=sums), "Monitoring")
    assert "Rejected `unlinked_action`: 50 items, 5.00 %; limit 2.00 %. Lower is better." in text
    assert "Excluded `outside_frame_coverage`: 100 items, 10.00 %; no limit set. By design, not a defect." in text
    assert "Rejected `never_seen`: none in the last run; limit 1.00 %." in text
    assert "Median process time of a written match: 2.0 s; limit 1.5 times the baseline." in text
    assert "Median check time of a current match: 50 ms; limit 2 times the baseline." in text
    assert "Freshness: fresh (12.0 h old, limit 36.0 h)." in text
    assert (
        "- line\\_breaking: the rejected share for 'unlinked\\_action' is 5.00 % of the input items; "
        "the limit is 2.00 %"
    ) in text
    assert "`written_process_seconds`: no baseline yet (2 of 3 runs)" in text


def test_a_list_in_a_text_has_an_empty_line_before_and_after_it() -> None:
    # In Markdown, a text line directly after a list item is a part of that item. So a list and the text around it
    # are separate blocks, with one empty line between two blocks.
    model = _run(matches={}, rows=None, check_seconds=None, cost_usd=None, cost_note="not priced", backend=None)
    breach = LimitBreach("pitch_control", "written_process_seconds", 9.0, 3.0)
    details = (
        _detail(),
        _detail(_missing("shape_graphs", "not run"), runs=(), visits=(), item_sums=()),
        _detail(_record("fct_actions", run=model, cost_30d_usd=None, mean_cost_usd=None, cost_note="not priced")),
        _detail(_record(breaches=(breach,), limit_notes={"done_check_seconds": "no value this run"}), visits_cut=True),
    )
    checked = 0
    for detail in details:
        texts = detail_texts(detail)
        for field in fields(texts):
            lines = getattr(texts, field.name).splitlines()
            if not lines:
                continue  # a text that this card does not have
            checked += 1
            assert lines[0] and lines[-1], field.name  # no empty line at an edge
            for before, line in pairwise(lines):
                assert before or line, (field.name, "two empty lines")
                if before.startswith("- ") != line.startswith("- "):  # a list starts or ends between the two lines
                    assert not (before and line), (detail.record.card.id, field.name, before, line)
    assert checked >= 4 * 12


def test_the_two_detail_tables_say_what_their_columns_are() -> None:
    """A sentence names its table by what the table holds ("the run table"), never by its place: the sentence and
    the table can move (spec C9.6). The texts said "the table below" and "the list below"."""
    texts = detail_texts(_detail())
    assert (
        "In the run table, First match, Median and 90th pct are the time for one written match: lower is better."
        in texts.execution
    )
    assert "Changed names what differs from the card's previous finished run" in texts.execution
    assert texts.charts == (
        "The distribution chart shows the match times of the last run. The trend chart shows the median match time "
        "over the last runs; lower is better."
    )
    assert "The visit table lists the match visits of the last run, in the order of the run." in texts.visits_note
    # each of the four times has its unit in its cell (the one form of a duration), so the sentence names no unit
    parts = "Check, Build, Score and Write are the four parts of the time of a visit: the skip check"
    assert parts in texts.visits_note
    assert "Rejected is the number of input items that the card did not use: none is good." in texts.visits_note
    unvisited = detail_texts(_detail(visits=()))  # a compute card whose last run visited no match
    assert unvisited.visits_note == "" and unvisited.slowest_visits == "- no visit"
    rows = visit_rows(_detail(visits=(_visit("A v B, 2024-06-14", check_ms=5, build_ms=100, score_ms=90_000),)))
    assert (rows[0]["Check"], rows[0]["Build"], rows[0]["Score"], rows[0]["Write"]) == (
        "5.0 ms",
        "100 ms",
        "90.0 s",
        "95 ms",
    )


def test_a_card_that_visits_no_match_does_not_list_visits() -> None:
    model = _run(matches={}, rows=None, check_seconds=None, cost_usd=None, cost_note="not priced", backend=None)
    record = _record("fct_actions", run=model, cost_30d_usd=None, mean_cost_usd=None, cost_note="not priced")
    detail = _detail(record, runs=(model,), visits=(), item_sums=())
    texts = detail_texts(detail)
    assert texts.visits_note == "This card visits no match: it is not a compute card."
    # the three lists of visits are not made: the page hides their sections
    assert (texts.failed_visits, texts.slowest_visits, texts.rejected_matches) == ("", "", "")
    assert "Freshness: " in texts.measures  # its measures are still there
    assert "The match times are of a compute card only." in texts.execution
    assert "90th pct are the time" not in texts.execution
    assert texts.charts == ""  # the two charts are of match times
    fake = _Workflows([record, *(_missing(card.id, "not run") for card in SLICE_CARDS if card.id != "fct_actions")])
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "fct_actions")
    assert state.workflows_has_detail is True and len(state.workflows_detail_runs["Started"]) == 1
    assert state.workflows_has_visits is False  # no empty visit table, and no visit selector with nothing in it
    assert state.workflows_is_compute is False  # and no section for a list of visits
    assert "no data" in str(state.workflows_distribution_html)
    workflows.on_pick_card(state, _services(_Workflows(_all_records())), "pitch_control")
    assert state.workflows_has_visits is True and state.workflows_is_compute is True
    # what each flag hides: the run table follows the runs; the visit table and the visit selector follow the
    # visits; the three lists of visits follow the type of the card
    body = list(iter_elements(workflows.CONFIG.body))
    gates = {element.var: element.render_var for element in body if isinstance(element, Table)}
    assert gates["workflows_detail_runs"] == "workflows_has_detail"
    assert gates["workflows_detail_visits"] == "workflows_has_visits"
    hidden = {
        element.subtitle: element.render_var for element in body if isinstance(element, Section) and element.render_var
    }
    assert hidden == {
        "Failed visits by error type": "workflows_is_compute",
        "Slowest visits": "workflows_is_compute",
        "Matches with rejected items": "workflows_is_compute",
        "Log lines of one match visit": "workflows_has_visits",
    }


def test_a_cut_list_says_that_it_is_cut() -> None:
    cut = detail_texts(_detail(runs_cut=True, visits_cut=True))
    assert "The run table shows the newest 30 runs; the card has more." in cut.execution
    assert "shows the first 500 visits of the run; the run has more" in cut.visits_note
    whole = detail_texts(_detail())
    assert "The run table shows every run of the card." in whole.execution
    assert "the run has more" not in whole.visits_note


def test_text_from_data_cannot_add_markdown() -> None:  # Review Focus 3
    # A text value of the page is Markdown (CommonMark; the page shows a raw HTML tag as text). In running text, each
    # character that Markdown gives a meaning to gets a backslash, so the page shows the text as it is written.
    assert plain("A&B <FC> *x* _y_ [l](u) #1 | ~") == r"A\&B \<FC\> \*x\* \_y\_ \[l\](u) \#1 \| \~"
    assert plain("a`b") == r"a\`b" and plain("back\\slash") == "back\\\\slash"
    assert plain("![x](https://x.example/p.png)") == r"!\[x\](https://x.example/p.png)"  # no image request
    # A real team name: with no escape, `- 1. FC Köln ...` is a numbered list inside the bullet.
    assert plain("1. FC Köln v 1. FSV Mainz 05") == r"1\. FC Köln v 1. FSV Mainz 05"
    assert (plain("2) x"), plain("- x"), plain("+ x"), plain("---"), plain("=")) == (
        r"2\) x",
        r"\- x",
        r"\+ x",
        r"\---",
        r"\=",
    )
    assert (plain("3.5 s"), plain("2026-10-26"), plain("0.4200 USD")) == ("3.5 s", "2026-10-26", "0.4200 USD")
    assert plain("Germany v Scotland, 2024-06-14") == "Germany v Scotland, 2024-06-14"
    assert plain("  two\n\nblocks\t here ") == "two blocks here"  # one line: the text cannot start a block
    assert plain("") == ""


def test_text_from_data_in_a_code_span_is_literal() -> None:  # Review Focus 3
    # In a code span every character is literal: an entity or a backslash would show as written. So the text is not
    # changed, and the fence is longer than each run of backticks in the text.
    assert (code("A<b>"), code("x&y"), code("a\\b")) == ("`A<b>`", "`x&y`", "`a\\b`")
    assert (code("a`b"), code("`a"), code("a`"), code("a``b`c")) == ("``a`b``", "`` `a ``", "`` a` ``", "```a``b`c```")
    assert (code("two\nlines"), code(""), code("  ")) == ("`two lines`", "`(empty)`", "`(empty)`")


def test_a_cell_with_text_from_data_is_escaped() -> None:  # Review Focus 3
    sums = (ItemSum("input", "", 10, None), ItemSum("warning", "A<b>", 2, None), ItemSum("rejected", "x&y`z", 1, 0.1))
    visits = (
        _visit('<i>Team</i> v [B](https://x.example) "q"', "failed", error_type="E<r>", rejected_items=2),
        _visit("1. FC Köln v 1. FSV Mainz 05, 2024-06-14", rejected_items=1, score_ms=100),
    )
    detail = _detail(item_sums=sums, visits=visits)
    lines = _texts_of(detail, "Monitoring").splitlines()
    assert "- Warnings of class `A<b>`: 2. None is good." in lines
    assert "- Rejected ``x&y`z``: 1 items, 10.00 %; no limit set. Lower is better." in lines
    assert "- `E<r>`: 1 visits" in lines
    assert '- \\<i\\>Team\\</i\\> v \\[B\\](https://x.example) "q": 1.0 s' in lines  # no tag and no link
    assert "- 1\\. FC Köln v 1. FSV Mainz 05, 2024-06-14: 1 items" in lines  # no numbered list inside the bullet
    # A table cell is plain text, not Markdown: the name is in it as it is written.
    assert visit_rows(detail)[0]["Match"] == '<i>Team</i> v [B](https://x.example) "q"'
    run = _run(processor="Xeon(R) *Gold* <6140>", backend="numba`x", library_versions="a=1 & b<2")
    execution = detail_texts(_detail(_record(run=run))).execution.splitlines()
    assert "- Platform of the last run: hf\\_jobs · cpu-basic · Xeon(R) \\*Gold\\* \\<6140\\>" in execution
    assert "- Backend: ``numba`x``" in execution and "- Library versions: `a=1 & b<2`" in execution
    assert card_row(_record(run=run))["Platform"] == "hf_jobs · cpu-basic · Xeon(R) *Gold* <6140>"  # a table cell
    noted = _record(cost_30d_usd=0.0, mean_cost_usd=0.0, cost_note="a *note* from the lake")
    assert "- Mean for a run: 0 USD (a \\*note\\* from the lake)" in detail_texts(_detail(noted)).cost.splitlines()


def test_a_card_with_no_run_has_a_detail_that_says_so() -> None:
    detail = _detail(_missing("shape_graphs", "not run"), runs=(), visits=(), item_sums=())
    texts = detail_texts(detail)
    assert texts.execution == "The card has no last run: not run."
    assert "the card declares no measure" not in texts.measures  # freshness is always a measure
    assert texts.measures == "- Freshness: never run."
    assert texts.charts == ""  # no chart has data, so no sentence says what a chart shows
    assert (run_rows(detail), visit_rows(detail)) == ([], [])


def test_a_card_that_is_not_a_compute_card_has_no_cost_and_says_why() -> None:
    model = _run(
        matches={},
        rows=None,
        check_seconds=None,
        cost_usd=None,
        cost_note="not priced",
        backend=None,
        layer=None,
        library_versions=None,
    )
    detail = _detail(_record("fct_actions", run=model, cost_30d_usd=None, mean_cost_usd=None, cost_note="not priced"))
    texts = detail_texts(detail)
    assert texts.cost.startswith("This card is not priced.")
    assert "has no method of its own" in texts.provenance
    assert "no code of its own" in texts.source
    assert "Backend: not recorded for this card" in texts.execution


def test_the_distribution_and_the_slowest_visits_use_the_process_time_of_the_visit() -> None:
    """Spec O3: the process time of a visit has one home, the view. The page and the data module added the four
    parts themselves. A visit whose process time is not that sum shows which of the two a reader takes."""
    visits = (
        _visit("A v B, 2024-06-14", process_ms=7_000),  # the four parts of each visit are 1 000 ms together
        _visit("C v D, 2024-06-15", process_ms=42_000),
    )
    detail = _detail(visits=visits)
    assert detail_texts(detail).slowest_visits.splitlines() == [
        "- C v D, 2024-06-15: 42.0 s",
        "- A v B, 2024-06-14: 7.0 s",
    ]
    words = _distribution_words(detail)
    assert "7.0 s" in words and "42.0 s" in words  # the two ends of the axis: the shortest and the longest match


# --- the graph and the timeline ---------------------------------------------------------------------------------------


def _node(html: str, card_id: str) -> str:
    return html.split(f'data-card-id="{card_id}"', 1)[1].split("</g>", 1)[0]


def test_dag_html_has_a_node_per_card_and_edges_from_depends_on() -> None:
    html = build_dag_html(SLICE_CARDS)
    assert "<svg" in html
    for card in SLICE_CARDS:  # one node per card
        assert f'data-card-id="{card.id}"' in html, card.id
    expected_edges = sum(len(card.depends_on) for card in SLICE_CARDS)  # one edge per depends_on entry
    assert html.count('class="ll-dag-edge"') == expected_edges


def test_the_height_of_the_graph_is_the_height_of_its_svg() -> None:
    """The content frame does not size itself. The page gives it the height of the graph, and `template.frame_height`
    adds the frame's own margin and border. Seen in Chrome on 2026-11-26: a frame as high as the SVG cut the last
    line of the legend."""
    html = build_dag_html(SLICE_CARDS)
    height = svg_height(html)
    assert height > 0
    assert f'height="{height}"' in html  # the SVG's own height attribute
    marks = {card.id: ("ok", "fresh") for card in SLICE_CARDS}
    assert svg_height(build_dag_html(SLICE_CARDS, marks=marks)) == height  # the marks do not change the frame


Point = tuple[float, float]
_WORDS_UNDER_A_BOX = 16.0  # the state and the freshness of a card are drawn in this band under its box


def _graph(html: str) -> tuple[dict[str, tuple[float, float, float, float]], dict[tuple[str, str], list[Point]]]:
    """The boxes of the graph by card id (left, top, right, bottom) and the points of each edge by (from, to)."""
    root = defusedxml.ElementTree.fromstring(html)
    boxes: dict[str, tuple[float, float, float, float]] = {}
    for group in (node for node in root.iter() if node.get("data-card-id")):
        [box] = [node for node in group if node.tag.endswith("rect")]
        left, top = float(box.get("x", "0")), float(box.get("y", "0"))
        boxes[group.get("data-card-id", "")] = (
            left,
            top,
            left + float(box.get("width", "0")),
            top + float(box.get("height", "0")),
        )
    edges: dict[tuple[str, str], list[Point]] = {}
    for edge in (node for node in root.iter() if node.get("class") == "ll-dag-edge"):
        if edge.tag.endswith("polyline"):
            points = [
                (float(pair.split(",")[0]), float(pair.split(",")[1])) for pair in (edge.get("points") or "").split()
            ]
        else:
            points = [
                (float(edge.get("x1", "0")), float(edge.get("y1", "0"))),
                (float(edge.get("x2", "0")), float(edge.get("y2", "0"))),
            ]
        key = (edge.get("data-from", ""), edge.get("data-to", ""))
        assert key not in edges, key
        edges[key] = points
    return boxes, edges


def _passes_behind(points: list[Point], box: tuple[float, float, float, float], *, words: float = 0.0) -> bool:
    """Whether a path has a point inside a box (a sample at each half pixel). With `words`, the band of that height
    under the box counts too."""
    left, top, right, bottom = box
    for (x1, y1), (x2, y2) in pairwise(points):
        steps = max(2, math.ceil(2 * math.hypot(x2 - x1, y2 - y1)))
        for step in range(steps + 1):
            x, y = x1 + (x2 - x1) * step / steps, y1 + (y2 - y1) * step / steps
            if left < x < right and top < y < bottom + words:
                return True
    return False


def test_the_graph_has_one_edge_for_each_dependency_from_its_source_to_its_target() -> None:
    boxes, edges = _graph(build_dag_html(SLICE_CARDS))
    assert set(edges) == {(dep, card.id) for card in SLICE_CARDS for dep in card.depends_on}
    for (source, target), points in edges.items():
        left, top, right, bottom = boxes[source]
        assert points[0] == (right, (top + bottom) / 2), (source, target)  # the middle of the right side of the source
        left, top, right, bottom = boxes[target]
        assert points[-1] == (left, (top + bottom) / 2), (source, target)  # the middle of the left side of the target


def test_no_edge_of_the_graph_passes_behind_another_card() -> None:
    """Seen in Chrome on 2026-11-26: the edge from the tracking frames to line breaking was a straight line behind
    two cards of the same row. The part that showed read as an edge to the first of them, a dependency that does
    not exist. An edge must not pass behind the box of another card. An edge that goes round other cards is also
    clear of the words under every box, because it runs along a row of them."""
    boxes, edges = _graph(build_dag_html(SLICE_CARDS))
    for (source, target), points in edges.items():
        for card_id, box in boxes.items():
            if card_id not in (source, target):
                assert not _passes_behind(points, box), (source, target, "behind", card_id)
            if len(points) > 2:
                assert not _passes_behind(points, box, words=_WORDS_UNDER_A_BOX), (source, target, "words", card_id)
    for card_id in ("fct_tracking_frames", "fct_tracking_ball"):  # the two edges that were behind other cards
        assert len(edges[(card_id, "line_breaking")]) > 2, card_id


def test_an_edge_with_a_clear_straight_path_is_a_straight_line() -> None:
    """The way round is for an edge that needs it only: a path with a bend is harder to follow than a line."""
    boxes, edges = _graph(build_dag_html(SLICE_CARDS))
    straight = 0
    for (source, target), points in edges.items():
        others = [box for card_id, box in boxes.items() if card_id not in (source, target)]
        if not any(_passes_behind([points[0], points[-1]], box) for box in others):
            straight += 1
            assert len(points) == 2, (source, target)
    assert straight >= len(edges) - 2


def test_dag_marks_every_card_that_is_not_active() -> None:
    """An excluded, incomplete or planned card must not look like a working one (calc-layer spec D10, anti-goal D6):
    a dashed outline, the status as a second text line, and the note as the hover title."""
    html = build_dag_html(SLICE_CARDS)
    for card in SLICE_CARDS:
        node = _node(html, card.id)
        if card.status == "active":
            assert "stroke-dasharray" not in node, card.id
            continue
        assert "stroke-dasharray" in node, card.id
        assert f">{card.status}<" in node, card.id
        if card.note:
            assert f"<title>{escape(card.note)}</title>" in node, card.id
    legend = html.rsplit("</g>", 1)[1]  # everything after the last node
    for status in ("planned", "excluded", "incomplete"):  # the legend explains the dashed outline
        assert status in legend, status


def test_the_dag_marks_the_last_run_state_and_the_freshness_of_each_node() -> None:
    records = [
        _record("pitch_control", freshness="fresh"),
        _record("shape_graphs", run=_run(state="failed"), freshness="stale"),
        _record("line_breaking", run=_run(state="interrupted"), freshness="no limit"),
        _missing("spadl_actions:idsse", "not run"),
        _missing("publish", "planned"),
        _missing("fct_actions", "no telemetry for this run"),
    ]
    marks = node_marks(records)
    assert marks == {
        "pitch_control": ("ok", "fresh"),
        "shape_graphs": ("failed", "stale"),
        "line_breaking": ("interrupted", "no limit"),
        "spadl_actions:idsse": ("not run", "never run"),
        "publish": ("planned", "never run"),
        "fct_actions": ("no telemetry for this run", "never run"),
    }
    html = build_dag_html(SLICE_CARDS, marks=marks)
    defusedxml.ElementTree.fromstring(html)
    for card_id, (state, freshness) in marks.items():
        node = _node(html, card_id)
        assert f'data-state="{state}"' in node and f'data-freshness="{freshness}"' in node, card_id
        told, _ = _mark(html, card_id)
        assert told == f"{state} · {freshness}", card_id  # in words under the node: colour alone does not tell it
    unmarked = _node(html, "fct_tracking_metrics")  # a card with no record given: no mark, and no error
    assert "data-state" not in unmarked
    legend = html.rsplit("</g>", 1)[1]
    assert "last run" in legend and "freshness" in legend
    # the legend names each colour of a word with its states
    assert "green: ok or fresh" in legend and "red: failed or interrupted" in legend
    assert "amber: partial, running or stale" in legend
    assert "data-state" not in build_dag_html(SLICE_CARDS)  # with no marks the graph is the structure only


def _mark(html: str, card_id: str) -> tuple[str, dict[str, str]]:
    """The words under a card of the graph, and the colour of each word that has a colour of its own."""
    root = defusedxml.ElementTree.fromstring(html)
    [group] = [node for node in root.iter() if node.get("data-card-id") == card_id]
    [line] = [node for node in group if node.tag.endswith("text") and any(part.tag.endswith("tspan") for part in node)]
    colours = {part.text or "": part.get("fill", "") for part in line if part.tag.endswith("tspan")}
    return "".join(line.itertext()), colours


@pytest.mark.parametrize("state", get_args(CardRunState))
def test_a_state_has_one_colour_in_the_graph_and_in_the_timeline(state: str) -> None:
    """Spec O10: the colour of a state has one home, the palette. The graph and the timeline had a table of colours
    each, and the two differed (review finding SKTI-R-B03)."""
    _, colours = _mark(build_dag_html(SLICE_CARDS, marks={"pitch_control": (state, "no limit")}), "pitch_control")
    chart = defusedxml.ElementTree.fromstring(
        build_timeline_svg([TimelineBar("Pitch control", 0.0, 5.0, state, "card")])
    )
    [bar] = [node for node in chart.iter() if node.get("data-bar")]
    assert colours[state] == bar.get("fill") == state_colour(state)


@pytest.mark.parametrize("freshness", get_args(Freshness))
def test_a_freshness_has_the_colour_of_its_word_in_the_graph(freshness: str) -> None:
    _, colours = _mark(build_dag_html(SLICE_CARDS, marks={"pitch_control": ("ok", freshness)}), "pitch_control")
    assert colours == {"ok": state_colour("ok"), freshness: state_colour(freshness)}


def test_the_graph_takes_the_fill_of_a_type_from_the_palette(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec C9.4: the mark of a type cell has the fill of that type in the graph. Both read the palette, so a change
    of the palette changes both."""
    monkeypatch.setitem(TYPE_FILL, "mart", "#123456")
    root = defusedxml.ElementTree.fromstring(build_dag_html(SLICE_CARDS))
    by_id = {card.id: card for card in SLICE_CARDS}
    seen: set[str] = set()
    for group in (node for node in root.iter() if node.get("data-card-id")):
        [box] = [node for node in group if node.tag.endswith("rect")]
        card = by_id[group.get("data-card-id", "")]
        assert box.get("fill") == TYPE_FILL[card.type], card.id
        seen.add(card.type)
    assert seen == set(TYPE_FILL)  # the slice has a card of each type
    [drawing] = [node for node in root if node.tag.endswith("svg")]
    legend = [node.get("fill") for node in drawing if node.tag.endswith("rect")]  # a box that is not inside a card
    assert legend[: len(TYPE_FILL)] == list(TYPE_FILL.values())  # one box for each type, in the order of the palette


def test_the_words_of_the_graph_are_legible_where_they_are_drawn() -> None:
    """A word inside a node is on the node's light fill. A word under a node, and the legend, are on the dark paper
    of the app (the frame of the graph has no background). Seen in Chrome on 2026-11-26: the state and the freshness
    under a node, and the legend, were dark grey on the dark paper."""
    marks = {
        "pitch_control": ("ok", "fresh"),
        "shape_graphs": ("failed", "stale"),
        "line_breaking": ("interrupted", "no limit"),
        "spadl_actions:idsse": ("partial", "fresh"),
        "spadl_actions:statsbomb": ("running", "fresh"),
        "spadl_actions:wyscout": ("ok", "stale"),
        "publish": ("planned", "never run"),
    }
    root = defusedxml.ElementTree.fromstring(build_dag_html(SLICE_CARDS, marks=marks))
    papers = (PALETTE["color_background"], PALETTE["color_paper"])
    in_a_node = 0
    grouped: set[int] = set()
    for group in (node for node in root.iter() if node.get("data-card-id")):
        [box] = [node for node in group if node.tag.endswith("rect")]
        bottom = float(box.get("y", "0")) + float(box.get("height", "0"))
        for word in (node for node in group if node.tag.endswith("text")):
            grouped.add(id(word))
            # the colour of the line, and the colour of each word in it that has a colour of its own
            fills = [word.get("fill", ""), *(part.get("fill", "") for part in word if part.tag.endswith("tspan"))]
            if float(word.get("y", "0")) <= bottom:  # inside the box
                in_a_node += 1
                for fill in fills:
                    assert contrast(fill, box.get("fill", "")) >= TEXT_MINIMUM, (word.text, "in its node")
            else:
                for paper in papers:
                    for fill in fills:
                        assert contrast(fill, paper) >= TEXT_MINIMUM, ("".join(word.itertext()), fill, paper)
    assert in_a_node >= len(SLICE_CARDS)
    legend = [node for node in root.iter() if node.tag.endswith("text") and id(node) not in grouped]
    assert legend
    for word in legend:
        for paper in papers:
            assert contrast(word.get("fill", ""), paper) >= TEXT_MINIMUM, (word.text, word.get("fill"), paper)
    for line in (node for node in root.iter() if node.tag.rsplit("}", 1)[-1] in ("line", "polyline", "path")):
        colour = line.get("stroke") or line.get("fill")
        if colour and colour != "none":
            for paper in papers:
                assert contrast(colour, paper) >= LINE_MINIMUM, (line.tag, colour, paper)


def test_a_mark_with_text_from_data_is_escaped_in_the_graph() -> None:
    html = build_dag_html(SLICE_CARDS, marks={"pitch_control": ('a<b> "x"', "fresh")})
    defusedxml.ElementTree.fromstring(html)
    assert "a<b>" not in html and "a&lt;b&gt;" in html


def test_the_timeline_items_of_the_service_become_bars_from_the_start_of_the_run() -> None:
    items = (
        TimelineItem("lakehouse.run.dbt", "step", T0 + timedelta(seconds=10), 15.0, "ok"),
        TimelineItem("Pitch control", "card", T0 + timedelta(seconds=40), 30.0, "failed"),
    )
    bars = timeline_bars(items)
    assert [(bar.label, bar.offset_seconds, bar.seconds, bar.state, bar.kind) for bar in bars] == [
        ("lakehouse.run.dbt", 0.0, 15.0, "ok", "step"),
        ("Pitch control", 30.0, 30.0, "failed", "card"),
    ]
    assert timeline_bars(()) == []


# --- the page ---------------------------------------------------------------------------------------------------------


class _Workflows:
    """A fake `WorkflowService`: fixed records, and the calls that the page makes."""

    def __init__(
        self,
        records: list[CardRecord],
        *,
        timeline: tuple[TimelineItem, ...] = (),
        details: dict[str, CardDetail] | None = None,
    ) -> None:
        self._records = records
        self._timeline = timeline
        self._details = details or {}  # the detail of a card that a test names; another card gets the usual one
        self.calls: list[tuple[str, ...]] = []

    def page(self, card_id: str | None = None) -> WorkflowPage:
        self.calls.append(("page", card_id or ""))
        known = {record.card.id for record in self._records}
        chosen = card_id if card_id in known else self._records[0].card.id
        return WorkflowPage(WorkflowOverview(self._records, _stats()), self._detail(chosen), self._timeline)

    def detail(self, card_id: str) -> CardDetail:
        self.calls.append(("detail", card_id))
        return self._detail(card_id)

    def _detail(self, card_id: str) -> CardDetail:
        if card_id in self._details:
            return self._details[card_id]
        [record] = [record for record in self._records if record.card.id == card_id]
        if record.last_run is None:
            return _detail(record, runs=(), visits=(), item_sums=())
        if record.card.type != "compute":  # dbt builds it: runs, and no match visit
            return _detail(record, runs=(record.last_run,), visits=(), item_sums=())
        visits = (
            _visit("Germany v Scotland, 2024-06-14", span_id="a" * 16),
            _visit("Spain v Italy, 2024-06-20", span_id="b" * 16),
            _visit("France v Poland, 2024-06-25", "failed", span_id="c" * 16, error_type="KeyError"),
        )
        newest = _run(run_id="r2", started_at=T0 + timedelta(days=1), median_written_seconds=2.4)
        return _detail(record, visits=visits, runs=(newest, _run()))

    def visit_log_lines(self, run_id: str, span_id: str) -> list[LogRecord]:
        self.calls.append(("visit_log_lines", run_id, span_id))
        if span_id == "c" * 16:  # the run wrote no line inside this visit
            return []
        return [
            LogRecord(
                "2026-11-25T03:00:01", "INFO", "lakehouse.compute.base", "compute match", "0" * 32, span_id, None, {}
            )
        ]


def _all_records() -> list[CardRecord]:
    return [
        _missing(card.id, "planned" if card.status == "planned" else "not run")
        if card.id not in ("pitch_control", "shape_graphs")
        else _record(card.id, freshness="stale" if card.id == "shape_graphs" else "fresh")
        for card in SLICE_CARDS
    ]


def _state(**values: Any) -> Any:
    return SimpleNamespace(**values)


def _services(fake: _Workflows) -> Any:
    return cast("Any", SimpleNamespace(workflows=fake))


def test_workflows_page_registered() -> None:
    assert "workflows" in PAGE_MODULES  # the shell builds it into the nav + routes
    assert workflows.ROUTE == "workflows"
    assert workflows.CONFIG.nav_section.name  # a goal-oriented nav section (not an implementation label)


def test_the_page_stays_operator_only() -> None:
    # The detail view names matches (teams and dates), and a match can be private. So the page is not viewable
    # without a login, and its config says that it reads match data (spec C7).
    assert "workflows" not in ANON_VIEWABLE_ROUTES
    assert workflows.CONFIG.reads_match_data is True


def test_the_charts_and_the_graph_are_embedded_via_content_providers_not_prose() -> None:
    """A raw `<svg>` in `Prose` is dropped by Taipy's Markdown layer; a `RawHtml` content provider renders it."""
    body = list(iter_elements(workflows.CONFIG.body))
    frames = [element.var for element in body if isinstance(element, Content)]
    assert frames == [
        "workflows_dag_html",
        "workflows_timeline_html",
        "workflows_distribution_html",
        "workflows_trend_html",
    ]
    assert not any("<svg" in element.markdown for element in body if isinstance(element, Prose))
    for var in frames:
        assert isinstance(getattr(workflows, var), RawHtml), var
    assert "<svg" in str(workflows.workflows_dag_html) and "data-card-id=" in str(workflows.workflows_dag_html)


def test_each_title_is_a_section_title() -> None:
    """Spec C9.2: a page writes no heading. Each title of the page is the title of a `Section` of the template: the
    three parts of the overview, and the detail view with the name of the selected card."""
    top = list(workflows.CONFIG.body)
    assert all(isinstance(element, Section) for element in top)
    assert [element.subtitle for element in top if isinstance(element, Section)][:3] == [
        "Graph",
        "Timeline of the last run",
        "Cards",
    ]
    assert len(top) == 4 and top[3] is _detail_view()
    markup = build_page(workflows.CONFIG)
    assert "<|{workflows_detail_name}|text|>" in markup  # the title of the detail view follows the selected card


def test_the_run_table_and_the_charts_are_inside_execution() -> None:
    items = list(_part("Execution").items)
    assert [(type(item).__name__, getattr(item, "var", "")) for item in items] == [
        ("Text", "workflows_detail_execution"),  # the facts of the last run, and what the run table shows
        ("Table", "workflows_detail_runs"),
        ("Text", "workflows_detail_charts"),  # what the two charts show, directly before them
        ("Content", "workflows_distribution_html"),
        ("Content", "workflows_trend_html"),
    ]


def test_the_visits_and_their_logs_are_inside_monitoring() -> None:
    monitoring = _part("Monitoring")
    inside = list(iter_elements(monitoring.items))
    assert [element.var for element in inside if isinstance(element, Table)] == [
        "workflows_detail_visits",
        "workflows_visit_logs",
    ]
    [selector] = [element for element in inside if isinstance(element, Control)]
    assert selector.var == "workflows_visit"
    # the sentence on the visit table is directly before the table, and the log lines of a visit come after it
    tail = [
        (type(item).__name__, getattr(item, "var", "") or getattr(item, "subtitle", "")) for item in monitoring.items
    ]
    assert tail[-3:] == [
        ("Text", "workflows_detail_visits_note"),
        ("Table", "workflows_detail_visits"),
        ("Section", "Log lines of one match visit"),
    ]
    [logs] = [item for item in monitoring.items if isinstance(item, Section) and item.subtitle == tail[-1][1]]
    assert [type(item).__name__ for item in logs.items] == ["Control", "Text", "Table"]


def test_the_cards_table_marks_type_status_and_freshness() -> None:
    """Spec C9.4: a page names the kind of a column, and the template gives each cell the class of its word."""
    tables = {element.var: element for element in iter_elements(workflows.CONFIG.body) if isinstance(element, Table)}
    cards = tables["workflows_cards_rows"]
    assert cards.cell_kinds == (("Type", "type"), ("Status", "state"), ("Freshness", "freshness"))
    assert all(column in TABLE_HEADERS for column, _ in cards.cell_kinds)
    # each word that a row can hold in a marked column has a class
    records = [
        *_all_records(),
        _record(run=_run(state="failed"), freshness="stale"),
        _record(run=_run(state="interrupted"), freshness="never run", freshness_hours=None),
        _record(run=_run(state="partial")),
        _record(run=_run(state="running")),
    ]
    for record in records:
        row = card_row(record)
        assert cell_class("type", row["Type"]) == f"ll-cell-type-{record.card.type}", row["Type"]
        assert cell_class("state", row["Status"]).startswith("ll-cell-status-"), row["Status"]
        assert cell_class("freshness", row["Freshness"]).startswith("ll-cell-fresh-"), row["Freshness"]
    limited = _BY_ID["pitch_control"].model_copy(update={"monitoring": CardLimits(freshness_hours=36.0)})
    stale = card_row(_record(card=limited, run=_run(state="failed"), freshness="stale", freshness_hours=40.0))
    assert cell_class("state", stale["Status"]) == "ll-cell-status-failed"
    assert cell_class("freshness", stale["Freshness"]) == "ll-cell-fresh-stale"
    fresh = card_row(_record(card=limited, freshness="fresh", freshness_hours=1.0))
    assert cell_class("state", fresh["Status"]) == "ll-cell-status-ok"
    assert cell_class("freshness", fresh["Freshness"]) == "ll-cell-fresh-fresh"


def test_the_cards_table_has_rows_of_one_line() -> None:
    """The owner's decision (telemetry plan Task 37): the cards table has rows of one line, as in v1, so its box shows
    about ten of the 18 cards and not four; the other tables of the page keep cells that wrap."""
    tables = {element.var: element for element in iter_elements(workflows.CONFIG.body) if isinstance(element, Table)}
    assert [var for var, table in tables.items() if table.one_line] == ["workflows_cards_rows"]


def test_the_run_table_marks_status() -> None:
    tables = {element.var: element for element in iter_elements(workflows.CONFIG.body) if isinstance(element, Table)}
    assert tables["workflows_detail_runs"].cell_kinds == (("Status", "state"),)
    assert "Status" in RUN_HEADERS
    assert tables["workflows_detail_visits"].cell_kinds == ()  # an outcome of a visit is not a state of a run


def test_each_frame_takes_its_height_from_the_one_helper() -> None:
    """Spec C9.5: a content frame does not size itself, so a variable gives its height, and `refresh` fills the
    variable from `template.frame_height` with the height of the content. The page had a helper of its own for a
    chart and one for the graph, and it wrote the binding of the height itself."""
    frames = {element.var: element for element in iter_elements(workflows.CONFIG.body) if isinstance(element, Content)}
    assert set(frames) == {
        "workflows_dag_html",
        "workflows_timeline_html",
        "workflows_distribution_html",
        "workflows_trend_html",
    }
    fake = _Workflows(_all_records(), timeline=(TimelineItem("lakehouse.run.dbt", "step", T0, 15.0, "ok"),))
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "pitch_control")
    for var, frame in frames.items():
        assert frame.height_var == var.removesuffix("_html") + "_height", var
        assert getattr(state, frame.height_var) == frame_height(svg_height(str(getattr(state, var)))), var
        # before the first refresh, a frame has the height of the content that the module starts with
        assert getattr(workflows, frame.height_var) == frame_height(svg_height(str(getattr(workflows, var)))), var
    assert state.workflows_timeline_height != workflows.workflows_timeline_height  # a height follows its content


def _bound_names(cfg: PageConfig) -> Iterator[str]:
    """Each variable that the page binds in its own scope: those of its stats, and those of each element."""
    for card in cfg.stats:
        yield card.var
        if card.detail_var:
            yield card.detail_var
    for element in iter_elements(cfg.body):
        if isinstance(element, (Text, Table, Content, Control)):
            yield element.var
        if isinstance(element, Content) and element.height_var:
            yield element.height_var
        if isinstance(element, Section) and element.subtitle_var:
            yield element.subtitle_var
        if isinstance(element, (Table, Section)) and element.render_var:
            yield element.render_var
        if isinstance(element, Control) and element.lov:
            yield element.lov


def test_every_bound_variable_of_the_page_is_declared() -> None:
    names = list(_bound_names(workflows.CONFIG))
    assert {"workflows_visit", "workflows_visit_lov", "workflows_visit_note", "workflows_visit_logs"} <= set(names)
    assert {"workflows_stat_cards", "workflows_dag_height", "workflows_detail_name", "workflows_is_compute"} <= set(
        names
    )
    for name in names:
        assert hasattr(workflows, name), name
    [visit] = [element for element in iter_elements(workflows.CONFIG.body) if isinstance(element, Control)]
    assert visit.on_change == "on_pick_visit" and callable(workflows.on_pick_visit) and visit.help
    for control in workflows.CONFIG.sidebar_widgets:  # a sidebar control binds the shared default scope
        assert hasattr(filter_state, control.var) and control.var in filter_state.__all__, control.var
        if control.lov:
            assert hasattr(filter_state, control.lov) and control.lov in filter_state.__all__, control.lov
        assert control.on_change and callable(getattr(workflows, control.on_change)), control.var


def test_refresh_fills_the_stats_the_table_the_graph_and_the_first_card() -> None:
    fake = _Workflows(_all_records(), timeline=(TimelineItem("lakehouse.run.dbt", "step", T0, 15.0, "ok"),))
    state = _state()
    workflows.refresh(state, _services(fake))
    assert fake.calls == [("page", "")]  # one read of the service for the whole page
    rows: dict[str, list[str]] = state.workflows_cards_rows
    assert list(rows) == list(TABLE_HEADERS) and len(rows["Name"]) == 18
    # each figure of the stats bar: its value, and its second line where it has one
    shown = {
        card.label: (getattr(state, card.var), getattr(state, card.detail_var) if card.detail_var else "")
        for card in workflows.CONFIG.stats
    }
    assert shown == {cell.label: (cell.value, cell.detail) for cell in stats_cells(_stats())}
    assert shown["Freshness"] == ("3 of 4 fresh", "1 stale, 10 never run, 4 with no limit")
    assert shown["Limits breached"] == ("1", "in the last run")
    assert 'data-state="ok"' in str(state.workflows_dag_html)
    assert "lakehouse.run.dbt" in str(state.workflows_timeline_html)
    assert state.workflows_timeline_height.endswith("px")
    # the card selector: every card, by name; the first card is selected
    assert state.workflows_card_lov[0] == (SLICE_CARDS[0].id, SLICE_CARDS[0].name)
    assert state.workflows_selected == SLICE_CARDS[0].id
    assert state.workflows_detail_name == SLICE_CARDS[0].name  # its detail is on the page, under its name


def test_picking_a_card_fills_its_detail_its_charts_and_its_visits() -> None:
    fake = _Workflows(_all_records())
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "pitch_control")
    assert state.workflows_selected == "pitch_control"
    expected = detail_texts(fake.detail("pitch_control"))
    for field in fields(DetailTexts):  # each text of the detail view is the text of the picked card
        assert getattr(state, f"{_DETAIL}{field.name}") == getattr(expected, field.name), field.name
    assert state.workflows_detail_name == "Pitch control" and state.workflows_is_compute is True
    assert list(state.workflows_detail_runs) == list(RUN_HEADERS) and len(state.workflows_detail_runs["Started"]) == 2
    assert list(state.workflows_detail_visits) == list(VISIT_HEADERS)
    assert state.workflows_detail_visits["Match"] == [
        "Germany v Scotland, 2024-06-14",
        "Spain v Italy, 2024-06-20",
        "France v Poland, 2024-06-25",
    ]
    # the distribution is of the written matches: a failed visit has no match time
    assert "<svg" in str(state.workflows_distribution_html) and "2 matches" in str(state.workflows_distribution_html)
    trend = str(state.workflows_trend_html)
    assert trend.count("<circle") == 2  # the two runs
    assert trend.index(">2026-11-25 03:00 UTC<") < trend.index(">2026-11-26 03:00 UTC<")  # the oldest at the left
    assert state.workflows_has_detail is True
    # the visit selector names each visit by its match and its outcome, never by a key or a span id
    assert state.workflows_visit_lov == [
        ("a" * 16, "Germany v Scotland, 2024-06-14 (written)"),
        ("b" * 16, "Spain v Italy, 2024-06-20 (written)"),
        ("c" * 16, "France v Poland, 2024-06-25 (failed)"),
    ]


def test_a_card_with_no_run_shows_no_empty_table_and_no_empty_chart() -> None:
    fake = _Workflows(_all_records())
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "line_breaking")
    assert state.workflows_has_detail is False  # the two detail tables are hidden
    assert "no data" in str(state.workflows_distribution_html) and "no data" in str(state.workflows_trend_html)
    assert state.workflows_detail_execution == "The card has no last run: not run."
    assert state.workflows_visit_lov == [] and state.workflows_has_visit is False
    assert state.workflows_has_visits is False


def test_picking_a_visit_shows_its_log_lines() -> None:
    fake = _Workflows(_all_records())
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "pitch_control")
    workflows.on_pick_visit(state, _services(fake), "b" * 16)
    assert ("visit_log_lines", "r1", "b" * 16) in fake.calls
    assert state.workflows_visit == "b" * 16 and state.workflows_has_visit is True
    assert "compute match" in " ".join(cell for column in state.workflows_visit_logs.values() for cell in column)
    assert state.workflows_visit_note == "1 log line of the visit, in the order of the run."


def test_a_visit_with_no_log_line_says_so_and_shows_no_empty_table() -> None:
    fake = _Workflows(_all_records())
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_pick_card(state, _services(fake), "pitch_control")
    assert state.workflows_visit_note == "Pick a visit to see the log lines that the run wrote in it."
    workflows.on_pick_visit(state, _services(fake), "b" * 16)
    workflows.on_pick_visit(state, _services(fake), "c" * 16)
    assert ("visit_log_lines", "r1", "c" * 16) in fake.calls
    assert state.workflows_has_visit is False  # the table of the visit before is not left on the page
    assert state.workflows_visit_logs == {header: [] for header in state.workflows_visit_logs}
    assert state.workflows_visit_note == "The run wrote no log line inside this visit."
    workflows.on_pick_card(state, _services(fake), "shape_graphs")  # another card: no visit is picked yet
    assert (state.workflows_visit, state.workflows_has_visit) == ("", False)
    assert state.workflows_visit_note == "Pick a visit to see the log lines that the run wrote in it."


def test_a_filter_narrows_the_table_and_keeps_the_graph_whole() -> None:
    fake = _Workflows(_all_records())
    state = _state()
    workflows.refresh(state, _services(fake))
    workflows.on_filter_freshness(state, _services(fake), "stale")
    assert state.workflows_freshness == "stale" and state.workflows_cards_rows["Name"] == ["Team shape"]
    assert str(state.workflows_dag_html).count("data-card-id=") == 18  # the graph shows every card
    workflows.on_filter_freshness(state, _services(fake), ALL)
    workflows.on_filter_type(state, _services(fake), "sink")
    assert state.workflows_cards_rows["Name"] == ["HF publish (planned)"]
    workflows.on_filter_type(state, _services(fake), ALL)
    workflows.on_filter_status(state, _services(fake), "planned")
    assert state.workflows_cards_rows["Type"] == ["sink"]
    workflows.on_filter_status(state, _services(fake), "excluded")
    assert state.workflows_cards_rows["Name"] == [] and "no card passes the filters" in state.workflows_table_note
    assert fake.calls == [("page", "")]  # a filter reads nothing: it narrows the records of the last refresh


def test_a_selection_that_is_no_card_falls_back_to_the_first_card() -> None:
    fake = _Workflows(_all_records())
    state = _state(workflows_selected="a_card_that_is_gone")
    workflows.refresh(state, _services(fake))
    assert state.workflows_selected == SLICE_CARDS[0].id
    assert fake.calls == [("page", "a_card_that_is_gone")]  # the service picks the card: no second read


# --- the HF Jobs of a card: served visits and the job spend (delegation spec D23; plan decisions 26 and 30) -----------

_SERVED: dict[str, Any] = {"check_ms": 5, "build_ms": 0, "score_ms": 0, "write_ms": 95, "computed_in": "job"}
_LOCAL_NOTE = "no charge for a local run"
#: The two sentences that each cost help of the page holds (plan Task 13).
_JOBS_PART = "The jobs part is the card's share of the run time of its HF Jobs at the rate of each job."
_AT_MOST = '"At most" means that the end of a job is not known yet, so its whole time limit counts.'
_COST_STAT = "Compute cost (30 days)"


def _cost_stat(**changes: Any) -> tuple[str, str]:
    [cell] = [cell for cell in stats_cells(_stats(**changes)) if cell.label == _COST_STAT]
    return cell.value, cell.detail


def test_served_visit_row() -> None:
    """T40: a served visit has no build time and no score time of the run. A zero in those cells reads as a fast
    compute of the run, so they read `in a job`, and the column "Computed in" gives the compute time of the units
    and their processor. A visit that the run computed reads as before, with `this run`."""
    served = _visit("A v B, 2024-06-14", **_SERVED, unit_seconds=812.0, cpu_model="AMD EPYC 7R13")
    local = _visit("C v D, 2024-06-15")
    by_job, by_run = visit_rows(_detail(visits=(served, local)))
    assert list(by_job) == list(VISIT_HEADERS)
    assert VISIT_HEADERS[VISIT_HEADERS.index("Rejected") - 1] == "Computed in"
    assert (by_job["Build"], by_job["Score"]) == ("in a job", "in a job")
    assert by_job["Computed in"] == "a job (13.5 min, AMD EPYC 7R13)"  # 812 s in the one form of a duration
    assert (by_job["Check"], by_job["Write"]) == ("5.0 ms", "95 ms")  # the run did the check and the write
    assert (by_run["Build"], by_run["Score"], by_run["Computed in"]) == ("100 ms", "800 ms", "this run")


def test_a_served_visit_with_no_unit_fact_says_what_is_not_recorded() -> None:
    """A served visit whose unit rows the lake does not hold has no unit second and no CPU model. The cell says so
    in words, never with an empty place or `None`."""
    [row] = visit_rows(_detail(visits=(_visit("A v B, 2024-06-14", **_SERVED),)))
    assert row["Computed in"] == "a job (compute time not recorded, processor not recorded)"


def test_the_processor_of_a_served_visit_is_plain_text_in_its_cell() -> None:  # Review Focus 3
    """The CPU model comes from a file that a job wrote. A table cell is plain text, so the name is in it as it is
    written, as the other cells with text from data."""
    odd = _visit("A v B, 2024-06-14", **_SERVED, unit_seconds=60.0, cpu_model="Xeon(R) *Gold* <6140>")
    [row] = visit_rows(_detail(visits=(odd,)))
    assert row["Computed in"] == "a job (60.0 s, Xeon(R) *Gold* <6140>)"


def test_run_row_cost() -> None:
    """T40: the cost of a run names the process cost and the spend of its HF Jobs apart. A spend that is not final
    has "at most". A run with no job reads as before. The break: a run of the Mac Mini that paid for jobs and
    reads `0 USD (no charge for a local run)`."""
    runs = (
        _run(cost_usd=0.02, job_spend_usd=0.11, job_spend_final=True),
        _run(cost_usd=0.02, job_spend_usd=0.11, job_spend_final=False),
        _run(cost_usd=0.02),
        _run(cost_usd=0.0, cost_note=_LOCAL_NOTE, job_spend_usd=0.11, job_spend_final=True),
        _run(cost_usd=None, cost_note="unknown instance type", job_spend_usd=0.11, job_spend_final=True),
        _run(cost_usd=0.02, job_spend_usd=None, job_spend_final=False),  # a job with no rate
    )
    assert [row["Cost"] for row in run_rows(_detail(runs=runs))] == [
        "0.0200 USD process + 0.1100 USD jobs",
        "0.0200 USD process + at most 0.1100 USD jobs",
        "0.0200 USD",
        "0 USD (no charge for a local run) process + 0.1100 USD jobs",
        "unknown instance type process + 0.1100 USD jobs",
        "0.0200 USD process + a job spend that is not known",
    ]


def test_run_row_from_jobs() -> None:
    """T40: the run row says how many of its matches came from jobs, of the matches that the run stored a result
    for (written or empty). The three match times are of the matches that the run computed: when each came from a
    job, the cells say so, and not that no match was written."""
    served = _run(matches={"written": 38, "done": 60, "empty": 2, "failed": 1, "deferred": 0}, served_matches=12)
    every = _run(
        matches={"written": 2, "done": 0, "empty": 0, "failed": 0, "deferred": 0},
        served_matches=2,
        first_written_seconds=None,
        median_written_seconds=None,
        p90_written_seconds=None,
    )
    nothing = _run(first_written_seconds=None, median_written_seconds=None, p90_written_seconds=None)
    rows = run_rows(_detail(runs=(served, _run(), every, nothing)))
    assert list(rows[0]) == list(RUN_HEADERS)
    assert RUN_HEADERS[RUN_HEADERS.index("90th pct") + 1] == "From jobs"
    assert [row["From jobs"] for row in rows] == ["12 of 40 matches", "none", "2 of 2 matches", "none"]
    times = ("First match", "Median", "90th pct")
    assert [rows[2][name] for name in times] == ["no match computed in this run"] * 3
    assert [rows[3][name] for name in times] == ["no match written"] * 3
    assert [rows[0][name] for name in times] == ["3.0 s", "2.0 s", "2.8 s"]
    assert card_row(_record(run=every))["First match"] == "no match computed in this run"
    assert card_row(_record(run=nothing))["First match"] == "no match written"


def test_the_first_match_figure_says_when_the_matches_came_from_jobs() -> None:
    """The median first match of the stats bar is over the matches that the last run computed. When no card has
    such a time and HF Jobs computed matches, the figure says so: `no match written` is false beside the matches
    that the run wrote from jobs."""

    def figure(**changes: Any) -> tuple[str, str]:
        [cell] = [cell for cell in stats_cells(_stats(**changes)) if cell.label == "Median first match"]
        return cell.value, cell.detail

    assert figure(median_first_match_seconds=None, served_matches_last_run=12) == (
        "matches came from jobs",
        "in the last run",
    )
    assert figure(median_first_match_seconds=None) == ("no match written", "in the last run")
    assert figure(median_first_match_seconds=None, served_matches_last_run=None) == (
        "no match written",
        "in the last run",
    )
    assert figure(served_matches_last_run=12) == ("4.5 s", "in the last run")
    left_out = "A match whose rows an HF Job computed is left out"
    assert left_out in STAT_HELP["Median first match"] and left_out in HELP["First match"]


def test_a_run_of_a_card_that_is_not_a_compute_card_has_no_match_from_a_job() -> None:
    model = _run(matches={}, rows=None, cost_usd=None, cost_note="not priced", served_matches=None)
    detail = _detail(_record("fct_actions", run=model, cost_note="not priced"), runs=(model,), visits=())
    [row] = run_rows(detail)
    assert (row["From jobs"], row["Cost"]) == ("not a compute card", "not priced")


def test_the_work_time_of_a_run_with_served_matches_names_them() -> None:
    """The work time of a card is the build, score and write time of the run. With served matches it holds only
    their write time: next to "40 written" that reads as a fast compute of the run. So the cell names the matches
    from jobs. A run with no served match reads as before."""
    served = _run(
        matches={"written": 38, "done": 60, "empty": 2, "failed": 1, "deferred": 0}, served_matches=12, work_seconds=1.2
    )
    assert card_row(_record(run=served))["Workflow Duration"] == "1.2 s (12 of 40 matches from jobs)"
    assert card_row(_record())["Workflow Duration"] == "3.9 s"
    assert "A match from an HF Job adds only its write time" in HELP["Workflow Duration"]


@pytest.mark.parametrize(("final", "mark"), [(True, ""), (False, "at most ")])
def test_cost_figures_name_the_jobs(final: bool, mark: str) -> None:
    """T40, Review Focus 7: each of the seven cost figures of a card names its job spend beside its process cost,
    with "at most" when a spend in it is not final. The two parts are never added in the figure of a card: the mean
    of each part has its own runs."""
    run = _run(cost_usd=0.02, job_spend_usd=0.11, job_spend_final=final)
    record = _record(
        run=run,
        cost_30d_usd=0.06,
        mean_cost_usd=0.03,
        job_spend_30d_usd=0.18,
        mean_job_spend_usd=0.09,
        job_spend_final=final,
    )
    row = card_row(record)
    assert row["Cost (30d)"] == f"0.0600 USD process + {mark}0.1800 USD jobs"
    assert row["Avg/Run"] == f"0.0300 USD process + {mark}0.0900 USD jobs"
    lines = detail_texts(_detail(record, runs=(run,))).cost.splitlines()
    assert f"- Cost estimate of the last run: 0.0200 USD process + {mark}0.1100 USD jobs" in lines
    assert f"- Sum over the last 30 days: 0.0600 USD process + {mark}0.1800 USD jobs" in lines
    assert f"- Mean for a run: 0.0300 USD process + {mark}0.0900 USD jobs" in lines
    # the stats figure is one number: the process cost of the compute cards plus their job spend
    assert _cost_stat(cost_30d_usd=0.42, job_spend_30d_usd=0.18, job_spend_final=final) == (
        f"{mark}0.6000 USD",
        "0.4200 USD process + 0.1800 USD jobs, estimate at the rates of 2026-10-26",
    )


def test_a_card_with_no_job_has_the_cost_figures_of_before() -> None:
    record = _record()  # a job spend of 0, final: the card had runs and no job
    row = card_row(record)
    assert (row["Cost (30d)"], row["Avg/Run"]) == ("0.0360 USD", "0.0012 USD")
    lines = detail_texts(_detail(record)).cost.splitlines()
    assert "- Cost estimate of the last run: 0.0012 USD" in lines
    assert "- Sum over the last 30 days: 0.0360 USD" in lines
    assert "- Mean for a run: 0.0012 USD" in lines
    assert _cost_stat() == ("0.4200 USD", "estimate at the rates of 2026-10-26")
    assert [row["Cost"] for row in run_rows(_detail(record))] == ["0.0012 USD"]


def test_cost_figures_of_an_install_with_no_process_cost_name_the_jobs() -> None:
    """Review Focus 7: the process cost of the Mac Mini is 0, with its reason. After a night that paid for jobs, no
    cost figure reads as a bare zero: each names the job spend, and the stats figure is the job spend."""
    run = _run(cost_usd=0.0, cost_note=_LOCAL_NOTE, job_spend_usd=0.11, job_spend_final=True, platform="local")
    record = _record(
        run=run,
        cost_30d_usd=0.0,
        mean_cost_usd=0.0,
        cost_note=_LOCAL_NOTE,
        job_spend_30d_usd=0.18,
        mean_job_spend_usd=0.09,
        job_spend_final=True,
    )
    row = card_row(record)
    assert row["Cost (30d)"] == "0 USD (no charge for a local run) process + 0.1800 USD jobs"
    assert row["Avg/Run"] == "0 USD (no charge for a local run) process + 0.0900 USD jobs"
    lines = detail_texts(_detail(record, runs=(run,))).cost.splitlines()
    assert "- Cost estimate of the last run: 0 USD (no charge for a local run) process + 0.1100 USD jobs" in lines
    assert "- Sum over the last 30 days: 0 USD (no charge for a local run) process + 0.1800 USD jobs" in lines
    assert "- Mean for a run: 0 USD (no charge for a local run) process + 0.0900 USD jobs" in lines
    assert _cost_stat(cost_30d_usd=0.0, job_spend_30d_usd=0.18) == (
        "0.1800 USD",
        "0 USD process + 0.1800 USD jobs, estimate at the rates of 2026-10-26",
    )
    # no run of the window has a process cost: the figure is the job spend, and the detail says so
    assert _cost_stat(cost_30d_usd=None, job_spend_30d_usd=0.18, job_spend_final=False) == (
        "at most 0.1800 USD",
        "no priced run process + 0.1800 USD jobs",
    )


def test_a_job_spend_that_is_not_known_is_said_in_each_cost_figure() -> None:
    """A job with no rate has no spend. No figure shows the process cost alone as if it were the whole cost, and
    none shows a zero for the jobs."""
    run = _run(cost_usd=0.02, job_spend_usd=None, job_spend_final=False)
    unknown: dict[str, Any] = {"job_spend_30d_usd": None, "mean_job_spend_usd": None, "job_spend_final": False}
    record = _record(run=run, cost_30d_usd=0.06, mean_cost_usd=0.03, **unknown)
    row = card_row(record)
    assert row["Cost (30d)"] == "0.0600 USD process + a job spend that is not known"
    assert row["Avg/Run"] == "0.0300 USD process + a job spend that is not known"
    assert "- Mean for a run: 0.0300 USD process + a job spend that is not known" in (
        detail_texts(_detail(record, runs=(run,))).cost.splitlines()
    )
    assert _cost_stat(job_spend_30d_usd=None, job_spend_final=False) == (
        "0.4200 USD",
        "process only: a job spend is not known, estimate at the rates of 2026-10-26",
    )


def test_cost_help_names_the_jobs() -> None:
    closing = detail_texts(_detail()).cost.split("\n\n")[-1]
    for text in (HELP["Cost (30d)"], HELP["Avg/Run"], STAT_HELP[_COST_STAT], closing):
        assert _JOBS_PART in text and _AT_MOST in text, text
    assert closing.startswith("The process part is the card's process time at a dated rate.")
    assert "The figure is the card's process time" not in closing


def test_the_two_new_columns_are_explained_on_the_page() -> None:
    """Each new column has a sentence that says what it is, in the text of its table."""
    texts = detail_texts(_detail())
    assert (
        "From jobs is the number of matches whose rows HF Jobs computed, of the matches with a stored result."
        in texts.execution
    )
    assert "The three match times leave those matches out: the run did not compute them." in texts.execution
    assert "Computed in says where the rows of a visit were computed" in texts.visits_note
    assert "A visit from a job reads `in a job` for Build and Score: the run did not do that work." in texts.visits_note


def test_the_distribution_chart_leaves_out_served_visits() -> None:
    """The distribution chart shows the match times of the last run. A served visit has the time of a check and a
    write only: as a bar of the chart it reads as a fast compute of the run (owner condition P11). The chart is of
    the visits that the run computed, and its text says so when a visit came from a job."""
    visits = (
        _visit("A v B, 2024-06-14", process_ms=7_000),
        _visit("C v D, 2024-06-15", process_ms=42_000),
        _visit("E v F, 2024-06-16", **_SERVED, unit_seconds=812.0, cpu_model="AMD EPYC 7R13"),  # 100 ms in the run
    )
    detail = _detail(visits=visits)
    words = _distribution_words(detail)
    assert "7.0 s" in words and "42.0 s" in words and "100 ms" not in words
    said = "A match from a job is not in the distribution chart: the run did not compute it."
    assert said in detail_texts(detail).charts
    assert said not in detail_texts(_detail()).charts  # no visit from a job: the text of before


def test_the_slowest_visits_leave_out_served_visits() -> None:
    """The list of the slowest visits gives the process time of each. A served visit has the time of a check and a
    write only: in the list it reads as a fast compute of the run (owner condition P11). The list has the visits that
    the run computed, and it says so when a visit came from a job. With no other visit it does not read "no visit"."""
    served = _visit("E v F, 2024-06-16", **_SERVED, unit_seconds=812.0, cpu_model="AMD EPYC 7R13")
    computed = (
        _visit("A v B, 2024-06-14", process_ms=7_000),
        _visit("C v D, 2024-06-15", process_ms=42_000),
    )
    assert detail_texts(_detail(visits=(*computed, served))).slowest_visits.splitlines() == [
        "- C v D, 2024-06-15: 42.0 s",
        "- A v B, 2024-06-14: 7.0 s",
        "- A match from a job is not in this list: the run did not compute it.",
    ]
    assert detail_texts(_detail(visits=(served,))).slowest_visits == "- none: each match came from a job"
    assert detail_texts(_detail(visits=computed)).slowest_visits.splitlines() == [
        "- C v D, 2024-06-15: 42.0 s",
        "- A v B, 2024-06-14: 7.0 s",
    ]


def test_page_on_a_lake_of_the_release_before(kit: LakeKit) -> None:
    """Plan decision 30: between the deploy of this release and its first run, the lake has the views of the
    release before. The two new columns read `not recorded`; each other cell and each cost figure reads as it did
    before this release."""
    cat = kit.catalog(run_id="seed")
    try:
        create_views(cat.conn)
        seed(
            cat.conn,
            visits=[visit("r1", "pitch_control", 1, times=(0, 0, 1_800_000, 0))],
            units=[unit("r1", "pitch_control")],
        )
        as_release_before(cat.conn)
        kit.commit(cat)
    finally:
        cat.close()
    cards = tuple(_BY_ID.values())
    service = WorkflowService(kit.storage, cards=cards, clock=lambda: T0 + timedelta(days=1), catalog=kit.reads)
    view = service.page("pitch_control")
    [run_row] = run_rows(view.detail)
    [visit_row] = visit_rows(view.detail)
    assert (run_row["From jobs"], visit_row["Computed in"]) == ("not recorded", "not recorded")
    assert (run_row["Cost"], run_row["Median"]) == ("0.0050 USD", "30.0 min")
    assert (visit_row["Build"], visit_row["Score"]) == ("0 s", "30.0 min")
    row = card_row(view.detail.record)
    assert (row["Cost (30d)"], row["Avg/Run"], row["Workflow Duration"]) == ("0.0050 USD", "0.0050 USD", "30.0 min")
    lines = detail_texts(view.detail).cost.splitlines()
    assert "- Cost estimate of the last run: 0.0050 USD" in lines
    assert "- Sum over the last 30 days: 0.0050 USD" in lines
    assert "- Mean for a run: 0.0050 USD" in lines
    [cost] = [cell for cell in stats_cells(view.overview.stats) if cell.label == _COST_STAT]
    assert (cost.value, cost.detail) == ("0.0050 USD", "estimate at the rates of 2026-10-26")
