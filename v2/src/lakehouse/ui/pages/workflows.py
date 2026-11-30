"""The AI/ML Workflows page (telemetry spec C3, C4, C8, C9): what each step of the calculation layer did in its last
run, what that cost, and whether it is inside its limits.

From top to bottom: the stats bar, the graph of the cards with the state of each last run, the timeline of the last
run, the card table with its three filters, and the detail view of the card that the sidebar selector names (eight
sections, as in v1). The page reads `services.workflows` only and holds no query.

The page is data for the template (`PageConfig`). The stats bar, each title (a `Section`), the panel with the help of
the columns (an `Expandable`) and the mark of a table cell are the template's: this module writes no heading, no
markup and no binding (spec C9.6). The texts come from `_workflows_data`, and the charts and the graph from the two
SVG modules.

The graph and the three charts are static SVG with no script, each embedded through a Taipy content provider (a
`Content` element bound to a `RawHtml` variable: an iframe, the only path that renders a raw `<svg>`; a `Prose` inline
SVG is dropped by Taipy's Markdown as "Component svg is not registered"). A content frame does not size itself, so
each frame has a variable for its height, and `_frame` fills it from the height of the content.

The detail view names matches (teams and dates), so the page reads match data and stays operator-only (spec C7).
"""

from __future__ import annotations

from dataclasses import fields
from typing import TYPE_CHECKING, Any, Final

from taipy.gui import Markdown  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.cards import SLICE_CARDS
from lakehouse.services.workflows import CardDetail, CardRecord, WorkflowStats
from lakehouse.ui.pages._logs_data import log_table_cols
from lakehouse.ui.pages._workflows_charts import (
    build_distribution_svg,
    build_timeline_svg,
    build_trend_svg,
    svg_height,
)
from lakehouse.ui.pages._workflows_dag import build_dag_html
from lakehouse.ui.pages._workflows_data import (
    ALL,
    FRESHNESS_FILTER,
    HELP,
    RUN_HEADERS,
    STAT_HELP,
    STATS,
    TABLE_HEADERS,
    VISIT_HEADERS,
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
from lakehouse.ui.template import (
    Content,
    Control,
    Expandable,
    NavSection,
    PageConfig,
    Prose,
    RawHtml,
    Section,
    StatCard,
    Table,
    Text,
    build_page,
    frame_height,
    table_columns,
)

if TYPE_CHECKING:
    from lakehouse.ui.shell import Services

__all__ = [
    "CONFIG",
    "ICON",
    "ROUTE",
    "TITLE",
    "on_filter_freshness",
    "on_filter_status",
    "on_filter_type",
    "on_pick_card",
    "on_pick_visit",
    "page",
    "refresh",
]

TITLE = "AI/ML Workflows"
ICON = "account_tree"
ROUTE = "workflows"
_NO_VISIT_PICKED = "Pick a visit to see the log lines that the run wrote in it."
#: The key of each figure of the stats bar, in the order of `STATS`. The value of a figure is in the variable
#: `workflows_stat_<key>`, and its second line in `workflows_stat_<key>_detail`. The time of the last full run has
#: no second line.
_STAT_KEYS: Final = ("cards", "freshness", "cost", "full_run", "first_match", "breaches")
_NO_SECOND_LINE: Final = frozenset({"full_run"})

CONFIG = PageConfig(
    title=TITLE,
    icon=ICON,
    nav_section=NavSection("Operations"),
    description=(
        "What each step of the calculation layer did in its last run, what that cost, and whether it is inside its "
        "limits."
    ),
    stats=tuple(
        StatCard(
            label,
            f"workflows_stat_{key}",
            STAT_HELP[label],
            "" if key in _NO_SECOND_LINE else f"workflows_stat_{key}_detail",
        )
        for label, key in zip(STATS, _STAT_KEYS, strict=True)
    ),
    body=(
        Section(
            "Graph",
            (
                Prose(
                    "The cards from the sources (left) through the two compute layers to the mart. Under a card: "
                    "the state of its last run and its freshness. Hover a card with a dashed outline for the reason."
                ),
                Content(var="workflows_dag_html", height_var="workflows_dag_height"),
            ),
        ),
        Section(
            "Timeline of the last run",
            (
                Prose(
                    "One row for each step of the run and for each card, on one time axis. A step that ran several "
                    "times has a bar for each time, and its row gives the sum of the times. A longer bar took "
                    "longer. A card bar has a dashed outline."
                ),
                Content(var="workflows_timeline_html", height_var="workflows_timeline_height"),
            ),
        ),
        Section(
            "Cards",
            (
                Prose(
                    "One row for each card. The sidebar filters narrow the rows by type, lifecycle status and "
                    "freshness. A cell with no figure says why in words. A duration has its unit: milliseconds "
                    "(ms), seconds (s), minutes (min) or hours (h). A cost is an estimate in USD."
                ),
                Text("workflows_table_note"),
                Table(
                    "workflows_cards_rows",
                    cell_kinds=(("Type", "type"), ("Status", "state"), ("Freshness", "freshness")),
                    one_line=True,  # 14 columns: wrapped cells made rows of 3 or 4 lines (the owner's decision)
                ),
                # A table header has no tooltip, so the help of each column is in a panel under the table (spec C8).
                Expandable(
                    "What the columns show",
                    tuple(Prose(f"**{header}**: {HELP[header]}") for header in TABLE_HEADERS),
                ),
            ),
        ),
        # The detail view of the selected card: its title is the name of the card, and it has the eight sections of
        # v1. A label with a list under it is a section of its own (spec C9.6).
        Section(
            "Card detail",
            (
                Section("Overview", (Text("workflows_detail_overview"),)),
                Section(
                    "Data Flow",
                    (
                        Section("Reads", (Text("workflows_detail_flow_reads"),)),
                        Section("Writes", (Text("workflows_detail_flow_writes"),)),
                    ),
                ),
                Section(
                    "Execution",
                    (
                        Text("workflows_detail_execution"),
                        Table(
                            "workflows_detail_runs",
                            render_var="workflows_has_detail",
                            cell_kinds=(("Status", "state"),),
                        ),
                        Text("workflows_detail_charts"),
                        Content(var="workflows_distribution_html", height_var="workflows_distribution_height"),
                        Content(var="workflows_trend_html", height_var="workflows_trend_height"),
                    ),
                ),
                Section(
                    "Monitoring",
                    (
                        Section("Measures of the last run", (Text("workflows_detail_measures"),)),
                        Section("Limits breached", (Text("workflows_detail_breaches"),)),
                        Section("Limits with no check", (Text("workflows_detail_limit_notes"),)),
                        Section(
                            "Failed visits by error type",
                            (Text("workflows_detail_failed_visits"),),
                            render_var="workflows_is_compute",
                        ),
                        Section(
                            "Slowest visits",
                            (Text("workflows_detail_slowest_visits"),),
                            render_var="workflows_is_compute",
                        ),
                        Section(
                            "Matches with rejected items",
                            (Text("workflows_detail_rejected_matches"),),
                            render_var="workflows_is_compute",
                        ),
                        Text("workflows_detail_visits_note"),
                        Table("workflows_detail_visits", render_var="workflows_has_visits"),
                        Section(
                            "Log lines of one match visit",
                            (
                                Control(
                                    "selector",
                                    "workflows_visit",
                                    label="Visit",
                                    help=(
                                        "Pick a match visit of the card's last run to see the log lines that the "
                                        "run wrote in it."
                                    ),
                                    lov="workflows_visit_lov",
                                    on_change="on_pick_visit",
                                    value_by_id=True,  # lov is (span id, label); bind the id, not the tuple
                                ),
                                Text("workflows_visit_note"),
                                Table("workflows_visit_logs", render_var="workflows_has_visit"),
                            ),
                            render_var="workflows_has_visits",
                        ),
                    ),
                ),
                Section("Cost Transparency", (Text("workflows_detail_cost"),)),
                Section("Academic Provenance", (Text("workflows_detail_provenance"),)),
                Section(
                    "Dependencies",
                    (
                        Section("Reads", (Text("workflows_detail_reads"),)),
                        Section("Read by", (Text("workflows_detail_read_by"),)),
                    ),
                ),
                Section("Idempotency & Source Code", (Text("workflows_detail_source"),)),
            ),
            subtitle_var="workflows_detail_name",
        ),
    ),
    sidebar_widgets=(
        Control(
            "selector",
            "workflows_selected",
            label="Card",
            help="Pick a card to see its detail: description, data flow, runs, limits, cost and references.",
            lov="workflows_card_lov",
            on_change="on_pick_card",
            value_by_id=True,  # lov is (card id, name); bind the id, not the tuple
        ),
        Control(
            "selector",
            "workflows_type",
            label="Type",
            help="Show only the cards of one type in the table: source, compute, view, mart or sink.",
            lov="workflows_type_lov",
            on_change="on_filter_type",
        ),
        Control(
            "selector",
            "workflows_status",
            label="Lifecycle status",
            help="Show only the cards with one lifecycle status: active, incomplete, excluded or planned.",
            lov="workflows_status_lov",
            on_change="on_filter_status",
        ),
        Control(
            "selector",
            "workflows_freshness",
            label="Freshness",
            help="Show only the cards that are fresh, stale, never run, or have no freshness limit.",
            lov="workflows_freshness_lov",
            on_change="on_filter_freshness",
        ),
    ),
    reads_match_data=True,  # the detail view names matches by their teams and dates: operator-only (spec C7)
)

# Bound client state (built at module scope). The four sidebar selectors and their lists are declared in
# lakehouse.ui.filter_state: the sidebar binds only the default scope.
# The stats bar: the value of each figure, and its second line (`_fill_stats`).
workflows_stat_cards: str = ""
workflows_stat_cards_detail: str = ""
workflows_stat_freshness: str = ""
workflows_stat_freshness_detail: str = ""
workflows_stat_cost: str = ""
workflows_stat_cost_detail: str = ""
workflows_stat_full_run: str = ""
workflows_stat_first_match: str = ""
workflows_stat_first_match_detail: str = ""
workflows_stat_breaches: str = ""
workflows_stat_breaches_detail: str = ""
# A content frame does not size itself: each of the four has a variable for its height, filled by `_frame`.
workflows_dag_html: RawHtml = RawHtml(build_dag_html(SLICE_CARDS))
workflows_dag_height: str = frame_height(svg_height(str(workflows_dag_html)))
workflows_timeline_html: RawHtml = RawHtml(build_timeline_svg([]))
workflows_timeline_height: str = frame_height(svg_height(str(workflows_timeline_html)))
workflows_table_note: str = ""
workflows_cards_rows: dict[str, list[str]] = {}
# The texts of the detail view: one variable for each field of `DetailTexts` (`_fill_detail` sets them by name).
workflows_detail_name: str = ""
workflows_detail_overview: str = ""
workflows_detail_flow_reads: str = ""
workflows_detail_flow_writes: str = ""
workflows_detail_execution: str = ""
workflows_detail_charts: str = ""
workflows_detail_measures: str = ""
workflows_detail_breaches: str = ""
workflows_detail_limit_notes: str = ""
workflows_detail_failed_visits: str = ""
workflows_detail_slowest_visits: str = ""
workflows_detail_rejected_matches: str = ""
workflows_detail_visits_note: str = ""
workflows_detail_cost: str = ""
workflows_detail_provenance: str = ""
workflows_detail_reads: str = ""
workflows_detail_read_by: str = ""
workflows_detail_source: str = ""
workflows_detail_runs: dict[str, list[str]] = {}
workflows_distribution_html: RawHtml = RawHtml(build_distribution_svg([]))
workflows_distribution_height: str = frame_height(svg_height(str(workflows_distribution_html)))
workflows_trend_html: RawHtml = RawHtml(build_trend_svg([]))
workflows_trend_height: str = frame_height(svg_height(str(workflows_trend_html)))
workflows_detail_visits: dict[str, list[str]] = {}
workflows_visit: str = ""
workflows_visit_lov: list[Any] = []
workflows_visit_logs: dict[str, list[str]] = {}
workflows_visit_note: str = ""  # what the log table shows, or why there is none
workflows_detail_run_id: str = ""  # the run of the visits that the visit selector lists
workflows_records_cache: list[CardRecord] = []  # the records of the last refresh; a filter narrows them, with no read
workflows_has_detail: bool = False  # gates the run table (the table control ignores render; a part hides it)
workflows_has_visits: bool = False  # gates the visit table and the visit selector: a view or the mart visits no match
workflows_has_visit: bool = False
workflows_is_compute: bool = False  # gates the three lists of visits: only a compute card visits a match


def _frame(state: Any, name: str, markup: str) -> None:
    """Bind the content of a frame (a chart, or the graph) and the height of the frame."""
    setattr(state, f"workflows_{name}_html", RawHtml(markup))
    setattr(state, f"workflows_{name}_height", frame_height(svg_height(markup)))


def _fill_stats(state: Any, stats: WorkflowStats) -> None:
    """Fill the stats bar: the value of each figure, and its second line where the card has one."""
    figures = {figure.label: figure for figure in stats_cells(stats)}
    for card in CONFIG.stats:
        figure = figures[card.label]
        setattr(state, card.var, figure.value)
        if card.detail_var:
            setattr(state, card.detail_var, figure.detail)


def _fill_table(state: Any, records: list[CardRecord]) -> None:
    shown = filter_records(
        records,
        card_type=getattr(state, "workflows_type", ALL) or ALL,
        status=getattr(state, "workflows_status", ALL) or ALL,
        freshness=getattr(state, "workflows_freshness", ALL) or ALL,
    )
    state.workflows_cards_rows = table_columns([card_row(record) for record in shown], TABLE_HEADERS)
    if shown:
        state.workflows_table_note = f"{len(shown)} of {len(records)} cards."
    else:
        state.workflows_table_note = f"0 of {len(records)} cards: no card passes the filters. Set a filter to `{ALL}`."


def _fill_detail(state: Any, detail: CardDetail) -> None:
    """Fill the detail view of one card: its texts, its runs, its two charts and its visits."""
    texts = detail_texts(detail)
    for field in fields(texts):
        setattr(state, f"workflows_detail_{field.name}", getattr(texts, field.name))
    state.workflows_is_compute = detail.record.card.type == "compute"
    state.workflows_detail_runs = table_columns(run_rows(detail), RUN_HEADERS)
    state.workflows_detail_visits = table_columns(visit_rows(detail), VISIT_HEADERS)
    # the match times of the last run: a failed visit has no match time
    written = [visit.process_ms / 1000 for visit in detail.visits if visit.outcome == "written"]
    _frame(state, "distribution", build_distribution_svg(written))
    _frame(state, "trend", build_trend_svg(trend_points(detail)))
    state.workflows_has_detail = bool(detail.runs)
    state.workflows_has_visits = bool(detail.visits)
    last = detail.record.last_run
    state.workflows_detail_run_id = last.run_id if last is not None else ""
    state.workflows_visit_lov = [(visit.span_id, f"{visit.match} ({visit.outcome})") for visit in detail.visits]
    state.workflows_visit = ""
    state.workflows_visit_logs = log_table_cols([])
    state.workflows_has_visit = False
    state.workflows_visit_note = _NO_VISIT_PICKED


def refresh(state: Any, services: Services) -> None:
    """Fill the page from one read of the service: the stats bar, the graph, the timeline, the table and the detail
    of the selected card. The service picks the first card when the selection names no card."""
    view = services.workflows.page(getattr(state, "workflows_selected", "") or None)
    records = view.overview.records
    state.workflows_records_cache = records
    _fill_stats(state, view.overview.stats)
    cards = [record.card for record in records]
    _frame(state, "dag", build_dag_html(cards, marks=node_marks(records)))
    _frame(state, "timeline", build_timeline_svg(timeline_bars(view.timeline)))
    state.workflows_type_lov = [ALL, *dict.fromkeys(card.type for card in cards)]
    state.workflows_status_lov = [ALL, *dict.fromkeys(card.status for card in cards)]
    state.workflows_freshness_lov = list(FRESHNESS_FILTER)
    for name in ("workflows_type", "workflows_status", "workflows_freshness"):
        if not getattr(state, name, ""):
            setattr(state, name, ALL)
    _fill_table(state, records)
    state.workflows_card_lov = [(card.id, card.name) for card in cards]
    state.workflows_selected = view.detail.record.card.id
    _fill_detail(state, view.detail)


def on_pick_card(state: Any, services: Services, value: str) -> None:
    """Show the detail of the newly picked card. Services-backed, dispatched by the Gui-level on_change (spec S03)."""
    state.workflows_selected = value
    _fill_detail(state, services.workflows.detail(value))


def _on_filter(state: Any, name: str, value: str) -> None:
    """Narrow the table. It reads nothing: it filters the records of the last refresh."""
    setattr(state, name, value or ALL)
    _fill_table(state, getattr(state, "workflows_records_cache", []))


def on_filter_type(state: Any, services: Any, value: str) -> None:
    """Narrow the table to one card type (the dispatcher passes `services`; this handler does not use it)."""
    _on_filter(state, "workflows_type", value)


def on_filter_status(state: Any, services: Any, value: str) -> None:
    """Narrow the table to one lifecycle status."""
    _on_filter(state, "workflows_status", value)


def on_filter_freshness(state: Any, services: Any, value: str) -> None:
    """Narrow the table to one freshness."""
    _on_filter(state, "workflows_freshness", value)


def on_pick_visit(state: Any, services: Services, value: str) -> None:
    """Show the log lines that the run wrote inside the picked match visit."""
    state.workflows_visit = value
    run_id = getattr(state, "workflows_detail_run_id", "")
    lines = services.workflows.visit_log_lines(run_id, value) if run_id and value else []
    state.workflows_visit_logs = log_table_cols(lines)
    state.workflows_has_visit = bool(lines)  # no line: the note says so, and no empty table shows
    if not value:
        state.workflows_visit_note = _NO_VISIT_PICKED
    elif not lines:
        state.workflows_visit_note = "The run wrote no log line inside this visit."
    else:
        count = "1 log line" if len(lines) == 1 else f"{len(lines)} log lines"
        state.workflows_visit_note = f"{count} of the visit, in the order of the run."


page = Markdown(build_page(CONFIG))
