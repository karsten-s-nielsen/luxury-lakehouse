"""The Runs page (spec §17, §19; audit F6): the hub for one run. It lists the run history and a non-blocking "Run
now", and a sidebar Run selector drills into the selected run — its steps (layer, duration, rows, state), spend,
inter-layer dependencies and log lines. The per-run log view folds in the former standalone Logs page (audit F6), so a
run's logs are read beside its steps for that same run, not on a page pinned to the latest run.

"Run now" calls `RunService.trigger()`, which starts a detached local process or triggers the owner-created HF job and
returns at once; the page never runs the ingestion itself.

The titles of the run detail are `Section`s of the template, and its texts hold no heading (telemetry spec C9.7). A
time and a duration have the one form of `lakehouse.formats` (spec O9).

The Reason of a run that an error failed is the kind of its first error in words (`KIND_WORDS`), never the text of the
error (local-install spec §6.4). The text can hold a match key, a native id, a file path or a value of a private match,
and every signed-in user opens this page. `lakehouse status` and `lakehouse doctor` show the text on the machine that
holds the lake.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final

from taipy.gui import Markdown  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.formats import duration_text, utc_text
from lakehouse.observability import LogRecord
from lakehouse.services.runs import RunSummary, TriggerResult
from lakehouse.ui.pages._logs_data import filtered_records, log_table_cols
from lakehouse.ui.pages._monitoring_data import (
    DBT_HEADERS,
    DBT_MODELS_TITLE,
    STEP_HEADERS,
    STEPS_NOTE,
    dependency_note,
    dependency_text,
    run_spend_line,
    step_dict,
)
from lakehouse.ui.template import (
    Button,
    Control,
    NavSection,
    PageConfig,
    Prose,
    Section,
    Table,
    Text,
    build_page,
    table_columns,
)
from lakehouse.ui.text import plain

if TYPE_CHECKING:
    from lakehouse.ui.shell import Services

__all__ = [
    "CONFIG",
    "DEFAULT_N",
    "ICON",
    "KIND_WORDS",
    "ROUTE",
    "TITLE",
    "on_log_filter",
    "on_pick_run",
    "page",
    "refresh",
    "run_now",
]

TITLE = "Runs"
ICON = "play_circle"
ROUTE = "runs"
DEFAULT_N = 200  # the most recent N log lines of the selected run (spec §9, folded from the Logs page)
CONFIG = PageConfig(
    title=TITLE,
    icon=ICON,
    nav_section=NavSection("Operations"),
    description="The run history, a non-blocking Run now, and the full detail of the selected run.",
    body=(
        Button("Run now", "on_run_now", primary=True),
        Text("runs_progress"),
        Prose(
            "The run history. Pick a run in the sidebar to see its steps, spend, dependencies and logs. Written is the "
            "rows added or changed; any errors is worse than none; Status is ok, running, failed, skipped or "
            "interrupted. Reason says why a run failed or was skipped. For a run that an error failed, Reason names "
            "the kind of its first error and the count of its other errors; `lakehouse status` and `lakehouse doctor` "
            "show the full text of the error on the machine that holds the lake. An interrupted run stopped before it "
            "ended (its job was killed, or it crashed); the next run does again what it did not publish."
        ),
        Text("runs_failed_note"),
        Table("runs_rows", cell_kinds=(("Status", "state"),)),
        # The detail of the selected run. Its two inner sections are hidden on a lake with no run.
        Section(
            "Run detail",
            (
                Text("runs_detail_header"),
                Section(
                    "Steps",
                    (Prose(STEPS_NOTE), Table("runs_detail_steps", cell_kinds=(("State", "state"),))),
                    render_var="runs_has_detail",
                ),
                Section(
                    "Layer dependencies",
                    (
                        Text("runs_detail_summary"),
                        Section(DBT_MODELS_TITLE, (Table("runs_detail_dbt"),)),
                        Text("runs_detail_note"),
                    ),
                    render_var="runs_has_detail",
                ),
            ),
        ),
        Section(
            "Logs",
            (
                Control(
                    "input",
                    "runs_log_level",
                    label="Level",
                    help="Show only lines of this exact level, for example ERROR or WARNING.",
                    on_change="on_log_filter",
                ),
                Control(
                    "input",
                    "runs_log_text",
                    label="Text contains",
                    help="Show only lines whose message or logger contains this text.",
                    on_change="on_log_filter",
                ),
                Table("runs_logs_rows", render_var="runs_has_detail"),
            ),
        ),
    ),
    sidebar_widgets=(
        Control(
            "selector",
            "runs_selected",
            label="Run",
            help="Pick a past or in-flight run to see its steps, spend, dependencies and logs.",
            lov="runs_run_lov",
            on_change="on_pick_run",
            value_by_id=True,  # lov is (run_id, label); bind the run id, not the tuple
        ),
    ),
)

# Bound client state (built at module scope, fact 8): the overview (progress + history table), and the selected run's
# detail (header, steps, dependency summary + dbt table + note, and the cached/filtered logs). The sidebar Run selector
# (`runs_selected`, `runs_run_lov`) is declared in lakehouse.ui.filter_state: the sidebar binds only the default scope.
runs_progress: str = ""
runs_failed_note: str = ""  # the count of runs that failed before their history row (local-install spec §6.2)
runs_rows: dict[str, list[str]] = {}
runs_detail_header: str = ""
runs_detail_steps: dict[str, list[str]] = {}
runs_detail_summary: str = ""
runs_detail_dbt: dict[str, list[str]] = {}
runs_detail_note: str = ""
runs_logs_rows: dict[str, list[str]] = {}
runs_log_cache: list[LogRecord] = []  # the selected run's records, filtered client-side by on_log_filter
runs_log_level: str = ""
runs_log_text: str = ""
runs_has_detail: bool = False  # gates the two detail sections and the log table: a lake with no run has none

_RUN_HEADERS = ("Started", "Trigger", "Status", "Reason", "Written", "Errors", "Duration")

#: The kind of an error of a run, in words (local-install spec §6.4). It has each kind that the source writes as a
#: constant with severity `error` (`tests/unit/test_pages_runs.py` holds that). It cannot have every kind: a match that
#: fails in the ingest has the class name of its exception as its kind. Such a kind shows as `_ANY_KIND`.
KIND_WORDS: Final[Mapping[str, str]] = {
    "compute_failed": "a match or a compute step could not be computed",
    "dbt_failed": "a dbt build failed",
    "list_failed": "a module could not list its matches",
    "listing_failed": "a listing of a module could not be stored",
    "maintenance_guard": "the file merge was stopped by its safety check",
    "module_unavailable": "a module has no adapter or no parser",
    "reparse_target": "a match could not be parsed again",
    "terminated": "the run was asked to stop",
    "unmapped_field": "a match has a field that is not mapped",
}
_ANY_KIND: Final = "an error"
_FULL_TEXT: Final = "Full text: lakehouse status or lakehouse doctor, on the machine that holds the lake."


def run_now(services: Services) -> TriggerResult:
    """The "Run now" action: start a run and return immediately (never blocks the page on the ingestion)."""
    return services.runs.trigger()


def _run_duration(run: RunSummary) -> str:
    """How long the run took: wall-clock elapsed (ended minus started), or "in flight" while it is still running,
    or "not known" for an interrupted run, which has no end time.
    Stated as a duration so the operator reads elapsed time directly, not an end clock time they must subtract."""
    if run.status == "interrupted":
        return "not known"  # the run stopped before it wrote its end: it is not in flight
    if run.ended_at is None:
        return "in flight"
    return duration_text(max(0.0, (run.ended_at - run.started_at).total_seconds()))


def _reason(run: RunSummary) -> str:
    """The Reason cell of one run. A reason that the run service made from an error row (`reason_kind` is set) shows
    as the kind in words, the count of the run's other errors, and where the full text is: no text of the error
    reaches the page. Every other reason shows as it is: the reason of a history row (`terminated`, a skip) or of a
    failure record, which is the masked message of the exception that ended the run (spec §6.2)."""
    if run.reason_kind is None:
        return run.reason or ""
    words = KIND_WORDS.get(run.reason_kind, _ANY_KIND)
    others = run.error_count - 1
    if others > 0:
        words = f"{words}, and {others} other error{'s' if others > 1 else ''}"
    return f"{words}. {_FULL_TEXT}"


def _run_dict(run: RunSummary) -> dict[str, str]:
    """One run as a native-table row dict."""
    written = run.counts.added + run.counts.changed
    return {
        "Started": utc_text(run.started_at),
        "Trigger": run.trigger,
        "Status": run.status,
        "Reason": _reason(run),
        "Written": f"{written} written",
        "Errors": f"{run.error_count} errors" if run.error_count else "no errors",
        "Duration": _run_duration(run),
    }


def _failed_note(count: int) -> str:
    """The runs that failed before their history row (local-install spec §6.2). Each is in the table from its failure
    record until the next run folds it into the history; the table shows the newest rows up to its limit."""
    if count == 0:
        return ""
    if count == 1:
        return "1 run failed before it wrote its history row. The next run adds it to the history."
    return (
        f"{count} runs failed before they wrote their history row. The next run adds them to the history; the "
        "table shows the newest of them."
    )


def _run_label(run: RunSummary) -> str:
    """The Run selector label: the started time and the status, so the operator picks a run by when it ran."""
    return f"{utc_text(run.started_at)} · {run.status}"


def _progress_text(services: Services, history: list[RunSummary]) -> str:
    """The in-flight progress line, or empty when nothing is running. The name of the source and of the step come
    from the progress object of the lake, so each is made inert."""
    running = [run for run in history if run.status == "running"]
    if not running:
        return ""
    step = services.runs.progress(running[0].run_id)
    where = step.module_id or "starting"
    total = "?" if step.total is None else str(step.total)
    return f"**In flight:** {plain(where)} — {plain(step.step)} ({step.done} of {total})\n"


def _clear_detail(state: Any) -> None:
    """No run to show (an empty lake): clear the detail and hide its sections."""
    state.runs_detail_header = "No runs yet."
    state.runs_detail_steps = table_columns([], STEP_HEADERS)
    state.runs_detail_summary = ""
    state.runs_detail_dbt = table_columns([], DBT_HEADERS)
    state.runs_detail_note = ""
    state.runs_log_cache = []
    state.runs_logs_rows = log_table_cols([])
    state.runs_has_detail = False


def _fill_detail(state: Any, services: Services, summary: RunSummary) -> None:
    """Fill the selected run's steps, spend, dependencies and logs."""
    rows = services.runs.task_rows(summary.run_id)
    dependency = services.runs.dependency(summary.run_id)
    # the spend line can hold an error text of the run object: the page shows it as it is written
    spend = run_spend_line(services.runs, summary.run_id, rows)
    state.runs_detail_header = f"Started {utc_text(summary.started_at)}.\n\n{plain(spend)}"
    state.runs_detail_steps = table_columns([step_dict(row) for row in rows], STEP_HEADERS)
    state.runs_detail_summary = dependency_text(dependency)
    state.runs_detail_dbt = table_columns(
        [{"From (silver)": src, "To (gold)": dst} for src, dst in dependency.dbt_edges], DBT_HEADERS
    )
    state.runs_detail_note = dependency_note(dependency)
    records = services.runs.logs(summary.run_id, limit=DEFAULT_N)
    state.runs_log_cache = records
    shown = filtered_records(records, getattr(state, "runs_log_level", ""), getattr(state, "runs_log_text", ""))
    state.runs_logs_rows = log_table_cols(shown)
    state.runs_has_detail = True


def refresh(state: Any, services: Services) -> None:
    """Fill the history, the in-flight progress and the Run selector, then the selected run's detail (§4). The
    selection defaults to the latest run and falls back to it when a stale selection no longer exists."""
    history = services.runs.history()
    state.runs_progress = _progress_text(services, history)
    state.runs_failed_note = _failed_note(services.runs.unfolded_failures())
    state.runs_rows = table_columns([_run_dict(run) for run in history], _RUN_HEADERS)
    state.runs_run_lov = [(run.run_id, _run_label(run)) for run in history]
    valid = {run.run_id for run in history}
    selected = getattr(state, "runs_selected", "") or ""
    if selected not in valid:
        selected = history[0].run_id if history else ""
    state.runs_selected = selected
    if selected:
        _fill_detail(state, services, next(run for run in history if run.run_id == selected))
    else:
        _clear_detail(state)


def on_pick_run(state: Any, services: Services, value: str) -> None:
    """Reload the detail for the newly picked run. Services-backed, dispatched by the Gui-level on_change (spec S03)."""
    state.runs_selected = value
    refresh(state, services)


def on_log_filter(state: Any, services: Any, value: str) -> None:
    """Re-filter the selected run's cached log records client-side (the dispatcher passes `services`; this handler
    does not use it). Shared handler shape `(state, services, value)` per spec C06."""
    records: list[LogRecord] = getattr(state, "runs_log_cache", [])
    shown = filtered_records(records, getattr(state, "runs_log_level", ""), getattr(state, "runs_log_text", ""))
    state.runs_logs_rows = log_table_cols(shown)


page = Markdown(build_page(CONFIG))
