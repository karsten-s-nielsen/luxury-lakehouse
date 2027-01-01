"""The Monitoring page (spec §7.2-§7.4, §6.3): spend per run and the inter-layer dependency view.

It shows only the run's steps (layer, duration, rows, state), the run-level spend estimate, and the layer/model
dependency edges — never a match name or id — so it is safe for an anonymous caller by column scope (§6.4). Spend is
a dated static-table estimate over measured process time, not live billing (§7.3).

The two titles of the page are `Section`s of the template, and the texts come from `_monitoring_data`: this module
writes no heading (telemetry spec C9.7).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from taipy.gui import Markdown  # pyright: ignore[reportMissingTypeStubs]

from lakehouse.formats import utc_text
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
from lakehouse.ui.template import NavSection, PageConfig, Prose, Section, Table, Text, build_page, table_columns
from lakehouse.ui.text import plain

if TYPE_CHECKING:
    from lakehouse.ui.shell import Services

__all__ = ["CONFIG", "ICON", "ROUTE", "TITLE", "page", "refresh"]

TITLE = "Monitoring"
ICON = "monitoring"
ROUTE = "monitoring"
CONFIG = PageConfig(
    title=TITLE,
    icon=ICON,
    nav_section=NavSection("Operations"),
    description="Spend per run and the inter-layer dependency view. It carries no team or player identity.",
    body=(
        Text("monitoring_top"),
        # The two sections are hidden on a lake with no run: the page then shows only "No runs yet."
        Section(
            "Steps",
            (Prose(STEPS_NOTE), Table("monitoring_steps_rows", cell_kinds=(("State", "state"),))),
            render_var="monitoring_has_run",
        ),
        Section(
            "Layer dependencies",
            (
                Text("monitoring_deps"),
                Section(DBT_MODELS_TITLE, (Table("monitoring_dbt_rows"),)),
                Text("monitoring_note"),
            ),
            render_var="monitoring_has_run",
        ),
    ),
    reads_match_data=False,  # run steps, spend and layer edges only — no match/team/player identity (spec §6.3)
)

# Bound client state (built at module scope, fact 8).
monitoring_top: str = ""  # when the latest run started, and its spend; or "No runs yet."
monitoring_deps: str = ""  # the text above the dbt table: what an edge is, and the layers of the run
monitoring_note: str = ""  # the optional dependency note, shown after the dbt table
monitoring_steps_rows: dict[str, list[str]] = {}  # the per-step native table
monitoring_dbt_rows: dict[str, list[str]] = {}  # the silver→gold dbt native table
monitoring_has_run: bool = False  # gates the two sections so a no-runs lake shows only "No runs yet."


def refresh(state: Any, services: Services) -> None:
    """Fill the spend + dependency view into the display variables (§4). Display-only; gated by `monitoring_has_run`.
    The anonymous public page renders the same data via the Taipy-free `_monitoring_data` module (ADR-011, §2.1)."""
    history = services.runs.history(limit=1)
    state.monitoring_has_run = bool(history)
    if not history:
        state.monitoring_top = "No runs yet."
        state.monitoring_deps = ""
        state.monitoring_note = ""
        state.monitoring_steps_rows = table_columns([], STEP_HEADERS)
        state.monitoring_dbt_rows = table_columns([], DBT_HEADERS)
        return
    latest = history[0]
    rows = services.runs.task_rows(latest.run_id)
    dependency = services.runs.dependency(latest.run_id)
    # the spend line can hold an error text of the run object: the page shows it as it is written
    spend = run_spend_line(services.runs, latest.run_id, rows)
    state.monitoring_top = f"Latest run started {utc_text(latest.started_at)}.\n\n{plain(spend)}"
    state.monitoring_steps_rows = table_columns([step_dict(row) for row in rows], STEP_HEADERS)
    state.monitoring_deps = dependency_text(dependency)
    state.monitoring_dbt_rows = table_columns(
        [{"From (silver)": src, "To (gold)": dst} for src, dst in dependency.dbt_edges], DBT_HEADERS
    )
    state.monitoring_note = dependency_note(dependency)


page = Markdown(build_page(CONFIG))
