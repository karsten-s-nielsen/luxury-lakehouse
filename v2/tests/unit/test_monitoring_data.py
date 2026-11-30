"""The Taipy-free monitoring data module (page-binding plan PB1): the shared spend computation the public page and
the Taipy monitoring page both use must live here and import no Taipy, so the public page stays socket-free and
Taipy-free even once the monitoring page gains a module-level Markdown (PB5)."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

from lakehouse.observability import RATE_TABLE_DATE, DependencyView, TaskRow
from lakehouse.ui.pages._monitoring_data import STEPS_NOTE, dependency_note, dependency_text, spend_line, step_dict


def _row(**over: Any) -> TaskRow:
    base: dict[str, Any] = {
        "run_id": "r1",
        "task": "lakehouse.run",
        "parent_task": None,
        "layer": None,
        "started_at": "2026-10-28T09:00:00+00:00",
        "duration_seconds": 1.0,
        "row_count": None,
        "state": "ok",
        "visibility": None,
        "execution_context": "hf_job",
        "flavour": "cpu-basic",
        "cost_usd": None,
        "cost_error": None,
    }
    base.update(over)
    return TaskRow(**base)


def test_spend_line_cases() -> None:
    # the one form of a cost (spec O9): the unit after the number, four decimals
    assert spend_line([_row(cost_usd=0.02)]) == f"Spend: est. 0.0200 USD at {RATE_TABLE_DATE} rates (process time)"
    assert spend_line([_row(cost_usd=None, cost_error="missing flavour")]) == "Spend: not available — missing flavour"
    assert spend_line([_row()]) == "Spend: not available for this run"
    # a cost that is not zero never shows as zero: with two decimals this one was "$0.00"
    assert spend_line([_row(cost_usd=0.0035)]) == f"Spend: est. 0.0035 USD at {RATE_TABLE_DATE} rates (process time)"


def test_a_step_row_has_the_one_form_of_a_duration() -> None:
    assert step_dict(_row(duration_seconds=12.5))["Duration"] == "12.5 s"  # it was "12.500s"
    assert step_dict(_row(duration_seconds=0.008))["Duration"] == "8.0 ms"  # it was "0.008s"
    assert step_dict(_row(duration_seconds=576.0))["Duration"] == "9.6 min"
    assert "process time" in STEPS_NOTE and "higher" in STEPS_NOTE  # what the column is, and its direction


def test_the_dependency_text_shows_a_name_from_the_lake_as_it_is_written() -> None:
    """Spec O11: a text of a page is Markdown. A layer name and a note come from the run object of the lake, so each
    is made inert: the page shows the characters, and they add no markup."""
    marked = DependencyView(run_edges=[("bronze", "silver_*x*")], dbt_edges=[], note="built with _dbt_ 1.2 <beta>")
    text = dependency_text(marked)
    assert "Run layers: bronze → silver\\_\\*x\\*" in text.splitlines()
    assert dependency_note(marked) == "> built with \\_dbt\\_ 1.2 \\<beta\\>"
    plain_view = DependencyView(run_edges=[("bronze", "silver"), ("silver", "gold")], dbt_edges=[], note=None)
    assert dependency_text(plain_view).splitlines() == [
        "These edges are containment and run order, not data dependencies.",
        "",
        "Layers: bronze is the raw ingest, silver is cleaned, gold is the published marts.",
        "",
        "Run layers: bronze → silver · silver → gold",
    ]  # the label of the dbt table is the title of its section now (DBT_MODELS_TITLE)
    assert dependency_note(plain_view) == ""  # no note: no empty quote on the page
    assert "Run layers: —" in dependency_text(DependencyView(run_edges=[], dbt_edges=[], note=None)).splitlines()


def test_monitoring_data_imports_no_taipy() -> None:
    code = (
        "import lakehouse.ui.pages._monitoring_data, sys; "
        "assert 'taipy' not in sys.modules, sorted(m for m in sys.modules if 'taipy' in m)"
    )
    result = subprocess.run(  # noqa: S603 - trusted: our own constant code string and sys.executable
        [sys.executable, "-c", code], capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr
