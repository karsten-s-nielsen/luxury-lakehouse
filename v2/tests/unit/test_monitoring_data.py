"""The Taipy-free monitoring data module (page-binding plan PB1): the shared spend computation the public page and
the Taipy monitoring page both use must live here and import no Taipy, so the public page stays socket-free and
Taipy-free even once the monitoring page gains a module-level Markdown (PB5)."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

import pytest

from lakehouse.observability import RATE_TABLE_DATE, DependencyView, JobSpend, JobSpendUnknownError, TaskRow
from lakehouse.ui.pages._monitoring_data import (
    STEPS_NOTE,
    dependency_note,
    dependency_text,
    run_spend_line,
    spend_line,
    step_dict,
)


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


_TODAY = f"Spend: est. 0.0200 USD at {RATE_TABLE_DATE} rates (process time)"


def test_spend_line_with_jobs() -> None:
    """T40: the spend of a run names the spend of its HF Jobs beside the estimate of its process time. A spend that
    is not final has "at most". With no job the line is the line of before. No form holds the word that the public
    page refuses. The break: a run of the Mac Mini that paid for jobs and reads `0 USD`."""
    rows = [_row(cost_usd=0.02)]
    final, not_final = JobSpend(usd=0.11, final=True, jobs=3), JobSpend(usd=0.11, final=False, jobs=3)
    forms = [spend_line(rows), spend_line(rows, None), spend_line(rows, final), spend_line(rows, not_final)]
    assert forms == [_TODAY, _TODAY, f"{_TODAY} + 0.1100 USD of jobs", f"{_TODAY} + at most 0.1100 USD of jobs"]
    local = spend_line([_row(cost_usd=0.0)], final)
    assert local == f"Spend: est. 0 USD at {RATE_TABLE_DATE} rates (process time) + 0.1100 USD of jobs"
    # jobs that never ran cost nothing: the line has nothing to add
    assert spend_line(rows, JobSpend(usd=0.0, final=True, jobs=2)) == _TODAY
    for line in (*forms, local):
        assert "match" not in line.lower(), line


def test_a_spend_line_with_no_process_estimate_names_the_jobs_apart() -> None:
    """A run with no process estimate has words in place of a number. The job spend is then a sentence of its own:
    behind a `+` it would read as a part of the reason."""
    spend = JobSpend(usd=0.11, final=False, jobs=1)
    assert spend_line([_row()], spend) == "Spend: not available for this run. HF Jobs: at most 0.1100 USD"
    told = spend_line([_row(cost_error="missing flavour")], JobSpend(usd=0.11, final=True, jobs=1))
    assert told == "Spend: not available — missing flavour. HF Jobs: 0.1100 USD"


class _Spends:
    """The part of the run service that the spend line of a run reads."""

    def __init__(self, spend: JobSpend | None, *, unknown: bool = False) -> None:
        self._spend = spend
        self._unknown = unknown
        self.asked: list[str] = []

    def job_spend(self, run_id: str) -> JobSpend | None:
        self.asked.append(run_id)
        if self._unknown:
            raise JobSpendUnknownError(f"the job j1 of the run {run_id} has no spend")
        return self._spend


def test_the_spend_line_of_a_run_reads_the_job_spend_of_that_run() -> None:
    runs = _Spends(JobSpend(usd=0.11, final=True, jobs=3))
    assert run_spend_line(runs, "r7", [_row(cost_usd=0.02)]) == f"{_TODAY} + 0.1100 USD of jobs"
    assert runs.asked == ["r7"]
    assert run_spend_line(_Spends(None), "r7", [_row(cost_usd=0.02)]) == _TODAY


@pytest.mark.parametrize(
    ("row", "line"),
    [
        ({"cost_usd": 0.02}, f"{_TODAY} + a job spend that is not known"),
        ({}, "Spend: not available for this run. HF Jobs: a spend that is not known"),
    ],
)
def test_a_job_spend_that_is_not_known_is_said_in_the_spend_line(row: dict[str, float], line: str) -> None:
    """A job with no rate has no spend (`run_job_spend` refuses it). The page shows the line with words for the
    jobs: the process estimate alone would read as the whole spend, and an error would take the page down."""
    assert run_spend_line(_Spends(None, unknown=True), "r7", [_row(**row)]) == line


def test_another_error_of_the_job_spend_read_is_not_hidden() -> None:
    """Only the error of a spend that is not known becomes words of the line. Another error of the read is a
    fault, and the page fails on it: words in its place would hide the fault."""

    class _Broken:
        def job_spend(self, run_id: str) -> JobSpend | None:
            raise ValueError("another fault of the read")

    with pytest.raises(ValueError, match="another fault of the read"):
        run_spend_line(_Broken(), "r7", [_row(cost_usd=0.02)])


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
