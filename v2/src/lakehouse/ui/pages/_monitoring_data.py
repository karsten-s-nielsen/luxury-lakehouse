"""Taipy-free monitoring computation (page-binding addendum §3): the step rows, the spend estimate and the dependency
texts that the Monitoring page, the Runs page and the anonymous public page render. It imports no Taipy and no socket,
so the public page stays Taipy-free even once the Taipy Monitoring page gains a module-level `Markdown`. Pure functions
over `observability` types only.

A time, a duration and a cost have the one form of `lakehouse.formats` (telemetry spec O9). A text for a Markdown
element holds a name from the lake only through `plain`, so the page shows it as it is written (spec O11).
"""

from __future__ import annotations

from typing import Final, Protocol

from lakehouse.formats import duration_text, spend_text, usd_text
from lakehouse.observability import RATE_TABLE_DATE, DependencyView, JobSpend, JobSpendUnknownError, TaskRow
from lakehouse.ui.text import plain

__all__ = [
    "DBT_HEADERS",
    "DBT_MODELS_TITLE",
    "STEPS_NOTE",
    "STEP_HEADERS",
    "dependency_note",
    "dependency_text",
    "run_spend_line",
    "spend_line",
    "step_dict",
]

# The per-step and dbt-edge table headers, shared so the Monitoring page (latest run, anon) and the Runs page's
# run-detail drill-down render the same step table from one source (F6 consistency).
STEP_HEADERS = ("Step", "Layer", "Duration", "Rows", "State")
DBT_HEADERS = ("From (silver)", "To (gold)")
#: What the Duration column of the step table is, and its direction. Each page shows it above the table.
STEPS_NOTE: Final = "The duration is measured process time; higher means that step took longer."


def step_dict(row: TaskRow) -> dict[str, str]:
    """One run step as a native-table row dict (step, layer, duration, rows, state)."""
    return {
        "Step": row.task,
        "Layer": row.layer or "—",
        "Duration": duration_text(row.duration_seconds),
        "Rows": "—" if row.row_count is None else str(row.row_count),
        "State": row.state,
    }


def _process_spend(rows: list[TaskRow]) -> tuple[str, bool]:
    """The line of the process time of a run, and whether it holds an estimate."""
    run_row = next((row for row in rows if row.cost_usd is not None or row.cost_error is not None), None)
    if run_row is None:
        return "Spend: not available for this run", False
    if run_row.cost_error:
        return f"Spend: not available — {run_row.cost_error}", False
    if run_row.cost_usd is None:  # an empty error text and no cost
        return "Spend: not available for this run", False
    return f"Spend: est. {usd_text(run_row.cost_usd)} at {RATE_TABLE_DATE} rates (process time)", True


def _with_jobs(rows: list[TaskRow], jobs: str | None) -> str:
    """The spend line with the part of the HF Jobs. `jobs` is their spend as text, or None for a spend that is not
    known. The job spend is named beside the estimate of the process time, and never added to it. A line with no
    estimate has words in place of a number, so the job spend is then a sentence of its own."""
    line, estimated = _process_spend(rows)
    if estimated:
        return f"{line} + {f'{jobs} of jobs' if jobs else 'a job spend that is not known'}"
    return f"{line}. HF Jobs: {jobs or 'a spend that is not known'}"


def spend_line(rows: list[TaskRow], jobs: JobSpend | None = None) -> str:
    """The run's spend as a dated estimate (spec §7.3). A missing or failed cost is surfaced, never shown as zero.
    The line is plain text: a page that shows it in a Markdown element makes it inert (`plain`), and the public page
    escapes it for HTML.

    `jobs` is the spend of the HF Jobs that the run launched (delegation spec D23). The line names it after the
    estimate of the process time, with "at most" when a job has no end yet. With no job, and with jobs that cost
    nothing, the line is the line of before. No form of the line holds a name or an id of the data."""
    if jobs is None or not jobs.usd:
        return _process_spend(rows)[0]
    return _with_jobs(rows, spend_text(jobs.usd, final=jobs.final))


class _JobSpends(Protocol):
    """The part of the run service that the spend line of a run reads."""

    def job_spend(self, run_id: str) -> JobSpend | None: ...


def run_spend_line(runs: _JobSpends, run_id: str, rows: list[TaskRow]) -> str:
    """The spend line of the run `run_id`, with the spend of its HF Jobs as the run service gives it: the one way of
    the Monitoring page, the Runs page and the public page. A job with no rate has no spend, and the service refuses
    it (`JobSpendUnknownError`): the line then says in words that the job spend is not known. The process estimate
    alone would read as the whole spend, and an error would take the page down. Another error of the read is a
    fault and is not caught."""
    try:
        jobs = runs.job_spend(run_id)
    except JobSpendUnknownError:
        return _with_jobs(rows, None)
    return spend_line(rows, jobs)


#: The title of the nested section that holds the table of the dbt models, on the Runs and the Monitoring pages. It was
#: a label line at the end of the dependency text; a label is a heading in another form (the owner's decision 1:B).
DBT_MODELS_TITLE: Final = "dbt models (silver feeds gold)"


def dependency_text(dependency: DependencyView) -> str:
    """The Markdown text of the layer dependencies, before the section of the dbt models: what an edge is, what a
    layer is, and the layers of the run in their order. A layer name comes from the run object of the lake, so it is
    made inert."""
    run_edges = " · ".join(f"{plain(src)} → {plain(dst)}" for src, dst in dependency.run_edges) or "—"
    return (
        "These edges are containment and run order, not data dependencies.\n\n"
        "Layers: bronze is the raw ingest, silver is cleaned, gold is the published marts.\n\n"
        f"Run layers: {run_edges}"
    )


def dependency_note(dependency: DependencyView) -> str:
    """The note of the dependency view as a Markdown quote, or an empty text when the view has none."""
    return f"> {plain(dependency.note)}" if dependency.note else ""
