"""The launched jobs of a fan-out or of a proof: their labels, their ends and their rows (delegation spec D11, D17).
The job file and the launch request of a job are in `stage.py`.

The functions of this module read no port. One function reads the lake: the jobs that it knows as launched and not as
ended.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from lakehouse.catalog.tables import table_exists
from lakehouse.delegate.layout import step_slug
from lakehouse.delegate.records import JobRow

if TYPE_CHECKING:
    from lakehouse.delegate.plan import Unit
    from lakehouse.delegate.ports import JobRequest, JobState
    from lakehouse.delegate.unit import JobFile

__all__ = [
    "LAKE_LABEL",
    "RUN_LABEL",
    "STEP_LABEL",
    "UNKNOWN_END",
    "Job",
    "LaunchedJob",
    "ended_row",
    "labels",
    "launched_with_no_end",
    "of_earlier_runs",
]

#: The labels of a job (spec D11): the id of the lake, the id of the run and the step.
LAKE_LABEL: Final = "lake"
RUN_LABEL: Final = "run"
STEP_LABEL: Final = "step"
#: The end class of a job that the executor does not know any more (spec D17).
UNKNOWN_END: Final = "unknown"


def _end_class(final: JobState | None) -> str:
    """The class of an end: `unknown` for a job that the executor does not know any more (None)."""
    return UNKNOWN_END if final is None or final.end_class is None else final.end_class


@dataclass
class Job:
    """One launched job of a fan-out."""

    job_id: str
    request: JobRequest
    file: JobFile
    units: tuple[Unit, ...]  # in the order of the job file, each with the cards that the job computes
    second: bool = False  # the new launch of a job that ended with a fault: it gets no further launch (spec D11)
    launch_recorded: bool = False  # its `launched` row is in a finished span
    end_recorded: bool = False  # its `ended` row is in a finished span
    seen_end: bool = False  # the fan-out has read the final state of the job
    final: JobState | None = None  # that state. None with `seen_end`: the executor does not know the job any more
    settled: bool = False  # the fan-out has acted on the end, with a listing that is newer than the end
    cancel_sent: bool = False

    def note(self, state: JobState | None) -> None:
        """Take a state of the job that was read now. A job that has ended, or that the executor does not know any
        more, has its final state then."""
        if state is None or state.stage == "ended":
            self.seen_end, self.final = True, state

    @property
    def end_class(self) -> str | None:
        """The class of the end of the job, or None while the fan-out has not seen its end."""
        return _end_class(self.final) if self.seen_end else None

    def launched_row(self, run_id: str) -> JobRow:
        """The row that a run writes at the launch: it has no time."""
        return JobRow(
            row_kind="launched",
            job_id=self.job_id,
            launched_run_id=run_id,
            step=self.file.step,
            flavor=self.request.flavor,
            timeout_seconds=self.request.timeout_seconds,
        )

    def ended_row(self, run_id: str) -> JobRow | None:
        """The row of the end of the job, from its final state. None while the fan-out has not seen its end."""
        if not self.seen_end:
            return None
        return ended_row(
            self.job_id,
            self.final,
            launched_run_id=run_id,
            step=self.file.step,
            flavor=self.request.flavor,
            timeout_seconds=self.request.timeout_seconds,
        )


def ended_row(
    job_id: str,
    state: JobState | None,
    *,
    launched_run_id: str | None,
    step: str | None,
    flavor: str | None,
    timeout_seconds: int | None,
) -> JobRow | None:
    """The `ended` row of a job from its state, or None for a job that has not ended.

    A job that the executor does not know any more (`state` None) has the end class `unknown` and no times: its
    spend then counts as the most that it can cost (spec D17)."""
    if state is not None and state.stage != "ended":
        return None
    return JobRow(
        row_kind="ended",
        job_id=job_id,
        launched_run_id=launched_run_id,
        step=step,
        flavor=flavor,
        timeout_seconds=timeout_seconds,
        created_at=None if state is None else state.created_at,
        started_at=None if state is None else state.started_at,
        ended_at=None if state is None else state.ended_at,
        end_class=_end_class(state),
    )


@dataclass(frozen=True)
class LaunchedJob:
    """A job as its `launched` row in the lake tells it."""

    job_id: str
    launched_run_id: str | None
    step: str | None
    flavor: str | None
    timeout_seconds: int | None


_JOBS_TABLE: Final = "ops_delegate_jobs"
_NO_END_SQL: Final = f"""
SELECT launched.job_id, launched.launched_run_id, launched.step, launched.flavor, launched.timeout_seconds
FROM lake.main.{_JOBS_TABLE} AS launched
WHERE launched.row_kind = 'launched'
    AND NOT EXISTS (
        SELECT 1
        FROM lake.main.{_JOBS_TABLE} AS ended
        WHERE ended.row_kind = 'ended' AND ended.job_id = launched.job_id
    )
ORDER BY launched.job_id
"""  # noqa: S608 - a constant table name


def launched_with_no_end(conn: Any) -> list[LaunchedJob]:
    """The jobs that the lake knows as launched and not as ended (spec D17). A lake that never delegated has no job
    table, and so no such job."""
    if not table_exists(conn, _JOBS_TABLE):
        return []
    return [LaunchedJob(*row) for row in conn.execute(_NO_END_SQL).fetchall()]


def labels(lake: str, run_id: str, step: str) -> dict[str, str]:
    """The labels of a job of the fan-out of `step` in the run `run_id` on the lake `lake`."""
    return {LAKE_LABEL: lake, RUN_LABEL: run_id, STEP_LABEL: step_slug(step)}


def of_earlier_runs(active: Sequence[JobState], lake: str, run_id: str) -> list[str]:
    """The ids of the active jobs that an earlier run of this lake launched (spec D13). A job of another lake, of
    this run or of another program is not one of them."""
    return [
        state.job_id
        for state in active
        if state.labels.get(LAKE_LABEL) == lake and RUN_LABEL in state.labels and state.labels[RUN_LABEL] != run_id
    ]
