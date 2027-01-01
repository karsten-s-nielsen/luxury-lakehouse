"""What a run delegated, read from the lake (delegation spec D17, D19; plan Task 12, decision 24).

`lakehouse status` and the run services read the delegation of a run through this module only. It has the one SQL
text of the spend of a job (`JOB_SPEND_SQL`), so the status, the run history and the pages give one number.

The spend of a job has three cases (spec D17):

- An `ended` row with both times: the rate multiplied by the run time. The spend is final.
- An `ended` row with no start whose class is not `unknown`: 0, because the job never ran. The spend is final.
- Every other case has no known run time: the rate multiplied by the `timeout` of the job. The spend is not final:
  it is the most that the job can cost ("at most").

A job counts for the run that launched it, also when a later run wrote its `ended` row.

A lake that the release before this cycle wrote has no table of the delegation (plan decision 30). Each read first
asks for the tables, and gives "nothing" without them.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final

import duckdb

from lakehouse.catalog.tables import table_exists
from lakehouse.delegate import kinds
from lakehouse.observability import JobSpend, JobSpendUnknownError

__all__ = [
    "COUNT_COLUMNS",
    "JOB_SPEND_SQL",
    "NOT_RECORDED",
    "NO_STEP",
    "FanoutReport",
    "delegation_report",
    "run_job_spend",
]

#: The count columns of `ops_delegate_fanouts` (spec D17), in the order of the status table.
COUNT_COLUMNS: Final = (
    "stale_matches",
    "job_matches",
    "units",
    "jobs",
    "served_matches",
    "compared_matches",
    "local_matches",
    "no_plan_matches",
)
#: The end state of a step that has job rows or error rows in a run, and no fan-out row: the run ended before it
#: wrote the row. Its jobs can still cost money, so the step is shown.
NOT_RECORDED: Final = "not recorded"
#: The step of a job row or of an error row that names no step.
NO_STEP: Final = "(no step)"

_FANOUTS: Final = "ops_delegate_fanouts"
_JOBS: Final = "ops_delegate_jobs"
_ERRORS: Final = "ops_errors"

#: One row for a job: its id, the run that launched it, its step, its spend in USD and whether the spend is final.
#: The text is one SELECT with no parameter, so a reader can put it into a larger query. A job has one `launched`
#: row. Of two `ended` rows of one job, the row with both times is the record of the job, then a row whose class is
#: known. A spend that cannot be computed is NULL: the rate table does not hold the flavour of the job, or a job with
#: no known run time has no `timeout`. A reader must not take a NULL as 0 (observability spec section 7.3).
JOB_SPEND_SQL: Final[str] = f"""
WITH launched AS (
    SELECT job_id,
           any_value(launched_run_id) AS launched_run_id,
           any_value(step) AS step,
           any_value(timeout_seconds) AS timeout_seconds,
           any_value(rate_usd_per_hour) AS rate
    FROM lake.main.{_JOBS}
    WHERE row_kind = 'launched'
    GROUP BY job_id),
ended AS (
    SELECT job_id, launched_run_id, step, timeout_seconds, rate_usd_per_hour AS rate, started_at, ended_at, end_class
    FROM lake.main.{_JOBS}
    WHERE row_kind = 'ended'
    QUALIFY row_number() OVER (
        PARTITION BY job_id
        ORDER BY (started_at IS NOT NULL AND ended_at IS NOT NULL) DESC,
                 (end_class IS NOT NULL AND end_class <> 'unknown') DESC,
                 ended_at DESC NULLS LAST,
                 run_id DESC) = 1),
jobs AS (
    SELECT coalesce(l.job_id, e.job_id) AS job_id,
           coalesce(l.launched_run_id, e.launched_run_id) AS launched_run_id,
           coalesce(l.step, e.step) AS step,
           coalesce(l.timeout_seconds, e.timeout_seconds) AS timeout_seconds,
           coalesce(l.rate, e.rate) AS rate,
           e.started_at IS NOT NULL AND e.ended_at IS NOT NULL AS ran,
           e.job_id IS NOT NULL AND e.started_at IS NULL
               AND e.end_class IS NOT NULL AND e.end_class <> 'unknown' AS never_ran,
           greatest(epoch(e.ended_at) - epoch(e.started_at), 0) AS run_seconds
    FROM launched AS l FULL JOIN ended AS e ON e.job_id = l.job_id)
SELECT job_id,
       launched_run_id,
       step,
       CASE WHEN never_ran THEN 0.0
            WHEN ran THEN rate * run_seconds / 3600.0
            ELSE rate * timeout_seconds / 3600.0 END AS usd,
       ran OR never_ran AS final
FROM jobs
"""  # noqa: S608 - the one name in the text is the constant of the table; no outside input

_RUN_SPEND_SQL: Final = (
    f"SELECT job_id, step, usd, final FROM ({JOB_SPEND_SQL}) WHERE launched_run_id = ? ORDER BY job_id"  # noqa: S608
)
_FANOUTS_SQL: Final = (
    f"SELECT step, end_state, {', '.join(COUNT_COLUMNS)} FROM lake.main.{_FANOUTS} "  # noqa: S608 - constants only
    "WHERE run_id = ? ORDER BY opened_at, step"
)
_KINDS_SQL: Final = f"SELECT kind, message FROM lake.main.{_ERRORS} WHERE run_id = ? AND kind IN ?"  # noqa: S608


@dataclass(frozen=True)
class FanoutReport:
    """The delegation of one step in one run."""

    step: str
    end_state: str  # of `records.END_STATES`, or `NOT_RECORDED`
    counts: Mapping[str, int]  # the count columns of ops_delegate_fanouts; empty for `NOT_RECORDED`
    spend: JobSpend | None  # of the jobs that the run launched for the step; None: it launched none, or not known
    kinds: Mapping[str, int]  # each kind of spec D10 that the run recorded for this step
    spend_known: bool = True  # False: a job of the step has no spend, because its row has no rate or no timeout


@dataclass(frozen=True)
class _JobSpend:
    """The spend of one job. `usd` None: its row has no rate or no timeout, so its spend is not known."""

    job_id: str
    usd: float | None
    final: bool


def _sum(run_id: str, spends: Sequence[_JobSpend]) -> JobSpend | None:
    """The spend of the jobs together, or None for no job. A job with no known spend is a `JobSpendUnknownError`: a
    sum without it would read as the whole spend."""
    if not spends:
        return None
    usd = 0.0
    for spend in spends:
        if spend.usd is None:
            raise JobSpendUnknownError(
                f"the job {spend.job_id} of the run {run_id} has no spend: its row has no rate or no timeout "
                f"(lake.main.{_JOBS}). A spend that is not known is not shown as 0"
            )
        usd += spend.usd
    return JobSpend(usd=round(usd, 6), final=all(spend.final for spend in spends), jobs=len(spends))


def _job_spends(conn: duckdb.DuckDBPyConnection, run_id: str) -> dict[str, list[_JobSpend]]:
    """Step -> the spend of each job that the run launched. The table is there."""
    found: dict[str, list[_JobSpend]] = {}
    rows: list[tuple[Any, ...]] = conn.execute(_RUN_SPEND_SQL, [run_id]).fetchall()
    for job_id, step, usd, final in rows:
        spend = _JobSpend(str(job_id), None if usd is None else float(usd), bool(final))
        found.setdefault(NO_STEP if step is None else str(step), []).append(spend)
    return found


def run_job_spend(conn: duckdb.DuckDBPyConnection, run_id: str) -> JobSpend | None:
    """The spend of the jobs that the run `run_id` launched, or None when it launched none. A lake with no table of
    the delegation gives None."""
    if not table_exists(conn, _JOBS):
        return None
    return _sum(run_id, [spend for spends in _job_spends(conn, run_id).values() for spend in spends])


def _step_kinds(conn: duckdb.DuckDBPyConnection, run_id: str) -> dict[str, Counter[str]]:
    """Step -> kind -> count, for the error rows of the run with a kind of the delegation. A message of such a row
    starts with its step (`kinds.tell`)."""
    if not table_exists(conn, _ERRORS):  # the table is made at the first error of the lake
        return {}
    found: dict[str, Counter[str]] = {}
    rows: list[tuple[Any, ...]] = conn.execute(_KINDS_SQL, [run_id, sorted(kinds.SEVERITIES)]).fetchall()
    for kind, message in rows:
        step, colon, _text = str(message).partition(": ")
        found.setdefault(step if colon else NO_STEP, Counter())[str(kind)] += 1
    return found


def delegation_report(conn: duckdb.DuckDBPyConnection, run_id: str) -> tuple[FanoutReport, ...]:
    """The fan-outs of the run `run_id` in the order of their opening, each with its counts, its end state, its job
    spend and its error kinds. A step with jobs or error kinds and no fan-out row follows, with the end state
    `NOT_RECORDED`. A lake with no table of the delegation gives `()`. A step with a job that has no known spend has
    `spend_known` False: the other facts of the run stay readable."""
    if not table_exists(conn, _FANOUTS, _JOBS):
        return ()
    spends = _job_spends(conn, run_id)
    by_step = _step_kinds(conn, run_id)

    def report(step: str, end_state: str, counts: Mapping[str, int]) -> FanoutReport:
        of_step = spends.get(step, [])
        known = all(spend.usd is not None for spend in of_step)
        return FanoutReport(
            step=step,
            end_state=end_state,
            counts=counts,
            spend=_sum(run_id, of_step) if known else None,
            kinds=dict(sorted(by_step.get(step, Counter()).items())),
            spend_known=known,
        )

    rows: list[tuple[Any, ...]] = conn.execute(_FANOUTS_SQL, [run_id]).fetchall()
    reports = [
        report(
            str(step),
            str(end_state),
            {name: int(value) for name, value in zip(COUNT_COLUMNS, counts, strict=True)},
        )
        for step, end_state, *counts in rows
    ]
    recorded = {found.step for found in reports}
    reports += [report(step, NOT_RECORDED, {}) for step in sorted({*spends, *by_step} - recorded)]
    return tuple(reports)
