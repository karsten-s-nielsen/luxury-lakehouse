"""The compute budget against the job's own time limit (telemetry spec R4; ADR-017).

`budget_seconds` plus `startup_allowance_seconds` must stay within the timeout of the job that runs the ingestion. A
job that passes its timeout is killed: it loses the matches that it has not published, and it writes no run row. So
the compute has its own deadline, set from the budget, and stops in time (`compute/control.py`).

HF Jobs gives a job its limit in `HF_JOB_TIMEOUT`. A run compares its budget with that limit at its start:

- no limit is given (a `local` run): no check;
- the budget fits: no change;
- the budget does not fit: the run uses the limit less the startup allowance as its budget (`reduced`). The deadlines
  of each layer follow the smaller budget. With no time left, the compute starts no match and reports the matches as
  deferred, as it does at a deadline;
- the value is not a whole number of seconds: the run keeps its configured budget (`unreadable`).

The run records `reduced` and `unreadable` as a warning: this module only decides.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Final, Literal

from lakehouse.config.model import ComputeConfig

__all__ = ["JOB_LIMIT_ENV", "BudgetFit", "BudgetProblem", "fit_budget"]

#: The environment variable in which HF Jobs gives a job its time limit, in whole seconds.
JOB_LIMIT_ENV: Final = "HF_JOB_TIMEOUT"
BudgetProblem = Literal["reduced", "unreadable"]

_WHOLE_SECONDS: Final = re.compile(r"[0-9]+")


@dataclass(frozen=True)
class BudgetFit:
    """The compute configuration that a run uses, after the comparison with the job's limit."""

    config: ComputeConfig  # the configuration in force
    limit_seconds: int | None  # the job's limit as it was read; None when none was given or it was not readable
    problem: BudgetProblem | None  # None: nothing to tell


def fit_budget(config: ComputeConfig, limit: str | None) -> BudgetFit:
    """`config` fitted to the job's time limit `limit` (the value of `HF_JOB_TIMEOUT`, or None when it is not set).

    A reduced configuration is a copy with a smaller `budget_seconds`, never below zero. The copy is made without
    validation on purpose: a budget below the reserves is the stated case "no time is left", and the compute control
    then starts no match."""
    if limit is None:
        return BudgetFit(config, None, None)
    if _WHOLE_SECONDS.fullmatch(limit) is None:
        return BudgetFit(config, None, "unreadable")
    seconds = int(limit)
    if config.budget_seconds + config.startup_allowance_seconds <= seconds:
        return BudgetFit(config, seconds, None)
    budget = max(0, seconds - config.startup_allowance_seconds)
    return BudgetFit(config.model_copy(update={"budget_seconds": budget}), seconds, "reduced")
