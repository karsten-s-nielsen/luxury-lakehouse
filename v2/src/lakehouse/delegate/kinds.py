"""The error kinds of the compute delegation (delegation spec D10).

A fan-out records each of these itself, through the error sink of its run, and then leaves the matches that the
failure concerns to the local loop. The twelfth kind of the spec, `delegate_failed`, is recorded by the loop for an
exception that leaves a call into the delegation object (`compute.base.DELEGATE_FAILED_KIND`).

A message holds the step, counts, names and class names. It holds no value of the data.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import TYPE_CHECKING, Final, Literal

from lakehouse.compute.base import DELEGATE_FAILED_KIND
from lakehouse.logging import get_logger

if TYPE_CHECKING:
    from lakehouse.runs._common import ErrorSink

__all__ = [
    "BLOCKED",
    "JOB_FAILED",
    "MISMATCH",
    "NOT_PRIVATE",
    "REFUSED",
    "SEVERITIES",
    "STAGE_LIMIT",
    "UNAVAILABLE",
    "UNIT_LOST",
    "UNIT_RAISED",
    "WAIT_LIMIT",
    "WRONG_LAKE",
    "tell",
]

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run

#: The store or the job API cannot be used. The message names the phase and the cause.
UNAVAILABLE: Final = "delegate_unavailable"
#: The staging budget ended. The message names the number of matches that were left out.
STAGE_LIMIT: Final = "delegate_stage_limit"
#: The budget of the fan-out ended. The message names the number of matches that were left to the local loop.
WAIT_LIMIT: Final = "delegate_wait_limit"
#: A job ended with a fault and has no further launch. The message names the class of its end.
JOB_FAILED: Final = "delegate_job_failed"
#: A unit has no valid result when its job has ended.
UNIT_LOST: Final = "delegate_unit_lost"
#: The step raised in a unit. The message names the class of the exception.
UNIT_RAISED: Final = "delegate_unit_raised"
#: The step is blocked for the present code id after an earlier error.
BLOCKED: Final = "delegate_blocked"
#: A key of a worker differs from the key of the coordinator, or a result has another schema.
REFUSED: Final = "delegate_refused"
#: A comparison failed.
MISMATCH: Final = "delegate_mismatch"
#: The staging bucket is not private.
NOT_PRIVATE: Final = "delegate_not_private"
#: The owner mark of the bucket names another lake.
WRONG_LAKE: Final = "delegate_wrong_lake"

#: The severity of each kind of spec D10. An error fails the run; a warning does not.
SEVERITIES: Final[Mapping[str, Literal["warning", "error"]]] = MappingProxyType(
    {
        UNAVAILABLE: "warning",
        STAGE_LIMIT: "warning",
        WAIT_LIMIT: "warning",
        JOB_FAILED: "warning",
        UNIT_LOST: "warning",
        UNIT_RAISED: "warning",
        BLOCKED: "warning",
        DELEGATE_FAILED_KIND: "error",
        REFUSED: "error",
        MISMATCH: "error",
        NOT_PRIVATE: "error",
        WRONG_LAKE: "error",
    }
)


def tell(error: ErrorSink, step: str, kind: str, text: str) -> None:
    """Record one failure of the fan-out of `step`, with the severity of its kind, and write one log line."""
    error(kind=kind, message=f"{step}: {text}", severity=SEVERITIES[kind], native=None)
    _log.warning("the fan-out recorded a failure", extra={"step": step, "kind": kind})
