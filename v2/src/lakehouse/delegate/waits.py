"""The poll of a fan-out, and what it does at the end of a job (delegation spec D11, D14, D15).

A poll is one state read for each job that has not ended, then one listing of the results of the present code id.
The listing comes after the state reads, so it is newer than each end that the poll saw: a unit of an ended job that
the listing does not hold is lost.

Every wait ends. A job that does not start ends by its `scheduling_timeout`, and a job that runs ends by its
`timeout`. A job has at most one new launch. A port that gives no answer for `api_outage_seconds` ends the fan-out.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from lakehouse.delegate import kinds
from lakehouse.delegate.account import NO_PLACE, free_jobs, storage_full
from lakehouse.delegate.cover import refused
from lakehouse.delegate.layout import results_prefix
from lakehouse.delegate.limits import POLL_SECONDS_MAX
from lakehouse.delegate.ports import RATE_LIMIT, STORAGE_LIMIT, NotPrivate, PortUnavailable
from lakehouse.delegate.state import with_cards

if TYPE_CHECKING:
    from lakehouse.delegate.jobs import Job
    from lakehouse.delegate.plan import Unit
    from lakehouse.delegate.state import FanoutState

__all__ = ["outage", "poll"]

#: The end classes with one new launch, and the workers of the new job: None is the number that the worker chooses
#: from its cgroup, and 1 is for a job that the kernel killed for memory (spec D11).
_NEW_LAUNCH: Final[dict[str, int | None]] = {"mount_failed": None, "out_of_memory": 1}
_COMPLETED: Final = "completed"


def outage(state: FanoutState, exc: PortUnavailable) -> None:
    """A port could not be used in a wait (spec D14, D15). A rate-limit answer doubles the wait between two polls,
    up to `POLL_SECONDS_MAX`. An outage that is `api_outage_seconds` old ends the fan-out with the kind
    `delegate_unavailable`. It counts from its first failed call, and it ends when a poll and the work after it had
    each of their answers (`FanoutState.answered`)."""
    now = state.clock()
    if exc.cause == RATE_LIMIT:
        state.poll_seconds = min(2 * state.poll_seconds, POLL_SECONDS_MAX)
    if state.outage_since is None:
        state.outage_since = now
    state.unreachable = True
    limit = state.config.hf.api_outage_seconds
    if now - state.outage_since >= limit:
        state.end_unavailable(f"{exc} for {limit} s", dead=True)


def poll(state: FanoutState, *, closing: bool = False) -> None:
    """One poll of a fan-out that has its ports. Then the fan-out acts on each job whose end the poll saw.

    The reads of that action are part of the poll. When one of them, a state read or the listing gets no answer, the
    poll has failed, and the next poll does what this one did not: a job is settled only after the last call of a
    port that its action needs.

    With `closing`, the poll is that of the close: nothing waits for the results any more. So the end of a job gets
    no new launch and no error kind. The `ended` row of the job tells its end class, and a match that the loop told
    has its reason in its source rows."""
    executor, store = state.executor, state.store
    if executor is None or store is None or state.code_id is None:
        return
    state.polled, state.poll_failed = state.clock(), True
    try:
        for job in state.jobs:
            if not job.seen_end:
                job.note(executor.state(job.job_id))
        listing = store.list(results_prefix(state.code_id))
        state.set_listing(listing)
        if refused(state, listing):
            return
        for job in list(state.jobs):
            if state.dead:
                return
            if job.seen_end and not job.settled:
                _settle(state, job, closing=closing)
    except PortUnavailable as exc:
        outage(state, exc)
        return
    state.poll_failed = False


def _count(units: int) -> str:
    return "1 unit has" if units == 1 else f"{units} units have"


def _settle(state: FanoutState, job: Job, *, closing: bool) -> None:
    """Act on the end of a job, by its class (spec D11). The units of the job that have no valid result in the
    newest listing get one new launch, or they go to the local loop. A port that gives no answer raises
    `PortUnavailable` before the job is settled, and nothing of the action is done then."""
    unfinished = [with_cards(unit, cards) for unit in job.units if (cards := state.missing(unit))]
    end = job.end_class
    again = end in _NEW_LAUNCH and not closing and not job.second and bool(unfinished)
    launched = again and _new_launch(state, unfinished, end)
    job.settled = True
    if end == _COMPLETED:
        if unfinished and not closing:
            state.tell(
                kinds.UNIT_LOST,
                f"job {job.job_id}: {_count(len(unfinished))} no valid result after the end of the job. "
                "Their matches go to the local loop",
            )
        _leave(state, unfinished, "unit_lost")
        return
    if launched or state.dead:
        return
    if not closing:
        state.tell(
            kinds.JOB_FAILED,
            f"job {job.job_id} ended as `{end}` and has no further launch: {_count(len(unfinished))} no result. "
            "Their matches go to the local loop",
        )
    _leave(state, unfinished, "job_failed")


def _leave(state: FanoutState, units: list[Unit], reason: str) -> None:
    for unit in units:
        state.failed_units[unit.match_key, unit.period] = reason


def _new_launch(state: FanoutState, units: list[Unit], end: str | None) -> bool:
    """The one new launch of the units of a job that ended with `end` (spec D11, D14). True when the job is
    launched. A new launch is made only while the budget has not ended. It follows one read of the storage use,
    with no planned upload, and one count of the active jobs of the account.

    A port that gives no answer before the launch, and a rate limit of the launch itself, raise `PortUnavailable`:
    no job was made, and a later poll makes the launch. A launch with no answer can have made its job, so it is not
    made again."""
    executor, hf = state.executor, state.config.hf
    if executor is None or "unavailable" in state.states or state.left() <= 0 or end not in _NEW_LAUNCH:
        return False
    try:
        if storage_full(executor, hf):
            # A full account gets no further launch: the stop ends the fan-out, as an outage of the store does.
            state.end_unavailable(f"launch: {STORAGE_LIMIT}", dead=True)
            return False
        if free_jobs(executor, hf) < 1:
            state.end_unavailable(NO_PLACE)
            return False
        state.launch(units, max_workers=_NEW_LAUNCH[end]).second = True
    except PortUnavailable as exc:
        if exc.passing:
            raise
        state.end_unavailable(str(exc))
        return False
    except NotPrivate as exc:
        state.end_not_private(exc)
        return False
    state.record_launches()
    return True
