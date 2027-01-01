"""What the two commands of the compute delegation share (delegation spec D19): `lakehouse delegate prove`
(`delegate.prove`) and `lakehouse delegate purge` (`delegate.purge`).

Each holds the run lease, so no run opens a fan-out at the same time. A port that gives no answer is asked again, by
the rule of the polls of a fan-out (`delegate.patience`). A cancelled job can write into the bucket until it has ended,
so a command waits for that end before it deletes.

Each line of the output of both commands is one JSON document with the key `event`. A line holds keys, counts, times
and names of the lake, and no value of a row.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from lakehouse.delegate.limits import POLL_SECONDS
from lakehouse.delegate.patience import Patience
from lakehouse.delegate.ports import PortUnavailable
from lakehouse.storage.lease import command_lease

if TYPE_CHECKING:
    from lakehouse.delegate.ports import Executor
    from lakehouse.storage.base import Storage
    from lakehouse.storage.lease import Lease

__all__ = ["held", "line", "not_ended", "outage_text", "telling_patience"]


def line(out: Callable[[str], None], event: str, **facts: Any) -> None:
    out(json.dumps({"event": event, **facts}, ensure_ascii=False, sort_keys=False))


@contextmanager
def held(storage: Storage, command: str) -> Generator[tuple[Lease, str]]:
    """The run lease for a command of the delegation, with its heartbeat: a proof can take hours. A run that holds the
    lease stops the command before any call of a port (spec D19, R38)."""
    with command_lease(storage, f"delegate {command}") as (lease, run_id):
        lease.start_heartbeat()
        yield lease, run_id


def telling_patience(
    out: Callable[[str], None], limit: int, *, clock: Callable[[], float], sleep: Callable[[float], None]
) -> Patience:
    """The patience of a command, which tells each wait: a command that waits is not silent."""

    def told(exc: PortUnavailable, wait: float) -> None:
        line(out, "waiting", phase=exc.phase, cause=exc.cause, seconds=wait)

    return Patience(limit, clock=clock, sleep=sleep, told=told)


def outage_text(exc: PortUnavailable, patience: Patience) -> str:
    """The phase and the cause of a port that ends a command, with the time that the command waited for it."""
    return str(exc) + (f" for {patience.limit} s" if patience.spent else "")


def not_ended(
    executor: Executor,
    job_ids: Sequence[str],
    *,
    patience: Patience,
    clock: Callable[[], float],
    sleep: Callable[[float], None],
) -> list[str]:
    """Wait for the end of each cancelled job, for at most the time limit of the patience: a job can write into the
    bucket until it has ended. The answer names each job whose end was not seen, and why. When the patience is spent
    at a job, no other job is asked for: the port is down."""
    limit = patience.limit
    deadline = clock() + limit
    running, found = list(job_ids), list[str]()
    while running:
        for job_id in list(running):
            try:
                state = executor.state(job_id)
            except PortUnavailable as exc:
                unknown = list(running) if patience.spent else [job_id]
                found += [f"the job {name}: its end is not known ({exc}), so it can still write" for name in unknown]
                running = [name for name in running if name not in unknown]
                if patience.spent:
                    break
                continue
            if state is None or state.stage == "ended":
                running.remove(job_id)
        if running and clock() >= deadline:
            found += [f"the job {job_id}: it has not ended {limit} s after its cancel" for job_id in running]
            break
        if running:
            sleep(POLL_SECONDS)
    return found
