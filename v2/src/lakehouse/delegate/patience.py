"""The patience of a command of the delegation with its two ports (delegation spec D14, D15, D19).

A fan-out does its work in polls: a port that gives no answer is a poll that failed, and the next poll does the work.
A command has no polls outside its wait for the jobs. So its ports make a call again after a wait, by the rule of the
polls: 30 s, twice as long after each rate limit, and an end after `api_outage_seconds`. A proof of hours then does
not stop, and does not delete the results of its jobs, for one answer 429.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence

from lakehouse.delegate.limits import POLL_SECONDS, POLL_SECONDS_MAX
from lakehouse.delegate.ports import (
    RATE_LIMIT,
    Executor,
    JobRequest,
    JobState,
    PortUnavailable,
    StagingStore,
    StoredObject,
)

__all__ = ["Patience", "patient_ports"]


class Patience:
    """The waits of one command. `spent` is true after an outage of `limit` seconds: each later call is then made
    once, so the end of a command does not wait again for a port that is down."""

    def __init__(
        self,
        limit: int,
        *,
        clock: Callable[[], float],
        sleep: Callable[[float], None],
        told: Callable[[PortUnavailable, float], None],
    ) -> None:
        self.limit = limit
        self.spent = False
        self._clock, self._sleep, self._told = clock, sleep, told
        self._wait = float(POLL_SECONDS)

    def ask[T](self, call: Callable[[], T]) -> T:
        """The answer of a port call. A failure that can pass (`PortUnavailable.passing`) is told, and the call is
        made again after the wait. Each other failure, and the end of the patience, raise."""
        since: float | None = None
        while True:
            try:
                return call()
            except PortUnavailable as exc:
                if self.spent or not exc.passing:
                    raise
                now = self._clock()
                since = now if since is None else since
                if now - since >= self.limit:
                    self.spent = True
                    raise
                if exc.cause == RATE_LIMIT:
                    self._wait = min(2 * self._wait, float(POLL_SECONDS_MAX))
                self._told(exc, self._wait)
            self._sleep(self._wait)


class _PatientStore:
    """A staging store whose every call is asked with patience."""

    def __init__(self, inner: StagingStore, patience: Patience) -> None:
        self._inner, self._ask = inner, patience.ask

    def private(self) -> bool:
        return self._ask(self._inner.private)

    def put(self, path: str, data: bytes) -> None:
        self._ask(lambda: self._inner.put(path, data))

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        self._ask(lambda: self._inner.put_all(files))

    def list(self, prefix: str) -> Sequence[StoredObject]:
        return self._ask(lambda: self._inner.list(prefix))

    def read(self, path: str) -> bytes:
        return self._ask(lambda: self._inner.read(path))

    def delete(self, paths: Sequence[str]) -> None:
        self._ask(lambda: self._inner.delete(paths))


class _PatientExecutor:
    """An executor whose every call is asked with patience."""

    def __init__(self, inner: Executor, patience: Patience) -> None:
        self._inner, self._ask = inner, patience.ask

    def launch(self, request: JobRequest) -> str:
        return self._ask(lambda: self._inner.launch(request))

    def state(self, job_id: str) -> JobState | None:
        return self._ask(lambda: self._inner.state(job_id))

    def cancel(self, job_id: str) -> None:
        self._ask(lambda: self._inner.cancel(job_id))

    def active(self) -> Sequence[JobState]:
        return self._ask(self._inner.active)

    def storage_used_bytes(self) -> int:
        return self._ask(self._inner.storage_used_bytes)


def patient_ports(executor: Executor, store: StagingStore, patience: Patience) -> tuple[Executor, StagingStore]:
    """The two ports with patience. Give the private forms of the ports (`ports.private_ports`): then each repeat of
    a `put` and of a `launch` reads the privacy of the store again."""
    return _PatientExecutor(executor, patience), _PatientStore(store, patience)
