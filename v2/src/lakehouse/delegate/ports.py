"""The two ports of the compute delegation and their value types (delegation spec D11, D13, D14).

The coordinator knows a staging store and an executor only through these protocols. The HF forms are in `hf.py`; the
tests use folder forms that run real processes. A port raises `PortUnavailable` when it cannot be used, and the
fan-out records that as `delegate_unavailable` with the phase and the cause (spec D10).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Final, Literal, Protocol

__all__ = [
    "ACCOUNT_CAP",
    "NO_ANSWER",
    "RATE_LIMIT",
    "STORAGE_LIMIT",
    "TOKEN",
    "EndClass",
    "Executor",
    "JobRequest",
    "JobState",
    "NotPrivate",
    "ObjectReader",
    "PortUnavailable",
    "StagingStore",
    "StoredObject",
    "private_ports",
    "require_private",
]

#: The causes of `delegate_unavailable` (spec D10). A port names one of the last three, and `storage limit` when the
#: Hub refuses a call for that reason; the fan-out names the first two from its own checks of spec D14.
STORAGE_LIMIT: Final = "storage limit"
ACCOUNT_CAP: Final = "account cap"
TOKEN: Final = "token"  # noqa: S105 - the name of a cause, not a secret: the token is absent or refused
NO_ANSWER: Final = "no answer"
RATE_LIMIT: Final = "rate limit"

#: How a job ended (spec D11). `unknown` is the class of an end that the executor cannot read.
EndClass = Literal[
    "completed", "mount_failed", "out_of_memory", "not_scheduled", "timed_out", "cancelled", "other", "unknown"
]


@dataclass(frozen=True)
class StoredObject:
    """One object of the staging store: its path from the root of the store, and its size in bytes."""

    path: str
    size: int


class ObjectReader(Protocol):
    """What reads one object by its path: the staging store, or a view of it (`prove.ProofStore`)."""

    def read(self, path: str) -> bytes:
        """The bytes of the object. A path that the store does not hold raises `FileNotFoundError`."""
        ...


class StagingStore(ObjectReader, Protocol):
    """The staging store of one lake (spec D13). A path has `/` between its parts and no leading `/`."""

    def private(self) -> bool:
        """Whether the store is private now. Each call reads the store: the answer is never a kept value."""
        ...

    def put(self, path: str, data: bytes) -> None:
        """Write the object. An object that is there is replaced."""
        ...

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        """Write each object, a path with its bytes, in one call of the store. When the call raises, some of the
        objects can be there: the caller writes what says that all are there after the call."""
        ...

    def list(self, prefix: str) -> Sequence[StoredObject]:
        """Every object whose path starts with `prefix`, sorted by path."""
        ...

    def delete(self, paths: Sequence[str]) -> None:
        """Delete the objects. A path that the store does not hold is not an error."""
        ...


@dataclass(frozen=True)
class JobRequest:
    """One launch of a job."""

    job_file: str  # a path under `in/`
    code_id: str
    flavor: str
    timeout_seconds: int
    scheduling_timeout_seconds: int
    labels: Mapping[str, str]  # lake, run, step


@dataclass(frozen=True)
class JobState:
    """What the executor knows of one job. The state of a job is never proof of a result (spec D15)."""

    job_id: str
    stage: Literal["waiting", "running", "ended"]
    end_class: EndClass | None  # set when `stage` is `ended`
    labels: Mapping[str, str]
    created_at: datetime | None
    started_at: datetime | None
    ended_at: datetime | None

    @property
    def queue_seconds(self) -> float | None:
        """The wait of the job before its start, or None when a time is not known."""
        return _seconds(self.created_at, self.started_at)

    @property
    def run_seconds(self) -> float | None:
        """The time from the start of the job to its end, or None when a time is not known."""
        return _seconds(self.started_at, self.ended_at)


def _seconds(start: datetime | None, end: datetime | None) -> float | None:
    return None if start is None or end is None else round((end - start).total_seconds(), 3)


class Executor(Protocol):
    """The jobs of one namespace (spec D11, D14)."""

    def launch(self, request: JobRequest) -> str:
        """Start a job and give its id. A launch that can have made a job, and that has no id for it, raises
        `PortUnavailable` with the cause `no answer`. Each other cause says that no job was made."""
        ...

    def state(self, job_id: str) -> JobState | None:
        """The state of the job, or None when the job is not known any more."""
        ...

    def cancel(self, job_id: str) -> None:
        """Cancel the job. A job that has ended, or that is not known, is not an error."""
        ...

    def active(self) -> Sequence[JobState]:
        """Every active job of the namespace, of any program."""
        ...

    def storage_used_bytes(self) -> int:
        """The storage use of the namespace (spec D14)."""
        ...


class PortUnavailable(Exception):  # noqa: N818 - a state of a port that the fan-out records (spec D10)
    """A port cannot be used. `cause` is one of the causes of spec D10; `phase` names the act."""

    def __init__(self, cause: str, phase: str) -> None:
        super().__init__(f"{phase}: {cause}")
        self.cause = cause
        self.phase = phase

    @property
    def lost_launch(self) -> bool:
        """Whether a launch had no answer: it can have made its job, which then comes later."""
        return self.cause == NO_ANSWER and self.phase == "launch"

    @property
    def passing(self) -> bool:
        """Whether the same call can be made again later: it can get another answer then, and it makes nothing twice.
        A rate limit is a clear refusal, so also a launch made nothing (`Executor.launch`)."""
        return self.cause in (RATE_LIMIT, NO_ANSWER) and not self.lost_launch


class NotPrivate(Exception):  # noqa: N818 - a state of the bucket that ends a fan-out (`delegate_not_private`)
    """The bucket is not private: no upload and no launch is made (spec D13)."""


def require_private(store: StagingStore) -> None:
    """Raise `NotPrivate` for a store that is not private now."""
    if not store.private():
        raise NotPrivate("the staging bucket is not private: no upload and no launch is made")


class _PrivateStore:
    """A staging store whose every upload call first reads the privacy of the store."""

    def __init__(self, inner: StagingStore) -> None:
        self._inner = inner

    def private(self) -> bool:
        return self._inner.private()

    def put(self, path: str, data: bytes) -> None:
        require_private(self._inner)
        self._inner.put(path, data)

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        require_private(self._inner)
        self._inner.put_all(files)

    def list(self, prefix: str) -> Sequence[StoredObject]:
        return self._inner.list(prefix)

    def read(self, path: str) -> bytes:
        return self._inner.read(path)

    def delete(self, paths: Sequence[str]) -> None:
        self._inner.delete(paths)


class _PrivateExecutor:
    """An executor whose every `launch` first reads the privacy of the staging store."""

    def __init__(self, inner: Executor, store: StagingStore) -> None:
        self._inner = inner
        self._store = store

    def launch(self, request: JobRequest) -> str:
        require_private(self._store)
        return self._inner.launch(request)

    def state(self, job_id: str) -> JobState | None:
        return self._inner.state(job_id)

    def cancel(self, job_id: str) -> None:
        self._inner.cancel(job_id)

    def active(self) -> Sequence[JobState]:
        return self._inner.active()

    def storage_used_bytes(self) -> int:
        return self._inner.storage_used_bytes()


def private_ports(executor: Executor, store: StagingStore) -> tuple[Executor, StagingStore]:
    """A wrapper of each port for "private or nothing" (spec D13): each `put` and each `launch` first reads the
    privacy of the store and raises `NotPrivate` when it is not private. Every other call goes to the wrapped
    object. The read is made at each call, so a bucket that is made public during a fan-out gets no further upload
    and no further launch."""
    return _PrivateExecutor(executor, store), _PrivateStore(store)
