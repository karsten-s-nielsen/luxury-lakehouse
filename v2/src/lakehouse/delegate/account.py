"""The limits of the account that a run and a proof both keep (delegation spec D14): the storage use, and the number of
active jobs. Each function reads the executor at its call: an upload can take half an hour, so no launch uses a count
from before it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import TYPE_CHECKING, Final

from lakehouse.delegate.limits import STORAGE_HEADROOM_BYTES
from lakehouse.delegate.ports import ACCOUNT_CAP, STORAGE_LIMIT
from lakehouse.delegate.predict import pack

if TYPE_CHECKING:
    from lakehouse.config.model import DelegateHfConfig
    from lakehouse.delegate.plan import Unit
    from lakehouse.delegate.ports import Executor

__all__ = ["NO_PLACE", "NO_STORAGE", "free_jobs", "free_places", "storage_full", "with_room"]

#: The phase and the cause of a `delegate_unavailable`: no upload is made, and no job is launched.
NO_STORAGE: Final = f"stage: {STORAGE_LIMIT}"
NO_PLACE: Final = f"launch: {ACCOUNT_CAP}"


def storage_full(executor: Executor, config: DelegateHfConfig, *, planned: int = 0) -> bool:
    """Whether the account has no storage for `planned` more bytes and the headroom."""
    return executor.storage_used_bytes() + planned + STORAGE_HEADROOM_BYTES > config.storage_limit_bytes


def free_places(config: DelegateHfConfig, active: int) -> int:
    """The free places for jobs under the cap of an account with `active` jobs. It can be negative: the jobs of other
    programs count too."""
    return config.account_jobs_cap - active


def free_jobs(executor: Executor, config: DelegateHfConfig) -> int:
    """The free places by a new count of the active jobs of the account."""
    return free_places(config, len(executor.active()))


def with_room(units: Sequence[Unit], *, max_jobs: int, room: Callable[[], int]) -> Iterator[list[Unit]]:
    """The units of each job to launch, packed into at most `max_jobs` jobs and at most `room()` jobs. `room` is asked
    again before each further job, and the first answer below 1 is the end."""
    free = room()
    if free < 1:
        return
    for number, of_job in enumerate(pack(units, max_jobs=min(max_jobs, free))):
        if number and room() < 1:
            return
        yield of_job
