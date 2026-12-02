"""The failure record of a run that ended with an exception before its history row (local-install spec §6.2).

A run that fails before its run-end commit published its `ops_runs` row writes `runs/failed/<run_id>.json` in the lake
root: the run id, the trigger, the start and end times, the stage that it reached (the last step span that ended ok),
the exception type and the masked message. Like the skip record (`storage/lease.py`) it needs no lease and no catalog.
The next run that opens the catalog folds each record into `ops_runs` (status `failed`) and `ops_errors` (kind
`run_failed`), and only then removes it. A listing reads the newest records only, so a long failure streak stays cheap
to show; a record is about 1 KB, so the records need no storage bound.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Final

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError

from lakehouse.errors import IntegrityError
from lakehouse.logging import get_logger
from lakehouse.storage.base import Storage

__all__ = [
    "FAILED_PREFIX",
    "MAX_ERROR_CHARS",
    "RUN_FAILED_KIND",
    "FailureRecord",
    "count_failure_records",
    "fold_failure_records",
    "list_failure_records",
    "newest_failure_records",
    "write_failure_record",
]

FAILED_PREFIX: Final = "runs/failed/"
# The `ops_errors` kind of a folded failure record.
RUN_FAILED_KIND: Final = "run_failed"
# A message longer than this is cut, so one record stays about 1 KB to a few KB (spec §6.2).
MAX_ERROR_CHARS: Final = 4000
# The run-id rule of the lease's skip record (`storage/lease.py`): the id is part of an object key.
_RUN_ID: Final = r"^[A-Za-z0-9_.-]+$"
_RUN_ID_RE: Final = re.compile(_RUN_ID)

_log = get_logger(__name__)


class FailureRecord(BaseModel):
    """A run that ended with an exception before its history row."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str = Field(pattern=_RUN_ID)
    trigger: str
    started_at: AwareDatetime
    ended_at: AwareDatetime
    #: The last step span of the run that ended ok; None when the run failed before its first one.
    stage: str | None
    error_type: str
    #: The exception's message, masked, at most MAX_ERROR_CHARS characters.
    error: str = Field(max_length=MAX_ERROR_CHARS)

    @property
    def reason(self) -> str:
        """One line for the history and the pages: the error type, the stage that it came after, the message."""
        after = f" after {self.stage}" if self.stage else ""
        return f"{self.error_type}{after}: {self.error}"


def _key(run_id: str) -> str:
    if not _RUN_ID_RE.match(run_id):
        raise ValueError(f"invalid run id {run_id!r}")
    return f"{FAILED_PREFIX}{run_id}.json"


def write_failure_record(storage: Storage, record: FailureRecord) -> None:
    """Write `runs/failed/<run_id>.json` in the lake root. It is outside the catalog, so no lease is needed."""
    storage.put("lake", _key(record.run_id), record.model_dump_json().encode("utf-8"))
    _log.info(
        "failure record written",
        extra={"run_id": record.run_id, "stage": record.stage, "error_type": record.error_type},
    )


def _read(storage: Storage, key: str) -> FailureRecord:
    try:
        return FailureRecord.model_validate_json(storage.get("lake", key))
    except ValidationError as exc:
        raise IntegrityError(f"failure record {key} is not readable: {exc}") from exc


def _keys(storage: Storage) -> list[str]:
    """The record keys, oldest first: a run id starts with the run's UTC start time (`runs.run.new_run_id`)."""
    return sorted(info.key for info in storage.list("lake", FAILED_PREFIX))


def list_failure_records(storage: Storage) -> list[FailureRecord]:
    """Every failure record, oldest first."""
    return [_read(storage, key) for key in _keys(storage)]


def count_failure_records(storage: Storage) -> int:
    """How many failure records no run has folded yet; it reads none of them."""
    return len(_keys(storage))


def newest_failure_records(storage: Storage, *, limit: int) -> tuple[list[FailureRecord], int]:
    """The newest `limit` records, newest first, and the count of all records. It reads only the records it gives."""
    if limit < 1:
        raise ValueError("limit must be at least 1")
    keys = _keys(storage)
    return [_read(storage, key) for key in reversed(keys[-limit:])], len(keys)


def fold_failure_records(storage: Storage, *, record: Callable[[FailureRecord], None]) -> list[FailureRecord]:
    """Hand each record, oldest first, to `record` (which writes it into the run history), then remove it.

    A record is removed only after `record` returned, so an error in `record` keeps it for the next run.
    """
    folded: list[FailureRecord] = []
    for key in _keys(storage):
        failure = _read(storage, key)
        record(failure)
        storage.delete("lake", key, missing_ok=True)
        folded.append(failure)
    return folded
