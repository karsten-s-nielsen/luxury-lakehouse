"""The hold file: restart the web service without root (local-install spec §8, §12.3).

The writer (`lakehouse service restart`, or a deploy before its switch) calls `hold_service`: it creates the hold file
exclusively, with its holder, the time and a fresh token, and waits until the wrapper writes the token into the
acknowledgement file `<hold file>.ack`, which the wrapper does once its web process is down. The token makes an
acknowledgement of an older hold worthless. A hold file that exists already stops the writer with its holder and time
(two deploys at once, or a deploy during `service restart`). Without an acknowledgement in time the writer removes its
own hold file and stops with the reason. `release_hold` removes the hold file, and the wrapper starts again from
`current`. Standard library only: the wrapper imports this module at its start.
"""

from __future__ import annotations

import json
import os
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Final

from lakehouse.errors import LakehouseError

__all__ = [
    "POLL_S",
    "HoldBusyError",
    "HoldRecord",
    "HoldTimeoutError",
    "ack_path",
    "hold_service",
    "read_hold",
    "release_hold",
    "write_ack",
]

# How often the writer looks for the acknowledgement.
POLL_S: Final = 0.2
_ACK_SUFFIX: Final = ".ack"
# Windows refuses to replace or remove a file that the other side reads at this moment (a sharing violation): such a
# step tries again this often, with this pause, before its error stands (about one second in all).
_BUSY_TRIES: Final = 50
_BUSY_PAUSE_S: Final = 0.02


class HoldBusyError(LakehouseError):
    """The web service is held already: the message names the holder and the time."""


class HoldTimeoutError(LakehouseError):
    """No wrapper acknowledged the hold in time: the hold file is removed again."""


@dataclass(frozen=True)
class HoldRecord:
    """What a hold file holds. An empty token means a file that its writer has not finished yet."""

    holder: str
    since: str
    token: str


def ack_path(hold_file: Path) -> Path:
    return hold_file.with_name(hold_file.name + _ACK_SUFFIX)


def _when_free(step: Callable[[], object]) -> None:
    """Run a replace or a removal, and try it again while Windows reports the file as in use by the other side."""
    for attempt in range(_BUSY_TRIES):
        try:
            step()
            return
        except PermissionError:
            if attempt == _BUSY_TRIES - 1:
                raise
            time.sleep(_BUSY_PAUSE_S)


def read_hold(hold_file: Path) -> HoldRecord | None:
    """The hold file's record, or None when no hold file exists."""
    try:
        text = hold_file.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    except PermissionError:  # Windows: the file is being replaced or removed at this moment; the next poll reads it
        return HoldRecord("", "", "")
    try:
        data = json.loads(text)
        return HoldRecord(str(data["holder"]), str(data["since"]), str(data["token"]))
    except (ValueError, KeyError, TypeError):  # the writer has created the file but not written it yet
        return HoldRecord("", "", "")


def write_ack(hold_file: Path, token: str) -> None:
    """The wrapper's acknowledgement of the hold with `token`, written whole (a temporary file, then a rename)."""
    ack = ack_path(hold_file)
    temporary = ack.with_name(ack.name + ".tmp")
    temporary.write_text(token, encoding="utf-8")
    _when_free(partial(os.replace, temporary, ack))


def _acknowledged(hold_file: Path, token: str) -> bool:
    try:
        return ack_path(hold_file).read_text(encoding="utf-8") == token
    except OSError:  # not written yet, or (Windows) replaced at this moment: the next poll reads it
        return False


def _remove_own(hold_file: Path, token: str) -> None:
    record = read_hold(hold_file)
    if record is not None and record.token == token:
        _when_free(partial(hold_file.unlink, missing_ok=True))


def hold_service(hold_file: Path, *, holder: str, timeout_s: float = 60.0) -> None:
    """Hold the web service: return once its wrapper has stopped the web process. A hold that exists raises
    `HoldBusyError`; no acknowledgement within `timeout_s` raises `HoldTimeoutError`."""
    hold_file.parent.mkdir(parents=True, exist_ok=True)
    token = secrets.token_hex(16)
    since = datetime.now(UTC).isoformat(timespec="seconds")
    try:
        fd = os.open(hold_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError:
        current = read_hold(hold_file) or HoldRecord("", "", "")
        raise HoldBusyError(
            f"the web service is held already by {current.holder or 'an unknown holder'} since "
            f"{current.since or 'an unknown time'} ({hold_file}): wait until it ends; if that process is gone, "
            f"remove {hold_file}"
        ) from None
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(json.dumps({"holder": holder, "since": since, "token": token}))
    deadline = time.monotonic() + timeout_s
    while not _acknowledged(hold_file, token):
        if time.monotonic() >= deadline:
            _remove_own(hold_file, token)
            raise HoldTimeoutError(
                f"the web service did not acknowledge the hold within {timeout_s:g} s: run `lakehouse service status`;"
                f" the hold file {hold_file} is removed again"
            )
        time.sleep(POLL_S)


def release_hold(hold_file: Path) -> None:
    """End the hold: the wrapper starts again from `current`."""
    for path in (hold_file, ack_path(hold_file)):
        _when_free(partial(path.unlink, missing_ok=True))
