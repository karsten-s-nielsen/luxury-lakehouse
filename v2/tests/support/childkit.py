"""The targets of the child processes that a test of the delegation worker starts (`delegate.worker._start`).

A child process imports this module to find its target. So the module imports nothing of the lakehouse at run time, and
a child starts in a short time.
"""

from __future__ import annotations

import json
import os
import sys
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from lakehouse.delegate.unit import MountGate
    from lakehouse.delegate.worker import Sender

__all__ = ["hang", "hold", "say", "threads"]


def say(code: int, message: object | None, sender: Sender) -> None:
    """Send `message` when there is one, and end with the exit code `code`."""
    if message is not None:
        sender.send_bytes(json.dumps(message).encode())
    sender.close()
    sys.exit(code)


def threads(sender: Sender) -> None:
    """Send the two thread variables of this process."""
    found = ",".join(os.environ.get(name, "") for name in ("OMP_NUM_THREADS", "NUMBA_NUM_THREADS"))
    sender.send_bytes(json.dumps(("threads", found)).encode())
    sender.close()


def hang(sender: Sender) -> None:
    """Never end, and send nothing."""
    time.sleep(3600)


def hold(gate: MountGate, reads: int, killed: bool, sender: Sender) -> None:
    """Take a place of the gate `reads` times and give each back but the last. Send one message, then never end, or
    end at once as a process does that the kernel kills."""
    for number in range(reads):
        if not gate.acquire(timeout=10):
            sys.exit(4)
        if number < reads - 1:
            gate.release()
    sender.send_bytes(json.dumps(("holds", "")).encode())
    if killed:
        os._exit(9)
    time.sleep(3600)
