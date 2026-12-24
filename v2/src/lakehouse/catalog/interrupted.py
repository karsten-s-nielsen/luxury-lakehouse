"""A file open that the operating system interrupted: the test of the error, the waits and the repeat of one call
(local-install spec §6.5, owner decision O20).

An `open()` can fail with `EINTR` ("Interrupted system call") on a file that is whole and allowed. On macOS this
happens when the privacy check of an external volume gets no answer in time. Python repeats such a call by itself
(PEP 475). DuckDB does not: it raises `duckdb.IOException`, and the same connection then reads the same file.

Only this one error is tried again. A missing file, a wrong key and a full disk fail at once.

This module holds no policy of a caller: who repeats what, and what a repeat records, is in the caller
(`WorkingCatalog.attach`, `compute/base.py`, the dbt step of the run). It is in `lakehouse.catalog`, which the compute
input key counts as infra (`compute/input_key.py`, `INFRA_MODULES`), so a change here recomputes no match.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Final

import duckdb

__all__ = ["INTERRUPTED", "INTERRUPTED_OPEN_KIND", "INTERRUPTED_WAITS", "is_interrupted_open", "repeat_interrupted"]

#: The text of `EINTR` in an error of DuckDB (`strerror(EINTR)`; the same text on macOS and on Linux).
INTERRUPTED: Final = "Interrupted system call"

#: The kind of the `ops_errors` warning that a caller records when an operation met an interrupted open. Its home is
#: here, because the writers (the compute loop, the dbt step of the run) and the reader (the run service) share it.
INTERRUPTED_OPEN_KIND: Final = "interrupted_open"

#: The seconds to wait before the second try and before the third one. So an operation has at most three tries.
INTERRUPTED_WAITS: Final = (1.0, 5.0)


def is_interrupted_open(exc: BaseException) -> bool:
    """True exactly for an error of DuckDB that says the operating system interrupted a file call.

    An `InterruptedError` of Python is not one: Python repeats its own interrupted calls, so one that reaches this code
    is another failure."""
    return isinstance(exc, duckdb.IOException) and INTERRUPTED in str(exc)


def repeat_interrupted[T](
    call: Callable[[], T], *, told: Callable[[int, str], None], sleep: Callable[[float], None] = time.sleep
) -> T:
    """The result of `call()`. When `call` raises an interrupted open, call it again after each wait of
    `INTERRUPTED_WAITS`.

    `call` must be safe to repeat: it has changed nothing when it raises an interrupted open. The error of the last
    try goes to the caller, also when it is another error than the first one. `told(tries, text)` is called once,
    after the last try and only when there was a repeat, with the number of tries and the text of the first
    interrupted open."""
    first: str | None = None
    waits = iter(INTERRUPTED_WAITS)
    tries = 0
    while True:
        tries += 1
        wait = next(waits, None)
        try:
            result = call()
        except Exception as exc:
            if wait is None or not is_interrupted_open(exc):
                if first is not None:
                    told(tries, first)
                raise
            first = first if first is not None else str(exc)
        else:
            if first is not None:
                told(tries, first)
            return result
        sleep(wait)  # outside the `except` block: the exception and its traceback are gone before the wait
