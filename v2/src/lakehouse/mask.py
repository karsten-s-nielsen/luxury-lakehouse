"""Secret masking for process output (spec §20), and the process wrapper of a local install (local-install spec §5).

`Masker` replaces every known secret value with `***`. `python -m lakehouse.mask -- <command> [args...]` runs a command
as a child process and masks everything it writes to stdout and stderr. That covers output that no in-process filter
reaches: pytest's own report, captured output, child processes and C-level prints. Every HF Job command runs under it.

On a local install every scheduled task, the web service and each Run-button run start under it too, with options:
`--log FILE` appends the masked output to a task log with a size bound (`wrapper/logsink.py`); `--keep-alive` (with
`--log`) restarts the child after an abnormal end, and `--hold-file FILE` (with `--keep-alive`) lets a deploy or
`service restart` hold it (`wrapper/supervise.py`, `wrapper/hold.py`; spec §8). The wrapper reads the credentials file
so that it can mask the values, and starts the child from the resolved release (`wrapper/release.py`) without the
names it read, so the child's own start function loads them. Every import is at module level: the wrapper never
imports a release module after its start (spec §5).
"""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, NoReturn, Protocol

from lakehouse.credentials import SECRET_REGISTRY, LoadedCredentials, load_credentials
from lakehouse.limits import raise_open_file_limit
from lakehouse.wrapper.child import Child
from lakehouse.wrapper.logsink import NATIVE_LOG_ENV, WRAPPER_LOG_PREFIX, RotatingLog, rotate_native_log
from lakehouse.wrapper.release import SAFE_PATH, child_command, child_environment
from lakehouse.wrapper.supervise import supervise
from lakehouse.wrapper.winjob import KillOnCloseJob

# The secret names whose values are masked: the one registry (local-install spec §4.3).
SECRET_ENV_VARS: Final[tuple[str, ...]] = tuple(SECRET_REGISTRY)
MASK: Final = "***"
# A value shorter than this is not treated as a secret: it would mask unrelated text everywhere.
MIN_SECRET_LENGTH: Final = 8
# A partial line longer than this is emitted (masked) without waiting for its newline.
MAX_PENDING_BYTES: Final = 64 * 1024
_USAGE: Final = (
    "usage: python -m lakehouse.mask [--log FILE [--keep-alive [--hold-file FILE]]] -- <command> [args...]\n"
)


class _ByteSink(Protocol):
    def write(self, data: bytes, /) -> object: ...

    def flush(self) -> object: ...


def secret_values(env: Mapping[str, str]) -> list[str]:
    """The values of the known secret variables that `env` sets."""
    return [env[name] for name in SECRET_ENV_VARS if env.get(name)]


class Masker:
    """Replaces every secret value with `***`, in text or in bytes."""

    def __init__(self, secrets: Iterable[str]) -> None:
        values = sorted({value for value in secrets if len(value) >= MIN_SECRET_LENGTH}, key=len, reverse=True)
        self._text: tuple[str, ...] = tuple(values)
        self._bytes: tuple[bytes, ...] = tuple(value.encode("utf-8") for value in values)
        longest = max((len(value) for value in self._bytes), default=0)
        self.overlap: int = max(longest - 1, 0)

    def mask_text(self, text: str) -> str:
        for value in self._text:
            text = text.replace(value, MASK)
        return text

    def mask_bytes(self, data: bytes) -> bytes:
        mask = MASK.encode("ascii")
        for value in self._bytes:
            data = data.replace(value, mask)
        return data

    def stream(self, sink: _ByteSink) -> MaskingStream:
        return MaskingStream(self, sink)


class MaskingStream:
    """A byte stream that masks complete lines, and long partial lines with an overlap kept back.

    A secret never holds a newline, so it can only be split across two writes inside one line. A pending partial line
    longer than MAX_PENDING_BYTES is masked and emitted, except its last `overlap` bytes, which may start a secret that
    the next write completes.
    """

    def __init__(self, masker: Masker, sink: _ByteSink) -> None:
        self._masker = masker
        self._sink = sink
        self._pending = b""

    def feed(self, data: bytes) -> None:
        self._pending += data
        emitted = False
        while (newline := self._pending.find(b"\n")) >= 0:
            line, self._pending = self._pending[: newline + 1], self._pending[newline + 1 :]
            self._sink.write(self._masker.mask_bytes(line))
            emitted = True
        if len(self._pending) > MAX_PENDING_BYTES:
            masked = self._masker.mask_bytes(self._pending)
            keep = self._masker.overlap
            head, self._pending = (masked[:-keep], masked[-keep:]) if keep else (masked, b"")
            self._sink.write(head)
            emitted = True
        if emitted:
            self._sink.flush()

    def close(self) -> None:
        if self._pending:
            self._sink.write(self._masker.mask_bytes(self._pending))
            self._pending = b""
        self._sink.flush()


@dataclass(frozen=True)
class _Options:
    """The wrapper's options: `[--log FILE [--keep-alive [--hold-file FILE]]] -- <command...>`."""

    log: Path | None
    keep_alive: bool
    hold_file: Path | None
    command: tuple[str, ...]


def _parse(args: Sequence[str]) -> _Options | None:
    """The options, or None on a usage error: no `--`, no command, an unknown option, an option without its file,
    `--keep-alive` without `--log` (a service keeps its log), or `--hold-file` without `--keep-alive`."""
    if "--" not in args:
        return None
    split = list(args).index("--")
    head, command = list(args[:split]), tuple(args[split + 1 :])
    if not command:
        return None
    log: Path | None = None
    hold: Path | None = None
    keep_alive = False
    while head:
        option = head.pop(0)
        if option == "--keep-alive":
            keep_alive = True
        elif option in ("--log", "--hold-file") and head:
            value = Path(head.pop(0))
            log, hold = (value, hold) if option == "--log" else (log, value)
        else:
            return None
    if (keep_alive and log is None) or (hold is not None and not keep_alive):
        return None
    return _Options(log, keep_alive, hold, command)


def _rotate_native_log() -> None:
    """Rotate the definition's native capture that `LAKEHOUSE_NATIVE_LOG` names, when it passed its cap."""
    native = os.environ.get(NATIVE_LOG_ENV)
    if not native:
        return
    try:
        rotate_native_log(Path(native))
    except OSError as exc:  # housekeeping only: the task still runs, and the reason goes to the native capture
        sys.stderr.write(f"{WRAPPER_LOG_PREFIX} cannot rotate {native}: {exc}\n")


def _load() -> LoadedCredentials:
    """The credentials file with every check of spec §4.2, the equal-value rule against the wrapper's own environment
    included. The wrapper's own environment stays as it is."""
    return load_credentials(dict(os.environ))


def _starter(
    out: _ByteSink, err: _ByteSink, job: KillOnCloseJob | None
) -> Callable[[Sequence[str], LoadedCredentials], Child]:
    """One start of the child: a masker for the inherited and the loaded values, the child from the resolved release,
    and its environment without the names loaded from the file, so its own start function loads them (spec §4.4)."""
    own = Path(sys.executable) if sys.executable else None

    def start(command: Sequence[str], loaded: LoadedCredentials) -> Child:
        masker = Masker([*secret_values(os.environ), *loaded.values.values()])
        return Child.start(
            child_command(command, own=own),
            env=child_environment(os.environ, loaded.names),
            stdout=masker.stream(out),
            stderr=masker.stream(err),
            job=job,
        )

    return start


def _reexecutor(args: Sequence[str], log: RotatingLog | None) -> Callable[[], NoReturn] | None:
    """POSIX, after a hold: replace this process with a new wrapper through the same interpreter path (`current`
    included), so the new wrapper imports the release that `current` names now and keeps the process id. The new
    wrapper keeps `-P`, so its `sys.path` has no working folder either (owner decision O16). Windows:
    None, so the wrapper starts the child again in place. There `os.execv` starts a new process that Task Scheduler
    does not track, and Task Scheduler does not start a task again that ended itself (spec §8, owner decision O6)."""
    if sys.platform == "win32":
        return None

    def reexec() -> NoReturn:
        if log is not None:
            log.close()
        sys.stdout.flush()
        sys.stderr.flush()
        os.execv(sys.executable, [sys.executable, SAFE_PATH, "-m", "lakehouse.mask", *args])  # noqa: S606 - its own command

    return reexec


def _job(err: _ByteSink) -> KillOnCloseJob | None:
    """Windows: the job object that ends the child with the wrapper (spec §8). Without one the task still runs."""
    if sys.platform != "win32":
        return None
    try:
        return KillOnCloseJob()
    except OSError as exc:  # the reason is on record; the child then can outlive a wrapper that dies
        err.write(f"{WRAPPER_LOG_PREFIX} no job object ({exc}): the child can outlive a wrapper that dies\n".encode())
        err.flush()
        return None


def main(argv: Sequence[str] | None = None) -> int:
    """The wrapper (spec §4.4, §5, §8): the open-file limit, then the log, then `supervise`, which reads the
    credentials file before each start and starts the child once, or keeps it alive with the hold. With no option it
    behaves as before: the child's masked output goes to stdout and stderr."""
    raise_open_file_limit()  # first, at every entry point; the wrapped command inherits it (T12 spec D1)
    args = list(sys.argv[1:] if argv is None else argv)
    options = _parse(args)
    if options is None:
        sys.stderr.write(_USAGE)
        return 2
    _rotate_native_log()
    log = RotatingLog(options.log) if options.log is not None else None
    out: _ByteSink = log if log is not None else sys.stdout.buffer
    err: _ByteSink = log if log is not None else sys.stderr.buffer
    job = _job(err)
    try:
        return supervise(
            options.command,
            log=err,
            keep_alive=options.keep_alive,
            hold_file=options.hold_file,
            load=_load,
            start=_starter(out, err, job),
            reexec=_reexecutor(args, log),
        )
    finally:
        if job is not None:
            job.close()
        if log is not None:
            log.close()


if __name__ == "__main__":
    sys.exit(main())
