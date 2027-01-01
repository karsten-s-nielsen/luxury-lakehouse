"""The worker: the program of one job of the compute delegation (delegation spec D8, D14).

A job runs `python -m lakehouse.delegate.worker --in <dir> --out <dir> <job file>`. The worker reads the CPU quota
and the memory limit of the cgroup of its job, never `os.cpu_count()` (R15: a cpu-upgrade job has 8 CPUs by its
quota, and `os.cpu_count()` says 64). It starts one process for the key check of each match and one process for
each unit, by the admission rule of spec D14. Each process has one thread, and a unit has a time limit.

After the line of the open-file limit, its log names the CPU model, the limits, the names of the token variables of
its environment and whether its input folder refuses a write (plan decision 27). When each unit has ended, the worker
compares its output folder with the files that it wrote, and it writes a missing file again (the write check, spec
D8).

This module imports no module of the coordinator's side: no port, no fan-out, no HF client (test T12).
"""

from __future__ import annotations

import argparse
import contextlib
import json
import multiprocessing
import os
import re
import shutil
import tempfile
import time
import traceback
from collections.abc import Callable, Generator, Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Final, Literal, Protocol, cast

import pyarrow as pa

from lakehouse.delegate import predict
from lakehouse.delegate.layout import JOB_FILE
from lakehouse.delegate.limits import (
    MEMORY_RESERVE_BYTES,
    MOUNT_READS,
    UNIT_TIME_FACTOR,
    UNIT_TIME_MARGIN_SECONDS,
    WRITE_CHECK_ROUNDS,
    WRITE_CHECK_WAIT_SECONDS,
)
from lakehouse.delegate.plan import Unit
from lakehouse.delegate.results import MANIFEST_NAME, ROWS_NAME, Refusal
from lakehouse.delegate.unit import (
    JobFile,
    JobUnit,
    MatchRefused,
    MountGate,
    job_id,
    key_process,
    mount_read,
    result_file,
    result_paths,
    run_unit,
    write_refusal,
)
from lakehouse.limits import raise_open_file_limit
from lakehouse.logging import get_logger
from lakehouse.platform_info import read_processor

if TYPE_CHECKING:
    from multiprocessing.context import SpawnProcess

__all__ = ["CGROUP_ROOT", "NoLimit", "admit", "cgroup_free_bytes", "cgroup_limits", "host_limits", "main"]

_log = get_logger("lakehouse.delegate.worker")

#: The folder of the cgroup of a job.
CGROUP_ROOT: Final = Path("/sys/fs/cgroup")
#: A memory limit of the older layout at or above this value means "no limit" (the kernel writes a value near 2**63).
_NO_MEMORY_LIMIT: Final = 2**60
#: What a child does, and its one answer: `keys`, `done`, or `refusal` with the refusal as JSON text.
ChildKind = Literal["key", "unit"]
Answer = tuple[str, str]
#: The variables that give a child one thread for OpenMP (and OpenBLAS) and for numba.
_THREAD_VARIABLES: Final = ("OMP_NUM_THREADS", "NUMBA_NUM_THREADS")
#: A child is a new process on each system, so a unit shares no memory and no thread with the worker.
_CONTEXT: Final = multiprocessing.get_context("spawn")
#: The time between two looks at the children.
_POLL_SECONDS: Final = 0.25
#: The time that a stopped child has to end before it is killed.
_STOP_SECONDS: Final = 5.0
#: The most bytes of the answer of a child: a refusal holds one key for each card.
_ANSWER_BYTES: Final = 2**20
#: The path of a job file under the input folder: plain folder names, and a file with the ending `.json`.
_JOB_FILE: Final = re.compile(JOB_FILE)
_sleep = time.sleep
_clock = time.monotonic


class NoLimit(Exception):  # noqa: N818 - a state of the host: the worker has no limit to plan with, so it stops
    """The cgroup folder gives no CPU quota or no memory limit."""


# --- the limits of the job ------------------------------------------------------------------------------------------


def _text(path: Path) -> str | None:
    """The text of a cgroup file, or None when the file is not there."""
    try:
        return path.read_text(encoding="ascii").strip()
    except FileNotFoundError:
        return None


def _number(text: str | None) -> int | None:
    """A whole number of a cgroup file, or None for no file and for a text that is no number (`max`)."""
    return int(text) if text is not None and text.lstrip("-").isdigit() else None


def _cores(root: Path) -> float | None:
    """The CPU quota as a number of cores: `cpu.max`, or the two files of the older layout."""
    present = _text(root / "cpu.max")
    if present is not None:
        quota, period = (_number(part) for part in (*present.split(), "", "")[:2])
    else:
        quota = _number(_text(root / "cpu" / "cpu.cfs_quota_us"))
        period = _number(_text(root / "cpu" / "cpu.cfs_period_us"))
    if quota is None or period is None or quota <= 0 or period <= 0:
        return None
    return quota / period


def _memory_limit(root: Path) -> int | None:
    """The memory limit in bytes: `memory.max`, or the file of the older layout."""
    limit = _number(_text(root / "memory.max"))
    if limit is None:
        limit = _number(_text(root / "memory" / "memory.limit_in_bytes"))
    return limit if limit is not None and 0 < limit < _NO_MEMORY_LIMIT else None


def cgroup_limits(root: Path = CGROUP_ROOT) -> tuple[float, int]:
    """The cores and the memory bytes of the job, from the CPU quota and the memory limit of its cgroup. It raises
    `NoLimit` when the folder gives no quota or no limit."""
    cores, memory = _cores(root), _memory_limit(root)
    if cores is None or memory is None:
        raise NoLimit(f"the cgroup folder {root} gives no CPU quota or no memory limit")
    return cores, memory


def _inactive_file(root: Path) -> int:
    """The file cache that the kernel can take back: `inactive_file` of `memory.stat`, `total_inactive_file` in the
    older layout. 0 when the file or the line is not there."""
    places = ((root / "memory.stat", "inactive_file"), (root / "memory" / "memory.stat", "total_inactive_file"))
    for path, name in places:
        for line in (_text(path) or "").splitlines():
            key, _, value = line.partition(" ")
            if key == name:
                return _number(value.strip()) or 0
    return 0


def cgroup_free_bytes(root: Path = CGROUP_ROOT) -> int:
    """The free memory of the job: the limit of its cgroup minus its present use. The use leaves out the file cache
    that the kernel can take back (plan decision 13). It raises `NoLimit` when the folder gives no limit or no use."""
    limit = _memory_limit(root)
    use = _number(_text(root / "memory.current"))
    if use is None:
        use = _number(_text(root / "memory" / "memory.usage_in_bytes"))
    if limit is None or use is None:
        raise NoLimit(f"the cgroup folder {root} gives no memory limit or no memory use")
    return limit - (use - _inactive_file(root))


def host_limits(cores: float | None, memory_bytes: int | None, *, root: Path = CGROUP_ROOT) -> tuple[float, int]:
    """The cores and the memory bytes that the worker plans with: the two options of a test host when both are
    given, else the limits of the cgroup (plan decision 13). With both options it reads no cgroup file."""
    if (cores is None) != (memory_bytes is None):
        raise ValueError("give both --cores and --memory-bytes, or none of the two")
    if cores is None or memory_bytes is None:
        return cgroup_limits(root)
    if cores <= 0 or memory_bytes <= 0:
        raise ValueError("--cores and --memory-bytes must be above zero")
    return cores, memory_bytes


# --- the admission --------------------------------------------------------------------------------------------------


def admit(
    waiting: Sequence[Unit],
    running: Sequence[Unit],
    *,
    cores: float,
    memory: int,
    free: int,
    peak: Callable[[Unit], int],
) -> Unit | None:
    """The unit to start now, or None (spec D14). `waiting` is in the order of the wait, the longest first. `running`
    holds the units that run; a key check is in it as the unit of its match with no card. `peak` gives the predicted
    peak of a unit.

    Only the longest waiting unit can start, so a large unit is never passed by smaller ones. It starts when a core
    is free, when the predicted peaks of the running units and its own fit under the memory limit minus
    `MEMORY_RESERVE_BYTES`, and when `free` holds its peak. When nothing runs it starts whatever these rules say: a
    unit that runs alone has all the memory of the job, and a worker that waits with nothing running would wait to
    its `timeout`."""
    if not waiting:
        return None
    first = waiting[0]
    if not running:
        return first
    if len(running) + 1 > cores:
        return None
    own = peak(first)
    if sum(peak(unit) for unit in running) + own > memory - MEMORY_RESERVE_BYTES:
        return None
    if free < own:
        return None
    return first


# --- the children of the worker -------------------------------------------------------------------------------------


class Sender(Protocol):
    """The end of the pipe that a child writes its one answer to."""

    def send_bytes(self, buf: bytes, /) -> None: ...

    def close(self) -> None: ...


class _Receiver(Protocol):
    """The end of the pipe that the worker reads the one answer of a child from. The type of a pipe end is not
    the same on each system, so the worker names only what it uses."""

    def poll(self) -> bool: ...

    def recv_bytes(self, maxlength: int | None = None, /) -> bytes: ...

    def close(self) -> None: ...


class _Running(Protocol):
    """A child of the worker, as the loop of `main` uses it."""

    def alive(self) -> bool: ...

    def stop(self) -> None: ...

    def result(self) -> tuple[int | None, Answer | None]: ...


@contextlib.contextmanager
def _one_thread() -> Generator[None, None, None]:
    """One thread for OpenMP and for numba in a child that starts inside the block: a child gets the environment of
    the worker at its start. After the block the variables of the worker itself are those of before."""
    before = {name: os.environ.get(name) for name in _THREAD_VARIABLES}
    os.environ.update(dict.fromkeys(_THREAD_VARIABLES, "1"))
    try:
        yield
    finally:
        for name, value in before.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


class _ChildGate:
    """The gate of the mount (`unit.MountGate`) as one child holds it. It counts the places that the child holds in a
    semaphore that the worker shares with the child.

    A process that ends inside a read gives no place back: a child that is stopped at its time limit, or that the
    kernel kills for memory. So the worker gives the places back after the end of the child (`free`). Only a process
    that ends between the two calls of `acquire`, or of `release`, keeps its place."""

    def __init__(self, gate: MountGate) -> None:
        self._gate = gate
        self._held = _CONTEXT.Semaphore(0)

    def acquire(self, *, timeout: float | None = None) -> bool:
        if not self._gate.acquire(timeout=timeout):
            return False
        self._held.release()
        return True

    def release(self) -> None:
        if self._held.acquire(block=False):
            self._gate.release()

    def free(self) -> None:
        """Give each place back that the child holds. Call it only after the end of the child."""
        while self._held.acquire(block=False):
            self._gate.release()


class _ProcessChild:
    """A child process of the worker, and the pipe of its one answer. `freed` is called after the end of the process,
    before its result is read: it gives back what the process held."""

    def __init__(self, process: SpawnProcess, receiver: _Receiver, freed: Callable[[], None] | None = None) -> None:
        self._process = process
        self._receiver = receiver
        self._freed = freed
        self._result: tuple[int | None, Answer | None] | None = None

    def alive(self) -> bool:
        return self._result is None and self._process.is_alive()

    def stop(self) -> None:
        """End a child that still runs. A child that has ended keeps its result."""
        if self._result is not None or not self._process.is_alive():
            return
        self._process.terminate()
        self._process.join(_STOP_SECONDS)
        if self._process.is_alive():
            self._process.kill()
            self._process.join()

    def result(self) -> tuple[int | None, Answer | None]:
        """The exit code of the child and its answer, or None for no answer. The call waits for the end of the
        child. The answer is JSON text, so the worker loads no object that a child made."""
        if self._result is None:
            self._process.join()
            if self._freed is not None:
                self._freed()
            answer: Answer | None = None
            try:
                if self._receiver.poll():
                    answer = _answer(self._receiver.recv_bytes(_ANSWER_BYTES))
            except (EOFError, OSError, ValueError):
                answer = None  # a child that ended in the middle of its answer gave none
            self._receiver.close()
            code = self._process.exitcode
            self._process.close()
            self._result = (code, answer)
        return self._result


def _answer(data: bytes) -> Answer | None:
    """The answer of a child from its bytes, or None for bytes of another form."""
    found: object = json.loads(data)
    if isinstance(found, list):
        parts = cast("list[object]", found)
        if len(parts) == 2 and isinstance(parts[0], str) and isinstance(parts[1], str):
            return parts[0], parts[1]
    return None


def _start(
    target: Callable[..., None], arguments: tuple[object, ...], freed: Callable[[], None] | None = None
) -> _ProcessChild:
    """Start `target(*arguments, sender)` in a process of its own, with one thread for OpenMP and numba. The start
    method is `spawn` on each system: the child imports its modules itself and shares no state with the worker."""
    receiver, sender = _CONTEXT.Pipe(duplex=False)
    try:
        process = _CONTEXT.Process(target=target, args=(*arguments, sender), daemon=True)
        with _one_thread():
            process.start()
    except BaseException:
        receiver.close()
        raise
    finally:
        sender.close()  # the child has its own copy of this end
    return _ProcessChild(process, receiver, freed)


def _start_with_gate(
    target: Callable[..., None], before: tuple[object, ...], gate: MountGate, after: tuple[object, ...]
) -> _ProcessChild:
    """Start `target(*before, <the gate>, *after, sender)` with a gate of its own over `gate`: a child that dies in a
    read of the mount leaves no place taken."""
    own = _ChildGate(gate)
    return _start(target, (*before, own, *after), own.free)


def _code_place(exc: BaseException) -> str:
    """The module and the line of this package where an exception came up: the innermost of its frames. It is a fact
    of the code and holds no value of the data."""
    place = ""
    for frame, line in traceback.walk_tb(exc.__traceback__):
        module = str(frame.f_globals.get("__name__", ""))
        if module.startswith("lakehouse."):
            place = f"{module}:{line}"
    return place


def _child(
    kind: ChildKind,
    job: JobFile,
    unit: Unit,
    attempt: int,
    in_dir: Path,
    out_dir: Path,
    gate: MountGate,
    sender: Sender,
) -> None:
    """The work of one child process: the key check of the match of `unit`, or the unit. It sends one answer:
    `keys`, `done`, or `refusal` with the refusal as JSON text.

    An exception ends the process with the exit code 1. Its log names the class of the exception and its place in
    the code only, and no traceback is printed: the text of an exception can hold a value of the data."""
    pa.set_cpu_count(1)
    pa.set_io_thread_count(1)
    try:
        if kind == "key":
            found = key_process(job, unit.match_key, in_dir=in_dir, gate=gate)
            answer: Answer = ("refusal", found.model_dump_json()) if isinstance(found, Refusal) else ("keys", "")
        else:
            try:
                run_unit(job, unit, in_dir=in_dir, out_dir=out_dir, attempt=attempt, gate=gate)
                answer = ("done", "")
            except MatchRefused as refused:
                answer = ("refusal", refused.refusal.model_dump_json())
    except Exception as exc:  # noqa: BLE001 - every error of a child ends it the same way, named by class and place
        _log.error(  # no traceback: it holds the text of the exception
            "child raised",
            extra={
                "child": kind,
                "match_key": unit.match_key,
                "unit": unit.name,
                "error_type": type(exc).__name__,
                "at": _code_place(exc),
            },
        )
        raise SystemExit(1) from None
    sender.send_bytes(json.dumps(answer).encode())
    sender.close()


def _spawn(
    kind: ChildKind, job: JobFile, unit: Unit, attempt: int, *, in_dir: Path, out_dir: Path, gate: MountGate
) -> _Running:
    """Start the child process of a key check or of a unit. `out_dir` is the scratch folder of the job."""
    return _start_with_gate(_child, (kind, job, unit, attempt, in_dir, out_dir), gate, ())


# --- the units of a job ---------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Host:
    """What the worker plans with. `measured` is True when the limits are those of the cgroup: the free memory is
    then read from it. With the two options of a test host it is the memory of the option minus the predicted peaks
    of the running units, and no cgroup file is read (plan decision 13)."""

    cores: float
    memory: int
    measured: bool

    def free(self, running_peaks: int) -> int:
        return cgroup_free_bytes(CGROUP_ROOT) if self.measured else self.memory - running_peaks


@dataclass
class _Started:
    """One child that runs: the key check of a match (`job_unit` None, `unit` the whole match) or a unit."""

    kind: ChildKind
    unit: Unit
    job_unit: JobUnit | None
    child: _Running
    started: float
    limit: float


class _Units:
    """The loop of one job: the key check of each match, then its units, by the admission rule.

    A unit writes its files into the scratch folder of the job. When the unit has ended, the worker copies them into
    the output folder under their final names, the manifest last. So a unit that is stopped leaves no result, and
    the write check has the bytes of each file. `files` holds each copied file as its scratch file and its output
    file."""

    def __init__(
        self, job: JobFile, host: _Host, *, in_dir: Path, out_dir: Path, scratch: Path, gate: MountGate
    ) -> None:
        self.job = job
        self.host = host
        self.in_dir = in_dir
        self.out_dir = out_dir
        self.scratch = scratch
        self.gate = gate
        self.keys = [match.match_key for match in job.matches if job.units_of(match.match_key)]
        self.todo = list(job.units)
        self.passed: set[int] = set()
        self.running: list[_Started] = []
        self.files: list[tuple[Path, Path]] = []
        self.done = 0
        self.failed = 0
        self.refused = 0

    def run(self) -> None:
        while True:
            self._settle_ended()
            self._admit()
            if not self.running:
                return
            _sleep(_POLL_SECONDS)

    # --- the admission ---

    def _whole(self, match_key: int) -> Unit:
        """The key check of a match as a unit: the whole match with no card. It counts in the admission with its share
        of a whole-match unit (spec D14)."""
        match = self.job.match(match_key)
        return Unit(match_key, match.provider, None, (), match.player_rows)

    def _waiting(self) -> list[tuple[ChildKind, Unit, JobUnit | None]]:
        """What can start, the longest waiting first: the key checks in the order of the matches, then the units of
        the matches with a passed key check, in the order of the job file (the coordinator puts the longest unit
        first)."""
        checks: list[tuple[ChildKind, Unit, JobUnit | None]] = [("key", self._whole(key), None) for key in self.keys]
        units: list[tuple[ChildKind, Unit, JobUnit | None]] = [
            ("unit", self.job.unit_of(unit), unit) for unit in self.todo if unit.match_key in self.passed
        ]
        return [*checks, *units]

    def _admit(self) -> None:
        while waiting := self._waiting():
            running = [started.unit for started in self.running]
            found = admit(
                [unit for _kind, unit, _job_unit in waiting],
                running,
                cores=self.host.cores,
                memory=self.host.memory,
                free=self.host.free(sum(predict.unit_peak_bytes(unit) for unit in running)),
                peak=predict.unit_peak_bytes,
            )
            if found is None:
                return
            kind, unit, job_unit = next(entry for entry in waiting if entry[1] is found)
            if job_unit is None:
                self.keys.remove(unit.match_key)
            else:
                self.todo.remove(job_unit)
            child = _spawn(
                kind,
                self.job,
                unit,
                1 if job_unit is None else job_unit.attempt,
                in_dir=self.in_dir,
                out_dir=self.scratch,
                gate=self.gate,
            )
            limit = UNIT_TIME_FACTOR * predict.unit_seconds(unit) + UNIT_TIME_MARGIN_SECONDS
            self.running.append(_Started(kind, unit, job_unit, child, _clock(), limit))

    # --- the end of a child ---

    def _settle_ended(self) -> None:
        for started in list(self.running):
            if started not in self.running:
                continue  # stopped with its match in this pass
            if started.child.alive():
                if _clock() - started.started <= started.limit:
                    continue
                started.child.stop()
                code, _answer_of_a_stopped_child = started.child.result()
                self.running.remove(started)
                self._fail(started, code, "time limit")
                continue
            code, answer = started.child.result()
            self.running.remove(started)
            self._settle(started, code, answer)

    def _settle(self, started: _Started, code: int | None, answer: Answer | None) -> None:
        said = answer[0] if code == 0 and answer is not None else None
        if said == "refusal" and answer is not None:
            try:
                refusal = Refusal.model_validate_json(answer[1])
            except ValueError:
                refusal = None
            if refusal is not None and refusal.match_key == started.unit.match_key:
                self._refuse(started, refusal)
                return
            self._fail(started, code, "no answer")
        elif started.job_unit is None and said == "keys":
            self.passed.add(started.unit.match_key)
        elif started.job_unit is not None and said == "done":
            if self._keep(started.job_unit):
                self.done += 1
            else:
                self._fail(started, code, "no manifest")
        else:
            self._fail(started, code, "exit" if code != 0 else "no answer")

    def _copy(self, paths: Sequence[str]) -> None:
        for path in paths:
            source = result_file(self.job, self.scratch, path)
            target = result_file(self.job, self.out_dir, path)
            _write(source, target)
            self.files.append((source, target))

    def _keep(self, unit: JobUnit) -> bool:
        """Copy the result of each card of a unit into the output folder: the rows file when there is one, then the
        manifest. False when a manifest is not there: the unit gave no result, and nothing of it is copied."""
        manifests = result_paths(self.job, unit, MANIFEST_NAME)
        if not all(result_file(self.job, self.scratch, path).is_file() for path in manifests):
            return False
        for rows, manifest in zip(result_paths(self.job, unit, ROWS_NAME), manifests, strict=True):
            self._copy([path for path in (rows,) if result_file(self.job, self.scratch, path).is_file()])
            self._copy([manifest])
        return True

    def _fail(self, started: _Started, code: int | None, reason: str) -> None:
        """A child that gave no result. A failed key check ends the units of its match: they cannot be proven."""
        lost = 1
        if started.job_unit is None:
            of_match = [unit for unit in self.todo if unit.match_key == started.unit.match_key]
            self.todo = [unit for unit in self.todo if unit not in of_match]
            lost = len(of_match)
        self.failed += lost
        _log.error(
            "child failed",
            extra={
                "child": started.kind,
                "match_key": started.unit.match_key,
                "unit": started.unit.name,
                "exit_code": code,
                "reason": reason,
                "time_limit_seconds": started.limit,
                "units_lost": lost,
            },
        )

    def _refuse(self, started: _Started, refusal: Refusal) -> None:
        """A refused match: the job computes no further unit of it, stops those that run, and writes the refusal
        into the attempt folder of each of its units (spec D8)."""
        match_key = refusal.match_key
        stopped = [other for other in self.running if other.unit.match_key == match_key]
        for other in stopped:
            other.child.stop()
            other.child.result()
            self.running.remove(other)
        waiting = [unit for unit in self.todo if unit.match_key == match_key]
        self.todo = [unit for unit in self.todo if unit not in waiting]
        self.passed.discard(match_key)
        self.refused += len(stopped) + len(waiting) + (0 if started.job_unit is None else 1)
        paths = write_refusal(self.job, refusal, out_dir=self.scratch)
        self._copy(paths)
        _log.warning(
            "match refused",
            extra={
                "match_key": match_key,
                "reason": refusal.reason,
                "cards": sorted(refusal.keys),
                "files": len(paths),
            },
        )


# --- the write check ------------------------------------------------------------------------------------------------


def _write(source: Path, target: Path) -> None:
    """Write a file of the scratch folder under its final name in the output folder."""
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)


def _listed(folders: Iterable[Path]) -> dict[Path, int]:
    """The size of each file in the folders, from one listing of each folder. A folder that is not there has none."""
    sizes: dict[Path, int] = {}
    for folder in folders:
        try:
            with os.scandir(folder) as entries:
                sizes.update({Path(entry.path): entry.stat().st_size for entry in entries if entry.is_file()})
        except FileNotFoundError:
            continue
    return sizes


def _write_check(files: Sequence[tuple[Path, Path]], *, wait: float) -> bool:
    """The write check of a job (spec D8): wait, list the output folders, and compare each name and size with the
    file that was written. A missing or short file is written again, in at most `WRITE_CHECK_ROUNDS` rounds. True
    when a round found each file. A job with no file has no round."""
    written_again = 0
    rounds = 0
    complete = not files
    while not complete and rounds < WRITE_CHECK_ROUNDS:
        rounds += 1
        _sleep(wait)
        sizes = _listed({target.parent for _source, target in files})
        wrong = [(source, target) for source, target in files if sizes.get(target) != source.stat().st_size]
        for source, target in wrong:
            _write(source, target)
        written_again += len(wrong)
        complete = not wrong
    _log.info(
        "write check",
        extra={"compared": len(files), "written_again": written_again, "rounds": rounds, "complete": complete},
    )
    return complete


# --- the program ----------------------------------------------------------------------------------------------------


def _refuses_write(folder: Path) -> bool:
    """True when a file cannot be made in the folder, as in a read-only mount. A probe file that was made is removed."""
    probe = folder / f".write-probe-{os.getpid()}"
    try:
        probe.write_bytes(b"")
    except OSError:
        return True
    with contextlib.suppress(OSError):  # the answer is known; a probe that cannot be removed does not stop the job
        probe.unlink()
    return False


def _read_job(in_dir: Path, name: str, gate: MountGate) -> JobFile:
    """The job file with that path under the input folder. A path that leaves the folder is refused."""
    if not _JOB_FILE.fullmatch(name):
        raise ValueError(f"{name!r} is not the path of a job file under the input folder")
    try:
        return JobFile.model_validate_json(mount_read(in_dir.joinpath(*name.split("/")), gate=gate))
    except ValueError as exc:  # the text of a validation error holds the fields of the file
        raise ValueError(f"{name} is no job file ({type(exc).__name__})") from None


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m lakehouse.delegate.worker",
        description="Compute the units of one job file of the compute delegation.",
    )
    parser.add_argument("--in", dest="in_dir", type=Path, required=True, help="the input folder (read-only mount)")
    parser.add_argument("--out", dest="out_dir", type=Path, required=True, help="the output folder")
    parser.add_argument("--cores", type=float, help="for a test host: the cores, in place of the cgroup")
    parser.add_argument("--memory-bytes", type=int, help="for a test host: the memory, in place of the cgroup")
    parser.add_argument(
        "--write-check-wait-seconds",
        type=float,
        default=float(WRITE_CHECK_WAIT_SECONDS),
        help="for a test host: the wait before each round of the write check",
    )
    parser.add_argument("job_file", help="the path of the job file under the input folder")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run one job. The exit code is 0 when each key check and each unit gave a result or a refusal and the write
    check found each file; 1 when a key check or a unit gave none, or a file stayed missing; 2 for a wrong call, a
    host with no limit, a process with no job id, and a job file that cannot be read."""
    raise_open_file_limit()  # first, at every entry point; the child processes inherit it (T12 spec D1)
    parser = _parser()
    options = parser.parse_args(argv)
    in_dir: Path = options.in_dir
    out_dir: Path = options.out_dir
    wait: float = options.write_check_wait_seconds
    gate: MountGate = _CONTEXT.BoundedSemaphore(MOUNT_READS)
    try:
        if wait < 0:
            raise ValueError("--write-check-wait-seconds must not be below zero")
        cores, memory = host_limits(options.cores, options.memory_bytes, root=CGROUP_ROOT)
        this_job = job_id()
    except (ValueError, NoLimit, LookupError) as exc:
        parser.error(str(exc))
    processor = read_processor(os.environ)
    _log.info(
        "worker start",
        extra={
            "cpu_model": processor.name,
            "cores": cores,
            "memory_bytes": memory,
            "token_names": sorted(name for name in os.environ if name.endswith("TOKEN") or "SECRET" in name),
            "in_read_only": _refuses_write(in_dir),
            "job_id": this_job,
        },
    )
    try:
        job = _read_job(in_dir, options.job_file, gate)
    except (ValueError, OSError) as exc:
        parser.error(str(exc) if isinstance(exc, ValueError) else f"cannot read the job file: {type(exc).__name__}")
    _log.info(
        "worker job",
        extra={
            "job_file": options.job_file,
            "code_id": job.code_id,
            "step": job.step,
            "matches": len(job.matches),
            "units": len(job.units),
            "max_workers": job.max_workers,
        },
    )
    workers = cores if job.max_workers is None else min(cores, float(job.max_workers))
    host = _Host(cores=workers, memory=memory, measured=options.cores is None)
    with tempfile.TemporaryDirectory(prefix="lakehouse-delegate-") as folder:
        units = _Units(job, host, in_dir=in_dir, out_dir=out_dir, scratch=Path(folder), gate=gate)
        units.run()
        complete = _write_check(units.files, wait=wait)
    _log.info(
        "worker end",
        extra={
            "units": len(job.units),
            "done": units.done,
            "failed": units.failed,
            "refused": units.refused,
            "files": len(units.files),
            "complete": complete,
        },
    )
    return 0 if units.failed == 0 and complete else 1


if __name__ == "__main__":
    raise SystemExit(main())
