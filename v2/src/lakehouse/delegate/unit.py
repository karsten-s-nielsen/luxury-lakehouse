"""The work of one job: its job file, the key check of a match, and one unit (delegation spec D8; plan Task 8).

A unit is one period of a match, or one whole match. It makes a lake in memory from checked bytes of the mount, and
it runs the step object of the registry on that lake. It replaces two public fields of the step and nothing more:
the writer, by a collector that keeps each table in memory, and the scorer of a card that the unit must not compute,
by a function that gives no row. So the check, the frame build, the empty rule, the guards and the scorer call are
the digested code of a local run. No copy of that logic is here.

The key check of a match loads the whole match and computes its keys with the key functions of the step. A key that
is not the expected one gives a refusal, and so does a file whose bytes are not those of its manifest: the job
computes no unit of that match.

A function of this module logs counts, keys and times, never a value of the data, and it names an exception by its
class only. No code of a job asks for the installed version of `lakehouse`: a job does not install it. The module
imports the step module (pandas, the silly-kicks tracking parsers) and no module of the coordinator's side.
"""

from __future__ import annotations

import dataclasses
import hashlib
import os
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, Final, Protocol, Self, cast

import duckdb
import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, PositiveInt, model_validator

from lakehouse import __version__
from lakehouse.bronze.arrow import write_parquet_bytes
from lakehouse.bronze.writers import Put, WrittenRow
from lakehouse.card_rows import CardRowBuffer
from lakehouse.clock import utc_now
from lakehouse.compute import input_key as ik
from lakehouse.compute.control import UNBOUNDED
from lakehouse.compute.recorder import PHASES
from lakehouse.compute.registry import REGISTERED_COMPUTE_STEPS
from lakehouse.config.model import ResourceCaps
from lakehouse.delegate.bundle import VIEWS_NAME, FileEntry, load_lake, read_part, read_views
from lakehouse.delegate.layout import FOLDERS, RESULT_ROOTS, bundle_prefix, result_prefix, result_under
from lakehouse.delegate.limits import MOUNT_READ_SECONDS, MOUNT_READS
from lakehouse.delegate.plan import Unit
from lakehouse.delegate.results import (
    REFUSAL_NAME,
    CountEntry,
    Outcome,
    Refusal,
    RefusalReason,
    ResultManifest,
    manifest_bytes,
    manifest_path,
    refusal_bytes,
    rows_path,
)
from lakehouse.delegate.steps import StepEntry, entry_for, read_hashes
from lakehouse.logging import get_logger
from lakehouse.observability import RATE_TABLE_DATE, InMemorySink
from lakehouse.platform_info import read_processor, resolve_platform, resource_attributes
from lakehouse.runs import history
from lakehouse.runs.memory import peak_rss_mb
from lakehouse.telemetry import install_providers
from lakehouse.telemetry_export import LakeSpanExporter

if TYPE_CHECKING:
    from datetime import datetime

    from lakehouse.bronze.writer import Visibility
    from lakehouse.catalog.working import WorkingCatalog
    from lakehouse.compute.recorder import PhaseName

__all__ = [
    "JOB_ID_VARIABLE",
    "InputChanged",
    "JobFile",
    "JobMatch",
    "JobUnit",
    "MatchRefused",
    "MountGate",
    "entry_named",
    "job_id",
    "key_process",
    "mount_read",
    "open_lake",
    "result_file",
    "result_paths",
    "run_unit",
    "write_refusal",
]

_log = get_logger("lakehouse.delegate.worker")  # one logger name for the whole job

#: The variable that HF Jobs sets to the id of a job (`platform_info.resolve_platform` reads the same name). A result
#: names its job with it.
JOB_ID_VARIABLE: Final = "HF_JOB_ID"
#: The run id of the card rows of a unit. They stay in the lake of the unit, which ends with its process.
_RUN_ID: Final = "delegate-unit"
_MIB: Final = 2**20
_clock = time.perf_counter
_IN: Final = "in/"
_OUT: Final = "out/"
#: The scorer field of each card of the frame group (`tracking_steps.TrackingFrameMetrics`). `line_breaking` is a
#: step of one card, so a unit of it has no card that it must not compute.
_SCORER_FIELDS: Final[Mapping[str, str]] = {"pitch_control": "pitch_scorer", "shape_graphs": "shape_scorer"}
#: The outcome of a card in the loop -> the outcome of its result. A unit cannot have `done` (its lake has no output
#: table) and not `abandoned` (it has no deadline).
_OUTCOMES: Final[Mapping[str, Outcome]] = {"written": "rows", "empty": "empty", "failed": "raised"}


class InputChanged(Exception):  # noqa: N818 - a state of the mount, which becomes a refusal
    """A file of the mount does not have the bytes that its manifest names, or a manifest cannot be read."""


class MatchRefused(Exception):  # noqa: N818 - a state of a unit: the job must compute no unit of the match
    """A unit found that its match must be refused."""

    def __init__(self, refusal: Refusal) -> None:
        super().__init__(f"the match {refusal.match_key} is refused: {refusal.reason}")
        self.refusal = refusal


# --- the job file ---------------------------------------------------------------------------------------------------


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class JobMatch(_Frozen):
    """One match of a job: where its stored part is, and the keys that the coordinator expects."""

    match_key: int
    provider: str
    address: str  # of the stored part (`layout.bundle_prefix`)
    player_rows: NonNegativeInt  # of the whole match: the predicted peak of its key check and of a period unit
    keys: Mapping[str, str]  # card -> the expected key, for each card that a unit of the match computes


class JobUnit(_Frozen):
    """One unit of a job, with the number of its attempt."""

    match_key: int
    period: int | None  # None: the whole match
    cards: Annotated[tuple[str, ...], Field(min_length=1)]
    player_rows: NonNegativeInt
    attempt: Annotated[int, Field(ge=1)]


class JobFile(_Frozen):
    """What one job computes. The coordinator writes it under `in/`, and it holds no secret (spec D11)."""

    code_id: str
    step: str  # the name of the step on its spans: `StepEntry.step`
    time_zone: Annotated[str, Field(pattern=r"^[A-Za-z0-9_/+:-]{1,64}$")]  # of the coordinator's connection
    run_part: Annotated[str, Field(pattern=f"^{_IN}{FOLDERS}$")]  # the prefix of the run part of the fan-out
    result_root: Annotated[str, Field(pattern=f"^{RESULT_ROOTS}$")]  # `out/results/`, or the folder of a proof
    max_workers: PositiveInt | None = None  # 1 in the new launch after an end for memory (spec D12)
    matches: tuple[JobMatch, ...]
    units: Annotated[tuple[JobUnit, ...], Field(min_length=1)]

    @model_validator(mode="after")
    def _units_fit_the_matches(self) -> Self:
        by_key = {match.match_key: match for match in self.matches}
        if len(by_key) != len(self.matches):
            raise ValueError("a match is in the job file twice")
        seen: set[tuple[int, int | None]] = set()
        for unit in self.units:
            match = by_key.get(unit.match_key)
            if match is None:
                raise ValueError(f"a unit names the match {unit.match_key}, which the job file does not hold")
            without_key = sorted(set(unit.cards) - set(match.keys))
            if without_key:
                raise ValueError(f"the match {unit.match_key} has no expected key for {', '.join(without_key)}")
            if (unit.match_key, unit.period) in seen:
                raise ValueError(f"a unit of the match {unit.match_key} is in the job file twice")
            seen.add((unit.match_key, unit.period))
        return self

    def match(self, match_key: int) -> JobMatch:
        """The entry of a match of the job."""
        for match in self.matches:
            if match.match_key == match_key:
                return match
        raise KeyError(f"the job file holds no match {match_key}")

    def unit_of(self, unit: JobUnit) -> Unit:
        """A unit of the job as the planner's `Unit`."""
        return Unit(
            match_key=unit.match_key,
            provider=self.match(unit.match_key).provider,
            period=unit.period,
            cards=unit.cards,
            player_rows=unit.player_rows,
        )

    def units_of(self, match_key: int) -> tuple[JobUnit, ...]:
        """The units of one match in the job."""
        return tuple(unit for unit in self.units if unit.match_key == match_key)


def job_id(env: Mapping[str, str] | None = None) -> str:
    """The id of the job of this process. A result with no job id could not be joined to the spend of its job, so a
    process with no id stops here."""
    found = (os.environ if env is None else env).get(JOB_ID_VARIABLE)
    if not found:
        raise LookupError(f"the environment has no {JOB_ID_VARIABLE}: a result must name its job")
    return found


def entry_named(step: str) -> StepEntry:
    """The entry of the registered step with that name."""
    for registered in REGISTERED_COMPUTE_STEPS:
        entry = entry_for(registered)
        if entry is not None and entry.step == step:
            return entry
    raise LookupError(f"no registered step of the delegation has the name {step!r}")


# --- the reads of the mount -----------------------------------------------------------------------------------------


class MountGate(Protocol):
    """What limits the reads of the mount in a job: a semaphore that the processes of the job share."""

    # The semaphores of `threading` and of `multiprocessing` give their first parameter two names, so the gate is
    # asked with the keyword `timeout` only.
    def acquire(self, *, timeout: float | None = None) -> bool: ...

    def release(self) -> None: ...


#: The gate of a process that got none: a call in the process of a test.
_LOCAL_GATE: Final = threading.BoundedSemaphore(MOUNT_READS)


def mount_read(
    path: Path,
    *,
    gate: MountGate,
    seconds: float = MOUNT_READ_SECONDS,
    read: Callable[[Path], bytes] = Path.read_bytes,
) -> bytes:
    """The whole bytes of one file of the mount. At most `MOUNT_READS` reads run at one time in a job (`gate`), and
    a read has `seconds` (spec D14, R26): a wait for the gate and a read that take longer raise `TimeoutError`.

    The read runs in a thread of its own, so a read that never returns cannot hold the process. The unit then ends
    with the error, and its process ends with it."""
    if not gate.acquire(timeout=seconds):
        raise TimeoutError(f"no read of the mount was free in {seconds:g} s for {path.name}")
    try:
        box: list[bytes | BaseException] = []

        def work() -> None:
            try:
                box.append(read(path))
            except BaseException as exc:  # noqa: BLE001 - given to the caller below, which raises it
                box.append(exc)

        thread = threading.Thread(target=work, name="mount-read", daemon=True)
        thread.start()
        thread.join(seconds)
        if not box:
            raise TimeoutError(f"the read of {path.name} took longer than {seconds:g} s")
        found = box[0]
        if isinstance(found, BaseException):
            raise found
        return found
    finally:
        gate.release()


def _under(folder: Path, half: str, path: str) -> Path:
    """The file of a store path in the folder of its half (`in/` or `out/`)."""
    if not path.startswith(half):
        raise ValueError(f"{path!r} is not a path under {half}")
    return folder.joinpath(*path[len(half) :].split("/"))


def open_lake(
    job: JobFile, match: JobMatch, period: int | None, *, in_dir: Path, gate: MountGate
) -> duckdb.DuckDBPyConnection:
    """A connection with the lake of one unit: the stored part of the match and the run part of the fan-out, each
    file read whole and checked against its manifest. `period` None loads the whole match.

    A file that is not that of its manifest raises `InputChanged`. The caller closes the connection."""

    def read(path: str) -> bytes:
        return mount_read(_under(in_dir, _IN, path), gate=gate)

    files: list[tuple[FileEntry, bytes]] = []
    views: tuple[tuple[str, str], ...] | None = None
    try:
        for prefix in (bundle_prefix(match.match_key, match.address), job.run_part):
            for entry, data in read_part(read, prefix, match.match_key, period):
                if entry.path == VIEWS_NAME:
                    views = read_views(data)
                elif entry.table:
                    files.append((entry, data))
    except ValueError as exc:
        raise InputChanged(type(exc).__name__) from None
    if views is None:
        raise InputChanged("the run part has no view file")
    conn = duckdb.connect()
    try:
        conn.execute("SET threads = 1")
        # DuckDB draws the progress of a long query when its process has no program file, as a spawned child has none
        conn.execute("SET enable_progress_bar = false")
        conn.execute(f"SET TimeZone = '{job.time_zone}'")  # the pattern of the field: no quote can be in it
        load_lake(conn, files, views, period=period)
    except BaseException:
        conn.close()
        raise
    return conn


def _refusal(job: JobFile, match_key: int, reason: RefusalReason, keys: Mapping[str, str] | None = None) -> Refusal:
    return Refusal(code_id=job.code_id, match_key=match_key, job_id=job_id(), reason=reason, keys=dict(keys or {}))


def result_file(job: JobFile, folder: Path, path: str) -> Path:
    """The file of a result path (`layout.result_prefix`) in an output folder: under the result root of the job."""
    return _under(folder, _OUT, result_under(job.result_root, path))


def result_paths(job: JobFile, unit: JobUnit, name: str) -> tuple[str, ...]:
    """The path of the file `name` in the attempt folder of each card of a unit of the job."""
    match = job.match(unit.match_key)
    unit_name = job.unit_of(unit).name
    return tuple(
        result_prefix(job.code_id, card, unit.match_key, match.keys[card], unit_name, unit.attempt) + name
        for card in unit.cards
    )


# --- the key check of a match ---------------------------------------------------------------------------------------


def key_process(
    job: JobFile, match_key: int, *, in_dir: Path, gate: MountGate | None = None
) -> Mapping[str, str] | Refusal:
    """The keys of one match of the job, from the whole match as the mount gives it; or a refusal.

    An equal key proves equal input, equal digested modules, equal library versions and an equal numba flag (spec
    R4). The result holds the key of each card that the coordinator expects a key for."""
    match = job.match(match_key)
    entry = entry_named(job.step)
    job_id()  # a process with no job id stops before its work
    started = _clock()
    try:
        conn = open_lake(job, match, None, in_dir=in_dir, gate=gate or _LOCAL_GATE)
    except InputChanged:
        _log.warning("key check", extra={"match_key": match_key, "refused": "input"})
        return _refusal(job, match_key, "input")
    try:
        record_keys = ik.match_record_keys(conn, match_key)
        found = entry.keys(read_hashes(conn, entry, match_key, match.provider, record_keys))
    finally:
        conn.close()
    keys = {card: found[card] for card in match.keys}
    other = {card: key for card, key in keys.items() if key != match.keys[card]}
    if other:
        _log.warning("key check", extra={"match_key": match_key, "refused": "key", "cards": sorted(other)})
        return _refusal(job, match_key, "key", other)
    peak = peak_rss_mb()
    _log.info(
        "key check",
        extra={
            "match_key": match_key,
            "cards": sorted(keys),
            "seconds": round(_clock() - started, 3),
            "peak_bytes": None if peak is None else round(peak * _MIB),
        },
    )
    return keys


def write_refusal(job: JobFile, refusal: Refusal, *, out_dir: Path) -> tuple[str, ...]:
    """Write the refusal of a match into the attempt folder of each card of each unit of that match in the job, so
    the coordinator finds it where it waits for a result. It gives the paths of the files."""
    data = refusal_bytes(refusal)
    paths = tuple(path for unit in job.units_of(refusal.match_key) for path in result_paths(job, unit, REFUSAL_NAME))
    for path in paths:
        _put(job, out_dir, path, data)
    return paths


# --- one unit -------------------------------------------------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class _UnitLake:
    """What a step uses of a catalog when it has a writer: the connection."""

    conn: duckdb.DuckDBPyConnection


class _Collector:
    """The writer of a unit: it keeps the table of each `Put` in memory, and it writes nothing."""

    def __init__(self) -> None:
        self.puts: dict[str, Put] = {}

    def write_table(
        self,
        put: Put,
        *,
        match_key: int,
        visibility: Visibility,
        content_version: str,
        run_id: str,
        out_dir: Path,
        ingested_at: datetime,
    ) -> WrittenRow:
        self.puts[str(put.table)] = put
        return WrittenRow(table=put.table, root="lake", path="", rows=put.data.num_rows)

    def swap(
        self, match_key: int, written: Sequence[WrittenRow], old_tables: set[Any], *, also: Callable[[], None]
    ) -> None:
        also()


def _no_rows(*_args: object, **_options: object) -> pa.Table:
    """The scorer of a card that the unit must not compute: no row, so the loop records the card as empty."""
    return pa.table({})


def _log_error(*, kind: str, severity: str, **_told: object) -> None:
    """The error sink of a unit: the kind only. The message of an error holds the text of its exception."""
    _log.warning("unit error", extra={"kind": kind, "severity": severity})


def _run_step(
    conn: duckdb.DuckDBPyConnection, entry: StepEntry, unit: Unit, collector: _Collector
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Run the registered step on the lake of the unit, and give the result rows and the count rows of its match
    as the span buffer of a run makes them (`card_rows.py`)."""
    unwanted = [card.step for card in entry.cards if card.step not in unit.cards]
    changes: dict[str, Any] = {_SCORER_FIELDS[card]: _no_rows for card in unwanted}
    step: Any = dataclasses.replace(cast("Any", entry.registered), writer=collector, **changes)
    cards = CardRowBuffer(rate_usd_per_hour=None, rate_table_date=RATE_TABLE_DATE)
    env = os.environ
    # A job has the code of the package and no installed `lakehouse` (spec D20). No result holds this version.
    resource = resource_attributes(resolve_platform(env), read_processor(env), service_version=__version__)
    install_providers("export", exporter=LakeSpanExporter(InMemorySink(), cards=cards), resource=resource)
    try:
        step(
            cast("WorkingCatalog", _UnitLake(conn)),
            run_id=_RUN_ID,
            caps=ResourceCaps(threads=1, arrow_cpus=1),
            now=utc_now,
            error=_log_error,
            control=UNBOUNDED,
        )
    finally:
        install_providers("off")
    refused = cards.take_refusals()
    if refused:
        raise RuntimeError(f"{len(refused)} card spans of the unit gave no row")
    cards.drain(conn, run_id=_RUN_ID)
    return (
        [row for row in history.read_table(conn, "ops_card_matches") if row["match_key"] == unit.match_key],
        [row for row in history.read_table(conn, "ops_card_counts") if row["match_key"] == unit.match_key],
    )


def _seconds(rows: Sequence[Mapping[str, Any]]) -> dict[PhaseName, float]:
    """The seconds of each phase, summed over the result rows of one or more cards."""
    return {phase: sum(float(row[f"{phase}_ms"]) for row in rows) / 1000 for phase in PHASES}


def _results(
    job: JobFile,
    entry: StepEntry,
    unit: Unit,
    attempt: int,
    collector: _Collector,
    match_rows: Sequence[Mapping[str, Any]],
    count_rows: Sequence[Mapping[str, Any]],
) -> list[tuple[ResultManifest, bytes | None]]:
    """The result of each card of the unit: its manifest, and the bytes of its rows when it has rows."""
    match = job.match(unit.match_key)
    by_card = {str(row["card"]): row for row in match_rows}
    tables = {card.step: card.output_table for card in entry.cards}
    # the seconds of a card that the unit must not compute go to the first card of the unit: its build served both
    unwanted = [by_card[card.step] for card in entry.cards if card.step not in unit.cards and card.step in by_card]
    processor = read_processor(os.environ)
    libraries = dict(part.split("==", 1) for part in ik.library_versions(ik.TRACKING_LIBRARIES).split(";"))
    peak = peak_rss_mb()
    results: list[tuple[ResultManifest, bytes | None]] = []
    for position, card in enumerate(unit.cards):
        row = by_card.get(card)
        outcome: Outcome = "no_visit"
        data: bytes | None = None
        rows = 0
        if row is not None:
            if row["outcome"] not in _OUTCOMES:
                raise RuntimeError(f"the step gave the outcome {row['outcome']!r} for {card}: a unit cannot have it")
            outcome = _OUTCOMES[str(row["outcome"])]
        if outcome == "rows":
            put = collector.puts.get(tables[card])
            if put is None:
                raise RuntimeError(f"the step wrote {card}, and the collector has no table of it")
            if unit.period is None and put.source_hash != match.keys[card]:
                # the key of the step itself, from the same lake as its rows: the last proof of a whole match
                raise MatchRefused(_refusal(job, unit.match_key, "source_hash", {card: str(put.source_hash)}))
            # the loop adds `match_key` for the bronze writer (spec R41); the coordinator's write adds it again
            table = put.data.drop_columns(["match_key"])
            data, rows = write_parquet_bytes(table), table.num_rows
        timed = [*([] if row is None else [row]), *(unwanted if position == 0 else [])]
        results.append(
            (
                ResultManifest(
                    key=match.keys[card],
                    code_id=job.code_id,
                    card=card,
                    match_key=unit.match_key,
                    unit=unit.name,
                    attempt=attempt,
                    job_id=job_id(),
                    outcome=outcome,
                    error_type=None if row is None or outcome != "raised" else row["error_type"],
                    rows=rows,
                    size=0 if data is None else len(data),
                    sha256=None if data is None else hashlib.sha256(data).hexdigest(),
                    counts=tuple(
                        CountEntry(kind=found["kind"], reason=str(found["reason"]), items=int(found["items"]))
                        for found in sorted(count_rows, key=lambda found: (str(found["kind"]), str(found["reason"])))
                        if found["card"] == card
                    ),
                    seconds=_seconds(timed),
                    peak_bytes=None if peak is None else round(peak * _MIB),
                    cpu_model=processor.name,
                    library_versions=libraries,
                ),
                data,
            )
        )
    return results


def _put(job: JobFile, out_dir: Path, path: str, data: bytes) -> None:
    """Write one file of a result under its final name, in the result root of the job."""
    file = result_file(job, out_dir, path)
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_bytes(data)


def run_unit(
    job: JobFile, unit: Unit, *, in_dir: Path, out_dir: Path, attempt: int, gate: MountGate | None = None
) -> None:
    """Compute one unit of the job, and write the result of each of its cards under `out_dir`: the rows file when
    the card has rows, then the manifest, which is last.

    It raises `MatchRefused` when the match must be refused: a file of the mount is not that of its manifest, or,
    in a whole-match unit, the key that the step gives with its rows is not the expected key."""
    match = job.match(unit.match_key)
    entry = entry_named(job.step)
    unknown = sorted(set(unit.cards) - {card.step for card in entry.cards})
    if unknown:
        raise ValueError(f"the step {entry.step} has no card {', '.join(unknown)}")
    job_id()  # a process with no job id stops before its work
    try:
        conn = open_lake(job, match, unit.period, in_dir=in_dir, gate=gate or _LOCAL_GATE)
    except InputChanged:
        raise MatchRefused(_refusal(job, unit.match_key, "input")) from None
    collector = _Collector()
    try:
        match_rows, count_rows = _run_step(conn, entry, unit, collector)
    finally:
        conn.close()
    results = _results(job, entry, unit, attempt, collector, match_rows, count_rows)
    for manifest, data in results:
        if data is not None:
            _put(job, out_dir, rows_path(manifest), data)
        _put(job, out_dir, manifest_path(manifest), manifest_bytes(manifest))
        _log.info(
            "unit result",
            extra={
                "match_key": unit.match_key,
                "unit": unit.name,
                "card": manifest.card,
                "attempt": attempt,
                "outcome": manifest.outcome,
                "error_type": manifest.error_type,
                "rows": manifest.rows,
                "seconds": round(sum(manifest.seconds.values()), 3),
                "peak_bytes": manifest.peak_bytes,
            },
        )
