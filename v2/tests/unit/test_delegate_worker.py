"""The predictions, the packing into jobs, and the worker of a job: its limits, its admission, its reads, its units
and its write check (delegation spec D8, D14; tests T12, T17, T38, T45; plan Task 8).
"""

from __future__ import annotations

import dataclasses
import hashlib
import importlib.util
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Collection, Mapping, Sequence
from importlib import metadata
from pathlib import Path
from typing import Any, Final, cast

import childkit
import duckdb
import pyarrow as pa
import pytest
from delegatekit import FolderStore, job_environment, stage_part
from driverkit import collected_lines
from pydantic import ValidationError

from lakehouse.bronze.arrow import write_parquet_bytes
from lakehouse.card_rows import CardRowBuffer
from lakehouse.compute import input_key as ik
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import (
    ComputeOutcome,
    GroupMember,
    GroupResult,
    MatchBronze,
    SkipReason,
    run_per_match_group,
)
from lakehouse.compute.control import UNBOUNDED
from lakehouse.compute.recorder import Visit
from lakehouse.delegate import predict, worker
from lakehouse.delegate import unit as unit_module
from lakehouse.delegate.bundle import LAYOUT_NUMBER, VIEWS_NAME, FileEntry
from lakehouse.delegate.bundle import MANIFEST_NAME as PART_MANIFEST
from lakehouse.delegate.bundle import manifest_bytes as part_manifest
from lakehouse.delegate.layout import bundle_prefix, result_prefix
from lakehouse.delegate.limits import (
    JOB_CORES,
    JOB_TARGET_SECONDS,
    JOB_TIMEOUT_FLOOR_SECONDS,
    KEY_CHECK_SHARE,
    MEMORY_RESERVE_BYTES,
    MOUNT_READ_SECONDS,
    MOUNT_READS,
    WRITE_CHECK_ROUNDS,
    WRITE_CHECK_WAIT_SECONDS,
)
from lakehouse.delegate.plan import Unit
from lakehouse.delegate.results import (
    MANIFEST_NAME,
    REFUSAL_NAME,
    ROWS_NAME,
    Refusal,
    ResultManifest,
    read_manifest,
    read_refusal,
    read_rows,
)
from lakehouse.delegate.steps import StepEntry
from lakehouse.delegate.unit import (
    JOB_ID_VARIABLE,
    InputChanged,
    JobFile,
    JobMatch,
    JobUnit,
    MatchRefused,
    entry_named,
    job_id,
    key_process,
    mount_read,
    open_lake,
    result_file,
    result_paths,
    run_unit,
    write_refusal,
)
from lakehouse.logging import record_to_payload
from lakehouse.platform_info import HF_JOBS, read_processor, resolve_platform
from lakehouse.runs.memory import peak_rss_mb

GIB = 2**30
MIB = 2**20


def _unit(match_key: int, period: int | None, rows: int, *, provider: str = "idsse") -> Unit:
    return Unit(match_key=match_key, provider=provider, period=period, cards=("pitch_control",), player_rows=rows)


@pytest.fixture
def plain(monkeypatch: pytest.MonkeyPatch) -> None:
    """Plain constants for the tests of the rules: 1 ms and 1,000 bytes for one player row, no base."""
    monkeypatch.setattr(predict, "SECONDS", {"idsse": (0.0, 0.001)})
    monkeypatch.setattr(predict, "PEAK_BYTES", {"idsse": (0.0, 1000.0)})


# --- the predictions (spec D14, plan decision 16) -------------------------------------------------------------------


# Run 3 (ADR-023): own player rows, measured seconds of the frame step, and measured peak in bytes. For each provider:
# the unit with the highest peak for its rows, the largest unit, and the smallest unit of the frame step; then the
# whole-match unit of `line_breaking` with the most rows, where run 3 had one.
RUN_3: Final[Mapping[str, Sequence[tuple[int, float | None, int]]]] = {
    "gradientsports": (
        (1_935_000, 545.9, 3_598_607_974),
        (2_335_000, 841.5, 3_590_953_370),
        (632_000, 173.4, 1_956_642_816),
        (4_300_000, None, 6_196_559_872),
    ),
    "idsse": (
        (1_726_000, 719.9, 2_816_265_421),
        (3_649_000, 1180.0, 4_643_933_389),
        (1_491_000, 666.4, 2_432_801_178),
        (3_649_000, None, 4_649_071_411),
    ),
    "skillcorner": (
        (442_000, 154.6, 1_732_247_552),
        (665_000, 253.1, 1_787_612_365),
        (172_000, 49.0, 1_377_094_861),
    ),
}
# The first eight key checks of a job, in run 3: their player rows together, and the memory of the job at that time.
RUN_3_KEY_CHECKS: Final = (4_060_000, 21_600_000_000)


def test_the_constants_are_those_of_run_3() -> None:
    """Plan Task 19 Step 7. The seconds are the middle of the measured units, and no unit is far from them. The peak
    is an upper bound: no unit of run 3 had more, and the bound is not loose for the frame step."""
    assert set(predict.SECONDS) == set(predict.PEAK_BYTES) == set(RUN_3)
    for provider, units in RUN_3.items():
        for rows, seconds, peak in units:
            unit = _unit(1, 1, rows, provider=provider)
            predicted = predict.unit_peak_bytes(unit)
            assert peak <= predicted, (provider, rows)
            if seconds is not None:
                assert predicted <= 1.35 * peak, (provider, rows)
                assert 0.75 <= seconds / predict.unit_seconds(unit) <= 1.35, (provider, rows)


def test_eight_key_checks_and_the_units_of_a_job_fit_in_its_memory() -> None:
    """A job has 32 GB, and the largest matches of run 3 come first in it. Eight key checks at one time are the full
    use of the cores: with the peak of a whole-match unit for each only four fit."""
    rows, measured = RUN_3_KEY_CHECKS
    check = Unit(match_key=1, provider="gradientsports", period=None, cards=(), player_rows=rows)
    free = 32_000_000_000 - MEMORY_RESERVE_BYTES
    assert measured <= 8 * predict.unit_peak_bytes(check) <= free
    # six of the largest period unit of the lake fit at one time, and eight of most of the others
    assert 6 * predict.unit_peak_bytes(_unit(1, 1, 2_340_000, provider="gradientsports")) <= free


@pytest.mark.usefixtures("plain")
def test_predictions_are_linear_in_the_player_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    assert predict.unit_seconds(_unit(1, None, 600_000)) == 600.0
    assert predict.unit_seconds(_unit(1, 2, 250_000)) == 250.0
    # the peak follows the own rows of the unit, for a period as for a whole match
    assert predict.unit_peak_bytes(_unit(1, None, 600_000)) == 600_000_000
    assert predict.unit_peak_bytes(_unit(1, 2, 250_000)) == 250_000_000
    # with a base
    monkeypatch.setattr(predict, "SECONDS", {"idsse": (10.0, 0.001)})
    monkeypatch.setattr(predict, "PEAK_BYTES", {"idsse": (500.0, 1000.0)})
    assert predict.unit_seconds(_unit(1, 2, 250_000)) == 260.0
    assert predict.unit_peak_bytes(_unit(1, 2, 250_000)) == 250_000_500
    # a peak is a whole number of bytes, rounded up: a unit never plans with less than its prediction
    monkeypatch.setattr(predict, "PEAK_BYTES", {"idsse": (500.5, 1000.0)})
    assert predict.unit_peak_bytes(_unit(1, None, 600_000)) == 600_000_501


def test_a_key_check_has_a_share_of_its_match(monkeypatch: pytest.MonkeyPatch) -> None:
    """A unit with no card is the key check of its match: it computes no card."""
    monkeypatch.setattr(predict, "SECONDS", {"idsse": (10.0, 0.001)})
    monkeypatch.setattr(predict, "PEAK_BYTES", {"idsse": (501.0, 1000.0)})
    check = Unit(match_key=1, provider="idsse", period=None, cards=(), player_rows=600_000)
    assert KEY_CHECK_SHARE == 0.5
    assert predict.unit_seconds(check) == 305.0
    assert predict.unit_peak_bytes(check) == 300_000_251  # 300,000,250.5, rounded up


def test_a_provider_with_no_constants_gets_the_largest(monkeypatch: pytest.MonkeyPatch) -> None:
    """A prediction is never the reason that a match is not planned: a provider that has no measured point gets the
    most careful constants."""
    monkeypatch.setattr(predict, "SECONDS", {"a": (1.0, 0.001), "b": (5.0, 0.0005)})
    monkeypatch.setattr(predict, "PEAK_BYTES", {"a": (0.0, 2000.0), "b": (100.0, 1000.0)})
    other = _unit(1, None, 1_000_000, provider="new")
    assert predict.unit_seconds(other) == 5.0 + 1000.0
    assert predict.unit_peak_bytes(other) == 100 + 2_000_000_000


@pytest.mark.usefixtures("plain")
def test_pack() -> None:
    """T17: the number of jobs is the predicted seconds divided by one job, rounded up, and at most `max_jobs`."""
    one_job = JOB_TARGET_SECONDS * JOB_CORES
    assert one_job == 7200
    units = [_unit(key, None, 1_800_000) for key in range(1, 11)]  # 10 units of 1,800 s: 2.5 jobs
    jobs = predict.pack(units, max_jobs=12)
    assert len(jobs) == 3
    assert sorted(unit.match_key for job in jobs for unit in job) == list(range(1, 11))  # every unit is in one job
    assert sorted(len(job) for job in jobs) == [3, 3, 4]
    assert len(predict.pack(units, max_jobs=2)) == 2
    assert len(predict.pack(units[:4], max_jobs=12)) == 1  # exactly one job of work
    assert len(predict.pack([*units[:4], _unit(99, None, 1)], max_jobs=12)) == 2  # a little more
    assert predict.pack([], max_jobs=12) == []
    # never more jobs than units
    long = [_unit(1, 1, 10_000_000), _unit(1, 2, 10_000_000)]
    two = predict.pack(long, max_jobs=12)
    assert [len(job) for job in two] == [1, 1]  # the units of one match can be in two jobs
    # the order of the input does not change the jobs
    mixed = [_unit(key, None, rows) for key, rows in ((1, 900_000), (2, 5_000_000), (3, 2_000_000), (4, 4_000_000))]
    assert predict.pack(mixed, max_jobs=12) == predict.pack(list(reversed(mixed)), max_jobs=12)
    # also for units with equal seconds: the smaller match key first, and the whole match before its periods
    assert predict.pack(units, max_jobs=12) == predict.pack(list(reversed(units)), max_jobs=12)
    equal = [_unit(2, 2, 1000), _unit(2, None, 1000), _unit(1, 2, 1000), _unit(2, 1, 1000), _unit(1, 1, 1000)]
    (one,) = predict.pack(equal, max_jobs=12)
    assert [(unit.match_key, unit.period) for unit in one] == [(1, 1), (1, 2), (2, None), (2, 1), (2, 2)]
    # the long units come first in a job, and the jobs have about the same work
    packed = predict.pack(mixed, max_jobs=12)
    assert len(packed) == 2
    for job in packed:
        seconds = [predict.unit_seconds(unit) for unit in job]
        assert seconds == sorted(seconds, reverse=True)
    assert sorted(sum(predict.unit_seconds(unit) for unit in job) for job in packed) == [5900.0, 6000.0]
    with pytest.raises(ValueError, match="max_jobs"):
        predict.pack(units, max_jobs=0)


@pytest.mark.usefixtures("plain")
def test_job_timeout() -> None:
    """Twice the predicted time plus 600 s, at least 1,200 s, at most the ceiling (spec D14)."""
    assert JOB_TIMEOUT_FLOOR_SECONDS == 1200
    # the predicted time of a job is its work on its cores, and not less than its longest unit
    eight = [_unit(key, None, 1_000_000) for key in range(8)]  # 8 units of 1,000 s on 8 cores: 1,000 s
    assert predict.job_timeout_seconds(eight, ceiling=7200) == 2 * 1000 + 600
    sixteen = [*eight, *eight]  # 16,000 s of work on 8 cores: 2,000 s
    assert predict.job_timeout_seconds(sixteen, ceiling=7200) == 2 * 2000 + 600
    one_long = [_unit(1, None, 1_500_000), _unit(2, None, 100_000)]  # the longest unit: 1,500 s
    assert predict.job_timeout_seconds(one_long, ceiling=7200) == 2 * 1500 + 600
    assert predict.job_timeout_seconds([_unit(1, None, 100_000)], ceiling=7200) == 1200  # at least
    assert predict.job_timeout_seconds(sixteen, ceiling=3600) == 3600  # at most
    assert predict.job_timeout_seconds([_unit(1, None, 250_500)], ceiling=7200) == 1200
    assert predict.job_timeout_seconds([_unit(1, None, 300_001)], ceiling=7200) == 1201  # rounded up
    # a job with one worker runs its units one after the other
    assert predict.job_timeout_seconds(eight[:3], ceiling=9000, workers=1) == 2 * 3000 + 600


# --- the limits of the job (spec D14, R15; plan decision 13) --------------------------------------------------------


def _cgroup_v2(root: Path, *, cpu: str = "800000 100000", memory: str = "34359738368") -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "cpu.max").write_text(cpu + "\n", encoding="ascii")
    (root / "memory.max").write_text(memory + "\n", encoding="ascii")
    return root


def _cgroup_v1(root: Path, *, quota: str = "800000", memory: str = "34359738368") -> Path:
    (root / "cpu").mkdir(parents=True)
    (root / "memory").mkdir(parents=True)
    (root / "cpu" / "cpu.cfs_quota_us").write_text(quota + "\n", encoding="ascii")
    (root / "cpu" / "cpu.cfs_period_us").write_text("100000\n", encoding="ascii")
    (root / "memory" / "memory.limit_in_bytes").write_text(memory + "\n", encoding="ascii")
    return root


def _no_cpu_count() -> int:
    raise AssertionError("the worker reads its cores from the cgroup, never from os.cpu_count (R15)")


def test_cgroup_limits(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T17: the CPU quota and the memory limit of the cgroup of the job, in both layouts."""
    monkeypatch.setattr(os, "cpu_count", _no_cpu_count)
    assert worker.cgroup_limits(_cgroup_v2(tmp_path / "v2")) == (8.0, 32 * GIB)
    assert worker.cgroup_limits(_cgroup_v1(tmp_path / "v1")) == (8.0, 32 * GIB)
    assert worker.cgroup_limits(_cgroup_v2(tmp_path / "half", cpu="150000 100000")) == (1.5, 32 * GIB)
    # no limit: a folder with no file, a CPU with no quota, a memory with no limit
    makers: tuple[tuple[str, Callable[[Path], object]], ...] = (
        ("none", lambda root: root.mkdir()),
        ("cpu", lambda root: _cgroup_v2(root, cpu="max 100000")),
        ("memory", lambda root: _cgroup_v2(root, memory="max")),
        ("old-cpu", lambda root: _cgroup_v1(root, quota="-1")),
        ("old-memory", lambda root: _cgroup_v1(root, memory="9223372036854771712")),
    )
    for name, make in makers:
        root = tmp_path / name
        make(root)
        with pytest.raises(worker.NoLimit, match=re.escape(str(root))):
            worker.cgroup_limits(root)


def test_cgroup_free_bytes(tmp_path: Path) -> None:
    """T17: the limit minus the use, and the use leaves out the file cache that the kernel can take back."""
    new = _cgroup_v2(tmp_path / "v2")
    with pytest.raises(worker.NoLimit, match="no memory limit or no memory use"):
        worker.cgroup_free_bytes(new)  # a limit, and no file of the use
    (new / "memory.current").write_text("6442450944\n", encoding="ascii")
    assert worker.cgroup_free_bytes(new) == 27917287424  # no memory.stat: the whole use counts (26 GiB free)
    (new / "memory.stat").write_text("anon 4294967296\ninactive_file 2147483648\nactive_file 1\n", encoding="ascii")
    assert worker.cgroup_free_bytes(new) == 30064771072  # 32 GiB - (6 GiB - 2 GiB) = 28 GiB
    old = _cgroup_v1(tmp_path / "v1")
    with pytest.raises(worker.NoLimit, match="no memory limit or no memory use"):
        worker.cgroup_free_bytes(old)
    (old / "memory" / "memory.usage_in_bytes").write_text("6442450944\n", encoding="ascii")
    assert worker.cgroup_free_bytes(old) == 27917287424
    (old / "memory" / "memory.stat").write_text(
        "inactive_file 5\ntotal_cache 9\ntotal_inactive_file 2147483648\n", encoding="ascii"
    )
    assert worker.cgroup_free_bytes(old) == 30064771072
    with pytest.raises(worker.NoLimit, match=re.escape(str(tmp_path / "gone"))):
        worker.cgroup_free_bytes(tmp_path / "gone")


def test_host_limits(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Plan decision 13: the two options of a test host take the place of the cgroup."""
    monkeypatch.setattr(os, "cpu_count", _no_cpu_count)
    gone = tmp_path / "gone"
    assert worker.host_limits(2.0, 8 * GIB, root=gone) == (2.0, 8 * GIB)  # it reads no cgroup file
    assert worker.host_limits(None, None, root=_cgroup_v2(tmp_path / "v2")) == (8.0, 32 * GIB)
    with pytest.raises(worker.NoLimit, match=re.escape(str(gone))):
        worker.host_limits(None, None, root=gone)
    for cores, memory in ((2.0, None), (None, 8 * GIB)):
        with pytest.raises(ValueError, match="both"):
            worker.host_limits(cores, memory, root=gone)
    for cores, memory in ((0.0, 8 * GIB), (2.0, 0)):
        with pytest.raises(ValueError, match="above zero"):
            worker.host_limits(cores, memory, root=gone)


# --- the admission (spec D14 in revision 8) -------------------------------------------------------------------------


def test_admission() -> None:
    """T17: the longest waiting unit starts when a core is free, when the predicted peaks fit under the limit minus
    the reserve, and when that much memory is free."""
    assert MEMORY_RESERVE_BYTES == 4 * GIB
    first, second, third = _unit(1, 1, 100), _unit(1, 2, 100), _unit(2, None, 100)
    peaks = {first: 6 * GIB, second: 6 * GIB, third: 10 * GIB}

    def admit(
        waiting: list[Unit], running: list[Unit], *, cores: float = 8.0, memory: int = 32 * GIB, free: int = 32 * GIB
    ) -> Unit | None:
        return worker.admit(waiting, running, cores=cores, memory=memory, free=free, peak=peaks.__getitem__)

    assert admit([second, third], [first]) is second  # the longest waiting unit is the first of the list
    assert admit([], [first]) is None
    # no free core
    assert admit([second], [first], cores=1.0) is None
    assert admit([second], [first], cores=1.5) is None
    assert admit([second], [first], cores=2.0) is second
    # the predicted peaks of the running units and of the unit against the limit minus the reserve
    assert admit([second], [first], memory=16 * GIB) is second  # 12 GiB of peaks, 12 GiB to use
    assert admit([second], [first], memory=16 * GIB - 1) is None
    assert admit([third], [first, second], memory=26 * GIB) is third  # 22 GiB of peaks, 22 GiB to use
    assert admit([third], [first, second], memory=26 * GIB - 1) is None
    # the free memory against the peak of the unit
    assert admit([second], [first], free=6 * GIB) is second
    assert admit([second], [first], free=6 * GIB - 1) is None
    # the order is kept: a unit that does not fit is not passed by a smaller one
    assert admit([third, second], [first], free=8 * GIB) is None
    # a key process counts like a unit with the peak of its match: it is a whole-match unit in `running`
    assert admit([second], [third], memory=20 * GIB) is second  # 10 + 6 = 16 GiB of peaks, 16 GiB to use
    assert admit([second], [third], memory=20 * GIB - 1) is None
    # nothing runs: the longest waiting unit starts whatever the two memory rules say, also with less than one core
    assert admit([third, second], [], memory=8 * GIB, free=1) is third
    assert admit([third], [], cores=0.5) is third


# --- a staged match and a step for the tests of a unit --------------------------------------------------------------

CODE = "code-1"
MATCH = 7
ADDRESS = "a" * 64
STEP = "pitch_control+shape_graphs"
RUN_PART = "in/fanouts/run-1/pitch_control-shape_graphs/"
KEYS = {"pitch_control": "1" * 16, "shape_graphs": "2" * 16}
BOTH = ("pitch_control", "shape_graphs")
JOB = "job-7"
MARKER = "value-that-no-log-may-hold"
FRAMES = pa.schema([("canonical_match_key", pa.int64()), ("period", pa.int32()), ("frame", pa.int32())])
PITCH = GroupMember(
    "pitch_control", "pitch_control_values", pa.schema([("period", pa.int32()), ("value", pa.float64())])
)
SHAPE = GroupMember("shape_graphs", "shape_graph_labels", pa.schema([("period", pa.int32()), ("label", pa.string())]))


def _pitch(frames: pa.Table) -> pa.Table:
    values = [frame / 2 for frame in cast("list[int]", frames["frame"].to_pylist())]
    return pa.table({"period": frames["period"], "value": pa.array(values, pa.float64())})


def _shape(frames: pa.Table) -> pa.Table:
    labels = [f"s{frame}" for frame in cast("list[int]", frames["frame"].to_pylist())]
    return pa.table({"period": frames["period"], "label": pa.array(labels, pa.string())})


def _never(frames: pa.Table) -> pa.Table:
    raise AssertionError("the scorer of a card that the unit must not compute was called")


@dataclasses.dataclass(frozen=True)
class _FrameGroup:
    """A step group with the three public fields that a unit replaces, as `TrackingFrameMetrics` has them. Its loop
    is the loop of a real step group."""

    pitch_scorer: Callable[..., pa.Table] = _pitch
    shape_scorer: Callable[..., pa.Table] = _shape
    writer: Any = None
    source_hashes: tuple[str, str] = (KEYS["pitch_control"], KEYS["shape_graphs"])
    shared_seconds: float = 0.0  # the time of the check and of the frame build, each

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: Any = UNBOUNDED
    ) -> tuple[ComputeOutcome, ...]:
        conn = cat.conn
        assert caps.threads == 1
        matches = conn.execute("SELECT DISTINCT canonical_match_key FROM lake.main.frames").fetchall()

        def produce(row: Any, match_key: int, visit: Visit) -> dict[str, GroupResult]:
            with visit.phase("check", PITCH.step, SHAPE.step):
                time.sleep(self.shared_seconds)
            with visit.phase("build", PITCH.step, SHAPE.step):
                conn.execute("SELECT 1").fetchall()  # ends the result that the visibility read of the loop left
                frames = conn.sql("SELECT period, frame FROM lake.main.frames ORDER BY period, frame").to_arrow_table()
                time.sleep(self.shared_seconds)
            visit.count(PITCH.step, "input", "", frames.num_rows)
            visit.count(SHAPE.step, "excluded", "no ball", 2)
            visit.count(SHAPE.step, "excluded", "a keeper", 1)
            results: dict[str, GroupResult] = {}
            scorers = ((PITCH, self.pitch_scorer), (SHAPE, self.shape_scorer))
            for (member, scorer), source_hash in zip(scorers, self.source_hashes, strict=True):
                try:
                    with visit.phase("score", member.step):
                        table = scorer(frames)
                except Exception as exc:  # noqa: BLE001 - as a step group takes the error of one scorer
                    results[member.step] = exc
                    continue
                results[member.step] = (
                    SkipReason.EMPTY if table.num_rows == 0 else MatchBronze(data=table, source_hash=source_hash)
                )
            return results

        return run_per_match_group(
            cat,
            step=STEP,
            members=(PITCH, SHAPE),
            matches=matches,
            match_key_of=lambda row: int(row[0]),
            produce=produce,
            run_id=run_id,
            now=now,
            error=error,
            writer=self.writer,
            control=control,
        )


def _use(
    monkeypatch: pytest.MonkeyPatch,
    group: _FrameGroup | None = None,
    card_keys: Callable[[Mapping[str, str]], dict[str, str]] | None = None,
) -> None:
    """Give the unit code the step group of the tests in place of the registered step, and a job id."""
    entry = StepEntry(
        step=STEP,
        cards=(PITCH, SHAPE),
        discovery_sql="",
        reads=(),
        kept_reads=(),
        registered=cast("Any", group or _FrameGroup()),
        card_keys=card_keys or (lambda _hashes: dict(KEYS)),
    )

    def named(step: str) -> StepEntry:
        assert step == STEP
        return entry

    monkeypatch.setattr(unit_module, "entry_named", named)
    monkeypatch.setenv(JOB_ID_VARIABLE, JOB)


def _staged(path: str, table: str, data: bytes, rows: int = 0, *, period: int | None = None) -> tuple[FileEntry, bytes]:
    by_period = "/frames/" in path
    return FileEntry(path, table, period, by_period, rows, len(data), hashlib.sha256(data).hexdigest()), data


def _mount(
    root: Path, frames: Mapping[int, int] | None = None, *, views: bool = True, null_frames: int = 0
) -> FolderStore:
    """A store with one staged match: a table `frames` that is cut by period (period -> number of frames), and a run
    part with the two tables of the visibility read of the loop. `<root>/in` is the mount of a job. `null_frames` is
    the number of frames with no period, which are in the null file of the table."""
    store = FolderStore(root)
    stored: list[tuple[FileEntry, bytes]] = []
    for period, count in ({1: 3, 2: 2} if frames is None else frames).items():
        rows = pa.table(
            {"canonical_match_key": [MATCH] * count, "period": [period] * count, "frame": list(range(count))},
            schema=FRAMES,
        )
        stored.append(
            _staged(f"tables/frames/p{period}.parquet", "frames", write_parquet_bytes(rows), count, period=period)
        )
    no_period = pa.table(
        {
            "canonical_match_key": [MATCH] * null_frames,
            "period": pa.array([None] * null_frames, pa.int32()),
            "frame": list(range(null_frames)),
        },
        schema=FRAMES,
    )
    stored.append(_staged("tables/frames/null.parquet", "frames", write_parquet_bytes(no_period), null_frames))
    stage_part(store, bundle_prefix(MATCH, ADDRESS), stored)
    matches = pa.table({"match_key": pa.array([MATCH, 8], pa.int64()), "visibility": ["private", "public"]})
    pointers = pa.table(
        {
            "entity": ["match"],
            "canonical_key": pa.array([MATCH], pa.int64()),
            "record_key": pa.array([70], pa.int64()),
        }
    )
    run = [
        _staged("tables/ops_matches.parquet", "ops_matches", write_parquet_bytes(matches), 2),
        _staged("tables/ops_canonical_pointers.parquet", "ops_canonical_pointers", write_parquet_bytes(pointers), 1),
        # a file of another match of the fan-out: a unit of the match 7 never reads it (the file is not there)
        FileEntry("matches/8/actions.parquet", "frames", None, False, 9, 9, "0" * 64),
    ]
    if views:
        run.append(_staged(VIEWS_NAME, "", json.dumps({"layout": LAYOUT_NUMBER, "views": []}).encode()))
    for entry in run:
        if isinstance(entry, tuple):
            store.put(RUN_PART + entry[0].path, entry[1])
    store.put(RUN_PART + PART_MANIFEST, part_manifest([e[0] if isinstance(e, tuple) else e for e in run]))
    return store


def _job_unit(
    period: int | None = None, cards: tuple[str, ...] = BOTH, attempt: int = 1, match: int = MATCH
) -> JobUnit:
    return JobUnit(match_key=match, period=period, cards=cards, player_rows=1000, attempt=attempt)


def _job_match(match_key: int = MATCH, keys: Mapping[str, str] = KEYS, rows: int = 2000) -> JobMatch:
    return JobMatch(match_key=match_key, provider="idsse", address=ADDRESS, player_rows=rows, keys=keys)


def _job(*units: JobUnit, matches: Sequence[JobMatch] | None = None, **changes: Any) -> JobFile:
    fields: dict[str, Any] = {
        "code_id": CODE,
        "step": STEP,
        "time_zone": "UTC",
        "run_part": RUN_PART,
        "result_root": "out/results/",
        "matches": tuple(matches) if matches is not None else (_job_match(),),
        "units": units or (_job_unit(),),
    }
    return JobFile(**{**fields, **changes})


def _folder(card: str, unit: str = "match", attempt: int = 1, match: int = MATCH, key: str | None = None) -> str:
    return result_prefix(CODE, card, match, KEYS[card] if key is None else key, unit, attempt)


def _run(root: Path, job: JobFile, unit: JobUnit | None = None) -> None:
    chosen = job.units[0] if unit is None else unit
    run_unit(job, job.unit_of(chosen), in_dir=root / "in", out_dir=root / "out", attempt=chosen.attempt)


def _result(store: FolderStore, card: str, unit: str = "match", attempt: int = 1) -> ResultManifest:
    return read_manifest(store, _folder(card, unit, attempt) + MANIFEST_NAME)


def _written(root: Path) -> list[str]:
    out = root / "out"
    return sorted(file.relative_to(root).as_posix() for file in out.rglob("*") if file.is_file())


# --- the job file ---------------------------------------------------------------------------------------------------


def test_job_file_is_a_frozen_record_that_goes_to_bytes_and_back() -> None:
    job = _job(
        _job_unit(1, ("shape_graphs",), attempt=2),
        _job_unit(2),
        _job_unit(None, ("pitch_control",), match=8),
        matches=(_job_match(), _job_match(8, {"pitch_control": "3" * 16}, rows=500)),
        max_workers=1,
        time_zone="America/Argentina/Buenos_Aires",
        result_root="out/proofs/proof-1/",
    )
    assert JobFile.model_validate_json(job.model_dump_json().encode()) == job
    with pytest.raises(ValidationError, match="frozen"):
        job.code_id = "other"  # type: ignore[misc]
    with pytest.raises(ValidationError, match="frozen"):
        job.units[0].attempt = 9  # type: ignore[misc]
    assert job.match(8).keys == {"pitch_control": "3" * 16}
    with pytest.raises(KeyError, match="9"):
        job.match(9)
    assert job.unit_of(job.units[0]) == Unit(MATCH, "idsse", 1, ("shape_graphs",), 1000)
    assert job.unit_of(job.units[2]) == Unit(8, "idsse", None, ("pitch_control",), 1000)
    assert job.units_of(MATCH) == job.units[:2] and job.units_of(8) == job.units[2:] and job.units_of(9) == ()
    assert _job().max_workers is None
    # a job file holds no name of a secret (spec D11)
    assert not {name for name in JobFile.model_fields if "token" in name or "secret" in name}


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        (lambda: {"units": ()}, "units"),
        (lambda: {"units": (_job_unit(match=9),)}, "names the match 9"),
        (lambda: {"units": (_job_unit(cards=()),)}, "cards"),
        (lambda: {"units": (_job_unit(cards=("line_breaking",)),)}, "no expected key for line_breaking"),
        (lambda: {"units": (_job_unit(1), _job_unit(1, ("pitch_control",)))}, "twice"),
        (lambda: {"units": (_job_unit(), _job_unit())}, "twice"),
        (lambda: {"units": (_job_unit(attempt=0),)}, "attempt"),
        (lambda: {"units": (_job_unit().model_copy(update={"player_rows": -1}).model_dump(),)}, "player_rows"),
        (lambda: {"matches": (_job_match(), _job_match())}, "a match is in the job file twice"),
        (lambda: {"matches": (_job_match().model_copy(update={"player_rows": -1}).model_dump(),)}, "player_rows"),
        (lambda: {"max_workers": 0}, "max_workers"),
        (lambda: {"time_zone": "UTC'; DROP TABLE x; --"}, "time_zone"),
        (lambda: {"time_zone": ""}, "time_zone"),
        (lambda: {"run_part": "fanouts/run-1/step/"}, "run_part"),
        (lambda: {"run_part": "in/fanouts/run-1/step"}, "run_part"),
        (lambda: {"run_part": "in/fanouts/../code/"}, "run_part"),
        (lambda: {"run_part": "out/results/"}, "run_part"),
        (lambda: {"result_root": "in/results/"}, "result_root"),
        (lambda: {"result_root": "out/"}, "result_root"),
        (lambda: {"result_root": "out/results/../../"}, "result_root"),
        (lambda: {"token": "x"}, "token"),
    ],
)
def test_job_file_rules(changes: Callable[[], dict[str, Any]], message: str) -> None:
    with pytest.raises(ValidationError, match=message):
        _job(**changes())


def test_job_id(monkeypatch: pytest.MonkeyPatch) -> None:
    """A result names its job by the variable that HF Jobs sets, and a process with no id stops."""
    assert JOB_ID_VARIABLE == "HF_JOB_ID"
    assert resolve_platform({JOB_ID_VARIABLE: "x"}).platform == HF_JOBS  # the name that the run reads too
    monkeypatch.setenv(JOB_ID_VARIABLE, "job-1")
    assert job_id() == "job-1"
    assert job_id({JOB_ID_VARIABLE: "job-2"}) == "job-2"
    for env in ({}, {JOB_ID_VARIABLE: ""}):
        with pytest.raises(LookupError, match=JOB_ID_VARIABLE):
            job_id(env)
    monkeypatch.delenv(JOB_ID_VARIABLE)
    with pytest.raises(LookupError, match=JOB_ID_VARIABLE):
        job_id()


def test_entry_named() -> None:
    """The job file names a step as its spans do, and the worker takes the step object of the registry."""
    frames = entry_named(STEP)
    assert frames.registered is ts.TRACKING_FRAME_METRICS and [card.step for card in frames.cards] == list(BOTH)
    assert entry_named("line_breaking").registered is ts.LINE_BREAKING
    with pytest.raises(LookupError, match="spadl_actions_idsse"):
        entry_named("spadl_actions_idsse")
    # the scorer field of each card that a unit can leave out is a field of the step group
    fields = {field.name for field in dataclasses.fields(ts.TrackingFrameMetrics)}
    assert set(unit_module._SCORER_FIELDS) == set(BOTH)  # pyright: ignore[reportPrivateUsage]
    assert set(unit_module._SCORER_FIELDS.values()) <= fields  # pyright: ignore[reportPrivateUsage]
    assert "writer" in fields and "writer" in {field.name for field in dataclasses.fields(ts.LineBreaking)}


# --- the reads of the mount (spec D14, R26) -------------------------------------------------------------------------


def test_mount_reads(tmp_path: Path) -> None:
    """T38: at most 4 reads are inside the read at one time, and a read has a time limit."""
    assert (MOUNT_READS, MOUNT_READ_SECONDS) == (4, 300)
    gate = threading.BoundedSemaphore(MOUNT_READS)
    lock = threading.Lock()
    four_inside = threading.Event()
    inside: list[int] = [0, 0]  # now, and the most

    def read(path: Path) -> bytes:
        with lock:
            inside[0] += 1
            inside[1] = max(inside)
            if inside[0] == MOUNT_READS:
                four_inside.set()
        assert four_inside.wait(10)  # the first four wait here for each other
        time.sleep(0.1)  # a fifth reader that the gate lets in comes in this time
        with lock:
            inside[0] -= 1
        return path.name.encode()

    found: list[bytes] = []

    def one_read(name: str) -> None:
        found.append(mount_read(tmp_path / name, gate=gate, read=read))

    readers = [threading.Thread(target=one_read, args=(f"f{number}",)) for number in range(6)]
    for reader in readers:
        reader.start()
    for reader in readers:
        reader.join(20)
    assert sorted(found) == [b"f0", b"f1", b"f2", b"f3", b"f4", b"f5"]
    assert inside == [0, MOUNT_READS]

    # with no `read`, the bytes of the file
    (tmp_path / "file").write_bytes(b"\x00\x01whole")
    assert mount_read(tmp_path / "file", gate=gate) == b"\x00\x01whole"
    # an error of the read leaves as it is, and the gate is free again
    with pytest.raises(FileNotFoundError):
        mount_read(tmp_path / "gone", gate=gate)

    # a read that takes longer than its limit
    release = threading.Event()

    def hang(path: Path) -> bytes:
        release.wait(10)
        return b""

    try:
        with pytest.raises(TimeoutError, match=r"the read of file took longer than 0\.05 s"):
            mount_read(tmp_path / "file", gate=gate, seconds=0.05, read=hang)
    finally:
        release.set()
    # each of the calls above gave its place back
    for _ in range(MOUNT_READS):
        assert gate.acquire(blocking=False)
    # with no free place in the limit, the call ends too, and it reads nothing
    with pytest.raises(TimeoutError, match=r"no read of the mount was free in 0\.05 s for file"):
        mount_read(tmp_path / "file", gate=gate, seconds=0.05, read=_never_read)
    for _ in range(MOUNT_READS):
        gate.release()


def _never_read(path: Path) -> bytes:
    raise AssertionError("a read with no place in the gate")


def _count(conn: duckdb.DuckDBPyConnection, where: str = "true") -> int:
    row = conn.execute(f"SELECT count(*) FROM lake.main.frames WHERE {where}").fetchone()  # noqa: S608 - text of the test
    assert row is not None
    return int(row[0])


def test_open_lake(tmp_path: Path) -> None:
    """The lake of a unit: the stored part of its match and the run part, with the time zone of the job file and
    one thread. A period unit holds the rows of its period."""
    _mount(tmp_path)
    in_dir = tmp_path / "in"
    gate = threading.BoundedSemaphore(MOUNT_READS)
    job = _job(time_zone="Asia/Tokyo")
    match = job.match(MATCH)
    conn = open_lake(job, match, None, in_dir=in_dir, gate=gate)
    try:
        assert _count(conn) == 5
        assert conn.execute("SELECT current_setting('TimeZone'), current_setting('threads')").fetchone() == (
            "Asia/Tokyo",
            1,
        )
        assert conn.execute("SELECT match_key FROM lake.main.ops_matches ORDER BY 1").fetchall() == [(7,), (8,)]
        assert conn.execute("SELECT record_key FROM lake.main.ops_canonical_pointers").fetchall() == [(70,)]
    finally:
        conn.close()
    for period, rows in ((1, 3), (2, 2), (3, 0)):
        conn = open_lake(job, match, period, in_dir=in_dir, gate=gate)
        try:
            assert (_count(conn), _count(conn, f"period = {period}")) == (rows, rows)
        finally:
            conn.close()
    for _ in range(MOUNT_READS):  # every read gave its place back
        assert gate.acquire(blocking=False)


def test_open_lake_draws_no_progress_bar(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The log of a job has one JSON object in each line. DuckDB draws the progress of a query of more than two
    seconds when its process has no program file, and a child process of the worker has none."""
    _mount(tmp_path)
    connect = duckdb.connect

    def in_a_child() -> duckdb.DuckDBPyConnection:
        conn = connect()
        conn.execute("SET enable_progress_bar = true")
        return conn

    monkeypatch.setattr("duckdb.connect", in_a_child)
    job = _job()
    conn = open_lake(job, job.match(MATCH), None, in_dir=tmp_path / "in", gate=threading.BoundedSemaphore(1))
    try:
        assert conn.execute("SELECT current_setting('enable_progress_bar')").fetchone() == (False,)
    finally:
        conn.close()


def test_a_period_unit_has_no_row_of_the_null_file(tmp_path: Path) -> None:
    """Spec R40: a period unit has no row with a null period. A period with no file of its own gets the columns of
    the null file, and none of its rows."""
    _mount(tmp_path, null_frames=4)
    gate = threading.BoundedSemaphore(MOUNT_READS)
    job = _job()
    for period, rows in ((None, 9), (1, 3), (3, 0)):
        conn = open_lake(job, job.match(MATCH), period, in_dir=tmp_path / "in", gate=gate)
        try:
            assert _count(conn) == rows, period
            assert [name for name, *_rest in conn.execute("SELECT * FROM lake.main.frames LIMIT 0").description] == [
                "canonical_match_key",
                "period",
                "frame",
            ]
        finally:
            conn.close()


def _closed(conn: duckdb.DuckDBPyConnection) -> bool:
    try:
        conn.execute("SELECT 1")
    except duckdb.ConnectionException:
        return True
    return False


def test_a_lake_that_cannot_be_loaded_leaves_no_connection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _mount(tmp_path)
    made: list[duckdb.DuckDBPyConnection] = []

    def broken(conn: duckdb.DuckDBPyConnection, *_arguments: object, **_options: object) -> None:
        made.append(conn)
        raise RuntimeError("no load")

    monkeypatch.setattr(unit_module, "load_lake", broken)
    job = _job()
    try:
        with pytest.raises(RuntimeError, match="no load"):
            open_lake(job, job.match(MATCH), None, in_dir=tmp_path / "in", gate=threading.BoundedSemaphore(MOUNT_READS))
        assert [_closed(conn) for conn in made] == [True]
    finally:
        for conn in made:
            conn.close()


def test_a_unit_and_a_key_check_close_their_lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _mount(tmp_path)
    _use(monkeypatch)
    made: list[duckdb.DuckDBPyConnection] = []
    real = unit_module.open_lake

    def kept(*arguments: Any, **options: Any) -> duckdb.DuckDBPyConnection:
        made.append(real(*arguments, **options))
        return made[-1]

    monkeypatch.setattr(unit_module, "open_lake", kept)
    try:
        _run(tmp_path, _job())
        assert key_process(_job(), MATCH, in_dir=tmp_path / "in") == KEYS
        assert [_closed(conn) for conn in made] == [True, True]
    finally:
        for conn in made:
            conn.close()


def test_a_process_with_no_job_id_stops_before_its_work(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A result names its job. A unit and a key check with no job id read no file of the mount."""
    _mount(tmp_path)
    _use(monkeypatch)
    monkeypatch.delenv(JOB_ID_VARIABLE)
    opened: list[int] = []

    def no_lake(_job_file: JobFile, match: JobMatch, *_arguments: object, **_options: object) -> Any:
        opened.append(match.match_key)
        raise AssertionError("a process with no job id opened the lake")

    monkeypatch.setattr(unit_module, "open_lake", no_lake)
    job = _job()
    with pytest.raises(LookupError, match=JOB_ID_VARIABLE):
        _run(tmp_path, job)
    with pytest.raises(LookupError, match=JOB_ID_VARIABLE):
        key_process(job, MATCH, in_dir=tmp_path / "in")
    assert opened == []


def _change(file: Path) -> None:
    data = bytearray(file.read_bytes())
    data[len(data) // 2] ^= 0x01
    file.write_bytes(bytes(data))


def test_open_lake_checks_each_file(tmp_path: Path) -> None:
    """T38: a read whose bytes have another SHA-256 than the manifest raises, in each process that loads the file."""
    _mount(tmp_path)
    in_dir = tmp_path / "in"
    gate = threading.BoundedSemaphore(MOUNT_READS)
    job = _job()
    match = job.match(MATCH)
    stored = in_dir.joinpath(*bundle_prefix(MATCH, ADDRESS).removeprefix("in/").split("/"))
    first = stored / "tables" / "frames" / "p1.parquet"
    good = first.read_bytes()
    _change(first)
    assert len(first.read_bytes()) == len(good)
    with pytest.raises(InputChanged):
        open_lake(job, match, None, in_dir=in_dir, gate=gate)
    with pytest.raises(InputChanged):
        open_lake(job, match, 1, in_dir=in_dir, gate=gate)
    open_lake(job, match, 2, in_dir=in_dir, gate=gate).close()  # a unit of period 2 does not load the file
    first.write_bytes(good + b"\x00")  # one byte more
    with pytest.raises(InputChanged):
        open_lake(job, match, None, in_dir=in_dir, gate=gate)
    first.write_bytes(good)
    open_lake(job, match, None, in_dir=in_dir, gate=gate).close()
    # a manifest that cannot be read, in each of the two parts
    run = in_dir.joinpath(*RUN_PART.removeprefix("in/").split("/"))
    for manifest in (stored / PART_MANIFEST, run / PART_MANIFEST):
        kept = manifest.read_bytes()
        manifest.write_bytes(kept[:-9])
        with pytest.raises(InputChanged):
            open_lake(job, match, None, in_dir=in_dir, gate=gate)
        manifest.write_bytes(kept)
    # a file that is not there is no changed input: the error of the read leaves
    first.unlink()
    with pytest.raises(FileNotFoundError):
        open_lake(job, match, None, in_dir=in_dir, gate=gate)
    for _ in range(MOUNT_READS):
        assert gate.acquire(blocking=False)


def test_open_lake_needs_the_view_file(tmp_path: Path) -> None:
    _mount(tmp_path, views=False)
    job = _job()
    with pytest.raises(InputChanged, match="view file"):
        open_lake(job, job.match(MATCH), None, in_dir=tmp_path / "in", gate=threading.BoundedSemaphore(1))


# --- the key check of a match (spec D8) -----------------------------------------------------------------------------


def test_key_process(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _mount(tmp_path)
    in_dir = tmp_path / "in"
    _use(monkeypatch)
    # equal keys: the key of each card that the coordinator expects one for
    assert key_process(_job(), MATCH, in_dir=in_dir) == KEYS
    only = {"shape_graphs": KEYS["shape_graphs"]}
    one_card = _job(_job_unit(cards=("shape_graphs",)), matches=(_job_match(keys=only),))
    assert key_process(one_card, MATCH, in_dir=in_dir) == only
    # another key of one card
    expected = {**KEYS, "pitch_control": "9" * 16}
    refusal = key_process(_job(matches=(_job_match(keys=expected),)), MATCH, in_dir=in_dir)
    assert refusal == Refusal(
        code_id=CODE, match_key=MATCH, job_id=JOB, reason="key", keys={"pitch_control": KEYS["pitch_control"]}
    )
    # a file with other bytes than its manifest names
    _change(in_dir.joinpath(*RUN_PART.removeprefix("in/").split("/")) / "tables" / "ops_matches.parquet")
    assert key_process(_job(), MATCH, in_dir=in_dir) == Refusal(
        code_id=CODE, match_key=MATCH, job_id=JOB, reason="input", keys={}
    )


def test_key_check_tells_its_time_and_its_peak(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """U25: the key check counts in the admission of a job like a whole match, so its log line has what the constants
    of the prediction need: the seconds from the first read of the mount to the keys, and the peak of its process."""
    _mount(tmp_path)
    _use(monkeypatch)
    now = iter((100.0, 112.3456))
    monkeypatch.setattr(unit_module, "_clock", lambda: next(now))
    monkeypatch.setattr(unit_module, "peak_rss_mb", lambda: 1536.5)
    with collected_lines("lakehouse.delegate.worker") as lines:
        assert key_process(_job(), MATCH, in_dir=tmp_path / "in") == KEYS
    told = [vars(line) for line in lines if line.getMessage() == "key check"]
    assert [(line["match_key"], line["seconds"], line["peak_bytes"]) for line in told] == [
        (MATCH, 12.346, 1_611_137_024)
    ]


@pytest.mark.parametrize("peak", [None, 10.0])
def test_key_check_on_a_host_with_no_peak(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, peak: float | None) -> None:
    """Windows gives no peak: the line says that it is not known, and no zero."""
    _mount(tmp_path)
    _use(monkeypatch)
    monkeypatch.setattr(unit_module, "peak_rss_mb", lambda: peak)
    with collected_lines("lakehouse.delegate.worker") as lines:
        key_process(_job(), MATCH, in_dir=tmp_path / "in")
    told = [vars(line)["peak_bytes"] for line in lines if line.getMessage() == "key check"]
    assert told == [None if peak is None else 10 * 2**20]


def test_key_process_reads_the_keys_of_the_step(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The key check gives the key functions of the step the read hashes of the lake that it made, with the record
    keys of the match."""
    _mount(tmp_path)
    seen: list[tuple[str, int, str, tuple[int, ...], int]] = []

    def hashes(
        conn: Any, entry: StepEntry, match_key: int, provider: str, record_keys: tuple[int, ...]
    ) -> dict[str, str]:
        seen.append((entry.step, match_key, provider, record_keys, _count(conn)))
        return {"read": "hash"}

    def keys(found: Mapping[str, str]) -> dict[str, str]:
        assert found == {"read": "hash"}
        return dict(KEYS)

    _use(monkeypatch, card_keys=keys)
    monkeypatch.setattr(unit_module, "read_hashes", hashes)
    assert key_process(_job(), MATCH, in_dir=tmp_path / "in") == KEYS
    assert seen == [(STEP, MATCH, "idsse", (MATCH, 70), 5)]  # the whole match, with its record keys


def test_write_refusal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A refusal is in the attempt folder of each card of each unit of its match in the job, where the coordinator
    waits for a result."""
    monkeypatch.setenv(JOB_ID_VARIABLE, JOB)
    store = FolderStore(tmp_path)
    job = _job(
        _job_unit(1, attempt=2),
        _job_unit(2, ("shape_graphs",)),
        _job_unit(None, ("pitch_control",), match=8),
        matches=(_job_match(), _job_match(8, {"pitch_control": "3" * 16})),
    )
    refusal = Refusal(code_id=CODE, match_key=MATCH, job_id=JOB, reason="key", keys={"shape_graphs": "4" * 16})
    expected = [
        folder + REFUSAL_NAME
        for folder in (
            _folder("pitch_control", "p1", 2),
            _folder("shape_graphs", "p1", 2),
            _folder("shape_graphs", "p2"),
        )
    ]
    assert write_refusal(job, refusal, out_dir=tmp_path / "out") == tuple(expected)
    assert _written(tmp_path) == sorted(expected)
    assert [read_refusal(store, path) for path in expected] == [refusal] * 3
    # under the result root of the job
    proof = job.model_copy(update={"result_root": "out/proofs/proof-1/"})
    assert write_refusal(proof, refusal, out_dir=tmp_path / "other") == tuple(expected)
    files = sorted(file.relative_to(tmp_path / "other").as_posix() for file in (tmp_path / "other").rglob("*.json"))
    assert files == sorted(path.replace("out/results/", "proofs/proof-1/") for path in expected)
    # a match with no unit in the job
    assert write_refusal(job, refusal.model_copy(update={"match_key": 8}), out_dir=tmp_path / "eight") == (
        result_prefix(CODE, "pitch_control", 8, "3" * 16, "match", 1) + REFUSAL_NAME,
    )


def test_result_paths_and_files(tmp_path: Path) -> None:
    job = _job(_job_unit(2, attempt=3), result_root="out/proofs/proof-1/")
    assert result_paths(job, job.units[0], MANIFEST_NAME) == (
        _folder("pitch_control", "p2", 3) + MANIFEST_NAME,
        _folder("shape_graphs", "p2", 3) + MANIFEST_NAME,
    )
    path = _folder("pitch_control", "p2", 3) + ROWS_NAME
    assert result_file(job, tmp_path, path) == tmp_path.joinpath(
        "proofs", "proof-1", CODE, "pitch_control", "7", KEYS["pitch_control"], "p2", "3", ROWS_NAME
    )
    assert result_file(_job(), tmp_path, path) == tmp_path.joinpath(*path.removeprefix("out/").split("/"))
    with pytest.raises(ValueError, match="is not the path of a result"):
        result_file(job, tmp_path, "in/code/x")


# --- one unit (spec D8) ---------------------------------------------------------------------------------------------


def test_a_path_of_the_other_half_is_no_file_of_a_folder(tmp_path: Path) -> None:
    """The input folder holds the paths under `in/` and the output folder those under `out/`: a path of the other
    half is never joined to a folder."""
    under = unit_module._under  # pyright: ignore[reportPrivateUsage]
    assert under(tmp_path, "in/", "in/matches/7/manifest.json") == tmp_path / "matches" / "7" / "manifest.json"
    for half, path in (("in/", "out/results/x"), ("out/", "in/matches/7/x"), ("out/", "results/x")):
        with pytest.raises(ValueError, match=f"is not a path under {half}"):
            under(tmp_path, half, path)


def test_unit_writes_the_result_of_each_card(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = _mount(tmp_path)
    _use(monkeypatch)
    _run(tmp_path, _job())
    assert _written(tmp_path) == sorted(_folder(card) + name for card in BOTH for name in (MANIFEST_NAME, ROWS_NAME))
    pitch, shape = _result(store, "pitch_control"), _result(store, "shape_graphs")
    libraries = dict(part.split("==", 1) for part in ik.library_versions(ik.TRACKING_LIBRARIES).split(";"))
    assert len(libraries) == len(ik.TRACKING_LIBRARIES)
    for card, manifest in (("pitch_control", pitch), ("shape_graphs", shape)):
        rows = read_rows(store, manifest)
        data = store.read(_folder(card) + ROWS_NAME)
        assert manifest.model_dump(exclude={"seconds", "counts", "peak_bytes", "cpu_model", "library_versions"}) == {
            "key": KEYS[card],
            "code_id": CODE,
            "card": card,
            "match_key": MATCH,
            "unit": "match",
            "attempt": 1,
            "job_id": JOB,
            "outcome": "rows",
            "error_type": None,
            "rows": 5,
            "size": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
        # the rows of the scorer: the `match_key` column of the loop is not in the file (spec R41)
        assert rows.column_names == ["period", "value" if card == "pitch_control" else "label"]
        assert rows["period"].to_pylist() == [1, 1, 1, 2, 2]
        assert set(manifest.seconds) == {"check", "build", "score", "write"}
        assert all(0.0 <= seconds < 30.0 for seconds in manifest.seconds.values())  # seconds, not milliseconds
        processor = read_processor(os.environ)
        assert manifest.cpu_model == (processor.model or processor.arch)
        assert manifest.library_versions == libraries
    assert read_rows(store, pitch)["value"].to_pylist() == [0.0, 0.5, 1.0, 0.0, 0.5]
    assert read_rows(store, shape)["label"].to_pylist() == ["s0", "s1", "s2", "s0", "s1"]
    # the item counts of each card, as the loop told them
    assert [(count.kind, count.reason, count.items) for count in pitch.counts] == [("input", "", 5)]
    assert [(count.kind, count.reason, count.items) for count in shape.counts] == [
        ("excluded", "a keeper", 1),
        ("excluded", "no ball", 2),
    ]


def test_period_unit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A period unit computes the rows of its period, under its own name and attempt. The key that the step gives
    with its rows is the key of a part of the match there: it is not compared."""
    store = _mount(tmp_path)
    _use(monkeypatch, _FrameGroup(source_hashes=("of a part", "of a part")))
    job = _job(_job_unit(1), _job_unit(2, attempt=3), result_root="out/proofs/proof-1/")
    _run(tmp_path, job, job.units[1])
    moved = FolderStore(tmp_path / "moved")
    for path in _written(tmp_path):
        assert path.startswith("out/proofs/proof-1/")
        moved.put(path.replace("out/proofs/proof-1/", "out/results/"), store.read(path))
    assert _written(tmp_path / "moved") == sorted(
        _folder(card, "p2", 3) + name for card in BOTH for name in (MANIFEST_NAME, ROWS_NAME)
    )
    manifest = _result(moved, "pitch_control", "p2", 3)
    assert (manifest.unit, manifest.attempt, manifest.rows, manifest.key) == ("p2", 3, 2, KEYS["pitch_control"])
    assert read_rows(moved, manifest).to_pylist() == [{"period": 2, "value": 0.0}, {"period": 2, "value": 0.5}]


def test_unwanted_card_gets_no_row_scorer(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T45: a unit with one wanted card of the frame group. Its result has the whole time of the build that served
    both cards, and no result is written for the other card."""
    shared = 0.2
    store = _mount(tmp_path / "both")
    _use(monkeypatch, _FrameGroup(shared_seconds=shared))
    _run(tmp_path / "both", _job())
    halves = [_result(store, card).seconds for card in BOTH]
    for phase in ("check", "build"):
        assert halves[0][phase] == halves[1][phase] and shared / 2 - 0.01 <= halves[0][phase] < 30.0
    called: list[int] = []

    def never(frames: pa.Table) -> pa.Table:
        called.append(frames.num_rows)  # the loop takes the error of a scorer, so the call itself is counted
        return _never(frames)

    for wanted, group in (
        ("shape_graphs", _FrameGroup(shared_seconds=shared, pitch_scorer=never)),
        ("pitch_control", _FrameGroup(shared_seconds=shared, shape_scorer=never)),
    ):
        root = tmp_path / wanted
        store = _mount(root)
        _use(monkeypatch, group)
        _run(root, _job(_job_unit(cards=(wanted,))))
        assert _written(root) == sorted(_folder(wanted) + name for name in (MANIFEST_NAME, ROWS_NAME))
        manifest = _result(store, wanted)
        assert (manifest.outcome, manifest.rows) == ("rows", 5)
        for phase in ("check", "build"):
            assert shared - 0.01 <= manifest.seconds[phase] < 30.0, phase
        assert manifest.counts == _result(FolderStore(tmp_path / "both"), wanted).counts
    assert called == []


def test_unit_writes_the_manifest_of_a_card_last(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A manifest says that its rows are there: the unit writes the rows of a card before its manifest."""
    _mount(tmp_path)
    _use(monkeypatch)
    put = unit_module._put  # pyright: ignore[reportPrivateUsage]
    written: list[str] = []

    def record(job: JobFile, out_dir: Path, path: str, data: bytes) -> None:
        written.append(path)
        put(job, out_dir, path, data)

    monkeypatch.setattr(unit_module, "_put", record)
    _run(tmp_path, _job())
    assert written == [_folder(card) + name for card in BOTH for name in (ROWS_NAME, MANIFEST_NAME)]


def _loop_row(card: str, outcome: str = "empty") -> dict[str, Any]:
    """The result row of one card of a visit, as the span buffer of a run gives it."""
    times = {"check_ms": 1500, "build_ms": 20, "score_ms": 250, "write_ms": 0}
    return {"card": card, "outcome": outcome, "error_type": None, **times}


def _results_of(rows: Sequence[Mapping[str, Any]], counts: Sequence[Mapping[str, Any]] = ()) -> list[ResultManifest]:
    job = _job()
    found = unit_module._results(  # pyright: ignore[reportPrivateUsage]
        job,
        unit_module.entry_named(STEP),
        job.unit_of(job.units[0]),
        1,
        unit_module._Collector(),  # pyright: ignore[reportPrivateUsage]
        rows,
        counts,
    )
    return [manifest for manifest, _data in found]


def test_a_manifest_has_the_seconds_and_the_ordered_counts_of_its_card(monkeypatch: pytest.MonkeyPatch) -> None:
    """The times of a result row are milliseconds, and a manifest has seconds. The counts of a card are in one
    order, whatever the order of the count rows is: equal results have equal manifest bytes."""
    _use(monkeypatch)
    counts = [
        {"card": "shape_graphs", "kind": "excluded", "reason": "no ball", "items": 2},
        {"card": "pitch_control", "kind": "input", "reason": "", "items": 5},
        {"card": "shape_graphs", "kind": "input", "reason": "", "items": 5},
        {"card": "shape_graphs", "kind": "excluded", "reason": "a keeper", "items": 1},
    ]
    pitch, shape = _results_of([_loop_row(card) for card in BOTH], counts)
    assert (pitch.outcome, shape.outcome) == ("empty", "empty")
    assert pitch.seconds == shape.seconds == {"check": 1.5, "build": 0.02, "score": 0.25, "write": 0.0}
    assert [(count.kind, count.reason, count.items) for count in pitch.counts] == [("input", "", 5)]
    assert [(count.kind, count.reason, count.items) for count in shape.counts] == [
        ("excluded", "a keeper", 1),
        ("excluded", "no ball", 2),
        ("input", "", 5),
    ]
    assert _results_of([_loop_row(card) for card in BOTH], list(reversed(counts))) == [pitch, shape]


@pytest.mark.parametrize("outcome", ["done", "abandoned"])
def test_an_outcome_that_a_unit_cannot_have_stops_the_unit(monkeypatch: pytest.MonkeyPatch, outcome: str) -> None:
    """The lake of a unit has no output table, and a unit has no deadline. A loop that gives `done` or `abandoned`
    there is a fault of the program: the unit stops with an error that names the outcome and the card."""
    _use(monkeypatch)
    with pytest.raises(RuntimeError, match=f"the outcome '{outcome}' for shape_graphs: a unit cannot have it"):
        _results_of([_loop_row("pitch_control"), _loop_row("shape_graphs", outcome)])


def test_the_collector_of_a_unit_is_a_writer_of_the_loop() -> None:
    """The loop gives each swap a call that settles the visit in the same step. The collector runs it."""
    settled: list[int] = []
    collector = unit_module._Collector()  # pyright: ignore[reportPrivateUsage]
    collector.swap(MATCH, [], set(), also=lambda: settled.append(MATCH))
    assert settled == [MATCH]


def test_unit_with_no_visit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T45: a unit whose lake gives the step no match writes the outcome `no_visit`."""
    store = _mount(tmp_path)
    _use(monkeypatch)
    job = _job(_job_unit(3))  # the match has no frame in period 3
    _run(tmp_path, job)
    assert _written(tmp_path) == sorted(_folder(card, "p3") + MANIFEST_NAME for card in BOTH)
    for card in BOTH:
        manifest = _result(store, card, "p3")
        assert (manifest.outcome, manifest.rows, manifest.size, manifest.sha256) == ("no_visit", 0, 0, None)
        assert manifest.seconds == {"check": 0.0, "build": 0.0, "score": 0.0, "write": 0.0}
        assert manifest.counts == () and manifest.error_type is None


def _raises(frames: pa.Table) -> pa.Table:
    raise ArithmeticError(MARKER)


def _empty(frames: pa.Table) -> pa.Table:
    return PITCH.schema.empty_table()


def test_unit_outcomes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A card with no row is `empty`, and a card whose scorer raises is `raised` with the class name. Each has a
    manifest and no file. The other card of the unit keeps its rows."""
    store = _mount(tmp_path)
    _use(monkeypatch, _FrameGroup(pitch_scorer=_empty))
    _run(tmp_path, _job())
    _use(monkeypatch, _FrameGroup(pitch_scorer=_raises))
    _run(tmp_path, _job(_job_unit(attempt=2)))
    empty, raised = _result(store, "pitch_control"), _result(store, "pitch_control", attempt=2)
    assert (empty.outcome, empty.error_type, empty.rows, empty.sha256) == ("empty", None, 0, None)
    assert (raised.outcome, raised.error_type, raised.rows, raised.sha256) == ("raised", "ArithmeticError", 0, None)
    assert [(count.kind, count.items) for count in empty.counts] == [("input", 5)]
    assert _written(tmp_path) == sorted(
        [
            *(_folder("pitch_control", attempt=attempt) + MANIFEST_NAME for attempt in (1, 2)),
            *(
                _folder("shape_graphs", attempt=attempt) + name
                for attempt in (1, 2)
                for name in (MANIFEST_NAME, ROWS_NAME)
            ),
        ]
    )
    assert _result(store, "shape_graphs", attempt=2).outcome == "rows"


def test_a_worker_of_the_tests_has_no_installed_project() -> None:
    """A real job installs the locked packages without the project (spec D20). A worker process of `FolderExecutor`
    has the same view, so an end-to-end test fails when a unit asks for the installed version of `lakehouse`."""
    code = (
        "import json\n"
        "from importlib import metadata\n"
        "import lakehouse\n"
        "try:\n"
        "    found = metadata.version('lakehouse')\n"
        "except metadata.PackageNotFoundError:\n"
        "    found = None\n"
        "print(json.dumps([found, lakehouse.__version__, metadata.version('pyarrow')]))\n"
    )
    done = subprocess.run(  # noqa: S603 - the interpreter of the test
        [sys.executable, "-B", "-c", code],
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
        env=job_environment(JOB),
    )
    assert json.loads(done.stdout.splitlines()[-1]) == [None, "0.0.0+unknown", pa.__version__]


def test_a_unit_needs_no_installed_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The unit runs where only the code of the package is on the path, as in a job (spec D20)."""
    found = metadata.Distribution.from_name

    def of_a_job(name: str) -> metadata.Distribution:
        if name == "lakehouse":
            raise metadata.PackageNotFoundError(name)
        return found(name)

    monkeypatch.setattr(metadata.Distribution, "from_name", staticmethod(of_a_job))
    _mount(tmp_path)
    _use(monkeypatch)
    _run(tmp_path, _job())
    assert [Path(path).name for path in _written(tmp_path)].count(MANIFEST_NAME) == 2


def test_a_fault_names_its_place_in_the_code(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The line of a fault names the module and the line of the package where the exception came up. A place in the
    code is no value of the data, and with the class alone a fault of a real job cannot be found."""
    monkeypatch.delenv(JOB_ID_VARIABLE, raising=False)
    job = _job()
    unit = job.unit_of(job.units[0])
    gate = threading.BoundedSemaphore(1)
    _mount(tmp_path)
    with collected_lines("lakehouse.delegate.worker") as lines, pytest.raises(SystemExit):
        worker._child("unit", job, unit, 1, tmp_path / "in", tmp_path / "s", gate, _Sender())  # pyright: ignore[reportPrivateUsage]
    (line,) = [vars(found) for found in lines if found.getMessage() == "child raised"]
    module, number = str(line["at"]).split(":")
    source = Path(str(unit_module.__file__)).read_text(encoding="utf-8").splitlines()
    assert (line["error_type"], module) == ("LookupError", "lakehouse.delegate.unit")
    assert "raise LookupError" in source[int(number) - 1]


def test_worker_logs_no_value(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """The log of a unit that raises holds the class name of the exception and no part of its message."""
    _mount(tmp_path)
    _use(monkeypatch, _FrameGroup(shape_scorer=_raises))
    with collected_lines("lakehouse") as lines:
        _run(tmp_path, _job())
    told = json.dumps([record_to_payload(line) for line in lines], default=str)
    printed = capfd.readouterr()
    for text in (told, printed.out, printed.err):
        assert MARKER not in text and "value-that" not in text
    assert "ArithmeticError" in told and "ArithmeticError" in printed.out
    results = [vars(line) for line in lines if line.getMessage() == "unit result"]
    assert [(line["card"], line["outcome"], line["error_type"], line["rows"]) for line in results] == [
        ("pitch_control", "rows", None, 5),
        ("shape_graphs", "raised", "ArithmeticError", 0),
    ]
    assert all((line["match_key"], line["unit"], line["attempt"]) == (MATCH, "match", 1) for line in results)
    errors = [vars(line) for line in lines if line.getMessage() == "unit error"]
    assert [(line["kind"], line["severity"]) for line in errors] == [("compute_failed", "error")]


def test_peak_bytes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The manifest holds the peak of the process of the unit as bytes, and None where the system gives none."""
    store = _mount(tmp_path)
    _use(monkeypatch)
    _run(tmp_path, _job())
    found = _result(store, "pitch_control").peak_bytes
    if peak_rss_mb() is None:  # Windows
        assert found is None
    else:
        assert found is not None and found > 20 * MIB  # the process of the test itself
    monkeypatch.setattr(unit_module, "peak_rss_mb", lambda: 123.5)
    _run(tmp_path, _job(_job_unit(attempt=2)))
    assert {_result(store, card, attempt=2).peak_bytes for card in BOTH} == {129_499_136}
    monkeypatch.setattr(unit_module, "peak_rss_mb", lambda: None)
    _run(tmp_path, _job(_job_unit(attempt=3)))
    assert {_result(store, card, attempt=3).peak_bytes for card in BOTH} == {None}


def test_whole_match_source_hash(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """In a whole-match unit, a `source_hash` of the step that differs from the expected key gives a refusal, and
    no result is written."""
    _mount(tmp_path)
    _use(monkeypatch, _FrameGroup(source_hashes=(KEYS["pitch_control"], "5" * 16)))
    with pytest.raises(MatchRefused) as refused:
        _run(tmp_path, _job())
    assert refused.value.refusal == Refusal(
        code_id=CODE, match_key=MATCH, job_id=JOB, reason="source_hash", keys={"shape_graphs": "5" * 16}
    )
    assert _written(tmp_path) == []
    # the card with the other key is not one of the unit: the unit has its result
    _run(tmp_path, _job(_job_unit(cards=("pitch_control",))))
    assert _written(tmp_path) == sorted(_folder("pitch_control") + name for name in (MANIFEST_NAME, ROWS_NAME))


def test_unit_refuses_a_changed_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A unit checks each file that it loads. A file that is not that of its manifest refuses the match."""
    _mount(tmp_path)
    _use(monkeypatch)
    stored = (tmp_path / "in").joinpath(*bundle_prefix(MATCH, ADDRESS).removeprefix("in/").split("/"))
    _change(stored / "tables" / "frames" / "p2.parquet")
    job = _job(_job_unit(1), _job_unit(2))
    with pytest.raises(MatchRefused) as refused:
        _run(tmp_path, job, job.units[1])
    assert refused.value.refusal == Refusal(code_id=CODE, match_key=MATCH, job_id=JOB, reason="input", keys={})
    assert _written(tmp_path) == []
    _run(tmp_path, job, job.units[0])  # the unit of period 1 does not load the file
    assert len(_written(tmp_path)) == 4


def test_unit_faults(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A unit that cannot give a true result raises, and writes nothing."""
    _mount(tmp_path)
    _use(monkeypatch)
    job = _job()
    # a card that the step does not have
    with pytest.raises(ValueError, match="has no card line_breaking"):
        run_unit(
            job,
            Unit(MATCH, "idsse", None, ("line_breaking",), 1000),
            in_dir=tmp_path / "in",
            out_dir=tmp_path / "out",
            attempt=1,
        )
    # no job id
    monkeypatch.delenv(JOB_ID_VARIABLE)
    with pytest.raises(LookupError, match=JOB_ID_VARIABLE):
        _run(tmp_path, job)
    monkeypatch.setenv(JOB_ID_VARIABLE, JOB)
    # a card span that gave no row

    def refusals(_self: CardRowBuffer) -> list[str]:
        return ["lakehouse.compute.match: KeyError: 'x'"]

    monkeypatch.setattr(CardRowBuffer, "take_refusals", refusals)
    with pytest.raises(RuntimeError, match="1 card spans of the unit gave no row"):
        _run(tmp_path, job)
    assert _written(tmp_path) == []


def test_unit_leaves_the_telemetry_off(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The providers that gather the events of a unit are off after it, also when the step raises."""
    _mount(tmp_path)
    _use(monkeypatch)
    seen: list[str] = []
    real = unit_module.install_providers

    def record(mode: Any, **options: Any) -> Any:
        seen.append(mode)
        return real(mode, **options)

    monkeypatch.setattr(unit_module, "install_providers", record)
    _run(tmp_path, _job())
    assert seen == ["export", "off"]

    def broken(*_args: Any, **_options: Any) -> Any:
        raise OSError("the step")

    monkeypatch.setattr(_FrameGroup, "__call__", broken)
    with pytest.raises(OSError, match="the step"):
        _run(tmp_path, _job(_job_unit(attempt=2)))
    assert seen == ["export", "off", "export", "off"]
    assert len(_written(tmp_path)) == 4  # the first unit only


# --- the worker of a job --------------------------------------------------------------------------------------------

JOB_FILE = "fanouts/run-1/pitch_control-shape_graphs/jobs/1.json"


class _Child:
    """A child of the worker that a test scripts: it starts no process."""

    def __init__(self, code: int | None = 0, message: tuple[str, str] | None = None, *, alive_for: int = 0) -> None:
        self.code = code
        self.message = message
        self.alive_for = alive_for
        self.stopped = False
        self.ended = False

    def alive(self) -> bool:
        if self.stopped or self.alive_for == 0:
            return False
        self.alive_for -= 1
        return True

    def stop(self) -> None:
        self.stopped = True

    def result(self) -> tuple[int | None, tuple[str, str] | None]:
        self.ended = True
        return (None, None) if self.stopped else (self.code, self.message)


def _scratch_folder(out_dir: Path, job: JobFile, unit: Unit, card: str, attempt: int) -> Path:
    key = job.match(unit.match_key).keys[card]
    path = (
        job.result_root
        + result_prefix(job.code_id, card, unit.match_key, key, unit.name, attempt)[len("out/results/") :]
    )
    return out_dir.joinpath(*path.removeprefix("out/").rstrip("/").split("/"))


class _Spawner:
    """In place of `worker._spawn`. A key check passes, and a unit writes a file of rows and a manifest for each of
    its cards and says `done`, unless `script` gives another child for the call."""

    def __init__(
        self,
        script: Callable[[str, Unit], _Child | None] | None = None,
        *,
        files: bool = True,
        no_manifest_of: Collection[str] = (),
    ) -> None:
        self._script = script
        self._files = files
        self._no_manifest_of = no_manifest_of
        self.started: list[tuple[str, int, int | None]] = []
        self.children: list[_Child] = []
        self.most = 0
        self.out_dirs: set[Path] = set()
        self.in_dirs: set[Path] = set()
        self.gates: list[Any] = []

    def __call__(
        self, kind: str, job: JobFile, unit: Unit, attempt: int, *, in_dir: Path, out_dir: Path, gate: Any
    ) -> _Child:
        self.started.append((kind, unit.match_key, unit.period))
        self.out_dirs.add(out_dir)
        self.in_dirs.add(in_dir)
        self.gates.append(gate)
        scripted = None if self._script is None else self._script(kind, unit)
        child = scripted or _Child(0, ("keys", "") if kind == "key" else ("done", ""))
        if kind == "unit" and child.code == 0 and child.message == ("done", "") and self._files:
            for card in unit.cards:
                folder = _scratch_folder(out_dir, job, unit, card, attempt)
                folder.mkdir(parents=True)
                (folder / ROWS_NAME).write_bytes(f"rows of {card} {unit.name}".encode())
                if card not in self._no_manifest_of:
                    (folder / MANIFEST_NAME).write_bytes(f"manifest of {card} {unit.name} {attempt}".encode())
        self.children.append(child)
        self.most = max(self.most, sum(not found.ended for found in self.children))
        return child


TWO_MATCHES = (
    _job_unit(1),
    _job_unit(None, ("pitch_control",), match=8),
    _job_unit(2, ("shape_graphs",), attempt=2),
)


def _two_matches(**changes: Any) -> JobFile:
    return _job(*TWO_MATCHES, matches=(_job_match(), _job_match(8, {"pitch_control": "3" * 16})), **changes)


class _Worker:
    """One call of `worker.main` on a job file in a folder, with scripted children and no wait."""

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch, spawner: _Spawner | None = None) -> None:
        self.root = root
        self.spawner = spawner or _Spawner()
        self.sleeps: list[float] = []
        self.on_sleep: Callable[[float], None] | None = None
        self.lines: list[logging.LogRecord] = []
        monkeypatch.setenv(JOB_ID_VARIABLE, JOB)
        monkeypatch.setattr(worker, "_spawn", self.spawner)
        monkeypatch.setattr(worker, "_sleep", self._sleep)

    def _sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        if self.on_sleep is not None:
            self.on_sleep(seconds)

    def run(self, job: JobFile, *options: str, limits: bool = True) -> int:
        file = self.root / "in" / JOB_FILE
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(job.model_dump_json().encode())
        (self.root / "out").mkdir(exist_ok=True)
        host = ("--cores", "8", "--memory-bytes", str(32 * GIB)) if limits else ()
        argv = ["--in", str(self.root / "in"), "--out", str(self.root / "out"), *host, *options, JOB_FILE]
        with collected_lines("lakehouse.delegate.worker") as lines:
            try:
                return worker.main(argv)
            finally:
                self.lines = list(lines)

    def told(self, message: str) -> list[dict[str, Any]]:
        return [vars(line) for line in self.lines if line.getMessage() == message]

    def waits(self) -> list[float]:
        """The waits of the write check: every wait but those between two looks at the children."""
        return [seconds for seconds in self.sleeps if seconds != worker._POLL_SECONDS]  # pyright: ignore[reportPrivateUsage]


def _result_files(job: JobFile, *units: JobUnit) -> list[str]:
    return sorted(
        path for unit in units for name in (MANIFEST_NAME, ROWS_NAME) for path in result_paths(job, unit, name)
    )


def test_worker_import_closure() -> None:
    """T12: the worker and the unit import no module of the app, of dbt or of the object store client. Of the
    delegation they import the modules of a job and none of the coordinator's side: the set is exact, so a new module
    is a decision, and no name in it can go stale."""
    banned = ("taipy", "dbt", "boto3", "gitignore_parser", "lakehouse.schedule", "lakehouse.deploy", "lakehouse.ui")
    assert [name for name in banned if importlib.util.find_spec(name) is None] == []  # each name is a real package
    of_a_job = {"bundle", "layout", "limits", "plan", "predict", "results", "steps", "unit", "worker"}
    code = (
        "import json, sys\n"
        "import lakehouse.delegate.worker, lakehouse.delegate.unit\n"
        "print(json.dumps(sorted(sys.modules)))\n"
    )
    done = subprocess.run(  # noqa: S603 - the interpreter of the test
        [sys.executable, "-B", "-c", code], capture_output=True, text=True, check=True, timeout=120
    )
    modules: list[str] = json.loads(done.stdout.splitlines()[-1])
    assert "lakehouse.compute.tracking_steps" in modules
    package = "lakehouse.delegate."
    assert {name.removeprefix(package) for name in modules if name.startswith(package)} == of_a_job
    assert [name for name in modules if any(name == root or name.startswith(root + ".") for root in banned)] == []


def test_main_runs_the_key_checks_then_the_units(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    run = _Worker(tmp_path, monkeypatch)
    job = _two_matches()
    assert run.run(job) == 0
    # the key check of each match first, then the units in the order of the job file
    assert run.spawner.started == [
        ("key", 7, None),
        ("key", 8, None),
        ("unit", 7, 1),
        ("unit", 8, None),
        ("unit", 7, 2),
    ]
    # each child got the input folder of the job, one scratch folder that is gone at the end, and the one gate
    assert run.spawner.in_dirs == {tmp_path / "in"}
    (scratch,) = run.spawner.out_dirs
    assert scratch != tmp_path / "out" and not scratch.exists()
    assert len({id(gate) for gate in run.spawner.gates}) == 1 and run.spawner.gates[0] is not None
    # the results are in the output folder under their final names
    assert _written(tmp_path) == _result_files(job, *TWO_MATCHES)
    manifest = result_file(job, tmp_path / "out", _folder("shape_graphs", "p2", 2) + MANIFEST_NAME)
    assert manifest.read_bytes() == b"manifest of shape_graphs p2 2"
    (end,) = run.told("worker end")
    assert (end["units"], end["done"], end["failed"], end["refused"]) == (3, 3, 0, 0)
    assert (end["files"], end["complete"]) == (len(_result_files(job, *TWO_MATCHES)), True)
    # the gate of the job lets `MOUNT_READS` reads of the mount run at a time, over all its children
    gate = run.spawner.gates[0]
    assert [gate.acquire(block=False) for _ in range(MOUNT_READS + 1)] == [True] * MOUNT_READS + [False]
    # with one worker: a key check that waits starts before a unit that waits, so no match is refused late
    one = _Worker(tmp_path / "one", monkeypatch)
    assert one.run(_two_matches(max_workers=1)) == 0
    assert one.spawner.started == [
        ("key", 7, None),
        ("key", 8, None),
        ("unit", 7, 1),
        ("unit", 8, None),
        ("unit", 7, 2),
    ]


def test_a_match_with_no_unit_has_no_key_check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The units of a match can be in two jobs, and a job file can hold a match that has no unit in it. A key check
    is the work of a job that computes a unit of the match."""
    run = _Worker(tmp_path, monkeypatch)
    job = _job(_job_unit(1), matches=(_job_match(), _job_match(8, {"pitch_control": "3" * 16})))
    assert run.run(job) == 0
    assert run.spawner.started == [("key", 7, None), ("unit", 7, 1)]


def test_the_manifest_of_a_card_is_the_last_file_that_the_worker_copies(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Spec D8: a reader that finds a manifest finds its rows. The worker copies the rows file of a card into the
    output folder before the manifest of that card."""
    write = worker._write  # pyright: ignore[reportPrivateUsage]
    copied: list[Path] = []

    def record(source: Path, target: Path) -> None:
        copied.append(target)
        write(source, target)

    monkeypatch.setattr(worker, "_write", record)
    run = _Worker(tmp_path, monkeypatch)
    job = _job(_job_unit(1), _job_unit(2))
    assert run.run(job) == 0
    assert [file.name for file in copied] == [ROWS_NAME, MANIFEST_NAME] * 4
    assert all(rows.parent == manifest.parent for rows, manifest in zip(copied[::2], copied[1::2], strict=True))
    assert len({file.parent for file in copied}) == 4


def test_main_writes_under_the_result_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    run = _Worker(tmp_path, monkeypatch)
    job = _two_matches(result_root="out/proofs/proof-1/")
    assert run.run(job) == 0
    assert _written(tmp_path) == sorted(
        path.replace("out/results/", "out/proofs/proof-1/") for path in _result_files(job, *TWO_MATCHES)
    )


def test_main_limits_the_children(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A child runs for each free core, and one worker runs one child at a time."""
    units = tuple(_job_unit(period) for period in range(1, 7))

    def slow(_kind: str, _unit: Unit) -> _Child:
        return _Child(0, ("keys", "") if _kind == "key" else ("done", ""), alive_for=3)

    two_cores = ("--cores", "2", "--memory-bytes", str(32 * GIB))
    for options, max_workers, most in (((), None, 6), (two_cores, None, 2), ((), 1, 1), ((), 4, 4), (two_cores, 4, 2)):
        root = tmp_path / f"{len(options)}-{max_workers}"
        run = _Worker(root, monkeypatch, _Spawner(slow))
        assert run.run(_job(*units, max_workers=max_workers), *options, limits=not options) == 0
        assert run.spawner.most == most, (options, max_workers)
        assert len(_written(root)) == 6 * 2 * 2


def test_free_memory_of_an_admission(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Plan decision 13: with the two options the free memory is the option's memory minus the predicted peaks of
    the running units, and no cgroup file is read. With no option it is the free memory of the cgroup, read again
    before each admission."""
    monkeypatch.setattr(predict, "PEAK_BYTES", {"idsse": (3e9, 1000.0)})
    job = _job(_job_unit(1), _job_unit(2), matches=(_job_match(rows=3_600_000),))
    period_peak = 3_001_000_000  # the 1,000 rows of the unit, not those of its match
    real = worker.admit
    calls: list[tuple[list[str], list[str], float, int, int]] = []
    cgroup = _cgroup_v2(tmp_path / "cgroup")
    (cgroup / "memory.current").write_text(str(6 * GIB), encoding="ascii")

    def admit(
        waiting: Sequence[Unit], running: Sequence[Unit], *, cores: float, memory: int, free: int, peak: Any
    ) -> Unit | None:
        calls.append(([unit.name for unit in waiting], [unit.name for unit in running], cores, memory, free))
        used = int((cgroup / "memory.current").read_text(encoding="ascii"))
        (cgroup / "memory.current").write_text(str(used + GIB), encoding="ascii")  # the use grows
        return real(waiting, running, cores=cores, memory=memory, free=free, peak=peak)

    def slow(_kind: str, _unit: Unit) -> _Child:
        return _Child(0, ("keys", "") if _kind == "key" else ("done", ""), alive_for=2)

    monkeypatch.setattr(worker, "admit", admit)
    # with the options: no cgroup file
    monkeypatch.setattr(worker, "CGROUP_ROOT", tmp_path / "gone")
    run = _Worker(tmp_path / "options", monkeypatch, _Spawner(slow))
    assert run.run(job, "--cores", "4", "--memory-bytes", str(16 * GIB), limits=False) == 0
    assert calls == [
        (["match"], [], 4.0, 16 * GIB, 16 * GIB),  # the key check of the match
        (["p1", "p2"], [], 4.0, 16 * GIB, 16 * GIB),
        (["p2"], ["p1"], 4.0, 16 * GIB, 16 * GIB - period_peak),
    ]
    # with no option: the cgroup, read again before each admission
    calls.clear()
    (cgroup / "memory.current").write_text(str(6 * GIB), encoding="ascii")
    monkeypatch.setattr(worker, "CGROUP_ROOT", cgroup)
    run = _Worker(tmp_path / "cgroup-run", monkeypatch, _Spawner(slow))
    assert run.run(job, limits=False) == 0
    assert calls == [
        (["match"], [], 8.0, 32 * GIB, 26 * GIB),
        (["p1", "p2"], [], 8.0, 32 * GIB, 25 * GIB),
        (["p2"], ["p1"], 8.0, 32 * GIB, 24 * GIB),
    ]


def test_main_waits_for_memory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A unit whose predicted peak does not fit beside the running units waits for their end. A key check has half
    the peak of its match, so two of them fit where one unit does."""
    monkeypatch.setattr(predict, "PEAK_BYTES", {"gradientsports": (0.0, 1000.0)})
    rows = 6_500_000  # 6.5 GB for a whole-match unit, 3.25 GB for a key check
    units = tuple(
        JobUnit(match_key=key, period=None, cards=("pitch_control",), player_rows=rows, attempt=1) for key in (7, 8, 9)
    )
    one = {"pitch_control": "1" * 16}
    matches = tuple(
        JobMatch(match_key=key, provider="gradientsports", address=ADDRESS, player_rows=rows, keys=one)
        for key in (7, 8, 9)
    )

    running: dict[str, list[_Child]] = {"key": [], "unit": []}
    most = {"key": 0, "unit": 0}

    def slow(kind: str, _unit: Unit) -> _Child:
        child = _Child(0, ("keys", "") if kind == "key" else ("done", ""), alive_for=3)
        running[kind].append(child)
        most[kind] = max(most[kind], sum(not found.ended for found in running[kind]))
        return child

    run = _Worker(tmp_path, monkeypatch, _Spawner(slow))
    # 14 GiB less the reserve of 4 GiB is 10.7 GB: three key checks, one unit
    assert run.run(_job(*units, matches=matches), "--cores", "8", "--memory-bytes", str(14 * GIB), limits=False) == 0
    assert most == {"key": 3, "unit": 1}
    assert len(run.spawner.started) == 6


def _refusal(match_key: int = MATCH, reason: Any = "key") -> Refusal:
    return Refusal(code_id=CODE, match_key=match_key, job_id=JOB, reason=reason, keys={"shape_graphs": "4" * 16})


def _refusal_files(job: JobFile, *units: JobUnit) -> list[str]:
    return sorted(path for unit in units for path in result_paths(job, unit, REFUSAL_NAME))


def test_a_refused_key_check_stops_the_units_of_its_match(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D8: when a key differs, the job computes no unit of that match and writes a refusal."""

    def script(kind: str, unit: Unit) -> _Child | None:
        return _Child(0, ("refusal", _refusal().model_dump_json())) if (kind, unit.match_key) == ("key", 7) else None

    run = _Worker(tmp_path, monkeypatch, _Spawner(script))
    job = _two_matches()
    assert run.run(job) == 0  # a refusal is an answer: the job did its work
    assert run.spawner.started == [("key", 7, None), ("key", 8, None), ("unit", 8, None)]
    refused = _refusal_files(job, TWO_MATCHES[0], TWO_MATCHES[2])
    assert _written(tmp_path) == sorted([*refused, *_result_files(job, TWO_MATCHES[1])])
    store = FolderStore(tmp_path)
    assert [read_refusal(store, path) for path in refused] == [_refusal()] * 3
    (end,) = run.told("worker end")
    assert (end["units"], end["done"], end["failed"], end["refused"]) == (3, 1, 0, 2)
    (line,) = run.told("match refused")
    assert (line["match_key"], line["reason"], line["files"]) == (7, "key", 3)
    assert line["cards"] == ["shape_graphs"]  # the cards whose key is another one: names, and no key


def test_a_unit_that_refuses_stops_the_other_units_of_its_match(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = _job(_job_unit(1), _job_unit(2), _job_unit(3))

    def script(kind: str, unit: Unit) -> _Child | None:
        if kind == "key":
            return None
        if unit.period == 1:
            return _Child(0, ("refusal", _refusal(reason="source_hash").model_dump_json()), alive_for=1)
        return _Child(0, ("done", ""), alive_for=50)  # still at work when the first unit refuses

    # with one worker the other units did not start
    run = _Worker(tmp_path / "one", monkeypatch, _Spawner(script))
    assert run.run(job.model_copy(update={"max_workers": 1})) == 0
    assert run.spawner.started == [("key", 7, None), ("unit", 7, 1)]
    assert _written(tmp_path / "one") == _refusal_files(job, *job.units)
    # with more workers the units that run are stopped, and no result of them is written
    run = _Worker(tmp_path / "more", monkeypatch, _Spawner(script))
    assert run.run(job) == 0
    assert run.spawner.started == [("key", 7, None), ("unit", 7, 1), ("unit", 7, 2), ("unit", 7, 3)]
    assert [child.stopped for child in run.spawner.children] == [False, False, True, True]
    assert _written(tmp_path / "more") == _refusal_files(job, *job.units)
    (end,) = run.told("worker end")
    assert (end["units"], end["done"], end["failed"], end["refused"]) == (3, 0, 0, 3)


#: The refusal of the match 8 as a child sends it: no child of the match 7 can refuse the match 8.
_OTHER_MATCH = _refusal(8).model_dump_json()


@pytest.mark.parametrize(
    ("failing", "child", "started", "kept", "failed", "reason"),
    [
        ("key", _Child(1, None), 3, (1,), 2, "exit"),
        ("key", _Child(-9, None), 3, (1,), 2, "exit"),
        ("key", _Child(0, None), 3, (1,), 2, "no answer"),  # an end with no answer
        ("key", _Child(0, ("done", "")), 3, (1,), 2, "no answer"),  # the answer of another kind of child
        ("key", _Child(1, ("keys", "")), 3, (1,), 2, "exit"),  # an answer and a fault at the end: no passed check
        ("key", _Child(0, ("refusal", _OTHER_MATCH)), 3, (1,), 2, "no answer"),  # the refusal of another match
        ("key", _Child(0, ("refusal", "{}")), 3, (1,), 2, "no answer"),  # no refusal
        ("unit", _Child(0, ("refusal", _OTHER_MATCH)), 5, (1, 2), 1, "no answer"),
        ("unit", _Child(1, None), 5, (1, 2), 1, "exit"),
        ("unit", _Child(-9, None), 5, (1, 2), 1, "exit"),
        ("unit", _Child(0, None), 5, (1, 2), 1, "no answer"),
        ("unit", _Child(0, ("keys", "")), 5, (1, 2), 1, "no answer"),
        ("unit", _Child(1, ("done", "")), 5, (1, 2), 1, "exit"),  # an answer and a fault at the end
    ],
)
def test_a_child_that_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failing: str,
    child: _Child,
    started: int,
    kept: tuple[int, ...],
    failed: int,
    reason: str,
) -> None:
    """A key check or a unit that ends with a fault gives no result, and the job ends with exit 1 after the other
    units. The first unit of the match 7 is the one that fails here; the units of a failed key check do not start.
    The line of the failure says why the child gave no result, and how many units have none because of it."""
    fresh = _Child(child.code, child.message)

    def script(kind: str, unit: Unit) -> _Child | None:
        return fresh if (kind, unit.match_key) == (failing, 7) and unit.period in (None, 1) else None

    run = _Worker(tmp_path, monkeypatch, _Spawner(script))
    job = _two_matches()
    assert run.run(job) == 1
    assert len(run.spawner.started) == started
    assert _written(tmp_path) == _result_files(job, *(TWO_MATCHES[index] for index in kept))
    (end,) = run.told("worker end")
    assert (end["units"], end["done"], end["failed"], end["refused"]) == (3, len(kept), failed, 0)
    (line,) = run.told("child failed")
    assert (line["child"], line["match_key"], line["exit_code"]) == (failing, 7, fresh.code)
    assert (line["reason"], line["units_lost"]) == (reason, failed)


def test_a_unit_with_no_manifest_failed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A unit that says `done` and left no manifest gave no result: the job ends with exit 1."""
    run = _Worker(tmp_path / "none", monkeypatch, _Spawner(files=False))
    assert run.run(_job()) == 1
    assert _written(tmp_path / "none") == []
    (end,) = run.told("worker end")
    assert (end["done"], end["failed"]) == (0, 1)
    (line,) = run.told("child failed")
    assert (line["reason"], line["units_lost"], line["exit_code"]) == ("no manifest", 1, 0)
    # a unit is whole: with the manifest of one of its two cards, nothing of it is copied
    run = _Worker(tmp_path / "one", monkeypatch, _Spawner(no_manifest_of=("shape_graphs",)))
    assert run.run(_job()) == 1
    assert _written(tmp_path / "one") == []
    (end,) = run.told("worker end")
    assert (end["done"], end["failed"], end["files"]) == (0, 1, 0)


@pytest.mark.parametrize(("step", "stopped_at"), [(40.0, 400.0), (46.0, 414.0)])
def test_unit_time_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: float, stopped_at: float) -> None:
    """A unit has twice its predicted seconds plus 300 s. The worker stops a unit that takes longer, so one
    stuck unit does not hold the results of the others (spec D14). A unit that is at its limit has that look too:
    with a look each 46 s the unit starts at 46 s, the look at 368 s finds it at its 322 s, and the look after that
    stops it."""
    now = [0.0]

    def script(kind: str, unit: Unit) -> _Child | None:
        return _Child(0, ("done", ""), alive_for=10**9) if (kind, unit.period) == ("unit", 1) else None

    spawner = _Spawner(script)
    run = _Worker(tmp_path, monkeypatch, spawner)
    monkeypatch.setattr(worker, "_clock", lambda: now[0])
    monkeypatch.setattr(predict, "SECONDS", {"idsse": (10.0, 0.001)})  # a unit of 1,000 rows: 11 s

    def on_sleep(seconds: float) -> None:
        assert len(run.sleeps) < 100, "the worker does not stop the stuck unit"
        if seconds == worker._POLL_SECONDS:  # pyright: ignore[reportPrivateUsage]
            now[0] += step  # each look at the children is `step` seconds after the look before

    run.on_sleep = on_sleep
    job = _job(_job_unit(1), _job_unit(2))
    assert run.run(job) == 1
    stuck = spawner.children[1]
    assert stuck.stopped and stuck.ended
    # the unit starts at the second look, after the key check. Its limit is 2 * 11 + 300 = 322 s: with a look each
    # 40 s it starts at 40 s, and the look at 400 s stops it
    assert now[0] == stopped_at
    assert _written(tmp_path) == _result_files(job, job.units[1])
    (line,) = run.told("child failed")
    assert (line["child"], line["unit"], line["exit_code"], line["time_limit_seconds"]) == ("unit", "p1", None, 322.0)
    assert (line["reason"], line["units_lost"]) == ("time limit", 1)
    # between two looks the worker waits its poll interval, and it waits for nothing else but the write check
    assert set(run.sleeps) == {worker._POLL_SECONDS, float(WRITE_CHECK_WAIT_SECONDS)}  # pyright: ignore[reportPrivateUsage]


def test_write_check(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D8: when all units have ended, the job waits, lists its output folder, and writes a missing or short
    file again, in at most 3 rounds."""
    assert (WRITE_CHECK_WAIT_SECONDS, WRITE_CHECK_ROUNDS) == (30, 3)
    job = _job(_job_unit(1), _job_unit(2))
    files = _result_files(job, *job.units)
    assert len(files) == 8

    def local(root: Path, path: str) -> Path:
        return root.joinpath(*path.split("/"))

    # every file is there: one wait, of 30 s with no option
    run = _Worker(tmp_path / "good", monkeypatch)
    assert run.run(job) == 0
    assert run.waits() == [30]
    (line,) = run.told("write check")
    assert (line["compared"], line["written_again"], line["rounds"], line["complete"]) == (8, 0, 1, True)

    # a file that is gone and a file that is short after the units: written again, and the next round finds all
    run = _Worker(tmp_path / "again", monkeypatch)
    gone, short = local(tmp_path / "again", files[0]), local(tmp_path / "again", files[5])

    def lose_once(seconds: float) -> None:
        if seconds == 7.5 and run.waits() == [7.5]:
            gone.unlink()
            short.write_bytes(short.read_bytes()[:-1])

    run.on_sleep = lose_once
    assert run.run(job, "--write-check-wait-seconds", "7.5") == 0
    assert run.waits() == [7.5, 7.5]
    assert _written(tmp_path / "again") == files
    assert gone.read_bytes() == local(tmp_path / "good", files[0]).read_bytes()
    assert short.read_bytes() == local(tmp_path / "good", files[5]).read_bytes()
    (line,) = run.told("write check")
    assert (line["compared"], line["written_again"], line["rounds"], line["complete"]) == (8, 2, 2, True)

    # a file that is gone at each round: the job ends with a nonzero exit after 3 rounds
    run = _Worker(tmp_path / "never", monkeypatch)
    lost = local(tmp_path / "never", files[3])

    def lose_always(seconds: float) -> None:
        if seconds == 0.5:
            lost.unlink()

    run.on_sleep = lose_always
    assert run.run(job, "--write-check-wait-seconds", "0.5") == 1
    assert run.waits() == [0.5, 0.5, 0.5]
    (line,) = run.told("write check")
    assert (line["compared"], line["written_again"], line["rounds"], line["complete"]) == (8, 3, 3, False)
    (end,) = run.told("worker end")
    assert (end["done"], end["failed"], end["files"], end["complete"]) == (2, 0, 8, False)

    # a folder that is gone after the units: its two files are written again
    run = _Worker(tmp_path / "folder", monkeypatch)
    folder = local(tmp_path / "folder", files[0]).parent

    def lose_folder(seconds: float) -> None:
        if seconds == 2.5 and run.waits() == [2.5]:
            shutil.rmtree(folder)

    run.on_sleep = lose_folder
    assert run.run(job, "--write-check-wait-seconds", "2.5") == 0
    assert _written(tmp_path / "folder") == files
    (line,) = run.told("write check")
    assert (line["compared"], line["written_again"], line["rounds"], line["complete"]) == (8, 2, 2, True)

    # a job with no file has no wait
    def fail(kind: str, _unit: Unit) -> _Child | None:
        return _Child(1, None) if kind == "key" else None

    run = _Worker(tmp_path / "none", monkeypatch, _Spawner(fail))
    assert run.run(job) == 1
    assert run.waits() == []
    (line,) = run.told("write check")
    assert (line["compared"], line["written_again"], line["rounds"], line["complete"]) == (0, 0, 0, True)


def test_write_check_holds_the_refusals(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def script(kind: str, _unit: Unit) -> _Child | None:
        return _Child(0, ("refusal", _refusal().model_dump_json())) if kind == "key" else None

    run = _Worker(tmp_path, monkeypatch, _Spawner(script))
    job = _job(_job_unit(1), _job_unit(2))
    refusals = _refusal_files(job, *job.units)
    first = tmp_path.joinpath(*refusals[0].split("/"))

    def lose_once(seconds: float) -> None:
        if seconds == 30 and run.waits() == [30]:
            first.unlink()

    run.on_sleep = lose_once
    assert run.run(job) == 0
    assert _written(tmp_path) == refusals
    (line,) = run.told("write check")
    assert (line["compared"], line["written_again"], line["complete"]) == (4, 1, True)


def test_worker_start_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]) -> None:
    """Plan decision 27: the first log line of the worker names the CPU model, the cores and the memory of its
    limits, the names of the token variables, and whether the input folder refuses a write. It holds no value. Only
    the line of the open-file limit comes before it."""
    value = "hf_" + "v" * 30
    for name in [found for found in os.environ if found.endswith("TOKEN") or "SECRET" in found]:
        monkeypatch.delenv(name)
    monkeypatch.setenv("HF_TOKEN", value)
    monkeypatch.setenv("LAKEHOUSE_SESSION_SECRET", value)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", value)
    monkeypatch.setenv("TOKEN_PATH", value)  # the name does not end with TOKEN
    # Every entry point raises the open-file limit first, and that has a line on Linux and macOS, not on Windows.
    limit = logging.getLogger("lakehouse.limits")
    monkeypatch.setattr(worker, "raise_open_file_limit", lambda: limit.info("open-file limit"))
    run = _Worker(tmp_path, monkeypatch)
    assert run.run(_two_matches(max_workers=2), "--cores", "2.5", "--memory-bytes", str(8 * GIB), limits=False) == 0
    first = vars(run.lines[0])
    assert run.lines[0].getMessage() == "worker start"
    assert first["token_names"] == ["AWS_SECRET_ACCESS_KEY", "HF_TOKEN", "LAKEHOUSE_SESSION_SECRET"]
    assert first["in_read_only"] is False
    assert first["cpu_model"] == (read_processor(os.environ).model or read_processor(os.environ).arch)
    assert (first["cores"], first["memory_bytes"]) == (2.5, 8 * GIB)
    assert first["job_id"] == JOB
    # the second line names the job file and what it holds
    assert run.lines[1].getMessage() == "worker job"
    second = vars(run.lines[1])
    assert (second["job_file"], second["code_id"], second["step"]) == (JOB_FILE, CODE, STEP)
    assert (second["matches"], second["units"], second["max_workers"]) == (2, 3, 2)
    printed = capfd.readouterr()
    assert value not in printed.out + printed.err
    assert value not in json.dumps([record_to_payload(line) for line in run.lines], default=str)
    messages = [json.loads(line)["msg"] for line in printed.out.splitlines()]
    assert messages[:3] == ["open-file limit", "worker start", "worker job"]
    # the probe of the input folder left no file
    assert sorted(file.name for file in (tmp_path / "in").iterdir()) == ["fanouts"]
    # an input folder that refuses a write, as the mount of a job does
    probed: list[Path] = []

    def refuses(folder: Path) -> bool:
        probed.append(folder)
        return True

    monkeypatch.setattr(worker, "_refuses_write", refuses)
    run = _Worker(tmp_path / "read-only", monkeypatch)
    assert run.run(_job()) == 0
    assert vars(run.lines[0])["in_read_only"] is True and probed == [tmp_path / "read-only" / "in"]


def test_input_folder_that_refuses_a_write(tmp_path: Path) -> None:
    assert worker._refuses_write(tmp_path) is False  # pyright: ignore[reportPrivateUsage]
    assert list(tmp_path.iterdir()) == []
    (tmp_path / "file").write_bytes(b"")
    assert worker._refuses_write(tmp_path / "file") is True  # pyright: ignore[reportPrivateUsage] - no folder
    if sys.platform != "win32" and os.geteuid() != 0:
        locked = tmp_path / "locked"
        locked.mkdir()
        locked.chmod(0o555)
        try:
            assert worker._refuses_write(locked) is True  # pyright: ignore[reportPrivateUsage]
        finally:
            locked.chmod(0o755)


def _exit_code(run: _Worker, job: JobFile, *options: str, limits: bool = True) -> int | str | None:
    with pytest.raises(SystemExit) as stopped:
        run.run(job, *options, limits=limits)
    return stopped.value.code


def test_main_refuses_a_wrong_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """Plan decision 13: one of the two options alone, and no option with no cgroup limit, end `main` with exit 2
    before a child starts."""
    run = _Worker(tmp_path, monkeypatch)
    job = _job()
    gone = tmp_path / "no-cgroup"
    monkeypatch.setattr(worker, "CGROUP_ROOT", gone)
    assert _exit_code(run, job, "--cores", "2", limits=False) == 2
    assert "both --cores and --memory-bytes" in capfd.readouterr().err
    assert _exit_code(run, job, "--memory-bytes", "1000", limits=False) == 2
    assert "both --cores and --memory-bytes" in capfd.readouterr().err
    assert _exit_code(run, job, "--cores", "0", "--memory-bytes", "1000", limits=False) == 2
    assert _exit_code(run, job, limits=False) == 2
    assert str(gone) in capfd.readouterr().err  # the error names the folder
    assert _exit_code(run, job, "--write-check-wait-seconds=-1") == 2
    assert "--write-check-wait-seconds must not be below zero" in capfd.readouterr().err
    monkeypatch.delenv(JOB_ID_VARIABLE)
    assert _exit_code(run, job) == 2
    assert JOB_ID_VARIABLE in capfd.readouterr().err
    assert run.spawner.started == []
    assert _written(tmp_path) == []


@pytest.mark.parametrize("path", ["../in/" + JOB_FILE, "fanouts/../" + JOB_FILE, "{absolute}"])
def test_main_reads_a_job_file_under_its_input_folder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str
) -> None:
    run = _Worker(tmp_path, monkeypatch)
    assert run.run(_job()) == 0
    named = path.replace("{absolute}", str(tmp_path / "in" / JOB_FILE))
    argv = [
        "--in",
        str(tmp_path / "in"),
        "--out",
        str(tmp_path / "out"),
        "--cores",
        "1",
        "--memory-bytes",
        "1000",
        named,
    ]
    with pytest.raises(SystemExit) as stopped:
        worker.main(argv)
    assert stopped.value.code == 2


def test_a_file_that_is_no_job_file_ends_main_with_the_class_of_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]
) -> None:
    """The text of a validation error holds the fields of the file. The worker prints the class of the error."""
    run = _Worker(tmp_path, monkeypatch)
    assert run.run(_job()) == 0
    file = tmp_path / "in" / JOB_FILE
    broken = {**json.loads(file.read_bytes()), "step": MARKER, "units": MARKER}
    for data in (json.dumps(broken).encode(), f"not json {MARKER}".encode()):
        file.write_bytes(data)
        capfd.readouterr()
        with pytest.raises(SystemExit) as stopped:
            worker.main(
                [
                    "--in",
                    str(tmp_path / "in"),
                    "--out",
                    str(tmp_path / "out"),
                    "--cores",
                    "1",
                    "--memory-bytes",
                    "1000",
                    JOB_FILE,
                ]
            )
        printed = capfd.readouterr()
        assert stopped.value.code == 2
        assert f"{JOB_FILE} is no job file (ValidationError)" in printed.err
        assert MARKER not in printed.out + printed.err


@pytest.mark.parametrize(
    ("sent", "answer"),
    [
        (["done", ""], ("done", "")),
        (["refusal", "{}"], ("refusal", "{}")),
        (["done", "", "more"], None),
        (["done"], None),
        ([], None),
        (["done", 5], None),
        ([5, ""], None),
        (["done", None], None),
        ({"done": ""}, None),
        ("done", None),
        (5, None),
    ],
)
def test_the_answer_of_a_child_is_two_texts(sent: object, answer: tuple[str, str] | None) -> None:
    """The worker takes an answer of one form: a list of two texts. Bytes of another form are no answer."""
    assert worker._answer(json.dumps(sent).encode()) == answer  # pyright: ignore[reportPrivateUsage]


def test_one_thread_for_a_child(monkeypatch: pytest.MonkeyPatch) -> None:
    """A child starts with one thread for OpenMP and for numba. The variables of the worker itself are those of
    before when the child has started."""
    monkeypatch.setenv("OMP_NUM_THREADS", "6")
    monkeypatch.delenv("NUMBA_NUM_THREADS", raising=False)
    with worker._one_thread():  # pyright: ignore[reportPrivateUsage]
        assert (os.environ["OMP_NUM_THREADS"], os.environ["NUMBA_NUM_THREADS"]) == ("1", "1")
    assert os.environ["OMP_NUM_THREADS"] == "6" and "NUMBA_NUM_THREADS" not in os.environ
    with pytest.raises(OSError, match="no start"), worker._one_thread():  # pyright: ignore[reportPrivateUsage]
        raise OSError("no start")
    assert os.environ["OMP_NUM_THREADS"] == "6" and "NUMBA_NUM_THREADS" not in os.environ


class _Sender:
    def __init__(self) -> None:
        self.sent: list[Any] = []
        self.closed = False

    def send_bytes(self, buf: bytes, /) -> None:
        assert not self.closed
        self.sent.append(tuple(json.loads(buf)))

    def close(self) -> None:
        self.closed = True


def test_child_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capfd: pytest.CaptureFixture[str]) -> None:
    """The entry of a child process: it sets one thread for pyarrow, runs the key check or the unit, and sends one
    answer. A fault ends the process with exit 1, and its log names the class of the exception only."""
    monkeypatch.setenv(JOB_ID_VARIABLE, JOB)
    threads: list[tuple[str, int]] = []

    def cpu_threads(count: int) -> None:
        threads.append(("cpu", count))

    def io_threads(count: int) -> None:
        threads.append(("io", count))

    monkeypatch.setattr(pa, "set_cpu_count", cpu_threads)
    monkeypatch.setattr(pa, "set_io_thread_count", io_threads)
    job = _job(_job_unit(2, attempt=3))
    unit = job.unit_of(job.units[0])
    gate = threading.BoundedSemaphore(1)
    calls: list[Any] = []

    def call(kind: worker.ChildKind, sender: _Sender) -> None:
        worker._child(kind, job, unit, 3, tmp_path / "in", tmp_path / "s", gate, sender)  # pyright: ignore[reportPrivateUsage]

    def keys(found: JobFile, match_key: int, *, in_dir: Path, gate: Any) -> Any:
        calls.append(("key", found, match_key, in_dir, gate))
        return answer[0]

    def run(found: JobFile, of: Unit, *, in_dir: Path, out_dir: Path, attempt: int, gate: Any) -> None:
        calls.append(("unit", found, of, in_dir, out_dir, attempt, gate))
        if isinstance(answer[0], BaseException):
            raise answer[0]

    monkeypatch.setattr(worker, "key_process", keys)
    monkeypatch.setattr(worker, "run_unit", run)
    answer: list[Any] = [dict(KEYS)]
    sender = _Sender()
    call("key", sender)
    assert sender.sent == [("keys", "")] and sender.closed
    assert calls == [("key", job, MATCH, tmp_path / "in", gate)]
    assert threads == [("cpu", 1), ("io", 1)]
    answer[0] = _refusal()
    sender = _Sender()
    call("key", sender)
    assert sender.sent == [("refusal", _refusal().model_dump_json())]
    calls.clear()
    answer[0] = None
    sender = _Sender()
    call("unit", sender)
    assert sender.sent == [("done", "")] and sender.closed
    assert calls == [("unit", job, unit, tmp_path / "in", tmp_path / "s", 3, gate)]
    answer[0] = MatchRefused(_refusal(reason="input"))
    sender = _Sender()
    call("unit", sender)
    assert sender.sent == [("refusal", _refusal(reason="input").model_dump_json())]
    # a fault
    capfd.readouterr()

    def no_job_id(*_arguments: object, **_options: object) -> None:
        raise LookupError(MARKER)

    faults: tuple[tuple[worker.ChildKind, BaseException | None], ...] = (
        ("unit", ArithmeticError(MARKER)),
        ("key", None),
        ("unit", MemoryError(MARKER)),
    )
    for kind, fault in faults:
        answer[0] = fault
        if kind == "key":
            monkeypatch.setattr(worker, "key_process", no_job_id)
        sender = _Sender()
        with collected_lines("lakehouse.delegate.worker") as lines, pytest.raises(SystemExit) as stopped:
            call(kind, sender)
        assert stopped.value.code == 1 and sender.sent == []
        (line,) = [vars(found) for found in lines if found.getMessage() == "child raised"]
        expected = type(fault).__name__ if fault is not None else "LookupError"
        assert (line["child"], line["match_key"], line["unit"], line["error_type"]) == (kind, MATCH, "p2", expected)
        assert all(found.exc_info is None for found in lines)
    printed = capfd.readouterr()
    assert MARKER not in printed.out + printed.err and "Traceback" not in printed.out + printed.err


def _until(ready: Callable[[], bool], what: str) -> None:
    for _ in range(600):
        if ready():
            return
        time.sleep(0.1)
    raise AssertionError(f"{what} in 60 s")


def _ended(child: Any) -> None:
    _until(lambda: not child.alive(), "the child did not end")


def test_a_child_is_a_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """The child of the worker is a process of its own. It starts with one thread for OpenMP and numba, it gives one
    answer and its exit code, and the worker can stop it."""
    monkeypatch.setenv("OMP_NUM_THREADS", "6")
    monkeypatch.delenv("NUMBA_NUM_THREADS", raising=False)
    start = worker._start  # pyright: ignore[reportPrivateUsage]
    hung = start(childkit.hang, ())
    try:
        children = [start(childkit.threads, ()), start(childkit.say, (0, ("done", ""))), start(childkit.say, (3, None))]
        assert os.environ["OMP_NUM_THREADS"] == "6" and "NUMBA_NUM_THREADS" not in os.environ
        for child in children:
            _ended(child)
        assert [child.result() for child in children] == [(0, ("threads", "1,1")), (0, ("done", "")), (3, None)]
        assert not any(child.alive() for child in children)  # a child that gave its result is not asked again
        assert hung.alive()
        # a worker that ends takes its children with it: a job leaves no process behind
        assert hung._process.daemon is True  # pyright: ignore[reportPrivateUsage]
        hung.stop()
        assert not hung.alive()
        code, message = hung.result()
        assert code not in (0, None) and message is None
        assert not hung.alive()
    finally:
        hung.stop()  # a second stop of an ended child does nothing


@pytest.mark.parametrize("killed", [False, True], ids=["stopped by the worker", "killed by the kernel"])
def test_a_child_that_dies_in_a_read_gives_its_place_of_the_gate_back(killed: bool) -> None:
    """Spec D14: at most `MOUNT_READS` reads of the mount run at one time. A child that is stopped at its time limit,
    or killed for memory, can hold a place of the gate. The worker gives the place back after the end of the child,
    once, also when a stop and a result follow each other. The break: four such ends take each place, and no unit of
    the job reads its input any more."""
    context = worker._CONTEXT  # pyright: ignore[reportPrivateUsage]
    gate = context.BoundedSemaphore(MOUNT_READS)
    child = worker._start_with_gate(childkit.hold, (), gate, (3, killed))  # pyright: ignore[reportPrivateUsage]
    try:
        _until(child._receiver.poll, "the child gave no answer")  # pyright: ignore[reportPrivateUsage]
        if killed:
            _ended(child)
        assert [gate.acquire(block=False) for _ in range(MOUNT_READS)] == [True] * (MOUNT_READS - 1) + [False]
        for _ in range(MOUNT_READS - 1):
            gate.release()
        child.stop()
        code, message = child.result()
        assert code not in (0, 4, None) and message == ("holds", "")
    finally:
        child.stop()
    assert [gate.acquire(block=False) for _ in range(MOUNT_READS + 1)] == [True] * MOUNT_READS + [False]


def test_a_child_gets_a_gate_that_the_worker_can_free(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """`_spawn` starts each child of a job with a gate of its own over the gate of the job. The break: the mechanism is
    there, and the children of a real job do not use it."""
    started: list[tuple[Any, ...]] = []
    gate = threading.BoundedSemaphore(1)

    def start(*arguments: Any) -> None:
        started.append(arguments)

    monkeypatch.setattr(worker, "_start_with_gate", start)
    job, unit = _two_matches(), Unit(7, "idsse", 1, ("pitch_control",), 10)
    worker._spawn("unit", job, unit, 1, in_dir=tmp_path, out_dir=tmp_path, gate=gate)  # pyright: ignore[reportPrivateUsage]
    ((target, before, given, after),) = started
    assert target is worker._child  # pyright: ignore[reportPrivateUsage]
    assert (before, given, after) == (("unit", job, unit, 1, tmp_path, tmp_path), gate, ())
