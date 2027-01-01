"""The fan-out of a step and the delegation object of a run (delegation spec D2 to D17; plan Task 9 Parts B and C).

The tests run the real planner, the real bundle code and the real clean rules on a small in-memory lake
(`delegatekit.small_lake`). The staging store is a folder. The executor starts no process: a test ends a job itself
and writes the results of its units (`delegatekit.ScriptedExecutor`, `write_results`). The clock and the sleep of
the fan-out are those of `FakeTime`, so no test waits.

Each test names the break it catches: an upload to a bucket that is not private or that serves another lake, a
launch above a limit of the account, a job that an opening leaves behind when it raises, a kept hash that stays
after the fan-out, and a record that the lake does not get at the launch.
"""

from __future__ import annotations

import dataclasses
import gc
import json
import weakref
from collections.abc import Callable, Iterator, Sequence
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace, TracebackType
from typing import Any, Self, cast

import httpx2
import pyarrow as pa
import pytest
from delegatekit import (
    FANOUT_TEST_CONFIG,
    TEST_CPU,
    FakeTime,
    FolderStore,
    ScriptedExecutor,
    add_small_match,
    delegate_rows,
    entry_of,
    small_lake,
    synthetic_rows,
    write_results,
)
from driverkit import collected_spans
from huggingface_hub.errors import HfHubHTTPError
from lakekit import CountingConnection, local_storage
from opentelemetry.sdk.trace import ReadableSpan

from lakehouse.compute import base
from lakehouse.compute import input_key as ik
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import Compare, Fanout, LocalResult, MatchBronze, NotMine, Served, SkipReason
from lakehouse.compute.control import ComputeAbandoned, ComputeControl
from lakehouse.compute.recorder import ItemCount
from lakehouse.config.model import DelegateConfig
from lakehouse.delegate import hf, predict, stage
from lakehouse.delegate import opening as opening_module
from lakehouse.delegate.bundle import MANIFEST_NAME as BUNDLE_MANIFEST
from lakehouse.delegate.fanout import JobDelegation
from lakehouse.delegate.identity import lake_id
from lakehouse.delegate.layout import OWNER_MARK, block_path, code_path, fanout_prefix, result_prefix
from lakehouse.delegate.limits import CLEAN_UP_SECONDS, STAGED_BYTES_PER_PLAYER_ROW, STORAGE_HEADROOM_BYTES
from lakehouse.delegate.plan import plan_step
from lakehouse.delegate.ports import (
    ACCOUNT_CAP,
    NO_ANSWER,
    RATE_LIMIT,
    STORAGE_LIMIT,
    TOKEN,
    EndClass,
    Executor,
    JobState,
    PortUnavailable,
    StagingStore,
)
from lakehouse.delegate.results import MANIFEST_NAME, ROWS_NAME, Refusal, refusal_bytes, refusal_path
from lakehouse.delegate.state import FanoutState
from lakehouse.errors import LeaseLostError
from lakehouse.observability import RATE_TABLE_DATE
from lakehouse.runs import history

FRAME = ts.TRACKING_FRAME_METRICS
LINE = ts.LINE_BREAKING
FRAME_STEP = "pitch_control+shape_graphs"
CODE, OTHER_CODE = "c" * 64, "d" * 64
#: The matches of the small lake of a test: the key and the frames of each period. The player rows of a match are
#: four times its frames, so the match 11 is the first canary.
MATCHES = ((11, 2), (12, 3), (13, 4))
KEYS = [key for key, _frames in MATCHES]
#: A unit of the small lake has a few player rows. With this slope each unit has the predicted work of more than
#: one job, so a fan-out of the three matches wants a job for each of its six units.
HEAVY = {"idsse": (0.0, 2000.0)}


def _config(*, min_matches: int = 1, **hf: Any) -> DelegateConfig:
    """The block `delegate` of a test: `FANOUT_TEST_CONFIG` with other values."""
    base = FANOUT_TEST_CONFIG
    return base.model_copy(update={"min_matches": min_matches, "hf": base.hf.model_copy(update=hf)})


class Rig:
    """One small lake, one staging store, one executor and one delegation object. It is a context manager: at its
    end it closes each fan-out that a test left open, and the connection of the lake."""

    def __init__(
        self,
        tmp_path: Path,
        *,
        matches: Sequence[tuple[int, int]] = MATCHES,
        config: DelegateConfig | None = None,
        private: bool = True,
        soft_seconds: float | None = None,
        hard_seconds: float | None = None,
    ) -> None:
        self.time = FakeTime()
        self.conn = small_lake()
        for key, frames in matches:
            add_small_match(self.conn, key, frames=frames)
        self.cat: Any = SimpleNamespace(conn=self.conn, storage=None)
        self.store = FolderStore(tmp_path / "bucket", private=private)
        self.executor = ScriptedExecutor(self.store, time=self.time)
        self.storage = local_storage(tmp_path)
        self.config = config if config is not None else _config()
        self.errors: list[dict[str, Any]] = []
        self.recorded: list[int] = []  # the number of launches at each call of `record_now`
        self.stop = False
        self.ports_error: PortUnavailable | None = None
        self.port_calls = 0
        self.delegation = self.new_delegation()
        self.control = ComputeControl(
            soft_deadline=None if soft_seconds is None else self.time.start + timedelta(seconds=soft_seconds),
            hard_deadline=None if hard_seconds is None else self.time.start + timedelta(seconds=hard_seconds),
            now=self.time.now,
            stop=lambda: self.stop,
            on_written=lambda: None,
        )
        self._open: list[Fanout] = []

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        try:
            for fanout in list(self._open):
                self.close(fanout)
        finally:
            self.conn.close()

    def new_delegation(self) -> JobDelegation:
        """The delegation object of another run on the same lake and the same store."""
        return JobDelegation(self.config, self.storage, self.ports, sleep=self.time.sleep, clock=self.time.clock)

    def ports(self) -> tuple[Executor, StagingStore]:
        self.port_calls += 1
        if self.ports_error is not None:
            raise self.ports_error
        return self.executor, self.store

    def record(self, **told: Any) -> None:
        self.errors.append(told)

    def record_now(self) -> None:
        self.recorded.append(len(self.executor.requests))

    def open(
        self,
        step: Any = FRAME,
        *,
        run_id: str = "run-1",
        record_now: Callable[[], None] | None = None,
        delegation: JobDelegation | None = None,
    ) -> Fanout:
        """Open the fan-out of a step. The step has an entry, so the opening gives a fan-out."""
        opened = (delegation or self.delegation).open(
            step,
            self.cat,
            run_id=run_id,
            control=self.control,
            error=cast("Any", self.record),
            now=self.time.now,
            record_now=record_now if record_now is not None else self.record_now,
        )
        assert opened is not None
        self._open.append(opened)
        return opened

    def close(
        self,
        fanout: Fanout,
        *,
        failed: bool = False,
        unasked: Sequence[int] = (),
        no_ask: Sequence[int] = (),
        delegation: JobDelegation | None = None,
    ) -> None:
        self._open.remove(fanout)
        (delegation or self.delegation).close(fanout, failed=failed, unasked=unasked, no_ask=no_ask)

    def kinds(self) -> list[tuple[str, str]]:
        """The kind and the severity of each recorded error, in order."""
        return [(str(told["kind"]), str(told["severity"])) for told in self.errors]

    def staged_puts(self) -> list[str]:
        """Each `put` but that of the owner mark, which the first use of a store writes before its plan."""
        return [path for path in self.store.puts() if path != OWNER_MARK]

    def asks(self, fanout: Fanout, keys: Sequence[int] = KEYS) -> list[Any]:
        return [fanout.ask(key, lambda: False) for key in keys]

    def ask(self, fanout: Fanout, key: int) -> Any:
        """One ask as the loop makes it: with the stop question of its control."""
        return fanout.ask(key, self.control.should_stop)

    def file(self, path: str) -> Path:
        return self.store.root.joinpath(*path.split("/"))

    def write(self, path: str, data: bytes = b"x") -> None:
        """Write an object into the folder of the store, not through a call of the store."""
        target = self.file(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    def slow_uploads(self, seconds: float) -> None:
        """Each upload of a stored part takes `seconds` from now on."""
        put = self.store.put

        def slow(path: str, data: bytes) -> None:
            put(path, data)
            if path.startswith("in/bundles/") and path.endswith("/" + BUNDLE_MANIFEST):
                self.time.seconds += seconds

        self.store.put = slow  # type: ignore[method-assign]


@pytest.fixture(autouse=True)
def code(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """The code archive of a test: fixed bytes and the code id `code["id"]`, which a test can change."""
    holder = {"id": CODE}
    monkeypatch.setattr(
        opening_module, "code_archive", lambda: (b"the archive of " + holder["id"].encode(), holder["id"])
    )
    return holder


@pytest.fixture
def rig(tmp_path: Path) -> Iterator[Rig]:
    with Rig(tmp_path) as made:
        yield made


def _fanout_row(spans: Sequence[ReadableSpan]) -> dict[str, Any]:
    (row,) = delegate_rows(spans)["ops_delegate_fanouts"]
    return row


def _jobs(spans: Sequence[ReadableSpan], kind: str) -> list[dict[str, Any]]:
    return [row for row in delegate_rows(spans)["ops_delegate_jobs"] if row["row_kind"] == kind]


def _closed(rig: Rig, step: Any = FRAME, **options: Any) -> dict[str, Any]:
    """Open and close one fan-out, and give its fan-out row."""
    with collected_spans() as spans:
        rig.close(rig.open(step, **options))
    return _fanout_row(spans)


def _hash_reads(rig: Rig, read: Any, match_key: int = 11) -> int:
    """The number of statements that one hash of a read of a match executes now: 0 when the hash is kept."""
    counting = CountingConnection(rig.conn)
    record_keys = ik.match_record_keys(rig.conn, match_key)
    ik.read_content_hash(cast("Any", counting), read, match_key, "idsse", record_keys=record_keys)
    return len(counting.executed)


# --- the checks before the plan -------------------------------------------------------------------------------------


def test_not_private_stops_everything(tmp_path: Path) -> None:
    """T16: a bucket that is not private gets no object and no job."""
    with Rig(tmp_path, private=False) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.store.puts() == []
        assert rig.executor.requests == []
        assert rig.kinds() == [("delegate_not_private", "error")]
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        assert rig.time.sleeps == []
        rig.close(fanout)
    assert _fanout_row(spans)["end_state"] == "not_private"
    assert rig.store.puts() == []


def test_privacy_is_read_before_each_put_and_launch(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D13: the privacy is read before each upload and before each launch, and never from a kept value. A batch
    of files is one upload."""
    launch, put_all = rig.executor.launch, rig.store.put_all

    def batched(files: Sequence[tuple[str, bytes]]) -> None:
        first = len(rig.store.calls)
        put_all(files)
        del rig.store.calls[first + 1 :]

    def launched(request: Any) -> str:
        rig.store.calls.append(("launch", request.job_file))
        return launch(request)

    monkeypatch.setattr(rig.executor, "launch", launched)
    monkeypatch.setattr(rig.store, "put_all", batched)
    rig.open()
    calls = rig.store.calls
    acts = [index for index, (name, _path) in enumerate(calls) if name in ("put", "launch")]
    assert [name for name, _path in calls].count("launch") >= 1
    assert len(acts) > 5
    for index in acts:
        assert calls[index - 1] == ("private", ""), calls[index]
    # one read at the opening, and one before each upload and each launch
    assert [name for name, _path in calls].count("private") == len(acts) + 1


def test_a_bucket_that_stops_being_private(tmp_path: Path) -> None:
    """A bucket that is made public during the staging gets no further upload and no launch."""
    with Rig(tmp_path) as rig, collected_spans() as spans:

        def after_two_puts(_path: str) -> None:
            if len(rig.store.puts()) == 2:
                rig.store.private_now = False

        rig.store.raises["put"] = after_two_puts
        fanout = rig.open()
        assert len(rig.store.puts()) == 2
        assert rig.executor.requests == []
        assert rig.kinds() == [("delegate_not_private", "error")]
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        rig.close(fanout)
    assert _fanout_row(spans)["end_state"] == "not_private"


@pytest.mark.parametrize("new_launch", [False, True], ids=["in the opening", "at a new launch"])
def test_a_public_bucket_ends_the_jobs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, new_launch: bool) -> None:
    """Spec D13: a bucket that is public at a launch gets no further job, the jobs that run are cancelled, and each
    match goes to the local loop. The break: a job that goes on and writes its results into a public bucket."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig:

        def published(_argument: Any) -> None:
            rig.store.private_now = False

        def fault(_number: int) -> None:
            rig.executor.end("job-1", "mount_failed")
            published(None)

        if new_launch:
            fanout = rig.open()
            assert rig.ask(fanout, 11) == Compare()
            rig.time.on_sleep = fault
            assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
        else:
            rig.executor.raises["launch"] = published  # after the launch of the first job
            fanout = rig.open()
        launched = rig.executor.job_ids()
        assert len(launched) == (6 if new_launch else 1)
        assert rig.executor.cancelled == (launched[1:] if new_launch else launched)
        assert rig.kinds() == [("delegate_not_private", "error")]
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]


def test_wrong_lake(rig: Rig) -> None:
    """T13: a bucket whose owner mark names another lake gets no object and no job."""
    rig.write(OWNER_MARK, json.dumps({"schema_version": 1, "lake_id": "b" * 32}).encode())
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.store.puts() == []
        assert rig.executor.requests == []
        assert rig.kinds() == [("delegate_wrong_lake", "error")]
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        rig.close(fanout)
    assert _fanout_row(spans)["end_state"] == "wrong_lake"


def test_no_launch_token_no_fanout(rig: Rig) -> None:
    """A run with no launch token starts: its fan-out records the cause and gives each match to the local loop. The
    next opening asks for the ports again."""
    rig.ports_error = PortUnavailable("token", "open")
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        (told,) = rig.errors
        assert "open" in told["message"] and "token" in told["message"] and told["native"] is None
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        rig.close(fanout)
    assert _fanout_row(spans)["end_state"] == "unavailable"
    assert rig.store.calls == [] and rig.executor.calls == []
    rig.ports_error = None
    rig.open(LINE)
    assert rig.port_calls == 2
    assert len(rig.executor.requests) == 1


def test_ports_are_made_once(rig: Rig) -> None:
    rig.close(rig.open())
    rig.close(rig.open(LINE))
    assert rig.port_calls == 1


def test_a_step_with_no_entry_has_no_fanout(rig: Rig) -> None:
    """A step that the delegation cannot serve gets None, and no port is made for it."""
    step: Any = SimpleNamespace(name="spadl")
    opened = rig.delegation.open(
        step,
        rig.cat,
        run_id="run-1",
        control=rig.control,
        error=cast("Any", rig.record),
        now=rig.time.now,
        record_now=rig.record_now,
    )
    assert opened is None
    assert rig.port_calls == 0


def test_blocked_step_does_not_start(rig: Rig, code: dict[str, str]) -> None:
    """T30: a block stops the fan-outs of its step under its code id, and under no other code id."""
    rig.write(block_path(CODE, FRAME_STEP), b"{}")
    old_result = f"out/results/{CODE}/pitch_control/11/{'a' * 64}/p1/1/manifest.json"
    rig.write(old_result)
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.kinds() == [("delegate_blocked", "warning")]
        assert rig.executor.requests == []
        assert rig.staged_puts() == []
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        rig.close(fanout)
    assert _fanout_row(spans)["end_state"] == "blocked"
    assert old_result in rig.store.paths()  # a blocked fan-out cleans nothing

    # The block is of the frame group: the other step of the same code id starts.
    rig.close(rig.open(LINE))
    assert len(rig.executor.requests) == 1

    # A release with other code has another code id: the fan-out starts, and it takes no result of the old one.
    code["id"] = OTHER_CODE
    rig.errors.clear()
    rig.close(rig.open(run_id="run-2", delegation=rig.new_delegation()))
    assert rig.kinds() == []
    assert len(rig.executor.requests) == 2
    assert rig.executor.requests[-1].code_id == OTHER_CODE
    assert old_result not in rig.store.paths()


# --- the start conditions and the limits ----------------------------------------------------------------------------


def test_below_min(tmp_path: Path) -> None:
    """T37: with fewer matches than `min_matches` the fan-out stages nothing and starts no job. That is the normal
    state of a quiet night: no error is recorded."""
    with Rig(tmp_path, config=_config(min_matches=4)) as rig:
        row = _closed(rig)
        assert rig.staged_puts() == []
        assert rig.executor.requests == []
        assert rig.errors == []
        assert rig.recorded == []
        assert (row["end_state"], row["stale_matches"], row["job_matches"], row["jobs"]) == ("below_min", 3, 3, 0)
    with Rig(tmp_path / "enough", config=_config(min_matches=3)) as rig:
        row = _closed(rig)
        assert len(rig.executor.requests) == 1
        assert row["end_state"] != "below_min"


def test_no_time(tmp_path: Path) -> None:
    """A budget below the shortest `timeout` of a job starts no job and stages nothing."""
    with Rig(tmp_path, config=_config(fanout_seconds=1199)) as rig:
        row = _closed(rig)
        assert rig.staged_puts() == []
        assert rig.executor.requests == []
        assert rig.errors == []
        assert (row["end_state"], row["budget_seconds"]) == ("no_time", 1199.0)
    with Rig(tmp_path / "enough", config=_config(fanout_seconds=1200)) as rig:
        _closed(rig)
        assert len(rig.executor.requests) == 1


def test_budget(tmp_path: Path) -> None:
    """Spec D15: the share of the time to the soft deadline, at most `fanout_seconds`."""
    with Rig(tmp_path / "share", soft_seconds=11_050) as rig:
        assert _closed(rig)["budget_seconds"] == 5525.0
    with Rig(tmp_path / "none") as rig:
        assert _closed(rig)["budget_seconds"] == 7200.0
    with Rig(tmp_path / "cap", soft_seconds=100_000) as rig:
        assert _closed(rig)["budget_seconds"] == 7200.0
    with Rig(
        tmp_path / "other", soft_seconds=10_000, config=_config(layer_time_share=0.25, fanout_seconds=9000)
    ) as rig:
        assert _closed(rig)["budget_seconds"] == 2500.0


def test_max_jobs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T17: a fan-out launches `max_jobs` jobs at most, and each unit is in one job."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path / "default") as rig:
        rig.open()
        assert len(rig.executor.requests) == 6  # one job for each unit
    with Rig(tmp_path / "two", config=_config(max_jobs=2)) as rig:
        rig.open()
        assert len(rig.executor.requests) == 2
        units = [
            (unit.match_key, unit.period)
            for job_id in rig.executor.job_ids()
            for unit in rig.executor.job_file(job_id).units
        ]
        assert sorted(units) == [(key, period) for key in KEYS for period in (1, 2)]


def test_account_cap(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T17: the active jobs of the account count, also those of other programs."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)

    with Rig(tmp_path / "one") as rig:
        rig.executor.others = _others(39, rig.time)
        row = _closed(rig)
        assert len(rig.executor.requests) == 1
        assert rig.errors == []
        assert row["jobs"] == 1
    with Rig(tmp_path / "none") as rig:
        rig.executor.others = _others(40, rig.time)
        row = _closed(rig)
        assert rig.executor.requests == []
        assert rig.staged_puts() == []
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        assert "account cap" in rig.errors[0]["message"]
        assert row["end_state"] == "unavailable"


def _others(count: int, time: FakeTime) -> list[JobState]:
    now = time.now()
    return [JobState(f"other-{n}", "running", None, {"program": "other"}, now, now, None) for n in range(count)]


def _at_each_stored_part(rig: Rig, monkeypatch: pytest.MonkeyPatch, act: Callable[[], None]) -> None:
    """Call `act` after the upload of the stored part of each match."""
    put = rig.store.put

    def putting(path: str, data: bytes) -> None:
        put(path, data)
        if path.startswith("in/bundles/") and path.endswith("/" + BUNDLE_MANIFEST):
            act()

    monkeypatch.setattr(rig.store, "put", putting)


@pytest.mark.parametrize(("others", "launched"), [(40, 0), (38, 2)], ids=["no room", "room for two"])
def test_the_account_is_counted_after_the_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, others: int, launched: int
) -> None:
    """D14: the jobs that another program starts during the uploads count. The break: a cap that the fan-out checks
    against a count from before an upload of half an hour."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:

        def start() -> None:
            rig.executor.others = _others(others, rig.time)

        _at_each_stored_part(rig, monkeypatch, start)
        rig.close(rig.open())
        assert len(rig.executor.requests) == launched
        row = _fanout_row(spans)
        assert row["jobs"] == launched
        if launched:
            assert (row["units"], rig.errors) == (6, [])  # each unit is in one of the two jobs
        else:
            assert ACCOUNT_CAP in _message(rig, "delegate_unavailable")
            assert row["end_state"] == "unavailable"


def test_the_account_is_counted_before_each_launch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D14: another program fills the account between two launches: the launches end at the cap, and the fan-out goes
    on with the jobs that it has. The break: a count that is right for the first launch only."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:

        def fill(_request: Any) -> None:
            if len(rig.executor.requests) == 1:
                rig.executor.others = _others(38, rig.time)

        rig.executor.raises["launch"] = fill
        fanout = rig.open()
        assert len(rig.executor.requests) == 2
        assert ACCOUNT_CAP in _message(rig, "delegate_unavailable")
        assert rig.executor.cancelled == []
        rig.close(fanout)
        assert (_fanout_row(spans)["end_state"], _fanout_row(spans)["jobs"]) == ("unavailable", 2)


@pytest.mark.parametrize(
    ("budget", "upload"), [(2600, 1800), (1300, 1320), (1300, 101)], ids=["800 s left", "-20 s left", "1,199 s left"]
)
def test_no_launch_after_a_staging_that_used_the_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, budget: int, upload: int
) -> None:
    """D5: the budget leaves the shortest `timeout` of a job at the launch, not only before the staging. The stored
    parts stay for the next run. The break: jobs that are paid for, and whose results the run cannot wait for."""
    with Rig(tmp_path, config=_config(fanout_seconds=budget)) as rig, collected_spans() as spans:

        def slow() -> None:
            rig.time.seconds += upload

        _at_each_stored_part(rig, monkeypatch, slow)
        fanout = rig.open()
        assert rig.executor.requests == []
        assert rig.store.paths("in/bundles/")
        assert set(rig.asks(fanout)) == {NotMine()}
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "no_time"


def test_a_cut_upload_that_used_the_time_ends_as_no_time(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D7: the time ends in the upload of the first match, so no match is staged and no launch can follow. The end
    state names that. The break: a fan-out that did nothing and reads as `complete`."""
    monkeypatch.setattr(stage, "UPLOAD_BATCH_BYTES", 1)  # a match with many batches: each file is one
    with Rig(tmp_path, config=_config(fanout_seconds=2600)) as rig, collected_spans() as spans:
        put = rig.store.put

        def slow(path: str, data: bytes) -> None:
            put(path, data)
            if path.startswith("in/bundles/"):
                rig.time.seconds += 250

        monkeypatch.setattr(rig.store, "put", slow)
        fanout = rig.open()
        assert (rig.time.seconds, rig.executor.requests) == (1500.0, [])  # 1,100 s are left
        assert "3 of 3 matches" in _message(rig, "delegate_stage_limit")
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "no_time"


@pytest.mark.parametrize(
    ("upload", "staged_matches"), [(600, 2), (750, 1), (1300, 1)], ids=["1,400 s left", "1,850 s left", "1,300 s left"]
)
def test_the_staging_leaves_the_time_for_the_launches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, upload: int, staged_matches: int
) -> None:
    """D5, D7: a fan-out of 2,600 s, as one of layer 2 after a full layer 1, with the default `stage_seconds` and slow
    uploads. The staging starts no further match after half of the time above 1,200 s, and it ends a match that it
    started. So the matches that are staged get their jobs. The break: a staging that goes on to the last second
    for a launch, so that a slow first upload holds the local loop and then starts no job."""
    with Rig(tmp_path, config=_config(fanout_seconds=2600)) as rig, collected_spans() as spans:

        def slow() -> None:
            rig.time.seconds += upload

        _at_each_stored_part(rig, monkeypatch, slow)
        fanout = rig.open()
        assert rig.time.seconds == upload * staged_matches
        (job_id,) = rig.executor.job_ids()
        of_job = {unit.match_key for unit in rig.executor.job_file(job_id).units}
        assert (len(of_job), 11 in of_job) == (staged_matches, True)  # the first canary, then the others in any order
        assert f"{3 - staged_matches} of 3 matches" in _message(rig, "delegate_stage_limit")
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] != "no_time"


@pytest.mark.parametrize("hf_limits", [{"stage_seconds": 60}, {"fanout_seconds": 1300}], ids=["upload", "fan-out"])
def test_a_match_that_is_staged_already_gets_its_job_after_the_staging_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: dict[str, str], hf_limits: dict[str, int]
) -> None:
    """D7: the stored parts of an earlier run stay, and a match that has one needs no upload. So the end of the staging
    time takes no job from it. Here the upload of a new release takes that time, and the first canary is the one
    match with no stored part. The break: one match with a slow upload, and the local loop computes every match."""
    with Rig(tmp_path, matches=MATCHES[1:]) as rig:
        rig.open()  # an earlier run stages the matches 12 and 13
    code["id"] = OTHER_CODE
    with Rig(tmp_path, config=_config(**hf_limits)) as rig:
        put = rig.store.put

        def slow(path: str, data: bytes) -> None:
            put(path, data)
            if path == code_path(OTHER_CODE):
                rig.time.seconds += 60

        monkeypatch.setattr(rig.store, "put", slow)
        rig.open()
        (job_id,) = rig.executor.job_ids()
        assert {unit.match_key for unit in rig.executor.job_file(job_id).units} == {12, 13}
        assert "1 of 3 matches" in _message(rig, "delegate_stage_limit")


def test_the_staging_ends_when_no_launch_can_follow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D7, D5: an upload after the last time for a launch only holds the local loop. The break: a fan-out of 1,300 s
    that uploads for 1,300 s and then starts no job."""
    with Rig(tmp_path, config=_config(fanout_seconds=1300)) as rig:

        def slow() -> None:
            rig.time.seconds += 150

        _at_each_stored_part(rig, monkeypatch, slow)
        rig.open()
        assert rig.time.seconds == 150.0  # one stored part, and not all three
        assert "2 of 3 matches" in _message(rig, "delegate_stage_limit")
        assert rig.executor.requests == []


def test_storage_limit(tmp_path: Path) -> None:
    """T17: the storage use, the planned upload and 20 GB above the limit: no upload and no job. The planned upload is
    the 36 player rows of the three matches and the code archive."""
    planned = 36 * STAGED_BYTES_PER_PLAYER_ROW + len(b"the archive of " + CODE.encode())
    most = 10**12 - STORAGE_HEADROOM_BYTES - planned
    with Rig(tmp_path / "full") as rig:
        rig.executor.storage_used = most + 1
        row = _closed(rig)
        assert rig.staged_puts() == []
        assert rig.executor.requests == []
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        assert "storage limit" in rig.errors[0]["message"]
        assert row["end_state"] == "unavailable"
    with Rig(tmp_path / "room") as rig:
        rig.executor.storage_used = most
        _closed(rig)
        assert len(rig.executor.requests) == 1
        assert rig.errors == []


# --- the cleaning and the staging -----------------------------------------------------------------------------------


def test_clean_cancels_jobs_of_an_earlier_run(rig: Rig) -> None:
    """T13: an active job of an earlier run of this lake is cancelled; a job of another lake is not."""
    lake = lake_id(rig.storage)
    now = rig.time.now()
    rig.executor.others = [
        JobState("old-1", "running", None, {"lake": lake, "run": "run-0", "step": "line_breaking"}, now, now, None),
        JobState("same-run", "running", None, {"lake": lake, "run": "run-1", "step": "line_breaking"}, now, now, None),
        JobState("foreign", "running", None, {"lake": "f" * 32, "run": "run-0", "step": FRAME_STEP}, now, now, None),
        JobState("other-program", "running", None, {}, now, now, None),
    ]
    rig.open()
    assert rig.executor.cancelled == ["old-1"]


def test_opening_stages_the_input_and_launches(rig: Rig) -> None:
    """The objects of an opening: the owner mark, the code archive, the stored part of each match with its manifest
    last, the run part, and one job file for a job."""
    lake = lake_id(rig.storage)
    rig.conn.execute("SET TimeZone = 'Asia/Tokyo'")  # a job hashes its input in the time zone of the coordinator
    rig.open()
    puts = rig.store.puts()
    assert puts[0] == OWNER_MARK
    assert puts[1] == code_path(CODE)
    bundles = [path for path in puts if path.startswith("in/bundles/")]
    assert {path.split("/")[2] for path in bundles} == {"11", "12", "13"}
    assert bundles[0].split("/")[2] == "11"  # the first canary is staged first
    for key in KEYS:
        of_match = [path for path in bundles if path.split("/")[2] == str(key)]
        assert of_match[-1].endswith("/manifest.json") and len(of_match) == 12
    run = fanout_prefix("run-1", FRAME_STEP)
    run_part = [path for path in puts if path.startswith(run)]
    assert run_part[-2:] == [run + "manifest.json", run + "jobs/1.json"]
    assert puts.index(run_part[0]) > puts.index(bundles[-1])
    (request,) = rig.executor.requests
    assert request.job_file == run + "jobs/1.json"
    assert (request.code_id, request.flavor) == (CODE, "cpu-upgrade")
    assert (request.timeout_seconds, request.scheduling_timeout_seconds) == (1200, 600)
    assert request.labels == {"lake": lake, "run": "run-1", "step": "pitch_control-shape_graphs"}
    job = rig.executor.job_file("job-1")
    assert (job.code_id, job.step, job.run_part, job.result_root) == (CODE, FRAME_STEP, run, "out/results/")
    assert (job.time_zone, job.max_workers) == ("Asia/Tokyo", None)
    assert [(unit.match_key, unit.period, unit.cards, unit.attempt) for unit in job.units] == [
        (key, period, ("pitch_control", "shape_graphs"), 1) for key in (13, 12, 11) for period in (1, 2)
    ]
    assert {match.match_key: match.player_rows for match in job.matches} == {11: 8, 12: 12, 13: 16}
    for match in job.matches:
        assert set(match.keys) == {"pitch_control", "shape_graphs"}
        assert f"in/bundles/{match.match_key}/{match.address}/manifest.json" in puts


def test_a_job_has_the_key_of_each_card_that_it_computes_only(rig: Rig) -> None:
    """The matches have valid results for one card, so the job of the next run computes the other card. A key with no
    unit would make the job check an input that no unit of it needs."""

    def of_card(_unit: Any, card: str) -> str | None:
        return "rows" if card == "pitch_control" else None

    fanout = rig.open()
    _finish(rig, outcome=of_card)
    rig.close(fanout)
    rig.close(rig.open(run_id="run-2", delegation=rig.new_delegation()))
    job = rig.executor.job_file("job-2")
    assert {unit.cards for unit in job.units} == {("shape_graphs",)}
    assert [set(match.keys) for match in job.matches] == [{"shape_graphs"}] * 3


def test_a_job_file_never_takes_the_name_of_another(rig: Rig) -> None:
    """The run part can hold job files of an earlier opening of the same run. A job of it can still read its file."""
    run = fanout_prefix("run-1", FRAME_STEP)
    rig.store.put(run + "jobs/7.json", b"{}")
    rig.close(rig.open())
    assert [request.job_file for request in rig.executor.requests] == [run + "jobs/8.json"]


def test_staged_part_is_not_uploaded_again(rig: Rig) -> None:
    """A stored part whose manifest the store holds is not uploaded again, and neither is the code archive."""
    rig.close(rig.open())
    first = len(rig.store.calls)
    rig.close(rig.open(run_id="run-2", delegation=rig.new_delegation()))
    again = [path for name, path in rig.store.calls[first:] if name == "put"]
    assert [path for path in again if path.startswith(("in/bundles/", "in/code/")) or path == OWNER_MARK] == []
    run = fanout_prefix("run-2", FRAME_STEP)
    assert again[-1] == run + "jobs/1.json" and all(path.startswith(run) for path in again)
    assert not rig.store.paths(fanout_prefix("run-1", FRAME_STEP))
    assert rig.executor.cancelled == ["job-1"]  # the job of the run before


def test_fanout_keeps_its_two_reads(rig: Rig) -> None:
    """Spec D16: from the opening to the close the fan-out keeps the hash of the read that its step adds to the four
    frame reads. So the step that follows the planner hashes nothing twice."""
    for step, read in ((FRAME, ik.HOME_TEAM_READ), (LINE, ik.ACTIONS_INPUT_READ)):
        assert _hash_reads(rig, read) == 1
        fanout = rig.open(step)
        assert _hash_reads(rig, read) == 0  # the planner hashed it
        assert _hash_reads(rig, read) == 0
        rig.close(fanout)
        assert _hash_reads(rig, read) == 1


def test_a_fanout_that_ends_early_keeps_no_hash(tmp_path: Path) -> None:
    with Rig(tmp_path, private=False) as rig:
        fanout = rig.open()
        assert _hash_reads(rig, ik.HOME_TEAM_READ) == 1
        rig.close(fanout)
        assert _hash_reads(rig, ik.HOME_TEAM_READ) == 1


# --- the records of an opening --------------------------------------------------------------------------------------


def test_opening_records_its_launches_at_once(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision 32: the `launched` rows are in a finished span, and the run stores them, before `open` returns."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path / "launch", config=_config(max_jobs=2)) as rig, collected_spans() as spans:
        seen: list[list[dict[str, Any]]] = []
        rig.open(record_now=lambda: seen.append(_jobs(spans, "launched")))
        (rows,) = seen  # one call, after the launches
        assert [(row["job_id"], row["launched_run_id"], row["step"]) for row in rows] == [
            ("job-1", "run-1", FRAME_STEP),
            ("job-2", "run-1", FRAME_STEP),
        ]
        assert [(row["flavor"], row["rate_usd_per_hour"], row["rate_table_date"]) for row in rows] == [
            ("cpu-upgrade", 0.03, RATE_TABLE_DATE)
        ] * 2
        assert [row["timeout_seconds"] for row in rows] == [
            request.timeout_seconds for request in rig.executor.requests
        ]
        assert all(row["created_at"] is None and row["end_class"] is None for row in rows)
    with Rig(tmp_path / "none", config=_config(min_matches=4)) as rig:
        rig.open()
        assert rig.recorded == []  # an opening with no launch stores nothing


def _raising_open(rig: Rig, error: BaseException, kind: type[BaseException], step: Any = FRAME) -> list[ReadableSpan]:
    """An opening whose `record_now` raises `error`: the exception that leaves it, and the finished spans."""

    def record_now() -> None:
        raise error

    with collected_spans() as spans:
        with pytest.raises(kind) as raised:
            rig.delegation.open(
                step,
                rig.cat,
                run_id="run-1",
                control=rig.control,
                error=cast("Any", rig.record),
                now=rig.time.now,
                record_now=record_now,
            )
        assert raised.value is error
        return list(spans)


@pytest.mark.parametrize(
    ("kind", "step", "read"),
    [(OSError, LINE, ik.ACTIONS_INPUT_READ), (LeaseLostError, FRAME, ik.HOME_TEAM_READ)],
)
def test_opening_that_raises_cleans_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: type[BaseException], step: Any, read: Any
) -> None:
    """T50, decision 33: an opening that raises after its launches leaves no job, no open span and no kept hash. A
    type of `FATAL` gets the same clean-up."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path, config=_config(max_jobs=3)) as rig:
        # The exception is made here. A raised exception that a parameter keeps holds the frames of its traceback,
        # and so the rig and its connection, to the end of the session (ADR-022).
        spans = _raising_open(rig, kind("the publish failed"), kind, step)
        assert len(rig.executor.requests) == 3
        assert rig.executor.cancelled == ["job-1", "job-2", "job-3"]
        tables = delegate_rows(spans)
        jobs = tables["ops_delegate_jobs"]
        assert sorted((row["row_kind"], row["job_id"]) for row in jobs) == [
            *(("ended", f"job-{number}") for number in (1, 2, 3)),
            *(("launched", f"job-{number}") for number in (1, 2, 3)),
        ]
        assert {row["end_class"] for row in jobs if row["row_kind"] == "ended"} == {"cancelled"}
        (row,) = tables["ops_delegate_fanouts"]
        assert (row["end_state"], row["jobs"], row["units"]) == ("failed", 3, 6)
        assert _hash_reads(rig, read) == 1  # the memo block is left
        assert rig.errors == []  # the guard of the loop records the exception, not the fan-out


def test_opening_clean_up_goes_on_after_a_failed_cancel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Decision 33: a clean-up step that fails stops no other step, and it does not replace the first exception."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path, config=_config(max_jobs=3)) as rig:
        rig.executor.raises["cancel"] = lambda job_id: RuntimeError("no answer") if job_id == "job-1" else None
        error = OSError("the publish failed")
        spans = _raising_open(rig, error, OSError)
        assert rig.executor.cancelled == ["job-1", "job-2", "job-3"]
        tables = delegate_rows(spans)
        ended = sorted(row["job_id"] for row in tables["ops_delegate_jobs"] if row["row_kind"] == "ended")
        assert ended == ["job-2", "job-3"]  # the job whose cancel failed still runs: its state is not final
        assert tables["ops_delegate_fanouts"][0]["end_state"] == "failed"
        assert _hash_reads(rig, ik.HOME_TEAM_READ) == 1


def test_opening_that_raises_before_a_launch(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """An exception of the plan leaves the opening, with no job, no upload and no kept hash."""
    error = RuntimeError("the plan failed")

    record_keys = ik.match_record_keys(rig.conn, 11)

    def failing(*_args: Any, **_options: Any) -> Any:
        # inside the memo block: a block that is not left keeps this hash
        ik.read_content_hash(rig.conn, ik.HOME_TEAM_READ, 11, "idsse", record_keys=record_keys)
        raise error

    monkeypatch.setattr(opening_module, "plan_step", failing)
    with collected_spans() as spans:
        with pytest.raises(RuntimeError) as raised:
            rig.open()
        assert raised.value is error
    assert rig.executor.cancelled == [] and rig.executor.requests == []
    assert rig.staged_puts() == []
    assert _hash_reads(rig, ik.HOME_TEAM_READ) == 1
    tables = delegate_rows(spans)
    assert tables["ops_delegate_jobs"] == []
    assert tables["ops_delegate_fanouts"][0]["end_state"] == "failed"


def test_an_opening_that_a_stop_abandons(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """A stop request during the staging ends the opening after the batch that is on its way: no job, and the end
    state `stopped`."""
    monkeypatch.setattr(stage, "UPLOAD_BATCH_BYTES", 1)  # a match with many batches: each file is one

    def stop_after_three(_path: str) -> None:
        if len(rig.store.puts()) == 3:
            rig.stop = True

    rig.store.raises["put"] = stop_after_three
    with collected_spans() as spans:
        with pytest.raises(ComputeAbandoned):
            rig.open()
    assert rig.executor.requests == []
    assert len(rig.store.puts()) <= 4
    assert _fanout_row(spans)["end_state"] == "stopped"
    assert _hash_reads(rig, ik.HOME_TEAM_READ) == 1


def test_fanout_row_of_an_opening(rig: Rig) -> None:
    """The counts and the times of a fan-out that launched one job and got no ask."""
    rig.time.seconds = 100.0
    with collected_spans() as spans:
        rig.close(rig.open())
    row = _fanout_row(spans)
    uploaded = sum(rig.file(path).stat().st_size for path in rig.staged_puts())
    assert row["uploaded_bytes"] == uploaded > 0
    del row["trace_id"], row["span_id"], row["opened_at"], row["uploaded_bytes"]
    assert row == {
        "run_id": "run-1",
        "step": FRAME_STEP,
        "code_id": CODE,
        "budget_seconds": 7200.0,
        "stale_matches": 3,
        "job_matches": 3,
        "units": 6,
        "jobs": 1,
        "served_matches": 0,
        "compared_matches": 0,
        "local_matches": 0,
        "no_plan_matches": 0,
        "plan_seconds": 0.0,
        "stage_seconds": 0.0,
        "wait_seconds": 0.0,
        "comparisons": 0,
        "largest_difference": None,
        "differences": "[]",
        "end_state": "complete",
    }
    assert [(row["row_kind"], row["end_class"]) for row in delegate_rows(spans)["ops_delegate_jobs"]] == [
        ("launched", None)
    ]


# --- the asks and the close (plan Task 9 Part C) ---------------------------------------------------------------------
#
# The matches of a test are 11, 12 and 13, each with the two periods 1 and 2, so a step has six units. The match 11
# has the fewest player rows: it is the first canary. With `HEAVY` each unit has a job of its own, so a test can end
# the jobs of one match and leave the others running.

CARDS = ("pitch_control", "shape_graphs")
XEON = "Intel Xeon Platinum 8375C"


def _schemas(step: Any = FRAME) -> dict[str, pa.Schema]:
    """The output schema of each card of a step."""
    return {card.step: card.schema for card in entry_of(step).cards}


def _jobs_of(rig: Rig, *match_keys: int) -> list[str]:
    """The launched jobs that have a unit of one of the matches, in the order of their launch."""
    return [
        job_id
        for job_id in rig.executor.job_ids()
        if any(unit.match_key in match_keys for unit in rig.executor.job_file(job_id).units)
    ]


def _finish(rig: Rig, *job_ids: str, end: EndClass = "completed", step: Any = FRAME, **options: Any) -> None:
    """Write the result of each unit of the jobs, as their workers do, and end the jobs. With no id: every job."""
    for job_id in job_ids or tuple(rig.executor.job_ids()):
        write_results(rig.store, rig.executor.job_file(job_id), job_id, _schemas(step), **options)
        rig.executor.end(job_id, end)


def _rows(schema: pa.Schema, match_key: int, fraction: float = 0.5) -> pa.Table:
    """The rows of one card of a match: those that `write_results` writes for its two period units."""
    return pa.concat_tables([synthetic_rows(schema, match_key, period, fraction=fraction) for period in (1, 2)])


def _local(match_key: int, *, step: Any = FRAME, fraction: float = 0.5) -> dict[str, LocalResult]:
    """The local results of a match, with the rows of its units."""
    return {card: MatchBronze(_rows(schema, match_key, fraction), "local") for card, schema in _schemas(step).items()}


def _canary(rig: Rig, fanout: Fanout, key: int = 11, **local: Any) -> None:
    """The visit of a first canary: its ask, its local compute, which takes time, and the call `compared`."""
    assert rig.ask(fanout, key) == Compare()
    fanout.compared(key, _local(key, **local))
    rig.time.seconds += 100


def _canary_compared(rig: Rig, *, at_the_close: bool) -> None:
    """A fan-out whose first canary 11 is told before its units have a result. They have one after that, so its
    comparison is made in the ask of match 12, or at the close when no ask follows."""
    fanout = rig.open()
    _canary(rig, fanout)
    _finish(rig)
    if not at_the_close:
        answer = rig.ask(fanout, 12)
        assert isinstance(answer, Served)
        assert answer.waited_seconds == 0.0
    rig.close(fanout)


def _one_stale_card(rig: Rig, match_key: int) -> None:
    """Give the match a current result for `pitch_control`, so `shape_graphs` is its one stale card."""
    plans = plan_step(rig.cat, entry_of(FRAME), control=rig.control, sleep=rig.time.sleep).matches
    key = next(plan for plan in plans if plan.match_key == match_key).keys["pitch_control"]
    rig.conn.execute("INSERT INTO pitch_control_values VALUES (?, ?)", [match_key, key])


def _lost_and_raised(unit: Any, _card: str) -> str | None:
    """The outcome of each unit of a job that wrote no result of one unit of match 12, and raised in one of match 13."""
    if (unit.match_key, unit.period) == (12, 2):
        return None
    return "raised" if (unit.match_key, unit.period) == (13, 1) else "rows"


def _port_calls(rig: Rig) -> tuple[int, int]:
    return len(rig.store.calls), len(rig.executor.calls)


def _message(rig: Rig, kind: str) -> str:
    """The message of the one recorded error of a kind."""
    (told,) = [told for told in rig.errors if told["kind"] == kind]
    return str(told["message"])


def test_first_canary_gets_compare_at_once(tmp_path: Path) -> None:
    """T3: the match with the fewest player rows of each provider and unit form is first in the loop, and its ask
    waits for nothing. The break: a canary that is computed after the jobs ended, so every match waits for it."""
    with Rig(tmp_path, matches=((14, 3), (13, 4), (12, 2), (11, 2))) as rig:
        add_small_match(rig.conn, 16, frames=5, whole=True)
        add_small_match(rig.conn, 15, frames=3, whole=True)
        fanout = rig.open()
        rows = [(key,) for key in (16, 15, 14, 13, 12, 11)]
        # 11 and 12 have the same player rows: the smaller key is the canary of the period form. 15 is the canary
        # of the whole-match form. The other matches keep the order of the step.
        assert list(fanout.order(rows, lambda row: row[0])) == [(11,), (15,), (16,), (14,), (13,), (12,)]
        calls = _port_calls(rig)
        assert [rig.ask(fanout, key) for key in (11, 15)] == [Compare(), Compare()]
        assert rig.time.sleeps == []
        assert _port_calls(rig) == calls  # the listing of the opening is new: no read of a port
        assert rig.errors == []


@pytest.mark.parametrize("at_the_close", [False, True], ids=["in a later ask", "at the close"])
def test_canary_compared_when_its_units_are_there(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, at_the_close: bool
) -> None:
    """T3, T43: the comparison of a first canary is made when the results of its units are there: in a later ask,
    and at the close when no ask follows. The break: a canary whose comparison is never made, so no match of its
    class is ever served."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        _canary_compared(rig, at_the_close=at_the_close)
        row = _fanout_row(spans)
        assert (row["compared_matches"], row["comparisons"], row["largest_difference"]) == (1, 2, 0.0)
        assert json.loads(row["differences"]) == [
            {"match_key": 11, "card": card, "largest_difference": 0.0} for card in CARDS
        ]
        assert row["served_matches"] == (0 if at_the_close else 1)
        assert row["end_state"] == "complete"
        assert rig.errors == []
        assert rig.time.sleeps == []


def test_fanout_keeps_rows_of_first_canaries_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The fan-out holds the local rows of a first canary until its comparison, and no other local rows. The break:
    the rows of every compared match stay in memory until the close of the fan-out."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        local = _local(11)
        held = [weakref.ref(result) for result in local.values()]
        fanout.compared(11, local)
        del local
        gc.collect()
        assert all(ref() is not None for ref in held)  # the units of the canary have no result yet
        _finish(rig, *_jobs_of(rig, 11))
        _finish(rig, *_jobs_of(rig, 12), cpu_model=XEON)
        rig.time.seconds += 100
        assert rig.ask(fanout, 12) == Compare()  # this ask makes the comparison of the canary
        gc.collect()
        assert all(ref() is None for ref in held)
        local = _local(12)
        held = [weakref.ref(result) for result in local.values()]
        fanout.compared(12, local)
        del local
        gc.collect()
        assert all(ref() is None for ref in held)  # the results of the match are there: it is compared at once


def test_other_match_waits_for_a_pending_comparison(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T46: while the units of the canary run, the ask of the next match waits, and it is served after the
    comparison passes. The break: a match that is computed locally only because a comparison is pending."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, _local(11))
        _finish(rig, *_jobs_of(rig, 12))
        keys = rig.executor.job_file(_jobs_of(rig, 12)[0]).match(12).keys
        canary_jobs = _jobs_of(rig, 11)

        def on_sleep(number: int) -> None:
            if number == 2:
                _finish(rig, *canary_jobs)

        rig.time.on_sleep = on_sleep
        store_calls, executor_calls = _port_calls(rig)
        answer = rig.ask(fanout, 12)
        assert rig.time.sleeps == [30, 30]
        # A poll is one state read for each job that has not ended, then one listing of the results of the code id.
        polled = rig.executor.calls[executor_calls:]
        assert [name for name, _job in polled] == ["state"] * 10  # six jobs, then the four that still run
        assert [call for call in rig.store.calls[store_calls:] if call[0] == "list"] == [
            ("list", f"out/results/{CODE}/")
        ] * 2
        assert isinstance(answer, Served)
        assert answer.waited_seconds == 60.0
        assert sorted(answer.results) == list(CARDS)
        for card, schema in _schemas().items():
            served = answer.results[card]
            assert isinstance(served, MatchBronze)
            assert served.source_hash == keys[card]  # the key of the coordinator
            assert served.data.equals(_rows(schema, 12))
        assert sorted(answer.counts, key=lambda count: count.card) == [
            ItemCount(card, "input", "", 8) for card in CARDS
        ]
        assert rig.errors == []


def test_the_wait_of_an_ask_is_the_time_of_the_clock(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D3, D17: the wait of an ask is the time from its first look with no answer to the look that gives the
    answer, by the clock of the fan-out. It has the time of the polls. An ask that gets its answer at its first look
    has waited 0.0 s. The fan-out row has the sum of the waits of its asks, as it has the plan and the stage times.
    The break: a wait that is the sum of the asked pauses, which is wrong when a poll is slow or a sleep ends early."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        rig.time.seconds += 7.0  # time before the first ask is no wait of an ask
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, _local(11))
        _finish(rig, *_jobs_of(rig, 12))
        canary_jobs = _jobs_of(rig, 11)

        def on_sleep(number: int) -> None:
            rig.time.seconds += 2.5  # the poll after each sleep takes 2.5 s
            if number == 2:
                _finish(rig, *canary_jobs)

        rig.time.on_sleep = on_sleep
        answer = rig.ask(fanout, 12)
        assert isinstance(answer, Served)
        assert rig.time.sleeps == [30, 30]
        assert answer.waited_seconds == 65.0
        rig.time.on_sleep = None
        _finish(rig, *_jobs_of(rig, 13))
        rig.time.seconds += 100  # the local work between two asks is no wait of an ask
        again = rig.ask(fanout, 13)  # the class is covered and the results are there: no wait
        assert isinstance(again, Served)
        assert again.waited_seconds == 0.0
        rig.close(fanout)
    assert _fanout_row(spans)["wait_seconds"] == 65.0


def test_a_served_match_has_a_result_for_each_card_of_the_step(tmp_path: Path) -> None:
    """A match with one stale card is served whole: its other card is `DONE`, and no unit computes it. The break: a
    served answer that the loop refuses, because it has no result for the card that is current."""
    with Rig(tmp_path) as rig:
        _one_stale_card(rig, 12)
        fanout = rig.open()
        job = rig.executor.job_file("job-1")
        assert {unit.cards for unit in job.units_of(12)} == {("shape_graphs",)}
        _canary(rig, fanout)
        _finish(rig)
        answer = rig.ask(fanout, 12)
        assert isinstance(answer, Served)
        assert answer.results["pitch_control"] is SkipReason.DONE
        assert isinstance(answer.results["shape_graphs"], MatchBronze)
        assert list(answer.counts) == [ItemCount("shape_graphs", "input", "", 8)]


def test_uncovered_class_is_compared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T25: results of another CPU model than that of the canary are not served: the match is compared, and its
    comparison covers the next match of that model. The break: a match that is served with no comparison of its
    CPU model."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        _finish(rig, *_jobs_of(rig, 11))
        _finish(rig, *_jobs_of(rig, 12, 13), cpu_model=XEON)
        _canary(rig, fanout)
        assert rig.ask(fanout, 12) == Compare()
        fanout.compared(12, _local(12))
        assert isinstance(rig.ask(fanout, 13), Served)
        rig.close(fanout)
        row = _fanout_row(spans)
        assert (row["compared_matches"], row["served_matches"], row["local_matches"]) == (2, 1, 0)
        assert rig.errors == []


def test_canary_that_covers_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T26: a canary with no row on both sides covers no class and is no mismatch: the next match of the class is
    compared. The break: a class that counts as covered after a comparison of no row."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig:
        fanout = rig.open()
        _finish(rig, *_jobs_of(rig, 11), outcome="empty")
        _finish(rig, *_jobs_of(rig, 12, 13))
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, dict.fromkeys(CARDS, SkipReason.EMPTY))
        rig.time.seconds += 100
        assert rig.ask(fanout, 12) == Compare()
        fanout.compared(12, _local(12))
        assert isinstance(rig.ask(fanout, 13), Served)
        assert rig.errors == []


def test_mismatch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T4: a comparison above the tolerance ends the fan-out: the error, the cancels, the block before the deletes,
    and "not mine" for every later ask. The break: rows of a job that differ from the local rows reach the lake."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        ended = [*_jobs_of(rig, 11), _jobs_of(rig, 12)[0]]
        _finish(rig, *_jobs_of(rig, 11), fraction=0.5 + 2e-6)
        _finish(rig, _jobs_of(rig, 12)[0])
        _canary(rig, fanout)
        calls = len(rig.store.calls)
        assert rig.ask(fanout, 12) == NotMine()
        assert rig.kinds() == [("delegate_mismatch", "error")]
        assert "match 11" in _message(rig, "delegate_mismatch")
        assert rig.executor.cancelled == [job_id for job_id in rig.executor.job_ids() if job_id not in ended]
        written = rig.store.calls[calls:]
        deletes = [index for index, (name, _path) in enumerate(written) if name == "delete"]
        assert deletes
        assert written.index(("put", block_path(CODE, FRAME_STEP))) < deletes[0]
        assert block_path(CODE, FRAME_STEP) in rig.store.paths()
        assert not rig.store.paths("out/results/")
        calls_now = _port_calls(rig)
        assert rig.ask(fanout, 13) == NotMine()
        assert _port_calls(rig) == calls_now  # a fan-out that ended reads no port
        rig.close(fanout)
        row = _fanout_row(spans)
        assert row["end_state"] == "mismatch"
        assert row["largest_difference"] == pytest.approx(2e-6, rel=0.1)
        ended_rows = _jobs(spans, "ended")
        assert sorted(row["job_id"] for row in ended_rows) == sorted(rig.executor.job_ids())


def test_refusal_blocks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T30: a refusal object of a job ends the fan-out as a mismatch does. The break: a job that found another key
    than the coordinator, and whose step still starts jobs in each run."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        job_id = _jobs_of(rig, 12)[0]
        key = rig.executor.job_file(job_id).match(12).keys["pitch_control"]
        refusal = Refusal(code_id=CODE, match_key=12, job_id=job_id, reason="key", keys={"pitch_control": "e" * 64})
        rig.write(refusal_path(CODE, "pitch_control", 12, key, "p1", 1), refusal_bytes(refusal))
        rig.time.seconds += 100
        assert rig.ask(fanout, 12) == NotMine()
        assert rig.kinds() == [("delegate_refused", "error")]
        assert "match 12" in _message(rig, "delegate_refused")
        assert rig.executor.cancelled == rig.executor.job_ids()
        assert block_path(CODE, FRAME_STEP) in rig.store.paths()
        assert not rig.store.paths("out/results/")
        assert rig.ask(fanout, 13) == NotMine()
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "refused"


def test_a_bucket_that_is_public_at_the_block_is_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D13: a mismatch whose block object cannot go to a public bucket tells both. The break: a run that names
    the mismatch only, so nobody learns that the bucket with the match data is public."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        _finish(rig, *_jobs_of(rig, 11), fraction=0.5 + 2e-6)
        rig.store.private_now = False
        _canary(rig, fanout)
        assert rig.ask(fanout, 12) == NotMine()
        assert rig.kinds() == [("delegate_mismatch", "error"), ("delegate_not_private", "error")]
        assert block_path(CODE, FRAME_STEP) not in rig.store.paths()
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "not_private"


def test_refusal_of_an_earlier_run_blocks_at_the_opening(rig: Rig) -> None:
    """T30: an opening that finds a refusal object of a key of its plan launches no job. The break: each run pays
    for jobs that refuse the same match again."""
    first = rig.open()
    key = rig.executor.job_file("job-1").match(13).keys["shape_graphs"]
    refusal = Refusal(code_id=CODE, match_key=13, job_id="job-1", reason="input", keys={})
    rig.write(refusal_path(CODE, "shape_graphs", 13, key, "p2", 1), refusal_bytes(refusal))
    rig.close(first)
    second = rig.open(run_id="run-2", delegation=rig.new_delegation())
    assert rig.kinds() == [("delegate_refused", "error")]
    assert len(rig.executor.requests) == 1
    assert block_path(CODE, FRAME_STEP) in rig.store.paths()
    assert rig.asks(second) == [NotMine(), NotMine(), NotMine()]


def test_each_wait_ends_stop(rig: Rig) -> None:
    """T18: a stop request ends the wait within one poll, and the fan-out cancels its jobs. The break: a run that
    cannot be stopped while it waits for its jobs, and jobs that run on after the stop."""
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()

        def on_sleep(_number: int) -> None:
            rig.stop = True

        rig.time.on_sleep = on_sleep
        with pytest.raises(ComputeAbandoned):
            rig.ask(fanout, 12)
        assert rig.time.sleeps == [30]
        assert rig.executor.cancelled == ["job-1"]
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "stopped"
        assert [row["end_class"] for row in _jobs(spans, "ended")] == ["cancelled"]
        assert rig.errors == []


def test_each_wait_ends_hard_deadline(tmp_path: Path) -> None:
    """T18: the hard deadline abandons the visit that waits. No job is cancelled: the results stay for the next
    run. The break: a wait that goes on after the hard deadline of the layer."""
    with Rig(tmp_path, hard_seconds=45) as rig:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        with pytest.raises(ComputeAbandoned):
            rig.ask(fanout, 12)
        assert rig.time.sleeps == [30, 30]
        assert rig.executor.cancelled == []
        assert rig.errors == []


def test_each_wait_ends_not_scheduled(tmp_path: Path) -> None:
    """T18: a job that does not start ends as `not_scheduled`, with no new launch. The break: a wait for a job
    that HF never starts."""
    with Rig(tmp_path) as rig:
        rig.executor.hold = True
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        rig.time.on_sleep = lambda _number: rig.executor.end("job-1", "not_scheduled")
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
        assert rig.kinds() == [("delegate_job_failed", "warning")]
        assert "not_scheduled" in _message(rig, "delegate_job_failed")
        assert len(rig.executor.requests) == 1
        assert rig.ask(fanout, 13) == NotMine()
        assert rig.time.sleeps == [30]


def test_each_wait_ends_outage(rig: Rig) -> None:
    """T18: a store that gives no answer for `api_outage_seconds` ends the fan-out. The break: a run that waits
    for a store that is down until the budget of its layer has gone."""
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        rig.store.raises["list"] = PortUnavailable(NO_ANSWER, "list")
        # The first poll fails after 30 s. The outage is 600 s old after 20 more polls.
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=630.0)
        assert rig.time.sleeps == [30] * 21
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        assert NO_ANSWER in _message(rig, "delegate_unavailable")
        calls = _port_calls(rig)
        assert rig.ask(fanout, 13) == NotMine()
        assert _port_calls(rig) == calls
        assert rig.executor.cancelled == []
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "unavailable"


#: One call of a port that gives no answer: four tries with a read timeout of 60 s, and their pauses.
DEAD_CALL = 254.0


def _dead(rig: Rig, seconds: float = DEAD_CALL) -> Callable[[Any], BaseException]:
    """A port whose every call takes `seconds` and gives no answer."""

    def dead(_argument: Any) -> BaseException:
        rig.time.seconds += seconds
        return PortUnavailable(NO_ANSWER, "state")

    return dead


def _open_six(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Rig:
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    return Rig(tmp_path)


def test_the_close_after_an_outage_reads_no_job(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D15, A8: an outage has ended the fan-out, so the close asks the port nothing: a later opening makes the
    `ended` rows. The break: a close that waits for each job in turn, and takes the time of the next layer."""
    with _open_six(tmp_path, monkeypatch) as rig:
        fanout = rig.open()
        assert len(rig.executor.requests) == 6
        assert rig.ask(fanout, 11) == Compare()
        rig.executor.raises["state"] = _dead(rig)
        assert isinstance(rig.ask(fanout, 12), NotMine)
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        calls = _port_calls(rig)
        rig.close(fanout)
        assert _port_calls(rig) == calls


@pytest.mark.parametrize("seconds", [DEAD_CALL, 0.0], ids=["a slow failure", "a fast failure"])
@pytest.mark.parametrize("told", [False, True], ids=["no comparison waits", "a comparison waits"])
def test_the_close_with_a_dead_port_makes_one_call(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, told: bool, seconds: float
) -> None:
    """D15: the first call of a close that gets no answer is its last read. The break: one call for each job."""
    with _open_six(tmp_path, monkeypatch) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        if told:
            fanout.compared(11, _local(11))
        rig.executor.raises["state"] = rig.store.raises["list"] = rig.store.raises["read"] = _dead(rig, seconds)
        before, calls = rig.time.seconds, sum(_port_calls(rig))
        rig.close(fanout)
        assert (sum(_port_calls(rig)) - calls, rig.time.seconds - before) == (1, seconds)
        assert _jobs(spans, "ended") == []
        assert _fanout_row(spans)["jobs"] == 6


def test_the_close_gives_the_rows_of_the_jobs_that_it_knows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A job whose end a poll saw needs no read, so it has its `ended` row also when a read before it got no answer."""
    with _open_six(tmp_path, monkeypatch) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        rig.executor.end("job-6", "timed_out")

        def on_sleep(_number: int) -> None:
            rig.stop = True

        rig.time.on_sleep = on_sleep
        with pytest.raises(ComputeAbandoned):
            rig.time.seconds += 100
            rig.ask(fanout, 12)
        rig.executor.raises["state"] = PortUnavailable(NO_ANSWER, "state")
        rig.close(fanout)
        assert [row["job_id"] for row in _jobs(spans, "ended")] == ["job-6"]


def test_the_cancels_of_a_stop_have_a_time_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """D15: a stop request with a dead API. No cancel starts after `CLEAN_UP_SECONDS`, and the close asks for no
    state then. The next run cancels the jobs that still run. The break: a stop that takes 25 minutes."""
    with _open_six(tmp_path, monkeypatch) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        rig.executor.raises["cancel"] = rig.executor.raises["state"] = _dead(rig)
        rig.stop = True
        before = rig.time.seconds
        rig.close(fanout)
        assert rig.time.seconds - before <= CLEAN_UP_SECONDS + DEAD_CALL
        assert rig.executor.cancelled == ["job-1"]
        assert _fanout_row(spans)["end_state"] == "stopped"


def test_a_cancel_that_fails_fast_stops_no_other_cancel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The time ends the cancels, not a failure: a refusal of one cancel leaves no other job running."""
    with _open_six(tmp_path, monkeypatch) as rig:
        fanout = rig.open()
        rig.executor.raises["cancel"] = PortUnavailable(NO_ANSWER, "cancel")
        rig.stop = True
        rig.close(fanout)
        assert rig.executor.cancelled == [f"job-{number}" for number in range(1, 7)]


def test_a_short_outage_ends_nothing(rig: Rig) -> None:
    """An outage that ends inside `api_outage_seconds` records nothing, and a later outage counts from its own
    start. The break: two short outages that add up to the end of the fan-out."""
    fanout = rig.open()
    _canary(rig, fanout)
    failing = {*range(2, 13), *range(14, 25)}  # two outages of 300 s each, with one good poll between them
    polls = iter(range(1, 100))

    def raises(_prefix: str) -> BaseException | None:
        return PortUnavailable(NO_ANSWER, "list") if next(polls) in failing else None

    rig.store.raises["list"] = raises

    def on_sleep(number: int) -> None:
        if number == 24:
            _finish(rig)

    rig.time.on_sleep = on_sleep
    assert isinstance(rig.ask(fanout, 12), Served)
    assert rig.errors == []


def _refuse(rig: Rig, match_key: int, job_id: str = "job-1") -> None:
    """Write the refusal object of the first unit of a match, as a job does that found another key."""
    key = rig.executor.job_file(job_id).match(match_key).keys["pitch_control"]
    refusal = Refusal(code_id=CODE, match_key=match_key, job_id=job_id, reason="key", keys={"pitch_control": "e" * 64})
    rig.write(refusal_path(CODE, "pitch_control", match_key, key, "p1", 1), refusal_bytes(refusal))


def _once(error: BaseException, *, at: Callable[[str], bool] = lambda _path: True) -> Callable[[str], Any]:
    """What `raises` of a store takes: the first call whose path `at` accepts raises `error`, and no other call."""
    left = [error]
    return lambda path: left.pop() if left and at(path) else None


@pytest.mark.parametrize("cause", [RATE_LIMIT, NO_ANSWER])
@pytest.mark.parametrize("call", ["list", "read"])
def test_a_poll_that_fails_after_the_end_of_a_job_is_made_again(rig: Rig, call: str, cause: str) -> None:
    """T18, spec D15: the job has ended, and the listing of its results or the read of one of its manifests gets no
    answer once. That poll counts as failed, and the match is served: after the next poll when the listing failed,
    and with the listing of the failed poll when only a read did. A rate limit doubles the interval. The break: one
    answer 429 at the end of a job fails the run (`delegate_failed`), or its results count as lost while they are in
    the bucket."""
    fanout = rig.open()
    _canary(rig, fanout)

    def on_sleep(number: int) -> None:
        if number == 1:
            _finish(rig)
            rig.store.raises[call] = _once(PortUnavailable(cause, call))

    rig.time.on_sleep = on_sleep
    assert isinstance(rig.ask(fanout, 12), Served)
    interval = 60 if cause == RATE_LIMIT else 30
    assert rig.time.sleeps == ([30, interval] if call == "list" else [30])
    rig.time.seconds += interval
    assert isinstance(rig.ask(fanout, 13), Served)
    assert rig.errors == []


def test_a_failed_read_before_a_new_launch_loses_no_launch(rig: Rig) -> None:
    """Spec D11: a job was killed for memory, and the first read of its manifests fails, at the poll that an ask
    makes before its first wait. The next poll does the whole action: one new launch of the units with no result.
    The break: a job counts as settled before its results are read, so its units never get their new launch."""
    fanout = rig.open()
    _canary(rig, fanout)
    job = rig.executor.job_file("job-1")

    def only_13(unit: Any, _card: str) -> str | None:
        return "rows" if unit.match_key == 13 else None

    write_results(rig.store, job, "job-1", _schemas(), outcome=only_13)
    rig.executor.end("job-1", "out_of_memory")
    rig.store.raises["read"] = _once(PortUnavailable(RATE_LIMIT, "read"))

    def on_sleep(number: int) -> None:
        if number == 2:
            _finish(rig, "job-2")

    rig.time.on_sleep = on_sleep
    assert isinstance(rig.ask(fanout, 12), Served)
    assert len(rig.executor.requests) == 2
    assert {unit.match_key for unit in rig.executor.job_file("job-2").units} == {11, 12}
    assert rig.errors == []


@pytest.mark.parametrize(
    ("call", "answer", "waited"),
    [("storage_used_bytes", NO_ANSWER, 90.0), ("active", NO_ANSWER, 90.0), ("launch", RATE_LIMIT, 150.0)],
)
def test_a_new_launch_with_one_failed_call_is_made_at_a_later_poll(
    rig: Rig, call: str, answer: str, waited: float
) -> None:
    """Spec D11, D14: the two reads of the account come before a new launch, and one of them gets no answer once. It
    is a failed poll as each other read is. And the answer 429 to the launch itself says that no job was made. So the
    next poll makes the launch, and after a 429 the interval is longer. The break: one such answer takes the one new
    launch from the job."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()

    def on_sleep(number: int) -> None:
        if number == 1:
            rig.executor.end("job-1", "mount_failed")
            rig.executor.raises[call] = _once(PortUnavailable(answer, call))
        elif number == 3:
            _finish(rig, "job-2")

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == Compare(waited_seconds=waited)
    assert len(rig.executor.requests) == 2
    assert rig.errors == []


def test_a_failed_read_of_a_refusal_ends_the_fanout_at_the_next_poll(rig: Rig) -> None:
    """Spec D10: a job refused a match, and the first read of the refusal object fails. The next poll reads it: the
    fan-out ends with `delegate_refused` and the step is blocked. The break: a failed read lets a refusal go."""
    fanout = rig.open()
    _canary(rig, fanout)

    def on_sleep(number: int) -> None:
        if number == 1:
            _refuse(rig, 12)
            rig.store.raises["read"] = _once(PortUnavailable(NO_ANSWER, "read"))

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == NotMine(waited_seconds=60.0)
    assert rig.kinds() == [("delegate_refused", "error")]
    assert rig.executor.cancelled == ["job-1"]


@pytest.mark.parametrize("name", [MANIFEST_NAME, ROWS_NAME])
def test_a_store_that_lists_and_does_not_read_ends_the_fanout(rig: Rig, name: str) -> None:
    """T18, spec D15: each listing gets its answer, and no read of a manifest, or of a rows file, does. The outage
    counts from its first failed call, also with good listings in it, and after `api_outage_seconds` it ends the
    fan-out. The break: a good listing starts the count again, so the ask waits to the end of its budget."""
    with collected_spans() as spans:
        fanout = rig.open()
        _canary(rig, fanout)
        _finish(rig)
        rig.store.raises["read"] = lambda path: PortUnavailable(NO_ANSWER, "read") if path.endswith(name) else None
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=600.0)
        assert rig.time.sleeps == [30] * 20
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        assert "read" in _message(rig, "delegate_unavailable")
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "unavailable"


def test_a_failed_poll_keeps_the_interval(rig: Rig) -> None:
    """Spec D14: a poll that gets the answer 429 doubles the interval, also for the poll that an ask or a comparison
    makes before a wait. The break: each call of the loop polls again at once an API that asked for less."""
    fanout = rig.open()
    rig.time.seconds += 100
    rig.store.raises["list"] = PortUnavailable(RATE_LIMIT, "list")
    before = rig.store.calls.count(("list", f"out/results/{CODE}/"))
    assert rig.ask(fanout, 11) == Compare()
    fanout.compared(11, _local(11))
    assert rig.store.calls.count(("list", f"out/results/{CODE}/")) == before + 1


def test_a_launch_with_no_answer_is_not_made_again(rig: Rig) -> None:
    """Spec D14: the port gives `no answer` for a launch after it looked for the job and did not find it, so a job can
    still come. The fan-out makes no second one, and it goes on with what it has. The break: two jobs compute the
    same units."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()
    tried: list[Any] = []

    def no_answer(request: Any) -> BaseException:
        tried.append(request)
        return PortUnavailable(NO_ANSWER, "launch")

    def on_sleep(_number: int) -> None:
        rig.executor.end("job-1", "mount_failed")
        rig.executor.raises["launch"] = no_answer

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
    rig.time.seconds += 100
    assert rig.ask(fanout, 13) == NotMine()
    assert len(tried) == 1
    assert rig.kinds() == [("delegate_unavailable", "warning"), ("delegate_job_failed", "warning")]


class _LostLaunch(hf.HubClient):
    """A client of the Hub that loses the answer of each launch, and that gets a rate limit at the look for its job."""

    def __init__(self) -> None:  # no call of the base: no client of the Hub is made
        self.calls: list[str] = []

    def run_job(self, **_told: Any) -> str:
        self.calls.append("run_job")
        raise _hub_error(503)

    def list_jobs(self, **_told: Any) -> list[hf.HubJob]:
        self.calls.append("list_jobs")
        raise _hub_error(429)


def _hub_error(status: int) -> HfHubHTTPError:
    asked = httpx2.Request("POST", "https://huggingface.co/api/jobs/acct")
    return HfHubHTTPError("the answer of a test", response=httpx2.Response(status, request=asked))


def test_a_new_launch_is_not_made_again_after_a_rate_limit_of_the_look(rig: Rig) -> None:
    """Spec D15, with the executor of the Hub: the answer of the new launch is lost, and the look for its job gets a
    rate limit. The job can exist, so no later poll launches it again. The break: two jobs for the same units, and
    the first one has no row, no cost and no cancel."""
    hub = _LostLaunch()
    real = hf.HfExecutor(rig.config.hf, "", api=hub, sleep=lambda _seconds: None)
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()

    def on_sleep(_number: int) -> None:
        rig.executor.end("job-1", "mount_failed")
        rig.executor.launch = real.launch  # type: ignore[method-assign]

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
    rig.time.seconds += 1000
    assert rig.ask(fanout, 13) == NotMine()
    assert hub.calls == ["run_job", "list_jobs"]
    assert f"launch: {NO_ANSWER}" in _message(rig, "delegate_unavailable")


def test_a_refused_new_launch_is_the_last_one(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D10: after a launch that the Hub refused, the other jobs that ended with a fault get no new launch. The
    break: one refused call for each job, and one record of the same cause for each."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig:
        fanout = rig.open()
        jobs = rig.executor.job_ids()
        assert len(jobs) == 6 and rig.ask(fanout, 11) == Compare()
        refused: list[Any] = []

        def refuse(request: Any) -> BaseException:
            refused.append(request)
            return PortUnavailable(TOKEN, "launch")

        def fault(_number: int) -> None:
            for job in jobs:
                rig.executor.end(job, "mount_failed")

        rig.executor.raises["launch"] = refuse
        rig.time.on_sleep = fault
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
        assert len(refused) == 1
        assert [kind for kind, _severity in rig.kinds()].count("delegate_unavailable") == 1


@pytest.mark.parametrize("cause", [STORAGE_LIMIT, TOKEN])
def test_a_new_launch_that_the_hub_refuses_is_not_made_again(rig: Rig, cause: str) -> None:
    """Spec D14: a full account or a refused token does not get better with the next poll. The break: ten minutes of
    polls for an answer that is known."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()

    def on_sleep(_number: int) -> None:
        rig.executor.end("job-1", "mount_failed")
        rig.store.raises["put"] = PortUnavailable(cause, "put")

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
    assert len(rig.executor.requests) == 1
    assert rig.kinds() == [("delegate_unavailable", "warning"), ("delegate_job_failed", "warning")]


def test_fanout_row_after_a_call_that_failed(rig: Rig) -> None:
    """The seam of the loop (`compute.base`) with the real delegation object: an ask raises, so the loop computes the
    other matches with no ask, and the row of the fan-out says `failed`. The break: a fan-out that an error of the
    delegation code ended, with the end state `complete` beside the kind `delegate_failed`."""
    with (
        collected_spans() as spans,
        base._fanout_of(  # pyright: ignore[reportPrivateUsage]
            rig.delegation,
            FRAME,
            rig.cat,
            name=FRAME_STEP,
            run_id="run-1",
            control=rig.control,
            error=cast("Any", rig.record),
            now=rig.time.now,
            record_now=rig.record_now,
        ),
    ):
        held = base._FANOUT.get()  # pyright: ignore[reportPrivateUsage]
        assert held is not None
        fanout = held.fanout
        rig.time.seconds += 100
        rig.executor.raises["state"] = RuntimeError("a fault of the code")
        assert held.call("ask", lambda: fanout.ask(11, rig.control.should_stop), None, in_visit=True) is None
        rig.executor.raises.clear()
    assert rig.kinds() == [("delegate_failed", "error")]
    assert _fanout_row(spans)["end_state"] == "failed"


def test_fanout_row_of_a_close_that_raises(rig: Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D3, D17: the close is a guarded call too, so a close that raises gives its row the end state `failed`.
    The break: the pages show `complete` for a fan-out whose close failed."""
    with collected_spans() as spans:
        fanout = rig.open()

        def broken(_self: object, **_options: Any) -> None:
            raise RuntimeError("a fault of the code")

        monkeypatch.setattr(FanoutState, "record_ends", broken)
        with pytest.raises(RuntimeError, match="a fault of the code"):
            rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "failed"


def test_each_wait_ends_stage_limit(tmp_path: Path) -> None:
    """T18: the staging time ends after the stored part of the first match: the other matches get no job, and the
    kind names their number. The break: an upload that takes the time of the whole layer."""
    with Rig(tmp_path, config=_config(stage_seconds=60)) as rig:
        rig.slow_uploads(60)  # the upload of one stored part takes the whole staging time
        fanout = rig.open()
        assert rig.kinds() == [("delegate_stage_limit", "warning")]
        assert "2 of 3 matches" in _message(rig, "delegate_stage_limit")
        assert {unit.match_key for unit in rig.executor.job_file("job-1").units} == {11}  # the first canary
        assert rig.asks(fanout) == [Compare(), NotMine(), NotMine()]
        assert rig.time.sleeps == []


def test_each_wait_ends_budget(tmp_path: Path) -> None:
    """T18: when the budget of the fan-out ends, the asks that need a wait are "not mine", the kind names their
    number, and no job is cancelled. The break: a fan-out that takes the time of the local loop."""
    with Rig(tmp_path, soft_seconds=4000) as rig, collected_spans() as spans:
        fanout = rig.open()  # the budget is 4,000 s x 0.5
        assert rig.ask(fanout, 11) == Compare()
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=2000.0)
        assert rig.time.sleeps == [*([30] * 66), 20]  # the last wait ends with the budget
        assert rig.ask(fanout, 13) == NotMine()
        assert len(rig.time.sleeps) == 67
        assert rig.errors == []  # the kind is recorded once, at the close, with the number of the matches
        rig.close(fanout)
        assert rig.kinds() == [("delegate_wait_limit", "warning")]
        assert "2 matches" in _message(rig, "delegate_wait_limit")
        assert rig.executor.cancelled == []
        row = _fanout_row(spans)
        # The canary got "compare" and the loop told no local result: it counts as not reached (decision 5).
        assert (row["end_state"], row["wait_seconds"], row["local_matches"]) == ("wait_limit", 2000.0, 2)


def test_after_the_budget(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T49: after the end of the budget, an ask still makes a comparison whose results are there and serves a
    covered match, and an ask that needs a wait is "not mine" at once. The break: results that are there, and a
    match that is computed locally all the same."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path, soft_seconds=4000) as rig:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, _local(11))
        _finish(rig, *_jobs_of(rig, 11, 12))
        rig.time.seconds = 2500.0  # the budget of 2,000 s has ended
        assert isinstance(rig.ask(fanout, 12), Served)
        assert rig.ask(fanout, 13) == NotMine()
        assert rig.time.sleeps == []


def test_job_classes_and_actions_mount_failed(rig: Rig) -> None:
    """`mount_failed`: one new launch of the job, which is recorded at once. A second fault gets no launch. The
    break: a job that is launched again and again, or a new launch that the lake does not know."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()
    first = rig.executor.job_file("job-1")
    rig.time.on_sleep = lambda number: rig.executor.end(f"job-{number}", "mount_failed")
    assert rig.ask(fanout, 12) == NotMine(waited_seconds=60.0)
    assert len(rig.executor.requests) == 2
    second = rig.executor.job_file("job-2")
    assert (second.units, second.matches, second.max_workers) == (first.units, first.matches, None)
    assert rig.executor.requests[1].job_file != rig.executor.requests[0].job_file
    assert rig.recorded == [1, 2]  # `record_now` after the launch of the opening and after the new launch
    assert rig.kinds() == [("delegate_job_failed", "warning")]
    assert "mount_failed" in _message(rig, "delegate_job_failed")


def test_job_classes_and_actions_out_of_memory(rig: Rig) -> None:
    """`out_of_memory`: one new launch of the units with no valid result, with one worker in the job. The break: a
    unit that is computed twice, and a second job that dies of the same memory use."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()
    job = rig.executor.job_file("job-1")
    key = job.match(11).keys["pitch_control"]

    def only_13(unit: Any, _card: str) -> str | None:
        return "rows" if unit.match_key == 13 else None

    def on_sleep(number: int) -> None:
        if number == 1:
            # The job wrote the results of the match 13, and the rows file of one card of a unit of the match 11.
            write_results(rig.store, job, "job-1", _schemas(), outcome=only_13)
            rig.write(result_prefix(CODE, "pitch_control", 11, key, "p1", 1) + ROWS_NAME)
            rig.executor.end("job-1", "out_of_memory")
        else:
            _finish(rig, "job-2")

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == Compare(waited_seconds=60.0)  # the canary has no comparison yet
    second = rig.executor.job_file("job-2")
    assert second.max_workers == 1
    # A new attempt for the unit whose folder holds a file of the first job.
    assert sorted((unit.match_key, unit.period, unit.attempt) for unit in second.units) == [
        (11, 1, 2),
        (11, 2, 1),
        (12, 1, 1),
        (12, 2, 1),
    ]
    assert rig.errors == []


@pytest.mark.parametrize("end", ["timed_out", "other", "cancelled", None])
def test_job_classes_and_actions_fault(rig: Rig, end: EndClass | None) -> None:
    """`timed_out` and `other`: no new launch, and the kind names the class. A job that another program cancelled
    counts as a fault too, and so does a job whose state HF does not give any more (None). The break: a wait for the
    units of a job that has ended."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()
    executor = rig.executor
    rig.time.on_sleep = lambda _number: executor.forget("job-1") if end is None else executor.end("job-1", end)
    assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
    assert len(rig.executor.requests) == 1
    assert rig.kinds() == [("delegate_job_failed", "warning")]
    assert (end or "unknown") in _message(rig, "delegate_job_failed")


def test_storage_check_before_a_new_launch(rig: Rig) -> None:
    """T52, decision 11: a storage use above the limit at a new launch ends the fan-out. The break: a full account
    that gets one more job."""
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()

        def on_sleep(_number: int) -> None:
            rig.executor.storage_used = rig.config.hf.storage_limit_bytes - STORAGE_HEADROOM_BYTES + 1
            rig.executor.end("job-1", "mount_failed")

        rig.time.on_sleep = on_sleep
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
        assert len(rig.executor.requests) == 1
        assert rig.kinds() == [("delegate_unavailable", "warning")]
        assert STORAGE_LIMIT in _message(rig, "delegate_unavailable")
        calls = _port_calls(rig)
        assert rig.ask(fanout, 13) == NotMine()
        assert _port_calls(rig) == calls
        rig.close(fanout)
        assert _fanout_row(spans)["end_state"] == "unavailable"


def test_a_new_launch_follows_the_two_account_reads(rig: Rig) -> None:
    """T52: a new launch follows one read of the storage use and one count of the active jobs. A use of exactly the
    limit minus 20 GB is not above the limit. The break: a new launch with no check of the account."""
    fanout = rig.open()
    assert rig.ask(fanout, 11) == Compare()

    def on_sleep(number: int) -> None:
        if number == 1:
            rig.executor.storage_used = rig.config.hf.storage_limit_bytes - STORAGE_HEADROOM_BYTES
            rig.executor.end("job-1", "mount_failed")
        else:
            _finish(rig, "job-2")

    rig.time.on_sleep = on_sleep
    assert rig.ask(fanout, 12) == Compare(waited_seconds=60.0)
    calls = rig.executor.calls
    at = calls.index(("launch", "job-2"))
    assert calls[at - 2 : at] == [("storage_used_bytes", ""), ("active", "")]
    # one of each before the staging of the opening, one count before its launch, and one of each before the new launch
    assert (calls.count(("storage_used_bytes", "")), calls.count(("active", ""))) == (2, 3)


def test_account_cap_before_a_new_launch(tmp_path: Path) -> None:
    """A new launch is not made when the account has no room for a job. The fan-out goes on with the results that
    it has. The break: a new launch above the cap of the account."""
    with Rig(tmp_path, config=_config(account_jobs_cap=2)) as rig:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        other = JobState("other-1", "running", None, {}, rig.time.now(), rig.time.now(), None)

        def on_sleep(_number: int) -> None:
            rig.executor.others.extend([other, dataclasses.replace(other, job_id="other-2")])
            rig.executor.end("job-1", "mount_failed")

        rig.time.on_sleep = on_sleep
        assert rig.ask(fanout, 12) == NotMine(waited_seconds=30.0)
        assert len(rig.executor.requests) == 1
        assert rig.kinds() == [("delegate_unavailable", "warning"), ("delegate_job_failed", "warning")]
        assert ACCOUNT_CAP in _message(rig, "delegate_unavailable")
        assert rig.executor.cancelled == []


def test_canary_with_no_ask(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T51, decision 2: a first canary whose visit ends before its ask has no comparison. The next match of its
    class is compared, and the match after that is served. The break: a fan-out that raises, or a class that
    counts as covered with no comparison."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        _finish(rig)
        rig.time.seconds += 100
        assert rig.ask(fanout, 12) == Compare()
        fanout.compared(12, _local(12))
        assert isinstance(rig.ask(fanout, 13), Served)
        rig.close(fanout, no_ask=(11,))
        row = _fanout_row(spans)
        assert (row["compared_matches"], row["served_matches"], row["local_matches"]) == (1, 1, 1)
        assert rig.errors == []


def test_unit_lost_and_raised(rig: Rig) -> None:
    """A unit with no valid result after the end of its job, and a unit in which the step raised: the match goes to
    the local loop, and the kind says why. The break: a match that is served with the rows of one period only."""
    fanout = rig.open()
    _finish(rig, outcome=_lost_and_raised)
    rig.time.seconds += 100
    assert rig.asks(fanout) == [Compare(), NotMine(), NotMine()]
    assert rig.kinds() == [("delegate_unit_lost", "warning"), ("delegate_unit_raised", "warning")]
    assert "job-1" in _message(rig, "delegate_unit_lost")
    assert "1 unit" in _message(rig, "delegate_unit_lost")
    assert "match 13" in _message(rig, "delegate_unit_raised")
    assert "ValueError" in _message(rig, "delegate_unit_raised")
    assert rig.time.sleeps == []


@pytest.mark.parametrize("when", ["before compared", "in a later ask", "at the close"])
@pytest.mark.parametrize(
    ("outcome", "kind", "reason"),
    [("raised", "delegate_unit_raised", "unit_raised"), ("no_visit", "delegate_unit_lost", "unit_lost")],
)
def test_a_first_canary_with_a_unit_that_gave_no_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, when: str, outcome: str, kind: str, reason: str
) -> None:
    """G4, D10: the step raised in the job and gave rows here, so the job is not like this machine. The kind says it
    once, at each time at which the results of a compared match can come. The break: a first canary that gets no
    comparison, with no error kind in the run."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)

    def of_unit(unit: Any, _card: str) -> str | None:
        return outcome if (unit.match_key, unit.period) == (11, 1) else "rows"

    with Rig(tmp_path) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        if when == "before compared":
            _finish(rig, outcome=of_unit)
            rig.time.seconds += 100
        fanout.compared(11, _local(11))
        if when != "before compared":
            assert rig.kinds() == []
            _finish(rig, outcome=of_unit)
            rig.time.seconds += 100
        if when != "at the close":
            assert rig.ask(fanout, 12) == Compare()  # the class has no cover: the next match is compared
            assert rig.kinds() == [(kind, "warning")]
        rig.close(fanout)
        assert rig.kinds() == [(kind, "warning")]
        message = _message(rig, kind)
        assert "match 11" in message and "no comparison" in message
        assert _sources(spans)[: len(CARDS)] == _of(11, "local", reason)


def test_a_result_with_other_bytes_is_lost(rig: Rig) -> None:
    """A rows file whose bytes do not have the SHA-256 of its manifest is no result. The break: rows that the
    store changed are served."""
    fanout = rig.open()
    _canary(rig, fanout)
    _finish(rig)
    key = rig.executor.job_file("job-1").match(12).keys["shape_graphs"]
    target = rig.file(result_prefix(CODE, "shape_graphs", 12, key, "p2", 1) + ROWS_NAME)
    data = bytearray(target.read_bytes())
    data[-9] ^= 0xFF  # the same size, other bytes
    target.write_bytes(bytes(data))
    assert rig.ask(fanout, 12) == NotMine()
    assert rig.kinds() == [("delegate_unit_lost", "warning")]
    assert "match 12" in _message(rig, "delegate_unit_lost")
    assert isinstance(rig.ask(fanout, 13), Served)


def test_rate_limit_doubles_the_poll(tmp_path: Path) -> None:
    """After a rate-limit answer of a port, the wait between two polls doubles, up to 300 s. The break: a fan-out
    that keeps its pace against an API that asked for less."""
    with Rig(tmp_path, config=_config(api_outage_seconds=100_000)) as rig:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        rig.store.raises["list"] = PortUnavailable(RATE_LIMIT, "list")

        def on_sleep(number: int) -> None:
            rig.stop = number == 6

        rig.time.on_sleep = on_sleep
        with pytest.raises(ComputeAbandoned):
            rig.ask(fanout, 12)
        assert rig.time.sleeps == [30, 60, 120, 240, 300, 300]
        assert rig.errors == []


@pytest.mark.parametrize("step", [FRAME, LINE], ids=["frame group", "line_breaking"])
def test_stored_results_start_no_job_and_are_still_compared(rig: Rig, step: Any) -> None:
    """Spec D5: a match with stored results needs no job, and it is still compared or served. The break: a quiet
    night computes each match again in a job, or serves stored results with no comparison in this run."""
    first = rig.open(step)
    _finish(rig, step=step)
    rig.close(first)
    with collected_spans() as spans:
        second = rig.open(step, run_id="run-2", delegation=rig.new_delegation())
        assert len(rig.executor.requests) == 1
        assert rig.ask(second, 11) == Compare()
        second.compared(11, _local(11, step=step))
        answers = [rig.ask(second, key) for key in (12, 13)]
        assert [type(answer) for answer in answers] == [Served, Served]
        assert [sorted(answer.results) for answer in answers] == [sorted(_schemas(step))] * 2
        rig.close(second)
        row = _fanout_row(spans)
        assert (row["end_state"], row["job_matches"], row["jobs"]) == ("below_min", 0, 0)
        assert (row["compared_matches"], row["served_matches"]) == (1, 2)
        assert rig.errors == []
        assert rig.time.sleeps == []


def test_a_fanout_with_no_job_answers_not_mine(tmp_path: Path) -> None:
    """A fan-out that starts no job, and has no stored result, gives each match to the local loop with no wait.
    The break: a quiet night that waits for jobs that do not exist."""
    with Rig(tmp_path, config=_config(min_matches=4)) as rig:
        fanout = rig.open()
        rows = [(key,) for key in (13, 12, 11)]
        assert list(fanout.order(rows, lambda row: row[0])) == rows
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        assert rig.time.sleeps == []
        assert rig.errors == []


# --- the rows of a fan-out (plan Task 10) ---------------------------------------------------------------------------

SourceTuple = tuple[int, str, str, str | None]


def _sources(spans: Sequence[ReadableSpan], run_id: str = "run-1") -> list[SourceTuple]:
    """The source rows that a drain makes of the finished spans: the match key, the card, the source, the reason."""
    rows = delegate_rows(spans, run_id)["ops_delegate_matches"]
    return sorted(
        ((row["match_key"], row["card"], row["source"], row["reason"]) for row in rows), key=lambda row: row[:2]
    )


def _of(match_key: int, source: str, reason: str | None = None, cards: Sequence[str] = CARDS) -> list[SourceTuple]:
    """The source rows of one match that has the same source for each of the cards."""
    return [(match_key, card, source, reason) for card in cards]


def _units(spans: Sequence[ReadableSpan], run_id: str = "run-1") -> list[dict[str, Any]]:
    return delegate_rows(spans, run_id)["ops_delegate_units"]


def _store_jobs(rig: Rig, spans: Sequence[ReadableSpan], run_id: str = "run-1", kind: str | None = None) -> None:
    """Write the job rows of the finished spans into the lake of the rig, as a publish of the run does."""
    rows = [row for row in delegate_rows(spans, run_id)["ops_delegate_jobs"] if kind is None or row["row_kind"] == kind]
    history.write_card_rows(rig.conn, "ops_delegate_jobs", rows)


def test_source_rows_served_and_compared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D17: a compared match has one `compared` row for each stale card, and a served match one `served` row.
    A card that is current has no row. A served row has the seconds and the CPU model of the unit rows of its card; a
    compared row has neither. The break: a lake that cannot say where the rows of a card came from."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        _one_stale_card(rig, 13)
        fanout = rig.open()
        _finish(rig)
        rig.time.seconds += 100
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, _local(11))
        assert [type(rig.ask(fanout, key)) for key in (12, 13)] == [Served, Served]
        rig.close(fanout)
        assert _sources(spans) == [*_of(11, "compared"), *_of(12, "served"), (13, "shape_graphs", "served", None)]
        rows = delegate_rows(spans)["ops_delegate_matches"]
        for row in rows:
            units = [
                unit for unit in _units(spans) if (unit["match_key"], unit["card"]) == (row["match_key"], row["card"])
            ]
            seconds = sum(unit[f"{phase}_seconds"] for unit in units for phase in ("check", "build", "score"))
            assert len(units) == 2 and seconds > 0
            models = ", ".join(sorted({unit["cpu_model"] for unit in units}))
            told = (pytest.approx(seconds), models) if row["source"] == "served" else (None, None)
            assert (row["unit_seconds"], row["cpu_model"]) == told
        assert {(row["run_id"], row["step"]) for row in rows} == {("run-1", FRAME_STEP)}
        assert len({row["span_id"] for row in rows}) == 3  # one span for a match


def test_source_rows_of_lost_and_raised_units(rig: Rig) -> None:
    """Spec D17: the reasons `unit_lost` and `unit_raised`, and the unit row of a unit in which the step raised.
    The break: a night of local compute with no reason in the lake."""
    with collected_spans() as spans:
        fanout = rig.open()
        _finish(rig, outcome=_lost_and_raised)
        rig.time.seconds += 100
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, _local(11))
        assert [rig.ask(fanout, key) for key in (12, 13)] == [NotMine(), NotMine()]
        rig.close(fanout)
        assert _sources(spans) == [
            *_of(11, "compared"),
            *_of(12, "local", "unit_lost"),
            *_of(13, "local", "unit_raised"),
        ]
        of_13 = {(row["period"], row["outcome"], row["error_type"]) for row in _units(spans) if row["match_key"] == 13}
        assert of_13 == {(1, "raised", "ValueError"), (2, "rows", None)}
        row = _fanout_row(spans)
        assert (row["compared_matches"], row["served_matches"], row["local_matches"]) == (1, 0, 2)


def test_source_rows_not_staged(tmp_path: Path) -> None:
    """Spec D17: the reason `not_staged` for a match whose stored part the staging time did not reach."""
    with Rig(tmp_path, config=_config(stage_seconds=60)) as rig, collected_spans() as spans:
        rig.slow_uploads(60)
        fanout = rig.open()
        assert rig.asks(fanout) == [Compare(), NotMine(), NotMine()]
        rig.close(fanout)
        assert _sources(spans) == [*_of(12, "local", "not_staged"), *_of(13, "local", "not_staged")]


def test_source_rows_no_job(tmp_path: Path) -> None:
    """Spec D17: the reason `no_job` for a stale match of a fan-out that started no job for it."""
    with Rig(tmp_path, config=_config(min_matches=4)) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.asks(fanout) == [NotMine(), NotMine(), NotMine()]
        rig.close(fanout)
        assert _sources(spans) == [
            *_of(11, "local", "no_job"),
            *_of(12, "local", "no_job"),
            *_of(13, "local", "no_job"),
        ]
        assert _fanout_row(spans)["local_matches"] == 3


def _job_times_out(rig: Rig) -> None:
    rig.time.on_sleep = lambda _number: rig.executor.end("job-1", "timed_out")


def _store_gives_no_answer(rig: Rig) -> None:
    rig.store.raises["list"] = PortUnavailable(NO_ANSWER, "list")


@pytest.mark.parametrize(
    ("reason", "waited", "limits", "cause"),
    [
        ("job_failed", 30.0, {}, _job_times_out),
        ("wait_limit", 2000.0, {"soft_seconds": 4000}, None),
        ("ended", 630.0, {}, _store_gives_no_answer),
    ],
)
def test_source_rows_after_a_wait(
    tmp_path: Path, reason: str, waited: float, limits: dict[str, Any], cause: Callable[[Rig], None] | None
) -> None:
    """Spec D17, the reason of a match that goes to the local loop after an ask that waited: `job_failed` when its job
    ended with a fault and no further launch, `wait_limit` at the end of the budget of the fan-out, and `ended` when
    the fan-out has ended."""
    with Rig(tmp_path, **limits) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        if cause is not None:
            cause(rig)
        assert [rig.ask(fanout, key) for key in (12, 13)] == [NotMine(waited_seconds=waited), NotMine()]
        rig.close(fanout)
        assert _sources(spans) == [*_of(12, "local", reason), *_of(13, "local", reason)]


def test_source_rows_no_plan(tmp_path: Path) -> None:
    """Decision 6: a match with no plan has one `local` row with the reason `no_plan` for each card of the step:
    a match that the plan does not hold, and each match of a fan-out that ended before its plan."""
    with Rig(tmp_path / "alive") as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 99) == NotMine()
        rig.close(fanout)
        assert _sources(spans) == _of(99, "local", "no_plan")
    with Rig(tmp_path / "dead", private=False) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert rig.asks(fanout, (11, 12)) == [NotMine(), NotMine()]
        rig.close(fanout)
        assert _sources(spans) == [*_of(11, "local", "no_plan"), *_of(12, "local", "no_plan")]


@pytest.mark.parametrize("at_the_close", [False, True], ids=["in a later ask", "at the close"])
def test_one_source_row_for_a_card(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, at_the_close: bool) -> None:
    """Decision 5: a first canary has one row for a card, `compared`, when its comparison is made in a later ask and
    when it is made at the close. The break: a canary with two rows for one card, or with none."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        _canary_compared(rig, at_the_close=at_the_close)
        assert _sources(spans) == [*_of(11, "compared"), *([] if at_the_close else _of(12, "served"))]


@pytest.mark.parametrize(
    ("end", "reason"), [("timed_out", "job_failed"), (None, "wait_limit")], ids=["its job failed", "its job runs"]
)
def test_one_source_row_for_a_told_match_with_no_comparison(rig: Rig, end: EndClass | None, reason: str) -> None:
    """Decision 5: a "compare" match that the loop told, and whose comparison was not made, has one row for a card
    at the close: `local`, with the reason that an ask gives for the same state of its units. The close records no
    kind for the job: nothing waits for it any more. The break: a match that the loop computed, with no row."""
    with collected_spans() as spans:
        fanout = rig.open()
        _canary(rig, fanout)
        if end is not None:
            rig.executor.end("job-1", end)
        rig.close(fanout)
        assert _sources(spans) == _of(11, "local", reason)
        row = _fanout_row(spans)
        assert (row["compared_matches"], row["local_matches"]) == (0, 1)
        assert rig.errors == []
        assert len(rig.executor.requests) == 1  # the close makes no new launch


def test_a_told_match_has_rows_for_the_told_cards_only(rig: Rig) -> None:
    """A "compare" match whose visit computed one of its cards, and failed before the other, has a row for the card
    that the loop told. The break: a `local` row for a card that no visit computed."""
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        fanout.compared(11, {"shape_graphs": _local(11)["shape_graphs"]})
        rig.close(fanout)
        assert _sources(spans) == [(11, "shape_graphs", "local", "wait_limit")]


def test_a_compare_match_of_an_abandoned_visit_has_no_source_row(rig: Rig) -> None:
    """Decision 5: a "compare" match whose visit was abandoned, so the loop told no local result, counts as not
    reached. The break: a row that says `local` for rows that no one computed."""
    with collected_spans() as spans:
        fanout = rig.open()
        assert rig.ask(fanout, 11) == Compare()
        rig.close(fanout)
        assert _sources(spans) == []
        assert _fanout_row(spans)["local_matches"] == 0


@pytest.mark.parametrize("at_the_close", [False, True], ids=["in a later ask", "at the close"])
def test_unit_rows_of_a_first_canary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, at_the_close: bool) -> None:
    """Spec D17: the unit rows of a first canary are stored with its match key, in the span of its match, when its
    comparison is made in the ask of another match and when it is made at the close. The break: unit rows of the
    canary under the key of the match whose ask made the comparison, or no unit row."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path) as rig, collected_spans() as spans:
        _canary_compared(rig, at_the_close=at_the_close)
        rows = [row for row in _units(spans) if row["match_key"] == 11]
        assert sorted((row["card"], row["period"]) for row in rows) == [
            (card, period) for card in CARDS for period in (1, 2)
        ]
        assert {row["job_id"] for row in rows} == set(_jobs_of(rig, 11))
        assert {(row["outcome"], row["rows"], row["attempt"], row["cpu_model"]) for row in rows} == {
            ("rows", 2, 1, TEST_CPU)
        }
        assert {row["match_key"] for row in _units(spans)} == ({11} if at_the_close else {11, 12})
        span_of = {row["match_key"]: row["span_id"] for row in delegate_rows(spans)["ops_delegate_matches"]}
        assert {row["span_id"] for row in rows} == {span_of[11]}


def test_unit_rows_for_a_result_of_an_earlier_run(rig: Rig) -> None:
    """Spec D17: a unit result that the job of an earlier run made has a row in the run that reads it, with the job
    id of its manifest. The break: a served match with no unit row, because this run launched no job."""
    first = rig.open()
    _finish(rig)
    rig.close(first)
    with collected_spans() as spans:
        second = rig.open(run_id="run-2", delegation=rig.new_delegation())
        assert rig.ask(second, 11) == Compare()
        second.compared(11, _local(11))
        assert isinstance(rig.ask(second, 12), Served)
        rig.close(second)
        rows = _units(spans, "run-2")
        assert sorted((row["match_key"], row["card"], row["period"]) for row in rows) == [
            (key, card, period) for key in (11, 12) for card in CARDS for period in (1, 2)
        ]
        assert {(row["run_id"], row["job_id"]) for row in rows} == {("run-2", "job-1")}


def test_rows_of_the_unasked_matches(rig: Rig) -> None:
    """Spec D17: `close(unasked=...)` stores one `local` row with the reason `ended` for each stale card of each
    such match, and `no_plan` for a match with no plan. The break: a match that the loop reached and that the lake
    does not know."""
    _one_stale_card(rig, 12)
    with collected_spans() as spans:
        rig.close(rig.open(), unasked=(12, 13, 99))
    assert _sources(spans) == [
        (12, "shape_graphs", "local", "ended"),
        *_of(13, "local", "ended"),
        *_of(99, "local", "no_plan"),
    ]
    assert _fanout_row(spans)["local_matches"] == 3


def test_rows_of_the_matches_with_no_ask(rig: Rig) -> None:
    """T51: `close(no_ask=...)` stores one `local` row with the reason `no_ask` for each stale card of each such
    match, and `no_plan` for a match with no plan. The break: a visit that ended before its ask, with no row."""
    _one_stale_card(rig, 12)
    with collected_spans() as spans:
        rig.close(rig.open(), no_ask=(12, 13, 99))
    assert _sources(spans) == [
        (12, "shape_graphs", "local", "no_ask"),
        *_of(13, "local", "no_ask"),
        *_of(99, "local", "no_plan"),
    ]


def test_job_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D17: a job has a `launched` row in a span that has ended when `open` returns, and an `ended` row from
    the close of the run that first reads its final state, with its times, its end class and its rate. A job that
    still runs has no `ended` row. The break: a job whose spend the lake cannot count."""
    monkeypatch.setattr(predict, "SECONDS", HEAVY)
    with Rig(tmp_path, config=_config(max_jobs=3)) as rig, collected_spans() as spans:
        fanout = rig.open()
        assert sorted(row["job_id"] for row in _jobs(spans, "launched")) == ["job-1", "job-2", "job-3"]
        assert _jobs(spans, "ended") == []
        rig.time.seconds += 50
        rig.executor.end("job-1")
        rig.executor.end("job-2", "timed_out")
        rig.close(fanout)
        ended = sorted(_jobs(spans, "ended"), key=lambda row: row["job_id"])
        assert [(row["job_id"], row["end_class"], row["launched_run_id"]) for row in ended] == [
            ("job-1", "completed", "run-1"),
            ("job-2", "timed_out", "run-1"),
        ]
        for row, request in zip(ended, rig.executor.requests, strict=False):
            assert (row["step"], row["flavor"], row["timeout_seconds"]) == (
                FRAME_STEP,
                "cpu-upgrade",
                request.timeout_seconds,
            )
            assert (row["rate_usd_per_hour"], row["rate_table_date"]) == (0.03, RATE_TABLE_DATE)
            assert (row["created_at"], row["started_at"]) == (rig.time.start, rig.time.start)
            assert row["ended_at"] == rig.time.start + timedelta(seconds=50)
        assert len(_jobs(spans, "launched")) == 3  # the close makes no second `launched` row


@pytest.mark.parametrize(
    ("end", "end_class"), [("timed_out", "timed_out"), (None, "cancelled")], ids=["it has ended", "it still runs"]
)
def test_job_that_outlives_its_run(rig: Rig, end: EndClass | None, end_class: str) -> None:
    """T42: a job that runs at the end of its run gets its `ended` row from the next run that opens a fan-out, with
    the run id of its launch, in a span that has ended when `open` returns. A job that still runs then is cancelled
    by the cleaning of that opening. The break: a job with no end in the lake, whose spend counts for ever as the
    most that it can cost."""
    with collected_spans() as spans:
        rig.close(rig.open())
        assert [row["row_kind"] for row in delegate_rows(spans)["ops_delegate_jobs"]] == ["launched"]
        _store_jobs(rig, spans)
    if end is not None:
        rig.executor.end("job-1", end)
    with collected_spans() as spans:
        second = rig.open(run_id="run-2", delegation=rig.new_delegation())
        (row,) = _jobs(spans, "ended")
        assert (row["job_id"], row["launched_run_id"], row["end_class"]) == ("job-1", "run-1", end_class)
        assert (row["step"], row["flavor"], row["timeout_seconds"]) == (
            FRAME_STEP,
            "cpu-upgrade",
            rig.executor.requests[0].timeout_seconds,
        )
        assert row["created_at"] == rig.time.start
        assert row["ended_at"] is not None
        rig.close(second)
        assert [row["job_id"] for row in _jobs(spans, "ended")] == ["job-1"]  # the job of this run still runs


@pytest.mark.parametrize("earlier", [False, True], ids=["a job of this run", "a job of an earlier run"])
def test_job_that_hf_no_longer_knows(rig: Rig, earlier: bool) -> None:
    """T48: a job whose state the executor does not give any more has an `ended` row with the end class `unknown`
    and no times, from the close of its run or from the opening of a later run. The break: a job that stays
    `launched` for ever."""
    with collected_spans() as spans:
        first = rig.open()
        if not earlier:
            rig.executor.forget("job-1")
        rig.close(first)
        rows = _jobs(spans, "ended")
        _store_jobs(rig, spans)
    if earlier:
        assert rows == []
        rig.executor.forget("job-1")
        with collected_spans() as spans:
            rig.open(run_id="run-2", delegation=rig.new_delegation())
            rows = _jobs(spans, "ended")
    (row,) = rows
    assert (row["job_id"], row["end_class"], row["launched_run_id"]) == ("job-1", "unknown", "run-1")
    assert (row["created_at"], row["started_at"], row["ended_at"]) == (None, None, None)
    assert (row["step"], row["flavor"]) == (FRAME_STEP, "cpu-upgrade")


def test_one_ended_row_for_a_job_in_a_run(rig: Rig) -> None:
    """A run with two fan-outs makes one `ended` row for a job: for the job of an earlier run that both openings
    find in the lake, and for its own job whose end its first fan-out recorded. The break: two `ended` rows for a
    job, so its spend counts twice."""
    with collected_spans() as spans:
        rig.close(rig.open())
        _store_jobs(rig, spans)
    rig.executor.end("job-1", "timed_out")
    delegation = rig.new_delegation()
    with collected_spans() as spans:
        frame = rig.open(run_id="run-2", delegation=delegation)
        _store_jobs(rig, spans, "run-2", kind="launched")  # the launch of the job of this run is published at once
        rig.executor.end("job-2", "timed_out")
        rig.close(frame, delegation=delegation)
        rig.open(LINE, run_id="run-2", delegation=delegation)
        assert sorted(row["job_id"] for row in _jobs(spans, "ended")) == ["job-1", "job-2"]


def test_a_failed_state_read_of_an_earlier_job_stops_no_opening(rig: Rig) -> None:
    """The read of the jobs of earlier runs is bookkeeping. A state read that fails makes no row, so a later opening
    reads the job again, and the opening goes on. The break: a fan-out that starts no job because an old job cannot
    be read."""
    with collected_spans() as spans:
        rig.close(rig.open())
        _store_jobs(rig, spans)
    rig.executor.end("job-1", "timed_out")
    rig.executor.raises["state"] = PortUnavailable(NO_ANSWER, "state")
    with collected_spans() as spans:
        rig.open(run_id="run-2", delegation=rig.new_delegation())
        assert _jobs(spans, "ended") == []
        assert len(rig.executor.requests) == 2
        assert rig.errors == []
