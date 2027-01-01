"""The run side of the compute delegation (delegation spec D16, D2; plan Tasks 1 and 9).

A run keeps the content hash of each frame read from its first compute layer to the end of its second one, so the
second layer does not hash the frames of a match again (spec G7, T14).

A run and a reparse give their delegation object to both compute layers, with a function that stores and publishes
the records of a fan-out at once (plan decisions 29 and 32).
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from typing import Any, cast

import duckdb
import pytest
from computekit import run_fake
from delegatekit import FANOUT_TEST_CONFIG
from lakekit import CountingConnection, LakeKit
from runkit import NOW, FakeParser, active, good_dbt, save_settings

from lakehouse.card_rows import CardRowBuffer
from lakehouse.compute import input_key as ik
from lakehouse.compute.base import ComputeOutcome, Fanout
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.config.model import load_defaults
from lakehouse.delegate.fanout import JobDelegation
from lakehouse.delegate.open import open_delegation
from lakehouse.delegate.ports import Executor, StagingStore
from lakehouse.runs import run as run_module
from lakehouse.runs.checkpoint import CheckpointPolicy
from lakehouse.runs.run import reparse_matches

MODULE = "idsse_public"
_MK = 7
_RECORD_KEYS = (7, 70)


@pytest.fixture
def frames() -> Iterator[CountingConnection]:
    """A lake that holds the frames view as a table with one match."""
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS lake")
    conn.execute(
        "CREATE TABLE lake.main.fct_tracking_frames "
        "(canonical_match_key BIGINT, provider VARCHAR, match_key BIGINT, x DOUBLE)"
    )
    conn.execute("INSERT INTO lake.main.fct_tracking_frames VALUES (7, 'idsse', 7, 1.5), (7, 'idsse', 70, 2.5)")
    yield CountingConnection(conn)
    conn.close()


def _frame_hash(frames: CountingConnection) -> str:
    return ik.read_content_hash(
        cast(duckdb.DuckDBPyConnection, frames), FRAME_INPUT_READS[0], _MK, "idsse", record_keys=_RECORD_KEYS
    )


class _HashingStep:
    """A fake compute step that reads the content hash of the first frame read of one match."""

    output_table = "hashing_values"
    input_select = "+fct_tracking_frames"

    def __init__(self, frames: CountingConnection, seen: list[str], *, layer: int) -> None:
        self._frames = frames
        self._seen = seen
        self.layer = layer
        self.name = f"hashing_l{layer}"

    @property
    def code_modules(self) -> dict[str, tuple[str, ...]]:
        return {self.name: ("lakehouse.compute.control",)}

    def __call__(
        self, cat: Any, *, run_id: str, caps: Any, now: Any, error: Any, control: Any = None
    ) -> ComputeOutcome:
        self._seen.append(_frame_hash(self._frames))
        return ComputeOutcome(step=self.name, matches=0, rows=0, empty_matches=0, failed_matches=0)


def test_finish_keeps_the_frame_hashes_over_both_layers(kit: LakeKit, frames: CountingConnection) -> None:
    """T14: a step of layer 1 and a step of layer 2 hash the frames of one match once together."""
    seen: list[str] = []
    result = run_fake(
        kit, dbt=good_dbt, compute=[_HashingStep(frames, seen, layer=1), _HashingStep(frames, seen, layer=2)]
    )
    assert result.status == "ok"
    assert len(seen) == 2
    assert seen[0] == seen[1]
    assert len(frames.executed) == 1


def test_finish_keeps_nothing_after_the_compute(kit: LakeKit, frames: CountingConnection) -> None:
    seen: list[str] = []
    run_fake(kit, dbt=good_dbt, compute=[_HashingStep(frames, seen, layer=1), _HashingStep(frames, seen, layer=2)])
    assert len(frames.executed) == 1  # the run kept the hash: the case of this test exists
    frames.executed.clear()
    assert _frame_hash(frames) == seen[0]
    assert len(frames.executed) == 1  # a call after the run reads again


# --- the delegation object of a run (plan Task 9) ---------------------------------------------------------------------


class _Delegation:
    """A delegation object that opens no fan-out. It keeps the step and the run id of each opening, and it gives
    the `record_now` of an opening to `at_open`."""

    def __init__(self, at_open: Callable[[Callable[[], None]], None] | None = None) -> None:
        self.opened: list[tuple[str, str]] = []
        self._at_open = at_open

    def open(
        self, step: Any, cat: Any, *, run_id: str, control: Any, error: Any, now: Any, record_now: Callable[[], None]
    ) -> Fanout | None:
        self.opened.append((step.name, run_id))
        if self._at_open is not None:
            self._at_open(record_now)
        return None

    def close(self, fanout: Fanout, *, failed: bool, unasked: Sequence[int], no_ask: Sequence[int]) -> None:
        raise AssertionError("no fan-out was opened")


def _two_layers(frames: CountingConnection, seen: list[str]) -> list[_HashingStep]:
    return [_HashingStep(frames, seen, layer=1), _HashingStep(frames, seen, layer=2)]


def test_run_gives_the_delegation_to_the_compute(kit: LakeKit, frames: CountingConnection) -> None:
    """The delegation object of a run opens the fan-out of each step, in both compute layers."""
    seen: list[str] = []
    delegation = _Delegation()
    result = run_fake(kit, dbt=good_dbt, compute=_two_layers(frames, seen), delegation=delegation)
    assert result.status == "ok"
    assert delegation.opened == [("hashing_l1", result.run_id), ("hashing_l2", result.run_id)]
    assert len(seen) == 2  # each step ran after its opening


def test_reparse_gives_the_delegation_to_the_compute(kit: LakeKit, frames: CountingConnection) -> None:
    """Plan decision 29: a reparse runs the compute layers too, so it delegates as a run does."""
    save_settings(kit.storage, [active(MODULE)])
    seen: list[str] = []
    delegation = _Delegation()
    result = reparse_matches(
        storage=kit.storage,
        parsers={"idsse": FakeParser("idsse")},
        target="all",
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=good_dbt,
        compute=_two_layers(frames, seen),
        delegation=delegation,
    )
    assert result.status == "ok"
    assert delegation.opened == [("hashing_l1", result.run_id), ("hashing_l2", result.run_id)]
    assert len(seen) == 2


def test_run_with_no_dbt_step_opens_no_fanout(kit: LakeKit, frames: CountingConnection) -> None:
    """Review focus 2: a run with no dbt step has no compute layer, so it opens no fan-out."""
    seen: list[str] = []
    delegation = _Delegation()
    result = run_fake(kit, dbt=None, compute=_two_layers(frames, seen), delegation=delegation)
    assert result.status == "ok"
    assert delegation.opened == []
    assert seen == []


class _Drains(CardRowBuffer):
    """A card buffer that counts its drains."""

    drains = 0

    def drain(self, conn: duckdb.DuckDBPyConnection, *, run_id: str) -> int:
        self.drains += 1
        return super().drain(conn, run_id=run_id)


def test_record_now_publishes_a_checkpoint(
    kit: LakeKit, frames: CountingConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Plan decision 32: the `record_now` of a run drains the card buffer and publishes one version with the reason
    `delegate_launch`. The second call publishes too, and no match was written since the first."""
    policies: list[CheckpointPolicy] = []

    class _Policy(CheckpointPolicy):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            policies.append(self)

    monkeypatch.setattr(run_module, "CheckpointPolicy", _Policy)
    buffer = _Drains(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    calls: list[tuple[int, list[tuple[str, str]]]] = []

    def at_open(record_now: Callable[[], None]) -> None:
        [policy] = policies
        for _ in range(2):
            drains, published = buffer.drains, len(policy.published)
            record_now()
            made = [(record.kind, record.reason) for record in policy.published[published:]]
            calls.append((buffer.drains - drains, made))

    seen: list[str] = []
    result = run_fake(
        kit,
        dbt=good_dbt,
        compute=[_HashingStep(frames, seen, layer=1)],
        card_rows=buffer,
        delegation=_Delegation(at_open),
    )
    assert result.status == "ok"
    assert calls == [(1, [("in_run", "delegate_launch")]), (1, [("in_run", "delegate_launch")])]
    [policy] = policies
    assert [record.reason for record in policy.published].count("delegate_launch") == 2


def test_open_delegation(kit: LakeKit) -> None:
    """With `mode: off` a run gets no delegation object. With `mode: hf` it gets one, and no port is made at that
    call: a run with no token starts, and its first fan-out tells the missing token."""
    made: list[str] = []

    def ports() -> tuple[Executor, StagingStore]:
        made.append("ports")
        raise AssertionError("no port is made before the first opening")

    off = load_defaults("laptop")
    assert off.delegate.mode == "off"
    assert open_delegation(off, kit.storage, {}, ports=ports) is None
    assert open_delegation(off, kit.storage, {}) is None
    on = off.model_copy(update={"delegate": FANOUT_TEST_CONFIG})
    assert isinstance(open_delegation(on, kit.storage, {}, ports=ports), JobDelegation)
    assert isinstance(open_delegation(on, kit.storage, {}), JobDelegation)  # no token is read, and no port module
    assert made == []
