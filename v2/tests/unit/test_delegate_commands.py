"""`lakehouse delegate purge` and the lease of `lakehouse delegate prove` (delegation spec D13, D19; plan Task 12,
tests T34 and T35). The proof of real matches is in `tests/e2e/test_delegate_local.py`.

The breaks these catch: a command of the delegation that runs beside a run that holds the lease; a purge that
deletes without the typed name of the bucket, that deletes in the bucket of another lake, that takes the owner mark
or a stored part with `--blocks`, that leaves a running job of the lake to write into the empty bucket, that deletes
before a cancelled job has ended, or that says "purged" while objects are left; and a command that names no error
kind when a port cannot be used.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, cast

import pytest
from delegatekit import FakeTime, FolderStore, ScriptedExecutor
from lakekit import LakeKit
from runkit import NOW, active, save_delegate, save_settings

from lakehouse.config.model import DelegateConfig, DelegateHfConfig, Settings
from lakehouse.config.store import ConfigStore
from lakehouse.delegate import kinds
from lakehouse.delegate import prove as prove_module
from lakehouse.delegate.clean import block
from lakehouse.delegate.identity import check_owner, lake_id
from lakehouse.delegate.jobs import LAKE_LABEL, RUN_LABEL, STEP_LABEL
from lakehouse.delegate.layout import BLOCK_ROOT, OWNER_MARK, block_path
from lakehouse.delegate.plan import MatchPlan, PeriodFacts
from lakehouse.delegate.ports import NO_ANSWER, TOKEN, JobState, PortUnavailable
from lakehouse.delegate.prove import PROOF_LABEL, prove
from lakehouse.delegate.purge import purge
from lakehouse.errors import ConflictError
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import Lease

CODE_ID = "c" * 64
FRAMES = "pitch_control+shape_graphs"
NAMESPACE, BUCKET = "owner", "lake-staging"
OTHER_LAKE = "f" * 32
#: One object of each place of the layout of spec D13, without the owner mark and the block.
STAGED = (
    f"in/code/{CODE_ID}",
    "in/bundles/7/abc/manifest.json",
    "in/fanouts/run-1/line_breaking/jobs/1.json",
    f"out/results/{CODE_ID}/pitch_control/7/key/match/1/manifest.json",
    "out/proofs/0123456789ab/x/manifest.json",
    "doctor/probe-1",
)
BLOCK = block_path(CODE_ID, FRAMES)


def _settings(storage: Storage, *, named: bool = True, mode: str = "off") -> Settings:
    """The saved settings of the lake. The delegation is off: a purge needs the name of the bucket, not the mode."""
    save_settings(storage, [active("idsse_public")])
    hf = DelegateHfConfig(namespace=NAMESPACE, bucket=BUCKET) if named else DelegateHfConfig()
    save_delegate(storage, DelegateConfig.model_validate({"mode": mode, "hf": hf}))
    return ConfigStore(storage).load()[0]


@dataclass
class _Bucket:
    """A lake, the folder forms of the two ports of its staging bucket, and what a purge said and asked."""

    storage: Storage
    settings: Settings
    store: FolderStore
    executor: ScriptedExecutor
    lines: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    asked: list[str] = field(default_factory=list[str])
    opened: int = 0
    time: FakeTime = field(default_factory=FakeTime)

    def ports(self) -> tuple[ScriptedExecutor, FolderStore]:
        self.opened += 1
        return self.executor, self.store

    def purge(self, *, blocks_only: bool = False, answer: str = BUCKET) -> int:
        def confirm(question: str) -> str:
            self.asked.append(question)
            return answer

        return purge(
            self.storage,
            self.settings,
            blocks_only=blocks_only,
            confirm=confirm,
            env={},
            out=lambda line: self.lines.append(json.loads(line)),
            ports=self.ports,
            clock=self.time.clock,
            sleep=self.time.sleep,
        )

    def deleted(self) -> list[str]:
        return [path for call, path in self.store.calls if call == "delete"]

    def events(self) -> list[str]:
        return [str(line["event"]) for line in self.lines]


@pytest.fixture
def bucket(kit: LakeKit, tmp_path: Path) -> _Bucket:
    """A bucket of this lake with its owner mark, one block, and one object of each other place of the layout."""
    store = FolderStore(tmp_path / "bucket")
    check_owner(store, lake_id(kit.storage))
    for path in STAGED:
        store.put(path, b"x")
    block(store, CODE_ID, FRAMES, ())
    store.calls.clear()
    return _Bucket(kit.storage, _settings(kit.storage), store, ScriptedExecutor(store))


EVERYTHING = sorted([*STAGED, OWNER_MARK, BLOCK])


def test_the_fixture_bucket_holds_each_place_of_the_layout(bucket: _Bucket) -> None:
    assert bucket.store.paths() == EVERYTHING and BLOCK.startswith(BLOCK_ROOT)


# --- the sample of a proof (plan decision 20) -----------------------------------------------------------------------


def _plan(match_key: int, provider: str) -> MatchPlan:
    return MatchPlan(
        row=None,
        match_key=match_key,
        provider=provider,
        record_keys=(),
        hashes={},
        keys={},
        stale=(),
        check_seconds=0.0,
    )


class _SizedFacts:
    """The facts of each match of a test: one period with the player rows of the test."""

    def __init__(self, player_rows: dict[int, int]) -> None:
        self._rows = player_rows

    def of(self, plan: MatchPlan) -> tuple[PeriodFacts, ...]:
        return (
            PeriodFacts(
                period=1,
                player_rows=self._rows[plan.match_key],
                team_ids=frozenset[int | None](),
                ball_rows=0,
                repeated_ball_frames=0,
                keeper_teams=frozenset[int](),
                actions=0,
                actions_without_period=0,
            ),
        )


def _sample(player_rows: dict[int, int], providers: dict[int, str], current: set[int]) -> set[int]:
    plans = {match_key: _plan(match_key, provider) for match_key, provider in providers.items()}
    facts = cast("Any", _SizedFacts(player_rows))
    return prove_module._sample(facts, plans, current)  # pyright: ignore[reportPrivateUsage] - the rule of the sample


def test_the_sample_is_the_smallest_and_the_largest_match_of_each_provider() -> None:
    """Plan decision 20: the match with the fewest and the match with the most player rows of each provider."""
    rows = {1: 300, 2: 100, 3: 200, 4: 50, 5: 70, 6: 60, 7: 9}
    providers = {1: "idsse", 2: "idsse", 3: "idsse", 4: "skillcorner", 5: "skillcorner", 6: "skillcorner", 7: "pff"}
    assert _sample(rows, providers, set(rows)) == {2, 1, 4, 5, 7}  # a provider with one match gives that match


def test_the_sample_takes_matches_that_the_lake_holds_rows_for() -> None:
    """A match with no current card has no reference in the lake, so it proves nothing: the sample takes the
    smallest and the largest match with a current card. A provider with no such match gives its two matches all the
    same, and the proof then names them as not current."""
    rows = {1: 10, 2: 20, 3: 30, 4: 40, 5: 5, 6: 6, 7: 7}
    providers = {1: "idsse", 2: "idsse", 3: "idsse", 4: "idsse", 5: "skillcorner", 6: "skillcorner", 7: "skillcorner"}
    assert _sample(rows, providers, {2, 3}) == {2, 3, 5, 7}


# --- the result of a proof (spec D19) -------------------------------------------------------------------------------

_CARDS: tuple[str, ...] = ("equal", "different", "refused", "not_proven", "not_current")


@pytest.mark.parametrize(
    ("counts", "strict", "result"),
    [
        ((3, 0, 0, 0, 0), True, "equal"),
        ((3, 0, 0, 0, 0), False, "equal"),
        ((3, 1, 0, 0, 0), False, "different"),
        ((3, 0, 1, 0, 0), False, "different"),  # a job that refuses a match of the lake is no equal proof
        ((3, 1, 0, 2, 1), True, "different"),  # a difference is told before a card with no result
        ((3, 0, 0, 1, 0), False, "incomplete"),  # one card with no result: the proof did not see each card
        ((0, 0, 0, 2, 0), False, "incomplete"),
        ((0, 0, 0, 0, 0), False, "incomplete"),  # nothing compared is nothing proven
        ((0, 0, 0, 0, 4), False, "incomplete"),  # a lake with no current card: no card has a reference
        ((3, 0, 0, 0, 1), False, "equal"),  # `--sample` and `--all` take the lake as it is, and name the card
        ((3, 0, 0, 0, 1), True, "incomplete"),  # a match that the caller named must be proven in each card
    ],
)
def test_the_result_of_a_proof(counts: tuple[int, ...], strict: bool, result: str) -> None:
    told = dict(zip(_CARDS, counts, strict=True))
    found = prove_module._result(told, stopped=False, strict=strict)  # pyright: ignore[reportPrivateUsage]
    assert found == result


def test_a_proof_that_stopped_has_the_result_stopped() -> None:
    """A stop comes before the cards: a proof that stopped after an equal card did not prove its matches."""
    for counts in ((3, 0, 0, 0, 0), (3, 1, 0, 0, 0), (0, 0, 0, 0, 0)):
        told = dict(zip(_CARDS, counts, strict=True))
        assert prove_module._result(told, stopped=True, strict=False) == "stopped"  # pyright: ignore[reportPrivateUsage]


# --- the lease (T34, T35) -------------------------------------------------------------------------------------------


def _hold_the_lease(storage: Storage) -> Lease:
    lease = Lease.acquire(storage, holder_id="a run of the test", run_id="run-of-the-test")
    assert lease is not None
    return lease


def test_prove_takes_the_lease(bucket: _Bucket, tmp_path: Path) -> None:
    """T34: a run holds the lease, so a proof must not start: no nightly and no proof stage at the same time."""
    lease = _hold_the_lease(bucket.storage)
    try:
        with pytest.raises(ConflictError, match="delegate prove needs the lease, and a run holds it"):
            prove(
                bucket.storage,
                bucket.settings,
                DelegateConfig.model_validate({"mode": "hf", "hf": bucket.settings.delegate.hf}),
                matches="all",
                env={},
                work_dir=tmp_path / "work",
                out=lambda line: bucket.lines.append(json.loads(line)),
                ports=bucket.ports,
            )
    finally:
        lease.release()
    assert (bucket.opened, bucket.store.calls, bucket.executor.calls, bucket.lines) == (0, [], [], [])


def test_purge_takes_the_lease(bucket: _Bucket) -> None:
    lease = _hold_the_lease(bucket.storage)
    try:
        with pytest.raises(ConflictError, match="delegate purge needs the lease, and a run holds it"):
            bucket.purge()
    finally:
        lease.release()
    assert (bucket.opened, bucket.store.calls, bucket.asked) == (0, [], [])
    assert bucket.store.paths() == EVERYTHING


def test_a_purge_with_no_ports_makes_the_hf_ports_from_its_environment(bucket: _Bucket) -> None:
    """With no `ports` a command makes the HF ports, which need the two tokens of its environment (spec D12). An
    environment with no token is `delegate_unavailable`: nothing is asked, and nothing is deleted."""
    asked: list[str] = []

    def confirm(question: str) -> str:
        asked.append(question)
        return BUCKET

    code = purge(
        bucket.storage,
        bucket.settings,
        blocks_only=False,
        confirm=confirm,
        env={},
        out=lambda line: bucket.lines.append(json.loads(line)),
    )
    assert (code, asked) == (1, [])
    assert bucket.lines == [{"event": "stopped", "kind": kinds.UNAVAILABLE, "message": f"open: {TOKEN}"}]
    assert bucket.store.paths() == EVERYTHING and bucket.store.calls == []


def test_a_command_holds_the_lease_with_a_heartbeat_and_frees_it(
    bucket: _Bucket, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The break: a proof of some hours whose lease ends after ten minutes, so a nightly starts beside it."""
    started: list[str] = []

    def start(lease: Lease) -> None:
        started.append(lease.run_id)

    monkeypatch.setattr(Lease, "start_heartbeat", start)
    assert bucket.purge(answer="no") == 1
    assert len(started) == 1 and started[0].startswith("purge-")
    lease = Lease.acquire(bucket.storage, holder_id="the next run", run_id="run-after")
    assert lease is not None
    lease.release()


# --- purge (T35) ----------------------------------------------------------------------------------------------------


def test_purge_deletes_every_object_the_blocks_and_the_mark(bucket: _Bucket) -> None:
    assert bucket.purge() == 0
    assert bucket.store.paths() == []
    assert sorted(bucket.deleted()) == EVERYTHING
    assert bucket.deleted()[-1] == OWNER_MARK  # last: a purge that stops in its middle leaves a bucket of this lake
    [question] = bucket.asked
    assert f"{NAMESPACE}/{BUCKET}" in question and f"{len(EVERYTHING)} objects" in question
    assert bucket.lines == [
        {
            "event": "purged",
            "bucket": f"{NAMESPACE}/{BUCKET}",
            "blocks_only": False,
            "deleted": len(EVERYTHING),
            "cancelled_jobs": 0,
        }
    ]


@pytest.mark.parametrize("answer", ["", "yes", "y", f"{NAMESPACE}/{BUCKET}", BUCKET.upper(), "lake-stagin"])
def test_a_purge_with_another_answer_than_the_name_of_the_bucket_deletes_nothing(bucket: _Bucket, answer: str) -> None:
    assert bucket.purge(answer=answer) == 1
    assert bucket.store.paths() == EVERYTHING and bucket.deleted() == []
    assert bucket.events() == ["not_confirmed"]
    assert bucket.executor.cancelled == []


def test_the_answer_of_a_purge_can_end_with_a_line_end(bucket: _Bucket) -> None:
    """The answer comes from a terminal line."""
    assert bucket.purge(answer=f"{BUCKET}\n") == 0
    assert bucket.store.paths() == []


def test_purge_blocks_deletes_the_block_objects_only(bucket: _Bucket) -> None:
    other = block_path("d" * 64, "line_breaking")
    bucket.store.put(other, b"{}")
    assert bucket.purge(blocks_only=True) == 0
    assert bucket.store.paths() == sorted([*STAGED, OWNER_MARK])
    assert sorted(bucket.deleted()) == sorted([BLOCK, other])
    [question] = bucket.asked
    assert "the blocks" in question and "2 objects" in question and "every object" not in question
    assert bucket.lines[-1]["event"] == "purged" and bucket.lines[-1]["blocks_only"] is True
    assert bucket.lines[-1]["deleted"] == 2


def test_purge_blocks_lists_the_block_folder_only(bucket: _Bucket) -> None:
    """`--blocks` must not depend on a listing of the whole bucket: its listing names the folder of the blocks."""
    bucket.purge(blocks_only=True)
    assert {prefix for call, prefix in bucket.store.calls if call == "list"} == {BLOCK_ROOT}


@pytest.mark.parametrize("blocks_only", [False, True])
def test_purge_stops_on_the_mark_of_another_lake(bucket: _Bucket, blocks_only: bool) -> None:
    """Spec D13: the bucket is of another lake, so this lake deletes nothing in it, and it asks nothing."""
    bucket.store.put(OWNER_MARK, json.dumps({"schema_version": 1, "lake_id": OTHER_LAKE}).encode())
    bucket.store.calls.clear()
    assert bucket.purge(blocks_only=blocks_only) == 1
    assert bucket.store.paths() == EVERYTHING and bucket.deleted() == [] and bucket.asked == []
    [line] = bucket.lines
    assert (line["event"], line["kind"]) == ("stopped", kinds.WRONG_LAKE)
    assert OTHER_LAKE in line["message"] and lake_id(bucket.storage) in line["message"]
    assert bucket.executor.cancelled == []


def test_purge_of_a_lake_with_no_id_stops_on_a_mark(kit: LakeKit, tmp_path: Path) -> None:
    """A lake gets its id at its first fan-out and writes the mark then. A mark before that is of another lake."""
    store = FolderStore(tmp_path / "bucket")
    check_owner(store, OTHER_LAKE)
    store.put(BLOCK, b"{}")
    found = _Bucket(kit.storage, _settings(kit.storage), store, ScriptedExecutor(store))
    assert found.purge(blocks_only=True) == 1
    assert found.store.paths() == sorted([OWNER_MARK, BLOCK])
    assert (found.lines[0]["event"], found.lines[0]["kind"]) == ("stopped", kinds.WRONG_LAKE)


@pytest.mark.parametrize("has_id", [False, True])
def test_purge_of_a_bucket_with_no_mark(kit: LakeKit, tmp_path: Path, has_id: bool) -> None:
    """A bucket with no mark is free (spec D13): its objects are of no other lake. A lake that has its id purges it
    too: no mark is not the mark of another lake."""
    if has_id:
        lake_id(kit.storage)
    store = FolderStore(tmp_path / "bucket")
    store.put(BLOCK, b"{}")
    found = _Bucket(kit.storage, _settings(kit.storage), store, ScriptedExecutor(store))
    assert found.purge(blocks_only=True) == 0
    assert found.store.paths() == []


def test_purge_with_nothing_to_delete_asks_nothing(kit: LakeKit, tmp_path: Path) -> None:
    store = FolderStore(tmp_path / "bucket")
    found = _Bucket(kit.storage, _settings(kit.storage), store, ScriptedExecutor(store))
    assert found.purge() == 0
    assert found.asked == [] and found.lines[-1]["deleted"] == 0


def test_purge_without_a_named_bucket_is_an_error(kit: LakeKit, tmp_path: Path) -> None:
    store = FolderStore(tmp_path / "bucket")
    found = _Bucket(kit.storage, _settings(kit.storage, named=False), store, ScriptedExecutor(store))
    with pytest.raises(ValueError, match=r"delegate\.hf\.bucket"):
        found.purge()
    assert found.opened == 0
    lease = Lease.acquire(kit.storage, holder_id="the next run", run_id="run-after")
    assert lease is not None  # the error came before the lease, or the lease is free again
    lease.release()


def _job(job_id: str, labels: dict[str, str], stage: str = "running") -> JobState:
    return JobState(job_id, cast("Any", stage), None, labels, NOW, NOW, None)


def _jobs(lake: str) -> Sequence[JobState]:
    return (
        _job("of-a-run", {LAKE_LABEL: lake, RUN_LABEL: "run-1", STEP_LABEL: "line_breaking"}),
        _job("of-a-proof", {LAKE_LABEL: lake, PROOF_LABEL: "0123456789ab", STEP_LABEL: "line_breaking"}),
        _job("of-another-lake", {LAKE_LABEL: OTHER_LAKE, RUN_LABEL: "run-1", STEP_LABEL: "line_breaking"}),
        _job("of-another-program", {}),
    )


def test_purge_cancels_the_active_jobs_of_this_lake_before_it_deletes(bucket: _Bucket) -> None:
    """A job of this lake that still runs would write its results into the bucket after the delete."""
    bucket.executor.others.extend(_jobs(lake_id(bucket.storage)))
    order: list[str] = []
    bucket.executor.raises["cancel"] = lambda job_id: order.append(f"cancel {job_id}")
    bucket.store.raises["delete"] = lambda path: order.append("delete")
    assert bucket.purge() == 0
    assert bucket.executor.cancelled == ["of-a-run", "of-a-proof"]
    assert order[:2] == ["cancel of-a-run", "cancel of-a-proof"] and set(order[2:]) == {"delete"}
    assert bucket.lines[-1]["cancelled_jobs"] == 2


class _SlowEnd(ScriptedExecutor):
    """An executor whose cancelled jobs run on until the test ends them, as a job does that writes its last files."""

    def __init__(self, store: FolderStore, jobs: Sequence[JobState]) -> None:
        super().__init__(store, others=jobs)

    def cancel(self, job_id: str) -> None:
        self.calls.append(("cancel", job_id))
        self.cancelled.append(job_id)

    def end_all(self) -> None:
        self.others = [dataclasses.replace(job, stage="ended", end_class="cancelled") for job in self.others]


def test_purge_deletes_after_the_ends_of_the_jobs_that_it_cancelled(bucket: _Bucket) -> None:
    """A cancelled job can write until it has ended. The purge waits for the ends and lists the bucket again, so an
    object of the last seconds of a job is deleted too. The break: private rows stay in a bucket that is "purged"."""
    late = "out/proofs/0123456789ab/late/rows.parquet"
    executor = _SlowEnd(bucket.store, _jobs(lake_id(bucket.storage)))
    bucket.executor = executor

    def on_sleep(number: int) -> None:
        assert "delete" not in [name for name, _path in bucket.store.calls]
        if number == 2:
            bucket.store.put(late, b"x")
            executor.end_all()

    bucket.time.on_sleep = on_sleep
    assert bucket.purge() == 0
    assert bucket.time.sleeps == [30, 30]
    assert late in bucket.deleted() and bucket.store.paths() == []
    assert bucket.lines[-1]["deleted"] == len(EVERYTHING) + 1


def test_purge_names_a_job_that_does_not_end(bucket: _Bucket) -> None:
    """The wait has a limit: `api_outage_seconds`. The purge then deletes what is there, names each job that can still
    write, and fails. The break: a purge that waits with no end, or that says "purged" beside a running job."""
    bucket.executor = _SlowEnd(bucket.store, _jobs(lake_id(bucket.storage)))
    assert bucket.purge() == 1
    assert sum(bucket.time.sleeps) == bucket.settings.delegate.hf.api_outage_seconds
    assert bucket.store.paths() == []
    [line] = bucket.lines
    assert (line["event"], line["what"], line["objects"]) == ("left", [], 0)
    assert [what.split(":")[0] for what in line["jobs"]] == ["the job of-a-run", "the job of-a-proof"]


def test_purge_names_a_job_whose_end_it_cannot_read(bucket: _Bucket) -> None:
    executor = _SlowEnd(bucket.store, _jobs(lake_id(bucket.storage))[:1])
    executor.raises["state"] = PortUnavailable(NO_ANSWER, "state")
    bucket.executor = executor
    assert bucket.purge() == 1
    assert bucket.store.paths() == []
    assert NO_ANSWER in bucket.lines[-1]["jobs"][0]


def test_purge_waits_once_for_a_port_that_is_down(bucket: _Bucket) -> None:
    """After an outage of `api_outage_seconds` the purge asks for no further job: it names each one. The break: a
    purge that holds the run lease for four minutes for each job."""
    executor = _SlowEnd(bucket.store, _jobs(lake_id(bucket.storage)))
    asked: list[str] = []

    def dead(job_id: str) -> BaseException:
        asked.append(job_id)
        return PortUnavailable(NO_ANSWER, "state")

    executor.raises["state"] = dead
    bucket.executor = executor
    assert bucket.purge() == 1
    assert set(asked) == {"of-a-run"}
    left = [what.split(" (")[0] for what in bucket.lines[-1]["jobs"]]
    assert left == ["the job of-a-run: its end is not known", "the job of-a-proof: its end is not known"]


def test_purge_blocks_cancels_no_job(bucket: _Bucket) -> None:
    """The results and the stored parts stay with `--blocks`, so a running job loses nothing."""
    bucket.executor.others.extend(_jobs(lake_id(bucket.storage)))
    assert bucket.purge(blocks_only=True) == 0
    assert bucket.executor.cancelled == [] and bucket.executor.calls == []


def test_a_purge_that_is_not_confirmed_cancels_no_job(bucket: _Bucket) -> None:
    bucket.executor.others.extend(_jobs(lake_id(bucket.storage)))
    assert bucket.purge(answer="no") == 1
    assert bucket.executor.cancelled == []


@pytest.mark.parametrize("call", ["read", "list", "delete"])
def test_purge_names_a_store_that_cannot_be_used(bucket: _Bucket, call: str) -> None:
    bucket.store.raises[call] = PortUnavailable(NO_ANSWER, call)
    assert bucket.purge() == 1
    *waits, line = bucket.lines
    assert (line["event"], line["kind"]) == ("stopped", kinds.UNAVAILABLE)
    assert call in line["message"] and NO_ANSWER in line["message"]
    # the purge waits for the port as a fan-out does, and it says so at each wait
    assert {(wait["event"], wait["phase"], wait["cause"]) for wait in waits} == {("waiting", call, NO_ANSWER)}
    assert sum(bucket.time.sleeps) == bucket.settings.delegate.hf.api_outage_seconds
    assert bucket.store.paths() == EVERYTHING  # a call that raises changes nothing


def test_purge_names_the_objects_that_are_left(bucket: _Bucket) -> None:
    """A delete that the store did not make is no purge: the command says what is left, and it fails."""

    class _Keeps(FolderStore):
        def delete(self, paths: Sequence[str]) -> None:
            super().delete([path for path in paths if path != STAGED[0]])

    bucket.store = _Keeps(bucket.store.root)
    assert bucket.purge() == 1
    assert bucket.store.paths() == [STAGED[0]]
    [line] = bucket.lines
    assert (line["event"], line["what"], line["objects"]) == ("left", [STAGED[0]], 1)


def test_purge_works_with_the_mode_hf(kit: LakeKit, tmp_path: Path) -> None:
    store = FolderStore(tmp_path / "bucket")
    store.put(BLOCK, b"{}")
    found = _Bucket(kit.storage, _settings(kit.storage, mode="hf"), store, ScriptedExecutor(store))
    assert found.purge(blocks_only=True) == 0
    assert found.store.paths() == []
