"""The deploy form of the lease (local-install spec §12.6 with plan amendment PA-1; plan Task 7).

A deploy takes the lease through the same generation chain as a run, with a run id `deploy-<run id form>`. The breaks
these catch: a refused deploy that leaves a skip record (an `ops_runs` row for something that never was a run); a
deploy that reads as a run; a refused run that does not name the deploy; a deploy generation between two runs that
leaves an object of either run without its own anchor interval; a deploy on an HF lake (a lease ledger), which takes no
lake lease; a deploy id that the lease's run-id rule refuses; and a generation object that an older reader, whose model
forbids extra fields, cannot read (PA-1: no `kind` field, the prefix tells).
"""

from __future__ import annotations

import json
import os
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from lakehouse.errors import ConfigError
from lakehouse.runs.run import new_run_id
from lakehouse.storage.keys import RootMap, StorageRootInfo
from lakehouse.storage.lease import (
    DEPLOY_RUN_ID_PREFIX,
    SKIP_PREFIX,
    Lease,
    LeaseHolder,
    LeaseState,
    SkipRecord,
    anchor_intervals,
    is_deploy_run_id,
    lease_holder,
    lease_key,
    marker_key,
    unreadable_generation,
)
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake

NOW = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
DEPLOY = f"{DEPLOY_RUN_ID_PREFIX}20261201T080013Z-5965e2e7"
RUN = "20261201T075900Z-0000aaaa"


class _Clock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now


def _lake(tmp_path: Path) -> LocalStorage:
    roots = RootMap(
        lake=StorageRootInfo(local_path=tmp_path / "lake", hf_bucket=None, s3_bucket_path=None),
        restricted=StorageRootInfo(local_path=tmp_path / "lake-restricted", hf_bucket=None, s3_bucket_path=None),
    )
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=tmp_path / "boot.json")
    return LocalStorage(roots)


def _stamp(storage: LocalStorage, key: str, when: datetime) -> None:
    """Give a lake object a storage time (the intervals compare storage times, which a fast test cannot space)."""
    path = storage.roots.lake.local_path
    assert path is not None
    os.utime(path / key, (when.timestamp(), when.timestamp()))


def _skips(storage: LocalStorage) -> list[SkipRecord]:
    return [SkipRecord.model_validate_json(storage.get("lake", info.key)) for info in storage.list("lake", SKIP_PREFIX)]


def test_a_refused_deploy_writes_no_skip_record(tmp_path: Path) -> None:
    storage, clock = _lake(tmp_path), _Clock(NOW)
    run = Lease.acquire(storage, holder_id="run@host:1", run_id=RUN, clock=clock)
    assert run is not None
    assert Lease.acquire(storage, holder_id="deploy@host:2", run_id=DEPLOY, clock=clock, record_skip=False) is None
    assert _skips(storage) == []
    run.release()


def test_a_deploy_generation_reads_as_a_deploy(tmp_path: Path) -> None:
    storage, clock = _lake(tmp_path), _Clock(NOW)
    assert lease_holder(storage, clock=clock) is None  # no generation yet
    deploy = Lease.acquire(storage, holder_id="deploy@host:2", run_id=DEPLOY, clock=clock, record_skip=False)
    assert deploy is not None
    assert lease_holder(storage, clock=clock) == LeaseHolder("deploy", DEPLOY, "deploy@host:2", NOW, True)
    deploy.release()
    held = lease_holder(storage, clock=clock)
    assert held is not None and (held.kind, held.live) == ("deploy", False)


def test_a_run_refused_during_a_deploy_names_the_deploy(tmp_path: Path) -> None:
    storage, clock = _lake(tmp_path), _Clock(NOW)
    deploy = Lease.acquire(storage, holder_id="deploy@host:2", run_id=DEPLOY, clock=clock, record_skip=False)
    assert deploy is not None
    assert Lease.acquire(storage, holder_id="run@host:1", run_id=RUN, clock=clock) is None
    [skip] = _skips(storage)
    assert skip.blocking_run_id == DEPLOY
    assert skip.reason.startswith("skipped: a deploy held the lease")
    deploy.release()


def test_every_object_of_the_runs_around_a_deploy_stays_covered(tmp_path: Path) -> None:
    storage, clock = _lake(tmp_path), _Clock(NOW)
    t1, t2, t3 = NOW, NOW + timedelta(minutes=10), NOW + timedelta(minutes=20)
    for when, run_id, written in ((t1, "run1", "bronze/one.bin"), (t2, DEPLOY, None), (t3, "run3", "bronze/three.bin")):
        clock.now = when
        lease = Lease.acquire(storage, holder_id="h@host:1", run_id=run_id, clock=clock, record_skip=False)
        assert lease is not None
        _stamp(storage, marker_key(lease.generation), when)
        if written is not None:  # a deploy writes no lake object in its interval
            storage.put("lake", written, b"x")
            _stamp(storage, written, when + timedelta(minutes=1))
        lease.release()
    intervals = anchor_intervals(storage)

    def covering(key: str) -> set[str]:
        modified = storage.stat("lake", key).modified
        return {interval.run_id for interval in intervals if interval.covers(modified)}

    assert covering("bronze/one.bin") == {"run1"}
    assert covering("bronze/three.bin") == {"run3"}


def test_a_deploy_on_a_ledger_lake_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = _lake(tmp_path)
    monkeypatch.setattr(storage, "lease_ledger", lambda: object())  # an HF lake: the fence of record is a ledger
    with pytest.raises(ConfigError, match="HF lake"):
        Lease.acquire(storage, holder_id="deploy@host:2", run_id=DEPLOY, clock=_Clock(NOW), record_skip=False)
    assert _skips(storage) == []


def test_the_deploy_id_has_the_run_id_form() -> None:
    deploy_id = DEPLOY_RUN_ID_PREFIX + new_run_id(NOW)  # how the deploy builds its id (Task 12)
    assert re.fullmatch(r"deploy-\d{8}T\d{6}Z-[0-9a-f]{8}", deploy_id)
    assert is_deploy_run_id(deploy_id) and not is_deploy_run_id(new_run_id(NOW))


def test_an_older_reader_sees_a_released_deploy_generation_as_released(tmp_path: Path) -> None:
    storage, clock = _lake(tmp_path), _Clock(NOW)
    deploy = Lease.acquire(storage, holder_id="deploy@host:2", run_id=DEPLOY, clock=clock, record_skip=False)
    assert deploy is not None
    deploy.release()
    raw = storage.get("lake", lease_key(deploy.generation))
    assert set(json.loads(raw)) == set(LeaseState.model_fields)  # today's fields only: the run-id prefix tells
    assert LeaseState.model_validate_json(raw).released


def test_an_unreadable_newest_generation_is_named(tmp_path: Path) -> None:
    """Doctor check 10 reports it (Task 7 ruling); `lease_holder` reads past it as no holder."""
    storage, clock = _lake(tmp_path), _Clock(NOW)
    assert unreadable_generation(storage) is None  # no generation yet
    lease = Lease.acquire(storage, holder_id="run@host:1", run_id=new_run_id(NOW), clock=clock)
    assert lease is not None
    lease.release()
    assert unreadable_generation(storage) is None  # the newest generation reads
    storage.put("lake", lease_key(7), b'{"partial')
    assert unreadable_generation(storage) == lease_key(7)
    assert lease_holder(storage, clock=clock) is None
