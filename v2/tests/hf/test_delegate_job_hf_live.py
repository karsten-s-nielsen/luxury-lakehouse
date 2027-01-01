"""T23 (delegation spec §5.2, §5.3 run 1; plan Task 14): two real HF Jobs on a synthetic bundle.

The test launches jobs from the machine that runs it (the marker `hf_launch`), with the two tokens of the delegation.
It makes the synthetic lake of `delegatekit`, stages one match of it in a scratch bucket through the real ports, and
launches two jobs of the frame step. Job 1 runs to its end, and the test holds what a real job must show: a private
bucket, a launch with no secret, a job with no token and a read-only input mount, the archive check, the write check,
valid results, and rows that equal the rows of the local step by the rule of spec D9. Job 2 is the same job file
with the attempt 2. The test cancels it at once: one job cannot show both its write check and a cancel.

The test also shows what the coordinator and the Hub client write to disk during the uploads and the reads (spec G8,
U7, U17): no match data is uploaded before this run. It writes one record file with the facts of the run.

It runs once, behind the owner's yes (plan Task 19 Step 4). The namespace and the scratch bucket come from two plain
variables that no file of the repository sets. Without them the test fails before it makes a port, so a start of
this file by mistake launches nothing. The scratch bucket must have no owner mark: a bucket with a mark serves a
lake, and this test writes into no such bucket. The test writes only below paths of its own, and it removes them at
its end.
"""

from __future__ import annotations

import dataclasses
import json
import os
import tempfile
import time
import uuid
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final, cast

import pytest
from delegatekit import IDSSE_SOURCE, delegate_lake, entry_of, match_keys, no_sleep, units_of
from diskkit import Snapshot, changed_folders, new_files, probes, snapshot
from huggingface_hub import HfApi, constants
from lakekit import LakeKit
from secretseal import SESSION_ENV

from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import MatchBronze
from lakehouse.compute.control import UNBOUNDED
from lakehouse.config.model import DelegateHfConfig
from lakehouse.delegate import hf
from lakehouse.delegate.archive import code_archive
from lakehouse.delegate.bundle import STORED_READS, view_closure
from lakehouse.delegate.compare import compare_card
from lakehouse.delegate.identity import lake_id, read_owner
from lakehouse.delegate.jobs import labels
from lakehouse.delegate.layout import RESULT_ROOT, proof_prefix, result_prefix
from lakehouse.delegate.limits import POLL_SECONDS
from lakehouse.delegate.plan import period_facts, plan_step
from lakehouse.delegate.ports import Executor, JobState, PortUnavailable, StagingStore, StoredObject, private_ports
from lakehouse.delegate.prove import ProofStore, lake_rows
from lakehouse.delegate.results import MANIFEST_NAME, UnitResult, newest_valid, read_manifest, valid, with_rows
from lakehouse.delegate.stage import Stage
from lakehouse.logging import install_secret_masking
from lakehouse.schedule.hf_jobs import JOBS_TOKEN_ENV

pytestmark = [
    pytest.mark.hf,
    pytest.mark.hf_launch,
    pytest.mark.secrets("LAKEHOUSE_HF_JOBS_TOKEN", "LAKEHOUSE_HF_STAGING_TOKEN"),
]

#: The namespace that runs the jobs, and the scratch bucket of the test. No file of the repository sets them.
NAMESPACE_ENV: Final = "LAKEHOUSE_DELEGATE_TEST_NAMESPACE"
BUCKET_ENV: Final = "LAKEHOUSE_DELEGATE_TEST_BUCKET"
#: Where the record of the test goes. With no value it goes into the base folder of the test session.
RECORD_ENV: Final = "LAKEHOUSE_DELEGATE_TEST_RECORD"
RECORD_NAME: Final = "delegate-two-real-jobs.json"

#: The arguments of a launch call. A secret or a variable of the environment of a job would be one more name.
LAUNCH_ARGUMENTS: Final = frozenset(
    {
        "image",
        "command",
        "flavor",
        "timeout",
        "scheduling_timeout",
        "attempts",
        "name",
        "labels",
        "volumes",
        "namespace",
    }
)
#: The wait for the end of a job after its own limits: the time that the Hub needs to tell the end.
END_MARGIN_SECONDS: Final = 300.0
#: The lines at the end of the log of job 1 that the record keeps.
LOG_TAIL: Final = 200


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def _go_on() -> bool:
    return True


@pytest.fixture
def target() -> DelegateHfConfig:
    """The namespace and the scratch bucket of the test. A variable with no value fails the test here: before the
    lake is made, and before a port is made."""
    missing = [name for name in (NAMESPACE_ENV, BUCKET_ENV) if not os.environ.get(name)]
    if missing:
        pytest.fail(
            f"{' and '.join(missing)} must name the namespace and the scratch bucket of this test: "
            "without them it launches nothing",
            pytrace=False,
        )
    return DelegateHfConfig(namespace=os.environ[NAMESPACE_ENV], bucket=os.environ[BUCKET_ENV])


@pytest.fixture
def masked(declared_secrets_only: None) -> Iterator[None]:
    """Mask the two tokens of this test in each log record and in the output. The session masking of this folder
    is installed before the seal gives a token of the credentials file, so it does not know them."""
    install_secret_masking(os.environ)
    try:
        yield
    finally:
        install_secret_masking(SESSION_ENV)


@pytest.fixture
def lake(target: DelegateHfConfig, tmp_path_factory: pytest.TempPathFactory) -> LakeKit:
    """The synthetic lake of `delegatekit`, made after the check of the two variables."""
    return delegate_lake(tmp_path_factory)


class _BytesKept:
    """A staging store that keeps the bytes of each write and of each read: the payloads of the disk check."""

    def __init__(self, inner: StagingStore) -> None:
        self._inner = inner
        self.payloads: list[bytes] = []
        self.written: list[str] = []

    def private(self) -> bool:
        return self._inner.private()

    def put(self, path: str, data: bytes) -> None:
        self._inner.put(path, data)
        self.payloads.append(data)
        self.written.append(path)

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        self._inner.put_all(files)
        self.payloads.extend(data for _path, data in files)
        self.written.extend(path for path, _data in files)

    def list(self, prefix: str) -> Sequence[StoredObject]:
        return self._inner.list(prefix)

    def read(self, path: str) -> bytes:
        data = self._inner.read(path)
        self.payloads.append(data)
        return data

    def delete(self, paths: Sequence[str]) -> None:
        self._inner.delete(paths)


def _disk_roots(base: Path) -> list[Path]:
    """The folders of the disk check: the temp folder, the working folder, the folders of the Hub client, and the
    base folder of the test session (the lake and its working catalog)."""
    return [
        Path(tempfile.gettempdir()),
        Path.cwd(),
        Path(constants.HF_HOME),
        Path(constants.HF_XET_CACHE),
        base,
    ]


def _disk_part(before: Snapshot, after: Snapshot, payloads: Sequence[bytes]) -> dict[str, Any]:
    """What one part of the work wrote: each new or changed file with its size, and each folder that changed."""
    files = new_files(before, after, probes(payloads))
    return {
        "files": [dataclasses.asdict(file) for file in files],
        "holding": [file.path for file in files if file.holds],
        "not_read": [file.path for file in files if file.holds is None],
        "changed_folders": changed_folders(before, after),
    }


def _wait_for_end(executor: Executor, job_id: str, limit_seconds: float) -> JobState:
    """The state of a job at its end. A job that has not ended after `limit_seconds` fails the test. A port with no
    answer is asked again at the next poll: the limit ends that too."""
    deadline = time.monotonic() + limit_seconds
    while True:
        try:
            state = executor.state(job_id)
        except PortUnavailable:
            state = None
        if state is not None and state.stage == "ended":
            return state
        if time.monotonic() >= deadline:
            stage = None if state is None else state.stage
            pytest.fail(f"the job {job_id} has not ended after {limit_seconds:.0f} s (stage: {stage})", pytrace=False)
        time.sleep(POLL_SECONDS)


def _log_lines(job_id: str, namespace: str) -> list[str]:
    """The log of a job, read with the pinned Hub client and the launch token (plan decision 27). No port reads a
    log."""
    api = HfApi(token=os.environ[JOBS_TOKEN_ENV])
    return [str(line).rstrip("\n") for line in api.fetch_job_logs(job_id=job_id, namespace=namespace)]


def _records(lines: Sequence[str]) -> dict[str, dict[str, Any]]:
    """The JSON lines of a log by their message. The lines of the shell and of the installer are plain text."""
    found: dict[str, dict[str, Any]] = {}
    for line in lines:
        try:
            document: Any = json.loads(line)
        except ValueError:
            continue
        if not isinstance(document, dict):
            continue
        fields = cast("dict[str, Any]", document)
        message = fields.get("msg")
        if isinstance(message, str):
            found.setdefault(message, fields)
    return found


def _token_like(names: Sequence[str]) -> list[str]:
    """The names that the start line of the worker would tell as the name of a token or of a secret."""
    return sorted(name for name in names if name.endswith("TOKEN") or "SECRET" in name)


def _clean_up(
    executor: Executor, store: StagingStore, job_ids: Sequence[str], written: Sequence[str], root: str
) -> list[str]:
    """Cancel each job of the test, and delete each object that the test wrote and each result below `root`, the
    result folder of its jobs. No other object of the bucket is deleted. It gives what stayed."""
    left: list[str] = []
    for job_id in job_ids:
        try:
            executor.cancel(job_id)  # a job that has ended is no error
        except PortUnavailable as exc:
            left.append(f"the job {job_id} is not cancelled ({exc})")
    try:
        paths = sorted({*written, *(item.path for item in store.list(root))})
        if paths:
            store.delete(paths)
    except PortUnavailable as exc:
        left.append(f"the objects of the test are not deleted ({exc})")
    return left


def test_two_real_jobs(
    target: DelegateHfConfig,
    masked: None,
    lake: LakeKit,
    tmp_path_factory: pytest.TempPathFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert target.namespace is not None and target.bucket is not None
    base = tmp_path_factory.getbasetemp()
    record_file = Path(os.environ.get(RECORD_ENV) or base / RECORD_NAME)
    test_id = uuid.uuid4().hex[:12]
    run_id = f"t23-{test_id}"
    root = proof_prefix(run_id)  # the results of the two jobs: no result of a fan-out is read or written
    record: dict[str, Any] = {
        "test": "test_two_real_jobs",
        "started_at": _now(),
        "namespace": target.namespace,
        "bucket": target.bucket,
        "flavor": target.flavor,
        "run_id": run_id,
        "result_root": root,
    }
    launches: list[dict[str, Any]] = []
    send = HfApi.run_job

    def run_job(self: HfApi, **arguments: Any) -> Any:
        """The launch call of the pinned Hub client, with its arguments kept."""
        launches.append(arguments)
        return send(self, **arguments)

    monkeypatch.setattr(HfApi, "run_job", run_job)
    executor, real_store = private_ports(*hf.open_ports(target, os.environ))
    store = _BytesKept(real_store)
    job_ids: list[str] = []
    left: list[str] = []
    try:
        # --- the checks of the bucket, before a write -------------------------------------------------------------
        assert store.private(), "the scratch bucket is not private: nothing is uploaded and no job is launched"
        record["private"] = True
        assert read_owner(real_store) is None, (
            "the bucket has an owner mark, so it serves a lake: this test writes only into a scratch bucket"
        )

        # --- the plan of one match --------------------------------------------------------------------------------
        archive, code_id = code_archive()
        lake_name = lake_id(lake.storage)
        entry = entry_of(ts.TRACKING_FRAME_METRICS)
        cards = tuple(card.step for card in entry.cards)
        working = lake.catalog(run_id=run_id)
        try:
            conn = working.conn
            match_key = match_keys(conn, "idsse")[IDSSE_SOURCE]
            step_plan = plan_step(working, entry, control=UNBOUNDED, sleep=no_sleep)
            (plan,) = [item for item in step_plan.matches if item.match_key == match_key]
            assert plan.stale == (), "the run of the lake computed each card: the lake holds the rows of the local step"
            units = units_of(conn, entry, dataclasses.replace(plan, stale=cards))
            assert [unit.name for unit in units] == ["p1", "p2"]
            local = {card.step: lake_rows(conn, card, match_key) for card in entry.cards}
            record.update(code_id=code_id, lake=lake_name, step=entry.step, match_key=match_key)
            record["units"] = [unit.name for unit in units]
            record["local_rows"] = {name: table.num_rows for name, table in local.items()}

            # --- the uploads, as an opening makes them ------------------------------------------------------------
            roots = _disk_roots(base)
            record["disk_roots"] = [str(folder) for folder in roots]
            before = snapshot(roots)
            started = time.monotonic()
            stage = Stage(
                conn,
                store,
                store.list(""),
                view_closure(conn, STORED_READS),
                entry=entry,
                code_id=code_id,
                archive=archive,
                plans={match_key: plan},
                match_rows={match_key: sum(item.player_rows for item in period_facts(conn, plan))},
                run_id=run_id,
                labels=labels(lake_name, run_id, entry.step),
                result_root=root,
            )
            assert stage.put_matches([match_key], start=_go_on, go_on=_go_on) == [match_key]
            stage.put_run_part([match_key], go_on=_go_on)
            # Two jobs with the same units: the attempt 1 and the attempt 2.
            asked_1, asked_2 = (stage.put_job(target, units, lambda _unit, n=n: n)[0] for n in (1, 2))
        finally:
            working.close()
        after_uploads = snapshot(roots)
        record["staged"] = {
            "objects": len(store.written),
            "bytes": sum(len(data) for data in store.payloads),
            "seconds": round(time.monotonic() - started, 3),
        }
        record["disk_uploads"] = _disk_part(before, after_uploads, store.payloads)

        # --- job 1 runs to its end --------------------------------------------------------------------------------
        first = executor.launch(asked_1)
        job_ids.append(first)
        job_1: dict[str, Any] = {
            "job_id": first,
            "launched_at": _now(),
            "timeout_seconds": asked_1.timeout_seconds,
        }
        record["job_1"] = job_1
        record["launch_arguments"] = sorted({name for arguments in launches for name in arguments})
        assert launches, "the launch did not go through the launch call of the Hub client"
        assert all(set(arguments) == LAUNCH_ARGUMENTS for arguments in launches), "a launch with a secret"
        ended = _wait_for_end(
            executor, first, asked_1.scheduling_timeout_seconds + asked_1.timeout_seconds + END_MARGIN_SECONDS
        )
        job_1.update(
            end_class=ended.end_class,
            created_at=_iso(ended.created_at),
            started_at=_iso(ended.started_at),
            ended_at=_iso(ended.ended_at),
            queue_seconds=ended.queue_seconds,
            run_seconds=ended.run_seconds,
        )
        info = HfApi(token=os.environ[JOBS_TOKEN_ENV]).inspect_job(job_id=first, namespace=target.namespace)
        job_1.update(secrets=sorted(info.secrets or {}), environment=sorted(info.environment or {}))
        lines = _log_lines(first, target.namespace)
        job_1.update(log_lines=len(lines), log_tail=lines[-LOG_TAIL:])
        told = _records(lines)
        start = told.get("worker start", {})
        job_1.update(
            cpu_model=start.get("cpu_model"),
            cores=start.get("cores"),
            memory_bytes=start.get("memory_bytes"),
            token_names=start.get("token_names"),
            in_read_only=start.get("in_read_only"),
            archive_check=any(line.strip().endswith("code.tar: OK") for line in lines),
            write_check=told.get("write check"),
            worker_end=told.get("worker end"),
        )
        assert ended.end_class == "completed", job_1
        assert not info.secrets, "the Hub holds a secret for the job"
        assert _token_like(sorted(info.environment or {})) == [], "the job has a variable with the name of a token"
        assert "worker start" in told, "the log has no start line of the worker"
        assert start["token_names"] == [], "the job holds a token"
        assert start["in_read_only"] is True, "the input mount of the job takes a write"
        assert start["job_id"] == first
        assert job_1["archive_check"], "the log has no line of the archive check"
        check = told.get("write check")
        assert check is not None, "the log has no line of the write check"
        assert check["complete"] is True and check["compared"] > 0, check

        # --- its results: valid by the rule of "done", and equal to the local step by the rule of spec D9 ------------
        view = ProofStore(store, root)
        listing = view.list(f"{RESULT_ROOT}{code_id}/")
        record["listing"] = [{"path": item.path, "size": item.size} for item in listing]
        read_results: list[dict[str, Any]] = []
        comparisons: list[dict[str, Any]] = []
        record.update(results=read_results, comparisons=comparisons)
        for card in entry.cards:
            key = plan.keys[card.step]
            results: list[UnitResult] = []
            for unit in units:
                where = (card.step, unit.name)
                path = newest_valid(
                    listing, code_id=code_id, card=card.step, match_key=match_key, key=key, unit=unit.name
                )
                assert path is not None, where
                assert path == result_prefix(code_id, card.step, match_key, key, unit.name, 1) + MANIFEST_NAME, where
                manifest = read_manifest(view, path)
                assert valid(listing, manifest, key=key, code_id=code_id), where
                assert manifest.outcome in ("rows", "empty"), (where, manifest.outcome, manifest.error_type)
                assert manifest.job_id == first, where
                results.append(with_rows(view, UnitResult(unit, card.step, manifest, None)))
                read_results.append(
                    {
                        "card": card.step,
                        "unit": unit.name,
                        "outcome": manifest.outcome,
                        "rows": manifest.rows,
                        "seconds": dict(manifest.seconds),
                        "peak_bytes": manifest.peak_bytes,
                        "cpu_model": manifest.cpu_model,
                    }
                )
            found = compare_card(MatchBronze(local[card.step], key), results, card.schema)
            comparisons.append({"card": card.step, **dataclasses.asdict(found)})
            assert local[card.step].num_rows > 0, card.step
            assert (found.passed, found.covers, found.reason) == (True, True, ""), (card.step, found)
        after_reads = snapshot(roots)
        record["disk_reads"] = _disk_part(after_uploads, after_reads, store.payloads)

        # --- job 2: the same job file with the attempt 2, cancelled at once ------------------------------------------
        second = executor.launch(asked_2)
        job_ids.append(second)
        executor.cancel(second)
        job_2: dict[str, Any] = {"job_id": second, "launched_at": _now()}
        record["job_2"] = job_2
        ended = _wait_for_end(executor, second, END_MARGIN_SECONDS)
        job_2.update(end_class=ended.end_class, created_at=_iso(ended.created_at), ended_at=_iso(ended.ended_at))
        assert all(set(arguments) == LAUNCH_ARGUMENTS for arguments in launches), "a launch with a secret"
        assert (ended.stage, ended.end_class) == ("ended", "cancelled"), job_2
        second_results = [
            item.path
            for card in entry.cards
            for unit in units
            for item in view.list(result_prefix(code_id, card.step, match_key, plan.keys[card.step], unit.name, 2))
        ]
        job_2["results"] = second_results
        assert second_results == [], "the cancelled job wrote a result"

        # --- the disk: no new file holds the bytes of a staged file or of a result (spec G8, U7, U17) ----------------
        holding = record["disk_uploads"]["holding"] + record["disk_reads"]["holding"]
        assert holding == [], "a file on disk holds staged bytes or result bytes: the owner decides (spec 5.3)"
    finally:
        try:
            left = _clean_up(executor, real_store, job_ids, store.written, root)
        finally:  # the record is written with what the test knows, also when the cleaning raised
            record["left"] = left
            record["ended_at"] = _now()
            record_file.parent.mkdir(parents=True, exist_ok=True)
            record_file.write_text(json.dumps(record, indent=2, default=str) + "\n", encoding="utf-8")
    assert left == [], "the test left a job or an object behind"
