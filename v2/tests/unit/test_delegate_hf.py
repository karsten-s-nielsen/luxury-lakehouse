"""The HF form of the two ports (delegation spec D10 to D14, D20; plan Task 11).

Most tests give the two port classes a stand-in of the Hub client (`FakeHub`): a bucket in memory and jobs that
never run. The tests with the fixture `wire` use the real client of the pinned `huggingface_hub` on a mock
transport, so the requests are the real ones and no request leaves the process.

Each test names the break it catches: a token that reaches a job, a job in another account or with another
image, an end of a job with the wrong class, a call that can hang, and a repeat that starts a second job.
"""

from __future__ import annotations

import inspect
import json
import os
import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Final

import httpx2
import pytest
from credkit import token_readers
from delegatekit import FANOUT_TEST_CONFIG, FakeTime, add_small_match, small_lake
from huggingface_hub import HfApi, Volume, set_client_factory
from huggingface_hub.errors import BucketBatchError, HfHubHTTPError
from huggingface_hub.utils import are_progress_bars_disabled
from lakekit import lake_roots

from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.control import ComputeControl
from lakehouse.config.model import DelegateHfConfig
from lakehouse.delegate import health, hf, predict
from lakehouse.delegate.fanout import JobDelegation
from lakehouse.delegate.patience import Patience, patient_ports
from lakehouse.delegate.ports import (
    NO_ANSWER,
    RATE_LIMIT,
    STORAGE_LIMIT,
    TOKEN,
    EndClass,
    JobRequest,
    PortUnavailable,
    StoredObject,
)
from lakehouse.schedule.hf_jobs import JOBS_TOKEN_ENV
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import HF_TOKEN_ENV

V2: Final = Path(__file__).resolve().parents[2]
SRC: Final = V2 / "src" / "lakehouse"
RECORDS: Final = V2 / "tests" / "fixtures" / "delegate" / "job_records"
CONFIG: Final = DelegateHfConfig(namespace="acct", bucket="stage")
BUCKET: Final = "acct/stage"
CODE: Final = "c" * 64
JOB_FILE: Final = "in/fanouts/run-1/frames/jobs/1.json"
LABELS: Final = {"lake": "lake-1", "run": "run-1", "step": "frames"}
LABEL_VALUE: Final = re.compile(r"[a-zA-Z0-9_-]{1,100}")
#: The value that a test with the real client gives as its token. It is no token of a person.
WIRE_TOKEN: Final = "a-made-up-value-of-a-test"  # noqa: S105 - a made-up value, not a secret
#: The timeouts that each request of a port call has (plan Task 11, ruling T11-2).
TIMEOUTS: Final = {"connect": 10.0, "read": 60.0, "write": 60.0, "pool": 10.0}
NO_TIMEOUTS: Final = {"connect": None, "read": None, "write": None, "pool": None}
T0: Final = datetime(2026, 12, 30, 8, 0, tzinfo=UTC)
#: The class of each stored job record (spec D11). `not_scheduled` is no real record (its file says so).
RECORD_CLASSES: Final[dict[str, EndClass]] = {
    "oom_137": "out_of_memory",
    "mount_401_auth": "mount_failed",
    "mount_403_storage": "mount_failed",
    "job_timeout": "timed_out",
    "exit_1": "other",
    "completed": "completed",
    "canceled": "cancelled",
    "not_scheduled": "not_scheduled",
}


def _response(status: int) -> httpx2.Response:
    return httpx2.Response(status, request=httpx2.Request("GET", "https://huggingface.co/api/test"))


def _error(status: int, text: str = "refused") -> HfHubHTTPError:
    """An error of the client for an answer with that status."""
    return HfHubHTTPError(text, response=_response(status))


def _record(name: str) -> dict[str, Any]:
    return json.loads((RECORDS / f"{name}.json").read_text(encoding="utf-8"))


def _time(text: str | None) -> datetime | None:
    return None if text is None else datetime.fromisoformat(text)


def _job(
    job_id: str,
    stage: str,
    message: str | None = None,
    *,
    labels: dict[str, str] | None = None,
    created_at: datetime | None = T0,
    started_at: datetime | None = None,
    finished_at: datetime | None = None,
) -> hf.HubJob:
    """A job as the Hub client gives it."""
    return hf.HubJob(
        id=job_id,
        stage=stage,
        message=message,
        labels=dict(LABELS) if labels is None else labels,
        created_at=created_at,
        started_at=started_at,
        finished_at=finished_at,
    )


def _recorded_job(job_id: str, name: str) -> hf.HubJob:
    """The job of a stored job record."""
    record = _record(name)
    return _job(
        job_id,
        record["stage"],
        record["message"],
        created_at=_time(record["created_at"]),
        started_at=_time(record["started_at"]),
        finished_at=_time(record["finished_at"]),
    )


class World:
    """What the stand-ins of one test share: the bucket, the jobs and each call."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.callers: list[tuple[str, str]] = []  # for each call: its method, and the token of its client
        self.failing: dict[str, list[Exception]] = {}  # for the name of a method: the errors of its next calls
        self.tokens: list[str] = []
        self.objects: dict[str, bytes] = {}
        self.jobs: dict[str, hf.HubJob] = {}
        self.private: bool | None = True
        self.lost_answers = 0  # the next launches whose answer is lost: the job is made, and the call raises a 503
        self.unread_answers = 0  # the next launches whose answer the client cannot read: the job is made
        self.buckets: list[hf.HubBucket] = []
        self.repos: dict[str, list[hf.HubRepo]] = {"dataset": [], "model": []}
        self.used: dict[str, int | None] = {}
        self.reports_missing = False  # the Hub lists a delete of a path that it does not hold as a failed operation
        self.kept: set[str] = set()  # the paths that the Hub does not delete

    def names(self) -> list[str]:
        return [name for name, _told in self.calls]

    def told(self, name: str) -> list[dict[str, Any]]:
        return [told for called, told in self.calls if called == name]


class FakeHub(hf.HubClient):
    """A stand-in of the Hub client. It keeps each call in its world."""

    def __init__(self, world: World, token: str = "") -> None:  # no call of the base: no client of the Hub is made
        self.world = world
        self.token = token
        world.tokens.append(token)

    def _called(self, method: str, /, **told: Any) -> None:
        self.world.calls.append((method, told))
        self.world.callers.append((method, self.token))
        waiting = self.world.failing.get(method)
        if waiting:
            raise waiting.pop(0)

    def run_job(
        self,
        *,
        image: str,
        command: list[str],
        flavor: str,
        timeout: int,
        scheduling_timeout: int,
        attempts: int,
        name: str,
        labels: dict[str, str],
        volumes: list[Volume],
        namespace: str,
    ) -> str:
        self._called(
            "run_job",
            image=image,
            command=command,
            flavor=flavor,
            timeout=timeout,
            scheduling_timeout=scheduling_timeout,
            attempts=attempts,
            name=name,
            labels=labels,
            volumes=volumes,
            namespace=namespace,
        )
        job = _job(f"job-{len(self.world.jobs) + 1}", "SCHEDULING", labels={**labels, "name": name})
        self.world.jobs[job.id] = job
        if self.world.lost_answers:
            self.world.lost_answers -= 1
            raise _error(503)
        if self.world.unread_answers:
            self.world.unread_answers -= 1
            raise KeyError("id")
        return job.id

    def inspect_job(self, *, job_id: str, namespace: str) -> hf.HubJob:
        self._called("inspect_job", job_id=job_id, namespace=namespace)
        if job_id not in self.world.jobs:
            raise _error(404)
        return self.world.jobs[job_id]

    def cancel_job(self, *, job_id: str, namespace: str) -> None:
        self._called("cancel_job", job_id=job_id, namespace=namespace)
        if job_id not in self.world.jobs:
            raise _error(404)
        job = self.world.jobs[job_id]
        if job.stage not in ("SCHEDULING", "RUNNING"):
            raise _error(400, "the job is not running")
        self.world.jobs[job_id] = replace(job, stage="CANCELED")

    def list_jobs(
        self, *, namespace: str, status: list[str] | None = None, labels: dict[str, str] | None = None
    ) -> list[hf.HubJob]:
        self._called("list_jobs", namespace=namespace, status=status, labels=labels)
        wanted = (labels or {}).items()
        return [
            job
            for job in self.world.jobs.values()
            if (status is None or job.stage in status) and wanted <= job.labels.items()
        ]

    def bucket_info(self, bucket_id: str) -> hf.HubBucket:
        self._called("bucket_info", bucket_id=bucket_id)
        return hf.HubBucket(id=bucket_id, private=self.world.private, size=0)

    def list_buckets(self, namespace: str) -> list[hf.HubBucket]:
        self._called("list_buckets", namespace=namespace)
        return list(self.world.buckets)

    def batch_bucket_files(
        self, bucket_id: str, *, add: list[tuple[bytes, str]] | None = None, delete: list[str] | None = None
    ) -> None:
        self._called("batch_bucket_files", bucket_id=bucket_id, add=add, delete=delete)
        for data, path in add or []:
            self.world.objects[path] = data
        failed: list[dict[str, str]] = []
        for path in delete or []:
            if path in self.world.kept or (self.world.reports_missing and path not in self.world.objects):
                failed.append({"path": path, "error": "the operation failed"})
            else:
                self.world.objects.pop(path, None)
        if failed:
            error = BucketBatchError(f"Failed to apply {len(failed)} operation(s)", response=_response(200))
            error.failures = failed
            raise error

    def list_bucket_tree(self, bucket_id: str, folder: str | None) -> list[hf.HubFile]:
        self._called("list_bucket_tree", bucket_id=bucket_id, folder=folder)
        below = "" if folder is None else f"{folder}/"
        found = [path for path in self.world.objects if path.startswith(below)]
        if folder is not None and not found:
            raise _error(404)  # a folder with no object is no folder of a bucket
        return [hf.HubFile(path=path, size=len(self.world.objects[path])) for path in found]

    def read_bucket_file(self, bucket_id: str, path: str) -> bytes:
        self._called("read_bucket_file", bucket_id=bucket_id, path=path)
        if path not in self.world.objects:
            raise _error(404)
        return self.world.objects[path]

    def list_repos(self, kind: hf.RepoKind, author: str) -> list[hf.HubRepo]:
        self._called("list_repos", kind=kind, author=author)
        return list(self.world.repos[kind])

    def used_storage(self, kind: hf.RepoKind, repo_id: str) -> int | None:
        self._called("used_storage", kind=kind, repo_id=repo_id)
        return self.world.used[repo_id]


class Ports:
    """The two HF ports of a test over one world, and the pauses that they asked for."""

    def __init__(self, hub: type[FakeHub] = FakeHub) -> None:
        self.world = World()
        self.sleeps: list[float] = []
        self.executor = hf.HfExecutor(CONFIG, "launch", api=hub(self.world), sleep=self.sleeps.append)
        self.store = hf.HfStagingStore(CONFIG, "staging", api=hub(self.world), sleep=self.sleeps.append)


def _request(job_file: str = JOB_FILE, **labels: str) -> JobRequest:
    return JobRequest(
        job_file=job_file,
        code_id=CODE,
        flavor="cpu-upgrade",
        timeout_seconds=1800,
        scheduling_timeout_seconds=600,
        labels={**LABELS, **labels},
    )


def _unavailable(work: Callable[[], object]) -> tuple[str, str]:
    """The cause and the phase of the `PortUnavailable` that the work raises."""
    with pytest.raises(PortUnavailable) as caught:
        work()
    return caught.value.cause, caught.value.phase


# --- the launch -------------------------------------------------------------------------------------------------------


def test_launch_holds_no_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """T10 (spec D11, D12): a real opening of a fan-out, with the two HF ports made from the environment, gives no
    token to a job. The environment has the launch token, the staging token and the lake token under marker values.
    Each call of a port uses the token of that port: the launch token for the jobs and the storage count, the
    staging token for the bucket. The Hub client of the ports has no way to give a job a secret or an
    environment. No marker value is in a launch call (its command, its name, its labels, its volumes) or in the
    bytes of an object of the bucket (the job files, the code archive, the staged parts). The break: a job that
    can read the lake or start jobs with a token of the owner; or a bucket that the launch token writes."""
    markers = {JOBS_TOKEN_ENV: "marker-launch-5d1f", hf.STAGING_TOKEN_ENV: "marker-staging-8c2a"}
    lake_token = "marker-lake-3e7b"  # noqa: S105 - a marker value of this test, not a secret
    for name, value in {**markers, HF_TOKEN_ENV: lake_token}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(predict, "SECONDS", {"idsse": (0.0, 2000.0)})  # each unit is the work of more than one job
    world = World()
    client = hf.HubClient  # the real class, before the stand-in takes its name

    def stand_in(token: str) -> FakeHub:
        return FakeHub(world, token)

    monkeypatch.setattr(hf, "HubClient", stand_in)
    time = FakeTime()
    roots = lake_roots(tmp_path)
    for root in (roots.lake, roots.restricted):
        assert root.local_path is not None
        root.local_path.mkdir(parents=True)
    delegation = JobDelegation(
        FANOUT_TEST_CONFIG.model_copy(update={"hf": CONFIG}),
        LocalStorage(roots),
        lambda: hf.open_ports(CONFIG, os.environ),
        sleep=time.sleep,
        clock=time.clock,
    )
    control = ComputeControl(
        soft_deadline=None, hard_deadline=None, now=time.now, stop=lambda: False, on_written=lambda: None
    )
    errors: list[dict[str, Any]] = []

    def record(**told: Any) -> None:
        errors.append(told)

    conn = small_lake()
    try:
        for key, frames in ((11, 2), (12, 3)):
            add_small_match(conn, key, frames=frames)
        cat: Any = SimpleNamespace(conn=conn, storage=None)
        fanout = delegation.open(
            ts.TRACKING_FRAME_METRICS,
            cat,
            run_id="run-1",
            control=control,
            error=record,
            now=time.now,
            record_now=lambda: None,
        )
        assert fanout is not None
        launches = world.told("run_job")
        objects = dict(world.objects)
        delegation.close(fanout, failed=False, unasked=[11, 12], no_ask=[])
    finally:
        conn.close()
    assert errors == []
    assert sorted(world.tokens) == sorted(markers.values())  # the two ports got the two tokens, and no other
    of_the_store = {"bucket_info", "batch_bucket_files", "list_bucket_tree", "read_bucket_file"}
    roles = {True: markers[hf.STAGING_TOKEN_ENV], False: markers[JOBS_TOKEN_ENV]}
    assert [(method, token) for method, token in world.callers if token != roles[method in of_the_store]] == []
    assert {"run_job", "batch_bucket_files"} <= {method for method, _token in world.callers}
    assert len(launches) == 4  # two matches of two periods: four units, and a job for each
    assert [path for path in objects if "/jobs/" in path]  # the bucket has the job files
    assert not {"secrets", "env"} & set(inspect.signature(client.run_job).parameters)
    values = [*markers.values(), lake_token]
    assert not [(told["name"], value) for told in launches for value in values if value in repr(told)]
    assert not [(path, value) for path, data in objects.items() for value in values if value.encode() in data]


def test_launch_call() -> None:
    """Spec D11: the launch of a request starts one job with the image by its digest, the job text of the request,
    the flavour and the two limits of the request, one attempt, the labels of the request, the namespace of the
    config and two volumes of the staging bucket: `in/` read-only and `out/` read-write. The break: a job of
    another image, a job that writes its input, or a job in another account."""
    ports = Ports()
    assert ports.executor.launch(_request()) == "job-1"
    (told,) = ports.world.told("run_job")
    assert told["image"] == hf.IMAGE
    assert told["command"] == hf.job_command(CODE, JOB_FILE)
    assert (told["flavor"], told["timeout"], told["scheduling_timeout"]) == ("cpu-upgrade", 1800, 600)
    assert told["attempts"] == 1
    assert told["labels"] == LABELS
    assert all(LABEL_VALUE.fullmatch(value) for value in told["labels"].values())
    assert LABEL_VALUE.fullmatch(told["name"])  # HF keeps the name as a label
    assert told["namespace"] == "acct"
    assert told["volumes"] == [
        Volume(type="bucket", source=BUCKET, mount_path="/in", read_only=True, path="in"),
        Volume(type="bucket", source=BUCKET, mount_path="/out", read_only=False, path="out"),
    ]
    assert ports.world.names() == ["run_job"]
    assert ports.sleeps == []


def test_each_launch_has_a_name_of_its_own() -> None:
    """Ruling T11-6: each launch call gives its job a name that no other call gives, also for the same job file.
    A job file can be launched again (spec D11: one new launch after a mount failure), and the look for the job of
    a call must not find the job of the call before. The break: a new launch that takes the failed job for its
    own."""
    ports = Ports()
    for request in (_request(), _request(), _request("in/fanouts/run-1/frames/jobs/2.json"), _request(lake="lake-2")):
        ports.executor.launch(request)
    names = [told["name"] for told in ports.world.told("run_job")]
    assert len(set(names)) == 4
    assert all(LABEL_VALUE.fullmatch(name) for name in names)


def test_a_repeated_launch_takes_the_job_that_the_first_call_made() -> None:
    """Spec D11 and ruling T11-6: a launch whose answer is lost can have started its job. Before the launch is sent
    again, the executor looks for a job with the labels and the name of the launch, and takes it. The break: two
    jobs that compute the same units and write the same result paths."""
    ports = Ports()
    ports.world.jobs["job-1"] = _job("job-1", "ERROR", "Volume mount failed", labels={**LABELS, "name": "another"})
    ports.world.lost_answers = 1
    assert ports.executor.launch(_request()) == "job-2"
    assert ports.world.names() == ["run_job", "list_jobs"]
    (look,) = ports.world.told("list_jobs")
    name = ports.world.told("run_job")[0]["name"]
    assert look == {"namespace": "acct", "status": None, "labels": {**LABELS, "name": name}}
    assert ports.sleeps == [2.0]
    assert sorted(ports.world.jobs) == ["job-1", "job-2"]


def test_the_look_takes_only_a_job_with_the_name_of_the_launch() -> None:
    """Ruling T11-6: the executor does not rely on the label filter of the Hub. A job that the look gives, and
    that has another name, is not the job of the launch. The break: a launch that takes the job of another job
    file, so that the units of its own file are never computed."""

    class NoFilter(FakeHub):
        """A Hub that gives every job, whatever label the call names."""

        def list_jobs(
            self, *, namespace: str, status: list[str] | None = None, labels: dict[str, str] | None = None
        ) -> list[hf.HubJob]:
            super().list_jobs(namespace=namespace, status=status, labels=labels)
            return list(self.world.jobs.values())

    ports = Ports(NoFilter)
    ports.world.jobs["job-1"] = _job("job-1", "RUNNING", labels={**LABELS, "name": "another"})
    ports.world.failing["run_job"] = [_error(503)]
    assert ports.executor.launch(_request()) == "job-2"
    assert ports.world.names() == ["run_job", "list_jobs", "run_job"]


def test_a_launch_that_made_no_job_is_sent_again() -> None:
    """Spec D11: a launch that fails with a 5xx or a transport error, and that made no job, is sent again after a
    pause, at most 3 times. After the last failure the executor looks once more, so that a job of the last call
    is not left with no owner. The break: a fan-out that gives its units to the local loop after one bad
    answer."""
    ports = Ports()
    ports.world.failing["run_job"] = [_error(503), httpx2.ReadTimeout("no answer")]
    assert ports.executor.launch(_request()) == "job-1"
    assert ports.world.names() == ["run_job", "list_jobs", "run_job", "list_jobs", "run_job"]
    assert ports.sleeps == [2.0, 4.0]
    ports.world.failing["run_job"] = [_error(503) for _ in range(4)]
    second = _request(JOB_FILE.replace("1.json", "2.json"))
    assert _unavailable(lambda: ports.executor.launch(second)) == (NO_ANSWER, "launch")
    assert ports.world.names()[5:] == ["run_job", "list_jobs"] * 4
    assert ports.sleeps == [2.0, 4.0, 2.0, 4.0, 8.0, 8.0]  # the last pause is before the last look for the job
    assert len(ports.world.jobs) == 1


def test_a_launch_is_not_sent_again_when_the_look_for_its_job_fails() -> None:
    """Ruling T11-6: when the executor cannot find out whether the first call made a job, it sends no second
    launch. One bad answer to the look does not end it: the look is made again as every call is. The break: a
    second job that is started blind."""
    ports = Ports()
    ports.world.lost_answers = 1
    ports.world.failing["list_jobs"] = [_error(503) for _ in range(4)]
    assert _unavailable(lambda: ports.executor.launch(_request())) == (NO_ANSWER, "launch")
    assert ports.world.names() == ["run_job", *["list_jobs"] * 4]
    assert ports.sleeps == [2.0, 2.0, 4.0, 8.0]


@pytest.mark.parametrize("status", [429, 401])
def test_a_launch_whose_job_can_exist_never_reads_as_refused(status: int) -> None:
    """Spec D15: after a launch call with no clear answer its job can exist, whatever the look for it gives. So a
    refusal of the look gives `no answer`, and a proof with patience makes no second launch. The break: a rate limit
    of the look that reads as "no job was made", and a job with no owner."""
    ports = Ports()
    ports.world.lost_answers = 1
    ports.world.failing["list_jobs"] = [_error(status)]
    clock = FakeTime()
    patience = Patience(600, clock=clock.clock, sleep=clock.sleep, told=lambda _exc, _wait: None)
    patient, _store = patient_ports(ports.executor, ports.store, patience)
    assert _unavailable(lambda: patient.launch(_request())) == (NO_ANSWER, "launch")
    assert ports.world.names() == ["run_job", "list_jobs"]
    assert (list(ports.world.jobs), clock.sleeps) == (["job-1"], [])


@pytest.mark.parametrize("status", [429, 401])
def test_a_refused_second_call_of_a_launch_says_that_the_first_can_have_made_a_job(status: int) -> None:
    """Spec D15: the first call of the launch has no clear answer, the look finds no job, and the Hub refuses the second
    call. The job of the first can still come. The break: a launch under a new name, whose look cannot find it."""
    ports = Ports()
    ports.world.failing["run_job"] = [_error(503), _error(status)]
    assert _unavailable(lambda: ports.executor.launch(_request())) == (NO_ANSWER, "launch")
    assert ports.world.names() == ["run_job", "list_jobs", "run_job"]


def test_a_refused_launch_is_not_sent_again() -> None:
    """A launch that the Hub refuses made no job: it is not sent again, no look is made, and its cause is that of
    the refusal. The break: three more launches against a token that the Hub does not take."""
    for status, cause in ((401, TOKEN), (403, TOKEN), (429, RATE_LIMIT), (400, NO_ANSWER)):
        ports = Ports()
        ports.world.failing["run_job"] = [_error(status)]
        assert _unavailable(lambda ports=ports: ports.executor.launch(_request())) == (cause, "launch"), status
        assert ports.world.names() == ["run_job"]
        assert ports.sleeps == []


# --- the state of a job -----------------------------------------------------------------------------------------------


def test_end_classes() -> None:
    """T11 (spec D11): each stored job record gives its class, as text and as the state of a job. A message that no
    rule knows gives `other`. An active stage gives no class. The break: a mount failure that gets no new launch,
    or a kill for memory that is launched again with the same number of workers."""
    assert sorted(path.stem for path in RECORDS.glob("*.json")) == sorted(RECORD_CLASSES)
    ports = Ports()
    for name, expected in RECORD_CLASSES.items():
        record = _record(name)
        assert set(record) - {"note"} == {"stage", "message", "created_at", "started_at", "finished_at"}
        assert hf.end_class(record["stage"], record["message"]) == expected, name
        ports.world.jobs[name] = _recorded_job(name, name)
        state = ports.executor.state(name)
        assert state is not None
        assert (state.job_id, state.stage, state.end_class) == (name, "ended", expected)
        assert (state.created_at, state.started_at, state.ended_at) == tuple(
            _time(record[key]) for key in ("created_at", "started_at", "finished_at")
        )
        assert state.labels == LABELS
    assert hf.end_class("ERROR", "Job failed with exit code: 3. Reason: Error") == "other"
    assert hf.end_class("ERROR", "a text that no rule knows") == "other"
    assert hf.end_class("ERROR", None) == "other"
    assert hf.end_class("ERROR", "Job failed with exit code: 137. Reason: Error") == "out_of_memory"
    assert hf.end_class("DELETED", None) == "unknown"
    assert hf.end_class("A_STAGE_OF_A_LATER_CLIENT", None) == "unknown"
    for active in ("SCHEDULING", "RUNNING"):
        with pytest.raises(ValueError, match="has not ended"):
            hf.end_class(active, None)
    assert "not a real record" in _record("not_scheduled")["note"].lower()
    for name in ("mount_401_auth", "mount_403_storage"):
        assert "<namespace>" in _record(name)["message"]  # the record names no bucket and no namespace


def test_state_of_a_job_that_runs_and_of_a_job_that_is_not_known() -> None:
    """A job that waits for its start has the stage `waiting`, a job that runs has `running`, and neither has a
    class. A job that the Hub does not know has no state. A stage that the pinned client does not know is an end
    of the class `unknown` (ruling T11-8). The break: a fan-out that waits for a job that is gone."""
    ports = Ports()
    ports.world.jobs["a"] = _job("a", "SCHEDULING")
    ports.world.jobs["b"] = _job("b", "RUNNING", started_at=T0 + timedelta(seconds=5))
    ports.world.jobs["c"] = _job("c", "A_STAGE_OF_A_LATER_CLIENT")
    waiting, running, later = (ports.executor.state(job_id) for job_id in ("a", "b", "c"))
    assert waiting is not None and running is not None and later is not None
    assert (waiting.stage, waiting.end_class, waiting.started_at) == ("waiting", None, None)
    assert (running.stage, running.end_class, running.started_at) == ("running", None, T0 + timedelta(seconds=5))
    assert (later.stage, later.end_class) == ("ended", "unknown")
    assert (waiting.queue_seconds, running.queue_seconds, running.run_seconds) == (None, 5.0, None)
    ended = replace(running, ended_at=T0 + timedelta(seconds=65.5))
    assert (ended.queue_seconds, ended.run_seconds) == (5.0, 60.5)
    assert ports.executor.state("gone") is None
    assert ports.world.told("inspect_job")[0] == {"job_id": "a", "namespace": "acct"}
    assert ports.sleeps == []


def test_cancel_of_an_ended_or_unknown_job_is_no_error() -> None:
    """The port contract: a cancel of a job that has ended, or that the Hub does not know, is no error. A cancel that
    the Hub refuses for a job that still runs raises. The break: a close of a fan-out that fails at a job that
    ended one second before; or a job that runs on after a close that reported no fault."""
    ports = Ports()
    ports.world.jobs["a"] = _job("a", "RUNNING")
    ports.world.jobs["b"] = _recorded_job("b", "completed")
    ports.executor.cancel("a")
    assert ports.world.jobs["a"].stage == "CANCELED"
    assert ports.world.told("cancel_job") == [{"job_id": "a", "namespace": "acct"}]
    ports.executor.cancel("b")  # the Hub answers 400: the job has ended
    ports.executor.cancel("gone")  # the Hub answers 404
    ports.world.jobs["c"] = _job("c", "RUNNING")
    ports.world.failing["cancel_job"] = [_error(400, "refused")]
    assert _unavailable(lambda: ports.executor.cancel("c")) == (NO_ANSWER, "cancel")
    assert ports.world.jobs["c"].stage == "RUNNING"
    assert ports.sleeps == []


def test_active_counts_every_job_of_the_namespace() -> None:
    """Spec D14: `active` has every job of the namespace that waits or runs, with any label and of any program, and
    no job that has ended. The break: an account cap that the jobs of another program do not count for."""

    class NoFilter(FakeHub):
        """A Hub that gives every job, whatever stage the call names."""

        def list_jobs(
            self, *, namespace: str, status: list[str] | None = None, labels: dict[str, str] | None = None
        ) -> list[hf.HubJob]:
            return super().list_jobs(namespace=namespace, labels=labels)

    ports = Ports()
    ports.world.jobs["a"] = _job("a", "RUNNING")
    ports.world.jobs["b"] = _job("b", "SCHEDULING", labels={"campaign": "of-another-program"})
    ports.world.jobs["c"] = _job("c", "RUNNING", labels={})
    ports.world.jobs["d"] = _recorded_job("d", "completed")
    active = ports.executor.active()
    assert [(state.job_id, state.stage) for state in active] == [("a", "running"), ("b", "waiting"), ("c", "running")]
    assert active[1].labels == {"campaign": "of-another-program"}
    assert ports.world.told("list_jobs") == [{"namespace": "acct", "status": ["SCHEDULING", "RUNNING"], "labels": None}]
    unfiltered = hf.HfExecutor(CONFIG, "launch", api=NoFilter(ports.world), sleep=ports.sleeps.append)
    assert [state.job_id for state in unfiltered.active()] == ["a", "b", "c"]


# --- the storage use --------------------------------------------------------------------------------------------------


def test_storage_used_reads_sizes_only() -> None:
    """Spec D14: the storage use is the size of each bucket of the namespace and the used storage of each private
    dataset and model. The count reads sizes only: it lists no bucket and reads no file. The break: a count that
    downloads, or one that leaves the buckets out (R26: buckets count)."""
    ports = Ports()
    world = ports.world
    world.buckets = [hf.HubBucket("acct/stage", True, 700), hf.HubBucket("acct/other", False, 50)]
    world.repos["dataset"] = [hf.HubRepo("acct/d1", True), hf.HubRepo("acct/d2", False)]
    world.repos["model"] = [hf.HubRepo("acct/m1", True)]
    world.used = {"acct/d1": 30, "acct/m1": 4}
    assert ports.executor.storage_used_bytes() == 700 + 50 + 30 + 4
    assert world.names() == ["list_buckets", "list_repos", "used_storage", "list_repos", "used_storage"]
    assert world.told("list_buckets") == [{"namespace": "acct"}]
    assert world.told("list_repos") == [{"kind": "dataset", "author": "acct"}, {"kind": "model", "author": "acct"}]
    assert world.told("used_storage") == [
        {"kind": "dataset", "repo_id": "acct/d1"},
        {"kind": "model", "repo_id": "acct/m1"},
    ]
    assert ports.sleeps == []


def test_a_storage_count_that_cannot_be_made_is_no_count() -> None:
    """Ruling T11-10: an entry with no size, or with no `private` field, ends the count with `no answer`. The break:
    a count that reads a part of the account as zero bytes and lets a full account take an upload."""
    for change in ("no size of a bucket", "no private field", "no used storage"):
        ports = Ports()
        world = ports.world
        world.buckets = [hf.HubBucket("acct/stage", True, None if change == "no size of a bucket" else 1)]
        world.repos["dataset"] = [hf.HubRepo("acct/d1", None if change == "no private field" else True)]
        world.used = {"acct/d1": None if change == "no used storage" else 1}
        assert _unavailable(ports.executor.storage_used_bytes) == (NO_ANSWER, "storage"), change
    ports = Ports()
    ports.world.failing["list_buckets"] = [_error(429)]
    assert _unavailable(ports.executor.storage_used_bytes) == (RATE_LIMIT, "storage")


# --- the staging store ------------------------------------------------------------------------------------------------


def test_store_reads_into_memory() -> None:
    """Spec D13 and T19: `read` gives the bytes of an object from one call of the client that takes no local path,
    so the bytes of a result never go to a file of the coordinator. A path that the bucket does not hold raises
    `FileNotFoundError`. The break: rows of a restricted match in a temp folder."""
    ports = Ports()
    ports.world.objects["out/results/a/rows.parquet"] = b"\x00rows"
    assert ports.store.read("out/results/a/rows.parquet") == b"\x00rows"
    assert ports.world.calls == [("read_bucket_file", {"bucket_id": BUCKET, "path": "out/results/a/rows.parquet"})]
    with pytest.raises(FileNotFoundError, match="out/results/none"):
        ports.store.read("out/results/none")
    assert ports.sleeps == []


def test_store_puts_files_in_one_call() -> None:
    """Spec D13: `put_all` writes its files with one call of the client, in their order. With no file it makes no
    call. The break: a call of about 0.9 s for each of the 19 files of a match (run 2)."""
    ports = Ports()
    ports.store.put_all([("in/bundles/11/x/a.parquet", b"a"), ("in/bundles/11/x/b.parquet", b"b")])
    ports.store.put_all([("in/bundles/11/x/c.parquet", b"c")])
    ports.store.put_all([])
    assert [told["add"] for told in ports.world.told("batch_bucket_files")] == [
        [(b"a", "in/bundles/11/x/a.parquet"), (b"b", "in/bundles/11/x/b.parquet"), (b"", "out/.keep")],
        [(b"c", "in/bundles/11/x/c.parquet")],
    ]


def test_an_upload_draws_no_progress_bar(monkeypatch: pytest.MonkeyPatch) -> None:
    """The client draws a progress bar for each upload, and each redraw is a line of a log file. Run 2 wrote 110 KB of
    them for 54 files. The setting of the process is as before after the call. The break: a night whose log holds a
    few real lines among thousands."""
    seen: list[bool] = []

    def batch(_self: HfApi, _bucket_id: str, **_told: Any) -> None:
        seen.append(are_progress_bars_disabled())

    monkeypatch.setattr(HfApi, "batch_bucket_files", batch)
    before = are_progress_bars_disabled()
    hf.HubClient("no-token").batch_bucket_files(BUCKET, add=[(b"x", "in/x")])
    assert (before, seen, are_progress_bars_disabled()) == (False, [True], False)


def test_store_puts_lists_and_deletes() -> None:
    """Spec D13: a `put` writes one object of the staging bucket, `list` has each object below a prefix, sorted,
    with its size, and `delete` removes objects in one call. The first `put` of a store also writes the empty
    object `out/.keep`: a job cannot mount a folder that has no object (ruling T11-12). The break: a first fan-out
    whose every job fails at its mount."""
    ports = Ports()
    world = ports.world
    ports.store.put("in/code/abc", b"archive")
    ports.store.put("in/bundles/11/x/part.parquet", b"part-1")
    assert world.told("batch_bucket_files") == [
        {"bucket_id": BUCKET, "add": [(b"archive", "in/code/abc"), (b"", "out/.keep")], "delete": None},
        {"bucket_id": BUCKET, "add": [(b"part-1", "in/bundles/11/x/part.parquet")], "delete": None},
    ]
    world.objects["in/codex"] = b"1"
    assert ports.store.list("in/code") == [StoredObject("in/code/abc", 7), StoredObject("in/codex", 1)]
    assert ports.store.list("in/code/") == [StoredObject("in/code/abc", 7)]
    assert ports.store.list("") == [
        StoredObject("in/bundles/11/x/part.parquet", 6),
        StoredObject("in/code/abc", 7),
        StoredObject("in/codex", 1),
        StoredObject("out/.keep", 0),
    ]
    assert world.told("list_bucket_tree") == [
        {"bucket_id": BUCKET, "folder": "in"},
        {"bucket_id": BUCKET, "folder": "in/code"},
        {"bucket_id": BUCKET, "folder": None},
    ]
    assert ports.store.list("out/results/none/") == []  # a folder with no object: the Hub answers 404
    ports.store.delete(["in/code/abc", "in/none"])
    assert world.told("batch_bucket_files")[-1] == {
        "bucket_id": BUCKET,
        "add": None,
        "delete": ["in/code/abc", "in/none"],
    }
    assert "in/code/abc" not in world.objects
    calls = len(world.calls)
    ports.store.delete([])
    assert len(world.calls) == calls
    assert ports.sleeps == []


def test_a_delete_of_a_path_that_is_gone_is_no_error() -> None:
    """The port contract: a delete of a path that the bucket does not hold is no error. The Hub can list such a
    path as a failed operation of its batch (not known before a real run), so the store then looks whether each
    failed path is still there. A path that is still there is a failure. The break: a clean-up that fails because
    another clean-up was first; or a path that stays and is reported as deleted."""
    ports = Ports()
    world = ports.world
    world.objects.update({"in/code/abc": b"1", "in/code/def": b"2", "in/code/defg": b"3"})
    world.reports_missing = True
    ports.store.delete(["in/code/abc", "in/none"])
    assert sorted(world.objects) == ["in/code/def", "in/code/defg"]
    ports.store.delete(["in/code/de"])  # no object has this path; two objects have it as the start of their path
    world.kept = {"in/code/def"}
    assert _unavailable(lambda: ports.store.delete(["in/code/def", "in/code/defg"])) == (NO_ANSWER, "delete")
    assert sorted(world.objects) == ["in/code/def"]
    world.kept = set()
    world.objects.clear()
    ports.store.delete(["in/code/def"])  # the folder of the failed path has no object: the Hub answers 404
    assert ports.sleeps == []


def test_private_reads_the_bucket_at_each_call() -> None:
    """Spec D13: `private` reads the bucket at each call, and only the answer `True` is private. A bucket that the
    token does not see is `token`. The break: an upload to a bucket that was made public after the first check."""
    ports = Ports()
    assert ports.store.private() is True
    ports.world.private = False
    assert ports.store.private() is False
    ports.world.private = None
    assert ports.store.private() is False
    assert ports.world.told("bucket_info") == [{"bucket_id": BUCKET}] * 3
    ports.world.failing["bucket_info"] = [_error(404)]
    assert _unavailable(ports.store.private) == (TOKEN, "private")
    ports.world.failing["list_bucket_tree"] = [_error(404)]
    assert _unavailable(lambda: ports.store.list("")) == (TOKEN, "list")
    ports.world.failing["read_bucket_file"] = [_error(401)]
    assert _unavailable(lambda: ports.store.read("owner.json")) == (TOKEN, "read")


# --- refusals, timeouts and repeats -----------------------------------------------------------------------------------


def test_a_refusal_names_its_cause() -> None:
    """Spec D10, D14: a rate-limit answer raises `rate limit` at once, a refused token raises `token`, a 403 that
    names the storage limit raises `storage limit` (R26), and an answer that no rule knows raises `no answer`. None
    of them is sent again. The break: a full account that is reported as a bad token."""
    cases = (
        (429, "too many requests", RATE_LIMIT),
        (401, "invalid token", TOKEN),
        (403, "forbidden", TOKEN),
        (403, "Private storage limit reached for the account", STORAGE_LIMIT),
        (400, "bad request", NO_ANSWER),
    )
    for status, text, cause in cases:
        ports = Ports()
        ports.world.failing["batch_bucket_files"] = [_error(status, text)]
        assert _unavailable(lambda ports=ports: ports.store.put("in/code/abc", b"1")) == (cause, "put"), status
        ports.world.failing["inspect_job"] = [_error(status, text)]
        assert _unavailable(lambda ports=ports: ports.executor.state("a")) == (cause, "state"), status
        assert ports.world.names() == ["batch_bucket_files", "inspect_job"]
        assert ports.sleeps == []


def test_a_call_with_no_answer_is_repeated() -> None:
    """Spec D11: a call that fails with a 5xx, a 408 or a transport error is made again, at most 3 times, with a
    growing pause. Then the port raises `no answer`. The break: a poll that one lost packet turns into an outage."""
    ports = Ports()
    ports.world.failing["bucket_info"] = [_error(503), httpx2.ConnectError("no route")]
    assert ports.store.private() is True
    assert ports.world.names() == ["bucket_info"] * 3
    assert ports.sleeps == [2.0, 4.0]
    ports.world.failing["bucket_info"] = [_error(408), _error(500), httpx2.ReadTimeout("slow"), _error(502)]
    assert _unavailable(ports.store.private) == (NO_ANSWER, "private")
    assert ports.world.names() == ["bucket_info"] * 7
    assert ports.sleeps == [2.0, 4.0, 2.0, 4.0, 8.0]


def test_a_fault_of_the_code_is_no_outage() -> None:
    """Ruling T11-19: an outage is an answer of the Hub with an error status, a failure of the transfer, or a body
    that is no JSON. Each other exception is a fault of the code, or an answer that the code cannot read. It leaves
    the port unchanged and it is not repeated, so the run records it as a failure of the delegation code with its
    class. The break: a `TypeError` of this module that reads as `no answer` after four calls."""
    ports = Ports()
    ports.world.failing["bucket_info"] = [TypeError("a fault"), KeyError("id")]
    with pytest.raises(TypeError, match="a fault"):
        ports.store.private()
    with pytest.raises(KeyError, match="id"):
        ports.store.private()
    assert ports.world.names() == ["bucket_info"] * 2
    assert ports.sleeps == []
    ports.world.failing["bucket_info"] = [json.JSONDecodeError("no JSON", "<html>", 0), OSError("a broken pipe")]
    assert ports.store.private() is True
    assert ports.world.names() == ["bucket_info"] * 5
    assert ports.sleeps == [2.0, 4.0]


def test_a_launch_that_fails_with_a_fault_takes_its_job_or_raises_the_fault() -> None:
    """Ruling T11-19: a launch call that fails with a fault can have started its job, because the pinned client
    reads the answer after the Hub made the job. So the executor looks for the job of the call first. It takes
    the job that it finds. With no job it raises the fault, and it does not send the launch again. The break: a
    job with no owner that runs to its timeout; or a fault that is sent four times and reads as `no answer`."""
    ports = Ports()
    ports.world.unread_answers = 1
    assert ports.executor.launch(_request()) == "job-1"
    assert ports.world.names() == ["run_job", "list_jobs"]
    assert ports.sleeps == [2.0]
    ports.world.failing["run_job"] = [TypeError("a fault")]
    with pytest.raises(TypeError, match="a fault"):
        ports.executor.launch(_request())
    assert ports.world.names() == ["run_job", "list_jobs"] * 2
    assert ports.sleeps == [2.0, 2.0]
    assert sorted(ports.world.jobs) == ["job-1"]


def test_an_upload_and_a_delete_are_not_repeated_by_the_port() -> None:
    """Ruling T11-17: the batch call of the pinned client, which a `put` and a `delete` use, repeats its request by
    itself. The port adds no repeat of its own, so a failure of the call is `no answer` at once. A `put` that
    failed has not written `out/.keep`, so the next `put` writes it. The break: 24 uploads of one object in an
    outage; or a store whose `out/` has no object after a first upload that failed."""
    ports = Ports()
    ports.world.failing["batch_bucket_files"] = [_error(503), httpx2.ReadTimeout("slow")]
    assert _unavailable(lambda: ports.store.put("in/code/abc", b"1")) == (NO_ANSWER, "put")
    assert _unavailable(lambda: ports.store.delete(["in/code/abc"])) == (NO_ANSWER, "delete")
    assert ports.world.names() == ["batch_bucket_files"] * 2
    assert ports.sleeps == []
    ports.store.put("in/code/abc", b"1")
    assert ports.world.told("batch_bucket_files")[-1]["add"] == [(b"1", "in/code/abc"), (b"", "out/.keep")]


class Wire:
    """A mock transport for the real client: it keeps each request, and it answers by the route."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, str, dict[str, Any]]] = []  # the method, the path and the timeouts
        self.urls: list[tuple[str, str, str | None]] = []  # the method, the URL with its query, the authorization
        self.bodies: list[Any] = []
        self.statuses: list[int] = []  # the status of the next answers; then each answer is that of its route
        self.paged = False  # the first answer of a listing names a next page

    def answer(self, request: httpx2.Request) -> httpx2.Response:
        path = request.url.path
        self.seen.append((request.method, path, dict(request.extensions["timeout"])))
        self.urls.append((request.method, str(request.url), request.headers.get("authorization")))
        if request.content and request.headers.get("content-type", "").startswith("application/json"):
            self.bodies.append(json.loads(request.content))
        if self.statuses:
            return httpx2.Response(self.statuses.pop(0), json={"error": "the answer of a test"}, request=request)
        job = {
            "id": "j1",
            "createdAt": "2026-12-30T08:00:00.000Z",
            "owner": {"id": "o1", "name": "acct", "type": "user"},
            "status": {"stage": "RUNNING", "message": None},
            "labels": dict(LABELS),
        }
        listing = self._listing(path, job) if request.method == "GET" else None
        if listing is not None:
            more = self.paged and "cursor" not in request.url.params
            link = {"Link": f'<https://huggingface.co{path}?cursor=2>; rel="next"'} if more else {}
            return httpx2.Response(200, json=listing, headers=link, request=request)
        if path in ("/api/jobs/acct", "/api/jobs/acct/j1"):
            return httpx2.Response(200, json=job, request=request)
        if path in ("/api/jobs/acct/j1/cancel", "/api/buckets/acct/stage/batch"):
            return httpx2.Response(200, json={}, request=request)
        if path == "/api/buckets/acct/stage":
            info = {"id": BUCKET, "private": True, "createdAt": "2026-12-01T00:00:00.000Z", "size": 9, "totalFiles": 1}
            return httpx2.Response(200, json=info, request=request)
        if path == "/buckets/acct/stage/resolve/out/results/a/rows.parquet":
            return httpx2.Response(200, content=b"rows", request=request)
        return httpx2.Response(404, json={"error": f"no route of the test for {path}"}, request=request)

    @staticmethod
    def _listing(path: str, job: dict[str, Any]) -> list[Any] | None:
        if path == "/api/jobs/acct":
            return [job]
        if path.startswith("/api/buckets/acct/stage/tree"):
            # The Hub lists the folders of a recursive tree listing too. A folder has no size, and it is no object.
            return [
                {"type": "directory", "path": "out/results/a", "uploadedAt": "2026-12-01T00:00:00.000Z"},
                {"type": "file", "path": "out/results/a/rows.parquet", "size": 4, "xetHash": "0" * 64},
            ]
        if path in ("/api/buckets/acct", "/api/datasets", "/api/models"):
            return []
        return None

    def routes(self) -> list[tuple[str, str]]:
        return [(method, path) for method, path, _timeouts in self.seen]


@pytest.fixture
def wire(monkeypatch: pytest.MonkeyPatch) -> Iterator[Wire]:
    """The shared session of the client on a mock transport, and the default session again after the test.

    The client puts its telemetry into the `User-Agent`. For that, the first request of a process asks the Hub for a
    list that `HF_HOME` keeps for one day. So a test would see one more request on a fresh machine, or once a day. The
    fixture switches the telemetry off."""
    from huggingface_hub import constants
    from huggingface_hub.utils._http import default_client_factory

    monkeypatch.setattr(constants, "HF_HUB_DISABLE_TELEMETRY", True)
    wire = Wire()
    set_client_factory(
        lambda: httpx2.Client(transport=httpx2.MockTransport(wire.answer), follow_redirects=True, timeout=None)
    )
    try:
        yield wire
    finally:
        set_client_factory(default_client_factory)


def test_calls_have_timeouts_and_repeats(wire: Wire) -> None:
    """Spec D11, with the real client on a mock transport: a call that the Hub answers twice with a 503 and then
    with its answer is three requests, with a growing pause, and each request has the four timeouts. A fourth
    failure raises `PortUnavailable`. The break: a read of a job that hangs for hours (silly-kicks: 2 h 10 min),
    because the client sends its requests with no timeout."""
    sleeps: list[float] = []
    executor = hf.HfExecutor(CONFIG, WIRE_TOKEN, sleep=sleeps.append)
    wire.statuses = [503, 503]
    state = executor.state("j1")
    assert state is not None
    assert (state.job_id, state.stage, state.labels) == ("j1", "running", LABELS)
    assert state.created_at == T0
    assert wire.routes() == [("GET", "/api/jobs/acct/j1")] * 3
    assert [timeouts for _, _, timeouts in wire.seen] == [TIMEOUTS] * 3
    assert sleeps == [2.0, 4.0]
    wire.statuses = [503, 503, 503, 503]
    assert _unavailable(lambda: executor.state("j1")) == (NO_ANSWER, "state")
    assert len(wire.seen) == 3 + 4
    assert sleeps == [2.0, 4.0, 2.0, 4.0, 8.0]
    wire.statuses = [404]
    assert executor.state("j1") is None


def test_each_port_call_sets_the_timeouts_and_no_other_call_does(wire: Wire) -> None:
    """Ruling T11-2, with the real client on a mock transport: each request of a port call has the four timeouts,
    and a request of the same client outside a port call has none, as before this cycle. So the calls of the lake
    storage keep their behaviour. The launch sends no secret and no environment. A `put` is not here: its bytes go
    over xet, which a mock transport cannot answer. The break: a port call with no bound, or a change of every
    Hub call of the process."""
    executor = hf.HfExecutor(CONFIG, WIRE_TOKEN, sleep=lambda _seconds: None)
    store = hf.HfStagingStore(CONFIG, WIRE_TOKEN, sleep=lambda _seconds: None)
    assert executor.launch(_request()) == "j1"
    executor.cancel("j1")
    assert [state.job_id for state in executor.active()] == ["j1"]
    assert executor.storage_used_bytes() == 0
    assert store.private() is True
    assert store.list("out/results/") == [StoredObject("out/results/a/rows.parquet", 4)]
    assert store.read("out/results/a/rows.parquet") == b"rows"
    store.delete(["out/results/a/rows.parquet"])
    assert wire.routes() == [
        ("POST", "/api/jobs/acct"),
        ("POST", "/api/jobs/acct/j1/cancel"),
        ("GET", "/api/jobs/acct"),
        ("GET", "/api/buckets/acct"),
        ("GET", "/api/datasets"),
        ("GET", "/api/models"),
        ("GET", "/api/buckets/acct/stage"),
        ("GET", "/api/buckets/acct/stage/tree/out/results"),
        ("GET", "/buckets/acct/stage/resolve/out/results/a/rows.parquet"),
        ("POST", "/api/buckets/acct/stage/batch"),
    ]
    assert [timeouts for _, _, timeouts in wire.seen] == [TIMEOUTS] * 10
    assert {authorization for _, _, authorization in wire.urls} == {f"Bearer {WIRE_TOKEN}"}
    (launch,) = wire.bodies
    assert not launch.get("secrets") and not launch.get("environment")
    assert launch["dockerImage"] == hf.IMAGE
    assert (launch["flavor"], launch["timeoutSeconds"], launch["schedulingTimeoutSeconds"]) == (
        "cpu-upgrade",
        1800,
        600,
    )
    assert launch["attempts"] == 1
    assert launch["labels"] == {**LABELS, "name": launch["labels"]["name"]}
    assert [(volume["path"], volume["mountPath"], volume["readOnly"]) for volume in launch["volumes"]] == [
        ("in", "/in", True),
        ("out", "/out", False),
    ]
    assert WIRE_TOKEN not in json.dumps(launch)
    HfApi(token=WIRE_TOKEN).bucket_info(BUCKET)  # a call outside a port, as the lake storage makes it
    assert wire.seen[-1] == ("GET", "/api/buckets/acct/stage", NO_TIMEOUTS)


def test_a_listing_is_one_request_for_a_page(wire: Wire) -> None:
    """Ruling T11-16, with the real client on a mock transport: the listing calls of the pinned client repeat a
    request by themselves, 5 times, and they sleep until the reset time of a rate limit. The Hub client of the
    ports sends its listing requests itself: one request for a page. So a listing has the repeats of the port
    (spec D11), and a rate-limit answer reaches the fan-out at once (spec D10). The break: a rate limit that the
    fan-out never sees, because the client sleeps through it inside a port call."""
    sleeps: list[float] = []
    executor = hf.HfExecutor(CONFIG, WIRE_TOKEN, sleep=sleeps.append)
    wire.statuses = [503, 503]
    assert [state.job_id for state in executor.active()] == ["j1"]
    assert wire.routes() == [("GET", "/api/jobs/acct")] * 3
    assert sleeps == [2.0, 4.0]
    wire.statuses = [429]
    assert _unavailable(executor.active) == (RATE_LIMIT, "active")
    assert len(wire.seen) == 4
    assert sleeps == [2.0, 4.0]
    wire.paged = True
    assert [state.job_id for state in executor.active()] == ["j1", "j1"]  # the jobs of both pages


def test_listing_requests_equal_those_of_the_pinned_client(wire: Wire) -> None:
    """Ruling T11-16: the Hub client of the ports sends its listing requests itself. Each must be the request that
    the pinned client sends for the same listing: the same method, the same URL with its query, the same
    authorization, and the same next page. The break: a client upgrade that moves a route, which this module
    would not follow."""
    client = hf.HubClient(WIRE_TOKEN)
    api = HfApi(token=WIRE_TOKEN)
    wire.paged = True
    stages = ["SCHEDULING", "RUNNING"]
    named = {"lake": "lake-1", "name": "n-1"}
    pairs: tuple[tuple[Callable[[], object], Callable[[], object]], ...] = (
        (
            lambda: client.list_jobs(namespace="acct", status=stages, labels=named),
            lambda: list(api.list_jobs(namespace="acct", status=stages, labels=named)),
        ),
        (lambda: client.list_jobs(namespace="acct"), lambda: list(api.list_jobs(namespace="acct"))),
        (
            lambda: client.list_bucket_tree(BUCKET, "out/results"),
            lambda: list(api.list_bucket_tree(BUCKET, "out/results", recursive=True)),
        ),
        (lambda: client.list_bucket_tree(BUCKET, None), lambda: list(api.list_bucket_tree(BUCKET, recursive=True))),
        (lambda: client.list_buckets("acct"), lambda: list(api.list_buckets("acct"))),
        (lambda: client.list_repos("dataset", "acct"), lambda: list(api.list_datasets(author="acct"))),
        (lambda: client.list_repos("model", "acct"), lambda: list(api.list_models(author="acct"))),
    )
    for mine, theirs in pairs:
        wire.urls.clear()
        mine()
        sent = list(wire.urls)
        wire.urls.clear()
        theirs()
        assert sent == wire.urls
        assert len(sent) == 2  # the first page and the next page
    assert client.list_bucket_tree(BUCKET, "out/results") == [hf.HubFile("out/results/a/rows.parquet", 4)] * 2


def test_the_batch_call_of_the_pinned_client_repeats_by_itself(wire: Wire, monkeypatch: pytest.MonkeyPatch) -> None:
    """The reason for ruling T11-17, with the real client on a mock transport: the batch call of the pinned client
    sends its request again by itself after a 503, with its own pauses, and the port adds no pause. Each of the
    requests has the four timeouts. When this test fails after an upgrade of the client, the client no longer
    repeats the call, and the port must."""
    pauses_of_the_client: list[float] = []
    monkeypatch.setattr("time.sleep", pauses_of_the_client.append)  # the client pauses with `time.sleep`
    pauses_of_the_port: list[float] = []
    store = hf.HfStagingStore(CONFIG, WIRE_TOKEN, sleep=pauses_of_the_port.append)
    wire.statuses = [503, 503]
    store.delete(["in/code/abc"])
    assert wire.routes() == [("POST", "/api/buckets/acct/stage/batch")] * 3
    assert [timeouts for _, _, timeouts in wire.seen] == [TIMEOUTS] * 3
    assert pauses_of_the_client == [1, 2]
    assert pauses_of_the_port == []


# --- the tokens -------------------------------------------------------------------------------------------------------


def test_token_readers() -> None:
    """T20 (spec D12): the staging token has one reader module (`test_jobs_token_confinement.py` holds the two of the
    launch token), and `delegate/hf.py` never names the lake token. With the lake token set and no launch token, no
    port is made: the delegation has no fallback to the lake token. The break: a lake token that starts jobs, or a job
    token on the lake path."""
    assert hf.STAGING_TOKEN_ENV == "LAKEHOUSE_HF_STAGING_TOKEN"  # noqa: S105 - a name, not a secret
    assert token_readers("STAGING_TOKEN_ENV", hf.STAGING_TOKEN_ENV) == {"delegate/hf.py"}
    assert HF_TOKEN_ENV not in (SRC / "delegate" / "hf.py").read_text(encoding="utf-8")
    both = {JOBS_TOKEN_ENV: "a", hf.STAGING_TOKEN_ENV: "b"}
    for env in (
        {HF_TOKEN_ENV: "c", hf.STAGING_TOKEN_ENV: "b"},
        {HF_TOKEN_ENV: "c", JOBS_TOKEN_ENV: "a"},
        {**both, JOBS_TOKEN_ENV: ""},
        {**both, hf.STAGING_TOKEN_ENV: ""},
        {},
    ):
        assert _unavailable(lambda env=env: hf.open_ports(CONFIG, env)) == (TOKEN, "open")
    executor, store = hf.open_ports(CONFIG, both)
    assert isinstance(executor, hf.HfExecutor)
    assert isinstance(store, hf.HfStagingStore)
    with pytest.raises(ValueError, match=r"delegate\.hf\.namespace"):
        hf.open_ports(DelegateHfConfig(), both)


def test_the_doctor_gets_the_token_facts_and_no_value() -> None:
    """Delegation plan Task 12 (spec D12, D19): `doctor` needs the names of the tokens that are not set, and whether
    the two tokens have one value. This module is the one reader of both tokens, so it gives both facts, and it gives
    no value. The names in the doctor texts (`delegate.health`) are the names that this module reads. The break: a
    doctor that reads a token itself, or that names a variable that no port reads."""
    both = {JOBS_TOKEN_ENV: "a" * 20, hf.STAGING_TOKEN_ENV: "b" * 20}
    assert hf.missing_token_names(both) == ()
    assert hf.missing_token_names({**both, JOBS_TOKEN_ENV: ""}) == (JOBS_TOKEN_ENV,)
    assert hf.missing_token_names({JOBS_TOKEN_ENV: "a"}) == (hf.STAGING_TOKEN_ENV,)
    assert hf.missing_token_names({HF_TOKEN_ENV: "c"}) == (JOBS_TOKEN_ENV, hf.STAGING_TOKEN_ENV)
    assert hf.same_token_values({**both, hf.STAGING_TOKEN_ENV: "a" * 20}) is True
    assert hf.same_token_values(both) is False
    assert hf.same_token_values({**both, hf.STAGING_TOKEN_ENV: "a" * 19}) is False  # a part of a value is not the value
    for unset in ({}, {JOBS_TOKEN_ENV: "", hf.STAGING_TOKEN_ENV: ""}, {JOBS_TOKEN_ENV: "a" * 20}):
        assert hf.same_token_values(unset) is False  # two tokens that are not set are not one token
    assert (health.LAUNCH_TOKEN_NAME, health.STAGING_TOKEN_NAME) == (JOBS_TOKEN_ENV, hf.STAGING_TOKEN_ENV)


# --- the job text and the pins ----------------------------------------------------------------------------------------


def test_pins() -> None:
    """T22 (spec D20): the job installs the `uv` of the job image by its hash, and the image has a digest. The job
    text compares the SHA-256 of the code archive, installs with required hashes, installs the locked packages
    without the project and without the four packages that have no wheel, and starts the worker behind the mask.
    It names no option of a test host. The break: a job that runs other code or other packages than its
    coordinator."""
    dockerfile = (V2 / "deploy" / "job" / "Dockerfile").read_text(encoding="utf-8")
    (version,) = re.findall(r"^RUN pip install --no-cache-dir uv==(\S+)$", dockerfile, flags=re.MULTILINE)
    assert re.fullmatch(rf"uv=={re.escape(version)} --hash=sha256:[0-9a-f]{{64}}", hf.UV_REQUIREMENT)
    assert re.fullmatch(r"python:3\.12\.\d+-bookworm@sha256:[0-9a-f]{64}", hf.IMAGE)
    assert hf.NOT_INSTALLED == ("dbt-core-experimental-parser", "gitignore-parser", "taipy-common", "taipy-gui")
    shell, option, text = hf.job_command(CODE, JOB_FILE)
    assert (shell, option) == ("sh", "-c")
    assert "set -eu" in text
    assert f"/in/code/{CODE}" in text
    assert f"printf '%s  %s\\n' {CODE} " in text
    assert "sha256sum -c" in text
    assert "--require-hashes" in text
    assert hf.UV_REQUIREMENT in text
    assert "uv sync --frozen --no-dev --no-build --no-install-project" in text
    assert text.count("--no-install-package") == len(hf.NOT_INSTALLED)
    for name in hf.NOT_INSTALLED:
        assert f"--no-install-package {name}" in text
    assert "UV_PYTHON_DOWNLOADS=never" in text
    worker = "python -m lakehouse.mask -- python -m lakehouse.delegate.worker --in /in --out /out"
    assert text.rstrip().endswith(f"{worker} fanouts/run-1/frames/jobs/1.json")  # the job file without `in/`
    for option_of_a_test_host in ("--cores", "--memory-bytes", "--write-check-wait-seconds"):
        assert option_of_a_test_host not in text
    assert text.index("sha256sum -c") < text.index("tar -xf") < text.index("uv sync") < text.index(worker)


def test_job_command_refuses_a_value_that_is_not_plain() -> None:
    """The job text is a shell text, so each value in it is checked first: a code id is 64 hex digits, and a job file
    is a plain path below `in/`. The break: a text that a path with a space or a `;` changes."""
    for code_id in ("c" * 63, "C" * 64, f"{'c' * 60}; ls", ""):
        with pytest.raises(ValueError, match="code id"):
            hf.job_command(code_id, JOB_FILE)
    for job_file in ("fanouts/run-1/jobs/1.json", "in/a b/1.json", "in/a/1.json; ls", "in/../x.json", "in/a/1.txt"):
        with pytest.raises(ValueError, match="job file"):
            hf.job_command(CODE, job_file)
