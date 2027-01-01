"""The HF form of the two ports of the compute delegation (delegation spec D10 to D14, D20).

`HfExecutor` starts, reads and cancels HF Jobs with the launch token. `HfStagingStore` writes, lists, reads and
deletes the objects of the one private staging bucket with the staging token. No token goes into a job: a job
gets two mounts of the staging bucket, `in/` read-only and `out/` read-write, and nothing else.

Rules of each call of the Hub (spec D10, D11):

- Each request has explicit timeouts. The pinned client sends its requests with none, so a request hook of the
  shared session sets them, only while a port call runs in its thread. Each other Hub call of the process is as
  it was.
- A call with no clear answer (a transport error, a 408, a 5xx or a body that is no JSON) is made again, at most
  3 times, with a growing pause. Then the port raises `PortUnavailable("no answer", <phase>)`.
- A refusal is never repeated: a 429 is `rate limit`, a 401 or a 403 is `token`, and a refusal that names the
  storage limit is `storage limit`.
- Each other exception is a fault of the code, or an answer that the code cannot read. It is no outage: it leaves
  the port unchanged, and the run records it as a failure of the delegation code.
- The listing calls of the pinned client repeat a request by themselves, and they sleep until the reset time of a
  rate limit. So `HubClient` sends the listing requests itself, one request for a page.
- The batch call of a `put` and a `delete` uploads over xet and sends its request inside the pinned client, with
  the repeats of the client. The port adds none to it.
"""

from __future__ import annotations

import hmac
import json
import re
import threading
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final, Literal
from urllib.parse import quote

import httpx2
from huggingface_hub import HfApi, JobInfo, Volume, get_session, hf_raise_for_status
from huggingface_hub.errors import BucketBatchError, HfHubHTTPError
from huggingface_hub.utils import (
    build_hf_headers,  # pyright: ignore[reportUnknownVariableType] - a bare dict parameter
    disable_progress_bars,
)

from lakehouse.config.model import DelegateHfConfig
from lakehouse.delegate.layout import JOB_FILE, code_path
from lakehouse.delegate.limits import API_REPEATS
from lakehouse.delegate.ports import (
    NO_ANSWER,
    RATE_LIMIT,
    STORAGE_LIMIT,
    TOKEN,
    EndClass,
    Executor,
    JobRequest,
    JobState,
    PortUnavailable,
    StagingStore,
    StoredObject,
)
from lakehouse.hashing import SHA256_HEX
from lakehouse.logging import get_logger
from lakehouse.schedule.hf_jobs import JOBS_TOKEN_ENV

__all__ = [
    "IMAGE",
    "NOT_INSTALLED",
    "STAGING_TOKEN_ENV",
    "UV_REQUIREMENT",
    "HfExecutor",
    "HfStagingStore",
    "HubBucket",
    "HubClient",
    "HubFile",
    "HubJob",
    "HubRepo",
    "RepoKind",
    "end_class",
    "job_command",
    "missing_token_names",
    "open_ports",
    "same_token_values",
]

_log = get_logger("lakehouse.runs.run")  # one logger name for the whole run

#: The environment name of the staging token (spec D12): it writes and reads the staging bucket, and nothing else.
STAGING_TOKEN_ENV: Final = "LAKEHOUSE_HF_STAGING_TOKEN"  # noqa: S105 - the name of a variable, not a secret
#: The image of a job, by its digest (spec D20).
IMAGE: Final = "python:3.12.14-bookworm@sha256:dbbe4ceb97851e2e5fa83798b239811f871cb743b259ba3563737349f6bcfaa0"
#: The `uv` that a job installs, with its hash: the version of the job image of the nightly (`deploy/job/Dockerfile`).
UV_REQUIREMENT: Final = "uv==0.9.28 --hash=sha256:7b8460a2b624d8ab27cb293a2c9f2393f9efc4e36e0fb886a6c2360e23fb48be"
#: The locked packages that a job does not install: they have no wheel, and no compute step imports them.
NOT_INSTALLED: Final = ("dbt-core-experimental-parser", "gitignore-parser", "taipy-common", "taipy-gui")

RepoKind = Literal["dataset", "model"]

_PYTHON: Final = "/usr/local/bin/python3.12"  # the interpreter of the image
_JOB_FILE: Final = re.compile(rf"in/({JOB_FILE})")
#: The object that gives the folder `out/` an object: a job cannot mount a folder of a bucket that has none.
_KEEP: Final = "out/.keep"
#: The timeouts of each request of a port call, in seconds.
_TIMEOUTS: Final[Mapping[str, float]] = {"connect": 10.0, "read": 60.0, "write": 60.0, "pool": 10.0}
#: The pause before each repeat of a call, in seconds.
_PAUSES: Final = tuple(2.0 * 2**number for number in range(API_REPEATS))
_MAX_PAGES: Final = 1000  # a listing with more pages is a fault of the answers, not a listing
_STAGES: Final[Mapping[str, Literal["waiting", "running"]]] = {"SCHEDULING": "waiting", "RUNNING": "running"}
_GONE: Final = frozenset({404})
#: The failures of a call that are an outage of the Hub: an answer with an error status or a failure of the transfer
#: (the errors of the HTTP client and of the xet transfer), and a body that is no JSON.
_OUTAGES: Final = (httpx2.HTTPError, OSError, json.JSONDecodeError)
#: The answers to a cancel that the executor decides from the state of the job.
_CANCEL_REFUSALS: Final = frozenset({400, 404, 409, 422})


# --- the records and the client of the Hub ----------------------------------------------------------------------------


@dataclass(frozen=True)
class HubJob:
    """A job as the Hub gives it. `stage` is the text of the Hub (`SCHEDULING`, `RUNNING`, `COMPLETED`, ...)."""

    id: str
    stage: str
    message: str | None
    labels: Mapping[str, str]
    created_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None


@dataclass(frozen=True)
class HubFile:
    """A file of a bucket: its path from the root of the bucket, and its size in bytes."""

    path: str
    size: int


@dataclass(frozen=True)
class HubBucket:
    """A bucket. A field is None when the Hub did not give it."""

    id: str
    private: bool | None
    size: int | None


@dataclass(frozen=True)
class HubRepo:
    """A dataset or a model. `private` is None when the Hub did not give it."""

    id: str
    private: bool | None


def _job_record(info: JobInfo) -> HubJob:
    stage: Any = info.status.stage
    return HubJob(
        id=info.id,
        stage=str(getattr(stage, "value", stage)),
        message=info.status.message,
        labels=dict(info.labels or {}),
        created_at=info.created_at,
        started_at=info.started_at,
        finished_at=info.finished_at,
    )


def _optional_int(value: object) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def _optional_bool(value: object) -> bool | None:
    return value if isinstance(value, bool) else None


class HubClient:
    """Each call of the Hub that a port makes, with one token. A method is one answer of the Hub, read to its end:
    no method gives a generator, so no request is sent after the method ends. A failure is the error of the
    pinned client. A test gives a port a subclass that overrides each method.

    The client has no way to give a job a secret or an environment (spec D12)."""

    def __init__(self, token: str) -> None:
        self._token = token
        self._api = HfApi(token=token)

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
        """Start a job, and give its id. The Hub keeps `name` as the label `name`."""
        info = self._api.run_job(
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
        return info.id

    def inspect_job(self, *, job_id: str, namespace: str) -> HubJob:
        return _job_record(self._api.inspect_job(job_id=job_id, namespace=namespace))

    def cancel_job(self, *, job_id: str, namespace: str) -> None:
        self._api.cancel_job(job_id=job_id, namespace=namespace)

    def list_jobs(
        self, *, namespace: str, status: list[str] | None = None, labels: dict[str, str] | None = None
    ) -> list[HubJob]:
        """The jobs of a namespace: those in one of the stages, and with each of the labels."""
        params = [("stage", stage) for stage in status or []]
        params += [("label", f"{key}={value}") for key, value in (labels or {}).items()]
        return [_job_record(JobInfo(**entry)) for entry in self._pages(f"/api/jobs/{namespace}", params)]

    def bucket_info(self, bucket_id: str) -> HubBucket:
        info = self._api.bucket_info(bucket_id)
        return HubBucket(id=info.id, private=_optional_bool(info.private), size=_optional_int(info.size))

    def list_buckets(self, namespace: str) -> list[HubBucket]:
        return [
            HubBucket(
                id=str(entry["id"]), private=_optional_bool(entry.get("private")), size=_optional_int(entry.get("size"))
            )
            for entry in self._pages(f"/api/buckets/{namespace}", [])
        ]

    def batch_bucket_files(
        self, bucket_id: str, *, add: list[tuple[bytes, str]] | None = None, delete: list[str] | None = None
    ) -> None:
        """Write and delete objects of a bucket in one batch. The pinned client repeats the request of the batch by
        itself. When the Hub lists failed operations, the error is the `BucketBatchError` of the client. The client
        draws no progress bar: each redraw would be a line of the log of a run."""
        with disable_progress_bars():
            self._api.batch_bucket_files(bucket_id, add=[*add] if add is not None else None, delete=delete)

    def list_bucket_tree(self, bucket_id: str, folder: str | None) -> list[HubFile]:
        """Each file below a folder of a bucket, at any depth. With None: each file of the bucket."""
        below = "" if folder is None else f"/{quote(folder, safe='')}"
        entries = self._pages(f"/api/buckets/{bucket_id}/tree{below}", [("recursive", "true")])
        return [
            HubFile(path=str(entry["path"]), size=int(entry["size"])) for entry in entries if entry["type"] == "file"
        ]

    def read_bucket_file(self, bucket_id: str, path: str) -> bytes:
        """The bytes of a file of a bucket, into memory. The pinned client reads a file to a local path only."""
        response = get_session().get(
            f"{self._api.endpoint}/buckets/{bucket_id}/resolve/{quote(path)}", headers=self._headers()
        )
        hf_raise_for_status(response)
        return response.content

    def list_repos(self, kind: RepoKind, author: str) -> list[HubRepo]:
        """The datasets or the models of an author."""
        return [
            HubRepo(id=str(entry["id"]), private=_optional_bool(entry.get("private")))
            for entry in self._pages(f"/api/{kind}s", [("author", author)])
        ]

    def used_storage(self, kind: RepoKind, repo_id: str) -> int | None:
        """The storage that a dataset or a model uses, in bytes, or None when the Hub does not give it."""
        if kind == "dataset":
            return _optional_int(self._api.dataset_info(repo_id, expand=["usedStorage"]).used_storage)
        return _optional_int(self._api.model_info(repo_id, expand=["usedStorage"]).used_storage)

    def _headers(self) -> dict[str, str]:
        return build_hf_headers(token=self._token)

    def _pages(self, path: str, params: list[tuple[str, str]]) -> list[dict[str, Any]]:
        """Each entry of a listing of the Hub, page after page: one request for a page. The listing calls of the
        pinned client repeat a request by themselves and sleep until the reset time of a rate limit; the ports
        need the answer of each request (spec D10, D11). `test_delegate_hf.py` compares each listing request with
        that of the pinned client."""
        session = get_session()
        headers = self._headers()
        response = session.get(f"{self._api.endpoint}{path}", params=tuple(params), headers=headers)
        entries: list[dict[str, Any]] = []
        for _page in range(_MAX_PAGES):
            hf_raise_for_status(response)
            entries.extend(response.json())
            following = response.links.get("next", {}).get("url")
            if following is None:
                return entries
            response = session.get(following, headers=headers)
        raise ValueError(f"the listing {path} has more than {_MAX_PAGES} pages")


# --- one call of the Hub: its timeouts, its repeats and its cause -----------------------------------------------------

_scope = threading.local()


def _bound(request: httpx2.Request) -> None:
    """A request hook of the shared session of the pinned client. Inside a port call of this thread, each timeout
    that the request does not have gets its value of `_TIMEOUTS`. Outside a port call the request is unchanged."""
    if not getattr(_scope, "on", False):
        return
    given: Mapping[str, float | None] = request.extensions.get("timeout") or {}
    bounded = {key: value if given.get(key) is None else given[key] for key, value in _TIMEOUTS.items()}
    request.extensions = {**request.extensions, "timeout": bounded}


def _bounded[T](work: Callable[[], T]) -> T:
    """Run a call of the Hub with the timeouts. The hook is put on the session that is live at each call: the client
    makes a new session after a fork and after `set_client_factory`."""
    hooks = get_session().event_hooks["request"]
    if _bound not in hooks:
        hooks.append(_bound)
    before = getattr(_scope, "on", False)
    _scope.on = True
    try:
        return work()
    finally:
        _scope.on = before


class _Unclear(Exception):  # noqa: N818 - a signal for the repeat rule of this module, not an error for a caller
    """A call with no clear answer: a transport error, a 408, a 5xx, or a body that is no JSON. The call can have had
    its effect."""


class _Refused(Exception):  # noqa: N818 - a signal for the port method that made the call, not an error
    """An answer with a status that the caller of the call decides."""

    def __init__(self, status: int) -> None:
        super().__init__(f"the Hub answered {status}")
        self.status = status


def _failure(exc: Exception) -> tuple[int | None, str | None]:
    """The status of a failed call, and the cause of a clear refusal. The cause is None for a call with no clear
    answer."""
    if not isinstance(exc, HfHubHTTPError):
        return None, None
    status = exc.response.status_code
    if status == 408 or status >= 500:
        return status, None
    if status == 429:
        return status, RATE_LIMIT
    if 400 <= status < 500 and "storage limit" in f"{exc} {exc.server_message or ''}".lower():
        return status, STORAGE_LIMIT
    if status in (401, 403):
        return status, TOKEN
    return status, NO_ANSWER


def _once[T](phase: str, work: Callable[[], T], own: frozenset[int] = frozenset()) -> T:
    """One call of the Hub. A status of `own` raises `_Refused`, a clear refusal raises `PortUnavailable` with its
    cause, and a call with no clear answer raises `_Unclear`. An exception that is no outage leaves the call
    unchanged."""
    try:
        return _bounded(work)
    except _OUTAGES as exc:
        status, cause = _failure(exc)
        if status is not None and status in own:
            raise _Refused(status) from exc
        # The class and the server text only: the text of an error can hold a signed URL.
        detail = (exc.server_message or "")[:300] if isinstance(exc, HfHubHTTPError) else ""
        told = {"phase": phase, "status": status, "cause": cause or NO_ANSWER, "error": type(exc).__name__}
        _log.warning("a call of the Hub failed", extra={**told, "detail": detail})
        if cause is None:
            raise _Unclear(phase) from exc
        raise PortUnavailable(cause, phase) from exc


def _ask[T](
    phase: str,
    work: Callable[[], T],
    sleep: Callable[[float], None],
    *,
    own: frozenset[int] = frozenset(),
    pauses: Sequence[float] = _PAUSES,
) -> T:
    """A call of the Hub, and a repeat after each pause while the call has no clear answer (spec D11)."""
    for pause in pauses:
        try:
            return _once(phase, work, own)
        except _Unclear:
            sleep(pause)
    try:
        return _once(phase, work, own)
    except _Unclear as exc:
        raise PortUnavailable(NO_ANSWER, phase) from exc


def _names(config: DelegateHfConfig) -> tuple[str, str]:
    """The namespace and the id of the staging bucket."""
    namespace, bucket_id = config.namespace, config.bucket_id
    if namespace is None or bucket_id is None:
        raise ValueError("delegate.hf.namespace and delegate.hf.bucket must have a value for the HF ports")
    return namespace, bucket_id


# --- the executor -----------------------------------------------------------------------------------------------------


def end_class(stage: str, message: str | None) -> EndClass:
    """The class of the end of a job (spec D11), from the stage and the message of the Hub. The rules for a failed
    job are from real job records (`tests/fixtures/delegate/job_records/`); the rule for `not_scheduled` is an
    assumption, and a message that no rule knows is `other`."""
    if stage in _STAGES:
        raise ValueError(f"a job with the stage {stage} has not ended")
    if stage == "COMPLETED":
        return "completed"
    if stage == "CANCELED":
        return "cancelled"
    if stage != "ERROR":
        return "unknown"
    text = message or ""
    if "Volume mount failed" in text:
        return "mount_failed"
    if "OOMKilled" in text or "exit code: 137" in text:
        return "out_of_memory"
    if "Job timeout" in text:
        return "timed_out"
    if "scheduling" in text.lower():
        return "not_scheduled"
    return "other"


def _state(job: HubJob) -> JobState:
    stage: Literal["waiting", "running", "ended"] = _STAGES.get(job.stage, "ended")
    return JobState(
        job_id=job.id,
        stage=stage,
        end_class=end_class(job.stage, job.message) if stage == "ended" else None,
        labels=dict(job.labels),
        created_at=job.created_at,
        started_at=job.started_at,
        ended_at=job.finished_at,
    )


def job_command(code_id: str, job_file: str) -> list[str]:
    """The command of a job (spec D20): one text for `sh -c`. It copies the code archive from the mount, compares
    its SHA-256 with the code id, installs the pinned `uv` by its hash and the locked packages without the
    project, and starts the worker behind the mask. Each value in the text is checked first."""
    if not SHA256_HEX.fullmatch(code_id):
        raise ValueError(f"the code id {code_id!r} is not 64 hex digits")
    found = _JOB_FILE.fullmatch(job_file)
    if found is None:
        raise ValueError(f"the job file {job_file!r} is not a plain path below in/")
    skipped = " ".join(f"--no-install-package {name}" for name in NOT_INSTALLED)
    install = "-q --disable-pip-version-check --root-user-action=ignore --only-binary :all: --require-hashes"
    worker = f"python -m lakehouse.mask -- python -m lakehouse.delegate.worker --in /in --out /out {found.group(1)}"
    lines = (
        "set -eu",
        "W=/tmp/work",
        f"PYTHON={_PYTHON}",
        'mkdir -p "$W/release" "$W/tmp"',
        "export TMPDIR=$W/tmp PYTHONUNBUFFERED=1",
        f'cp /{code_path(code_id)} "$W/code.tar"',
        f"printf '%s  %s\\n' {code_id} \"$W/code.tar\" | sha256sum -c -",
        'tar -xf "$W/code.tar" -C "$W/release"',
        f"printf '%s\\n' '{UV_REQUIREMENT}' > \"$W/uv-requirement.txt\"",
        f'"$PYTHON" -m pip install {install} -r "$W/uv-requirement.txt"',
        "export UV_CACHE_DIR=$W/uv-cache UV_PROJECT_ENVIRONMENT=$W/venv UV_PYTHON_DOWNLOADS=never",
        'cd "$W/release"',
        f'uv sync --frozen --no-dev --no-build --no-install-project --python "$PYTHON" {skipped}',
        # A unit has a process of its own, so the bytecode is made once here. A file that cannot compile is no fault.
        '"$W/venv/bin/python" -m compileall -q -j 4 "$W/venv/lib" "$W/release/src" > /dev/null 2>&1 || true',
        "export PYTHONPATH=$W/release/src",
        f"exec $W/venv/bin/{worker}",
    )
    return ["sh", "-c", "\n".join(lines)]


class HfExecutor:
    """The executor port on HF Jobs (spec D11, D14), with the launch token."""

    def __init__(
        self,
        config: DelegateHfConfig,
        token: str,
        *,
        api: HubClient | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._namespace, self._bucket = _names(config)
        self._api = api if api is not None else HubClient(token)
        self._sleep = sleep

    def launch(self, request: JobRequest) -> str:
        """Start the job of a request, and give its id. The job has one attempt, the two mounts of the staging
        bucket, and no secret.

        A launch call with no clear answer can have started its job. So each call has a name that no other call
        has, and before the launch is sent again the executor looks for a job with that name and takes it. A call
        that fails with a fault of the code can have started its job too: the client reads the answer after the Hub
        made the job. The executor looks for that job, and with no job it raises the fault.

        After such a call a job can exist that nobody knows. So each later failure of this launch says `no answer`,
        also a clear refusal of the look or of a further call: a rate limit would say that no job was made."""
        name = f"lakehouse-{uuid.uuid4().hex}"
        labels = dict(request.labels)
        command = job_command(request.code_id, request.job_file)
        volumes = [
            Volume(type="bucket", source=self._bucket, mount_path="/in", read_only=True, path="in"),
            Volume(type="bucket", source=self._bucket, mount_path="/out", read_only=False, path="out"),
        ]

        def send() -> str:
            return self._api.run_job(
                image=IMAGE,
                command=command,
                flavor=request.flavor,
                timeout=request.timeout_seconds,
                scheduling_timeout=request.scheduling_timeout_seconds,
                attempts=1,
                name=name,
                labels=labels,
                volumes=volumes,
                namespace=self._namespace,
            )

        def look() -> HubJob | None:
            found = self._api.list_jobs(namespace=self._namespace, labels={**labels, "name": name})
            return next((job for job in found if job.labels.get("name") == name), None)

        can_exist = False  # a call before this one had no clear answer
        for pause in (*_PAUSES, _PAUSES[-1]):  # the last pause is before the last look
            fault: Exception | None = None
            try:
                return _once("launch", send)
            except _Unclear:
                pass
            except PortUnavailable as refusal:
                if can_exist:
                    raise PortUnavailable(NO_ANSWER, "launch") from refusal
                raise  # a clear refusal of the first call: the Hub made no job
            except Exception as exc:  # noqa: BLE001 - the call can have started its job: the look is first, then the raise
                fault = exc
                _log.warning("a launch call failed with a fault of the code", extra={"error": type(exc).__name__})
            can_exist = True
            self._sleep(pause)
            try:
                job = _ask("launch", look, self._sleep)
            except PortUnavailable as exc:
                raise PortUnavailable(NO_ANSWER, "launch") from exc
            if job is not None:
                if fault is not None:
                    _log.warning("the Hub made the job of the launch call that failed", extra={"job": job.id})
                return job.id
            if fault is not None:
                raise fault
        raise PortUnavailable(NO_ANSWER, "launch")

    def state(self, job_id: str) -> JobState | None:
        """The state of a job, or None when the Hub does not know the job."""
        try:
            job = _ask(
                "state",
                lambda: self._api.inspect_job(job_id=job_id, namespace=self._namespace),
                self._sleep,
                own=_GONE,
            )
        except _Refused:
            return None
        return _state(job)

    def cancel(self, job_id: str) -> None:
        """Cancel a job. A job that has ended, or that the Hub does not know, is no error."""
        try:
            _ask(
                "cancel",
                lambda: self._api.cancel_job(job_id=job_id, namespace=self._namespace),
                self._sleep,
                own=_CANCEL_REFUSALS,
            )
        except _Refused as refused:
            if refused.status in _GONE:
                return
            state = self.state(job_id)
            if state is not None and state.stage != "ended":
                _log.warning("the Hub refused the cancel of a job that has not ended", extra={"job": job_id})
                raise PortUnavailable(NO_ANSWER, "cancel") from refused

    def active(self) -> Sequence[JobState]:
        """Each job of the namespace that waits or runs: of this program and of every other (spec D14)."""
        jobs = _ask("active", lambda: self._api.list_jobs(namespace=self._namespace, status=[*_STAGES]), self._sleep)
        return [state for state in map(_state, jobs) if state.stage != "ended"]

    def storage_used_bytes(self) -> int:
        """The storage that the namespace uses (spec D14): the size of each bucket, and the used storage of each
        private dataset and model. An entry with no size, or with no `private` field, ends the count: a count that
        reads it as zero can let a full account take an upload."""
        phase = "storage"
        total = 0
        for bucket in _ask(phase, lambda: self._api.list_buckets(self._namespace), self._sleep):
            total += _known(bucket.size, bucket.id, phase)
        kinds: tuple[RepoKind, ...] = ("dataset", "model")
        for kind in kinds:
            for repo in _ask(phase, lambda kind=kind: self._api.list_repos(kind, self._namespace), self._sleep):
                if _known(repo.private, repo.id, phase):
                    used = _ask(phase, lambda kind=kind, repo=repo: self._api.used_storage(kind, repo.id), self._sleep)
                    total += _known(used, repo.id, phase)
        return total


def _known[T](value: T | None, entry: str, phase: str) -> T:
    """The value of an entry of the storage count. A value that the Hub did not give ends the count."""
    if value is None:
        _log.warning("the storage count has an entry with no value", extra={"phase": phase, "entry": entry})
        raise PortUnavailable(NO_ANSWER, phase)
    return value


# --- the staging store ------------------------------------------------------------------------------------------------


class HfStagingStore:
    """The staging store port on the one private bucket of the lake (spec D13), with the staging token."""

    def __init__(
        self,
        config: DelegateHfConfig,
        token: str,
        *,
        api: HubClient | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        _namespace, self._bucket = _names(config)
        self._api = api if api is not None else HubClient(token)
        self._sleep = sleep
        self._kept = False  # this store wrote `out/.keep`

    def private(self) -> bool:
        """Whether the bucket is private. Each call reads the bucket, and only the answer True is private."""
        try:
            info = _ask("private", lambda: self._api.bucket_info(self._bucket), self._sleep, own=_GONE)
        except _Refused as refused:
            raise PortUnavailable(TOKEN, "private") from refused  # the token does not see the bucket
        return info.private is True

    def put(self, path: str, data: bytes) -> None:
        """Write one object."""
        self.put_all([(path, data)])

    def put_all(self, files: Sequence[tuple[str, bytes]]) -> None:
        """Write the objects in one batch. The first upload of a store also writes the empty object `out/.keep`: the
        folder `out/` then has an object before the first job mounts it."""
        if not files:
            return
        add = [(data, path) for path, data in files]
        if not self._kept:
            add.append((b"", _KEEP))
        _ask("put", lambda: self._api.batch_bucket_files(self._bucket, add=add), self._sleep, pauses=())
        self._kept = True

    def list(self, prefix: str) -> Sequence[StoredObject]:
        """Each object whose path starts with the prefix, sorted by its path."""
        folder = prefix.rpartition("/")[0] or None
        try:
            files = _ask("list", lambda: self._api.list_bucket_tree(self._bucket, folder), self._sleep, own=_GONE)
        except _Refused as refused:
            if folder is None:
                raise PortUnavailable(TOKEN, "list") from refused  # the token does not see the bucket
            return []  # a folder with no object is no folder of a bucket
        found = (StoredObject(file.path, file.size) for file in files if file.path.startswith(prefix))
        return sorted(found, key=lambda stored: stored.path)

    def read(self, path: str) -> bytes:
        """The bytes of an object, into memory. A path that the bucket does not hold raises `FileNotFoundError`."""
        try:
            return _ask("read", lambda: self._api.read_bucket_file(self._bucket, path), self._sleep, own=_GONE)
        except _Refused as refused:
            raise FileNotFoundError(path) from refused

    def delete(self, paths: Sequence[str]) -> None:
        """Delete objects in one batch. A path that the bucket does not hold is no error."""
        if not paths:
            return

        def remove() -> Sequence[str]:
            try:
                self._api.batch_bucket_files(self._bucket, delete=[*paths])
            except BucketBatchError as exc:
                return [failure["path"] for failure in exc.failures]
            return ()

        failed = _ask("delete", remove, self._sleep, pauses=())
        # It is not known whether the Hub lists a delete of a missing path as a failure, so the store looks.
        still = [path for path in failed if any(stored.path == path for stored in self.list(path))]
        if still:
            _log.warning("the Hub did not delete objects of the staging bucket", extra={"objects": len(still)})
            raise PortUnavailable(NO_ANSWER, "delete")


def missing_token_names(env: Mapping[str, str]) -> tuple[str, ...]:
    """The names of the tokens of the delegation that `env` gives no value for, the launch token first. `open_ports`
    needs both."""
    return tuple(name for name in (JOBS_TOKEN_ENV, STAGING_TOKEN_ENV) if not env.get(name))


def same_token_values(env: Mapping[str, str]) -> bool:
    """Whether the two tokens of `env` have one value (spec D12, the interim: one classic token under both names).
    This module is the one reader of the two tokens, so the comparison is made here. It gives no value."""
    launch, staging = env.get(JOBS_TOKEN_ENV), env.get(STAGING_TOKEN_ENV)
    if not launch or not staging:
        return False
    return hmac.compare_digest(launch.encode("utf-8"), staging.encode("utf-8"))


def open_ports(config: DelegateHfConfig, env: Mapping[str, str]) -> tuple[Executor, StagingStore]:
    """The two HF ports, each with its own token of the environment (spec D12). A token name with no value raises
    `PortUnavailable("token", "open")`: the delegation has no fallback to another token."""
    launch_token = env.get(JOBS_TOKEN_ENV)
    staging_token = env.get(STAGING_TOKEN_ENV)
    if not launch_token or not staging_token:
        raise PortUnavailable(TOKEN, "open")
    return HfExecutor(config, launch_token), HfStagingStore(config, staging_token)
