"""The HF code deploy: `lakehouse deploy hf-space|hf-job` (local-install spec §12.5; owner decision O1).

Each use is an outward action that needs the owner's yes at that time, and `--confirm` must repeat the Space id of the
hosts file. The credential is `LAKEHOUSE_HF_DEPLOY_TOKEN` from the workstation's credentials file, with Write on the two
Space repos. This module is the only reader of it, and it passes it as `token=` to every Space call, so neither an
`HF_TOKEN` in the environment nor the cached login is used (`test_deploy_token_confinement.py`). It never sets or
reads a Space variable or secret value.

The stage comes from `git archive <rev> -- v2` in the Space layouts of `deploy.md`, plus `BUILD.json`, whose
`previous` names the build that it replaced (the Space's current `BUILD.json`); `--rollback` deploys that commit, and a
Space with no earlier build is the HF rollback floor. The upload mirrors the stage (`delete_patterns=["**"]`). The job
image keeps the part-tree window of `deploy.md` closed: it records the lake's restore point, refuses while a job runs,
suspends the scheduled job, uploads, polls only after the upload returned, accepts only the runtime error of a built
image, and resumes the job when it was enabled before. A deploy that stops or a build that fails can leave the job
suspended, and the message says so, with the steps that are done and the next command (ADR-024).
"""

from __future__ import annotations

import io
import math
import re
import tarfile
import tempfile
import time
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
from typing import Any, Final, Literal, Protocol, cast

import httpx2
from huggingface_hub.errors import RemoteEntryNotFoundError
from pydantic import SecretStr, ValidationError

from lakehouse.clock import utc_now
from lakehouse.deploy.archive import ArchivedTree, archive_v2, resolve_build_rev
from lakehouse.deploy.build import ROLLBACK_NOTE_FILE, release_version
from lakehouse.deploy.hosts import HfTarget
from lakehouse.errors import ConfigError, DeployError
from lakehouse.install.manifest import BuildRef
from lakehouse.install.stamp import BUILD_FILE, BuildStamp, release_digest, write_stamp
from lakehouse.schedule.base import ScheduleStatus
from lakehouse.storage.hub import error_text, hub_api, no_clear_answer

__all__ = [
    "DEPLOY_TOKEN_ENV",
    "HF_HOSTS",
    "JOB_HELD",
    "JOB_IMAGE_READY",
    "JOB_RESUME",
    "HfDeployResult",
    "JobsControl",
    "SpaceApi",
    "SpaceKind",
    "deploy_space",
    "deploy_token",
    "deploy_token_set",
    "space_api",
    "space_stamp",
]

DEPLOY_TOKEN_ENV: Final = "LAKEHOUSE_HF_DEPLOY_TOKEN"  # noqa: S105 - an environment variable name, not a secret
#: The runtime error of a built job image: its command is the scheduled run, which stops without the job's variables.
JOB_IMAGE_READY: Final = "no lake root configured"
#: What a deploy of the job image that did not end well says of the scheduled job (ADR-024).
JOB_HELD: Final = "the scheduled job can be suspended: do not resume it before a deploy ends well"
#: How to resume it.
JOB_RESUME: Final = (
    "resume it after a deploy of the job image that ended well: HfApi().resume_scheduled_job (deploy.md: Job image "
    "and scheduled job)"
)
SpaceKind = Literal["ops", "job"]
#: The host name of each Space in `lakehouse deploy <host>`.
HF_HOSTS: Final[Mapping[str, SpaceKind]] = {"hf-space": "ops", "hf-job": "job"}
POLL_S: Final = 20.0
POLL_LIMIT_S: Final = 3600.0
_POLL_MISSES: Final = 3  # missing answers in a row that the poll takes as "no answer yet"
# The `v2` paths of each stage (deploy.md "Hugging Face Space", "Job image and scheduled job"), and the folder whose
# README.md and Dockerfile go to the stage's top.
_STAGE_PATHS: Final[Mapping[str, frozenset[str]]] = {
    "ops": frozenset({"pyproject.toml", "uv.lock", "src", "dbt"}),
    "job": frozenset({"pyproject.toml", "uv.lock", "src", "dbt", "tests", "scripts"}),
}
_FRONT: Final[Mapping[str, str]] = {"ops": "deploy/space", "job": "deploy/job"}
_FRONT_FILES: Final = ("README.md", "Dockerfile")
_NOT_STAGED: Final = ("dbt/target/", "dbt/logs/", "dbt/dbt_packages/")
# The names that a stage file may have, the same on every OS (the v2 tree holds no other): parts of these characters,
# none empty and none ending in a dot. So no name is absolute or holds a `..` part, and none holds a backslash, a
# colon, a space, a control character or a trailing dot, each of which a Windows write reads otherwise than the POSIX
# check (owner decision O14; the security review of PR #676).
_SAFE_PART: Final = r"[A-Za-z0-9._@+=,-]*[A-Za-z0-9_@+=,-]"
_SAFE_NAME: Final = re.compile(rf"{_SAFE_PART}(?:/{_SAFE_PART})*")
# A Windows device name, as a part or as the name before a part's first dot: a write to `src/NUL` reaches the device,
# not a file, and older Windows takes `nul.py` as the device too (review R19-C01). Refused on every OS.
_DEVICE_PART: Final = re.compile(r"(?i)(?:CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9])(?:\..*)?")
_FAILED: Final = frozenset({"BUILD_ERROR", "CONFIG_ERROR", "NO_APP_FILE"})
_BUILDING: Final = frozenset({"BUILDING", "RUNNING_BUILDING", "APP_STARTING", "RUNNING_APP_STARTING"})


class SpaceApi(Protocol):
    """The Hub calls of the Space deploy and of `doctor --hf`; each takes the deploy token."""

    def hf_hub_download(
        self, repo_id: str, filename: str, *, repo_type: str, token: str | None, cache_dir: str
    ) -> str: ...

    def upload_folder(
        self,
        *,
        repo_id: str,
        repo_type: str,
        folder_path: str,
        delete_patterns: list[str],
        commit_message: str,
        token: str | None,
    ) -> object: ...

    def get_space_runtime(self, repo_id: str, *, token: str | None) -> Any: ...

    def get_space_variables(self, repo_id: str, *, token: str | None) -> Mapping[str, Any]: ...


class JobsControl(Protocol):
    """The jobs seam (`schedule.hf_jobs.HfJobsSchedule`, `LAKEHOUSE_HF_JOBS_TOKEN`)."""

    def status(self) -> ScheduleStatus: ...

    def suspend(self) -> None: ...

    def resume(self) -> None: ...


@dataclass(frozen=True)
class HfDeployResult:
    space: str
    kind: SpaceKind
    release: str  # the v2 tree
    commit: str | None
    previous: BuildRef | None  # the build that this deploy replaced
    restore_point: int | None  # the lake's CURRENT seq before a job-image upload (deploy.md "Rollback of this release")
    stage: str | None  # the Space's last runtime stage
    ok: bool
    steps: tuple[str, ...]
    message: str


def deploy_token(env: Mapping[str, str]) -> SecretStr:
    """The deploy token of the workstation's credentials file."""
    value = env.get(DEPLOY_TOKEN_ENV)
    if not value:
        raise ConfigError(
            f"{DEPLOY_TOKEN_ENV} is not set: add it to the workstation's credentials file, with Write on the two "
            "Space repos (deploy.md: HF credentials and token scopes)"
        )
    return SecretStr(value)


def deploy_token_set(env: Mapping[str, str]) -> bool:
    return bool(env.get(DEPLOY_TOKEN_ENV))


def space_api() -> SpaceApi:
    """A Hub client with no token of its own: every call passes the deploy token."""
    client: Any = hub_api(False)
    return client


def space_stamp(api: SpaceApi, space: str, token: str) -> BuildStamp | None:
    """The `BUILD.json` of the Space's repo, or None before the first deploy with this command."""
    with tempfile.TemporaryDirectory(prefix="lakehouse-space-") as folder:
        try:
            path = api.hf_hub_download(space, BUILD_FILE, repo_type="space", token=token, cache_dir=folder)
        except RemoteEntryNotFoundError:
            # The Hub answered, and the file is absent: the Space has no stamp. `LocalEntryNotFoundError` is a
            # network failure (the Hub did not answer and no cache holds the file). It must raise: a stamp that
            # could not be read is never a first deploy.
            return None
        try:
            return BuildStamp.model_validate_json(Path(path).read_text(encoding="utf-8"))
        except ValidationError:  # an unreadable stamp names no build: the deploy treats the Space as unstamped
            return None


def _stage_path(kind: str, path: str) -> str | None:
    """Where a file of the `v2` tree goes in the stage, or None when the stage leaves it out."""
    front = _FRONT[kind]
    pure = PurePosixPath(path)
    if str(pure.parent) == front and pure.name in _FRONT_FILES:
        return pure.name
    if pure.parts[0] not in _STAGE_PATHS[kind] or path.startswith(_NOT_STAGED) or "__pycache__" in pure.parts:
        return None
    return path


def _stage(archived: ArchivedTree, kind: str, folder: Path) -> str | None:
    """Write the stage of `kind` from the archive; the rollback note of the tree, when it has one."""
    note: str | None = None
    with tarfile.open(fileobj=io.BytesIO(archived.data)) as archive:
        for member in archive.getmembers():
            if not member.isfile() or not member.name.startswith("v2/"):
                continue
            path = member.name.removeprefix("v2/")
            if not _SAFE_NAME.fullmatch(path) or any(_DEVICE_PART.fullmatch(part) for part in path.split("/")):
                raise DeployError(f"the archive holds an unsafe path {member.name!r}")
            extracted = archive.extractfile(member)
            if extracted is None:
                continue
            data = extracted.read()
            if path == ROLLBACK_NOTE_FILE:
                note = data.decode("utf-8").strip() or None
            target = _stage_path(kind, path)
            if target is None:
                continue
            destination = (folder / target).resolve()
            if not destination.is_relative_to(folder.resolve()):  # the write is checked as this OS reads the path
                raise DeployError(f"the archive holds an unsafe path {member.name!r}: it leaves the stage")
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(data)
    for name in _FRONT_FILES:
        if not (folder / name).is_file():
            raise DeployError(f"the tree has no {_FRONT[kind]}/{name}: without it HF reports CONFIG_ERROR")
    return note


def _error(runtime: Any) -> str | None:
    raw = getattr(runtime, "raw", None)
    if isinstance(raw, dict):
        message = cast("dict[str, object]", raw).get("errorMessage")
        return None if message is None else str(message)
    return None


def _poll(
    api: SpaceApi, space: str, token: str, kind: str, *, sleep: Callable[[float], None], poll_s: float, limit_s: float
) -> tuple[bool, str, str | None]:
    """Poll the Space after the upload until its new build answers. Until a build starts, the Space can still show the
    old build (RUNNING) or the error of a part-tree image (deploy.md), so neither counts before that; a job image's
    `JOB_IMAGE_READY` error comes from a built image only, so it counts at once. A missing answer says nothing of the
    build, so the poll goes on, unless too many come in a row."""
    seen_build = False
    stage, message = "UNKNOWN", None
    missed = 0
    for _ in range(max(1, math.ceil(limit_s / poll_s))):
        try:
            runtime = api.get_space_runtime(space, token=token)
        except httpx2.HTTPError as exc:
            missed += 1
            if missed > _POLL_MISSES or not no_clear_answer(exc):
                raise
            sleep(poll_s)
            continue
        missed = 0
        raw_stage = getattr(runtime, "stage", None)
        stage = str(getattr(raw_stage, "value", raw_stage))
        message = _error(runtime)
        if stage in _BUILDING:
            seen_build = True
        elif stage in _FAILED:
            return False, stage, message
        elif stage == "RUNTIME_ERROR":
            if kind == "job" and message is not None and JOB_IMAGE_READY in message:
                return True, stage, message
            if seen_build:
                return False, stage, message
        elif stage == "RUNNING" and kind == "ops" and seen_build:
            return True, stage, message
        sleep(poll_s)
    return False, stage, f"no answer within {limit_s:g} s (the last stage {stage})"


def _stamp(
    folder: Path, archived: ArchivedTree, current: BuildStamp | None, note: str | None, at: datetime
) -> BuildStamp:
    if current is None:
        previous = None
    elif current.tree == archived.tree:  # a second deploy of this tree, for example after one that stopped
        previous = current.previous
    else:
        previous = current.build_ref()
    return BuildStamp(
        stamp_version=1,
        commit=archived.commit,
        tree=archived.tree,
        root_tree=archived.root_tree,
        version=release_version(folder),
        deployed_at=at,
        files_digest=release_digest(folder),
        previous=previous,
        floor=previous is None,
        rollback_note=note,
    )


@contextmanager
def _stopped(space: str, kind: SpaceKind, archived: ArchivedTree, steps: Sequence[str]) -> Generator[None]:
    """From the first change on HF: a failure becomes a `DeployError` with its cause, the steps that are done and the
    next step (ADR-024). The command names the build and never `--rollback`: the stamp of a rollback that stopped can
    be on the Space, and its `previous` is then the build that the operator wanted to leave."""
    try:
        yield
    except Exception as exc:
        host = next(name for name, of in HF_HOSTS.items() if of == kind)
        text = (
            f"the deploy to {space} stopped: {error_text(exc)}. Done: {'; '.join(steps) or 'nothing'}. The Space can "
            f"hold a part of this tree. Deploy this tree again: lakehouse deploy {host} --confirm {space} "
            f"--commit {archived.commit or archived.root_tree}"
        )
        raise DeployError(f"{text}; {JOB_HELD}" if kind == "job" else text) from exc


def deploy_space(
    target: HfTarget,
    kind: SpaceKind,
    *,
    rev: str,
    confirm: str,
    token: SecretStr,
    rollback: bool,
    api: SpaceApi,
    repo: Path,
    jobs: JobsControl | None = None,
    restore_point: Callable[[], int] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], datetime] = utc_now,
    archive: Callable[..., ArchivedTree] = archive_v2,
    resolve: Callable[..., str] = resolve_build_rev,
    poll_s: float = POLL_S,
    limit_s: float = POLL_LIMIT_S,
) -> HfDeployResult:
    """Deploy `rev` (or, with `rollback`, the build that the Space's current one replaced) to the ops Space or the job
    image (spec §12.5)."""
    space = target.ops_space if kind == "ops" else target.job_space
    if confirm != space:
        raise DeployError(f"--confirm must repeat the Space id {space} of the hosts file: a deploy to HF is outward")
    if kind == "job" and (jobs is None or restore_point is None):
        raise ValueError("the job image deploy needs the jobs seam and the lake's restore point")
    secret = token.get_secret_value()
    steps: list[str] = []
    current = space_stamp(api, space, secret)
    if rollback:
        previous = None if current is None else current.previous
        if previous is None:
            raise DeployError(f"{space} records no earlier build: this is the HF rollback floor, so --rollback stops")
        if current is not None and current.rollback_note is not None:
            raise DeployError(f"a rollback across the build of {space} is not safe: {current.rollback_note}")
        rev = resolve(previous, repo=repo)
        steps.append(f"rollback: to {previous.commit or previous.tree}")
    archived = archive(rev, repo=repo)
    restore: int | None = None
    was_enabled = False
    with tempfile.TemporaryDirectory(prefix="lakehouse-stage-") as folder:
        stage = Path(folder)
        note = _stage(archived, kind, stage)
        stamp = _stamp(stage, archived, current, note, now())
        write_stamp(stage, stamp)
        if jobs is not None and restore_point is not None and kind == "job":
            restore = restore_point()
            steps.append(f"restore point: the lake's catalog version {restore}")
            status = jobs.status()
            if status.last_result == "RUNNING":
                raise DeployError("a job runs: deploy the job image when no job runs and none is due soon (deploy.md)")
            was_enabled = status.enabled
        with _stopped(space, kind, archived, steps):
            if jobs is not None and was_enabled:
                jobs.suspend()
                steps.append("suspend: the scheduled job")
            api.upload_folder(
                repo_id=space,
                repo_type="space",
                folder_path=str(stage),
                delete_patterns=["**"],
                commit_message=f"deploy the v2 tree {archived.tree[:12]}",
                token=secret,
            )
            steps.append(f"upload: the {kind} stage of tree {archived.tree[:12]}")
            ok, last, error = _poll(api, space, secret, kind, sleep=sleep, poll_s=poll_s, limit_s=limit_s)
            steps.append(f"poll: {last}")
            if jobs is not None and was_enabled and ok:
                jobs.resume()
                steps.append("resume: the scheduled job")
    message = (
        f"{space} runs the tree {archived.tree[:12]}" if ok else f"{space} did not build: {last} {error or ''}".strip()
    )
    if kind == "job" and not ok:
        message += f"; {JOB_HELD}"
    elif kind == "job" and not was_enabled:
        message += f"; the scheduled job was suspended before and stays suspended: {JOB_RESUME}"
    return HfDeployResult(
        space, kind, archived.tree, archived.commit, stamp.previous, restore, last, ok, tuple(steps), message
    )
