"""The HF code deploy (local-install spec §12.5, owner decision O1; plan Task 13).

The breaks these catch: a deploy to a Space that the operator did not name twice; a stage that drops the README (HF
then reports CONFIG_ERROR) or carries files that deploy.md leaves out; a Space call that falls back to the
environment's `HF_TOKEN` or the cached login; a job-image upload while a job runs, or before the lake's restore point
is recorded; a poll that starts before the upload ended, and so reads a part-tree image; an image that a traceback
stopped, taken for a built one; a job left suspended without saying so; and a rollback with nothing to go back to.
"""

from __future__ import annotations

import dataclasses
import io
import re
import sys
import tarfile
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pytest
from gitkit import VERSION, commit_v2, git, make_space_repo
from huggingface_hub.errors import LocalEntryNotFoundError
from pydantic import SecretStr
from spacekit import FakeJobs, FakeSpaceApi

import lakehouse.deploy.hf as hf
from lakehouse.deploy.archive import ArchivedTree, archive_v2
from lakehouse.deploy.hf import JOB_IMAGE_READY, HfDeployResult, deploy_space
from lakehouse.deploy.hosts import HfTarget
from lakehouse.errors import DeployError
from lakehouse.install.stamp import BuildStamp

TARGET = HfTarget(
    ops_space="owner/lakehouse-ops",
    job_space="owner/lakehouse-job",
    lake_bucket="owner/lakehouse-lake",
    restricted_bucket="owner/lakehouse-restricted",
    scheduled_job_id="0123456789abcdef01234567",
)
TOKEN = "fake-deploy-token-0123456789"  # noqa: S105 - a test value, not a secret
NOW = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
_BUILT = [("BUILDING", None), ("RUNTIME_ERROR", f"Error: {JOB_IMAGE_READY}: set LAKEHOUSE_LAKE_ROOT")]


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return make_space_repo(tmp_path / "repo")


def _deploy(
    repo: Path,
    kind: str,
    api: FakeSpaceApi,
    *,
    jobs: FakeJobs | None = None,
    confirm: str | None = None,
    rollback: bool = False,
    events: list[str] | None = None,
) -> HfDeployResult:
    space = TARGET.ops_space if kind == "ops" else TARGET.job_space

    def restore_point() -> int:
        if events is not None:
            events.append("restore point")
        return 42

    return deploy_space(
        TARGET,
        kind,  # type: ignore[arg-type]
        rev="HEAD",
        confirm=space if confirm is None else confirm,
        token=SecretStr(TOKEN),
        rollback=rollback,
        api=api,
        repo=repo,
        jobs=jobs,
        restore_point=restore_point,
        sleep=lambda seconds: None,
        now=lambda: NOW,
    )


def test_a_wrong_or_missing_confirm_is_refused(repo: Path) -> None:
    api = FakeSpaceApi()
    for confirm in ("", "owner/another-space", TARGET.job_space):
        with pytest.raises(DeployError, match="--confirm"):
            _deploy(repo, "ops", api, confirm=confirm)
    assert api.tokens == []  # nothing reached the Hub


def test_the_ops_stage_and_the_job_stage_hold_the_files_of_deploy_md(repo: Path) -> None:
    api = FakeSpaceApi(runtimes={TARGET.ops_space: [("BUILDING", None), ("RUNNING", None)], TARGET.job_space: _BUILT})
    assert _deploy(repo, "ops", api).ok
    assert _deploy(repo, "job", api, jobs=FakeJobs()).ok
    common = ["BUILD.json", "Dockerfile", "README.md", "dbt/dbt_project.yml", "pyproject.toml"]
    code = ["src/lakehouse_stub.py", "uv.lock"]
    assert api.uploads[TARGET.ops_space] == sorted([*common, *code])
    assert api.uploads[TARGET.job_space] == sorted([*common, *code, "scripts/check.py", "tests/test_x.py"])
    stamp = api.uploaded[TARGET.job_space]
    assert (stamp.tree, stamp.commit, stamp.version) == (
        git(repo, "rev-parse", "HEAD:v2"),
        git(repo, "rev-parse", "HEAD"),
        VERSION,
    )


def _deploy_with_a_member(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str, api: FakeSpaceApi
) -> None:
    """Deploy the ops Space from the repo's real archive plus one crafted member `name` (git refuses such names by
    default, but a crafted tree object can carry one). The stage's parent is in tmp_path, so an escape stays there."""
    real = archive_v2("HEAD", repo=repo)
    buffer = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(real.data)) as source, tarfile.open(fileobj=buffer, mode="w") as crafted:
        for member in source.getmembers():
            crafted.addfile(member, source.extractfile(member) if member.isfile() else None)
        payload = b"print('escaped')\n"
        info = tarfile.TarInfo(f"v2/{name}")
        info.size = len(payload)
        crafted.addfile(info, io.BytesIO(payload))
    archived = dataclasses.replace(real, data=buffer.getvalue())

    def crafted_archive(rev: str, *, repo: Path) -> ArchivedTree:
        return archived

    (tmp_path / "a" / "b").mkdir(parents=True)
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path / "a" / "b"))  # an escape from the stage lands in tmp_path/a
    deploy_space(
        TARGET,
        "ops",
        rev="HEAD",
        confirm=TARGET.ops_space,
        token=SecretStr(TOKEN),
        rollback=False,
        api=api,
        repo=repo,
        sleep=lambda seconds: None,
        now=lambda: NOW,
        archive=crafted_archive,
    )


@pytest.mark.parametrize(
    "name",
    [
        "src/..\\..\\..\\escape.py",
        "src/escape:stream.py",
        "src/.. /.. /escape.py",
        "src/escape./x.py",
        "src/NUL",  # a Windows device: the write reaches it, not a file (review R19-C01)
        "src/nul.py",  # the name before the first dot is the device on older Windows
    ],
)
def test_a_member_that_windows_reads_as_another_path_is_refused_before_any_write(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    """Owner decision O14 (the security review of PR #676): the stage checked a member's name as a POSIX path and
    wrote it as a path of this OS. On Windows `src/..\\..\\..\\escape.py` is one POSIX part but three `..` parts, so a
    deploy wrote outside the stage; a colon names a drive or a file stream there, and Windows drops a trailing space
    or dot, so `.. ` is `..`."""
    api = FakeSpaceApi(runtimes={TARGET.ops_space: [("BUILDING", None), ("RUNNING", None)]})
    with pytest.raises(DeployError, match="unsafe path"):
        _deploy_with_a_member(repo, tmp_path, monkeypatch, name, api)
    assert not list(tmp_path.rglob("*escape*"))  # the stage folder is gone, so any such file escaped it
    assert "upload" not in [call for call, _ in api.tokens]


@pytest.mark.skipif(sys.platform != "win32", reason="a backslash is a path separator only on Windows")
def test_the_write_check_stops_an_escape_that_the_name_check_lets_through(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Defense in depth (owner decision O14; reviewer A, round 19: no test reached it): with the name check off, the
    check of each write, which reads the path as this OS does, still stops a name that leaves the stage."""
    monkeypatch.setattr(hf, "_SAFE_NAME", re.compile(r".+"))
    api = FakeSpaceApi(runtimes={TARGET.ops_space: [("BUILDING", None), ("RUNNING", None)]})
    with pytest.raises(DeployError, match="leaves the stage"):
        _deploy_with_a_member(repo, tmp_path, monkeypatch, "src/..\\..\\..\\escape.py", api)
    assert not list(tmp_path.rglob("*escape*"))
    assert "upload" not in [call for call, _ in api.tokens]


def test_every_space_call_passes_the_deploy_token(repo: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HF_TOKEN", "an-other-token-from-the-environment")
    api = FakeSpaceApi(runtimes={TARGET.job_space: _BUILT})
    _deploy(repo, "job", api, jobs=FakeJobs())
    assert api.tokens and {token for _, token in api.tokens} == {TOKEN}


def test_hf_job_refuses_while_a_job_runs(repo: Path) -> None:
    api, jobs = FakeSpaceApi(), FakeJobs(last_result="RUNNING")
    with pytest.raises(DeployError, match="a job runs"):
        _deploy(repo, "job", api, jobs=jobs)
    assert "upload" not in [call for call, _ in api.tokens] and "job suspend" not in jobs.events


def test_hf_job_suspends_uploads_polls_after_the_upload_and_resumes(repo: Path) -> None:
    events: list[str] = []
    api = FakeSpaceApi(runtimes={TARGET.job_space: _BUILT}, events=events)
    result = _deploy(repo, "job", api, jobs=FakeJobs(events=events), events=events)
    assert result.ok and result.stage == "RUNTIME_ERROR"
    order = [event for event in events if not event.startswith("download")]
    assert order == [
        "restore point",
        "job status",
        "job suspend",
        f"upload {TARGET.job_space}",
        f"runtime {TARGET.job_space}",
        f"runtime {TARGET.job_space}",
        "job resume",
    ]


def test_a_job_that_was_suspended_before_stays_suspended(repo: Path) -> None:
    jobs = FakeJobs(enabled=False)
    assert _deploy(repo, "job", FakeSpaceApi(runtimes={TARGET.job_space: _BUILT}), jobs=jobs).ok
    assert "job suspend" not in jobs.events and "job resume" not in jobs.events and not jobs.enabled


@pytest.mark.parametrize(
    "stages",
    [
        [("BUILDING", None), ("BUILD_ERROR", "pip failed")],
        [("CONFIG_ERROR", "no front matter")],
        [("BUILDING", None), ("RUNTIME_ERROR", "Traceback (most recent call last): ImportError: cli")],
    ],
    ids=["build_error", "config_error", "traceback"],
)
def test_hf_job_accepts_only_the_runtime_error_of_a_built_image(
    repo: Path, stages: list[tuple[str, str | None]]
) -> None:
    jobs = FakeJobs()
    result = _deploy(repo, "job", FakeSpaceApi(runtimes={TARGET.job_space: stages}), jobs=jobs)
    assert not result.ok and "job resume" not in jobs.events and not jobs.enabled
    assert "suspended" in result.message


def test_a_stale_traceback_before_the_new_build_is_not_the_answer(repo: Path) -> None:
    """Until the new build starts, the Space may still show the part-tree image's error (deploy.md)."""
    stages = [("RUNTIME_ERROR", "Traceback: ImportError (the part-tree image)"), *_BUILT]
    assert _deploy(repo, "job", FakeSpaceApi(runtimes={TARGET.job_space: stages}), jobs=FakeJobs()).ok


def test_the_ops_space_is_deployed_when_it_runs_its_new_build(repo: Path) -> None:
    stages = [("RUNNING", None), ("BUILDING", None), ("RUNNING", None)]  # the old build runs until the new one starts
    api = FakeSpaceApi(runtimes={TARGET.ops_space: stages})
    result = _deploy(repo, "ops", api)
    assert result.ok and [call for call, _ in api.tokens].count("runtime") == 3


def test_the_restore_point_is_recorded_before_the_job_upload(repo: Path) -> None:
    events: list[str] = []
    result = _deploy(
        repo, "job", FakeSpaceApi(runtimes={TARGET.job_space: _BUILT}, events=events), jobs=FakeJobs(), events=events
    )
    assert result.restore_point == 42
    assert events.index("restore point") < events.index(f"upload {TARGET.job_space}")


def test_rollback_deploys_previous_and_stops_when_previous_is_empty(repo: Path) -> None:
    first = git(repo, "rev-parse", "HEAD")
    api = FakeSpaceApi(runtimes={TARGET.ops_space: [("BUILDING", None), ("RUNNING", None)]})
    assert _deploy(repo, "ops", api).ok  # the first deploy: no earlier BUILD.json, so its previous is empty
    with pytest.raises(DeployError, match="floor"):
        _deploy(repo, "ops", api, rollback=True)
    commit_v2(repo, {"src/lakehouse_stub.py": b"print('second')\n"}, "second")
    api.runtimes[TARGET.ops_space] = [("BUILDING", None), ("RUNNING", None)]
    assert _deploy(repo, "ops", api).ok
    second: BuildStamp = api.uploaded[TARGET.ops_space]
    assert second.previous is not None and second.previous.commit == first
    api.runtimes[TARGET.ops_space] = [("BUILDING", None), ("RUNNING", None)]
    result = _deploy(repo, "ops", api, rollback=True)
    back = api.uploaded[TARGET.ops_space]
    assert result.ok and back.commit == first and back.previous == second.build_ref()


def test_a_network_failure_of_the_stamp_is_not_a_first_deploy(repo: Path) -> None:
    """`hf_hub_download` raises `LocalEntryNotFoundError` when the Hub does not answer. A deploy must not take that
    for a Space with no stamp: it would record no earlier build, and the rollback floor would be wrong."""
    planted = "planted: the Hub did not answer"
    api = FakeSpaceApi(download_error=LocalEntryNotFoundError(planted))
    with pytest.raises(LocalEntryNotFoundError, match=planted):
        hf.space_stamp(api, TARGET.ops_space, TOKEN)
    with pytest.raises(LocalEntryNotFoundError, match=planted):
        _deploy(repo, "ops", api)
    assert api.uploads == {}


def test_a_space_without_a_stamp_has_none() -> None:
    """The Hub answered, and the Space's repo has no `BUILD.json`: the first deploy with this command."""
    assert hf.space_stamp(FakeSpaceApi(), TARGET.ops_space, TOKEN) is None
