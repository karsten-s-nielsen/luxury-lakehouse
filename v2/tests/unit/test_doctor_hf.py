"""`lakehouse doctor --hf`, read-only from a workstation (local-install spec §10.3; plan Task 13).

The breaks these catch: an HF check that hides a Space that does not run, a job that the Space does not name, a failed
last job, a missing Space variable or a lake that does not answer; a check that runs without its token instead of
saying which token is missing; and a contract list in code that drifts from the Space README.
"""

from __future__ import annotations

import json
import shlex
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from clikit import Cli, refused_commands
from huggingface_hub.errors import LocalEntryNotFoundError
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_settings
from spacekit import FakeJobs, FakeSpaceApi

from lakehouse import cli
from lakehouse.config.store import CONFIG_KEY
from lakehouse.deploy.hosts import HfTarget
from lakehouse.install.stamp import BuildStamp
from lakehouse.ops.doctor import CheckResult
from lakehouse.ops.doctor_hf import HF_CHECK_IDS, SPACE_SECRETS, SPACE_VARIABLES, HfDoctorContext, run_hf_checks
from lakehouse.runs.run import run_ingestion
from lakehouse.storage.base import Storage

TARGET = HfTarget(
    ops_space="owner/lakehouse-ops",
    job_space="owner/lakehouse-job",
    lake_bucket="owner/lakehouse-lake",
    restricted_bucket="owner/lakehouse-restricted",
    scheduled_job_id="0123456789abcdef01234567",
)
TREE = "7" * 40
_TOKENS = {
    "HF_TOKEN": "fake-lake-token-0123456789",
    "LAKEHOUSE_HF_JOBS_TOKEN": "fake-jobs-token-0123456789",
    "LAKEHOUSE_HF_DEPLOY_TOKEN": "fake-deploy-token-0123456789",
}


def _stamp(tree: str) -> BuildStamp:
    return BuildStamp(
        stamp_version=1,
        commit=None,
        tree=tree,
        root_tree=None,
        version="0.3.0",
        deployed_at=datetime(2026, 12, 1, tzinfo=UTC),
        files_digest="d" * 64,
        previous=None,
        floor=True,
        rollback_note=None,
    )


def _lake(kit: LakeKit) -> Storage:
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public", "idsse", "public", [entry("idsse_public", "J03WPY")], {("J03WPY", "events"): b"a"}
    )
    run_ingestion(
        storage=kit.storage,
        trigger="schedule",
        adapters={adapter.module_id: adapter},  # type: ignore[dict-item]
        parsers={adapter.provider: FakeParser(adapter.provider)},  # type: ignore[dict-item]
        now=lambda: NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    return kit.storage


def _api(*, ops_stage: str = "RUNNING", variables: dict[str, str] | None = None) -> FakeSpaceApi:
    names = {name: "set" for name in SPACE_VARIABLES} | {"LAKEHOUSE_HF_SCHEDULED_JOB_ID": TARGET.scheduled_job_id}
    return FakeSpaceApi(
        stamps={TARGET.ops_space: _stamp(TREE), TARGET.job_space: _stamp(TREE)},
        runtimes={TARGET.ops_space: [(ops_stage, None if ops_stage == "RUNNING" else "pip failed")]},
        variables={TARGET.ops_space: names if variables is None else variables},
    )


def _context(
    storage: Storage, api: FakeSpaceApi, jobs: FakeJobs, *, env: dict[str, str] | None = None
) -> HfDoctorContext:
    def lake() -> Storage:
        return storage

    def jobs_seam() -> FakeJobs:
        return jobs

    main: Callable[[], str | None] = lambda: TREE  # noqa: E731 - the workstation's main:v2 tree
    return HfDoctorContext(
        env=_TOKENS if env is None else env,
        target=TARGET,
        api=api,  # type: ignore[arg-type]
        jobs=jobs_seam,  # type: ignore[arg-type]
        open_lake=lake,
        main_tree=main,
    )


def _results(context: HfDoctorContext) -> dict[str, CheckResult]:
    results = run_hf_checks(context)
    assert [result.id for result in results] == list(HF_CHECK_IDS)
    return {result.id: result for result in results}


def test_doctor_hf_checks_ok_fail_and_skip_with_the_token_name(kit: LakeKit) -> None:
    storage = _lake(kit)
    good = _results(_context(storage, _api(), FakeJobs()))
    assert {check: good[check].result for check in HF_CHECK_IDS} == {
        "hf.space": "ok",
        "hf.schedule": "ok",
        "hf.last_job": "ok",
        "hf.variables": "skip",  # the HF API lists no secret names: the manual step
        "hf.bucket": "ok",
        "hf.retired_keys": "ok",
    }
    assert all(name in good["hf.variables"].detail for name in SPACE_SECRETS)

    raw = json.loads(storage.get("lake", CONFIG_KEY))
    raw["settings"]["compute"]["check_every_frames"] = 500  # where a saved config holds it
    storage.put("lake", CONFIG_KEY, json.dumps(raw).encode("utf-8"))
    missing = {name: "set" for name in SPACE_VARIABLES if name != "OPS_ALLOWED_USERS"}
    missing["LAKEHOUSE_HF_SCHEDULED_JOB_ID"] = "f" * 24  # names another job
    bad = _results(_context(storage, _api(ops_stage="BUILD_ERROR", variables=missing), FakeJobs(last_result="ERROR")))
    assert {check: bad[check].result for check in HF_CHECK_IDS} == {
        "hf.space": "fail",
        "hf.schedule": "fail",
        "hf.last_job": "fail",
        "hf.variables": "fail",
        "hf.bucket": "ok",
        "hf.retired_keys": "warn",
    }
    assert "OPS_ALLOWED_USERS" in bad["hf.variables"].detail and bad["hf.retired_keys"].fix is not None
    assert [command for result in bad.values() for command in refused_commands(result.fix or "")] == []  # review A12

    none = _results(_context(storage, _api(), FakeJobs(), env={}))
    assert {check: none[check].result for check in HF_CHECK_IDS} == dict.fromkeys(HF_CHECK_IDS, "skip")
    assert "LAKEHOUSE_HF_DEPLOY_TOKEN" in none["hf.space"].detail
    assert (
        "LAKEHOUSE_HF_JOBS_TOKEN" in none["hf.schedule"].detail
        and "LAKEHOUSE_HF_JOBS_TOKEN" in none["hf.last_job"].detail
    )
    assert "HF_TOKEN" in none["hf.bucket"].detail and "HF_TOKEN" in none["hf.retired_keys"].detail


def test_the_retired_keys_fix_is_a_command_that_the_cli_accepts(kit: LakeKit) -> None:
    """A printed fix runs as printed. `--lake` and `--restricted` are options of the CLI itself, so they go before the
    command, and an HF lake needs both roots (Task 21: `config prune --lake ...` was refused)."""
    storage = _lake(kit)
    raw = json.loads(storage.get("lake", CONFIG_KEY))
    raw["settings"]["compute"]["check_every_frames"] = 500
    storage.put("lake", CONFIG_KEY, json.dumps(raw).encode("utf-8"))
    fix = _results(_context(storage, _api(), FakeJobs()))["hf.retired_keys"].fix
    assert fix is not None
    argv = shlex.split(fix.split(" (")[0])  # the command, without its note
    assert argv[0] == "lakehouse"
    args = cli.build_parser().parse_args(argv[1:])  # SystemExit when the CLI refuses an argument
    assert (args.command, args.action) == ("config", "prune")
    assert (args.lake, args.restricted) == (
        f"hf://buckets/{TARGET.lake_bucket}",
        f"hf://buckets/{TARGET.restricted_bucket}",
    )


def test_doctor_hf_warns_when_the_spaces_run_different_builds(kit: LakeKit) -> None:
    api = _api()
    api.stamps[TARGET.job_space] = _stamp("8" * 40)
    result = _results(_context(_lake(kit), api, FakeJobs()))["hf.space"]
    assert result.result == "warn" and result.fix is not None and "lakehouse deploy hf-job" in result.fix


def test_doctor_hf_names_a_network_failure_and_no_missing_file(kit: LakeKit) -> None:
    """A stamp read that the Hub did not answer is a failed check. It is not a Space that has no stamp."""
    api = _api()
    api.download_error = LocalEntryNotFoundError("planted: the Hub did not answer")
    result = _results(_context(_lake(kit), api, FakeJobs()))["hf.space"]
    assert result.result == "fail"
    assert "LocalEntryNotFoundError" in result.detail and "planted: the Hub did not answer" in result.detail
    assert "has no BUILD.json" not in result.detail


def test_doctor_hf_warns_on_a_suspended_job(kit: LakeKit) -> None:
    result = _results(_context(_lake(kit), _api(), FakeJobs(enabled=False)))["hf.schedule"]
    assert result.result == "warn" and "suspended" in result.detail


def test_doctor_hf_never_prints_a_token(kit: LakeKit) -> None:
    results = run_hf_checks(_context(_lake(kit), _api(ops_stage="BUILD_ERROR"), FakeJobs(last_result="ERROR")))
    text = json.dumps([result.__dict__ for result in results])
    assert not any(value in text for value in _TOKENS.values())


def test_the_space_contract_names_match_the_space_readme() -> None:
    readme = (Path(__file__).resolve().parents[2] / "deploy" / "space" / "README.md").read_text(encoding="utf-8")
    for name in (*SPACE_VARIABLES, *SPACE_SECRETS):
        assert f"`{name}`" in readme, name


def test_doctor_hf_from_the_cli_gives_one_object_per_check(tmp_path: Path) -> None:
    results = [CheckResult("hf.space", "the ops Space runs", "fail", "BUILD_ERROR", "see the Space log")]

    def checks(env: Any, hosts: Path | None) -> list[CheckResult]:
        return results

    code, lines = Cli({"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "cfg")}, hf_doctor_checks=checks)(
        "doctor", "--hf", "--json"
    )
    assert code == 1 and [line["id"] for line in lines] == ["hf.space"]


@pytest.fixture(autouse=True)
def _no_real_hub(monkeypatch: pytest.MonkeyPatch) -> None:
    """The checks reach the Hub only through the fakes: a real HfApi call here would be a leak of the test."""

    def refuse(*args: object, **kwargs: object) -> None:
        pytest.fail("a real HfApi was built")

    monkeypatch.setattr("huggingface_hub.HfApi.__init__", refuse)


def test_the_jobs_seam_gives_the_scheduled_job_spec() -> None:
    """doctor --hf check 2 reads the cron, flavour, timeout and suspended state through the jobs seam."""
    from types import SimpleNamespace

    from lakehouse.schedule.hf_jobs import HfJobsSchedule, ScheduledJobSpec, jobs_token_set

    job_spec = SimpleNamespace(flavor=SimpleNamespace(value="cpu-basic"), timeout=21600)
    info = SimpleNamespace(schedule="0 3 * * *", suspend=True, job_spec=job_spec)

    def inspect(scheduled_job_id: str) -> SimpleNamespace:
        return info

    api = SimpleNamespace(inspect_scheduled_job=inspect)
    seam = HfJobsSchedule(api, TARGET.scheduled_job_id)  # type: ignore[arg-type]
    assert seam.spec() == ScheduledJobSpec(cron="0 3 * * *", flavor="cpu-basic", timeout=21600, suspended=True)
    assert not jobs_token_set({}) and jobs_token_set(_TOKENS)
