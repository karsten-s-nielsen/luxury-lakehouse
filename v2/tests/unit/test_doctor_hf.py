"""`lakehouse doctor --hf`, read-only from a workstation (local-install spec §10.3; plan Task 13).

The breaks these catch: an HF check that hides a Space that does not run, a job that the Space does not name, a failed
last job, a missing Space variable or a lake that does not answer; a check that runs without its token instead of
saying which token is missing; and a contract list in code that drifts from the Space README.

The check `hf.staging` (delegation spec D19, D12, D13; delegation plan Task 12): a staging bucket that is absent, not
private, of another lake or blocked and still shows as healthy; a probe that writes into such a bucket; a token that
cannot do its work and is not named; equal values of the two tokens that go unsaid; a text that holds a token value;
and a machine with no `[hf]` in its hosts file that cannot check the staging bucket of its own lake.
"""

from __future__ import annotations

import dataclasses
import json
import shlex
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from clikit import Cli, refused_commands
from delegatekit import FolderStore, ScriptedExecutor
from huggingface_hub.errors import HfHubHTTPError, LocalEntryNotFoundError
from lakekit import LakeKit, lake_roots
from ledgerkit import http_error
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_delegate, save_settings
from spacekit import FakeJobs, FakeSpaceApi

from lakehouse import cli
from lakehouse.config.model import DelegateConfig, DelegateHfConfig
from lakehouse.config.store import CONFIG_KEY
from lakehouse.delegate.clean import block
from lakehouse.delegate.identity import check_owner, lake_id, read_lake_id
from lakehouse.delegate.layout import OWNER_MARK
from lakehouse.delegate.ports import NO_ANSWER, TOKEN, Executor, PortUnavailable, StagingStore
from lakehouse.deploy.hosts import HfTarget
from lakehouse.errors import HttpStatusError, NoAnswerError
from lakehouse.install.stamp import BuildStamp
from lakehouse.ops.doctor import CheckResult
from lakehouse.ops.doctor_hf import (
    HF_CHECK_IDS,
    HF_CHECKS,
    SPACE_SECRETS,
    SPACE_VARIABLES,
    HfDoctorContext,
    StagingSubject,
    run_hf_checks,
)
from lakehouse.runs.run import run_ingestion
from lakehouse.storage.base import Storage
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake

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
        "hf.staging": "skip",  # this context names no lake for the check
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
        "hf.staging": "skip",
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


def test_doctor_hf_gives_the_token_advice_for_a_refusal_only(kit: LakeKit) -> None:
    """T13 (Hub client limits spec D7). A missing answer says nothing about the token, so the check does not send the
    operator to change one that works."""

    def result_for(error: Exception) -> CheckResult:
        jobs = FakeJobs()

        def spec() -> SimpleNamespace:
            raise error

        jobs.spec = spec  # type: ignore[method-assign]
        return _results(_context(_lake(kit), _api(), jobs))["hf.schedule"]

    refused = result_for(HttpStatusError(403, "scheduled job s1: spec"))
    assert refused.result == "fail" and "LAKEHOUSE_HF_JOBS_TOKEN" in str(refused.fix)
    missing = result_for(NoAnswerError("scheduled job s1: spec: ReadTimeout"))
    assert missing.result == "fail" and "ReadTimeout" in missing.detail
    assert "TOKEN" not in f"{missing.detail} {missing.fix}"


@pytest.mark.parametrize(("status", "blamed"), [(403, True), (504, False)])
def test_the_lake_check_gives_the_token_advice_for_a_refusal_only(kit: LakeKit, status: int, blamed: bool) -> None:
    """ADR-024, the same rule for the lake bucket. The break: a 504 of the Hub sends the operator to `HF_TOKEN`."""

    def no_read() -> Storage:
        raise http_error(HfHubHTTPError, status)

    context = dataclasses.replace(_context(kit.storage, _api(), FakeJobs()), open_lake=no_read)
    result = _results(context)["hf.bucket"]
    assert result.result == "fail" and f"HTTP {status}" in result.detail
    assert ("HF_TOKEN" in str(result.fix)) is blamed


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
    from lakehouse.schedule.hf_jobs import HfJobsSchedule, ScheduledJobSpec, jobs_token_set

    job_spec = SimpleNamespace(flavor=SimpleNamespace(value="cpu-basic"), timeout=21600)
    info = SimpleNamespace(schedule="0 3 * * *", suspend=True, job_spec=job_spec)

    def inspect(scheduled_job_id: str) -> SimpleNamespace:
        return info

    api = SimpleNamespace(inspect_scheduled_job=inspect)
    seam = HfJobsSchedule(api, TARGET.scheduled_job_id)  # type: ignore[arg-type]
    assert seam.spec() == ScheduledJobSpec(cron="0 3 * * *", flavor="cpu-basic", timeout=21600, suspended=True)
    assert not jobs_token_set({}) and jobs_token_set(_TOKENS)


# --- hf.staging (delegation spec D19, D12, D13; delegation plan Task 12) ----------------------------------------------

CODE_ID = "c" * 64
FRAMES = "pitch_control+shape_graphs"
BUCKET = "owner/lake-staging"
_JOBS_NAME, _STAGING_NAME = "LAKEHOUSE_HF_JOBS_TOKEN", "LAKEHOUSE_HF_STAGING_TOKEN"
_LAUNCH_VALUE, _STAGING_VALUE = "fake-launch-token-0123456789abcdef", "fake-staging-token-0123456789abcdef"
_HF_BLOCK = DelegateHfConfig(namespace="owner", bucket="lake-staging")


def _save_delegate(storage: Storage, mode: str) -> None:
    save_settings(storage, [active("idsse_public")])
    save_delegate(storage, DelegateConfig.model_validate({"mode": mode, "hf": _HF_BLOCK}))


@dataclass
class _Staging:
    """A lake with `delegate.mode: hf`, the folder forms of the two ports of its staging bucket, and the environment
    with its two tokens. `opened` holds each call of the port opener."""

    storage: Storage
    store: FolderStore
    executor: ScriptedExecutor
    env: dict[str, str] = field(default_factory=lambda: {_JOBS_NAME: _LAUNCH_VALUE, _STAGING_NAME: _STAGING_VALUE})
    opened: list[tuple[DelegateHfConfig, Mapping[str, str]]] = field(
        default_factory=list[tuple[DelegateHfConfig, Mapping[str, str]]]
    )
    name: str = "the lake of this install"

    def subject(self) -> StagingSubject:
        return StagingSubject(name=self.name, open_lake=lambda: self.storage, env=self.env)

    def open_ports(self, config: DelegateHfConfig, env: Mapping[str, str]) -> tuple[Executor, StagingStore]:
        self.opened.append((config, env))
        return self.executor, self.store

    def context(self, *others: StagingSubject, target: HfTarget | None = TARGET) -> HfDoctorContext:
        base = _context(self.storage, _api(), FakeJobs())
        return HfDoctorContext(
            env=base.env,
            target=target,
            api=base.api,
            jobs=base.jobs,
            open_lake=base.open_lake,
            main_tree=base.main_tree,
            no_target="" if target is not None else "the hosts file hosts.toml has no [hf]",
            staging=(*others, self.subject()),
            open_ports=self.open_ports,
            code_id=lambda: CODE_ID,
        )

    def check(self, *others: StagingSubject) -> CheckResult:
        return _results(self.context(*others))["hf.staging"]


@pytest.fixture
def staging(kit: LakeKit, tmp_path: Path) -> _Staging:
    _save_delegate(kit.storage, "hf")
    store = FolderStore(tmp_path / "bucket")
    return _Staging(kit.storage, store, ScriptedExecutor(store))


def _failed(result: CheckResult, *words: str) -> None:
    """A failed check whose detail holds each of `words`, with a fix whose commands the CLI accepts as printed."""
    assert result.result == "fail", result
    assert all(word in result.detail for word in words), result
    assert result.fix is not None and refused_commands(result.fix) == [], result


def _no_value(result: CheckResult) -> None:
    text = json.dumps(result.__dict__)
    assert _LAUNCH_VALUE not in text and _STAGING_VALUE not in text, result


def test_doctor_hf_staging(staging: _Staging) -> None:
    """Spec D19, T21: the bucket is private, the staging token writes, lists and deletes a probe object, and the
    launch token reads the job list."""
    result = staging.check()
    assert result.result == "ok", result
    assert BUCKET in result.detail and staging.name in result.detail
    assert staging.opened == [(_HF_BLOCK, staging.env)]
    [probe] = staging.store.puts()
    assert not probe.startswith(("in/", "out/")) and probe != OWNER_MARK  # no place of a fan-out
    folder = probe.rsplit("/", 1)[0] + "/"
    assert [call for call, path in staging.store.calls if path in (probe, folder)] == ["put", "list", "delete", "list"]
    assert staging.store.calls[0] == ("private", "")  # the privacy is read before every other call
    assert staging.store.paths() == []  # the check leaves nothing in the bucket, and it writes no owner mark
    assert ("active", "") in staging.executor.calls
    assert staging.executor.requests == []  # the check starts no job
    assert read_lake_id(staging.storage) is None  # and it gives the lake no id
    _no_value(result)


def test_hf_staging_fails_without_a_bucket(staging: _Staging) -> None:
    staging.store.raises["private"] = PortUnavailable(TOKEN, "private")
    result = staging.check()
    _failed(result, BUCKET, _STAGING_NAME)
    assert staging.store.puts() == [] and staging.executor.calls == []
    _no_value(result)


def test_hf_staging_fails_when_hf_gives_no_answer(staging: _Staging) -> None:
    staging.store.raises["private"] = PortUnavailable(NO_ANSWER, "private")
    result = staging.check()
    _failed(result, NO_ANSWER)
    assert "does not exist" not in result.detail  # no answer is not an absent bucket
    assert staging.store.puts() == []


@pytest.mark.parametrize("call", ["read", "list"])
def test_hf_staging_fails_when_the_mark_or_the_blocks_give_no_answer(staging: _Staging, call: str) -> None:
    """The read of the owner mark and the list of the blocks come before the probe object. A port that gives no
    answer there is the failure of that lake, with the call and the cause, and the check writes nothing."""
    staging.store.raises[call] = PortUnavailable(NO_ANSWER, call)
    result = staging.check()
    _failed(result, staging.name, f"{call}: {NO_ANSWER}")
    assert staging.store.puts() == []


def test_hf_staging_fails_when_the_bucket_is_not_private(staging: _Staging) -> None:
    """Spec D13, "private or nothing": the check writes no probe object into a bucket that is not private."""
    staging.store.private_now = False
    result = staging.check()
    _failed(result, BUCKET, "not private")
    assert [call for call, _ in staging.store.calls] == ["private"]


def test_hf_staging_fails_on_the_mark_of_another_lake(staging: _Staging) -> None:
    other = "f" * 32
    check_owner(staging.store, other)
    mine = lake_id(staging.storage)
    result = staging.check()
    _failed(result, other, mine)
    assert staging.store.puts() == [
        OWNER_MARK
    ]  # the write of this test only: no probe goes into the bucket of another lake
    assert staging.store.paths() == [OWNER_MARK]


def test_hf_staging_fails_on_a_mark_when_the_lake_has_no_id(staging: _Staging) -> None:
    """A lake gets its id at its first fan-out, and the mark is written then. A mark before that is of another lake."""
    check_owner(staging.store, "f" * 32)
    result = staging.check()
    _failed(result, "f" * 32, "no lake id")
    assert staging.store.puts() == [OWNER_MARK]


def test_hf_staging_is_ok_with_the_mark_of_this_lake(staging: _Staging) -> None:
    check_owner(staging.store, lake_id(staging.storage))
    result = staging.check()
    assert result.result == "ok", result
    assert staging.store.paths() == [OWNER_MARK]  # the mark stays


def test_hf_staging_fails_on_a_block(staging: _Staging) -> None:
    """Spec D19: "no step is blocked". The failure names the step and what ends a block."""
    block(staging.store, CODE_ID, FRAMES, ())
    result = staging.check()
    _failed(result, FRAMES, "blocked for this release")
    assert result.fix is not None and "lakehouse delegate purge --blocks" in result.fix
    assert len(staging.store.paths()) == 1  # the block stays: the check deletes its probe object only


def test_hf_staging_names_a_block_of_another_release_and_does_not_fail(staging: _Staging) -> None:
    """A block is for one code id. A block of another release stops no fan-out of this release."""
    block(staging.store, "d" * 64, FRAMES, ())
    result = staging.check()
    assert result.result == "ok", result
    assert "1 block of another release" in result.detail


def test_hf_staging_fails_when_the_staging_token_cannot_write(staging: _Staging) -> None:
    staging.store.raises["put"] = PortUnavailable(TOKEN, "put")
    result = staging.check()
    _failed(result, _STAGING_NAME, "write")
    assert staging.store.paths() == []


def test_hf_staging_fails_when_the_probe_object_is_not_listed(staging: _Staging, tmp_path: Path) -> None:
    staging.store = FolderStore(tmp_path / "bucket", hide=lambda path: not path.startswith(("in/", "out/")))
    result = staging.check()
    _failed(result, "listing")
    assert staging.store.paths() == []  # the probe object is still deleted


def test_hf_staging_names_a_probe_object_that_it_cannot_delete(staging: _Staging) -> None:
    staging.store.raises["delete"] = PortUnavailable(NO_ANSWER, "delete")
    result = staging.check()
    [probe] = staging.store.puts()
    _failed(result, probe, "delete")
    assert staging.store.paths() == [probe]


def test_hf_staging_deletes_the_probe_objects_that_an_earlier_run_left(staging: _Staging) -> None:
    """A check that stopped between its write and its delete leaves its probe object. The next check deletes it with
    its own, so the folder of the probes does not grow."""
    staging.store.raises["delete"] = PortUnavailable(NO_ANSWER, "delete")
    staging.check()
    [left] = staging.store.paths()
    del staging.store.raises["delete"]
    result = staging.check()
    assert result.result == "ok", result
    assert staging.store.paths() == []
    assert staging.store.calls.count(("delete", left)) == 2  # the delete that failed, and that of the second check


def test_hf_staging_fails_when_the_launch_token_cannot_read_the_jobs(staging: _Staging) -> None:
    staging.executor.raises["active"] = PortUnavailable(TOKEN, "active")
    result = staging.check()
    _failed(result, _JOBS_NAME, "owner")
    assert staging.store.paths() == []
    _no_value(result)


def test_hf_staging_warns_on_equal_token_values(staging: _Staging) -> None:
    """Spec D12, the interim: one classic value under both secret names. The check says so on each run."""
    staging.env = {_JOBS_NAME: _LAUNCH_VALUE, _STAGING_NAME: _LAUNCH_VALUE}
    result = staging.check()
    assert result.result == "warn", result
    assert _JOBS_NAME in result.detail and _STAGING_NAME in result.detail and "same value" in result.detail
    assert result.fix is not None and refused_commands(result.fix) == []
    _no_value(result)


def test_hf_staging_masks_a_token_value_that_an_error_text_holds(staging: _Staging) -> None:
    """The tokens of a lake of this machine are not in the environment of the command. The check masks them too."""
    staging.store.raises["private"] = RuntimeError(f"401 for the token {_STAGING_VALUE}")
    result = staging.check()
    assert result.result == "fail" and "401 for the token ***" in result.detail
    _no_value(result)


def test_hf_staging_skips_when_no_lake_delegates(staging: _Staging) -> None:
    _save_delegate(staging.storage, "off")
    result = staging.check()
    assert result.result == "skip" and staging.name in result.detail and "off" in result.detail
    assert staging.opened == [] and staging.store.calls == []


@pytest.mark.parametrize("absent", [_JOBS_NAME, _STAGING_NAME])
def test_hf_staging_skips_and_names_a_token_that_is_not_set(staging: _Staging, absent: str) -> None:
    del staging.env[absent]
    result = staging.check()
    assert result.result == "skip" and absent in result.detail
    assert staging.opened == [] and staging.store.calls == []
    _no_value(result)


def _new_lake(base: Path) -> LocalStorage:
    roots = lake_roots(base)
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=base / "boot.json")
    return LocalStorage(roots)


def test_hf_staging_checks_each_lake_of_the_machine(staging: _Staging, tmp_path: Path) -> None:
    """A workstation can hold a local install and name an HF lake. The check reads both and names both."""
    second, no_config = _new_lake(tmp_path / "second"), _new_lake(tmp_path / "third")
    _save_delegate(second, "off")
    result = staging.check(
        StagingSubject("the HF lake", lambda: second, {}),
        StagingSubject("a lake with no config", lambda: no_config, {}),
    )
    assert result.result == "ok", result
    assert "the HF lake: the delegation is off" in result.detail
    assert "a lake with no config: no saved config" in result.detail
    assert staging.name in result.detail and BUCKET in result.detail
    assert len(staging.opened) == 1


def test_a_failure_of_one_lake_is_not_hidden_by_another(staging: _Staging, tmp_path: Path) -> None:
    def broken() -> Storage:
        raise OSError("the volume is not mounted")

    result = staging.check(StagingSubject("the HF lake", broken, {}))
    assert result.result == "fail" and "the HF lake" in result.detail and "the volume is not mounted" in result.detail
    assert staging.name in result.detail and len(staging.opened) == 1  # the second lake is still checked


def test_a_finding_of_a_bucket_names_its_lake(staging: _Staging, tmp_path: Path) -> None:
    """The check reads each lake of the machine, so a finding of a staging bucket starts with the name of its lake:
    a failure, and a warning too. The lake with no finding keeps its own line."""
    second = _new_lake(tmp_path / "second")
    _save_delegate(second, "off")
    other = StagingSubject("the HF lake", lambda: second, {})
    staging.store.private_now = False
    failed = staging.check(other)
    _failed(failed, f"{staging.name}: the staging bucket {BUCKET} is not private", "the HF lake: the delegation is off")
    staging.store.private_now = True
    staging.env = {_JOBS_NAME: _LAUNCH_VALUE, _STAGING_NAME: _LAUNCH_VALUE}
    warned = staging.check(other)
    assert warned.result == "warn", warned
    assert f"{staging.name}: {_JOBS_NAME} and {_STAGING_NAME} have the same value" in warned.detail, warned


def test_doctor_hf_without_a_target_still_checks_the_staging_bucket(staging: _Staging) -> None:
    """An install with no `[hf]` in its hosts file (the Mac Mini) has no HF target. Its lake can still delegate."""
    results = _results(staging.context(target=None))
    target_checks = [check for check in HF_CHECK_IDS if check != "hf.staging"]
    assert {check: results[check].result for check in target_checks} == dict.fromkeys(target_checks, "skip")
    assert all("has no [hf]" in results[check].detail for check in target_checks)
    assert results["hf.staging"].result == "ok"


def test_hf_staging_skips_with_no_lake(kit: LakeKit) -> None:
    result = _results(_context(_lake(kit), _api(), FakeJobs()))["hf.staging"]
    assert result.result == "skip" and "no lake" in result.detail


def test_new_checks_are_registered() -> None:
    """Delegation plan Task 12: each new check is in its list, with the text of what it proves."""
    proves = {check.id: check.proves for check in HF_CHECKS}
    assert HF_CHECK_IDS[-1] == "hf.staging" and len(proves["hf.staging"]) > 20
    assert len(HF_CHECK_IDS) == 7 and len(set(HF_CHECK_IDS)) == 7
