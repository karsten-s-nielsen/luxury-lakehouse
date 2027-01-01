"""`lakehouse doctor` (local-install spec §10.1, §10.2; plan Tasks 10, 28): each of the 19 checks gives `ok` on a
fixture install, and `warn` or `fail` with its exact fix when the install is broken the way the check is about.

The breaks these catch: a check that cannot fail (each `..._fails_with_its_fix` test, and each test of a further
condition of a check, watches it fail), a fix text that leaves the operator guessing, a doctor that prints a secret,
an exit code that hides a failure, a JSON form that is not one object per check, and a table that hides the fix.
"""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from clikit import Cli, refused_commands
from credkit import write_credentials
from helperkit import BROKEN, HelperWorld
from installkit import folder_link
from lakekit import LakeKit
from runkit import NOW, FakeAdapter, FakeParser, active, entry, save_delegate, save_settings

import lakehouse.ops.doctor as doctor_module
from lakehouse.config.model import DelegateConfig, DelegateHfConfig, ScheduleConfig
from lakehouse.config.store import CONFIG_KEY, ConfigStore
from lakehouse.credentials import CREDENTIALS_FILE_ENV, LoadedCredentials, read_credentials
from lakehouse.errors import HttpStatusError, RootMismatchError
from lakehouse.install.manifest import BuildRef, InstallManifest, TaskRecord
from lakehouse.install.stamp import BUILD_FILE, BuildStamp, read_stamp, release_digest, write_stamp
from lakehouse.install.taskenv import MINIMAL_PATH
from lakehouse.ops.doctor import (
    CHECK_IDS,
    CHECKS,
    CheckResult,
    ChildResult,
    DoctorContext,
    ServiceProcesses,
    doctor_table,
    run_check,
    run_local_checks,
)
from lakehouse.runs.failures import FailureRecord, write_failure_record
from lakehouse.runs.history import ErrorRow, RunRow, write_errors, write_run
from lakehouse.runs.run import new_run_id, run_ingestion
from lakehouse.schedule.base import Backend, Drift, ScheduleStatus
from lakehouse.schedule.roothelper import STATE_TEXT, HelperState, setup_hint
from lakehouse.service.base import ServiceStatus, hold_path
from lakehouse.services.runs import LocalRunTrigger, RunService, RunSummary
from lakehouse.storage.base import Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.lease import DEPLOY_RUN_ID_PREFIX, Lease, lease_key
from lakehouse.wrapper.logsink import WRAPPER_LOG_PREFIX
from lakehouse.wrapper.release import SAFE_PATH
from lakehouse.wrapper.supervise import RESTART_BACKOFF_S, restart_note

COMMIT, TREE, VERSION = "c0ffee" * 6 + "abcd", "7ee" * 13 + "e", "0.3.0"
SESSION = "fake-session-secret-0123456789abcdef"
PINING = "fake-pining-owner-token-0123456789abcdef"
_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
CLOCK = NOW + timedelta(hours=1)
_CREDENTIALS = f"LAKEHOUSE_SESSION_SECRET={SESSION}\nPINING_FOR_THE_DATA_TOKEN={PINING}\n"


def _off_volume(env: Any, lake_root: Path | None) -> LoadedCredentials:
    """This fixture's credentials file counts as off the lake's volume (a test has one temporary volume only)."""
    return read_credentials(env, lake_root=None)


def _on_volume(env: Any, lake_root: Path | None) -> LoadedCredentials:
    return read_credentials(env, lake_root=lake_root)


class _Schedule:
    def __init__(self) -> None:
        self.drift_state = Drift("current")
        self.backend: Backend = "launchd"
        self.last_result: str | None = "0"
        self.next_run: datetime | None = NOW + timedelta(hours=3)

    def status(self) -> ScheduleStatus:
        return ScheduleStatus(self.backend, True, True, "0 3 * * *", self.next_run, self.last_result)

    def drift(self, cron: str, *, system: bool, env: Any, run_as: str | None = None) -> Drift:
        return self.drift_state


class _Service:
    def __init__(self) -> None:
        self.backend = "launchd"
        self.running = True
        self.restarts: int | None = 0
        self.last_result: str | None = "0"
        self.drift_state = Drift("current")

    def status(self) -> ServiceStatus:
        pid = 4321 if self.running else None
        return ServiceStatus(self.backend, True, self.running, pid, self.last_result, self.restarts)

    def drift(self, *, system: bool, env: Any, run_as: str | None = None) -> Drift:
        return self.drift_state

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        return Path("/Users") / (run_as or "me") / "Library" / "Logs" / "lakehouse" / "lakehouse-v2-web.native.log"


@dataclass
class _Install:
    """A fixture install on the Mac's form: a lake after one scheduled run, a release with its stamp behind `current`,
    the manifest, a credentials file, fake schedule and service backends, and every outside probe faked."""

    kit: LakeKit
    root: Path
    release: Path
    manifest: InstallManifest
    env: dict[str, str]
    schedule: _Schedule = field(default_factory=_Schedule)
    service: _Service = field(default_factory=_Service)
    helper: HelperWorld = field(default_factory=HelperWorld)  # the root helper of macOS, set up (check 18, O19)
    child: ChildResult = field(default_factory=lambda: ChildResult(0, "preflight ok"))
    children: list[tuple[list[str], dict[str, str], Path | None]] = field(
        default_factory=list[tuple[list[str], dict[str, str], Path | None]]
    )
    http: int | None = 200
    account: bool = True
    pining: int | Exception = 3
    wrapper_started: datetime = NOW - timedelta(hours=2)
    web_started: datetime | None = NOW
    open_files: int | None = 65_536
    free: int = 100 * 2**30
    credentials: Any = _off_volume

    def run_child(self, argv: Any, env: Any, cwd: Path | None) -> ChildResult:
        self.children.append((list(argv), dict(env), cwd))
        return self.child

    def list_pining(self, storage: Storage, settings: Any, module: Any) -> int:
        if isinstance(self.pining, Exception):
            raise self.pining
        return self.pining

    def history(self, storage: Storage) -> list[RunSummary]:
        return RunService(
            storage, trigger=LocalRunTrigger(popen=lambda *a, **k: None), catalog=self.kit.reads
        ).history()

    def processes(self, pid: int | None, hold: Path) -> ServiceProcesses | None:
        return ServiceProcesses(self.wrapper_started, self.web_started)

    def context(self) -> DoctorContext:
        return DoctorContext(
            env=self.env,
            manifest=self.manifest,
            open_storage=lambda: self.kit.storage,
            schedule_backend=lambda: self.schedule,  # type: ignore[arg-type,return-value]
            service_backend=lambda: self.service,  # type: ignore[arg-type,return-value]
            clock=lambda: CLOCK,
            run_child=self.run_child,
            history=self.history,
            account_exists=lambda storage: self.account,
            list_pining=self.list_pining,
            read_credentials=self.credentials,
            http_status=lambda port: self.http,
            service_processes=self.processes,
            open_files=lambda: self.open_files,
            free_bytes=lambda path: self.free,
            platform="darwin",
            root_helper=self.helper.helper,
        )

    def check(self, check_id: str) -> CheckResult:
        return run_check(check_id, self.context())


@pytest.fixture
def install(kit: LakeKit, tmp_path: Path) -> _Install:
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
    save_settings(kit.storage, [active("idsse_public"), active("idsse_pining")])
    store = ConfigStore(kit.storage)
    saved, version = store.load()
    scheduled = saved.model_copy(update={"schedule": ScheduleConfig(enabled=True, cron="0 3 * * *")})
    store.save(scheduled, expected_version=version, operator="ops")
    root = tmp_path / "install"
    release = root / "releases" / "r1"
    (release / "src").mkdir(parents=True)
    (release / "pyproject.toml").write_text("[project]\nname = 'lakehouse'\n", encoding="utf-8")
    (release / "src" / "a.py").write_text("print('a')\n", encoding="utf-8")
    stamp = BuildStamp(
        stamp_version=1,
        commit=COMMIT,
        tree=TREE,
        root_tree=None,
        version=VERSION,
        deployed_at=NOW,
        files_digest=release_digest(release),
        previous=None,
        floor=True,
        rollback_note=None,
    )
    write_stamp(release, stamp)
    folder_link(root / "current", release)
    (root / "duckdb").mkdir()
    credentials = write_credentials(tmp_path / "credentials.env", _CREDENTIALS)
    day_ago = (NOW - timedelta(days=1)).timestamp()
    os.utime(credentials, (day_ago, day_ago))
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    assert lake is not None and restricted is not None
    manifest = InstallManifest(
        kind="local",
        install_root=str(root),
        lake_root=str(lake),
        restricted_root=str(restricted),
        mode="system",
        run_as="ops",
        environment={"LAKEHOUSE_DUCKDB_EXTENSION_DIR": str(root / "duckdb")},
        credentials_file=str(credentials),
        log_dir=str(root / "logs"),
        app_port=7860,
        app_origins=[],
        tools={"uv": str(root / "bin" / "uv"), "git": str(root / "bin" / "git")},
        schedule=TaskRecord(backend="launchd", label="lakehouse-v2-ingestion", digest="d1"),
        service=TaskRecord(backend="launchd", label="lakehouse-v2-web", digest="d2"),
        build=BuildRef(commit=COMMIT, tree=TREE, version=VERSION),
        updated_at=NOW,
    )
    # doctor's environment after its start function loaded the credentials file
    env = {
        CREDENTIALS_FILE_ENV: str(credentials),
        "LAKEHOUSE_SESSION_SECRET": SESSION,
        "PINING_FOR_THE_DATA_TOKEN": PINING,
        "HOME": str(tmp_path),
    }
    return _Install(kit, root, release, manifest, env)


def _returning(results: list[CheckResult]) -> Callable[[Mapping[str, str]], list[CheckResult]]:
    """`Deps.doctor_checks` in a test: the given results, whatever the environment."""

    def checks(env: Mapping[str, str]) -> list[CheckResult]:
        return results

    return checks


def _bad(result: CheckResult, *words: str) -> None:
    """A failed (or warned) check whose fix names each of `words`, and whose `lakehouse ...` commands the CLI accepts
    as printed (review A12: a printed fix runs as written)."""
    assert result.result in ("warn", "fail"), result
    assert result.fix is not None and all(word in result.fix for word in words), result
    assert refused_commands(result.fix) == [], result


def _failure(run_id: str, ended: datetime, error: str) -> FailureRecord:
    return FailureRecord(
        run_id=run_id,
        trigger="schedule",
        started_at=ended - timedelta(minutes=1),
        ended_at=ended,
        stage=None,
        error_type="ConfigError",
        error=error,
    )


# 1. install.code


def test_install_code_ok(install: _Install) -> None:
    result = install.check("install.code")
    assert result.result == "ok" and VERSION in result.detail and COMMIT[:12] in result.detail


def test_install_code_fails_with_its_fix(install: _Install) -> None:
    (install.release / "src" / "a.py").write_text("print('changed')\n", encoding="utf-8")
    _bad(install.check("install.code"), "lakehouse deploy")


def test_install_code_fails_without_a_stamp(install: _Install) -> None:
    (install.release / BUILD_FILE).unlink()
    _bad(install.check("install.code"), "lakehouse deploy")


def test_install_code_fails_when_the_manifest_names_another_build(install: _Install) -> None:
    install.manifest = install.manifest.model_copy(
        update={"build": BuildRef(commit=COMMIT, tree=TREE, version="0.2.9")}
    )
    _bad(install.check("install.code"), "lakehouse deploy")


# 2. install.venv


def test_install_venv_ok(install: _Install) -> None:
    assert install.check("install.venv").result == "ok"


def test_install_venv_fails_with_its_fix(install: _Install) -> None:
    install.child = ChildResult(1, "Would uninstall 1 package")
    _bad(install.check("install.venv"), "sync --locked")


def test_the_venv_check_runs_the_manifest_uv_with_a_minimal_path(install: _Install) -> None:
    install.check("install.venv")
    [(argv, env, cwd)] = install.children
    assert argv == [install.manifest.tools["uv"], "sync", "--locked", "--check"]
    assert env["PATH"] == "/usr/bin:/bin:/usr/sbin:/sbin" == MINIMAL_PATH and cwd == install.release
    assert env[CREDENTIALS_FILE_ENV] == install.manifest.credentials_file and "LAKEHOUSE_SESSION_SECRET" not in env


def test_the_venv_check_fails_with_the_fix_when_uv_has_no_check_option(install: _Install) -> None:
    install.child = ChildResult(2, "error: unexpected argument '--check' found")
    _bad(install.check("install.venv"), "uv", "0.9.28")


# 3. lake.roots


def test_lake_roots_ok(install: _Install) -> None:
    assert install.check("lake.roots").result == "ok"


def test_lake_roots_fails_with_its_fix(install: _Install) -> None:
    install.manifest = install.manifest.model_copy(update={"lake_root": str(install.root / "gone")})
    _bad(install.check("lake.roots"), "mount")


def test_lake_roots_fails_when_the_restricted_root_is_a_file(install: _Install, tmp_path: Path) -> None:
    file = tmp_path / "restricted-file"
    file.write_text("x", encoding="utf-8")
    install.manifest = install.manifest.model_copy(update={"restricted_root": str(file)})
    _bad(install.check("lake.roots"), "mount")


# 4. lake.catalog


def test_lake_catalog_ok(install: _Install) -> None:
    assert install.check("lake.catalog").result == "ok"


def test_lake_catalog_fails_with_its_fix(install: _Install) -> None:
    install.env[ENCRYPTION_KEY_ENV] = _KEY  # an unencrypted lake with a key: the fail-closed check
    _bad(install.check("lake.catalog"), ENCRYPTION_KEY_ENV)


def test_lake_catalog_names_a_relocate_that_the_cli_accepts(install: _Install, monkeypatch: pytest.MonkeyPatch) -> None:
    """The catalog records other roots: the fix is a `relocate` with both `--from` and `--to` (`_bad` parses it)."""

    def moved(*args: object) -> None:
        raise RootMismatchError("the catalog records other roots")

    monkeypatch.setattr(doctor_module, "check_roots", moved)
    _bad(install.check("lake.catalog"), "lakehouse relocate", "--to")


# 5. secrets.file


def test_secrets_file_ok(install: _Install) -> None:
    assert install.check("secrets.file").result == "ok"


def test_secrets_file_fails_with_its_fix(install: _Install) -> None:
    write_credentials(Path(install.env[CREDENTIALS_FILE_ENV]), "HF_TOKN=x\n")
    _bad(install.check("secrets.file"), install.env[CREDENTIALS_FILE_ENV])


def test_secrets_file_warns_without_a_session_secret_for_a_service(install: _Install) -> None:
    write_credentials(Path(install.env[CREDENTIALS_FILE_ENV]), f"PINING_FOR_THE_DATA_TOKEN={PINING}\n")
    _bad(install.check("secrets.file"), "LAKEHOUSE_SESSION_SECRET")


def test_secrets_file_warns_without_a_pining_token_for_a_pining_module(install: _Install) -> None:
    write_credentials(Path(install.env[CREDENTIALS_FILE_ENV]), f"LAKEHOUSE_SESSION_SECRET={SESSION}\n")
    _bad(install.check("secrets.file"), "PINING_FOR_THE_DATA_TOKEN")


def test_secrets_file_warns_when_the_file_is_on_the_lake_volume(install: _Install) -> None:
    install.credentials = _on_volume
    _bad(install.check("secrets.file"), "another volume")


# 6. pining.listing


def test_pining_listing_ok(install: _Install) -> None:
    result = install.check("pining.listing")
    assert result.result == "ok" and "idsse_pining: 3 tournaments" in result.detail


def test_pining_listing_fails_with_its_fix(install: _Install) -> None:
    install.pining = HttpStatusError(401, "https://pining.example/list")
    _bad(install.check("pining.listing"), "PINING_FOR_THE_DATA_TOKEN")


# 7. schedule.task


def test_schedule_task_ok(install: _Install) -> None:
    assert install.check("schedule.task").result == "ok"


def test_schedule_task_fails_with_its_fix(install: _Install) -> None:
    install.schedule.drift_state = Drift("stale", ("lakehouse-v2-ingestion.plist:ProgramArguments",))
    result = install.check("schedule.task")
    _bad(result, "lakehouse schedule install")
    assert "ProgramArguments" in result.detail


def test_schedule_task_fails_when_the_last_start_failed(install: _Install) -> None:
    install.schedule.last_result = "1"
    _bad(install.check("schedule.task"), "schedule.log", "lakehouse run --preflight")


def test_schedule_task_names_a_start_that_launchd_could_not_make(install: _Install) -> None:
    """launchd's exit 78 (EX_CONFIG): launchd could not set the task up, so its program never ran and wrote no log. The
    fix names launchd's own log lines, not the empty task log (owner decision O15)."""
    install.schedule.last_result = "78"
    result = install.check("schedule.task")
    _bad(result, "/usr/bin/log show", "lakehouse-v2-ingestion")
    assert "launchd could not start" in result.detail and "EX_CONFIG" in result.detail


def test_an_exit_78_under_another_os_manager_is_an_ordinary_failure(install: _Install) -> None:
    """Only launchd's 78 means that the OS manager could not start the job; under Task Scheduler or systemd it is the
    job's own exit code, with the usual fixes (review A28)."""
    install.schedule.backend = "windows"
    install.schedule.last_result = "78"
    result = install.check("schedule.task")
    _bad(result, "schedule.log", "lakehouse run --preflight")
    assert "launchd" not in result.detail
    install.service.backend = "systemd"
    install.service.running = False
    install.service.last_result = "78"
    result = install.check("service.web")
    _bad(result, "lakehouse service status")
    assert "launchd" not in result.detail and "last exit code 78" in result.detail


def test_schedule_task_warns_without_a_next_run(install: _Install) -> None:
    install.schedule.next_run = None
    _bad(install.check("schedule.task"), "lakehouse schedule")


# 8. service.web


def test_service_web_ok(install: _Install) -> None:
    assert install.check("service.web").result == "ok"


def test_service_web_fails_with_its_fix(install: _Install) -> None:
    install.http = None
    _bad(install.check("service.web"), "web.log")


def test_service_web_fails_when_the_service_does_not_run(install: _Install) -> None:
    install.service.running = False
    install.service.last_result = "1"
    result = install.check("service.web")
    _bad(result, "lakehouse service status")
    assert "last exit code 1" in result.detail


def test_service_web_names_a_start_that_launchd_could_not_make(install: _Install) -> None:
    """The Mac acceptance: launchd could not make the native file on the external disk, so it never started the
    wrapper (exit 78, EX_CONFIG) and the web log stayed empty. The fix names launchd's own log lines (owner decision
    O15)."""
    install.service.running = False
    install.service.last_result = "78"
    result = install.check("service.web")
    _bad(result, "/usr/bin/log show", "lakehouse-v2-web")
    assert "launchd could not start" in result.detail and "EX_CONFIG" in result.detail


def _restart_loop_log(install: _Install) -> None:
    log = Path(install.manifest.log_dir) / "web.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    note = restart_note(1, RESTART_BACKOFF_S[-1])
    log.write_text(f'{{"msg": "web up"}}\n{WRAPPER_LOG_PREFIX} {note}\n', encoding="utf-8")


def test_service_web_fails_on_a_wrapper_restart_loop(install: _Install) -> None:
    _restart_loop_log(install)
    install.web_started = CLOCK - timedelta(seconds=40)  # the newest start, after the longest pause
    _bad(install.check("service.web"), "web.log")


def test_service_web_is_ok_once_the_web_process_ran_healthy_after_a_loop(install: _Install) -> None:
    _restart_loop_log(install)  # the newest wrapper line is the loop's, but the web process has run 1 h since
    assert install.check("service.web").result == "ok"


def test_service_web_fails_on_an_os_manager_restart_loop(install: _Install) -> None:
    install.service.restarts = 6
    install.wrapper_started = CLOCK - timedelta(seconds=30)
    _bad(install.check("service.web"), "lakehouse-v2-web.native.log")


# 9. schedule.preflight


def test_schedule_preflight_ok(install: _Install) -> None:
    assert install.check("schedule.preflight").result == "ok"
    [(argv, env, cwd)] = install.children
    # as the task starts it (owner decision O16): -P, so the working folder is not on sys.path, in the install root
    assert argv[1:] == [SAFE_PATH, "-m", "lakehouse.cli", "run", "--preflight"] and "lakehouse.mask" not in argv
    assert cwd == Path(install.manifest.install_root)
    assert Path(argv[0]).parts[-3:] == (".venv", "bin", "python") and "current" not in Path(argv[0]).parts
    assert env[CREDENTIALS_FILE_ENV] == install.manifest.credentials_file and env["PATH"] == MINIMAL_PATH


def test_schedule_preflight_fails_with_its_fix(install: _Install) -> None:
    message = "encryption: this lake is encrypted: set LAKEHOUSE_ENCRYPTION_KEY to open it"
    install.child = ChildResult(1, json.dumps({"command": "run", "status": "failed", "message": message}))
    result = install.check("schedule.preflight")
    _bad(result, "lakehouse run --preflight")
    assert result.detail == message


# 10. lake.lease


def test_lake_lease_ok(install: _Install) -> None:
    assert install.check("lake.lease").result == "ok"


def test_lake_lease_fails_with_its_fix(install: _Install) -> None:
    install.kit.storage.put("lake", lease_key(99), b"not json")  # the newest generation cannot be read
    _bad(install.check("lake.lease"), "runs/lease")


def test_lake_lease_names_a_live_deploy(install: _Install) -> None:
    deploy_id = DEPLOY_RUN_ID_PREFIX + new_run_id(CLOCK)
    lease = Lease.acquire(install.kit.storage, holder_id="deploy@mac", run_id=deploy_id, clock=lambda: CLOCK)
    assert lease is not None
    try:
        result = install.check("lake.lease")
    finally:
        lease.release()
    assert result.result == "ok" and "a deploy holds the lease (deploy@mac)" in result.detail


# 11. runs.last


def test_runs_last_ok(install: _Install) -> None:
    assert install.check("runs.last").result == "ok"


def test_runs_last_fails_with_its_fix(install: _Install) -> None:
    reason = "this lake is encrypted: set LAKEHOUSE_ENCRYPTION_KEY to open it"
    write_failure_record(install.kit.storage, _failure("20261027T130500Z-0000aaaa", NOW + timedelta(minutes=6), reason))
    result = install.check("runs.last")
    _bad(result, "schedule.log", "button-runs.log")
    assert "LAKEHOUSE_ENCRYPTION_KEY" in result.detail


_LATER_ID = "20261027T123000Z-0000cccc"
#: The form of the error row of the nightly of 2026-12-22, for which `doctor` said "no reason kept". The match key
#: and the file name are not the real ones.
_MATCH_ERROR = (
    "line_breaking: match_key=1111111111111111111 failed: IOException: IO Error: Cannot open file "
    '"/Volumes/Development/lakehouse/lake/data/main/gradientsports_matches/'
    'ducklake-00000000-0000-7000-8000-000000000001.parquet": Interrupted system call'
)
_REPEATED = ("interrupted_open", "warning", "line_breaking: match_key=7: 2 tries: IO Error: Interrupted system call")
#: The warning of a match whose three tries were all interrupted: the match failed, and its error row is there too.
_ALL_TRIES = ("interrupted_open", "warning", "line_breaking: match_key=7: 3 tries: IO Error: Interrupted system call")
#: The warning of a match whose repeat a stop request prevented: one try, and the run ended `failed`.
_ONE_TRY = ("interrupted_open", "warning", "line_breaking: match_key=7: 1 tries: IO Error: Interrupted system call")
#: What no text of `runs.last` may say about a run that ended badly: that run can have lost the operation.
_PROMISES = ("lost nothing", "no action", "tried again", "was good on a later try")


def _history_row(
    install: _Install,
    run_id: str,
    status: str,
    *errors: tuple[str, str, str],
    trigger: str = "schedule",
    minutes: int = 30,
    reason: str | None = None,
) -> None:
    """One ended run in the history, `minutes` after the run of the fixture, with its error rows as (kind, severity,
    message). `reason` is the reason of the history row itself: a run that was asked to stop has `terminated`."""
    started = NOW + timedelta(minutes=minutes)
    cat = install.kit.catalog(run_id=f"seed-{run_id}")
    try:
        write_run(
            cat.conn,
            RunRow(run_id, trigger, status, reason, started, started + timedelta(minutes=5), 0, 0, 0, 0, 0, 0),
        )
        rows = [
            ErrorRow(None, None, None, kind, severity, message, started)  # type: ignore[arg-type]
            for kind, severity, message in errors
        ]
        write_errors(cat.conn, run_id, rows)
        install.kit.commit(cat)
    finally:
        cat.close()


def test_runs_last_shows_the_reason_from_the_error_rows(install: _Install) -> None:
    """A run that records an error and goes on has a history row with no reason. The error row holds it. `doctor`
    runs on the machine that holds the lake, so it shows the stored text with the match key and the path."""
    deferred = ("compute_deferred", "warning", "pitch_control: 133 matches not reached this run")
    _history_row(install, _LATER_ID, "failed", deferred, ("compute_failed", "error", _MATCH_ERROR))
    result = install.check("runs.last")
    _bad(result, "schedule.log")
    assert f"the last schedule run {_LATER_ID} failed: compute_failed: {_MATCH_ERROR}" in result.detail
    assert "no reason kept" not in result.detail


def test_runs_last_shows_the_cause_of_a_dbt_build_with_long_paths(install: _Install) -> None:
    path = "/Volumes/Development/lakehouse/lake/data/main/" + "d" * 204  # 250 characters
    text = f'Runtime Error in model dim_matches (models/gold/dim_matches.sql)\n  IO Error: Cannot open file "{path}": '
    names = "model.lakehouse.dim_matches, model.lakehouse.dim_players, model.lakehouse.fct_actions"
    message = f"dbt build failed: {text}Interrupted system call (failed: {names}; see runs/dbt/x/run_results.json)"
    _history_row(install, _LATER_ID, "failed", ("dbt_failed", "error", message))
    result = install.check("runs.last")
    assert result.result == "fail" and "Interrupted system call" in result.detail
    assert "\n" not in result.detail  # one line


def test_runs_last_says_no_reason_kept_for_a_failed_run_with_no_error_row(install: _Install) -> None:
    _history_row(install, _LATER_ID, "failed")
    result = install.check("runs.last")
    assert result.result == "fail" and f"{_LATER_ID} failed: no reason kept" in result.detail


@pytest.mark.parametrize("trigger", ["schedule", "button"])
def test_runs_last_warns_when_the_last_run_met_an_interrupted_open(install: _Install, trigger: str) -> None:
    """A run that ended ok lost nothing: each of these operations was good on a later try, or waits for the next run.
    The count is a sign of a disk or an operating system that gets worse, so it must show before it fails a run."""
    _history_row(install, _LATER_ID, "ok", _REPEATED, _REPEATED, trigger=trigger)
    result = install.check("runs.last")
    assert result.result == "warn", result
    assert result.detail == f"2 operations of the last {trigger} run {_LATER_ID} met an interrupted file open"
    _bad(result, "a run that ended ok needs no action for a few", "gets worse", "troubleshooting.md")
    assert result.fix is not None and "unfinished" not in result.fix


@pytest.mark.parametrize(
    ("reason", "errors", "shown"),
    [
        (None, [_ALL_TRIES, ("compute_failed", "error", _MATCH_ERROR)], f"compute_failed: {_MATCH_ERROR}"),
        ("terminated", [_ONE_TRY, ("terminated", "error", "the run was asked to stop (SIGTERM)")], "terminated"),
    ],
    ids=["every_try_was_interrupted", "a_stop_during_the_wait"],
)
def test_runs_last_promises_nothing_for_a_run_that_ended_badly_and_met_an_interrupted_open(
    install: _Install, reason: str | None, errors: Sequence[tuple[str, str, str]], shown: str
) -> None:
    """The warning is there for each operation that an interrupted open made wait. When every try was interrupted, the
    operation failed. When a stop request came during the wait, there was no second try. So for a run that ended
    badly no text may say that the run tried again, lost nothing or needs no action."""
    _history_row(install, _LATER_ID, "failed", *errors, reason=reason)
    result = install.check("runs.last")
    assert result.result == "fail", result
    assert result.detail == (
        f"the last schedule run {_LATER_ID} failed: {shown}; "
        f"1 operation of the last schedule run {_LATER_ID} met an interrupted file open"
    )
    _bad(result, "schedule.log", "a run that ended badly can have left such an operation unfinished", "gets worse")
    _bad(result, "troubleshooting.md")
    told = f"{result.detail} {result.fix}"
    assert [promise for promise in _PROMISES if promise in told] == []


def test_runs_last_gives_each_run_its_own_advice(install: _Install) -> None:
    """The last scheduled run failed and the last button run ended ok, and both met an interrupted open. The fix says
    of each kind of run what it means, and names the document once."""
    _history_row(install, _LATER_ID, "failed", _ALL_TRIES, ("compute_failed", "error", _MATCH_ERROR))
    _history_row(install, "20261027T124000Z-0000dddd", "ok", _REPEATED, trigger="button", minutes=40)
    result = install.check("runs.last")
    assert result.result == "fail", result
    assert f"1 operation of the last schedule run {_LATER_ID} met an interrupted file open" in result.detail
    assert "1 operation of the last button run 20261027T124000Z-0000dddd met an interrupted file open" in result.detail
    _bad(result, "a run that ended badly can have left such an operation unfinished")
    _bad(result, "a run that ended ok needs no action for a few")
    assert result.fix is not None and result.fix.count("troubleshooting.md") == 1


def test_runs_last_is_ok_when_only_an_older_run_repeated(install: _Install) -> None:
    _history_row(install, "20261027T121000Z-0000bbbb", "ok", _REPEATED, minutes=10)
    _history_row(install, _LATER_ID, "ok")
    assert install.check("runs.last").result == "ok"


# 12. runs.failures


def test_runs_failures_ok(install: _Install) -> None:
    assert install.check("runs.failures").result == "ok"


def test_runs_failures_fails_with_its_fix(install: _Install) -> None:
    old = _failure("20261026T030000Z-0000bbbb", NOW - timedelta(days=1), "an old failure")
    write_failure_record(install.kit.storage, old)  # older than the last good run, and still not folded
    _bad(install.check("runs.failures"), "lakehouse run")


# 13. host.limits


def test_host_limits_ok(install: _Install) -> None:
    assert install.check("host.limits").result == "ok"


def test_host_limits_fails_with_its_fix(install: _Install) -> None:
    install.open_files = 256
    result = install.check("host.limits")
    _bad(result, "open-file limit")
    assert result.result == "fail"


def test_host_limits_warns_without_the_duckdb_extension_folder(install: _Install) -> None:
    (install.root / "duckdb").rmdir()
    _bad(install.check("host.limits"), "create")


def test_host_limits_warns_on_little_free_space(install: _Install) -> None:
    install.free = 2**30
    _bad(install.check("host.limits"), "free space")


# 14. account.operator


def test_account_operator_ok(install: _Install) -> None:
    assert install.check("account.operator").result == "ok"


def test_account_operator_fails_with_its_fix(install: _Install) -> None:
    install.account = False
    _bad(install.check("account.operator"), "lakehouse account create")


# 15. service.secrets_age


def test_service_secrets_age_ok(install: _Install) -> None:
    assert install.check("service.secrets_age").result == "ok"


def test_service_secrets_age_fails_with_its_fix(install: _Install) -> None:
    install.web_started = NOW - timedelta(days=2)  # before the credentials file changed
    result = install.check("service.secrets_age")
    _bad(result, "lakehouse service restart")
    assert result.result == "warn"


# 16. config.retired_keys


def test_config_retired_keys_ok(install: _Install) -> None:
    assert install.check("config.retired_keys").result == "ok"


def test_config_retired_keys_fails_with_its_fix(install: _Install) -> None:
    raw = json.loads(install.kit.storage.get("lake", CONFIG_KEY))
    raw["settings"]["compute"]["check_every_frames"] = 500  # where a saved config holds it
    install.kit.storage.put("lake", CONFIG_KEY, json.dumps(raw).encode("utf-8"))
    result = install.check("config.retired_keys")
    _bad(result, "lakehouse config prune")
    assert "compute.check_every_frames" in result.detail


# 17. service.hold


def test_service_hold_ok(install: _Install) -> None:
    assert install.check("service.hold").result == "ok"


def test_service_hold_fails_with_its_fix(install: _Install) -> None:
    hold = hold_path(install.manifest)
    hold.parent.mkdir(parents=True, exist_ok=True)
    hold.write_text(json.dumps({"holder": "deploy 1111111", "since": "2026-10-27T09:00:00+00:00", "token": "t"}))
    three_hours_ago = (CLOCK - timedelta(hours=3)).timestamp()
    os.utime(hold, (three_hours_ago, three_hours_ago))
    _bad(install.check("service.hold"), str(hold))


# 18. root.helper


def test_root_helper_ok(install: _Install) -> None:
    result = install.check("root.helper")
    assert result.result == "ok" and "lakehouse-launchd" in result.detail


@pytest.mark.parametrize(("case", "breaks", "state"), BROKEN, ids=[case for case, _, _ in BROKEN])
def test_root_helper_fails_with_the_setup_command(
    install: _Install, case: str, breaks: Callable[[HelperWorld], None], state: HelperState
) -> None:
    breaks(install.helper)
    result = install.check("root.helper")
    _bad(result, setup_hint(None))
    assert STATE_TEXT[state] in result.detail


def test_root_helper_skips_off_macos_and_in_user_mode(install: _Install) -> None:
    linux = run_check("root.helper", replace(install.context(), platform="linux"))
    user = install.manifest.model_copy(update={"mode": "user", "run_as": None})
    user_mode = run_check("root.helper", replace(install.context(), manifest=user))
    assert (linux.result, user_mode.result) == ("skip", "skip") and install.helper.calls == []


# 19. delegate.config (delegation spec D19; delegation plan Task 12)

_JOBS_NAME, _STAGING_NAME = "LAKEHOUSE_HF_JOBS_TOKEN", "LAKEHOUSE_HF_STAGING_TOKEN"
_TOKEN_VALUES = {_JOBS_NAME: "fake-launch-token-0123456789abcdef", _STAGING_NAME: "fake-staging-token-0123456789abcdef"}


def _delegating(install: _Install, *names: str) -> None:
    """Save `delegate.mode: hf`. The credentials file of the install holds each of `names`, beside its own two."""
    hf = DelegateHfConfig(namespace="owner", bucket="lake-staging")
    save_delegate(install.kit.storage, DelegateConfig(mode="hf", hf=hf))
    lines = "".join(f"{name}={_TOKEN_VALUES[name]}\n" for name in names)
    write_credentials(Path(install.env[CREDENTIALS_FILE_ENV]), _CREDENTIALS + lines)


def _no_token_value(result: CheckResult) -> None:
    text = json.dumps(asdict(result))
    assert not any(value in text for value in _TOKEN_VALUES.values()), result


def test_doctor_delegate_config(install: _Install) -> None:
    """Spec D19, T21: the mode and the presence of the two secret names agree."""
    off = install.check("delegate.config")
    assert off.result == "ok" and "off" in off.detail  # the fixture install: `delegate.mode: off`
    _delegating(install, _JOBS_NAME, _STAGING_NAME)
    both = install.check("delegate.config")
    assert both.result == "ok", both
    assert "owner/lake-staging" in both.detail and _JOBS_NAME in both.detail and _STAGING_NAME in both.detail
    _no_token_value(both)


@pytest.mark.parametrize(
    ("present", "absent"),
    [((_JOBS_NAME,), (_STAGING_NAME,)), ((_STAGING_NAME,), (_JOBS_NAME,)), ((), (_JOBS_NAME, _STAGING_NAME))],
    ids=["no staging token", "no launch token", "no token"],
)
def test_delegate_config_fails_with_its_fix(
    install: _Install, present: tuple[str, ...], absent: tuple[str, ...]
) -> None:
    """`mode: hf` with a secret name absent: the check fails, and its text holds the name and no value."""
    _delegating(install, *present)
    result = install.check("delegate.config")
    assert result.result == "fail", result
    _bad(result, install.env[CREDENTIALS_FILE_ENV], *absent)
    assert all(name in result.detail for name in absent)
    assert not any(name in result.detail for name in present)  # a name that the file holds is not reported
    _no_token_value(result)


def test_delegate_config_with_the_mode_off_does_not_read_the_credentials_file(install: _Install) -> None:
    """An install that does not delegate needs neither name: a credentials file with an error is `secrets.file`'s."""

    def refuse(env: Any, lake_root: Path | None) -> LoadedCredentials:
        raise AssertionError("the credentials file was read")

    install.credentials = refuse
    assert install.check("delegate.config").result == "ok"


def test_delegate_config_skips_when_the_credentials_file_fails_its_checks(install: _Install) -> None:
    """`secrets.file` reports a credentials file that cannot be loaded, with its fix. This check does not repeat it."""
    _delegating(install, _JOBS_NAME, _STAGING_NAME)
    write_credentials(Path(install.env[CREDENTIALS_FILE_ENV]), "HF_TOKN=x\n")
    result = install.check("delegate.config")
    assert result.result == "skip" and "secrets.file" in result.detail


def test_delegate_config_skips_without_a_saved_config(install: _Install) -> None:
    install.kit.storage.delete("lake", CONFIG_KEY)
    result = install.check("delegate.config")
    assert result.result == "skip" and "no saved config" in result.detail


def test_new_checks_are_registered() -> None:
    """Delegation plan Task 12: each new check is in its list, with the text of what it proves."""
    proves = {check.id: check.proves for check in CHECKS}
    assert "delegate.config" in CHECK_IDS and len(proves["delegate.config"]) > 20
    assert len(CHECK_IDS) == 19 and len(set(CHECK_IDS)) == 19


# the whole run, the output forms, the exit code


def test_doctor_never_prints_a_secret(install: _Install) -> None:
    install.child = ChildResult(1, f"a child that printed {SESSION}")  # a careless child: doctor masks its output
    results = run_local_checks(install.context())
    assert [result.id for result in results] == list(CHECK_IDS)
    assert SESSION not in json.dumps([asdict(result) for result in results])
    assert "***" in next(result.detail for result in results if result.id == "schedule.preflight")


def test_doctor_exits_1_when_a_check_fails(tmp_path: Path) -> None:
    env = {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    failing = [CheckResult("lake.roots", "the roots are folders", "fail", "missing", "mount the volume")]
    code, lines = Cli(env, doctor_checks=_returning(failing))("doctor", "--json")
    assert code == 1 and lines[0]["result"] == "fail"
    passing = [replace(failing[0], result="warn")]
    assert Cli(env, doctor_checks=_returning(passing))("doctor", "--json")[0] == 0


def test_doctor_json_gives_one_object_per_check(install: _Install, tmp_path: Path) -> None:
    results = run_local_checks(install.context())
    env = {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    code, lines = Cli(env, doctor_checks=_returning(results))("doctor", "--json")
    assert [line["id"] for line in lines] == list(CHECK_IDS)
    assert all(set(line) == {"id", "proves", "result", "detail", "fix"} for line in lines)
    assert code == (1 if any(result.result == "fail" for result in results) else 0)


def test_the_fixture_install_passes_every_check(install: _Install) -> None:
    """The fixture is a healthy install: with every check `ok`, each failing test above changed one thing only."""
    assert [(result.id, result.result) for result in run_local_checks(install.context())] == [
        (check_id, "ok") for check_id in CHECK_IDS
    ]


def test_the_doctor_table_names_each_check_its_proof_and_its_fix() -> None:
    results = [
        CheckResult("lake.roots", "the roots are folders", "fail", "the lake root /x is missing", "mount the volume"),
        CheckResult("account.operator", "the operator account exists", "ok", "the account exists"),
    ]
    table = doctor_table(results)
    assert "FAIL  lake.roots        the roots are folders" in table and "fix: mount the volume" in table
    assert "ok    account.operator  the operator account exists" in table
    assert table.rstrip().endswith("2 checks: 1 ok, 0 warned, 1 failed, 0 skipped; exit 1 (a check failed)")


def test_the_stamp_of_a_release_reads_back(install: _Install) -> None:
    stamp = read_stamp(install.release)
    assert stamp is not None and (stamp.commit, stamp.tree, stamp.version) == (COMMIT, TREE, VERSION)
    assert stamp.deployed_at == NOW and stamp.deployed_at.tzinfo == UTC


def _without_release(install: _Install) -> None:
    link = install.root / "current"
    os.rmdir(link) if sys.platform == "win32" else link.unlink()


def test_a_clone_install_without_a_release_skips_the_release_checks(install: _Install) -> None:
    """The README's fresh-clone path: `init` on a laptop, no deploy, no schedule; doctor ends it with no failure."""
    _without_release(install)
    install.manifest = install.manifest.model_copy(update={"build": None})
    store = ConfigStore(install.kit.storage)
    saved, version = store.load()
    store.save(saved.model_copy(update={"schedule": ScheduleConfig()}), expected_version=version, operator="ops")
    results = {check: install.check(check) for check in ("install.code", "install.venv", "schedule.preflight")}
    assert {check: result.result for check, result in results.items()} == dict.fromkeys(results, "skip")
    assert "lakehouse deploy" in results["install.code"].detail and install.children == []


def test_a_deployed_install_that_lost_its_release_fails(install: _Install) -> None:
    _without_release(install)  # the manifest still names the deployed build
    _bad(install.check("install.code"), "lakehouse deploy")


def test_a_schedule_without_a_release_fails_the_preflight(install: _Install) -> None:
    _without_release(install)
    install.manifest = install.manifest.model_copy(update={"build": None})
    _bad(install.check("schedule.preflight"), "lakehouse deploy")
