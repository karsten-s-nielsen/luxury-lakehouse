"""`lakehouse doctor` on a local install (local-install spec §10.1, §10.2).

Each check has a stable id, one line that says what it proves, a result (`ok`, `warn`, `fail` or `skip` with the
reason) and, for `warn` and `fail`, the exact fix: a command, or the step in `deploy.md`. The checks read the install
manifest, so a session reads what the install should be instead of guessing. Doctor never writes to the lake and
never prints a secret: every text of a result passes the masker, and a secret check names a secret, never its value.
Every outside call (the lake, the OS managers, child processes, the network, the processes, the clock) comes through
`DoctorContext`, so each check is tested alone; `lakehouse.wiring.doctor_context` builds the real one.
"""

from __future__ import annotations

import http.client
import json
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import Final, Literal, NamedTuple, cast

import psutil

from lakehouse.catalog.duck import EXTENSION_DIR_ENV
from lakehouse.catalog.publish import CurrentPointer, check_encryption, check_roots, read_current
from lakehouse.config.model import ModuleConfig, Settings
from lakehouse.config.store import ConfigStore
from lakehouse.credentials import (
    CREDENTIALS_FILE_ENV,
    CredentialsError,
    LoadedCredentials,
    default_credentials_path,
    read_credentials,
)
from lakehouse.delegate.health import LAUNCH_TOKEN_NAME, STAGING_TOKEN_NAME
from lakehouse.errors import LakehouseError
from lakehouse.install.manifest import InstallManifest
from lakehouse.install.stamp import BUILD_FILE, read_stamp, release_digest
from lakehouse.install.taskenv import (
    BUTTON_LOG,
    SCHEDULE_LOG,
    install_python,
    task_child_environment,
    task_environment,
)
from lakehouse.limits import OPEN_FILES_MINIMUM, raise_open_file_limit
from lakehouse.mask import Masker, secret_values
from lakehouse.ops.preflight import ListPining, active_pining
from lakehouse.runs.failures import list_failure_records
from lakehouse.schedule.base import TASK_NAME, ScheduleBackend
from lakehouse.schedule.roothelper import HELPER_PATH, STATE_TEXT, RootHelper, setup_hint
from lakehouse.service.base import (
    SERVICE_NAME,
    WEB_LOG,
    ServiceBackend,
    ServiceStatus,
    hold_path,
    service_environment,
)
from lakehouse.services.runs import RunSummary
from lakehouse.services.schedule import last_result_text
from lakehouse.storage.base import Storage
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.lease import LEASE_TTL, TAKEOVER_GRACE, lease_holder, unreadable_generation
from lakehouse.storage.roots import default_bootstrap_file, resolve_roots
from lakehouse.wrapper.hold import read_hold
from lakehouse.wrapper.logsink import WRAPPER_LOG_PREFIX
from lakehouse.wrapper.release import CURRENT_LINK, SAFE_PATH, resolve_release
from lakehouse.wrapper.supervise import HEALTHY_S, RESTART_BACKOFF_S, restart_delay

__all__ = [
    "CHECKS",
    "CHECK_IDS",
    "CheckResult",
    "CheckState",
    "ChildResult",
    "DoctorContext",
    "ServiceProcesses",
    "doctor_table",
    "free_bytes",
    "http_status",
    "reachable_open_files",
    "run_check",
    "run_child_process",
    "run_local_checks",
    "service_processes",
]

CheckState = Literal["ok", "warn", "fail", "skip"]
_CHILD_TIMEOUT_S: Final = 600
_MIN_FREE_BYTES: Final = 5 * 2**30
# This many OS-manager restarts of a wrapper younger than a healthy run is a restart loop.
_RESTART_LOOP: Final = 5
_HEALTHY: Final = timedelta(seconds=HEALTHY_S)
# A hold file younger than this belongs to a deploy or a restart in progress (the writer waits 60 s at most).
_HOLD_GRACE: Final = timedelta(minutes=5)
_LOG_TAIL_BYTES: Final = 64 * 1024
_SESSION_SECRET: Final = "LAKEHOUSE_SESSION_SECRET"  # noqa: S105 - an environment variable name
_PINING_OWNER: Final = "PINING_FOR_THE_DATA_TOKEN"
_PINING_TOKENS: Final = frozenset({_PINING_OWNER, "PINING_LIST_TOKEN"})
_RUN_ENDED_BADLY: Final = frozenset({"failed", "interrupted"})
# launchd's last exit code when it could not set a job up (sysexits EX_CONFIG): its program never started, so the job's
# own logs hold nothing, and launchd's log lines name the job (local-install spec §10.2, owner decision O15).
_LAUNCHD_SETUP_FAILED: Final = "78"
_NO_RELEASE: Final = (
    "this install has no release yet: it runs from its clone, so the release checks do not apply; "
    "lakehouse deploy <host> makes one (deploy.md: deploy a release)"
)


@dataclass(frozen=True)
class CheckResult:
    id: str
    proves: str
    result: CheckState
    detail: str
    fix: str | None = None


@dataclass(frozen=True)
class ChildResult:
    returncode: int
    output: str


class ServiceProcesses(NamedTuple):
    """The start times of the service's wrapper and of its web process (None while no web process runs)."""

    wrapper_started: datetime
    web_started: datetime | None


# --- the real outside calls -------------------------------------------------------------------------------------


def run_child_process(argv: Sequence[str], env: Mapping[str, str], cwd: Path | None) -> ChildResult:
    """A child with exactly `env` and no wrapper: its output comes back here, never into a task's log."""
    done = subprocess.run(  # noqa: S603 - the install's own tools, as an argument list
        list(argv),
        env=dict(env),
        cwd=cwd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=_CHILD_TIMEOUT_S,
        check=False,
    )
    return ChildResult(done.returncode, done.stdout + done.stderr)


def http_status(port: int) -> int | None:
    """The status of `GET /signin` on this machine's web app, or None when nothing answers. The request never
    leaves the loopback interface, where the app serves plain HTTP."""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        connection.request("GET", "/signin")
        return connection.getresponse().status
    except OSError:
        return None
    finally:
        connection.close()


def reachable_open_files() -> int | None:
    """The soft open-file limit that a run reaches: doctor raises its own limit the way every entry point does. None
    on Windows, which has no such limit."""
    limit = raise_open_file_limit()
    return None if limit is None else limit.soft_after


def free_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


def _utc(timestamp: float) -> datetime:
    return datetime.fromtimestamp(timestamp, UTC)


def _wrapper_by_hold(hold: Path) -> psutil.Process | None:
    """The service's wrapper where the OS manager names no process (Windows): its command line names the hold file."""
    for process in psutil.process_iter():
        try:
            cmdline = process.cmdline()
        except (psutil.NoSuchProcess, psutil.AccessDenied):  # gone, or another user's process: not this wrapper
            continue
        if "lakehouse.mask" in cmdline and str(hold) in cmdline:
            return process
    return None


def service_processes(wrapper_pid: int | None, hold: Path) -> ServiceProcesses | None:
    """The service's wrapper (the OS manager's process, else found by its hold file) and its newest child, the web
    process; None when no wrapper runs."""
    try:
        wrapper = psutil.Process(wrapper_pid) if wrapper_pid is not None else _wrapper_by_hold(hold)
        if wrapper is None:
            return None
        newest = max((child.create_time() for child in wrapper.children()), default=None)
        return ServiceProcesses(_utc(wrapper.create_time()), None if newest is None else _utc(newest))
    except (psutil.NoSuchProcess, psutil.AccessDenied):  # it ended while doctor looked, or it is not ours to read
        return None


def _read_credentials(env: Mapping[str, str], lake_root: Path | None) -> LoadedCredentials:
    return read_credentials(env, lake_root=lake_root)


@dataclass(frozen=True)
class DoctorContext:
    """Everything that the checks reach outside this process."""

    env: Mapping[str, str]
    manifest: InstallManifest | None
    open_storage: Callable[[], Storage]
    schedule_backend: Callable[[], ScheduleBackend]
    service_backend: Callable[[], ServiceBackend]
    clock: Callable[[], datetime]
    run_child: Callable[[Sequence[str], Mapping[str, str], Path | None], ChildResult]
    history: Callable[[Storage], list[RunSummary]]
    account_exists: Callable[[Storage], bool]
    list_pining: ListPining
    read_credentials: Callable[[Mapping[str, str], Path | None], LoadedCredentials] = _read_credentials
    http_status: Callable[[int], int | None] = http_status
    service_processes: Callable[[int | None, Path], ServiceProcesses | None] = service_processes
    open_files: Callable[[], int | None] = reachable_open_files
    free_bytes: Callable[[Path], int] = free_bytes
    platform: str = sys.platform
    root_helper: Callable[[], RootHelper] = RootHelper


class _Skip(Exception):  # noqa: N818 - a check's outcome, not an error
    """The check does not apply to this install; the message is the reason."""


Finding = tuple[CheckState, str, str | None]


class _Probe:
    """What the checks share, read once per doctor run: the lake, its settings, the run history, the service."""

    def __init__(self, ctx: DoctorContext) -> None:
        self.ctx = ctx

    def manifest(self) -> InstallManifest:
        manifest = self.ctx.manifest
        if manifest is None:
            raise _Skip("no install manifest: lakehouse init --lake <path> writes it")
        if manifest.kind != "local":
            raise _Skip("this install runs on HF: lakehouse doctor --hf checks it")
        return manifest

    @cached_property
    def storage(self) -> Storage:
        return self.ctx.open_storage()

    @cached_property
    def settings(self) -> Settings | None:
        """The saved config; None before its first save (no module and no schedule is set up yet)."""
        try:
            return ConfigStore(self.storage).load()[0]
        except FileNotFoundError:
            return None

    def pining_modules(self) -> list[ModuleConfig]:
        settings = self.settings
        return [] if settings is None else active_pining(settings)

    @cached_property
    def history(self) -> list[RunSummary]:
        return self.ctx.history(self.storage)

    @cached_property
    def current(self) -> CurrentPointer | None:
        try:
            return read_current(self.storage)
        except FileNotFoundError:  # an empty lake: no run has published a catalog yet
            return None

    def encrypted(self) -> bool | None:
        """Whether the lake is encrypted; None when that is not known (`lake.catalog` reports why)."""
        try:
            current = self.current
        except (LakehouseError, ValueError, OSError):
            return None
        return None if current is None else current.encrypted

    def credentials_env(self) -> dict[str, str]:
        """Doctor's environment, naming the credentials file that the install's tasks read (spec §7)."""
        named = self.manifest().credentials_file
        chosen = {name: value for name, value in self.ctx.env.items() if name != CREDENTIALS_FILE_ENV}
        return {**chosen, CREDENTIALS_FILE_ENV: named} if named else chosen

    def credentials_path(self) -> Path:
        named = self.manifest().credentials_file
        return Path(named) if named else default_credentials_path(self.ctx.env, platform=self.ctx.platform)

    def task_env(self) -> dict[str, str]:
        return task_child_environment(self.manifest(), self.ctx.env, platform=self.ctx.platform)

    @cached_property
    def service_status(self) -> ServiceStatus:
        return self.ctx.service_backend().status()

    @cached_property
    def processes(self) -> ServiceProcesses | None:
        status = self.service_status
        if not status.running:
            return None
        return self.ctx.service_processes(status.pid, hold_path(self.manifest()))


def _combine(findings: list[Finding], ok_detail: str) -> Finding:
    """One result from several findings: the worst state, every detail and every fix."""
    if not findings:
        return "ok", ok_detail, None
    state: CheckState = "fail" if any(found[0] == "fail" for found in findings) else "warn"
    fixes = [found[2] for found in findings if found[2]]
    return state, "; ".join(found[1] for found in findings), "; ".join(fixes) or None


def _release(manifest: InstallManifest) -> Path | None:
    link = Path(manifest.install_root) / CURRENT_LINK
    if not (link.is_symlink() or link.is_junction()):
        return None
    return resolve_release(link)


def _last_line(output: str) -> str:
    lines = [line.strip() for line in output.splitlines() if line.strip()]
    return lines[-1] if lines else "(no output)"


def _child_reason(output: str) -> str:
    """The reason a CLI child gives: the `message` of its last JSON line, else its last line."""
    last = _last_line(output)
    try:
        parsed = json.loads(last)
    except ValueError:
        return last
    message = cast("dict[str, object]", parsed).get("message") if isinstance(parsed, dict) else None
    return last if message is None else str(message)


def _newest_wrapper_delay(log: Path) -> float | None:
    """The pause of the newest wrapper line of the log when that line is a restart, else None."""
    try:
        with log.open("rb") as handle:
            handle.seek(max(0, log.stat().st_size - _LOG_TAIL_BYTES))
            tail = handle.read().decode("utf-8", errors="replace")
    except FileNotFoundError:
        return None
    for line in reversed(tail.splitlines()):
        if line.startswith(WRAPPER_LOG_PREFIX):
            return restart_delay(line)
    return None


# --- the checks, in the order of spec §10.2 ---------------------------------------------------------------------


def _install_code(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    redeploy = (
        "from a workstation: lakehouse deploy <host> --commit <commit>; a damaged release in use is switched away "
        "first (lakehouse deploy <host> --rollback, or a deploy of another commit) (deploy.md: Deploy a release)"
    )
    release = _release(manifest)
    if release is None:
        if manifest.build is None:
            raise _Skip(_NO_RELEASE)
        return "fail", f"{Path(manifest.install_root) / CURRENT_LINK} is no link to a release", redeploy
    stamp = read_stamp(release)
    if stamp is None:
        return "fail", f"{release} has no readable {BUILD_FILE}", redeploy
    if release_digest(release) != stamp.files_digest:
        return "fail", f"the files of {release} differ from its {BUILD_FILE}", redeploy
    if manifest.build != stamp.build_ref():
        return "fail", f"the install manifest names another build than {release / BUILD_FILE}", redeploy
    named = f"commit {stamp.commit[:12]}" if stamp.commit else "no commit has this v2 tree"
    return "ok", f"build {stamp.version}, v2 tree {stamp.tree[:12]}, {named}", None


def _install_venv(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    release = _release(manifest)
    if release is None:
        raise _Skip("no release: install.code reports it")
    uv = manifest.tools.get("uv")
    if uv is None:
        return "fail", "the install manifest names no uv", "lakehouse init --tool uv=<absolute path to uv>"
    try:
        child = probe.ctx.run_child([uv, "sync", "--locked", "--check"], probe.task_env(), release)
    except OSError as exc:
        fix = f"install uv 0.9.28 or later at {uv} (deploy.md: An install that runs unattended)"
        return "fail", f"cannot run {uv}: {exc}", fix
    if child.returncode == 0:
        return "ok", f"{release / '.venv'} matches uv.lock", None
    if "--check" in child.output and ("unexpected argument" in child.output or "unrecognized" in child.output):
        return "fail", f"{uv} has no --check option", f"update uv at {uv} to 0.9.28 or later ({uv} self update)"
    fix = f"cd {release} && {uv} sync --locked"
    return "fail", f"the virtual environment differs from uv.lock: {_last_line(child.output)}", fix


def _lake_roots(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    for name, path in (("lake", manifest.lake_root), ("restricted", manifest.restricted_root)):
        if not Path(path).is_dir():
            fix = f"mount the volume that holds {path}; if the lake moved, see deploy.md: Move a lake"
            return "fail", f"the {name} root {path} is not a folder (missing, or its volume is not mounted)", fix
    return "ok", f"{manifest.lake_root} and {manifest.restricted_root} are folders", None


def _lake_catalog(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    try:
        current = probe.current
    except (LakehouseError, ValueError, OSError) as exc:
        fix = "lakehouse verify, then lakehouse restore --to <a good version> (README.md: Other commands)"
        return "fail", f"CURRENT cannot be read: {exc}", fix
    if current is None:
        return "warn", "the lake has no catalog yet", "lakehouse run (the first run writes it)"
    env = probe.ctx.env
    resolved = resolve_roots(
        cli_lake=manifest.lake_root,
        cli_restricted=manifest.restricted_root,
        env=env,
        bootstrap_file=default_bootstrap_file(env),
    )
    try:
        check_roots(resolved.roots, current.storage_roots)
    except (LakehouseError, ValueError) as exc:
        fix = "lakehouse relocate --from <the old lake root> --to <the new lake root> (deploy.md: Move a lake)"
        return "fail", str(exc), fix
    try:
        check_encryption(recorded=current.encrypted, key_present=bool(env.get(ENCRYPTION_KEY_ENV)))
    except LakehouseError as exc:
        where = probe.credentials_path()
        if current.encrypted:
            return "fail", str(exc), f"add {ENCRYPTION_KEY_ENV} to {where}"
        return "fail", str(exc), f"remove {ENCRYPTION_KEY_ENV} from {where} and from the shell's environment"
    state = "encrypted, with its key" if current.encrypted else "not encrypted"
    return "ok", f"catalog version {current.seq}, roots match, {state}", None


def _secrets_file(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    path = probe.credentials_path()
    try:
        loaded = probe.ctx.read_credentials(probe.credentials_env(), Path(manifest.lake_root))
    except CredentialsError as exc:
        return "fail", str(exc), f"edit {path} in the form of deploy/credentials.example, then lakehouse doctor"
    names = loaded.names
    if probe.encrypted() and ENCRYPTION_KEY_ENV not in names:
        return "fail", f"the lake is encrypted and {path} holds no {ENCRYPTION_KEY_ENV}", f"add it to {path}"
    findings: list[Finding] = []
    if probe.pining_modules() and not names & _PINING_TOKENS:
        detail = "no pining token: the pining modules fall back to the documented public token"
        findings.append(("warn", detail, f"add {_PINING_OWNER} to {path}"))
    if manifest.service is not None and _SESSION_SECRET not in names:
        detail = f"no {_SESSION_SECRET}: each start of the web process signs the operator out"
        findings.append(("warn", detail, f"add {_SESSION_SECRET} to {path}"))
    for warning in loaded.warnings:
        findings.append(("warn", warning, f"move {path} to another volume where one exists, or accept it"))
    where = f"{path}: {len(names)} names" if loaded.path is not None else "no credentials file"
    return _combine(findings, f"{where}; every secret that the lake and the active modules need is there")


def _pining_listing(probe: _Probe) -> Finding:
    modules, settings = probe.pining_modules(), probe.settings
    if not modules or settings is None:
        raise _Skip("no pining module is active")
    counts: list[str] = []
    for module in modules:
        try:
            count = probe.ctx.list_pining(probe.storage, settings, module)
        except (LakehouseError, OSError, ValueError) as exc:
            where = probe.credentials_path() if probe.ctx.manifest is not None else "the credentials file"
            return "fail", f"{module.module_id}: {exc}", f"check {_PINING_OWNER} in {where} (the owner's pining token)"
        counts.append(f"{module.module_id}: {count} tournaments")
    return "ok", "; ".join(counts), None


def _launchd_could_not_start(status_backend: str, last_result: str | None) -> bool:
    return status_backend == "launchd" and last_result == _LAUNCHD_SETUP_FAILED


def _launchd_reason(label: str) -> str:
    """The fix of a job that launchd could not start: the command that shows launchd's own lines about it, which name
    the job's label (the denied file, for example its native log, holds the label too)."""
    command = f"/usr/bin/log show --last 1d --style compact --predicate 'eventMessage CONTAINS \"{label}\"'"
    return f"{command} shows launchd's reason"


def _schedule_task(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    if probe.settings is None:
        raise _Skip("the lake has no saved config, so no schedule")
    schedule = probe.settings.schedule
    if not schedule.enabled or schedule.cron is None:
        raise _Skip("the saved schedule is off")
    backend = probe.ctx.schedule_backend()
    system = manifest.mode == "system"
    drift = backend.drift(schedule.cron, system=system, env=task_environment(manifest), run_as=manifest.run_as)
    if drift.state != "current":
        differing = f": {', '.join(drift.differing)}" if drift.differing else ""
        return "fail", f"the OS task is {drift.state}{differing}", _install_fix(probe, "schedule")
    status = backend.status()
    last = last_result_text(status)
    if _launchd_could_not_start(status.backend, status.last_result):
        detail = "the last start failed (exit 78): launchd could not start the task (EX_CONFIG), so it wrote no log"
        return "fail", detail, _launchd_reason(TASK_NAME)
    if last.startswith("failed"):
        log = Path(manifest.log_dir) / SCHEDULE_LOG
        return "fail", f"the last start {last}", f"see {log}; lakehouse run --preflight names the step that fails"
    if status.next_run is None:
        return "warn", "the OS task has no next run", "lakehouse schedule status, then lakehouse schedule install"
    return "ok", f"current; last result {last}; next run {status.next_run.isoformat()}", None


def _service_web(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    if manifest.service is None:
        raise _Skip("no web service is installed (lakehouse service install)")
    backend = probe.ctx.service_backend()
    system = manifest.mode == "system"
    drift = backend.drift(system=system, env=service_environment(manifest), run_as=manifest.run_as)
    if drift.state != "current":
        differing = f": {', '.join(drift.differing)}" if drift.differing else ""
        return "fail", f"the OS service is {drift.state}{differing}", _install_fix(probe, "service")
    log = Path(manifest.log_dir) / WEB_LOG
    status = probe.service_status
    if not status.running:
        if _launchd_could_not_start(status.backend, status.last_result):
            detail = "the service does not run: launchd could not start it (last exit code 78, EX_CONFIG)"
            return "fail", detail, _launchd_reason(SERVICE_NAME)
        code = status.last_result
        known = f" (last exit code {code})" if code is not None and code.removeprefix("-").isdigit() else ""
        return "fail", f"the service does not run{known}", f"lakehouse service status; see {log}"
    answer = probe.ctx.http_status(manifest.app_port)
    if answer != 200:
        return "fail", f"GET /signin on 127.0.0.1:{manifest.app_port} gave {answer or 'no answer'}", f"see {log}"
    now, processes = probe.ctx.clock(), probe.processes
    loops: list[str] = []
    wrapper_young = processes is not None and now - processes.wrapper_started < _HEALTHY
    if (status.restarts or 0) >= _RESTART_LOOP and wrapper_young:
        loops.append(f"the OS manager started the wrapper {status.restarts} times, the last one less than 10 min ago")
    web_young = processes is None or processes.web_started is None or now - processes.web_started < _HEALTHY
    delay = _newest_wrapper_delay(log)
    if delay is not None and delay >= RESTART_BACKOFF_S[-1] and web_young:
        loops.append("the wrapper restarts the web process at its longest pause")
    if loops:
        native = backend.native_log_path(system=system, run_as=manifest.run_as)
        return "fail", "; ".join(loops), f"see {log}" + (f" and {native}" if native is not None else "")
    return "ok", f"current, runs (wrapper pid {status.pid}), GET /signin answers 200", None


def _schedule_preflight(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    if _release(manifest) is None:
        settings = probe.settings
        if settings is None or not settings.schedule.enabled:
            raise _Skip(_NO_RELEASE)
        fix = "from a workstation: lakehouse deploy <host> (deploy.md: deploy a release)"
        return "fail", f"the schedule starts {Path(manifest.install_root) / CURRENT_LINK}, and no release is there", fix
    python = resolve_release(install_python(Path(manifest.install_root), platform=probe.ctx.platform))
    argv = [str(python), SAFE_PATH, "-m", "lakehouse.cli", "run", "--preflight"]  # as the task starts it (O16)
    try:
        child = probe.ctx.run_child(argv, probe.task_env(), Path(manifest.install_root))
    except OSError as exc:
        return "fail", f"cannot start {python}: {exc}", "see install.code and install.venv"
    if child.returncode == 0:
        return "ok", "a run with the task's environment gets as far as the lease", None
    fix = (
        "lakehouse run --preflight with the task's environment names the step that fails "
        "(deploy.md: An install that runs unattended)"
    )
    return "fail", _child_reason(child.output), fix


def _lake_lease(probe: _Probe) -> Finding:
    unreadable = unreadable_generation(probe.storage)
    if unreadable is not None:
        wait = int((LEASE_TTL + TAKEOVER_GRACE).total_seconds() // 60)
        fix = (
            f"it frees itself within {wait} min; if it stays, look at {unreadable} in the lake "
            "(docs/adrs/ADR-007-single-writer-and-catalog-safety.md: the lease)"
        )
        return "warn", f"the newest lease generation {unreadable} cannot be read", fix
    holder = lease_holder(probe.storage, clock=probe.ctx.clock)
    if holder is None or not holder.live:
        return "ok", "no live lease", None
    since = holder.since.isoformat()
    if holder.kind == "deploy":
        return "ok", f"a deploy holds the lease ({holder.holder_id}) since {since}", None
    return "ok", f"run {holder.run_id} holds the lease ({holder.holder_id}) since {since}", None


# The fix of a last run with operations that met an interrupted file open (local-install spec §6.5). A warning is
# there for each operation that such an open made wait. It does not say how the operation ended, so the fix says it by
# how the run ended.

#: A run that ended ok lost nothing: an operation that fails, and a stop request, each end a run `failed`.
_INTERRUPTED_OK: Final = (
    "a run that ended ok needs no action for a few: each of these operations was good on a later try or waits for the "
    "next run"
)
#: A run that ended badly promises nothing: every try of the operation was interrupted, or the run stopped during the
#: wait, or the run failed for another reason.
_INTERRUPTED_BAD: Final = (
    "a run that ended badly can have left such an operation unfinished: the next run does that work again"
)
#: Why the check warns for a run that ended ok: a disk or an operating system that gets worse must show before it
#: fails a run.
_INTERRUPTED_SIGN: Final = (
    "a count that grows from run to run is a sign of a disk or an operating system that gets worse "
    "(troubleshooting.md: A file open that the operating system interrupted)"
)


def _runs_last(probe: _Probe) -> Finding:
    """The last scheduled and the last button run. A run that ended badly fails the check, with its reason: the
    history row's own, or the run's first error (the run service derives it, spec §6.4). A run with operations that
    met an interrupted file open warns, with their count (spec §6.5)."""
    ended = [run for run in probe.history if run.status != "running"]
    if not ended:
        raise _Skip("no run has ended yet")
    failed: list[str] = []
    met: list[str] = []
    advice: list[str] = []
    for trigger in ("schedule", "button"):
        last = next((run for run in ended if run.trigger == trigger), None)
        if last is None:
            continue
        bad = last.status in _RUN_ENDED_BADLY
        if bad:
            failed.append(f"the last {trigger} run {last.run_id} {last.status}: {last.reason or 'no reason kept'}")
        if last.interrupted:
            count = "1 operation" if last.interrupted == 1 else f"{last.interrupted} operations"
            met.append(f"{count} of the last {trigger} run {last.run_id} met an interrupted file open")
            said = _INTERRUPTED_BAD if bad else _INTERRUPTED_OK
            if said not in advice:
                advice.append(said)
    findings: list[Finding] = []
    if failed:
        logs = Path(probe.manifest().log_dir) if probe.ctx.manifest is not None else Path("<log folder>")
        fix = f"see {logs / SCHEDULE_LOG} or {logs / BUTTON_LOG}; lakehouse run --preflight names a step that fails"
        findings.append(("fail", "; ".join(failed), fix))
    if met:
        findings.append(("warn", "; ".join(met), "; ".join([*advice, _INTERRUPTED_SIGN])))
    return _combine(findings, f"the newest ended run {ended[0].run_id} ({ended[0].trigger}) ended {ended[0].status}")


def _runs_failures(probe: _Probe) -> Finding:
    records = list_failure_records(probe.storage)
    good = next((run.ended_at for run in probe.history if run.status == "ok" and run.ended_at is not None), None)
    if good is None:
        return "ok", f"{len(records)} failure records wait for the first good run", None
    old = [record for record in records if record.ended_at < good]
    if old:
        fix = "lakehouse run (each run folds them into the history); if they stay, see runs/failed/ in the lake"
        return "fail", f"{len(old)} failure records older than the last good run are not folded", fix
    return "ok", f"{len(records)} failure records, none older than the last good run", None


def _host_limits(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    findings: list[Finding] = []
    soft = probe.ctx.open_files()
    if soft is not None and soft < OPEN_FILES_MINIMUM:
        fix = (
            f"raise the open-file limit to {OPEN_FILES_MINIMUM} or more "
            "(deploy.md: Run-end file merge and the open-file limit)"
        )
        findings.append(("fail", f"a run reaches an open-file limit of {soft} only", fix))
    extensions = manifest.environment.get(EXTENSION_DIR_ENV)
    if extensions and not Path(extensions).is_dir():
        findings.append(
            ("warn", f"{extensions} is no folder", f"create {extensions}: DuckDB keeps its extensions there")
        )
    free = probe.ctx.free_bytes(Path(manifest.lake_root))
    if free < _MIN_FREE_BYTES:
        findings.append(("warn", f"{free / 2**30:.1f} GiB free on the lake's volume", "free space on that volume"))
    limit = "no open-file limit" if soft is None else f"open-file limit {soft}"
    return _combine(findings, f"{limit}; {free / 2**30:.0f} GiB free on the lake's volume")


def _account_operator(probe: _Probe) -> Finding:
    if probe.ctx.account_exists(probe.storage):
        return "ok", "the operator account exists", None
    return "fail", "no operator account", "lakehouse account create <name> (the operator signs in with it)"


def _service_secrets_age(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    if manifest.service is None:
        raise _Skip("no web service is installed")
    path = probe.credentials_path()
    if not path.is_file():
        raise _Skip("the install has no credentials file")
    processes = probe.processes
    if processes is None or processes.web_started is None:
        raise _Skip("no web process runs")
    changed = _utc(path.stat().st_mtime)
    if changed > processes.web_started:
        detail = f"{path} changed at {changed.isoformat()}, after the web process started"
        return "warn", f"{detail} at {processes.web_started.isoformat()}", "lakehouse service restart"
    return "ok", "the web process started after the last change of the credentials file", None


def _config_retired_keys(probe: _Probe) -> Finding:
    try:
        found = ConfigStore(probe.storage).retired_keys()
    except FileNotFoundError:
        raise _Skip("the lake has no saved config") from None
    if found:
        return "warn", f"retired keys: {', '.join(found)}", "lakehouse config prune (it saves the lake's config again)"
    return "ok", "no retired key", None


def _helper_mode(probe: _Probe, manifest: InstallManifest) -> bool:
    """A macOS system-mode install: the root helper loads its LaunchDaemons (owner decision O19)."""
    return probe.ctx.platform == "darwin" and manifest.mode == "system"


def _install_fix(probe: _Probe, what: Literal["schedule", "service"]) -> str:
    """The fix of a stale OS task or service: the install command, which on macOS system mode applies it through the
    root helper (O19) and elsewhere in system mode stages the files and prints the sudo commands."""
    manifest = probe.manifest()
    if _helper_mode(probe, manifest):
        return f"lakehouse {what} install (it applies the LaunchDaemon through the root helper)"
    if manifest.mode == "system":
        return f"lakehouse {what} install (in system mode it stages the files and prints the sudo commands)"
    return f"lakehouse {what} install"


def _root_helper(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    if not _helper_mode(probe, manifest):
        raise _Skip("the root helper is for a macOS system-mode install")
    account = (manifest.run_as or "").partition(":")[0]
    state = probe.ctx.root_helper().state(account)
    if state == "ok":
        return "ok", f"{HELPER_PATH} is this release's; sudo allows it for {account} (NOSETENV, !env_keep)", None
    return "fail", STATE_TEXT[state], setup_hint(None)


def _service_hold(probe: _Probe) -> Finding:
    manifest = probe.manifest()
    hold = hold_path(manifest)
    record = read_hold(hold)
    if record is None:
        return "ok", "no hold file", None
    holder = lease_holder(probe.storage, clock=probe.ctx.clock)
    if holder is not None and holder.live and holder.kind == "deploy":
        return "ok", f"a deploy holds the service ({record.holder})", None
    age = probe.ctx.clock() - _utc(hold.stat().st_mtime)
    if age < _HOLD_GRACE:
        return "ok", f"a hold of {record.holder or 'an unknown holder'} is in progress", None
    detail = f"a hold file of {record.holder or 'an unknown holder'} since {record.since or 'an unknown time'} is left"
    return "fail", detail, f"when no deploy or restart runs (lakehouse service status), remove {hold}"


def _delegate_config(probe: _Probe) -> Finding:
    """Delegation spec D19: the mode, the settings and the presence of the two secret names agree. The saved config
    refuses `delegate.mode: hf` with no namespace or no bucket at its load, so the check reads the names only. A
    credentials file that does not load is the finding of `secrets.file`."""
    settings = probe.settings
    if settings is None:
        raise _Skip("the lake has no saved config")
    config = settings.delegate
    if config.mode == "off":
        return "ok", "delegate.mode is off: this install computes each match itself, and it needs no token", None
    path = probe.credentials_path()
    try:
        loaded = probe.ctx.read_credentials(probe.credentials_env(), Path(probe.manifest().lake_root))
    except CredentialsError:
        raise _Skip("the credentials file does not load: secrets.file reports it, with its fix") from None
    missing = [name for name in (LAUNCH_TOKEN_NAME, STAGING_TOKEN_NAME) if name not in loaded.names]
    if missing:
        detail = (
            f"delegate.mode is hf, and the credentials file holds no {' and no '.join(missing)}: each fan-out ends "
            "with delegate_unavailable, and the run computes each match itself"
        )
        fix = f"add {' and '.join(missing)} to {path} in the form of deploy/credentials.example, then lakehouse doctor"
        return "fail", detail, fix
    held = f"{LAUNCH_TOKEN_NAME} and {STAGING_TOKEN_NAME}"
    return (
        "ok",
        f"delegate.mode is hf with the staging bucket {config.hf.bucket_id}; the credentials file holds {held}",
        None,
    )


class _Check(NamedTuple):
    id: str
    proves: str
    run: Callable[[_Probe], Finding]


CHECKS: Final[tuple[_Check, ...]] = (
    _Check("install.code", "the release is the build that its stamp and the manifest name", _install_code),
    _Check("install.venv", "the release's virtual environment matches uv.lock", _install_venv),
    _Check("lake.roots", "the lake and the restricted roots are folders (the volume is mounted)", _lake_roots),
    _Check("lake.catalog", "CURRENT reads, its roots match, and the encryption matches the key", _lake_catalog),
    _Check("secrets.file", "the credentials file passes its checks and holds the needed secrets", _secrets_file),
    _Check("pining.listing", "the pining token lists each active pining module", _pining_listing),
    _Check("schedule.task", "the OS task is current, its last start ended ok, its next run is known", _schedule_task),
    _Check("service.web", "the web service is current, runs, answers /signin, and does not loop", _service_web),
    _Check("schedule.preflight", "a run with the task's environment gets as far as the lease", _schedule_preflight),
    _Check("lake.lease", "no lease is live, or a run or a deploy holds it", _lake_lease),
    _Check(
        "runs.last",
        "the last scheduled and the last button run ended ok, with no warning of an interrupted file open",
        _runs_last,
    ),
    _Check("runs.failures", "no failure record older than the last good run waits", _runs_failures),
    _Check("host.limits", "the open-file limit, the DuckDB extension folder and the free space", _host_limits),
    _Check("account.operator", "the operator account exists", _account_operator),
    _Check("service.secrets_age", "the web process started after the credentials file changed", _service_secrets_age),
    _Check("config.retired_keys", "the saved config holds no retired key", _config_retired_keys),
    _Check("service.hold", "no hold file is left without a deploy or a restart in progress", _service_hold),
    _Check(
        "root.helper",
        "macOS system mode: the root helper is this release's, root-only, and sudo allows it",
        _root_helper,
    ),
    _Check(
        "delegate.config",
        "the mode of the compute delegation and the two token names of the credentials file agree",
        _delegate_config,
    ),
)
CHECK_IDS: Final = tuple(check.id for check in CHECKS)


def _one(check: _Check, probe: _Probe, masker: Masker) -> CheckResult:
    try:
        state, detail, fix = check.run(probe)
    except _Skip as skip:
        state, detail, fix = "skip", str(skip), None
    except Exception as exc:  # noqa: BLE001 - a broken check is reported as failed and never hides the others
        state, detail = "fail", f"{type(exc).__name__}: {exc}"
        fix = "fix what the checks before it report, then lakehouse doctor again"
    return CheckResult(
        check.id,
        check.proves,
        state,
        masker.mask_text(detail),
        None if fix is None else masker.mask_text(fix),
    )


def run_check(check_id: str, ctx: DoctorContext) -> CheckResult:
    """One check, alone."""
    [check] = [check for check in CHECKS if check.id == check_id]
    return _one(check, _Probe(ctx), Masker(secret_values(ctx.env)))


def run_local_checks(ctx: DoctorContext) -> list[CheckResult]:
    """Every local check, in the order of spec §10.2, with one shared read of the lake."""
    probe, masker = _Probe(ctx), Masker(secret_values(ctx.env))
    return [_one(check, probe, masker) for check in CHECKS]


_MARKS: Final[Mapping[str, str]] = {"ok": "ok", "warn": "WARN", "fail": "FAIL", "skip": "skip"}


def doctor_table(results: Sequence[CheckResult]) -> str:
    """The readable form of the results: per check its result, its id and what it proves; under it the detail and,
    for `warn` and `fail`, the fix; at the end the counts and what the exit code will be."""
    width = max((len(result.id) for result in results), default=0)
    indent = " " * (6 + width + 2)
    lines: list[str] = []
    for result in results:
        lines.append(f"{_MARKS[result.result]:<4}  {result.id:<{width}}  {result.proves}")
        lines.append(f"{indent}{result.detail}")
        if result.fix:
            lines.append(f"{indent}fix: {result.fix}")
    counts = {state: sum(result.result == state for result in results) for state in _MARKS}
    failed = counts["fail"]
    lines.append(
        f"{len(results)} checks: {counts['ok']} ok, {counts['warn']} warned, {failed} failed, {counts['skip']} skipped;"
        f" exit {1 if failed else 0} ({'a check failed' if failed else 'no check failed'})"
    )
    return "\n".join(lines) + "\n"
