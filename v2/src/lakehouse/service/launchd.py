"""The web service under launchd (local-install spec §8).

User mode is a LaunchAgent (`gui/<uid>`, starts at log-in); system mode a LaunchDaemon (`system`, starts at boot) that
runs as the operator and that the root helper loads (§7, owner decision O19). `KeepAlive` is
`{SuccessfulExit = false}`: launchd starts the wrapper again when it dies, never after its normal exit (a stop that the
wrapper passed on to the web process). `AbandonProcessGroup` stays false, so launchd kills the job's process group, the
web process included, when the wrapper dies. The native capture holds the wrapper's own failure before its log opens.
"""

from __future__ import annotations

import os
import plistlib
import re
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from lakehouse.limits import OPEN_FILES_TARGET
from lakehouse.schedule.base import (
    Drift,
    account_home,
    check_env,
    check_run_as,
    compare_files,
    make_native_log_folder,
    native_log_file,
    read_installed,
    real_home,
    resolve_tool,
)
from lakehouse.schedule.launchctl import wait_unloaded
from lakehouse.schedule.roothelper import (
    CURRENT_TEXT,
    RootHelper,
    SystemApply,
    apply_with_helper,
    real_account,
    remove_with_helper,
)
from lakehouse.service.base import SERVICE_NAME, SERVICE_STOP_SECONDS, ServiceStatus
from lakehouse.wrapper.logsink import NATIVE_LOG_ENV

__all__ = ["SERVICE_STOP_SECONDS", "LaunchdService", "render_service_plist"]

_STATE: Final = re.compile(r"^\s*state = (\S+)", re.MULTILINE)
_PID: Final = re.compile(r"^\s*pid = (\d+)", re.MULTILINE)
_RUNS: Final = re.compile(r"^\s*runs = (\d+)", re.MULTILINE)
# The number only: `launchctl print` names a sysexits code (`last exit code = 78: EX_CONFIG`, owner decision O15).
_LAST_EXIT: Final = re.compile(r"last exit code = (\(never exited\)|-?\d+)")
Runner = Callable[..., subprocess.CompletedProcess[str]]


def render_service_plist(
    *,
    label: str,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    native_log: Path | None,
    working_dir: Path | None = None,
) -> bytes:
    """The plist. With `working_dir`, launchd starts the wrapper in that folder instead of `/`; the web process and its
    Run-button runs inherit it (owner decision O16)."""
    checked = check_env(env)
    document: dict[str, Any] = {
        "Label": label,
        "ProgramArguments": list(command),
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "ProcessType": "Standard",
        "ExitTimeOut": SERVICE_STOP_SECONDS,
        "SoftResourceLimits": {"NumberOfFiles": OPEN_FILES_TARGET},
    }
    if native_log is not None:
        document["StandardOutPath"] = document["StandardErrorPath"] = str(native_log)
        checked = {**checked, NATIVE_LOG_ENV: str(native_log)}
    if checked:
        document["EnvironmentVariables"] = checked
    if working_dir is not None:
        document["WorkingDirectory"] = str(working_dir)
    if system:
        user, _, group = (check_run_as(run_as, system=True) or "").partition(":")
        document["UserName"], document["GroupName"] = user, group or "staff"
    return plistlib.dumps(document, sort_keys=True)


def _keyed(_name: str, data: bytes) -> dict[str, Any]:
    loaded: dict[str, Any] = plistlib.loads(data)
    return loaded


class LaunchdService:
    """The web service's LaunchAgent or LaunchDaemon, through `launchctl` (never a shell)."""

    def __init__(
        self,
        *,
        name: str = SERVICE_NAME,
        command: Sequence[str],
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        home: Path | None = None,
        system_dir: Path = Path("/Library/LaunchDaemons"),
        uid: int | None = None,
        native_log: bool = False,
        home_of: Callable[[str], Path] = account_home,
        working_dir: Path | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._name = name
        self._command = list(command)
        self._run = run
        self._tool = tool
        self._home = home if home is not None else real_home()
        self._system_dir = system_dir
        getuid: Callable[[], int] | None = getattr(os, "getuid", None)
        self._uid = uid if uid is not None else (getuid() if getuid is not None else 0)
        self._native_log = native_log
        self._home_of = home_of
        self._working_dir = working_dir
        self._sleep = sleep
        self._clock = clock

    def _place(self, system: bool) -> tuple[Path, str]:
        if system:
            return self._system_dir / f"{self._name}.plist", "system"
        return self._home / "Library" / "LaunchAgents" / f"{self._name}.plist", f"gui/{self._uid}"

    def _native_home(self, system: bool, run_as: str | None) -> Path:
        """The home folder of the account that the service runs as: the run-as account's in system mode, this
        backend's in user mode."""
        if not system:
            return self._home
        return self._home_of((check_run_as(run_as, system=True) or "").partition(":")[0])

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        """launchd's native capture of the service, on the internal disk (local-install spec §5, owner decision O15), or
        None when it keeps none."""
        if not self._native_log:
            return None
        return native_log_file(self._name, home=self._native_home(system, run_as))

    def _make_native_folder(self, *, system: bool, run_as: str | None) -> None:
        """Make the native capture's folder as this account, before launchd loads the service (O15)."""
        native = self.native_log_path(system=system, run_as=run_as)
        if native is not None:
            account = (run_as or "").partition(":")[0] if system else real_account()
            make_native_log_folder(native, home=self._native_home(system, run_as), account=account)

    def service_target(self, *, system: bool = False) -> str:
        """The service's launchctl target, `<domain>/<label>` (`launchctl kill SIGTERM <target>` is a normal stop)."""
        return f"{self._place(system)[1]}/{self._name}"

    def _launchctl(self, *args: str, check: bool) -> subprocess.CompletedProcess[str]:
        return self._run([self._tool("launchctl"), *args], shell=False, check=check, capture_output=True, text=True)

    def render(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        plist = render_service_plist(
            label=self._name,
            command=self._command,
            env=env,
            system=system,
            run_as=run_as,
            native_log=self.native_log_path(system=system, run_as=run_as),
            working_dir=self._working_dir,
        )
        return {f"{self._name}.plist": plist}

    def install_user(self, *, env: Mapping[str, str]) -> None:
        [plist] = self.render(system=False, env=env).values()  # a refused secret writes nothing
        self._make_native_folder(system=False, run_as=None)  # launchd creates the file but not its folder (O15)
        path, domain = self._place(False)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(plist)
        path.chmod(0o644)
        self._launchctl("bootout", domain, str(path), check=False)  # a service that is not loaded: nothing to stop
        wait_unloaded(
            lambda: self._launchctl("print", f"{domain}/{self._name}", check=False).returncode == 0,
            stop_seconds=SERVICE_STOP_SECONDS,
            sleep=self._sleep,
            clock=self._clock,
        )  # bootout returns before launchd removes the service; a bootstrap before that fails (Task 26)
        self._launchctl("bootstrap", domain, str(path), check=True)

    def apply_system(self, *, env: Mapping[str, str], run_as: str | None, helper: RootHelper) -> SystemApply:
        """Put the LaunchDaemon in force through the root helper (spec §7, owner decision O19): nothing when the
        installed plist is the rendered one and launchd holds the service; else the helper loads the rendered plist.
        The native capture's folder is made first, as the operator (the run-as account), never by a root step (O12,
        O15)."""
        [(name, plist)] = self.render(system=True, env=env, run_as=run_as).items()
        installed = {name: read_installed(self._system_dir / name)}
        if compare_files(installed, {name: plist}, _keyed).state == "current":
            if self._launchctl("print", f"system/{self._name}", check=False).returncode == 0:
                return SystemApply("current", CURRENT_TEXT)
        self._make_native_folder(system=True, run_as=run_as)
        account = (check_run_as(run_as, system=True) or "").partition(":")[0]
        return apply_with_helper(helper, self._name, plist, None, account=account)

    def remove_system(self, helper: RootHelper) -> SystemApply:
        """Remove the LaunchDaemon through the root helper; nothing when no plist is installed and launchd holds no
        service."""
        installed = (self._system_dir / f"{self._name}.plist").exists()
        if not installed and self._launchctl("print", f"system/{self._name}", check=False).returncode != 0:
            return SystemApply("current", "no LaunchDaemon is installed and launchd holds no job: nothing to do")
        return remove_with_helper(helper, self._name)

    def uninstall(self) -> None:
        """Remove the user-mode service (a system-mode one goes through `remove_system`)."""
        path, domain = self._place(False)
        if path.exists():
            self._launchctl("bootout", domain, str(path), check=False)
            path.unlink()

    def status(self) -> ServiceStatus:
        for system in (False, True):
            path, domain = self._place(system)
            if not path.exists():
                continue
            shown = self._launchctl("print", f"{domain}/{self._name}", check=False)
            if shown.returncode != 0:
                return ServiceStatus("launchd", True, False, None, None, None)
            state, pid = _STATE.search(shown.stdout), _PID.search(shown.stdout)
            runs, last = _RUNS.search(shown.stdout), _LAST_EXIT.search(shown.stdout)
            running = state is not None and state.group(1) == "running"
            return ServiceStatus(
                "launchd",
                True,
                running,
                int(pid.group(1)) if running and pid else None,
                last.group(1) if last else None,
                max(int(runs.group(1)) - 1, 0) if runs else None,
            )
        return ServiceStatus("launchd", False, False, None, None, None)

    def drift(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(system=system, env=env, run_as=run_as)
        folder = self._place(system)[0].parent
        return compare_files({name: read_installed(folder / name) for name in rendered}, rendered, _keyed)
