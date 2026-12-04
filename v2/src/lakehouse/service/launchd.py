"""The web service under launchd (local-install spec §8).

User mode is a LaunchAgent (`gui/<uid>`, starts at log-in); system mode a LaunchDaemon (`system`, starts at boot) that
runs as the operator and that the owner puts in place with the printed `sudo` commands (§7). `KeepAlive` is
`{SuccessfulExit = false}`: launchd starts the wrapper again when it dies, never after its normal exit (a stop that the
wrapper passed on to the web process). `AbandonProcessGroup` stays false, so launchd kills the job's process group, the
web process included, when the wrapper dies. The native capture holds the wrapper's own failure before its log opens.
"""

from __future__ import annotations

import os
import plistlib
import re
import shlex
import subprocess
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Final

from lakehouse.limits import OPEN_FILES_TARGET
from lakehouse.schedule.base import (
    Drift,
    PrivilegedSteps,
    check_env,
    check_run_as,
    compare_files,
    file_digest,
    read_installed,
    resolve_tool,
    stage_files,
    verified_root_copy,
)
from lakehouse.service.base import SERVICE_NAME, SERVICE_STOP_SECONDS, ServiceStatus
from lakehouse.wrapper.logsink import NATIVE_LOG_ENV

__all__ = ["SERVICE_STOP_SECONDS", "LaunchdService", "render_service_plist"]

_STATE: Final = re.compile(r"^\s*state = (\S+)", re.MULTILINE)
_PID: Final = re.compile(r"^\s*pid = (\d+)", re.MULTILINE)
_RUNS: Final = re.compile(r"^\s*runs = (\d+)", re.MULTILINE)
_LAST_EXIT: Final = re.compile(r"last exit code = (\S+)")
Runner = Callable[..., subprocess.CompletedProcess[str]]


def render_service_plist(
    *,
    label: str,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    native_log: Path | None,
) -> bytes:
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
        native_log: Path | None = None,
    ) -> None:
        self._name = name
        self._command = list(command)
        self._run = run
        self._tool = tool
        self._home = home if home is not None else Path.home()
        self._system_dir = system_dir
        getuid: Callable[[], int] | None = getattr(os, "getuid", None)
        self._uid = uid if uid is not None else (getuid() if getuid is not None else 0)
        self._native_log = native_log

    def _place(self, system: bool) -> tuple[Path, str]:
        if system:
            return self._system_dir / f"{self._name}.plist", "system"
        return self._home / "Library" / "LaunchAgents" / f"{self._name}.plist", f"gui/{self._uid}"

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
            native_log=self._native_log,
        )
        return {f"{self._name}.plist": plist}

    def install_user(self, *, env: Mapping[str, str]) -> None:
        [plist] = self.render(system=False, env=env).values()  # a refused secret writes nothing
        path, domain = self._place(False)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(plist)
        path.chmod(0o644)
        self._launchctl("bootout", domain, str(path), check=False)  # a service that is not loaded: nothing to stop
        self._launchctl("bootstrap", domain, str(path), check=True)

    def stage_system(self, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        rendered = self.render(system=True, env=env, run_as=run_as)
        files = stage_files(folder, rendered)
        target = shlex.quote(str(self._system_dir / f"{self._name}.plist"))
        # root installs the plist from a checked copy, never the staged file that the operator can still change (O12)
        installs = tuple(
            verified_root_copy(
                folder / name, self._system_dir / name, digest=file_digest(data), group="wheel", sha256="shasum -a 256"
            )
            for name, data in rendered.items()
        )
        commands = (
            *installs,
            f"sudo launchctl bootout system/{self._name} || true",
            f"sudo launchctl bootstrap system {target}",
        )
        return PrivilegedSteps(files, commands)

    def system_removal(self) -> tuple[str, ...]:
        target = shlex.quote(str(self._system_dir / f"{self._name}.plist"))
        return (f"sudo launchctl bootout system/{self._name} || true", f"sudo rm -f {target}")

    def uninstall(self) -> None:
        """Remove the user-mode service (a system-mode one needs `system_removal`'s commands)."""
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
