"""The web service's shared parts (local-install spec §8).

The service's command is `<install root>/current/.venv/bin/python -P -m lakehouse.mask --log <logs>/web.log
--keep-alive --hold-file <install root>/run/web.hold -- python -P -m lakehouse.web`, started in the install root
(owner decision O16). Two layers of restart: the wrapper restarts the web process after an abnormal end
(wrapper/supervise.py), and the OS manager restarts the wrapper when it dies (launchd `KeepAlive {SuccessfulExit =
false}`, systemd `Restart=on-failure`, Task Scheduler's restart settings). The web process dies with its wrapper (the
process group, the control group, the job object). Its environment is the install's task environment with the app's
port and LAN origins, from the install manifest.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Protocol, runtime_checkable

from lakehouse.install.manifest import InstallManifest
from lakehouse.install.taskenv import task_command, task_environment
from lakehouse.schedule.base import Drift, PrivilegedSteps
from lakehouse.schedule.roothelper import RootHelper, SystemApply
from lakehouse.wrapper.release import CHILD_PYTHON, SAFE_PATH

__all__ = [
    "APP_ORIGINS_ENV",
    "APP_PORT_ENV",
    "SERVICE_NAME",
    "SERVICE_STOP_SECONDS",
    "WEB_CHILD",
    "WEB_LOG",
    "HelperService",
    "ServiceBackend",
    "ServiceStatus",
    "StagedService",
    "hold_path",
    "service_command",
    "service_environment",
    "service_for_host",
]

SERVICE_NAME: Final = "lakehouse-v2-web"
WEB_CHILD: Final = (CHILD_PYTHON, SAFE_PATH, "-m", "lakehouse.web")  # -P: no working folder on sys.path (O16)
WEB_LOG: Final = "web.log"
# SIGTERM to SIGKILL for the OS manager's stop: the wrapper passes SIGTERM on, and the web process ends in seconds.
SERVICE_STOP_SECONDS: Final = 60
APP_PORT_ENV: Final = "APP_PORT"
APP_ORIGINS_ENV: Final = "LAKEHOUSE_APP_ORIGINS"


@dataclass(frozen=True)
class ServiceStatus:
    """The service as its OS manager sees it. `pid` is the wrapper's; `restarts` counts the OS manager's restarts of
    the wrapper (None when the manager keeps no count)."""

    backend: str
    installed: bool
    running: bool
    pid: int | None
    last_result: str | None
    restarts: int | None


class ServiceBackend(Protocol):
    def render(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]: ...

    def install_user(self, *, env: Mapping[str, str]) -> None: ...

    def uninstall(self) -> None: ...

    def status(self) -> ServiceStatus: ...

    def drift(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift: ...

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        """The OS manager's own capture of the wrapper's output, as a file: launchd's (spec §5, owner decision O15).
        None for systemd, whose journal keeps it, and for Task Scheduler, which keeps none."""
        ...


@runtime_checkable
class StagedService(ServiceBackend, Protocol):
    """System mode through printed root steps (local-install spec §7, §8): systemd and Task Scheduler."""

    def stage_system(self, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps: ...

    def system_removal(self) -> tuple[str, ...]: ...


@runtime_checkable
class HelperService(ServiceBackend, Protocol):
    """System mode through the root helper of macOS (local-install spec §7, §8, owner decision O19)."""

    def apply_system(self, *, env: Mapping[str, str], run_as: str | None, helper: RootHelper) -> SystemApply: ...

    def remove_system(self, helper: RootHelper) -> SystemApply: ...


def hold_path(manifest: InstallManifest) -> Path:
    """The service's hold file (`lakehouse service restart`, a deploy's switch)."""
    return Path(manifest.install_root) / "run" / "web.hold"


def service_command(manifest: InstallManifest, *, platform: str | None = None) -> list[str]:
    return task_command(
        manifest, log_name=WEB_LOG, child=WEB_CHILD, keep_alive=True, hold_file=hold_path(manifest), platform=platform
    )


def service_environment(manifest: InstallManifest) -> dict[str, str]:
    """The install's task environment with the web app's port and LAN origins (spec §8)."""
    env = task_environment(manifest)
    env[APP_PORT_ENV] = str(manifest.app_port)
    if manifest.app_origins:
        env[APP_ORIGINS_ENV] = ",".join(manifest.app_origins)
    return env


def service_for_host(
    *,
    command: Sequence[str],
    native_log: bool = False,
    platform: str | None = None,
    has_systemd: bool | None = None,
    working_dir: Path | None = None,
) -> ServiceBackend:
    """The OS manager of this host. cron cannot keep a process running, so a host without systemd has none.
    `native_log` turns on launchd's capture of the wrapper's own output, in the run-as account's home (§5, O15).
    `working_dir` is the folder that the manager starts the wrapper in (the install root, O16); the web process and
    its Run-button runs inherit it. None leaves the manager's own: `/` (launchd), `C:\\Windows\\System32` (Task
    Scheduler)."""
    chosen = platform if platform is not None else sys.platform
    if chosen == "win32":
        from lakehouse.service.windows import WindowsService

        return WindowsService(command=command, working_dir=working_dir)
    if chosen == "darwin":
        from lakehouse.service.launchd import LaunchdService

        return LaunchdService(command=command, native_log=native_log, working_dir=working_dir)
    if has_systemd if has_systemd is not None else Path("/run/systemd/system").is_dir():
        from lakehouse.service.systemd import SystemdService

        return SystemdService(command=command, working_dir=working_dir)
    raise ValueError("the web service needs launchd, systemd or Task Scheduler: this host has none of them")
