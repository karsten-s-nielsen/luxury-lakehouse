"""The web service under systemd (local-install spec §8).

User mode is a user unit (`systemctl --user`, starts with the user's manager); system mode a system unit that runs as
the operator and that the owner puts in place with the printed `sudo` commands (§7). `Restart=on-failure` starts the
wrapper again when it dies, never after a normal stop; `KillMode=control-group` ends the web process with it.
"""

from __future__ import annotations

import shlex
import subprocess
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Final

from lakehouse.limits import OPEN_FILES_TARGET
from lakehouse.schedule.base import (
    Drift,
    PrivilegedSteps,
    check_env,
    check_run_as,
    command_line,
    compare_files,
    file_digest,
    read_installed,
    real_home,
    resolve_tool,
    stage_files,
    unit_keys,
    verified_root_copy,
)
from lakehouse.schedule.systemd import HARD_OPEN_FILES, environment_line, working_directory_lines
from lakehouse.service.base import SERVICE_NAME, SERVICE_STOP_SECONDS, ServiceStatus

__all__ = ["SystemdService", "render_service_unit"]

# The wait before systemd starts a wrapper that died; the wrapper itself restarts the web process at once.
RESTART_SECONDS: Final = 5
Runner = Callable[..., subprocess.CompletedProcess[str]]


def render_service_unit(
    *,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    working_dir: Path | None = None,
) -> str:
    """The web service's unit. With `working_dir`, systemd starts the wrapper in that folder; the web process and its
    Run-button runs inherit it (owner decision O16)."""
    checked = check_env(env)
    lines = [
        "[Unit]",
        "Description=lakehouse v2 web app",
        "Wants=network-online.target",
        "After=network-online.target",
        "",
        "[Service]",
        "Type=simple",
        f"ExecStart={command_line(command)}",
        *working_directory_lines(working_dir),
        "Restart=on-failure",
        f"RestartSec={RESTART_SECONDS}",
        "KillMode=control-group",
        f"TimeoutStopSec={SERVICE_STOP_SECONDS}",
        f"LimitNOFILE={OPEN_FILES_TARGET}:{HARD_OPEN_FILES}",
        *(environment_line(key, value) for key, value in checked.items()),
    ]
    if system:
        user, _, group = (check_run_as(run_as, system=True) or "").partition(":")
        lines += [f"User={user}", f"Group={group or user}"]
    lines += ["", "[Install]", f"WantedBy={'multi-user.target' if system else 'default.target'}"]
    return "\n".join(lines) + "\n"


class SystemdService:
    """The web service's unit, through `systemctl` (never a shell)."""

    def __init__(
        self,
        *,
        name: str = SERVICE_NAME,
        command: Sequence[str],
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        home: Path | None = None,
        system_dir: Path = Path("/etc/systemd/system"),
        working_dir: Path | None = None,
    ) -> None:
        self._name = name
        self._command = list(command)
        self._run = run
        self._tool = tool
        self._home = home if home is not None else real_home()
        self._system_dir = system_dir
        self._working_dir = working_dir

    @property
    def unit(self) -> str:
        """The unit's name (`systemctl --user stop <unit>` is a normal stop)."""
        return self._unit

    @property
    def _unit(self) -> str:
        return f"{self._name}.service"

    def _folder(self, system: bool) -> Path:
        return self._system_dir if system else self._home / ".config" / "systemd" / "user"

    def _systemctl(self, *args: str, system: bool, check: bool) -> subprocess.CompletedProcess[str]:
        base = [self._tool("systemctl")] if system else [self._tool("systemctl"), "--user"]
        return self._run([*base, *args], shell=False, check=check, capture_output=True, text=True)

    def render(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        unit = render_service_unit(
            command=self._command, env=env, system=system, run_as=run_as, working_dir=self._working_dir
        )
        return {self._unit: unit.encode("utf-8")}

    def install_user(self, *, env: Mapping[str, str]) -> None:
        [unit] = self.render(system=False, env=env).values()  # a refused secret writes nothing
        folder = self._folder(False)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / self._unit).write_bytes(unit)
        self._systemctl("daemon-reload", system=False, check=True)
        self._systemctl("enable", "--now", self._unit, system=False, check=True)

    def stage_system(self, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        rendered = self.render(system=True, env=env, run_as=run_as)
        files = stage_files(folder, rendered)
        # root installs the unit from a checked copy, never the staged file that the operator can still change (O12)
        installs = tuple(
            verified_root_copy(
                folder / name, self._system_dir / name, digest=file_digest(data), group="root", sha256="sha256sum"
            )
            for name, data in rendered.items()
        )
        commands = (*installs, "sudo systemctl daemon-reload", f"sudo systemctl enable --now {self._unit}")
        return PrivilegedSteps(files, commands)

    def system_removal(self) -> tuple[str, ...]:
        target = shlex.quote(str(self._system_dir / self._unit))
        return (f"sudo systemctl disable --now {self._unit}", f"sudo rm -f {target}", "sudo systemctl daemon-reload")

    def uninstall(self) -> None:
        """Remove the user-mode service (a system-mode one needs `system_removal`'s commands)."""
        path = self._folder(False) / self._unit
        if path.exists():
            self._systemctl("disable", "--now", self._unit, system=False, check=False)
            path.unlink()
            self._systemctl("daemon-reload", system=False, check=False)

    def status(self) -> ServiceStatus:
        for system in (False, True):
            if not (self._folder(system) / self._unit).exists():
                continue
            shown = self._systemctl(
                "show", self._unit, "-p", "ActiveState", "-p", "MainPID", "-p", "NRestarts", "-p", "Result",
                system=system, check=False,
            )  # fmt: skip
            values: dict[str, str] = {}
            for line in shown.stdout.splitlines():
                key, sep, value = line.partition("=")
                if sep:
                    values[key] = value
            running = values.get("ActiveState") == "active"
            pid = int(values.get("MainPID", "0") or "0")
            restarts = values.get("NRestarts", "")
            return ServiceStatus(
                "systemd",
                True,
                running,
                pid if running and pid else None,
                values.get("Result") or None,
                int(restarts) if restarts.isdigit() else None,
            )
        return ServiceStatus("systemd", False, False, None, None, None)

    def drift(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(system=system, env=env, run_as=run_as)
        folder = self._folder(system)
        return compare_files(
            {name: read_installed(folder / name) for name in rendered}, rendered, lambda _name, data: unit_keys(data)
        )

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        """None: systemd's journal keeps the wrapper's own output (spec §5)."""
        return None
