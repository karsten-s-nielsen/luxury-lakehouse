"""cron on Linux without systemd (spec §17.5, §18; plan Task 24).

User mode keeps one line, marked `# <name>`, in the user's crontab (`crontab -l` / `crontab -`); the other lines stay.
System mode writes `/etc/cron.d/<name>` with the operator as the user field, never root (§20). cron does not replay a
run it missed while the machine was off (§17.5). The command runs through `env` with the non-secret variables.
"""

from __future__ import annotations

import shlex
import subprocess
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Final

from lakehouse.schedule.base import (
    TASK_NAME,
    Drift,
    PrivilegedSteps,
    ScheduleStatus,
    check_env,
    check_run_as,
    command_line,
    compare_files,
    default_command,
    file_digest,
    next_run,
    parse_cron,
    read_installed,
    resolve_tool,
    stage_files,
    verified_root_copy,
)

# The rendered name of a user-mode task: one marked line of the user's crontab, not a file.
CRONTAB: Final = "crontab"


def _line_keys(_name: str, data: bytes) -> dict[str, object]:
    """The task's lines (comments aside): what cron runs."""
    lines = [line for line in data.decode("utf-8").splitlines() if line.strip() and not line.startswith("# ")]
    return {"line": "\n".join(lines)}


__all__ = ["CronBackend", "render_cron_file", "render_cron_line"]

Runner = Callable[..., subprocess.CompletedProcess[str]]


def _job(command: Sequence[str], env: Mapping[str, str]) -> str:
    checked = check_env(env)
    pairs = [f"{key}={value}" for key, value in checked.items()]
    text = command_line(["env", *pairs, *command]) if pairs else command_line(command)
    return text.replace("%", "\\%")  # cron reads an unescaped % as a line break


def render_cron_line(cron: str, *, name: str, command: Sequence[str], env: Mapping[str, str]) -> str:
    spec = parse_cron(cron)
    return f"{spec.text} {_job(command, env)} # {name}"


def render_cron_file(
    cron: str, *, name: str, command: Sequence[str], env: Mapping[str, str], run_as: str | None
) -> str:
    spec = parse_cron(cron)
    user = (check_run_as(run_as, system=True) or "").partition(":")[0]
    return (
        f"# {name}: lakehouse v2 ingestion, managed by `lakehouse schedule install`\n"
        "SHELL=/bin/sh\n"
        f"{spec.text} {user} {_job(command, env)} # {name}\n"
    )


def _cron_of(line: str) -> str:
    fields = line.lstrip("#").split()
    return fields[0] if fields and fields[0].startswith("@") else " ".join(fields[:5])


class CronBackend:
    """The user's crontab, or a file in /etc/cron.d (never a shell). cron has no working-folder setting, unlike the
    other backends (owner decision O16): its line runs in the account's home folder, and the command's `-P` keeps
    that folder off `sys.path`."""

    def __init__(
        self,
        *,
        name: str = TASK_NAME,
        command: Sequence[str] | None = None,
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        system_dir: Path = Path("/etc/cron.d"),
    ) -> None:
        self._name = name
        self._command = list(command) if command is not None else default_command()
        self._run = run
        self._tool = tool
        self._system_dir = system_dir

    def _crontab(self) -> list[str]:
        listed = self._run([self._tool("crontab"), "-l"], shell=False, check=False, capture_output=True, text=True)
        return listed.stdout.splitlines() if listed.returncode == 0 else []

    def _write(self, lines: list[str]) -> None:
        text = "\n".join(lines) + "\n" if lines else ""
        self._run([self._tool("crontab"), "-"], shell=False, check=True, input=text, capture_output=True, text=True)

    def _others(self) -> list[str]:
        return [line for line in self._crontab() if not line.rstrip().endswith(f"# {self._name}")]

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        """System mode: the `/etc/cron.d` file. User mode: the task's marked crontab line (`CRONTAB`)."""
        if system:
            text = render_cron_file(cron, name=self._name, command=self._command, env=env, run_as=run_as)
            return {self._name: text.encode("utf-8")}
        line = render_cron_line(cron, name=self._name, command=self._command, env=env)
        return {CRONTAB: (line + "\n").encode("utf-8")}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(cron, system=system, env=env, run_as=run_as)
        if system:
            installed = {self._name: read_installed(self._system_dir / self._name)}
        else:
            mine = [line for line in self._crontab() if line.rstrip().endswith(f"# {self._name}")]
            installed = {CRONTAB: (mine[0] + "\n").encode("utf-8") if mine else None}
        return compare_files(installed, rendered, _line_keys)

    def stage_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        """The `/etc/cron.d` file in `folder`, and the commands that put it in place (local-install spec §7)."""
        rendered = self.render(cron, system=True, env=env, run_as=run_as)
        files = stage_files(folder, rendered)
        # root installs the file from a checked copy, never the staged file that the operator can still change (O12)
        commands = tuple(
            verified_root_copy(
                folder / name, self._system_dir / name, digest=file_digest(data), group="root", sha256="sha256sum"
            )
            for name, data in rendered.items()
        )
        return PrivilegedSteps(files, commands)

    def system_removal(self) -> tuple[str, ...]:
        """The command that removes the /etc/cron.d file (a system-mode schedule that was turned off)."""
        return (f"sudo rm -f {shlex.quote(str(self._system_dir / self._name))}",)

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        rendered = self.render(cron, system=system, env=env, run_as=run_as)
        if system:
            self._system_dir.mkdir(parents=True, exist_ok=True)
            (self._system_dir / self._name).write_bytes(rendered[self._name])
            return
        self._write([*self._others(), rendered[CRONTAB].decode("utf-8").rstrip("\n")])

    def uninstall(self) -> None:
        (self._system_dir / self._name).unlink(missing_ok=True)
        if any(line.rstrip().endswith(f"# {self._name}") for line in self._crontab()):
            self._write(self._others())

    def status(self) -> ScheduleStatus:
        system_file = self._system_dir / self._name
        lines = system_file.read_text(encoding="utf-8").splitlines() if system_file.exists() else self._crontab()
        mine = [line for line in lines if line.rstrip().endswith(f"# {self._name}") and not line.startswith("# ")]
        if not mine:
            return ScheduleStatus("cron", False, False, None, None, None)
        line = mine[0]
        enabled = not line.lstrip().startswith("#")
        cron = _cron_of(line)
        upcoming = next_run(parse_cron(cron), datetime.now().astimezone()) if enabled else None
        return ScheduleStatus("cron", True, enabled, cron, upcoming, None)
