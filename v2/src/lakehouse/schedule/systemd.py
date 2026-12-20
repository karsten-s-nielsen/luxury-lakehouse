"""A systemd timer on Linux (spec §17.5, §18; plan Task 24).

User mode writes `~/.config/systemd/user/<name>.{service,timer}` and runs `systemctl --user`; system mode writes
`/etc/systemd/system/` with `User=` and `Group=` of the operator, never root (§20). `Persistent=true` runs one late
run after a boot or wake that missed the time, never a backlog (§17.5). A cron expression with both day fields
restricted becomes two `OnCalendar=` lines, because cron runs when either day field matches.
"""

from __future__ import annotations

import re
import shlex
import subprocess
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path, PurePath
from typing import Final

from lakehouse.limits import OPEN_FILES_TARGET
from lakehouse.schedule.base import (
    STOP_GRACE_SECONDS,
    TASK_NAME,
    CronSpec,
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
    real_home,
    resolve_tool,
    stage_files,
    unit_keys,
    verified_root_copy,
)

__all__ = ["HARD_OPEN_FILES", "SystemdBackend", "environment_line", "render_units"]

_WEEKDAYS: Final = ("Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat")
HARD_OPEN_FILES: Final = 524_288  # systemd's default hard RLIMIT_NOFILE since version 240
_CRON: Final = re.compile(r"\(cron: (.+)\)$", re.MULTILINE)
Runner = Callable[..., subprocess.CompletedProcess[str]]


def _list(values: tuple[int, ...], every: tuple[int, ...]) -> str:
    return "*" if values == every else ",".join(f"{value:02d}" for value in values)


def _calendars(spec: CronSpec) -> list[str]:
    months = _list(spec.months, tuple(range(1, 13)))
    clock = f"{_list(spec.hours, tuple(range(24)))}:{_list(spec.minutes, tuple(range(60)))}:00"
    days = _list(spec.days, tuple(range(1, 32)))
    weekdays = ",".join(_WEEKDAYS[d] for d in sorted(spec.weekdays, key=lambda d: (d == 0, d)))
    if spec.dom_any and spec.dow_any:
        return [f"*-{months}-* {clock}"]
    if spec.dom_any:
        return [f"{weekdays} *-{months}-* {clock}"]
    if spec.dow_any:
        return [f"*-{months}-{days} {clock}"]
    return [f"*-{months}-{days} {clock}", f"{weekdays} *-{months}-* {clock}"]


def environment_line(key: str, value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'Environment="{key}={escaped}"'


def working_directory_lines(folder: PurePath | None) -> list[str]:
    """`WorkingDirectory=` with the install root, so systemd starts the unit there (owner decision O16); none without a
    folder. systemd reads `%` as a specifier, so it is doubled. A line break would end the setting and start another
    one, a NUL ends the text early, and a backslash at the end joins the next line to this one (review A-T25-02), so a
    folder with any of them is refused; systemd takes only an absolute folder."""
    if folder is None:
        return []
    text = str(folder)
    if any(char in text for char in "\n\r\x00"):
        raise ValueError(f"the working folder {text!r} holds a line break or a NUL")
    if text.endswith("\\"):
        raise ValueError(f"the working folder {text!r} ends in a backslash, which systemd reads as a line continuation")
    if not folder.is_absolute():
        raise ValueError(f"the working folder {text!r} is not absolute: systemd takes only an absolute folder")
    return [f"WorkingDirectory={text.replace('%', '%%')}"]


def render_units(
    cron: str,
    *,
    name: str,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    working_dir: Path | None = None,
) -> tuple[str, str]:
    """The service and the timer unit."""
    spec = parse_cron(cron)
    checked = check_env(env)
    lines = [
        "[Unit]",
        "Description=lakehouse v2 ingestion",
        "",
        "[Service]",
        "Type=oneshot",
        f"ExecStart={command_line(command)}",
        *working_directory_lines(working_dir),
        f"TimeoutStopSec={STOP_GRACE_SECONDS}",  # SIGTERM to SIGKILL: a stopped run publishes its pending work (T3 D1)
        # soft open-file limit for DuckLake scans; hard = systemd's own default, so nothing is lowered (T12 spec D2)
        f"LimitNOFILE={OPEN_FILES_TARGET}:{HARD_OPEN_FILES}",
        *(environment_line(key, value) for key, value in checked.items()),
    ]
    if system:
        user, _, group = (check_run_as(run_as, system=True) or "").partition(":")
        lines += [f"User={user}", f"Group={group or user}"]
    timer = [
        "[Unit]",
        f"Description=lakehouse v2 ingestion schedule (cron: {spec.text})",
        "",
        "[Timer]",
        *(f"OnCalendar={calendar}" for calendar in _calendars(spec)),
        "Persistent=true",
        f"Unit={name}.service",
        "",
        "[Install]",
        "WantedBy=timers.target",
    ]
    return "\n".join(lines) + "\n", "\n".join(timer) + "\n"


class SystemdBackend:
    """A systemd service and timer through `systemctl` (never a shell)."""

    def __init__(
        self,
        *,
        name: str = TASK_NAME,
        command: Sequence[str] | None = None,
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        home: Path | None = None,
        system_dir: Path = Path("/etc/systemd/system"),
        working_dir: Path | None = None,
    ) -> None:
        self._name = name
        self._command = list(command) if command is not None else default_command()
        self._run = run
        self._tool = tool
        self._home = home if home is not None else real_home()
        self._system_dir = system_dir
        self._working_dir = working_dir

    def _folder(self, system: bool) -> Path:
        return self._system_dir if system else self._home / ".config" / "systemd" / "user"

    def _place(self, system: bool) -> tuple[Path, list[str]]:
        if system:
            return self._folder(system), [self._tool("systemctl")]
        return self._folder(system), [self._tool("systemctl"), "--user"]

    def _systemctl(self, base: list[str], *args: str, check: bool) -> subprocess.CompletedProcess[str]:
        return self._run([*base, *args], shell=False, check=check, capture_output=True, text=True)

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        """The timer (the definition: without it nothing starts) and the service unit."""
        service, timer = render_units(
            cron,
            name=self._name,
            command=self._command,
            env=env,
            system=system,
            run_as=run_as,
            working_dir=self._working_dir,
        )
        return {f"{self._name}.timer": timer.encode("utf-8"), f"{self._name}.service": service.encode("utf-8")}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(cron, system=system, env=env, run_as=run_as)
        folder = self._folder(system)
        return compare_files(
            {name: read_installed(folder / name) for name in rendered}, rendered, lambda _name, data: unit_keys(data)
        )

    def stage_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        """The system units in `folder`, and the commands that put them in place (local-install spec §7)."""
        rendered = self.render(cron, system=True, env=env, run_as=run_as)
        files = stage_files(folder, rendered)
        # root installs each unit from a checked copy, never the staged file that the operator can still change (O12)
        installs = tuple(
            verified_root_copy(
                folder / name, self._system_dir / name, digest=file_digest(data), group="root", sha256="sha256sum"
            )
            for name, data in rendered.items()
        )
        commands = (*installs, "sudo systemctl daemon-reload", f"sudo systemctl enable --now {self._name}.timer")
        return PrivilegedSteps(files, commands)

    def system_removal(self) -> tuple[str, ...]:
        """The commands that remove the system units (a system-mode schedule that was turned off)."""
        units = " ".join(
            shlex.quote(str(self._system_dir / f"{self._name}{suffix}")) for suffix in (".timer", ".service")
        )
        return (
            f"sudo systemctl disable --now {self._name}.timer",
            f"sudo rm -f {units}",
            "sudo systemctl daemon-reload",
        )

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        files = self.render(cron, system=system, env=env, run_as=run_as)  # a refused secret writes nothing
        folder, base = self._place(system)
        folder.mkdir(parents=True, exist_ok=True)
        for name, data in files.items():
            (folder / name).write_bytes(data)
        self._systemctl(base, "daemon-reload", check=True)
        self._systemctl(base, "enable", "--now", f"{self._name}.timer", check=True)

    def uninstall(self) -> None:
        for system in (False, True):
            folder, base = self._place(system)
            timer = folder / f"{self._name}.timer"
            if timer.exists():
                self._systemctl(base, "disable", "--now", f"{self._name}.timer", check=False)
                timer.unlink()
                (folder / f"{self._name}.service").unlink(missing_ok=True)
                self._systemctl(base, "daemon-reload", check=False)

    def status(self) -> ScheduleStatus:
        for system in (False, True):
            folder, base = self._place(system)
            timer = folder / f"{self._name}.timer"
            if not timer.exists():
                continue
            found = _CRON.search(timer.read_text(encoding="utf-8"))
            cron = found.group(1) if found else None
            enabled = (
                self._systemctl(base, "is-enabled", f"{self._name}.timer", check=False).stdout.strip() == "enabled"
            )
            service = f"{self._name}.service"
            result = self._systemctl(base, "show", "-p", "Result", "--value", service, check=False)
            # systemd gives `Result=success` also for a service that never started; the start time of its main
            # process (0, or none) says that it has not run, so there is no last result yet
            started = self._systemctl(
                base, "show", "-p", "ExecMainStartTimestampMonotonic", "--value", service, check=False
            )
            ran = started.stdout.strip() not in ("", "0")
            last = (result.stdout.strip() or None) if ran else None
            upcoming = next_run(parse_cron(cron), datetime.now().astimezone()) if cron and enabled else None
            return ScheduleStatus("systemd", True, enabled, cron, upcoming, last)
        return ScheduleStatus("systemd", False, False, None, None, None)
