"""Task Scheduler on Windows (spec §17.5, §18; plan Task 24).

The task definition is Task Scheduler XML, registered with `schtasks /Create /XML ... /F` (idempotent). Task
Scheduler has no environment setting, so the action runs this module as an entry (`python -m
lakehouse.schedule.windows --env K=V ... -- <CLI arguments>`), which sets the non-secret variables and calls the CLI.
A wrapper command runs under `pythonw.exe`, so no console window opens (local-install spec §8, owner decision O8).
Missed runs: `StartWhenAvailable` runs one late run on wake, and `MultipleInstancesPolicy=IgnoreNew` never starts a
second one (§17.5). System mode registers the task for the operator account with the `S4U` logon type ("run whether
user is logged on or not", no stored password) and the least privilege (§18, §20).
"""

from __future__ import annotations

import getpass
import importlib
import os
import re
import subprocess
import sys
import tempfile
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path, PureWindowsPath
from typing import Any, Final
from xml.sax.saxutils import escape

from defusedxml import ElementTree

from lakehouse.limits import raise_open_file_limit
from lakehouse.schedule.base import (
    TASK_NAME,
    WINDOWS_SCHTASKS,
    CronSpec,
    Drift,
    PrivilegedSteps,
    ScheduleStatus,
    check_env,
    check_run_as,
    compare_files,
    default_command,
    file_digest,
    next_run,
    parse_cron,
    resolve_tool,
    stage_files,
    verified_task_step,
)
from lakehouse.wrapper.release import SAFE_PATH

__all__ = [
    "TASK_NAMESPACE",
    "WindowsBackend",
    "action_xml",
    "entry_arguments",
    "main",
    "render_task_xml",
    "task_keys",
]

_NS: Final = "http://schemas.microsoft.com/windows/2004/02/mit/task"
TASK_NAMESPACE: Final = _NS  # the namespace of Task Scheduler XML (the web service writes it too)
_MAX_TRIGGERS: Final = 48  # Task Scheduler's limit per task
_DAYS: Final = ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday")
_MONTHS: Final = (
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)
_NAME: Final = re.compile(r"^[A-Za-z0-9._-]+$")
_CLI: Final = ("-m", "lakehouse.cli")
# The process wrapper (local-install spec §5): the entry applies the variables first, so the wrapper sees them too.
_WRAPPER: Final = ("-m", "lakehouse.mask")
# The two command forms that a task takes: each with `-P`, so the working folder is not on `sys.path` (O16).
_SAFE_CLI: Final = (SAFE_PATH, *_CLI)
_SAFE_WRAPPER: Final = (SAFE_PATH, *_WRAPPER)
# The console interpreter and the one without a console, beside it in a venv's `Scripts` folder.
_CONSOLE: Final = "python.exe"
_WINDOWLESS: Final = "pythonw.exe"
Runner = Callable[..., subprocess.CompletedProcess[str]]


def _quote(argument: str) -> str:
    """One argument for the Windows command line (CommandLineToArgvW rules), always in double quotes."""
    out: list[str] = []
    backslashes = 0
    for char in argument:
        if char == "\\":
            backslashes += 1
            continue
        if char == '"':
            out.append("\\" * (backslashes * 2 + 1) + '"')
        else:
            out.append("\\" * backslashes + char)
        backslashes = 0
    out.append("\\" * (backslashes * 2))
    return '"' + "".join(out) + '"'


def _windowless(program: str) -> str:
    """`pythonw.exe` beside a `python.exe`: Task Scheduler gives a console program a console window of its own, which
    takes the focus (local-install spec §8, owner decision O8). Any other program stays as it is."""
    path = PureWindowsPath(program)
    return str(path.with_name(_WINDOWLESS)) if path.name.lower() == _CONSOLE else program


def entry_arguments(command: Sequence[str], env: Mapping[str, str]) -> tuple[str, str]:
    """The action's program and arguments: this module as the entry, the variables, then `--` and the CLI arguments
    (`<python> -P -m lakehouse.cli ...`) or the wrapper's module and arguments (`<python> -P -m lakehouse.mask ...`).
    The entry starts with `-P`, so neither it nor the wrapper that it runs in its own process has the working folder
    on `sys.path`; a task without a working folder starts in `C:\\Windows\\System32` (owner decision O16). The wrapper
    runs under `pythonw.exe`, so no console window opens; its log takes its output. The CLI keeps `python.exe`: it
    writes its result to stdout."""
    if len(command) < 4 or tuple(command[1:4]) not in (_SAFE_CLI, _SAFE_WRAPPER):
        raise ValueError(
            "the scheduled command must be '<python> -P -m lakehouse.cli ...' or '<python> -P -m lakehouse.mask ...' "
            "(-P keeps the working folder off sys.path)"
        )
    arguments = [SAFE_PATH, "-m", "lakehouse.schedule.windows"]
    for key, value in env.items():
        arguments += ["--env", f"{key}={value}"]
    wrapped = tuple(command[1:4]) == _SAFE_WRAPPER
    rest = command[2:] if wrapped else command[4:]  # the entry's own -P covers the wrapper in its process
    arguments += ["--", *rest]
    program = _windowless(command[0]) if wrapped else command[0]
    return program, " ".join(_quote(argument) for argument in arguments)


def action_xml(program: str, arguments: str, working_dir: Path | None) -> str:
    """The task's action. With `working_dir`, Task Scheduler starts the program in that folder (the install root)
    instead of `C:\\Windows\\System32` (owner decision O16); the schema puts it after `Arguments`."""
    folder = f"<WorkingDirectory>{escape(str(working_dir))}</WorkingDirectory>" if working_dir is not None else ""
    return (
        f'<Actions Context="Author"><Exec><Command>{escape(program)}</Command>'
        f"<Arguments>{escape(arguments)}</Arguments>{folder}</Exec></Actions>"
    )


def task_keys(_name: str, data: bytes) -> dict[str, object]:
    """What the task runs, where, when, and as whom: Task Scheduler rewrites the rest of the XML that it keeps."""
    task: Any = ElementTree.fromstring(data)
    ns = {"t": _NS}
    description = str(task.findtext("t:RegistrationInfo/t:Description", default="", namespaces=ns))
    return {
        "command": task.findtext("t:Actions/t:Exec/t:Command", default="", namespaces=ns),
        "arguments": task.findtext("t:Actions/t:Exec/t:Arguments", default="", namespaces=ns),
        "working_directory": task.findtext("t:Actions/t:Exec/t:WorkingDirectory", default="", namespaces=ns),
        "cron": description.split("cron: ", 1)[1] if "cron: " in description else None,
        "user": task.findtext("t:Principals/t:Principal/t:UserId", default="", namespaces=ns),
        "logon": task.findtext("t:Principals/t:Principal/t:LogonType", default="", namespaces=ns),
    }


def _schedules(spec: CronSpec) -> list[str]:
    all_months = spec.months == tuple(range(1, 13))
    months = "".join(f"<{_MONTHS[m - 1]}/>" for m in spec.months)
    by_month = (
        "<ScheduleByMonth><DaysOfMonth>"
        + "".join(f"<Day>{d}</Day>" for d in (range(1, 32) if spec.dom_any else spec.days))
        + f"</DaysOfMonth><Months>{months}</Months></ScheduleByMonth>"
    )
    weekdays = "".join(f"<{_DAYS[d]}/>" for d in sorted(spec.weekdays, key=lambda d: (d == 0, d)))
    by_week = (
        f"<ScheduleByWeek><WeeksInterval>1</WeeksInterval><DaysOfWeek>{weekdays}</DaysOfWeek></ScheduleByWeek>"
        if all_months
        else "<ScheduleByMonthDayOfWeek><Weeks><Week>1</Week><Week>2</Week><Week>3</Week><Week>4</Week>"
        f"<Week>Last</Week></Weeks><DaysOfWeek>{weekdays}</DaysOfWeek><Months>{months}</Months>"
        "</ScheduleByMonthDayOfWeek>"
    )
    if spec.dom_any and spec.dow_any:
        return ["<ScheduleByDay><DaysInterval>1</DaysInterval></ScheduleByDay>" if all_months else by_month]
    if spec.dom_any:
        return [by_week]
    if spec.dow_any:
        return [by_month]
    return [by_month, by_week]  # cron: either day field matches


def _times(spec: CronSpec) -> list[tuple[int, int, int | None]]:
    """(hour, minute, repetition minutes): one repeating trigger for an every-N-minutes schedule, else one per time."""
    if len(spec.minutes) > 1 and spec.hours == tuple(range(24)):
        first, step = spec.minutes[0], spec.minutes[1] - spec.minutes[0]
        if spec.minutes == tuple(range(first, 60, step)) and first < step and 60 % step == 0:
            return [(0, first, step)]
    return [(hour, minute, None) for hour in spec.hours for minute in spec.minutes]


def render_task_xml(
    cron: str,
    *,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    user: str,
    working_dir: Path | None = None,
) -> str:
    spec = parse_cron(cron)
    checked = check_env(env)
    account = check_run_as(run_as, system=system) if system else user
    schedules, times = _schedules(spec), _times(spec)
    if len(schedules) * len(times) > _MAX_TRIGGERS:
        raise ValueError(f"the cron expression {cron!r} needs more than {_MAX_TRIGGERS} Task Scheduler triggers")
    triggers: list[str] = []
    for hour, minute, repeat in times:
        repetition = (
            f"<Repetition><Interval>PT{repeat}M</Interval><Duration>P1D</Duration></Repetition>" if repeat else ""
        )
        for schedule in schedules:
            triggers.append(
                f"<CalendarTrigger>{repetition}<StartBoundary>2026-01-01T{hour:02d}:{minute:02d}:00</StartBoundary>"
                f"<Enabled>true</Enabled>{schedule}</CalendarTrigger>"
            )
    program, arguments = entry_arguments(command, checked)
    logon = "S4U" if system else "InteractiveToken"
    return (
        '<?xml version="1.0" encoding="UTF-16"?>\n'
        f'<Task version="1.4" xmlns="{_NS}">'
        f"<RegistrationInfo><Description>lakehouse v2 ingestion; cron: {escape(spec.text)}</Description>"
        "</RegistrationInfo>"
        f"<Triggers>{''.join(triggers)}</Triggers>"
        f'<Principals><Principal id="Author"><UserId>{escape(account or "")}</UserId><LogonType>{logon}</LogonType>'
        "<RunLevel>LeastPrivilege</RunLevel></Principal></Principals>"
        "<Settings><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"
        "<DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>"
        "<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><StartWhenAvailable>true</StartWhenAvailable>"
        "<RunOnlyIfNetworkAvailable>true</RunOnlyIfNetworkAvailable><Enabled>true</Enabled>"
        "<ExecutionTimeLimit>PT12H</ExecutionTimeLimit></Settings>"
        f"{action_xml(program, arguments, working_dir)}"
        "</Task>\n"
    )


def _current_user() -> str:
    domain = os.environ.get("USERDOMAIN")
    name = getpass.getuser()
    return f"{domain}\\{name}" if domain else name


class WindowsBackend:
    """Task Scheduler through `schtasks` (never a shell)."""

    def __init__(
        self,
        *,
        name: str = TASK_NAME,
        command: Sequence[str] | None = None,
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        user: str | None = None,
        working_dir: Path | None = None,
    ) -> None:
        if not _NAME.match(name):
            raise ValueError(f"invalid task name {name!r}")
        self._name = name
        self._command = list(command) if command is not None else default_command()
        self._run = run
        self._tool = tool
        self._user = user
        self._working_dir = working_dir

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        """The task's XML, in the UTF-16 that it declares and that `schtasks /Create /XML` reads."""
        xml = render_task_xml(
            cron,
            command=self._command,
            env=env,
            system=system,
            run_as=run_as,
            user=self._user or _current_user(),
            working_dir=self._working_dir,
        )
        return {f"{self._name}.xml": xml.encode("utf-16")}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(cron, system=system, env=env, run_as=run_as)
        found = self._run(
            [self._tool("schtasks"), "/Query", "/TN", self._name, "/XML"],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )
        kept = found.stdout.strip().encode("utf-16") if found.returncode == 0 and found.stdout.strip() else None
        return compare_files({f"{self._name}.xml": kept}, rendered, task_keys)

    def stage_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        """The task's XML in `folder`, and the command that registers it from an elevated PowerShell (an S4U task of
        another account needs one), never from Python (local-install spec §7). The step registers a checked copy of the
        XML, never the staged file that the operator can still change (owner decision O12)."""
        rendered = self.render(cron, system=True, env=env, run_as=run_as)
        files = stage_files(folder, rendered)
        [(name, data)] = rendered.items()
        register = f"{WINDOWS_SCHTASKS} /Create /TN {self._name} /XML $t /F"
        return PrivilegedSteps(files, (verified_task_step(folder / name, digest=file_digest(data), register=register),))

    def system_removal(self) -> tuple[str, ...]:
        """The command that removes the task, from an elevated PowerShell (a system-mode schedule turned off)."""
        return (f"{WINDOWS_SCHTASKS} /Delete /TN {self._name} /F",)

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        [xml] = self.render(cron, system=system, env=env, run_as=run_as).values()
        with tempfile.TemporaryDirectory(prefix="lakehouse-task-") as folder:
            path = Path(folder) / "task.xml"
            path.write_bytes(xml)
            self._run(
                [self._tool("schtasks"), "/Create", "/TN", self._name, "/XML", str(path), "/F"],
                shell=False,
                check=True,
                capture_output=True,
                text=True,
            )

    def uninstall(self) -> None:
        self._run(
            [self._tool("schtasks"), "/Delete", "/TN", self._name, "/F"],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )

    def status(self) -> ScheduleStatus:
        found = self._run(
            [self._tool("schtasks"), "/Query", "/TN", self._name, "/XML"],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )
        if found.returncode != 0 or not found.stdout.strip():
            return ScheduleStatus("windows", False, False, None, None, None)
        task: Any = ElementTree.fromstring(found.stdout.strip().encode("utf-16"))
        ns = {"t": _NS}
        description = str(task.findtext("t:RegistrationInfo/t:Description", default="", namespaces=ns))
        cron = description.split("cron: ", 1)[1] if "cron: " in description else None
        enabled = str(task.findtext("t:Settings/t:Enabled", default="true", namespaces=ns)).lower() == "true"
        info = self._run(
            [
                self._tool("powershell"),
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                f"(Get-ScheduledTaskInfo -TaskName '{self._name}').LastTaskResult",
            ],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )
        last = info.stdout.strip() if info.returncode == 0 and info.stdout.strip() else None
        upcoming = next_run(parse_cron(cron), datetime.now().astimezone()) if cron and enabled else None
        return ScheduleStatus("windows", True, enabled, cron, upcoming, last)


def main(argv: Sequence[str] | None = None) -> int:
    """The task's entry: `--env K=V` pairs (non-secret, checked again), then `--` and the CLI arguments."""
    raise_open_file_limit()  # a no-op on Windows; every entry point calls it first (T12 spec D1)
    args = list(sys.argv[1:] if argv is None else argv)
    if "--" not in args:
        raise SystemExit("usage: python -m lakehouse.schedule.windows [--env K=V ...] -- <CLI arguments>")
    split = args.index("--")
    head, tail = args[:split], args[split + 1 :]
    env: dict[str, str] = {}
    for flag, pair in zip(head[0::2], head[1::2], strict=True):
        if flag != "--env" or "=" not in pair:
            raise SystemExit(f"unexpected argument {flag!r}")
        key, value = pair.split("=", 1)
        env[key] = value
    os.environ.update(check_env(env))
    if tuple(tail[:2]) == _WRAPPER:  # the wrapper, which then starts the run (local-install spec §5, §7)
        wrapper: Any = importlib.import_module("lakehouse.mask")
        return int(wrapper.main(tail[2:]))
    cli: Any = importlib.import_module("lakehouse.cli")
    return int(cli.main(tail))


if __name__ == "__main__":
    sys.exit(main())
