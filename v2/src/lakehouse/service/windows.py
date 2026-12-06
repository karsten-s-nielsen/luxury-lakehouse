"""The web service under Task Scheduler (local-install spec §8).

User mode starts the task at the operator's log-on (`InteractiveToken`); system mode at boot as the operator (`S4U`,
no stored password), registered by the owner from an elevated prompt (§7). There is no run-time limit (`PT0S`; the
schedule's `PT12H` does not apply). Task Scheduler's restart settings do not start the task again when the wrapper
dies (they cover a task that fails to start), so a watchdog trigger starts the task every minute, and `IgnoreNew`
drops each start while the wrapper runs (owner decision O8). The action runs `lakehouse.schedule.windows` as the entry
under `pythonw.exe`, so no console window opens; the entry applies the variables and then runs the wrapper, so the
wrapper sees them too. The wrapper keeps the web process in a job object, which ends it with the wrapper.

After a hold the wrapper does not end: it starts the web process again in place (owner decision O6). Its own code
changes at its next start. `install` and `uninstall` therefore disable the task (the watchdog starts nothing
meanwhile), end a running wrapper and wait until no instance runs: Task Scheduler drops a `/Run` while the task runs
(`IgnoreNew`), and a task deleted while its wrapper runs leaves a wrapper that nothing tracks.
"""

from __future__ import annotations

import getpass
import os
import subprocess
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Final
from xml.sax.saxutils import escape

from lakehouse.errors import ServiceError
from lakehouse.schedule.base import (
    WINDOWS_SCHTASKS,
    Drift,
    PrivilegedSteps,
    check_env,
    check_run_as,
    compare_files,
    file_digest,
    resolve_tool,
    stage_files,
    verified_task_step,
)
from lakehouse.schedule.windows import TASK_NAMESPACE, action_xml, entry_arguments, task_keys
from lakehouse.service.base import SERVICE_NAME, ServiceStatus

__all__ = ["WindowsService", "render_service_xml"]

# Task Scheduler's least restart interval and its greatest count.
_RESTART_INTERVAL: Final = "PT1M"
_RESTART_COUNT: Final = 999
# The watchdog: a start every minute with no end, from a start in the past, so it repeats from the registration on
# (owner decision O8). `IgnoreNew` drops each start while the wrapper runs.
_WATCHDOG: Final = (
    "<TimeTrigger><Repetition><Interval>PT1M</Interval><StopAtDurationEnd>false</StopAtDurationEnd></Repetition>"
    "<StartBoundary>2026-01-01T00:00:00</StartBoundary><Enabled>true</Enabled></TimeTrigger>"
)
# How long `install` and `uninstall` wait for an ended wrapper to stop, and how often they look.
_END_WAIT_S: Final = 30.0
_END_POLL_S: Final = 0.5
Runner = Callable[..., subprocess.CompletedProcess[str]]


def render_service_xml(
    *,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    user: str,
    working_dir: Path | None = None,
) -> str:
    """The web service's task. With `working_dir`, Task Scheduler starts the wrapper in that folder instead of
    `C:\\Windows\\System32`; the web process and its Run-button runs inherit it (owner decision O16)."""
    checked = check_env(env)
    account = check_run_as(run_as, system=True) if system else user
    program, arguments = entry_arguments(command, checked)
    if system:
        trigger = "<BootTrigger><Enabled>true</Enabled></BootTrigger>"
    else:
        trigger = f"<LogonTrigger><Enabled>true</Enabled><UserId>{escape(account or '')}</UserId></LogonTrigger>"
    logon = "S4U" if system else "InteractiveToken"
    return (
        '<?xml version="1.0" encoding="UTF-16"?>\n'
        f'<Task version="1.4" xmlns="{TASK_NAMESPACE}">'
        "<RegistrationInfo><Description>lakehouse v2 web app (local-install spec 8)</Description></RegistrationInfo>"
        f"<Triggers>{trigger}{_WATCHDOG}</Triggers>"
        f'<Principals><Principal id="Author"><UserId>{escape(account or "")}</UserId><LogonType>{logon}</LogonType>'
        "<RunLevel>LeastPrivilege</RunLevel></Principal></Principals>"
        "<Settings><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>"
        "<DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>"
        "<StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><StartWhenAvailable>true</StartWhenAvailable>"
        "<Enabled>true</Enabled><ExecutionTimeLimit>PT0S</ExecutionTimeLimit>"
        f"<RestartOnFailure><Interval>{_RESTART_INTERVAL}</Interval><Count>{_RESTART_COUNT}</Count></RestartOnFailure>"
        "</Settings>"
        f"{action_xml(program, arguments, working_dir)}"
        "</Task>\n"
    )


def _current_user() -> str:
    domain = os.environ.get("USERDOMAIN")
    name = getpass.getuser()
    return f"{domain}\\{name}" if domain else name


class WindowsService:
    """The web service's task, through `schtasks` and PowerShell's task cmdlets (never a shell)."""

    def __init__(
        self,
        *,
        name: str = SERVICE_NAME,
        command: Sequence[str],
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        user: str | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        working_dir: Path | None = None,
    ) -> None:
        self._name = name
        self._command = list(command)
        self._run = run
        self._tool = tool
        self._user = user
        self._sleep = sleep
        self._clock = clock
        self._working_dir = working_dir

    @property
    def name(self) -> str:
        """The task's name (`schtasks /End /TN <name>` is a normal stop)."""
        return self._name

    def _schtasks(self, *args: str, check: bool) -> subprocess.CompletedProcess[str]:
        return self._run([self._tool("schtasks"), *args], shell=False, check=check, capture_output=True, text=True)

    def _powershell(self, script: str) -> str | None:
        shown = self._run(
            [self._tool("powershell"), "-NoProfile", "-NonInteractive", "-Command", script],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )
        return shown.stdout.strip() or None if shown.returncode == 0 else None

    def render(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        xml = render_service_xml(
            command=self._command,
            env=env,
            system=system,
            run_as=run_as,
            user=self._user or _current_user(),
            working_dir=self._working_dir,
        )
        return {f"{self._name}.xml": xml.encode("utf-16")}

    def _running(self) -> bool:
        """Whether an instance of the task runs: Task Scheduler's own list of running instances, which a disabled task
        keeps too. False when there is no task. A failed query of a task that exists stops with its reason: it is no
        "nothing runs" (review C46)."""
        script = (
            "$service = New-Object -ComObject Schedule.Service; $service.Connect(); "
            f"$service.GetFolder('\\').GetTask('{self._name}').GetInstances(0).Count"
        )
        shown = self._run(
            [self._tool("powershell"), "-NoProfile", "-NonInteractive", "-Command", script],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )
        count = shown.stdout.strip()
        if shown.returncode == 0 and count.isdigit():
            return int(count) > 0
        if self._schtasks("/Query", "/TN", self._name, check=False).returncode != 0:
            return False  # no task: nothing runs
        lines = [line for line in shown.stderr.splitlines() if line.strip()]
        reason = lines[-1].strip() if lines else f"exit {shown.returncode}"
        raise ServiceError(f"cannot read the running instances of the task {self._name}: {reason}")

    def _end_running(self, *, then: str) -> None:
        """Disable the task (the watchdog starts nothing meanwhile), end a running wrapper, and wait until no instance
        runs, else stop with the reason and the command `then` to run again. No task: nothing to end."""
        self._schtasks("/Change", "/TN", self._name, "/DISABLE", check=False)
        self._schtasks("/End", "/TN", self._name, check=False)
        deadline = self._clock() + _END_WAIT_S
        while self._running():
            if self._clock() >= deadline:
                raise ServiceError(
                    f"the web service still runs {_END_WAIT_S:g} s after its end was asked: run "
                    f"{WINDOWS_SCHTASKS} /End /TN {self._name} (in PowerShell), then {then} again"
                )
            self._sleep(_END_POLL_S)

    def install_user(self, *, env: Mapping[str, str]) -> None:
        [xml] = self.render(system=False, env=env).values()  # a refused secret changes nothing
        self._end_running(then="lakehouse service install")  # the new wrapper runs the release that `current` names
        with tempfile.TemporaryDirectory(prefix="lakehouse-service-") as folder:
            path = Path(folder) / "service.xml"
            path.write_bytes(xml)
            self._schtasks("/Create", "/TN", self._name, "/XML", str(path), "/F", check=True)  # enabled again
        self._schtasks("/Run", "/TN", self._name, check=True)  # the log-on trigger fires at the next log-on only

    def stage_system(self, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        rendered = self.render(system=True, env=env, run_as=run_as)
        files = stage_files(folder, rendered)
        [(name, data)] = rendered.items()
        register = f"{WINDOWS_SCHTASKS} /Create /TN {self._name} /XML $t /F"
        commands = (  # an elevated PowerShell; schtasks by its absolute path (owner decision O12)
            f"{WINDOWS_SCHTASKS} /Change /TN {self._name} /DISABLE",  # the watchdog starts nothing until /Create
            f"{WINDOWS_SCHTASKS} /End /TN {self._name}",  # a running wrapper ends, so /Run starts the new release
            verified_task_step(folder / name, digest=file_digest(data), register=register),  # a checked copy (O12)
            f"{WINDOWS_SCHTASKS} /Run /TN {self._name}",
        )
        return PrivilegedSteps(files, commands)

    def system_removal(self) -> tuple[str, ...]:
        return (
            f"{WINDOWS_SCHTASKS} /Change /TN {self._name} /DISABLE",
            f"{WINDOWS_SCHTASKS} /End /TN {self._name}",
            f"{WINDOWS_SCHTASKS} /Delete /TN {self._name} /F",
        )

    def uninstall(self) -> None:
        """Disable, end, wait until no wrapper runs, then delete: an ended task comes back with the watchdog, and a
        task deleted while its wrapper runs leaves a wrapper that nothing tracks."""
        self._end_running(then="lakehouse service uninstall")
        self._schtasks("/Delete", "/TN", self._name, "/F", check=False)

    def status(self) -> ServiceStatus:
        found = self._schtasks("/Query", "/TN", self._name, "/XML", check=False)
        if found.returncode != 0 or not found.stdout.strip():
            return ServiceStatus("windows", False, False, None, None, None)
        last = self._powershell(f"(Get-ScheduledTaskInfo -TaskName '{self._name}').LastTaskResult")
        return ServiceStatus("windows", True, self._running(), None, last, None)

    def drift(self, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(system=system, env=env, run_as=run_as)
        found = self._schtasks("/Query", "/TN", self._name, "/XML", check=False)
        kept = found.stdout.strip().encode("utf-16") if found.returncode == 0 and found.stdout.strip() else None
        return compare_files({f"{self._name}.xml": kept}, rendered, task_keys)

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        """None: Task Scheduler keeps no native capture, and the task's last result covers the wrapper's own failure
        (spec §5)."""
        return None
