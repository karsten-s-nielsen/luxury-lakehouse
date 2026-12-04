"""The web service's definitions (local-install spec §8; plan Task 9).

The breaks these catch: an OS manager that restarts the wrapper after a normal stop (a `launchctl bootout` or a
`systemctl stop` that the service then fights), or never after a crash; a web process that outlives its wrapper (the
process group, the control group); a Windows task that Task Scheduler kills after the schedule's 12 h limit, or never
restarts; a service that starts only after a log-in on an always-on machine; a Windows `service install` that leaves
the old wrapper running, or no wrapper at all (Task Scheduler drops a `/Run` while the task runs); a dead Windows
wrapper that nothing starts again; and a Windows task that opens a console window, which takes the focus.
"""

from __future__ import annotations

import hashlib
import plistlib
import re
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from defusedxml import ElementTree

from lakehouse.errors import ServiceError
from lakehouse.schedule.base import WINDOWS_SCHTASKS, command_line, verified_root_copy, verified_task_step
from lakehouse.schedule.windows import entry_arguments
from lakehouse.service.base import SERVICE_NAME
from lakehouse.service.launchd import SERVICE_STOP_SECONDS, LaunchdService
from lakehouse.service.systemd import SystemdService
from lakehouse.service.windows import WindowsService

WRAPPED = [
    *("/inst/current/.venv/bin/python", "-m", "lakehouse.mask", "--log", "/inst/logs/web.log", "--keep-alive"),
    *("--hold-file", "/inst/run/web.hold", "--", "python", "-m", "lakehouse.web"),
]
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake", "APP_PORT": "7860"}
NS = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}


def test_launchd_service_keeps_alive_on_failure_only(tmp_path: Path) -> None:
    native = tmp_path / "logs" / f"{SERVICE_NAME}.native.log"
    files = LaunchdService(command=WRAPPED, home=tmp_path, native_log=native).render(system=True, env=ENV, run_as="ops")
    plist = plistlib.loads(files[f"{SERVICE_NAME}.plist"])
    assert plist["KeepAlive"] == {"SuccessfulExit": False} and plist["RunAtLoad"] is True
    assert "AbandonProcessGroup" not in plist  # launchd kills the job's process group when the wrapper dies
    assert plist["StandardOutPath"] == plist["StandardErrorPath"] == str(native)
    assert plist["EnvironmentVariables"]["LAKEHOUSE_NATIVE_LOG"] == str(native)
    assert plist["ExitTimeOut"] == SERVICE_STOP_SECONDS
    assert plist["ProgramArguments"] == WRAPPED and (plist["UserName"], plist["GroupName"]) == ("ops", "staff")


def test_systemd_service_restarts_on_failure_in_its_control_group(tmp_path: Path) -> None:
    files = SystemdService(command=WRAPPED, home=tmp_path).render(system=True, env=ENV, run_as="ops")
    unit = files[f"{SERVICE_NAME}.service"].decode("utf-8")
    assert "Restart=on-failure\n" in unit and "KillMode=control-group\n" in unit
    assert f"ExecStart={command_line(WRAPPED)}\n" in unit and "User=ops\n" in unit
    assert "WantedBy=multi-user.target\n" in unit
    user = SystemdService(command=WRAPPED, home=tmp_path).render(system=False, env=ENV)
    assert "WantedBy=default.target\n" in user[f"{SERVICE_NAME}.service"].decode("utf-8")


def test_windows_service_has_no_time_limit_and_restarts() -> None:
    def task(system: bool) -> Any:
        files = WindowsService(command=WRAPPED, user=r"host\ops").render(system=system, env=ENV, run_as=r"host\ops")
        return ElementTree.fromstring(files[f"{SERVICE_NAME}.xml"])

    system, user = task(True), task(False)
    assert system.findtext("t:Settings/t:ExecutionTimeLimit", namespaces=NS) == "PT0S"
    assert system.find("t:Settings/t:RestartOnFailure", NS) is not None
    assert (
        system.find("t:Triggers/t:BootTrigger", NS) is not None and system.find("t:Triggers/t:LogonTrigger", NS) is None
    )
    assert user.find("t:Triggers/t:LogonTrigger", NS) is not None and user.find("t:Triggers/t:BootTrigger", NS) is None
    assert system.findtext("t:Principals/t:Principal/t:LogonType", namespaces=NS) == "S4U"


def test_windows_service_has_a_watchdog_that_starts_a_dead_wrapper_again() -> None:
    """Task Scheduler does not start a task again whose process died (spec §8, owner decision O8). A trigger starts
    the task every minute, with no end, from a start in the past (so from the registration on, not from the next
    log-on); `IgnoreNew` drops each start while the wrapper runs."""
    for system in (True, False):
        files = WindowsService(command=WRAPPED, user=r"host\ops").render(system=system, env=ENV, run_as=r"host\ops")
        task: Any = ElementTree.fromstring(files[f"{SERVICE_NAME}.xml"])
        watchdog = task.find("t:Triggers/t:TimeTrigger", NS)
        assert watchdog is not None
        assert watchdog.findtext("t:Repetition/t:Interval", namespaces=NS) == "PT1M"
        assert watchdog.find("t:Repetition/t:Duration", NS) is None  # it repeats with no end
        assert watchdog.findtext("t:StartBoundary", namespaces=NS) < "2026-12-02"
        assert task.findtext("t:Settings/t:MultipleInstancesPolicy", namespaces=NS) == "IgnoreNew"


def test_windows_tasks_run_the_wrapper_without_a_console_window() -> None:
    """Task Scheduler gives a console program its own console window, which takes the focus (owner, O8). The wrapper
    runs under `pythonw.exe`; its log takes its output. The CLI form keeps `python.exe`: it writes to stdout."""
    python = r"C:\inst\current\.venv\Scripts\python.exe"
    wrapped = [python, *WRAPPED[1:]]
    files = WindowsService(command=wrapped, user=r"host\ops").render(system=False, env=ENV)
    task: Any = ElementTree.fromstring(files[f"{SERVICE_NAME}.xml"])
    assert task.findtext("t:Actions/t:Exec/t:Command", namespaces=NS) == r"C:\inst\current\.venv\Scripts\pythonw.exe"
    assert entry_arguments(wrapped, {})[0].endswith("pythonw.exe")  # the scheduled run's task too
    assert entry_arguments([python, "-m", "lakehouse.cli", "run"], {})[0] == python


class _Tasks:
    """`subprocess.run` for schtasks and PowerShell: records each call. The task has one running instance for the
    first `running` instance queries, then none. `count_fails`: every instance query fails; `exists`: whether
    `schtasks /Query` finds the task."""

    def __init__(self, running: int, *, count_fails: bool = False, exists: bool = True) -> None:
        self.calls: list[list[str]] = []
        self.running = running
        self.count_fails = count_fails
        self.exists = exists

    def __call__(self, args: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        argv = list(args)
        self.calls.append(argv)
        out = ""
        if argv[0] == "powershell" and argv[-1].endswith(".Count"):
            if self.count_fails:
                return subprocess.CompletedProcess(argv, 1, "", "Access is denied.")
            out, self.running = ("1" if self.running > 0 else "0"), self.running - 1
        if argv[:2] == ["schtasks", "/Query"] and not self.exists:
            return subprocess.CompletedProcess(argv, 1, "", "ERROR: The system cannot find the file specified.")
        return subprocess.CompletedProcess(argv, 0, out, "")

    def steps(self) -> list[str]:
        return [call[1] if call[0] == "schtasks" else "running?" for call in self.calls]


class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def _windows(tasks: _Tasks, clock: _Clock) -> WindowsService:
    return WindowsService(command=WRAPPED, run=tasks, tool=str, user=r"host\ops", sleep=clock.sleep, clock=clock.time)


def test_windows_install_ends_the_running_wrapper_before_it_runs_the_new_one() -> None:
    """Task Scheduler drops a `/Run` while the task runs (`IgnoreNew`). So install disables the task (the watchdog
    starts nothing meanwhile), ends the old wrapper and waits until no instance runs; then `/Create` enables the task
    again and `/Run` starts a wrapper from the release that `current` names now (O6, O8)."""
    tasks = _Tasks(running=2)
    _windows(tasks, _Clock()).install_user(env=ENV)
    assert tasks.steps() == ["/Change", "/End", "running?", "running?", "running?", "/Create", "/Run"]
    assert "/DISABLE" in tasks.calls[0]


def test_windows_install_stops_when_the_old_wrapper_does_not_end() -> None:
    """A wrapper that still runs after the wait: install stops with the reason, before it changes the task."""
    tasks = _Tasks(running=10_000)
    with pytest.raises(ServiceError, match=re.escape(f"{WINDOWS_SCHTASKS} /End /TN {SERVICE_NAME}")):
        _windows(tasks, _Clock()).install_user(env=ENV)
    assert "/Create" not in tasks.steps() and "/Run" not in tasks.steps()


def test_windows_install_stops_when_it_cannot_read_the_running_instances() -> None:
    """A failed instance query is no "nothing runs" (review C46): install, uninstall and a deploy's hold would go on
    while a wrapper may run. While the task exists, install stops and names the reason."""
    tasks = _Tasks(running=0, count_fails=True)
    with pytest.raises(ServiceError, match="Access is denied"):
        _windows(tasks, _Clock()).install_user(env=ENV)
    assert "/Create" not in tasks.steps() and "/Run" not in tasks.steps()


def test_windows_install_goes_on_when_there_is_no_task_yet() -> None:
    """The first install: the instance query fails because no task exists, and that is a "nothing runs"."""
    tasks = _Tasks(running=0, count_fails=True, exists=False)
    _windows(tasks, _Clock()).install_user(env=ENV)
    assert tasks.steps()[-2:] == ["/Create", "/Run"]


def test_windows_uninstall_disables_ends_and_waits_before_it_deletes() -> None:
    """A task deleted while its wrapper runs leaves a wrapper that nothing tracks; a task only ended comes back with
    the watchdog. So uninstall disables, ends, waits until no instance runs, then deletes."""
    tasks = _Tasks(running=1)
    _windows(tasks, _Clock()).uninstall()
    assert tasks.steps() == ["/Change", "/End", "running?", "running?", "/Delete"]


def test_windows_system_install_and_removal_end_the_running_wrapper_first(tmp_path: Path) -> None:
    """The elevated PowerShell steps name schtasks by its absolute path, and /Create registers a checked copy of the
    staged XML (owner decision O12; the security review of PR #676)."""
    windows = _windows(_Tasks(running=0), _Clock())
    steps = windows.stage_system(env=ENV, run_as=r"host\ops", folder=tmp_path)
    [xml] = steps.files
    register = f"{WINDOWS_SCHTASKS} /Create /TN {SERVICE_NAME} /XML $t /F"
    assert steps.commands == (
        f"{WINDOWS_SCHTASKS} /Change /TN {SERVICE_NAME} /DISABLE",
        f"{WINDOWS_SCHTASKS} /End /TN {SERVICE_NAME}",
        verified_task_step(xml, digest=hashlib.sha256(xml.read_bytes()).hexdigest(), register=register),
        f"{WINDOWS_SCHTASKS} /Run /TN {SERVICE_NAME}",
    )
    assert windows.system_removal() == (
        f"{WINDOWS_SCHTASKS} /Change /TN {SERVICE_NAME} /DISABLE",
        f"{WINDOWS_SCHTASKS} /End /TN {SERVICE_NAME}",
        f"{WINDOWS_SCHTASKS} /Delete /TN {SERVICE_NAME} /F",
    )


def test_posix_system_services_install_the_staged_file_through_the_check(tmp_path: Path) -> None:
    """Root installs the staged unit or plist only from a checked copy (owner decision O12): no `sudo cp` of a file
    that the operator's account can still change."""
    daemons, units = Path("/Library/LaunchDaemons"), Path("/etc/systemd/system")
    native = tmp_path / "logs" / f"{SERVICE_NAME}.native.log"
    launchd = LaunchdService(command=WRAPPED, home=tmp_path, native_log=native, system_dir=daemons)
    steps = launchd.stage_system(env=ENV, run_as="ops", folder=tmp_path / "staged")
    [plist] = steps.files
    digest = hashlib.sha256(plist.read_bytes()).hexdigest()
    assert steps.commands == (
        verified_root_copy(plist, daemons / plist.name, digest=digest, group="wheel", sha256="shasum -a 256"),
        f"sudo launchctl bootout system/{SERVICE_NAME} || true",
        f"sudo launchctl bootstrap system {command_line([str(daemons / plist.name)])}",
    )
    systemd = SystemdService(command=WRAPPED, home=tmp_path, system_dir=units)
    unit_steps = systemd.stage_system(env=ENV, run_as="ops", folder=tmp_path / "staged-units")
    [unit] = unit_steps.files
    digest = hashlib.sha256(unit.read_bytes()).hexdigest()
    assert unit_steps.commands == (
        verified_root_copy(unit, units / unit.name, digest=digest, group="root", sha256="sha256sum"),
        "sudo systemctl daemon-reload",
        f"sudo systemctl enable --now {unit.name}",
    )
