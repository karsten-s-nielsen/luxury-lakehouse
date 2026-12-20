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
import os
import plistlib
import re
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest
from defusedxml import ElementTree
from helperkit import HelperWorld, launchctl

from lakehouse.errors import ServiceError
from lakehouse.schedule.base import WINDOWS_SCHTASKS, command_line, verified_root_copy, verified_task_step
from lakehouse.schedule.windows import entry_arguments
from lakehouse.service.base import SERVICE_NAME, StagedService, service_for_host
from lakehouse.service.launchd import SERVICE_STOP_SECONDS, LaunchdService
from lakehouse.service.systemd import SystemdService
from lakehouse.service.windows import WindowsService
from lakehouse.wrapper.release import SAFE_PATH

WRAPPED = [
    *("/inst/current/.venv/bin/python", SAFE_PATH, "-m", "lakehouse.mask", "--log", "/inst/logs/web.log"),
    *("--keep-alive", "--hold-file", "/inst/run/web.hold", "--", "python", SAFE_PATH, "-m", "lakehouse.web"),
]
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake", "APP_PORT": "7860"}
NS = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}


def _native(home: Path) -> Path:
    return home / "Library" / "Logs" / "lakehouse" / f"{SERVICE_NAME}.native.log"


def _homes(tmp_path: Path) -> Callable[[str], Path]:
    """The user database of a test: each account's home folder under `tmp_path/homes`."""
    return lambda user: tmp_path / "homes" / user


def test_launchd_service_keeps_alive_on_failure_only(tmp_path: Path) -> None:
    """The native capture is in the run-as account's ~/Library/Logs/lakehouse on the internal disk, never in the
    install's logs folder: on the Mac's external `Development` disk launchd cannot create it and never starts the
    service (owner decision O15)."""
    backend = LaunchdService(command=WRAPPED, home=tmp_path, native_log=True, home_of=_homes(tmp_path))
    files = backend.render(system=True, env=ENV, run_as="ops")
    plist = plistlib.loads(files[f"{SERVICE_NAME}.plist"])
    native = _native(tmp_path / "homes" / "ops")
    assert plist["KeepAlive"] == {"SuccessfulExit": False} and plist["RunAtLoad"] is True
    assert "AbandonProcessGroup" not in plist  # launchd kills the job's process group when the wrapper dies
    assert plist["StandardOutPath"] == plist["StandardErrorPath"] == str(native)
    assert plist["EnvironmentVariables"]["LAKEHOUSE_NATIVE_LOG"] == str(native)
    assert backend.native_log_path(system=True, run_as="ops") == native
    assert backend.native_log_path(system=False, run_as=None) == _native(tmp_path)
    assert plist["ExitTimeOut"] == SERVICE_STOP_SECONDS
    assert plist["ProgramArguments"] == WRAPPED and (plist["UserName"], plist["GroupName"]) == ("ops", "staff")


def test_launchd_service_makes_the_native_log_folder_before_launchd_loads_it(tmp_path: Path) -> None:
    """launchd creates the native file but not its folder: `install_user` makes the folder before `bootstrap` (owner
    decision O15)."""
    seen: list[bool] = []

    def run(args: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if list(args)[1:2] == ["bootstrap"]:
            seen.append(_native(tmp_path).parent.is_dir())
        return subprocess.CompletedProcess(list(args), 113 if list(args)[1:2] == ["print"] else 0, "", "")

    LaunchdService(command=WRAPPED, run=run, tool=str, home=tmp_path, uid=501, native_log=True).install_user(env=ENV)
    assert seen == [True]


def test_launchd_service_status_reads_the_number_of_a_named_exit_code(tmp_path: Path) -> None:
    """`launchctl print` says `last exit code = 78: EX_CONFIG` for a service that launchd could not start; the status
    keeps the number, which `doctor` explains (owner decision O15)."""
    shown = "\tstate = spawn scheduled\n\truns = 7\n\tlast exit code = 78: EX_CONFIG\n"

    loaded = [False]  # launchd holds the service from its `bootstrap` to its `bootout`

    def run(args: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        verb = list(args)[1]
        if verb in ("bootstrap", "bootout"):
            loaded[0] = verb == "bootstrap"
        if verb == "print":
            return subprocess.CompletedProcess(list(args), 0 if loaded[0] else 113, shown if loaded[0] else "", "")
        return subprocess.CompletedProcess(list(args), 0, "", "")

    backend = LaunchdService(command=WRAPPED, run=run, tool=str, home=tmp_path, uid=501)
    backend.install_user(env=ENV)
    status = backend.status()
    assert (status.running, status.last_result, status.restarts) == (False, "78", 6)


def test_only_launchd_has_a_native_log_file(tmp_path: Path) -> None:
    """systemd keeps the wrapper's own output in its journal, and Task Scheduler keeps none (spec §5)."""
    assert SystemdService(command=WRAPPED, home=tmp_path).native_log_path(system=True, run_as="ops") is None
    assert WindowsService(command=WRAPPED, user=r"host\ops").native_log_path(system=True, run_as=r"host\ops") is None
    assert LaunchdService(command=WRAPPED, home=tmp_path).native_log_path(system=False, run_as=None) is None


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
    assert entry_arguments([python, SAFE_PATH, "-m", "lakehouse.cli", "run"], {})[0] == python


# The ids name the OS managers: an id `linux` or `windows` would read as the conftest's OS-test marker and skip.
@pytest.mark.parametrize(
    "platform",
    [pytest.param("darwin", id="launchd"), pytest.param("linux", id="systemd"), pytest.param("win32", id="tasks")],
)
def test_each_service_starts_in_the_working_folder(tmp_path: Path, platform: str) -> None:
    """Owner decision O16: the OS manager starts the web service in the install root, not in `/` or
    `C:\\Windows\\System32`, so a Run-button run that the web process starts does not either. `service_for_host` hands
    the folder to the backend; without one the definition names none, as before."""
    root = tmp_path / "install"

    def rendered(working_dir: Path | None) -> str | None:
        backend = service_for_host(command=WRAPPED, platform=platform, has_systemd=True, working_dir=working_dir)
        [(name, data)] = backend.render(system=False, env=ENV).items()
        if name.endswith(".plist"):
            return plistlib.loads(data).get("WorkingDirectory")
        if name.endswith(".xml"):
            exec_: Any = ElementTree.fromstring(data).find("t:Actions/t:Exec", NS)
            assert [child.tag.split("}")[1] for child in exec_][:2] == ["Command", "Arguments"]
            return exec_.findtext("t:WorkingDirectory", namespaces=NS)
        found = re.search(r"^WorkingDirectory=(.*)$", data.decode("utf-8"), re.MULTILINE)
        return found.group(1) if found else None

    assert rendered(root) == str(root)
    assert rendered(None) is None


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


def test_a_macos_system_service_makes_its_native_folder_before_the_root_helper(tmp_path: Path) -> None:
    """The native capture's folder is made as the operator, never by a root step (O12, O15), and before the root helper
    loads the LaunchDaemon (O19); there are no printed root steps on macOS."""
    (tmp_path / "homes" / "ops").mkdir(parents=True)
    world = HelperWorld()
    launchd = LaunchdService(
        command=WRAPPED,
        run=launchctl(loaded=False),
        tool=str,
        home=tmp_path,
        native_log=True,
        home_of=_homes(tmp_path),
        system_dir=tmp_path / "LaunchDaemons",
    )
    assert not isinstance(launchd, StagedService)
    assert launchd.apply_system(env=ENV, run_as="ops", helper=world.helper()).state == "applied"
    assert _native(tmp_path / "homes" / "ops").parent.is_dir()
    [(argv, plist)] = world.runs()
    assert argv[3:] == ["install", SERVICE_NAME] and plist is not None and b"<key>UserName</key>" in plist


def test_posix_system_services_install_the_staged_file_through_the_check(tmp_path: Path) -> None:
    """Root installs the staged unit only from a checked copy (owner decision O12): no `sudo cp` of a file that the
    operator's account can still change."""
    units = Path("/etc/systemd/system")
    systemd = SystemdService(command=WRAPPED, home=tmp_path, system_dir=units)
    unit_steps = systemd.stage_system(env=ENV, run_as="ops", folder=tmp_path / "staged-units")
    [unit] = unit_steps.files
    digest = hashlib.sha256(unit.read_bytes()).hexdigest()
    assert unit_steps.commands == (
        verified_root_copy(unit, units / unit.name, digest=digest, group="root", sha256="sha256sum"),
        "sudo systemctl daemon-reload",
        f"sudo systemctl enable --now {unit.name}",
    )


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's account needs a POSIX user database")
def test_a_user_mode_service_native_folder_names_the_real_uids_account_not_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reviews A and B, outside round 2 of Task 28: the user-mode service names the real uid's account, as the root
    helper does (O19-IMPL-20)."""
    assert sys.platform != "win32"  # tells the type checker that this is the POSIX branch
    import pwd

    real = pwd.getpwuid(os.getuid()).pw_name
    monkeypatch.setenv("USER", f"{real}-other")
    monkeypatch.setenv("LOGNAME", f"{real}-other")
    backend = LaunchdService(
        command=WRAPPED, run=launchctl(loaded=False), tool=str, home=tmp_path / "absent", native_log=True
    )
    with pytest.raises(ValueError, match=rf"of the run-as account {re.escape(repr(real))} does not exist"):
        backend.install_user(env=ENV)


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's home needs a POSIX user database")
def test_a_user_mode_service_uses_the_real_uids_home_not_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The user-mode LaunchAgent, its native capture and the systemd --user unit are in the real uid's home, not in
    HOME (review A, round 3 of Task 28)."""
    assert sys.platform != "win32"  # tells the type checker that this is the POSIX branch
    import pwd

    other = tmp_path / "other-home"
    monkeypatch.setenv("HOME", str(other))
    real = Path(pwd.getpwuid(os.getuid()).pw_dir)
    native = LaunchdService(command=WRAPPED, native_log=True).native_log_path(system=False, run_as=None)
    assert native is not None and native.is_relative_to(real) and not native.is_relative_to(other)

    name = f"lakehouse-home-probe-{os.getpid()}"
    folder = other / ".config" / "systemd" / "user"
    folder.mkdir(parents=True)
    (folder / f"{name}.service").write_text("[Service]\n", encoding="utf-8")

    def run(argv: Sequence[str], **_: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(list(argv), 0, "", "")

    status = SystemdService(name=name, command=WRAPPED, run=run, tool=str, system_dir=tmp_path / "none").status()
    assert status.installed is False
