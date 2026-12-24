"""Scheduling backends, rendered and installed with a recorded `subprocess.run` (spec §17.5, §18, §20; plan Task 24).
The real installs on each OS are `tests/os/test_schedule_*.py`."""

from __future__ import annotations

import os
import plistlib
import re
import shlex
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from defusedxml import ElementTree
from helperkit import HelperWorld, launchctl

from lakehouse.limits import OPEN_FILES_TARGET
from lakehouse.schedule.base import (
    STOP_GRACE_SECONDS,
    TASK_NAME,
    account_home,
    backend_for_host,
    check_env,
    command_line,
    next_run,
    parse_cron,
)
from lakehouse.schedule.cron import CronBackend, render_cron_file, render_cron_line
from lakehouse.schedule.hf_jobs import HfJobsSchedule
from lakehouse.schedule.launchd import LaunchdBackend, render_plist
from lakehouse.schedule.systemd import SystemdBackend, render_units, working_directory_lines
from lakehouse.schedule.windows import WindowsBackend, entry_arguments, render_task_xml
from lakehouse.services.schedule import last_result_text
from lakehouse.wrapper.release import SAFE_PATH

COMMAND = ["C:/Program Files/Python/python.exe", SAFE_PATH, "-m", "lakehouse.cli", "run", "--trigger", "schedule"]
ENV = {"LAKEHOUSE_LAKE_ROOT": "D:/My Lake", "HF_HOME": "/Volumes/Development/hf"}
NS = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}


class Recorder:
    """A `subprocess.run` stand-in: records each call and answers from a table of (argv prefix -> result)."""

    def __init__(self, answers: dict[tuple[str, ...], tuple[int, str]] | None = None) -> None:
        self.calls: list[list[str]] = []
        self.inputs: list[str | None] = []
        self.answers = answers or {}

    def __call__(self, args: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        assert kwargs.get("shell", False) is False  # never through a shell (§20)
        argv = list(args)
        self.calls.append(argv)
        self.inputs.append(kwargs.get("input"))
        code, out = next((v for k, v in self.answers.items() if tuple(argv[: len(k)]) == k), (0, ""))
        if code != 0 and kwargs.get("check"):
            raise subprocess.CalledProcessError(code, argv, out, "")
        return subprocess.CompletedProcess(argv, code, out, "")


# --- cron, env -------------------------------------------------------------------------------------------------------


def test_parse_cron_and_macros() -> None:
    spec = parse_cron("*/15 6-8 * * 1,3")
    assert spec.minutes == (0, 15, 30, 45) and spec.hours == (6, 7, 8) and spec.weekdays == (1, 3)
    assert parse_cron("@daily").minutes == (0,) and parse_cron("@daily").hours == (0,)
    assert parse_cron("0 0 * * 7").weekdays == (0,)  # 7 is Sunday too
    for bad in ("61 * * * *", "* * *", "a * * * *", "*/0 * * * *"):
        with pytest.raises(ValueError, match="cron"):
            parse_cron(bad)


def test_next_run() -> None:
    after = datetime(2026, 10, 27, 6, 30, tzinfo=UTC)  # a Tuesday
    assert next_run(parse_cron("0 6 * * *"), after) == datetime(2026, 10, 28, 6, 0, tzinfo=UTC)
    assert next_run(parse_cron("45 6 * * *"), after) == datetime(2026, 10, 27, 6, 45, tzinfo=UTC)
    assert next_run(parse_cron("0 9 * * 1"), after) == datetime(2026, 11, 2, 9, 0, tzinfo=UTC)
    # both day fields restricted: either one matches (cron's rule)
    assert next_run(parse_cron("0 0 1 * 3"), after) == datetime(2026, 10, 28, 0, 0, tzinfo=UTC)


def test_render_env_no_secrets(tmp_path: Path) -> None:
    assert check_env(ENV) == dict(sorted(ENV.items()))
    for key in ("HF_TOKEN", "PINING_FOR_THE_DATA_TOKEN", "HF_S3_SECRET_ACCESS_KEY", "HF_S3_ACCESS_KEY_ID", "PASSWORD"):
        with pytest.raises(ValueError, match="secret"):
            check_env({**ENV, key: "x"})
    with pytest.raises(ValueError, match="line break"):
        check_env({"LAKEHOUSE_LAKE_ROOT": "a\nb"})
    # a secret-like key raises before anything is written
    run = Recorder()
    backend = SystemdBackend(command=COMMAND, run=run, tool=str, home=tmp_path)
    with pytest.raises(ValueError, match="secret"):
        backend.install("0 6 * * *", system=False, env={**ENV, "GITHUB_TOKEN": "x"})
    assert run.calls == [] and list(tmp_path.rglob("*")) == []


# --- renders ---------------------------------------------------------------------------------------------------------


def _task(xml: str) -> Any:
    return ElementTree.fromstring(xml.encode("utf-16"))


def test_render_windows_task() -> None:
    xml = render_task_xml("30 6 * * *", command=COMMAND, env=ENV, system=False, run_as=None, user="LAPTOP\\karsten")
    task = _task(xml)
    action = task.find("t:Actions/t:Exec", NS)
    assert action is not None
    assert action.findtext("t:Command", namespaces=NS) == COMMAND[0]
    arguments = action.findtext("t:Arguments", namespaces=NS) or ""
    assert arguments.startswith('"-P" "-m" "lakehouse.schedule.windows"')  # the entry itself starts with -P (O16)
    assert '"--env" "LAKEHOUSE_LAKE_ROOT=D:/My Lake"' in arguments
    assert arguments.endswith('"--" "run" "--trigger" "schedule"')
    assert "cron: 30 6 * * *" in (task.findtext("t:RegistrationInfo/t:Description", namespaces=NS) or "")
    [trigger] = task.findall("t:Triggers/t:CalendarTrigger", NS)
    assert (trigger.findtext("t:StartBoundary", namespaces=NS) or "").endswith("T06:30:00")
    assert trigger.find("t:ScheduleByDay", NS) is not None
    weekly = _task(render_task_xml("0 18 * * 1,5", command=COMMAND, env={}, system=False, run_as=None, user="u"))
    days = weekly.find("t:Triggers/t:CalendarTrigger/t:ScheduleByWeek/t:DaysOfWeek", NS)
    assert days is not None and [d.tag.split("}")[1] for d in days] == ["Monday", "Friday"]
    every = _task(render_task_xml("*/15 * * * *", command=COMMAND, env={}, system=False, run_as=None, user="u"))
    assert every.findtext("t:Triggers/t:CalendarTrigger/t:Repetition/t:Interval", namespaces=NS) == "PT15M"
    with pytest.raises(ValueError, match="Task Scheduler"):
        render_task_xml("7,8,9 * * * *", command=COMMAND, env={}, system=False, run_as=None, user="u")


def test_render_plist() -> None:
    plist = plistlib.loads(
        render_plist("30 6 * * 1", label=TASK_NAME, command=COMMAND, env=ENV, system=False, run_as=None)
    )
    assert plist["Label"] == TASK_NAME and plist["ProgramArguments"] == COMMAND
    assert plist["EnvironmentVariables"] == ENV
    assert plist["StartCalendarInterval"] == [{"Minute": 30, "Hour": 6, "Weekday": 1}]
    assert "UserName" not in plist
    both = plistlib.loads(
        render_plist("0 0 1 * 3", label=TASK_NAME, command=COMMAND, env={}, system=False, run_as=None)
    )
    assert both["StartCalendarInterval"] == [{"Minute": 0, "Hour": 0, "Day": 1}, {"Minute": 0, "Hour": 0, "Weekday": 3}]


def test_render_systemd() -> None:
    service, timer = render_units("30 6 * * 1,5", name=TASK_NAME, command=COMMAND, env=ENV, system=False, run_as=None)
    assert "ExecStart='C:/Program Files/Python/python.exe' -P -m lakehouse.cli run --trigger schedule" in service
    assert 'Environment="LAKEHOUSE_LAKE_ROOT=D:/My Lake"' in service and "Type=oneshot" in service
    assert "OnCalendar=Mon,Fri *-*-* 06:30:00" in timer and "cron: 30 6 * * 1,5" in timer
    assert "User=" not in service
    _, both = render_units("0 0 1 * 3", name=TASK_NAME, command=COMMAND, env={}, system=False, run_as=None)
    assert "OnCalendar=*-*-01 00:00:00" in both and "OnCalendar=Wed *-*-* 00:00:00" in both


@pytest.mark.parametrize(
    ("start_monotonic", "result", "last_result"),
    [
        ("0", "success", None),
        ("", "success", None),
        ("123456789", "success", "success"),
        ("98765", "exit-code", "exit-code"),
    ],
    ids=["never-started", "no-start-time", "started-ok", "started-failed"],
)
def test_a_systemd_unit_that_never_started_has_no_last_result(
    tmp_path: Path, start_monotonic: str, result: str, last_result: str | None
) -> None:
    """systemd gives `Result=success` also for a service that never started (reviewer A, CALT-AM1-IMPL-A-r2 C7), so
    a fresh install showed "ok" for a schedule that had not run. The start time of the main process says whether it
    ran: 0 (or none) is never."""
    SystemdBackend(command=COMMAND, run=Recorder(), tool=str, home=tmp_path).install("0 3 * * *", system=False, env=ENV)
    show = ("systemctl", "--user", "show", "-p")
    run = Recorder(
        {
            ("systemctl", "--user", "is-enabled"): (0, "enabled\n"),
            (*show, "Result"): (0, f"{result}\n"),
            (*show, "ExecMainStartTimestampMonotonic"): (0, f"{start_monotonic}\n"),
        }
    )
    status = SystemdBackend(command=COMMAND, run=run, tool=str, home=tmp_path).status()
    assert (status.installed, status.enabled, status.cron) == (True, True, "0 3 * * *")
    assert status.last_result == last_result


def test_stop_grace_is_explicit() -> None:
    """A stopped run publishes its pending work at the run end (T3 spec D1). launchd's own ExitTimeOut is
    "system-defined" (launchd.plist(5)), so the rendered plist and systemd unit name the grace explicitly: 60 s
    between SIGTERM and SIGKILL (owner decision, 2026-10-31)."""
    assert STOP_GRACE_SECONDS == 60
    for system in (False, True):
        run_as = "karsten" if system else None
        plist = plistlib.loads(
            render_plist("30 6 * * 1", label=TASK_NAME, command=COMMAND, env={}, system=system, run_as=run_as)
        )
        assert plist["ExitTimeOut"] == STOP_GRACE_SECONDS
        service, _ = render_units("30 6 * * 1", name=TASK_NAME, command=COMMAND, env={}, system=system, run_as=run_as)
        assert f"TimeoutStopSec={STOP_GRACE_SECONDS}" in service.splitlines()


def test_the_schedule_plist_has_normal_priority() -> None:
    """Owner decision O20 (local-install spec §7): launchd gives a `Background` job scheduling priority 4, and the
    nightly's compute then takes about 4.7 times as long as with `Standard` (priority 20, measured on the Mac on
    2026-12-22). The run is one heavy process on a machine with no other work at that hour, so the LaunchDaemon and
    the LaunchAgent have `Standard`, as the web service has."""
    for system in (False, True):
        run_as = "karsten" if system else None
        plist = plistlib.loads(
            render_plist("0 3 * * *", label=TASK_NAME, command=COMMAND, env={}, system=system, run_as=run_as)
        )
        assert plist["ProcessType"] == "Standard", f"system={system}"


def test_plist_raises_the_soft_open_file_limit_only() -> None:
    """launchd gives a task a soft open-file limit of 256 (T12 spec D2). The plist raises the soft limit to the target
    and leaves launchd's unlimited hard limit alone (Reviewer B T12-SPEC-04)."""
    for system in (False, True):
        run_as = "karsten" if system else None
        plist = plistlib.loads(
            render_plist("30 6 * * 1", label=TASK_NAME, command=COMMAND, env={}, system=system, run_as=run_as)
        )
        assert plist["SoftResourceLimits"] == {"NumberOfFiles": OPEN_FILES_TARGET}
        assert "HardResourceLimits" not in plist


def test_unit_sets_limit_nofile() -> None:
    """The systemd unit names the open-file limit: soft 65,536, hard 524,288 (systemd's own default hard limit)."""
    for system in (False, True):
        run_as = "karsten" if system else None
        service, _ = render_units("30 6 * * 1", name=TASK_NAME, command=COMMAND, env={}, system=system, run_as=run_as)
        assert f"LimitNOFILE={OPEN_FILES_TARGET}:524288" in service.splitlines()


def test_render_cron() -> None:
    line = render_cron_line("30 6 * * *", name=TASK_NAME, command=COMMAND, env=ENV)
    assert line.startswith("30 6 * * * env HF_HOME=/Volumes/Development/hf 'LAKEHOUSE_LAKE_ROOT=D:/My Lake' ")
    assert "lakehouse.cli run --trigger schedule" in line and line.endswith(f"# {TASK_NAME}")
    system = render_cron_file("30 6 * * *", name=TASK_NAME, command=COMMAND, env={}, run_as="karsten")
    assert "\n30 6 * * * karsten " in system


def test_render_system_runs_as_user(tmp_path: Path) -> None:
    """§18, §20: a system-level task runs as the operator, never as root, with no stored password."""
    task = _task(render_task_xml("0 6 * * *", command=COMMAND, env={}, system=True, run_as="MINI\\ops", user="admin"))
    assert task.findtext("t:Principals/t:Principal/t:UserId", namespaces=NS) == "MINI\\ops"
    assert task.findtext("t:Principals/t:Principal/t:LogonType", namespaces=NS) == "S4U"
    assert task.findtext("t:Principals/t:Principal/t:RunLevel", namespaces=NS) == "LeastPrivilege"
    plist = plistlib.loads(
        render_plist("0 6 * * *", label=TASK_NAME, command=COMMAND, env={}, system=True, run_as="ops:staff")
    )
    assert (plist["UserName"], plist["GroupName"]) == ("ops", "staff")
    service, _ = render_units("0 6 * * *", name=TASK_NAME, command=COMMAND, env={}, system=True, run_as="ops")
    assert "User=ops" in service and "Group=ops" in service
    for backend in (
        WindowsBackend(command=COMMAND, run=Recorder(), tool=str),
        LaunchdBackend(command=COMMAND, run=Recorder(), tool=str, home=tmp_path, system_dir=tmp_path / "daemons"),
        SystemdBackend(command=COMMAND, run=Recorder(), tool=str, home=tmp_path, system_dir=tmp_path / "system"),
        CronBackend(command=COMMAND, run=Recorder(), tool=str, system_dir=tmp_path / "cron.d"),
    ):
        with pytest.raises(ValueError, match="run_as"):
            backend.install("0 6 * * *", system=True, env={})
        for name in ("root", "SYSTEM", "NT AUTHORITY\\SYSTEM"):
            with pytest.raises(ValueError, match="root"):
                backend.install("0 6 * * *", system=True, env={}, run_as=name)


def test_system_install_never_opens_the_lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """`install(system=True)` only writes and loads the task definition: any storage call fails the test."""
    import lakehouse.storage.local as local
    import lakehouse.storage.roots as roots

    def refuse(*_: object, **__: object) -> None:
        raise AssertionError("install touched the lake")

    monkeypatch.setattr(local.LocalStorage, "__init__", refuse)
    monkeypatch.setattr(roots, "resolve_roots", refuse)
    gone = Recorder({("launchctl", "print"): (113, "")})  # after the bootout launchd holds no job
    LaunchdBackend(command=COMMAND, run=gone, tool=str, home=tmp_path, system_dir=tmp_path / "d").install(
        "0 6 * * *", system=True, env=ENV, run_as="ops"
    )
    SystemdBackend(command=COMMAND, run=Recorder(), tool=str, home=tmp_path, system_dir=tmp_path / "s").install(
        "0 6 * * *", system=True, env=ENV, run_as="ops"
    )
    WindowsBackend(command=COMMAND, run=Recorder(), tool=str).install(
        "0 6 * * *", system=True, env=ENV, run_as="MINI\\ops"
    )


def test_missed_runs_coalesce() -> None:
    """§17.5: a missed run is not replayed, and at most one run starts on wake."""
    task = _task(render_task_xml("0 6 * * *", command=COMMAND, env={}, system=False, run_as=None, user="u"))
    assert task.findtext("t:Settings/t:StartWhenAvailable", namespaces=NS) == "true"
    assert task.findtext("t:Settings/t:MultipleInstancesPolicy", namespaces=NS) == "IgnoreNew"
    _, timer = render_units("0 6 * * *", name=TASK_NAME, command=COMMAND, env={}, system=False, run_as=None)
    assert "Persistent=true" in timer
    plist = plistlib.loads(
        render_plist("0 6 * * *", label=TASK_NAME, command=COMMAND, env={}, system=False, run_as=None)
    )
    assert "StartCalendarInterval" in plist and "StartInterval" not in plist  # launchd coalesces missed calendar runs


# --- installs with a recorded subprocess -----------------------------------------------------------------------------


def test_install_idempotent(tmp_path: Path) -> None:
    """Installing twice gives one task definition; status reads it back; uninstall removes it."""
    run = Recorder()
    systemd = SystemdBackend(command=COMMAND, run=run, tool=str, home=tmp_path)
    systemd.install("0 6 * * *", system=False, env=ENV)
    systemd.install("0 7 * * *", system=False, env=ENV)
    units = tmp_path / ".config" / "systemd" / "user"
    assert sorted(p.name for p in units.iterdir()) == [f"{TASK_NAME}.service", f"{TASK_NAME}.timer"]
    assert "OnCalendar=*-*-* 07:00:00" in (units / f"{TASK_NAME}.timer").read_text(encoding="utf-8")
    assert ["systemctl", "--user", "enable", "--now", f"{TASK_NAME}.timer"] in run.calls
    status = systemd.status()
    assert (status.backend, status.installed, status.cron) == ("systemd", True, "0 7 * * *")
    systemd.uninstall()
    assert not (units / f"{TASK_NAME}.timer").exists()

    # nothing loaded yet: bootout fails, install goes on; `print` finds no job, so install does not wait
    launchd_run = Recorder({("launchctl", "bootout"): (5, ""), ("launchctl", "print"): (113, "")})
    launchd = LaunchdBackend(command=COMMAND, run=launchd_run, tool=str, home=tmp_path, uid=501)
    launchd.install("0 6 * * *", system=False, env=ENV)
    launchd.install("0 6 * * *", system=False, env=ENV)
    agent = tmp_path / "Library" / "LaunchAgents" / f"{TASK_NAME}.plist"
    assert agent.is_file() and launchd.status().cron == "0 6 * * *"
    assert launchd_run.calls.count(["launchctl", "bootstrap", "gui/501", str(agent)]) == 2

    win_run = Recorder()
    windows = WindowsBackend(command=COMMAND, run=win_run, tool=str)
    windows.install("0 6 * * *", system=False, env=ENV)
    windows.install("0 6 * * *", system=False, env=ENV)
    creates = [c for c in win_run.calls if c[:2] == ["schtasks", "/Create"]]
    assert len(creates) == 2 and all("/F" in c and c[c.index("/TN") + 1] == TASK_NAME for c in creates)

    cron_run = Recorder({("crontab", "-l"): (0, "5 4 * * * other-job\n")})
    crontab = CronBackend(command=COMMAND, run=cron_run, tool=str)
    crontab.install("0 6 * * *", system=False, env=ENV)
    written = [text for text in cron_run.inputs if text]
    assert written and written[-1].count(f"# {TASK_NAME}") == 1 and "5 4 * * * other-job" in written[-1]


def test_backend_for_host() -> None:
    assert type(backend_for_host(platform="win32")).__name__ == "WindowsBackend"
    assert type(backend_for_host(platform="darwin")).__name__ == "LaunchdBackend"
    assert type(backend_for_host(platform="linux", has_systemd=True)).__name__ == "SystemdBackend"
    assert type(backend_for_host(platform="linux", has_systemd=False)).__name__ == "CronBackend"


# --- HF --------------------------------------------------------------------------------------------------------------


class FakeHfApi:
    """Records every call; refuses any call that creates a job or carries secrets."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def __getattr__(self, name: str) -> Any:
        def call(*args: object, **kwargs: Any) -> Any:
            assert not args, "keyword arguments only"
            assert "secrets" not in kwargs, f"{name} was given secrets"
            assert not name.startswith(("create_", "run_")), f"{name} creates a job"
            self.calls.append((name, kwargs))
            if name == "inspect_scheduled_job":
                return _scheduled(suspend=False)
            if name == "trigger_scheduled_job":
                return type("JobInfo", (), {"id": "job-42"})()
            if name == "inspect_job":
                return type("JobInfo", (), {"status": type("S", (), {"stage": "COMPLETED"})()})()
            return None

        return call


def _scheduled(*, suspend: bool) -> Any:
    last = type("Last", (), {"id": "job-41", "at": datetime(2026, 10, 27, 6, tzinfo=UTC)})()
    status = type("Status", (), {"last_job": last, "next_job_run_at": datetime(2026, 10, 28, 6, tzinfo=UTC)})()
    return type("ScheduledJobInfo", (), {"schedule": "0 6 * * *", "suspend": suspend, "status": status})()


def test_hf_schedule_never_sends_secrets() -> None:
    api = FakeHfApi()
    schedule = HfJobsSchedule(api, "sched-1")  # type: ignore[arg-type]
    schedule.reschedule("0 7 * * *")
    schedule.suspend()
    schedule.resume()
    assert schedule.trigger() == "job-42"
    status = schedule.status()
    assert (status.backend, status.installed, status.enabled, status.cron) == ("hf_jobs", True, True, "0 6 * * *")
    assert status.next_run == datetime(2026, 10, 28, 6, tzinfo=UTC) and status.last_result == "COMPLETED"
    names = [name for name, _ in api.calls]
    assert names[:4] == [
        "update_scheduled_job_schedule",
        "suspend_scheduled_job",
        "resume_scheduled_job",
        "trigger_scheduled_job",
    ]
    assert all(kwargs.get("scheduled_job_id", "sched-1") == "sched-1" for _, kwargs in api.calls)
    with pytest.raises(ValueError, match="cron"):
        schedule.reschedule("not a cron")


def test_from_env_prefers_the_jobs_token_then_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """`from_env` builds the Jobs-API client from `LAKEHOUSE_HF_JOBS_TOKEN` (the confined job-control token), and
    falls back to `HF_TOKEN` only when the jobs token is unset (the single-token org / lake-only case). The job id
    comes from `LAKEHOUSE_HF_SCHEDULED_JOB_ID`."""
    import lakehouse.schedule.hf_jobs as hf_jobs

    seen: list[str | None] = []

    def fake_api(token: str | None = None) -> FakeHfApi:
        seen.append(token)
        return FakeHfApi()

    monkeypatch.setattr(hf_jobs, "HfApi", fake_api)

    full = {"LAKEHOUSE_HF_JOBS_TOKEN": "jobs", "HF_TOKEN": "lake", "LAKEHOUSE_HF_SCHEDULED_JOB_ID": "s"}
    hf_jobs.HfJobsSchedule.from_env(full)
    assert seen[-1] == "jobs"  # the jobs token wins over the lake token
    hf_jobs.HfJobsSchedule.from_env({"HF_TOKEN": "lake", "LAKEHOUSE_HF_SCHEDULED_JOB_ID": "s"})
    assert seen[-1] == "lake"  # falls back to HF_TOKEN when the jobs token is unset
    with pytest.raises(ValueError, match="no scheduled job id"):
        hf_jobs.HfJobsSchedule.from_env({"LAKEHOUSE_HF_JOBS_TOKEN": "jobs"})  # a missing job id is a loud failure


def test_tools_are_absolute_system_paths() -> None:
    """A planted `schtasks` or `crontab` on PATH is never run: each tool resolves to its fixed system path."""
    from lakehouse.schedule.base import _TOOLS, resolve_tool  # pyright: ignore[reportPrivateUsage]

    resolved = 0
    for name in _TOOLS:
        try:
            path = resolve_tool(name)
        except FileNotFoundError:
            continue  # a tool of another OS
        assert Path(path).is_absolute() and Path(path).is_file()
        resolved += 1
    assert resolved >= 1  # every CI host has its own scheduler tool


def test_cron_escapes_percent() -> None:
    line = render_cron_line("0 6 * * *", name=TASK_NAME, command=[*COMMAND, "--note", "100%"], env={})
    assert r"100\%" in line  # cron reads an unescaped % as a line break


def test_hf_trigger_refusal_is_an_http_status_error() -> None:
    """A trigger that HF refuses (for example under `--no-concurrency` while a run is active) reaches the services as
    `HttpStatusError`, so the Ops page can show it (the services never import huggingface_hub)."""
    import httpx2
    from huggingface_hub.errors import HfHubHTTPError

    from lakehouse.errors import HttpStatusError

    class Busy(FakeHfApi):
        def trigger_scheduled_job(self, **kwargs: Any) -> Any:
            request = httpx2.Request("POST", "https://huggingface.co/api/scheduled-jobs/sched-1/trigger")
            raise HfHubHTTPError("conflict", response=httpx2.Response(409, request=request))

    with pytest.raises(HttpStatusError) as raised:
        HfJobsSchedule(Busy(), "sched-1").trigger()  # type: ignore[arg-type]
    assert raised.value.status == 409


def test_hf_status_refusal_is_an_http_status_error() -> None:
    """A refused status read (for example the job-control token lacks job access, HTTP 403) reaches the services as
    `HttpStatusError`, so `settings.refresh` can show the schedule as unavailable and still render the config section.
    Seen to fail: leave `status()` unwrapped and the raw `HfHubHTTPError` leaks into the UI (and blanks the page)."""
    import httpx2
    from huggingface_hub.errors import HfHubHTTPError

    from lakehouse.errors import HttpStatusError

    class Forbidden(FakeHfApi):
        def inspect_scheduled_job(self, **kwargs: Any) -> Any:
            request = httpx2.Request("GET", "https://huggingface.co/api/scheduled-jobs/sched-1")
            raise HfHubHTTPError("forbidden", response=httpx2.Response(403, request=request))

    with pytest.raises(HttpStatusError) as raised:
        HfJobsSchedule(Forbidden(), "sched-1").status()  # type: ignore[arg-type]
    assert raised.value.status == 403


# --- the wrapper command and the native log (local-install spec §5, §7; plan Task 8) --------------------------------

WRAPPED = [
    "/inst/current/.venv/bin/python",
    SAFE_PATH,
    "-m",
    "lakehouse.mask",
    "--log",
    "/inst/logs/schedule.log",
    "--",
    "python",
    SAFE_PATH,
    "-m",
    "lakehouse.cli",
    "run",
    "--trigger",
    "schedule",
]
WRAP_CRON = "0 3 * * *"


def test_each_backend_renders_the_wrapper_command(tmp_path: Path) -> None:
    plist = LaunchdBackend(command=WRAPPED, home=tmp_path).render(WRAP_CRON, system=False, env=ENV)
    assert plistlib.loads(plist[f"{TASK_NAME}.plist"])["ProgramArguments"] == WRAPPED
    units = SystemdBackend(command=WRAPPED, home=tmp_path).render(WRAP_CRON, system=False, env=ENV)
    assert f"ExecStart={command_line(WRAPPED)}\n" in units[f"{TASK_NAME}.service"].decode("utf-8")
    xml = WindowsBackend(command=WRAPPED, user=r"host\ops").render(WRAP_CRON, system=False, env=ENV)
    task: Any = ElementTree.fromstring(xml[f"{TASK_NAME}.xml"])
    assert task.findtext("t:Actions/t:Exec/t:Command", namespaces=NS) == WRAPPED[0]
    arguments = shlex.split(str(task.findtext("t:Actions/t:Exec/t:Arguments", namespaces=NS)))
    # the entry applies the variables, then runs the wrapper with its arguments: the wrapper sees the variables too.
    # The entry starts with -P, so the wrapper that it runs in its own process has no working folder on sys.path (O16).
    assert arguments[:4] == [SAFE_PATH, "-m", "lakehouse.schedule.windows", "--env"]
    assert arguments[arguments.index("--") :] == ["--", *WRAPPED[2:]]
    line = CronBackend(command=WRAPPED).render(WRAP_CRON, system=False, env=ENV)["crontab"].decode("utf-8")
    assert command_line(WRAPPED).replace("%", r"\%") in line


def test_the_windows_entry_takes_only_commands_that_keep_the_working_folder_off_sys_path() -> None:
    """Owner decision O16: a Task Scheduler task without a working folder starts in `C:\\Windows\\System32`, and
    `python -m` puts that folder first on `sys.path`. The entry refuses a command without `-P`."""
    python = r"C:\inst\current\.venv\Scripts\python.exe"
    for command in ([python, "-m", "lakehouse.cli", "run"], [python, "-m", "lakehouse.mask", "--", "python"]):
        with pytest.raises(ValueError, match="-P"):
            entry_arguments(command, {})
    program, arguments = entry_arguments([python, SAFE_PATH, "-m", "lakehouse.cli", "run"], {})
    assert program == python and shlex.split(arguments) == [SAFE_PATH, "-m", "lakehouse.schedule.windows", "--", "run"]


# The ids name the OS managers: an id `linux` or `windows` would read as the conftest's OS-test marker and skip.
MANAGERS = [
    pytest.param("darwin", id="launchd"),
    pytest.param("linux", id="systemd"),
    pytest.param("win32", id="tasks"),
]


@pytest.mark.parametrize("platform", MANAGERS)
def test_each_backend_starts_the_task_in_the_working_folder(tmp_path: Path, platform: str) -> None:
    """Owner decision O16: the OS manager starts the task in the install root, not in `/` or `C:\\Windows\\System32`.
    `backend_for_host` hands the folder to the backend; without one the definition names none, as before. cron has no
    such key: its line runs in the home folder, and `-P` keeps that folder off `sys.path`."""
    root = tmp_path / "install"

    def rendered(working_dir: Path | None) -> str | None:
        backend = backend_for_host(platform=platform, has_systemd=True, command=WRAPPED, working_dir=working_dir)
        files = backend.render(WRAP_CRON, system=False, env=ENV)
        name = next(n for n in files if n.endswith((".plist", ".xml", ".service")))  # the file with the action
        data = files[name]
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


def _systemd_unit(folder: Path) -> str:
    service, _timer = render_units(
        WRAP_CRON, name=TASK_NAME, command=WRAPPED, env={}, system=False, run_as=None, working_dir=folder
    )
    return service


def test_the_systemd_working_folder_keeps_a_percent_sign(tmp_path: Path) -> None:
    """systemd reads `%` in `WorkingDirectory=` as a specifier, so a folder's `%` is doubled (owner decision O16)."""
    assert f"WorkingDirectory={tmp_path / '50'}%%\n" in _systemd_unit(tmp_path / "50%")


@pytest.mark.parametrize("name", ["x\nExecStartPre=/bin/false", "x\rExecStartPre=/bin/false", "x\x00y"])
def test_the_systemd_working_folder_refuses_a_line_break_or_a_nul(tmp_path: Path, name: str) -> None:
    """A line break would end `WorkingDirectory=` and start another setting, and a NUL ends the text early: a folder
    with one is refused, so no unit gets a setting that its folder smuggled in (owner decision O16)."""
    with pytest.raises(ValueError, match="line break or a NUL"):
        _systemd_unit(tmp_path / name)


def test_the_systemd_working_folder_refuses_a_trailing_backslash() -> None:
    """systemd joins a line that ends in a backslash with the next one, so `WorkingDirectory=/srv/lake\\` would swallow
    the next setting (review A-T25-02). A folder whose name ends in a backslash is refused (owner decision O16). A
    POSIX path on every OS: on Windows a backslash is a separator, so no Windows name ends with one."""
    with pytest.raises(ValueError, match="backslash"):
        working_directory_lines(PurePosixPath("/srv/lake\\"))


def test_the_systemd_working_folder_must_be_absolute() -> None:
    """systemd takes only an absolute `WorkingDirectory=` (or `~`); a relative folder is refused at render time, not
    found later as a unit that systemd will not load (owner decision O16)."""
    with pytest.raises(ValueError, match="absolute"):
        _systemd_unit(Path("relative") / "install")


def _native(home: Path) -> Path:
    return home / "Library" / "Logs" / "lakehouse" / f"{TASK_NAME}.native.log"


def test_launchd_renders_the_side_file_and_the_native_log_keys(tmp_path: Path) -> None:
    """launchd's native capture is in the run-as account's ~/Library/Logs/lakehouse on the internal disk: macOS does not
    let launchd create it on the Mac's external `Development` disk, and the task then never starts (owner decision
    O15). System mode takes the run-as account's home, user mode the backend's own; no install, no capture."""
    homes = tmp_path / "homes"
    backend = LaunchdBackend(command=WRAPPED, home=tmp_path / "me", native_log=True, home_of=lambda user: homes / user)
    files = backend.render(WRAP_CRON, system=True, env=ENV, run_as="ops:staff")
    assert list(files) == [f"{TASK_NAME}.plist", f"{TASK_NAME}.cron"]
    plist = plistlib.loads(files[f"{TASK_NAME}.plist"])
    assert plist["StandardOutPath"] == plist["StandardErrorPath"] == str(_native(homes / "ops"))
    assert plist["EnvironmentVariables"]["LAKEHOUSE_NATIVE_LOG"] == str(_native(homes / "ops"))
    assert files[f"{TASK_NAME}.cron"] == f"{WRAP_CRON}\n".encode()
    user = plistlib.loads(backend.render(WRAP_CRON, system=False, env=ENV)[f"{TASK_NAME}.plist"])
    assert user["StandardOutPath"] == str(_native(tmp_path / "me"))
    bare = LaunchdBackend(command=WRAPPED, home=tmp_path).render(WRAP_CRON, system=False, env=ENV)
    assert "StandardOutPath" not in plistlib.loads(bare[f"{TASK_NAME}.plist"])


def test_launchd_makes_the_native_log_folder_before_launchd_loads_the_task(tmp_path: Path) -> None:
    """launchd creates the native file but not its folder. The install makes the folder as the run-as account: in user
    mode before `bootstrap`, in system mode before it calls the root helper (owner decisions O15, O19)."""
    folder = _native(tmp_path).parent
    seen: list[bool] = []

    def run(args: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        if list(args)[1:2] == ["bootstrap"]:
            seen.append(folder.is_dir())
        return subprocess.CompletedProcess(list(args), 113 if list(args)[1:2] == ["print"] else 0, "", "")

    LaunchdBackend(command=WRAPPED, run=run, tool=str, home=tmp_path, uid=501, native_log=True).install(
        WRAP_CRON, system=False, env=ENV
    )
    assert seen == [True]
    homes = tmp_path / "homes"
    (homes / "ops").mkdir(parents=True)
    world = HelperWorld()
    made: list[bool] = []
    helper_run = world.run

    def helper_sees(argv: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        made.append(_native(homes / "ops").parent.is_dir())
        return helper_run(argv, **kwargs)

    world.run = helper_sees  # type: ignore[method-assign]
    system = LaunchdBackend(
        command=WRAPPED,
        run=launchctl(loaded=False),
        tool=str,
        home=tmp_path,
        native_log=True,
        home_of=lambda user: homes / user,
        system_dir=tmp_path / "d",
    )
    assert system.apply_system(WRAP_CRON, env=ENV, run_as="ops", helper=world.helper()).state == "applied"
    assert made[-1] is True and world.runs()[0][0][3] == "install"


def test_a_native_log_folder_that_the_install_cannot_make_stops_with_the_account(tmp_path: Path) -> None:
    """A home that does not exist, or a file where the folder must be: the system-mode install stops and names the
    account that must make the folder, before it calls the root helper (owner decisions O15, O19)."""
    homes, world = tmp_path / "homes", HelperWorld()

    def apply(user: str) -> None:
        backend = LaunchdBackend(
            command=WRAPPED,
            run=launchctl(loaded=False),
            tool=str,
            home=tmp_path,
            native_log=True,
            home_of=lambda name: homes / name,
            system_dir=tmp_path / "d",
        )
        backend.apply_system(WRAP_CRON, env=ENV, run_as=user, helper=world.helper())

    with pytest.raises(ValueError, match=r"home folder .* of the run-as account 'ghost' does not exist"):
        apply("ghost")
    (homes / "ops" / "Library").mkdir(parents=True)
    (homes / "ops" / "Library" / "Logs").write_text("a file where the folder must be", encoding="utf-8")
    with pytest.raises(ValueError, match=r"make it as ops"):
        apply("ops")
    assert world.runs() == []


def test_launchd_status_reads_the_number_of_a_named_exit_code(tmp_path: Path) -> None:
    """`launchctl print` names a sysexits code: `last exit code = 78: EX_CONFIG`. The status took `78:`, which no reader
    counts as a failure, so `doctor` passed a task that launchd could not start (owner decision O15)."""
    shown = "\tstate = not running\n\tlast exit code = 78: EX_CONFIG\n"
    LaunchdBackend(command=WRAPPED, run=Recorder({("launchctl", "print"): (113, "")}), tool=str, home=tmp_path).install(
        WRAP_CRON, system=False, env=ENV
    )
    launchd = LaunchdBackend(
        command=WRAPPED, run=Recorder({("launchctl", "print"): (0, shown)}), tool=str, home=tmp_path
    )
    assert launchd.status().last_result == "78"
    assert last_result_text(launchd.status()) == "failed (exit 78)"


@pytest.mark.skipif(sys.platform == "win32", reason="the POSIX user database")
def test_account_home_reads_the_user_database() -> None:
    """The default `home_of` of a system-mode launchd job: the account's home from the user database, never a guessed
    `/Users/<name>`, and an unknown account is the declared error (review A27: every other test injects `home_of`, so a
    guessed home passed them all, and on the Mac a wrong home gives exit 78 again)."""
    assert sys.platform != "win32"  # the skip above; this also tells pyright on Windows
    import pwd

    me = pwd.getpwuid(os.getuid())
    assert account_home(me.pw_name) == Path(me.pw_dir)
    unknown = "lakehouse-no-such-account-0f3a"
    with pytest.raises(
        ValueError, match=rf"^{re.escape(f'the run-as account {unknown!r} does not exist on this host')}$"
    ):
        account_home(unknown)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows has no POSIX user database")
def test_account_home_is_an_error_on_windows() -> None:
    with pytest.raises(ValueError, match="no POSIX home folder on Windows"):
        account_home("ops")


def test_the_native_log_folder_is_never_made_as_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """An install run with `sudo` would make a root-owned folder in the run-as account's home, and launchd's file there
    would fail again with exit 78 (review A29). The install refuses before it makes the folder or calls the root helper:
    it runs as the operator, and the helper does the root steps (spec §7, O19)."""
    homes = tmp_path / "homes"
    (homes / "ops").mkdir(parents=True)
    monkeypatch.setattr(os, "geteuid", lambda: 0, raising=False)
    world = HelperWorld()
    backend = LaunchdBackend(
        command=WRAPPED,
        run=launchctl(loaded=False),
        tool=str,
        home=tmp_path,
        native_log=True,
        home_of=lambda user: homes / user,
        system_dir=tmp_path / "d",
    )
    with pytest.raises(ValueError, match="not as root"):
        backend.apply_system(WRAP_CRON, env=ENV, run_as="ops", helper=world.helper())
    assert not (homes / "ops" / "Library").exists() and world.runs() == []


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's account needs a POSIX user database")
def test_a_user_mode_native_folder_names_the_real_uids_account_not_user(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reviews A and B, outside round 2 of Task 28: in user mode the account that must make the native log's folder is
    the real uid's, as for the root helper (O19-IMPL-20). USER and LOGNAME belong to the caller's shell."""
    assert sys.platform != "win32"  # tells the type checker that this is the POSIX branch
    import pwd

    real = pwd.getpwuid(os.getuid()).pw_name
    monkeypatch.setenv("USER", f"{real}-other")
    monkeypatch.setenv("LOGNAME", f"{real}-other")
    backend = LaunchdBackend(
        command=WRAPPED, run=launchctl(loaded=False), tool=str, home=tmp_path / "absent", native_log=True
    )
    with pytest.raises(ValueError, match=rf"of the run-as account {re.escape(repr(real))} does not exist"):
        backend.install(WRAP_CRON, system=False, env=ENV)


def _other_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A HOME that is not the real uid's home, as a caller's shell can set it."""
    other = tmp_path / "other-home"
    other.mkdir()
    monkeypatch.setenv("HOME", str(other))
    return other


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's home needs a POSIX user database")
def test_the_real_home_is_the_real_uids_home_not_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Review A, round 3 of Task 28: a user-mode install places its files in the real uid's home from the user
    database, the home that launchd and systemd read; HOME belongs to the caller's shell."""
    assert sys.platform != "win32"  # tells the type checker that this is the POSIX branch
    import pwd

    from lakehouse.schedule.base import real_home

    other = _other_home(tmp_path, monkeypatch)
    assert real_home() == Path(pwd.getpwuid(os.getuid()).pw_dir) != other


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's home needs a POSIX user database")
def test_a_user_mode_launchd_task_uses_the_real_uids_home_not_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The user-mode LaunchAgent and its native capture are in the real uid's home, not in HOME (review A, round 3)."""
    assert sys.platform != "win32"  # tells the type checker that this is the POSIX branch
    import pwd

    other = _other_home(tmp_path, monkeypatch)
    real = Path(pwd.getpwuid(os.getuid()).pw_dir)
    native = LaunchdBackend(command=WRAPPED, native_log=True).native_log_path(system=False, run_as=None)
    assert native is not None and native.is_relative_to(real) and not native.is_relative_to(other)


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's home needs a POSIX user database")
def test_a_user_mode_systemd_timer_is_looked_up_in_the_real_uids_home_not_home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A timer under HOME's ~/.config/systemd/user is not the account's: systemd --user reads the real uid's home
    (review A, round 3). The task name is unique, so the real home holds no such timer."""
    other = _other_home(tmp_path, monkeypatch)
    name = f"lakehouse-home-probe-{os.getpid()}"
    folder = other / ".config" / "systemd" / "user"
    folder.mkdir(parents=True)
    (folder / f"{name}.timer").write_text("[Timer]\nOnCalendar=*-*-* 03:00:00\n", encoding="utf-8")

    def run(argv: Sequence[str], **_: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(list(argv), 0, "", "")

    status = SystemdBackend(name=name, command=COMMAND, run=run, tool=str, system_dir=tmp_path / "none").status()
    assert status.installed is False
