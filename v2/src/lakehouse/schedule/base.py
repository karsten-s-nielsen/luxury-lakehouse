"""The schedule of an install (spec §17.5, §18; plan Task 24): one schedule for all active modules, off by default.

Locally, v2 registers a native OS task itself — Task Scheduler on Windows, launchd on macOS, a systemd timer on Linux,
or cron where systemd is missing. On HF, the owner-created HF scheduled job is changed, paused, resumed and triggered
(`hf_jobs.py`). Every backend renders its task definition from one parsed cron expression; a missed run is not
replayed, and at most one run starts on wake (§17.5).

System mode (an always-on machine, §18) runs the task as the operator user, never as root (§20), and installing it
never opens the lake. A task definition carries only non-secret variables: a key that looks like a secret raises
before anything is written.
"""

from __future__ import annotations

import hashlib
import os
import re
import shlex
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Final, Literal, Protocol, runtime_checkable

from lakehouse.credentials import SECRET_REGISTRY
from lakehouse.schedule.roothelper import RootHelper, SystemApply
from lakehouse.wrapper.release import SAFE_PATH

__all__ = [
    "NATIVE_LOG_FOLDER",
    "STOP_GRACE_SECONDS",
    "TASK_NAME",
    "WINDOWS_SCHTASKS",
    "Backend",
    "CronSpec",
    "Drift",
    "HelperSchedule",
    "PrivilegedSteps",
    "ScheduleBackend",
    "ScheduleStatus",
    "StagedSchedule",
    "account_home",
    "backend_for_host",
    "check_env",
    "check_run_as",
    "compare_files",
    "default_command",
    "file_digest",
    "make_native_log_folder",
    "native_log_file",
    "next_run",
    "parse_cron",
    "read_installed",
    "real_home",
    "rendered_digest",
    "resolve_tool",
    "stage_files",
    "unit_keys",
    "verified_root_copy",
    "verified_task_step",
]

TASK_NAME: Final = "lakehouse-v2-ingestion"
# launchd's own capture of a job's output, in the run-as account's home on the internal disk (local-install spec §5,
# owner decision O15). macOS does not let launchd's spawn helper create a file on an external disk such as the Mac's
# `Development`, and launchd then never starts the job (exit 78, EX_CONFIG).
NATIVE_LOG_FOLDER: Final = ("Library", "Logs", "lakehouse")
# The time between SIGTERM and SIGKILL that a rendered launchd or systemd task gives a stopping run, which then
# publishes its pending work at the run end (T3 spec D1; owner decision, 2026-10-31). launchd's own default is
# "system-defined" (launchd.plist(5)), so the grace is set explicitly. HF Jobs kills about 2 s after SIGTERM and has no
# setting, so a cancelled HF run is a crash: it loses at most one checkpoint interval, which the next run redoes.
STOP_GRACE_SECONDS: Final = 60
Backend = Literal["windows", "launchd", "systemd", "cron", "hf_jobs"]
_SECRET_KEY: Final = re.compile(r"(^|_)(TOKEN|SECRET|PASSWORD|PASSWD|KEY)(_|$)")
_ENV_KEY: Final = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_MACROS: Final = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
}
_BOUNDS: Final = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))
_ITEM: Final = re.compile(r"^(\*|\d+(?:-\d+)?)(?:/(\d+))?$")


@dataclass(frozen=True)
class ScheduleStatus:
    backend: Backend
    installed: bool
    enabled: bool
    cron: str | None
    next_run: datetime | None
    last_result: str | None


@dataclass(frozen=True)
class Drift:
    """How the installed task compares with the one that the current code renders (local-install spec §7):
    `current`, `stale` with the keys that differ (`<file>:<key>`), or `missing`."""

    state: Literal["current", "stale", "missing"]
    differing: tuple[str, ...] = ()


@dataclass(frozen=True)
class PrivilegedSteps:
    """A system-mode install without Python as root (local-install spec §7): the rendered files, written into the
    install's folder by the operator, and the exact commands that the owner runs with `sudo` (or elevated)."""

    files: tuple[Path, ...]
    commands: tuple[str, ...]


class ScheduleBackend(Protocol):
    """An OS task manager. A system-mode install goes one of two ways: the printed root steps (`StagedSchedule`:
    systemd, cron, Task Scheduler) or the root helper of macOS (`HelperSchedule`: launchd, owner decision O19)."""

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None: ...

    def uninstall(self) -> None: ...

    def status(self) -> ScheduleStatus: ...

    def render(
        self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None
    ) -> dict[str, bytes]: ...

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift: ...


@runtime_checkable
class StagedSchedule(ScheduleBackend, Protocol):
    """System mode through printed root steps (local-install spec §7): the files go to the install folder, and an
    administrator runs the commands."""

    def stage_system(
        self, cron: str, *, env: Mapping[str, str], run_as: str | None, folder: Path
    ) -> PrivilegedSteps: ...

    def system_removal(self) -> tuple[str, ...]: ...


@runtime_checkable
class HelperSchedule(ScheduleBackend, Protocol):
    """System mode through the root helper of macOS (local-install spec §7, owner decision O19): no root step waits
    for the owner."""

    def apply_system(
        self, cron: str, *, env: Mapping[str, str], run_as: str | None, helper: RootHelper
    ) -> SystemApply: ...

    def remove_system(self, helper: RootHelper) -> SystemApply: ...


def compare_files(
    installed: Mapping[str, bytes | None],
    rendered: Mapping[str, bytes],
    keyed: Callable[[str, bytes], Mapping[str, object]],
) -> Drift:
    """Compare the installed files with the rendered ones. The first rendered file is the definition: without it the
    task is `missing`. A file that differs is compared key by key (`keyed`), so the report names what changed; the
    keys decide, because an OS manager can rewrite a file it keeps (Task Scheduler reorders and adds XML elements)."""
    names = list(rendered)
    if installed.get(names[0]) is None:
        return Drift("missing")
    differing: list[str] = []
    for name in names:
        old, new = installed.get(name), rendered[name]
        if old == new:
            continue
        if old is None:
            differing.append(name)
            continue
        before, after = keyed(name, old), keyed(name, new)
        differing += [f"{name}:{key}" for key in sorted(set(before) | set(after)) if before.get(key) != after.get(key)]
    return Drift("stale", tuple(differing)) if differing else Drift("current")


def rendered_digest(rendered: Mapping[str, bytes]) -> str:
    """The digest of rendered task or service files: the install manifest records an installed one by it (spec §9)."""
    digest = hashlib.sha256()
    for name in sorted(rendered):
        digest.update(name.encode("utf-8") + b"\0" + rendered[name] + b"\0")
    return digest.hexdigest()


def read_installed(path: Path) -> bytes | None:
    """An installed file, or None when it is not there (or not readable: then it cannot be current either)."""
    try:
        return path.read_bytes()
    except (FileNotFoundError, PermissionError):
        return None


def stage_files(folder: Path, rendered: Mapping[str, bytes]) -> tuple[Path, ...]:
    """Write the rendered files of a system-mode task into the install's staging folder (as the operator)."""
    folder.mkdir(parents=True, exist_ok=True)
    staged: list[Path] = []
    for name, data in rendered.items():
        path = folder / name
        path.write_bytes(data)
        path.chmod(0o644)
        staged.append(path)
    return tuple(staged)


# Printed elevated PowerShell steps name schtasks by its absolute path, so a planted schtasks.exe in the folder where
# the prompt stands is never the one that runs (owner decision O12).
WINDOWS_SCHTASKS: Final = '& "$env:SystemRoot\\System32\\schtasks.exe"'


def file_digest(data: bytes) -> str:
    """The SHA-256 of one rendered file, as the printed root steps check it."""
    return hashlib.sha256(data).hexdigest()


def verified_root_copy(staged: Path, target: Path, *, digest: str, group: str, sha256: str, sudo: str = "sudo") -> str:
    """One printed root step that installs a staged file only when its bytes are the rendered ones. Root copies it into
    a new temporary file that only root can read or write (mode 0600), checks that copy's SHA-256 against `digest`
    (taken from the rendered bytes, never from the staged file), and only then installs it at `target` with `install`,
    which writes a new file there, so it takes the target folder's own security label (review R14-C01). The step
    always removes its copy and keeps the status of the chain. A staged file that the operator's account changed after
    the render, or a staged path that names another file, stops the step before `target` and leaves no readable copy
    (owner decision O12; review R14-S01). `sudo=""` gives the same step without privileges, for a real-shell test."""
    run = f"{sudo} " if sudo else ""
    owner = f" -o root -g {group}" if sudo else ""
    return (
        f'T=$({run}mktemp) && {{ {run}install -m 0600 {shlex.quote(str(staged))} "$T" && '
        f"printf '%s  %s\\n' {digest} \"$T\" | {run}{sha256} -c - && "
        f'{run}install -m 0644{owner} "$T" {shlex.quote(str(target))}; S=$?; {run}rm -f "$T"; [ "$S" -eq 0 ]; }}'
    )


def verified_task_step(staged: Path, *, digest: str, register: str) -> str:
    """One printed elevated PowerShell step that registers a staged task XML only when its bytes are the rendered
    ones. It copies the XML into a new file under %SystemRoot%\\Temp, which the elevated account makes and the
    operator's account cannot change, checks that copy's SHA-256, runs `register` on it (`$t` names the copy), and
    removes it. A staged XML that changed after the render stops the step before `register` (owner decision O12)."""
    literal = str(staged).replace("'", "''")
    return (
        "$t = Join-Path $env:SystemRoot ('Temp\\lakehouse-' + [guid]::NewGuid() + '.xml'); "
        f"Copy-Item -LiteralPath '{literal}' -Destination $t; "
        f"if ((Get-FileHash -Algorithm SHA256 -LiteralPath $t).Hash -ne '{digest}') "
        "{ Remove-Item -LiteralPath $t; throw 'the staged task file changed after lakehouse rendered it' }; "
        f"try {{ {register} }} finally {{ Remove-Item -LiteralPath $t }}"
    )


def unit_keys(data: bytes) -> dict[str, object]:
    """The `[Section]Key` values of an INI-like file (a systemd unit, a cron.d file's variable lines)."""
    keys: dict[str, list[str]] = {}
    section = ""
    for raw in data.decode("utf-8").splitlines():
        line = raw.strip()
        if line.startswith("[") and line.endswith("]"):
            section = line
        elif "=" in line and not line.startswith("#"):
            key, _, value = line.partition("=")
            keys.setdefault(f"{section}{key}", []).append(value)
    return dict(keys)


def check_env(env: Mapping[str, str]) -> dict[str, str]:
    """The variables a task definition may carry: never a secret (§18, §20). A secret-like key raises."""
    checked: dict[str, str] = {}
    for key, value in sorted(env.items()):
        if not _ENV_KEY.match(key):
            raise ValueError(f"{key!r} is not an environment variable name")
        if key in SECRET_REGISTRY or _SECRET_KEY.search(key.upper()):
            raise ValueError(f"{key} looks like a secret: a task definition never holds one")
        if "\n" in value or "\r" in value or "\x00" in value:
            raise ValueError(f"the value of {key} holds a line break or a NUL")
        checked[key] = value
    return checked


_ROOT_ACCOUNTS: Final = frozenset({"root", "system", "nt authority\\system", "localsystem", "administrator"})


def check_run_as(run_as: str | None, *, system: bool) -> str | None:
    """A system-level task names the operator account it runs as, and never root (§18, §20)."""
    if not system:
        return run_as
    if not run_as:
        raise ValueError("a system-level task needs run_as: the operator account it runs as")
    user = run_as.split(":", 1)[0]
    if user.lower() in _ROOT_ACCOUNTS or user.lower().endswith("\\system"):
        raise ValueError(f"a system-level task never runs as root or SYSTEM, not as {run_as!r}")
    return run_as


def native_log_file(label: str, *, home: Path) -> Path:
    """launchd's native capture of the job `label` for the account whose home folder is `home`: the file into which
    launchd writes the job's own output, the wrapper's failure before its log opens (spec §5, owner decision O15)."""
    return home.joinpath(*NATIVE_LOG_FOLDER, f"{label}.native.log")


def account_home(user: str) -> Path:
    """The home folder of the account `user`, from the user database: a system-mode launchd job writes its native
    capture there (spec §5, O15). An account that this host does not know is an error, never a guessed folder."""
    if sys.platform == "win32":  # launchd and its run-as accounts exist on macOS only
        raise ValueError(f"the run-as account {user!r} has no POSIX home folder on Windows")
    import pwd

    try:
        return Path(pwd.getpwnam(user).pw_dir)
    except KeyError:
        raise ValueError(f"the run-as account {user!r} does not exist on this host") from None


def real_home() -> Path:
    """The home folder of the process's real uid, from the user database: launchd and `systemd --user` read the
    account's agents and units there. HOME belongs to the caller's shell, so a user-mode install must not follow it
    (review A, round 3 of Task 28). Windows has no POSIX user database: there it is `Path.home()`."""
    if sys.platform == "win32":
        return Path.home()
    import pwd

    return Path(pwd.getpwuid(os.getuid()).pw_dir)


def make_native_log_folder(path: Path, *, home: Path, account: str) -> None:
    """Make the folder of launchd's native capture `path` as the account that runs the install, before launchd loads
    the job: launchd creates the file but not its folder (spec §5, owner decision O15). A root step never makes it,
    because root acts on no path that the operator's account can change (O12). An install run as root stops: the folder
    it made would belong to root, and launchd's file there would fail again (review A29). A home folder that does not
    exist, or a folder that this account cannot make, stops the install with the account that must make it."""
    geteuid: Callable[[], int] | None = getattr(os, "geteuid", None)
    if geteuid is not None and geteuid() == 0:
        raise ValueError(
            f"the install makes {path.parent} as {account}, not as root: run it without sudo; it prints the steps "
            "that need root (local-install spec §7)"
        )
    if not home.is_dir():
        raise ValueError(
            f"the home folder {home} of the run-as account {account!r} does not exist: launchd's native log goes to "
            f"{path} (local-install spec §5)"
        )
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise ValueError(
            f"cannot make {path.parent} for launchd's native log ({exc.strerror or exc}): make it as {account} with "
            f"mkdir -p {shlex.quote(str(path.parent))}"
        ) from exc


_TOOLS: Final = {
    "schtasks": (r"%SystemRoot%\System32\schtasks.exe",),
    "powershell": (r"%SystemRoot%\System32\WindowsPowerShell\v1.0\powershell.exe",),
    "launchctl": ("/bin/launchctl",),
    "systemctl": ("/usr/bin/systemctl", "/bin/systemctl"),
    "crontab": ("/usr/bin/crontab", "/bin/crontab"),
}


def resolve_tool(name: str) -> str:
    """The absolute path of a system tool, never a PATH lookup (a planted `schtasks` on PATH is never run)."""
    import os
    from pathlib import Path

    for candidate in _TOOLS[name]:
        path = os.path.expandvars(candidate)
        if Path(path).is_file():
            return path
    raise FileNotFoundError(f"{name} is not at {', '.join(_TOOLS[name])}")


def default_command() -> list[str]:
    """The scheduled command: this interpreter runs the CLI's `run` with the trigger `schedule` (§17.4), with `-P`, so
    the working folder is not on its `sys.path` (owner decision O16)."""
    return [sys.executable, SAFE_PATH, "-m", "lakehouse.cli", "run", "--trigger", "schedule"]


@dataclass(frozen=True)
class CronSpec:
    """A parsed five-field cron expression. `dom_any`/`dow_any`: the field was `*`; when both day fields are
    restricted, a day matches when either matches (cron's rule)."""

    text: str
    minutes: tuple[int, ...]
    hours: tuple[int, ...]
    days: tuple[int, ...]
    months: tuple[int, ...]
    weekdays: tuple[int, ...]  # 0 = Sunday ... 6 = Saturday
    dom_any: bool
    dow_any: bool

    def day_matches(self, day: datetime) -> bool:
        if day.month not in self.months:
            return False
        dom = day.day in self.days
        dow = (day.isoweekday() % 7) in self.weekdays
        if self.dom_any and self.dow_any:
            return True
        if self.dom_any:
            return dow
        if self.dow_any:
            return dom
        return dom or dow


def _field(text: str, low: int, high: int) -> tuple[tuple[int, ...], bool]:
    values: set[int] = set()
    for item in text.split(","):
        found = _ITEM.match(item)
        if found is None:
            raise ValueError(f"invalid cron field {text!r}")
        base, step_text = found.group(1), found.group(2)
        step = int(step_text) if step_text else 1
        if step < 1:
            raise ValueError(f"invalid cron step in {text!r}")
        if base == "*":
            start, end = low, high
        elif "-" in base:
            start, end = (int(part) for part in base.split("-"))
        else:
            start = int(base)
            end = high if step_text else start
        if not low <= start <= end <= high:
            raise ValueError(f"cron field {text!r} is outside {low}-{high}")
        values.update(range(start, end + 1, step))
    return tuple(sorted(values)), text == "*"


def parse_cron(text: str) -> CronSpec:
    """Five fields (minute hour day-of-month month day-of-week) or a macro such as `@daily`."""
    expression = _MACROS.get(text.strip(), text.strip())
    fields = expression.split()
    if len(fields) != 5:
        raise ValueError(f"invalid cron expression {text!r}: five fields or a macro such as @daily")
    parsed = [_field(field, low, high) for field, (low, high) in zip(fields, _BOUNDS, strict=True)]
    weekdays = tuple(sorted({day % 7 for day in parsed[4][0]}))  # 7 is Sunday too
    return CronSpec(
        text=text.strip(),
        minutes=parsed[0][0],
        hours=parsed[1][0],
        days=parsed[2][0],
        months=parsed[3][0],
        weekdays=weekdays,
        dom_any=parsed[2][1],
        dow_any=parsed[4][1],
    )


def next_run(spec: CronSpec, after: datetime) -> datetime | None:
    """The first matching minute after `after` (same time zone), within the next 5 years; `None` if none."""
    start = after.replace(second=0, microsecond=0) + timedelta(minutes=1)
    day = start.replace(hour=0, minute=0)
    for _ in range(366 * 5):
        if spec.day_matches(day):
            for hour in spec.hours:
                for minute in spec.minutes:
                    candidate = day.replace(hour=hour, minute=minute)
                    if candidate >= start:
                        return candidate
        day += timedelta(days=1)
    return None


def backend_for_host(
    *,
    platform: str | None = None,
    has_systemd: bool | None = None,
    command: Sequence[str] | None = None,
    native_log: bool = False,
    working_dir: Path | None = None,
) -> ScheduleBackend:
    """The native backend of this host: Task Scheduler, launchd, a systemd timer, or cron without systemd. `command`
    is the task's command (the install's wrapper command, local-install spec §7; None: `default_command()`),
    `native_log` turns on launchd's capture of the job's own output, in the run-as account's home (§5, O15), and
    `working_dir` is the folder that the manager starts the task in (the install root, O16). None leaves the
    manager's own: `/` (launchd), `C:\\Windows\\System32` (Task Scheduler). cron has no such setting."""
    chosen = platform if platform is not None else sys.platform
    if chosen == "win32":
        from lakehouse.schedule.windows import WindowsBackend

        return WindowsBackend(command=command, working_dir=working_dir)
    if chosen == "darwin":
        from lakehouse.schedule.launchd import LaunchdBackend

        return LaunchdBackend(command=command, native_log=native_log, working_dir=working_dir)
    systemd = has_systemd if has_systemd is not None else Path("/run/systemd/system").is_dir()
    if systemd:
        from lakehouse.schedule.systemd import SystemdBackend

        return SystemdBackend(command=command, working_dir=working_dir)
    from lakehouse.schedule.cron import CronBackend

    return CronBackend(command=command)  # its line runs in the home folder; -P keeps that off sys.path (O16)


def command_line(command: Sequence[str]) -> str:
    """A POSIX shell rendering of a command (systemd and cron read it)."""
    import shlex

    return " ".join(shlex.quote(part) for part in command)
