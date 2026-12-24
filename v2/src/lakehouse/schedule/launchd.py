"""launchd on macOS (spec §17.5, §18; plan Task 24).

User mode writes a LaunchAgent (`~/Library/LaunchAgents/<label>.plist`, domain `gui/<uid>`); system mode loads a
LaunchDaemon (`/Library/LaunchDaemons/<label>.plist`, domain `system`) that runs as the operator through `UserName`
and `GroupName`, never as root (§20). The root helper loads it (local-install spec §7, owner decision O19): no root
step waits for the owner. The schedule is `StartCalendarInterval`: launchd coalesces the runs it missed
while asleep into one run on wake (§17.5). The cron text is kept next to the plist (`<label>.cron`), which launchd
does not read.
"""

from __future__ import annotations

import itertools
import os
import plistlib
import re
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Final

from lakehouse.limits import OPEN_FILES_TARGET
from lakehouse.schedule.base import (
    STOP_GRACE_SECONDS,
    TASK_NAME,
    CronSpec,
    Drift,
    ScheduleStatus,
    account_home,
    check_env,
    check_run_as,
    compare_files,
    default_command,
    make_native_log_folder,
    native_log_file,
    next_run,
    parse_cron,
    read_installed,
    real_home,
    resolve_tool,
)
from lakehouse.schedule.launchctl import wait_unloaded
from lakehouse.schedule.roothelper import (
    CURRENT_TEXT,
    RootHelper,
    SystemApply,
    apply_with_helper,
    real_account,
    remove_with_helper,
)
from lakehouse.wrapper.logsink import NATIVE_LOG_ENV

__all__ = ["LaunchdBackend", "render_plist"]

_MAX_INTERVALS: Final = 500
# The number only: `launchctl print` names a sysexits code (`last exit code = 78: EX_CONFIG`), and a reader that took
# `78:` counted no failure (owner decision O15).
_LAST_EXIT: Final = re.compile(r"last exit code = (\(never exited\)|-?\d+)")
Runner = Callable[..., subprocess.CompletedProcess[str]]


def _intervals(spec: CronSpec) -> list[dict[str, int]]:
    fields: list[tuple[str, tuple[int, ...], bool]] = [
        ("Minute", spec.minutes, spec.minutes == tuple(range(60))),
        ("Hour", spec.hours, spec.hours == tuple(range(24))),
        ("Month", spec.months, spec.months == tuple(range(1, 13))),
    ]
    day_fields: list[list[tuple[str, tuple[int, ...]]]]
    if spec.dom_any and spec.dow_any:
        day_fields = [[]]
    elif spec.dom_any:
        day_fields = [[("Weekday", spec.weekdays)]]
    elif spec.dow_any:
        day_fields = [[("Day", spec.days)]]
    else:
        day_fields = [[("Day", spec.days)], [("Weekday", spec.weekdays)]]  # cron: either day field matches
    restricted = [(key, values) for key, values, every in fields if not every]
    intervals: list[dict[str, int]] = []
    for days in day_fields:
        chosen = [*restricted, *days]
        keys = [key for key, _ in chosen]
        for combo in itertools.product(*(values for _, values in chosen)):
            intervals.append(dict(zip(keys, combo, strict=True)))
    if len(intervals) > _MAX_INTERVALS:
        raise ValueError(f"the cron expression {spec.text!r} needs more than {_MAX_INTERVALS} launchd intervals")
    return intervals


def _keyed(name: str, data: bytes) -> dict[str, Any]:
    """The plist's top-level keys, or the side file's cron text."""
    if name.endswith(".plist"):
        loaded: dict[str, Any] = plistlib.loads(data)
        return loaded
    return {"cron": data.decode("utf-8").strip()}


def _user_group(run_as: str) -> tuple[str, str]:
    user, _, group = run_as.partition(":")
    return user, group or "staff"


def render_plist(
    cron: str,
    *,
    label: str,
    command: Sequence[str],
    env: Mapping[str, str],
    system: bool,
    run_as: str | None,
    native_log: Path | None = None,
    working_dir: Path | None = None,
) -> bytes:
    """The plist. With `native_log`, launchd writes the job's own stdout and stderr there (the wrapper's failure
    before its log opens, local-install spec §5), and the wrapper rotates it (`LAKEHOUSE_NATIVE_LOG`). With
    `working_dir`, launchd starts the job in that folder instead of `/` (owner decision O16)."""
    spec = parse_cron(cron)
    checked = check_env(env)
    document: dict[str, Any] = {
        "Label": label,
        "ProgramArguments": list(command),
        "StartCalendarInterval": _intervals(spec),
        # Normal priority, as the web service has (owner decision O20). With `Background` macOS gives the run
        # scheduling priority 4, and its compute takes about 4.7 times as long (measured: local-install spec §15 O20).
        "ProcessType": "Standard",
        "ExitTimeOut": STOP_GRACE_SECONDS,  # SIGTERM to SIGKILL: a stopped run publishes its pending work (T3 D1)
        # launchd's soft open-file limit is 256; the hard limit stays launchd's unlimited (T12 spec D2)
        "SoftResourceLimits": {"NumberOfFiles": OPEN_FILES_TARGET},
    }
    if native_log is not None:
        document["StandardOutPath"] = document["StandardErrorPath"] = str(native_log)
        checked = {**checked, NATIVE_LOG_ENV: str(native_log)}
    if checked:
        document["EnvironmentVariables"] = checked
    if working_dir is not None:
        document["WorkingDirectory"] = str(working_dir)
    if system:
        user, group = _user_group(check_run_as(run_as, system=True) or "")
        document["UserName"], document["GroupName"] = user, group
    return plistlib.dumps(document, sort_keys=True)


class LaunchdBackend:
    """A LaunchAgent or LaunchDaemon through `launchctl bootstrap` and `bootout` (never a shell)."""

    def __init__(
        self,
        *,
        name: str = TASK_NAME,
        command: Sequence[str] | None = None,
        run: Runner = subprocess.run,
        tool: Callable[[str], str] = resolve_tool,
        home: Path | None = None,
        system_dir: Path = Path("/Library/LaunchDaemons"),
        uid: int | None = None,
        native_log: bool = False,
        home_of: Callable[[str], Path] = account_home,
        working_dir: Path | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._name = name
        self._command = list(command) if command is not None else default_command()
        self._run = run
        self._tool = tool
        self._home = home if home is not None else real_home()
        self._system_dir = system_dir
        getuid: Callable[[], int] | None = getattr(os, "getuid", None)
        self._uid = uid if uid is not None else (getuid() if getuid is not None else 0)
        self._native_log = native_log
        self._home_of = home_of
        self._working_dir = working_dir
        self._sleep = sleep
        self._clock = clock

    def _place(self, system: bool) -> tuple[Path, str]:
        if system:
            return self._system_dir / f"{self._name}.plist", "system"
        return self._home / "Library" / "LaunchAgents" / f"{self._name}.plist", f"gui/{self._uid}"

    def _native_home(self, system: bool, run_as: str | None) -> Path:
        """The home folder of the account that the job runs as: the run-as account's in system mode, this backend's in
        user mode."""
        if not system:
            return self._home
        return self._home_of(_user_group(check_run_as(run_as, system=True) or "")[0])

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        """launchd's native capture of this task, on the internal disk (local-install spec §5, owner decision O15), or
        None when the task keeps none (an install without a manifest)."""
        if not self._native_log:
            return None
        return native_log_file(self._name, home=self._native_home(system, run_as))

    def _make_native_folder(self, *, system: bool, run_as: str | None) -> None:
        """Make the native capture's folder as this account, before launchd loads the task (O15)."""
        native = self.native_log_path(system=system, run_as=run_as)
        if native is not None:
            account = _user_group(run_as or "")[0] if system else real_account()
            make_native_log_folder(native, home=self._native_home(system, run_as), account=account)

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        """The plist and its `.cron` side file, which launchd does not read (`status` does)."""
        plist = render_plist(
            cron,
            label=self._name,
            command=self._command,
            env=env,
            system=system,
            run_as=run_as,
            native_log=self.native_log_path(system=system, run_as=run_as),
            working_dir=self._working_dir,
        )
        return {f"{self._name}.plist": plist, f"{self._name}.cron": (parse_cron(cron).text + "\n").encode("utf-8")}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        rendered = self.render(cron, system=system, env=env, run_as=run_as)
        folder = self._place(system)[0].parent
        return compare_files({name: read_installed(folder / name) for name in rendered}, rendered, _keyed)

    def apply_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, helper: RootHelper) -> SystemApply:
        """Put the LaunchDaemon in force through the root helper (local-install spec §7, owner decision O19): nothing
        when the installed files are the rendered ones and launchd holds the job; else the helper loads the rendered
        plist and keeps the cron text beside it. The native capture's folder is made first, as the operator (the
        run-as account), never by a root step (O12, O15)."""
        rendered = self.render(cron, system=True, env=env, run_as=run_as)
        if self._current(rendered):
            return SystemApply("current", CURRENT_TEXT)
        self._make_native_folder(system=True, run_as=run_as)
        plist = rendered[f"{self._name}.plist"]
        cron_text = rendered[f"{self._name}.cron"].decode("utf-8").strip()
        account = _user_group(check_run_as(run_as, system=True) or "")[0]
        return apply_with_helper(helper, self._name, plist, cron_text, account=account)

    def remove_system(self, helper: RootHelper) -> SystemApply:
        """Remove the LaunchDaemon through the root helper (a system-mode schedule that was turned off); nothing when
        no file is installed and launchd holds no job."""
        installed = any((self._system_dir / f"{self._name}{suffix}").exists() for suffix in (".plist", ".cron"))
        if not installed and self._launchctl_print(f"system/{self._name}").returncode != 0:
            return SystemApply("current", "no LaunchDaemon is installed and launchd holds no job: nothing to do")
        return remove_with_helper(helper, self._name)

    def _current(self, rendered: Mapping[str, bytes]) -> bool:
        """The installed files are the rendered ones (key by key, as the drift check compares them) and launchd holds
        the job."""
        installed = {name: read_installed(self._system_dir / name) for name in rendered}
        if compare_files(installed, rendered, _keyed).state != "current":
            return False
        return self._launchctl_print(f"system/{self._name}").returncode == 0

    def _launchctl_print(self, target: str) -> subprocess.CompletedProcess[str]:
        """`launchctl print <domain>/<label>`: exit code 0 while launchd holds the job."""
        return self._run(
            [self._tool("launchctl"), "print", target], shell=False, check=False, capture_output=True, text=True
        )

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        files = self.render(cron, system=system, env=env, run_as=run_as)  # a refused secret writes nothing
        self._make_native_folder(system=system, run_as=run_as)  # launchd creates the file but not its folder (O15)
        path, domain = self._place(system)
        path.parent.mkdir(parents=True, exist_ok=True)
        for name, data in files.items():
            (path.parent / name).write_bytes(data)
            (path.parent / name).chmod(0o644)  # launchd refuses a daemon plist that others can write
        self._run(
            [self._tool("launchctl"), "bootout", domain, str(path)],
            shell=False,
            check=False,
            capture_output=True,
            text=True,
        )
        wait_unloaded(
            lambda: self._launchctl_print(f"{domain}/{self._name}").returncode == 0,
            stop_seconds=STOP_GRACE_SECONDS,
            sleep=self._sleep,
            clock=self._clock,
        )  # bootout returns before launchd removes the job; a bootstrap before that fails (Task 26)
        self._run(
            [self._tool("launchctl"), "bootstrap", domain, str(path)],
            shell=False,
            check=True,
            capture_output=True,
            text=True,
        )

    def uninstall(self) -> None:
        for system in (False, True):
            path, domain = self._place(system)
            if path.exists():
                self._run(
                    [self._tool("launchctl"), "bootout", domain, str(path)],
                    shell=False,
                    check=False,
                    capture_output=True,
                    text=True,
                )
                path.unlink()
                path.with_suffix(".cron").unlink(missing_ok=True)

    def status(self) -> ScheduleStatus:
        for system in (False, True):
            path, domain = self._place(system)
            if not path.exists():
                continue
            sidecar = path.with_suffix(".cron")
            cron = sidecar.read_text(encoding="utf-8").strip() if sidecar.exists() else None
            shown = self._launchctl_print(f"{domain}/{self._name}")
            loaded = shown.returncode == 0
            found = _LAST_EXIT.search(shown.stdout) if loaded else None
            upcoming = next_run(parse_cron(cron), datetime.now().astimezone()) if cron and loaded else None
            return ScheduleStatus("launchd", True, loaded, cron, upcoming, found.group(1) if found else None)
        return ScheduleStatus("launchd", False, False, None, None, None)
