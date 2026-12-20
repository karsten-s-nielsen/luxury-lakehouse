"""The root helper of macOS (local-install spec §7, owner decision O19; plan Task 28).

The breaks these catch: an install that hands the owner root steps to paste again; an install that calls the helper
although the installed files are current and launchd holds the job (a reload of the web service for nothing); a helper
call although the helper is missing, unsafe, of another release, or not allowed by sudo the way spec §7 sets it (no
`SETENV`, no kept variable); a launchd or helper error that the caller hides; a rendered plist above the helper's cap,
which the helper refuses anyway; a helper text that reads a variable of the caller, runs a tool outside `env -i`,
matches a range that depends on the locale, lets a signal stop it between its stop and its load, or writes
`/Library/LaunchDaemons` while launchd still holds the job; and a helper digest that differs between the helper file,
this module and the setup script.
"""

from __future__ import annotations

import hashlib
import os
import re
import sys
from collections.abc import Callable
from pathlib import Path

import pytest
from clikit import refused_commands
from helperkit import BROKEN, V2, HelperWorld, launchctl

from lakehouse.schedule.base import TASK_NAME
from lakehouse.schedule.launchd import LaunchdBackend
from lakehouse.schedule.roothelper import (
    HELPER_CAP,
    HELPER_PATH,
    HELPER_RELPATH,
    HELPER_SHA256,
    SETUP_RELPATH,
    HelperState,
    RootHelper,
    SystemApply,
    setup_hint,
)
from lakehouse.service.base import SERVICE_NAME
from lakehouse.service.launchd import LaunchdService

HELPER, SETUP = V2 / HELPER_RELPATH, V2 / SETUP_RELPATH
COMMAND = ["/inst/current/.venv/bin/python", "-P", "-m", "lakehouse.cli", "run", "--trigger", "schedule"]
ENV = {"LAKEHOUSE_LAKE_ROOT": "/inst/lake"}
CRON = "0 3 * * *"
_READ = re.compile(r"\$\{?([A-Za-z_][A-Za-z0-9_]*)")
_SET = re.compile(r"(?:^|[\s;(])([A-Za-z_][A-Za-z0-9_]*)=")
_TOOL = re.compile(r"(?<![\w/.$])(?:/usr/bin|/bin|/usr/sbin|/sbin)/[A-Za-z0-9_.-]+")
_BARE_TOOLS = ("plutil", "osascript", "mktemp", "launchctl", "dscl", "stat", "sleep", "head", "rm", "id", "cat")
_RUN = 'run() { /usr/bin/env -i PATH=/usr/bin:/bin:/usr/sbin:/sbin HOME=/var/root TMPDIR="$tmpdir" LANG=C "$@"; }'


def _parts() -> tuple[str, str]:
    """The helper's shell text without its whole-line comments, and the JavaScript program of its here-document."""
    text = HELPER.read_text(encoding="utf-8")
    start = text.index("<<'JXA'\n") + len("<<'JXA'\n")
    end = text.index("\nJXA\n", start)
    shell = text[:start] + text[end:]
    lines = [line for line in shell.splitlines() if not line.lstrip().startswith("#")]
    return "\n".join(lines) + "\n", text[start:end]


def _arm(shell: str, name: str) -> str:
    found = re.search(rf"^  {re.escape(name)}\)\n(.*?)^    ;;$", shell, re.M | re.S)
    assert found is not None, name
    return found.group(1)


# the files


def test_the_helper_digest_is_one_value_in_the_file_the_module_and_the_setup_script() -> None:
    written = re.findall(r"^helper_sha256=([0-9a-f]{64})$", SETUP.read_text(encoding="utf-8"), re.M)
    assert written == [hashlib.sha256(HELPER.read_bytes()).hexdigest()] == [HELPER_SHA256]


def test_both_scripts_are_posix_sh_with_lf_line_ends() -> None:
    for script in (HELPER, SETUP):
        data = script.read_bytes()
        assert data.startswith(b"#!/bin/sh\n") and b"\r" not in data, script


# the helper's text (a static scan; the CI macOS OS test runs it)


def test_the_helper_reads_no_variable_of_the_caller_but_sudo_user_and_sudo_uid() -> None:
    shell, program = _parts()
    reads, sets = set(_READ.findall(shell)), set(_SET.findall(shell))
    assert {name for name in reads if not name.islower()} == {"SUDO_USER", "SUDO_UID"}
    assert {name for name in sets if not name.islower()} <= {"PATH", "LC_ALL", "HOME", "TMPDIR", "LANG"}
    assert "PATH" not in reads and "LC_ALL" not in reads and "TMPDIR" not in reads
    assert {name for name in reads if name.islower()} <= sets  # every other read is a variable that it sets
    assert "${" not in program and "process.env" not in program  # the program reads its arguments only


def test_the_helper_takes_install_and_remove_only() -> None:
    shell, _ = _parts()
    dispatch = re.search(r'^case "\$\{1-\}" in\n(.*?)^esac$', shell, re.M | re.S)
    assert dispatch is not None
    assert re.findall(r"^  (\S+)\)$", dispatch.group(1), re.M) == ["install", "remove", "*"]
    assert "usage" in _arm(shell, "*")


def test_each_tool_of_the_helper_runs_under_env_i() -> None:
    shell, _ = _parts()
    assert shell.count(_RUN) == 1
    for line in shell.splitlines():
        for match in _TOOL.finditer(line):
            if line.strip() == _RUN:
                continue
            assert line[: match.start()].endswith("run "), line
        for tool in _BARE_TOOLS:
            for bare in re.finditer(rf"(?<![\w/.-]){tool}(?![\w-])", line):
                assert line[: bare.start()].endswith("/"), (tool, line)


def test_the_helper_sets_lc_all_first_and_matches_no_range() -> None:
    shell, program = _parts()
    statements = [line.strip() for line in shell.splitlines() if line.strip()]
    assert statements[:2] == ["LC_ALL=C", "export LC_ALL"]
    lists = re.findall(r"^\s*[a-z_]+_chars='([^']*)'$", shell, re.M)
    assert lists and all("-" not in chars[:-1] for chars in lists)  # a `-` only as the last character: no range
    brackets = re.findall(r"\[(?! )[^\]\n]*\]", shell)
    assert brackets and all(re.fullmatch(r"\[!\$[a-z_]+_chars\]", bracket) for bracket in brackets), brackets
    assert not re.search(r"RegExp|\.match\(|\.test\(|\.search\(|\.replace\(|/\^", program)


def test_each_signal_trap_of_the_helper_exits() -> None:
    shell, _ = _parts()
    for signal, code in (("HUP", 129), ("INT", 130), ("TERM", 143)):
        assert re.search(rf"^trap '[^']*; exit {code}' {signal}$", shell, re.M), signal
    assert re.search(r"^trap 'cleanup' EXIT$", shell, re.M)


def test_the_helper_writes_launch_daemons_only_after_launchd_released_the_job() -> None:
    shell, _ = _parts()
    unload = re.search(r"^unload\(\) \{\n(.*?)^\}$", shell, re.M | re.S)
    assert unload is not None
    body = unload.group(1)
    marks = ["trap '' HUP INT TERM", "run /bin/launchctl bootout", "while run /bin/launchctl print", "exit 75"]
    places = [body.index(mark) for mark in marks]
    assert places == sorted(places)
    assert places[2] < body.rindex("run /bin/launchctl print") < places[3]  # the last print, after the wait
    install, remove = _arm(shell, "install"), _arm(shell, "remove")
    assert install.index("unload") < install.index("run /usr/bin/install") < install.index("bootstrap")
    assert remove.index("unload") < remove.index('run /bin/rm -f "$daemons')
    assert shell.count("run /usr/bin/install") == install.count("run /usr/bin/install") == 2  # the plist, the cron
    assert shell.count('run /bin/rm -f "$daemons') == remove.count('run /bin/rm -f "$daemons') == 1


# RootHelper: its state (doctor check 18) and its calls


def test_a_healthy_helper_is_ok_after_both_sudo_listings() -> None:
    world = HelperWorld()
    assert world.helper().state("ops") == "ok"
    assert [argv for argv, _ in world.calls] == [
        ["/usr/bin/sudo", "-n", "-l", str(HELPER_PATH)],
        ["/usr/bin/sudo", "-n", "-l"],
    ]


@pytest.mark.parametrize(("case", "breaks", "expected"), BROKEN, ids=[case for case, _, _ in BROKEN])
def test_each_broken_condition_has_its_state(
    case: str, breaks: Callable[[HelperWorld], None], expected: HelperState
) -> None:
    world = HelperWorld()
    breaks(world)
    assert world.helper().state("ops") == expected


def test_the_helper_runs_through_sudo_with_the_plist_on_its_input() -> None:
    world = HelperWorld()
    helper = world.helper()
    assert helper.install(TASK_NAME, b"<plist/>", CRON).returncode == 0
    assert helper.install(SERVICE_NAME, b"<plist/>", None).returncode == 0
    assert helper.remove(TASK_NAME).returncode == 0
    assert world.runs() == [
        (["/usr/bin/sudo", "-n", str(HELPER_PATH), "install", TASK_NAME, CRON], b"<plist/>"),
        (["/usr/bin/sudo", "-n", str(HELPER_PATH), "install", SERVICE_NAME], b"<plist/>"),
        (["/usr/bin/sudo", "-n", str(HELPER_PATH), "remove", TASK_NAME], None),
    ]


def test_the_setup_hint_is_one_command_that_the_cli_accepts() -> None:
    hint = setup_hint(None)
    assert hint.startswith("lakehouse deploy <host> --root-setup") and refused_commands(hint) == []
    assert setup_hint("mac-mini").startswith("lakehouse deploy mac-mini --root-setup")


# the system-mode apply of the schedule and of the web service


def _backend(tmp_path: Path, *, loaded: bool, command: list[str] | None = None) -> LaunchdBackend:
    return LaunchdBackend(
        command=command or COMMAND,
        run=launchctl(loaded=loaded),
        tool=lambda name: f"/bin/{name}",
        home=tmp_path / "home",
        system_dir=tmp_path / "LaunchDaemons",
    )


def _installed(backend: LaunchdBackend, folder: Path, cron: str = CRON) -> dict[str, bytes]:
    rendered = backend.render(cron, system=True, env=ENV, run_as="ops")
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in rendered.items():
        (folder / name).write_bytes(data)
    return rendered


def test_a_current_daemon_that_launchd_holds_needs_no_helper_call(tmp_path: Path) -> None:
    world, backend = HelperWorld(), _backend(tmp_path, loaded=True)
    _installed(backend, tmp_path / "LaunchDaemons")
    applied = backend.apply_system(CRON, env=ENV, run_as="ops", helper=world.helper())
    assert (applied.state, applied.setup) == ("current", None) and world.calls == []


@pytest.mark.parametrize("change", ["a key differs", "launchd holds no job", "nothing is installed"])
def test_the_helper_gets_the_rendered_plist_and_the_cron_text(change: str, tmp_path: Path) -> None:
    world = HelperWorld()
    backend = _backend(tmp_path, loaded=change != "launchd holds no job")
    if change != "nothing is installed":
        _installed(backend, tmp_path / "LaunchDaemons", cron="0 4 * * *" if change == "a key differs" else CRON)
    rendered = backend.render(CRON, system=True, env=ENV, run_as="ops")
    applied = backend.apply_system(CRON, env=ENV, run_as="ops", helper=world.helper())
    assert applied.state == "applied"
    assert world.runs() == [
        (["/usr/bin/sudo", "-n", str(HELPER_PATH), "install", TASK_NAME, CRON], rendered[f"{TASK_NAME}.plist"])
    ]


@pytest.mark.parametrize("state", ["missing", "unsafe", "other-digest", "not-allowed", "setenv", "env-keep"])
def test_without_a_healthy_helper_the_install_is_stale_with_the_setup_command(state: str, tmp_path: Path) -> None:
    breaks = next(change for _, change, expected in BROKEN if expected == state)
    world = HelperWorld()
    breaks(world)
    applied = _backend(tmp_path, loaded=False).apply_system(CRON, env=ENV, run_as="ops", helper=world.helper())
    assert (applied.state, applied.setup) == ("stale", setup_hint(None)) and world.runs() == []
    assert "root helper" in applied.detail


@pytest.mark.parametrize(
    ("code", "line"),
    [
        (5, "Bootstrap failed: 5: Input/output error"),
        (64, "lakehouse-launchd: the key Sockets is not allowed"),
        (75, f"launchd still holds {TASK_NAME} after 75 s; nothing changed"),
    ],
)
def test_a_failed_helper_run_is_stale_with_its_line(code: int, line: str, tmp_path: Path) -> None:
    world = HelperWorld()
    world.answer = (code, "", f"some earlier line\n{line}\n")
    applied = _backend(tmp_path, loaded=False).apply_system(CRON, env=ENV, run_as="ops", helper=world.helper())
    assert applied.state == "stale" and line in applied.detail and applied.setup is None


def test_a_plist_above_the_cap_is_stale_before_any_helper_call(tmp_path: Path) -> None:
    world = HelperWorld()
    backend = _backend(tmp_path, loaded=False, command=[*COMMAND, "x" * HELPER_CAP])
    applied = backend.apply_system(CRON, env=ENV, run_as="ops", helper=world.helper())
    assert applied.state == "stale" and str(HELPER_CAP) in applied.detail and world.calls == []


def test_the_cron_with_the_most_intervals_stays_below_the_cap(tmp_path: Path) -> None:
    rendered = _backend(tmp_path, loaded=False).render("0-24 0-9 * * 1-2", system=True, env=ENV, run_as="ops")
    plist = rendered[f"{TASK_NAME}.plist"]
    assert plist.count(b"<key>Minute</key>") == 500 and len(plist) < HELPER_CAP


def test_remove_calls_the_helper_only_for_an_installed_or_loaded_job(tmp_path: Path) -> None:
    world = HelperWorld()
    nothing = _backend(tmp_path / "none", loaded=False).remove_system(world.helper())
    assert nothing.state == "current" and world.calls == []
    backend = _backend(tmp_path, loaded=True)
    _installed(backend, tmp_path / "LaunchDaemons")
    removed = backend.remove_system(world.helper())
    assert removed.state == "applied"
    assert world.runs() == [(["/usr/bin/sudo", "-n", str(HELPER_PATH), "remove", TASK_NAME], None)]
    world.answer = (75, "", f"launchd still holds {TASK_NAME} after 75 s; nothing changed\n")
    held = backend.remove_system(world.helper())
    assert held.state == "stale" and "nothing changed" in held.detail


def test_the_web_service_applies_through_the_helper_without_a_cron(tmp_path: Path) -> None:
    world = HelperWorld()
    service = LaunchdService(
        command=COMMAND,
        run=launchctl(loaded=True),
        tool=lambda name: f"/bin/{name}",
        home=tmp_path / "home",
        system_dir=tmp_path / "LaunchDaemons",
    )
    [(name, plist)] = service.render(system=True, env=ENV, run_as="ops").items()
    assert service.apply_system(env=ENV, run_as="ops", helper=world.helper()).state == "applied"
    assert world.runs() == [(["/usr/bin/sudo", "-n", str(HELPER_PATH), "install", SERVICE_NAME], plist)]
    (tmp_path / "LaunchDaemons").mkdir()
    (tmp_path / "LaunchDaemons" / name).write_bytes(plist)
    world.calls.clear()
    assert service.apply_system(env=ENV, run_as="ops", helper=world.helper()) == SystemApply(
        "current", "the installed plist is the rendered one and launchd holds the job: nothing to do"
    )
    assert world.calls == []
    assert service.remove_system(world.helper()).state == "applied"
    assert world.runs() == [(["/usr/bin/sudo", "-n", str(HELPER_PATH), "remove", SERVICE_NAME], None)]


@pytest.mark.skipif(sys.platform == "win32", reason="the real uid's account needs a POSIX user database")
def test_the_caller_is_the_real_uids_account_not_user_or_logname(monkeypatch: pytest.MonkeyPatch) -> None:
    """Review A, O19-IMPL-20: check 18 and the helper's caller come from the real uid. USER and LOGNAME belong to the
    caller's shell, so another value there must not name another account."""
    assert sys.platform != "win32"  # tells the type checker that this is the POSIX branch
    import pwd

    real = pwd.getpwuid(os.getuid()).pw_name
    monkeypatch.setenv("USER", f"{real}-other")
    monkeypatch.setenv("LOGNAME", f"{real}-other")
    assert RootHelper().caller == real
