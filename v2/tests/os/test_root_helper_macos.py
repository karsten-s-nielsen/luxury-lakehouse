"""The root helper of macOS against the real sudo and launchd (marker `macos`; spec §7, §16; plan Task 28 Step 3).

It runs only on the CI macOS runner: that runner has `sudo` without a password and is thrown away after the job. The
module also needs `GITHUB_ACTIONS=true`, because on the Mac its fixture would replace, and at its end delete, the real
helper and sudoers file; the Mac tier has no `sudo -n` and skips it in any case. The fixture runs the shipped setup
script with `sudo`, as `lakehouse deploy <host> --root-setup` does, and removes the helper, the sudoers file, the
helper's run-folder parent and every test LaunchDaemon at the end.

The breaks these catch:
- a check of §7 that lets through a plist that launchd would load (each case runs twice: first through a stand-in
  helper, written by this test, that installs and loads its input with no check, which proves that launchd would load
  the case; then through the shipped helper, which must refuse it with exit 64, one line and nothing changed);
- check 18's premise: `sudo -n -l` lists the helper without `SETENV` and with its `!env_keep` default;
- §7's premise that launchd opens a job's log paths as the job's account, so a symlink cannot make it write as root;
- a helper that leaves its run folder behind, reads the caller's `TMPDIR` or `HOME`, or cannot run from the web
  service's own context (a LaunchDaemon that runs as the account);
- a signal that stops the helper between the stop of the old job and the load of the new one, and a wait that does not
  end (exit 75) while launchd still holds the old job.
"""

from __future__ import annotations

import hashlib
import os
import plistlib
import subprocess
import tempfile
import time
import uuid
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import pytest

from lakehouse.schedule.roothelper import (
    HELPER_PATH,
    HELPER_SHA256,
    HELPER_TMP,
    SUDOERS_PATH,
    RootHelper,
    real_account,
)

pytestmark = pytest.mark.macos

DEPLOY = Path(__file__).resolve().parents[2] / "deploy" / "macos"
DAEMONS = Path("/Library/LaunchDaemons")
SUDO = "/usr/bin/sudo"
LAUNCHCTL = "/bin/launchctl"
RUN_ID = uuid.uuid4().hex[:6]
CRON = "0 3 * * *"
STAND_IN = """#!/bin/sh
# The RED stand-in of tests/os/test_root_helper_macos.py: it installs and loads its standard input with no check.
label=$2
/bin/cat >"/Library/LaunchDaemons/$label.plist" || exit 1
/bin/launchctl bootstrap system "/Library/LaunchDaemons/$label.plist"
"""


@dataclass
class World:
    """The runner's account and the test's folders; `labels` collects every label that a test may have loaded."""

    user: str
    group: str
    foreign_group: str
    home: Path
    markers: Path
    stand_in: Path
    labels: set[str] = field(default_factory=set[str])

    @property
    def logs(self) -> Path:
        return self.home / "Library" / "Logs" / "lakehouse"

    def label(self, name: str) -> str:
        found = f"lakehouse-v2-t{RUN_ID}-{name}"
        self.labels.add(found)
        return found

    def document(self, label: str, **changes: Any) -> dict[str, Any]:
        """A plist that the helper accepts: a job of the account that writes who it runs as, then sleeps."""
        who = self.markers / f"{label}.who"
        program = f'{{ /usr/bin/id -un; /usr/bin/id -gn; }} >"{who}.tmp" && /bin/mv "{who}.tmp" "{who}"; '
        doc: dict[str, Any] = {
            "Label": label,
            "UserName": self.user,
            "GroupName": self.group,
            "ProgramArguments": ["/bin/sh", "-c", program + "exec /bin/sleep 600"],
            "RunAtLoad": True,
            "ExitTimeOut": 5,
            "StandardOutPath": f"{self.logs}/{label}.log",
        }
        for key, value in changes.items():
            if value is _DROP:
                doc.pop(key, None)
            else:
                doc[key] = value
        return doc


_DROP = object()


def _run(
    argv: Sequence[str], *, data: bytes | None = None, env: Mapping[str, str] | None = None
) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(  # noqa: S603 - the system tools of macOS, as argument lists
        list(argv),
        input=data,
        capture_output=True,
        env=dict(env) if env is not None else None,
        timeout=180,
        check=False,
    )


def _sudo(*argv: str, data: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
    return _run([SUDO, "-n", *argv], data=data)


def _held(label: str) -> bool:
    return _sudo(LAUNCHCTL, "print", f"system/{label}").returncode == 0


def _until(condition: Callable[[], bool], *, within: float, what: str) -> None:
    deadline = time.monotonic() + within
    while not condition():
        assert time.monotonic() < deadline, f"{what} did not happen within {within:g} s"
        time.sleep(0.2)


def _run_folders() -> list[str]:
    done = _sudo("/bin/ls", "-A", str(HELPER_TMP))
    assert done.returncode == 0, done.stderr
    return done.stdout.decode().split()


def _daemon_files() -> list[str]:
    return sorted(os.listdir(DAEMONS))


def _scrub(label: str, *, within: float = 30.0) -> None:
    """Unload a test job and delete its files, whatever state a failed test left them in."""
    _sudo(LAUNCHCTL, "bootout", f"system/{label}")
    _until(lambda: not _held(label), within=within, what=f"launchd's removal of {label}")
    _sudo("/bin/rm", "-f", str(DAEMONS / f"{label}.plist"), str(DAEMONS / f"{label}.cron"))


@pytest.fixture(scope="module")
def world(tmp_path_factory: pytest.TempPathFactory) -> Iterator[World]:
    if os.environ.get("GITHUB_ACTIONS") != "true":
        pytest.skip("installs the root helper and sudoers file system-wide: the CI macOS runner only")
    if _sudo("/usr/bin/true").returncode != 0:
        pytest.skip("needs sudo without a password: the CI macOS runner has it")
    user = real_account()
    group = _run(["/usr/bin/id", "-gn"]).stdout.decode().strip()
    groups = _run(["/usr/bin/id", "-Gn", user]).stdout.decode().split()
    foreign = next(name for name in ("wheel", "daemon", "kmem", "operator", "sys") if name not in groups)
    home_line = _run(["/usr/bin/dscl", ".", "-read", f"/Users/{user}", "NFSHomeDirectory"]).stdout.decode()
    home = Path(home_line.split(":", 1)[1].strip())
    markers = Path(f"/private/tmp/lakehouse-roothelper-{RUN_ID}")
    markers.mkdir()
    markers.chmod(0o1777)  # the jobs of other accounts (root, nobody) write their markers here
    stand_in = tmp_path_factory.mktemp("stand-in") / "stand-in.sh"
    stand_in.write_text(STAND_IN, encoding="utf-8")
    found = World(user, group, foreign, home, markers, stand_in)
    found.logs.mkdir(parents=True, exist_ok=True)
    setup = _sudo("/bin/sh", str(DEPLOY / "root-helper-setup.sh"), str(DEPLOY))
    try:
        assert setup.returncode == 0, setup.stderr.decode()
        assert b'"setup": "ok"' in setup.stdout, setup.stdout
        yield found
    finally:
        for label in sorted(found.labels):
            _scrub(label, within=120.0)
        _sudo("/bin/rm", "-f", str(HELPER_PATH), str(SUDOERS_PATH))
        _sudo("/bin/rm", "-rf", str(HELPER_TMP), str(markers))


def test_the_setup_installs_the_helper_and_a_sudoers_line_that_check_18_reads(world: World) -> None:
    assert hashlib.sha256(HELPER_PATH.read_bytes()).hexdigest() == HELPER_SHA256
    listing = _run([SUDO, "-n", "-l"]).stdout.decode()
    rules = [line.strip() for line in listing.splitlines() if line.rstrip().endswith(f" {HELPER_PATH}")]
    assert any("NOPASSWD:" in rule and "SETENV:" not in rule.replace("NOSETENV:", "") for rule in rules), listing
    assert f"Defaults!{HELPER_PATH} !env_keep" in listing, listing  # if not, the plan amends check 18 (Step 3 stop)
    assert RootHelper().state(world.user) == "ok"
    assert _run_folders() == []


def test_launchd_opens_the_log_paths_as_the_jobs_account(world: World) -> None:
    """§7's premise: a log path that is a symlink to a root-owned target in a root-only folder, and a log folder that
    is a symlink to a root-only folder, leave each target uncreated, unwritten and with its owner. If a target is
    written, Task 28 stops here and the owner decides (spec §7)."""
    vault = Path(f"/private/tmp/lakehouse-premise-{RUN_ID}")
    assert _sudo("/bin/mkdir", "-m", "0700", str(vault)).returncode == 0
    existing = vault / "existing.log"
    assert _sudo("/bin/sh", "-c", f'printf "root bytes\\n" >"{existing}"').returncode == 0
    folder_link = world.home / "Library" / "Logs" / f"lakehouse-premise-{RUN_ID}"
    jobs: dict[str, str] = {}
    links = [folder_link]
    try:
        folder_link.symlink_to(vault)
        for name, target in (("absent", vault / "absent.log"), ("existing", existing)):
            link = world.logs / f"premise-{RUN_ID}-{name}.log"
            link.symlink_to(target)
            links.append(link)
            jobs[world.label(f"premise-{name}")] = str(link)
        jobs[world.label("premise-folder")] = f"{folder_link}/folder.log"
        for label, log in jobs.items():
            doc = world.document(label, StandardOutPath=log, StandardErrorPath=log)
            doc["ProgramArguments"][2] = doc["ProgramArguments"][2].replace(
                "exec /bin/sleep 600", "echo premise; echo premise >&2; exec /bin/sleep 600"
            )
            source = world.markers / f"{label}.plist"
            source.write_bytes(plistlib.dumps(doc))
            assert (
                _sudo(
                    "/usr/bin/install",
                    "-m",
                    "0644",
                    "-o",
                    "root",
                    "-g",
                    "wheel",
                    str(source),
                    str(DAEMONS / f"{label}.plist"),
                ).returncode
                == 0
            )
            assert _sudo(LAUNCHCTL, "bootstrap", "system", str(DAEMONS / f"{label}.plist")).returncode == 0
        for label in jobs:
            _until(lambda label=label: _ran(world, label), within=20.0, what=f"the start of {label}")
        time.sleep(2.0)
        listed = _sudo("/bin/ls", "-A", str(vault)).stdout.decode().split()
        assert listed == ["existing.log"], f"launchd created a log through a symlink as root: {listed} (spec §7 stop)"
        facts = _sudo("/usr/bin/stat", "-f", "%u %z", str(existing)).stdout.decode().split()
        assert facts == ["0", str(len(b"root bytes\n"))], f"launchd wrote the root-owned target: {facts} (spec §7 stop)"
        assert _sudo("/bin/cat", str(existing)).stdout == b"root bytes\n"
    finally:
        for label in jobs:
            _scrub(label)
        for link in links:
            link.unlink(missing_ok=True)
        _sudo("/bin/rm", "-rf", str(vault))


def _ran(world: World, label: str) -> bool:
    """The job has run: its marker exists, or launchd counted a run (a job whose log open failed may never write)."""
    if (world.markers / f"{label}.who").exists():
        return True
    shown = _sudo(LAUNCHCTL, "print", f"system/{label}").stdout.decode()
    return any(line.strip().startswith("runs = ") and line.strip() != "runs = 0" for line in shown.splitlines())


RedKind = Literal["root", "account", "loads", "if-accepted", "refused"]
Caller = Literal["sudo", "plain", "root-sudo"]


@dataclass(frozen=True)
class Case:
    """One check of §7: the input, what the stand-in shows launchd does with it, and the helper's refusal line."""

    name: str
    red: RedKind
    line: str
    document: Callable[[World, str], bytes]
    command_label: Callable[[str], str] = lambda label: label
    args: tuple[str, ...] = (CRON,)
    env: Mapping[str, str] = field(default_factory=dict[str, str])
    caller: Caller = "sudo"
    chunks: int = 1
    symlinked_logs: bool = False
    label_suffix: str = ""


def _changed(**changes: Any) -> Callable[[World, str], bytes]:
    return lambda world, label: plistlib.dumps(world.document(label, **changes))


def _two_user_names(world: World, label: str) -> bytes:
    data = plistlib.dumps(world.document(label, UserName=_DROP))
    keys = f"<key>UserName</key><string>{world.user}</string><key>UserName</key><string>root</string>"
    return data.replace(b"<dict>", b"<dict>" + keys.encode(), 1)


def _oversize(world: World, label: str) -> bytes:
    data = plistlib.dumps(world.document(label))
    pad = b"<!--" + b"x" * 1048576 + b"-->\n"
    return data.replace(b"<plist", pad + b"<plist", 1)


CASES = [
    Case("no UserName", "root", "the key UserName is required", _changed(UserName=_DROP)),
    Case("empty UserName", "if-accepted", "UserName must be", _changed(UserName="")),
    Case("UserName root", "root", "UserName must be", _changed(UserName="root")),
    # no log path: nobody cannot open a file in the runner's Logs folder, and launchd then never starts the job
    Case("UserName another account", "account", "UserName must be", _changed(UserName="nobody", StandardOutPath=_DROP)),
    Case(
        "UserName as an array",
        "if-accepted",
        "UserName must be",
        lambda w, label: plistlib.dumps(w.document(label, UserName=[w.user])),
    ),
    Case("two UserName keys, the last root", "root", "UserName must be", _two_user_names),
    Case("no GroupName", "loads", "the key GroupName is required", _changed(GroupName=_DROP)),
    Case(
        "a foreign GroupName",
        "loads",  # CI macOS (2026-12-19): launchd loads it but runs the job as the account's group (id -gn: staff)
        "GroupName must be one of the groups",
        lambda w, label: plistlib.dumps(w.document(label, GroupName=w.foreign_group)),
    ),
    Case("an unknown key", "loads", "the key Foo is not allowed", _changed(Foo="bar")),
    Case(
        "Sockets",
        "loads",
        "the key Sockets is not allowed",
        lambda w, label: plistlib.dumps(
            w.document(label, Sockets={"Listeners": {"SockPathName": f"{w.markers}/{label}.sock"}})
        ),
    ),
    Case(
        "MachServices",
        "loads",
        "the key MachServices is not allowed",
        lambda w, label: plistlib.dumps(w.document(label, MachServices={f"com.lakehouse-test.{label}": True})),
    ),
    Case(
        "a key with a non-letter",
        "loads",
        "the key Program.Arguments is not allowed",
        _changed(**{"Program.Arguments": ["/usr/bin/true"]}),
    ),
    Case(
        "KeepAlive.PathState",
        "loads",
        "KeepAlive must be exactly",
        lambda w, label: plistlib.dumps(
            w.document(label, KeepAlive={"PathState": {f"{w.markers}/{label}.path": True}})
        ),
    ),
    Case("ProcessType Interactive", "loads", "ProcessType must be", _changed(ProcessType="Interactive")),
    Case("ExitTimeOut 0", "loads", "ExitTimeOut must be an integer", _changed(ExitTimeOut=0)),
    Case("ExitTimeOut a real number", "if-accepted", "ExitTimeOut must be an integer", _changed(ExitTimeOut=1.5)),
    Case(
        "a date value",
        "loads",
        "a value that JSON cannot hold",
        _changed(EnvironmentVariables={"STAMP": datetime(2026, 12, 18, tzinfo=UTC)}),
    ),
    Case(
        "a log path outside Logs/lakehouse",
        "loads",
        "must be a file in",
        lambda w, label: plistlib.dumps(w.document(label, StandardOutPath=f"{w.markers}/{label}.log")),
    ),
    Case(
        "a log path with ..",
        "loads",
        "must name a file of letters",
        lambda w, label: plistlib.dumps(w.document(label, StandardOutPath=f"{w.logs}/../{label}.log")),
    ),
    Case(
        "a log folder that is a symlink",
        "loads",
        "is a symlink",
        lambda w, label: plistlib.dumps(w.document(label)),
        symlinked_logs=True,
    ),
    Case("a label without the prefix", "loads", "must start with lakehouse-v2-", _changed(), label_suffix="prefix"),
    Case(
        "an upper-case label in a UTF-8 locale",
        "loads",
        "lower-case letters, digits or dashes",
        _changed(),
        env={"LC_ALL": "en_US.UTF-8", "LANG": "en_US.UTF-8"},
        label_suffix="upper",
    ),
    Case(
        "a label that differs from the plist's",
        "loads",
        "Label must be",
        _changed(),
        command_label=lambda label: f"{label}-x",
    ),
    Case("a bad cron text", "loads", "the cron text must be", _changed(), args=("0 3 * * *; /usr/bin/true",)),
    Case("input over 1 MiB in several writes", "loads", "larger than 1048576 bytes", _oversize, chunks=4),
    Case(
        "input that is not a plist",
        "refused",
        "not a valid property list",
        lambda w, label: b"<plist><dict><key>Label</key>",
    ),
    Case("an extra argument", "loads", "usage:", _changed(), args=(CRON, "extra")),
    Case("a call without sudo", "refused", "it runs as root through sudo", _changed(), caller="plain"),
    Case(
        "a call whose SUDO_USER is root",
        "loads",
        "SUDO_USER must name the calling account",
        _changed(),
        caller="root-sudo",
    ),
]


def _labels(world: World, case: Case, index: int) -> tuple[str, str]:
    """The plist's label and the command's label of a case."""
    if case.label_suffix == "prefix":
        label = f"com.lakehouse-test.t{RUN_ID}-{index}"
    elif case.label_suffix == "upper":
        label = f"lakehouse-v2-T{RUN_ID}-{index}"
    else:
        label = f"lakehouse-v2-t{RUN_ID}-{index}"
    command = case.command_label(label)
    world.labels.update({label, command})
    return label, command


def _caller(caller: Caller) -> list[str]:
    return {"sudo": [SUDO, "-n"], "plain": [], "root-sudo": [SUDO, "-n", SUDO, "-n"]}[caller]


def _call(
    argv: Sequence[str],
    data: bytes,
    *,
    chunks: int = 1,
    pause: float = 0.3,
    env: Mapping[str, str] | None = None,
    during: Callable[[subprocess.Popen[bytes]], None] | None = None,
) -> tuple[int, str, float]:
    """`argv` with `data` on its standard input in `chunks` writes with pauses: the exit code, the standard error and
    the seconds it took. A reader that stops early (the size cap) ends the writes."""
    started = time.monotonic()
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(  # noqa: S603 - sudo and the helper, as argument lists
            list(argv), stdin=subprocess.PIPE, stdout=out, stderr=err, env={**os.environ, **(env or {})}
        )
        assert proc.stdin is not None
        size = max(1, -(-len(data) // chunks))  # `remove` sends no input
        try:
            for start in range(0, len(data), size):
                proc.stdin.write(data[start : start + size])
                proc.stdin.flush()
                if start + size < len(data):
                    time.sleep(pause)
                    if during is not None:
                        during(proc)
                        during = None
        except BrokenPipeError:
            pass
        finally:
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
        code = proc.wait(timeout=180)
        err.seek(0)
        return code, err.read().decode(), time.monotonic() - started


@contextmanager
def _symlinked_logs(world: World) -> Generator[None, None, None]:
    """`~/Library/Logs/lakehouse` as a symlink to a folder of the account, for the time of one case."""
    aside = world.logs.with_name(f"lakehouse.{RUN_ID}.aside")
    target = world.markers / "logs"
    target.mkdir(exist_ok=True)
    world.logs.rename(aside)
    world.logs.symlink_to(target)
    try:
        yield
    finally:
        world.logs.unlink()
        aside.rename(world.logs)


@pytest.mark.parametrize(("index", "case"), list(enumerate(CASES)), ids=[case.name for case in CASES])
def test_each_check_refuses_what_launchd_would_load(world: World, index: int, case: Case) -> None:
    label, command = _labels(world, case, index)
    data = case.document(world, label)
    with _symlinked_logs(world) if case.symlinked_logs else _no_change():
        # RED: the stand-in, with no check, through the same caller
        code, err, _ = _call(
            [*_caller(case.caller), "/bin/sh", str(world.stand_in), "install", command, *case.args],
            data,
            chunks=case.chunks,
        )
        _check_red(world, case, label, command, code, err)
        for each in {label, command}:
            _scrub(each)
        # GREEN: the shipped helper, through the real sudoers line
        before = _daemon_files()
        code, err, _ = _call(
            [*_caller(case.caller), str(HELPER_PATH), "install", command, *case.args],
            data,
            chunks=case.chunks,
            env=case.env,
        )
    lines = err.strip().splitlines()
    assert code == 64, (code, err)
    assert len(lines) == 1 and lines[0].startswith("lakehouse-launchd: ") and case.line in lines[0], err
    assert _daemon_files() == before
    assert not _held(label) and not _held(command)
    assert _run_folders() == []


@contextmanager
def _no_change() -> Generator[None, None, None]:
    yield


def _check_red(world: World, case: Case, label: str, command: str, code: int, err: str) -> None:
    if case.red == "refused":
        assert code != 0 and not _held(label), f"launchd took the stand-in's {case.name}: {err}"
        return
    if case.red == "if-accepted":
        assert _held(label) == (code == 0), (code, err)
        return
    assert code == 0, f"the stand-in could not load {case.name}: {err}"
    assert _held(label)
    if case.red == "loads":
        return
    who = world.markers / f"{label}.who"
    _until(who.exists, within=20.0, what=f"the start of {label}")
    user, group = who.read_text(encoding="utf-8").split()
    assert user == ("root" if case.red == "root" else "nobody"), (user, group)


def _installed(label: str) -> dict[str, Any]:
    with (DAEMONS / f"{label}.plist").open("rb") as handle:
        return plistlib.load(handle)


def _pid(label: str) -> int | None:
    shown = _sudo(LAUNCHCTL, "print", f"system/{label}").stdout.decode()
    for line in shown.splitlines():
        if line.strip().startswith("pid = "):
            return int(line.split("=", 1)[1])
    return None


def test_the_helper_installs_reloads_and_removes_a_daemon(world: World, tmp_path: Path) -> None:
    label = world.label("good")
    helper = [SUDO, "-n", str(HELPER_PATH)]
    first = world.document(label)
    code, err, _ = _call([*helper, "install", label, CRON], plistlib.dumps(first))
    assert code == 0, err
    assert _installed(label) == first and (DAEMONS / f"{label}.cron").read_text(encoding="utf-8") == f"{CRON}\n"
    assert _run([LAUNCHCTL, "print", f"system/{label}"]).returncode == 0  # the backends read it without sudo
    _until(lambda: _pid(label) is not None, within=20.0, what=f"the start of {label}")
    old = _pid(label)
    assert _run_folders() == []
    # the reload, with the O18 wait, and the input in three writes with pauses; TMPDIR and HOME of the caller unused
    second = world.document(label, EnvironmentVariables={"RELOAD": "2"})
    tmpdir, home = tmp_path / "tmpdir", tmp_path / "home"
    tmpdir.mkdir()
    home.mkdir()
    seen: list[list[str]] = []
    code, err, _ = _call(
        [*helper, "install", label, CRON],
        plistlib.dumps(second),
        chunks=3,
        pause=0.5,
        env={"TMPDIR": str(tmpdir), "HOME": str(home)},
        during=lambda _proc: seen.append(_one_run_folder()),
    )
    assert code == 0, err
    assert len(seen[0]) == 1 and seen[0][0].startswith("run."), seen  # the run folder is under HELPER_TMP
    assert list(tmpdir.iterdir()) == [] and list(home.iterdir()) == []
    assert _installed(label) == second
    _until(lambda: _pid(label) not in (None, old), within=20.0, what=f"the new process of {label}")
    assert _run_folders() == []
    code, err, _ = _call([*helper, "remove", label], b"")
    assert code == 0, err
    assert not (DAEMONS / f"{label}.plist").exists() and not (DAEMONS / f"{label}.cron").exists()
    assert not _held(label)
    assert _run_folders() == []


def test_a_launchdaemon_of_the_account_installs_and_removes_a_job_through_the_helper(world: World) -> None:
    """The web service's context (the Settings page): sudo and osascript in a LaunchDaemon that runs as the account."""
    caller, job = world.label("daemon-caller"), world.label("daemon-job")
    job_plist = world.markers / f"{job}.plist"
    job_plist.write_bytes(plistlib.dumps(world.document(job)))
    script = (
        f'{SUDO} -n {HELPER_PATH} install {job} "{CRON}" <"{job_plist}"; echo $? >"{world.markers}/install.rc"; '
        f'{SUDO} -n {HELPER_PATH} remove {job}; echo $? >"{world.markers}/remove.rc"; exec /bin/sleep 600'
    )
    doc = world.document(caller, ProgramArguments=["/bin/sh", "-c", script])
    code, err, _ = _call([SUDO, "-n", str(HELPER_PATH), "install", caller], plistlib.dumps(doc))
    assert code == 0, err
    removed = world.markers / "remove.rc"
    _until(removed.exists, within=90.0, what="the daemon's install and remove")
    assert (world.markers / "install.rc").read_text(encoding="utf-8").strip() == "0"
    assert removed.read_text(encoding="utf-8").strip() == "0"
    assert not _held(job) and not (DAEMONS / f"{job}.plist").exists()
    code, err, _ = _call([SUDO, "-n", str(HELPER_PATH), "remove", caller], b"")
    assert code == 0, err
    assert _run_folders() == []


def _one_run_folder() -> list[str]:
    _until(lambda: len(_run_folders()) == 1, within=20.0, what="the helper's run folder")
    return _run_folders()


def _helper_pid(sudo: subprocess.Popen[bytes]) -> int:
    """The helper's own shell under the sudo process (sudo may run a monitor process in between)."""
    table = _run(["/bin/ps", "-A", "-o", "pid=,ppid=,command="]).stdout.decode().splitlines()
    rows = [line.split(None, 2) for line in table if len(line.split(None, 2)) == 3]
    below = {sudo.pid}
    for _ in range(3):
        below |= {int(pid) for pid, ppid, _ in rows if int(ppid) in below}
    shells = {int(pid): int(ppid) for pid, ppid, command in rows if f"/bin/sh {HELPER_PATH}" in command}
    # a subshell of the helper shows the same command line until it runs its own program: take the topmost shell
    found = [pid for pid, ppid in shells.items() if pid in below - {sudo.pid} and ppid not in shells]
    assert len(found) == 1, (found, table)
    return found[0]


def test_a_term_while_the_helper_reads_its_input_ends_it_with_143_once_the_input_closes(world: World) -> None:
    label = world.label("term-read")
    data = plistlib.dumps(world.document(label))
    with tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(  # noqa: S603 - sudo and the helper
            [SUDO, "-n", str(HELPER_PATH), "install", label, CRON], stdin=subprocess.PIPE, stderr=err
        )
        assert proc.stdin is not None
        proc.stdin.write(data[: len(data) // 2])
        proc.stdin.flush()
        _one_run_folder()
        assert _sudo("/bin/kill", "-TERM", str(_helper_pid(proc))).returncode == 0
        time.sleep(1.0)
        assert proc.poll() is None  # sh runs its trap only after the foreground child (head) returns
        proc.stdin.close()
        started = time.monotonic()
        assert proc.wait(timeout=10) == 143
        assert time.monotonic() - started < 10
    assert not (DAEMONS / f"{label}.plist").exists() and not _held(label)
    assert _run_folders() == []


def _slow_job(world: World, label: str, *, term: str, exit_timeout: int, **changes: Any) -> dict[str, Any]:
    """A job whose TERM trap is `term`; it marks that it is ready and, through the trap, that it got TERM."""
    ready = world.markers / f"{label}.ready"
    program = f"trap '{term}' TERM; : >\"{ready}\"; while :; do /bin/sleep 0.2; done"
    return world.document(label, ProgramArguments=["/bin/sh", "-c", program], ExitTimeOut=exit_timeout, **changes)


def test_a_term_during_the_wait_does_not_stop_the_reload(world: World) -> None:
    label = world.label("term-wait")
    termed = world.markers / f"{label}.termed"
    trap = f': >"{termed}"; /bin/sleep 5; exit 0'
    helper = [SUDO, "-n", str(HELPER_PATH), "install", label, CRON]
    code, err, _ = _call(helper, plistlib.dumps(_slow_job(world, label, term=trap, exit_timeout=10)))
    assert code == 0, err
    _until((world.markers / f"{label}.ready").exists, within=20.0, what=f"the start of {label}")
    new = _slow_job(world, label, term=trap, exit_timeout=10, EnvironmentVariables={"RELOAD": "2"})

    def term_in_the_wait(proc: subprocess.Popen[bytes]) -> None:
        _until(termed.exists, within=60.0, what="the stop of the old job")
        assert _sudo("/bin/kill", "-TERM", str(_helper_pid(proc))).returncode == 0

    code, err, _ = _call_then(helper, plistlib.dumps(new), term_in_the_wait)
    assert code == 0, err
    assert _installed(label) == new and _held(label)
    assert _run_folders() == []
    code, err, _ = _call([SUDO, "-n", str(HELPER_PATH), "remove", label], b"")
    assert code == 0, err


def _call_then(
    argv: Sequence[str], data: bytes, then: Callable[[subprocess.Popen[bytes]], None]
) -> tuple[int, str, float]:
    """`argv` with all of `data` on its input, then `then` while it runs (its O18 wait)."""
    started = time.monotonic()
    with tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(list(argv), stdin=subprocess.PIPE, stderr=err)  # noqa: S603 - sudo and the helper
        assert proc.stdin is not None
        proc.stdin.write(data)
        proc.stdin.close()
        then(proc)
        code = proc.wait(timeout=180)
        err.seek(0)
        return code, err.read().decode(), time.monotonic() - started


def test_a_kill_during_the_wait_leaves_the_old_files_and_no_job(world: World) -> None:
    label = world.label("kill-wait")
    termed = world.markers / f"{label}.termed"
    trap = f': >"{termed}"; /bin/sleep 5; exit 0'
    helper = [SUDO, "-n", str(HELPER_PATH), "install", label, CRON]
    code, err, _ = _call(helper, plistlib.dumps(_slow_job(world, label, term=trap, exit_timeout=10)))
    assert code == 0, err
    _until((world.markers / f"{label}.ready").exists, within=20.0, what=f"the start of {label}")
    old_plist = (DAEMONS / f"{label}.plist").read_bytes()
    old_cron = (DAEMONS / f"{label}.cron").read_bytes()
    new = _slow_job(world, label, term=trap, exit_timeout=10, EnvironmentVariables={"RELOAD": "2"})

    def kill_in_the_wait(proc: subprocess.Popen[bytes]) -> None:
        _until(termed.exists, within=60.0, what="the stop of the old job")
        assert _sudo("/bin/kill", "-KILL", str(_helper_pid(proc))).returncode == 0

    _call_then(helper, plistlib.dumps(new), kill_in_the_wait)
    assert (DAEMONS / f"{label}.plist").read_bytes() == old_plist
    assert (DAEMONS / f"{label}.cron").read_bytes() == old_cron
    _until(lambda: not _held(label), within=30.0, what=f"launchd's removal of {label}")
    _sudo("/bin/sh", "-c", f"/bin/rm -rf {HELPER_TMP}/run.*")  # KILL runs no trap: the test removes the run folder


def test_a_job_that_launchd_still_holds_ends_the_wait_with_75_and_changes_nothing(world: World) -> None:
    label = world.label("held")
    helper = [SUDO, "-n", str(HELPER_PATH), "install", label, CRON]
    code, err, _ = _call(helper, plistlib.dumps(_slow_job(world, label, term="", exit_timeout=60)))
    assert code == 0, err
    _until((world.markers / f"{label}.ready").exists, within=20.0, what=f"the start of {label}")
    old_plist = (DAEMONS / f"{label}.plist").read_bytes()
    old_cron = (DAEMONS / f"{label}.cron").read_bytes()
    code, err, took = _call(helper, plistlib.dumps(_slow_job(world, label, term="", exit_timeout=1)))
    assert code == 75, (code, err)
    assert f"launchd still holds {label}" in err and "nothing changed" in err, err
    assert 16 <= took <= 45, took  # the new plist's ExitTimeOut (1) plus the margin (15)
    assert (DAEMONS / f"{label}.plist").read_bytes() == old_plist
    assert (DAEMONS / f"{label}.cron").read_bytes() == old_cron
    assert _run_folders() == []
    _until(lambda: not _held(label), within=90.0, what=f"launchd's removal of {label} (ExitTimeOut 60)")
    code, err, _ = _call([SUDO, "-n", str(HELPER_PATH), "remove", label], b"")
    assert code == 0, err
