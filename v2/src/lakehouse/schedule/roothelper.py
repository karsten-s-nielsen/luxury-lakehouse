"""The root helper of macOS (local-install spec §7, §10.2 check 18; owner decision O19; plan Task 28).

On macOS a system-mode install loads its LaunchDaemons through one root helper, `lakehouse-launchd`, that one sudoers
file lets the run-as account run without a password, without `SETENV` and without kept variables. So no root step
waits for the owner at the Mac. The helper is a POSIX `sh` script of the release (`HELPER_RELPATH`), which the one-time
setup (`lakehouse deploy <host> --root-setup`) installs as `HELPER_PATH`. It checks the plist on its standard input by
its structure and installs only what it checked.

`RootHelper` is the helper as the install sees it: its state (check 18) and its two calls. `apply_with_helper` and
`remove_with_helper` are what the launchd backends do with it in system mode: they never hide launchd's or the
helper's error, and without a healthy helper they give the one setup command instead of root steps to paste.
"""

from __future__ import annotations

import getpass
import hashlib
import os
import stat
import subprocess
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final, Literal

__all__ = [
    "CURRENT_TEXT",
    "HELPER_CAP",
    "HELPER_PATH",
    "HELPER_RELPATH",
    "HELPER_SHA256",
    "HELPER_TMP",
    "SETUP_RELPATH",
    "STATE_TEXT",
    "SUDOERS_PATH",
    "HelperState",
    "RootHelper",
    "SystemApply",
    "apply_with_helper",
    "real_account",
    "remove_with_helper",
    "setup_hint",
]

HELPER_PATH: Final = Path("/Library/PrivilegedHelperTools/lakehouse-launchd")
SUDOERS_PATH: Final = Path("/etc/sudoers.d/lakehouse-launchd")
#: The helper and its setup in the release (the `v2` tree).
HELPER_RELPATH: Final = "deploy/macos/lakehouse-launchd"
SETUP_RELPATH: Final = "deploy/macos/root-helper-setup.sh"
#: The SHA-256 of `HELPER_RELPATH`. A unit test keeps it equal to the file and to the digest in the setup script.
HELPER_SHA256: Final = "211a94e80543f8f7dd8496732d8bf8f6a42077b37f04e40ae776a3a48e5a337d"
#: The parent of the helper's run folders (`root:wheel`, `0700`); the setup makes it, the helper checks it.
HELPER_TMP: Final = Path("/private/var/db/lakehouse-launchd")
#: The largest plist that the helper reads (1 MiB). A cron with 500 launchd intervals renders 77,041 bytes.
HELPER_CAP: Final = 1048576
#: The longest helper call: the wait of a job with the largest `ExitTimeOut` (600 s plus 15 s), with the checks.
HELPER_TIMEOUT_S: Final = 900
CURRENT_TEXT: Final = "the installed plist is the rendered one and launchd holds the job: nothing to do"

HelperState = Literal["ok", "missing", "unsafe", "other-digest", "not-allowed", "setenv", "env-keep"]

#: Each state in words, for check 18 and for a stale install.
STATE_TEXT: Final[Mapping[HelperState, str]] = {
    "ok": f"the root helper {HELPER_PATH} is this release's, and sudo allows it without SETENV and with !env_keep",
    "missing": f"the root helper {HELPER_PATH} or its folder {HELPER_TMP} is missing",
    "unsafe": (
        f"the root helper {HELPER_PATH}, a folder above it or {HELPER_TMP} is not root-only (the helper and its "
        f"folders root-owned with no write for group or other, {HELPER_TMP} root:wheel 0700)"
    ),
    "other-digest": f"the root helper {HELPER_PATH} is not the one of this release",
    "not-allowed": "sudo does not let the run-as account run the root helper without a password",
    "setenv": "sudo lists the root helper with SETENV, so a caller could set its variables",
    "env-keep": f"sudo does not list the root helper's default Defaults!{HELPER_PATH} !env_keep",
}

# The exit codes of the helper (spec §7): a refused check, launchd's own error at `bootstrap`, and a job that launchd
# still holds after the wait.
_REASONS: Final[Mapping[int, str]] = {
    64: "the root helper refused it",
    5: "launchd refused the job",
    75: "the old job is still being removed",
}
_GROUP_OTHER_WRITE: Final = stat.S_IWGRP | stat.S_IWOTH

Runner = Callable[..., "subprocess.CompletedProcess[Any]"]
SystemState = Literal["current", "applied", "stale"]


def setup_hint(host: str | None) -> str:
    """The one setup command, run on the workstation; `<host>` when the install does not know its name."""
    where = host or "<host>"
    return f"lakehouse deploy {where} --root-setup (on the workstation, from v2/; it asks for the Mac's password once)"


@dataclass(frozen=True)
class SystemApply:
    """The result of a system-mode install or removal on macOS: `current` (nothing to do, no helper call), `applied`
    (the helper loaded or removed the job), or `stale` with the reason, and with the setup command when the helper
    is not set up."""

    state: SystemState
    detail: str
    setup: str | None = None


def _text(data: bytes | str | None) -> str:
    if data is None:
        return ""
    return data if isinstance(data, str) else data.decode("utf-8", errors="replace")


def _last_line(text: str) -> str:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    return lines[-1] if lines else ""


def _root_file(facts: os.stat_result) -> bool:
    return (
        stat.S_ISREG(facts.st_mode)
        and facts.st_uid == 0
        and facts.st_gid == 0
        and not facts.st_mode & _GROUP_OTHER_WRITE
    )


def _root_folder(facts: os.stat_result) -> bool:
    return stat.S_ISDIR(facts.st_mode) and facts.st_uid == 0 and not facts.st_mode & _GROUP_OTHER_WRITE


def _private_folder(facts: os.stat_result) -> bool:
    return (
        stat.S_ISDIR(facts.st_mode) and facts.st_uid == 0 and facts.st_gid == 0 and stat.S_IMODE(facts.st_mode) == 0o700
    )


def _listing_state(listing: str, helper: str) -> HelperState:
    """The state that `sudo -n -l` gives: a `NOPASSWD` rule for the helper, no `SETENV` on it, and its `!env_keep`
    default. A rule line reads `(root) NOPASSWD: NOSETENV: <helper>`; its tags are the words that end with `:`."""
    lines = [line.strip() for line in listing.splitlines()]
    rules = [line for line in lines if line.startswith("(") and line.endswith(f" {helper}")]
    tags = [{word for word in line.split() if word.endswith(":")} for line in rules]
    if not any("NOPASSWD:" in found for found in tags):
        return "not-allowed"
    if any("SETENV:" in found for found in tags):
        return "setenv"
    if f"Defaults!{helper} !env_keep" not in lines:
        return "env-keep"
    return "ok"


def real_account() -> str:
    """The account of the process's real uid. `getpass.getuser` reads `LOGNAME` and `USER` first, which the caller's
    shell sets, so check 18 and the helper's caller would name another account (review A, O19-IMPL-20). Windows has no
    POSIX user database and no root helper: there it is `getpass.getuser`."""
    if sys.platform == "win32":
        return getpass.getuser()
    import pwd  # POSIX only: Windows has no pwd module

    return pwd.getpwuid(os.getuid()).pw_name


class RootHelper:
    """The root helper, as the install calls it: through `sudo -n`, as an argument list, never a shell."""

    def __init__(
        self,
        *,
        run: Runner = subprocess.run,
        sudo: str = "/usr/bin/sudo",
        path: Path = HELPER_PATH,
        lstat: Callable[[Path], os.stat_result] = os.lstat,
        read: Callable[[Path], bytes] = Path.read_bytes,
        user: Callable[[], str] | None = None,
    ) -> None:
        self._run = run
        self._sudo = sudo
        self._path = path
        self._lstat = lstat
        self._read = read
        self._user = user or real_account

    @property
    def caller(self) -> str:
        """The account that calls the helper (the web service's or the operator's)."""
        return self._user()

    def state(self, account: str) -> HelperState:
        """Check 18: the files, the folders, the digest, then what sudo allows `account` (spec §10.2)."""
        try:
            helper = self._lstat(self._path)
            folders = [self._lstat(folder) for folder in self._path.parents]
            private = self._lstat(HELPER_TMP)
        except (FileNotFoundError, NotADirectoryError):
            return "missing"
        if not _root_file(helper) or not all(_root_folder(facts) for facts in folders):
            return "unsafe"
        if not _private_folder(private):
            return "unsafe"
        if hashlib.sha256(self._read(self._path)).hexdigest() != HELPER_SHA256:
            return "other-digest"
        if self._user() != account:
            return "not-allowed"
        if self._call([self._sudo, "-n", "-l", str(self._path)], None).returncode != 0:
            return "not-allowed"
        listed = self._call([self._sudo, "-n", "-l"], None)
        if listed.returncode != 0:
            return "not-allowed"
        return _listing_state(listed.stdout, str(self._path))

    def install(self, label: str, plist: bytes, cron: str | None) -> subprocess.CompletedProcess[str]:
        """`sudo -n <helper> install <label> [<cron>]` with the plist on standard input."""
        argv = [self._sudo, "-n", str(self._path), "install", label, *([] if cron is None else [cron])]
        return self._call(argv, plist)

    def remove(self, label: str) -> subprocess.CompletedProcess[str]:
        """`sudo -n <helper> remove <label>`."""
        return self._call([self._sudo, "-n", str(self._path), "remove", label], None)

    def _call(self, argv: list[str], given: bytes | None) -> subprocess.CompletedProcess[str]:
        feed: dict[str, Any] = {"input": given} if given is not None else {"stdin": subprocess.DEVNULL}
        try:
            done = self._run(argv, capture_output=True, check=False, timeout=HELPER_TIMEOUT_S, **feed)
        except subprocess.TimeoutExpired:
            return subprocess.CompletedProcess(argv, 124, "", f"the root helper did not end in {HELPER_TIMEOUT_S} s")
        return subprocess.CompletedProcess(argv, done.returncode, _text(done.stdout), _text(done.stderr))


def _not_ready(helper: RootHelper, account: str) -> SystemApply | None:
    state = helper.state(account)
    if state == "ok":
        return None
    return SystemApply("stale", f"the root helper is not ready: {STATE_TEXT[state]}", setup_hint(None))


def _outcome(done: subprocess.CompletedProcess[str], done_text: str) -> SystemApply:
    if done.returncode == 0:
        return SystemApply("applied", done_text)
    line = _last_line(done.stderr) or _last_line(done.stdout) or f"exit {done.returncode}"
    reason = _REASONS.get(done.returncode, f"the root helper failed (exit {done.returncode})")
    return SystemApply("stale", f"{reason}: {line}")


def apply_with_helper(helper: RootHelper, label: str, plist: bytes, cron: str | None, *, account: str) -> SystemApply:
    """Load the rendered plist (and keep the cron text beside it) through the helper. A plist above the helper's cap
    is refused here, before any helper call."""
    if len(plist) > HELPER_CAP:
        return SystemApply(
            "stale",
            f"the rendered plist of {label} has {len(plist)} bytes, above the root helper's cap of {HELPER_CAP} "
            "bytes: choose a cron with fewer start times",
        )
    refused = _not_ready(helper, account)
    if refused is not None:
        return refused
    return _outcome(helper.install(label, plist, cron), f"launchd loaded {label} through the root helper")


def remove_with_helper(helper: RootHelper, label: str) -> SystemApply:
    """Unload the job and delete its files through the helper."""
    refused = _not_ready(helper, helper.caller)
    if refused is not None:
        return refused
    return _outcome(helper.remove(label), f"launchd removed {label}; the root helper deleted its files")
