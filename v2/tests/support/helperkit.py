"""A Mac with the root helper set up (local-install spec §7, owner decision O19), as `RootHelper` sees it (a helper
module, not a test).

`HelperWorld` answers the outside calls of `RootHelper`: the file facts (`lstat`), the installed helper's bytes, the
answers of `sudo -n -l`, and the helper's own runs. A healthy world is check 18 `ok`; each attribute breaks one
condition when a test changes it. `launchctl` is a fake `launchctl print` for the backends.
"""

from __future__ import annotations

import os
import stat
import subprocess
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Final

from lakehouse.schedule.roothelper import HELPER_PATH, HELPER_RELPATH, HELPER_TMP, HelperState, RootHelper

V2: Final = Path(__file__).resolve().parents[2]
LIST: Final = ["-n", "-l"]


def release_helper() -> bytes:
    """The root helper of this release, read at each call: the job image has no `deploy/` (dependabot spec D12)."""
    return (V2 / HELPER_RELPATH).read_bytes()


def file_stat(mode: int, *, uid: int = 0, gid: int = 0) -> os.stat_result:
    """An `lstat` result with the given type and mode bits, owner and group."""
    return os.stat_result((mode, 0, 0, 1, uid, gid, 0, 0, 0, 0))


def sudo_listing(account: str, *, tags: str = "NOPASSWD: NOSETENV:", defaults: bool = True) -> str:
    """`sudo -n -l` of an admin account with the setup's sudoers file (macOS sudo 1.9)."""
    lines = [f"Matching Defaults entries for {account} on mac-mini:", "    env_reset, env_keep+=BLOCKSIZE", ""]
    if defaults:
        lines += [f"Runas and Command-specific defaults for {account}:", f"    Defaults!{HELPER_PATH} !env_keep", ""]
    lines += [
        f"User {account} may run the following commands on mac-mini:",
        "    (ALL) ALL",
        f"    (root) {tags} {HELPER_PATH}",
    ]
    return "\n".join(lines) + "\n"


class HelperWorld:
    def __init__(self, account: str = "ops") -> None:
        self.account = account
        self.stats: dict[Path, os.stat_result] = {
            HELPER_PATH: file_stat(stat.S_IFREG | 0o755),
            **{folder: file_stat(stat.S_IFDIR | 0o755) for folder in HELPER_PATH.parents},
            HELPER_TMP: file_stat(stat.S_IFDIR | 0o700),
        }
        self.stats[HELPER_PATH.parent] = file_stat(stat.S_IFDIR | 0o1755)  # drwxr-xr-t root:wheel
        self.helper_bytes = release_helper()
        self.user = account
        self.allowed = True
        self.listing = sudo_listing(account)
        self.answer: tuple[int, str, str] = (0, "", "")
        self.calls: list[tuple[list[str], bytes | None]] = []

    def lstat(self, path: Path) -> os.stat_result:
        if path not in self.stats:
            raise FileNotFoundError(2, "No such file or directory", str(path))
        return self.stats[path]

    def read(self, path: Path) -> bytes:
        assert path == HELPER_PATH, path
        return self.helper_bytes

    def run(self, argv: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        args = list(argv)
        self.calls.append((args, kwargs.get("input")))
        if args[1:3] == LIST and len(args) == 4:  # sudo -n -l <helper>: is it allowed?
            if self.allowed:
                return subprocess.CompletedProcess(args, 0, f"{HELPER_PATH}\n".encode(), b"")
            return subprocess.CompletedProcess(args, 1, b"", b"sudo: a password is required\n")
        if args[1:3] == LIST:  # sudo -n -l: the listing
            return subprocess.CompletedProcess(args, 0, self.listing.encode(), b"")
        code, out, err = self.answer
        return subprocess.CompletedProcess(args, code, out.encode(), err.encode())

    def helper(self) -> RootHelper:
        return RootHelper(run=self.run, lstat=self.lstat, read=self.read, user=lambda: self.user)

    def runs(self) -> list[tuple[list[str], bytes | None]]:
        """The helper's own runs (install, remove), without the checks of its state."""
        return [(argv, given) for argv, given in self.calls if argv[1:3] != LIST]


def _missing(path: Path) -> Callable[[HelperWorld], None]:
    def change(world: HelperWorld) -> None:
        del world.stats[path]

    return change


def _facts(path: Path, mode: int, *, uid: int = 0, gid: int = 0) -> Callable[[HelperWorld], None]:
    def change(world: HelperWorld) -> None:
        world.stats[path] = file_stat(mode, uid=uid, gid=gid)

    return change


def _set(name: str, value: object) -> Callable[[HelperWorld], None]:
    def change(world: HelperWorld) -> None:
        setattr(world, name, value)

    return change


#: Each condition of check 18 that breaks (spec §10.2), the change that breaks it, and the state `RootHelper` gives.
BROKEN: Final[list[tuple[str, Callable[[HelperWorld], None], HelperState]]] = [
    ("no helper", _missing(HELPER_PATH), "missing"),
    ("no temporary folder", _missing(HELPER_TMP), "missing"),
    ("helper owned by the account", _facts(HELPER_PATH, stat.S_IFREG | 0o755, uid=501), "unsafe"),
    ("helper not in wheel", _facts(HELPER_PATH, stat.S_IFREG | 0o755, gid=20), "unsafe"),
    ("group-writable helper", _facts(HELPER_PATH, stat.S_IFREG | 0o775), "unsafe"),
    ("other-writable helper", _facts(HELPER_PATH, stat.S_IFREG | 0o757), "unsafe"),
    ("helper is a symlink", _facts(HELPER_PATH, stat.S_IFLNK | 0o755), "unsafe"),
    ("group-writable folder", _facts(HELPER_PATH.parent, stat.S_IFDIR | 0o775), "unsafe"),
    ("folder of the account", _facts(Path("/Library"), stat.S_IFDIR | 0o755, uid=501), "unsafe"),
    ("open temporary folder", _facts(HELPER_TMP, stat.S_IFDIR | 0o755), "unsafe"),
    ("temporary folder of the account", _facts(HELPER_TMP, stat.S_IFDIR | 0o700, uid=501), "unsafe"),
    ("temporary folder is a symlink", _facts(HELPER_TMP, stat.S_IFLNK | 0o700), "unsafe"),
    ("another helper", _set("helper_bytes", b"#!/bin/sh\nexit 0\n"), "other-digest"),
    ("sudo refuses", _set("allowed", False), "not-allowed"),
    ("another account", _set("user", "guest"), "not-allowed"),
    ("SETENV", _set("listing", sudo_listing("ops", tags="NOPASSWD: SETENV:")), "setenv"),
    ("no !env_keep", _set("listing", sudo_listing("ops", defaults=False)), "env-keep"),
]


def launchctl(*, loaded: bool) -> Any:
    """A `run` for the backends whose `launchctl print` finds the job (exit 0) or not (exit 113)."""

    def run(argv: Sequence[str], **kwargs: Any) -> subprocess.CompletedProcess[str]:
        args = list(argv)
        code = (0 if loaded else 113) if args[1:2] == ["print"] else 0
        return subprocess.CompletedProcess(args, code, "", "")

    return run
