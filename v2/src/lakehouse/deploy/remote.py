"""How the workstation reaches an install (local-install spec §12.1, §12.3): over SSH, or on this machine.

`SshRemote` uses the system `ssh` client with an argument list on the workstation side; the remote command is one
string that `shlex.join` quotes for the install's POSIX shell, and every install-side tool runs by its absolute path
(`/bin/cat`, `/usr/bin/tar`, the manifest's `uv` and `git`), so no step relies on the SSH session's PATH. A command
runs under `/usr/bin/env -i` with exactly the environment that the deploy gives it. `LocalRemote` does the same steps
on this machine: the install tier's `ssh = "local"`.
"""

from __future__ import annotations

import io
import os
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tarfile
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, Protocol

from lakehouse.errors import DeployError
from lakehouse.wrapper.release import resolve_release

__all__ = ["LocalRemote", "Remote", "RemoteResult", "SshRemote"]

_SSH_TARGET: Final = re.compile(r"^(?:[A-Za-z0-9._-]+@)?[A-Za-z0-9][A-Za-z0-9._-]*$")
_NO_SUCH_FILE: Final = "No such file"
_USER_NAMES: Final = ("HOME", "USER", "LOGNAME")


@dataclass(frozen=True)
class RemoteResult:
    returncode: int
    stdout: bytes
    stderr: bytes

    def text(self) -> str:
        return self.stdout.decode("utf-8", errors="replace")

    def error(self) -> str:
        lines = [line for line in self.stderr.decode("utf-8", errors="replace").splitlines() if line.strip()]
        return lines[-1] if lines else f"exit {self.returncode}"


class Remote(Protocol):
    @property
    def windows(self) -> bool:
        """Whether the install's paths are Windows paths (only an install on this machine can be)."""
        ...

    def path(self, root: str, *parts: str) -> str: ...

    def read_file(self, path: str) -> bytes | None:
        """The file's bytes, or None when it does not exist."""
        ...

    def read_link(self, path: str) -> str | None:
        """Where a symbolic link or junction points, or None when `path` is no link."""
        ...

    def unpack(self, data: bytes, folder: str) -> None:
        """A tar archive into `folder` (made here), without the first part of each path (`v2/`)."""
        ...

    def remove_tree(self, folder: str) -> None:
        """Remove `folder` and everything in it; nothing when it does not exist."""
        ...

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult:
        """`argv` with exactly `env`."""
        ...

    def user_env(self) -> dict[str, str]:
        """The install user's environment that a task of the user gets from its OS manager (HOME, USER, LOGNAME)."""
        ...


def _writable_then_retry(function: Callable[[str], object], path: str, _error: BaseException) -> None:
    """`shutil.rmtree` on Windows stops at a read-only file: make it writable and remove it again."""
    os.chmod(path, stat.S_IWRITE)
    function(path)


class LocalRemote:
    """The install on this machine."""

    windows: bool = sys.platform == "win32"

    def path(self, root: str, *parts: str) -> str:
        return str(Path(root).joinpath(*parts))

    def read_file(self, path: str) -> bytes | None:
        try:
            return Path(path).read_bytes()
        except FileNotFoundError:
            return None

    def read_link(self, path: str) -> str | None:
        link = Path(path)
        return str(resolve_release(link)) if link.is_symlink() or link.is_junction() else None

    def unpack(self, data: bytes, folder: str) -> None:
        target = Path(folder)
        target.mkdir(parents=True)
        with tarfile.open(fileobj=io.BytesIO(data)) as archive:
            members: list[tarfile.TarInfo] = []
            for member in archive.getmembers():
                parts = member.name.split("/", 1)
                if len(parts) < 2 or not parts[1]:
                    continue  # the `v2/` folder itself
                member.name = parts[1]
                members.append(member)
            archive.extractall(target, members=members, filter="data")

    def remove_tree(self, folder: str) -> None:
        if Path(folder).exists():
            shutil.rmtree(folder, onexc=_writable_then_retry)

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult:
        done = subprocess.run(  # noqa: S603 - the install's own tools, as an argument list
            list(argv), env=dict(env), input=stdin, capture_output=True, check=False
        )
        return RemoteResult(done.returncode, done.stdout, done.stderr)

    def user_env(self) -> dict[str, str]:
        return dict(os.environ)


class SshRemote:
    """An install over SSH. The host is a POSIX host (macOS or Linux)."""

    windows: bool = False

    def __init__(self, target: str, *, ssh: str = "ssh") -> None:
        if not _SSH_TARGET.match(target):
            raise DeployError(f"{target!r} is not an SSH target: name user@host or host")
        self.target = target
        self._ssh_program = ssh

    def _ssh(self, argv: Sequence[str], *, stdin: bytes | None = None) -> RemoteResult:
        done = subprocess.run(  # noqa: S603 - the system ssh client, as an argument list
            [self._ssh_program, "-o", "BatchMode=yes", "--", self.target, shlex.join(argv)],
            input=stdin,
            capture_output=True,
            check=False,
        )
        return RemoteResult(done.returncode, done.stdout, done.stderr)

    def path(self, root: str, *parts: str) -> str:
        return str(PurePosixPath(root).joinpath(*parts))

    def read_file(self, path: str) -> bytes | None:
        result = self._ssh(["/bin/cat", path])
        if result.returncode == 0:
            return result.stdout
        if _NO_SUCH_FILE in result.stderr.decode("utf-8", errors="replace"):
            return None
        raise DeployError(f"cannot read {path} on {self.target}: {result.error()}")

    def read_link(self, path: str) -> str | None:
        result = self._ssh(["/usr/bin/readlink", path])
        if result.returncode != 0:
            return None
        target = PurePosixPath(result.text().strip())
        return str(target if target.is_absolute() else PurePosixPath(path).parent / target)

    def unpack(self, data: bytes, folder: str) -> None:
        for argv, stdin in (
            (["/bin/mkdir", "-p", folder], None),
            (["/usr/bin/tar", "-x", "-f", "-", "-C", folder, "--strip-components=1"], data),
        ):
            result = self._ssh(argv, stdin=stdin)
            if result.returncode != 0:
                raise DeployError(f"{argv[0]} on {self.target} failed: {result.error()}")

    def remove_tree(self, folder: str) -> None:
        result = self._ssh(["/bin/rm", "-rf", "--", folder])
        if result.returncode != 0:
            raise DeployError(f"cannot remove {folder} on {self.target}: {result.error()}")

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult:
        return self._ssh(
            ["/usr/bin/env", "-i", *(f"{name}={value}" for name, value in env.items()), *argv], stdin=stdin
        )

    def interactive(self, argv: Sequence[str]) -> int:
        """`argv` on the host with this terminal (`ssh -t`): the host's prompts (the `sudo` password of the root setup)
        reach the operator, and the command's output goes to this terminal. Its exit code."""
        done = subprocess.run(  # noqa: S603 - the system ssh client, as an argument list
            [self._ssh_program, "-t", "-o", "BatchMode=yes", "--", self.target, shlex.join(argv)], check=False
        )
        return done.returncode

    def user_env(self) -> dict[str, str]:
        found: dict[str, str] = {}
        for name in _USER_NAMES:
            result = self._ssh(["/usr/bin/printenv", name])
            if result.returncode == 0 and result.text().strip():
                found[name] = result.text().strip()
        return found
