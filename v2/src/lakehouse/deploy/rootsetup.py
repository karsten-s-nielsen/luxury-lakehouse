"""`lakehouse deploy <host> --root-setup`: the one-time setup of the root helper of macOS (local-install spec §7, owner
decision O19; plan Task 28).

The trust root is the workstation's git, never a file on the host that the install's account can change. The
workstation reads the setup script at the commit (default `HEAD`), prints the commit and computes the script's
SHA-256; it never reads the host's `BUILD.json`. On the host, `sudo /bin/sh -c` copies the release's setup script into
a root-only folder, checks the copy against that digest, runs the copy, and removes the folder. The owner types the
host's password at the `sudo` prompt (`ssh -t`); nothing else is typed. A host whose release holds another script
stops at the check, and the message names the commit to deploy first.
"""

from __future__ import annotations

import hashlib
import shlex
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Final, Protocol

from lakehouse.deploy.archive import V2, commit_file
from lakehouse.deploy.hosts import LOCAL_SSH, LocalHost
from lakehouse.deploy.local import read_host_manifest
from lakehouse.deploy.remote import RemoteResult
from lakehouse.errors import DeployError
from lakehouse.schedule.roothelper import SETUP_RELPATH

__all__ = ["RootSetupPlan", "SetupHost", "prepare_root_setup", "refuse_this_machine", "root_setup_command"]

#: The root-only folder of the checked copy, made by `mktemp -d` as root.
_COPY_FOLDER: Final = "/private/tmp/lakehouse-root-setup.XXXXXX"


class SetupHost(Protocol):
    """What the root setup reads on the host before it runs: the install manifest and `uname -s`."""

    def path(self, root: str, *parts: str) -> str: ...

    def read_file(self, path: str) -> bytes | None: ...

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult: ...


@dataclass(frozen=True)
class RootSetupPlan:
    """The commit of the setup script, its SHA-256, and the command that runs it on the host."""

    commit: str
    digest: str
    argv: list[str]


def refuse_this_machine(host: LocalHost) -> None:
    """The setup runs over SSH from the workstation, so the script comes from the workstation's git: on the install's
    own machine the trust root would be the account that the setup guards against."""
    if host.ssh == LOCAL_SSH:
        raise DeployError(
            f"{host.name} is this machine (ssh = local): run lakehouse deploy {host.name} --root-setup on the "
            "workstation, over SSH, so that the setup script comes from the workstation's git"
        )


def root_setup_command(*, install_root: str, digest: str, commit: str, host: str) -> list[str]:
    """`sudo /bin/sh -c '<script>'`: copy the release's setup script into a root-only folder, check the copy against
    `digest`, run the copy with the release's `deploy/macos` folder, and remove the folder on every exit."""
    script = PurePosixPath(install_root) / "current" / SETUP_RELPATH
    other = (
        f"the release on {host} holds another root setup script than commit {commit}: deploy that commit first "
        f"(lakehouse deploy {host} --commit {commit}), then run lakehouse deploy {host} --root-setup --commit {commit}"
    )
    body = "\n".join(
        [
            "umask 077",
            f"work=$(/usr/bin/mktemp -d {_COPY_FOLDER}) || exit 1",
            "trap '/bin/rm -rf \"$work\"' EXIT",
            "trap 'exit 129' HUP",
            "trap 'exit 130' INT",
            "trap 'exit 143' TERM",
            f'/bin/cat {shlex.quote(str(script))} >"$work/setup.sh" || exit 1',
            f"if ! printf '%s  %s\\n' {shlex.quote(digest)} \"$work/setup.sh\" | "
            "/usr/bin/shasum -a 256 -c - >/dev/null 2>&1; then",
            f"  printf '%s\\n' {shlex.quote(other)} >&2",
            "  exit 1",
            "fi",
            f'/bin/sh "$work/setup.sh" {shlex.quote(str(script.parent))}',
        ]
    )
    return ["/usr/bin/sudo", "/bin/sh", "-c", body]


def prepare_root_setup(host: LocalHost, *, remote: SetupHost, repo: Path, rev: str, terminal: bool) -> RootSetupPlan:
    """The plan of the root setup, after every refusal: this machine, no terminal (the `sudo` prompt would hang), a
    commit that git lacks or that has no setup script, an install that is not in system mode, and a host that is not
    macOS."""
    refuse_this_machine(host)
    if not terminal:
        raise DeployError(
            "--root-setup needs a terminal: sudo on the host asks for the password, so run it from a terminal"
        )
    commit, script = commit_file(rev, f"{V2}/{SETUP_RELPATH}", repo=repo)
    manifest = read_host_manifest(remote, host)
    if manifest.kind != "local" or manifest.mode != "system":
        raise DeployError(
            f"the install on {host.name} is not in system mode: the root helper is for a macOS system-mode install "
            "(lakehouse init --mode system --run-as <user> there)"
        )
    shown = remote.run(["/usr/bin/uname", "-s"], env={})
    system = shown.text().strip() if shown.returncode == 0 else shown.error()
    if system != "Darwin":
        raise DeployError(
            f"{host.name} is not macOS ({system}): the root helper is for launchd; on systemd and Task Scheduler "
            "lakehouse schedule install prints the root steps"
        )
    digest = hashlib.sha256(script).hexdigest()
    command = root_setup_command(install_root=manifest.install_root, digest=digest, commit=commit, host=host.name)
    return RootSetupPlan(commit, digest, command)
