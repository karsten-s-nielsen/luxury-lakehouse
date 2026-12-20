"""`lakehouse deploy <host> --root-setup` (local-install spec §7, owner decision O19; plan Task 28).

The breaks these catch: a setup command whose digest comes from the host (its `BUILD.json`, which the account can
write) instead of the workstation's git; a command that runs the release's setup script without checking it against
that digest, or leaves its root-only copy behind; a run without a terminal, which hangs at the `sudo` prompt; and a
setup on a host that is not a macOS system-mode install, or on this machine, where the trust root would be the account
itself.
"""

from __future__ import annotations

import dataclasses
import hashlib
import io
import shlex
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from clikit import Cli
from gitkit import commit_v2, git, make_repo

from lakehouse.deploy.hosts import LocalHost
from lakehouse.deploy.remote import RemoteResult
from lakehouse.deploy.rootsetup import prepare_root_setup, root_setup_command
from lakehouse.errors import DeployError
from lakehouse.install.manifest import InstallManifest
from lakehouse.schedule.roothelper import SETUP_RELPATH

SCRIPT = b'#!/bin/sh\necho "setup from $1"\n'
HOST = LocalHost(
    name="mac-mini",
    ssh="ops@192.0.2.20",
    install_root="/Volumes/Development/lakehouse",
    config_dir="/Users/ops/Library/Application Support/lakehouse",
    app_origin="http://192.0.2.20:7860",
)


def _manifest(mode: str = "system", install_root: str = HOST.install_root) -> bytes:
    manifest = InstallManifest.model_validate(
        {
            "kind": "local",
            "install_root": install_root,
            "lake_root": "/Volumes/Development/lake",
            "restricted_root": "/Volumes/Development/lake-restricted",
            "mode": mode,
            "run_as": "ops" if mode == "system" else None,
            "environment": {},
            "credentials_file": None,
            "log_dir": f"{install_root}/logs",
            "app_port": 7860,
            "app_origins": [],
            "tools": {"uv": "/opt/homebrew/bin/uv", "git": "/usr/bin/git"},
            "updated_at": datetime(2026, 12, 18, 9, 0, tzinfo=UTC),
        }
    )
    return manifest.model_dump_json().encode()


class _Mac:
    """The Mac as the root setup reaches it: the install manifest, `uname -s`, and the interactive run."""

    def __init__(self, *, system: str = "Darwin", mode: str = "system") -> None:
        self.system, self.manifest = system, _manifest(mode)
        self.reads: list[str] = []
        self.runs: list[list[str]] = []
        self.interactive_runs: list[list[str]] = []

    def path(self, root: str, *parts: str) -> str:
        return str(PurePosixPath(root).joinpath(*parts))

    def read_file(self, path: str) -> bytes | None:
        self.reads.append(path)
        return self.manifest if path.endswith("install.json") else None

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult:
        self.runs.append(list(argv))
        return RemoteResult(0, f"{self.system}\n".encode(), b"")

    def interactive(self, argv: list[str]) -> int:
        self.interactive_runs.append(list(argv))
        return 0


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = make_repo(tmp_path / "repo")
    commit_v2(root, {SETUP_RELPATH: SCRIPT}, "the root setup")
    return root


def _digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def test_the_setup_command_checks_the_release_script_against_the_workstations_digest(repo: Path) -> None:
    mac = _Mac()
    plan = prepare_root_setup(HOST, remote=mac, repo=repo, rev="HEAD", terminal=True)
    commit = git(repo, "rev-parse", "HEAD")
    assert (plan.commit, plan.digest) == (commit, _digest(SCRIPT))
    expected = root_setup_command(
        install_root=HOST.install_root, digest=_digest(SCRIPT), commit=commit, host="mac-mini"
    )
    assert plan.argv == expected and expected[:3] == ["/usr/bin/sudo", "/bin/sh", "-c"]
    body = expected[3]
    assert _digest(SCRIPT) in body and "/usr/bin/shasum -a 256 -c" in body and "/usr/bin/mktemp -d" in body
    assert shlex.quote(f"{HOST.install_root}/current/{SETUP_RELPATH}") in body
    assert not any(path.endswith("BUILD.json") for path in mac.reads)  # never the host's stamp
    assert mac.runs == [["/usr/bin/uname", "-s"]] and mac.interactive_runs == []


def test_the_commit_option_names_the_script_of_that_commit(repo: Path) -> None:
    first = git(repo, "rev-parse", "HEAD")
    commit_v2(repo, {SETUP_RELPATH: SCRIPT + b"echo later\n"}, "a later setup")
    assert prepare_root_setup(HOST, remote=_Mac(), repo=repo, rev=first, terminal=True).digest == _digest(SCRIPT)
    later = prepare_root_setup(HOST, remote=_Mac(), repo=repo, rev="HEAD", terminal=True)
    assert later.digest == _digest(SCRIPT + b"echo later\n") and later.commit == git(repo, "rev-parse", "HEAD")


@pytest.mark.parametrize(
    ("case", "match"),
    [
        ("this machine", "ssh = local"),
        ("no terminal", "terminal"),
        ("a commit that git lacks", "no commit"),
        ("a commit without the setup script", "root-helper-setup.sh"),
        ("a user-mode install", "system mode"),
        ("Linux", "macOS"),
    ],
)
def test_the_root_setup_refuses_what_it_cannot_set_up(case: str, match: str, repo: Path) -> None:
    mac = _Mac(
        system="Linux" if case == "Linux" else "Darwin", mode="user" if case == "a user-mode install" else "system"
    )
    host = dataclasses.replace(HOST, ssh="local") if case == "this machine" else HOST
    rev = {"a commit that git lacks": "0" * 40, "a commit without the setup script": "HEAD~1"}.get(case, "HEAD")
    with pytest.raises(DeployError, match=match):
        prepare_root_setup(host, remote=mac, repo=repo, rev=rev, terminal=case != "no terminal")
    assert mac.interactive_runs == []


@pytest.mark.skipif(sys.platform != "darwin", reason="the command's tools by their macOS paths")
def test_the_setup_command_runs_only_a_checked_copy_and_removes_it(tmp_path: Path) -> None:
    """The command without `sudo`, in a real shell on macOS (the Mac tier): the checked copy runs; a release script
    that differs stops before it runs, names the commit to deploy, and leaves no copy in `/private/tmp`."""
    root = tmp_path / "install"
    script = root / "current" / SETUP_RELPATH
    script.parent.mkdir(parents=True)
    script.write_bytes(SCRIPT)
    argv = root_setup_command(install_root=str(root), digest=_digest(SCRIPT), commit="c" * 40, host="mac-mini")
    before = set(Path("/private/tmp").glob("lakehouse-root-setup.*"))
    done = subprocess.run(argv[1:], capture_output=True, text=True, check=False)  # noqa: S603 - the command, no sudo
    assert done.returncode == 0 and done.stdout.strip() == f"setup from {root / 'current' / 'deploy' / 'macos'}"
    script.write_bytes(SCRIPT + b"echo changed by the account\n")
    done = subprocess.run(argv[1:], capture_output=True, text=True, check=False)  # noqa: S603
    assert done.returncode == 1 and "changed" not in done.stdout and f"--commit {'c' * 40}" in done.stderr
    assert set(Path("/private/tmp").glob("lakehouse-root-setup.*")) == before


class _Tty(io.StringIO):
    def isatty(self) -> bool:
        return True


_REAL_RUN: Callable[..., subprocess.CompletedProcess[Any]] = subprocess.run


class _Ssh:
    """`subprocess.run` of the system `ssh`: the install manifest, `uname -s`, and the interactive run. Every other
    program (the workstation's git) runs for real: the patch replaces `run` of the one `subprocess` module."""

    def __init__(self) -> None:
        self.argv: list[list[str]] = []

    def __call__(self, argv: list[str], **kwargs: Any) -> subprocess.CompletedProcess[Any]:
        if argv[0] != "ssh":
            return _REAL_RUN(argv, **kwargs)
        self.argv.append(list(argv))
        command = argv[-1]
        if command.startswith("/bin/cat") and command.endswith("install.json'"):
            return subprocess.CompletedProcess(argv, 0, _manifest(), b"")
        if "/usr/bin/uname -s" in command:
            return subprocess.CompletedProcess(argv, 0, b"Darwin\n", b"")
        return subprocess.CompletedProcess(argv, 0 if "-t" in argv else 1, b"", b"")


def test_deploy_root_setup_prints_the_commit_then_runs_the_command_with_a_terminal(
    repo: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hosts = tmp_path / "hosts.toml"
    hosts.write_text(
        "[local.mac-mini]\n"
        f'ssh = "{HOST.ssh}"\ninstall_root = "{HOST.install_root}"\nconfig_dir = "{HOST.config_dir}"\n'
        f'app_origin = "{HOST.app_origin}"\n',
        encoding="utf-8",
    )
    ssh = _Ssh()
    monkeypatch.setattr("lakehouse.deploy.remote.subprocess.run", ssh)
    monkeypatch.chdir(repo / "v2")
    c = Cli({"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")})
    code, lines = c("deploy", "mac-mini", "--root-setup", "--hosts", str(hosts))
    assert code == 1 and "terminal" in lines[-1]["message"] and not any("-t" in argv for argv in ssh.argv)
    c.deps = dataclasses.replace(c.deps, stdin=_Tty())
    code, lines = c("deploy", "mac-mini", "--root-setup", "--hosts", str(hosts))
    commit = git(repo, "rev-parse", "HEAD")
    assert code == 0
    assert lines[0] == {
        "command": "deploy",
        "host": "mac-mini",
        "step": "root-setup",
        "commit": commit,
        "setup_sha256": _digest(SCRIPT),
    }
    assert lines[-1]["status"] == "ok" and lines[-1]["root_setup"] == 0
    command = root_setup_command(install_root=HOST.install_root, digest=_digest(SCRIPT), commit=commit, host="mac-mini")
    assert ssh.argv[-1] == ["ssh", "-t", "-o", "BatchMode=yes", "--", HOST.ssh, shlex.join(command)]


@pytest.mark.parametrize("argv", [["hf-space", "--root-setup"], ["mac-mini", "--root-setup", "--rollback"]])
def test_deploy_root_setup_refuses_an_hf_host_and_a_switch(argv: list[str], tmp_path: Path) -> None:
    code, lines = Cli({"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")})("deploy", *argv)
    assert code == 2 and "--root-setup" in lines[-1]["message"]
