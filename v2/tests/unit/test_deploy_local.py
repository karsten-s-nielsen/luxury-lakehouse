"""The deploy to a local install, from the workstation (local-install spec §12.2-12.4; plan Task 12).

The install is on this machine (`ssh = "local"`): the release folders, the links and the hash check are real, the
install's `uv` is a fake that makes the release's interpreter file, and the install's CLI runs in this process. The
breaks these catch: a damaged copy that a deploy activates; a cut deploy whose half-built release is used; a stamp
written before `uv sync` ended; a release folder that holds `v2/` instead of the tree; an install step that relies on
the SSH session's PATH; a deploy that hides a failed `doctor`; and a rollback that guesses when there is nothing to
roll back to.
"""

from __future__ import annotations

import io
import json
import shutil
import sys
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from clikit import Cli
from gitkit import VERSION, commit_v2, git, make_repo
from lakekit import LakeKit

from lakehouse import cli
from lakehouse.deploy.archive import ArchivedTree, archive_v2
from lakehouse.deploy.hosts import LocalHost
from lakehouse.deploy.local import DeployReport, deploy, install_env
from lakehouse.deploy.remote import LocalRemote, RemoteResult, SshRemote
from lakehouse.deploy.switch import current_release
from lakehouse.errors import DeployError
from lakehouse.install.manifest import InstallManifest, read_manifest, write_manifest
from lakehouse.install.stamp import BUILD_FILE, read_stamp
from lakehouse.install.taskenv import MINIMAL_PATH
from lakehouse.wrapper.release import SAFE_PATH

NOW = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
_OK = [{"id": "install.code", "proves": "p", "result": "ok", "detail": "d", "fix": None}]
_FAIL = [{"id": "service.web", "proves": "p", "result": "fail", "detail": "no answer", "fix": "see web.log"}]


class _Install(LocalRemote):
    """The install on this machine, as the deploy reaches it: git really, a fake `uv`, the install's CLI in this
    process, and `doctor` with given results."""

    def __init__(self, uv: str, *, doctor: Sequence[Mapping[str, Any]] = _OK) -> None:
        super().__init__()
        self.uv = uv
        self.doctor = list(doctor)
        self.calls: list[tuple[str, dict[str, str]]] = []
        self.argvs: list[list[str]] = []

    def unpack(self, data: bytes, folder: str) -> None:
        self.calls.append(("unpack", {}))
        super().unpack(data, folder)

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult:
        self.argvs.append(list(argv))
        if argv[0] == self.uv:
            folder = Path(argv[argv.index("--directory") + 1])
            assert not (folder / BUILD_FILE).exists(), "the stamp is written after uv sync"
            python = folder / (".venv/Scripts/python.exe" if sys.platform == "win32" else ".venv/bin/python")
            python.parent.mkdir(parents=True, exist_ok=True)
            python.write_text("", encoding="utf-8")
            self.calls.append(("uv sync", dict(env)))
            return RemoteResult(0, b"", b"")
        if list(argv[1:4]) == [SAFE_PATH, "-m", "lakehouse.cli"]:  # the install's CLI, as the deploy starts it (O16)
            self.calls.append((argv[4], dict(env)))
            if argv[4] == "doctor":
                failed = any(line["result"] == "fail" for line in self.doctor)
                return RemoteResult(
                    1 if failed else 0, "\n".join(json.dumps(line) for line in self.doctor).encode(), b""
                )
            out = io.StringIO()
            code = cli.main(list(argv[4:]), deps=cli.Deps(env=dict(env), stdout=out, stdin=io.StringIO()))
            return RemoteResult(code, out.getvalue().encode(), b"")
        self.calls.append((Path(argv[0]).stem, dict(env)))
        return super().run(argv, env=env, stdin=stdin)

    def kinds(self) -> list[str]:
        return [kind for kind, _ in self.calls]


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return make_repo(tmp_path / "repo")


@pytest.fixture
def host(kit: LakeKit, tmp_path: Path) -> LocalHost:
    root, config = tmp_path / "install", tmp_path / "config"
    root.mkdir()
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    found = shutil.which("git")
    assert lake is not None and restricted is not None and found is not None
    manifest = InstallManifest(
        kind="local",
        install_root=str(root),
        lake_root=str(lake),
        restricted_root=str(restricted),
        mode="user",
        run_as=None,
        environment={},
        credentials_file=None,
        log_dir=str(root / "logs"),
        app_port=7860,
        app_origins=[],
        tools={"uv": str(tmp_path / "bin" / "uv"), "git": str(Path(found).resolve())},
        schedule=None,
        service=None,
        build=None,
        updated_at=NOW,
    )
    write_manifest(config / "install.json", manifest)
    return LocalHost(
        name="box", ssh="local", install_root=str(root), config_dir=str(config), app_origin="http://127.0.0.1:7860"
    )


def _manifest(host: LocalHost) -> InstallManifest:
    found = read_manifest(Path(host.config_dir) / "install.json")
    assert found is not None
    return found


def _remote(host: LocalHost, **doctor: Any) -> _Install:
    return _Install(_manifest(host).tools["uv"], **doctor)


def _release(host: LocalHost, repo: Path, rev: str = "HEAD") -> Path:
    return Path(host.install_root) / "releases" / git(repo, "rev-parse", f"{rev}:v2")


def test_the_release_folder_holds_the_v2_tree_at_its_top(host: LocalHost, repo: Path) -> None:
    report = deploy(host, remote=_remote(host), repo=repo)
    release = _release(host, repo)
    assert report.ok and report.built and report.release == release.name
    assert (release / "pyproject.toml").is_file() and not (release / "v2").exists()
    assert current_release(Path(host.install_root)) == release.name


def test_each_python_command_of_the_deploy_starts_with_safe_path(host: LocalHost, repo: Path) -> None:
    """Owner, 2026-12-05 (after the A/B review of plan Task 25, O16): the deploy's own commands on the install
    (deploy-stamp, deploy-activate, doctor) start the release's interpreter with `-P`, so the SSH session's working
    folder, the home folder, is not on `sys.path` and a module there cannot shadow an import."""
    remote = _remote(host)
    assert deploy(host, remote=remote, repo=repo).ok
    pythons = [argv for argv in remote.argvs if Path(argv[0]).stem == "python"]
    assert [argv[4] for argv in pythons] == ["deploy-stamp", "deploy-activate", "doctor"]
    assert all(argv[1:4] == [SAFE_PATH, "-m", "lakehouse.cli"] for argv in pythons)


def test_the_stamp_is_written_last(host: LocalHost, repo: Path) -> None:
    remote = _remote(host)
    deploy(host, remote=remote, repo=repo)
    # the copy, its hash check, the environment, then the stamp; only then the switch and doctor
    assert remote.kinds() == ["unpack", "git", "uv sync", "deploy-stamp", "deploy-activate", "doctor"]
    stamp = read_stamp(_release(host, repo))
    assert stamp is not None and stamp.version == VERSION and stamp.commit == git(repo, "rev-parse", "HEAD")


def test_the_install_side_runs_the_manifest_uv_with_a_minimal_path(host: LocalHost, repo: Path) -> None:
    remote = _remote(host)
    deploy(host, remote=remote, repo=repo)
    [(_, env)] = [(kind, env) for kind, env in remote.calls if kind == "uv sync"]
    assert env == install_env(_manifest(host), host, remote)
    assert env["LAKEHOUSE_CONFIG_DIR"] == host.config_dir

    class _PosixInstall(LocalRemote):
        windows = False

        def user_env(self) -> dict[str, str]:
            return {"HOME": "/Users/operator", "USER": "operator", "PATH": "/opt/homebrew/bin:/usr/bin"}

    posix = install_env(_manifest(host), host, _PosixInstall())
    assert posix["PATH"] == "/usr/bin:/bin:/usr/sbin:/sbin" == MINIMAL_PATH  # never the SSH session's PATH
    assert posix["HOME"] == "/Users/operator"


def test_a_hash_mismatch_stops_the_deploy(host: LocalHost, repo: Path) -> None:
    def damaged(rev: str, *, repo: Path) -> ArchivedTree:
        archived = archive_v2(rev, repo=repo)
        return replace(archived, blobs={**archived.blobs, "src/lakehouse_stub.py": "0" * 40})

    remote = _remote(host)
    with pytest.raises(DeployError, match=r"src/lakehouse_stub\.py"):
        deploy(host, remote=remote, repo=repo, archive=damaged)
    assert "uv sync" not in remote.kinds() and "deploy-activate" not in remote.kinds()
    assert not (_release(host, repo) / BUILD_FILE).exists() and current_release(Path(host.install_root)) is None


def test_a_release_without_its_stamp_is_built_again(host: LocalHost, repo: Path) -> None:
    release = _release(host, repo)
    release.mkdir(parents=True)
    (release / "half-copied.py").write_text("print('cut')\n", encoding="utf-8")  # a deploy that a network drop cut
    report = deploy(host, remote=_remote(host), repo=repo)
    assert report.built and not (release / "half-copied.py").exists() and (release / BUILD_FILE).is_file()


def test_a_built_and_checked_release_is_used_again(host: LocalHost, repo: Path) -> None:
    deploy(host, remote=_remote(host), repo=repo)
    again = _remote(host)
    report = deploy(host, remote=again, repo=repo)
    assert report.ok and not report.built and "unpack" not in again.kinds() and "uv sync" not in again.kinds()
    assert again.kinds()[:1] == ["git"]  # its files were checked against the commit first


def test_the_deploy_runs_doctor_and_names_rollback_when_it_fails(host: LocalHost, repo: Path) -> None:
    report = deploy(host, remote=_remote(host, doctor=_FAIL), repo=repo)
    assert not report.ok and report.doctor_failed == ("service.web",)
    assert "--rollback" in report.message and f"lakehouse deploy {host.name}" in report.message
    assert current_release(Path(host.install_root)) == _release(host, repo).name  # it does not roll back by itself


class _NoisyDoctor(_Install):
    """`doctor` output with a line that starts with `{` and is not JSON (a log line) before its checks."""

    def run(self, argv: Sequence[str], *, env: Mapping[str, str], stdin: bytes | None = None) -> RemoteResult:
        result = super().run(argv, env=env, stdin=stdin)
        if list(argv[1:5]) == [SAFE_PATH, "-m", "lakehouse.cli", "doctor"]:
            return RemoteResult(result.returncode, b"{not json: a log line}\n" + result.stdout, result.stderr)
        return result


def test_a_doctor_line_that_is_not_json_does_not_break_the_deploy(host: LocalHost, repo: Path) -> None:
    """The deploy reads the doctor's checks the way it reads the switch's result: a non-JSON line that starts with `{`
    is skipped, not a crash (review C47)."""
    report = deploy(host, remote=_NoisyDoctor(_manifest(host).tools["uv"], doctor=_FAIL), repo=repo)
    assert not report.ok and report.doctor_failed == ("service.web",)


def test_the_first_stamped_release_is_the_floor(host: LocalHost, repo: Path) -> None:
    deploy(host, remote=_remote(host), repo=repo)
    first = read_stamp(_release(host, repo))
    commit_v2(repo, {"src/lakehouse_stub.py": b"print('second')\n"}, "second")
    deploy(host, remote=_remote(host), repo=repo)
    second = read_stamp(_release(host, repo))
    assert first is not None and first.floor and first.previous is None
    assert second is not None and not second.floor and second.previous == first.build_ref()


def test_rollback_without_an_earlier_release_says_so(host: LocalHost, repo: Path) -> None:
    deploy(host, remote=_remote(host), repo=repo)
    remote = _remote(host)
    report = deploy(host, remote=remote, repo=repo, mode="rollback")
    assert not report.ok and "floor" in report.message and "deploy-activate" not in remote.kinds()
    assert current_release(Path(host.install_root)) == _release(host, repo).name


def test_rollback_switches_back_to_the_previous_build(host: LocalHost, repo: Path) -> None:
    deploy(host, remote=_remote(host), repo=repo)
    first = _release(host, repo).name
    commit_v2(repo, {"src/lakehouse_stub.py": b"print('second')\n"}, "second")
    deploy(host, remote=_remote(host), repo=repo)
    report = deploy(host, remote=_remote(host), repo=repo, mode="rollback")
    assert report.ok and report.release == first and current_release(Path(host.install_root)) == first


def test_reactivate_runs_the_switch_again_for_the_current_release(host: LocalHost, repo: Path) -> None:
    deploy(host, remote=_remote(host), repo=repo)
    remote = _remote(host)
    report = deploy(host, remote=remote, repo=repo, mode="reactivate")
    assert report.ok and remote.kinds() == ["deploy-activate", "doctor"]
    assert report.activation is not None and report.activation["status"] == "switched"


def test_a_deploy_without_an_install_manifest_says_how_to_write_one(host: LocalHost, repo: Path) -> None:
    remote = _remote(host)
    (Path(host.config_dir) / "install.json").unlink()
    with pytest.raises(DeployError, match="lakehouse init"):
        deploy(host, remote=remote, repo=repo)


def test_the_deploy_command_names_the_example_for_an_unknown_host(host: LocalHost, tmp_path: Path) -> None:
    hosts = tmp_path / "hosts.toml"
    entry = (
        f'[local.box]\nssh = "local"\ninstall_root = {json.dumps(host.install_root)}\n'
        f'config_dir = {json.dumps(host.config_dir)}\napp_origin = "http://127.0.0.1:7860"\n'
    )
    hosts.write_text(entry, encoding="utf-8")
    code, lines = Cli({"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "cfg")})("deploy", "laptop", "--hosts", str(hosts))
    assert code == 2 and "[local.laptop]" in lines[-1]["message"] and "hosts.example.toml" in lines[-1]["message"]


def test_a_report_lists_its_steps(host: LocalHost, repo: Path) -> None:
    report: DeployReport = deploy(host, remote=_remote(host), repo=repo)
    assert [step.split(":")[0] for step in report.steps] == ["build", "activate", "doctor"]


class _Ssh:
    """`subprocess.run` of the remote module, recorded: the argv of each SSH call and a given answer."""

    def __init__(self, *answers: tuple[int, bytes, bytes]) -> None:
        self.argv: list[list[str]] = []
        self.stdin: list[bytes | None] = []
        self.answers = list(answers)

    def __call__(self, argv: list[str], *, input: bytes | None, capture_output: bool, check: bool) -> Any:
        import subprocess

        self.argv.append(argv)
        self.stdin.append(input)
        code, out, err = self.answers.pop(0) if self.answers else (0, b"", b"")
        return subprocess.CompletedProcess(argv, code, out, err)


def test_the_ssh_remote_runs_each_tool_by_its_absolute_path_with_an_argument_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _Ssh()
    monkeypatch.setattr("lakehouse.deploy.remote.subprocess.run", recorded)
    remote = SshRemote("operator@192.0.2.10")
    remote.run(["/opt/tools/uv", "sync", "--locked"], env={"PATH": MINIMAL_PATH, "A_NAME": "a value; rm -rf /"})
    remote.unpack(b"tar bytes", "/srv/lakehouse/releases/" + "a" * 40)
    head = ["ssh", "-o", "BatchMode=yes", "--", "operator@192.0.2.10"]
    assert recorded.argv[0] == [
        *head,
        f"/usr/bin/env -i PATH={MINIMAL_PATH} 'A_NAME=a value; rm -rf /' /opt/tools/uv sync --locked",
    ]  # one quoted command string: a value never becomes a second command
    assert recorded.argv[1] == [*head, f"/bin/mkdir -p /srv/lakehouse/releases/{'a' * 40}"]
    assert recorded.argv[2] == [
        *head,
        f"/usr/bin/tar -x -f - -C /srv/lakehouse/releases/{'a' * 40} --strip-components=1",
    ]
    assert recorded.stdin[2] == b"tar bytes"


def test_the_ssh_remote_tells_a_missing_file_from_a_failed_read(monkeypatch: pytest.MonkeyPatch) -> None:
    recorded = _Ssh(
        (1, b"", b"cat: /x/install.json: No such file or directory\n"), (1, b"", b"cat: /x: Permission denied\n")
    )
    monkeypatch.setattr("lakehouse.deploy.remote.subprocess.run", recorded)
    remote = SshRemote("operator@192.0.2.10")
    assert remote.read_file("/x/install.json") is None
    with pytest.raises(DeployError, match="Permission denied"):
        remote.read_file("/x")


def test_an_ssh_target_that_ssh_reads_as_an_option_is_refused_by_the_remote() -> None:
    with pytest.raises(DeployError, match="SSH target"):
        SshRemote("-oProxyCommand=touch /tmp/x")
