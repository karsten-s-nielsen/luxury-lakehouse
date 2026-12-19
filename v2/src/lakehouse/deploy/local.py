"""`lakehouse deploy <host>`: a deploy to a local install, run on the workstation (local-install spec §12.2-12.4).

It reads the install's manifest first (from the host's config folder), so every install-side step runs the manifest's
tools by their absolute paths with the install's own environment. Then: the `v2` archive of the revision; on the
install a new release folder with every file checked against its blob hash; `uv sync --locked`; the stamp, written
last; the switch by the new release's CLI; and `doctor`. A release that is already built is used again once its files
pass the same check. A failed `doctor` is reported with `--rollback`; the deploy never rolls back by itself.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Final, Literal, Protocol, cast

from pydantic import ValidationError

from lakehouse.deploy.archive import ArchivedTree, archive_v2, resolve_build_rev
from lakehouse.deploy.hosts import LocalHost
from lakehouse.deploy.releases import RELEASES, check_release_name
from lakehouse.deploy.remote import Remote, RemoteResult
from lakehouse.errors import DeployError
from lakehouse.install.manifest import MANIFEST_FILE_NAME, BuildRef, InstallManifest
from lakehouse.install.stamp import BUILD_FILE, BuildStamp
from lakehouse.install.taskenv import task_child_environment
from lakehouse.wrapper.release import CURRENT_LINK, SAFE_PATH

__all__ = ["DeployMode", "DeployReport", "ManifestSource", "deploy", "install_env", "read_host_manifest"]

DeployMode = Literal["deploy", "rollback", "reactivate"]
# The install's CLI with `-P`, so the SSH session's working folder (the home folder) is not on `sys.path` and a module
# there cannot shadow an import (owner, 2026-12-05, after the A/B review of plan Task 25; O16).
_CLI: Final = (SAFE_PATH, "-m", "lakehouse.cli")
_CONFIG_DIR_ENV: Final = "LAKEHOUSE_CONFIG_DIR"
_SHOWN_FILES: Final = 5


@dataclass(frozen=True)
class DeployReport:
    host: str
    release: str | None
    built: bool  # a new release folder was built (False: an existing release was checked and used)
    steps: tuple[str, ...]
    activation: Mapping[str, Any] | None  # the switch's result, as the install's CLI gave it
    doctor_failed: tuple[str, ...]  # the ids of the doctor checks that failed after the switch
    ok: bool
    message: str


def install_env(manifest: InstallManifest, host: LocalHost, remote: Remote) -> dict[str, str]:
    """The environment of every install-side step: the install's task environment, the OS managers' minimal PATH on
    POSIX, and the install's config folder, so the install's CLI finds its manifest."""
    platform = "win32" if remote.windows else "posix"
    env = task_child_environment(manifest, remote.user_env(), platform=platform)
    env[_CONFIG_DIR_ENV] = host.config_dir
    return env


def _python(remote: Remote, folder: str) -> str:
    if remote.windows:
        return remote.path(folder, ".venv", "Scripts", "python.exe")
    return remote.path(folder, ".venv", "bin", "python")


def _name(remote: Remote, path: str) -> str:
    return (PureWindowsPath(path) if remote.windows else PurePosixPath(path)).name


class ManifestSource(Protocol):
    """What reading the install manifest needs of a remote: its paths and a file read."""

    def path(self, root: str, *parts: str) -> str: ...

    def read_file(self, path: str) -> bytes | None: ...


def read_host_manifest(remote: ManifestSource, host: LocalHost) -> InstallManifest:
    """The install manifest of `host`, checked against the hosts file (its install root, its `uv` and `git`)."""
    path = remote.path(host.config_dir, MANIFEST_FILE_NAME)
    raw = remote.read_file(path)
    if raw is None:
        raise DeployError(
            f"no install manifest at {path} on {host.name}: run lakehouse init there with --install-root "
            f"{host.install_root} (deploy.md: An install that runs unattended)"
        )
    try:
        manifest = InstallManifest.model_validate_json(raw)
    except ValidationError as exc:
        raise DeployError(f"the install manifest {path} on {host.name} is not valid: {exc}") from None
    if manifest.install_root != host.install_root:
        raise DeployError(
            f"the hosts file names the install root {host.install_root}, the manifest {path} names "
            f"{manifest.install_root}: correct one of them"
        )
    for tool in ("uv", "git"):
        if tool not in manifest.tools:
            raise DeployError(f"the install manifest {path} names no {tool}: lakehouse init --tool {tool}=<path>")
    return manifest


def _stamp(remote: Remote, root: str, release: str) -> BuildStamp | None:
    raw = remote.read_file(remote.path(root, RELEASES, release, BUILD_FILE))
    if raw is None:
        return None
    try:
        return BuildStamp.model_validate_json(raw)
    except ValidationError:  # a stamp that does not read is no stamp: the release is built again
        return None


def _current(remote: Remote, root: str) -> str | None:
    target = remote.read_link(remote.path(root, CURRENT_LINK))
    if target is None:
        return None
    try:
        return check_release_name(_name(remote, target))
    except ValueError:  # `current` links to a folder that is no release: the install has no release yet
        return None


def _damaged(
    remote: Remote, manifest: InstallManifest, folder: str, archived: ArchivedTree, env: dict[str, str]
) -> list[str]:
    """The files of the release folder whose blob hash differs from the commit's (spec §12.3 step 2)."""
    paths = sorted(archived.blobs)
    request = "".join(f"{path}\n" for path in paths).encode()
    argv = [manifest.tools["git"], "-C", folder, "hash-object", "--no-filters", "--stdin-paths"]
    result = remote.run(argv, env=env, stdin=request)
    if result.returncode != 0:
        return [f"(git hash-object: {result.error()})"]
    found = result.text().split()
    if len(found) != len(paths):
        return [f"(git hash-object gave {len(found)} hashes for {len(paths)} files)"]
    return [path for path, digest in zip(paths, found, strict=True) if digest != archived.blobs[path]]


def _listed(paths: Sequence[str]) -> str:
    shown = ", ".join(paths[:_SHOWN_FILES])
    return shown if len(paths) <= _SHOWN_FILES else f"{shown} and {len(paths) - _SHOWN_FILES} more"


def _checked_run(remote: Remote, argv: Sequence[str], *, env: dict[str, str], what: str) -> RemoteResult:
    result = remote.run(argv, env=env)
    if result.returncode != 0:
        raise DeployError(f"{what} failed on the install: {result.error()}")
    return result


def _build(
    remote: Remote,
    manifest: InstallManifest,
    archived: ArchivedTree,
    env: dict[str, str],
    current: str | None,
) -> bool:
    """The release folder of `archived`, built unless a stamped release of the same tree passes the check. True when
    it was built."""
    root = manifest.install_root
    folder = remote.path(root, RELEASES, archived.tree)
    stamp = _stamp(remote, root, archived.tree)
    if stamp is not None and stamp.tree == archived.tree:
        damaged = _damaged(remote, manifest, folder, archived, env)
        if not damaged:
            return False
        if archived.tree == current:
            raise DeployError(
                f"the current release {archived.tree} differs from its commit in {_listed(damaged)}: switch away "
                "first (lakehouse deploy <host> --rollback, or a deploy of another commit), then deploy this one again"
            )
    elif archived.tree == current:
        raise DeployError(f"the current release {archived.tree} has no build stamp: deploy another commit first")
    remote.remove_tree(folder)  # a release that a cut deploy left half-built, or a damaged one
    remote.unpack(archived.data, folder)
    damaged = _damaged(remote, manifest, folder, archived, env)
    if damaged:
        raise DeployError(
            f"the copy of release {archived.tree} differs from the commit in {_listed(damaged)}: the transfer "
            "damaged it; deploy again"
        )
    _checked_run(
        remote, [manifest.tools["uv"], "sync", "--locked", "--directory", folder], env=env, what="uv sync --locked"
    )
    stamp_argv = [
        _python(remote, folder),
        *_CLI,
        "deploy-stamp",
        "--release",
        archived.tree,
        "--root-tree",
        archived.root_tree,
    ]
    if archived.commit is not None:
        stamp_argv += ["--commit", archived.commit]
    _checked_run(remote, stamp_argv, env=env, what="the build stamp")
    return True


def _documents(result: RemoteResult) -> list[dict[str, Any]]:
    """The JSON objects among the result's lines. Any other line is skipped, a log line that starts with `{` included
    (review C47)."""
    documents: list[dict[str, Any]] = []
    for line in result.text().splitlines():
        if line.strip().startswith("{"):
            try:
                parsed = json.loads(line)
            except ValueError:
                continue
            if isinstance(parsed, dict):
                documents.append(cast("dict[str, Any]", parsed))
    return documents


def _last_document(result: RemoteResult) -> dict[str, Any] | None:
    documents = _documents(result)
    return documents[-1] if documents else None


def _activate(remote: Remote, root: str, release: str, env: dict[str, str], *, rollback: bool) -> dict[str, Any]:
    argv = [_python(remote, remote.path(root, RELEASES, release)), *_CLI, "deploy-activate", "--release", release]
    if rollback:
        argv.append("--rollback")
    result = remote.run(argv, env=env)
    document = _last_document(result)
    if document is None:
        raise DeployError(f"the switch gave no result (exit {result.returncode}): {result.error()}")
    return document


def _doctor(remote: Remote, root: str, env: dict[str, str]) -> tuple[str, ...]:
    """The ids of the checks that failed in `doctor` on the install, through `current` (now the new release)."""
    result = remote.run([_python(remote, remote.path(root, CURRENT_LINK)), *_CLI, "doctor", "--json"], env=env)
    checks = [document for document in _documents(result) if "id" in document]
    if not checks:
        return (f"doctor (no result, exit {result.returncode}: {result.error()})",)
    return tuple(str(check["id"]) for check in checks if check.get("result") == "fail")


def _rollback_previous(remote: Remote, root: str, current: str | None) -> BuildRef:
    """The build that the current release replaced, or a `DeployError` that says why there is none to go back to."""
    stamp = _stamp(remote, root, current) if current is not None else None
    if stamp is None:
        raise DeployError("the install has no stamped current release: there is no recorded build to roll back to")
    previous = stamp.previous
    if stamp.floor or previous is None:
        raise DeployError(f"the current release {stamp.tree} is the rollback floor: there is no earlier release")
    if stamp.rollback_note is not None:
        raise DeployError(f"a rollback across the current release {stamp.tree} is not safe: {stamp.rollback_note}")
    return previous


def deploy(
    host: LocalHost,
    *,
    remote: Remote,
    repo: Path,
    rev: str = "HEAD",
    mode: DeployMode = "deploy",
    archive: Callable[..., ArchivedTree] = archive_v2,
    resolve: Callable[..., str] = resolve_build_rev,
) -> DeployReport:
    """Deploy `rev` to `host` (or roll back, or run the switch again), then run `doctor` there."""
    manifest = read_host_manifest(remote, host)
    env = install_env(manifest, host, remote)
    root = manifest.install_root
    current = _current(remote, root)
    steps: list[str] = []
    built = False
    if mode == "reactivate":
        if current is None:
            raise DeployError(f"{host.name} has no current release to activate again: lakehouse deploy {host.name}")
        release = current
    else:
        if mode == "rollback":
            try:
                previous = _rollback_previous(remote, root, current)
            except DeployError as refusal:
                return DeployReport(host.name, current, False, (), None, (), False, str(refusal))
            rev = resolve(previous, repo=repo)
        archived = archive(rev, repo=repo)
        built = _build(remote, manifest, archived, env, current)
        release = archived.tree
        steps.append(f"build: release {release} {'built' if built else 'already built; its files match the commit'}")
    activation = _activate(remote, root, release, env, rollback=mode == "rollback")
    steps.append(f"activate: {activation.get('status')}")
    if activation.get("status") != "switched":
        message = f"the switch stopped: {activation.get('reason')}"
        return DeployReport(host.name, release, built, tuple(steps), activation, (), False, message)
    failed = _doctor(remote, root, env)
    steps.append("doctor: every check passes" if not failed else f"doctor: failed {', '.join(failed)}")
    if failed:
        message = (
            f"{host.name} runs release {release}, but doctor failed: {', '.join(failed)}; fix what they name, or "
            f"switch back with lakehouse deploy {host.name} --rollback"
        )
        return DeployReport(host.name, release, built, tuple(steps), activation, failed, False, message)
    message = f"{host.name} runs release {release}; doctor: every check passes"
    return DeployReport(host.name, release, built, tuple(steps), activation, (), True, message)
