"""The switch of a deploy, run by the new release's CLI on the install (local-install spec §12.3 step 4, §12.6).

In this order: hold the web service (its wrapper stops the web process, so no Run-button run can start; no hold when
no service runs); take the lake's lease in its deploy form (a run that holds it stops the deploy here, and the hold
ends, so the web process starts again on the old release); switch `current`; release the lease; end the hold (the
web process starts again from `current`: on POSIX the wrapper re-executes first, on Windows the same wrapper starts
it, spec §8 O6). Then the old releases go, except the newest `RELEASES_KEPT`, the one switched from, and every release
that a live process runs from. A run never changes release: its wrapper started it from the resolved release folder.
"""

from __future__ import annotations

import os
import secrets
import shutil
import sys
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Final, Literal, Protocol

import psutil

from lakehouse.clock import utc_now
from lakehouse.deploy.releases import RELEASES, check_release_name, current_release, release_path
from lakehouse.errors import DeployError
from lakehouse.install.manifest import read_manifest, write_manifest
from lakehouse.install.stamp import BuildStamp, read_stamp
from lakehouse.runs.run import new_run_id
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import DEPLOY_RUN_ID_PREFIX, Lease, lease_holder
from lakehouse.wrapper.hold import HoldBusyError, HoldTimeoutError, hold_service, release_hold
from lakehouse.wrapper.release import CURRENT_LINK, SAFE_PATH

__all__ = [
    "HOLD_TIMEOUT_S",
    "RELEASES_KEPT",
    "ActivateResult",
    "ServiceHold",
    "WrapperHold",
    "activate",
    "current_release",
    "prune_releases",
    "release_in_use",
    "switch_link",
]

RELEASES_KEPT: Final = 3
HOLD_TIMEOUT_S: Final = 60.0


class ServiceHold(Protocol):
    def hold(self) -> bool:
        """Hold the web service; False when no service runs, so nothing is held."""
        ...

    def unhold(self) -> None:
        """End the hold, when one is held."""
        ...


@dataclass
class WrapperHold:
    """The service's hold file (spec §8), held only while the service's wrapper runs."""

    hold_file: Path
    running: Callable[[], bool]
    holder: str
    timeout_s: float = HOLD_TIMEOUT_S
    _held: bool = field(default=False, init=False)

    def hold(self) -> bool:
        if not self.running():
            return False
        hold_service(self.hold_file, holder=self.holder, timeout_s=self.timeout_s)
        self._held = True
        return True

    def unhold(self) -> None:
        if self._held:
            release_hold(self.hold_file)
            self._held = False


@dataclass(frozen=True)
class ActivateResult:
    status: Literal["switched", "stopped"]
    release: str
    previous: str | None  # the release that `current` named before
    held: bool  # a running web service was held
    steps: tuple[str, ...]  # what the switch did, in order
    removed: tuple[str, ...]  # the old releases that retention removed
    reason: str | None  # why the switch stopped


def switch_link(link: Path, target: Path) -> None:
    """Point `link` at `target`. On POSIX a new link replaces the old one in one rename. On Windows a junction cannot
    be renamed over another, so the old junction goes first; the hold and the lease cover that moment. When the new
    junction cannot be made, the old one comes back (review A07)."""
    if link.exists() and not (link.is_symlink() or link.is_junction()):
        raise ValueError(f"{link} is a folder, not a link: move it away before the first deploy")
    if sys.platform == "win32":
        import _winapi  # Windows only: the junction call of the standard library

        previous = link.resolve() if link.is_symlink() or link.is_junction() else None
        if previous is not None:
            os.rmdir(link)  # removes the junction itself, never what it points to
        try:
            _winapi.CreateJunction(str(target), str(link))
        except OSError as exc:
            raise _failed_junction(link, previous, target, exc, _winapi.CreateJunction) from exc
        return
    temporary = link.with_name(f".{link.name}.{secrets.token_hex(4)}")
    temporary.symlink_to(os.path.relpath(target, link.parent), target_is_directory=True)
    os.replace(temporary, link)


def _failed_junction(
    link: Path, previous: Path | None, target: Path, error: OSError, make: Callable[[str, str], object]
) -> DeployError:
    """The error of a junction that could not be made. `link` points at the old release again when it can. Else the
    error names the repair: with no `link`, no task and no web process can start (`--reactivate` needs `link`)."""
    lost = ""
    if previous is not None:
        try:
            make(str(previous), str(link))
        except OSError as again:  # the reason goes into the error below, with the repair
            lost = f"; it could not point at the old release {previous} again either ({again})"
        else:
            return DeployError(f"{link} could not point at {target} ({error}): it points at the old release again")
    python = target / ".venv" / "Scripts" / "python.exe"
    repair = f"{python} {SAFE_PATH} -m lakehouse.cli deploy-activate --release {target.name}"  # as the deploy runs it
    return DeployError(
        f"{link} could not point at {target} ({error}){lost}: no {link.name} exists, so no task and no web process "
        f"can start; run {repair} on the install, with LAKEHOUSE_CONFIG_DIR set to the install's config folder "
        "(config_dir in the hosts file)"
    )


class _ProcessView(Protocol):
    """What `release_in_use` reads of a process (`psutil.Process`)."""

    def cmdline(self) -> list[str]: ...

    def exe(self) -> str: ...


def release_in_use(release: Path, *, processes: Callable[[], Iterable[_ProcessView]] = psutil.process_iter) -> bool:
    """Whether a live process runs from `release`: a path in it on the process's command line (the wrapper starts each
    child from the resolved release folder), or the process's executable in it. The executable finds the Windows
    wrapper: after a hold it goes on in the release that `current` named at its start, and its command line names only
    `current` (spec §8, owner decision O6). The executable's path is resolved, so the release's path is compared as
    given and resolved."""
    prefixes = tuple({os.path.normcase(str(path)) + os.sep for path in (release, release.resolve())})
    for process in processes():
        if any(os.path.normcase(path).startswith(prefixes) for path in _process_paths(process)):
            return True
    return False


def _process_paths(process: _ProcessView) -> list[str]:
    """The command line and the executable of `process`, as far as this user may read them."""
    paths: list[str] = []
    for read in (process.cmdline, process.exe):
        try:
            found = read()
        except (psutil.NoSuchProcess, psutil.AccessDenied):  # gone, or another user's process
            continue
        paths.extend([found] if isinstance(found, str) else found)
    return paths


def prune_releases(install_root: Path, *, keep: set[str], in_use: Callable[[Path], bool]) -> tuple[str, ...]:
    """Remove the stamped releases beyond the newest `RELEASES_KEPT`, except `keep` and every release in use. A
    folder with no stamp stays: a deploy of its tree builds it again, and a deploy in progress may own it."""
    folder = install_root / RELEASES
    stamped: list[tuple[datetime, str]] = []
    for path in sorted(folder.iterdir()) if folder.is_dir() else []:
        stamp = read_stamp(path) if path.is_dir() else None
        if stamp is not None and stamp.tree == path.name:
            stamped.append((stamp.deployed_at, path.name))
    newest = {name for _, name in sorted(stamped, reverse=True)[:RELEASES_KEPT]}
    removed: list[str] = []
    for _, name in stamped:
        if name in newest or name in keep or in_use(folder / name):
            continue
        shutil.rmtree(folder / name)
        removed.append(name)
    return tuple(sorted(removed))


def _record_build(manifest_file: Path, stamp: BuildStamp, now: datetime) -> None:
    manifest = read_manifest(manifest_file)
    if manifest is not None:
        write_manifest(manifest_file, manifest.model_copy(update={"build": stamp.build_ref(), "updated_at": now}))


def _rollback_refusal(install_root: Path, previous: str | None) -> str | None:
    current_stamp = read_stamp(release_path(install_root, previous)) if previous is not None else None
    if current_stamp is None or current_stamp.floor or current_stamp.previous is None:
        return "the current release is the rollback floor: there is no earlier release to roll back to"
    if current_stamp.rollback_note is not None:
        return f"a rollback across the current release is not safe: {current_stamp.rollback_note}"
    return None


def activate(
    install_root: Path,
    release: str,
    *,
    rollback: bool,
    storage: Storage,
    holder: str,
    hold: ServiceHold,
    manifest_file: Path | None = None,
    clock: Callable[[], datetime] = utc_now,
    in_use: Callable[[Path], bool] = release_in_use,
    switch: Callable[[Path, Path], None] = switch_link,
) -> ActivateResult:
    """Switch `current` to `releases/<release>` (spec §12.3 step 4). `--reactivate` is this with the release that
    `current` names already."""
    target = release_path(install_root, check_release_name(release))
    previous = current_release(install_root)

    def stopped(reason: str, steps: tuple[str, ...] = (), *, held: bool = False) -> ActivateResult:
        return ActivateResult("stopped", release, previous, held, steps, (), reason)

    stamp = read_stamp(target)
    if stamp is None or stamp.tree != release:
        return stopped(f"{target} has no build stamp of its tree: lakehouse deploy builds it first")
    if rollback:
        refusal = _rollback_refusal(install_root, previous)
        if refusal is not None:
            return stopped(refusal)
    try:
        held = hold.hold()
    except (HoldBusyError, HoldTimeoutError) as exc:
        return stopped(str(exc))
    steps = ["hold: the web process stopped" if held else "hold: no web process runs, so none is held"]
    deploy_id = DEPLOY_RUN_ID_PREFIX + new_run_id(clock())
    try:  # every way out after the hold ends it, an error included (spec §12.3; review LI-I02, A01)
        lease = Lease.acquire(storage, holder_id=holder, run_id=deploy_id, clock=clock, record_skip=False)
        if lease is None:
            blocking = lease_holder(storage, clock=clock)
            who = f"run {blocking.run_id}" if blocking is not None else "a run"
            steps.append("unhold: the web process starts again on the old release")
            reason = f"{who} holds the lease: deploy again after it ends (lakehouse status shows it)"
            return stopped(reason, tuple(steps), held=held)
        try:
            lease.start_heartbeat()
            steps.append(f"lease: {deploy_id}")
            switch(install_root / CURRENT_LINK, target)
            steps.append(f"switch: current -> {release}")
            if manifest_file is not None:
                _record_build(manifest_file, stamp, clock())
        finally:
            lease.release()
            steps.append("release: the deploy lease")
    finally:
        hold.unhold()
    steps.append("unhold: the web process starts again from current" if held else "unhold: nothing was held")
    keep = {release} if previous is None else {release, previous}
    removed = prune_releases(install_root, keep=keep, in_use=in_use)
    return ActivateResult("switched", release, previous, held, tuple(steps), removed, None)
