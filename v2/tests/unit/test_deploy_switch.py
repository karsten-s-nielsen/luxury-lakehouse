"""The install side of a deploy: the switch of `current` (local-install spec §12.2, §12.3 step 4, §12.6; plan Task 12).

The breaks these catch: a switch out of order (the link changed while the web process still runs, or without the
lease); a live run that a deploy runs over; a hold that a stopped deploy leaves behind, so the web process stays down;
a run that starts during the switch and is not told about the deploy; a rollback that goes below the floor; and a
retention that deletes the release of a live process.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psutil
import pytest
from holdkit import Acker
from lakekit import LakeKit
from runkit import FakeAdapter, FakeParser, active, entry, save_settings

from lakehouse.deploy.switch import (
    RELEASES_KEPT,
    ActivateResult,
    WrapperHold,
    activate,
    current_release,
    release_in_use,
    switch_link,
)
from lakehouse.errors import DeployError, IntegrityError
from lakehouse.install.manifest import InstallManifest, read_manifest, write_manifest
from lakehouse.install.stamp import BuildStamp, release_digest, write_stamp
from lakehouse.runs.run import new_run_id, run_ingestion
from lakehouse.storage.base import Storage
from lakehouse.storage.lease import SKIP_PREFIX, Lease, SkipRecord, lease_holder
from lakehouse.wrapper.release import SAFE_PATH

NOW = datetime(2026, 12, 1, 8, 0, tzinfo=UTC)
OLD, NEW = "1" * 40, "2" * 40


def _link(link: Path, target: Path) -> None:
    if sys.platform == "win32":
        subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(target)], check=True, capture_output=True)  # noqa: S603, S607
    else:
        link.symlink_to(target, target_is_directory=True)


def _release(root: Path, name: str, *, at: datetime, previous: BuildStamp | None = None) -> BuildStamp:
    folder = root / "releases" / name
    (folder / "src").mkdir(parents=True)
    (folder / "pyproject.toml").write_text("[project]\nname = 'lakehouse'\nversion = '0.3.0'\n", encoding="utf-8")
    (folder / "src" / "code.py").write_text(f"RELEASE = '{name}'\n", encoding="utf-8")
    stamp = BuildStamp(
        stamp_version=1,
        commit=None,
        tree=name,
        root_tree=None,
        version="0.3.0",
        deployed_at=at,
        files_digest=release_digest(folder),
        previous=None if previous is None else previous.build_ref(),
        floor=previous is None,
        rollback_note=None,
    )
    write_stamp(folder, stamp)
    return stamp


class _Hold:
    """The service hold, recorded: a running service by default."""

    def __init__(self, events: list[str], *, running: bool = True) -> None:
        self.events = events
        self.running = running
        self.held = False

    def hold(self) -> bool:
        if not self.running:
            return False
        self.events.append("hold")
        self.held = True
        return True

    def unhold(self) -> None:
        if self.held:
            self.events.append("unhold")
            self.held = False


def _switch(events: list[str], storage: Storage, hold: _Hold) -> Callable[[Path, Path], None]:
    """The real link switch, recorded, with what must hold at that moment: the hold, and the live deploy lease."""
    from lakehouse.deploy.switch import switch_link

    def switch(link: Path, target: Path) -> None:
        holder = lease_holder(storage, clock=lambda: NOW)
        assert hold.held and holder is not None and holder.live and holder.kind == "deploy"
        events.append("switch")
        switch_link(link, target)

    return switch


def _kinds(result: ActivateResult) -> list[str]:
    return [step.split(":")[0] for step in result.steps]


@pytest.fixture
def install(tmp_path: Path) -> Path:
    root = tmp_path / "install"
    older = _release(root, OLD, at=NOW - timedelta(days=1))
    _release(root, NEW, at=NOW, previous=older)
    _link(root / "current", root / "releases" / OLD)
    return root


@pytest.fixture
def manifest(kit: LakeKit, install: Path, tmp_path: Path) -> InstallManifest:
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    assert lake is not None and restricted is not None
    return InstallManifest(
        kind="local",
        install_root=str(install),
        lake_root=str(lake),
        restricted_root=str(restricted),
        mode="user",
        run_as=None,
        environment={},
        credentials_file=None,
        log_dir=str(install / "logs"),
        app_port=7860,
        app_origins=[],
        tools={"uv": str(tmp_path / "bin" / "uv"), "git": str(tmp_path / "bin" / "git")},
        schedule=None,
        service=None,
        build=None,
        updated_at=NOW,
    )


def test_the_switch_holds_takes_the_deploy_lease_switches_releases_and_unholds_in_order(
    kit: LakeKit, install: Path, tmp_path: Path, manifest: InstallManifest
) -> None:
    manifest_file = tmp_path / "config" / "install.json"
    write_manifest(manifest_file, manifest)
    events: list[str] = []
    hold = _Hold(events)
    result = activate(
        install,
        NEW,
        rollback=False,
        storage=kit.storage,
        holder="deploy@test:1",
        hold=hold,
        manifest_file=manifest_file,
        clock=lambda: NOW,
        switch=_switch(events, kit.storage, hold),
    )
    assert result.status == "switched" and (result.release, result.previous) == (NEW, OLD)
    assert events == ["hold", "switch", "unhold"]
    assert _kinds(result) == ["hold", "lease", "switch", "release", "unhold"]
    assert current_release(install) == NEW
    holder = lease_holder(kit.storage, clock=lambda: NOW)
    assert holder is not None and holder.kind == "deploy" and not holder.live  # released
    recorded = read_manifest(manifest_file)
    assert recorded is not None and recorded.build is not None and recorded.build.tree == NEW


def test_a_live_run_stops_the_switch_and_the_web_process_starts_on_the_old_release(kit: LakeKit, install: Path) -> None:
    run_id = new_run_id(NOW)
    run = Lease.acquire(kit.storage, holder_id="run@host:7", run_id=run_id, clock=lambda: NOW)
    assert run is not None
    events: list[str] = []
    try:
        result = activate(
            install,
            NEW,
            rollback=False,
            storage=kit.storage,
            holder="deploy@test:1",
            hold=_Hold(events),
            clock=lambda: NOW,
        )
    finally:
        run.release()
    assert result.status == "stopped" and result.reason is not None and run_id in result.reason
    assert events == ["hold", "unhold"]  # the hold ends, so the web process starts again
    assert current_release(install) == OLD  # on the old release
    assert list(kit.storage.list("lake", SKIP_PREFIX)) == []  # a refused deploy is no run: no skip record


@pytest.mark.parametrize("failing", ["acquire", "start_heartbeat"])
def test_an_error_after_the_hold_still_ends_the_hold(
    kit: LakeKit, install: Path, monkeypatch: pytest.MonkeyPatch, failing: str
) -> None:
    """Spec §12.3: a deploy that stops after the hold removes the hold file, or the web process stays down (the
    wrapper waits with no time limit). An error is a stop too: a lease that cannot be written, a heartbeat that does
    not start. A lease that was taken is released as well (review LI-I02, A01)."""

    def broken(*args: object, **kwargs: object) -> None:
        raise IntegrityError("the lease store failed")

    monkeypatch.setattr(Lease, failing, broken)
    events: list[str] = []
    hold = _Hold(events)
    with pytest.raises(IntegrityError, match="the lease store failed"):
        activate(
            install, NEW, rollback=False, storage=kit.storage, holder="deploy@test:1", hold=hold, clock=lambda: NOW
        )
    assert events == ["hold", "unhold"] and not hold.held
    assert current_release(install) == OLD
    holder = lease_holder(kit.storage, clock=lambda: NOW)
    assert holder is None or not holder.live


def test_a_scheduled_run_during_the_switch_is_skipped_with_the_deploy_named(kit: LakeKit, install: Path) -> None:
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public", "idsse", "public", [entry("idsse_public", "J03WPY")], {("J03WPY", "events"): b"a"}
    )
    outcomes: list[str] = []

    def switch_with_a_run(link: Path, target: Path) -> None:
        result = run_ingestion(
            storage=kit.storage,
            trigger="schedule",
            adapters={adapter.module_id: adapter},  # type: ignore[dict-item]
            parsers={adapter.provider: FakeParser(adapter.provider)},  # type: ignore[dict-item]
            now=lambda: NOW,
            work_dir=kit.base / "work",
            dbt=None,
        )
        outcomes.append(result.status)
        from lakehouse.deploy.switch import switch_link

        switch_link(link, target)

    result = activate(
        install,
        NEW,
        rollback=False,
        storage=kit.storage,
        holder="deploy@test:1",
        hold=_Hold([], running=False),
        clock=lambda: NOW,
        switch=switch_with_a_run,
    )
    assert result.status == "switched" and outcomes == ["skipped"]
    [info] = kit.storage.list("lake", SKIP_PREFIX)
    record = SkipRecord.model_validate_json(kit.storage.get("lake", info.key))
    assert record.blocking_run_id is not None and record.blocking_run_id.startswith("deploy-")
    assert "a deploy held the lease" in record.reason


def test_rollback_switches_to_the_previous_release(kit: LakeKit, install: Path) -> None:
    os.rmdir(install / "current") if sys.platform == "win32" else (install / "current").unlink()
    _link(install / "current", install / "releases" / NEW)
    result = activate(
        install, OLD, rollback=True, storage=kit.storage, holder="deploy@test:1", hold=_Hold([]), clock=lambda: NOW
    )
    assert result.status == "switched" and current_release(install) == OLD


def test_rollback_below_the_floor_is_refused(kit: LakeKit, install: Path) -> None:
    # `current` names OLD, the first stamped release: the floor (spec §12.2)
    result = activate(
        install, NEW, rollback=True, storage=kit.storage, holder="deploy@test:1", hold=_Hold([]), clock=lambda: NOW
    )
    assert result.status == "stopped" and result.reason is not None and "floor" in result.reason
    assert current_release(install) == OLD


def test_retention_keeps_current_previous_and_every_release_in_use(kit: LakeKit, tmp_path: Path) -> None:
    root = tmp_path / "many"
    names = [str(index) * 40 for index in range(1, 7)]  # six releases, the oldest first
    stamp: BuildStamp | None = None
    for index, name in enumerate(names):
        stamp = _release(root, name, at=NOW + timedelta(hours=index), previous=stamp)
    _link(root / "current", root / "releases" / names[3])
    (root / "releases" / ("f" * 40)).mkdir()  # a folder with no stamp: a deploy that a cut stopped, never removed
    in_use = {names[0]}
    result = activate(
        root,
        names[5],
        rollback=False,
        storage=kit.storage,
        holder="deploy@test:1",
        hold=_Hold([]),
        clock=lambda: NOW,
        in_use=lambda release: release.name in in_use,
    )
    kept = {path.name for path in (root / "releases").iterdir()}
    assert RELEASES_KEPT == 3
    # the newest three (current, and the previous among them), the release in use, and the unstamped folder
    assert kept == {names[5], names[4], names[3], names[0], "f" * 40}
    assert set(result.removed) == {names[1], names[2]}


def test_reactivate_reruns_the_switch_with_a_running_service(kit: LakeKit, install: Path) -> None:
    events: list[str] = []
    hold = _Hold(events)
    result = activate(
        install,
        OLD,
        rollback=False,
        storage=kit.storage,
        holder="deploy@test:1",
        hold=hold,
        clock=lambda: NOW,
        switch=_switch(events, kit.storage, hold),
    )
    assert result.status == "switched" and result.held and current_release(install) == OLD
    assert events == ["hold", "switch", "unhold"]  # the hold, the switch under the lease, then the re-execution
    assert _kinds(result) == ["hold", "lease", "switch", "release", "unhold"]


def test_a_release_name_that_is_not_a_tree_hash_is_refused(kit: LakeKit, install: Path) -> None:
    with pytest.raises(ValueError, match="tree hash"):
        activate(
            install,
            "../../etc",
            rollback=False,
            storage=kit.storage,
            holder="deploy@test:1",
            hold=_Hold([]),
            clock=lambda: NOW,
        )


def test_a_release_is_in_use_while_a_process_runs_from_it(install: Path) -> None:
    release = install / "releases" / OLD
    assert not release_in_use(release)
    child = subprocess.Popen(  # noqa: S603 - this interpreter, with a path in the release on its command line
        [sys.executable, "-c", "import time; time.sleep(60)", str(release / ".venv" / "bin" / "python")]
    )
    try:
        assert release_in_use(release)
        assert not release_in_use(install / "releases" / NEW)
    finally:
        child.kill()
        child.wait(10)


WINDOWS = pytest.mark.skipif(sys.platform != "win32", reason="a junction; POSIX replaces its link in one rename")


@WINDOWS
def test_a_junction_that_cannot_be_made_points_at_the_old_release_again(
    install: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Windows removes the old junction before it makes the new one. When the new one fails, `current` points at the
    old release again and the error says so: with no `current`, no task and no web process could start (review A07)."""
    assert sys.platform == "win32"
    import _winapi

    real = _winapi.CreateJunction

    def refuse_the_new_release(source: str, link: str) -> None:
        if Path(source).name == NEW:
            raise OSError(5, "Access is denied")
        real(source, link)

    monkeypatch.setattr(_winapi, "CreateJunction", refuse_the_new_release)
    with pytest.raises(DeployError, match="points at the old release again"):
        switch_link(install / "current", install / "releases" / NEW)
    assert current_release(install) == OLD


@WINDOWS
def test_a_junction_that_cannot_be_made_or_restored_names_the_repair(
    install: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    assert sys.platform == "win32"
    import _winapi

    def refuse(source: str, link: str) -> None:
        raise OSError(5, "Access is denied")

    monkeypatch.setattr(_winapi, "CreateJunction", refuse)
    with pytest.raises(DeployError) as raised:
        switch_link(install / "current", install / "releases" / NEW)
    message = str(raised.value)
    # the repair starts the release's interpreter as the deploy does, with -P (owner, 2026-12-05, O16)
    assert f"python.exe {SAFE_PATH} -m lakehouse.cli deploy-activate --release {NEW}" in message
    assert "LAKEHOUSE_CONFIG_DIR" in message  # the command reads the install manifest of that folder (review A10)


def _long_runner(folder: Path) -> tuple[Path, list[str]]:
    """A copy of a system program in `folder` (it runs for a minute) and its arguments."""
    folder.mkdir(parents=True)
    if sys.platform == "win32":
        program = folder / "ping.exe"
        shutil.copy(Path(os.environ["SystemRoot"]) / "System32" / "PING.EXE", program)
        return program, ["-n", "60", "127.0.0.1"]
    program = folder / "sleep"
    shutil.copy("/bin/sleep", program)
    return program, ["60"]


@pytest.mark.skipif(sys.platform == "darwin", reason="macOS kills a copy of a system program (its launch constraints)")
def test_a_process_started_through_current_keeps_its_release_in_use(install: Path) -> None:
    """Windows (spec §8, O6): after a hold the wrapper goes on in the release that `current` named at its start, and
    its command line names only `current`. Its executable lies in that release, so the retention keeps the release.
    The real process proves that the executable's path is the resolved one."""
    release = install / "releases" / OLD
    program, arguments = _long_runner(release / "bin")
    through_current = install / "current" / "bin" / program.name
    process = subprocess.Popen([str(through_current), *arguments], stdout=subprocess.DEVNULL)  # noqa: S603
    try:
        assert release_in_use(release)
        assert not release_in_use(install / "releases" / NEW)
    finally:
        process.kill()
        process.wait(10)


class _Process:
    """A process as psutil shows it: its command line (None: another user's, which this user may not read) and its
    executable."""

    def __init__(self, cmdline: list[str] | None, exe: str) -> None:
        self._cmdline = cmdline
        self._exe = exe

    def cmdline(self) -> list[str]:
        if self._cmdline is None:
            raise psutil.AccessDenied
        return self._cmdline

    def exe(self) -> str:
        return self._exe


def test_a_release_is_in_use_by_a_path_on_the_command_line_or_by_the_executable(install: Path) -> None:
    release = install / "releases" / OLD
    through_current = str(install / "current" / ".venv" / "bin" / "python")
    inside = str(release / ".venv" / "bin" / "python")

    def in_use(process: _Process) -> bool:
        return release_in_use(release, processes=lambda: [process])

    assert in_use(_Process([through_current, "-m", "lakehouse.mask"], inside))  # the Windows wrapper: the executable
    assert in_use(_Process(["/usr/bin/python3", inside], "/usr/bin/python3"))  # a child: a path on its command line
    assert in_use(_Process(None, inside))  # a command line it may not read: the executable still counts
    assert not in_use(_Process([through_current], "/usr/bin/python3"))


def test_the_wrapper_hold_holds_only_a_running_service(tmp_path: Path) -> None:
    hold_file = tmp_path / "run" / "web.hold"
    assert not WrapperHold(hold_file, running=lambda: False, holder="deploy test").hold()
    assert not hold_file.exists()  # no service: nothing to hold, no hold file
    acker = Acker(hold_file)
    try:
        held = WrapperHold(hold_file, running=lambda: True, holder="deploy test")
        assert held.hold() and hold_file.exists()
        held.unhold()
        assert not hold_file.exists()  # the wrapper re-executes once the file is gone
    finally:
        acker.stop()


def test_a_folder_in_place_of_current_is_never_replaced(tmp_path: Path) -> None:
    (tmp_path / "current").mkdir()
    (tmp_path / "current" / "keep.txt").write_text("the old layout", encoding="utf-8")
    with pytest.raises(ValueError, match="not a link"):
        switch_link(tmp_path / "current", tmp_path / "releases" / NEW)
    assert (tmp_path / "current" / "keep.txt").is_file()
