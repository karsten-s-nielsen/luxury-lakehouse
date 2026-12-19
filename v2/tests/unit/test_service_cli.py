"""`lakehouse service install|uninstall|status|restart` (local-install spec §8; plan Task 9).

The breaks these catch: a restart that needs `sudo` (the hold makes the wrapper start the web process again); a
restart that holds a service that does not run, and then waits for an acknowledgement that never comes; and a
system-mode install that Python tries to write as the operator instead of staging it with the commands.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import pytest
from clikit import Cli, backend_factory
from holdkit import Acker

import lakehouse.wrapper.hold as hold_module
from lakehouse.install.manifest import InstallManifest, manifest_path, read_manifest, write_manifest
from lakehouse.schedule.base import Drift, PrivilegedSteps
from lakehouse.schedule.roothelper import SystemApply, setup_hint
from lakehouse.service.base import ServiceStatus

ROOT = Path(sys.executable).parent


class _FakeService:
    def __init__(self, *, running: bool) -> None:
        self.running = running
        self.calls: list[tuple[str, Any]] = []

    def render(self, *, system: bool, env: dict[str, str], run_as: str | None = None) -> dict[str, bytes]:
        return {"service": repr(sorted(env.items())).encode()}

    def install_user(self, *, env: dict[str, str]) -> None:
        self.calls.append(("install_user", dict(env)))

    def stage_system(self, *, env: dict[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        self.calls.append(("stage", run_as))
        return PrivilegedSteps((folder / "service",), ("sudo install the service",))

    def system_removal(self) -> tuple[str, ...]:
        return ("sudo remove the service",)

    def uninstall(self) -> None:
        self.calls.append(("uninstall", None))

    def status(self) -> ServiceStatus:
        return ServiceStatus("launchd", True, self.running, 4321 if self.running else None, None, 0)

    def drift(self, *, system: bool, env: dict[str, str], run_as: str | None = None) -> Drift:
        return Drift("current")

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        return None


class _FakeHelperService:
    """launchd in system mode (owner decision O19): the root helper applies and removes the service."""

    def __init__(self, applied: SystemApply) -> None:
        self.applied = applied
        self.calls: list[tuple[str, Any]] = []

    def render(self, *, system: bool, env: dict[str, str], run_as: str | None = None) -> dict[str, bytes]:
        return {"service": repr(sorted(env.items())).encode()}

    def install_user(self, *, env: dict[str, str]) -> None:
        self.calls.append(("install_user", dict(env)))

    def apply_system(self, *, env: dict[str, str], run_as: str | None, helper: Any) -> SystemApply:
        self.calls.append(("apply", (run_as, helper)))
        return self.applied

    def remove_system(self, helper: Any) -> SystemApply:
        self.calls.append(("remove", helper))
        return self.applied

    def uninstall(self) -> None:
        self.calls.append(("uninstall", None))

    def status(self) -> ServiceStatus:
        return ServiceStatus("launchd", True, True, 4321, None, 0)

    def drift(self, *, system: bool, env: dict[str, str], run_as: str | None = None) -> Drift:
        return Drift("current")

    def native_log_path(self, *, system: bool, run_as: str | None) -> Path | None:
        return None


def _install(tmp_path: Path, mode: Literal["system", "user"] = "user") -> tuple[dict[str, str], Path]:
    env = {"LAKEHOUSE_CONFIG_DIR": str(tmp_path / "config")}
    install = tmp_path / "install"
    manifest = InstallManifest(
        kind="local",
        install_root=str(install),
        lake_root=str(install / "lake"),
        restricted_root=str(install / "lake-restricted"),
        mode=mode,
        run_as="ops" if mode == "system" else None,
        environment={"TMPDIR": str(install / "tmp")},
        credentials_file=None,
        log_dir=str(install / "logs"),
        app_port=7861,
        app_origins=["http://192.0.2.10:7861"],
        tools={"uv": str(ROOT / "uv"), "git": str(ROOT / "git")},
        updated_at=datetime(2026, 12, 1, 9, 0, tzinfo=UTC),
    )
    write_manifest(manifest_path(env), manifest)
    return env, install / "run" / "web.hold"


@pytest.fixture(autouse=True)
def _fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hold_module, "POLL_S", 0.01)


def test_service_restart_holds_and_releases(tmp_path: Path) -> None:
    env, hold = _install(tmp_path)
    acker = Acker(hold)  # the wrapper: it stops the web process and acknowledges
    try:
        code, [line] = Cli(env, service_backend=backend_factory(_FakeService(running=True)))("service", "restart")
    finally:
        acker.stop()
    assert (code, line["held"]) == (0, True) and len(acker.acked) == 1
    assert not hold.exists()  # released: the web process starts again from current


def test_service_restart_without_a_running_service_says_so(tmp_path: Path) -> None:
    env, hold = _install(tmp_path)
    code, [line] = Cli(env, service_backend=backend_factory(_FakeService(running=False)))("service", "restart")
    assert (code, line["held"]) == (0, False) and "no web process runs" in line["message"]
    assert not hold.exists() and not hold.parent.exists()


def test_service_install_follows_the_manifest_mode(tmp_path: Path) -> None:
    env, _hold = _install(tmp_path / "user")
    service = _FakeService(running=False)
    assert Cli(env, service_backend=backend_factory(service))("service", "install")[0] == 0
    [(kind, given)] = service.calls
    assert (
        kind == "install_user"
        and given["APP_PORT"] == "7861"
        and given["LAKEHOUSE_APP_ORIGINS"] == "http://192.0.2.10:7861"
    )
    env, _hold = _install(tmp_path / "system", mode="system")
    service = _FakeService(running=False)
    code, [line] = Cli(env, service_backend=backend_factory(service))("service", "install")
    assert (code, line["commands"], service.calls) == (0, ["sudo install the service"], [("stage", "ops")])


def test_service_install_hands_the_install_root_to_the_os_manager(tmp_path: Path) -> None:
    """Owner decision O16: the service's OS manager starts the wrapper in the install root, so the CLI builds the
    backend with it as the working folder, as `doctor` does when it renders the definition for its drift check."""
    env, _hold = _install(tmp_path)
    made: list[dict[str, object]] = []

    def make(**kwargs: object) -> _FakeService:
        made.append(kwargs)
        return _FakeService(running=False)

    assert Cli(env, service_backend=make)("service", "install")[0] == 0
    assert [kwargs.get("working_dir") for kwargs in made] == [tmp_path / "install"]


@pytest.mark.parametrize(
    ("applied", "code"),
    [
        (SystemApply("current", "nothing to do"), 0),
        (SystemApply("applied", "launchd loaded the service"), 0),
        (SystemApply("stale", "the root helper is missing", setup_hint(None)), 1),
    ],
    ids=["current", "applied", "stale"],
)
def test_service_install_on_macos_system_mode_applies_through_the_root_helper(
    applied: SystemApply, code: int, tmp_path: Path
) -> None:
    """Owner decision O19: the JSON line names the root helper's result and, without the helper, the one setup command;
    no `commands`, no `staged`. A stale service fails the command and is not recorded in the manifest."""
    env, _hold = _install(tmp_path, mode="system")
    service, helper = _FakeHelperService(applied), object()
    cli = Cli(env, service_backend=backend_factory(service), root_helper=lambda: helper)
    out, [line] = cli("service", "install")
    assert (out, line["status"]) == (code, "failed" if code else "ok")
    assert "commands" not in line and "staged" not in line
    assert (line["root"], line["detail"], line.get("setup")) == (applied.state, applied.detail, applied.setup)
    assert service.calls == [("apply", ("ops", helper))]
    manifest = read_manifest(manifest_path(env))
    assert manifest is not None and (manifest.service is not None) == (applied.state != "stale")
    out, [line] = cli("service", "uninstall")
    assert (out, line["root"], line.get("setup")) == (code, applied.state, applied.setup) and "commands" not in line
    assert service.calls[-1] == ("remove", helper)
