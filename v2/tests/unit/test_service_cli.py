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
from lakehouse.install.manifest import InstallManifest, manifest_path, write_manifest
from lakehouse.schedule.base import Drift, PrivilegedSteps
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
