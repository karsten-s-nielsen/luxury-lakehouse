"""The schedule's service (spec §18; plan Task 25): saving the schedule setting, then applying it.

Locally, an enabled schedule installs the native OS task (idempotent) and a disabled one removes it. In system mode
the web process cannot install the OS task: on macOS the root helper applies it at once (local-install spec §7, owner
decision O19); elsewhere the files are staged and an administrator runs the printed commands. On HF, an enabled
schedule reschedules and resumes the owner-created scheduled job and a disabled one suspends it; nothing creates a job
or sends a secret. The setting is saved first, so a failure to apply it is visible against the saved value.

`status` and `uninstall` need no lake (`settings` may be `None`), so a lost or disconnected lake can still lose
its OS task; `install` and `set` read the setting from the lake.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Protocol, runtime_checkable

from lakehouse.config.model import ScheduleConfig
from lakehouse.errors import HttpStatusError, NoAnswerError
from lakehouse.runs.run import EXIT_CODES
from lakehouse.schedule.base import (
    Drift,
    HelperSchedule,
    PrivilegedSteps,
    ScheduleBackend,
    ScheduleStatus,
    StagedSchedule,
    rendered_digest,
)
from lakehouse.schedule.roothelper import RootHelper, SystemApply, setup_hint
from lakehouse.services.settings import SettingsService

__all__ = ["HfSchedule", "ScheduleSaved", "ScheduleService", "ScheduleState", "applied_text", "last_result_text"]

#: The two results of the Windows Task Scheduler that are not the result of a start: the task has not run yet
#: (`SCHED_S_TASK_HAS_NOT_RUN`, 0x41303) and the task runs now (`SCHED_S_TASK_RUNNING`, 0x41301).
_WINDOWS_STATES: Final[dict[str, str]] = {"267011": "no run yet", "267009": "running"}
_NO_RUN: Final = "no run yet"


def last_result_text(status: ScheduleStatus) -> str:
    """The result of the last start of the schedule, in words: the Settings page shows it, and an operator reads it
    with no outside knowledge (the owner's decision after the A/B review of the telemetry cycle). A backend keeps its
    raw result. launchd and Windows keep the exit code of the start of `lakehouse run` (`EXIT_CODES`): ok, skipped
    when another run held the lease, and failed for any other code. systemd keeps a word of its own, HF Jobs the stage
    of its last job, and cron keeps no result."""
    raw = status.last_result
    if raw is None:
        return "not kept by cron" if status.backend == "cron" else _NO_RUN
    if status.backend == "systemd":
        return "ok" if raw == "success" else f"failed ({raw})"
    if status.backend in ("launchd", "windows"):
        if raw.startswith("(never"):  # `launchctl print` says `last exit code = (never exited)`
            return _NO_RUN
        if status.backend == "windows" and raw in _WINDOWS_STATES:
            return _WINDOWS_STATES[raw]
        if raw.removeprefix("-").isdigit():
            code = int(raw)
            if code == EXIT_CODES["ok"]:
                return "ok"
            word = "skipped" if code == EXIT_CODES["skipped"] else "failed"
            return f"{word} (exit {code})"
    return raw


@runtime_checkable
class HfSchedule(Protocol):
    def reschedule(self, cron: str) -> None: ...

    def suspend(self) -> None: ...

    def resume(self) -> None: ...

    def status(self) -> ScheduleStatus: ...


@dataclass(frozen=True)
class ScheduleState:
    """The OS task against the saved schedule (local-install spec §7): its status, its drift (None on HF), the exact
    commands that make a system-mode task current (empty when it is current, in user mode, where saving the schedule
    installs it, and on macOS, where the root helper applies it), and the one setup command when a macOS system-mode
    install has no healthy root helper (owner decision O19)."""

    status: ScheduleStatus
    drift: Drift | None
    commands: tuple[str, ...] = ()
    setup: str | None = None


@dataclass(frozen=True)
class ScheduleSaved:
    """What saving the schedule did after the setting was saved. `applied` is the root helper's result on a macOS
    system-mode install. `unconfirmed` says why HF did not confirm the change of the scheduled job: it refused the
    change, or it gave no answer. Both are None elsewhere."""

    applied: SystemApply | None = None
    unconfirmed: str | None = None


def applied_text(applied: SystemApply) -> str:
    """The root helper's result in words, for the Settings page: what launchd did, or why the task is stale and the
    one setup command."""
    if applied.state != "stale":
        return applied.detail
    setup = f"; set up the root helper with {applied.setup}" if applied.setup else ""
    return f"the OS task is stale: {applied.detail}{setup}"


class ScheduleService:
    def __init__(
        self,
        settings: SettingsService | None,
        backend: ScheduleBackend | HfSchedule,
        *,
        env: Mapping[str, str],
        system: bool = False,
        run_as: str | None = None,
        stage_folder: Path | None = None,
        helper: RootHelper | None = None,
    ) -> None:
        self._settings = settings
        self._backend = backend
        self._env = env
        self._system = system
        self._run_as = run_as
        self._stage_folder = stage_folder
        self._helper = helper

    @property
    def task_env(self) -> dict[str, str]:
        """The environment that a task definition gets (`install.taskenv.schedule_setup`)."""
        return dict(self._env)

    @property
    def system(self) -> bool:
        return self._system

    @property
    def helper_mode(self) -> bool:
        """A system-mode task that the root helper of macOS applies (owner decision O19), not printed root steps."""
        return self._system and isinstance(self._backend, HelperSchedule)

    def get(self) -> ScheduleStatus:
        return self._backend.status()

    def install(self) -> ScheduleStatus:
        """`lakehouse schedule install` in user mode: install the saved schedule as the native OS task (idempotent)."""
        if self._system:
            raise ValueError("a system-mode task is put in place with sudo: stage it (lakehouse schedule install)")
        backend = self._native()
        backend.install(self._saved_cron(), system=False, env=self._env, run_as=self._run_as)
        return backend.status()

    def stage(self) -> PrivilegedSteps:
        """System mode, without Python as root (spec §7): the task's files in the install folder, and the commands."""
        if self._stage_folder is None:
            raise ValueError("a system-mode task is staged in the install folder: write the manifest (lakehouse init)")
        return self._staged().stage_system(
            self._saved_cron(), env=self._env, run_as=self._run_as, folder=self._stage_folder
        )

    def removal(self) -> tuple[str, ...]:
        """System mode: the commands that remove the OS task."""
        return self._staged().system_removal()

    def apply(self) -> SystemApply:
        """System mode on macOS (owner decision O19): put the saved schedule in force through the root helper."""
        return self._helper_backend().apply_system(
            self._saved_cron(), env=self._env, run_as=self._run_as, helper=self._root_helper()
        )

    def remove(self) -> SystemApply:
        """System mode on macOS (owner decision O19): remove the OS task through the root helper."""
        return self._helper_backend().remove_system(self._root_helper())

    def digest(self) -> str:
        """The digest of the rendered task files: the install manifest records the installed task by it (spec §9)."""
        rendered = self._native().render(self._saved_cron(), system=self._system, env=self._env, run_as=self._run_as)
        return rendered_digest(rendered)

    def state(self) -> ScheduleState:
        """The status, the drift against the saved schedule, and (system mode) the commands that fix it."""
        backend = self._backend
        status = backend.status()
        if isinstance(backend, HfSchedule) or self._settings is None:
            return ScheduleState(status, None)
        cfg = self._settings.load()[0].schedule
        if cfg.enabled and cfg.cron is not None:
            drift = backend.drift(cfg.cron, system=self._system, env=self._env, run_as=self._run_as)
            if drift.state != "current" and self.helper_mode:
                return ScheduleState(status, drift, setup=self._setup())
            if drift.state != "current" and self._system:
                return ScheduleState(status, drift, self.stage().commands)
            return ScheduleState(status, drift)
        if status.installed:  # the saved schedule is off, and the OS task still runs
            stale = Drift("stale", ("enabled",))
            if self.helper_mode:
                return ScheduleState(status, stale, setup=self._setup())
            return ScheduleState(status, stale, self._staged().system_removal() if self._system else ())
        return ScheduleState(status, Drift("current"))

    def _setup(self) -> str | None:
        """The one setup command when the root helper is not healthy for the run-as account (owner decision O19)."""
        account = (self._run_as or "").partition(":")[0]
        return None if self._root_helper().state(account) == "ok" else setup_hint(None)

    def uninstall(self) -> ScheduleStatus:
        """`lakehouse schedule uninstall` in user mode: remove the native OS task; the saved setting stays."""
        if self._system:
            raise ValueError(
                "a system-mode task is removed with sudo: lakehouse schedule uninstall prints the commands"
            )
        backend = self._native()
        backend.uninstall()
        return backend.status()

    def _saved_cron(self) -> str:
        cfg = self._service().load()[0].schedule
        if not cfg.enabled or cfg.cron is None:
            raise ValueError(
                "the saved schedule is off: set schedule.cron and then schedule.enabled with lakehouse config set"
            )
        return cfg.cron

    def _service(self) -> SettingsService:
        if self._settings is None:
            raise ValueError("the schedule setting lives in the lake: name the lake (lakehouse init, or --lake)")
        return self._settings

    def _native(self) -> ScheduleBackend:
        if isinstance(self._backend, HfSchedule):
            raise ValueError("on HF the owner-created scheduled job holds the schedule: change it on the Schedule page")
        return self._backend

    def _staged(self) -> StagedSchedule:
        backend = self._native()
        if not isinstance(backend, StagedSchedule):
            raise ValueError("on macOS the root helper applies a system-mode task: lakehouse schedule install")
        return backend

    def _helper_backend(self) -> HelperSchedule:
        backend = self._native()
        if not isinstance(backend, HelperSchedule):
            raise ValueError("only launchd applies a system-mode task through the root helper (macOS)")
        return backend

    def _root_helper(self) -> RootHelper:
        if self._helper is None:
            raise ValueError("a macOS system-mode install applies its task through the root helper: none is given")
        return self._helper

    def set(self, cfg: ScheduleConfig, *, expected_version: int, operator: str) -> ScheduleSaved:
        """Save the schedule, then apply it. In system mode the web process cannot install the OS task itself (it runs
        as the operator): on macOS the root helper applies it at once and the result says what launchd did (O19);
        elsewhere it stages the files, and the page shows the commands (`state`). It never installs a second,
        user-level task (spec §7)."""
        service = self._service()
        settings, _ = service.load()
        service.save(
            settings.model_copy(update={"schedule": cfg}), expected_version=expected_version, operator=operator
        )
        backend = self._backend
        if isinstance(backend, HfSchedule):
            try:
                if cfg.enabled and cfg.cron is not None:
                    backend.reschedule(cfg.cron)
                    backend.resume()
                else:
                    backend.suspend()
            except (HttpStatusError, NoAnswerError) as exc:
                return ScheduleSaved(unconfirmed=str(exc))
        elif self.helper_mode:
            return ScheduleSaved(applied=self.apply() if cfg.enabled and cfg.cron is not None else self.remove())
        elif self._system:
            if cfg.enabled and cfg.cron is not None:
                self.stage()
        elif cfg.enabled and cfg.cron is not None:
            backend.install(cfg.cron, system=False, env=self._env, run_as=self._run_as)
        else:
            backend.uninstall()
        return ScheduleSaved()
