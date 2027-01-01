"""Shared CLI test helpers (a helper module, not a test). `Cli` runs `lakehouse <argv>` with injected deps and
returns the exit code plus the JSON lines; `FakeBackend` records scheduler calls; `Recorder` records any call;
`refused_commands` finds a printed `lakehouse ...` command that the CLI refuses. They live in `tests/support` (on
`pythonpath`) so every test imports them as `from clikit import …`, the same form as `from lakekit import …` — an
absolute `from tests.unit.test_cli import …` does not import under `uv run pytest`, which does not put the working
directory on `sys.path`.
"""

from __future__ import annotations

import contextlib
import dataclasses
import io
import itertools
import json
import re
import sys
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

from lakekit import LakeKit, opening

from lakehouse import cli
from lakehouse.schedule.base import Drift, PrivilegedSteps, ScheduleStatus
from lakehouse.schedule.roothelper import SystemApply
from lakehouse.storage.roots import LAKE_ROOT_ENV, RESTRICTED_ROOT_ENV

# A `lakehouse ...` command in an operator text (a doctor's fix): it starts at the word `lakehouse` and ends at `,`,
# `;`, a parenthesis or the next command.
_COMMAND: Final = re.compile(r"(?:^|(?<=[\s(]))lakehouse (?=-|[a-z])")
_COMMAND_END: Final = re.compile(r"[,;()]")
_CHOICE: Final = re.compile(r"<([^<>|]+)\|[^<>]*>")
_PLACEHOLDER: Final = re.compile(r"<[^<>]+>")


def found_tool(name: str) -> str:
    """`init`'s tool lookup in a test: an absolute path on every OS, whatever the machine's PATH holds (the Mac's
    test tier has the minimal PATH, where `uv` is not found)."""
    return str(Path(sys.executable).parent / name)


class Cli:
    """`lakehouse <argv>` with the given dependencies; each call returns the exit code and the JSON lines written.
    Its `which` finds every tool (`found_tool`) unless a test gives its own."""

    def __init__(self, env: Mapping[str, str], stdin: str = "", **overrides: Any) -> None:
        self.out = io.StringIO()
        self.env = dict(env)
        overrides.setdefault("which", found_tool)
        self.deps = dataclasses.replace(cli.Deps(env=self.env, stdout=self.out, stdin=io.StringIO(stdin)), **overrides)

    def __call__(self, *argv: str) -> tuple[int, list[dict[str, Any]]]:
        start = len(self.out.getvalue())
        code = cli.main(list(argv), deps=self.deps)
        return code, [json.loads(line) for line in self.out.getvalue()[start:].splitlines()]


def lake_cli(kit: LakeKit, tmp_path: Path) -> Cli:
    """The CLI on the lake of a test, with no saved root of the machine: its config folder is below `tmp_path`."""
    lake, restricted = kit.roots.lake.local_path, kit.roots.restricted.local_path
    env = {LAKE_ROOT_ENV: str(lake), RESTRICTED_ROOT_ENV: str(restricted), "LAKEHOUSE_CONFIG_DIR": str(tmp_path / "c")}
    return Cli(env, open_storage=opening(kit.storage))


def refused_commands(text: str) -> list[str]:
    """Each `lakehouse ...` command in an operator text that the CLI refuses as written: a required argument is
    missing, a value is invalid, or an option is unknown (`config prune --lake ...`: the lake roots are options of the
    CLI itself). The words after a command's arguments are the text's prose, so the parser may leave them over, but
    never an option. A placeholder `<a|b>` stands for its first choice, any other `<...>` for `1` (a number reads as a
    name too). Review A12: a printed fix runs as written."""
    bounds = [*(match.start() for match in _COMMAND.finditer(text)), len(text)]
    refused: list[str] = []
    for start, end in itertools.pairwise(bounds):  # no command: no pair
        command = _COMMAND_END.split(text[start:end], maxsplit=1)[0].strip()
        argv = _PLACEHOLDER.sub("1", _CHOICE.sub(r"\1", command)).split()[1:]
        try:
            with contextlib.redirect_stderr(io.StringIO()):  # the parser's usage text on a refusal
                _, left = cli.build_parser().parse_known_args(argv)
        except SystemExit:
            refused.append(command)
            continue
        if any(word.startswith("-") for word in left):
            refused.append(command)
    return refused


def backend_factory(backend: Any) -> Callable[..., Any]:
    """`Deps.schedule_backend` in a test: the CLI passes the task command and the native log; the fake ignores them."""

    def make(**_: object) -> Any:
        return backend

    return make


class Recorder:
    def __init__(self, result: Any) -> None:
        self.result = result
        self.calls: list[dict[str, Any]] = []

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.calls.append({"args": args, **kwargs})
        return self.result


class FakeBackend:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        self.calls.append(("install", (cron, system, dict(env), run_as)))

    def uninstall(self) -> None:
        self.calls.append(("uninstall", None))

    def status(self) -> ScheduleStatus:
        return ScheduleStatus("systemd", True, True, "0 6 * * *", datetime(2026, 10, 28, 6, tzinfo=UTC), None)

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        return {"task": f"{cron} {sorted(env.items())} {system} {run_as}".encode()}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        return Drift("current")

    def stage_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, folder: Path) -> PrivilegedSteps:
        self.calls.append(("stage", (cron, dict(env), run_as, folder)))
        return PrivilegedSteps((folder / "task",), ("sudo install the task",))

    def system_removal(self) -> tuple[str, ...]:
        return ("sudo remove the task",)


class FakeHelperBackend:
    """launchd in system mode (local-install spec §7, owner decision O19): the root helper applies and removes the
    task, so there is no staged file and no printed command. `apply_system` and `remove_system` give `applied`."""

    def __init__(self, applied: SystemApply) -> None:
        self.applied = applied
        self.calls: list[tuple[str, Any]] = []

    def install(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> None:
        self.calls.append(("install", (cron, system, dict(env), run_as)))

    def uninstall(self) -> None:
        self.calls.append(("uninstall", None))

    def status(self) -> ScheduleStatus:
        return ScheduleStatus("launchd", True, True, "0 6 * * *", datetime(2026, 10, 28, 6, tzinfo=UTC), "0")

    def render(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> dict[str, bytes]:
        return {"task": f"{cron} {sorted(env.items())} {system} {run_as}".encode()}

    def drift(self, cron: str, *, system: bool, env: Mapping[str, str], run_as: str | None = None) -> Drift:
        return Drift("current") if self.applied.state != "stale" else Drift("stale", ("task:StartCalendarInterval",))

    def apply_system(self, cron: str, *, env: Mapping[str, str], run_as: str | None, helper: Any) -> SystemApply:
        self.calls.append(("apply", (cron, run_as, helper)))
        return self.applied

    def remove_system(self, helper: Any) -> SystemApply:
        self.calls.append(("remove", helper))
        return self.applied
