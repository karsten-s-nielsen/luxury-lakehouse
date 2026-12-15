"""Load a launchd job again only after launchd has removed the old one (plan Task 26; owner decision O18).

`launchctl bootout <domain>/<label>` returns before launchd has removed the job: launchd sends SIGTERM and removes the
job when its process has ended, up to the job's `ExitTimeOut`. A `bootstrap` in that window fails (launchd logs "37:
Operation already in progress"; launchctl prints "Bootstrap failed: 5: Input/output error"). On the Mac on 2026-12-14
the printed root steps' bootstrap came 11 ms after the bootout and 147 ms before the removal, so the steps stopped with
the web service down. On the Mac (macOS, 2026-12-14) the path form, `launchctl bootout <domain> <plist>`, waited until
the removal (2.3 s for a job that took 2 s to stop), and the label form returned after 15 ms. The printed steps use the
label form; the user-mode installs use the path form, and wait as well, so neither relies on that difference. Each
waits until `launchctl print` no longer finds the job, for at most the job's stop time plus `UNLOAD_MARGIN_SECONDS`.
After that `bootstrap` runs and fails with launchd's own error, so a job that never goes stops the install loudly
instead of waiting without end.
"""

from __future__ import annotations

import shlex
from collections.abc import Callable
from pathlib import Path
from typing import Final

__all__ = ["POLL_SECONDS", "UNLOAD_MARGIN_SECONDS", "reload_commands", "wait_unloaded"]

UNLOAD_MARGIN_SECONDS: Final = 15  # after the SIGKILL at `ExitTimeOut`, launchd removes the ended job at once
POLL_SECONDS: Final = 0.5


def reload_commands(
    label: str, plist: Path, *, stop_seconds: int, domain: str = "system", sudo: str = "sudo"
) -> tuple[str, str, str]:
    """The printed steps that put a LaunchDaemon's new plist in force: the stop, the wait and the load. The wait line
    runs in bash and in zsh (the owner pastes the steps at the Mac's prompt); it needs no root, because `launchctl
    print` reads the system domain as any account, and it never ends the shell. `domain="gui/<uid>"` with `sudo=""`
    gives the same steps for a LaunchAgent, without privileges, for a test against the real launchd."""
    run = f"{sudo} " if sudo else ""
    seconds = stop_seconds + UNLOAD_MARGIN_SECONDS
    return (
        f"{run}launchctl bootout {domain}/{label} || true",  # a job that is not loaded yet: nothing to stop
        f"for i in $(seq 1 {seconds}); do launchctl print {domain}/{label} >/dev/null 2>&1 || break; sleep 1; done",
        f"{run}launchctl bootstrap {domain} {shlex.quote(str(plist))}",
    )


def wait_unloaded(
    loaded: Callable[[], bool], *, stop_seconds: int, sleep: Callable[[float], None], clock: Callable[[], float]
) -> None:
    """Return when `loaded()` is false, or when the job's stop time plus the margin has passed. The caller's
    `bootstrap` then reports a job that launchd still holds."""
    deadline = clock() + stop_seconds + UNLOAD_MARGIN_SECONDS
    while loaded() and clock() < deadline:
        sleep(POLL_SECONDS)
