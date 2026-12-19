"""Load a launchd job again only after launchd has removed the old one (plan Task 26; owner decision O18).

`launchctl bootout <domain>/<label>` returns before launchd has removed the job: launchd sends SIGTERM and removes the
job when its process has ended, up to the job's `ExitTimeOut`. A `bootstrap` in that window fails (launchd logs "37:
Operation already in progress"; launchctl prints "Bootstrap failed: 5: Input/output error"). On the Mac on 2026-12-14
the printed root steps' bootstrap came 11 ms after the bootout and 147 ms before the removal, so the steps stopped with
the web service down. On the Mac (macOS, 2026-12-14) the path form, `launchctl bootout <domain> <plist>`, waited until
the removal (2.3 s for a job that took 2 s to stop), and the label form returned after 15 ms. The user-mode installs
use the path form, and wait as well, so they do not rely on that difference: they wait until `launchctl print` no
longer finds the job, for at most the job's stop time plus `UNLOAD_MARGIN_SECONDS`. After that `bootstrap` runs and
fails with launchd's own error, so a job that never goes stops the install loudly instead of waiting without end. The
root helper of macOS system mode (`deploy/macos/lakehouse-launchd`, owner decision O19) waits the same way, with the
same margin, and replaces the printed root steps.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Final

__all__ = ["POLL_SECONDS", "UNLOAD_MARGIN_SECONDS", "wait_unloaded"]

UNLOAD_MARGIN_SECONDS: Final = 15  # after the SIGKILL at `ExitTimeOut`, launchd removes the ended job at once
POLL_SECONDS: Final = 0.5


def wait_unloaded(
    loaded: Callable[[], bool], *, stop_seconds: int, sleep: Callable[[float], None], clock: Callable[[], float]
) -> None:
    """Return when `loaded()` is false, or when the job's stop time plus the margin has passed. The caller's
    `bootstrap` then reports a job that launchd still holds."""
    deadline = clock() + stop_seconds + UNLOAD_MARGIN_SECONDS
    while loaded() and clock() < deadline:
        sleep(POLL_SECONDS)
