"""The hold file: restart the web service without root (local-install spec §8, §12.3; plan Task 5).

The breaks these catch: a hold writer that waits forever when no wrapper answers, a hold file left behind after its
timeout, a second deploy (or a deploy during `service restart`) that runs into the first instead of stopping and naming
it (Review Focus 5), and an acknowledgement of an older hold that the writer takes as its own.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import NoReturn

import pytest
from holdkit import Acker

import lakehouse.mask as mask_module
import lakehouse.wrapper.hold as hold_module
from lakehouse.wrapper.hold import (
    HoldBusyError,
    HoldTimeoutError,
    ack_path,
    hold_service,
    read_hold,
    release_hold,
    write_ack,
)
from lakehouse.wrapper.release import SAFE_PATH


@pytest.fixture(autouse=True)
def _fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hold_module, "POLL_S", 0.01)


class _Replaced(Exception):  # noqa: N818 - the stand-in for a process image that `os.execv` replaced
    """Raised by the stand-in for `os.execv`, with the argv that the wrapper passed."""

    def __init__(self, argv: Sequence[str]) -> None:
        super().__init__(argv)
        self.argv = list(argv)


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX only: on Windows the wrapper starts its child in place (O6)")
def test_the_wrapper_starts_itself_again_with_safe_path_after_a_hold(monkeypatch: pytest.MonkeyPatch) -> None:
    """Owner decision O16: after a hold the wrapper replaces itself through the same interpreter path. The new wrapper
    keeps `-P`, so its `sys.path` has no working folder either."""

    def execv(path: str, argv: Sequence[str]) -> NoReturn:
        raise _Replaced([path, *argv])

    monkeypatch.setattr(os, "execv", execv)
    reexec = mask_module._reexecutor(["--log", "web.log", "--", "python"], None)  # pyright: ignore[reportPrivateUsage]
    assert reexec is not None
    with pytest.raises(_Replaced) as replaced:
        reexec()
    expected = [sys.executable, SAFE_PATH, "-m", "lakehouse.mask", "--log", "web.log", "--", "python"]
    assert replaced.value.argv == [sys.executable, *expected]  # the path, then the new process's argv


def test_hold_writer_times_out_without_an_ack(tmp_path: Path) -> None:
    hold = tmp_path / "run" / "web.hold"
    with pytest.raises(HoldTimeoutError, match=r"within 0\.3 s"):
        hold_service(hold, holder="deploy 1111111", timeout_s=0.3)
    assert not hold.exists()


def test_a_second_hold_is_refused_with_its_holder(tmp_path: Path) -> None:
    hold = tmp_path / "run" / "web.hold"
    acker = Acker(hold)
    try:
        hold_service(hold, holder="deploy 1111111", timeout_s=10)
        first = read_hold(hold)
        assert first is not None
        with pytest.raises(HoldBusyError) as caught:
            hold_service(hold, holder="service restart", timeout_s=10)
        assert "deploy 1111111" in str(caught.value) and first.since in str(caught.value)
        assert read_hold(hold) == first  # the first hold is untouched
    finally:
        acker.stop()
        release_hold(hold)


def test_release_hold_removes_the_hold_and_its_ack(tmp_path: Path) -> None:
    hold = tmp_path / "run" / "web.hold"
    acker = Acker(hold)
    try:
        hold_service(hold, holder="service restart", timeout_s=10)
    finally:
        acker.stop()
    release_hold(hold)
    assert not hold.exists() and not ack_path(hold).exists()


def test_an_ack_of_an_older_hold_does_not_count(tmp_path: Path) -> None:
    hold = tmp_path / "run" / "web.hold"
    hold.parent.mkdir(parents=True)
    write_ack(hold, "a-token-of-an-earlier-hold")
    with pytest.raises(HoldTimeoutError):
        hold_service(hold, holder="deploy 2222222", timeout_s=0.3)
