"""The hold file: restart the web service without root (local-install spec §8, §12.3; plan Task 5).

The breaks these catch: a hold writer that waits forever when no wrapper answers, a hold file left behind after its
timeout, a second deploy (or a deploy during `service restart`) that runs into the first instead of stopping and naming
it (Review Focus 5), and an acknowledgement of an older hold that the writer takes as its own.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from holdkit import Acker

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


@pytest.fixture(autouse=True)
def _fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hold_module, "POLL_S", 0.01)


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
