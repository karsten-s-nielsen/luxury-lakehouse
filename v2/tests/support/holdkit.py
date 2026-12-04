"""A stand-in for the wrapper's side of the hold (a helper module, not a test): `Acker` acknowledges each hold once,
as the wrapper does once its web process is down (local-install spec §8)."""

from __future__ import annotations

import threading
from pathlib import Path

from lakehouse.wrapper.hold import read_hold, write_ack


class Acker:
    """Acknowledges each hold of `hold` once, from a thread; `stop` reports any acknowledgement that failed."""

    def __init__(self, hold: Path) -> None:
        self._hold = hold
        self._done = threading.Event()
        self._failures: list[OSError] = []
        self.acked: list[str] = []
        self._thread = threading.Thread(target=self._run)
        self._thread.start()

    def _run(self) -> None:
        while not self._done.wait(0.01):
            record = read_hold(self._hold)
            if record is None or not record.token or record.token in self.acked:
                continue
            try:
                write_ack(self._hold, record.token)
            except OSError as exc:  # reported by stop(): an acknowledgement must never fail for good
                self._failures.append(exc)
                return
            self.acked.append(record.token)

    def stop(self) -> None:
        self._done.set()
        self._thread.join(10)
        assert self._failures == []
