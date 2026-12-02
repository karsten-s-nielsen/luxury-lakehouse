"""The process wrapper's log, masking and credentials order, once mode (local-install spec §5, §4.4; plan Task 4).

The breaks these catch: a secret that reaches the task log because it was written at the C level or by a grandchild,
a long-lived log that grows without bound, a log write failure that blocks the child, output lost after the child
exits, an exit code that hides the child's, a credentials error that lands nowhere, and a child that inherits the
secrets the wrapper read from the file (so a later edit of the file would break the equal-value rule).
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import IO

import pytest
from credkit import write_credentials

from lakehouse.credentials import CREDENTIALS_FILE_ENV
from lakehouse.mask import main
from lakehouse.wrapper.logsink import RotatingLog

VALUE = "fake-secret-0123456789abcdef"
POSIX = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")


def _wrap(tmp_path: Path, code: str, env: dict[str, str], *, log: bool = True) -> subprocess.CompletedProcess[str]:
    argv = [sys.executable, "-m", "lakehouse.mask"]
    if log:
        argv += ["--log", str(tmp_path / "task.log")]
    argv += ["--", sys.executable, "-c", code]
    return subprocess.run(argv, capture_output=True, text=True, env=env, timeout=120)  # noqa: S603 - this interpreter


def _env(**extra: str) -> dict[str, str]:
    return {**os.environ, **extra}


def test_log_masks_a_c_level_write_and_a_childs_write(tmp_path: Path) -> None:
    code = (
        "import os, subprocess, sys\n"
        "os.write(1, ('c-level ' + os.environ['HF_TOKEN'] + '\\n').encode())\n"
        "subprocess.run([sys.executable, '-c', \"import os; print('grandchild', os.environ['HF_TOKEN'])\"])\n"
    )
    done = _wrap(tmp_path, code, _env(HF_TOKEN=VALUE))  # a platform secret: the wrapper masks it and passes it on
    text = (tmp_path / "task.log").read_text(encoding="utf-8")
    assert done.returncode == 0, done.stderr
    assert "c-level ***" in text and "grandchild ***" in text
    assert VALUE not in text and VALUE not in done.stdout + done.stderr


def test_log_is_bounded_in_one_long_lived_process(tmp_path: Path) -> None:
    path = tmp_path / "service.log"
    log = RotatingLog(path, cap_bytes=1024, keep=2)
    for _ in range(100):
        log.write(b"x" * 99 + b"\n")  # 10 KiB in one process, no restart
    log.close()
    files = sorted(p.name for p in tmp_path.iterdir())
    assert files == ["service.log", "service.log.1", "service.log.2"]
    assert all((tmp_path / name).stat().st_size <= 1024 + 100 for name in files)


class _Failing:
    """A file that refuses writes until `heal` is set: a full disk that clears."""

    def __init__(self, path: Path, state: dict[str, bool]) -> None:
        self._real = path.open("ab")
        self._state = state

    def write(self, data: bytes) -> int:
        if not self._state["heal"]:
            raise OSError(28, "No space left on device")
        return self._real.write(data)

    def flush(self) -> None:
        self._real.flush()

    def close(self) -> None:
        self._real.close()


def test_a_failing_log_write_never_blocks_the_child(tmp_path: Path) -> None:
    path = tmp_path / "task.log"
    state = {"heal": False}
    errors: list[str] = []

    def opener(target: Path) -> IO[bytes]:
        return _Failing(target, state)  # type: ignore[return-value] - the file protocol that RotatingLog uses

    log = RotatingLog(path, opener=opener, native=errors.append)
    log.write(b"a" * 50)
    log.write(b"b" * 30)
    assert log.lost_bytes == 80
    assert len(errors) == 1 and "task.log" in errors[0]  # one native line for the whole failure
    state["heal"] = True
    log.write(b"after\n")
    log.close()
    text = path.read_text(encoding="utf-8")
    assert "80 bytes were lost" in text and text.endswith("after\n")


def test_the_wrapper_drains_everything_after_the_child_exits(tmp_path: Path) -> None:
    code = "import os\nos.write(1, b'y' * 204800)\nos._exit(0)\n"
    done = _wrap(tmp_path, code, _env())
    assert done.returncode == 0, done.stderr
    assert (tmp_path / "task.log").stat().st_size == 204800


def test_the_wrapper_exits_with_the_childs_code(tmp_path: Path) -> None:
    assert _wrap(tmp_path, "import sys; sys.exit(3)", _env()).returncode == 3


@POSIX
def test_a_child_killed_by_a_signal_gives_128_plus_the_signal(tmp_path: Path) -> None:
    code = "import os, signal; os.kill(os.getpid(), signal.SIGKILL)"  # signal 9: the wrapper gives 128 + 9
    assert _wrap(tmp_path, code, _env()).returncode == 137


def test_the_wrapper_opens_its_log_before_it_loads_the_credentials(tmp_path: Path) -> None:
    bad = write_credentials(tmp_path / "bad.env", f"HF_TOKN={VALUE}\n")
    done = _wrap(tmp_path, "print('never')", _env(**{CREDENTIALS_FILE_ENV: str(bad)}))
    text = (tmp_path / "task.log").read_text(encoding="utf-8")
    assert done.returncode == 2
    assert "line 1" in text and "never" not in text and VALUE not in text


def test_the_wrapper_refuses_a_name_that_differs_between_its_environment_and_the_file(tmp_path: Path) -> None:
    file = write_credentials(tmp_path / "credentials.env", f"HF_TOKEN={VALUE}\n")
    other = "fake-other-secret-9876543210"
    done = _wrap(tmp_path, "print('never')", _env(HF_TOKEN=other, **{CREDENTIALS_FILE_ENV: str(file)}))
    text = (tmp_path / "task.log").read_text(encoding="utf-8")
    assert done.returncode == 2
    assert "HF_TOKEN differs between the environment and" in text and "never" not in text
    assert VALUE not in text and other not in text


def test_a_child_that_cannot_start_leaves_its_reason_in_the_log(tmp_path: Path) -> None:
    missing = str(tmp_path / "releases" / "gone" / "python")
    argv = [sys.executable, "-m", "lakehouse.mask", "--log", str(tmp_path / "task.log"), "--", missing, "-c", "pass"]
    done = subprocess.run(argv, capture_output=True, text=True, env=_env(), timeout=120)  # noqa: S603 - this interpreter
    assert done.returncode == 127
    assert f"cannot start {missing}" in (tmp_path / "task.log").read_text(encoding="utf-8")


def test_the_child_gets_no_name_that_the_wrapper_loaded_from_the_file(tmp_path: Path) -> None:
    file = write_credentials(tmp_path / "credentials.env", f"HF_TOKEN={VALUE}\n")
    code = "import os; print('child-sees', 'HF_TOKEN' in os.environ)"
    done = _wrap(tmp_path, code, _env(**{CREDENTIALS_FILE_ENV: str(file)}))
    assert done.returncode == 0, done.stderr
    assert "child-sees False" in (tmp_path / "task.log").read_text(encoding="utf-8")


def test_a_platform_secret_passes_through(tmp_path: Path) -> None:
    code = "import os; print('child-sees', 'HF_TOKEN' in os.environ)"
    done = _wrap(tmp_path, code, _env(HF_TOKEN=VALUE))
    assert done.returncode == 0, done.stderr
    assert "child-sees True" in (tmp_path / "task.log").read_text(encoding="utf-8")


def test_no_option_keeps_todays_behaviour(capfd: pytest.CaptureFixture[str]) -> None:
    assert main(["--", sys.executable, "-c", "print('today')"]) == 0
    assert "today" in capfd.readouterr().out
