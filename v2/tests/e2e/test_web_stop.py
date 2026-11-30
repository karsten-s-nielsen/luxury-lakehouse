"""A stop of the web process closes the catalog reader (telemetry spec O15 rule 6).

The Space runs the server as process 1, and launchd stops a service with SIGTERM. The entry point makes SIGTERM a
normal stop of the server call, so it reaches the close of the one catalog reader, and the private folder of the
attachment is gone. On an encrypted lake that folder holds the spill of the reads.

The test starts the real server in a child process and sends the signal. Windows has no SIGTERM that a process can
handle (`terminate` ends the process at once), so the test runs on macOS and Linux. The child records each call that
would open a browser, and opens none: a test must not open a tab on the machine that runs it.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import pytest
from lakekit import StubLease, lake_roots
from runkit import active, save_settings

from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import load_defaults
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="Windows has no SIGTERM that a process can handle")

_KEY = "7" * 64
_READY = "WEB_STOP_READY"
_BROWSER = "WEB_STOP_BROWSER_OPEN"
# The child: the web entry point with a runner that makes one read through the reader of the app (so the reader
# has its attachment and its private folder), says that it is ready, and then runs the real server. A call that
# would open a browser prints a line and opens nothing. SIGUSR1 prints the stack of each thread (faulthandler), so a
# child that does not stop says where it is.
_CHILD = """
import faulthandler
import signal
import webbrowser


def no_browser(url, *args, **kwargs):
    print("WEB_STOP_BROWSER_OPEN", url, flush=True)
    return False


webbrowser.open = no_browser
faulthandler.register(signal.SIGUSR1, all_threads=True)

from lakehouse.web import main


def runner(app, gui, port):
    reader = app.config["LAKEHOUSE_CATALOG_READS"]
    rows = reader.read(lambda conn: conn.execute("SELECT count(*) FROM lake.main.t").fetchone()[0], empty=-1)
    print("WEB_STOP_READY", rows, reader.attach_count, flush=True)
    main._serve(gui, port)


main.serve(run=True, runner=runner)
print("WEB_STOP_ENDED", flush=True)
"""
assert _READY in _CHILD and _BROWSER in _CHILD


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _wait_for_the_server(port: int, child: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        assert child.poll() is None, "the web process ended before its server took a connection"
        with socket.socket() as probe:
            probe.settimeout(1.0)
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.1)
    pytest.fail("the server of the web process took no connection in 60 s")


def _stacks_and_end(child: subprocess.Popen[str]) -> tuple[str, str]:
    """Ask a child that did not stop for the stack of each thread, then end it, and give its output."""
    if sys.platform != "win32":  # the module runs on macOS and Linux only; Windows has no SIGUSR1
        child.send_signal(signal.SIGUSR1)
        time.sleep(2.0)
    child.kill()
    return child.communicate()


def test_a_sigterm_stops_the_web_process_and_closes_the_reader(tmp_path: Path) -> None:
    base = tmp_path / "lake-base"
    roots = lake_roots(base)
    env_key = {ENCRYPTION_KEY_ENV: _KEY}
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=tmp_path / "boot.json")
    storage = LocalStorage(roots)
    save_settings(storage, [active("idsse_public")])
    cat = WorkingCatalog.open(storage, load_defaults("laptop"), StubLease(), work_dir=base / "w", env=env_key)
    cat.conn.execute("CREATE TABLE lake.main.t AS SELECT range AS x FROM range(3)")
    cat.commit("run_end")
    cat.close()

    spool = tmp_path / "spool"  # the temporary folder of the child: the reader makes its private folder in it
    spool.mkdir()
    port = _free_port()
    env = {
        **os.environ,
        **env_key,
        "TMPDIR": str(spool),
        "LAKEHOUSE_LAKE_ROOT": str(roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(roots.restricted.local_path),
        "LAKEHOUSE_SESSION_SECRET": "a-long-enough-session-secret-value",
        "APP_PORT": str(port),
    }
    child = subprocess.Popen(  # noqa: S603 - the interpreter of this test run, and a script that this file holds
        [sys.executable, "-c", _CHILD], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    try:
        assert child.stdout is not None
        line = ""
        deadline = time.monotonic() + 120
        while _READY not in line and time.monotonic() < deadline and child.poll() is None:
            line = child.stdout.readline()
        assert line.split() == [_READY, "3", "1"], f"the child did not get ready: {line!r} {child.poll()!r}"
        folders = [path for path in spool.iterdir() if path.name.startswith("lakehouse-reader-")]
        assert len(folders) == 1, "the reader of the web process has one private folder"
        _wait_for_the_server(port, child)  # the signal must find the server call, not the steps before it
        child.send_signal(signal.SIGTERM)
        try:
            out, err = child.communicate(timeout=30)
        except subprocess.TimeoutExpired:
            out, err = _stacks_and_end(child)
            pytest.fail(
                "the web process did not stop in 30 s after SIGTERM; "
                f"the end of its output: {out[-1500:]!r}; the end of its error output: {err[-6000:]!r}"
            )
        assert child.returncode == 0, f"exit code {child.returncode}: {err[-2000:]}"
        assert "WEB_STOP_ENDED" in out
        assert _BROWSER not in out, "the web process opened a browser"
        assert not [path for path in spool.iterdir() if path.name.startswith("lakehouse-reader-")]
    finally:
        if child.poll() is None:
            child.kill()
            child.communicate()
