"""The live-connection gate of the test suite (spec 2026-12-28-v2-live-connection-gate, ADR-022).

Each test of the table of the spec runs a small inner pytest session in a child process, in a folder under
`tmp_path`. The inner conftest registers the gate through the same function as `tests/conftest.py`, so the tests
prove the code that the real tiers run. The child's two streams are read apart: the gate writes to standard output,
and DuckDB can write a notice of its own at the end of the process.
"""

from __future__ import annotations

import ctypes
import gc
import inspect
import itertools
import os
import re
import subprocess
import sys
import time
import weakref
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import connectiongate
import duckdb
import pytest
from connectiongate import Root, RootKind
from sourcekit import V2_ROOT

SUPPORT = V2_ROOT / "tests" / "support"
GATE = "live-connection gate:"
OK = f"{GATE} ok, 0 live DuckDB connections"
HEADER = re.compile(rf"=+ {re.escape(connectiongate.SECTION)} =+")
PLACE = re.compile(rf"{re.escape(GATE)} error at connectiongate\.py:\d+ \w+")
CONNECTION = f"{duckdb.DuckDBPyConnection.__module__}.{duckdb.DuckDBPyConnection.__qualname__}"
# The last line of pytest with `-q`, with no header marks: "1 passed in 0.08s".
COUNT_LINE = re.compile(r"(\d+ [a-z]+, )*\d+ [a-z]+ in \d+\.\d+s( \(.*\))?")
GROUP_ROOT = re.compile(r"root: held from native code, one or more of the (\d+) objects of the group")
# The lines of the opt-in mode (spec D5): one for each connection of the report, and none without the option.
SEEN = re.compile(r"first alive after .+|alive before the first test|not alive after the last test")

INNER_CONFTEST = """\
import connectiongate


def pytest_addoption(parser):
    connectiongate.add_option(parser)


def pytest_configure(config):
    connectiongate.register(config)
"""

# The scan of the gate raises an error (T18). The message is a marker: the gate must not print it (spec A6).
BROKEN_SCAN_CONFTEST = (
    INNER_CONFTEST
    + """

def _broken():
    raise RuntimeError("marker-text")


connectiongate.live_connections = _broken
"""
)

# The scan raises from its second call on. With the option, the first scan is the one before the first test, so the
# error comes from the scan after a test.
BROKEN_SECOND_SCAN_CONFTEST = (
    INNER_CONFTEST
    + """

_real = connectiongate.live_connections
_calls = []


def _broken():
    _calls.append(1)
    if len(_calls) > 1:
        raise RuntimeError("marker-text")
    return _real()


connectiongate.live_connections = _broken
"""
)

# A hook makes a connection after the last test and keeps it (T25). The gate's hook runs after this one.
AFTER_LAST_CONFTEST = (
    INNER_CONFTEST
    + """

KEPT = []


def pytest_sessionfinish(session):
    import duckdb

    KEPT.append(duckdb.connect())
"""
)


@dataclass(frozen=True)
class Done:
    """An inner session that ended: its exit status, the lines of its standard output, and its standard error."""

    code: int
    lines: tuple[str, ...]
    errors: str

    @property
    def last(self) -> str:
        """The gate's line: the last line of standard output that starts with the gate's name, or the empty text.
        It is not always the last line of the stream (plan decision 9)."""
        return next((line for line in reversed(self.lines) if line.startswith(GATE)), "")

    @property
    def text(self) -> str:
        return "\n".join(self.lines)

    @property
    def section(self) -> tuple[str, ...]:
        """The lines of the gate's section, without its header: up to the next header of pytest. Empty with no
        section. The name of the section is also a part of the gate's lines, so a test looks for the header."""
        start = next((i for i, line in enumerate(self.lines) if HEADER.fullmatch(line)), None)
        if start is None:
            return ()
        body: list[str] = []
        for line in self.lines[start + 1 :]:
            if line.startswith("===") or COUNT_LINE.fullmatch(line):
                break
            body.append(line)
        return tuple(body)

    @property
    def has_section(self) -> bool:
        return any(HEADER.fullmatch(line) for line in self.lines)

    def marked(self, mark: str) -> list[str]:
        """The lines of the section that start with `mark` (`root:`, `chain:`, `group:`), without their indent."""
        return [line.strip() for line in self.section if line.strip().startswith(mark)]

    @property
    def seen(self) -> list[str]:
        """The lines of the opt-in mode in the section, without their indent (spec D5)."""
        return [line.strip() for line in self.section if SEEN.fullmatch(line.strip())]


def _inner(
    tmp_path: Path, files: Mapping[str, str], *args: str, conftest: str = INNER_CONFTEST, limit: float = 120.0
) -> Done:
    """Run an inner session on `files` in a child process. `Done` has `code`, `lines` and `last`. The child has
    `limit` seconds."""
    project = tmp_path / "inner"
    project.mkdir(parents=True)
    (project / "conftest.py").write_text(conftest, encoding="utf-8")
    for name, source in files.items():
        (project / name).write_text(source, encoding="utf-8")
    env = {name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")}
    env["PYTHONPATH"] = os.pathsep.join(path for path in (str(SUPPORT), env.get("PYTHONPATH", "")) if path)
    done = subprocess.run(  # noqa: S603 - this interpreter's pytest on the test's own temp project, an argument list
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *args, str(project)],
        cwd=project,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=limit,
        check=False,
    )
    return Done(code=done.returncode, lines=tuple(done.stdout.splitlines()), errors=done.stderr)


DROPS = """\
import duckdb


def test_opens_and_drops():
    duckdb.connect().execute("select 1")
"""

KEEPS = """\
import duckdb

KEPT = []


def test_keeps():
    KEPT.append(duckdb.connect())
"""


def test_a_dropped_connection_passes(tmp_path: Path) -> None:
    """T2."""
    done = _inner(tmp_path, {"test_t2.py": DROPS})

    assert done.code == 0, done.text
    assert done.last.startswith(OK), done.text
    assert done.lines[-1] == done.last  # a session that passes ends with the gate's line
    assert not done.has_section


def test_the_default_scans_once(tmp_path: Path) -> None:
    """T14: the guard of the default. The opt-in mode of spec D5 is off, so the session has one scan."""
    done = _inner(tmp_path, {"test_t2.py": DROPS})

    assert "(scans: 1," in done.last, done.text


def test_a_connection_in_a_module_global_fails_the_session(tmp_path: Path) -> None:
    """T1."""
    done = _inner(tmp_path, {"test_t1.py": KEEPS})

    assert done.code == 1, done.text
    assert done.last == f"{GATE} FAILED, 1 live DuckDB connections, exit status 1"
    assert done.has_section
    assert done.section[0] == "1 live DuckDB connections"


def test_a_connection_in_a_reference_cycle_passes(tmp_path: Path) -> None:
    """T3: the full collection of spec D1 frees a cycle that nothing holds."""
    source = """\
import duckdb


def test_leaves_a_cycle():
    ring = [duckdb.connect()]
    ring.append(ring)
"""
    done = _inner(tmp_path, {"test_t3.py": source})

    assert done.code == 0, done.text
    assert done.last.startswith(OK)


def test_a_kept_closed_connection_fails_the_session(tmp_path: Path) -> None:
    """T4: "alive" and not "open" (spec D1)."""
    source = """\
import duckdb

KEPT = []


def test_keeps_a_closed_connection():
    conn = duckdb.connect()
    conn.close()
    KEPT.append(conn)
"""
    done = _inner(tmp_path, {"test_t4.py": source})

    assert done.code == 1, done.text


def test_a_kept_cursor_fails_the_session(tmp_path: Path) -> None:
    """T5."""
    source = """\
import duckdb

KEPT = []


def test_keeps_a_cursor():
    KEPT.append(duckdb.connect().cursor())
"""
    done = _inner(tmp_path, {"test_t5.py": source})

    assert done.code == 1, done.text


def test_a_kept_relation_fails_the_session(tmp_path: Path) -> None:
    """T6: a relation keeps its connection alive."""
    source = """\
import duckdb

KEPT = []


def test_keeps_a_relation():
    KEPT.append(duckdb.connect().sql("select 1"))
"""
    done = _inner(tmp_path, {"test_t6.py": source})

    assert done.code == 1, done.text


def test_a_session_fixture_that_closes_its_connection_passes(tmp_path: Path) -> None:
    """T10: the gate runs after the teardown of each fixture (spec D2)."""
    source = """\
import duckdb
import pytest


@pytest.fixture(scope="session")
def conn():
    made = duckdb.connect()
    yield made
    made.close()


def test_uses_the_fixture(conn):
    assert conn.execute("select 1").fetchone() == (1,)
"""
    done = _inner(tmp_path, {"test_t10.py": source})

    assert done.code == 0, done.text
    assert done.last.startswith(OK)


def test_a_session_that_is_red_already_is_not_evaluated(tmp_path: Path) -> None:
    """T11 (spec A4)."""
    source = """\
import duckdb

KEPT = []


def test_a():
    assert False


def test_b():
    KEPT.append(duckdb.connect())
"""
    done = _inner(tmp_path, {"test_t11.py": source})

    assert done.code == 1, done.text
    assert done.last == f"{GATE} not evaluated, exit status 1"
    assert not done.has_section


def test_a_dead_proxy_and_a_mock_are_no_connection(tmp_path: Path) -> None:
    """T17: the scan tests `type(obj)`. `isinstance` reads `__class__`: a dead proxy raises there, and a mock with
    the spec of a connection counts as one (spec R16)."""
    source = """\
import duckdb
import weakref
from unittest.mock import Mock


class Thing:
    pass


def _dead_proxy():
    thing = Thing()
    return weakref.proxy(thing)


KEPT = [_dead_proxy(), Mock(spec=duckdb.DuckDBPyConnection)]


def test_nothing_is_alive():
    assert len(KEPT) == 2
"""
    done = _inner(tmp_path, {"test_t17.py": source})

    assert done.code == 0, done.text + done.errors
    assert done.last.startswith(OK)


def _assert_gate_error(done: Done) -> None:
    """The session ended with the gate's error: exit status 3, the place line and the `ERROR` line, and nothing of
    the error's message (spec D3, A6; plan decision 1)."""
    everything = done.text + done.errors
    assert done.code == 3, everything
    assert done.last == f"{GATE} ERROR, RuntimeError, exit status 3"
    index = max(i for i, line in enumerate(done.lines) if line.startswith(GATE))
    assert PLACE.fullmatch(done.lines[index - 1]), done.text
    assert not any(line.startswith(OK) for line in done.lines)
    assert "marker-text" not in everything
    assert "INTERNALERROR" not in everything


def test_an_error_inside_the_gate_is_never_green(tmp_path: Path) -> None:
    """T18."""
    done = _inner(tmp_path, {"test_t2.py": DROPS}, conftest=BROKEN_SCAN_CONFTEST)

    _assert_gate_error(done)


def test_an_expected_failure_that_runs_last_passes(tmp_path: Path) -> None:
    """T19: pytest keeps the exception of the last failing call in `sys.last_exc` and its neighbours, and with it
    the frame of the test. The gate removes those names before it collects (spec D2)."""
    source = """\
import duckdb
import pytest


def test_a():
    assert True


@pytest.mark.xfail(strict=True)
def test_z():
    conn = duckdb.connect()
    conn.execute("select 1")
    assert False
"""
    done = _inner(tmp_path, {"test_t19.py": source})

    assert done.code == 0, done.text
    assert done.last.startswith(OK)


def test_a_collect_only_session_is_evaluated(tmp_path: Path) -> None:
    """P1: `--collect-only` ends with exit status 0, so the gate runs there too."""
    done = _inner(tmp_path, {"test_t2.py": DROPS}, "--collect-only")

    assert done.code == 0, done.text
    assert done.last.startswith(OK)


def test_no_summary_keeps_the_section(tmp_path: Path) -> None:
    """P2: pytest 9 calls the terminal-summary hook with `--no-summary` too (plan decision 4)."""
    done = _inner(tmp_path, {"test_t1.py": KEEPS}, "--no-summary")

    assert done.code == 1, done.text
    assert done.last == f"{GATE} FAILED, 1 live DuckDB connections, exit status 1"
    assert done.has_section


def test_a_session_with_no_test_is_not_evaluated(tmp_path: Path) -> None:
    """P3."""
    done = _inner(tmp_path, {"test_p3.py": "import duckdb\n"})

    assert done.code == 5, done.text
    assert done.last == f"{GATE} not evaluated, exit status 5"


def test_the_report_names_the_module_global(tmp_path: Path) -> None:
    """T1, the report. The one root and the one chain also show that no container of the gate is in the walk."""
    done = _inner(tmp_path, {"test_t1.py": KEEPS})

    assert done.code == 1, done.text
    assert f"connection 1 of 1: {CONNECTION}" in done.section
    assert done.marked("root:") == ["root: module global test_t1.KEPT"]
    assert done.marked("chain:") == [f"chain: {CONNECTION} <- list"]
    assert any(connectiongate.OPTION in line for line in done.section)  # the hint for the opt-in mode
    assert done.seen == []  # the lines of the opt-in mode come only with the option


def test_the_report_names_the_class_attribute(tmp_path: Path) -> None:
    """T7: the shape of `Recording` in `test_run_checkpoints.py`."""
    source = """\
import duckdb


class Recording:
    instances = []


class Holder:
    def __init__(self):
        self.conn = duckdb.connect()


def test_records_an_instance():
    Recording.instances.append(Holder())
"""
    done = _inner(tmp_path, {"test_t7.py": source})

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: class attribute test_t7.Recording.instances"]
    assert "test_t7.Holder" in done.marked("chain:")[0]


SHARED_ERROR = """\
import duckdb
import pytest


def _error_with_connection() -> OSError:
    conn = duckdb.connect()
    conn.execute("select 1")
    try:
        raise OSError("no such file")
    except OSError as error:
        return error


@pytest.mark.parametrize("case", [1, 2])
@pytest.mark.parametrize("error", [_error_with_connection()])
def test_shared_error(error: OSError, case: int) -> None:
    assert isinstance(error, OSError)
"""


def test_the_shape_of_2026_12_23_fails_the_session(tmp_path: Path) -> None:
    """T8 (spec D11): two cases share one exception, and its traceback keeps a frame that ended, with a connection
    in a local. The notice of DuckDB did not show this shape on each operating system. The gate must."""
    done = _inner(tmp_path, {"test_t8.py": SHARED_ERROR})

    assert done.code == 1, done.text
    chains = done.marked("chain:")
    assert chains, done.text
    assert all("_error_with_connection" in chain for chain in chains), done.text
    assert any("test_shared_error" in line for line in done.section), done.text


def test_the_report_names_the_thread_and_its_frame(tmp_path: Path) -> None:
    """T9: the collector does not give a frame that runs. The gate reads those frames itself."""
    source = """\
import duckdb
import threading

NEVER = threading.Event()
READY = threading.Event()


def _hold():
    conn = duckdb.connect()
    READY.set()
    NEVER.wait()


def test_starts_a_thread_that_holds_a_connection():
    threading.Thread(target=_hold, name="holder-thread", daemon=True).start()
    assert READY.wait(30)
"""
    done = _inner(tmp_path, {"test_t9.py": source})

    assert done.code == 1, done.text
    [root] = done.marked("root:")
    assert root.startswith("root: running frame "), root
    assert root.endswith(" _hold (thread holder-thread), local conn"), root


def test_the_report_has_the_chains_of_ten_connections(tmp_path: Path) -> None:
    """T12, and review focus 5: one walk serves each connection, inside the limits."""
    source = """\
import duckdb

KEPT = []


def test_keeps_twelve():
    KEPT.extend(duckdb.connect() for _ in range(12))
"""
    done = _inner(tmp_path, {"test_t12.py": source}, limit=30)

    assert done.code == 1, done.text
    assert done.last == f"{GATE} FAILED, 12 live DuckDB connections, exit status 1"
    assert f"connection 10 of 12: {CONNECTION}" in done.section
    assert not any(line.startswith("connection 11 of 12") for line in done.section)
    assert "and 2 more live connections" in done.section
    assert done.marked("root:") == ["root: module global test_t12.KEPT"] * 10


def test_a_kept_import_error_above_a_hundred_frames(tmp_path: Path) -> None:
    """T16: the shape of spec R15. A module keeps the error of an import. The traceback of that error keeps each
    frame of the call stack of the import, down to the frame of the test and its connection."""
    kept_error = """\
try:
    import no_such_module_lcg
except ModuleNotFoundError as error:
    KEPT_ERROR = error
"""
    source = """\
import duckdb


def deep(left):
    if left:
        deep(left - 1)
    else:
        import kept_error


def test_holds_a_connection_above_the_import():
    conn = duckdb.connect()
    conn.execute("select 1")
    deep(100)
"""
    done = _inner(tmp_path, {"kept_error.py": kept_error, "test_t16.py": source})

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: module global kept_error.KEPT_ERROR"]
    [chain] = done.marked("chain:")
    run = re.search(r"(\d+) frames from \S+ \S+ to \S+ \S+", chain)
    assert run is not None, chain
    assert int(run.group(1)) >= 100, chain
    assert "test_holds_a_connection_above_the_import" in chain  # the first frame of the run: the nearest holder


def test_the_report_prints_no_value(tmp_path: Path) -> None:
    """T21 (spec A6): no `repr` and no message of an exception. The CI logs are public."""
    source = """\
import duckdb

KEPT = []


class Holder:
    def __init__(self):
        self.conn = duckdb.connect()

    def __repr__(self):
        return "marker-repr-text"


def test_keeps_an_error_that_holds_a_holder():
    error = ValueError("marker-message-text")
    error.holder = Holder()
    KEPT.append(error)
"""
    done = _inner(tmp_path, {"test_t21.py": source})

    everything = done.text + done.errors
    assert done.code == 1, everything
    [chain] = done.marked("chain:")
    assert "test_t21.Holder" in chain and "ValueError" in chain, chain
    assert "marker-repr-text" not in everything
    assert "marker-message-text" not in everything


def test_two_names_of_one_list_are_two_roots_in_a_fixed_order(tmp_path: Path) -> None:
    """T23: the roots of one level print by their kind, then by their name (spec D4)."""
    source = """\
import duckdb

FIRST = []
SECOND = FIRST


def test_keeps():
    FIRST.append(duckdb.connect())
"""
    done = _inner(tmp_path, {"test_t23.py": source})

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: module global test_t23.FIRST", "root: module global test_t23.SECOND"]


def test_a_suspended_generator_is_a_holder(tmp_path: Path) -> None:
    """P4 (review focus 4): the collector gives the generator as the holder of its local, and no frame."""
    source = """\
import duckdb

GENERATOR = None


def _holds():
    conn = duckdb.connect()
    yield 1
    yield conn


def test_starts_a_generator():
    global GENERATOR
    GENERATOR = _holds()
    assert next(GENERATOR) == 1
"""
    done = _inner(tmp_path, {"test_p4.py": source})

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: module global test_p4.GENERATOR"]
    assert done.marked("chain:") == [f"chain: {CONNECTION} <- generator"]


def test_a_group_that_native_code_holds(tmp_path: Path) -> None:
    """P6 (plan decision 8): native code holds the `Holder`, and the walk ends at the list. The walk knows that
    something holds the group. It does not know which object, so the report names the group."""
    source = """\
import duckdb
import ctypes


class Holder:
    __slots__ = ("conn", "items")


def test_native_code_holds_a_group():
    holder = Holder()
    holder.conn = duckdb.connect()
    holder.items = [holder]
    ctypes.pythonapi.Py_IncRef(ctypes.py_object(holder))
    del holder
"""
    done = _inner(tmp_path, {"test_p6.py": source})

    assert done.code == 1, done.text
    [root] = done.marked("root:")
    found = GROUP_ROOT.fullmatch(root)
    assert found is not None and found.group(1) == "2", root
    assert done.marked("group:") == ["group: test_p6.Holder, list"]
    assert done.marked("chain:") == []
    assert "held from native code, list" not in done.text


def test_a_large_group_prints_its_first_twenty_objects(tmp_path: Path) -> None:
    """P7: the count is the whole group, and the order inside a level is the order of the printed text."""
    source = """\
import duckdb
import ctypes


class Holder:
    __slots__ = ("conn", "lists", "table")


def test_native_code_holds_a_large_group():
    holder = Holder()
    holder.conn = duckdb.connect()
    holder.lists = [[holder] for _ in range(25)]
    holder.table = {"holder": holder}
    ctypes.pythonapi.Py_IncRef(ctypes.py_object(holder))
    del holder
"""
    done = _inner(tmp_path, {"test_p7.py": source})

    assert done.code == 1, done.text
    [root] = done.marked("root:")
    found = GROUP_ROOT.fullmatch(root)
    assert found is not None, root
    count = int(found.group(1))
    assert count == 28, root  # the holder, the dictionary, 25 lists, and the list of those lists
    [group] = done.marked("group:")
    assert group.startswith("group: test_p7.Holder, dict, list, "), group
    assert group.endswith(f" and {count - 20} more"), group
    assert group.count(",") == 19, group  # 20 objects print


def test_a_chain_above_a_thousand_levels(tmp_path: Path) -> None:
    """T26 (spec D4): at its level limit the report says that the walk stopped, and it writes what the walk has
    found: no root, and the nearest objects above the connection."""
    source = """\
import duckdb

KEPT = []


def test_keeps_a_deep_chain():
    held = [duckdb.connect()]
    for _ in range(1_100):
        held = [held]
    KEPT.append(held)
"""
    done = _inner(tmp_path, {"test_t26.py": source})

    assert done.code == 1, done.text
    assert done.marked("root:") == []
    so_far = "no root before the limit; found so far:"
    assert done.marked(so_far) == [f"{so_far} {', '.join(['list'] * 20)} and 980 more"]
    assert "the walk stopped at its limit (1000 levels, 60 s)" in done.section


def test_a_frozen_collector_hides_no_connection(tmp_path: Path) -> None:
    """T27 (spec D1): `gc.freeze()` takes each object out of the generations of the collector, which then gives
    neither a frozen connection nor a frozen holder. The scan ends a freeze before it reads the objects."""
    source = """\
import gc

import duckdb

KEPT = []


def test_keeps_and_freezes():
    KEPT.append(duckdb.connect())
    gc.freeze()
"""
    done = _inner(tmp_path, {"test_t27.py": source})

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: module global test_t27.KEPT"]
    assert done.marked("chain:") == [f"chain: {CONNECTION} <- list"]


def test_describe_prints_names_only(request: pytest.FixtureRequest) -> None:
    here = Path(__file__)
    frame = inspect.currentframe()
    assert frame is not None

    shown = connectiongate.describe(frame, here.parent)
    assert re.fullmatch(rf"frame {re.escape(here.name)}:\d+ test_describe_prints_names_only", shown), shown
    assert connectiongate.describe(_inner, here.parent) == f"function {_inner.__module__}._inner"
    assert connectiongate.describe(Done, here.parent) == f"class {Done.__module__}.Done"
    assert connectiongate.describe(connectiongate, here.parent) == "module connectiongate"
    assert connectiongate.describe(request.node, here.parent) == f"test {request.node.nodeid}"
    assert connectiongate.describe([], here.parent) == "list"
    assert connectiongate.describe(Done(0, (), ""), here.parent) == f"{Done.__module__}.Done"


def test_a_path_outside_the_root_prints_in_full_with_forward_slashes(tmp_path: Path) -> None:
    frame = inspect.currentframe()
    assert frame is not None

    shown = connectiongate.describe(frame, tmp_path)

    assert shown.startswith(f"frame {Path(__file__).as_posix()}:"), shown
    assert "\\" not in shown


def test_roots_sort_by_their_kind_then_by_their_name() -> None:
    roots = [
        Root(RootKind.NATIVE, "a"),
        Root(RootKind.RUNNING_FRAME, "a"),
        Root(RootKind.CLASS_ATTRIBUTE, "a"),
        Root(RootKind.MODULE_GLOBAL, "b"),
        Root(RootKind.MODULE_GLOBAL, "a"),
    ]

    assert sorted(roots) == [
        Root(RootKind.MODULE_GLOBAL, "a"),
        Root(RootKind.MODULE_GLOBAL, "b"),
        Root(RootKind.CLASS_ATTRIBUTE, "a"),
        Root(RootKind.RUNNING_FRAME, "a"),
        Root(RootKind.NATIVE, "a"),
    ]


class _Thing:
    """An object of the unit tests of the walk. It has a slot and no dictionary, so the object itself is the holder
    of what the slot holds."""

    __slots__ = ("me",)
    me: object


class _Alpha:
    """A holder of the unit tests of the walk. Its printed text comes before the text of `_Beta`."""

    __slots__ = ("held",)
    held: object


class _Beta:
    """A holder of the unit tests of the walk. Its printed text comes after the text of `_Alpha`."""

    __slots__ = ("held",)
    held: object


class _Weak:
    """An object of the unit tests of the walk that a weak reference can name."""

    __slots__ = ("__weakref__",)


def _nested(thing: object, depth: int) -> list[object]:
    """`depth` lists, each one in the next: the innermost holds `thing`, and the result is the outermost."""
    held: list[object] = [thing]
    for _ in range(depth - 1):
        held = [held]
    return held


def test_a_walk_past_its_deadline_says_that_it_stopped() -> None:
    thing = _Thing()

    chains, stopped = connectiongate.find_chains([thing], Path(__file__).parent, time.monotonic() - 1.0)

    assert stopped is True
    assert chains == [[]]


def test_a_local_of_a_frame_that_runs_is_a_root() -> None:
    thing = _Thing()

    chains, stopped = connectiongate.find_chains([thing], Path(__file__).parent, time.monotonic() + 30.0)

    assert stopped is False
    [[chain]] = chains
    assert chain.root is not None
    assert chain.root.kind is RootKind.RUNNING_FRAME
    assert chain.root.name.endswith(" test_a_local_of_a_frame_that_runs_is_a_root (thread MainThread), local thing")
    assert chain.links == (f"{_Thing.__module__}._Thing",)
    assert chain.grouped is False


def test_a_wide_level_gives_its_root() -> None:
    """One level of 5,000 objects: the walk asks the collector in parts, and a holder of objects of two parts counts
    once."""
    thing = _Thing()
    wide = [[thing] for _ in range(5_000)]
    targets = [thing]
    del thing

    chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, time.monotonic() + 60.0)

    assert len(wide) == 5_000
    assert stopped is False
    [[chain]] = chains
    assert chain.root is not None
    assert chain.root.kind is RootKind.RUNNING_FRAME
    assert chain.root.name.endswith(" test_a_wide_level_gives_its_root (thread MainThread), local wide")
    assert chain.links == (f"{_Thing.__module__}._Thing", "list", "list")


def test_the_walk_reads_the_clock_inside_a_wide_level(monkeypatch: pytest.MonkeyPatch) -> None:
    """The cost of one call of the collector grows with the count of its arguments: 0.5 s for 1,000 objects and
    5.8 s for 10,000 at 600,000 tracked objects (probe `design\\p5_wide.py`). A clock that the walk reads only once
    for each level lets one wide level run far past the limit of spec D4. The clock of this test goes one second
    with each read; three levels alone do not reach its deadline."""
    thing = _Thing()
    wide = [[thing] for _ in range(20_000)]
    targets = [thing]
    del thing
    ticks = itertools.count()
    monkeypatch.setattr(connectiongate, "_clock", lambda: float(next(ticks)))

    chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, 10.0)

    assert len(wide) == 20_000
    assert stopped is True
    assert chains == [[connectiongate.Chain(None, ("list",) * 20, grouped=True, more=19_980)]]


def test_a_root_at_the_last_level_is_found(monkeypatch: pytest.MonkeyPatch) -> None:
    """The level limit of spec D4, with a small limit: a root at the last level of the limit is inside it."""
    monkeypatch.setattr(connectiongate, "MAX_LEVELS", 5)
    thing = _Thing()
    outer = _nested(thing, 4)
    targets = [thing]
    del thing

    chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, time.monotonic() + 30.0)

    assert len(outer) == 1
    assert stopped is False
    [[chain]] = chains
    assert chain.root is not None
    assert chain.root.name.endswith(" test_a_root_at_the_last_level_is_found (thread MainThread), local outer")
    assert chain.links == (f"{_Thing.__module__}._Thing", "list", "list", "list", "list")


def test_a_root_above_the_level_limit_is_not_reached(monkeypatch: pytest.MonkeyPatch) -> None:
    """One level more than the limit: the walk says that it stopped, and it gives what it has found and no root
    (spec D4)."""
    monkeypatch.setattr(connectiongate, "MAX_LEVELS", 5)
    thing = _Thing()
    outer = _nested(thing, 5)
    targets = [thing]
    del thing

    chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, time.monotonic() + 30.0)

    assert len(outer) == 1
    assert stopped is True
    assert chains == [[connectiongate.Chain(None, ("list",) * 5, grouped=True)]]


def test_the_report_of_a_walk_that_stopped(monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec D4: at a limit the report writes what the walk has, the nearest object first, and says that it stopped.
    T26 has the same line with the limit of the real gate."""
    monkeypatch.setattr(connectiongate, "MAX_LEVELS", 3)
    thing = _Thing()
    beta = _Beta()
    beta.held = thing
    alpha = _Alpha()
    alpha.held = beta
    outer = _nested(alpha, 3)
    connections = [thing]
    del thing, beta, alpha

    lines = connectiongate.render(connections, Path(__file__).parent, None)

    module = _Thing.__module__
    assert len(outer) == 1
    assert lines[:4] == [
        "1 live DuckDB connections",
        f"connection 1 of 1: {module}._Thing",
        f"  no root before the limit; found so far: {module}._Beta, {module}._Alpha, list",
        "the walk stopped at its limit (3 levels, 60 s)",
    ]


def test_a_wide_level_of_objects_that_hold_one_another() -> None:
    """A level above the size of one part, whose objects hold one another: an object of a later part is a referrer
    of an object of an earlier part. The container that the gate keeps its referrers in then holds an object of
    the level, and it is no holder. The ring is garbage that only a collection frees; with the collector off,
    nothing outside the ring holds it, so the walk ends at the group."""
    enabled = gc.isenabled()
    gc.disable()
    try:
        thing = _Thing()
        ring: list[list[object]] = [[thing] for _ in range(600)]
        for index in range(600):
            ring[index].append(ring[index - 1])
        targets = [thing]
        del thing, ring
        chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, time.monotonic() + 60.0)
    finally:
        if enabled:
            gc.enable()

    assert stopped is False
    root = Root(RootKind.NATIVE, "one or more of the 600 objects of the group")
    assert chains == [[connectiongate.Chain(root, ("list",) * 20, grouped=True, more=580)]]


@pytest.mark.parametrize("turned", [False, True], ids=["the order of the collector", "that order turned"])
def test_the_choice_of_a_holder_does_not_follow_the_order_of_the_collector(
    monkeypatch: pytest.MonkeyPatch, turned: bool
) -> None:
    """Spec D4 and G3: two holders of the target are in one list. The chain goes through the holder whose printed
    text comes first, in whichever order the collector gives the two."""
    real = vars(connectiongate)["_referrers"]

    def referrers(*args: object) -> list[object] | None:
        found: list[object] | None = real(*args)
        return found[::-1] if turned and found is not None else found

    monkeypatch.setattr(connectiongate, "_referrers", referrers)
    thing = _Thing()
    alpha = _Alpha()
    alpha.held = thing
    beta = _Beta()
    beta.held = thing
    both = [beta, alpha]
    targets = [thing]
    del thing, alpha, beta

    chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, time.monotonic() + 30.0)

    module = _Thing.__module__
    assert len(both) == 2
    assert stopped is False
    [[chain]] = chains
    assert chain.root is not None
    assert chain.root.name.endswith(" (thread MainThread), local both")
    assert chain.links == (f"{module}._Thing", f"{module}._Alpha", "list")


def test_the_walk_holds_no_target_after_its_end() -> None:
    """The gate looks for objects that stay alive, so its walk must hold none after its end. A frame of the walk
    that a local of its own holds is a cycle: it keeps each object of the walk until the next collection. The
    collector is off here, because a collection frees a cycle."""

    def walk_once() -> weakref.ref[_Weak]:
        thing = _Weak()
        connectiongate.find_chains([thing], Path(__file__).parent, time.monotonic() + 30.0)
        return weakref.ref(thing)

    enabled = gc.isenabled()
    gc.disable()
    try:
        alive = walk_once()() is not None
    finally:
        if enabled:
            gc.enable()

    assert not alive


def test_a_target_that_holds_itself_is_its_own_root() -> None:
    """A walk can end at once: the one holder of the target is the target. Native code then holds the target, and
    the report says so with its type. The test adds one native reference, and removes it at its end."""
    thing = _Thing()
    thing.me = thing
    ctypes.pythonapi.Py_IncRef(ctypes.py_object(thing))
    targets = [thing]
    del thing
    try:
        chains, stopped = connectiongate.find_chains(targets, Path(__file__).parent, time.monotonic() + 30.0)
    finally:
        del targets[0].me
        ctypes.pythonapi.Py_DecRef(ctypes.py_object(targets[0]))

    assert stopped is False
    name = f"{_Thing.__module__}._Thing"
    assert chains == [[connectiongate.Chain(Root(RootKind.NATIVE, name), (name,))]]


def test_the_option_names_the_test_after_which_a_connection_was_alive(tmp_path: Path) -> None:
    """T13 (spec D5): the tool for a chain that names no test."""
    source = """\
import duckdb

KEPT = []


def test_a():
    KEPT.append(duckdb.connect())


def test_b():
    assert True
"""
    done = _inner(tmp_path, {"test_t13.py": source}, connectiongate.OPTION)

    assert done.code == 1, done.text
    assert done.seen == ["first alive after test_t13.py::test_a"]


def test_the_option_names_a_connection_that_is_alive_before_the_first_test(tmp_path: Path) -> None:
    """T24 (spec D5): the module makes the connection at its import, so no test made it. The scan before the first
    test sees it, and the report does not name the first test."""
    source = """\
import duckdb

KEPT = duckdb.connect()


def test_a():
    assert True


def test_b():
    assert True
"""
    done = _inner(tmp_path, {"test_t24.py": source}, connectiongate.OPTION)

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: module global test_t24.KEPT"]
    assert done.seen == ["alive before the first test"]


def test_the_option_names_a_connection_that_is_made_after_the_last_test(tmp_path: Path) -> None:
    """T25 (spec D5): a hook makes the connection after the last test, so no scan of the option saw it. Without
    its own line the report would say nothing on when the connection came."""
    done = _inner(tmp_path, {"test_t2.py": DROPS}, connectiongate.OPTION, conftest=AFTER_LAST_CONFTEST)

    assert done.code == 1, done.text
    assert done.marked("root:") == ["root: module global conftest.KEPT"]
    assert done.seen == ["not alive after the last test"]


def test_the_option_scans_before_the_first_test_and_after_each_test(tmp_path: Path) -> None:
    """P5: the scan before the first test, two tests, and the end of the session. T14 is the guard of the default:
    one scan."""
    source = """\
def test_a():
    assert True


def test_b():
    assert True
"""
    done = _inner(tmp_path, {"test_p5.py": source}, connectiongate.OPTION)

    assert done.code == 0, done.text
    assert "(scans: 4," in done.last


def test_an_error_of_the_scan_before_the_first_test_is_never_green(tmp_path: Path) -> None:
    """T18 with the option, the first scan (plan decision 2): the hook before the first test has the `except` of
    the gate. Without it pytest prints the error as its own internal error, with the message."""
    done = _inner(tmp_path, {"test_t2.py": DROPS}, connectiongate.OPTION, conftest=BROKEN_SCAN_CONFTEST)

    _assert_gate_error(done)
    assert not any("not evaluated" in line for line in done.lines), done.text


def test_an_error_of_the_scan_after_a_test_is_never_green(tmp_path: Path) -> None:
    """T18 with the option, a later scan (plan decision 2): the hook after each test has the `except` of the gate
    too. Without it pytest prints the error as its own internal error, with the message, and the gate says "not
    evaluated"."""
    done = _inner(tmp_path, {"test_t2.py": DROPS}, connectiongate.OPTION, conftest=BROKEN_SECOND_SCAN_CONFTEST)

    _assert_gate_error(done)
    assert not any("not evaluated" in line for line in done.lines), done.text


def test_an_error_of_the_scan_is_an_error_also_when_a_test_failed(tmp_path: Path) -> None:
    """Plan decision 2: spec D3 has no condition, so the error of the gate wins over a failed test."""
    source = """\
def test_fails():
    assert False
"""
    done = _inner(tmp_path, {"test_fails.py": source}, connectiongate.OPTION, conftest=BROKEN_SECOND_SCAN_CONFTEST)

    _assert_gate_error(done)
    assert not any("not evaluated" in line for line in done.lines), done.text


def test_the_first_dbt_start_inside_a_test_passes(tmp_path: Path) -> None:
    """T15 (spec R15, section 9 P3): `pathspec` keeps the error of an import that fails, in a module global. dbt
    imports `pathspec` inside a function, so the traceback of that error holds the stack of the first test that
    starts dbt, with each local of each frame. The gate imports `pathspec` before the first test.

    The dbt command is `--help`: it makes the same first import of dbt and reads no network. `--version` asks PyPI
    for the newest release, and the default tier reads no public network source (the `live` marker). The inner
    test fails on a socket event, so a later change of the command cannot bring the request back."""
    source = """\
import sys

import duckdb

from lakehouse.runs import dbt as runs_dbt

NETWORK = []


def _audit(event, args):
    if event in ("socket.getaddrinfo", "socket.connect"):
        NETWORK.append(event)


sys.addaudithook(_audit)


def test_the_first_dbt_start_of_the_process():
    conn = duckdb.connect()
    conn.execute("select 1")
    assert runs_dbt._invoke(["--help"]).success
    assert NETWORK == [], NETWORK
"""
    done = _inner(tmp_path, {"test_t15.py": source})

    assert done.code == 0, done.text
    assert done.last.startswith(OK)


def test_a_blocked_gate_is_a_usage_error(tmp_path: Path) -> None:
    """The gate has no switch (spec D7, A2). pytest can block a plugin by its name; a session that does so for the
    gate ends with a usage error, and not with a green result that the gate did not judge."""
    done = _inner(tmp_path, {"test_t2.py": DROPS}, "-p", f"no:{connectiongate.PLUGIN_NAME}")

    assert done.code == 4, done.text + done.errors
    assert "the live-connection gate has no switch" in done.errors


def test_the_suite_registers_the_gate(request: pytest.FixtureRequest) -> None:
    """T20: not an inner session. It fails when `tests/conftest.py` stops registering the gate (spec A1)."""
    assert request.config.pluginmanager.has_plugin(connectiongate.PLUGIN_NAME)
