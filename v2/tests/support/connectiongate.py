"""The live-connection gate of the test suite (spec 2026-12-28-v2-live-connection-gate, ADR-022).

The rule: when a v2 test session ends, no DuckDB connection object is alive in the pytest process. "Alive" means
that the collector still gives the object after a full collection. A cursor counts, and so does a closed connection
that something still references.

The gate is evaluated only when the exit status of the session is 0: a failed test keeps its frames alive through
its traceback, and that run is red already. With a live connection the gate sets the exit status to 1. An error
inside the gate is never a green result: it gives exit status 3.

`tests/conftest.py` registers the gate through `add_option` and `register`. The gate's own tests call the same two
functions in their inner sessions. The gate has no allowlist and no switch.
"""

from __future__ import annotations

import enum
import gc
import importlib
import os
import sys
import threading
import time
import types
import weakref
from collections.abc import Callable, Generator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, cast

import duckdb
import pytest

__all__ = [
    "MAX_CONNECTIONS",
    "MAX_GROUP",
    "MAX_LEVELS",
    "MAX_SECONDS",
    "OPTION",
    "PLUGIN_NAME",
    "SECTION",
    "Chain",
    "Root",
    "RootKind",
    "add_option",
    "describe",
    "find_chains",
    "live_connections",
    "register",
    "render",
]

PLUGIN_NAME: Final = "lakehouse-connection-gate"
OPTION: Final = "--trace-live-connections"
SECTION: Final = "live DuckDB connections"
MAX_CONNECTIONS: Final = 10  # connections with chains in the report
MAX_LEVELS: Final = 1000  # levels of one walk
MAX_SECONDS: Final = 60.0  # the walk and the report
MAX_GROUP: Final = 20  # objects of a group in the report

# The cost of one call of the collector grows with the count of its arguments: 0.5 s for 1,000 objects at 600,000
# tracked objects. So a wide level goes to the collector in parts, and the walk reads the clock between two parts.
_PART: Final = 500

_LINE: Final = "live-connection gate:"
_clock: Callable[[], float] = time.monotonic  # the clock of the walk; a test of the limit puts its own here
_DEST: Final = "trace_live_connections"
_FILE: Final = Path(__file__).name
# pytest keeps the exception of the last failing call in these names, for a debugger. An expected failure sets them
# in a session that passes, and they keep the frame of that test alive (spec D2).
_LAST_ERROR_NAMES: Final = ("last_exc", "last_value", "last_traceback", "last_type")
_HINT: Final = (
    'A chain that ends "held from native code" names no test. To find the test, run the smallest selection that still',
    f"fails with {OPTION}. That mode scans after each test: about 0.2 to 0.6 s for each test at tier",
    "size, so 12 to 35 minutes more for a full default tier.",
)


def add_option(parser: pytest.Parser) -> None:
    """Add the option of the opt-in mode (spec D5)."""
    parser.addoption(
        OPTION,
        action="store_true",
        default=False,
        dest=_DEST,
        help="scan for live DuckDB connections before the first test and after each test, and report where each "
        "connection was alive for the first time (slow: one scan for each test)",
    )


def register(config: pytest.Config) -> None:
    """Register the gate in this session (spec D6). pytest can block a plugin by its name. The gate has no switch
    (spec D7), so a session that blocks it ends with a usage error."""
    # `pathspec` keeps the error of an optional import that fails, in a module global (spec R15). dbt-core brings
    # `pathspec` and imports it inside a function. So without this line the traceback of that error holds the stack
    # of the first test that starts dbt, with each local of each frame, to the end of the session. Imported here,
    # the stack of the error is the start of the session, which holds no connection (spec section 9, P3).
    importlib.import_module("pathspec")
    if config.pluginmanager.register(_Gate(config), PLUGIN_NAME) is None:
        raise pytest.UsageError(f"the live-connection gate has no switch: remove '-p no:{PLUGIN_NAME}' (ADR-022)")


def live_connections() -> list[object]:
    """Each DuckDB connection object that is alive after a full collection (spec D1, D3). The test is on
    `type(obj)`: `isinstance` reads `__class__`, so a dead proxy raises there and a mock counts (spec R16).

    `gc.freeze()` takes each object out of the generations of the collector, which then gives neither a frozen
    object nor what refers to one. So the scan ends a freeze first; the walk of the report runs after it."""
    gc.unfreeze()
    gc.collect()
    return [obj for obj in gc.get_objects() if issubclass(type(obj), duckdb.DuckDBPyConnection)]


class RootKind(enum.IntEnum):
    """The kinds of a root, in the order of the report (spec D4)."""

    MODULE_GLOBAL = 1
    CLASS_ATTRIBUTE = 2
    RUNNING_FRAME = 3
    NATIVE = 4


# The lines of the opt-in mode (spec D5): where the scans of the mode saw a connection for the first time.
_BEFORE_FIRST: Final = "alive before the first test"
_AFTER_TEST: Final = "first alive after "  # and the node id of the test
_AFTER_LAST: Final = "not alive after the last test"

# The line of a connection whose walk stopped at a limit before a root (spec D4), before the objects that it found.
_SO_FAR: Final = "no root before the limit; found so far:"

_KIND_WORDS: Final = {
    RootKind.MODULE_GLOBAL: "module global ",
    RootKind.CLASS_ATTRIBUTE: "class attribute ",
    RootKind.RUNNING_FRAME: "running frame ",
    RootKind.NATIVE: "held from native code, ",
}


@dataclass(frozen=True, order=True)
class Root:
    kind: RootKind
    name: str  # the text after "root: <kind words> " in the section


@dataclass(frozen=True)
class Chain:
    root: Root | None  # None: the walk stopped at a limit before a root, and `links` are what it has found
    links: tuple[str, ...]  # from the connection to the root, each made by describe()
    grouped: bool = False  # True: `links` are the objects of a group, not a chain
    more: int = 0  # the objects of a group that `links` leaves out


def _text(value: object, default: str = "?") -> str:
    """`value` when it is a plain text, and `default` for each other object. The report prints names only: a name
    that is no text could print a value (spec A6)."""
    return value if type(value) is str else default


def _type_name(kind: type) -> str:
    """`<module>.<qualname>` of a type, and the bare name for a builtin type."""
    module = _text(getattr(kind, "__module__", None))
    name = _text(getattr(kind, "__qualname__", None))
    return name if module == "builtins" else f"{module}.{name}"


def _path(filename: str, rootpath: Path) -> str:
    """A path under `rootpath` relative to it, and each other path in full. Forward slashes in each case."""
    try:
        return Path(filename).relative_to(rootpath).as_posix()
    except ValueError:
        return filename.replace("\\", "/")


def _frame_place(frame: types.FrameType, rootpath: Path) -> str:
    code = frame.f_code
    return f"{_path(code.co_filename, rootpath)}:{frame.f_lineno} {code.co_name}"


def describe(obj: object, rootpath: Path) -> str:
    """The printed name of one object of a chain: its kind and its name, never a `repr`, a value or a message
    (spec A6). Each test is on `type(obj)` (spec R16)."""
    kind = type(obj)
    if kind is types.FrameType:
        return f"frame {_frame_place(cast('types.FrameType', obj), rootpath)}"
    if issubclass(kind, pytest.Item):
        return f"test {_text(getattr(obj, 'nodeid', None))}"
    if kind is types.FunctionType:
        return f"function {_text(getattr(obj, '__module__', None))}.{_text(getattr(obj, '__qualname__', None))}"
    if issubclass(kind, type):
        return f"class {_type_name(cast('type', obj))}"
    if issubclass(kind, types.ModuleType):
        return f"module {_text(_own(obj, '__name__'))}"
    return _type_name(kind)


def _own(obj: object, name: str) -> object:
    """The attribute `name` of `obj` without the attribute hooks of its type: a lazy module loads itself on each
    other read. `None` when the object has no such attribute."""
    try:
        return object.__getattribute__(obj, name)
    except AttributeError:
        return None


def _links(chain: Sequence[object], rootpath: Path) -> tuple[str, ...]:
    """The printed links of a chain of objects. Two or more frames in a row, each the caller of the next, print as
    one link: the first frame, the last frame and the count (spec D4)."""
    links: list[str] = []
    start = 0
    while start < len(chain):
        end = start + 1
        while end < len(chain) and _is_caller(chain[end - 1], chain[end]):
            end += 1
        if end - start >= 2:
            first = _frame_place(cast("types.FrameType", chain[start]), rootpath)
            last = _frame_place(cast("types.FrameType", chain[end - 1]), rootpath)
            links.append(f"{end - start} frames from {first} to {last}")
        else:
            links.append(describe(chain[start], rootpath))
        start = end
    return tuple(links)


def _is_caller(caller: object, frame: object) -> bool:
    """True when both are frames and `caller` called `frame`: a frame that ended holds its caller."""
    return type(caller) is types.FrameType and type(frame) is types.FrameType and frame.f_back is caller


def _is_dict(obj: object) -> bool:
    """True for a plain dictionary. The test is on `type(obj)` (spec R16), and it is a function so that the type
    checker keeps the type of `obj`: a narrowed dictionary has unknown key and value types."""
    return type(obj) is dict


def _namespaces(keep: list[object]) -> tuple[dict[int, str], dict[int, str]]:
    """Step 1 of the walk, the names: the id of the dictionary of each module and of each class, with the printed
    name of its owner. `keep` holds each dictionary, so its id stays valid during the walk."""
    modules: dict[int, str] = {}
    for name, module in sorted(sys.modules.items(), key=lambda item: item[0]):
        space = _own(module, "__dict__")
        if _is_dict(space):
            keep.append(space)
            modules.setdefault(id(space), name)
    classes: dict[int, str] = {}
    for obj in gc.get_objects():
        if issubclass(type(obj), type):
            # The `__dict__` of a class is a read-only view. The collector gives the dictionary under it.
            for space in gc.get_referents(vars(obj)):
                if _is_dict(space):
                    keep.append(space)
                    classes.setdefault(id(space), _type_name(cast("type", obj)))
    return modules, classes


def _running(rootpath: Path, modules: Mapping[int, str], own: set[int], keep: list[object]) -> dict[int, list[str]]:
    """Step 1 of the walk, the frames that run: the id of each local value, with the printed name of each root that
    it is. The collector does not give the locals of a frame that runs (spec R9), so the gate reads the frames of
    each thread. A read of the locals makes a dictionary that holds each value; that dictionary is the gate's own
    object, so it goes to `own` and to `keep`. The frames of this module are no holders."""
    here = os.path.normcase(__file__)
    threads = {thread.ident: thread.name for thread in threading.enumerate()}
    found: dict[int, list[str]] = {}
    # The standard library documents this function; its name has the underscore of an implementation detail.
    tops = sys._current_frames()  # pyright: ignore[reportPrivateUsage]
    # One of the top frames is the frame of this call. A local of this function that still holds it at the return
    # makes a cycle, which keeps each object of the walk alive until the next collection. So the loop takes each
    # frame out of `tops`, and `frame` ends as `None`.
    for ident in list(tops):
        thread = _text(threads.get(ident), str(ident))
        frame: types.FrameType | None = tops.pop(ident)
        while frame is not None:
            if os.path.normcase(frame.f_code.co_filename) != here:
                space = frame.f_locals
                # The locals of the code of a module are the globals of that module: the names of step 1 have them.
                if id(space) not in modules:
                    keep.append(space)
                    own.add(id(space))
                    place = _frame_place(frame, rootpath)
                    for name, value in list(space.items()):
                        found.setdefault(id(value), []).append(f"{place} (thread {thread}), local {_text(name)}")
            frame = frame.f_back
    return found


@dataclass
class _Target:
    """The walk of one target. It holds ids only: a container of objects would be a holder of its own."""

    level: list[int]  # the objects of the level that the walk is at
    seen: set[int]
    via: dict[int, int]  # an object -> the object of the level before it that it holds
    above: list[list[int]]  # each level above the target, in the order of the walk
    chains: list[Chain] | None = None  # set when the walk of this target has ended


def find_chains(targets: Sequence[object], rootpath: Path, deadline: float) -> tuple[list[list[Chain]], bool]:
    """For each target in order: its chains to each root of its first level that has one, sorted by the root. The
    flag is true when the walk stopped at a limit. `deadline` is a value of `time.monotonic()`. The sequence
    `targets` is taken as a container of the caller, so it is no holder."""
    return _walk(targets, rootpath, deadline, {id(targets)})


def _walk(targets: Sequence[object], rootpath: Path, deadline: float, own: set[int]) -> tuple[list[list[Chain]], bool]:
    """The walk from each target to its roots, level by level, for all targets together: the collector takes the
    level of each target in one call, and a level above `_PART` objects in parts (spec D4, R18). `own` has the id
    of each container of the gate that holds a target: the collector gives those as referrers too."""
    keep: list[object] = []
    modules, classes = _namespaces(keep)
    running = _running(rootpath, modules, own, keep)
    kept: dict[int, object] = {id(target): target for target in targets}  # each object of the walk, by its id
    own.update((id(keep), id(kept)))
    texts: dict[int, str] = {}

    def text(ident: int) -> str:
        if ident not in texts:
            texts[ident] = describe(kept[ident], rootpath)
        return texts[ident]

    walks = [_Target(level=[id(target)], seen={id(target)}, via={}, above=[]) for target in targets]
    stopped = False
    for _ in range(MAX_LEVELS):
        active = [walk for walk in walks if walk.chains is None]
        if not active:
            break
        if _clock() >= deadline:
            stopped = True
            break
        wanted = {ident for walk in active for ident in walk.level}
        referrers = _referrers(kept, wanted, own, deadline)
        if referrers is None:
            stopped = True
            break
        holders, roots = _level(kept, wanted, referrers, modules, classes, running)
        del referrers
        for walk in active:
            walk.level.sort(key=text)  # the choice of a holder does not follow the order of the collector
            found = sorted(
                (root, _links(_chain(kept, walk.via, ident), rootpath)) for ident in walk.level for root in roots[ident]
            )
            if found:
                walk.chains = [Chain(root, links) for root, links in found]
                continue
            following: list[int] = []
            for ident in walk.level:
                for holder in holders[ident]:
                    if holder not in walk.seen:
                        walk.seen.add(holder)
                        walk.via[holder] = ident
                        following.append(holder)
            if not following:
                walk.chains = [_group(walk, text)] if walk.above else [_alone(kept[walk.level[0]], rootpath)]
                continue
            walk.above.append(following)
            walk.level = following
    else:
        stopped = any(walk.chains is None for walk in walks)
    return [_so_far(walk, text) if walk.chains is None else walk.chains for walk in walks], stopped


def _referrers(kept: dict[int, object], wanted: set[int], own: set[int], deadline: float) -> list[object] | None:
    """Each object that refers to one of the objects `wanted`, once, without the gate's own objects. `None` when
    the deadline passes between two parts of a wide level."""
    idents = list(wanted)
    found: dict[int, object] = {}
    own.add(id(found))  # an object of the level can refer to another one: `found` then holds an object of the level
    try:
        for start in range(0, len(idents), _PART):
            if start and _clock() >= deadline:
                return None
            objects = [kept[ident] for ident in idents[start : start + _PART]]
            own.add(id(objects))  # this list holds each object too, and the collector gives it
            try:
                for referrer in gc.get_referrers(*objects):
                    if id(referrer) not in own:
                        found.setdefault(id(referrer), referrer)
            finally:
                own.discard(id(objects))
            del objects
    finally:
        own.discard(id(found))
    return list(found.values())


def _level(
    kept: dict[int, object],
    wanted: set[int],
    referrers: Sequence[object],
    modules: Mapping[int, str],
    classes: Mapping[int, str],
    running: Mapping[int, list[str]],
) -> tuple[dict[int, list[int]], dict[int, list[Root]]]:
    """One level: for each of the objects `wanted`, its holders among `referrers` and the roots that it is. A new
    holder goes to `kept`. A dictionary of a module or of a class is the end of a chain, so it is no holder (spec
    D4: the root is the object that the name refers to)."""
    holders: dict[int, list[int]] = {ident: [] for ident in wanted}
    roots: dict[int, list[Root]] = {ident: [] for ident in wanted}
    for referrer in referrers:
        ident = id(referrer)
        owner = modules.get(ident)
        kind = RootKind.MODULE_GLOBAL
        if owner is None:
            owner = classes.get(ident)
            kind = RootKind.CLASS_ATTRIBUTE
        if owner is not None:
            for name, value in list(cast("dict[object, object]", referrer).items()):
                if id(value) in wanted:
                    roots[id(value)].append(Root(kind, f"{owner}.{_text(name)}"))
            continue
        held = {id(referent) for referent in gc.get_referents(referrer)} & wanted
        if held:
            kept.setdefault(ident, referrer)
            for one in held:
                holders[one].append(ident)
    for ident in wanted:
        roots[ident].extend(Root(RootKind.RUNNING_FRAME, name) for name in running.get(ident, ()))
        if not roots[ident] and not holders[ident]:
            roots[ident].append(Root(RootKind.NATIVE, _type_name(type(kept[ident]))))
    return holders, roots


def _chain(kept: Mapping[int, object], via: Mapping[int, int], ident: int) -> list[object]:
    """The objects from the target to the object `ident`."""
    idents = [ident]
    while idents[-1] in via:
        idents.append(via[idents[-1]])
    return [kept[one] for one in reversed(idents)]


def _alone(target: object, rootpath: Path) -> Chain:
    """The one holder of a target is the target: native code holds the target itself."""
    return Chain(Root(RootKind.NATIVE, _type_name(type(target))), _links([target], rootpath))


def _group(walk: _Target, text: Callable[[int], str]) -> Chain:
    """The walk of a target ended with no root: each holder of its last level is an object that the walk has seen.
    So the objects above the target are a group that no other object holds. After the full collection such a group
    lives only when something that the collector does not give holds one or more of its objects. The walk does not
    know which, so the report names the group (spec D4)."""
    shown, count = _above(walk, text)
    root = Root(RootKind.NATIVE, f"one or more of the {count} objects of the group")
    return Chain(root, shown, grouped=True, more=count - len(shown))


def _so_far(walk: _Target, text: Callable[[int], str]) -> list[Chain]:
    """The walk of a target stopped at a limit before a root (spec D4: "it writes what it has"): the objects that
    it has found above the target, with no root. Nothing when it has found none."""
    shown, count = _above(walk, text)
    return [Chain(None, shown, grouped=True, more=count - len(shown))] if count else []


def _above(walk: _Target, text: Callable[[int], str]) -> tuple[tuple[str, ...], int]:
    """The first `MAX_GROUP` objects above a target, and the count of all of them: the nearest level first, and
    each level in the order of its printed text. A level after the last one that prints is not read."""
    shown: list[str] = []
    for level in walk.above:
        if len(shown) >= MAX_GROUP:
            break
        shown.extend(sorted(text(ident) for ident in level))
    return tuple(shown[:MAX_GROUP]), sum(len(level) for level in walk.above)


def render(connections: Sequence[object], rootpath: Path, first_seen: Mapping[object, str] | None) -> list[str]:
    """The lines of the section (spec D4): the count, the chains of the first `MAX_CONNECTIONS` connections, and
    the hint for the opt-in mode. `connections` is taken as a container of the caller, so it is no holder.
    `first_seen` is the map of the opt-in mode, from a connection to its line, and `None` without the option. A
    connection that the map does not have was made after the last scan of the mode (spec D5)."""
    count = len(connections)
    shown = connections[:MAX_CONNECTIONS]
    chains, stopped = _walk(shown, rootpath, _clock() + MAX_SECONDS, {id(shown), id(connections)})
    lines = [f"{count} live DuckDB connections"]
    for number, found in enumerate(chains, start=1):
        connection = shown[number - 1]
        lines.append(f"connection {number} of {count}: {_type_name(type(connection))}")
        for chain in found:
            more = f" and {chain.more} more" if chain.more else ""
            if chain.root is None:
                lines.append(f"  {_SO_FAR} {', '.join(chain.links)}{more}")
                continue
            lines.append(f"  root: {_KIND_WORDS[chain.root.kind]}{chain.root.name}")
            if chain.grouped:
                lines.append(f"  group: {', '.join(chain.links)}{more}")
            else:
                lines.append(f"  chain: {' <- '.join(chain.links)}")
        if first_seen is not None:
            lines.append(f"  {first_seen.get(connection, _AFTER_LAST)}")
    if count > len(shown):
        lines.append(f"and {count - len(shown)} more live connections")
    if stopped:
        lines.append(f"the walk stopped at its limit ({MAX_LEVELS} levels, {MAX_SECONDS:.0f} s)")
    lines.extend(_HINT)
    return lines


def _place(error: BaseException) -> str:
    """Where an error of the gate was raised: the innermost frame of its traceback that is in this module, with
    the bare name of the file. No message and no value (spec A6; plan decision 1)."""
    here = os.path.normcase(__file__)
    place = f"{_FILE}:0 unknown"
    step = error.__traceback__
    while step is not None:
        code = step.tb_frame.f_code
        if os.path.normcase(code.co_filename) == here:
            place = f"{_FILE}:{step.tb_lineno} {code.co_name}"
        step = step.tb_next
    return place


class _Gate:
    """The hooks of the gate, and what one session has found."""

    def __init__(self, config: pytest.Config) -> None:
        self._config = config
        self._trace = bool(config.getoption(_DEST))
        # The opt-in mode (spec D5): a connection -> the line that says where a scan saw it for the first time. The
        # map is weak, so it holds no connection.
        self._first_seen: weakref.WeakKeyDictionary[object, str] = weakref.WeakKeyDictionary()
        # The first error of the gate: the name of its type and its place. The error itself is not kept: its
        # traceback holds the frames of the scan, and with them each connection that the scan found.
        self._error: tuple[str, str] | None = None
        self._scans = 0
        self._seconds = 0.0
        self._lines: list[str] = []  # the gate's line, after an error with the place line before it
        self._section: list[str] = []

    @pytest.hookimpl(trylast=True)
    def pytest_sessionfinish(self, session: pytest.Session) -> None:
        """The work of the gate, after the other implementations of this hook: each fixture is torn down then
        (spec D2). The terminal-summary hook only writes what this hook made, so this one `except` covers the
        report too (plan decision 2)."""
        if self._error is None:
            try:
                self._lines, self._section = self._evaluate(session)
            except Exception as error:  # noqa: BLE001 - an error inside the gate is never a green result (spec D3)
                self._error = (type(error).__name__, _place(error))
        if self._error is not None:
            # Spec D3 has no condition: the error of the gate is the result, also when a test failed.
            kind, place = self._error
            session.exitstatus = pytest.ExitCode.INTERNAL_ERROR
            self._section = []
            self._lines = [
                f"{_LINE} error at {place}",
                f"{_LINE} ERROR, {kind}, exit status {int(pytest.ExitCode.INTERNAL_ERROR)}",
            ]

    @pytest.hookimpl(specname="pytest_sessionfinish", wrapper=True, tryfirst=True)
    def pytest_sessionfinish_line(self) -> Generator[None]:
        """Print the gate's line after the last line of pytest: this wrapper is the outermost one, and the count
        line of pytest comes from a wrapper inside it (spec D4, R17)."""
        result = yield
        reporter = cast("pytest.TerminalReporter | None", self._config.pluginmanager.get_plugin("terminalreporter"))
        for line in self._lines:
            if reporter is None:
                sys.stdout.write(f"{line}\n")
            else:
                reporter.write_line(line)
        return result

    @pytest.hookimpl(trylast=True)
    def pytest_collection_finish(self) -> None:
        """The first scan of the opt-in mode, before the first test (spec D5): a connection that is alive here was
        made at the collection or before it, so no test made it."""
        self._note(_BEFORE_FIRST)

    def pytest_runtest_logfinish(self, nodeid: str) -> None:
        """The scan of the opt-in mode after the teardown of each test (spec D5)."""
        self._note(f"{_AFTER_TEST}{nodeid}")

    def _note(self, line: str) -> None:
        """One scan of the opt-in mode: each connection that it sees for the first time gets `line`. An error here
        is an error of the gate (spec D3; plan decision 2): the gate keeps the first one, and the scans of the
        option stop."""
        if not self._trace or self._error is not None:
            return
        try:
            for connection in self._scan():
                self._first_seen.setdefault(connection, line)
        except Exception as error:  # noqa: BLE001 - pytest would print the message as its own internal error
            self._error = (type(error).__name__, _place(error))

    def pytest_terminal_summary(self, terminalreporter: pytest.TerminalReporter) -> None:
        if not self._section:
            return
        terminalreporter.section(SECTION, sep="=", red=True, bold=True)
        for line in self._section:
            terminalreporter.line(line)

    def _evaluate(self, session: pytest.Session) -> tuple[list[str], list[str]]:
        """The gate's line and the lines of its section."""
        status = int(session.exitstatus)
        if status != pytest.ExitCode.OK:
            return [f"{_LINE} not evaluated, exit status {status}"], []
        connections = self._scan()
        count = len(connections)
        if not count:
            return [f"{_LINE} ok, 0 live DuckDB connections (scans: {self._scans}, {self._seconds:.1f} s)"], []
        session.exitstatus = pytest.ExitCode.TESTS_FAILED
        failed = f"{_LINE} FAILED, {count} live DuckDB connections, exit status {int(pytest.ExitCode.TESTS_FAILED)}"
        return [failed], render(connections, self._config.rootpath, self._first_seen if self._trace else None)

    def _scan(self) -> list[object]:
        started = time.perf_counter()
        for name in _LAST_ERROR_NAMES:
            if hasattr(sys, name):
                delattr(sys, name)
        found = live_connections()
        self._scans += 1
        self._seconds += time.perf_counter() - started
        return found
