"""v2 code does not reach the default connection of the `duckdb` module (spec 2026-12-28-v2-live-connection-gate
D12, ADR-022).

`duckdb.sql(...)`, `duckdb.execute(...)` and their neighbours use one connection that the module keeps for the
process, and `duckdb.connect(":default:")` gives that connection. The live-connection gate reads the objects of
the collector, and that connection is no such object, so the gate cannot see it (spec R16). This rule refuses the
ways to that connection that `_default_connection_uses` lists. So the code opens each connection with
`duckdb.connect`, not with the name of the default connection, and the gate sees each of those.

The rule reads names in the source. It does not follow objects, so it has limits on two sides.

It refuses more than it must: each lower-case name of the module but `connect`, also one that is no function
(`duckdb.typing`, `duckdb.apilevel`); and each name or attribute that has a name of the module (`duckdb`, or a name
that an import gives it), also when the object is another one. v2 has none of these. A use of one is a change of
this rule with its own test.

It does not see: a library that v2 calls and that uses the default connection; the module taken by a text
(`importlib.import_module("duckdb")`, `sys.modules["duckdb"]`, `__import__("duckdb")`, `getattr(holder, "duckdb")`);
a function of the module that a text names (`monkeypatch.setattr("duckdb.sql", ...)`); and the name of the default
connection when the code builds it from parts at run time.
"""

from __future__ import annotations

import ast
from collections.abc import Sequence
from pathlib import Path

from sourcekit import V2_ROOT

ALLOWED = "connect"
MODULE_AS_A_VALUE = "the module as a value"
# The name that `duckdb.connect` takes for the default connection, in lower case. It is in three parts here,
# because this file is in the scan too: as one text it would be a use.
DEFAULT_NAME = ":" + "default" + ":"


def _default_connection_uses(root: Path, parts: Sequence[str] = (".",)) -> list[str]:
    """`<file>:<line>: <use>` for each way to the default connection in the Python files under the folders `parts`
    of `root`. The paths are relative to `root`. "The module" is a name of `_module_names`, as a name (`duckdb`) or
    as an attribute (`holder.duckdb`), in each file: a file can take the module from another file.

    - `<the module>.<name>`, called or not, and an import of `<name>` from `duckdb`, also as `*`: `<use>` is the
      name. Each name that starts with a lower-case letter counts; `connect` is allowed, and so is each type
      (`DuckDBPyConnection`, the error types).
    - The module as a value (`d = duckdb`, `getattr(duckdb, name)`): each function is then one step away.
    - The text that is the name of the default connection, in each case of its letters (DuckDB reads it so) and in
      each file: another file can pass it to `connect`. `<use>` is the text as the file has it.
    """
    files = sorted(file for part in parts for file in (root / part).rglob("*.py"))
    trees = {file: list(ast.walk(ast.parse(file.read_text(encoding="utf-8"), filename=str(file)))) for file in files}
    names = _module_names(list(trees.values()))
    found: list[str] = []
    for file, nodes in trees.items():
        # The module as the left part of `<the module>.<name>` is no value of its own: the attribute is the use.
        owners = {id(node.value) for node in nodes if isinstance(node, ast.Attribute)}
        uses: list[tuple[int, str]] = []
        for node in nodes:
            if isinstance(node, ast.ImportFrom) and node.module == "duckdb" and node.level == 0:
                uses.extend((node.lineno, alias.name) for alias in node.names if _is_refused(alias.name))
            elif isinstance(node, (ast.Name, ast.Attribute)) and _is_module(node, names):
                if id(node) not in owners:
                    uses.append((node.lineno, MODULE_AS_A_VALUE))
            elif isinstance(node, ast.Attribute) and _is_module(node.value, names) and _is_refused(node.attr):
                uses.append((node.lineno, node.attr))
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.lower() == DEFAULT_NAME:
                uses.append((node.lineno, f'"{node.value}"'))
        name = file.relative_to(root).as_posix()
        found.extend(f"{name}:{line}: {used}" for line, used in sorted(uses))
    return found


def _module_names(files: Sequence[Sequence[ast.AST]]) -> set[str]:
    """Each name that the `duckdb` module has in the files: `duckdb`, each name that an `import duckdb as` gives it,
    and each name under which a file takes one of those names from another module. The names count in each file,
    because a file can take the module from another file, also with `*`."""
    names = {"duckdb"}
    while True:
        more = {bound for nodes in files for node in nodes for bound in _bound_to_duckdb(node, names)} - names
        if not more:
            return names
        names |= more


def _bound_to_duckdb(node: ast.AST, names: set[str]) -> list[str]:
    """The names that one import statement binds to the `duckdb` module, when `names` are names of the module."""
    if isinstance(node, ast.Import):
        # `import duckdb.typing` binds the package under its own name. With `as`, it binds the submodule.
        return [
            alias.asname or "duckdb"
            for alias in node.names
            if alias.name == "duckdb" or (alias.name.startswith("duckdb.") and alias.asname is None)
        ]
    if isinstance(node, ast.ImportFrom) and not (node.module == "duckdb" and node.level == 0):
        return [alias.asname or alias.name for alias in node.names if alias.name in names]
    return []


def _is_module(node: ast.AST, names: set[str]) -> bool:
    """True for a read of a name, or of an attribute, that has a name of the module."""
    if isinstance(node, ast.Name):
        return node.id in names and isinstance(node.ctx, ast.Load)
    return isinstance(node, ast.Attribute) and node.attr in names and isinstance(node.ctx, ast.Load)


def _is_refused(name: str) -> bool:
    """True for a name of the module that the rule refuses: each name that starts with a lower-case letter but
    `connect`, and `*`, which binds each of them. The rule goes by the name, so a lower-case name that is no
    function is refused too."""
    return name == "*" or (name[:1].islower() and name != ALLOWED)


def _write(folder: Path, name: str, source: str) -> None:
    (folder / name).write_text(source, encoding="utf-8")


def test_a_module_function_is_found(tmp_path: Path) -> None:
    """T22: the three forms that reach the default connection."""
    _write(tmp_path, "a.py", 'import duckdb\n\nduckdb.sql("select 1")\n')
    _write(tmp_path, "b.py", 'import duckdb as ddb\n\n\ndef run():\n    return ddb.execute("select 1")\n')
    _write(tmp_path, "c.py", "from duckdb import sql\n")

    assert _default_connection_uses(tmp_path) == ["a.py:3: sql", "b.py:5: execute", "c.py:1: sql"]


def test_an_import_of_each_name_is_found(tmp_path: Path) -> None:
    """`from duckdb import *` binds each function of the module, so a later bare `sql(...)` has no alias."""
    _write(tmp_path, "star.py", "from duckdb import *\n")

    assert _default_connection_uses(tmp_path) == ["star.py:1: *"]


def test_a_function_that_the_code_reads_and_does_not_call_is_found(tmp_path: Path) -> None:
    """T28: a function of the module under another name. The call of that name has no alias of the module."""
    _write(tmp_path, "read.py", 'import duckdb\n\nrun = duckdb.sql\nrun("select 1")\n')

    assert _default_connection_uses(tmp_path) == ["read.py:3: sql"]


def test_the_module_as_a_value_is_found(tmp_path: Path) -> None:
    """T28: the module object under another name, or as an argument. Each function of the module is then one step
    away, and that step has no alias of the module."""
    _write(tmp_path, "value.py", 'import duckdb\n\nd = duckdb\nd.sql("select 1")\nrun = getattr(duckdb, "sql")\n')

    assert _default_connection_uses(tmp_path) == [
        f"value.py:3: {MODULE_AS_A_VALUE}",
        f"value.py:5: {MODULE_AS_A_VALUE}",
    ]


def test_the_name_of_the_default_connection_is_found(tmp_path: Path) -> None:
    """T28: `duckdb.connect` gives the default connection for this name. The text counts in each file: another
    file can pass it to the call."""
    _write(tmp_path, "call.py", 'import duckdb\n\nduckdb.connect(":default:")\n')
    _write(tmp_path, "name.py", 'NAME = ":default:"\n')

    assert _default_connection_uses(tmp_path) == ['call.py:3: ":default:"', 'name.py:1: ":default:"']


def test_the_name_of_the_default_connection_counts_in_each_case(tmp_path: Path) -> None:
    """T29: DuckDB reads the name without regard to the case of its letters."""
    _write(tmp_path, "case.py", 'import duckdb\n\nduckdb.connect(":DEFAULT:")\nNAME = ":Default:"\n')

    assert _default_connection_uses(tmp_path) == ['case.py:3: ":DEFAULT:"', 'case.py:4: ":Default:"']


def test_the_module_through_another_module_is_found(tmp_path: Path) -> None:
    """T29: a file takes the module from a module of v2 that imported it, by a name, as an attribute, or with `*`.
    None of the three files has an `import duckdb` of its own."""
    _write(tmp_path, "holder.py", "import duckdb\n")
    _write(tmp_path, "named.py", 'from holder import duckdb\n\nduckdb.sql("select 1")\n')
    _write(tmp_path, "reached.py", 'import holder\n\nholder.duckdb.sql("select 1")\nd = holder.duckdb\n')
    _write(tmp_path, "starred.py", 'from holder import *\n\nduckdb.execute("select 1")\n')

    assert _default_connection_uses(tmp_path) == [
        "named.py:3: sql",
        "reached.py:3: sql",
        f"reached.py:4: {MODULE_AS_A_VALUE}",
        "starred.py:3: execute",
    ]


def test_another_name_of_the_module_counts_in_each_file(tmp_path: Path) -> None:
    """T29: one file gives the module another name, and other files take that name from it, also under a third
    name."""
    _write(tmp_path, "holder.py", "import duckdb as ddb\n")
    _write(tmp_path, "second.py", 'from holder import ddb\n\nddb.sql("select 1")\n')
    _write(tmp_path, "third.py", 'from holder import ddb as quack\n\nquack.execute("select 1")\n')
    _write(tmp_path, "fourth.py", 'import third\n\nthird.quack.sql("select 1")\n')

    assert _default_connection_uses(tmp_path) == ["fourth.py:3: sql", "second.py:3: sql", "third.py:3: execute"]


def test_the_rule_goes_by_the_name(tmp_path: Path) -> None:
    """The rule reads names, not objects, so it also refuses a lower-case name of the module that is no function.
    That costs nothing today (v2 uses none), and a use of one is then a change of this rule with its own test."""
    _write(tmp_path, "names.py", "import duckdb\n\nLEVEL = duckdb.apilevel\nTEXT = duckdb.typing.VARCHAR\n")

    assert _default_connection_uses(tmp_path) == ["names.py:3: apilevel", "names.py:4: typing"]


def test_connect_and_the_error_types_are_allowed(tmp_path: Path) -> None:
    source = """\
import duckdb
from duckdb import DuckDBPyConnection, connect

TEXT = "duckdb.sql("
HELP = "duckdb.connect(':default:') gives the default connection"
VERSION = duckdb.__version__
OPEN = duckdb.connect


def run(conn: DuckDBPyConnection, other: duckdb.DuckDBPyConnection) -> type:
    duckdb.connect().close()
    duckdb.connect(":memory:").close()
    connect().close()
    OPEN().close()
    conn.sql("select 1")
    other.sql("select 1")
    try:
        raise duckdb.IOException("x")
    except duckdb.IOException:
        return duckdb.DuckDBPyConnection
"""
    _write(tmp_path, "allowed.py", source)

    assert _default_connection_uses(tmp_path) == []


def test_v2_code_uses_no_function_of_the_duckdb_module() -> None:
    found = _default_connection_uses(V2_ROOT, ("src", "tests", "scripts"))

    hint = "open a connection with duckdb.connect(), not with the name of the default connection, and use it: "
    assert found == [], hint + ", ".join(found)
