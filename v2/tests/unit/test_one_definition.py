"""One definition for each small helper (telemetry spec section 20.4, O12): the time of now in UTC, "does the table
exist", the hex text of the ids of a span, the time of a span, and the length of a span.

Each of the four had a copy in each module that needed it: twelve clocks, eleven table checks in three SQL forms,
two id texts and two span times (one of them over a float, so the two gave another microsecond). A copy inside a
digested module stays in this cycle: a change there makes every match of its step compute again. The scan of this
file reads `src/lakehouse` and skips the digested modules by the lists of `compute/input_key.py`.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Final

import duckdb
import pytest
from opentelemetry.trace import SpanContext, TraceFlags
from sourcekit import docstring_nodes

import lakehouse
from lakehouse.catalog.tables import table_exists
from lakehouse.clock import utc_now
from lakehouse.compute.input_key import SPADL_CODE_MODULES, TRACKING_CODE_MODULES
from lakehouse.runs.dbt import project_dir
from lakehouse.telemetry import hex_ids, span_moment, span_nanoseconds

_SRC: Final = Path(lakehouse.__file__).resolve().parent
_DIGESTED: Final = frozenset((*TRACKING_CODE_MODULES, *SPADL_CODE_MODULES))
_NOW: Final = ("datetime.now(UTC)", "datetime.now(timezone.utc)")
# A condition on the name of a table: `table_name = ...`, or `list_contains(<a list>, table_name)`.
_TABLE_CONDITION: Final = re.compile(r"\btable_name\s*=|list_contains\([^()]*\btable_name\b")
_SPAN_TIME: Final = re.compile(r"fromtimestamp\([^\n]*(?:1e9|1_000_000_000)")
# The length of a span, with the rule of a time that the span does not have: `(span.end_time or 0) - ...`.
_SPAN_LENGTH: Final = re.compile(r"\bend_time or 0\b")


def _clocks(source: str) -> list[int]:
    """The line of each function of a source that gives the time of now in UTC and does nothing else. A `lambda`
    with that body is such a function."""
    found: list[int] = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Lambda) and ast.unparse(node.body) in _NOW:
            found.append(node.lineno)
        if not isinstance(node, ast.FunctionDef):
            continue
        body = [
            statement
            for statement in node.body
            if not (isinstance(statement, ast.Expr) and isinstance(statement.value, ast.Constant))  # its docstring
        ]
        if len(body) == 1 and isinstance(body[0], ast.Return) and body[0].value is not None:
            if ast.unparse(body[0].value) in _NOW:
                found.append(node.lineno)
    return found


def _texts(tree: ast.AST) -> Iterator[str]:
    """Each text of a source, as the parser reads it. Literals that stand side by side are one text. The fixed parts
    of an f-string are one text, with a `?` in the place of each value."""
    parts_of_f_strings: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            parts: list[str] = []
            for value in node.values:
                if isinstance(value, ast.Constant) and isinstance(value.value, str):
                    parts_of_f_strings.add(id(value))
                    parts.append(value.value)
                else:
                    parts.append("?")
            yield "".join(parts)
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in parts_of_f_strings:
            yield node.value


def _has_table_check(source: str) -> bool:
    """Whether a source holds a query that asks if the lake has a table, or each table of a list: one text that
    reads `duckdb_tables()` with a condition on the name of the table. The form of the query does not count
    (`count(*)` or `SELECT 1`, a parameter or a fixed name, one name or a list). A query that lists the tables has
    no such condition."""
    return any(
        "duckdb_tables()" in text and _TABLE_CONDITION.search(text) is not None for text in _texts(ast.parse(source))
    )


def _homes(sources: Iterator[tuple[str, str]]) -> dict[str, list[str]]:
    """For each of the five helpers: the files that hold a definition of it."""
    homes: dict[str, list[str]] = {"clock": [], "table check": [], "id text": [], "span time": [], "span length": []}
    for name, source in sources:
        if _clocks(source):
            homes["clock"].append(name)
        if _has_table_check(source):
            homes["table check"].append(name)
        if '"032x"' in source:
            homes["id text"].append(name)
        if _SPAN_TIME.search(source):
            homes["span time"].append(name)
        if _SPAN_LENGTH.search(source):
            homes["span length"].append(name)
    return homes


def _sources() -> Iterator[tuple[str, str]]:
    """Each module of `src/lakehouse` that is not digested, as (its path under the package, its source)."""
    for path in sorted(_SRC.rglob("*.py")):
        relative = path.relative_to(_SRC)
        module = ".".join(("lakehouse", *relative.with_suffix("").parts))
        if module not in _DIGESTED:
            yield relative.as_posix(), path.read_text(encoding="utf-8")


def test_a_helper_has_one_definition() -> None:
    assert _homes(_sources()) == {
        "clock": ["clock.py"],
        # `compute/input_key.py` holds the SQL text of the table check of the digested SPADL step
        # (`_table_present` of `compute/spadl_actions.py`), which this cycle leaves as it is (spec O12)
        "table check": ["catalog/tables.py", "compute/input_key.py"],
        "id text": ["telemetry.py"],
        # the one home (`telemetry.span_moment`) steps over whole microseconds. No module holds the other form, a
        # division of the nanoseconds by a billion.
        "span time": [],
        # the one home (`telemetry.span_nanoseconds`) takes the two times, so it does not name `end_time`. The card
        # rows and the per-run object each had the rule (self-audit A10).
        "span length": [],
    }


def test_the_scan_sees_a_copy_of_each_helper() -> None:
    """The scan on sources that are made for this test: a copy of each of the four, and code that is no copy."""
    copies = (
        "def _utc_now() -> datetime:\n"
        '    """The time of now."""\n'
        "    return datetime.now(UTC)\n"
        "def exists(conn, table):\n"
        "    return conn.execute(\n"
        "        \"SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'main' \"\n"
        '        "AND table_name = ?",\n'
        "        [table],\n"
        "    ).fetchone()\n"
        "def ids(context):\n"
        '    return format(context.trace_id, "032x")\n'
        "def moment(ns):\n"
        "    return datetime.fromtimestamp(ns / 1e9, UTC)\n"
        "def milliseconds(span):\n"
        "    return ((span.end_time or 0) - (span.start_time or 0)) // 1_000_000\n"
    )
    no_copy = (
        "def started(self) -> datetime:\n"
        "    stamp = datetime.now(UTC)\n"  # it does more than to give the time of now
        "    return stamp - self.age\n"
        "def modified(result):\n"
        "    return datetime.fromtimestamp(result.st_mtime, UTC)\n"  # the time of a file, not of a span
        # a list of the tables, and the columns of one table: neither text asks if a table exists. The condition on
        # the table name is in the text that reads `duckdb_columns()`, so the scan must read each text by itself.
        "def bronze(conn, comment):\n"
        "    return conn.execute(\n"
        "        \"SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND comment = ? \"\n"
        '        "ORDER BY table_name",\n'
        "        [comment],\n"
        "    )\n"
        "def columns(conn, table):\n"
        "    return conn.execute(\n"
        "        \"SELECT column_name FROM duckdb_columns() WHERE database_name = 'lake' AND table_name = ?\",\n"
        "        [table],\n"
        "    )\n"
    )
    assert _homes(iter([("copies.py", copies), ("no_copy.py", no_copy)])) == {
        "clock": ["copies.py"],
        "table check": ["copies.py"],
        "id text": ["copies.py"],
        "span time": ["copies.py"],
        "span length": ["copies.py"],
    }
    assert _clocks(copies) == [1]


def test_the_scan_sees_a_table_check_in_each_form() -> None:
    """The first scan looked for one form of the query, and two texts of the package asked in another form: the
    guard of the bronze writers (`SELECT 1` with a fixed name) and the limit check (a list of names). The scan reads
    the question now, not the form."""
    fixed_name = (
        "def has_matches(cursor):\n"
        "    return bool(\n"
        "        cursor.execute(\n"
        "            \"SELECT 1 FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'main' \"\n"
        "            \"AND table_name = 'ops_matches'\"\n"
        "        ).fetchall()\n"
        "    )\n"
    )
    a_list = (
        "SQL = (\n"
        "    \"SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'main' \"\n"
        '    "AND list_contains(?, table_name)"\n'
        ")\n"
    )
    f_string = (
        "def exists(conn, alias, table):\n"
        "    return conn.execute(\n"
        "        f\"SELECT count(*) FROM duckdb_tables() WHERE database_name = '{alias}' AND table_name = ?\",\n"
        "        [table],\n"
        "    ).fetchone()\n"
    )
    sources = [("fixed_name.py", fixed_name), ("a_list.py", a_list), ("f_string.py", f_string)]
    assert _homes(iter(sources))["table check"] == ["fixed_name.py", "a_list.py", "f_string.py"]


def test_the_scan_sees_a_clock_that_is_a_lambda() -> None:
    """The first scan looked for a named function. The review service had the clock as a `lambda`, which is the
    same definition in another form. A `lambda` that does more than to give the time of now is no copy."""
    source = (
        "class Service:\n"
        "    def __init__(self, clock=None):\n"
        "        self._clock = clock if clock is not None else (lambda: datetime.now(UTC))\n"
        "        self._later = lambda: datetime.now(UTC) + self.grace\n"
    )
    assert _clocks(source) == [3]


# --- the four helpers ---------------------------------------------------------------------------------------------


def test_the_clock_gives_the_time_of_now_with_the_zone_utc() -> None:
    before = datetime.now(UTC)
    now = utc_now()
    assert now.tzinfo is UTC
    assert before <= now <= datetime.now(UTC)


def test_a_table_exists_only_in_the_main_schema_of_the_lake() -> None:
    conn = duckdb.connect()
    try:
        conn.execute("ATTACH ':memory:' AS lake")
        assert table_exists(conn, "ops_runs") is False
        conn.execute("CREATE TABLE lake.main.ops_runs (run_id VARCHAR)")
        assert table_exists(conn, "ops_runs") is True
        assert table_exists(conn, "ops_run") is False  # the whole name, not a part of it
        conn.execute("CREATE SCHEMA lake.other")
        conn.execute("CREATE TABLE lake.other.ops_errors (run_id VARCHAR)")
        assert table_exists(conn, "ops_errors") is False  # a table of another schema is not a table of the lake
        conn.execute("CREATE TABLE main.ops_modules (run_id VARCHAR)")
        assert table_exists(conn, "ops_modules") is False  # nor is a table of another database
        cursor = conn.cursor()  # a caller can ask on a cursor of its own, to keep a result of the connection
        try:
            assert table_exists(cursor, "ops_runs") is True
        finally:
            cursor.close()
    finally:
        conn.close()


def test_the_helper_asks_for_each_table_of_a_list() -> None:
    """The limit check asks if the lake has all three card tables. It is the same question, so it has the same
    home. That one query asks for the whole list is held where it counts:
    `test_the_check_of_many_cards_asks_as_many_queries_as_the_check_of_one` (`test_run_limits.py`)."""
    conn = duckdb.connect()
    try:
        conn.execute("ATTACH ':memory:' AS lake")
        conn.execute("CREATE TABLE lake.main.ops_card_runs (run_id VARCHAR)")
        conn.execute("CREATE TABLE lake.main.ops_card_matches (run_id VARCHAR)")
        assert table_exists(conn, "ops_card_runs", "ops_card_matches") is True
        assert table_exists(conn, "ops_card_runs", "ops_card_matches", "ops_card_counts") is False  # one is missing
        assert table_exists(conn, "ops_card_runs", "ops_card_runs") is True  # a name two times is one table
        conn.execute("CREATE SCHEMA lake.other")
        conn.execute("CREATE TABLE lake.other.ops_card_counts (run_id VARCHAR)")
        assert table_exists(conn, "ops_card_runs", "ops_card_counts") is False  # another schema does not count
        with pytest.raises(ValueError, match="no table"):  # a call with no table is an error of the caller
            table_exists(conn)
    finally:
        conn.close()


def test_the_ids_of_a_span_are_hex_text_of_a_fixed_length() -> None:
    context = SpanContext(trace_id=0xABC, span_id=0x1F, is_remote=False, trace_flags=TraceFlags(TraceFlags.SAMPLED))
    assert hex_ids(context) == ("0" * 29 + "abc", "0" * 14 + "1f")
    largest = SpanContext(trace_id=2**128 - 1, span_id=2**64 - 1, is_remote=False)
    assert hex_ids(largest) == ("f" * 32, "f" * 16)


@pytest.mark.parametrize(
    ("nanoseconds", "moment"),
    [
        (0, datetime(1970, 1, 1, tzinfo=UTC)),
        (None, datetime(1970, 1, 1, tzinfo=UTC)),  # a span with no time: the start of the count, as before
        (1_764_000_000_000_000_000, datetime(1970, 1, 1, tzinfo=UTC) + timedelta(seconds=1_764_000_000)),
        # a float has 53 bits: `ns / 1e9` gives 123457 microseconds here. The whole-number step gives 123456.
        (1_764_000_000_123_456_789, datetime(2025, 11, 24, 16, 0, 0, 123456, tzinfo=UTC)),
        (1_764_000_000_999_999_999, datetime(2025, 11, 24, 16, 0, 0, 999999, tzinfo=UTC)),  # never the next second
    ],
)
def test_the_time_of_a_span_is_exact_to_the_microsecond(nanoseconds: int | None, moment: datetime) -> None:
    assert span_moment(nanoseconds) == moment
    assert span_moment(nanoseconds).tzinfo is UTC


def test_the_length_of_a_span_is_its_end_less_its_start() -> None:
    assert span_nanoseconds(1_000, 4_500) == 3_500
    # a time that the span does not have counts as 0, as each of the two readers of a span counted before
    assert span_nanoseconds(None, 4_500) == 4_500
    assert span_nanoseconds(None, None) == 0


# --- the visibility of a match has one home (telemetry spec O16) ------------------------------------------------------

_VISIT_RELATIONS: Final = ("ops_card_matches", "fct_workflow_matches")
_VISIBILITY: Final = re.compile(r"\bvisibility\b")


def _reads_of_the_copy(source: str) -> list[int]:
    """The line of each text of a Python source that names a relation of the match visits and the word `visibility`:
    a query that reads the copy of the visibility. A docstring is not a query."""
    tree = ast.parse(source)
    skip = docstring_nodes(tree)
    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and id(node) not in skip
        and any(relation in node.value for relation in _VISIT_RELATIONS)
        and _VISIBILITY.search(node.value)
    ]


def test_no_reader_decides_access_from_the_visibility_copy() -> None:
    """`ops_card_matches.visibility` is the value at the time of the visit, and no code updates it. A reader that
    decides who may see a row takes the visibility of the match from `ops_matches` (S1 keeps that one). So no query
    of the package reads the copy, and no dbt model reads it from the view that passes it on."""
    readers = [
        f"{path.relative_to(_SRC).as_posix()}: line {line}"
        for path in sorted(_SRC.rglob("*.py"))
        for line in _reads_of_the_copy(path.read_text(encoding="utf-8"))
    ]
    assert readers == []
    models = project_dir() / "models"
    assert (models / "gold" / "fct_workflow_matches.sql").is_file()
    for model in sorted(models.rglob("*.sql")):
        text = model.read_text(encoding="utf-8")
        reads_visits = "ref('fct_workflow_matches')" in text or "source('ops', 'ops_card_matches')" in text
        if reads_visits and model.name != "fct_workflow_matches.sql":
            assert not _VISIBILITY.search(text), f"{model.name} reads the visibility of a visit"


def test_the_scan_sees_a_query_that_reads_the_copy() -> None:
    reader = (
        "def visible(conn):\n"
        '    """ops_card_matches has a visibility column: these words of a docstring are no query."""\n'
        "    return conn.execute(\n"
        "        \"SELECT match_key FROM lake.main.fct_workflow_matches WHERE visibility = 'public'\"\n"
        "    ).fetchall()\n"
    )
    assert _reads_of_the_copy(reader) == [4]
    no_reader = (
        "def visible(conn):\n"
        '    visits = conn.execute("SELECT match_key, outcome FROM lake.main.fct_workflow_matches").fetchall()\n'
        "    allowed = conn.execute(\"SELECT match_key FROM lake.main.ops_matches WHERE visibility = 'public'\")\n"
        "    return visits, allowed\n"
    )
    assert _reads_of_the_copy(no_reader) == []
