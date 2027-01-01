"""The bundle of a match: the input of a job as Parquet bytes, and the lake that a job makes from them (delegation
spec D7).

A bundle has two parts.

- The stored part of a match holds its rows of each base table under the stored reads (`STORED_READS`), cut by the
  proven rule of spec R14. Its address comes from the content and from the columns of the tables, never from the
  code. So a change of a calculation causes no new upload (goal G9), and the two steps of a run give one address for
  one match.
- The run part of a fan-out holds the view definitions, each table with no match column, the `ops_matches` rows of
  its matches, and the tables of the step's reads that the stored part does not hold (the actions of
  `line_breaking`). These change between two runs, and they are small.

The table list comes from the view definitions of the lake (`view_closure`). No list of tables is typed here, and a
name that is no table and no view stops the closure: the bundle does not guess.

This module also holds the reader of its own format (`read_part`, `unit_files`, `load_lake`), so the writer and the
reader of a file cannot disagree. The bytes are made in memory (spec U6, plan decision 12). The files hold names of
persons and native ids.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any, Final, cast

import duckdb
import pyarrow as pa

from lakehouse.bronze.arrow import read_parquet_bytes, write_parquet_bytes
from lakehouse.compute import input_key as ik
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.hashing import checked_bytes

if TYPE_CHECKING:
    from lakehouse.compute.reads import InputRead
    from lakehouse.delegate.plan import MatchPlan
    from lakehouse.delegate.ports import StoredObject
    from lakehouse.delegate.steps import StepEntry

__all__ = [
    "LAYOUT_NUMBER",
    "MANIFEST_NAME",
    "STORED_READS",
    "VIEWS_NAME",
    "Closure",
    "FileEntry",
    "load_lake",
    "manifest_bytes",
    "match_files",
    "period_tables",
    "query_table",
    "read_manifest",
    "read_part",
    "read_views",
    "run_part",
    "staged",
    "stored_address",
    "stored_addresses",
    "stored_columns",
    "stored_hashes",
    "stored_part",
    "table_bytes",
    "unit_files",
    "view_closure",
]

#: The number of the file layout. It is a part of the stored address, so a release with another layout reads no
#: stored part of this one.
LAYOUT_NUMBER: Final = 1
#: The manifest of a part: uploaded last, so a part with a manifest is complete.
MANIFEST_NAME: Final = "manifest.json"
#: The view definitions of a fan-out, in the run part.
VIEWS_NAME: Final = "views.json"
#: The reads whose view closure gives the tables of the stored part, and whose hashes give its address.
STORED_READS: Final[tuple[InputRead, ...]] = (*FRAME_INPUT_READS, ik.HOME_TEAM_READ)

_TABLES_SQL: Final = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'main'"
_VIEWS_SQL: Final = (
    "SELECT view_name, sql FROM duckdb_views() WHERE database_name = 'lake' AND schema_name = 'main' AND NOT internal"
)
#: The visibility read of the loop uses this table (`base.MATCH_VISIBILITY_SQL`, spec R35). No view names it.
_OPS_MATCHES: Final = "ops_matches"
#: The two match columns of spec R14, in the order of the rule.
_CANONICAL: Final = "canonical_match_key"
_RECORD: Final = "match_key"
#: The period column of a tracking table of bronze, and that of a table of the run part (the actions).
_TRACKING_PERIOD: Final = "period"
_RUN_PERIOD: Final = "period_id"
#: The folder of the files of one match in a run part.
_MATCHES: Final = "matches/"
#: The name under which the loader gives DuckDB the rows of one table.
_INCOMING: Final = "bundle_incoming"

_NAME: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
#: A relation of the lake in the text of a declared read.
_RELATION: Final = re.compile(r"\blake\.main\.([A-Za-z_][A-Za-z0-9_]*)")
#: A relation of the lake in the text of a view, as DuckDB prints it: `main.<name>` or `main."<name>"`.
_REFERENCE: Final = re.compile(r'(?:\bmain|"main")\.(?:"([^"]+)"|([A-Za-z_][A-Za-z0-9_]*))')
_VIEW_HEAD: Final = re.compile(r"CREATE VIEW ([A-Za-z_][A-Za-z0-9_]*) AS ")
_FILE_PATH: Final = re.compile(r"(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]+\.(?:parquet|json)")

Columns = tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class Closure:
    """What a set of reads needs from the lake: its views, its base tables, and the columns of each table."""

    views: tuple[tuple[str, str], ...]  # (name, definition), in creation order
    tables: tuple[str, ...]  # base tables, sorted
    columns: Mapping[str, Columns]  # table -> (column, type), in the order of the table


@dataclass(frozen=True)
class FileEntry:
    """One file of a part, as its manifest names it."""

    path: str  # under the prefix of its part
    table: str  # the table that the rows belong to; "" for a file that is no table (the view definitions)
    period: int | None  # the period of the rows of a period file; None for its null file and for every other file
    by_period: bool  # a period file: a period unit loads the file of its period and no other file of the table
    rows: int
    size: int
    sha256: str


# --- the closure ---------------------------------------------------------------------------------------------------


def _view(conn: duckdb.DuckDBPyConnection, name: str, text: str) -> str:
    """`text` when it is one statement of the form `CREATE VIEW <name> AS ...`, as DuckDB prints the definition of a
    view of the lake; else an error. The closure refuses another form, so a job never gets one, and the lake of a
    job runs no other text."""
    head = _VIEW_HEAD.match(text)
    if head is None or head.group(1) != name or len(conn.extract_statements(text)) != 1:
        raise ValueError(f"the definition of the view {name!r} is not one statement `CREATE VIEW {name} AS ...`")
    return text


def view_closure(conn: duckdb.DuckDBPyConnection, reads: Sequence[InputRead]) -> Closure:
    """The views and the base tables of the lake that `reads` use, from the view definitions of the lake.

    The views are in creation order: a view comes after each view that its definition names. A name that is no
    table and no view of the lake raises. So does a name that is not a plain identifier, and a view whose definition
    is not of the form that the lake of a job runs (`load_lake`)."""
    tables = {str(row[0]) for row in conn.execute(_TABLES_SQL).fetchall()}
    views = {str(row[0]): str(row[1]) for row in conn.execute(_VIEWS_SQL).fetchall()}
    order: list[str] = []
    base: set[str] = set()
    seen: set[str] = set()

    def visit(name: str, parent: str) -> None:
        if name in seen:
            return
        seen.add(name)
        if not _NAME.fullmatch(name):
            raise ValueError(f"{parent} names main.{name!r}, which is not a plain name: it cannot be in a bundle")
        if name in views:
            for found in _REFERENCE.finditer(_view(conn, name, views[name])):
                visit(found.group(1) or found.group(2), f"the view {name}")
            order.append(name)
        elif name in tables:
            base.add(name)
        else:
            raise ValueError(f"{parent} names main.{name}, which is no table and no view of the lake")

    for read in reads:
        named = _RELATION.findall(read.sql)
        if not named:
            raise ValueError(f"the read {read.name} names no relation of the lake")
        for name in named:
            visit(name, f"the read {read.name}")
    ordered = tuple(sorted(base))
    return Closure(
        views=tuple((name, views[name]) for name in order),
        tables=ordered,
        columns={name: _columns(conn, name) for name in ordered},
    )


def _columns(conn: duckdb.DuckDBPyConnection, table: str) -> Columns:
    described = conn.execute(f"DESCRIBE SELECT * FROM lake.main.{table}").fetchall()  # noqa: S608 - a plain name
    return tuple((str(row[0]), str(row[1])) for row in described)


def _match_column(columns: Columns) -> str | None:
    """The column that cuts a table to one match (spec R14), or None for a table that travels whole."""
    names = {name for name, _type in columns}
    if _CANONICAL in names:
        return _CANONICAL
    return _RECORD if _RECORD in names else None


def stored_columns(closure: Closure) -> dict[str, Columns]:
    """The tables of the stored part with their columns: each table of the closure that has a match column. A table
    with no match column (`ops_canonical_pointers`) is in the run part."""
    return {
        table: closure.columns[table] for table in closure.tables if _match_column(closure.columns[table]) is not None
    }


def period_tables(provider: str) -> tuple[str, str]:
    """The two tracking tables of a provider, which the bundle cuts by period (`bronze/tracking.py`: the names are
    `<provider>_tracking_players` and `<provider>_tracking_frames`). The experiment proved this cut, with every
    other table whole (spec R40)."""
    return (f"{provider}_tracking_players", f"{provider}_tracking_frames")


# --- the address ---------------------------------------------------------------------------------------------------


def stored_hashes(conn: duckdb.DuckDBPyConnection, plan: MatchPlan) -> dict[str, str]:
    """The hash of each stored read for the match of a plan. A plan of `line_breaking` holds no hash of the home team
    read: that one is computed here."""
    return {
        read.name: plan.hashes[read.name]
        if read.name in plan.hashes
        else ik.read_content_hash(conn, read, plan.match_key, plan.provider, record_keys=plan.record_keys)
        for read in STORED_READS
    }


def stored_address(hashes: Mapping[str, str], columns: Mapping[str, Sequence[tuple[str, str]]]) -> str:
    """The address of a stored part: a SHA-256 of the layout number, the hashes of the stored reads, and the name,
    the column names and the column types of each stored table.

    `hashes` must hold each stored read. A hash of another read is not used: the actions change between two runs,
    and the stored part does not."""
    reads: list[list[str]] = []
    for read in STORED_READS:
        if read.name not in hashes:
            raise ValueError(f"the stored address needs the hash of the read {read.name}")
        reads.append([read.name, hashes[read.name]])
    document = {
        "layout": LAYOUT_NUMBER,
        "reads": reads,
        "tables": [[table, [list(column) for column in columns[table]]] for table in sorted(columns)],
    }
    return hashlib.sha256(json.dumps(document, separators=(",", ":")).encode()).hexdigest()


def stored_addresses(conn: duckdb.DuckDBPyConnection, plans: Iterable[MatchPlan], closure: Closure) -> dict[int, str]:
    """The address of the stored part of each match, by its match key."""
    columns = stored_columns(closure)
    return {plan.match_key: stored_address(stored_hashes(conn, plan), columns) for plan in plans}


# --- the files -----------------------------------------------------------------------------------------------------


def query_table(conn: duckdb.DuckDBPyConnection, sql: str, parameters: Sequence[object]) -> pa.Table:
    """The rows of a query, in the order of the read."""
    # The relation read gives the Arrow rows with no second copy, and it refuses a connection that holds an
    # unfinished result. A read with `fetchone` leaves one (each hash read of the planner does). A plain `execute`
    # ends it, as `bronze/writers.native_swap` does before its `register`.
    conn.execute("SELECT 1").fetchall()
    return conn.sql(sql, params=list(parameters)).to_arrow_table()


def table_bytes(conn: duckdb.DuckDBPyConnection, sql: str, parameters: Sequence[object]) -> tuple[bytes, int]:
    """The rows of a query as the bytes of one Parquet file, and their number. No file is written."""
    table = query_table(conn, sql, parameters)
    return write_parquet_bytes(table), table.num_rows


def _file(
    path: str, table: str, data: bytes, rows: int, *, period: int | None = None, by_period: bool = False
) -> tuple[FileEntry, bytes]:
    entry = FileEntry(
        path=path,
        table=table,
        period=period,
        by_period=by_period,
        rows=rows,
        size=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
    )
    return entry, data


def _rows_of(table: str, columns: Columns, match_key: int, record_keys: Sequence[int]) -> tuple[str, list[object]]:
    """The query of the rows of one match in a table, and its parameters (spec R14)."""
    select = f"SELECT * FROM lake.main.{table}"  # noqa: S608 - a plain name from the catalog of the lake
    if _match_column(columns) == _CANONICAL:
        return f"{select} WHERE {_CANONICAL} = ?", [match_key]
    return f"{select} WHERE list_contains(?::BIGINT[], {_RECORD})", [list(record_keys)]


def _whole(
    conn: duckdb.DuckDBPyConnection, folder: str, table: str, sql: str, parameters: Sequence[object]
) -> tuple[FileEntry, bytes]:
    data, rows = table_bytes(conn, sql, parameters)
    return _file(f"{folder}{table}.parquet", table, data, rows)


def _by_period(
    conn: duckdb.DuckDBPyConnection, folder: str, table: str, column: str, sql: str, parameters: Sequence[object]
) -> Iterator[tuple[FileEntry, bytes]]:
    """One file for the rows with no period, and one for each period that the rows have. The null file is always
    there: it gives a period unit the columns of the table when the table has no row of its period."""
    data, rows = table_bytes(conn, f"{sql} AND {column} IS NULL", parameters)
    yield _file(f"{folder}{table}/null.parquet", table, data, rows, by_period=True)
    periods = conn.execute(
        f"SELECT DISTINCT {column} FROM ({sql}) WHERE {column} IS NOT NULL ORDER BY 1",  # noqa: S608 - module text
        list(parameters),
    ).fetchall()
    for (found,) in periods:
        period = int(found)
        data, rows = table_bytes(conn, f"{sql} AND {column} = ?", [*parameters, period])
        yield _file(f"{folder}{table}/p{period}.parquet", table, data, rows, period=period, by_period=True)


def stored_part(
    conn: duckdb.DuckDBPyConnection, plan: MatchPlan, closure: Closure
) -> Iterator[tuple[FileEntry, bytes]]:
    """The files of the stored part of one match. `closure` is the closure of `STORED_READS`.

    Each table with a match column has one file. The two tracking tables of the provider have one file for each
    period and one for the rows with no period. A table with no row of the match has a file with no row, so the
    lake of a job has every table that a view names."""
    tables = stored_columns(closure)
    cut = [table for table in period_tables(plan.provider) if table in tables]
    for table in cut:
        if _TRACKING_PERIOD not in {name for name, _type in tables[table]}:
            raise ValueError(f"the tracking table {table} has no column `{_TRACKING_PERIOD}`: it cannot be cut")
    for table, columns in tables.items():
        sql, parameters = _rows_of(table, columns, plan.match_key, plan.record_keys)
        if table in cut:
            yield from _by_period(conn, "tables/", table, _TRACKING_PERIOD, sql, parameters)
        else:
            yield _whole(conn, "tables/", table, sql, parameters)


def run_part(
    conn: duckdb.DuckDBPyConnection, entry: StepEntry, plans: Sequence[MatchPlan], closure: Closure
) -> Iterator[tuple[FileEntry, bytes]]:
    """The files of the run part of one fan-out of `entry`, for the matches of `plans`. `closure` is the closure of
    `STORED_READS`: a table of the stored part is not in the run part.

    The files are the view definitions of the reads of the entry, each of their tables with no match column, the
    `ops_matches` rows of the matches, and for each match its rows of each other table (for `line_breaking` the
    actions, one file for each period)."""
    of_entry = view_closure(conn, entry.reads)
    stored = stored_columns(closure)
    views = json.dumps(
        {"layout": LAYOUT_NUMBER, "views": [{"name": name, "sql": text} for name, text in of_entry.views]},
        separators=(",", ":"),
    ).encode()
    yield _file(VIEWS_NAME, "", views, len(of_entry.views))
    of_match: list[str] = []
    for table in of_entry.tables:
        if table in stored:
            continue
        if _match_column(of_entry.columns[table]) is None:
            yield _whole(conn, "tables/", table, f"SELECT * FROM lake.main.{table}", [])  # noqa: S608 - a plain name
        else:
            of_match.append(table)
    if _OPS_MATCHES not in stored and _OPS_MATCHES not in of_entry.tables:
        record_keys = sorted({key for plan in plans for key in plan.record_keys})
        yield _whole(
            conn,
            "tables/",
            _OPS_MATCHES,
            f"SELECT * FROM lake.main.{_OPS_MATCHES} WHERE list_contains(?::BIGINT[], {_RECORD})",  # noqa: S608 - module text
            [record_keys],
        )
    for plan in plans:
        folder = f"{_MATCHES}{plan.match_key}/"
        for table in of_match:
            columns = of_entry.columns[table]
            sql, parameters = _rows_of(table, columns, plan.match_key, plan.record_keys)
            if _RUN_PERIOD in {name for name, _type in columns}:
                yield from _by_period(conn, folder, table, _RUN_PERIOD, sql, parameters)
            else:
                yield _whole(conn, folder, table, sql, parameters)


# --- the manifest and the reader -----------------------------------------------------------------------------------


def manifest_bytes(entries: Sequence[FileEntry]) -> bytes:
    """The manifest of a part: the layout number and each file with its size and its SHA-256. The caller uploads it
    last."""
    document = {"layout": LAYOUT_NUMBER, "files": [asdict(entry) for entry in entries]}
    return json.dumps(document, separators=(",", ":"), sort_keys=True).encode()


def _document(data: bytes, what: str, items: str) -> list[Any]:
    """The list `items` of a JSON document of this layout."""
    try:
        document: Any = json.loads(data)
    except ValueError as error:
        raise ValueError(f"the {what} is not JSON") from error
    if not isinstance(document, dict):
        raise ValueError(f"the {what} is not a JSON object")
    found = cast("dict[str, Any]", document)
    listed = found.get(items)
    if found.get("layout") != LAYOUT_NUMBER or not isinstance(listed, list):
        raise ValueError(f"the {what} is not of layout {LAYOUT_NUMBER}")
    return cast("list[Any]", listed)


def _number(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _entry(item: Any) -> FileEntry:
    fields = ("path", "table", "period", "by_period", "rows", "size", "sha256")
    if not isinstance(item, dict) or set(cast("dict[str, Any]", item)) != set(fields):
        raise ValueError("the manifest names a file with other fields than those of the layout")
    found = cast("dict[str, Any]", item)
    path, table, period = found["path"], found["table"], found["period"]
    good = (
        isinstance(path, str)
        and _FILE_PATH.fullmatch(path) is not None
        and isinstance(table, str)
        and (period is None or (isinstance(period, int) and not isinstance(period, bool)))
        and isinstance(found["by_period"], bool)
        and _number(found["rows"])
        and _number(found["size"])
        and isinstance(found["sha256"], str)
    )
    if not good:
        raise ValueError(f"the manifest names a file in a wrong form: {str(path)[:200]!r}")
    return FileEntry(**found)


def read_manifest(data: bytes) -> tuple[FileEntry, ...]:
    """The files that a manifest names. A document of another layout or another form raises."""
    return tuple(_entry(item) for item in _document(data, "manifest", "files"))


def read_views(data: bytes) -> tuple[tuple[str, str], ...]:
    """The view definitions of a run part, in creation order."""
    views: list[tuple[str, str]] = []
    for item in _document(data, "view file", "views"):
        if not isinstance(item, dict):
            raise ValueError("the view file names a view in a wrong form")
        found = cast("dict[str, Any]", item)
        name, text = found.get("name"), found.get("sql")
        if set(found) != {"name", "sql"} or not isinstance(name, str) or not isinstance(text, str):
            raise ValueError("the view file names a view in a wrong form")
        views.append((name, text))
    return tuple(views)


def staged(listing: Iterable[StoredObject], prefix: str) -> bool:
    """True when the listing holds the manifest of the part with that prefix: the part is complete."""
    manifest = prefix + MANIFEST_NAME
    return any(item.path == manifest for item in listing)


def read_part(
    read: Callable[[str], bytes], prefix: str, match_key: int, period: int | None
) -> Iterator[tuple[FileEntry, bytes]]:
    """Each file of the part with that prefix that a unit of the match loads (`match_files`, `unit_files`), from the
    manifest of the part, with checked bytes. `read` gives the bytes of a path. It reads no path outside the
    prefix."""
    for entry in unit_files(match_files(read_manifest(read(prefix + MANIFEST_NAME)), match_key), period):
        data = read(prefix + entry.path)
        yield entry, checked_bytes(data, name=entry.path, size=entry.size, sha256=entry.sha256)


def match_files(entries: Sequence[FileEntry], match_key: int) -> tuple[FileEntry, ...]:
    """The files of a part that a unit of one match can load: each file but those of another match, in the order of
    the manifest. A run part holds the files of each match of its fan-out; a stored part holds one match."""
    own = f"{_MATCHES}{match_key}/"
    return tuple(entry for entry in entries if not entry.path.startswith(_MATCHES) or entry.path.startswith(own))


def unit_files(entries: Sequence[FileEntry], period: int | None) -> tuple[FileEntry, ...]:
    """The files that a unit loads. A whole-match unit (`period` None) loads each file.

    A period unit loads, of a table that is cut by period, only the file of its period: no row of another period and
    no row with a null period, as in the proven cut (spec R40). When the table has no file of the period, the unit
    gets the null file of the table, and `load_lake` takes the columns of that file and none of its rows."""
    if period is None:
        return tuple(entries)
    with_period = {entry.table for entry in entries if entry.by_period and entry.period == period}
    return tuple(
        entry
        for entry in entries
        if not entry.by_period or entry.period == period or (entry.period is None and entry.table not in with_period)
    )


def load_lake(
    conn: duckdb.DuckDBPyConnection,
    files: Iterable[tuple[FileEntry, bytes]],
    views: Sequence[tuple[str, str]],
    *,
    period: int | None = None,
) -> None:
    """Make the lake of a unit on `conn`: an in-memory database `lake` with one table for each table of `files`, and
    the views in their order. After the call `lake` is the database that `conn` uses.

    `files` are the table files that `unit_files` gives for `period`, with their bytes. In a period unit, a period
    file of another period gives the columns of its table and no row. The caller sets the `TimeZone` of the
    connection: the hash of a read with a time zone column depends on it."""
    tables: dict[str, list[pa.Table]] = {}
    for entry, data in files:
        if not _NAME.fullmatch(entry.table):
            raise ValueError(f"{entry.path}: {entry.table!r} is not the plain name of a table")
        rows = read_parquet_bytes(data)
        if period is not None and entry.by_period and entry.period != period:
            rows = rows.slice(0, 0)
        tables.setdefault(entry.table, []).append(rows)
    definitions = [_view(conn, name, text) for name, text in views]
    conn.execute("ATTACH ':memory:' AS lake")
    conn.execute("USE lake")
    for table, parts in tables.items():
        conn.register(_INCOMING, pa.concat_tables(parts))
        try:
            conn.execute(f"CREATE TABLE lake.main.{table} AS SELECT * FROM {_INCOMING}")  # noqa: S608 - a plain name
        finally:
            conn.unregister(_INCOMING)
    for definition in definitions:
        conn.execute(definition)
