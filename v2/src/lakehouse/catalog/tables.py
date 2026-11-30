"""Does the lake have a table (telemetry spec O12)? The one check of the package.

A session attaches the catalog of the lake as `lake`, and the tables of the lake are in its schema `main`. A table of
another schema, or of another database of the session, is not a table of the lake. Nine modules held eleven copies
of this check, in three SQL forms: a count for one name, a `SELECT 1` for a fixed name, and a count for a list of
names. The copy of the digested SPADL step stays (`compute/spadl_actions.py`, with its SQL text in
`compute/input_key.py`): a change there makes every match of that step compute again.

This module imports no other module of the package, so every layer can ask it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    import duckdb

__all__ = ["table_exists"]

_SQL: Final = (
    "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'main' "
    "AND list_contains(?, table_name)"
)


def table_exists(conn: duckdb.DuckDBPyConnection, *tables: str) -> bool:
    """Whether the lake has the table, or each of the tables, that the caller names. One query asks for all of
    them. `conn` is a connection or a cursor: a caller that must keep an unfinished result of its connection asks on
    a cursor of its own. A call that names no table is an error of the caller."""
    if not tables:
        raise ValueError("no table to ask for")
    wanted = sorted(set(tables))
    found = conn.execute(_SQL, [wanted]).fetchone()
    return found is not None and found[0] == len(wanted)
