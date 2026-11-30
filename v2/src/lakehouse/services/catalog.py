"""Reads of the published catalog for the services (spec §9, §19.5, §20; plan Task 25; telemetry spec O15).

A process has one `CatalogReads` for its page services. The entry point builds it, the composition root gives it to
each page service, and the builder closes it. It keeps one reader, and the reader keeps one attachment for a
version: a read attaches only when `CURRENT` names a new version (ingestion design §10.4). An attach for each read
breaks the budget of a page (§19.5), and that is what this seam did before.

Each read reads `CURRENT` first and uses one version, so a page always reads one consistent version. A read that
hits a file that a visibility move removed (`IO Error: Cannot open file`) raises `StaleCatalogError`: the page
shows the error, and its next read attaches the new `CURRENT` — it never shows missing data. A pruned version
object (T3 spec D4) gets one retry on the new `CURRENT` first. A lake without `CURRENT` (no run yet) reads as empty.
A read that raises a DuckDB error does not keep its attachment (`CatalogReader.session`), so the next read
attaches again.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from types import TracebackType
from typing import Final, Self

import duckdb

from lakehouse.catalog.publish import read_current
from lakehouse.catalog.reader import CatalogReader
from lakehouse.errors import StaleCatalogError
from lakehouse.storage.base import Storage

__all__ = ["CatalogReads"]

# The error of an HF session whose version object was deleted mid-session (T3 Task 12, 2026-10-31): "... HTTP GET
# error on '.../catalog/v/<seq>.ducklake' (HTTP 404 Not Found)". Only a 404 on a version object is a pruned version.
_VERSION_GONE: Final = re.compile(r"/catalog/v/\d+\.ducklake'? \(HTTP 404\b")
_REPLACED: Final = "the catalog version was replaced while this page opened it: reload the page"


def _version_gone(exc: duckdb.IOException) -> bool:
    return isinstance(exc, duckdb.HTTPException) and _VERSION_GONE.search(str(exc)) is not None


class CatalogReads:
    """The reads of the published catalog of one process, through one kept reader. Safe to share between threads.

    The builder closes it: the web entry point when the server stops, the CLI when its command ends, a test at its
    end. It is a context manager for that. `env` is the environment that the reader takes the encryption key from;
    with None it is the environment of the process."""

    def __init__(self, storage: Storage, *, env: Mapping[str, str] | None = None) -> None:
        self._storage = storage
        self._reader = CatalogReader(storage, env=env)

    @property
    def attach_count(self) -> int:
        """The count of the attachments that the reader made: one for each version that a read used, and one more
        after each read that did not keep its attachment."""
        return self._reader.attach_count

    def read[T](self, read: Callable[[duckdb.DuckDBPyConnection], T], *, empty: T) -> T:
        """`read` on a session of the current version; `empty` before the first run.

        The version object that `CURRENT` named can be pruned between reading `CURRENT` and the attach (T3 spec D4):
        the open then raises `FileNotFoundError`. On HF it can also be pruned during the session: the next metadata
        read raises `duckdb.HTTPException` with HTTP 404 on the version URL. Either way the read retries once on the
        new `CURRENT` (a page read is read-only, so a repeat is safe); a second miss raises `StaleCatalogError`. A
        `FileNotFoundError` from `read` itself is not a pruned version and propagates, as does every other HTTP
        error."""
        try:
            read_current(self._storage)
        except FileNotFoundError:
            return empty  # no CURRENT yet: nothing has run (any other missing file still raises)
        for attempt in (1, 2):
            opened = False
            try:
                with self._reader.session() as conn:
                    opened = True
                    return read(conn)
            except FileNotFoundError as exc:
                if opened:
                    raise
                if attempt == 2:
                    raise StaleCatalogError(_REPLACED) from exc
            except duckdb.IOException as exc:
                if _version_gone(exc):
                    if attempt == 2:
                        raise StaleCatalogError(_REPLACED) from exc
                    continue
                if "Cannot open file" in str(exc):
                    raise StaleCatalogError(
                        "the lake changed while this page read it (a match moved between roots): reload the page"
                    ) from exc
                raise
        raise AssertionError("unreachable: the second attempt returns or raises")

    def close(self) -> None:
        """Close the attachment of the reader and remove its private folder. A read after a close attaches again."""
        self._reader.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        self.close()
