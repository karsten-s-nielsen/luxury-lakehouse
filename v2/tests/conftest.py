"""Shared fixtures: `kit`, a fresh local lake with both roots (see tests/support/lakekit.py); `reads`, the one
catalog reader of the page services of a test; `attaches`, the catalog attachments that the process makes during a
test. OS-marked tests (`windows`, `macos`, `linux`) run only on their own OS and only with `LAKEHOUSE_OS_TESTS=1`,
which CI sets: they install real OS tasks, so a local run never does that unasked (plan Task 24)."""

from __future__ import annotations

import os
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Final

import connectiongate
import pytest
from lakekit import LakeKit, lake_roots

# The secret seal (local-install spec 13.1): every test sees only the registry secrets that it declares. The two
# fixtures register by import; `check_declarations` runs in the collection hook below.
from secretseal import check_declarations
from secretseal import declared_secrets_only as declared_secrets_only
from secretseal import empty_credentials_file as empty_credentials_file

from lakehouse.catalog.publish import CurrentPointer
from lakehouse.catalog.reader import CatalogReader
from lakehouse.services.catalog import CatalogReads
from lakehouse.storage.local import LocalStorage
from lakehouse.storage.roots import ResolvedRoots, init_lake


@pytest.fixture
def kit(tmp_path: Path) -> Iterator[LakeKit]:
    roots = lake_roots(tmp_path)
    init_lake(ResolvedRoots(roots=roots, source="cli"), bootstrap_file=tmp_path / "boot.json")
    made = LakeKit(base=tmp_path, roots=roots, storage=LocalStorage(roots))
    yield made
    made.close()  # its catalog reader, if the test made one: each builder of a reader closes it


@pytest.fixture
def reads(kit: LakeKit) -> CatalogReads:
    """The one reader of the page services of a test (telemetry spec O15): the reader of the kit, which the `kit`
    fixture closes at the end of the test."""
    return kit.reads


def _reader_calls[T](monkeypatch: pytest.MonkeyPatch, method: str, recorded: Callable[..., T]) -> list[T]:
    """What `recorded` gives for each call of the method `method` of every catalog reader of the process during the
    test, in the order of the calls. It counts the calls of every reader, so a test sees a reader that a service
    builds for itself."""
    seen: list[T] = []
    real = getattr(CatalogReader, method)

    def counted(self: CatalogReader, *args: Any) -> Any:
        seen.append(recorded(*args))
        return real(self, *args)

    monkeypatch.setattr(CatalogReader, method, counted)
    return seen


@pytest.fixture
def attaches(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The attachments that the catalog readers make during the test: the version of each attachment."""

    def version(pointer: CurrentPointer) -> int:
        return pointer.seq

    return _reader_calls(monkeypatch, "_attach", version)


@pytest.fixture
def sessions(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """The catalog sessions that the readers open during the test: a 1 for each."""

    def one() -> int:
        return 1

    return _reader_calls(monkeypatch, "session", one)


# The live-connection gate (spec 2026-12-28-v2-live-connection-gate D6, ADR-022): no DuckDB connection is alive when a
# session ends. These two hooks are its whole registration; the gate has no allowlist and no switch.
def pytest_addoption(parser: pytest.Parser) -> None:
    connectiongate.add_option(parser)


def pytest_configure(config: pytest.Config) -> None:
    connectiongate.register(config)


_OS_MARKERS: Final = {"windows": "win32", "macos": "darwin", "linux": "linux"}


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    check_declarations(items)
    opted = os.environ.get("LAKEHOUSE_OS_TESTS") == "1"
    for item in items:
        for marker, platform in _OS_MARKERS.items():
            if marker not in item.keywords:
                continue
            if not sys.platform.startswith(platform):
                item.add_marker(pytest.mark.skip(reason=f"needs a {marker} host"))
            elif not opted:
                item.add_marker(pytest.mark.skip(reason="installs a real OS task: set LAKEHOUSE_OS_TESTS=1 (CI does)"))
