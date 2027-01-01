"""S1 Task 7: keyed connections set temp_file_encryption so DuckDB encrypts spill/temp files (plan T7).

A byte-level spill grep is INFEASIBLE, not merely unreliable (audit S1-IMPL-04): an implementation spike forced an
external sort to spill under a 20 MB memory_limit and the positive control failed — even the UNKEYED spill files
held no cleartext marker, because DuckDB writes spill in a compressed/binary temp format. A grep therefore cannot
distinguish keyed from unkeyed spill, so it proves nothing either way. The oracle is that the setting is applied on
a keyed connection (DuckDB then encrypts temp files per its documented behavior); an unkeyed connection keeps the
default (off). The reliance on DuckDB's `temp_file_encryption` without an independent byte-proof is a residual
surfaced to the owner (spec "Temp and spill files"). The keyed dbt profile sets it too (S1-IMPL-01).
"""

from __future__ import annotations

from pathlib import Path

from lakekit import StubLease, local_storage

from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import load_defaults
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV

_KEY = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"  # pragma: allowlist secret


def _setting(cat: WorkingCatalog) -> bool:
    row = cat.conn.execute("SELECT current_setting('temp_file_encryption')").fetchone()
    assert row is not None
    return bool(row[0])


def test_keyed_connection_enables_temp_file_encryption(tmp_path: Path) -> None:
    cat = WorkingCatalog.open(
        local_storage(tmp_path),
        load_defaults("laptop"),
        StubLease(),
        work_dir=tmp_path / "w",
        env={ENCRYPTION_KEY_ENV: _KEY},
    )
    try:
        assert _setting(cat) is True
    finally:
        cat.close()


def test_unkeyed_connection_leaves_temp_file_encryption_off(tmp_path: Path) -> None:
    cat = WorkingCatalog.open(
        local_storage(tmp_path), load_defaults("laptop"), StubLease(), work_dir=tmp_path / "w", env={}
    )
    try:
        assert _setting(cat) is False
    finally:
        cat.close()
