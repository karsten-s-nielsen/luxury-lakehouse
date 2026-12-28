"""A fixture lake with DuckLake encryption, for the dbt tests of a library bump: a helper module, not a test.

The dbt build on an encrypted-local lake is the path that the live install runs (the keyed profile attaches the
encrypted DuckLake through the ducklake secret). `encrypted_lake` gives such a lake in a test folder, and
`seed_entity_records` gives it the records that the five dimension models read. Each record is synthetic.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Final

import pytest
from lakekit import StubLease, lake_roots

from lakehouse.catalog.cleanup import CleanupReport, run_cleanup
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.config.model import Settings, load_defaults
from lakehouse.resolve.model import ENTITIES, Entity
from lakehouse.resolve.tables import TABLES, create, insert
from lakehouse.runs.dbt import DbtResult, run_dbt
from lakehouse.runs.history import create_card_tables
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV
from lakehouse.storage.keys import CanonicalKey, canonical_key
from lakehouse.storage.local import LocalStorage

__all__ = [
    "DIMENSIONS",
    "LAKE_ENV",
    "LAKE_KEY",
    "EncryptedLake",
    "encrypted_lake",
    "entity_record",
    "seed_entity_records",
]

LAKE_KEY: Final = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"  # pragma: allowlist secret
LAKE_ENV: Final = {ENCRYPTION_KEY_ENV: LAKE_KEY}
# Each dimension table, with the entity of the records that it reads (`dim_seasons` groups the match records).
DIMENSIONS: Final[dict[str, Entity]] = {
    "dim_competitions": "competition",
    "dim_matches": "match",
    "dim_players": "player",
    "dim_seasons": "match",
    "dim_teams": "team",
}

_META: Final = "__ducklake_metadata_lake"
_UPDATED_AT: Final = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
# The first record key of each entity: no two entities share a key.
_FIRST_KEY: Final[dict[Entity, int]] = {"competition": 1000, "team": 2000, "player": 3000, "match": 4000}
_FIRST_SEASON_KEY: Final = 5000


@dataclass(frozen=True)
class EncryptedLake:
    """An open working copy of an encrypted-local lake in the test folder `base`."""

    base: Path
    storage: LocalStorage
    settings: Settings
    lease: StubLease
    cat: WorkingCatalog
    run_sql: Path  # where dbt writes the SQL of each model just before it sends it

    def build(self, *, project: Path | None = None) -> DbtResult:
        """One `dbt build`, as a run does it."""
        return run_dbt(self.cat, run_id=self.lease.run_id, caps=self.settings.caps, project=project)

    def rows(self, relation: str) -> list[str]:
        """The sorted `repr` of each row of a table or a view of the lake."""
        found = self.cat.conn.execute(f"SELECT * FROM lake.main.{relation}").fetchall()  # noqa: S608 - a test name
        return sorted(repr(row) for row in found)

    def files(self, table: str) -> set[CanonicalKey]:
        """The current data files of a table, read as `build_manifest` reads them."""
        rows = self.cat.conn.execute(
            "SELECT data_file FROM ducklake_list_files('lake', ?, schema => 'main')", [table]
        ).fetchall()
        return {canonical_key(str(ref), roots=self.storage.roots, relative_to_data_path=False) for (ref,) in rows}

    def scheduled(self) -> set[CanonicalKey]:
        """The files that DuckLake scheduled for deletion, resolved as the cleanup resolves them."""
        conn = self.cat.conn
        found = conn.execute(
            f"SELECT value FROM {_META}.ducklake_metadata WHERE key = 'data_path' AND scope IS NULL"  # noqa: S608
        ).fetchone()
        data_path = str(found[0]) if found is not None else ""
        rows = conn.execute(
            f"SELECT path, path_is_relative FROM {_META}.ducklake_files_scheduled_for_deletion"  # noqa: S608
        ).fetchall()
        return {
            canonical_key(
                data_path + str(path) if relative else str(path), roots=self.storage.roots, relative_to_data_path=False
            )
            for path, relative in rows
        }

    def cleanup(self, *, now: datetime) -> CleanupReport:
        """The run-end cleanup, with the guard of a large sweep on."""
        return run_cleanup(
            self.cat, self.storage, settings=self.settings, lease=self.lease, allow_large_sweep=False, now=now
        )


@contextmanager
def encrypted_lake(base: Path, monkeypatch: pytest.MonkeyPatch, *, run_id: str = "r") -> Generator[EncryptedLake]:
    """An encrypted-local lake under `base`, with the card tables that two gold views read."""
    monkeypatch.setenv(ENCRYPTION_KEY_ENV, LAKE_KEY)  # the dbt profile reads os.environ for the keyed attach
    (base / "lake").mkdir(parents=True, exist_ok=True)
    (base / "lake-restricted").mkdir(parents=True, exist_ok=True)
    storage = LocalStorage(lake_roots(base))
    settings = load_defaults("laptop")
    lease = StubLease(run_id=run_id)
    cat = WorkingCatalog.open(storage, settings, lease, work_dir=base / "w", env=LAKE_ENV)
    try:
        create_card_tables(cat.conn)
        yield EncryptedLake(base, storage, settings, lease, cat, base / "w" / "dbt" / "target" / "run")
    finally:
        cat.close()


def entity_record(entity: Entity, n: int) -> dict[str, Any]:
    """Record `n` of an entity, as one row of `ops_entity_records`."""
    row: dict[str, Any] = dict.fromkeys(name for name, _ in TABLES["ops_entity_records"])
    row.update(
        entity=entity,
        provider="statsbomb",
        native_id=f"{entity}-{n:02d}",
        record_key=_FIRST_KEY[entity] + n,
        name=f"Synthetic {entity} {n:02d}",
        run_id="r",
        updated_at=_UPDATED_AT,
    )
    if entity == "match":
        row.update(
            season_key=_FIRST_SEASON_KEY + n,
            native_season_id=f"season-{n:02d}",
            competition_key=_FIRST_KEY["competition"] + n,
            match_date=date(2026, 1, 1) + timedelta(days=n),
        )
    return row


def seed_entity_records(lake: EncryptedLake, per_entity: int = 12) -> None:
    """`per_entity` records of each entity, stored with one statement, and an empty pointer table.

    The default is 12, because the attach of dbt keeps the rows of a table inline up to 10: with more rows, each
    dimension table that dbt builds has a data file."""
    create(lake.cat.conn, "ops_canonical_pointers")
    rows = [entity_record(entity, n) for entity in ENTITIES for n in range(1, per_entity + 1)]
    insert(lake.cat.conn, "ops_entity_records", rows)
