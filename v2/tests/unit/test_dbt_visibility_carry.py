"""S1 Task 11: dbt silver/gold models over encrypted-local bronze CARRY `_visibility`, they do not filter (plan T11).

`tracking_cross_provider` reads the native bronze tracking tables. On an encrypted-local lake those rows carry
`_visibility`, and the model carries it through (it does not drop private rows — filtering is the read seam's job
at `scoped_reads`). So an operator read of the model returns a private match's rows and an anonymous read does not.
This is the encrypted-lake dbt build: the keyed profile attaches the encrypted DuckLake via the ducklake secret.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from encryptedkit import DIMENSIONS, LAKE_KEY, encrypted_lake, seed_entity_records
from lakekit import PLAYERS, players

from lakehouse.bronze.writers import LocalNativeWriter, Put
from lakehouse.config.model import load_defaults
from lakehouse.resolve.links import run_resolution
from lakehouse.runs.dbt import parse_manifest
from lakehouse.runs.history import MatchRow, replace_match
from lakehouse.services.authz import Principal, Role, scoped_reads

_T = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
_A, _B = 5001, 5002  # A public, B private


def test_tracking_cross_provider_contract_declares_visibility(tmp_path: Path) -> None:
    manifest = parse_manifest(tmp_path / "dbt_parse", caps=load_defaults("laptop").caps)
    node = next(n for n in manifest["nodes"].values() if n["name"] == "tracking_cross_provider")
    assert "_visibility" in node["columns"], "the gold contract must declare the carried _visibility column"


def _match_row(key: int, native: str, visibility: str) -> MatchRow:
    return MatchRow(
        match_key=key,
        provider="skillcorner",
        native_match_id=native,
        visibility=visibility,  # type: ignore[arg-type]
        kept_channel="pining",
        kept_reason="kept",
        competition_id=None,
        competition_name=None,
        season_id=None,
        season_name=None,
        has_360_frames=None,
        run_id="r",
        updated_at=_T,
    )


def test_operator_sees_a_private_tracking_row_and_anon_does_not(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with encrypted_lake(tmp_path, monkeypatch) as lake:
        storage, settings, cat = lake.storage, lake.settings, lake.cat
        writer = LocalNativeWriter(cat, storage)
        for key, native, visibility in ((_A, "a", "public"), (_B, "b", "private")):
            put = Put(PLAYERS, players(key, 2, 0), is_tracking=True, schema=None, source_hash=None)
            row = writer.write_table(
                put,
                match_key=key,
                visibility=visibility,  # type: ignore[arg-type]
                content_version="v1",
                run_id="r",
                out_dir=tmp_path / "o",
                ingested_at=_T,
            )
            match = _match_row(key, native, visibility)
            writer.swap(key, [row], set(), also=lambda m=match: replace_match(cat.conn, m, [], []))
        cat.commit("run_end")

        run_resolution(cat.conn, storage=storage, settings=settings, run_id="r")
        result = lake.build()
        assert result.success, [r for r in result.results if r.status not in ("success", "pass")]

        # S1-IMPL-09 (B-14): a dbt build on an encrypted lake must leak no key value into any artifact — the rendered
        # profiles.yml, the target/, or the dbt log — because the profile uses an env_var reference, not the literal.
        # Skip files that cannot be read (the attached encrypted catalog is locked on Windows; it holds no cleartext).
        leaks: list[str] = []
        for path in tmp_path.rglob("*"):
            try:
                if path.is_file() and LAKE_KEY.encode() in path.read_bytes():
                    leaks.append(str(path))
            except OSError:
                continue
        assert leaks == [], f"the encryption key leaked into a dbt artifact: {leaks}"

        found = cat.conn.execute(
            "SELECT match_key, _visibility FROM lake.main.tracking_cross_provider ORDER BY match_key"
        ).fetchall()
        rows = [{"match_key": int(mk), "_visibility": str(vis)} for mk, vis in found]
        assert {r["match_key"] for r in rows} == {_A, _B}, "the model carries the private match's rows (no filter)"
        assert all(r["_visibility"] == "private" for r in rows if r["match_key"] == _B)

        operator = scoped_reads(None, Principal("op", frozenset({Role.OPERATOR})))
        anon = scoped_reads(None, Principal(None, frozenset({Role.ANONYMOUS})))
        assert {r["match_key"] for r in operator.visible(rows)} == {_A, _B}, "an operator sees the private rows"
        assert {r["match_key"] for r in anon.visible(rows)} == {_A}, "an anonymous caller never sees the private rows"


def test_two_builds_on_an_encrypted_lake_give_the_same_relations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A second build replaces each dimension table and each view of the first one, and changes no row."""
    with encrypted_lake(tmp_path, monkeypatch) as lake:
        seed_entity_records(lake)
        first = lake.build()
        assert first.success, first.failed()
        models = sorted(node.unique_id.rsplit(".", 1)[-1] for node in first.results if node.unique_id[:6] == "model.")
        assert set(DIMENSIONS) <= set(models)
        before = {model: lake.rows(model) for model in models}
        assert {table: len(before[table]) for table in DIMENSIONS} == dict.fromkeys(DIMENSIONS, 12)
        second = lake.build()
        assert second.success, second.failed()
        assert {model: lake.rows(model) for model in models} == before
