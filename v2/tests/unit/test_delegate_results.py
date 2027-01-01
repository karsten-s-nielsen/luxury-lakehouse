"""The result of a unit: its manifest, the rule of "done", and the join of the units of a card (delegation spec D3,
D8; tests T1, T24; plan Task 7).

A result is done when its manifest is in the store and its rows file has the size that the manifest gives. The
read checks the SHA-256. The join of the units of a card has one rule: the rows of the units in the order of the
periods; no row for an `empty` unit; `EMPTY` only when every unit is `empty`; "not mine" when one unit raised, made no
visit or is not there.
"""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from delegatekit import FolderStore
from pydantic import ValidationError

from lakehouse.bronze.arrow import read_parquet_bytes, write_parquet_bytes
from lakehouse.compute.base import MatchBronze, SkipReason
from lakehouse.delegate.layout import result_prefix
from lakehouse.delegate.plan import Unit
from lakehouse.delegate.ports import StoredObject
from lakehouse.delegate.results import (
    MANIFEST_NAME,
    REFUSAL_NAME,
    ROWS_NAME,
    CountEntry,
    Refusal,
    Refused,
    ResultManifest,
    UnitResult,
    by_match,
    found_manifest,
    join,
    joined_rows,
    manifest_bytes,
    manifest_path,
    newest_valid,
    next_attempt,
    read_manifest,
    read_refusal,
    read_rows,
    refusal_bytes,
    refusal_path,
    rows_path,
    valid,
)

CODE, KEY, OTHER_KEY = "c" * 64, "a" * 64, "b" * 64
CARD, MATCH = "pitch_control", 7
RESULTS = "out/results/"
#: The fields of a result with no rows file.
NO_FILE: dict[str, Any] = {"sha256": None, "size": 0, "rows": 0}
SCHEMA = pa.schema(
    [
        pa.field("canonical_match_key", pa.int64()),
        pa.field("period", pa.int32()),
        pa.field("frame", pa.int32()),
        pa.field("control_fraction", pa.float64()),
    ]
)


def _rows(period: int, frames: Sequence[int] = (0, 1)) -> pa.Table:
    return pa.Table.from_pydict(
        {
            "canonical_match_key": [MATCH] * len(frames),
            "period": [period] * len(frames),
            "frame": list(frames),
            "control_fraction": [0.25 + 0.5 * period + 0.01 * frame for frame in frames],
        },
        schema=SCHEMA,
    )


def _manifest(
    unit: str = "p1",
    *,
    attempt: int = 1,
    outcome: str = "rows",
    data: bytes | None = None,
    rows: int = 0,
    **changes: Any,
) -> ResultManifest:
    fields: dict[str, Any] = {
        "key": KEY,
        "code_id": CODE,
        "card": CARD,
        "match_key": MATCH,
        "unit": unit,
        "attempt": attempt,
        "job_id": "job-1",
        "outcome": outcome,
        "error_type": "ValueError" if outcome == "raised" else None,
        "rows": rows,
        "size": len(data) if data is not None else 0,
        "sha256": hashlib.sha256(data).hexdigest() if data is not None else None,
        "counts": (CountEntry(kind="input", reason="", items=4),),
        "seconds": {"check": 0.1, "build": 1.5, "score": 2.5},
        "peak_bytes": 123_000_000,
        "cpu_model": "AMD EPYC 7R13",
        "library_versions": {"numpy": "2.5.4"},
    }
    return ResultManifest(**{**fields, **changes})


def _result(period: int | None, outcome: str = "rows", table: pa.Table | None = None, **changes: Any) -> UnitResult:
    """The result of one unit, as the fan-out holds it after its reads."""
    unit = Unit(match_key=MATCH, provider="idsse", period=period, cards=(CARD,), player_rows=100)
    rows = (table if table is not None else _rows(period or 1)) if outcome == "rows" else None
    data = write_parquet_bytes(rows) if rows is not None else None
    manifest = _manifest(
        unit.name, outcome=outcome, data=data, rows=rows.num_rows if rows is not None else 0, **changes
    )
    return UnitResult(unit=unit, card=CARD, manifest=manifest, rows=rows)


# --- the manifest --------------------------------------------------------------------------------------------------


def test_manifest_is_a_frozen_record_that_goes_to_bytes_and_back() -> None:
    data = write_parquet_bytes(_rows(1))
    manifest = _manifest(attempt=3, data=data, rows=2)
    assert ResultManifest.model_validate_json(manifest_bytes(manifest)) == manifest
    same = _manifest(attempt=3, data=data, rows=2)
    assert manifest_bytes(manifest) == manifest_bytes(same)  # the same record, the same bytes
    with pytest.raises(ValidationError):
        manifest.rows = 3  # type: ignore[misc]
    with pytest.raises(ValidationError):
        manifest.counts[0].items = 5  # type: ignore[misc]
    assert manifest_path(manifest) == result_prefix(CODE, CARD, MATCH, KEY, "p1", 3) + MANIFEST_NAME
    assert rows_path(manifest) == result_prefix(CODE, CARD, MATCH, KEY, "p1", 3) + ROWS_NAME
    # a host that gives no peak (Windows)
    assert _manifest(data=data, rows=2, peak_bytes=None).peak_bytes is None


@pytest.mark.parametrize(
    ("name", "changes"),
    [
        ("rows with no row", {"rows": 0}),
        ("rows with no SHA-256", {"sha256": None}),
        ("rows with a SHA-256 of another form", {"sha256": "abc"}),
        ("rows with no byte", {"size": 0}),
        ("rows with an error type", {"error_type": "ValueError"}),
        ("empty with a row", {**NO_FILE, "outcome": "empty", "rows": 1}),
        ("empty with a file", {"outcome": "empty", "rows": 0}),
        ("raised with no error type", {**NO_FILE, "outcome": "raised", "error_type": None}),
        ("raised with an empty error type", {**NO_FILE, "outcome": "raised", "error_type": ""}),
        ("seconds below zero", {"seconds": {"build": -1.0}}),
        ("a peak below zero", {"peak_bytes": -1}),
        ("no visit with an error type", {**NO_FILE, "outcome": "no_visit", "error_type": "X"}),
        ("an outcome that is not one of the four", {"outcome": "done"}),
        ("an outcome of the loop, with no file", {**NO_FILE, "outcome": "written"}),
        ("empty with a row count below zero", {**NO_FILE, "outcome": "empty", "rows": -1}),
        ("empty with a size below zero", {**NO_FILE, "outcome": "empty", "size": -1}),
        ("the attempt 0", {"attempt": 0}),
        ("a size below zero", {"size": -1}),
        ("a row count below zero", {"rows": -1}),
        ("a count below zero", {"counts": ({"kind": "input", "reason": "", "items": -1},)}),
        ("a count of a kind that is not known", {"counts": ({"kind": "other", "reason": "", "items": 1},)}),
        ("a count with a field more", {"counts": ({"kind": "input", "reason": "", "items": 1, "more": 1},)}),
        ("the seconds of a phase that is not known", {"seconds": {"sleep": 1.0}}),
        ("a field that the layout does not have", {"more": 1}),
    ],
)
def test_manifest_outcome_rules(name: str, changes: dict[str, Any]) -> None:
    data = write_parquet_bytes(_rows(1))
    assert _manifest(data=data, rows=2).outcome == "rows"  # the record that each case changes is a good one
    with pytest.raises(ValidationError):
        fields: dict[str, Any] = {"data": data, "rows": 2, **changes}
        _manifest(**fields)
    assert name


def test_manifest_of_each_outcome() -> None:
    assert _manifest(outcome="empty").rows == 0
    assert _manifest(outcome="no_visit").error_type is None
    assert _manifest(outcome="raised").error_type == "ValueError"


def test_manifest_is_bound_to_its_path(tmp_path: Path) -> None:
    """A manifest is read from the path that its own fields give. So a result of one unit, match, card, key or code
    id is never taken for another."""
    store = FolderStore(tmp_path)
    manifest = _manifest(outcome="empty")
    store.put(manifest_path(manifest), manifest_bytes(manifest))
    assert read_manifest(store, manifest_path(manifest)) == manifest
    for other in (
        result_prefix(CODE, CARD, MATCH, KEY, "p2", 1),
        result_prefix(CODE, CARD, MATCH, KEY, "p1", 2),
        result_prefix(CODE, CARD, 8, KEY, "p1", 1),
        result_prefix(CODE, CARD, MATCH, OTHER_KEY, "p1", 1),
        result_prefix(CODE, "shape_graphs", MATCH, KEY, "p1", 1),
        result_prefix("d" * 64, CARD, MATCH, KEY, "p1", 1),
    ):
        store.put(other + MANIFEST_NAME, manifest_bytes(manifest))
        with pytest.raises(ValueError, match="another result"):
            read_manifest(store, other + MANIFEST_NAME)
    broken = result_prefix(CODE, CARD, MATCH, KEY, "p3", 1) + MANIFEST_NAME
    for data in (b"", b"not json", b"{}", b"[]"):
        store.put(broken, data)
        with pytest.raises(ValueError, match=r"\S"):
            read_manifest(store, broken)
    with pytest.raises(FileNotFoundError):
        read_manifest(store, result_prefix(CODE, CARD, MATCH, KEY, "p4", 1) + MANIFEST_NAME)


# --- done is a file ------------------------------------------------------------------------------------------------


def test_done_is_a_file(tmp_path: Path) -> None:
    """T24: the store decides what is done, by the manifest and the size of the rows file. The read checks the
    bytes."""
    store = FolderStore(tmp_path)
    table = _rows(1)
    data = write_parquet_bytes(table)
    manifest = _manifest(data=data, rows=table.num_rows)
    store.put(rows_path(manifest), data)
    assert not valid(store.list(RESULTS), manifest, key=KEY, code_id=CODE)  # no manifest: it is written last
    store.put(manifest_path(manifest), manifest_bytes(manifest))
    listing = store.list(RESULTS)
    assert valid(listing, manifest, key=KEY, code_id=CODE)
    assert valid(tuple(reversed(listing)), manifest, key=KEY, code_id=CODE)
    # another key or another code id than the fan-out expects
    assert not valid(listing, manifest, key=OTHER_KEY, code_id=CODE)
    assert not valid(listing, manifest, key=KEY, code_id="d" * 64)
    # a manifest of another key or code id, with its own files in the store
    others: tuple[dict[str, Any], ...] = ({"key": OTHER_KEY}, {"code_id": "d" * 64})
    for changes in others:
        other = _manifest(data=data, rows=table.num_rows, **changes)
        store.put(rows_path(other), data)
        store.put(manifest_path(other), manifest_bytes(other))
        assert not valid(store.list(RESULTS), other, key=KEY, code_id=CODE), changes
    assert read_rows(store, manifest).equals(table)
    # a rows file that is shorter, or longer, than the manifest says
    for other_bytes in (data[:-1], data + b"\0"):
        store.put(rows_path(manifest), other_bytes)
        assert not valid(store.list(RESULTS), manifest, key=KEY, code_id=CODE)
        with pytest.raises(ValueError, match="size"):
            read_rows(store, manifest)
    # no rows file
    store.delete([rows_path(manifest)])
    assert not valid(store.list(RESULTS), manifest, key=KEY, code_id=CODE)
    with pytest.raises(FileNotFoundError):
        read_rows(store, manifest)
    # one changed byte: the size is that of the manifest, so the list part holds, and the read raises
    changed = bytearray(data)
    changed[len(changed) // 2] ^= 0x01
    store.put(rows_path(manifest), bytes(changed))
    assert valid(store.list(RESULTS), manifest, key=KEY, code_id=CODE)
    with pytest.raises(ValueError, match="SHA-256"):
        read_rows(store, manifest)


def test_a_result_with_no_file_is_done_with_its_manifest(tmp_path: Path) -> None:
    store = FolderStore(tmp_path)
    for unit, outcome in (("p1", "empty"), ("p2", "raised"), ("p3", "no_visit")):
        manifest = _manifest(unit, outcome=outcome)
        assert not valid(store.list(RESULTS), manifest, key=KEY, code_id=CODE)
        store.put(manifest_path(manifest), manifest_bytes(manifest))
        assert valid(store.list(RESULTS), manifest, key=KEY, code_id=CODE)
        with pytest.raises(ValueError, match="no rows"):
            read_rows(store, manifest)


def test_read_rows_checks_the_row_count(tmp_path: Path) -> None:
    store = FolderStore(tmp_path)
    data = write_parquet_bytes(_rows(1))
    manifest = _manifest(data=data, rows=3)  # the file has two rows
    store.put(rows_path(manifest), data)
    with pytest.raises(ValueError, match=r"2 rows.*3"):
        read_rows(store, manifest)


def test_parquet_bytes_go_to_a_table_and_back() -> None:
    table = _rows(2, frames=(5, 6, 7))
    assert write_parquet_bytes(table) == write_parquet_bytes(table)
    assert read_parquet_bytes(write_parquet_bytes(table)).equals(table)
    none = read_parquet_bytes(write_parquet_bytes(table.slice(0, 0)))
    assert none.num_rows == 0 and none.schema.equals(SCHEMA)  # a table with no row keeps its columns


# --- the refusal of a match (spec D8) ------------------------------------------------------------------------------


def _refusal(**changes: Any) -> Refusal:
    fields: dict[str, Any] = {
        "code_id": CODE,
        "match_key": MATCH,
        "job_id": "job-1",
        "reason": "key",
        "keys": {CARD: OTHER_KEY},
    }
    return Refusal(**{**fields, **changes})


def test_refusal_goes_to_bytes_and_back(tmp_path: Path) -> None:
    """A job writes the refusal of a match where the coordinator waits for a result: in the attempt folder."""
    store = FolderStore(tmp_path)
    refusal = _refusal()
    assert REFUSAL_NAME == "refusal.json"
    path = refusal_path(CODE, CARD, MATCH, KEY, "p1", 2)
    assert path == result_prefix(CODE, CARD, MATCH, KEY, "p1", 2) + REFUSAL_NAME
    store.put(path, refusal_bytes(refusal))
    assert read_refusal(store, path) == refusal
    assert refusal_bytes(refusal) == refusal_bytes(_refusal())  # the same record, the same bytes
    with pytest.raises(ValidationError):
        refusal.reason = "input"  # type: ignore[misc]
    # the same refusal is in the folder of each card and unit of its match
    other_folder = refusal_path(CODE, "shape_graphs", MATCH, OTHER_KEY, "match", 1)
    store.put(other_folder, refusal_bytes(refusal))
    assert read_refusal(store, other_folder) == refusal
    # each reason, with the keys that the job found
    for reason, keys in (("key", {CARD: OTHER_KEY}), ("input", {}), ("source_hash", {CARD: OTHER_KEY})):
        found = _refusal(reason=reason, keys=keys)
        assert Refusal.model_validate_json(refusal_bytes(found)) == found


def test_a_refusal_is_read_from_a_folder_of_its_match(tmp_path: Path) -> None:
    """A refusal of one match or code id is never taken for another, and bytes that are no refusal raise."""
    store = FolderStore(tmp_path)
    refusal = _refusal()
    for path in (
        refusal_path(CODE, CARD, 8, KEY, "p1", 1),  # the folder of another match
        refusal_path("d" * 64, CARD, MATCH, KEY, "p1", 1),  # the folder of another code id
        result_prefix(CODE, CARD, MATCH, KEY, "p1", 1) + MANIFEST_NAME,  # the name of a manifest
        f"out/proofs/{CODE}/{CARD}/{MATCH}/{KEY}/p1/1/{REFUSAL_NAME}",  # no folder of a result
        f"out/proofs1/{CODE}/{CARD}/{MATCH}/{KEY}/p1/1/{REFUSAL_NAME}",  # also not with a root of the same length
        f"{RESULTS}{CODE}/{CARD}/{MATCH}/{KEY}/p1/{REFUSAL_NAME}",  # a folder with a part less
    ):
        store.put(path, refusal_bytes(refusal))
        with pytest.raises(ValueError, match="is that of another match or is no refusal of a result"):
            read_refusal(store, path)
    path = refusal_path(CODE, CARD, MATCH, KEY, "p1", 1)
    for data in (b"", b"{}", b"not json", manifest_bytes(_manifest(outcome="empty", **NO_FILE))):
        store.put(path, data)
        with pytest.raises(ValidationError):
            read_refusal(store, path)


@pytest.mark.parametrize(
    "changes",
    [
        {"reason": "other"},
        {"reason": ""},
        {"more": 1},
        {"match_key": "seven"},
        {"keys": {CARD: 1}},
        {"job_id": None},
        {"code_id": None},
    ],
)
def test_refusal_rules(changes: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        _refusal(**changes)


def test_newest_valid_attempt(tmp_path: Path) -> None:
    store = FolderStore(tmp_path)

    def put(unit: str, attempt: int, **where: Any) -> str:
        manifest = _manifest(unit, attempt=attempt, outcome="empty", **where)
        store.put(manifest_path(manifest), manifest_bytes(manifest))
        return manifest_path(manifest)

    asked: dict[str, Any] = {"code_id": CODE, "card": CARD, "match_key": MATCH, "key": KEY, "unit": "p1"}
    assert newest_valid(store.list(RESULTS), **asked) is None
    first = put("p1", 1)
    assert newest_valid(store.list(RESULTS), **asked) == first
    put("p1", 2)
    put("p1", 9)
    tenth = put("p1", 10)  # the newest by the number, not by the text of the path
    # attempt 11 has a rows file and no manifest: its job ended before the manifest was written
    store.put(result_prefix(CODE, CARD, MATCH, KEY, "p1", 11) + ROWS_NAME, b"rows")
    # attempt 12 has a manifest with no byte
    store.put(result_prefix(CODE, CARD, MATCH, KEY, "p1", 12) + MANIFEST_NAME, b"")
    # results of another unit, card, match, key and code id, each with a higher attempt
    put("p11", 50)
    put("match", 50)
    put("p1", 50, card="shape_graphs")
    put("p1", 50, match_key=8)
    put("p1", 50, key=OTHER_KEY)
    put("p1", 50, code_id="d" * 64)
    # a file that is no manifest of an attempt
    store.put(result_prefix(CODE, CARD, MATCH, KEY, "p1", 60) + "deeper/" + MANIFEST_NAME, b"{}")
    listing = store.list(RESULTS)
    assert newest_valid(listing, **asked) == tenth
    assert newest_valid(tuple(reversed(listing)), **asked) == tenth
    of_period_2: dict[str, Any] = {**asked, "unit": "p2"}
    assert newest_valid(listing, **of_period_2) is None
    whole = manifest_path(_manifest("match", attempt=50, outcome="empty"))
    of_match: dict[str, Any] = {**asked, "unit": "match"}
    assert newest_valid(listing, **of_match) == whole


def test_by_match_gives_each_match_its_own_objects() -> None:
    """The index of a listing: the objects of one card of one match under the code id. The break: a look for a unit
    that misses an object of its match, or a match whose key starts with the key of another one."""
    paths = {
        key: [result_prefix(CODE, card, key, "key", unit, 1) + MANIFEST_NAME for unit in ("p1", "p2")]
        for key, card in ((7, "card"), (77, "card"))
    }
    other = result_prefix("another-code", "card", 7, "key", "p1", 1) + MANIFEST_NAME
    listing = [StoredObject(path, 1) for path in [*paths[7], *paths[77], other, "out/results/short", "in/code/x"]]
    found = by_match(listing, CODE)
    assert {place: [item.path for item in items] for place, items in found.items()} == {
        ("card", "7"): paths[7],
        ("card", "77"): paths[77],
    }


def test_found_manifest_applies_the_whole_rule(tmp_path: Path) -> None:
    """The newest manifest is found only when it passes `valid` too: here, when its rows file is there."""
    store = FolderStore(tmp_path)
    manifest = _manifest(data=b"rows", rows=1)
    store.put(manifest_path(manifest), manifest_bytes(manifest))

    def found() -> ResultManifest | None:
        return found_manifest(
            store.list(RESULTS),
            lambda path: read_manifest(store, path),
            code_id=CODE,
            card=CARD,
            match_key=MATCH,
            key=KEY,
            unit="p1",
        )

    assert found() is None
    store.put(rows_path(manifest), b"rows")
    assert found() == manifest


def test_next_attempt_is_above_each_attempt_folder_of_the_unit(tmp_path: Path) -> None:
    """A new launch of a unit never writes into a folder that an earlier job of the unit can still write into."""
    store = FolderStore(tmp_path)
    asked: dict[str, Any] = {"code_id": CODE, "card": CARD, "match_key": MATCH, "key": KEY, "unit": "p1"}
    assert next_attempt(store.list(RESULTS), **asked) == 1
    first = _manifest("p1", attempt=1, outcome="empty")
    store.put(manifest_path(first), manifest_bytes(first))
    assert next_attempt(store.list(RESULTS), **asked) == 2
    # attempt 9 has a rows file and no manifest: its job can still write the manifest, so the folder is taken
    store.put(result_prefix(CODE, CARD, MATCH, KEY, "p1", 9) + ROWS_NAME, b"rows")
    assert next_attempt(store.list(RESULTS), **asked) == 10  # by the number, not by the text of the path
    # attempts of another unit, card, match, key and code id, each higher
    others: tuple[dict[str, Any], ...] = (
        {"unit": "p11"},
        {"unit": "match"},
        {"card": "shape_graphs"},
        {"match_key": 8},
        {"key": OTHER_KEY},
        {"code_id": "d" * 64},
    )
    for where in others:
        fields: dict[str, Any] = {"unit": "p1", "attempt": 50, "outcome": "empty", **where}
        other = _manifest(**fields)
        store.put(manifest_path(other), manifest_bytes(other))
    # a file in the folder of the unit, which is in no attempt folder, and a folder whose name is no number
    store.put(result_prefix(CODE, CARD, MATCH, KEY, "p1", 1)[: -len("1/")] + "70", b"x")
    store.put(result_prefix(CODE, CARD, MATCH, KEY, "p1", 1)[: -len("1/")] + "80x/" + MANIFEST_NAME, b"x")
    listing = store.list(RESULTS)
    assert next_attempt(listing, **asked) == 10
    assert next_attempt(tuple(reversed(listing)), **asked) == 10
    of_match: dict[str, Any] = {**asked, "unit": "match"}
    assert next_attempt(listing, **of_match) == 51
    of_period_2: dict[str, Any] = {**asked, "unit": "p2"}
    assert next_attempt(listing, **of_period_2) == 1


# --- the join ------------------------------------------------------------------------------------------------------


def test_join_rule() -> None:
    """T1 (spec D3): the one rule of the join."""
    first, second, third = _result(1), _result(2), _result(3)
    # the rows of the units in the order of the periods, whatever the order of the results
    joined = join([third, first, second], KEY, SCHEMA)
    assert isinstance(joined, MatchBronze)
    assert joined.data.equals(pa.concat_tables([_rows(1), _rows(2), _rows(3)]))
    assert joined.data.schema.equals(SCHEMA)
    # an `empty` unit adds no row
    with_empty = join([first, _result(2, "empty"), third], KEY, SCHEMA)
    assert isinstance(with_empty, MatchBronze)
    assert with_empty.data.equals(pa.concat_tables([_rows(1), _rows(3)]))
    # `EMPTY` only when every unit is `empty`
    assert join([_result(1, "empty"), _result(2, "empty")], KEY, SCHEMA) is SkipReason.EMPTY
    assert join([_result(None, "empty")], KEY, SCHEMA) is SkipReason.EMPTY
    # one unit that raised, made no visit or is not there: not mine
    assert join([first, _result(2, "raised")], KEY, SCHEMA) is None
    assert join([first, _result(2, "no_visit")], KEY, SCHEMA) is None
    assert join([first, None], KEY, SCHEMA) is None
    assert join([_result(1, "empty"), _result(2, "raised")], KEY, SCHEMA) is None
    assert join([], KEY, SCHEMA) is None
    # a whole-match unit
    whole = join([_result(None, table=_rows(1, frames=(0, 1, 2)))], KEY, SCHEMA)
    assert isinstance(whole, MatchBronze) and whole.data.num_rows == 3
    # the rows with no key, for the comparison
    rows = joined_rows([second, first], SCHEMA)
    assert isinstance(rows, pa.Table) and rows.equals(pa.concat_tables([_rows(1), _rows(2)]))
    assert joined_rows([_result(1, "empty")], SCHEMA) is SkipReason.EMPTY
    assert joined_rows([first, None], SCHEMA) is None


def test_join_sets_the_key() -> None:
    joined = join([_result(1), _result(2)], KEY, SCHEMA)
    assert isinstance(joined, MatchBronze) and joined.source_hash == KEY


def test_join_refuses_another_schema() -> None:
    """A result with another column or another type is a refusal (spec D10), never a row of the lake."""
    renamed = _rows(2).rename_columns(["canonical_match_key", "period", "frame", "share"])
    retyped = _rows(2).set_column(2, "frame", pa.array([0, 1], pa.int64()))
    fewer = _rows(2).drop_columns(["frame"])
    more = _rows(2).append_column("more", pa.array([1, 2], pa.int32()))
    moved = _rows(2).select(["period", "canonical_match_key", "frame", "control_fraction"])
    for name, table in (("renamed", renamed), ("retyped", retyped), ("fewer", fewer), ("more", more), ("moved", moved)):
        with pytest.raises(Refused, match=r"unit p2 of.*schema"):
            join([_result(1), _result(2, table=table)], KEY, SCHEMA)
        with pytest.raises(Refused, match=r"unit match of.*schema"):
            join([_result(None, table=table)], KEY, SCHEMA)  # also with one unit: the schema is that of the card
        with pytest.raises(Refused, match="schema"):
            joined_rows([_result(2, table=table)], SCHEMA)
        assert name
    # a column that can hold no null in the card's schema and the same type: the schema of the card
    strict = pa.schema([pa.field(field.name, field.type, nullable=False) for field in SCHEMA])
    of_card = join([_result(1), _result(2)], KEY, strict)
    assert isinstance(of_card, MatchBronze) and of_card.data.schema.equals(strict)
    assert not _rows(1).schema.equals(strict)


def test_join_refuses_a_result_of_another_key() -> None:
    with pytest.raises(Refused, match="key"):
        join([_result(1), _result(2, key=OTHER_KEY)], KEY, SCHEMA)


def test_join_refuses_units_that_do_not_fit() -> None:
    """These are errors of the caller, not of a job: units of two forms, one period twice, two cards or two matches,
    and a `rows` result whose rows were not read."""
    with pytest.raises(ValueError, match="whole match"):
        join([_result(None), _result(1)], KEY, SCHEMA)
    with pytest.raises(ValueError, match="twice"):
        join([_result(1), _result(1)], KEY, SCHEMA)
    other_card = _result(2)
    other_card = UnitResult(other_card.unit, "shape_graphs", other_card.manifest, other_card.rows)
    with pytest.raises(ValueError, match="more than one card"):
        join([_result(1), other_card], KEY, SCHEMA)
    other_match = _result(2)
    moved = Unit(match_key=8, provider="idsse", period=2, cards=(CARD,), player_rows=1)
    with pytest.raises(ValueError, match="more than one match"):
        join([_result(1), UnitResult(moved, CARD, other_match.manifest, other_match.rows)], KEY, SCHEMA)
    unread = _result(2)
    with pytest.raises(ValueError, match="not read"):
        join([_result(1), UnitResult(unread.unit, CARD, unread.manifest, None)], KEY, SCHEMA)
