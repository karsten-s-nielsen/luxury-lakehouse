"""The result of a unit: its manifest, the rule of "done", and the join of the units of a card (delegation spec D3,
D8, D15).

A unit writes one result for each card that it computes, in the folder `layout.result_prefix` of its attempt: a rows
file when the outcome is `rows`, and a manifest last. The store decides what is done:

- the list part (`valid`): the manifest is there, it has the key and the code id that the fan-out expects, and the
  rows file has the size that the manifest gives;
- the read part (`read_rows`): the bytes have the SHA-256 and the row count of the manifest.

A manifest is read from the path that its own fields give (`read_manifest`). So a result of one unit, match, card,
key or code id is never taken for another.

A job that must compute no unit of a match writes a refusal in place of the results of that match (`Refusal`): the
same record in the attempt folder of each card of each unit of the match in the job.

The join (`join`) has one rule (spec D3): the rows of the units in the order of the periods; no row for an `empty`
unit; `SkipReason.EMPTY` only when every unit is `empty`; None ("not mine") when one unit raised, made no visit or is
not there. A manifest holds counts, times and names. It holds no value of the data.
"""

from __future__ import annotations

import dataclasses
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Final, Literal

import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, NonNegativeFloat, NonNegativeInt, model_validator

from lakehouse.bronze.arrow import read_parquet_bytes
from lakehouse.compute.base import MatchBronze, SkipReason
from lakehouse.compute.recorder import ItemKind, PhaseName
from lakehouse.delegate.layout import result_path, result_prefix, results_prefix, unit_prefix
from lakehouse.hashing import SHA256_HEX, checked_bytes

if TYPE_CHECKING:
    from lakehouse.delegate.plan import Unit
    from lakehouse.delegate.ports import ObjectReader, StoredObject

__all__ = [
    "MANIFEST_NAME",
    "NO_RESULT",
    "REFUSAL_NAME",
    "ROWS_NAME",
    "CountEntry",
    "Outcome",
    "Refusal",
    "RefusalReason",
    "Refused",
    "ResultManifest",
    "UnitResult",
    "by_match",
    "found_manifest",
    "join",
    "joined_rows",
    "manifest_bytes",
    "manifest_path",
    "newest_valid",
    "next_attempt",
    "read_manifest",
    "read_refusal",
    "read_rows",
    "refusal_bytes",
    "refusal_path",
    "rows_path",
    "valid",
    "with_rows",
]

#: The manifest of a result: written last, so a result with a manifest is complete.
MANIFEST_NAME: Final = "manifest.json"
#: The rows of a result with the outcome `rows`.
ROWS_NAME: Final = "rows.parquet"
#: The refusal of a match, in an attempt folder in place of a result.
REFUSAL_NAME: Final = "refusal.json"

#: How a unit ended for one card: it gave rows, it gave none, the step raised, or the step visited no match.
Outcome = Literal["rows", "empty", "raised", "no_visit"]
#: Why a job computes no unit of a match: the key check found another key, a file of the mount does not have the
#: bytes of its manifest, or the step gave another `source_hash` than the expected key with its rows.
RefusalReason = Literal["key", "input", "source_hash"]
#: The outcomes that give no result of the match: the answer of the fan-out is "not mine" (spec D3).
NO_RESULT: Final[frozenset[str]] = frozenset({"raised", "no_visit"})

_ATTEMPT: Final = re.compile(r"[1-9][0-9]*")


class Refused(Exception):  # noqa: N818 - a state of a result that ends a fan-out (`delegate_refused`)
    """A result that the coordinator must not take: it has another key or another schema than the coordinator
    expects (spec D10)."""


class CountEntry(BaseModel):
    """One item count of the card of a result: `recorder.ItemCount` without its card."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: ItemKind
    reason: str
    items: NonNegativeInt


class ResultManifest(BaseModel):
    """What a unit says about its result for one card (spec D8)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    key: str  # the key that the coordinator expects for the card
    code_id: str
    card: str
    match_key: int
    unit: str  # `Unit.name`
    attempt: int = Field(ge=1)
    job_id: str
    outcome: Outcome
    error_type: Annotated[str, Field(min_length=1)] | None  # the class name of the exception of a `raised` unit
    rows: NonNegativeInt
    size: NonNegativeInt  # of the rows file
    sha256: str | None  # of the rows file
    counts: tuple[CountEntry, ...]
    seconds: Mapping[PhaseName, NonNegativeFloat]
    peak_bytes: NonNegativeInt | None  # None on a host that gives no peak (Windows)
    cpu_model: str
    library_versions: Mapping[str, str]

    @model_validator(mode="after")
    def _outcome_rules(self) -> ResultManifest:
        has_file = self.outcome == "rows"
        if (self.rows > 0, self.size > 0, self.sha256 is not None) != (has_file, has_file, has_file):
            raise ValueError("a result has rows, a size and a SHA-256 when its outcome is `rows`, and only then")
        if self.sha256 is not None and not SHA256_HEX.fullmatch(self.sha256):
            raise ValueError("the SHA-256 of a result is 64 hexadecimal digits")
        if (self.error_type is not None) != (self.outcome == "raised"):
            raise ValueError("a result has an error type when its outcome is `raised`, and only then")
        return self


class Refusal(BaseModel):
    """What a job says when it computes no unit of a match (spec D8). It holds keys and names, and no value of the
    data."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    code_id: str
    match_key: int
    job_id: str
    reason: RefusalReason
    keys: Mapping[str, str]  # card -> the key that the job found, for each card whose key is not the expected one


@dataclass(frozen=True)
class UnitResult:
    """The result of one unit for one card, as the fan-out holds it after its reads."""

    unit: Unit
    card: str
    manifest: ResultManifest
    rows: pa.Table | None  # None for `empty`, `raised` and `no_visit`


# --- the paths and the bytes ---------------------------------------------------------------------------------------


def _folder(manifest: ResultManifest) -> str:
    return result_prefix(
        manifest.code_id, manifest.card, manifest.match_key, manifest.key, manifest.unit, manifest.attempt
    )


def manifest_path(manifest: ResultManifest) -> str:
    """The path of the manifest of a result, from its own fields."""
    return _folder(manifest) + MANIFEST_NAME


def rows_path(manifest: ResultManifest) -> str:
    """The path of the rows file of a result."""
    return _folder(manifest) + ROWS_NAME


def manifest_bytes(manifest: ResultManifest) -> bytes:
    """The manifest as the bytes that a unit writes."""
    return manifest.model_dump_json().encode()


def read_manifest(store: ObjectReader, path: str) -> ResultManifest:
    """The manifest at `path`. It raises a `ValueError` for bytes that are no manifest, and for a manifest whose
    fields give another path: that is the manifest of another result."""
    manifest = ResultManifest.model_validate_json(store.read(path))
    if manifest_path(manifest) != path:
        raise ValueError(f"the manifest at {path} is that of another result")
    return manifest


def refusal_path(code_id: str, card: str, match_key: int, key: str, unit: str, attempt: int) -> str:
    """The path of the refusal of a match in the attempt folder of one unit, for one card."""
    return result_prefix(code_id, card, match_key, key, unit, attempt) + REFUSAL_NAME


def refusal_bytes(refusal: Refusal) -> bytes:
    """The refusal as the bytes that a job writes."""
    return refusal.model_dump_json().encode()


def read_refusal(store: ObjectReader, path: str) -> Refusal:
    """The refusal at `path`. It raises a `ValueError` for bytes that are no refusal, and for a refusal that is not in
    an attempt folder of its own match and code id."""
    refusal = Refusal.model_validate_json(store.read(path))
    at = result_path(path)
    if at is None or (at.code_id, at.match_key, at.name) != (refusal.code_id, str(refusal.match_key), REFUSAL_NAME):
        raise ValueError(f"the refusal at {path} is that of another match or is no refusal of a result")
    return refusal


# --- done is a file ------------------------------------------------------------------------------------------------


def by_match(listing: Sequence[StoredObject], code_id: str) -> dict[tuple[str, str], list[StoredObject]]:
    """The listed objects of the results under a code id, by the card and the match key as its path gives them. So a
    look for one unit reads the objects of its own match only."""
    root = results_prefix(code_id)
    found: dict[tuple[str, str], list[StoredObject]] = {}
    for item in listing:
        at = result_path(item.path) if item.path.startswith(root) else None
        if at is not None:
            found.setdefault((at.card, at.match_key), []).append(item)
    return found


def valid(listing: Sequence[StoredObject], manifest: ResultManifest, *, key: str, code_id: str) -> bool:
    """The list part of "done": the manifest has the key and the code id that the fan-out expects, the listing holds
    it, and for the outcome `rows` the listing holds the rows file with the size of the manifest."""
    if manifest.key != key or manifest.code_id != code_id:
        return False
    of_manifest, of_rows = manifest_path(manifest), rows_path(manifest)
    has_manifest = False
    has_rows = manifest.outcome != "rows"
    for item in listing:
        if item.path == of_manifest:
            has_manifest = True
        elif item.path == of_rows:
            has_rows = item.size == manifest.size
    return has_manifest and has_rows


def _attempts(
    listing: Sequence[StoredObject], *, code_id: str, card: str, match_key: int, key: str, unit: str
) -> Iterator[tuple[int, str, int]]:
    """Each object of the listing in an attempt folder of a unit: the number of the attempt, the name and the size."""
    base = unit_prefix(code_id, card, match_key, key, unit)
    for item in listing:
        if item.path.startswith(base):
            attempt, _, name = item.path[len(base) :].partition("/")
            if name and _ATTEMPT.fullmatch(attempt):
                yield int(attempt), name, item.size


def newest_valid(
    listing: Sequence[StoredObject], *, code_id: str, card: str, match_key: int, key: str, unit: str
) -> str | None:
    """The manifest path of the newest attempt of a unit that has a manifest in the listing, or None.

    An attempt with no manifest is passed over: its job ended before the last write. So is a manifest with no byte.
    `found_manifest` reads the manifest and asks `valid` for the rest of the rule."""
    attempts = _attempts(listing, code_id=code_id, card=card, match_key=match_key, key=key, unit=unit)
    newest = max((attempt for attempt, name, size in attempts if name == MANIFEST_NAME and size > 0), default=0)
    return result_prefix(code_id, card, match_key, key, unit, newest) + MANIFEST_NAME if newest else None


def found_manifest(
    listing: Sequence[StoredObject],
    read: Callable[[str], ResultManifest | None],
    *,
    code_id: str,
    card: str,
    match_key: int,
    key: str,
    unit: str,
) -> ResultManifest | None:
    """The manifest of the valid result of a unit for one card, by the list part of "done" (spec D15), or None. `read`
    gives the manifest at a path, or None for bytes that are no manifest of a result."""
    path = newest_valid(listing, code_id=code_id, card=card, match_key=match_key, key=key, unit=unit)
    found = None if path is None else read(path)
    return found if found is not None and valid(listing, found, key=key, code_id=code_id) else None


def next_attempt(
    listing: Sequence[StoredObject], *, code_id: str, card: str, match_key: int, key: str, unit: str
) -> int:
    """The number of the next attempt of a unit for one card: one more than the highest attempt folder of the unit
    that holds an object of the listing, and 1 when the unit has none. An attempt with no manifest counts: a job that
    ended early can still write into its folder, so no later job gets the same one."""
    attempts = _attempts(listing, code_id=code_id, card=card, match_key=match_key, key=key, unit=unit)
    return max((attempt for attempt, _name, _size in attempts), default=0) + 1


def read_rows(store: ObjectReader, manifest: ResultManifest) -> pa.Table:
    """The rows of a result, from bytes that have the size, the SHA-256 and the row count of the manifest. Other
    bytes raise a `ValueError`; a file that is not there raises the `FileNotFoundError` of the store."""
    if manifest.outcome != "rows":
        raise ValueError(f"a result with the outcome `{manifest.outcome}` has no rows file")
    path = rows_path(manifest)
    data = checked_bytes(store.read(path), name=path, size=manifest.size, sha256=manifest.sha256)
    table = read_parquet_bytes(data)
    if table.num_rows != manifest.rows:
        raise ValueError(f"{path}: the file has {table.num_rows} rows, and the manifest says {manifest.rows}")
    return table


def with_rows(store: ObjectReader, result: UnitResult) -> UnitResult:
    """The result with its rows, which are read and checked now (`read_rows`). A result with another outcome than
    `rows` has none."""
    if result.manifest.outcome != "rows":
        return result
    return dataclasses.replace(result, rows=read_rows(store, result.manifest))


# --- the join ------------------------------------------------------------------------------------------------------


def _fit(units: Sequence[UnitResult]) -> None:
    """Raise for units that are not the units of one card of one match. That is an error of the caller."""
    if len({unit.card for unit in units}) > 1:
        raise ValueError("a join got units of more than one card")
    if len({unit.unit.match_key for unit in units}) > 1:
        raise ValueError("a join got units of more than one match")
    periods = [unit.unit.period for unit in units]
    if None in periods and len(periods) > 1:
        raise ValueError("a join got a unit of the whole match and one more unit of that match")
    for period in periods:
        if periods.count(period) > 1:
            raise ValueError(f"a join got the period {period} twice")


def joined_rows(units: Sequence[UnitResult | None], schema: pa.Schema) -> pa.Table | SkipReason | None:
    """The rows of one card of one match from its units, by the rule of spec D3. `units` has one entry for each unit
    of the match, and None for a unit that has no valid result. `schema` is the output schema of the card.

    The answer is None ("not mine") when a unit is not there, raised or made no visit, and when there is no unit. It
    is `SkipReason.EMPTY` when every unit is `empty`. Else it is the rows of the `rows` units in the order of the
    periods, with the schema of the card. Rows with another column name, another column type or another column
    order raise `Refused`."""
    found = [unit for unit in units if unit is not None]
    if not found or len(found) != len(units):
        return None
    _fit(found)
    if any(unit.manifest.outcome in NO_RESULT for unit in found):
        return None
    with_rows = sorted(
        (unit for unit in found if unit.manifest.outcome == "rows"),
        key=lambda unit: -1 if unit.unit.period is None else unit.unit.period,
    )
    if not with_rows:
        return SkipReason.EMPTY
    wanted = [(field.name, field.type) for field in schema]
    tables: list[pa.Table] = []
    for unit in with_rows:
        if unit.rows is None:
            raise ValueError(f"the rows of the unit {unit.unit.name} were not read")
        if [(field.name, field.type) for field in unit.rows.schema] != wanted:
            raise Refused(
                f"the result of the unit {unit.unit.name} of the match {unit.unit.match_key} has another schema than "
                f"the card {unit.card}"
            )
        tables.append(unit.rows.cast(schema))
    return pa.concat_tables(tables)


def join(units: Sequence[UnitResult | None], key: str, schema: pa.Schema) -> MatchBronze | SkipReason | None:
    """What the fan-out gives the loop for one card of one match (spec D3): the joined rows with the coordinator's
    key as `source_hash`, `SkipReason.EMPTY`, or None for "not mine". A result of another key raises `Refused`."""
    for unit in units:
        if unit is not None and unit.manifest.key != key:
            raise Refused(f"the result of the unit {unit.unit.name} of the match {unit.unit.match_key} has another key")
    rows = joined_rows(units, schema)
    return MatchBronze(rows, key) if isinstance(rows, pa.Table) else rows
