"""The comparison of the rows of the jobs with the rows of the local loop, and the classes that a comparison covers
(delegation spec D9).

A comparison takes one card of one match: the local result of the loop and the results of the units. Both sides are
read by the column names of the card's output schema and sorted by every column that is not `control_fraction`, then
by `control_fraction`. The row counts must be equal. Row by row, every column must be equal; `control_fraction` can
differ by the tolerance at most. A few rows can differ by more, up to one cell of the grid of a frame
(`CPU_MODEL_TOLERANCE` and the two numbers beside it, in `compute.backend`).
The rule needs no unique key, so a repeated `action_id` gives no false difference and hides no lost row (spec R36).

A comparison covers the classes of its units only when the local side has rows and the rule holds. A local result
with no row, an abandoned visit, a card that was current and an interrupted file open cover nothing and are no
mismatch. The work is done on columns (`pyarrow.compute`): no value of a row comes into Python.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Final

import pyarrow as pa
import pyarrow.compute as _compute

from lakehouse.compute.backend import CPU_MODEL_CELL_ROWS, CPU_MODEL_CELL_TOLERANCE, CPU_MODEL_TOLERANCE
from lakehouse.compute.base import LocalFailure, LocalResult, MatchBronze, SkipReason
from lakehouse.delegate.plan import UnitForm
from lakehouse.delegate.results import NO_RESULT, UnitResult, joined_rows

__all__ = [
    "TOLERANCE_COLUMN",
    "Comparison",
    "CoverClass",
    "classes_of",
    "compare_card",
    "compare_joined",
    "same_order",
]

#: The functions of `pyarrow.compute`. Their stubs take no column whose value type is not known, so the calls of this
#: module are not typed; each function below gives its result a type.
pc: Any = _compute
#: The one column that can differ between two CPU models (spec D9, R17).
TOLERANCE_COLUMN: Final = "control_fraction"


@dataclass(frozen=True)
class CoverClass:
    """The class of a unit result: a passed comparison covers the classes of its units (spec D9)."""

    card: str
    provider: str
    form: UnitForm
    cpu_model: str


@dataclass(frozen=True)
class Comparison:
    """The end of the comparison of one card of one match."""

    passed: bool
    covers: bool  # False for a local `EMPTY` or `DONE`, a card with no local result and an interrupted open
    largest_difference: float  # of `control_fraction`, over the rows that have a number on both sides
    reason: str  # "" when it passed
    cell_rows: int = 0  # the rows that differ by more than `CPU_MODEL_TOLERANCE`


#: A comparison that is no mismatch and covers no class.
_NOTHING: Final = Comparison(passed=True, covers=False, largest_difference=0.0, reason="")


def classes_of(units: Sequence[UnitResult], provider: str) -> frozenset[CoverClass]:
    """The classes of the unit results of one match of `provider`."""
    return frozenset(
        CoverClass(
            card=unit.card,
            provider=provider,
            form=unit.unit.form,
            cpu_model=unit.manifest.cpu_model,
        )
        for unit in units
    )


def compare_card(local: LocalResult | None, units: Sequence[UnitResult | None], schema: pa.Schema) -> Comparison:
    """Compare one card of one match. `local` is None when the visit settled no result for the card (an abandoned
    visit). `units` has one entry for each unit of the match, and None for a unit with no valid result. `schema` is
    the output schema of the card. A unit result with another schema raises `results.Refused`."""
    if local is None or local is SkipReason.DONE:
        return _NOTHING
    if isinstance(local, LocalFailure):
        settled = bool(units) and all(unit is not None and unit.manifest.outcome not in NO_RESULT for unit in units)
        if local.interrupted_open or not settled:
            return _NOTHING
        return _mismatch(f"the local loop failed with {local.error_type}, and each unit gave a result")
    rows = local.data if isinstance(local, MatchBronze) else None
    return compare_joined(rows, joined_rows(units, schema), schema, origin="the local loop gave")


def compare_joined(
    local: pa.Table | None, joined: pa.Table | SkipReason | None, schema: pa.Schema, *, origin: str
) -> Comparison:
    """Compare the rows of one card of one match with the joined rows of its units (`results.joined_rows`). `origin`
    says in the text of a mismatch where `local` is from. A comparison with no row on both sides, or with a unit that
    gave no result, is no mismatch and covers no class."""
    if joined is None:
        return _NOTHING
    local_rows = 0 if local is None else local.num_rows
    job_rows = joined.num_rows if isinstance(joined, pa.Table) else 0
    if local is not None and isinstance(joined, pa.Table) and local_rows == job_rows > 0:
        return _compare_rows(local, joined, schema)
    if not local_rows and not job_rows:
        return _NOTHING
    return _mismatch(f"{origin} {_count(local_rows)}, and the units gave {_count(job_rows)}")


def _count(rows: int) -> str:
    return f"{rows} rows" if rows else "no row"


def _mismatch(reason: str, largest_difference: float = 0.0, cell_rows: int = 0) -> Comparison:
    return Comparison(
        passed=False, covers=False, largest_difference=largest_difference, reason=reason, cell_rows=cell_rows
    )


def _compare_rows(local: pa.Table, job: pa.Table, schema: pa.Schema) -> Comparison:
    """The rule of the rows, for two tables with the same number of rows, which is above zero."""
    names = [field.name for field in schema]
    exact = [name for name in names if name != TOLERANCE_COLUMN]
    keys = [(name, "ascending") for name in (*exact, *(name for name in names if name == TOLERANCE_COLUMN))]
    left, right = (table.take(pc.sort_indices(table, sort_keys=keys)) for table in (local, job))
    return _compare_in_place(left, right, names)


def same_order(local: pa.Table, job: pa.Table, schema: pa.Schema) -> bool:
    """Whether the rows of `job` are in the order of the rows of `local`: the rule of the rows with no sort. The two
    tables are read by the column names of `schema`. Another row count is no equal order, and two tables with no row
    have one. The order is no part of the rule of spec D9; a proof reports it (spec U11)."""
    if local.num_rows != job.num_rows:
        return False
    if not local.num_rows:
        return True
    return _compare_in_place(local, job, [field.name for field in schema]).passed


def _compare_in_place(left: pa.Table, right: pa.Table, names: Sequence[str]) -> Comparison:
    """The rule of the rows for two tables in the order that they have: row `n` of one against row `n` of the other.
    The tables have the same number of rows, which is above zero."""
    for name in names:
        if name != TOLERANCE_COLUMN and not _equal(left[name], right[name]):
            return _mismatch(f"the column `{name}` differs")
    if TOLERANCE_COLUMN not in names:
        return Comparison(passed=True, covers=True, largest_difference=0.0, reason="")
    same_kind, largest, above = _difference(left[TOLERANCE_COLUMN], right[TOLERANCE_COLUMN])
    if not same_kind:
        return _mismatch(f"`{TOLERANCE_COLUMN}` has a number on one side only in a row", largest)
    most = left.num_rows // CPU_MODEL_CELL_ROWS
    if above > most or (above and largest > CPU_MODEL_CELL_TOLERANCE):
        return _mismatch(
            f"`{TOLERANCE_COLUMN}` differs by {largest:.3g}, above the tolerance {CPU_MODEL_TOLERANCE:g}, in {above} "
            f"of {left.num_rows} rows; at most {most} rows can differ by more, up to {CPU_MODEL_CELL_TOLERANCE:g}",
            largest,
            above,
        )
    return Comparison(passed=True, covers=True, largest_difference=largest, reason="", cell_rows=above)


def _true(values: pa.ChunkedArray) -> bool:
    """True when every value is true. The column has a row and no null (`_compare_in_place` gets tables with
    rows)."""
    return bool(pc.all(values).as_py())


def _nan(values: pa.ChunkedArray) -> pa.ChunkedArray:
    """Where a float column holds a NaN. A null is no NaN."""
    return pc.fill_null(pc.is_nan(values), False)


def _equal(left: pa.ChunkedArray, right: pa.ChunkedArray) -> bool:
    """True when the two columns are equal row by row. A null equals a null, and a NaN equals a NaN."""
    same = pc.fill_null(pc.equal(left, right), False)
    if pa.types.is_floating(left.type):
        same = pc.or_(same, pc.and_(_nan(left), _nan(right)))
    return _true(pc.or_(same, pc.and_(pc.is_null(left), pc.is_null(right))))


def _difference(left: pa.ChunkedArray, right: pa.ChunkedArray) -> tuple[bool, float, int]:
    """For the tolerance column: whether each row has a number on both sides or on neither (a null with a null, a
    NaN with a NaN), the largest absolute difference of the rows with a number on both sides, and the number of
    those rows whose difference is above `CPU_MODEL_TOLERANCE`."""
    same_kind = _true(
        pc.and_(pc.equal(pc.is_null(left), pc.is_null(right)), pc.equal(_nan(left), _nan(right))),
    )
    difference = pc.abs(pc.subtract(left, right))
    numbers = pc.if_else(pc.is_nan(difference), pa.scalar(None, difference.type), difference)
    largest = pc.max(numbers).as_py()
    above = pc.sum(pc.greater(numbers, CPU_MODEL_TOLERANCE)).as_py()
    return same_kind, 0.0 if largest is None else float(largest), above or 0
