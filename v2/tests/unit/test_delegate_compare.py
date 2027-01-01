"""The comparison of the rows of a job with the rows of the local loop (delegation spec D9; tests T25, T26, T27,
T47; plan Task 7).

A comparison takes one card of one match. Both sides are sorted by every column that is not `control_fraction`, and
then by `control_fraction`. The row counts must be equal, and every column must be equal row by row;
`control_fraction` can differ by the tolerance at most. A comparison covers the classes of its units only when the
local side has rows and the rule holds.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from lakehouse.compute.backend import CPU_MODEL_CELL_ROWS, CPU_MODEL_CELL_TOLERANCE, CPU_MODEL_TOLERANCE
from lakehouse.compute.base import LocalFailure, MatchBronze, SkipReason
from lakehouse.compute.line_breaking import LINE_BREAKING_SCHEMA
from lakehouse.compute.pitch_control import PITCH_CONTROL_SCHEMA
from lakehouse.delegate import compare
from lakehouse.delegate.compare import (
    Comparison,
    CoverClass,
    classes_of,
    compare_card,
    same_order,
)
from lakehouse.delegate.plan import Unit
from lakehouse.delegate.results import CountEntry, Outcome, Refused, ResultManifest, UnitResult

KEY, MATCH, HOME, AWAY = "a" * 64, 7, 100, 200
EPYC, XEON = "AMD EPYC 7R13", "Intel Xeon Platinum 8375C"
NOTHING = Comparison(passed=True, covers=False, largest_difference=0.0, reason="")


def _pitch(period: int, frames: Sequence[int] = (0, 1, 2), *, shift: float = 0.0) -> pa.Table:
    """The pitch control rows of one period: one row for each frame and team."""
    rows = [(frame, team) for frame in frames for team in (HOME, AWAY)]
    return pa.Table.from_pydict(
        {
            "canonical_match_key": [MATCH] * len(rows),
            "period": [period] * len(rows),
            "frame": [frame for frame, _team in rows],
            "canonical_team_key": [team for _frame, team in rows],
            "control_fraction": [
                (0.5 + 0.01 * frame + 0.1 * period + shift) if team == HOME else (0.5 - 0.01 * frame - 0.1 * period)
                for frame, team in rows
            ],
        },
        schema=PITCH_CONTROL_SCHEMA,
    )


def _lines(actions: Sequence[int], period: int = 1) -> pa.Table:
    """Line-breaking rows: one row for each action id of the list. An id can be in the list twice (spec R36)."""
    return pa.Table.from_pydict(
        {
            "canonical_match_key": [MATCH] * len(actions),
            "period_id": [period] * len(actions),
            "action_id": list(actions),
            "canonical_player_key": [10 + action for action in actions],
            "line_break": [action % 2 == 0 for action in actions],
            "lines_broken": [action % 3 for action in actions],
            "line_breaking_type": [None if action % 2 else "through" for action in actions],
        },
        schema=LINE_BREAKING_SCHEMA,
    )


def _unit(
    period: int | None,
    table: pa.Table | None = None,
    *,
    outcome: Outcome = "rows",
    cpu_model: str = EPYC,
    card: str = "pitch_control",
) -> UnitResult:
    unit = Unit(match_key=MATCH, provider="idsse", period=period, cards=(card,), player_rows=100)
    rows = table if outcome == "rows" else None
    assert (rows is not None) == (outcome == "rows")
    manifest = ResultManifest(
        key=KEY,
        code_id="c" * 64,
        card=card,
        match_key=MATCH,
        unit=unit.name,
        attempt=1,
        job_id="job-1",
        outcome=outcome,
        error_type="ValueError" if outcome == "raised" else None,
        rows=rows.num_rows if rows is not None else 0,
        size=1 if rows is not None else 0,
        sha256="0" * 64 if rows is not None else None,
        counts=(CountEntry(kind="input", reason="", items=1),),
        seconds={"build": 1.0},
        peak_bytes=None,
        cpu_model=cpu_model,
        library_versions={},
    )
    return UnitResult(unit=unit, card=card, manifest=manifest, rows=rows)


def _shuffled(table: pa.Table) -> pa.Table:
    """The same rows in another order, which is the same for each run."""
    order = sorted(range(table.num_rows), key=lambda index: (index * 7919) % 101)
    assert order != list(range(table.num_rows))
    return table.take(order)


def _local(*tables: pa.Table) -> MatchBronze:
    return MatchBronze(pa.concat_tables(tables), KEY)


def _changed(table: pa.Table, row: int, column: str, value: Any) -> pa.Table:
    values: list[Any] = table[column].to_pylist()
    values[row] = value
    position = table.schema.get_field_index(column)
    return table.set_column(position, table.schema.field(column), pa.array(values, table.schema.field(column).type))


# --- the rule of the rows ------------------------------------------------------------------------------------------


def test_equal_rows_pass() -> None:
    local = _local(_shuffled(pa.concat_tables([_pitch(1), _pitch(2)])))
    found = compare_card(local, [_unit(2, _shuffled(_pitch(2))), _unit(1, _pitch(1))], PITCH_CONTROL_SCHEMA)
    assert found == Comparison(passed=True, covers=True, largest_difference=0.0, reason="")
    # a whole-match unit
    whole = compare_card(local, [_unit(None, pa.concat_tables([_pitch(2), _pitch(1)]))], PITCH_CONTROL_SCHEMA)
    assert whole == Comparison(passed=True, covers=True, largest_difference=0.0, reason="")
    # a card with no `control_fraction`
    lines = compare_card(
        _local(_shuffled(_lines(range(12)))), [_unit(1, _lines(range(12)), card="line_breaking")], LINE_BREAKING_SCHEMA
    )
    assert lines == Comparison(passed=True, covers=True, largest_difference=0.0, reason="")


def test_tolerance() -> None:
    assert CPU_MODEL_TOLERANCE == 1e-6
    local = _local(_pitch(1), _pitch(2))
    near = compare_card(local, [_unit(1, _pitch(1, shift=9e-7)), _unit(2, _pitch(2))], PITCH_CONTROL_SCHEMA)
    assert near.passed and near.covers and near.reason == ""
    assert near.largest_difference == pytest.approx(9e-7, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]
    far = compare_card(local, [_unit(1, _pitch(1, shift=1.1e-6)), _unit(2, _pitch(2))], PITCH_CONTROL_SCHEMA)
    assert not far.passed and not far.covers
    assert far.largest_difference == pytest.approx(1.1e-6, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]
    assert "control_fraction" in far.reason and "1.1" in far.reason and "1e-06" in far.reason
    # a difference of the tolerance itself passes: "at most"
    edge_local = _local(_changed(_pitch(1), 0, "control_fraction", 0.0))
    edge = compare_card(edge_local, [_unit(1, _changed(_pitch(1), 0, "control_fraction", 1e-6))], PITCH_CONTROL_SCHEMA)
    assert edge.passed and edge.largest_difference == 1e-6
    # equal rows have the difference 0.0: the proof of the period units reads it
    same = compare_card(local, [_unit(1, _pitch(1)), _unit(2, _pitch(2))], PITCH_CONTROL_SCHEMA)
    assert same == Comparison(True, True, 0.0, "")


def _many(rows: int, changes: Mapping[int, float] | None = None) -> pa.Table:
    """`rows` rows of one period, one team in each frame, with `changes` added to the value of the named rows."""
    values = [0.5 + (changes or {}).get(row, 0.0) for row in range(rows)]
    return pa.Table.from_pydict(
        {
            "canonical_match_key": [MATCH] * rows,
            "period": [1] * rows,
            "frame": list(range(rows)),
            "canonical_team_key": [HOME] * rows,
            "control_fraction": values,
        },
        schema=PITCH_CONTROL_SCHEMA,
    )


def _compared(rows: int, changes: Mapping[int, float]) -> Comparison:
    return compare_card(_local(_many(rows)), [_unit(1, _many(rows, changes))], PITCH_CONTROL_SCHEMA)


def test_a_few_rows_can_have_a_switched_grid_cell() -> None:
    """P22: one row in 10,000 can differ by more than the tolerance, up to one of the 1,600 grid cells of a frame.
    The break: a match with one such frame, as three of 169 in run 3, fails a run and blocks the step."""
    assert (CPU_MODEL_CELL_TOLERANCE, CPU_MODEL_CELL_ROWS) == (1 / 1600, 10_000)
    two = _compared(20_000, {3: 4.3e-5, 11_000: -4.3e-5, 7: 9e-7})  # the two teams of a frame differ together
    assert (two.passed, two.covers, two.cell_rows, two.reason) == (True, True, 2, "")
    assert two.largest_difference == pytest.approx(4.3e-5, rel=1e-6)  # pyright: ignore[reportUnknownMemberType]
    # one row more than one in 10,000
    three = _compared(20_000, {3: 4.3e-5, 11_000: -4.3e-5, 12_000: 1.1e-6})
    assert (three.passed, three.covers, three.cell_rows) == (False, False, 3)
    assert "3 of 20000 rows" in three.reason and "at most 2" in three.reason and "1e-06" in three.reason
    # the share is of whole rows: a match with fewer than 10,000 rows can have no such row
    assert _compared(10_000, {3: 4.3e-5}).passed
    assert not _compared(9_999, {3: 4.3e-5}).passed


def test_a_switched_grid_cell_has_a_limit() -> None:
    """A row above the size of one grid cell is a mismatch, also when it is the only one."""
    local = _local(_changed(_many(20_000), 5, "control_fraction", 0.0))

    def one(value: float) -> Comparison:
        job = _changed(_many(20_000), 5, "control_fraction", value)
        return compare_card(local, [_unit(1, job)], PITCH_CONTROL_SCHEMA)

    assert one(1 / 1600).covers
    above = one(6.26e-4)
    assert not above.passed and not above.covers
    assert "0.000626" in above.reason and "0.000625" in above.reason


def test_another_float_column_has_no_tolerance() -> None:
    schema = PITCH_CONTROL_SCHEMA.append(pa.field("pressure", pa.float64()))
    table = _pitch(1).append_column(pa.field("pressure", pa.float64()), pa.array([0.5] * 6, pa.float64()))
    same = compare_card(MatchBronze(table, KEY), [_unit(1, table)], schema)
    assert same.passed and same.covers
    other = compare_card(MatchBronze(table, KEY), [_unit(1, _changed(table, 3, "pressure", 0.5 + 1e-12))], schema)
    assert not other.passed and not other.covers
    assert "pressure" in other.reason and "control_fraction" not in other.reason
    # a NaN in that column equals a NaN, and no number
    with_nan = _changed(table, 3, "pressure", float("nan"))
    assert compare_card(MatchBronze(with_nan, KEY), [_unit(1, with_nan)], schema).covers
    one_nan = compare_card(MatchBronze(table, KEY), [_unit(1, with_nan)], schema)
    assert not one_nan.passed and "pressure" in one_nan.reason


def test_rows_are_paired_by_the_other_columns_first() -> None:
    """`control_fraction` is the last sort key. So a difference inside the tolerance never pairs a row with the row
    of another frame, and two rows that are equal in every other column are paired by their values."""

    def rows(frames: Sequence[int], values: Sequence[float]) -> pa.Table:
        return pa.Table.from_pydict(
            {
                "canonical_match_key": [MATCH] * len(frames),
                "period": [1] * len(frames),
                "frame": list(frames),
                "canonical_team_key": [HOME] * len(frames),
                "control_fraction": list(values),
            },
            schema=PITCH_CONTROL_SCHEMA,
        )

    # by `control_fraction` alone, the job's frame 0 comes after its frame 1
    near = compare_card(
        MatchBronze(rows([0, 1], [0.5, 0.5 + 5e-7]), KEY),
        [_unit(1, rows([0, 1], [0.5 + 8e-7, 0.5 + 5e-7]))],
        PITCH_CONTROL_SCHEMA,
    )
    assert near.covers and near.largest_difference == pytest.approx(8e-7, rel=1e-3)  # pyright: ignore[reportUnknownMemberType]
    # two rows of one frame and one team, in another order on the two sides
    twice = compare_card(
        MatchBronze(rows([4, 4], [0.2, 0.7]), KEY), [_unit(1, rows([4, 4], [0.7, 0.2]))], PITCH_CONTROL_SCHEMA
    )
    assert twice == Comparison(passed=True, covers=True, largest_difference=0.0, reason="")


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("canonical_match_key", 8),
        ("period", 2),
        ("frame", 99),
        ("canonical_team_key", 300),
    ],
)
def test_each_other_column_must_be_equal(column: str, value: int) -> None:
    local = _local(_pitch(1))
    found = compare_card(local, [_unit(1, _changed(_pitch(1), 2, column, value))], PITCH_CONTROL_SCHEMA)
    assert not found.passed and not found.covers and column in found.reason


def test_text_and_truth_columns_must_be_equal() -> None:
    local = _local(_lines(range(6)))
    for column, value in (("line_breaking_type", "around"), ("line_break", True), ("lines_broken", 7)):
        other = _changed(_lines(range(6)), 1, column, value)
        found = compare_card(local, [_unit(1, other, card="line_breaking")], LINE_BREAKING_SCHEMA)
        assert not found.passed and column in found.reason, column


def test_a_value_that_is_not_there_equals_only_the_same() -> None:
    """A null equals a null, and a NaN equals a NaN. A null or a NaN on one side only is a difference."""
    nan = float("nan")
    with_null = _changed(_pitch(1), 0, "control_fraction", None)
    with_nan = _changed(_pitch(1), 0, "control_fraction", nan)
    assert compare_card(_local(with_null), [_unit(1, with_null)], PITCH_CONTROL_SCHEMA).passed
    assert compare_card(_local(with_nan), [_unit(1, with_nan)], PITCH_CONTROL_SCHEMA).passed
    for local, job in ((with_null, _pitch(1)), (_pitch(1), with_null), (with_nan, _pitch(1)), (with_null, with_nan)):
        found = compare_card(_local(local), [_unit(1, job)], PITCH_CONTROL_SCHEMA)
        assert not found.passed and "control_fraction" in found.reason
        assert math.isfinite(found.largest_difference)
    # no row with a number on both sides: the largest difference is 0.0, not a NaN
    only_nan = _pitch(1, frames=(0,)).set_column(4, "control_fraction", pa.array([nan, nan], pa.float64()))
    assert compare_card(_local(only_nan), [_unit(1, only_nan)], PITCH_CONTROL_SCHEMA) == Comparison(
        passed=True, covers=True, largest_difference=0.0, reason=""
    )
    # a text column: a null on both sides is equal (each odd action of `_lines` has no type)
    lines = _lines(range(6))
    assert compare_card(_local(lines), [_unit(1, lines, card="line_breaking")], LINE_BREAKING_SCHEMA).passed
    one_null = compare_card(
        _local(lines),
        [_unit(1, _changed(lines, 0, "line_breaking_type", None), card="line_breaking")],
        LINE_BREAKING_SCHEMA,
    )
    assert not one_null.passed and "line_breaking_type" in one_null.reason


def test_repeated_key_and_row_counts() -> None:
    """T27: the rule needs no unique key. A repeated `action_id` gives no false difference and hides no lost row."""
    twice = [0, 1, 2, 2, 3]
    same = compare_card(
        _local(_shuffled(_lines(twice))), [_unit(1, _lines(twice), card="line_breaking")], LINE_BREAKING_SCHEMA
    )
    assert same == Comparison(passed=True, covers=True, largest_difference=0.0, reason="")
    for local, job in (([0, 1, 2, 2, 3], [0, 1, 2, 3]), ([0, 1, 2, 3], [0, 1, 2, 2, 3])):
        found = compare_card(_local(_lines(local)), [_unit(1, _lines(job), card="line_breaking")], LINE_BREAKING_SCHEMA)
        assert not found.passed and not found.covers
        assert found.reason == f"the local loop gave {len(local)} rows, and the units gave {len(job)} rows"
    # the same count, and one row in place of a repeated one
    swapped = compare_card(
        _local(_lines([0, 1, 2, 2])), [_unit(1, _lines([0, 1, 2, 3]), card="line_breaking")], LINE_BREAKING_SCHEMA
    )
    assert not swapped.passed


def test_rows_of_two_period_units_against_one_period_less() -> None:
    found = compare_card(
        _local(_pitch(1), _pitch(2)), [_unit(1, _pitch(1)), _unit(2, outcome="empty")], PITCH_CONTROL_SCHEMA
    )
    assert not found.passed and "12" in found.reason and "6" in found.reason


# --- what passes and what covers -----------------------------------------------------------------------------------


def test_what_covers() -> None:
    """T26: only a local result with rows covers a class."""
    empty_units = [_unit(1, outcome="empty"), _unit(2, outcome="empty")]
    rows_units = [_unit(1, _pitch(1)), _unit(2, _pitch(2))]
    assert compare_card(SkipReason.EMPTY, empty_units, PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(None, rows_units, PITCH_CONTROL_SCHEMA) == NOTHING  # an abandoned visit settled no result
    assert compare_card(None, empty_units, PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(SkipReason.DONE, rows_units, PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(SkipReason.DONE, empty_units, PITCH_CONTROL_SCHEMA) == NOTHING
    # a local table with no row is a local result with no row
    none = MatchBronze(_pitch(1).slice(0, 0), KEY)
    assert compare_card(none, empty_units, PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(_local(_pitch(1), _pitch(2)), rows_units, PITCH_CONTROL_SCHEMA).covers


def test_empty_against_rows_is_a_mismatch() -> None:
    """T26: one side with rows and the other with none is a difference of the two computations."""
    rows_units = [_unit(1, _pitch(1)), _unit(2, outcome="empty")]
    empty_units = [_unit(1, outcome="empty"), _unit(2, outcome="empty")]
    for local in (SkipReason.EMPTY, MatchBronze(_pitch(1).slice(0, 0), KEY)):
        found = compare_card(local, rows_units, PITCH_CONTROL_SCHEMA)
        assert not found.passed and not found.covers and "no row" in found.reason and "6" in found.reason
    found = compare_card(_local(_pitch(1)), empty_units, PITCH_CONTROL_SCHEMA)
    assert not found.passed and not found.covers and "no row" in found.reason and "6" in found.reason


def test_a_unit_with_no_result_is_no_mismatch() -> None:
    """A unit that raised, made no visit or is not there gives no rows of the match to compare: nothing is covered,
    and it is no mismatch. The fan-out records that unit by itself."""
    for other in (_unit(2, outcome="raised"), _unit(2, outcome="no_visit"), None):
        units = [_unit(1, _pitch(1)), other]
        assert compare_card(_local(_pitch(1), _pitch(2)), units, PITCH_CONTROL_SCHEMA) == NOTHING
        assert compare_card(SkipReason.EMPTY, units, PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(_local(_pitch(1)), [], PITCH_CONTROL_SCHEMA) == NOTHING


def test_local_failure_against_job_rows() -> None:
    """T26: the units did not see a failure that the whole match has (spec R40)."""
    failure = LocalFailure(error_type="ValueError", interrupted_open=False)
    for units in (
        [_unit(1, _pitch(1)), _unit(2, _pitch(2))],
        [_unit(1, _pitch(1)), _unit(2, outcome="empty")],
        [_unit(1, outcome="empty"), _unit(2, outcome="empty")],
    ):
        found = compare_card(failure, units, PITCH_CONTROL_SCHEMA)
        assert not found.passed and not found.covers and "ValueError" in found.reason
    # a unit raised too: both sides agree, and nothing is covered
    assert compare_card(failure, [_unit(1, _pitch(1)), _unit(2, outcome="raised")], PITCH_CONTROL_SCHEMA) == NOTHING
    # a unit with no result says nothing about the match
    assert compare_card(failure, [_unit(1, _pitch(1)), _unit(2, outcome="no_visit")], PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(failure, [_unit(1, _pitch(1)), None], PITCH_CONTROL_SCHEMA) == NOTHING
    assert compare_card(failure, [], PITCH_CONTROL_SCHEMA) == NOTHING


def test_interrupted_open_is_no_mismatch() -> None:
    """T47: an interrupted file open that stays after its repeats says nothing about the data (spec R42)."""
    interrupted = LocalFailure(error_type="InterruptedError", interrupted_open=True)
    for units in ([_unit(1, _pitch(1)), _unit(2, _pitch(2))], [_unit(1, outcome="empty")]):
        assert compare_card(interrupted, units, PITCH_CONTROL_SCHEMA) == NOTHING


def test_a_result_of_another_schema_is_refused() -> None:
    renamed = _pitch(1).rename_columns(["canonical_match_key", "period", "frame", "canonical_team_key", "share"])
    with pytest.raises(Refused, match="schema"):
        compare_card(_local(_pitch(1)), [_unit(1, renamed)], PITCH_CONTROL_SCHEMA)


def test_the_local_rows_can_hold_one_column_more() -> None:
    """Both sides are read by the column names of the card's schema."""
    more = _pitch(1).append_column("match_key", pa.array([MATCH] * 6, pa.int64()))
    assert compare_card(MatchBronze(more, KEY), [_unit(1, _pitch(1))], PITCH_CONTROL_SCHEMA).covers


def test_a_match_of_the_size_of_a_real_one() -> None:
    """200,000 rows on each side, in another order, with one small difference in the last row."""
    table = _pitch(1, range(100_000))
    local = MatchBronze(table.take(pa.array(range(table.num_rows - 1, -1, -1))), KEY)
    assert compare_card(local, [_unit(1, table)], PITCH_CONTROL_SCHEMA).covers
    last = table.num_rows - 1
    other = _changed(table, last, "control_fraction", table["control_fraction"][last].as_py() + 5e-7)
    found = compare_card(local, [_unit(1, other)], PITCH_CONTROL_SCHEMA)
    assert found.covers and found.largest_difference == pytest.approx(5e-7, rel=1e-6)


# --- the row order (spec U11; plan Task 12) ------------------------------------------------------------------------


def test_same_order() -> None:
    """U11: a proof reports whether the joined rows of the jobs have the row order of the local rows. The order is
    no part of the rule of spec D9: `compare_card` sorts both sides."""
    table = pa.concat_tables([_pitch(1), _pitch(2)])
    assert same_order(table, table, PITCH_CONTROL_SCHEMA)
    assert same_order(table, pa.concat_tables([_pitch(1), _pitch(2)]).combine_chunks(), PITCH_CONTROL_SCHEMA)
    other = pa.concat_tables([_pitch(2), _pitch(1)])  # the same rows, the periods in the other order
    assert compare_card(_local(table), [_unit(None, other)], PITCH_CONTROL_SCHEMA).covers
    assert not same_order(table, other, PITCH_CONTROL_SCHEMA)
    assert not same_order(table, _shuffled(table), PITCH_CONTROL_SCHEMA)
    # two rows that change places, and the other rows in their place
    swapped = table.take([1, 0, *range(2, table.num_rows)])
    assert not same_order(table, swapped, PITCH_CONTROL_SCHEMA)
    # a card with no `control_fraction`
    lines = _lines(range(12))
    assert same_order(lines, lines, LINE_BREAKING_SCHEMA)
    assert not same_order(lines, _shuffled(lines), LINE_BREAKING_SCHEMA)


def test_same_order_has_the_tolerance_of_the_rule() -> None:
    """A row is the same row with a `control_fraction` inside the tolerance, as in the rule of spec D9."""
    table = pa.concat_tables([_pitch(1), _pitch(2)])
    assert same_order(table, pa.concat_tables([_pitch(1, shift=9e-7), _pitch(2)]), PITCH_CONTROL_SCHEMA)
    assert not same_order(table, pa.concat_tables([_pitch(1, shift=1.1e-6), _pitch(2)]), PITCH_CONTROL_SCHEMA)
    # a switched grid cell does not change the order
    assert same_order(_many(20_000), _many(20_000, {3: 4.3e-5}), PITCH_CONTROL_SCHEMA)
    assert not same_order(_many(20_000), _many(20_000, {3: 7e-4}), PITCH_CONTROL_SCHEMA)
    # a value that is not there equals only the same
    nulls = _changed(table, 0, "control_fraction", None)
    assert same_order(nulls, nulls, PITCH_CONTROL_SCHEMA)
    assert not same_order(table, nulls, PITCH_CONTROL_SCHEMA)
    nans = _changed(table, 0, "control_fraction", math.nan)
    assert same_order(nans, nans, PITCH_CONTROL_SCHEMA)
    assert not same_order(nans, nulls, PITCH_CONTROL_SCHEMA)


def test_same_order_of_other_row_counts_and_columns() -> None:
    table = pa.concat_tables([_pitch(1), _pitch(2)])
    assert not same_order(table, _pitch(1), PITCH_CONTROL_SCHEMA)  # another row count is no equal order
    empty = PITCH_CONTROL_SCHEMA.empty_table()
    assert same_order(empty, empty, PITCH_CONTROL_SCHEMA)
    assert not same_order(table, empty, PITCH_CONTROL_SCHEMA)
    # a column that the card does not have is not read, and the place of a column in the table does not count
    more = table.append_column(pa.field("build", pa.string()), pa.array(["x"] * table.num_rows, pa.string()))
    assert same_order(more, table, PITCH_CONTROL_SCHEMA)
    assert same_order(table.select(list(reversed(table.column_names))), table, PITCH_CONTROL_SCHEMA)
    # a difference in a column that is not `control_fraction`
    assert not same_order(table, _changed(table, 3, "frame", 99), PITCH_CONTROL_SCHEMA)


def test_no_row_value_goes_to_python() -> None:
    """The comparison works on columns (`pyarrow.compute`). It makes no Python list of the rows of a match."""
    source = Path(compare.__file__).read_text(encoding="utf-8")
    for name in ("to_pylist", "to_pydict", "to_pandas", "to_numpy", "iterrows"):
        assert name not in source, name


# --- the classes ---------------------------------------------------------------------------------------------------


def test_classes() -> None:
    """T25: the class of a unit result is its card, the provider of the match, the unit form and the CPU model."""
    units = [_unit(1, _pitch(1)), _unit(2, _pitch(2), cpu_model=XEON), _unit(3, outcome="empty")]
    assert classes_of(units, "idsse") == frozenset(
        {
            CoverClass(card="pitch_control", provider="idsse", form="period", cpu_model=EPYC),
            CoverClass(card="pitch_control", provider="idsse", form="period", cpu_model=XEON),
        }
    )
    whole = classes_of([_unit(None, _lines(range(3)), card="line_breaking")], "skillcorner")
    assert whole == frozenset({CoverClass(card="line_breaking", provider="skillcorner", form="match", cpu_model=EPYC)})
    assert classes_of([], "idsse") == frozenset()
