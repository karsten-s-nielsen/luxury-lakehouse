"""The one text form of a duration, of a time and of a cost (telemetry spec §20.4, O9). Every page, every selector
label and the public page take these three functions, so a reader sees one form."""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Final

import pytest

import lakehouse
from lakehouse.formats import duration_text, spend_text, usd_text, utc_text
from lakehouse.observability import LogRecord
from lakehouse.ui.pages._logs_data import log_table_cols


@pytest.mark.parametrize(
    ("seconds", "text"),
    [
        (0, "0 s"),
        (0.00004, "below 0.1 ms"),  # not zero, so never shown as "0.0 ms" (reviewer A, round 2, outside the round)
        (0.0004, "0.4 ms"),
        (0.008, "8.0 ms"),
        (0.00999, "10 ms"),  # the unit follows the rounded value: not "10.0 ms" beside "10 ms" (CALT-AM1-IMPL-A-C5)
        (0.0125, "12 ms"),
        (0.26, "260 ms"),
        (0.429, "429 ms"),
        (0.9, "900 ms"),
        (0.9996, "1.0 s"),  # not "1000 ms"
        (1.0, "1.0 s"),
        (3.85, "3.9 s"),
        (24, "24.0 s"),
        (119.9, "119.9 s"),
        (119.94, "119.9 s"),
        (119.96, "2.0 min"),  # not "120.0 s"
        (120.0, "2.0 min"),
        (576, "9.6 min"),
        (5400.0, "90.0 min"),
        (7100.0, "118.3 min"),
        (7199.0, "2.0 h"),  # 119.98 min: not "120.0 min"
        (7200.0, "2.0 h"),
        (13_680, "3.8 h"),
        (21_300.0, "5.9 h"),
    ],
)
def test_a_duration_has_the_unit_that_fits_its_size(seconds: float, text: str) -> None:
    # A skip check takes a few milliseconds and a run takes hours. With one decimal of a second, the first is
    # "0.0 s" and the second is a number that is hard to read. So the unit follows the size.
    assert duration_text(seconds) == text


def test_a_time_is_shown_in_utc_with_the_zone_named() -> None:
    assert utc_text(datetime(2026, 11, 26, 21, 5, tzinfo=UTC)) == "2026-11-26 21:05 UTC"
    # a time of another zone is converted: the lake session gives a time in the zone of the machine
    assert utc_text(datetime(2026, 11, 26, 22, 5, tzinfo=timezone(timedelta(hours=1)))) == "2026-11-26 21:05 UTC"
    assert utc_text(datetime(2026, 11, 27, 0, 30, tzinfo=timezone(timedelta(hours=5)))) == "2026-11-26 19:30 UTC"


def test_a_time_with_no_zone_is_refused() -> None:
    with pytest.raises(ValueError, match="has no zone"):
        utc_text(datetime(2026, 11, 26, 21, 5))


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (0, "0 USD"),
        (0.0035, "0.0035 USD"),
        (12.3456789, "12.3457 USD"),
        (0.0001, "0.0001 USD"),
        (0.0000106, "0.000011 USD"),
        (0.000001, "0.000001 USD"),
        (0.0000004, "below 0.000001 USD"),
    ],
)
def test_a_cost_has_its_unit_and_the_decimals_that_show_it(value: float, text: str) -> None:
    assert usd_text(value) == text


def test_a_cost_below_zero_is_refused() -> None:
    with pytest.raises(ValueError, match="not below zero"):
        usd_text(-0.01)


def test_no_cost_above_zero_shows_as_zero() -> None:
    """A grid from 1e-9 to 100: the text of each value has a digit that is not zero. Four decimals alone would show a
    cost of 0.00004 USD as `0.0000 USD`, which reads as "no cost"."""
    value = 1e-9
    while value <= 100:
        for factor in (1.0, 1.4, 2.5, 4.9, 5.0, 9.99):
            text = usd_text(value * factor)
            assert re.search(r"[1-9]", text), f"{value * factor!r} shows as {text!r}"
        value *= 10


# --- no module makes a format by hand (spec O9, section 20.5 item 39) ------------------------------------------------

_SRC: Final = Path(lakehouse.__file__).resolve().parent
#: The trees whose texts a reader sees: the pages, the web layer, and the services that give a page its labels.
_TREES: Final = ("ui", "web", "services")
_HAND_MADE: Final = (
    (re.compile(r"%Y|%m-%d|%H:%M|\.strftime\("), "a time format"),
    # a value with a number format, and a unit of time directly after it
    (re.compile(r"\{[^{}]*:[^{}]*[dfg]\} ?(?:ms|s|min|h)\b"), "a duration format"),
    # a currency sign before a value, or a value with a number format and the currency after it
    (re.compile(r"\$\{[^{}]*\}|\{[^{}]*:[^{}]*[dfg]\} ?USD\b"), "a cost format"),
)
#: What O9 does not cover (its two exemptions), by file and by the text that the line holds.
#: 1. The played date of a match in a match label: a calendar date, with no time and no zone.
#: 2. The time stamp of a log line: the log table shows the text of the log object and makes no text of its own, so
#:    it needs no entry here (`test_the_time_of_a_log_line_is_the_text_of_the_log_object`).
_EXEMPT: Final = (("services/workflows.py", "{played:%Y-%m-%d}"),)


def format_problems(source: str) -> list[str]:
    """Each line of a source text that makes the text of a time, of a duration or of a cost by hand."""
    problems: list[str] = []
    for number, line in enumerate(source.splitlines(), start=1):
        problems.extend(
            f"line {number}: {name}: {line.strip()}" for pattern, name in _HAND_MADE if pattern.search(line)
        )
    return problems


@pytest.mark.parametrize(
    ("source", "problem"),
    [
        ('TEXT = f"{run.started_at:%Y-%m-%d %H:%M}"', "a time format"),
        ('TEXT = when.strftime("%d.%m.")', "a time format"),
        ('TEXT = f"{run.started_at:%m-%d} run"', "a time format"),
        ('TEXT = f"{seconds:.0f}s"', "a duration format"),
        ('TEXT = f"{row.duration_seconds:.3f} s"', "a duration format"),
        ('TEXT = f"{hours:.1f} h old"', "a duration format"),
        ('TEXT = f"{visit.check_ms:d} ms"', "a duration format"),
        ('TEXT = f"est. ${cost:.2f}"', "a cost format"),
        ('TEXT = f"{cost:.4f} USD"', "a cost format"),
    ],
)
def test_the_format_scan_sees_each_hand_made_form(source: str, problem: str) -> None:
    [found] = format_problems(source)
    assert found.startswith(f"line 1: {problem}: "), found


@pytest.mark.parametrize(
    "source",
    [
        "TEXT = utc_text(run.started_at)",
        'TEXT = f"{duration_text(seconds)} old"',
        'TEXT = f"{usd_text(cost)} an hour"',
        'TEXT = f"{count} sources, {share:.2f} %"',
        'TEXT = f"{factor:g} times the baseline"',
        'LOG.info("%s rows in %d files", rows, files)',
        "WHEN = datetime.fromisoformat(row.started_at)",
    ],
)
def test_the_format_scan_passes_a_text_that_is_no_format(source: str) -> None:
    assert format_problems(source) == []


def test_no_module_makes_a_format_by_hand() -> None:
    """One form for a time, a duration and a cost on every page, on a selector label and on the public page: the
    three functions of `lakehouse.formats` (spec O9). A page had "2026-10-28 09:00" (no zone, not converted), "1m 23s"
    and "$0.02" where another page had "2026-10-28 09:00 UTC", "83.0 s" and "0.0200 USD" (review finding
    SKTI-R-B04)."""
    problems: list[str] = []
    for tree in _TREES:
        for path in sorted((_SRC / tree).rglob("*.py")):
            name = path.relative_to(_SRC).as_posix()
            problems.extend(
                f"{name}: {problem}"
                for problem in format_problems(path.read_text(encoding="utf-8"))
                if not any(name == exempt and marker in problem for exempt, marker in _EXEMPT)
            )
    assert problems == [], "a module makes a time, a duration or a cost text by hand:\n" + "\n".join(problems)
    # an exemption for a form that is gone would hide the next form in that file
    for name, marker in _EXEMPT:
        assert marker in (_SRC / name).read_text(encoding="utf-8"), (name, marker)


def test_spend_text() -> None:
    """The spend of the HF Jobs on each page and in `status`. A job with no recorded end counts with its `timeout`, so
    its spend is a limit and not a fact. The break: a page that shows a limit as the cost."""
    assert spend_text(0.11, final=True) == usd_text(0.11)
    assert spend_text(0.11, final=False) == f"at most {usd_text(0.11)}"
    assert spend_text(0.11, final=None) == f"at most {usd_text(0.11)}"  # not known to be final


def test_the_time_of_a_log_line_is_the_text_of_the_log_object() -> None:
    """The second exemption of O9: the log table shows the time text that the log object holds. It makes no time
    text of its own, so the scan has nothing to pass over in the module of the log table."""
    record = LogRecord(
        ts="2026-10-28T09:00:00.123456+00:00",
        level="INFO",
        logger="lakehouse.run",
        msg="started run",
        trace_id=None,
        span_id=None,
        visibility="public",
        extra={},
    )
    assert log_table_cols([record])["Time"] == [record.ts]
    assert format_problems((_SRC / "ui" / "pages" / "_logs_data.py").read_text(encoding="utf-8")) == []
