"""The three static charts of the AI/ML Workflows page (telemetry spec C3, C4).

- the **run timeline**: one row for each step of the last run and for each card, on one time axis, with a bar for
  each time the step ran;
- the **distribution** of the match times of one run of a card;
- the **trend** of the median match time of a card over its last runs.

A chart is a self-contained SVG: no script, no link and no external asset. The content security policy of the app
blocks external hosts and inline script, and the page shows a chart in a content frame, as it shows the graph
(`_workflows_dag.py`). Every text that comes from data is escaped. Every chart says its unit and its scale in words,
and a state is never told by colour alone: a row with a bar that is not `ok` names the state in its text, and a card
bar has a dashed outline. The colour of a state comes from the palette, so a state has one colour on the page.

The functions are pure (values in, an SVG string out). This module imports the standard library, the formats and
the palette of the UI: no Taipy and no lake package, so it is tested directly.
"""

from __future__ import annotations

import math
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from html import escape
from typing import Final

from lakehouse.formats import duration_text
from lakehouse.ui.palette import MUTED_ON_PAPER, TEXT_ON_PAPER, state_colour

__all__ = [
    "TimelineBar",
    "build_distribution_svg",
    "build_timeline_svg",
    "build_trend_svg",
    "svg_height",
]

_WIDTH: Final = 900
_MARGIN: Final = 20
_LABEL_W: Final = 250  # the label column of the timeline
_ROW_H: Final = 22
_BAR_H: Final = 14
_MIN_BAR_W: Final = 2.0  # a bar that is too short to see at the scale still shows
_JOIN_GAP: Final = 0.5  # two bars of one row with less than this between them are drawn as one
_TIMELINE_TEXT_W: Final = 210  # the room after the plot for the text of a row: its time, its number, its states
_PLOT_H: Final = 150  # the plot area of the distribution and of the trend
_LEGEND_ROW_H: Final = 14  # from one line of a legend to the next
# A chart is drawn on the dark paper of the app (its frame has no background), so its words and lines are light.
_TEXT: Final = TEXT_ON_PAPER
_MUTED: Final = MUTED_ON_PAPER
_AXIS: Final = MUTED_ON_PAPER
_BAR: Final = "#93c5fd"
_HEIGHT: Final = re.compile(r'<svg[^>]*\sheight="(\d+)"')


@dataclass(frozen=True)
class TimelineBar:
    label: str
    offset_seconds: float  # from the start of the run
    seconds: float
    state: str
    kind: str  # "step" or "card"


def svg_height(markup: str) -> int:
    """The pixel height of the content of a frame: the `height` of the `<svg>` element in the markup (a chart of this
    module, or the graph of `_workflows_dag`). A content frame does not size itself, so the page gives this height to
    `template.frame_height`, which adds what the frame takes itself."""
    found = _HEIGHT.search(markup)
    if found is None:
        raise ValueError("the markup has no <svg> element with a height")
    return int(found.group(1))


def _duration(value: float, what: str) -> float:
    """`value` when it is a duration in seconds (a finite number that is not below zero)."""
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{what} is {value!r}: not a duration in seconds")
    return float(value)


def _text(x: float, y: float, content: str, *, anchor: str = "start", size: int = 11, fill: str = _TEXT) -> str:
    return (
        f'<text x="{x:.1f}" y="{y:.1f}" text-anchor="{anchor}" font-size="{size}" fill="{fill}">'
        f"{escape(content)}</text>"
    )


def _svg(height: int, label: str, parts: Sequence[str]) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{_WIDTH}" height="{height}" '
        f'viewBox="0 0 {_WIDTH} {height}" role="img" aria-label="{escape(label)}" '
        f'font-family="system-ui, sans-serif">{"".join(parts)}</svg>'
    )


def _no_data(label: str, why: str) -> str:
    return _svg(48, label, [_text(_MARGIN, 28, f"no data: {why}", fill=_MUTED, size=12)])


@dataclass(frozen=True)
class _Drawn:
    """One bar as the timeline draws it: one bar of the input, or several bars of one row and one state that touch."""

    x: float
    width: float
    state: str
    times: int
    offset_seconds: float  # the start of its first bar
    end_seconds: float  # the end of its last bar
    seconds: float  # the sum of the times of its bars


def _row_bars(bars: Sequence[TimelineBar], plot_x: float, scale: float) -> list[_Drawn]:
    """The bars of one row as they are drawn, in time order. A bar is `_MIN_BAR_W` wide or more. A bar joins the bar
    before it when the two have one state and touch at the scale of the chart, so the size of the chart does not grow
    with the times a step ran. A bar of another state is not joined: a time that failed stays in sight."""
    drawn: list[_Drawn] = []
    for bar in sorted(bars, key=lambda bar: bar.offset_seconds):
        x = plot_x + bar.offset_seconds * scale
        width = max(bar.seconds * scale, _MIN_BAR_W)
        end = bar.offset_seconds + bar.seconds
        last = drawn[-1] if drawn else None
        if last is not None and last.state == bar.state and x <= last.x + last.width + _JOIN_GAP:
            drawn[-1] = _Drawn(
                x=last.x,
                width=max(last.x + last.width, x + width) - last.x,
                state=last.state,
                times=last.times + 1,
                offset_seconds=last.offset_seconds,
                end_seconds=max(last.end_seconds, end),
                seconds=last.seconds + bar.seconds,
            )
        else:
            drawn.append(_Drawn(x, width, bar.state, 1, bar.offset_seconds, end, bar.seconds))
    return drawn


def _bar_title(label: str, bar: _Drawn) -> str:
    """The hover text of a drawn bar: when it starts and how long it takes; for a joined bar, what it holds."""
    if bar.times == 1:
        return (
            f"{label}: starts at {duration_text(bar.offset_seconds)}, takes {duration_text(bar.seconds)}, {bar.state}"
        )
    return (
        f"{label}: {bar.times} times from {duration_text(bar.offset_seconds)} to {duration_text(bar.end_seconds)}, "
        f"{duration_text(bar.seconds)} in all, {bar.state}"
    )


def _row_text(bars: Sequence[TimelineBar]) -> str:
    """The text of a row: the sum of its times; the number of times when it is above one; each state that is not
    `ok`, with its number. A state is then told in words, not by colour alone."""
    total = duration_text(math.fsum(bar.seconds for bar in bars))
    if len(bars) == 1:
        return total if bars[0].state == "ok" else f"{total} ({bars[0].state})"
    not_ok = Counter(bar.state for bar in bars if bar.state != "ok")
    told = [f"{len(bars)} times", *(f"{number} {state}" for state, number in sorted(not_ok.items()))]
    return f"{total} ({', '.join(told)})"


def build_timeline_svg(bars: Sequence[TimelineBar]) -> str:
    """One row for each label of a kind, in the order of its first bar, on one time axis that starts with the run. A
    row has a bar for each bar of its label: a step that ran several times has one row, and a bar for each time. A
    bar's width is its duration. Bars of one row that touch are drawn as one (`_row_bars`). The text of a row gives
    the sum of its durations, the number of times when it is above one, and each state that is not `ok`."""
    label = "Timeline of the last run"
    if not bars:
        return _no_data(label, "no run has a timeline yet")
    ends = [
        _duration(bar.offset_seconds, f"the start of {bar.label!r}")
        + _duration(bar.seconds, f"the time of {bar.label!r}")
        for bar in bars
    ]
    total = max(max(ends), 1e-9)
    plot_x = _MARGIN + _LABEL_W
    plot_w = _WIDTH - plot_x - _MARGIN - _TIMELINE_TEXT_W
    rows: dict[tuple[str, str], list[TimelineBar]] = {}
    for bar in bars:
        rows.setdefault((bar.kind, bar.label), []).append(bar)
    parts: list[str] = []
    for row, ((kind, name), in_row) in enumerate(rows.items()):
        y = _MARGIN + row * _ROW_H
        dash = ' stroke-dasharray="4 3"' if kind == "card" else ""
        parts.append(_text(_MARGIN, y + _BAR_H - 2, name))
        drawn = _row_bars(in_row, plot_x, plot_w / total)
        for one in drawn:
            fill = state_colour(one.state)  # the state is also in the text of the row
            parts.append(
                f'<rect data-bar="{escape(name)}" data-state="{escape(one.state)}" data-kind="{escape(kind)}" '
                f'data-times="{one.times}" x="{one.x:.1f}" y="{y}" width="{one.width:.1f}" height="{_BAR_H}" rx="2" '
                f'fill="{fill}" stroke="{_MUTED}" stroke-width="1"{dash}>'
                f"<title>{escape(_bar_title(name, one))}</title></rect>"
            )
        right = max(one.x + one.width for one in drawn)
        parts.append(_text(right + 6, y + _BAR_H - 2, _row_text(in_row), fill=_MUTED))
    axis_y = _MARGIN + len(rows) * _ROW_H + 6
    parts.append(f'<line x1="{plot_x}" y1="{axis_y}" x2="{plot_x + plot_w}" y2="{axis_y}" stroke="{_AXIS}" />')
    parts.append(_text(plot_x, axis_y + 14, "0", fill=_MUTED))
    parts.append(_text(plot_x + plot_w, axis_y + 14, duration_text(total), anchor="end", fill=_MUTED))
    parts.append(
        _text(plot_x + plot_w / 2, axis_y + 14, "time from the start of the run", anchor="middle", fill=_MUTED)
    )
    # The legend has a line for the colours and a line for the outlines: on one line it is wider than the chart.
    legend_y = axis_y + 34
    legend = (
        "colour: green = ok, red = failed or interrupted, amber = partial or running, "
        "grey = another state (named after the bar).",
        "outline: solid = step of the run, dashed = card.",
    )
    for row, line in enumerate(legend):
        parts.append(_text(_MARGIN, legend_y + row * _LEGEND_ROW_H, line, fill=_MUTED, size=10))
    return _svg(legend_y + (len(legend) - 1) * _LEGEND_ROW_H + 12, label, parts)


def build_distribution_svg(seconds: Sequence[float], *, bins: int = 20) -> str:
    """A histogram of the match times of one run: at most `bins` bars, however many matches. The x axis is the time
    of a match, from the shortest to the longest; the height of a bar is the number of matches in its range."""
    label = "Distribution of the match times of the last run"
    if not seconds:
        return _no_data(label, "the run wrote no match")
    if bins < 1:
        raise ValueError(f"bins is {bins}: a histogram has one bar or more")
    values = [_duration(value, "a match time") for value in seconds]
    low, high = min(values), max(values)
    count = 1 if high == low else bins
    step = (high - low) / count if count > 1 else 1.0
    counts = [0] * count
    for value in values:
        counts[min(int((value - low) / step), count - 1) if count > 1 else 0] += 1
    plot_x, plot_y = _MARGIN + 40, _MARGIN + 16
    plot_w = _WIDTH - plot_x - _MARGIN
    bar_w = plot_w / count
    tallest = max(counts)
    parts: list[str] = [_text(_MARGIN, _MARGIN + 4, _matches_text(len(values)), size=12)]
    for index, number in enumerate(counts):
        if number == 0:
            continue
        height = number / tallest * _PLOT_H
        start = low + index * step if count > 1 else low
        end = start + step if count > 1 else high
        parts.append(
            f'<rect x="{plot_x + index * bar_w + 1:.1f}" y="{plot_y + _PLOT_H - height:.1f}" '
            f'width="{max(bar_w - 2, 1):.1f}" height="{height:.1f}" fill="{_BAR}" stroke="{_MUTED}" stroke-width="1">'
            f"<title>{duration_text(start)} to {duration_text(end)}: {_matches_text(number)}</title></rect>"
        )
    axis_y = plot_y + _PLOT_H
    parts.append(f'<line x1="{plot_x}" y1="{axis_y}" x2="{plot_x + plot_w}" y2="{axis_y}" stroke="{_AXIS}" />')
    parts.append(_text(plot_x - 6, plot_y + 10, str(tallest), anchor="end", fill=_MUTED))
    parts.append(_text(plot_x - 6, axis_y, "0", anchor="end", fill=_MUTED))
    parts.append(_text(plot_x, axis_y + 14, duration_text(low), fill=_MUTED))
    if count > 1:
        parts.append(_text(plot_x + plot_w, axis_y + 14, duration_text(high), anchor="end", fill=_MUTED))
    parts.append(_text(plot_x + plot_w / 2, axis_y + 14, "time for a match", anchor="middle", fill=_MUTED))
    parts.append(
        _text(
            _MARGIN,
            axis_y + 32,
            "height of a bar: matches in its range (the tallest bar is at the top)",
            fill=_MUTED,
            size=10,
        )
    )
    return _svg(axis_y + 44, label, parts)


def _matches_text(number: int) -> str:
    return "1 match" if number == 1 else f"{number} matches"


def build_trend_svg(points: Sequence[tuple[str, float]]) -> str:
    """The median match time of a card over its last runs, the oldest run at the left: `points` is (run label,
    median seconds). The y axis starts at zero, so a height is in proportion to its value."""
    label = "Trend of the median match time over the last runs"
    if not points:
        return _no_data(label, "no run wrote a match")
    values = [_duration(value, f"the median of run {name!r}") for name, value in points]
    top = max(max(values), 1e-9)
    plot_x, plot_y = _MARGIN + 50, _MARGIN + 6
    plot_w = _WIDTH - plot_x - _MARGIN - 10
    gap = plot_w / (len(values) - 1) if len(values) > 1 else 0.0
    spots = [
        (plot_x + (index * gap if len(values) > 1 else plot_w / 2), plot_y + _PLOT_H - value / top * _PLOT_H)
        for index, value in enumerate(values)
    ]
    axis_y = plot_y + _PLOT_H
    parts: list[str] = [
        f'<line x1="{plot_x}" y1="{axis_y}" x2="{plot_x + plot_w}" y2="{axis_y}" stroke="{_AXIS}" />',
        f'<line x1="{plot_x}" y1="{plot_y}" x2="{plot_x}" y2="{axis_y}" stroke="{_AXIS}" />',
        _text(plot_x - 6, plot_y + 4, duration_text(top), anchor="end", fill=_MUTED),
        _text(plot_x - 6, axis_y, "0", anchor="end", fill=_MUTED),
    ]
    if len(spots) > 1:
        path = " ".join(f"{x:.1f},{y:.1f}" for x, y in spots)
        parts.append(f'<polyline points="{path}" fill="none" stroke="{_MUTED}" stroke-width="1.5" />')
    for (x, y), (name, value) in zip(spots, points, strict=True):
        parts.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" r="3.5" fill="{_BAR}" stroke="{_MUTED}" stroke-width="1">'
            f"<title>{escape(name)}: {duration_text(value)}</title></circle>"
        )
    parts.append(
        _text(spots[0][0], axis_y + 14, points[0][0], anchor="start" if len(spots) > 1 else "middle", fill=_MUTED)
    )
    if len(spots) > 1:
        parts.append(_text(spots[-1][0], axis_y + 14, points[-1][0], anchor="end", fill=_MUTED))
    caption = "median time for a written match, by run (its start in UTC, the oldest at the left); lower is better"
    parts.append(_text(_MARGIN, axis_y + 32, caption, fill=_MUTED, size=10))
    return _svg(axis_y + 44, label, parts)
