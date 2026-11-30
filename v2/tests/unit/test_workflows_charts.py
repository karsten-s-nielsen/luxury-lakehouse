"""The three static charts of the AI/ML Workflows page (telemetry spec C3, C4): the run timeline, the distribution
of the match times of a run, and the trend of the medians over runs.

A chart is a self-contained SVG with no script: the content security policy of the app blocks external hosts and
inline script, and the page shows a chart in a content frame. Text that comes from data (a card name, a run label) is
escaped.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import Any, get_args

import defusedxml.ElementTree
import pytest
from colourkit import LINE_MINIMUM, TEXT_MINIMUM, contrast

from lakehouse.services.workflows import CardRunState
from lakehouse.ui.pages._workflows_charts import (
    TimelineBar,
    build_distribution_svg,
    build_timeline_svg,
    build_trend_svg,
    svg_height,
)
from lakehouse.ui.palette import PALETTE, state_colour

EVENT_ATTRIBUTE = re.compile(r"\son[a-z]+\s*=")  # for example onclick=
BUILDERS = [
    lambda: build_timeline_svg([TimelineBar('A&B <FC> "x"', 0.0, 12.0, "ok", "step")]),
    lambda: build_distribution_svg([1.0, 2.5, 2.5, 40.0]),
    lambda: build_trend_svg([("run <1>", 2.0), ("run 2", 2.4)]),
]


@pytest.mark.parametrize("build", BUILDERS)
def test_a_chart_is_a_static_svg(build: Callable[[], str]) -> None:
    svg = build()
    defusedxml.ElementTree.fromstring(svg)  # well-formed
    lowered = svg.lower()
    for banned in ("<script", "<image", "<foreignobject", "href=", "javascript:"):
        assert banned not in lowered, banned
    assert EVENT_ATTRIBUTE.search(lowered) is None


@pytest.mark.parametrize(
    "build",
    [
        *BUILDERS,
        lambda: build_timeline_svg(
            [
                TimelineBar("fetch", 0.0, 2.0, state, kind)
                for state in ("ok", "failed", "partial", "open")
                for kind in ("step", "card")
            ]
        ),
        lambda: build_timeline_svg([]),
        lambda: build_distribution_svg([]),
        lambda: build_trend_svg([]),
        lambda: build_trend_svg([("one run", 2.0)]),
    ],
)
def test_the_words_and_lines_of_a_chart_are_legible_on_the_dark_paper(build: Callable[[], str]) -> None:
    """The app has one theme, light words on dark paper, and a chart is drawn on the paper itself (its frame has no
    background). Seen in Chrome on 2026-11-26: the labels of the timeline bars were near-black on the dark paper."""
    root = defusedxml.ElementTree.fromstring(build())
    words = [node for node in root.iter() if node.tag.endswith("text")]
    assert words
    for paper in (PALETTE["color_background"], PALETTE["color_paper"]):
        for node in words:
            assert contrast(node.get("fill", ""), paper) >= TEXT_MINIMUM, (node.text, node.get("fill"), paper)
        for node in root.iter():
            stroke = node.get("stroke")
            if stroke is not None and stroke != "none":
                assert contrast(stroke, paper) >= LINE_MINIMUM, (node.tag, stroke, paper)


def test_text_from_data_is_escaped() -> None:  # Review Focus 3
    svg = build_timeline_svg([TimelineBar("A&B <FC>", 0.0, 12.0, "ok", "step")])
    assert "A&amp;B &lt;FC&gt;" in svg and "<FC>" not in svg
    trend = build_trend_svg([("run <1> & 'x'", 2.0), ('run "2"', 2.4)])
    assert "<1>" not in trend and "&lt;1&gt;" in trend
    defusedxml.ElementTree.fromstring(trend)


@pytest.mark.parametrize(
    "build",
    [
        lambda: build_timeline_svg([]),
        lambda: build_distribution_svg([]),
        lambda: build_trend_svg([]),
    ],
)
def test_a_chart_with_no_data_says_so(build: Callable[[], str]) -> None:
    svg = build()
    assert "no data" in svg
    defusedxml.ElementTree.fromstring(svg)


def test_the_distribution_size_does_not_grow_with_the_matches() -> None:
    assert build_distribution_svg([float(i % 97) for i in range(5000)]).count("<rect") <= 22


# --- what a chart says: every figure has its unit and its scale -------------------------------------------------------


def _texts(svg: str) -> list[str]:
    root = defusedxml.ElementTree.fromstring(svg)
    return [node.text or "" for node in root.iter() if node.tag.endswith("text")]


def test_the_timeline_has_one_bar_for_each_step_and_card_on_one_time_axis() -> None:
    bars = [
        TimelineBar("lakehouse.run.dbt", 10.0, 15.0, "ok", "step"),
        TimelineBar("Pitch control", 30.0, 60.0, "failed", "card"),
        TimelineBar("lakehouse.run.merge", 95.0, 5.0, "ok", "step"),
    ]
    svg = build_timeline_svg(bars)
    root = defusedxml.ElementTree.fromstring(svg)
    rects = [node for node in root.iter() if node.tag.endswith("rect") and node.get("data-bar")]
    assert [node.get("data-bar") for node in rects] == ["lakehouse.run.dbt", "Pitch control", "lakehouse.run.merge"]
    starts = [float(node.get("x") or 0) for node in rects]
    widths = [float(node.get("width") or 0) for node in rects]
    assert starts[0] < starts[1] < starts[2]  # a later bar starts further right
    assert widths[1] > widths[0] > widths[2]  # a longer bar is wider: 60 s, 15 s, 5 s
    assert rects[1].get("data-state") == "failed" and rects[0].get("data-kind") == "step"
    texts = " ".join(_texts(svg))
    assert "Pitch control" in texts and "15.0 s" in texts  # each bar says its duration
    assert "60.0 s (failed)" in texts  # and its state when it is not ok: colour alone does not tell it
    assert "15.0 s (ok)" not in texts
    assert "time from the start of the run" in texts and "100.0 s" in texts  # the axis: what it is, and its end
    long = " ".join(_texts(build_timeline_svg([TimelineBar("lakehouse.run.compute", 0.0, 21_300.0, "ok", "step")])))
    assert "5.9 h" in long and "21300" not in long  # a long run reads in hours
    assert "failed" in texts and "step" in texts and "card" in texts  # the legend names the colours and the outlines


def _bars(svg: str, label: str | None = None) -> list[Any]:
    root = defusedxml.ElementTree.fromstring(svg)
    return [node for node in root.iter() if node.get("data-bar") and label in (None, node.get("data-bar"))]


def test_a_step_that_ran_several_times_has_one_row_with_a_bar_for_each_time() -> None:
    """A real run has a step row for each time a step ran (a listing of each competition, a fetch of each match). The
    timeline has one row for the step, and the row says the sum and the number of times."""
    bars = [
        TimelineBar("lakehouse.run.dbt", 10.0, 15.0, "ok", "step"),
        TimelineBar("Pitch control", 30.0, 60.0, "ok", "card"),
        TimelineBar("lakehouse.run.dbt", 95.0, 5.0, "ok", "step"),
    ]
    svg = build_timeline_svg(bars)
    drawn = _bars(svg)
    assert [node.get("data-bar") for node in drawn] == ["lakehouse.run.dbt", "lakehouse.run.dbt", "Pitch control"]
    assert drawn[0].get("y") == drawn[1].get("y") != drawn[2].get("y")  # the two times of the step are on one row
    assert float(drawn[0].get("x") or 0) < float(drawn[1].get("x") or 0)  # at their own times
    assert float(drawn[0].get("width") or 0) > float(drawn[1].get("width") or 0)  # 15 s and 5 s
    texts = _texts(svg)
    assert texts.count("lakehouse.run.dbt") == 1  # one label for the row
    assert "20.0 s (2 times)" in texts and "60.0 s" in texts  # the sum of the row, and the number of times
    assert svg_height(svg) == svg_height(build_timeline_svg(bars[:2]))  # a row for a step, not a bar


def test_bars_of_one_row_that_touch_are_drawn_as_one() -> None:
    bars = [TimelineBar("lakehouse.run.compute", 0.0, 1000.0, "ok", "step")]
    bars += [TimelineBar("lakehouse.run.list", index * 0.1, 0.1, "ok", "step") for index in range(5000)]  # to 500 s
    svg = build_timeline_svg(bars)
    [whole] = _bars(svg, "lakehouse.run.compute")
    [drawn] = _bars(svg, "lakehouse.run.list")
    assert drawn.get("data-times") == "5000" and whole.get("data-times") == "1"
    half = float(whole.get("width") or 0) / 2  # 500 s of 1000 s; a short bar is drawn two pixels wide
    assert float(drawn.get("width") or 0) == pytest.approx(half, abs=2.5)
    [title] = [node.text or "" for node in drawn if node.tag.endswith("title")]
    assert "5000 times" in title and "8.3 min" in title  # the title of a joined bar says what it holds
    assert "8.3 min (5000 times)" in _texts(svg)


def test_a_time_that_failed_is_never_inside_an_ok_bar_and_the_row_says_it() -> None:
    bars = [
        TimelineBar("lakehouse.run.fetch", 0.0, 10.0, "ok", "step"),
        TimelineBar("lakehouse.run.fetch", 10.0, 10.0, "failed", "step"),  # it touches the first, but it failed
        TimelineBar("lakehouse.run.fetch", 500.0, 10.0, "ok", "step"),  # after a gap
        TimelineBar("lakehouse.run.fetch", 990.0, 10.0, "ok", "step"),
    ]
    svg = build_timeline_svg(bars)
    assert [node.get("data-state") for node in _bars(svg)] == ["ok", "failed", "ok", "ok"]
    assert "40.0 s (4 times, 1 failed)" in _texts(svg)  # colour alone does not tell it
    one = build_timeline_svg([TimelineBar("lakehouse.run.fetch", 0.0, 10.0, "failed", "step")])
    assert "10.0 s (failed)" in _texts(one)


def test_the_size_of_the_timeline_does_not_grow_with_the_times_a_step_ran() -> None:
    bars = [TimelineBar("lakehouse.run.fetch", index * 7.0, 0.01, "ok", "step") for index in range(20_000)]
    svg = build_timeline_svg(bars)
    assert len(_bars(svg)) <= 250  # bars that touch at the scale of the chart are one bar
    assert sum(int(node.get("data-times") or 0) for node in _bars(svg)) == 20_000  # and no time is lost
    assert "(20000 times)" in " ".join(_texts(svg))
    root = defusedxml.ElementTree.fromstring(svg)
    width = float(next(node for node in root.iter() if node.tag.endswith("svg")).get("width") or 0)
    for node in _bars(svg):
        assert float(node.get("x") or 0) + float(node.get("width") or 0) <= width


def test_a_bar_too_short_to_see_still_has_a_width() -> None:
    svg = build_timeline_svg(
        [TimelineBar("long", 0.0, 3600.0, "ok", "step"), TimelineBar("short", 10.0, 0.01, "ok", "card")]
    )
    root = defusedxml.ElementTree.fromstring(svg)
    widths = {node.get("data-bar"): float(node.get("width") or 0) for node in root.iter() if node.get("data-bar")}
    assert widths["short"] >= 2.0  # at least two pixels


def test_the_distribution_says_its_range_its_count_and_its_unit() -> None:
    svg = build_distribution_svg([1.0, 2.5, 2.5, 40.0])
    texts = " ".join(_texts(svg))
    assert "4 matches" in texts
    assert "1.0 s" in texts and "40.0 s" in texts  # the shortest and the longest match are on the axis
    assert "time for a match" in texts and "matches" in texts
    fast = " ".join(_texts(build_distribution_svg([0.03, 0.2, 0.4])))  # a card whose matches take milliseconds
    assert "30 ms" in fast and "400 ms" in fast and "0.0 s" not in fast
    one = " ".join(_texts(build_distribution_svg([3.0, 3.0, 3.0])))  # every match took the same time: one bar
    assert "3 matches" in one and "3.0 s" in one


def test_the_trend_has_a_point_for_each_run_and_says_its_scale() -> None:
    svg = build_trend_svg([("11-23", 2.0), ("11-24", 2.4), ("11-25", 9.0)])
    root = defusedxml.ElementTree.fromstring(svg)
    points = [node for node in root.iter() if node.tag.endswith("circle")]
    assert len(points) == 3
    heights = [float(node.get("cy") or 0) for node in points]
    assert heights[2] < heights[1] < heights[0]  # a larger median is higher on the chart (a smaller y)
    texts = " ".join(_texts(svg))
    assert "11-23" in texts and "11-25" in texts  # the first and the last run are named
    assert "9.0 s" in texts and "median time for a written match" in texts
    assert "start in UTC" in texts  # a run label is a time, and a time names its zone
    assert "lower is better" in texts


def test_a_trend_of_one_run_is_a_point_and_not_an_error() -> None:
    svg = build_trend_svg([("11-25", 2.0)])
    assert svg.count("<circle") == 1
    defusedxml.ElementTree.fromstring(svg)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -1.0])
def test_a_value_that_is_not_a_duration_is_refused(bad: float) -> None:
    with pytest.raises(ValueError, match="duration"):
        build_distribution_svg([1.0, bad])
    with pytest.raises(ValueError, match="duration"):
        build_trend_svg([("a", 1.0), ("b", bad)])
    with pytest.raises(ValueError, match="duration"):
        build_timeline_svg([TimelineBar("a", 0.0, bad, "ok", "step")])


def test_the_height_of_a_chart_is_the_height_of_its_svg() -> None:
    """A content frame does not size itself. The page gives it the height of its content, and `template.frame_height`
    adds what the frame takes itself (seen in Chrome on 2026-11-26: a frame as high as its SVG cut the last line of
    the timeline legend). So a chart gives the pixel height of its content, and nothing of the frame."""
    for svg in (
        build_timeline_svg([TimelineBar(f"bar {n}", float(n), 1.0, "ok", "step") for n in range(12)]),
        build_distribution_svg([1.0, 2.0]),
        build_trend_svg([("a", 1.0), ("b", 2.0)]),
        build_timeline_svg([]),
    ):
        root = defusedxml.ElementTree.fromstring(svg)
        drawn = next(node for node in root.iter() if node.tag.endswith("svg"))
        assert int(drawn.get("height") or 0) > 0
        assert svg_height(svg) == int(drawn.get("height") or 0)
    with pytest.raises(ValueError, match="no <svg> element with a height"):
        svg_height("<p>not a chart</p>")


# --- the colour of a state (telemetry spec O10) ----------------------------------------------------------------------


@pytest.mark.parametrize("state", [*get_args(CardRunState), "skipped", "a word with no colour of its own"])
def test_a_bar_of_the_timeline_has_the_colour_that_the_palette_gives_its_state(state: str) -> None:
    """One state has one colour on a page: the timeline takes it from the palette, as the graph and the cell marks
    do. The timeline had its own colours, so `partial` was a second amber, and `running` and `interrupted` were grey
    in the timeline and amber and red in the graph (review finding SKTI-R-B03)."""
    [bar] = _bars(build_timeline_svg([TimelineBar("Pitch control", 0.0, 5.0, state, "card")]))
    assert bar.get("fill") == state_colour(state)


def test_the_legend_of_the_timeline_names_each_colour_with_its_states() -> None:
    legend = " ".join(_texts(build_timeline_svg([TimelineBar("Pitch control", 0.0, 5.0, "ok", "card")])))
    assert "green = ok" in legend
    assert "red = failed or interrupted" in legend
    assert "amber = partial or running" in legend
    assert "grey = another state (named after the bar)" in legend
