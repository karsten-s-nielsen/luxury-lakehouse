"""Render the calc-layer cards as a static SVG DAG for the AI/ML Workflows page (spec D9; plan Task 9).

The page cannot use a CDN charting library (the v2 CSP blocks external hosts) and the cards are a fixed, small graph,
so the DAG is a self-contained inline SVG built here — no JavaScript, no external asset, CSP-safe. Nodes are laid out
in columns by their longest dependency depth (so the two compute layers read left to right), coloured by card type,
with one edge per `depends_on` entry. An edge is a straight line, or a path round the cards between its two ends when
the straight line would pass behind one of them. A card that is not `active` (planned, excluded, incomplete) has a
dashed outline, its status as a second text line, and its note as the hover title (calc-layer spec D10). With
`marks`, each marked card has the state of its last run and its freshness in words under its node (telemetry spec
C3); each word has the colour that the palette gives it, and never the colour alone. The fill of a card is the
palette's fill of its type. This module is Taipy-free and pure (cards -> HTML string), so it is unit-tested directly,
like `_monitoring_data`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from html import escape

from lakehouse.cards import WorkflowCard
from lakehouse.ui.palette import MUTED_ON_PAPER, TYPE_FILL, state_colour

__all__ = ["build_dag_html"]

_COL_W = 240  # horizontal gap between dependency layers
_ROW_H = 76  # vertical gap between nodes in a layer
_NODE_W = 196
_NODE_H = 48
_MARGIN = 20
# An edge that goes round other cards runs in the gap between two rows (28 px), this far above the lower row. That is
# under the words of the upper row (they end 16 px under its boxes) and clear of the boxes of the lower one.
_LANE_CLEAR = 6

# The fill of a node is the palette's fill of its card type (`TYPE_FILL`); the words inside a node are dark on that
# light fill, and `_IN_NODE` is for a second-rank word inside a node. The words under a node and the legend are on
# the dark paper of the app (the frame has no background). The colour of a word under a node is the palette's colour
# of that state or of that freshness (`state_colour`): the word itself says the state, and the colour only makes a
# problem easier to find.
_IN_NODE = "#475569"


def _depth(cards: Sequence[WorkflowCard]) -> dict[str, int]:
    """Each card's longest dependency chain length — its column. A source is 0; a node is 1 + the deepest parent."""
    by_id = {card.id: card for card in cards}
    memo: dict[str, int] = {}

    def depth(cid: str) -> int:
        if cid not in memo:
            deps = by_id[cid].depends_on
            memo[cid] = 0 if not deps else 1 + max(depth(dep) for dep in deps)
        return memo[cid]

    return {card.id: depth(card.id) for card in cards}


def _layout(cards: Sequence[WorkflowCard]) -> tuple[dict[str, tuple[int, int]], int, int]:
    """Place each card at (x, y) by dependency depth (its column) and row in that column, and return the positions with
    the SVG's pixel width and height. `build_dag_html` draws from this, and the page sizes the content frame from the
    height that the SVG says (`_workflows_charts.svg_height`), so the frame and the diagram cannot drift."""
    depth = _depth(cards)
    layers: dict[int, list[WorkflowCard]] = {}
    for card in cards:
        layers.setdefault(depth[card.id], []).append(card)

    pos: dict[str, tuple[int, int]] = {}
    for layer_index, column in sorted(layers.items()):
        for row_index, card in enumerate(column):
            pos[card.id] = (_MARGIN + layer_index * _COL_W, _MARGIN + row_index * _ROW_H)

    width = _MARGIN + (max(layers) + 1) * _COL_W
    height = _MARGIN + max(len(column) for column in layers.values()) * _ROW_H + 60  # + legend row
    return pos, width, height


def _px(value: float) -> str:
    """A coordinate as text: a whole number with no decimal point, any other number with one decimal."""
    return f"{value:.1f}".removesuffix(".0")


def _hits(start: tuple[float, float], end: tuple[float, float], box: tuple[float, float, float, float]) -> bool:
    """Whether the segment from `start` to `end` has a point inside `box` (left, top, right, bottom): the
    Liang-Barsky clip of the segment to the box."""
    (x1, y1), (x2, y2) = start, end
    left, top, right, bottom = box
    enter, leave = 0.0, 1.0
    for step, low, high in ((x2 - x1, left - x1, right - x1), (y2 - y1, top - y1, bottom - y1)):
        if step == 0:
            if low >= 0 or high <= 0:  # parallel to this pair of sides, and not between them
                return False
            continue
        first, last = sorted((low / step, high / step))
        enter, leave = max(enter, first), min(leave, last)
        if enter >= leave:
            return False
    return True


def _edge_points(source: str, target: str, pos: Mapping[str, tuple[int, int]]) -> list[tuple[float, float]]:
    """The points of the edge from the middle of the right side of `source` to the middle of the left side of
    `target`. Two points (a straight line) when that line passes behind no other card. If not, four points: out of
    the source into the gap between two rows, along the gap, and into the target. The gap is the one under the upper
    of the two rows, so the edges of one target that go round use one lane. The path is clear of every box: its two
    slanted parts are between two columns and its level part is between two rows."""
    (x1, y1), (x2, y2) = pos[source], pos[target]
    start, end = (float(x1 + _NODE_W), y1 + _NODE_H / 2), (float(x2), y2 + _NODE_H / 2)
    behind = any(
        _hits(start, end, (x, y, x + _NODE_W, y + _NODE_H))
        for card_id, (x, y) in pos.items()
        if card_id not in (source, target)
    )
    if not behind:
        return [start, end]
    lower_row = min(y1, y2) + _ROW_H  # the top of the row under the upper of the two ends
    lane = float(lower_row - _LANE_CLEAR)
    reach = (_COL_W - _NODE_W) / 2  # half the gap between two columns
    return [start, (start[0] + reach, lane), (end[0] - reach, lane), end]


def build_dag_html(cards: Sequence[WorkflowCard], *, marks: Mapping[str, tuple[str, str]] | None = None) -> str:
    """A self-contained inline-SVG DAG of the cards (no JS, no CDN; CSP-safe), embedded on the page through a Taipy
    content provider (an iframe — `template.Content` + a `RawHtml` var), which is the only path that renders a raw
    `<svg>` (Taipy's Markdown->JSX layer drops it). One `<g data-card-id=...>` per card and one element of the class
    `ll-dag-edge` per `depends_on` edge, with the two card ids in `data-from` and `data-to`: a `<line>`, or a
    `<polyline>` when the edge goes round other cards (`_edge_points`).

    `marks` maps a card id to (the state of its last run, its freshness). A marked node has both as attributes
    (`data-state`, `data-freshness`) and in words under its box, in the gap between two rows, so the size of the graph
    does not change. Each of the two words has its colour of the palette. A card with no mark is drawn as before."""
    pos, width, height = _layout(cards)

    edges: list[str] = []
    for card in cards:
        for dep in card.depends_on:
            points = _edge_points(dep, card.id, pos)
            ends = f'data-from="{escape(dep)}" data-to="{escape(card.id)}"'
            drawn = f'stroke="{MUTED_ON_PAPER}" stroke-width="1.5" marker-end="url(#ll-arrow)"'
            if len(points) == 2:
                (x1, y1), (x2, y2) = points
                edges.append(
                    f'<line class="ll-dag-edge" {ends} x1="{_px(x1)}" y1="{_px(y1)}" x2="{_px(x2)}" y2="{_px(y2)}" '
                    f"{drawn} />"
                )
            else:
                path = " ".join(f"{_px(x)},{_px(y)}" for x, y in points)
                edges.append(f'<polyline class="ll-dag-edge" {ends} points="{path}" fill="none" {drawn} />')

    nodes: list[str] = []
    for card in cards:
        x, y = pos[card.id]
        fill = TYPE_FILL[card.type]
        active = card.status == "active"
        dash = "" if active else ' stroke-dasharray="4 3"'
        title = f"<title>{escape(card.note)}</title>" if card.note else ""
        name_y = y + _NODE_H // 2 + (4 if active else -2)
        status_line = (
            ""
            if active
            else f'<text x="{x + _NODE_W // 2}" y="{y + _NODE_H // 2 + 13}" text-anchor="middle" font-size="10" '
            f'font-style="italic" fill="{_IN_NODE}">{escape(card.status)}</text>'
        )
        mark = marks.get(card.id) if marks is not None else None
        told, mark_line = "", ""
        if mark is not None:
            state, freshness = mark
            told = f' data-state="{escape(state)}" data-freshness="{escape(freshness)}"'
            mark_line = (
                f'<text x="{x + _NODE_W // 2}" y="{y + _NODE_H + 13}" text-anchor="middle" font-size="10" '
                f'fill="{MUTED_ON_PAPER}"><tspan fill="{state_colour(state)}">{escape(state)}</tspan> · '
                f'<tspan fill="{state_colour(freshness)}">{escape(freshness)}</tspan></text>'
            )
        nodes.append(
            f'<g data-card-id="{escape(card.id)}"{told}>{title}'
            f'<rect x="{x}" y="{y}" width="{_NODE_W}" height="{_NODE_H}" rx="8" fill="{fill}" '
            f'stroke="#475569" stroke-width="1"{dash} />'
            f'<text x="{x + _NODE_W // 2}" y="{name_y}" text-anchor="middle" '
            f'font-size="12" fill="#0f172a">{escape(card.name)}</text>'
            f"{status_line}{mark_line}"
            "</g>"
        )

    legend_y = height - 34
    legend: list[str] = []
    for i, (kind, fill) in enumerate(TYPE_FILL.items()):
        lx = _MARGIN + i * 120
        legend.append(
            f'<rect x="{lx}" y="{legend_y}" width="14" height="14" rx="3" fill="{fill}" '
            f'stroke="#475569" stroke-width="1" />'
            f'<text x="{lx + 20}" y="{legend_y + 12}" font-size="11" fill="{MUTED_ON_PAPER}">{kind}</text>'
        )
    lx = _MARGIN + len(TYPE_FILL) * 120
    legend.append(
        f'<rect x="{lx}" y="{legend_y}" width="14" height="14" rx="3" fill="#ffffff" '
        f'stroke="#475569" stroke-width="1" stroke-dasharray="4 3" />'
        f'<text x="{lx + 20}" y="{legend_y + 12}" font-size="11" fill="{MUTED_ON_PAPER}">'
        "dashed: planned, excluded or incomplete (hover a step for why)</text>"
    )
    if marks is not None:
        legend.append(
            f'<text x="{_MARGIN}" y="{legend_y + 28}" font-size="11" fill="{MUTED_ON_PAPER}">'
            "under a step: the state of its last run · its freshness (green: ok or fresh; "
            "red: failed or interrupted; amber: partial, running or stale)</text>"
        )

    marker = (
        '<defs><marker id="ll-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
        f'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="{MUTED_ON_PAPER}" /></marker></defs>'
    )
    return (
        f'<div class="ll-dag" role="img" aria-label="Calc-layer workflow DAG">'
        f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
        f'xmlns="http://www.w3.org/2000/svg">'
        f"{marker}{''.join(edges)}{''.join(nodes)}{''.join(legend)}"
        "</svg></div>"
    )
