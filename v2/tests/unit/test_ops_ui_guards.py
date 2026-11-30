"""The gold-standard Ops UI invariants (design 2026-10-29): no page writes Taipy markup, every CSS class the template
can emit has a rule, every page carries the chrome and the shared notice, and the css_file seam is a basename.

Two more guards (telemetry spec §20.3 C9.6, §20.5 item 34): no module under `ui/pages` writes page structure as text
(`structure_problems`), and no text that a page fills holds a form that stands in for structure (`text_problems`)."""

from __future__ import annotations

import ast
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from functools import partial
from importlib import import_module
from itertools import pairwise
from pathlib import Path
from typing import Final, get_args

import pytest
from lakekit import LakeKit
from pagekit import real_services
from runkit import FakeAdapter, FakeParser, active, entry, save_settings
from sourcekit import docstring_nodes
from workflowkit import seed_card_history

import lakehouse.ui.pages as pages_pkg
from lakehouse.cards import SLICE_CARDS, CardLimits
from lakehouse.cards.model import CardType
from lakehouse.runs.run import run_ingestion
from lakehouse.services.workflows import CardRunState, Freshness
from lakehouse.ui import shell
from lakehouse.ui.cells import ALL_CLASSES, cell_class
from lakehouse.ui.palette import PALETTE, TYPE_FILL, state_colour
from lakehouse.ui.template import (
    Button,
    CellKind,
    Control,
    Expandable,
    NavSection,
    PageConfig,
    Prose,
    Section,
    StatCard,
    Table,
    Text,
    build_page,
    build_sidebar_section,
    iter_elements,
)

_PAGES_DIR = Path(pages_pkg.__file__).resolve().parent
_STYLES = (Path(shell.__file__).resolve().parent / "styles.css").read_text(encoding="utf-8")


def test_no_page_writes_taipy_markup() -> None:
    """Goal 1: a page file writes no Taipy control markup or CSS class — all of it lives in the template. This is the
    exact rev-1 regression (a page re-added a <|…|> control); the suite, not a manual review, must catch it now
    (spec S07a / A-SPEC-01)."""
    for name in shell.PAGE_MODULES:
        src = (_PAGES_DIR / f"{name}.py").read_text(encoding="utf-8")
        assert "<|" not in src, f"{name}.py writes Taipy control markup"
        assert "class_name=" not in src, f"{name}.py writes a CSS class"
        module = import_module(f"lakehouse.ui.pages.{name}")
        assert hasattr(module, "CONFIG") and hasattr(module, "refresh"), f"{name} must expose a PageConfig + refresh"
        assert not hasattr(module, "page_markdown"), f"{name} still has the removed string renderer page_markdown"


def _emitted_classes(markup: str) -> set[str]:
    classes: set[str] = set()
    for match in re.findall(r"class_name=([A-Za-z0-9 _-]+)", markup):
        classes.update(match.split())
    for match in re.findall(r'class="([^"]+)"', markup):
        classes.update(match.split())
    return classes


def test_every_emittable_class_has_a_css_rule() -> None:
    """Goal: every class the template can emit has a rule in styles.css, so no control ships unstyled (the anti-goal).
    A full page + the sidebar + the root chrome + the sign-in notice exercise every emitter (spec S07b / A-SPEC-02)."""
    cfg = PageConfig(
        title="T",
        icon="database",
        nav_section=NavSection("Operations"),
        description="d",
        stats=(StatCard("Cards", "stat", "What the figure is.", detail_var="stat_detail"), StatCard("N", "n", "Help.")),
        body=(
            Prose("p"),
            Text("t"),
            Table("rows"),
            Table("r2", render_var="g"),
            Table("r3", cell_kinds=(("Type", "type"), ("Status", "state"), ("Freshness", "freshness"))),
            Table("r4", one_line=True),
            Button("B", "on_b", primary=True),
            Button("C", "on_c"),
            Section("S", (Control("selector", "v", label="L", lov="lov", help="h"), Control("toggle", "w", label="W"))),
            Expandable("What the columns show", (Text("columns"),)),
        ),
        sidebar_widgets=(Control("selector", "s", label="Src", lov="l"), Control("toggle", "tg", label="Tg")),
    )
    markup = (
        build_page(cfg)
        + build_sidebar_section("Filters", cfg.sidebar_widgets, condition='current_page == "x"')
        + shell.build_root_page(shell.nav_markdown(), "")
        + shell._SIGNIN_NOTICE  # pyright: ignore[reportPrivateUsage]
    )
    emitted = _emitted_classes(markup)
    assert {"ll-stats-bar", "ll-stat-card", "ll-stat-label", "ll-stat-detail", "ll-expandable"} <= emitted
    assert "ll-table-one-line" in emitted
    # a cell class is not in the markup: a callback gives it when the table renders (spec C9.4)
    for cls in sorted(emitted | set(ALL_CLASSES)):
        # a complete selector token, not a substring: `.ll-table` must not be satisfied by `.ll-table-foo` (B-22)
        assert re.search(rf"\.{re.escape(cls)}(?![\w-])", _STYLES), f"class {cls!r} is emitted but has no CSS rule"


def test_the_stylesheet_holds_no_state_colour_and_no_word_that_the_public_page_refuses() -> None:
    """The colour of a state is a variable of the palette (spec O10): a `#rrggbb` copy in a rule of a cell mark would
    drift from it. And the public page inlines the whole stylesheet, where its privacy test refuses the text `match`
    (template design, fact 7)."""
    assert "match" not in _STYLES.lower()
    marks = re.findall(r"\.ll-cell-[a-z-]+[^{]*\{[^}]*\}", _STYLES)
    assert marks, "the stylesheet has no rule for a cell mark"
    for rule in marks:
        assert not re.search(r"#[0-9a-fA-F]{3,8}\b", rule), f"a cell mark holds a colour of its own: {rule}"
    for name in ("good", "watch", "bad", "muted"):
        assert f"var(--color-state-{name})" in _STYLES


def _mark_colour(cls: str) -> str:
    """The colour of the mark of a cell class: the palette value of the variable that the rule of the class names."""
    found = re.findall(rf"(?m)^\.taipy-table td\.{re.escape(cls)}::before \{{[^}}]*var\(--(color-[a-z-]+)\)", _STYLES)
    assert len(found) == 1, f"the rule of {cls!r} names {len(found)} colour variables"
    return PALETTE[found[0].replace("-", "_")]


@pytest.mark.parametrize(
    ("kind", "word"),
    [
        *(("state", word) for word in (*get_args(CardRunState), "skipped", "not run", "planned")),
        *(("freshness", word) for word in get_args(Freshness)),
    ],
)
def test_the_mark_of_a_cell_has_the_colour_that_the_graph_gives_its_word(kind: CellKind, word: str) -> None:
    """Spec O10: one state has one colour on a page. The graph and the timeline take it from `palette.state_colour`.
    A cell mark gets it through a variable of the page, which the rule of its class names. So a rule that names
    another variable gives the same word two colours on one page, and this test fails."""
    assert _mark_colour(cell_class(kind, word)) == state_colour(word)


@pytest.mark.parametrize("card_type", get_args(CardType))
def test_the_mark_of_a_type_cell_has_the_fill_of_that_type_in_the_graph(card_type: str) -> None:
    assert _mark_colour(cell_class("type", card_type)) == TYPE_FILL[card_type]


def _cell_rules(cls: str) -> list[str]:
    """The bodies of the rules of the cell itself (not of its mark) whose list of selectors names the class."""
    return [
        body
        for selectors, body in re.findall(r"(?m)^(\.taipy-table td\.ll-cell-[^{]*)\{([^}]*)\}", _STYLES)
        if f".taipy-table td.{cls}" in {selector.strip() for selector in selectors.split(",")}
    ]


@pytest.mark.parametrize("cls", sorted(ALL_CLASSES))
def test_the_word_of_a_marked_cell_has_the_colour_of_its_mark(cls: str) -> None:
    """v1 gives the word and the mark of a cell one colour (`hf_taipy_app/src/style_v2.css`, the cell rules: "colored
    dot (::before) + colored text"). The first v2 rules coloured the mark only, so "ok" and "failed" were the grey of
    every other word (seen in the screenshots of telemetry plan Task 37)."""
    colours = [
        name for body in _cell_rules(cls) for name in re.findall(r"(?<![\w-])color: var\(--(color-[a-z-]+)\)", body)
    ]
    assert len(colours) == 1, f"the rules of the cell {cls!r} name {len(colours)} colours for its word"
    assert PALETTE[colours[0].replace("-", "_")] == _mark_colour(cls)


#: The v1 form of a marked cell (`hf_taipy_app/src/style_v2.css`, the cell rules): the size and the weight of the
#: word, by the kind of the column.
_V1_CELL_FORM: Final[dict[str, tuple[str, str]]] = {
    "ll-cell-type-": ("0.75rem", "600"),
    "ll-cell-status-": ("0.75rem", "600"),
    "ll-cell-fresh-": ("0.8rem", "500"),
}


@pytest.mark.parametrize("cls", sorted(ALL_CLASSES))
def test_a_marked_cell_keeps_its_mark_and_its_word_on_one_line_in_the_v1_form(cls: str) -> None:
    """v1 keeps the mark and the word of a cell on one line (`white-space: nowrap`), in a smaller, bolder type. With
    no such rule, a word that wraps (a freshness of "6.8 min old, no limit set") left its mark alone on the line
    above it (seen in the screenshots of telemetry plan Task 37)."""
    bodies = " ".join(_cell_rules(cls))
    assert "white-space: nowrap !important" in bodies, cls
    [(size, weight)] = [form for prefix, form in _V1_CELL_FORM.items() if cls.startswith(prefix)]
    assert f"font-size: {size} !important" in bodies and f"font-weight: {weight} !important" in bodies, cls


def _rule(selector: str) -> str:
    """The body of the one rule of the stylesheet that has exactly this selector."""
    found = re.findall(rf"(?m)^{re.escape(selector)} \{{([^}}]*)\}}", _STYLES)
    assert len(found) == 1, f"the stylesheet has {len(found)} rules for {selector!r}"
    return found[0]


def test_a_table_of_one_line_rows_keeps_each_cell_on_one_line() -> None:
    """`Table(one_line=True)` (the owner's decision for the cards table, telemetry plan Task 37): no cell of the table
    wraps, so a row is one line high and the box shows about ten rows; a wide row scrolls sideways in the box."""
    assert "white-space: nowrap !important" in _rule(".ll-table-one-line td")


def test_a_long_word_in_a_text_breaks_so_no_text_makes_the_page_wider_than_the_window() -> None:
    """The list of the library versions of a card is one word of 1302 px (`numba==0.68.1;llvmlite==…`, in a code
    span). At a window of 768 px it made the Workflows page 1374 px wide (the measure of the screenshots of telemetry
    plan Task 37). A word that does not fit on its line breaks inside, so a text keeps the width of its column."""
    assert "overflow-wrap: anywhere" in _rule(".taipy-text-markdown")


def test_a_section_inside_a_section_has_no_frame_of_its_own() -> None:
    """Spec C9.2 and C9.6 put a section inside a section: the eight sections of a detail view, and a labelled group
    inside one of them. With the frame of a top section at each level, the detail of one card is three boxes inside
    each other. So an inner section takes the v1 form of a detail section: no frame, and a line that closes it. A
    group at the third level has no line, and its title is a label: smaller and muted."""
    top = _rule(".ll-section")
    assert "border: 1px solid" in top and "border-radius: 8px" in top  # the frame of a top section stays
    inner = _rule(".ll-section .ll-section")
    assert "border: none" in inner and "border-bottom: 1px solid" in inner and "border-radius: 0" in inner
    assert "border-bottom: none" in _rule(".ll-section .ll-section:last-child")
    assert "border-bottom: none" in _rule(".ll-section .ll-section .ll-section")
    label = _rule(".ll-section .ll-section .ll-section .ll-subtitle")
    assert "font-size: 0.85rem" in label and "color: rgba(255, 255, 255, 0.6)" in label


#: What the scan of state writes gives for a write whose name it cannot read (an f-string, a variable): the guard
#: then fails, so a write that the scan cannot check is never a pass.
UNREADABLE_NAME: Final = "<a name that the scan cannot read>"
#: The callback hooks of a Taipy `Gui` (`gui.py`, the `on_*` attributes). The wiring of a Gui writes them on a
#: parameter that is typed `Any`, as a state is (Taipy has no type stubs), so the scan cannot tell the two apart by
#: type. A hook is an attribute of the Gui and never the name of a page variable.
_GUI_HOOKS: Final = frozenset({"on_action", "on_change", "on_exception", "on_init", "on_navigate", "on_status"})


def _literal_names(tree: ast.Module) -> dict[str, str]:
    """The module-level names of a source that hold one literal text (`NAME = "rows"`, also with an annotation)."""
    found: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets, value = node.targets, node.value
        elif isinstance(node, ast.AnnAssign):
            targets, value = [node.target], node.value
        else:
            continue
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            found.update({target.id: value.value for target in targets if isinstance(target, ast.Name)})
    return found


#: The attributes of an object that hold a state (`ctx.state`, `self._state`).
_STATE_ATTRIBUTES: Final = frozenset({"state", "_state"})


def _parts(target: ast.expr) -> list[ast.expr]:
    """The single targets of an assignment target: the parts of a tuple or a list, at each depth, and of a star."""
    if isinstance(target, ast.Tuple | ast.List):
        return [part for element in target.elts for part in _parts(element)]
    if isinstance(target, ast.Starred):
        return _parts(target.value)
    return [target]


def state_writes(source: str, namespace: Mapping[str, object] | None = None) -> set[str]:
    """The names that a source writes on a Taipy state. A state is a parameter of a function or of a function around
    it (any name but `self` and `cls`), a name that a function binds to a state (`st = state`, also through another
    such name), or the attribute `state` or `_state` of an object. A write is an assignment to an attribute of a
    state (also as a part of a tuple or a list, at any depth, or after a star), `setattr(<state>, <name>, ...)`,
    `object.__setattr__(<state>, <name>, ...)`, `<state>.__setattr__(<name>, ...)` and Taipy's
    `<state>.assign(<name>, ...)`. A name is a literal, or a module-level name that holds a text (in the source, or in
    `namespace`, the module's own names); any other name, and a write through `vars(<state>)` or `<state>.__dict__`,
    gives `UNREADABLE_NAME`. The scan does not follow a state that a loop takes out of a container."""
    tree = ast.parse(source)
    known = {name: value for name, value in (namespace or {}).items() if isinstance(value, str)}
    known.update(_literal_names(tree))
    names: set[str] = set()

    def name_of(node: ast.expr) -> str:
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Name) and node.id in known:
            return known[node.id]
        return UNREADABLE_NAME

    def holds_state(expr: ast.expr, params: frozenset[str]) -> bool:
        if isinstance(expr, ast.Name):
            return expr.id in params
        return isinstance(expr, ast.Attribute) and expr.attr in _STATE_ATTRIBUTES

    def is_namespace_of_state(expr: ast.expr, params: frozenset[str]) -> bool:
        """`vars(<state>)` or `<state>.__dict__`: a write into it sets a name that the scan cannot read."""
        if isinstance(expr, ast.Call) and isinstance(expr.func, ast.Name) and expr.func.id == "vars" and expr.args:
            return holds_state(expr.args[0], params)
        return isinstance(expr, ast.Attribute) and expr.attr == "__dict__" and holds_state(expr.value, params)

    def with_aliases(function: ast.AST, params: frozenset[str]) -> frozenset[str]:
        """The names of a state in a function, with each name that the function binds to a state."""
        found = set(params)
        while True:
            more = {
                target.id
                for node in ast.walk(function)
                if isinstance(node, ast.Assign) and holds_state(node.value, frozenset(found))
                for target in node.targets
                if isinstance(target, ast.Name) and target.id not in found
            }
            if not more:
                return frozenset(found)
            found |= more

    def visit(node: ast.AST, params: frozenset[str]) -> None:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            given = (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)
            params = with_aliases(node, params | {arg.arg for arg in given if arg.arg not in ("self", "cls")})
        targets: list[ast.expr] = []
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
        elif isinstance(node, ast.AugAssign | ast.AnnAssign):
            targets = [node.target]
        for part in (part for target in targets for part in _parts(target)):
            if isinstance(part, ast.Attribute) and holds_state(part.value, params) and part.attr not in _GUI_HOOKS:
                names.add(part.attr)
            if isinstance(part, ast.Subscript) and is_namespace_of_state(part.value, params):
                names.add(UNREADABLE_NAME)  # vars(state)[name] = value
        if isinstance(node, ast.Call):
            func, args = node.func, node.args
            if isinstance(func, ast.Name) and func.id == "setattr" and len(args) > 1 and holds_state(args[0], params):
                names.add(name_of(args[1]))
            if (
                isinstance(func, ast.Attribute)
                and func.attr in ("update", "setdefault", "__setitem__")
                and is_namespace_of_state(func.value, params)
            ):
                names.add(UNREADABLE_NAME)  # vars(state).update(...), state.__dict__.update(...)
            if isinstance(func, ast.Attribute) and func.attr in ("assign", "__setattr__") and args:
                if holds_state(func.value, params):
                    names.add(name_of(args[0]))
                elif func.attr == "__setattr__" and len(args) > 1 and holds_state(args[0], params):
                    names.add(name_of(args[1]))  # object.__setattr__(state, name, value)
        for child in ast.iter_child_nodes(node):
            visit(child, params)

    visit(tree, frozenset())
    return names


def test_a_module_with_no_page_writes_only_the_names_of_the_shell() -> None:
    """Taipy binds a state name in the module of the function that writes it (`taipy/gui/state.py`, `_set_context`),
    and a module with no page has no context of its own: its write lands in the context that is current, which is
    the shell on a navigation. So the module of a page writes the names of that page, and a helper returns values.
    `ui/pages/schedule.py` wrote the four names of the Settings schedule, and the Settings page never showed them
    (seen in the screenshots of telemetry plan Task 37). A name of the shell (the shared filters, the notice) binds
    in the shell, so a helper may write it. A write whose name the scan cannot resolve is a problem too."""
    shell_names = set(vars(shell))
    src = _PAGES_DIR.parent.parent
    found: dict[str, list[str]] = {}
    for path in sorted([*(src / "ui").rglob("*.py"), *(src / "web").rglob("*.py")]):
        name = path.relative_to(src).with_suffix("").as_posix().replace("/", ".")
        module = import_module(f"lakehouse.{name}")
        if hasattr(module, "page"):
            continue
        writes = state_writes(path.read_text(encoding="utf-8"), vars(module))
        if foreign := sorted(written for written in writes if written not in shell_names):
            found[name] = foreign
    assert found == {}, (
        f"a module with no page writes the names of a page, or a name that the scan cannot read: {found}"
    )


@pytest.mark.parametrize(
    ("source", "names"),
    [
        ("def fill(state, rows):\n    state.rows = rows\n    return state.notice\n", {"rows"}),
        ("def fill(state):\n    state.cron, state.enabled = '', False\n", {"cron", "enabled"}),
        ("def fill(state):\n    setattr(state, 'version', 1)\n", {"version"}),
        ("NAME = 'rows'\ndef fill(state):\n    setattr(state, NAME, 1)\n", {"rows"}),
        ("def fill(state):\n    state.assign('rows', 1)\n", {"rows"}),
        ("NAME = 'rows'\ndef fill(state):\n    state.assign(NAME, 1)\n", {"rows"}),
        ("def fill(s):\n    s.rows = 1\n", {"rows"}),
        ("def fill(ctx):\n    ctx.state.rows = 1\n", {"rows"}),
        ("def outer(state):\n    def inner():\n        state.rows = 1\n    return inner\n", {"rows"}),
        ("def fill(state, n):\n    setattr(state, f'rows_{n}', 1)\n", {"<a name that the scan cannot read>"}),
        ("def fill(state, name):\n    state.assign(name, 1)\n", {"<a name that the scan cannot read>"}),
        ("def fill(state):\n    st = state\n    st.rows = 1\n", {"rows"}),
        ("def fill(state):\n    st = state\n    again = st\n    again.rows = 1\n", {"rows"}),
        ("def fill(state):\n    [state.rows, state.cron] = {}, ''\n", {"rows", "cron"}),
        (
            "def fill(state):\n    (state.rows, (state.cron, state.enabled)) = {}, ('', 0)\n",
            {"rows", "cron", "enabled"},
        ),
        ("def fill(state, rest):\n    state.rows, *state.more = rest\n", {"rows", "more"}),
        ("def fill(state):\n    state.__setattr__('rows', 1)\n", {"rows"}),
        ("def fill(state):\n    object.__setattr__(state, 'rows', 1)\n", {"rows"}),
        ("class Page:\n    def fill(self):\n        self._state.rows = 1\n", {"rows"}),
        ("def fill(state):\n    vars(state).update(rows=1)\n", {"<a name that the scan cannot read>"}),
        ("def fill(state):\n    state.__dict__['rows'] = 1\n", {"<a name that the scan cannot read>"}),
        ("def defaults(module):\n    return dict(vars(module).items())\n", set[str]()),
        ("class Kit:\n    def __init__(self):\n        self.rows = 1\n", set[str]()),
        ("def install(gui, dispatch):\n    gui.on_action = dispatch\n", set[str]()),
        ("def fill(state):\n    rows = state.rows\n    return rows\n", set[str]()),
    ],
    ids=[
        "attribute",
        "tuple",
        "setattr-literal",
        "setattr-constant",
        "assign-literal",
        "assign-constant",
        "another-parameter-name",
        "state-of-an-object",
        "closure",
        "setattr-f-string",
        "assign-variable",
        "alias",
        "alias-of-an-alias",
        "list-target",
        "nested-tuple",
        "starred",
        "dunder-setattr",
        "object-setattr",
        "private-state-of-an-object",
        "vars-update",
        "dict-item",
        "a-read-of-vars-is-no-write",
        "self-is-no-state",
        "a-gui-hook-is-no-state-name",
        "a-read-is-no-write",
    ],
)
def test_the_scan_of_state_writes_sees_each_form(source: str, names: set[str]) -> None:
    """Each form of a state write that reviewer A tried on the first scan (finding CALT-AM1-IMPL-A-01) and reviewer B
    named (SKTI-AM1I-B01): a name in a constant, Taipy's `State.assign`, a parameter with another name, the state of
    an object, a name that the scan cannot read. The first scan saw only `state.<name> = ...` and a literal
    `setattr`, so a helper that wrote `setattr(state, NAME, ...)` stayed green. Round 2 (reviewer A, C6; reviewer B,
    r2-C05) added an alias, a list target, a nested tuple, a starred target, `__setattr__`, `self._state` and
    `vars(state)`."""
    assert state_writes(source) == names


def test_every_page_carries_chrome_and_shared_notice() -> None:
    """Every page's built Markdown has the lakehouse header and the shared action notice (spec S02)."""
    for name in shell.PAGE_MODULES:
        cfg = import_module(f"lakehouse.ui.pages.{name}").CONFIG
        md = build_page(cfg)
        assert md.lstrip().startswith("## "), f"{name} has no page header"
        assert "ll-action-notice" in md and "{ll_action_notice}" in md, f"{name} drops the shared notice"


def test_tuple_lov_selectors_bind_by_id() -> None:
    """The Source and Tournaments selectors on the Data sources page use (id, label) lov, so each must set
    value_by_id, or Taipy binds the whole tuple and the pick/save break (V2UI-IMPL-23)."""
    from lakehouse.ui.pages import modules
    from lakehouse.ui.template import iter_controls

    tuple_lov_vars = {"filter_module", "filter_tournaments"}
    for control in iter_controls(modules.CONFIG):
        if control.var in tuple_lov_vars:
            assert control.value_by_id, f"{control.var} has an (id, label) lov but value_by_id is not set"


def test_css_file_is_a_basename() -> None:
    """The seam fact 1: css_file is the basename served over http, never an absolute file:// path."""
    assert shell.STYLES_CSS.name == "styles.css" and shell.STYLES_CSS.is_file()


def test_root_chrome_emits_the_lakehouse_classes() -> None:
    """build_root_page emits the lakehouse chrome classes (review B-M5 / V2UI-07). Seen to fail: drop ll-title-row
    (or any chrome class) from build_root_page and the brand/sidebar/footer lose their styling hooks."""
    chrome = shell.build_root_page(shell.nav_markdown(), shell._sidebar_sections())  # pyright: ignore[reportPrivateUsage]
    for cls in ("sidebar", "ll-title-row", "ll-brand", "ll-footer", "ll-nav-header"):
        assert cls in chrome, f"root chrome missing {cls}"
    assert "<|content|>" in chrome  # the page-content slot


# --- the source guard: no page module writes structure as text (telemetry spec §20.3 C9.6) ---------------------------

#: The two modules that make SVG markup for a content frame (ADR-016). They are exempt from the HTML check only.
_SVG_MODULES: Final = frozenset({"_workflows_charts.py", "_workflows_dag.py"})
_HEADING: Final = re.compile(r"^ {0,3}#{1,6} ", re.MULTILINE)
_THEMATIC_BREAK: Final = re.compile(r"^ {0,3}(?:-{3,}|\*{3,}|_{3,})[ \t]*$", re.MULTILINE)
_TABLE_ROW: Final = re.compile(r"^ {0,3}\|.*\|[ \t]*$", re.MULTILINE)
_HTML_TAG: Final = re.compile(r"</?[A-Za-z][A-Za-z0-9-]*(?:\s[^<>]*)?/?>")
_BINDING: Final = re.compile(r"^\{[A-Za-z_][A-Za-z0-9_.]*\}$")
#: What stands for a formatted value of an f-string in the text that the checks read: no word, no space, no mark.
_VALUE: Final = "\x00"


def _texts(tree: ast.AST) -> list[tuple[int, str]]:
    """Each string of the source that is not a docstring, with its line. An f-string is one text: its formatted
    values are replaced by a mark, so a check reads the line as the page would get it."""
    skip = docstring_nodes(tree)
    texts: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.JoinedStr):
            parts: list[str] = []
            for value in node.values:
                if isinstance(value, ast.Constant) and isinstance(value.value, str):
                    parts.append(value.value)
                    skip.add(id(value))
                else:
                    parts.append(_VALUE)
            texts.append((node.lineno, "".join(parts)))
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip:
            texts.append((node.lineno, node.value))
    return sorted(texts)


def _structure_forms(text: str, *, svg_module: bool) -> list[str]:
    """The forms of page structure in one text: a Markdown heading, a thematic break, a Markdown table row, an HTML
    tag (not in an SVG module), Taipy markup, a CSS class, a binding."""
    checks = [
        (_HEADING.search(text), "a Markdown heading"),
        (_THEMATIC_BREAK.search(text), "a thematic break"),
        (_TABLE_ROW.search(text), "a Markdown table row"),
        (None if svg_module else _HTML_TAG.search(text), "an HTML tag"),
        ("<|" in text, "Taipy markup"),
        ("class_name=" in text, "a CSS class"),
        (_BINDING.match(text), "a binding"),
    ]
    return [name for found, name in checks if found]


def structure_problems(source: str, *, svg_module: bool) -> list[str]:
    """What a page module writes that is page structure and not text content. The template holds all structure
    (template design, Goals), so each form of `_structure_forms` is a problem in a module under `ui/pages`."""
    return [
        f"line {line}: {form}"
        for line, text in _texts(ast.parse(source))
        for form in _structure_forms(text, svg_module=svg_module)
    ]


def value_structure_problems(value: str) -> list[str]:
    """The forms of page structure in a text that a page fills (a `Text` value or a `Prose`). A page can build a form
    that no one string of its source holds (`"#" * 2 + " Graph"`, reviewer B, SKTI-AM1I-B01), so the filled values
    are read too."""
    return [f"page structure in a filled text: {form}" for form in _structure_forms(value, svg_module=False)]


@pytest.mark.parametrize(
    ("with_form", "without_form", "problem"),
    [
        (r'TEXT = "### Graph\n\nThe cards."', 'TEXT = "Graph. The cards."', "a Markdown heading"),
        (r'TEXT = "Before.\n\n---\n\nAfter."', 'TEXT = "Before - and --- after."', "a thematic break"),
        (r'TEXT = "| Column | Help |\n|---|---|"', 'TEXT = "Column | Help"', "a Markdown table row"),
        ('TEXT = "<div>The cards.</div>"', 'TEXT = "A run of < 3 s and > 1 s."', "an HTML tag"),
        ('TEXT = "<|{rows}|table|>"', 'TEXT = "The rows of a table."', "Taipy markup"),
        ('TEXT = "class_name=ll-table"', 'TEXT = "The name of a class."', "a CSS class"),
        ('HEIGHT = "{workflows_height}"', 'HEIGHT = "A {word} in a sentence."', "a binding"),
    ],
    ids=["heading", "thematic-break", "table-row", "html", "taipy-markup", "css-class", "binding"],
)
def test_the_source_guard_sees_each_form(with_form: str, without_form: str, problem: str) -> None:
    assert structure_problems(with_form, svg_module=False) == [f"line 1: {problem}"]
    assert structure_problems(without_form, svg_module=False) == []


def test_an_svg_module_may_write_markup_and_a_page_module_may_not() -> None:
    source = 'SVG = "<svg width=\\"10\\"><rect/></svg>"'
    assert structure_problems(source, svg_module=False) == ["line 1: an HTML tag"]
    assert structure_problems(source, svg_module=True) == []
    # the exemption is for HTML only: an SVG module writes no heading either
    assert structure_problems('TEXT = "## Title"', svg_module=True) == ["line 1: a Markdown heading"]


def test_the_source_guard_reads_an_f_string_as_one_text_and_skips_a_docstring() -> None:
    built = (
        "def top(name: str) -> str:\n"
        '    """## A docstring is not page text."""\n'
        r'    return f"## {name}\n\n"'
    )
    assert structure_problems(built, svg_module=False) == ["line 3: a Markdown heading"]
    # a mark that starts a piece of an f-string in the middle of a line is not at the start of a line
    assert structure_problems('def f(n: int) -> str:\n    return f"{n}# of runs"', svg_module=False) == []
    # an f-string that gives a binding is a binding
    assert structure_problems('NAME = "x"\nHEIGHT = f"{{{NAME}}}"', svg_module=False) == []  # a value inside: no name
    assert structure_problems('HEIGHT = f"{{workflows_height}}"', svg_module=False) == ["line 1: a binding"]


def test_no_page_module_writes_structure() -> None:
    """Every module under `ui/pages`, also a data module with a leading underscore: the guard of 2026-10-29 read the
    page modules only and looked for two marks, so a page could build its layout as Markdown text and stay green."""
    problems = [
        f"{path.name}: {problem}"
        for path in sorted(_PAGES_DIR.glob("*.py"))
        for problem in structure_problems(path.read_text(encoding="utf-8"), svg_module=path.name in _SVG_MODULES)
    ]
    assert problems == [], "a page module writes structure:\n" + "\n".join(problems)


# --- the text guard: no text of a page stands in for structure (telemetry spec §20.3 C9.6) ---------------------------

_PARAGRAPH_BREAK: Final = re.compile(r"\n[ \t]*\n")
_EMPHASIS_ONLY: Final = re.compile(r"^(?:\*\*[^*\n]+\*\*|__[^_\n]+__|\*[^*\n]+\*|_[^_\n]+_)$")
_ELEMENT: Final = r"(?:table|list|chart|graph|timeline|diagram|panel|section|selector|figure)s?"
_PLACE: Final = re.compile(
    rf"\bthe (?:(?:first|second|third|fourth|last|next|previous) {_ELEMENT}|{_ELEMENT} (?:below|above))\b",
    re.IGNORECASE,
)
_LIST_ITEM: Final = re.compile(r"^ {0,3}(?:[-*+] |\d+[.)] )")


def text_problems(value: str) -> list[str]:
    """What a text of a page holds that stands in for structure (spec C9.6): a paragraph that is emphasis only (a
    label made with bold text), words that name the place of another element, and a label paragraph directly before
    a list. A label paragraph is a paragraph of one line that ends with a colon."""
    problems = [
        f"a paragraph of emphasis only: {paragraph.strip()!r}"
        for paragraph in _PARAGRAPH_BREAK.split(value)
        if _EMPHASIS_ONLY.match(paragraph.strip())
    ]
    problems.extend(
        f"words that name the place of another element: {found.group(0)!r}" for found in _PLACE.finditer(value)
    )
    lines = value.split("\n")
    for index, line in enumerate(lines):
        starts_a_paragraph = index == 0 or not lines[index - 1].strip()
        if not starts_a_paragraph or not line.strip().endswith(":") or _LIST_ITEM.match(line):
            continue
        following = next((later for later in lines[index + 1 :] if later.strip()), "")
        if _LIST_ITEM.match(following):
            problems.append(f"a label paragraph before a list: {line.strip()!r}")
    return problems


@pytest.mark.parametrize(
    ("with_form", "without_form", "problem"),
    [
        (
            "Started 2026-10-27 12:00.\n\n**Spend: est. 0.0035 USD at 2026-10-26 rates (process time)**\n\nThe steps.",
            "**In flight:** idsse_public, parse (1 of 2)",
            "a paragraph of emphasis only",
        ),
        (
            "The chart shows the last 30 runs.\n\n*Lower is better.*",
            "A value with *one word* in emphasis, and a product of 2 * 3 * 4.",
            "a paragraph of emphasis only",
        ),
        (
            "The table below has one row for each visit.",
            "A written match is often above the median of the card.",
            "words that name the place of another element",
        ),
        (
            "The first chart is the distribution.",
            "The first written match of the run took 4.2 s.",
            "words that name the place of another element",
        ),
        (
            "Limits breached:\n\n- none",
            "Limits breached: none.\n\n- a list with no label before it",
            "a label paragraph before a list",
        ),
        (
            "The card reads these tables.\n\nReads:\n- spadl_actions\n- dim_matches",
            "The run did this:\n\nIt wrote one match.",
            "a label paragraph before a list",
        ),
    ],
    ids=["bold-line", "italic-line", "element-below", "ordinal-element", "label-blank-list", "label-list"],
)
def test_the_text_guard_sees_each_form(with_form: str, without_form: str, problem: str) -> None:
    found = text_problems(with_form)
    assert len(found) == 1 and found[0].startswith(problem), found
    assert text_problems(without_form) == []


@pytest.mark.parametrize(
    ("with_form", "without_form", "form"),
    [
        ("## Graph\n\nThe cards.", "Graph: the cards, and # 2 of 3.", "a Markdown heading"),
        ("Before.\n\n---\n\nAfter.", "Before - and --- after.", "a thematic break"),
        ("| Column | Help |\n|---|---|", "Column | Help", "a Markdown table row"),
        ("<div>The cards.</div>", "A run of < 3 s and > 1 s.", "an HTML tag"),
        ("<|{rows}|table|>", "The rows of a table.", "Taipy markup"),
        ("class_name=ll-table", "The name of a class.", "a CSS class"),
        ("{workflows_height}", "A {word} in a sentence.", "a binding"),
    ],
    ids=["heading", "thematic-break", "table-row", "html", "taipy-markup", "css-class", "binding"],
)
def test_the_guard_of_filled_texts_sees_each_form_of_structure(with_form: str, without_form: str, form: str) -> None:
    assert value_structure_problems(with_form) == [f"page structure in a filled text: {form}"]
    assert value_structure_problems(without_form) == []


def _sequences(elements: tuple[object, ...]) -> list[tuple[object, ...]]:
    """Each run of elements of a page body that the template renders one after the other: the body, and the items of
    each section and panel in it."""
    found = [elements]
    for element in elements:
        if isinstance(element, Section | Expandable):
            found.extend(_sequences(tuple(element.items)))
    return found


def labels_before_tables(body: tuple[object, ...], value: Callable[[str], str]) -> list[str]:
    """A text whose last paragraph is a label (one line that ends with a colon) and that stands directly before a
    table. The owner's decision 1:B made a label with a list under it a nested `Section`, because a label is a heading
    in another form; a label before a table is the same form (reviewer A, CALT-AM1-IMPL-A-C1). `value` gives the
    filled text of a variable."""
    problems: list[str] = []
    for run in _sequences(body):
        for first, second in pairwise(run):
            if isinstance(first, Text) and isinstance(second, Table):
                last = next((line for line in reversed(value(first.var).split("\n")) if line.strip()), "")
                if last.strip().endswith(":"):
                    problems.append(f"{first.var}: a label paragraph before a table: {last.strip()!r}")
    return problems


def _filled_text(state: object, var: str) -> str:
    """The text that a page filled into the variable `var` of its state."""
    return str(getattr(state, var))


def test_the_guard_sees_a_label_before_a_table_and_passes_a_section_title() -> None:
    labelled = (Text("deps"), Table("rows"))
    texts = {"deps": "These edges are run order.\n\ndbt models (silver feeds gold):"}
    assert labels_before_tables(labelled, texts.__getitem__) == [
        "deps: a label paragraph before a table: 'dbt models (silver feeds gold):'"
    ]
    titled = (Text("deps"), Section("dbt models (silver feeds gold)", (Table("rows"),)))
    assert labels_before_tables(titled, {"deps": "These edges are run order."}.__getitem__) == []
    nested = (Section("Layer dependencies", labelled),)
    assert len(labels_before_tables(nested, texts.__getitem__)) == 1  # a section holds a run of its own


_NOW: Final = datetime(2026, 10, 27, 12, tzinfo=UTC)
#: Each limit on each compute card, so the Monitoring section of a detail has each of its parts.
_LIMITS: Final = CardLimits(
    rejected_share={"unlinked_action": 0.02}, done_check_factor=3.0, written_process_factor=3.0, freshness_hours=36.0
)
_CARDS: Final = tuple(
    card.model_copy(update={"monitoring": _LIMITS}) if card.type == "compute" else card for card in SLICE_CARDS
)


def test_no_text_value_holds_a_forbidden_form(kit: LakeKit) -> None:
    """Each page is filled as the app fills it, from the real services on a small lake: one ingestion run, and the
    card history of four runs. Then each text of each page is checked. The source guard cannot see these forms: they
    are in values that the page builds, not in one string of its source."""
    save_settings(kit.storage, [active("idsse_public")])
    adapter = FakeAdapter(
        "idsse_public",
        "idsse",
        "public",
        [entry("idsse_public", "J03WPY"), entry("idsse_public", "J03WMX")],
        {("J03WPY", "events"): b"a\nb", ("J03WMX", "events"): b"c"},
    )
    run_ingestion(
        storage=kit.storage,
        trigger="cli",
        adapters={"idsse_public": adapter},  # type: ignore[dict-item]
        parsers={"idsse": FakeParser("idsse")},  # type: ignore[dict-item]
        now=lambda: _NOW,
        work_dir=kit.base / "work",
        dbt=None,
    )
    compute = [card.id for card in SLICE_CARDS if card.type == "compute"]
    seed_card_history(kit, runs=4, matches=dict.fromkeys(compute, 30), now=_NOW)
    services = real_services(kit, now=_NOW, cards=_CARDS)

    problems: list[str] = []
    for name in shell.PAGE_MODULES:
        module = import_module(f"lakehouse.ui.pages.{name}")
        state = shell._RecordingState(shell._recording_defaults(module))  # pyright: ignore[reportPrivateUsage]
        module.refresh(state, services)
        if name == "workflows":
            module.on_pick_card(state, services, "pitch_control")  # the detail of a compute card with limits
        for var in (text.var for text in iter_elements(module.CONFIG.body) if isinstance(text, Text)):
            value = str(getattr(state, var))
            problems.extend(
                f"{name}.{var}: {problem}" for problem in (*text_problems(value), *value_structure_problems(value))
            )
        for fixed in (prose.markdown for prose in iter_elements(module.CONFIG.body) if isinstance(prose, Prose)):
            problems.extend(
                f"{name}, a fixed text: {problem}"
                for problem in (*text_problems(fixed), *value_structure_problems(fixed))
            )
        # the bound values of this page, as the app fills them
        problems.extend(
            f"{name}.{problem}" for problem in labels_before_tables(module.CONFIG.body, partial(_filled_text, state))
        )
    assert problems == [], "a text of a page holds a forbidden form:\n" + "\n".join(problems)
