"""The scan for copies among the functions of the tree (`scripts/dup_audit.py`; telemetry self-audit A11).

The script is loaded by path (it lives in `scripts/`, not in the `lakehouse` package). The tests give it sources that
are made for them, and one small git repository for the marks against a base revision.
"""

from __future__ import annotations

import io
import subprocess
from pathlib import Path

import pytest
from sourcekit import load_script

_TOTAL = '''
def total(rows):
    """The docstring is no part of the body."""
    count = 0
    for row in rows:
        if row.ok:
            count += row.items
    return count
'''
# the same body with other names for what the function binds itself
_SUMMED = """
def summed(entries):
    result = 0
    for entry in entries:
        if entry.ok:
            result += entry.items
    return result
"""
# the same shape with another number
_FROM_TEN = """
def from_ten(entries):
    result = 10
    for entry in entries:
        if entry.ok:
            result += entry.items
    return result
"""
_FIRST_OK = """
def first_ok(rows):
    for row in rows:
        if row.ok:
            return row
    return None
"""
_LONG = """
def report(rows, limit):
    kept = []
    for row in rows:
        if row.ok and row.items > limit:
            kept.append(row.name)
    kept.sort()
    header = "kept rows"
    return header, kept
"""
# one statement more than `report`
_LONG_NEAR = """
def listing(rows, limit):
    kept = []
    for row in rows:
        if row.ok and row.items > limit:
            kept.append(row.name)
    kept.sort()
    kept.reverse()
    header = "kept rows"
    return header, kept
"""


def test_two_functions_with_one_body_are_one_group() -> None:
    script = load_script("dup_audit")
    funcs = script.mark([*script.functions("a.py", _TOTAL), *script.functions("b.py", _SUMMED)], [])
    [group] = script.clone_groups(funcs)
    assert [(member.path, member.qual, member.state) for member in group] == [
        ("a.py", "total", "NEW"),
        ("b.py", "summed", "NEW"),
    ]
    assert script.is_exact(group)
    assert script.near_copies(funcs) == []  # a pair with equal bodies is a group, not a near copy


def test_the_same_shape_with_another_number_is_a_group_that_is_not_exact() -> None:
    script = load_script("dup_audit")
    funcs = script.mark([*script.functions("a.py", _SUMMED), *script.functions("b.py", _FROM_TEN)], [])
    [group] = script.clone_groups(funcs)
    assert not script.is_exact(group)


def test_two_functions_that_differ_are_no_group() -> None:
    script = load_script("dup_audit")
    funcs = script.mark([*script.functions("a.py", _TOTAL), *script.functions("b.py", _FIRST_OK)], [])
    assert script.clone_groups(funcs) == []
    assert script.near_copies(funcs) == []


def test_a_group_needs_a_member_that_is_new_or_changed() -> None:
    script = load_script("dup_audit")
    base = [*script.functions("a.py", _TOTAL), *script.functions("b.py", _SUMMED)]
    same = script.mark([*script.functions("a.py", _TOTAL), *script.functions("b.py", _SUMMED)], base)
    assert [func.state for func in same] == ["SAME", "SAME"]
    assert script.clone_groups(same) == []  # two copies of before the base are not of this change
    # a third copy in a new file makes the group one of this change, with its three members
    now = [*same, *script.functions("c.py", _SUMMED)]
    [group] = script.clone_groups(script.mark(now, base))
    assert [(member.path, member.state) for member in group] == [("a.py", "SAME"), ("b.py", "SAME"), ("c.py", "NEW")]


def test_a_function_is_marked_against_the_base() -> None:
    script = load_script("dup_audit")
    base = [*script.functions("a.py", _TOTAL), *script.functions("b.py", _SUMMED)]
    now = [
        *script.functions("a.py", _TOTAL.replace("count = 0", "count = 1")),  # another number: CHANGED
        *script.functions("b.py", _SUMMED.replace("entries", "items_of_it")),  # another name only: SAME
        *script.functions("c.py", _FIRST_OK),
    ]
    assert [(func.qual, func.state) for func in script.mark(now, base)] == [
        ("total", "CHANGED"),
        ("summed", "SAME"),
        ("first_ok", "NEW"),
    ]


def test_a_near_copy_is_a_pair() -> None:
    script = load_script("dup_audit")
    funcs = script.mark([*script.functions("a.py", _LONG), *script.functions("b.py", _LONG_NEAR)], [])
    assert script.clone_groups(funcs) == []
    [(ratio, first, second)] = script.near_copies(funcs)
    assert script.NEAR <= ratio < 1.0
    assert {first.qual, second.qual} == {"report", "listing"}


# the body of `outer` holds the body of `inner`
_NESTED = """
def outer():
    def inner():
        kept = []
        dropped = []
        for row in ROWS:
            if row.ok and row.items > LIMIT:
                kept.append(row.name)
            else:
                dropped.append(row.name)
        kept.sort()
        dropped.sort()
        return kept, dropped

    return inner
"""


def test_a_function_and_a_function_inside_it_are_no_pair() -> None:
    """The body of a function holds the body of each function inside it, so the two are always alike. That is no
    copy. (The scan of the package named `ModuleService._catalog` and its own `read`.)"""
    script = load_script("dup_audit")
    funcs = script.mark(script.functions("a.py", _NESTED), [])
    assert [func.qual for func in funcs] == ["outer", "outer.inner"]
    assert script.near_copies(funcs) == []
    # the same two bodies in two functions that stand side by side are a pair
    apart = script.mark([*script.functions("a.py", _LONG), *script.functions("b.py", _LONG_NEAR)], [])
    assert len(script.near_copies(apart)) == 1


def test_a_method_and_a_nested_function_have_their_qualified_names() -> None:
    script = load_script("dup_audit")
    source = "class Kit:\n    def build(self):\n        def inner():\n            return 1\n        return inner\n"
    assert [func.qual for func in script.functions("kit.py", source)] == ["Kit.build", "Kit.build.inner"]
    assert script.functions("broken.py", "def broken(:\n") == []


def _git(folder: Path, *args: str) -> None:
    subprocess.run(  # noqa: S603 - fixed git commands on a folder of this test
        ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", *args],  # noqa: S607
        cwd=folder,
        check=True,
        capture_output=True,
    )


def test_the_script_marks_against_the_base_revision_and_ends_with_the_two_counts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A small repository: the base has one function; the files on disk have a copy of it in a new file, and a new
    pair of near copies. The scope `src` reads `src/lakehouse`, `tests/support` and `scripts`."""
    script = load_script("dup_audit")
    package = tmp_path / "src" / "lakehouse"
    package.mkdir(parents=True)
    (package / "a.py").write_text(_TOTAL, encoding="utf-8")
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", "-A")
    _git(tmp_path, "commit", "-q", "-m", "base")
    kits = tmp_path / "tests" / "support"
    kits.mkdir(parents=True)
    (kits / "kit.py").write_text(_SUMMED + _LONG, encoding="utf-8")
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "tool.py").write_text(_LONG_NEAR, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    out = io.StringIO()
    assert script.main(["--scope", "src", "--base", "HEAD"], out=out) == 0
    text = out.getvalue()
    assert text.splitlines()[0] == "FUNCTIONS 4: NEW 3, CHANGED 0 (against HEAD)"
    assert "GROUP 1 (EXACT; 5 lines)" in text
    assert "  src/lakehouse/a.py:2 total [SAME, 5 lines]" in text
    assert "  tests/support/kit.py:2 summed [NEW, 5 lines]" in text
    assert text.splitlines()[-2:] == ["GROUPS OF EQUAL BODIES: 1", "NEAR COPIES: 1"]
