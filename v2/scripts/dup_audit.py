"""Find copies among the functions of the tree (telemetry spec section 20, self-audit A11).

Usage (run from `v2/`):

    uv run --no-sync python scripts/dup_audit.py --scope src|tests --base <rev>

The script is READ-ONLY. It reads each function of the scope from the files on disk and marks it NEW, CHANGED or SAME
against the revision `--base`. Then it prints:

- A. the groups of functions with equal bodies: the same body after the names that a function binds itself (its
  arguments, its assigned names) are numbered in their order, with each text and number replaced by its type. A
  group is EXACT when the texts and numbers are equal too. Only a body of four lines or more counts, and only a
  group with a member that is NEW or CHANGED is printed.
- B. the near copies: a NEW or CHANGED function of seven lines or more whose tokens are 0.80 or more alike to
  those of another function of five lines or more. A function and a function inside it are no pair.

It ends with the two counts. The scope `src` is the package, the test kits and the scripts; the scope `tests` is all
of `tests`. A function is named by its file and its qualified name, so a moved function is NEW in its new file.
"""

from __future__ import annotations

import argparse
import ast
import difflib
import hashlib
import itertools
import re
import subprocess
import sys
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, TextIO

__all__ = ["SCOPES", "Func", "clone_groups", "functions", "main", "mark", "near_copies"]

SCOPES: Final[Mapping[str, tuple[str, ...]]] = {
    "src": ("src/lakehouse", "tests/support", "scripts"),
    "tests": ("tests",),
}
NEAR: Final = 0.80
_GROUP_LINES: Final = 4
_NEAR_LINES: Final = 7
_OTHER_LINES: Final = 5
_TOKEN: Final = re.compile(r"\w+|[^\w\s]")
State = Literal["NEW", "CHANGED", "SAME"]


class _Renamer(ast.NodeTransformer):
    """Give the names that a function binds itself the names v0, v1, ... in the order of their first use. A free
    name (a helper, a builtin) and an attribute name stay. With `blank`, a text or a number becomes its type."""

    def __init__(self, bound: set[str], *, blank: bool) -> None:
        self._bound = bound
        self._blank = blank
        self._names: dict[str, str] = {}

    def _name(self, name: str) -> str:
        if name not in self._bound:
            return name
        return self._names.setdefault(name, f"v{len(self._names)}")

    def visit_Name(self, node: ast.Name) -> ast.AST:
        return ast.copy_location(ast.Name(id=self._name(node.id), ctx=node.ctx), node)

    def visit_arg(self, node: ast.arg) -> ast.AST:
        node.arg = self._name(node.arg)
        node.annotation = None
        return node

    def visit_Constant(self, node: ast.Constant) -> ast.AST:
        if self._blank and isinstance(node.value, str | int | float | bytes) and not isinstance(node.value, bool):
            return ast.copy_location(ast.Constant(value=type(node.value).__name__), node)
        return node


def _bound_names(func: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(func):
        if isinstance(node, ast.arg):
            names.add(node.arg)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store):
            names.add(node.id)
    return names


def _normalised(func: ast.FunctionDef | ast.AsyncFunctionDef, *, blank: bool) -> str:
    body = list(func.body)
    first = body[0] if body else None
    if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
        body = body[1:]  # the docstring is no part of the body
    if not body:
        return ""
    clone = ast.parse(ast.unparse(ast.Module(body=body, type_ignores=[])))
    renamed = _Renamer(_bound_names(func), blank=blank).visit(clone)
    ast.fix_missing_locations(renamed)
    return ast.unparse(renamed)


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass
class Func:
    """One function of the tree: where it is, and its body in the two normal forms."""

    path: str
    qual: str
    line: int
    kept: str  # the names numbered; the texts and numbers kept
    blank: str  # the names numbered; each text and number is its type
    state: State = "SAME"

    @property
    def size(self) -> int:
        return self.blank.count("\n") + 1 if self.blank else 0

    @property
    def where(self) -> str:
        return f"{self.path}:{self.line} {self.qual} [{self.state}, {self.size} lines]"


def functions(path: str, source: str) -> list[Func]:
    """Each function and method of a source, a nested one too. A source that does not parse gives none."""
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []
    found: list[Func] = []

    def walk(node: ast.AST, prefix: str) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef):
                qual = f"{prefix}{child.name}"
                found.append(
                    Func(path, qual, child.lineno, _normalised(child, blank=False), _normalised(child, blank=True))
                )
                walk(child, f"{qual}.")
            elif isinstance(child, ast.ClassDef):
                walk(child, f"{prefix}{child.name}.")
            else:
                walk(child, prefix)

    walk(tree, "")
    return found


def mark(now: Iterable[Func], base: Iterable[Func]) -> list[Func]:
    """The functions of `now`, each marked against the function of the same file and name in `base`."""
    before = {(func.path, func.qual): _digest(func.kept) for func in base}
    marked: list[Func] = []
    for func in now:
        old = before.get((func.path, func.qual))
        func.state = "NEW" if old is None else "SAME" if old == _digest(func.kept) else "CHANGED"
        marked.append(func)
    return marked


def clone_groups(funcs: Sequence[Func]) -> list[list[Func]]:
    """The groups of functions with equal bodies that have a member which is NEW or CHANGED, the longest first."""
    groups: dict[str, list[Func]] = defaultdict(list)
    for func in funcs:
        if func.size >= _GROUP_LINES:
            groups[_digest(func.blank)].append(func)
    found = [
        members
        for members in groups.values()
        if len(members) >= 2 and any(member.state != "SAME" for member in members)
    ]
    return sorted(found, key=lambda members: -members[0].size)


def is_exact(members: Sequence[Func]) -> bool:
    """Whether the members of a group have equal texts and numbers too."""
    return len({_digest(member.kept) for member in members}) == 1


def _holds(outer: Func, inner: Func) -> bool:
    """Whether `inner` is a function inside `outer`."""
    return outer.path == inner.path and inner.qual.startswith(f"{outer.qual}.")


def near_copies(funcs: Sequence[Func]) -> list[tuple[float, Func, Func]]:
    """Each pair of a NEW or CHANGED function and another function whose tokens are `NEAR` or more alike, the most
    alike first. A pair with equal bodies is in a group and is not here."""
    tokens = {id(func): _TOKEN.findall(func.blank) for func in funcs if func.size >= _OTHER_LINES}
    grams = {key: set(itertools.pairwise(value)) for key, value in tokens.items()}
    seen: set[tuple[str, str]] = set()
    near: list[tuple[float, Func, Func]] = []
    for func in funcs:
        if func.state == "SAME" or func.size < _NEAR_LINES:
            continue
        own, own_grams = tokens[id(func)], grams[id(func)]
        for other in funcs:
            if other is func or other.size < _OTHER_LINES or (func.path, func.qual) == (other.path, other.qual):
                continue
            if _holds(func, other) or _holds(other, func):
                continue  # the body of a function holds the body of a function inside it: that is no copy
            first, second = sorted((f"{func.path}:{func.qual}", f"{other.path}:{other.qual}"))
            if (first, second) in seen:
                continue
            theirs, their_grams = tokens[id(other)], grams[id(other)]
            if not 0.6 <= len(own) / max(len(theirs), 1) <= 1.67:
                continue  # a cheap bound: the lengths are too far apart for 0.80
            union = len(own_grams | their_grams)
            if union == 0 or len(own_grams & their_grams) / union < 0.45:
                continue  # a cheap bound on the pairs of tokens, before the costly ratio
            ratio = difflib.SequenceMatcher(None, own, theirs, autojunk=False).ratio()
            if ratio >= NEAR:
                seen.add((first, second))
                if _digest(func.blank) != _digest(other.blank):
                    near.append((ratio, func, other))
    return sorted(near, key=lambda item: -item[0])


def _git(*args: str) -> str:
    done = subprocess.run(  # noqa: S603 - fixed git commands on the repository of this file
        ["git", *args],  # noqa: S607 - git from the path, as every developer command of this repository
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=True,
    )
    return done.stdout


def _tree_functions(scopes: Sequence[str], base: str) -> list[Func]:
    """The functions of the files on disk in `scopes`, marked against the revision `base`."""
    before: list[Func] = []
    for path in _git("ls-tree", "-r", "--name-only", base, "--", *scopes).splitlines():
        if path.endswith(".py"):
            before.extend(functions(path, _git("show", f"{base}:./{path}")))
    now: list[Func] = []
    for scope in scopes:
        for file in sorted(Path(scope).rglob("*.py")):
            now.extend(functions(file.as_posix(), file.read_text(encoding="utf-8")))
    return mark(now, before)


def main(argv: Sequence[str] | None = None, *, out: TextIO | None = None) -> int:
    stream = sys.stdout if out is None else out
    parser = argparse.ArgumentParser(description="Find copies among the functions of the tree (read-only).")
    parser.add_argument("--scope", choices=sorted(SCOPES), required=True)
    parser.add_argument("--base", required=True, help="the revision that marks a function NEW or CHANGED")
    args = parser.parse_args(argv)
    funcs = _tree_functions(SCOPES[args.scope], args.base)
    new = sum(func.state == "NEW" for func in funcs)
    changed = sum(func.state == "CHANGED" for func in funcs)
    stream.write(f"FUNCTIONS {len(funcs)}: NEW {new}, CHANGED {changed} (against {args.base})\n")

    stream.write("\n=== A. Functions with equal bodies, one member NEW or CHANGED\n")
    groups = clone_groups(funcs)
    for number, members in enumerate(groups, start=1):
        kind = "EXACT" if is_exact(members) else "the same shape, other texts or numbers"
        stream.write(f"\nGROUP {number} ({kind}; {members[0].size} lines)\n")
        for member in members:
            stream.write(f"  {member.where}\n")

    stream.write(f"\n=== B. Near copies ({NEAR:.2f} or more), one member NEW or CHANGED\n")
    near = near_copies(funcs)
    for ratio, func, other in near:
        stream.write(f"\n{ratio:.2f}\n  {func.where}\n  {other.where}\n")

    stream.write(f"\nGROUPS OF EQUAL BODIES: {len(groups)}\nNEAR COPIES: {len(near)}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
