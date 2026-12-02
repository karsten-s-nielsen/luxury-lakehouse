"""The wrapper's own code never changes release (local-install spec §5; plan Task 4).

The wrapper starts through the `current` link and can run for a whole run or for weeks. A module that it imported
lazily after a deploy's switch would come from the new release (Task 0, check 4): two releases in one process. The
breaks: an `import` of a release module (lakehouse or third party) inside a function of the wrapper's modules
(`lakehouse.mask` and every `lakehouse` module that it imports, directly or through another), and any such module
imported after the wrapper starts its child. A standard-library module is allowed: it comes from the base interpreter,
outside `releases/`, so no switch reaches it (spec §5; `limits.py` imports the POSIX-only `resource` in its functions).
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

import lakehouse.mask as mask

SRC = Path(__file__).resolve().parents[2] / "src"


def _release_module(name: str) -> bool:
    return name.split(".")[0] not in sys.stdlib_module_names


def _module_file(name: str) -> Path | None:
    if name.split(".")[0] != "lakehouse":
        return None
    base = SRC.joinpath(*name.split("."))
    for candidate in (base / "__init__.py", base.with_suffix(".py")):
        if candidate.is_file():
            return candidate
    return None


def _wrapper_modules() -> dict[str, Path]:
    """`lakehouse.mask`, every `lakehouse` module that it imports (directly or through another), and their packages."""
    found: dict[str, Path] = {}
    todo = ["lakehouse.mask"]
    while todo:
        name = todo.pop()
        path = _module_file(name)
        if name in found or path is None:
            continue
        found[name] = path
        parts = name.split(".")
        todo += [".".join(parts[:end]) for end in range(1, len(parts))]
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                todo += [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                todo += [node.module, *(f"{node.module}.{alias.name}" for alias in node.names)]
    return found


def test_the_wrapper_modules_import_nothing_inside_functions() -> None:
    modules = _wrapper_modules()
    assert {"lakehouse.mask", "lakehouse.credentials", "lakehouse.wrapper.logsink"} <= set(modules)  # the walk works
    late: list[str] = []
    for path in modules.values():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for function in ast.walk(tree):
            if not isinstance(function, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            for node in ast.walk(function):
                if isinstance(node, ast.Import):
                    names = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    names = [node.module]
                else:
                    continue
                late += [f"{path.name}:{node.lineno} {name}" for name in names if _release_module(name)]
    assert late == [], "the wrapper imports a release module inside a function"


def test_the_wrapper_imports_nothing_from_the_venv_after_the_child_starts(capfd: pytest.CaptureFixture[str]) -> None:
    before = set(sys.modules)
    assert mask.main(["--", sys.executable, "-c", "pass"]) == 0
    added = [name for name in set(sys.modules) - before if _release_module(name)]
    assert added == [], f"imported after the start: {sorted(added)}"
