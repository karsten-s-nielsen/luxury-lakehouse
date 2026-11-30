"""Helpers for the tests that read the source of the tree: a helper module, not a test.

A script of `v2/scripts` is no part of the `lakehouse` package, so a test loads it by its file. A test that scans
Python source for a text often has to pass over the docstrings.
"""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from types import ModuleType

__all__ = ["V2_ROOT", "docstring_nodes", "load_script"]

V2_ROOT = Path(__file__).resolve().parents[2]


def load_script(name: str) -> ModuleType:
    """The module of `scripts/<name>.py`, loaded anew. It is in `sys.modules` under `v2_<name>`: a dataclass of a
    script looks its module up by that name."""
    path = V2_ROOT / "scripts" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"v2_{name}", path)
    assert spec is not None and spec.loader is not None, path
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def docstring_nodes(tree: ast.AST) -> set[int]:
    """The ids of the string nodes that are the docstring of the module, of a class or of a function."""
    found: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                found.add(id(first.value))
    return found
