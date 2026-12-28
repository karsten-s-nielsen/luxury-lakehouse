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

__all__ = ["V2_ROOT", "docstring_nodes", "load_script", "third_party_imports"]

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


def _import_module_name(node: ast.AST) -> str | None:
    """The literal name that a call of `import_module` loads; the call is by the name or by an attribute. None for
    another node, for a name that is no literal, and for a relative name (it starts with a dot)."""
    if not isinstance(node, ast.Call) or not node.args:
        return None
    called = node.func
    name = called.id if isinstance(called, ast.Name) else called.attr if isinstance(called, ast.Attribute) else None
    first = node.args[0]
    if name != "import_module" or not isinstance(first, ast.Constant) or not isinstance(first.value, str):
        return None
    return None if first.value.startswith(".") else first.value


def third_party_imports(source: str) -> set[str]:
    """Each top-level module that `source` imports and that the standard library does not hold. An import is an
    import statement, or a call of `import_module` with a literal name that is not relative."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            roots = {alias.name.split(".")[0] for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
            roots = {node.module.split(".")[0]}
        elif (loaded := _import_module_name(node)) is not None:
            roots = {loaded.split(".")[0]}
        else:
            continue
        found |= roots - set(sys.stdlib_module_names)
    return found


def docstring_nodes(tree: ast.AST) -> set[int]:
    """The ids of the string nodes that are the docstring of the module, of a class or of a function."""
    found: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                found.add(id(first.value))
    return found
