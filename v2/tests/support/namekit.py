"""The names that a reader of spans looks for (telemetry spec O8), read from the source of the reader's module.

A producer of a span writes each name as a literal at its call site (ADR-009; `tests/unit/test_skeleton.py` holds
that). A reader looks for the same names. If a reader holds a name as plain text, a renamed span passes every check
and the reader finds no row. So a reader holds each name with the type of its register, and these helpers let a test
see that it does.
"""

from __future__ import annotations

import ast
import inspect
from types import ModuleType
from typing import Final

from lakehouse.telemetry import ATTRIBUTE_NAMES, EVENT_NAMES, METRIC_NAMES, RESOURCE_ATTRIBUTE_NAMES, SPAN_NAMES

__all__ = ["REGISTERED", "TYPED_READS", "unregistered_names", "untyped_names"]

#: Every name of the registers of `lakehouse.telemetry`.
REGISTERED: Final = SPAN_NAMES | EVENT_NAMES | METRIC_NAMES | ATTRIBUTE_NAMES | RESOURCE_ATTRIBUTE_NAMES
#: The functions of a reader whose name argument has the type of a register.
TYPED_READS: Final = frozenset({"_attribute", "_optional"})
_REGISTER_TYPES: Final = ("SpanName", "EventName", "MetricName", "AttributeName", "ResourceAttributeName")
_PREFIX: Final = "lakehouse."


def _names(module: ModuleType) -> list[tuple[ast.Constant, list[ast.AST]]]:
    """Each text of the module that has the form of a telemetry name, with the nodes that hold it (the nearest
    first). A docstring is not a name."""
    tree = ast.parse(inspect.getsource(module))
    parents: dict[int, ast.AST] = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[id(child)] = node
    found: list[tuple[ast.Constant, list[ast.AST]]] = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.startswith(_PREFIX)):
            continue
        chain: list[ast.AST] = []
        above = parents.get(id(node))
        while above is not None:
            chain.append(above)
            above = parents.get(id(above))
        if chain and isinstance(chain[0], ast.Expr):
            continue  # a docstring, or a text that stands alone
        found.append((node, chain))
    return found


def unregistered_names(module: ModuleType) -> list[str]:
    """The names of the module that no register holds, each with its line."""
    return [f"line {node.lineno}: {node.value}" for node, _chain in _names(module) if node.value not in REGISTERED]


def _is_typed(chain: list[ast.AST]) -> bool:
    """Whether a name is held with the type of a register: it is an argument of a typed read, or it is in a value
    whose annotation names a register type."""
    for above in chain:
        if isinstance(above, ast.Call) and isinstance(above.func, ast.Name) and above.func.id in TYPED_READS:
            return True
        if isinstance(above, ast.AnnAssign):
            return any(name in ast.unparse(above.annotation) for name in _REGISTER_TYPES)
        if isinstance(above, ast.FunctionDef | ast.ClassDef):
            return False
    return False


def untyped_names(module: ModuleType) -> list[str]:
    """The names of the module that it holds as plain text, each with its line."""
    return [f"line {node.lineno}: {node.value}" for node, chain in _names(module) if not _is_typed(chain)]
