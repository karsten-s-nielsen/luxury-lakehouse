"""The net under the secret registry (local-install spec §4.3; plan Task 1).

The registry in `lakehouse.credentials` is the complete list of secret names that v2 reads. This guard catches the
break the registry cannot see by itself: a module, script or test that starts to read a new secret-like environment
name without adding it to the registry, so that its value would load unchecked and print unmasked.

It scans the string literals of `src/`, `scripts/` and `tests/` (AST, so comments and docstrings of prose do not count
unless they are a bare string expression) for names that look like a secret: the pattern of `check_env`, or `TOKEN`
anywhere in the name. Each one is in the registry or in `NOT_SECRETS`, with the reason.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Final

from lakehouse.credentials import SECRET_REGISTRY

V2: Final = Path(__file__).resolve().parents[2]
_NAME: Final = re.compile(r"^[A-Z][A-Z0-9_]*$")
_SECRET_LIKE: Final = re.compile(r"(^|_)(TOKEN|SECRET|PASSWORD|PASSWD|KEY)(_|$)")

# Literal names that look like a secret but are no environment secret of v2, each with its reason.
NOT_SECRETS: Final[dict[str, str]] = {
    "SECRET_KEY": "Flask's config key for the session signing key (web/app.py); its value is LAKEHOUSE_SESSION_SECRET",
    "JOBS_TOKEN_ENV": "the name of a Python constant that test_jobs_token_confinement.py looks for in the AST",
    "DEPLOY_TOKEN_ENV": "the name of a Python constant that test_deploy_token_confinement.py looks for in the AST",
    "STAGING_TOKEN_ENV": "the name of a Python constant that test_delegate_hf.py looks for in the AST",
    # pragma: allowlist nextline secret
    "SECRET": "the word with which the delegation worker finds the secret names of its environment for its start "
    "line (delegate/worker.py); the line holds names only, and no secret has this name",
    # pragma: allowlist nextline secret
    "AWS_SECRET_ACCESS_KEY": "a secret name of another program that test_delegate_worker.py sets, to prove that the "
    "start line of the worker names it; v2 never reads it",
    "TOKEN_PATH": "a test input of test_delegate_worker.py: a name that the start line of the worker must not name",
    "KEY_CHECK_SHARE": "the share of a whole-match unit that the check of the input keys takes in a job "
    "(delegate/limits.py)",
    # pragma: allowlist nextline secret
    "SECRET_REGISTRY": "the name of the registry itself, which test_docs_install.py looks for in AGENTS.md",
    # pragma: allowlist nextline secret
    "FOO_SECRET": "a made-up secret-like name that test_install_manifest.py gives the manifest guard to refuse",
    "LAKEHOUSE_TEST_SECRET": "a dummy secret name on the owner's throwaway HF test job; test_space_hf_live.py checks "
    "that the name survives a reschedule and that no value leaks; v2 never reads it",
    "PASSWORD": "a test input of check_env's refusal of secret-like names (test_schedule_render.py)",
    "TOKEN": "this guard's own pattern word",
}


def _export_lists(tree: ast.Module) -> set[int]:
    """The ids of the string nodes inside `__all__ = [...]`: Python names that a module exports, not values."""
    skipped: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign | ast.AnnAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(target, ast.Name) and target.id == "__all__" for target in targets):
                skipped.update(id(child) for child in ast.walk(node))
    return skipped


def _literal_names() -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    for folder in ("src", "scripts", "tests"):
        for path in sorted((V2 / folder).rglob("*.py")):
            if "__pycache__" in path.parts:
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            exported = _export_lists(tree)
            for node in ast.walk(tree):
                if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in exported:
                    name = node.value
                    if _NAME.fullmatch(name) and (_SECRET_LIKE.search(name) or "TOKEN" in name):
                        found.setdefault(name, []).append(f"{path.relative_to(V2)}:{node.lineno}")
    return found


def test_every_secret_like_name_in_the_code_is_in_the_registry() -> None:
    known = set(SECRET_REGISTRY) | set(NOT_SECRETS)
    unknown = {name: places for name, places in _literal_names().items() if name not in known}
    assert unknown == {}, "add each to lakehouse.credentials.SECRET_REGISTRY, or to NOT_SECRETS with the reason"


def test_the_allowlist_holds_no_registry_name() -> None:
    assert set(NOT_SECRETS).isdisjoint(SECRET_REGISTRY)
