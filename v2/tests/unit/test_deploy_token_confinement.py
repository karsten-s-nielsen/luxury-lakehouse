"""The deploy token is confined to the HF deploy module (local-install spec §12.5).

`LAKEHOUSE_HF_DEPLOY_TOKEN` has Write on the two Space repos. Only `deploy/hf.py` reads it, and it passes it as
`token=` to every Space call, so neither an `HF_TOKEN` in the environment nor the cached login is used, and the token
never reaches the lake path or a page. This test fails when any other module reads the deploy-token variable.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Final

from lakehouse.deploy.hf import DEPLOY_TOKEN_ENV

SRC: Final = Path(__file__).resolve().parents[2] / "src" / "lakehouse"
_SEAM: Final = "deploy/hf.py"  # the one module allowed to read the deploy token


def _reads_deploy_token(source: str) -> bool:
    """Whether the module reads the deploy-token variable: the constant `DEPLOY_TOKEN_ENV`, or the literal as an
    environment key (`env.get("…")`, `env["…"]`). The secret registry's declaration `SecretSpec("…", …)` names it
    without using it, and a text that tells the operator the name reads nothing."""
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Name) and node.id == "DEPLOY_TOKEN_ENV":
            return True
        if isinstance(node, ast.Call):
            declares = isinstance(node.func, ast.Name) and node.func.id == "SecretSpec"
            if not declares and any(isinstance(a, ast.Constant) and a.value == DEPLOY_TOKEN_ENV for a in node.args):
                return True
        if isinstance(node, ast.Subscript):
            key = node.slice
            if isinstance(key, ast.Constant) and key.value == DEPLOY_TOKEN_ENV:
                return True
    return False


def test_only_the_deploy_module_reads_the_deploy_token() -> None:
    assert DEPLOY_TOKEN_ENV == "LAKEHOUSE_HF_DEPLOY_TOKEN"  # noqa: S105 - the literal the scan looks for, not a secret
    offenders = [
        path.relative_to(SRC).as_posix()
        for path in sorted(SRC.rglob("*.py"))
        if path.relative_to(SRC).as_posix() != _SEAM and _reads_deploy_token(path.read_text(encoding="utf-8"))
    ]
    assert offenders == [], f"{DEPLOY_TOKEN_ENV} read outside {_SEAM}: {offenders}"


def test_the_scan_finds_a_read() -> None:
    """The scan is a guard that can fail: each form of a read is found."""
    assert _reads_deploy_token("x = env.get('LAKEHOUSE_HF_DEPLOY_TOKEN')\n")
    assert _reads_deploy_token("x = env['LAKEHOUSE_HF_DEPLOY_TOKEN']\n")
    assert _reads_deploy_token("x = env.get(DEPLOY_TOKEN_ENV)\n")
    assert not _reads_deploy_token("SecretSpec('LAKEHOUSE_HF_DEPLOY_TOKEN', 'hf deploy')\n")
    assert not _reads_deploy_token("note = 'set LAKEHOUSE_HF_DEPLOY_TOKEN in the credentials file'\n")
