"""The deploy token is confined to the HF deploy module (local-install spec §12.5).

`LAKEHOUSE_HF_DEPLOY_TOKEN` has Write on the two Space repos. Only `deploy/hf.py` reads it, and it passes it as
`token=` to every Space call, so neither an `HF_TOKEN` in the environment nor the cached login is used, and the token
never reaches the lake path or a page. This test fails when any other module reads the deploy-token variable.
"""

from __future__ import annotations

from credkit import reads_token, token_readers

from lakehouse.deploy.hf import DEPLOY_TOKEN_ENV


def test_only_the_deploy_module_reads_the_deploy_token() -> None:
    assert DEPLOY_TOKEN_ENV == "LAKEHOUSE_HF_DEPLOY_TOKEN"  # noqa: S105 - the literal the scan looks for, not a secret
    assert token_readers("DEPLOY_TOKEN_ENV", DEPLOY_TOKEN_ENV) == {"deploy/hf.py"}


def test_the_scan_finds_a_read() -> None:
    """The scan is a guard that can fail: each form of a read is found."""
    for text, found in (
        ("x = env.get('LAKEHOUSE_HF_DEPLOY_TOKEN')\n", True),
        ("x = env['LAKEHOUSE_HF_DEPLOY_TOKEN']\n", True),
        ("x = env.get(DEPLOY_TOKEN_ENV)\n", True),
        ("SecretSpec('LAKEHOUSE_HF_DEPLOY_TOKEN', 'hf deploy')\n", False),
        ("note = 'set LAKEHOUSE_HF_DEPLOY_TOKEN in the credentials file'\n", False),
    ):
        assert reads_token(text, "DEPLOY_TOKEN_ENV", DEPLOY_TOKEN_ENV) is found, text
