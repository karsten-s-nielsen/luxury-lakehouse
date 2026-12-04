"""The start function of every v2 entry point (local-install spec §4.4; ADR-021).

A real v2 process (the CLI, the web app, a script that reads a secret) runs `start_process` before it reads any
setting: it raises the open-file limit (T12 spec D1), loads the operator's credentials file into the process
environment (`credentials.load_credentials`: one file, one value per secret, never printed), and installs secret
masking with the registry's values. A run, the web app and dbt then read their secrets from the environment through
the seams of today (S1 decision 2: "the app reads the environment the launcher gives it"). An in-process test call of
`cli.main` with injected dependencies never comes here, so a test never loads the operator's file. On HF no file exists,
and the platform's secrets stay as they are. The process wrapper (`lakehouse.mask`) has its own order of the same steps
(spec §5).
"""

from __future__ import annotations

import os
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass
from pathlib import Path

from lakehouse.credentials import LoadedCredentials, load_credentials
from lakehouse.errors import MissingRootError
from lakehouse.limits import OpenFileLimit, raise_open_file_limit
from lakehouse.logging import get_logger, install_secret_masking
from lakehouse.storage.roots import default_bootstrap_file, resolve_roots

__all__ = ["StartResult", "lake_root_hint", "start_process"]

_log = get_logger(__name__)


@dataclass(frozen=True)
class StartResult:
    """What the start of a process gave: the open-file limit and the credentials it loaded (names only in the
    repr)."""

    limit: OpenFileLimit | None
    credentials: LoadedCredentials


def lake_root_hint(env: Mapping[str, str]) -> Path | None:
    """The local lake root that `env` or the bootstrap file names, for the same-volume warning of the credentials
    file; `None` for an HF lake or when no root is named yet. It never opens the lake."""
    bootstrap = default_bootstrap_file(env)
    try:
        resolved = resolve_roots(cli_lake=None, cli_restricted=None, env=env, bootstrap_file=bootstrap)
    except (MissingRootError, ValueError, OSError):  # no root named yet, or a bad bootstrap: the command itself says so
        return None
    return resolved.roots.lake.local_path


def start_process(env: MutableMapping[str, str] | None = None) -> StartResult:
    """The open-file limit, the credentials file, then masking (spec §4.4). A `CredentialsError` stops the process
    with the line or the file and the fix."""
    limit = raise_open_file_limit()  # first, at every entry point (T12 spec D1)
    chosen = os.environ if env is None else env
    credentials = load_credentials(chosen, lake_root=lake_root_hint(chosen))
    for warning in credentials.warnings:
        _log.warning("credentials file", extra={"warning": warning})
    install_secret_masking(chosen)
    return StartResult(limit, credentials)
