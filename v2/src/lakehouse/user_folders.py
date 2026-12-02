"""The user's config folder per operating system (standard library only).

`storage.roots.default_bootstrap_file` and `credentials.default_credentials_path` both build on it. The credentials
file never follows `LAKEHOUSE_CONFIG_DIR` (local-install spec §4.1), so the folder is one function of its own.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping
from pathlib import Path

__all__ = ["user_config_folder"]


def user_config_folder(env: Mapping[str, str], *, platform: str | None = None) -> Path:
    """`%APPDATA%` on Windows, `~/Library/Application Support` on macOS, `$XDG_CONFIG_HOME` (else `~/.config`)
    elsewhere. `~` is the `HOME` of `env`, else the process's home: a caller that gives an environment (a test, a
    task) gets the folder of that environment."""
    chosen = sys.platform if platform is None else platform
    if chosen == "win32":
        appdata = env.get("APPDATA")
        return Path(appdata) if appdata else Path.home() / "AppData" / "Roaming"
    home = Path(env["HOME"]) if env.get("HOME") else Path.home()
    if chosen == "darwin":
        return home / "Library" / "Application Support"
    xdg = env.get("XDG_CONFIG_HOME")
    return Path(xdg) if xdg else home / ".config"
