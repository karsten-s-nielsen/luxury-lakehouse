"""The deploy's hosts file (local-install spec §12.1).

`lakehouse/hosts.toml` in the workstation's user config folder names each install: `[local.<name>]` holds the SSH
target (`local` for this machine), the install root, the install's config folder (where its `bootstrap.json` and
`install.json` live) and the LAN origin; `[hf]` holds the two Space ids, the bucket names and the scheduled job id. The
repo holds the form in `deploy/hosts.example.toml`; git ignores the real file. Every error names that example and the
missing key, so nobody guesses an address, a path or an id.
"""

from __future__ import annotations

import os
import re
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Final, cast

from lakehouse.errors import ConfigError
from lakehouse.user_folders import user_config_folder

__all__ = [
    "HOSTS_EXAMPLE",
    "HOSTS_FILE_NAME",
    "LOCAL_SSH",
    "HfTarget",
    "HostsFile",
    "LocalHost",
    "default_hosts_path",
    "find_hf_target",
    "load_hosts",
]

HOSTS_EXAMPLE: Final = "deploy/hosts.example.toml"
HOSTS_FILE_NAME: Final = "hosts.toml"
#: The SSH target of an install on this machine: the deploy then runs its steps here, with no SSH (the install tier).
LOCAL_SSH: Final = "local"
_LOCAL_KEYS: Final = ("ssh", "install_root", "config_dir", "app_origin")
_HF_KEYS: Final = ("ops_space", "job_space", "lake_bucket", "restricted_bucket", "scheduled_job_id")
# `user@host` or `host`: no space, and no leading dash, which `ssh` would read as an option.
_SSH_TARGET: Final = re.compile(r"^(?:[A-Za-z0-9._-]+@)?[A-Za-z0-9][A-Za-z0-9._-]*$")
_ORIGIN: Final = re.compile(r"^https?://[^\s/]+$")


@dataclass(frozen=True)
class LocalHost:
    name: str
    ssh: str
    install_root: str
    config_dir: str
    app_origin: str


@dataclass(frozen=True)
class HfTarget:
    ops_space: str
    job_space: str
    lake_bucket: str
    restricted_bucket: str
    scheduled_job_id: str


@dataclass(frozen=True)
class HostsFile:
    path: Path
    local: Mapping[str, LocalHost]
    hf: HfTarget | None

    def host(self, name: str) -> LocalHost:
        found = self.local.get(name)
        if found is None:
            raise ConfigError(
                f"the hosts file {self.path} has no [local.{name}]: add it in the form of {HOSTS_EXAMPLE}"
            )
        return found

    def hf_target(self) -> HfTarget:
        if self.hf is None:
            raise ConfigError(f"the hosts file {self.path} has no [hf]: add it in the form of {HOSTS_EXAMPLE}")
        return self.hf


def default_hosts_path(env: Mapping[str, str], *, platform: str | None = None) -> Path:
    return user_config_folder(env, platform=platform) / "lakehouse" / HOSTS_FILE_NAME


def _absolute(path: str) -> bool:
    return PurePosixPath(path).is_absolute() or PureWindowsPath(path).is_absolute()


def _table(path: Path, where: str, raw: object, keys: tuple[str, ...]) -> dict[str, str]:
    if not isinstance(raw, dict):
        raise ConfigError(f"{where} in {path} is not a table: see {HOSTS_EXAMPLE}")
    table = cast("dict[str, Any]", raw)
    unknown = sorted(set(table) - set(keys))
    if unknown:
        raise ConfigError(f"{where} in {path} has unknown keys {', '.join(unknown)}: see {HOSTS_EXAMPLE}")
    for key in keys:
        value = table.get(key)
        if not isinstance(value, str) or not value:
            raise ConfigError(f"{where} in {path} has no {key}: add it in the form of {HOSTS_EXAMPLE}")
    return {key: str(table[key]) for key in keys}


def _local_host(path: Path, name: str, raw: object) -> LocalHost:
    where = f"[local.{name}]"
    values = _table(path, where, raw, _LOCAL_KEYS)
    if values["ssh"] != LOCAL_SSH and not _SSH_TARGET.match(values["ssh"]):
        raise ConfigError(f"{where} in {path}: ssh must be user@host, host or {LOCAL_SSH}, not {values['ssh']!r}")
    for key in ("install_root", "config_dir"):
        if not _absolute(values[key]):
            raise ConfigError(f"{where} in {path}: {key} must be an absolute path, not {values[key]!r}")
    if not _ORIGIN.match(values["app_origin"]):
        raise ConfigError(f"{where} in {path}: app_origin must be http(s)://host[:port], not {values['app_origin']!r}")
    return LocalHost(name=name, **values)


def load_hosts(path: Path | None = None, *, env: Mapping[str, str] | None = None) -> HostsFile:
    """The hosts file at `path`, else in the user's config folder."""
    chosen = path if path is not None else default_hosts_path(os.environ if env is None else env)
    try:
        data = tomllib.loads(chosen.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError(f"no hosts file at {chosen}: copy {HOSTS_EXAMPLE} there and fill in your hosts") from None
    except tomllib.TOMLDecodeError as exc:
        raise ConfigError(f"{chosen} is not TOML ({exc}): see {HOSTS_EXAMPLE}") from None
    unknown = sorted(set(data) - {"local", "hf"})
    if unknown:
        raise ConfigError(f"{chosen} has unknown tables {', '.join(unknown)}: see {HOSTS_EXAMPLE}")
    local_raw = data.get("local", {})
    if not isinstance(local_raw, dict):
        raise ConfigError(f"[local] in {chosen} is not a table: see {HOSTS_EXAMPLE}")
    local_tables = cast("dict[str, Any]", local_raw)
    local = {name: _local_host(chosen, name, raw) for name, raw in local_tables.items()}
    hf = HfTarget(**_table(chosen, "[hf]", data["hf"], _HF_KEYS)) if "hf" in data else None
    return HostsFile(path=chosen, local=local, hf=hf)


def find_hf_target(path: Path | None = None, *, env: Mapping[str, str] | None = None) -> tuple[HfTarget | None, str]:
    """The HF target of the hosts file, or None with the reason: the user has no hosts file, or the hosts file has no
    `[hf]`. `lakehouse doctor --hf` then has no HF install to check. That is no error: a machine can give its compute
    to jobs and deploy nothing (the delegation spec D19). A file that is named and absent is an error, and so is a
    file that does not load, as in `load_hosts`."""
    if path is None:
        default = default_hosts_path(os.environ if env is None else env)
        if not default.is_file():
            return None, f"no hosts file at {default}, so this machine names no HF install"
    hosts = load_hosts(path, env=env)
    if hosts.hf is None:
        return None, f"the hosts file {hosts.path} has no [hf], so this machine names no HF install"
    return hosts.hf, ""
