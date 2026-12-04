"""The install manifest `install.json` beside `bootstrap.json` (local-install spec §9).

It describes a local install and holds no secret: the kind, the install folder, the lake and restricted roots, the
mode of the schedule and the service (system or user) with the run-as account, the non-secret install environment,
the credentials file path when the install has one, the log folder, the web app's port and LAN origins, the absolute
paths of `uv` and `git` (a task and an SSH command have the minimal PATH), the installed task and service definitions,
the deployed build, and the time of its last change. `lakehouse init` writes it; `schedule install`, `service install`
and `deploy` update it; `doctor` checks the install against it. A validator refuses any registry name or secret-like
name in the environment, a relative tool path, and a system mode without its run-as account.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from lakehouse.schedule.base import check_env, check_run_as
from lakehouse.storage.roots import default_bootstrap_file

__all__ = [
    "MANIFEST_FILE_NAME",
    "TOOLS",
    "BuildRef",
    "InstallManifest",
    "TaskRecord",
    "manifest_path",
    "read_manifest",
    "write_manifest",
]

MANIFEST_FILE_NAME: Final = "install.json"
# The tools that a task or an SSH command finds by their absolute path only.
TOOLS: Final = ("uv", "git")


class TaskRecord(BaseModel):
    """An installed OS task or service: its backend, its label and the digest of its rendered files."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    backend: str
    label: str
    digest: str


class BuildRef(BaseModel):
    """The deployed build (§12.4): the commit when one was deployed, the `v2` tree hash, the package version, and the
    root tree hash, so a build deployed from a tree is found again (plan amendment PA-2)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    commit: str | None
    tree: str
    version: str
    root_tree: str | None = None


class InstallManifest(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    kind: Literal["local", "hf"]
    install_root: str
    lake_root: str
    restricted_root: str
    mode: Literal["system", "user"]
    run_as: str | None
    environment: dict[str, str]
    credentials_file: str | None
    log_dir: str
    app_port: int = Field(ge=1, le=65535)
    app_origins: list[str]
    tools: dict[str, str]
    schedule: TaskRecord | None = None
    service: TaskRecord | None = None
    build: BuildRef | None = None
    updated_at: AwareDatetime

    @field_validator("environment")
    @classmethod
    def _no_secret(cls, value: dict[str, str]) -> dict[str, str]:
        return check_env(value)  # a registry name or a secret-like name raises and is named

    @field_validator("tools")
    @classmethod
    def _absolute(cls, value: dict[str, str]) -> dict[str, str]:
        """Each tool by an absolute path. The deploy reads this manifest on a workstation that can run another OS (Task
        20: Windows read the Mac's `/Volumes/...` as not absolute), so a path absolute on POSIX or on Windows counts
        here; `lakehouse init`, which writes the manifest, checks the path on its own OS."""
        for name, path in value.items():
            if not (PurePosixPath(path).is_absolute() or PureWindowsPath(path).is_absolute()):
                raise ValueError(f"the {name} path {path!r} is not absolute: give the full path (--tool {name}=<path>)")
        return value

    @model_validator(mode="after")
    def _account(self) -> InstallManifest:
        check_run_as(self.run_as, system=self.mode == "system")
        return self


def manifest_path(env: Mapping[str, str]) -> Path:
    """`install.json` beside `bootstrap.json`."""
    return default_bootstrap_file(env).parent / MANIFEST_FILE_NAME


def read_manifest(path: Path) -> InstallManifest | None:
    """The manifest at `path`, or None when the install has none."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return None
    return InstallManifest.model_validate_json(text)


def write_manifest(path: Path, manifest: InstallManifest) -> None:
    """Write the manifest whole: a temporary file, then a rename, so a reader never sees half of it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(manifest.model_dump_json(indent=2) + "\n", encoding="utf-8")
    os.replace(temporary, path)
