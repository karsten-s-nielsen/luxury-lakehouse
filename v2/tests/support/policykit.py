"""Helpers for the tests that read the Dependabot policy of the repository: a helper module, not a test.

The policy file `.github/dependabot.yml` and the workflow files live outside v2/. In CI (the environment variable CI
is set) a file must exist, so that a guard cannot pass by not finding it. A copy of v2/ with no repository around it
skips with a reason.

Dependabot compares package names in the normalized form of PEP 503, and it reads a path of an entry as a glob.
"""

from __future__ import annotations

import fnmatch
import os
import posixpath
import re
import tomllib
from collections.abc import Collection, Mapping
from typing import Any, Final

import pytest
import yaml
from sourcekit import V2_ROOT

__all__ = [
    "UPDATE_TYPES",
    "Policy",
    "direct_dependencies",
    "entries_for",
    "item_matches",
    "load_policy",
    "normalize_name",
    "repository_yaml",
]

type Policy = dict[str, Any]

# The three types of a version update. An ignore item with all three stops each version update of its package and
# keeps the security updates.
UPDATE_TYPES: Final[tuple[str, ...]] = (
    "version-update:semver-major",
    "version-update:semver-minor",
    "version-update:semver-patch",
)

_EXTRAS: Final = re.compile(r"\[.*\]")
_SEPARATORS: Final = re.compile(r"[-_.]+")
_REQUIREMENT_NAME: Final = re.compile(r"^[A-Za-z0-9._-]+")


def repository_yaml(relative: str) -> dict[Any, Any]:
    """The parsed YAML file `relative` of the repository root. A missing file fails in CI and skips elsewhere."""
    path = V2_ROOT.parent / relative
    if not path.exists():
        if os.environ.get("CI"):
            pytest.fail(f"{path} is missing in CI")
        pytest.skip(f"{path} is not here: a copy of v2/ alone")
    data: dict[Any, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    return data


def load_policy() -> Policy:
    """The Dependabot policy of the repository, parsed anew at each call."""
    return repository_yaml(".github/dependabot.yml")


def _covers(path: str, directory: str) -> bool:
    """Whether the path of an entry, which can be a glob, covers the folder `directory`."""
    form = posixpath.normpath("/" + path.strip("/"))
    forms = (form, form.replace("**/", ""), form.removesuffix("/**"))
    return any(fnmatch.fnmatchcase(directory, candidate) for candidate in forms)


def entries_for(policy: Policy, ecosystems: Collection[str], directory: str) -> list[dict[str, Any]]:
    """Each entry of `updates` of one of `ecosystems` whose `directory`, or one of whose `directories`, covers the
    folder `directory`."""
    found: list[dict[str, Any]] = []
    for entry in policy["updates"]:
        if entry["package-ecosystem"] not in ecosystems:
            continue
        paths = [entry["directory"]] if "directory" in entry else list(entry.get("directories", ()))
        if any(_covers(path, directory) for path in paths):
            found.append(entry)
    return found


def normalize_name(name: str) -> str:
    """The form in which Dependabot compares a package name: no extras, lower case, and one `-` for each run of
    `-`, `_` and `.`. A `*` stays, so that a wildcard stays a pattern."""
    return _SEPARATORS.sub("-", _EXTRAS.sub("", name)).lower()


def item_matches(item: Mapping[str, Any], package: str) -> bool:
    """Whether an ignore item names `package`, a normalized name. An item with no name matches each package."""
    return fnmatch.fnmatchcase(package, normalize_name(item.get("dependency-name", "*")))


def direct_dependencies(pyproject_text: str) -> frozenset[str]:
    """The normalized name of each requirement of `[project] dependencies` and of each list of
    `[dependency-groups]`."""
    data = tomllib.loads(pyproject_text)
    requirements: list[str] = list(data["project"]["dependencies"])
    for group in data.get("dependency-groups", {}).values():
        requirements.extend(group)
    names: set[str] = set()
    for requirement in requirements:
        found = _REQUIREMENT_NAME.match(requirement)
        assert found is not None, requirement
        names.add(normalize_name(found.group()))
    return frozenset(names)
