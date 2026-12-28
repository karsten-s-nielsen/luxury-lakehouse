"""The record of the version caps of v2, and the order of releases (Dependabot spec of 2026-12-25, D3).

`dependency-caps.toml` names each package whose newer versions another dependency refuses. Two weekly scripts read it:
`cve_blockers.py` re-tests each cap, and `held_versions.py` does not count a capped release as days behind. This
module is their one reader and their one order of releases. Each script loads it by its path, because `scripts/` is
not a package. It imports only the standard library: CI runs the scripts in a bare interpreter.
"""

from __future__ import annotations

import re
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

__all__ = ["CAPS_NAME", "Cap", "ReleaseKey", "load_caps", "normalize", "release_key"]

CAPS_NAME: Final = "dependency-caps.toml"
REQUIRED_FIELDS: Final[tuple[str, ...]] = ("package", "first_capped", "requirement", "ends_when")

# The integers of a release with no zeros at their end, then the post number, or -1 without one.
type ReleaseKey = tuple[tuple[int, ...], int]

_SEPARATORS_RE: Final = re.compile(r"[-_.]+")
# A final release: no epoch, no pre-release, no development release and no local version.
_FINAL_RE: Final = re.compile(r"[0-9]+(?:\.[0-9]+)*(?:\.post[0-9]+)?")
_POST: Final = ".post"


@dataclass(frozen=True)
class Cap:
    """One cap: the package, the first version that the cap refuses, the requirement that refuses it, and the
    condition that ends the cap."""

    package: str
    first_capped: str
    requirement: str
    ends_when: str


def normalize(name: str) -> str:
    """The PEP 503 name of a package."""
    return _SEPARATORS_RE.sub("-", name).lower()


def release_key(version: str) -> ReleaseKey | None:
    """The key that orders final releases; None for a version that is not a final release. Two versions that differ
    only in zeros at the end of their integers have one key: 4, 4.0 and 4.0.0 are the same release."""
    if _FINAL_RE.fullmatch(version) is None:
        return None
    release, _, post = version.partition(_POST)
    numbers = [int(part) for part in release.split(".")]
    while numbers and numbers[-1] == 0:
        numbers.pop()
    return tuple(numbers), int(post) if post else -1


def load_caps(path: Path) -> list[Cap]:
    """Read and validate the record: it has one cap or more, each cap has its four non-empty fields and a final
    release as its first capped version, and a package has one cap. An absent file raises `OSError`, and each other
    defect a `ValueError`."""
    data: dict[str, Any] = tomllib.loads(path.read_text(encoding="utf-8"))
    entries: list[dict[str, Any]] = data.get("cap", [])
    if not entries:
        raise ValueError(f"{path} has no record: the commit that ends the last cap changes the scripts that read it")
    caps: list[Cap] = []
    seen: set[str] = set()
    for entry in entries:
        package = str(entry.get("package", "")).strip() or "<no package>"
        missing = [field for field in REQUIRED_FIELDS if not str(entry.get(field, "")).strip()]
        if missing:
            raise ValueError(f"cap {package}: missing or empty fields {missing}")
        cap = Cap(**{field: str(entry[field]) for field in REQUIRED_FIELDS})
        if release_key(cap.first_capped) is None:
            raise ValueError(f"cap {package}: first_capped {cap.first_capped} is not a final release")
        if normalize(cap.package) in seen:
            raise ValueError(f"a second record for the package {normalize(cap.package)}")
        seen.add(normalize(cap.package))
        caps.append(cap)
    return caps
