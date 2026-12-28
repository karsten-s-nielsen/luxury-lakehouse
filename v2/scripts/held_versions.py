"""Report how far the skip-key libraries of v2 are behind their newest releases (Dependabot spec of 2026-12-25, D2).

Run from v2/, as the weekly job runs it: `uv run --isolated --no-project --python 3.12 python scripts/held_versions.py`.

The skip-key libraries move only in a re-key cycle, so Dependabot holds their versions. This script shows what the
hold costs. It reads two record files: `skip-key-hold.toml` (the held versions) and `dependency-caps.toml` (the
version caps). It asks PyPI one time for the release list of each library and of each capped package. It writes two
Markdown tables to stdout, and to the step summary of the job.

What counts is a final release (integers and dots, with an optional `.postN`) that has a file, that is not yanked, and
that is below the cap of its package while the record of that cap stands. "Days behind" are the whole days since the
upload of the oldest release that counts and is newer than the held version. 0 is current.

The run fails when a library is more than 180 days behind, when PyPI cannot be read, when a held version is not in the
release list or is yanked, and when a capped version is not a release of its package. `not read` in a table marks a
number that PyPI did not give; a failure line gives the cause. The script imports only the standard library, because
CI runs it in a bare interpreter with no project environment.
"""

from __future__ import annotations

import http.client
import importlib.util
import json
import os
import sys
import time
import tomllib
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import Any, Final, Protocol, cast

V2_ROOT: Final = Path(__file__).resolve().parents[1]
HOLD_NAME: Final = "skip-key-hold.toml"
BOUND_DAYS: Final = 180
TIMEOUT_S: Final = 30
#: The waits between the three tries of one request.
BACKOFF_S: Final = (2.0, 4.0)
_NOT_READ: Final = "not read"
_NOTE: Final = (
    'A skip-key library moves only in a re-key cycle (v2/docs/ops/deploy.md, "The re-key cycle of the skip-key\n'
    'libraries"): bump every outdated skip-key library together, and change v2/skip-key-hold.toml in the same commit.\n'
    "A re-key computes every match of a lake again: about 13.5 h on the Mac Mini, which is about 4 nightlies.\n"
)


def _load_sibling(name: str) -> ModuleType:
    """Load the sibling script `<name>.py` by its path: `scripts/` is not a package. A record file has one reader."""
    path = Path(__file__).resolve().with_name(f"{name}.py")
    spec = importlib.util.spec_from_file_location(f"v2_{name}", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


type _Key = tuple[tuple[int, ...], int]
type Fetch = Callable[[str], Mapping[str, Any]]

# `dependency_caps.py` is the one reader of the caps file. It also has the one name form and the one order of releases
# of the two weekly scripts.
_CAPS: Final = _load_sibling("dependency_caps")
CAPS_NAME: Final[str] = _CAPS.CAPS_NAME
_normalize: Final[Callable[[str], str]] = _CAPS.normalize
_release_key: Final[Callable[[str], _Key | None]] = _CAPS.release_key


class PypiError(Exception):
    """PyPI gave no usable answer for a project."""


class CapRecord(Protocol):
    """The fields of a cap record that the script reads (`dependency_caps.Cap` has them)."""

    @property
    def package(self) -> str: ...

    @property
    def first_capped(self) -> str: ...

    @property
    def requirement(self) -> str: ...


@dataclass(frozen=True)
class LibraryRow:
    """One skip-key library. `newest` is a version, `none` or `not read`. `days_behind` is None when PyPI was not
    read. `capped` is the text of the cap column: empty for a library with no cap."""

    library: str
    locked: str
    newest: str
    days_behind: int | None
    capped: str


@dataclass(frozen=True)
class CapRow:
    """One record of the caps file. `age_days` is None when PyPI did not give the upload of the capped version."""

    package: str
    first_capped: str
    age_days: int | None
    requirement: str


@dataclass(frozen=True)
class Report:
    libraries: tuple[LibraryRow, ...]
    caps: tuple[CapRow, ...]
    failures: tuple[str, ...]


@dataclass(frozen=True)
class _Release:
    """One final release that has a file. `uploaded` is its earliest file that is not yanked, or its earliest file
    when each one is yanked."""

    version: str
    uploaded: datetime
    yanked: bool
    reason: str


def _key(version: str, owner: str) -> _Key:
    """The release key of a recorded version. A record whose version is not a final release has no place in the order
    of releases, so it is an error."""
    key = _release_key(version)
    if key is None:
        raise ValueError(f"{owner}: the recorded version {version} is not a final release")
    return key


def load_hold(path: Path) -> dict[str, str]:
    """The held version of each skip-key library, in the order of the file. An absent file raises `OSError`. A file
    with no entry in `[versions]`, or with a version that is not a final release, raises `ValueError`."""
    data: dict[str, Any] = tomllib.loads(path.read_text(encoding="utf-8"))
    versions: dict[str, Any] = data.get("versions", {})
    if not versions:
        raise ValueError("the record has no entry in [versions]")
    hold = {library: str(version) for library, version in versions.items()}
    for library, version in hold.items():
        _key(version, library)
    return hold


def fetch_project(name: str, *, sleep: Callable[[float], None] = time.sleep) -> Mapping[str, Any]:
    """The JSON document of one project of PyPI: HTTPS with the default certificate check of `urllib`, a timeout of
    30 s, and at most 3 tries with a wait between them. After the third failure, the last error is the `PypiError`."""
    waits = iter(BACKOFF_S)
    while True:
        try:
            address = f"https://pypi.org/pypi/{urllib.parse.quote(name, safe='')}/json"
            with urllib.request.urlopen(address, timeout=TIMEOUT_S) as response:
                answer: object = json.load(response)
            if not isinstance(answer, dict):
                raise ValueError("the answer is no JSON object")
            return cast("Mapping[str, Any]", answer)
        except (OSError, http.client.HTTPException, ValueError) as error:
            wait = next(waits, None)
            if wait is None:
                raise PypiError(str(error)) from error
            sleep(wait)


def _releases(answer: Mapping[str, Any]) -> dict[_Key, _Release]:
    """Each final release of an answer that has a file, by its release key. An answer with no release list raises
    `PypiError`."""
    listed = answer.get("releases")
    if not isinstance(listed, Mapping):
        raise PypiError("the answer has no release list")
    found: dict[_Key, _Release] = {}
    for version, files in cast("Mapping[str, Sequence[Mapping[str, Any]]]", listed).items():
        key = _release_key(version)
        if key is None or not files:
            continue
        kept = [file for file in files if not file["yanked"]]
        uploaded = min(datetime.fromisoformat(file["upload_time_iso_8601"]) for file in kept or files)
        reasons = [" ".join(str(file["yanked_reason"]).split()) for file in files if file["yanked_reason"]]
        found[key] = _Release(version, uploaded, not kept, reasons[0] if reasons else "no reason given")
    return found


def _cap_age(cap: CapRecord, releases: Mapping[_Key, _Release] | None, now: datetime) -> int | None:
    """The whole days since the upload of the first capped version, also of a yanked one. None when PyPI was not read,
    or when it does not list that version."""
    release = None if releases is None else releases.get(_key(cap.first_capped, cap.package))
    return None if release is None else (now - release.uploaded).days


def _cap_cell(cap: CapRecord | None, releases: Mapping[_Key, _Release] | None, now: datetime) -> str:
    if cap is None:
        return ""
    age = _cap_age(cap, releases, now)
    return f"{cap.first_capped} ({_NOT_READ if age is None else f'{age} days'})"


def _library(
    library: str, locked: str, releases: Mapping[_Key, _Release] | None, cap: CapRecord | None, now: datetime
) -> tuple[LibraryRow, list[str]]:
    """The row of one library, and its failures."""
    if releases is None:
        return LibraryRow(library, locked, _NOT_READ, None, _cap_cell(cap, releases, now)), []
    held = _key(locked, library)
    limit = None if cap is None else _key(cap.first_capped, cap.package)
    counted = {
        key: release for key, release in releases.items() if not release.yanked and (limit is None or key < limit)
    }
    newer = [release.uploaded for key, release in counted.items() if key > held]
    days = (now - min(newer)).days if newer else 0
    newest = counted[max(counted)].version if counted else "none"
    failures: list[str] = []
    listed = releases.get(held)
    if listed is None:
        failures.append(f"{library} {locked} is not in the release list of PyPI")
    elif listed.yanked:
        failures.append(f"{library} {locked} is yanked: {listed.reason}")
    if days > BOUND_DAYS:
        failures.append(f"{library} {locked} is {days} days behind, and the limit is {BOUND_DAYS}")
    return LibraryRow(library, locked, newest, days, _cap_cell(cap, releases, now)), failures


def evaluate(hold: Mapping[str, str], caps: Sequence[CapRecord], fetch: Fetch, *, now: datetime) -> Report:
    """Ask for each project one time, and give the rows of the two tables with each failure."""
    capped = {_normalize(cap.package): cap for cap in caps}
    read: dict[str, dict[_Key, _Release] | None] = {}
    failures: list[str] = []
    for name in dict.fromkeys([*(_normalize(library) for library in hold), *capped]):
        try:
            read[name] = _releases(fetch(name))
        except PypiError as error:
            read[name] = None
            failures.append(f"{name}: PyPI cannot be read: {error}")
    libraries: list[LibraryRow] = []
    for library, locked in hold.items():
        name = _normalize(library)
        row, found = _library(library, locked, read[name], capped.get(name), now)
        libraries.append(row)
        failures += found
    cap_rows: list[CapRow] = []
    for name, cap in capped.items():
        age = _cap_age(cap, read[name], now)
        cap_rows.append(CapRow(cap.package, cap.first_capped, age, cap.requirement))
        if age is None and read[name] is not None:
            failures.append(f"{cap.package} {cap.first_capped} is not a release of the package on PyPI")
    return Report(tuple(libraries), tuple(cap_rows), tuple(failures))


def _row(*cells: object) -> str:
    """One row of a Markdown table. An empty cell has no text."""
    return "|" + "".join(f" {cell} |" if str(cell) else " |" for cell in cells) + "\n"


def _number(value: int | None) -> str:
    return _NOT_READ if value is None else str(value)


def render(report: Report) -> str:
    """The two Markdown tables: the skip-key libraries, and the records of the caps file."""
    return "".join(
        [
            "## Age of the skip-key libraries\n\n",
            '"Days behind" counts from the upload of the oldest newer release. 0 is current. ',
            f"Above {BOUND_DAYS} the job fails.\n\n",
            _row("Library", "Locked version", "Newest release", "Days behind", "Capped release (its age)"),
            _row(*["---"] * 5),
            *(
                _row(row.library, row.locked, row.newest, _number(row.days_behind), row.capped)
                for row in report.libraries
            ),
            "\n## Version caps\n\n",
            "A capped version does not install, because of the requirement in its row. ",
            "The weekly probe tests each cap.\n\n",
            _row("Package", "First capped version", "Age in days", "Requirement"),
            _row(*["---"] * 4),
            *(_row(row.package, row.first_capped, _number(row.age_days), row.requirement) for row in report.caps),
        ]
    )


def main(
    *,
    project: Path = V2_ROOT,
    fetch: Fetch = fetch_project,
    now: datetime | None = None,
    environ: Mapping[str, str] = os.environ,
) -> int:
    """Write the two tables to stdout, and to the step summary when the job has one. Return 1 for a failure, and for a
    record file that cannot be read."""
    try:
        hold = load_hold(project / HOLD_NAME)
    except (OSError, ValueError) as error:
        sys.stderr.write(f"{HOLD_NAME}: {error}\n")
        return 1
    try:
        caps: Sequence[CapRecord] = _CAPS.load_caps(project / CAPS_NAME)
    except (OSError, ValueError) as error:
        sys.stderr.write(f"{CAPS_NAME}: {error}\n")
        return 1
    report = evaluate(hold, caps, fetch, now=now or datetime.now(UTC))
    tables = render(report)
    sys.stdout.write(tables)
    failed = "".join(f"{failure}\n" for failure in report.failures) + _NOTE if report.failures else ""
    sys.stderr.write(failed)
    summary = environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with Path(summary).open("a", encoding="utf-8") as out:
            out.write(tables + (f"\n## Failures\n\n```text\n{failed}```\n" if failed else ""))
    return 1 if report.failures else 0


if __name__ == "__main__":
    sys.exit(main())
