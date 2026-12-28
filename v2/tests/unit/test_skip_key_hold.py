"""The skip-key hold of the Dependabot policy (spec D2 of the Dependabot resolution cycle, v2 ADR-017).

The installed version of each library of `TRACKING_LIBRARIES` is in the skip key of every compute step, so a version
bump computes every tracking match again. Guard 1 holds the Dependabot policy to that list: each direct skip-key
library has one plain hold, and no other package has one. Guard 2 holds `uv.lock` to the versions that
`v2/skip-key-hold.toml` records, so a change of one version is a decision and not a side effect of another bump.

The policy file lives outside v2/. In CI (the environment variable CI is set) it must exist, so that a guard cannot
pass by not finding it. A copy of v2/ with no repository around it skips with a reason.
"""

from __future__ import annotations

import tomllib
from collections.abc import Callable, Collection, Mapping
from datetime import date
from typing import Any

import pytest
from policykit import (
    UPDATE_TYPES,
    Policy,
    direct_dependencies,
    entries_for,
    item_matches,
    load_policy,
    normalize_name,
    repository_yaml,
)
from sourcekit import V2_ROOT, load_script

from lakehouse.compute.input_key import TRACKING_LIBRARIES

_CVE_BLOCKERS = load_script("cve_blockers")
_V2 = "/v2"
_PYTHON = ("uv", "pip")
FULL = list(UPDATE_TYPES)

type Edit = Callable[[Policy], None]


@pytest.mark.parametrize(
    ("written", "name"),
    [("Silly_Kicks[parse-dfl]", "silly-kicks"), ("a-_.b", "a-b"), ("silly_*", "silly-*")],
)
def test_names_are_compared_as_dependabot_does(written: str, name: str) -> None:
    assert normalize_name(written) == name


@pytest.mark.parametrize("path", ["/v2", "/v2/", "v2", "./v2", "/*", "**/*", "/v2/**"])
def test_each_form_of_the_path_covers_v2(path: str) -> None:
    one = {"package-ecosystem": "pip", "directory": path}
    more = {"package-ecosystem": "pip", "directories": ["/other", path]}
    for entry in (one, more):
        policy = {"updates": [{"package-ecosystem": "github-actions", "directory": "/v2"}, entry]}
        assert entries_for(policy, _PYTHON, _V2) == [entry]


@pytest.mark.parametrize("path", ["/", "/v2x", "/other/v2"])
def test_another_path_does_not_cover_v2(path: str) -> None:
    policy = {"updates": [{"package-ecosystem": "uv", "directory": path}]}
    assert entries_for(policy, _PYTHON, _V2) == []


def test_a_missing_file_fails_in_ci_and_skips_in_a_copy_of_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CI", "true")
    with pytest.raises(pytest.fail.Exception, match="is missing in CI"):
        repository_yaml(".github/no-such-file.yml")
    monkeypatch.delenv("CI")
    with pytest.raises(pytest.skip.Exception, match="a copy of v2/ alone"):
        repository_yaml(".github/no-such-file.yml")


# --- Guard 1: the policy holds each direct skip-key library, and no other package ----------------------------------


def _hold_problems(policy: Policy, direct: Collection[str], libraries: Collection[str]) -> list[str]:
    """Each way in which the `/v2` entry of the policy differs from the skip-key hold. `direct` holds the normalized
    names of the direct dependencies of v2, and `libraries` the libraries whose versions are in the skip key."""
    entries = entries_for(policy, _PYTHON, _V2)
    if len(entries) != 1:
        return [f"{len(entries)} uv or pip entries cover /v2, not 1"]
    items: list[dict[str, Any]] = entries[0].get("ignore", [])
    names = [normalize_name(name) for name in libraries]
    held = [name for name in names if name in direct]
    problems: list[str] = []
    for name in held:
        matching = [item for item in items if item_matches(item, name)]
        if len(matching) != 1:
            problems.append(f"{name}: {len(matching)} ignore items match it, not 1")
            continue
        item = matching[0]
        plain = (
            set(item) == {"dependency-name", "update-types"}
            and item["dependency-name"] == name
            and sorted(item["update-types"]) == sorted(UPDATE_TYPES)
        )
        if not plain:
            problems.append(f"{name}: its item is not the plain hold: {item}")
    for name in names:
        matches = sum(item_matches(item, name) for item in items)
        if name not in direct and matches:
            problems.append(f"{name}: transitive, but {matches} ignore item(s) match it")
    for item in items:
        written: str = item.get("dependency-name", "*")
        if set(UPDATE_TYPES) <= set(item.get("update-types", ())) and normalize_name(written) not in held:
            problems.append(f"{written}: all three update types, but it is not a direct skip-key library")
    return problems


def _direct() -> frozenset[str]:
    return direct_dependencies((V2_ROOT / "pyproject.toml").read_text(encoding="utf-8"))


def _ignore(policy: Policy) -> list[dict[str, Any]]:
    """The ignore list of the one entry of `/v2`."""
    [entry] = entries_for(policy, _PYTHON, _V2)
    items: list[dict[str, Any]] = entry["ignore"]
    return items


def _item(policy: Policy, name: str) -> dict[str, Any]:
    """The one ignore item with the written name `name`. An edit of an item that is not there would prove nothing."""
    found = [item for item in _ignore(policy) if item.get("dependency-name") == name]
    assert len(found) == 1, f"the policy file holds {len(found)} items with the name {name}"
    return found[0]


def _remove(name: str) -> Edit:
    return lambda policy: _ignore(policy).remove(_item(policy, name))


def _add(item: dict[str, Any]) -> Edit:
    return lambda policy: _ignore(policy).append(item)


def _set(name: str, key: str, value: Any) -> Edit:
    return lambda policy: _item(policy, name).update({key: value})


def _entry(entry: dict[str, Any]) -> Edit:
    return lambda policy: policy["updates"].append(entry)


_TWO = "2 ignore items match it, not 1"
_NOT_PLAIN = "its item is not the plain hold"
_TWO_ENTRIES = "2 uv or pip entries cover /v2, not 1"

_PLANTED: list[tuple[str, Edit, str]] = [
    ("no item duckdb", _remove("duckdb"), "duckdb: 0 ignore items match it, not 1"),
    ("a second item pyarrow", _add({"dependency-name": "pyarrow"}), f"pyarrow: {_TWO}"),
    ("a second item Silly_Kicks", _add({"dependency-name": "Silly_Kicks"}), f"silly-kicks: {_TWO}"),
    ("a second item with extras", _add({"dependency-name": "Silly_Kicks[parse-dfl]"}), f"silly-kicks: {_TWO}"),
    ("a wildcard xx*", _add({"dependency-name": "xx*", "update-types": FULL}), f"xxhash: {_TWO}"),
    ("an item with no name", _add({"update-types": FULL}), f"duckdb: {_TWO}"),
    ("numpy with versions", _set("numpy", "versions", [">=3"]), f"numpy: {_NOT_PLAIN}"),
    ("defusedxml with two types", _set("defusedxml", "update-types", FULL[:2]), f"defusedxml: {_NOT_PLAIN}"),
    ("xxhash as a wildcard", _set("xxhash", "dependency-name", "xxhas*"), f"xxhash: {_NOT_PLAIN}"),
    ("an item pandas", _add({"dependency-name": "pandas"}), "pandas: transitive, but 1 ignore item(s) match it"),
    (
        "a full item requests",
        _add({"dependency-name": "requests", "update-types": FULL}),
        "requests: all three update types, but it is not a direct skip-key library",
    ),
    ("a second uv entry", _entry({"package-ecosystem": "uv", "directory": "/v2"}), _TWO_ENTRIES),
    ("a pip entry", _entry({"package-ecosystem": "pip", "directories": ["/v2/"]}), _TWO_ENTRIES),
]


def test_the_hold_list_equals_the_direct_skip_key_libraries() -> None:
    assert _hold_problems(load_policy(), _direct(), TRACKING_LIBRARIES) == []


@pytest.mark.parametrize(("edit", "expected"), [case[1:] for case in _PLANTED], ids=[case[0] for case in _PLANTED])
def test_guard_1_fails_on_a_planted_edit(edit: Edit, expected: str) -> None:
    policy = load_policy()
    edit(policy)
    problems = _hold_problems(policy, _direct(), TRACKING_LIBRARIES)
    assert [problem for problem in problems if expected in problem], problems


def test_a_library_that_joins_the_key_needs_a_hold() -> None:
    libraries = (*TRACKING_LIBRARIES, "scikit-learn")
    assert _hold_problems(load_policy(), _direct(), libraries) == ["scikit-learn: 0 ignore items match it, not 1"]


def test_a_hold_does_not_stay_for_a_library_that_left_the_key() -> None:
    libraries = [name for name in TRACKING_LIBRARIES if name != "xxhash"]
    assert _hold_problems(load_policy(), _direct(), libraries) == [
        "xxhash: all three update types, but it is not a direct skip-key library"
    ]


@pytest.mark.parametrize("event", ["push", "pull_request"])
def test_v2_ci_runs_when_the_policy_file_changes(event: str) -> None:
    """No other workflow runs a test for a change of the policy file alone, so v2 CI must start on it."""
    workflow = repository_yaml(".github/workflows/v2-ci.yml")
    triggers: dict[str, Any] = workflow["on"] if "on" in workflow else workflow[True]  # PyYAML reads `on` as True
    assert ".github/dependabot.yml" in triggers[event]["paths"]


# --- Guard 2: the lock holds exactly the recorded versions ----------------------------------------------------------

_RE_KEY = 'v2/docs/ops/deploy.md, "The re-key cycle of the skip-key libraries"'
_COST = (
    "This change computes every tracking match again: about 13.5 h on the Mac lake, about 4 nightlies. "
    f"Do it only as a re-key cycle: {_RE_KEY}. Then change v2/skip-key-hold.toml in the same commit."
)


def _record_problems(record: Mapping[str, Any], lock_text: str, libraries: Collection[str]) -> list[str]:
    """Each way in which the record differs from the skip key, or `uv.lock` from the record. `record` is the parsed
    `v2/skip-key-hold.toml`, and `libraries` the libraries whose versions are in the skip key."""
    problems: list[str] = []
    if type(record.get("recorded")) is not date:  # a TOML date; a text or a date with a time is none
        problems.append("the record has no date `recorded`")
    names = [normalize_name(name) for name in libraries]
    recorded: Mapping[str, str] = record.get("versions", {})
    missing = [name for name in names if name not in recorded]
    if missing:
        problems.append(f"the record does not name: {', '.join(missing)}")
    extra = sorted(name for name in recorded if name not in names)
    if extra:
        problems.append(f"the record names a library that is not in the skip key: {', '.join(extra)}")
    locked: dict[str, tuple[str, ...]] = _CVE_BLOCKERS.lock_versions(lock_text)
    for name in names:
        if name not in recorded:
            continue
        found = locked.get(name, ())
        if found != (recorded[name],):  # also a second version of a resolution fork
            holds = ", ".join(found) or "no version"
            problems.append(f"{name}: the record holds {recorded[name]}, uv.lock holds {holds}. {_COST}")
    return problems


def _record() -> dict[str, Any]:
    return tomllib.loads((V2_ROOT / "skip-key-hold.toml").read_text(encoding="utf-8"))


def _lock() -> str:
    return (V2_ROOT / "uv.lock").read_text(encoding="utf-8")


def _block(name: str, version: str) -> str:
    """The first two lines of the block of a package in `uv.lock`."""
    return f'name = "{name}"\nversion = "{version}"\n'


def test_the_lock_holds_exactly_the_recorded_versions() -> None:
    assert _record_problems(_record(), _lock(), TRACKING_LIBRARIES) == []


def test_guard_2_fails_when_the_lock_moves_one_library() -> None:
    record, lock = _record(), _lock()
    version = record["versions"]["duckdb"]
    assert lock.count(_block("duckdb", version)) == 1
    moved = lock.replace(_block("duckdb", version), _block("duckdb", "99.0"))
    [problem] = _record_problems(record, moved, TRACKING_LIBRARIES)
    assert f"duckdb: the record holds {version}, uv.lock holds 99.0" in problem
    assert "about 13.5 h" in problem
    assert _RE_KEY in problem


def test_guard_2_fails_on_a_second_version_of_one_library() -> None:
    record = _record()
    version = record["versions"]["numba"]
    forked = _lock() + "\n[[package]]\n" + _block("numba", "99.0")
    [problem] = _record_problems(record, forked, TRACKING_LIBRARIES)
    assert f"numba: the record holds {version}, uv.lock holds {version}, 99.0" in problem


def test_guard_2_fails_when_the_recorded_names_differ_from_the_key() -> None:
    record = _record()
    del record["versions"]["scipy"]
    record["versions"]["requests"] = "2.34.2"
    assert _record_problems(record, _lock(), TRACKING_LIBRARIES) == [
        "the record does not name: scipy",
        "the record names a library that is not in the skip key: requests",
    ]


def test_guard_2_fails_without_the_date_of_the_record() -> None:
    record = _record()
    for wrong in ("2026-12-26", None):  # a text is no TOML date
        record["recorded"] = wrong
        assert _record_problems(record, _lock(), TRACKING_LIBRARIES) == ["the record has no date `recorded`"]
    del record["recorded"]
    assert _record_problems(record, _lock(), TRACKING_LIBRARIES) == ["the record has no date `recorded`"]
