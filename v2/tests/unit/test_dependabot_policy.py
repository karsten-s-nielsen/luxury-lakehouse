"""The decided values of the Dependabot policy (spec D4 and D7 of the Dependabot resolution cycle).

The policy file `.github/dependabot.yml` decides which pull requests Dependabot opens. A changed value changes the
queue of the owner with no test of the code to show it, so each decided value has a check here. The skip-key hold of
the `/v2` entry has its own guard: `test_skip_key_hold.py`. The hold of a capped major is tied to its record in
`dependency-caps.toml` (spec D3), which the weekly probe re-tests.

The policy file lives outside v2/. In CI (the environment variable CI is set) it must exist, so that a guard cannot
pass by not finding it. A copy of v2/ with no repository around it skips with a reason.
"""

from __future__ import annotations

import tomllib
from collections.abc import Callable
from typing import Any

import pytest
from policykit import UPDATE_TYPES, Policy, direct_dependencies, entries_for, load_policy, normalize_name
from sourcekit import V2_ROOT, load_script

type Edit = Callable[[Policy], None]

# One pull request each week for every minor and patch update, with authlib outside it (owner decisions O6 and P2).
_GROUP = "v2-minor-patch"
_GROUP_VALUE: dict[str, Any] = {
    "applies-to": "version-updates",
    "patterns": ["*"],
    "exclude-patterns": ["authlib"],
    "update-types": ["minor", "patch"],
}
_LIMIT = "open-pull-requests-limit"


def _v2(policy: Policy) -> dict[str, Any]:
    """The one entry of `/v2`."""
    [entry] = entries_for(policy, ("uv", "pip"), "/v2")
    return entry


def _v2_problems(policy: Policy) -> list[str]:
    """Each decided value of the `/v2` entry that the policy does not have. Each text ends with the value read."""
    entry = _v2(policy)
    problems: list[str] = []
    # a group with no `applies-to` is a group of version updates; the security group does not count
    groups = {
        name: group
        for name, group in entry.get("groups", {}).items()
        if group.get("applies-to", "version-updates") == "version-updates"
    }
    if groups != {_GROUP: _GROUP_VALUE}:
        problems.append(f"/v2 group: the version groups are not the one group {_GROUP} as decided: {groups}")
    limit = entry.get(_LIMIT)
    if limit != 10:
        problems.append(f"/v2 limit: the limit of open pull requests is not 10: {limit}")
    cooldown = entry.get("cooldown")
    if cooldown != {"default-days": 7}:
        problems.append(f"/v2 cooldown: the cooldown is not 7 days: {cooldown}")
    allow = entry.get("allow")
    if allow != [{"dependency-type": "direct"}]:
        problems.append(f"/v2 allow: the version updates are not for the direct dependencies only: {allow}")
    return problems


def _group(key: str, value: Any) -> Edit:
    return lambda policy: _v2(policy)["groups"][_GROUP].update({key: value})


def _no_exclusion(policy: Policy) -> None:
    del _v2(policy)["groups"][_GROUP]["exclude-patterns"]


def _with_major(policy: Policy) -> None:
    _v2(policy)["groups"][_GROUP]["update-types"].append("major")


def _second_group(policy: Policy) -> None:
    _v2(policy)["groups"]["other"] = {"patterns": ["x*"]}


def _no_limit(policy: Policy) -> None:
    del _v2(policy)[_LIMIT]


_V2_PLANTED: list[tuple[str, str, Edit]] = [
    ("the group is for security updates", "group", _group("applies-to", "security-updates")),
    ("the group has other patterns", "group", _group("patterns", ["d*"])),
    ("the group has no exclusion", "group", _no_exclusion),
    ("the group takes a major", "group", _with_major),
    ("the group has a dependency type", "group", _group("dependency-type", "development")),
    ("a second version group", "group", _second_group),
    ("a limit of 5", "limit", lambda policy: _v2(policy).update({_LIMIT: 5})),
    ("no limit", "limit", _no_limit),
    ("a cooldown of 3 days", "cooldown", lambda policy: _v2(policy)["cooldown"].update({"default-days": 3})),
    ("each dependency type", "allow", lambda policy: _v2(policy).update({"allow": [{"dependency-type": "all"}]})),
]


def test_the_v2_policy_has_the_decided_values() -> None:
    assert _v2_problems(load_policy()) == []


@pytest.mark.parametrize(("word", "edit"), [case[1:] for case in _V2_PLANTED], ids=[case[0] for case in _V2_PLANTED])
def test_the_v2_check_fails_on_a_changed_value(word: str, edit: Edit) -> None:
    policy = load_policy()
    edit(policy)
    problems = _v2_problems(policy)
    assert len(problems) == 1 and problems[0].startswith(f"/v2 {word}: "), problems


# --- v1 and the infrastructure: no version update (owner decisions O2 and O5) ---------------------------------------

_AWS = "aws-actions/configure-aws-credentials"


def _root(policy: Policy) -> dict[str, Any]:
    """The one Python entry of the repository root: v1."""
    [entry] = entries_for(policy, ("uv", "pip"), "/")
    return entry


def _terraform(policy: Policy) -> dict[str, Any]:
    [entry] = entries_for(policy, ("terraform",), "/terraform/environments/dev")
    return entry


def _actions(policy: Policy) -> dict[str, Any]:
    [entry] = entries_for(policy, ("github-actions",), "/")
    return entry


def _v1_problems(policy: Policy) -> list[str]:
    """Each decided value of the root entry, the Terraform entry and the Actions entry that the policy does not
    have. Each text ends with the value read."""
    problems: list[str] = []
    for words, entry in (("root limit", _root(policy)), ("terraform limit", _terraform(policy))):
        limit = entry.get(_LIMIT)
        if type(limit) is not int or limit != 0:  # an absent key is the default of 5, and not 0
            problems.append(f"{words}: the limit of open pull requests is not 0: {limit}")
    actions = _actions(policy)
    held = [item for item in actions.get("ignore", []) if item.get("dependency-name") == _AWS]
    if held != [{"dependency-name": _AWS, "update-types": list(UPDATE_TYPES)}]:
        problems.append(f"actions ignore: the items of {_AWS} are not its one hold of each version update: {held}")
    groups = actions.get("groups")
    if groups != {"github-actions": {"patterns": ["*"]}}:
        problems.append(f"actions group: the groups are not the one group of every action: {groups}")
    return problems


def _aws_item(policy: Policy) -> dict[str, Any]:
    [item] = _actions(policy)["ignore"]
    return item


def _no_key(entry: Callable[[Policy], dict[str, Any]], key: str) -> Edit:
    def edit(policy: Policy) -> None:
        del entry(policy)[key]

    return edit


_V1_PLANTED: list[tuple[str, str, Edit]] = [
    ("a root limit of 5", "root limit", lambda policy: _root(policy).update({_LIMIT: 5})),
    ("no root limit", "root limit", _no_key(_root, _LIMIT)),
    ("a terraform limit of 5", "terraform limit", lambda policy: _terraform(policy).update({_LIMIT: 5})),
    ("no terraform limit", "terraform limit", _no_key(_terraform, _LIMIT)),
    ("no ignore list of the actions", "actions ignore", _no_key(_actions, "ignore")),
    ("one update type less", "actions ignore", lambda policy: _aws_item(policy)["update-types"].pop()),
    (
        "the item names another action",
        "actions ignore",
        lambda policy: _aws_item(policy).update({"dependency-name": "actions/checkout"}),
    ),
    (
        "the group has other patterns",
        "actions group",
        lambda policy: _actions(policy)["groups"]["github-actions"].update({"patterns": ["actions/*"]}),
    ),
    ("no group of the actions", "actions group", _no_key(_actions, "groups")),
]


def test_the_v1_and_infrastructure_policy_has_the_decided_values() -> None:
    assert _v1_problems(load_policy()) == []


@pytest.mark.parametrize(("words", "edit"), [case[1:] for case in _V1_PLANTED], ids=[case[0] for case in _V1_PLANTED])
def test_the_v1_check_fails_on_a_changed_value(words: str, edit: Edit) -> None:
    policy = load_policy()
    edit(policy)
    problems = _v1_problems(policy)
    assert len(problems) == 1 and problems[0].startswith(f"{words}: "), problems


# --- the hold of a capped major, tied to the caps record (owner decision P5) ----------------------------------------

_PROBE = load_script("cve_blockers")
_CAPS = load_script("dependency_caps")
_MAJOR_ONLY = ["version-update:semver-major"]


def _major_only_items(policy: Policy) -> set[str]:
    """The normalized name of each `/v2` ignore item that stops the major updates and nothing else."""
    return {
        normalize_name(item["dependency-name"])
        for item in _v2(policy)["ignore"]
        if item.get("update-types") == _MAJOR_ONLY
    }


def _direct_caps() -> set[str]:
    """The normalized name of each recorded cap on a direct dependency. A transitive package gets no pull request of
    its own, so its cap needs no ignore item."""
    direct = direct_dependencies((V2_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    return {normalize_name(cap.package) for cap in _CAPS.load_caps(V2_ROOT / _CAPS.CAPS_NAME)} & direct


def test_the_major_only_items_equal_the_direct_caps() -> None:
    # The commit that ends the cap of rapidfuzz changes the next line.
    assert _direct_caps() == {"rapidfuzz"}
    assert _major_only_items(load_policy()) == _direct_caps()


def test_a_cap_without_its_item_is_found() -> None:
    policy = load_policy()
    _v2(policy)["ignore"].remove({"dependency-name": "rapidfuzz", "update-types": _MAJOR_ONLY})
    assert _major_only_items(policy) != _direct_caps()


def test_the_probe_plans_each_recorded_cap_on_the_real_project() -> None:
    """The weekly probe can test each cap of the record on the project of today: a cap that it cannot plan gives
    UNKNOWN each week, and the cause is then a change of `pyproject.toml`."""
    text = (V2_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    caps = _CAPS.load_caps(V2_ROOT / _CAPS.CAPS_NAME)
    locked = _PROBE.lock_versions((V2_ROOT / "uv.lock").read_text(encoding="utf-8"))
    plans = _PROBE.plan_caps(caps, pyproject_text=text, locked=locked)
    assert [plan.reason for plan in plans if plan.pyproject is None] == []
    assert [(plan.package, plan.first_capped) for plan in plans] == [(cap.package, cap.first_capped) for cap in caps]
    assert all(plan.floor == f"{plan.package}>={plan.first_capped}" for plan in plans)
    assert [(plan.floor, plan.direct) for plan in plans] == [("rapidfuzz>=4.0.0", True), ("pandas>=3.0.0", False)]
    before = tomllib.loads(text)
    rapidfuzz, pandas = (tomllib.loads(plan.pyproject) for plan in plans)
    old, new = set(before["project"]["dependencies"]), set(rapidfuzz["project"]["dependencies"])
    assert new - old == {"rapidfuzz>=4.0.0"}
    [lost] = old - new
    assert lost.startswith("rapidfuzz==")
    assert rapidfuzz["tool"]["uv"] == before["tool"]["uv"]
    assert pandas["project"] == before["project"]
    assert pandas["tool"]["uv"]["constraint-dependencies"] == ["pandas>=3.0.0"]
