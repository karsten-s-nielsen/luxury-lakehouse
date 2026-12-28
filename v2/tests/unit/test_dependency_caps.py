"""The record of the version caps of v2 and its reader (spec D3 of the Dependabot resolution cycle).

`dependency-caps.toml` names each package whose newer versions another dependency refuses. The weekly probe re-tests
each cap, and the review of the held versions does not count a capped release. Both scripts read the record through
`scripts/dependency_caps.py`, so they have one reader and one order of releases.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType

import pytest
from sourcekit import V2_ROOT, load_script

_BASE = {
    "package": "alpha",
    "first_capped": "4.0.0",
    "requirement": "beta requires alpha<4",
    "ends_when": "v2 takes a beta that allows alpha 4",
}
_FIELDS = tuple(_BASE)


@pytest.fixture(scope="module")
def caps_mod() -> ModuleType:
    return load_script("dependency_caps")


def _toml(*records: Mapping[str, str]) -> str:
    return "\n".join(
        "[[cap]]\n" + "".join(f'{key} = "{value}"\n' for key, value in record.items()) for record in records
    )


def _file(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "dependency-caps.toml"
    path.write_text(text, encoding="utf-8")
    return path


def test_the_record_of_the_repository_holds_the_two_caps(caps_mod: ModuleType) -> None:
    caps = caps_mod.load_caps(V2_ROOT / caps_mod.CAPS_NAME)
    assert [(cap.package, cap.first_capped) for cap in caps] == [("rapidfuzz", "4.0.0"), ("pandas", "3.0.0")]
    assert "rapidfuzz<4.0,>=3.0" in caps[0].requirement
    assert "pandas<3" in caps[1].requirement


def test_an_absent_file_is_an_error(caps_mod: ModuleType, tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        caps_mod.load_caps(tmp_path / "dependency-caps.toml")


def test_a_file_that_is_not_toml_is_an_error(caps_mod: ModuleType, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="line 1"):
        caps_mod.load_caps(_file(tmp_path, "[[cap]"))


def test_a_file_with_no_record_is_an_error(caps_mod: ModuleType, tmp_path: Path) -> None:
    for text in ("", "cap = []\n", "# no cap stands\n"):
        with pytest.raises(ValueError, match="has no record"):
            caps_mod.load_caps(_file(tmp_path, text))


def test_an_empty_field_is_an_error(caps_mod: ModuleType, tmp_path: Path) -> None:
    assert caps_mod.load_caps(_file(tmp_path, _toml(_BASE))) == [caps_mod.Cap(**_BASE)]
    for field in _FIELDS:
        with pytest.raises(ValueError, match=field):
            caps_mod.load_caps(_file(tmp_path, _toml({**_BASE, field: " "})))


def test_a_capped_version_that_is_not_a_final_release_is_an_error(caps_mod: ModuleType, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"4\.0\.0rc1"):
        caps_mod.load_caps(_file(tmp_path, _toml({**_BASE, "first_capped": "4.0.0rc1"})))


def test_a_second_record_for_one_package_is_an_error(caps_mod: ModuleType, tmp_path: Path) -> None:
    records = ({**_BASE, "package": "alpha-x"}, {**_BASE, "package": "Alpha_X"})
    with pytest.raises(ValueError, match="alpha-x"):
        caps_mod.load_caps(_file(tmp_path, _toml(*records)))


def test_a_version_that_is_not_a_final_release_has_no_key(caps_mod: ModuleType) -> None:
    for version in ("1.0rc1", "1.0a1", "1.0b2", "1.0.dev3", "1.0.post1.dev0", "1!1.0", "1.0+local", ""):
        assert caps_mod.release_key(version) is None, version


def test_releases_are_ordered_by_their_integers_and_then_by_the_post_number(caps_mod: ModuleType) -> None:
    versions = ["0.9", "1.0", "1.0.post0", "1.0.post1", "1.0.post10", "1.0.1", "1.0.1.post1", "1.2", "1.10", "2"]
    keys = [caps_mod.release_key(version) for version in versions]
    assert None not in keys
    assert all(lower < higher for lower, higher in itertools.pairwise(keys)), keys


def test_versions_that_differ_in_final_zeros_only_are_equal(caps_mod: ModuleType) -> None:
    assert caps_mod.release_key("4") == caps_mod.release_key("4.0") == caps_mod.release_key("4.0.0") == ((4,), -1)
    assert caps_mod.release_key("4.0.post1") == caps_mod.release_key("4.0.0.post1") == ((4,), 1)
