"""Each third-party import of `src/lakehouse` is a declared dependency (owner decision P4 (b) of the Dependabot cycle).

Only sparse-dot-topn brought psutil into a production install: `lakehouse` imported psutil, and no production pin
named it. A release of sparse-dot-topn with no requirement on psutil would then end the import at run time, and no
test would show it before the deploy. So each third-party import of the package needs a pin of its own in
`[project] dependencies`, or an entry in `TRANSITIVE_IMPORTS` that the lock proves.
"""

from __future__ import annotations

import importlib.metadata
import re
import tomllib
from collections.abc import Mapping, Sequence
from typing import Final

from sourcekit import V2_ROOT, third_party_imports

#: An import with no pin of its own: the import name, and the declared package whose requirement brings it.
TRANSITIVE_IMPORTS: Final[Mapping[str, str]] = {
    "botocore": "boto3",
    "gevent": "taipy-gui",
    "httpx2": "huggingface-hub",
    "jinja2": "dbt-core",
    "pandas": "silly-kicks",
    "scipy": "scikit-learn",
}

_SEPARATORS = re.compile(r"[-_.]+")
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")


def _normalise(name: str) -> str:
    """A name as Dependabot compares it: lower case, and each run of `-`, `_`, `.` is one `-`."""
    return _SEPARATORS.sub("-", name).lower()


def declared_dependencies(pyproject_text: str) -> set[str]:
    """The normalised name of each requirement of `[project] dependencies`, with no version and no extra. A pin of a
    dependency group is not in a production install, so it does not count."""
    found: set[str] = set()
    for requirement in tomllib.loads(pyproject_text)["project"]["dependencies"]:
        name = _NAME.match(requirement)
        assert name is not None, requirement
        found.add(_normalise(name.group()))
    return found


def lock_requirements(lock_text: str) -> dict[str, set[str]]:
    """Each package of a `uv.lock` with the normalised names of its `dependencies`."""
    found: dict[str, set[str]] = {}
    for package in tomllib.loads(lock_text)["package"]:
        required = {_normalise(dependency["name"]) for dependency in package.get("dependencies", [])}
        found.setdefault(_normalise(package["name"]), set()).update(required)
    return found


def undeclared_imports(imports: set[str], declared: set[str], distributions: Mapping[str, Sequence[str]]) -> set[str]:
    """Each import of which no distribution is declared. One declared distribution is enough (`dbt` has three), and
    an unknown name is its own distribution."""
    return {name for name in imports if not {_normalise(found) for found in distributions.get(name, [name])} & declared}


def unproven_entries(table: Mapping[str, str], declared: set[str], requirements: Mapping[str, set[str]]) -> list[str]:
    """One text for each entry whose parent is not declared, or whose parent does not require it in the lock."""
    texts: list[str] = []
    for name, parent in table.items():
        if _normalise(parent) not in declared:
            texts.append(f"{name}: its parent {parent} is not a declared dependency")
        elif _normalise(name) not in requirements.get(_normalise(parent), set()):
            texts.append(f"{name}: the lock has no requirement of {parent} on it")
    return texts


def _real(name: str) -> str:
    return (V2_ROOT / name).read_text(encoding="utf-8")


def _tree_imports() -> set[str]:
    """Each third-party import of a file of `src/lakehouse`, without the package itself."""
    found: set[str] = set()
    for path in sorted((V2_ROOT / "src" / "lakehouse").rglob("*.py")):
        found |= third_party_imports(path.read_text(encoding="utf-8"))
    return found - {"lakehouse"}


def test_each_third_party_import_is_declared_or_a_table_entry() -> None:
    imports = _tree_imports()
    assert {"psutil", "gevent", "yaml", "sklearn"} <= imports  # the scan reads the real tree
    declared = declared_dependencies(_real("pyproject.toml"))
    undeclared = undeclared_imports(imports, declared, importlib.metadata.packages_distributions())
    assert undeclared - set(TRANSITIVE_IMPORTS) == set()


def test_the_lock_proves_each_table_entry() -> None:
    declared = declared_dependencies(_real("pyproject.toml"))
    assert unproven_entries(TRANSITIVE_IMPORTS, declared, lock_requirements(_real("uv.lock"))) == []


def test_a_declared_name_has_no_version_and_no_extra() -> None:
    text = (
        '[project]\nname = "demo"\ndependencies = ["Silly_Kicks[parse-dfl]==4.0", "sdk>=1.45.1", "plain"]\n\n'
        '[dependency-groups]\ndev = ["a-dev-tool==1.0"]\n'
    )
    assert declared_dependencies(text) == {"silly-kicks", "sdk", "plain"}


def test_the_scan_reads_import_statements_and_literal_import_module_calls() -> None:
    source = (
        "import os\n"
        "from yaml import safe_load\n"
        "import importlib\n"
        "from importlib import import_module\n\n\n"
        "def load(name):\n"
        "    import psutil\n"
        "    import_module('gevent')\n"
        "    importlib.import_module('a.b')\n"
        "    import_module('.sibling', 'lakehouse.ui')\n"
        "    import_module(f'lakehouse.ui.pages.{name}')\n"
    )
    assert third_party_imports(source) == {"yaml", "psutil", "gevent", "a"}


def test_an_undeclared_import_is_reported() -> None:
    distributions = {"yaml": ["PyYAML"], "dbt": ["dbt-adapters", "dbt-core"]}
    assert undeclared_imports({"yaml", "dbt", "stray"}, {"pyyaml", "dbt-core"}, distributions) == {"stray"}


def test_a_table_entry_that_its_parent_does_not_require_is_reported() -> None:
    table = {"botocore": "boto3", "scipy": "flask"}
    requirements = {"boto3": {"botocore"}, "flask": {"werkzeug"}}
    [text] = unproven_entries(table, {"boto3", "flask"}, requirements)
    assert "scipy" in text and "flask" in text


def test_a_table_entry_with_an_undeclared_parent_is_reported() -> None:
    [text] = unproven_entries({"botocore": "boto3"}, {"flask"}, {"boto3": {"botocore"}})
    assert "botocore" in text and "boto3" in text
