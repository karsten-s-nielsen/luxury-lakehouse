"""The documents of the local-install cycle (local-install spec §13.2, §13.4; plan Task 15).

The breaks these catch: the Mac's LAN address back in a document, a test or a config (the hosts file holds it now); a
`doctor` check that the troubleshooting page does not explain; an ADR that does not record why the install works the
way it does; a README whose install path does not end with the check that proves it; and an agent rule that sends a
session to operate an install by hand.
"""

from __future__ import annotations

import ast
import re
import shlex
from pathlib import Path
from typing import Final

from lakehouse.cli import build_parser
from lakehouse.ops.doctor import CHECK_IDS
from lakehouse.ops.doctor_hf import HF_CHECK_IDS

V2: Final = Path(__file__).resolve().parents[2]
_LAN: Final = "192" + ".168."  # built here, so this file holds no LAN address itself
_TEXT: Final = frozenset({".md", ".py", ".toml", ".yml", ".yaml", ".example", ".txt", ".cfg", ".json", ".sh", ".ps1"})
# A backticked command of a document: `lakehouse ...` or `uv run lakehouse ...` (review A14).
_DOCUMENTED_COMMAND: Final = re.compile(r"`(?:uv run )?(lakehouse [^`]+)`")
# The documents that a printed pointer names: `<file>.md: <section>` in the code, `<file>.md, "<section>"` on a page.
_DOCUMENTS: Final = {
    "deploy.md": V2 / "docs" / "ops" / "deploy.md",
    "README.md": V2 / "README.md",
    "troubleshooting.md": V2 / "docs" / "ops" / "troubleshooting.md",
}
_SECTION_POINTER: Final = re.compile(r"\b(deploy\.md|README\.md|troubleshooting\.md)(?:: |, \")([^)\"\n]+)")
_PATH_POINTER: Final = re.compile(r"\bdocs/[\w./-]+\.md\b")


def _text_files(root: Path) -> list[Path]:
    return [
        path for path in root.rglob("*") if path.is_file() and path.suffix in _TEXT and "__pycache__" not in path.parts
    ]


def test_no_lan_address_outside_the_dated_plans() -> None:
    plans = V2 / "docs" / "plans"
    files = [V2 / "README.md", V2 / "AGENTS.md"]
    for root in (V2 / "docs", V2 / "tests", V2 / "deploy", V2 / "src", V2 / "scripts"):
        files += [path for path in _text_files(root) if plans not in path.parents]
    offenders = [
        path.relative_to(V2).as_posix() for path in files if _LAN in path.read_text(encoding="utf-8", errors="replace")
    ]
    assert offenders == [], f"a LAN address belongs in the hosts file, not in {offenders}"


def test_troubleshooting_has_an_entry_per_check_id() -> None:
    text = (V2 / "docs" / "ops" / "troubleshooting.md").read_text(encoding="utf-8")
    missing = [check_id for check_id in (*CHECK_IDS, *HF_CHECK_IDS) if f"`{check_id}`" not in text]
    assert missing == [], f"troubleshooting.md has no entry for {missing}"
    assert "lakehouse service restart" in text  # the restart after a change of a secret


def test_adr_021_exists_and_names_the_mechanisms() -> None:
    adr = (V2 / "docs" / "adrs" / "ADR-021-local-install-operations.md").read_text(encoding="utf-8")
    for term in (
        "credentials file",
        "start function",
        "lakehouse.mask",
        "keychain",
        "LoadCredential",
        "Credential Manager",
        "S1-IMPL-18",
        "in-process",
        "failure record",
        "install manifest",
        "release folder",
        "hold file",
        "lease",
        "rollback floor",
        "MCP",
    ):
        assert term in adr, term


def test_the_readme_install_path_ends_with_doctor() -> None:
    readme = (V2 / "README.md").read_text(encoding="utf-8")
    start = readme.index("## Install from a fresh clone")
    section = readme[start : readme.find("\n## ", start + 1)]
    commands = [line.strip() for line in section.splitlines() if line.strip().startswith("uv run lakehouse ")]
    assert commands and commands[-1].startswith("uv run lakehouse doctor")


def test_the_agent_rules_send_a_session_to_the_commands() -> None:
    rules = (V2 / "AGENTS.md").read_text(encoding="utf-8")
    for phrase in ("lakehouse doctor", "lakehouse status", "lakehouse deploy", "SECRET_REGISTRY", "sealed"):
        assert phrase in rules, phrase


def test_the_install_tier_is_left_out_of_ci_and_the_default_run() -> None:
    """Each module of `tests/install` carries the `install` marker, and CI deselects it (local-install spec §13.1)."""
    modules = sorted((V2 / "tests" / "install").glob("test_*.py"))
    assert modules
    for module in modules:
        tree = ast.parse(module.read_text(encoding="utf-8"))
        marks = [
            node
            for node in tree.body
            if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == "pytestmark" for target in node.targets)
        ]
        assert marks and "install" in ast.unparse(marks[0].value), module.name
    workflow = (V2.parent / ".github" / "workflows" / "v2-ci.yml").read_text(encoding="utf-8")
    assert '-m "not live and not hf and not bench and not install"' in workflow


def test_every_lakehouse_command_on_the_troubleshooting_page_is_one_that_the_cli_accepts() -> None:
    """A documented fix runs as written (review A12: the hf.retired_keys row gave `config prune --lake ...`, which the
    CLI refuses). Each `lakehouse ...` or `uv run lakehouse ...` command in backticks (review A14) is parsed by the
    CLI's own parser; a placeholder `<...>` becomes a sample value."""
    text = (V2 / "docs" / "ops" / "troubleshooting.md").read_text(encoding="utf-8")
    commands = _DOCUMENTED_COMMAND.findall(text)
    assert commands
    refused: list[str] = []
    for command in commands:
        try:
            build_parser().parse_args(shlex.split(re.sub(r"<[^>]+>", "x", command))[1:])
        except SystemExit:
            refused.append(command)
    assert refused == []


def _headings(path: Path) -> list[str]:
    """The headings of a markdown file, outside its code blocks, in lower case."""
    headings: list[str] = []
    fenced = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("```"):
            fenced = not fenced
        elif line.startswith("#") and not fenced:
            headings.append(line.lstrip("#").strip().lower())
    return headings


def test_every_document_place_that_the_code_or_the_troubleshooting_page_names_exists() -> None:
    """A printed pointer leads to its place without a search (the owner's no-rediscovery goal). A `<file>.md:
    <section>` in a string of the code, or a `<file>.md, "<section>"` on the troubleshooting page, starts a heading of
    that file (ignoring case); a `docs/...md` path is a file. The break it catches: a doctor fix that sends the
    operator to a section that does not exist (nine pointers did, among them "deploy.md: moving a lake")."""
    texts = [
        (path.relative_to(V2).as_posix(), node.value)
        for path in sorted((V2 / "src").rglob("*.py"))
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    ]
    texts.append(("docs/ops/troubleshooting.md", _DOCUMENTS["troubleshooting.md"].read_text(encoding="utf-8")))
    headings = {name: _headings(path) for name, path in _DOCUMENTS.items()}
    missing = [
        f"{where}: {name}: {section}"
        for where, text in texts
        for name, section in _SECTION_POINTER.findall(text)
        if not any(heading.startswith(section.strip().lower()) for heading in headings[name])
    ]
    missing += [
        f"{where}: {doc}" for where, text in texts for doc in _PATH_POINTER.findall(text) if not (V2 / doc).is_file()
    ]
    assert missing == []


def test_ci_gives_the_linux_service_tests_a_user_systemd_manager() -> None:
    """CI runs the OS tests (`LAKEHOUSE_OS_TESTS=1`) on ubuntu-latest. The Linux service tests need a user systemd
    manager, and a runner has one only with lingering and its runtime folder (review A03)."""
    workflow = (V2.parent / ".github" / "workflows" / "v2-ci.yml").read_text(encoding="utf-8")
    assert "loginctl enable-linger" in workflow and "XDG_RUNTIME_DIR" in workflow
