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
from lakehouse.delegate.kinds import SEVERITIES
from lakehouse.delegate.ports import ACCOUNT_CAP, NO_ANSWER, RATE_LIMIT, STORAGE_LIMIT, TOKEN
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


# --- the documents of the compute delegation (delegation spec D10, D18, D19, D21; plan Task 15) ----------------------

# One row of the table of the error kinds: the kind, its severity, what it means, what the run did, what to do.
_KIND_ROW: Final = re.compile(
    r"^\| `(delegate_[a-z_]+)` \| (\w+) \| ([^|\n]+) \| ([^|\n]+) \| ([^|\n]+) \|$", re.MULTILINE
)
_STEP: Final = re.compile(r"^\d+\. ", re.MULTILINE)
_DELEGATION: Final = "## Compute delegation to HF Jobs (ADR-023)"
# The documents that own a rule which the delegation changes (spec D21): each gets a dated amendment.
_AMENDED: Final = (
    "AGENTS.md",
    "docs/adrs/ADR-006-visibility-and-restricted-root.md",
    "docs/adrs/ADR-014-hf-job-control-token-confinement.md",
    "docs/adrs/ADR-017-tracking-compute-scale.md",
    "docs/adrs/ADR-019-calc-layer-telemetry.md",
    "docs/specs/2026-10-26-v2-ingestion-design.md",
    "docs/specs/2026-11-04-v2-calc-layer-tracking-metrics-design.md",
    "docs/specs/2026-11-05-v2-tracking-compute-performance-design.md",
    "docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md",
)


def _deploy_part(heading: str) -> str:
    """One part of the deploy document: from its heading to the next heading of its level or of a higher one. The
    document has one title, so a line that starts with one `#` is a comment in a code block, and it ends no part."""
    text = _DOCUMENTS["deploy.md"].read_text(encoding="utf-8")
    start = text.index(f"\n{heading}\n") + 1
    level = heading.split(" ", 1)[0]
    ends = [text.find(f"\n{'#' * depth} ", start) for depth in range(2, len(level) + 1)]
    return text[start : min([end for end in ends if end != -1], default=len(text))]


def _steps(part: str) -> list[str]:
    """The numbered steps of a part of a document, each with the lines that follow it."""
    return [step.strip() for step in _STEP.split(part)[1:]]


def test_each_kind_and_check_has_its_entry() -> None:
    """T21: the troubleshooting page has one row for each of the twelve error kinds of the delegation, with its
    severity, what it means, what the run did and what the operator does. It names each cause of
    `delegate_unavailable`, which the message of that kind holds, and it has a row for each of the two checks. The
    break: an operator who reads a kind in `lakehouse status` and finds no entry for it."""
    text = _DOCUMENTS["troubleshooting.md"].read_text(encoding="utf-8")
    rows = {found.group(1): found.groups()[1:] for found in _KIND_ROW.finditer(text)}
    assert len(SEVERITIES) == 12
    assert sorted(rows) == sorted(SEVERITIES)
    assert {kind: cells[0] for kind, cells in rows.items()} == dict(SEVERITIES)
    assert all(len(cell.strip()) > 20 for cells in rows.values() for cell in cells[1:])
    for cause in (STORAGE_LIMIT, ACCOUNT_CAP, TOKEN, NO_ANSWER, RATE_LIMIT):
        assert f"`{cause}`" in text, cause
    for check in ("delegate.config", "hf.staging"):
        assert f"| `{check}` |" in text, check


def test_deploy_document_has_both_orders() -> None:
    """Spec D18, K10: a saved `delegate` key and the staging token in the credentials file each stop an older
    release at its start. So the deploy document gives the deploy order (the release, the staging token, the
    settings) and the rollback order (`mode: off`, the config without the block, the credentials file without the
    staging token, the older release), each step with its command."""
    deploy = _steps(_deploy_part("### Delegation: the deploy order"))
    assert len(deploy) == 3
    assert "lakehouse deploy" in deploy[0]
    assert "LAKEHOUSE_HF_STAGING_TOKEN" in deploy[1] and "credentials file" in deploy[1]
    assert "lakehouse config set delegate.mode hf" in deploy[2]
    assert all("config set" not in step for step in deploy[:2])  # no key of the block is saved before the release
    rollback = _steps(_deploy_part("### Delegation: the rollback order"))
    assert len(rollback) == 4
    assert "lakehouse config set delegate.mode off" in rollback[0]
    assert "lakehouse config prune --block delegate" in rollback[1]
    assert "LAKEHOUSE_HF_STAGING_TOKEN" in rollback[2] and "credentials file" in rollback[2]
    assert "lakehouse deploy" in rollback[3] and "--rollback" in rollback[3]
    assert all("lakehouse deploy" not in step for step in rollback[:3])  # the older release comes last


def test_deploy_document_names_reparse_and_the_first_run() -> None:
    """Plan decisions 29 and 30: `lakehouse reparse` delegates as a run does, and the new cells of the pages read
    `not recorded` from a deploy until the first run of the new release. The break: an operator who starts a
    reparse and does not expect jobs, or who reads `not recorded` as a fault."""
    paragraphs = [" ".join(found.split()) for found in _deploy_part(_DELEGATION).split("\n\n")]
    assert any("`lakehouse reparse`" in found and "delegates" in found for found in paragraphs)
    assert any("`not recorded`" in found and "first run" in found for found in paragraphs)


def test_deploy_document_has_the_steps_of_a_first_use_and_of_the_hf_install() -> None:
    """Spec D19, D22, K11: the steps of a first use end with the two commands that prove it, a copy of a lake
    needs its own bucket, the HF install stays at `mode: off` until its next deploy, and the two forms of the
    purge are named."""
    first = _deploy_part("### Delegation: a first use")
    commands = _DOCUMENTED_COMMAND.findall(first)
    assert len(commands) >= 2 and commands[-2].startswith("lakehouse doctor --hf")
    assert commands[-1].startswith("lakehouse delegate prove")
    for name in (
        "LAKEHOUSE_HF_JOBS_TOKEN",
        "LAKEHOUSE_HF_STAGING_TOKEN",
        "delegate.hf.namespace",
        "delegate.hf.bucket",
    ):
        assert name in first, name
    whole = " ".join(_deploy_part(_DELEGATION).split())
    assert "a copy of a lake needs its own bucket" in whole
    assert "`lakehouse delegate purge`" in whole and "`lakehouse delegate purge --blocks`" in whole
    install = " ".join(_deploy_part("### Delegation: the HF install").split())
    assert "`mode: off`" in install and "next deploy" in install


def test_the_proof_and_the_purge_of_the_hf_install_are_jobs() -> None:
    """On HF roots, `delegate prove` and `delegate purge` stop without the gateway key, which only an HF Job holds
    (`test_hf_catalog_commands_need_gateway`). So the steps of the HF install run both as one-off jobs, and the purge
    gets its typed answer from a pipe. `doctor --hf` needs no such key and runs from a workstation. The break: a step
    that ends with exit code 2 on the machine that the document names."""
    steps = _steps(_deploy_part("### Delegation: the HF install"))
    [checks] = [step for step in steps if "lakehouse doctor --hf" in step]
    assert "workstation" in checks and "delegate prove" not in checks
    [proof] = [step for step in steps if "lakehouse delegate prove" in step]
    assert "one-off job" in proof and "gateway key" in proof and "workstation" not in proof
    whole = _deploy_part("### Delegation: the HF install")
    assert "| python -m lakehouse.mask -- lakehouse delegate purge" in whole


def test_agents_line() -> None:
    """Spec D21: one line of the agent rules holds the five rules of the delegation, and it names its record."""
    rules = (V2 / "AGENTS.md").read_text(encoding="utf-8")
    lines = [line for line in rules.splitlines() if line.startswith("- **") and "never trusts a job" in line]
    assert len(lines) == 1
    line = lines[0].lower()
    for phrase in (
        "off is the default",
        "private or nothing starts",
        "key and code id",
        "passed comparison",
        "only writer",
        "adr-023",
    ):
        assert phrase in line, phrase


def test_adr_023_has_its_parts() -> None:
    """Plan Task 15: the record of the decision has the parts of ADR-021, the rejected alternatives of the spec
    and the measurements of the real runs."""
    adr = (V2 / "docs" / "adrs" / "ADR-023-compute-delegation.md").read_text(encoding="utf-8")
    headings = [line for line in adr.splitlines() if line.startswith("## ")]
    for part in ("Status", "Context", "Decision", "Consequences", "Alternatives rejected", "Measurements"):
        assert any(heading.startswith(f"## {part}") for heading in headings), part


def test_each_document_of_a_changed_rule_names_the_record() -> None:
    """Spec D21: each rule that the delegation touches has an amendment in the document that owns it. A document
    with no word of ADR-023 still states the old rule alone."""
    missing = [name for name in _AMENDED if "ADR-023" not in (V2 / name).read_text(encoding="utf-8")]
    assert missing == []
