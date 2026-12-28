"""The compare tool `scripts/compare_locks.py` (D11 of the spec of 2026-12-25, the Dependabot resolution cycle).

The script is no part of the `lakehouse` package, so this file loads it by its path (`load_script`). The tool reads a
lake and writes documents; a document is the unit that the comparison `diff` works on.
"""

from __future__ import annotations

import ast
import hashlib
import io
import json
import math
import os
import platform
import sys
from collections.abc import Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import datetime, timedelta
from importlib import metadata
from pathlib import Path
from typing import Any

import duckdb
import pytest
from computekit import lake_with_one_run
from lakekit import LakeKit, StubLease
from resolvekit import key as team_key_of
from resolvekit import lake as memory_lake
from resolvekit import statsbomb_teams, team, wyscout_teams
from runkit import NOW
from sourcekit import V2_ROOT, load_script
from workflowkit import T0, seed, visit

from lakehouse.catalog.publish import CurrentPointer, read_current
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.working import WorkingCatalog
from lakehouse.compute import input_key
from lakehouse.compute.input_key import (
    TRACKING_DISCOVERY_SQL,
    TRACKING_LIBRARIES,
    combine_key,
    match_record_keys,
    spadl_discovery_sql,
    static_part,
)
from lakehouse.compute.registry import REGISTERED_COMPUTE_STEPS
from lakehouse.compute.spadl_actions import SpadlStep
from lakehouse.config.model import ResourceCaps, load_defaults
from lakehouse.config.store import ConfigStore
from lakehouse.credentials import CREDENTIALS_FILE_ENV
from lakehouse.logging import remove_secret_masking
from lakehouse.resolve.decisions import CannotLink, DecisionSet, DecisionStore, MustLink
from lakehouse.resolve.links import resolve_all
from lakehouse.resolve.model import ENTITIES, RecordRef
from lakehouse.resolve.records import load_records
from lakehouse.resolve.tables import insert, read_rows
from lakehouse.resolve.teams import team_candidates
from lakehouse.runs.failures import FAILED_PREFIX, FailureRecord, write_failure_record
from lakehouse.runs.history import (
    ErrorRow,
    MatchStep,
    RunRow,
    VisibilityChange,
    read_table,
    record_visibility_change,
    replace_listing,
    write_errors,
    write_run,
    write_steps,
)
from lakehouse.storage.encryption import ENCRYPTION_KEY_ENV

SCRIPT = load_script("compare_locks")

# The 23 packages of R6: the direct pins that the cycle moves, the development tools, and the packages that follow
# them in the lock. It is a copy on purpose: a change of the list in the script must change this file too.
R6_PACKAGES = (
    "authlib",
    "boto3",
    "cryptography",
    "dbt-core",
    "dbt-duckdb",
    "filelock",
    "huggingface-hub",
    "opentelemetry-api",
    "opentelemetry-sdk",
    "pyyaml",
    "rapidfuzz",
    "scikit-learn",
    "sparse-dot-topn",
    "zstandard",
    "import-linter",
    "pyarrow-stubs",
    "ruff",
    "types-boto3",
    "botocore",
    "dbt-core-experimental-parser",
    "grimp",
    "hf-xet",
    "opentelemetry-semantic-conventions",
)
STEP_NAMES = (
    "spadl_actions:statsbomb",
    "spadl_actions:wyscout",
    "spadl_actions:idsse",
    "spadl_actions:skillcorner",
    "spadl_actions:gradientsports",
    "pitch_control",
    "shape_graphs",
    "line_breaking",
)
TEST_KEY = "ab" * 32  # a made-up key of an encrypted fixture lake
PATH_KINDS = (
    "data_path",
    "schema",
    "table",
    "ducklake_data_file",
    "ducklake_delete_file",
    "ducklake_files_scheduled_for_deletion",
)


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> LakeKit:
    """One lake with one real run of each fixture module, with the compute steps and the dbt build."""
    return lake_with_one_run(
        tmp_path_factory,
        ("statsbomb_public", "idsse_public", "skillcorner_public", "wyscout_public", "gradientsports_public"),
    )


@pytest.fixture(autouse=True)
def _no_masking_after_the_test() -> Iterator[None]:  # pyright: ignore[reportUnusedFunction] - pytest uses it
    """`start_process` installs the secret masking for the whole process, and a lake subcommand calls it."""
    yield
    remove_secret_masking()


def _env(kit: LakeKit, **more: str) -> dict[str, str]:
    """The environment of a lake subcommand: the two roots, and the empty credentials file of the secret seal."""
    return {
        "LAKEHOUSE_LAKE_ROOT": str(kit.roots.lake.local_path),
        "LAKEHOUSE_RESTRICTED_ROOT": str(kit.roots.restricted.local_path),
        CREDENTIALS_FILE_ENV: os.environ[CREDENTIALS_FILE_ENV],
        **more,
    }


def _state_document() -> dict[str, Any]:
    section: dict[str, Any] = {}
    SCRIPT.add(section, "team:1001", {"name": "Testovia", "score": 0.1 + 0.2})
    return SCRIPT.document(
        "state", {"dim_teams": section}, info={"relations": 1}, version=SCRIPT.LakeVersion(seq=7, sha256="ab")
    )


def test_the_header_names_python_the_libraries_and_the_lake_version(monkeypatch: pytest.MonkeyPatch) -> None:
    assert SCRIPT.BUMPED_PACKAGES == R6_PACKAGES and len(set(R6_PACKAGES)) == 23
    monkeypatch.setenv("TZ", "America/New_York")
    header = SCRIPT.header(SCRIPT.LakeVersion(seq=7, sha256="ab"))
    assert header["python"] == platform.python_version()
    assert list(header["libraries"]) == [*R6_PACKAGES, *TRACKING_LIBRARIES]
    assert header["libraries"]["duckdb"] == metadata.version("duckdb")
    assert header["lake_version"] == {"seq": 7, "sha256": "ab"}
    assert header["tz"] == "America/New_York"
    monkeypatch.delenv("TZ")
    without = SCRIPT.header(None)
    assert without["lake_version"] is None and without["tz"] is None


def test_a_library_that_is_not_installed_is_absent() -> None:
    assert SCRIPT.installed_versions(["no-such-distribution"]) == {"no-such-distribution": "absent"}


def test_a_document_goes_to_disk_and_back(tmp_path: Path) -> None:
    content = _state_document()
    SCRIPT.write_document(tmp_path / "state.json", content)
    assert SCRIPT.read_document(tmp_path / "state.json") == content
    assert set(content) == {"kind", "header", "sections", "info"}


def test_a_number_keeps_its_full_precision_and_a_nan_is_refused(tmp_path: Path) -> None:
    SCRIPT.write_document(tmp_path / "state.json", _state_document())
    read = SCRIPT.read_document(tmp_path / "state.json")
    assert read["sections"]["dim_teams"]["team:1001"]["score"] == 0.1 + 0.2 != 0.3
    section: dict[str, Any] = {}
    SCRIPT.add(section, "team:1002", {"score": math.nan})
    content = SCRIPT.document("state", {"dim_teams": section}, info={}, version=None)
    with pytest.raises(ValueError, match="Out of range float values are not JSON compliant"):
        SCRIPT.write_document(tmp_path / "nan.json", content)
    assert not (tmp_path / "nan.json").exists()


def test_a_record_id_is_used_once() -> None:
    section: dict[str, Any] = {}
    SCRIPT.add(section, "team:1001", 1)
    with pytest.raises(SCRIPT.CompareError, match="team:1001"):
        SCRIPT.add(section, "team:1001", 2)
    assert section == {"team:1001": 1}


def test_a_file_that_is_no_document_is_refused(tmp_path: Path) -> None:
    empty = tmp_path / "empty.json"
    empty.write_text("{}", encoding="utf-8")
    with pytest.raises(SCRIPT.CompareError, match=r"empty\.json is no document"):
        SCRIPT.read_document(empty)
    other = tmp_path / "other.json"
    other.write_text(json.dumps(_state_document() | {"kind": "other"}), encoding="utf-8")
    with pytest.raises(SCRIPT.CompareError, match="has the kind 'other'"):
        SCRIPT.read_document(other)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no file mode of the owner only")
def test_an_output_file_has_the_mode_of_the_owner_only(tmp_path: Path) -> None:
    new, old = tmp_path / "new.json", tmp_path / "old.json"
    old.write_text("{}", encoding="utf-8")
    old.chmod(0o644)
    before = os.umask(0)
    try:
        for path in (new, old):
            SCRIPT.write_document(path, _state_document())
    finally:
        os.umask(before)
    assert [path.stat().st_mode & 0o777 for path in (new, old)] == [0o600, 0o600]


def _type_checking_nodes(tree: ast.Module) -> set[int]:
    """The ids of the nodes under an `if TYPE_CHECKING:` of the module."""
    found: set[int] = set()
    for node in tree.body:
        if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == "TYPE_CHECKING":
            found.update(id(inner) for inner in ast.walk(node))
    return found


def test_the_script_imports_the_package_and_the_standard_library_only() -> None:
    """A release environment runs the tool, and it has the production pins only. An import for a type is no import
    at run time."""
    tree = ast.parse((V2_ROOT / "scripts" / "compare_locks.py").read_text(encoding="utf-8"))
    typing_only = _type_checking_nodes(tree)
    roots: set[str] = set()
    for node in ast.walk(tree):
        if id(node) in typing_only:
            continue
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0 and node.module is not None
            roots.add(node.module.split(".")[0])
    assert roots - sys.stdlib_module_names == {"lakehouse"}


def _doc(kind: str, sections: dict[str, dict[str, Any]], *, seq: int = 1, python: str = "3.12.16") -> dict[str, Any]:
    content = SCRIPT.document(kind, sections, info={}, version=SCRIPT.LakeVersion(seq=seq, sha256=f"sha-{seq}"))
    content["header"]["python"] = python
    return content


def _pair(**changes: Any) -> dict[str, Any]:
    return {"score": 91.25, "layer": 1, "method": "tfidf", "runner_up": 80.5} | changes


def _parts(**changed: Any) -> dict[str, dict[str, Any]]:
    """The six parts of a state, each with the one record `r`."""
    return {label: {"r": changed.get(label.replace(" ", "_"), "v")} for label in SCRIPT.PART_NAMES}


@pytest.mark.parametrize(
    "change",
    [{"score": 91.25000000000001}, {"runner_up": None}, {"layer": 2}, {"method": "exact"}],
    ids=["score", "runner_up", "layer", "method"],
)
def test_a_changed_value_of_a_candidate_is_a_difference(change: dict[str, Any]) -> None:
    a = _doc("candidates", {"team": {"p1": _pair(), "p2": _pair()}})
    b = _doc("candidates", {"team": {"p1": _pair(), "p2": _pair(**change)}})
    [result] = SCRIPT.compare(a, b)
    assert (result.label, result.changed, result.only_a, result.only_b) == ("team", ("p2",), (), ())
    assert not result.equal


def test_a_missing_and_an_extra_record_are_differences() -> None:
    a = _doc("candidates", {"team": {"p1": _pair(), "p2": _pair()}})
    b = _doc("candidates", {"team": {"p2": _pair(), "p3": _pair()}})
    assert SCRIPT.result_lines(SCRIPT.compare(a, b)) == [
        "team: DIFFERENT (2 records in a, 2 in b; 0 changed, 1 only in a, 1 only in b)",
        "  only in a: p1",
        "  only in b: p3",
    ]


def test_two_states_give_the_result_of_each_part_by_its_number() -> None:
    lines = SCRIPT.result_lines(SCRIPT.compare(_doc("state", _parts()), _doc("state", _parts(part_1="w"), seq=2)))
    assert lines == [
        "part 1 (read hashes): DIFFERENT (1 records in a, 1 in b; 1 changed, 0 only in a, 0 only in b)",
        "  changed: r",
        "part 2 (stored keys): equal (1 records)",
        "part 3 (bronze rows): equal (1 records)",
        "part 4 (output rows): equal (1 records)",
        "part 5 (dbt relations): equal (1 records)",
        "part 6 (queue, links and pointers): equal (1 records)",
    ]


def test_the_number_of_data_files_is_information_and_not_compared() -> None:
    a, b = _doc("state", _parts()), _doc("state", _parts())
    a["info"]["data_files"], b["info"]["data_files"] = {"dim_teams": 1}, {"dim_teams": 9}
    assert all(result.equal for result in SCRIPT.compare(a, b))


def test_two_files_that_cannot_be_compared_are_refused() -> None:
    team = {"team": {"p1": _pair()}}
    with pytest.raises(SCRIPT.CompareError, match="kind"):
        SCRIPT.compare(_doc("state", _parts()), _doc("candidates", team))
    with pytest.raises(SCRIPT.CompareError, match="published version"):
        SCRIPT.compare(_doc("candidates", team), _doc("candidates", team, seq=2))
    steps = {"static part": {"pitch_control": "k"}}
    with pytest.raises(SCRIPT.CompareError, match="Python"):
        SCRIPT.compare(_doc("static-part", steps), _doc("static-part", steps, python="3.13.1"))
    with pytest.raises(SCRIPT.CompareError, match="sections"):
        SCRIPT.compare(_doc("state", _parts()), _doc("state", {"part 1": {"r": "v"}}))


def test_the_accepted_pairs_of_files() -> None:
    team = {"team": {"p1": _pair()}}
    steps = {"static part": {"pitch_control": "k"}}
    for a, b in (
        (_doc("state", _parts()), _doc("state", _parts(), seq=2)),
        (_doc("static-part", steps), _doc("static-part", steps, python="3.12.1")),
        (_doc("candidates", team), _doc("candidates", team)),
    ):
        assert all(result.equal for result in SCRIPT.compare(a, b))


def _diff(tmp_path: Path, a: dict[str, Any], b: dict[str, Any]) -> tuple[int, str]:
    for name, content in (("a.json", a), ("b.json", b)):
        SCRIPT.write_document(tmp_path / name, content)
    out = io.StringIO()
    return SCRIPT.main(["diff", str(tmp_path / "a.json"), str(tmp_path / "b.json")], env={}, out=out), out.getvalue()


def test_diff_prints_no_value_and_gives_the_exit_code(tmp_path: Path) -> None:
    a = _doc("candidates", {"team": {"p1": _pair(method="Marek Testovianov")}})
    b = _doc("candidates", {"team": {"p1": _pair(method="Jarek Probnik")}})
    code, text = _diff(tmp_path, a, b)
    assert code == 1
    assert text.splitlines()[:2] == [
        f"a = {tmp_path / 'a.json'} (python 3.12.16, TZ none, lake version 1)",
        f"b = {tmp_path / 'b.json'} (python 3.12.16, TZ none, lake version 1)",
    ]
    assert "  changed: p1" in text.splitlines()
    assert "Testovianov" not in text and "Probnik" not in text
    assert _diff(tmp_path, a, a) == (0, text.split("team:")[0] + "team: equal (1 records)\n")
    code, text = _diff(tmp_path, a, _doc("candidates", {"team": {"p1": _pair()}}, seq=2))
    assert code == 2 and text.startswith("refused: CompareError: ")


def _run(*argv: str, env: dict[str, str] | None = None) -> tuple[int, str]:
    out = io.StringIO()
    return SCRIPT.main(list(argv), env={} if env is None else env, out=out), out.getvalue()


def test_static_part_holds_the_key_part_of_each_registered_step() -> None:
    sections = SCRIPT.static_sections({"SILLY_KICKS_PITCH_CONTROL_FORCE_NUMPY": "1", "OTHER": "x"})
    assert tuple(sections["static part"]) == STEP_NAMES
    modules = {name: listed for step in REGISTERED_COMPUTE_STEPS for name, listed in step.code_modules.items()}
    assert sections["static part"] == {name: static_part(modules[name]) for name in STEP_NAMES}
    assert sections["silly_kicks variables"] == {"SILLY_KICKS_PITCH_CONTROL_FORCE_NUMPY": "1"}
    assert set(sections) == {"static part", "silly_kicks variables"}


def test_static_part_opens_no_lake_and_prints_what_it_writes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def no_lake(*args: object, **kwargs: object) -> None:
        raise AssertionError("static-part opened a lake")

    for name in ("start_process", "open_lake", "CatalogReader"):
        monkeypatch.setattr(SCRIPT, name, no_lake, raising=False)
    target = tmp_path / "sp.json"
    code, printed = _run("static-part", "--out", str(target))
    assert code == 0 and printed == target.read_text(encoding="utf-8")
    content = SCRIPT.read_document(target)
    assert content["kind"] == "static-part" and content["header"]["lake_version"] is None
    assert tuple(sorted(content["sections"]["static part"])) == tuple(sorted(STEP_NAMES))
    if sys.platform != "win32":
        assert target.stat().st_mode & 0o777 == 0o600
    assert _run("static-part") == (0, printed)


def test_a_changed_library_version_is_a_difference_of_each_step(monkeypatch: pytest.MonkeyPatch) -> None:
    before = SCRIPT.document("static-part", SCRIPT.static_sections({}), info={}, version=None)

    def other_lock(dists: object) -> str:
        return "duckdb==9.9.9"

    monkeypatch.setattr(input_key, "library_versions", other_lock)
    after = SCRIPT.document("static-part", SCRIPT.static_sections({}), info={}, version=None)
    variables, steps = SCRIPT.compare(before, after)  # in the order of the labels
    assert steps.label == "static part" and steps.changed == tuple(sorted(STEP_NAMES))
    assert (steps.only_a, steps.only_b) == ((), ())
    assert variables.label == "silly_kicks variables" and variables.equal


def _path_catalog(root: Path, **plant: Any) -> duckdb.DuckDBPyConnection:
    """The path tables of a DuckLake catalog, with one row each: the data path `<root>/lake/data/`, the schema
    `main/`, the table `events/`, and one data file, one delete file and one scheduled file, all relative. `plant`
    replaces the data path, or the `(path, relative)` of a row."""
    rows: dict[str, Any] = {
        "data_path": f"{root.as_posix()}/lake/data/",
        "schema": ("main/", True),
        "table": ("events/", True),
        "data_file": ("a.parquet", True),
        "delete_file": ("d.parquet", True),
        "scheduled": ("s.parquet", True),
    } | plant
    conn = duckdb.connect()
    conn.execute("ATTACH ':memory:' AS __ducklake_metadata_lake")
    conn.execute("USE __ducklake_metadata_lake")
    conn.execute("CREATE TABLE ducklake_metadata (key VARCHAR, value VARCHAR, scope VARCHAR, scope_id BIGINT)")
    conn.execute("INSERT INTO ducklake_metadata VALUES ('data_path', ?, NULL, NULL)", [rows["data_path"]])
    conn.execute("INSERT INTO ducklake_metadata VALUES ('data_path', 'not the lake', 'table', 1)")
    conn.execute(
        "CREATE TABLE ducklake_schema (schema_id BIGINT, begin_snapshot BIGINT, path VARCHAR, path_is_relative BOOLEAN)"
    )
    conn.execute("INSERT INTO ducklake_schema VALUES (0, 0, ?, ?)", list(rows["schema"]))
    conn.execute(
        "CREATE TABLE ducklake_table (table_id BIGINT, schema_id BIGINT, begin_snapshot BIGINT, path VARCHAR, "
        "path_is_relative BOOLEAN)"
    )
    conn.execute("INSERT INTO ducklake_table VALUES (1, 0, 1, ?, ?)", list(rows["table"]))
    for table, row in (("ducklake_data_file", "data_file"), ("ducklake_delete_file", "delete_file")):
        conn.execute(f"CREATE TABLE {table} (table_id BIGINT, path VARCHAR, path_is_relative BOOLEAN)")
        conn.execute(f"INSERT INTO {table} VALUES (1, ?, ?)", list(rows[row]))  # noqa: S608 - a test name
    conn.execute("CREATE TABLE ducklake_files_scheduled_for_deletion (path VARCHAR, path_is_relative BOOLEAN)")
    conn.execute("INSERT INTO ducklake_files_scheduled_for_deletion VALUES (?, ?)", list(rows["scheduled"]))
    conn.execute("USE memory")
    return conn


def test_a_relative_path_resolves_under_its_table_its_schema_and_the_data_path(tmp_path: Path) -> None:
    data = f"{tmp_path.as_posix()}/lake/data/"
    paths = SCRIPT.stored_paths(_path_catalog(tmp_path))
    assert paths == [
        ("data_path", data),
        ("schema", f"{data}main/"),
        ("table", f"{data}main/events/"),
        ("ducklake_data_file", f"{data}main/events/a.parquet"),
        ("ducklake_delete_file", f"{data}main/events/d.parquet"),
        ("ducklake_files_scheduled_for_deletion", f"{data}s.parquet"),
    ]
    assert tuple(what for what, _ in paths) == PATH_KINDS
    assert SCRIPT.outside(str(tmp_path), paths) == []


_FILES = ("ducklake_data_file", "ducklake_delete_file")


@pytest.mark.parametrize(
    ("row", "path", "relative", "kinds"),
    [
        pytest.param("data_file", "{base}/elsewhere/x.parquet", False, _FILES[:1], id="a data file"),
        pytest.param("delete_file", "{base}/elsewhere/x.parquet", False, _FILES[1:], id="a delete file"),
        pytest.param("scheduled", "{base}/elsewhere/x.parquet", False, PATH_KINDS[5:], id="a scheduled file"),
        pytest.param("data_file", "{base}/dep2x/x.parquet", False, _FILES[:1], id="a name that starts like the root"),
        pytest.param("data_file", "../../../../../x.parquet", True, _FILES[:1], id="a relative path that leaves"),
        pytest.param("data_file", "hf://buckets/n/b/x.parquet", False, _FILES[:1], id="a bucket"),
        pytest.param("table", "{base}/elsewhere/t/", False, ("table", *_FILES), id="a table"),
        pytest.param("schema", "{base}/elsewhere/s/", False, ("schema", "table", *_FILES), id="a schema"),
        pytest.param("data_path", "{base}/elsewhere/data/", None, PATH_KINDS, id="the data path"),
    ],
)
def test_a_path_outside_the_folder_is_found(
    tmp_path: Path, row: str, path: str, relative: bool | None, kinds: tuple[str, ...]
) -> None:
    planted = path.format(base=tmp_path.as_posix())
    conn = _path_catalog(tmp_path / "dep2", **{row: planted if relative is None else (planted, relative)})
    (tmp_path / "dep2").mkdir()
    found = SCRIPT.outside(str(tmp_path / "dep2"), SCRIPT.stored_paths(conn))
    assert tuple(what for what, _ in found) == kinds


def test_paths_reads_the_published_version_of_a_lake(lake: LakeKit, tmp_path: Path) -> None:
    code, text = _run("paths", "--root", str(lake.base), env=_env(lake))
    lines = text.splitlines()
    assert code == 0 and not [line for line in lines if line.startswith("outside: ")]
    assert [line.split(": ")[0] for line in lines] == list(PATH_KINDS)
    counts = {what: int(count) for what, count in (line.split(": ") for line in lines)}
    assert counts["data_path"] == 1 and counts["schema"] >= 1 and counts["table"] > 1
    assert counts["ducklake_data_file"] > 1
    code, text = _run("paths", "--root", str(tmp_path), env=_env(lake))
    assert code == 1
    assert "\noutside: data_path " in text and "\noutside: ducklake_data_file " in text
    assert text.splitlines()[: len(PATH_KINDS)] == lines


def _encrypted_kit(kit: LakeKit) -> dict[str, str]:
    """Publish one version with the table `dim_teams` of 5 rows in an encrypted lake; give its environment."""
    env = {ENCRYPTION_KEY_ENV: TEST_KEY}
    cat = WorkingCatalog.open(kit.storage, kit.settings, StubLease(), work_dir=kit.base / "work-enc", env=env)
    try:
        cat.conn.execute("CREATE TABLE lake.main.dim_teams AS SELECT range AS team_key FROM range(5)")
        cat.commit("run_end")
    finally:
        cat.close()
    return _env(kit, **env)


def test_paths_reads_an_encrypted_lake(kit: LakeKit) -> None:
    env = _encrypted_kit(kit)
    assert read_current(kit.storage).encrypted
    code, text = _run("paths", "--root", str(kit.base), env=env)
    assert code == 0, text
    counts = {what: int(count) for what, count in (line.split(": ") for line in text.splitlines())}
    assert counts["ducklake_data_file"] >= 1


def test_a_folder_that_does_not_exist_and_an_empty_lake_are_refused(lake: LakeKit, kit: LakeKit) -> None:
    code, text = _run("paths", "--root", str(lake.base / "no-such-folder"), env=_env(lake))
    assert code == 2 and text.startswith("refused: CompareError: ") and "no-such-folder" in text
    code, text = _run("paths", "--root", str(kit.base), env=_env(kit))
    assert code == 2 and text.startswith("refused: FileNotFoundError: ")


def _a_version_that_changes(lake: LakeKit, monkeypatch: pytest.MonkeyPatch) -> list[CurrentPointer]:
    """Let `read_current` of the script give the version of the lake, then the next one. The list holds the answers
    that are not used yet."""
    real = read_current(lake.storage)
    answers = [real, real.model_copy(update={"seq": real.seq + 1})]

    def changing(storage: object) -> CurrentPointer:
        return answers.pop(0)

    monkeypatch.setattr(SCRIPT, "read_current", changing)
    return answers


def test_a_version_that_changes_during_the_read_is_an_error(lake: LakeKit, monkeypatch: pytest.MonkeyPatch) -> None:
    answers = _a_version_that_changes(lake, monkeypatch)
    seq = answers[0].seq
    code, text = _run("paths", "--root", str(lake.base), env=_env(lake))
    assert code == 2 and "changed during the read" in text
    assert f"{seq} to {seq + 1}" in text
    assert answers == []


def test_the_output_of_a_lake_subcommand_goes_through_the_masking(
    kit: LakeKit, capsys: pytest.CaptureFixture[str]
) -> None:
    """`start_process` puts a stream that masks the secret values in the place of `sys.stdout`. A line that the tool
    writes after that must go through it. The made-up secret value is a part of each path of the lake. (A warning
    of the credentials file names the lake before the masking starts, so only the lines of the tool are read.)"""
    cat = kit.catalog()
    try:
        cat.conn.execute("CREATE TABLE lake.main.dim_teams AS SELECT range AS team_key FROM range(5)")
        kit.commit(cat)
    finally:
        cat.close()
    other = kit.base / "other"
    other.mkdir()
    code = SCRIPT.main(["paths", "--root", str(other)], env=_env(kit, HF_TOKEN=kit.base.name))
    outside = [line for line in capsys.readouterr().out.splitlines() if line.startswith("outside: ")]
    assert code == 1
    assert outside[0].startswith("outside: data_path ") and "***" in outside[0]
    assert not [line for line in outside if kit.base.name in line]


RELATIONS = (
    "dim_competitions",
    "dim_matches",
    "dim_players",
    "dim_seasons",
    "dim_teams",
    "fct_actions",
    "fct_match_params",
    "fct_roster_gk",
    "fct_tracking_ball",
    "fct_tracking_frames",
    "fct_tracking_metrics",
    "tracking_cross_provider",
    "stg__spadl_actions",
    "stg__pitch_control_values",
    "stg__shape_graph_labels",
    "stg__line_breaking_results",
    "stg_idsse__tracking_players",
    "stg_skillcorner__tracking_players",
    "stg_gradientsports__tracking_players",
)
PARTS = tuple(f"part {number}" for number in range(1, 7))
SPADL_STEPS_WITH_A_KEY = {
    "spadl_actions:wyscout",
    "spadl_actions:idsse",
    "spadl_actions:skillcorner",
    "spadl_actions:gradientsports",
}
LATER = NOW + timedelta(hours=1)


@pytest.fixture
def working(lake: LakeKit) -> Iterator[WorkingCatalog]:
    """A working catalog of the fixture lake that is never published: a test changes it, and the lake keeps its
    published version. It reads with one thread, as the tool does: `modal_position` of `fct_tracking_metrics` is an
    `arg_max` with ties, and with four threads two reads of the same rows gave `RCB` and `RB`."""
    cat = lake.catalog(run_id="run-later")
    cat.conn.execute("SET threads = 1")
    try:
        yield cat
    finally:
        cat.close()


@pytest.fixture(scope="module")
def baseline(lake: LakeKit) -> dict[str, dict[str, Any]]:
    """The state of the published version of the fixture lake, read one time for the tests that change one thing
    and then read the state again."""
    cat = lake.catalog(run_id="baseline")
    try:
        cat.conn.execute("SET threads = 1")
        return SCRIPT.state_sections(cat.conn)
    finally:
        cat.close()


def _run_row(run_id: str, started_at: datetime, status: str = "ok") -> RunRow:
    """The `ops_runs` row of a run that wrote no match; its status is `ok` when none is named."""
    return RunRow(
        run_id=run_id,
        trigger="cli",
        status=status,
        reason=None,
        started_at=started_at,
        ended_at=started_at,
        added=0,
        changed=0,
        unchanged=0,
        failed=0,
        skipped=0,
        excluded=0,
    )


@pytest.fixture
def linked(working: WorkingCatalog) -> WorkingCatalog:
    """`working` after the resolution of the later run `run-later`, one hour after the start of the run of the lake,
    with one hand decision: the IDSSE match and the StatsBomb match are one match. The canonical key of the IDSSE
    match is then the StatsBomb key, so the later run has a pointer move and no visit record."""
    decision = MustLink(
        entity="match",
        a=RecordRef(provider="idsse", native_id="J03WPY"),
        b=RecordRef(provider="statsbomb", native_id="9100001"),
        decided_by="tester",
        decided_at=LATER,
        reason="one match",
    )
    resolve_all(
        working.conn,
        decisions=DecisionSet(must_links=[decision], cannot_links=[], accept_requests=[], undo_requests=[]),
        bands=dict.fromkeys(ENTITIES),
        settings=load_defaults("laptop"),
        run_id="run-later",
        now=lambda: LATER,
    )
    write_run(working.conn, _run_row("run-later", LATER))
    return working


def _differences(a: dict[str, dict[str, Any]], b: dict[str, dict[str, Any]]) -> dict[str, list[str]]:
    """The label of each section that differs, with the record ids that differ."""
    results = SCRIPT.compare(_doc("state", a), _doc("state", b))
    return {
        result.label: sorted([*result.changed, *result.only_a, *result.only_b])
        for result in results
        if not result.equal
    }


def _one(conn: duckdb.DuckDBPyConnection, sql: str, *params: Any) -> Any:
    """The one value of a query, which is not null."""
    found = conn.execute(sql, list(params)).fetchone()
    assert found is not None and found[0] is not None, sql
    return found[0]


def test_the_relations_are_the_dbt_models_without_the_two_run_views() -> None:
    assert SCRIPT.dbt_relations() == tuple(sorted(RELATIONS))
    assert SCRIPT.RUN_VIEWS == ("fct_workflow_matches", "fct_workflow_runs")


def test_each_part_has_records_and_a_second_read_is_equal(
    baseline: dict[str, dict[str, Any]], working: WorkingCatalog
) -> None:
    assert tuple(baseline) == PARTS
    assert all(baseline[part] for part in PARTS)
    assert _differences(baseline, SCRIPT.state_sections(working.conn)) == {}
    assert set(baseline["part 5"]) == set(RELATIONS)


def test_the_read_hashes_and_the_static_part_give_each_stored_key(baseline: dict[str, dict[str, Any]]) -> None:
    """The stored key of a match is the key that its step computes: the hashes of the reads of the step, in their
    order, and the static part. So part 1 and `static-part` together hold each input of part 2."""
    reads = SCRIPT.step_reads()
    assert tuple(reads) == STEP_NAMES
    modules = {name: listed for step in REGISTERED_COMPUTE_STEPS for name, listed in step.code_modules.items()}
    hashes: dict[tuple[str, str], dict[str, str]] = {}
    for record, value in baseline["part 1"].items():
        step, _provider, match, read = record.split("|")
        hashes.setdefault((step, match), {})[read] = value
    steps: set[str] = set()
    for record, keys in baseline["part 2"].items():
        step, match = record.split("|")
        pairs = [(read.name, hashes[step, match][read.name]) for read in reads[step]]
        assert keys == [combine_key(pairs, static_part(modules[step]))], record
        steps.add(step)
    assert steps == {*SPADL_STEPS_WITH_A_KEY, "pitch_control", "shape_graphs", "line_breaking"}


def test_the_columns_of_a_run_change_no_content_part(
    baseline: dict[str, dict[str, Any]], working: WorkingCatalog
) -> None:
    conn = working.conn
    later = "+ INTERVAL 1 HOUR"
    conn.execute(
        f"UPDATE lake.main.spadl_actions SET _run_id = 'other', _ingested_at = _ingested_at {later}, "  # noqa: S608 - a test text
        "_source_hash = 'other'"
    )
    conn.execute(f"UPDATE lake.main.idsse_events SET _run_id = 'other', _ingested_at = _ingested_at {later}")  # noqa: S608 - a test text
    conn.execute(f"UPDATE lake.main.ops_canonical_pointers SET run_id = 'other', updated_at = updated_at {later}")  # noqa: S608 - a test text
    conn.execute(f"UPDATE lake.main.ops_review_queue SET run_id = 'other', queued_at = queued_at {later}")  # noqa: S608 - a test text
    found = _differences(baseline, SCRIPT.state_sections(conn))
    assert set(found) == {"part 1", "part 2"}
    assert {record.split("|")[0] for record in found["part 1"]} == {"spadl_actions:idsse"}
    assert {record.split("|")[0] for record in found["part 2"]} == SPADL_STEPS_WITH_A_KEY


def _wyscout_match(conn: duckdb.DuckDBPyConnection) -> int:
    return int(_one(conn, "SELECT match_key FROM lake.main.ops_matches WHERE provider = 'wyscout'"))


def test_a_changed_output_value_is_a_difference_of_part_4(
    baseline: dict[str, dict[str, Any]], working: WorkingCatalog
) -> None:
    conn = working.conn
    match = _wyscout_match(conn)
    conn.execute("UPDATE lake.main.spadl_actions SET start_x = start_x + 1 WHERE match_key = ?", [match])
    found = _differences(baseline, SCRIPT.state_sections(conn))
    assert found == {"part 4": [f"spadl_actions|{match}"], "part 5": ["fct_actions", "stg__spadl_actions"]}


def test_a_changed_bronze_value_is_a_difference_of_part_3(
    baseline: dict[str, dict[str, Any]], working: WorkingCatalog
) -> None:
    conn = working.conn
    match = _wyscout_match(conn)
    conn.execute(
        "UPDATE lake.main.wyscout_events SET event_sec = event_sec + 1 "
        "WHERE id = (SELECT min(id) FROM lake.main.wyscout_events)"
    )
    found = _differences(baseline, SCRIPT.state_sections(conn))
    assert set(found) == {"part 1", "part 3"}  # the events are a read of the SPADL step of the provider
    assert found["part 3"] == [f"wyscout_events|{match}"]
    assert {record.split("|")[0] for record in found["part 1"]} == {"spadl_actions:wyscout"}


def test_a_lost_dimension_row_is_a_difference_of_part_5(
    baseline: dict[str, dict[str, Any]], working: WorkingCatalog
) -> None:
    conn = working.conn
    conn.execute("DELETE FROM lake.main.dim_teams WHERE team_key = (SELECT min(team_key) FROM lake.main.dim_teams)")
    after = SCRIPT.state_sections(conn)
    assert _differences(baseline, after) == {"part 5": ["dim_teams"]}
    assert after["part 5"]["dim_teams"]["rows"] == baseline["part 5"]["dim_teams"]["rows"] - 1


_PAIR = {
    "provider_a": "statsbomb",
    "native_id_a": "t-1",
    "key_a": 1,
    "provider_b": "wyscout",
    "native_id_b": "t-2",
    "key_b": 2,
    "layer": 2,
    "method": "name",
    "run_id": "run-later",
}
_QUEUE_ROW = {
    **_PAIR,
    "item_id": "item-1",
    "entity": "team",
    "score": 80.0,
    "runner_up": 40.0,
    "recommended": True,
    "held": False,
    "reason": "below the automatic band",
    "queued_at": LATER,
}
_LINK_ROW = {
    **_PAIR,
    "confidence": 95.0,
    "accepted_by": "recommended",
    "batch_id": "batch-1",
    "decided_by": None,
    "linked_at": LATER,
}


@pytest.mark.parametrize(
    ("table", "column"),
    [("ops_review_queue", "score"), ("ops_review_queue", "runner_up"), ("gold_team_links", "confidence")],
)
def test_a_changed_score_is_a_difference_of_part_6(working: WorkingCatalog, table: str, column: str) -> None:
    conn = working.conn
    insert(conn, "ops_review_queue", [_QUEUE_ROW])
    insert(conn, "gold_team_links", [_LINK_ROW])
    before = SCRIPT.state_sections(conn)
    conn.execute(f"UPDATE lake.main.{table} SET {column} = {column} + 0.25 WHERE native_id_a = 't-1'")  # noqa: S608 - test names
    record = f"{table}|team|statsbomb:t-1|wyscout:t-2"
    assert _differences(before, SCRIPT.state_sections(conn)) == {"part 6": [record]}
    assert not {"run_id", "queued_at", "linked_at", "batch_id"} & set(before["part 6"][record])


def test_a_lake_without_a_dbt_relation_is_refused(kit: LakeKit) -> None:
    with kit.working("run-1") as cat, pytest.raises(SCRIPT.CompareError, match="dim_teams"):
        SCRIPT.state_sections(cat.conn)


def test_two_state_files_of_one_lake_are_equal(lake: LakeKit, tmp_path: Path) -> None:
    shown = ""
    for name in ("a.json", "b.json"):
        code, shown = _run("state", "--out", str(tmp_path / name), env=_env(lake))
        assert code == 0, shown
    code, text = _run("diff", str(tmp_path / "a.json"), str(tmp_path / "b.json"))
    assert code == 0 and text.count(": equal (") == len(PARTS)
    content = SCRIPT.read_document(tmp_path / "a.json")
    current = read_current(lake.storage)
    assert content["kind"] == "state"
    assert content["header"]["lake_version"] == {"seq": current.seq, "sha256": current.sha256}
    files = content["info"]["data_files"]
    dimensions = {name for name in RELATIONS if name.startswith("dim_")}
    assert set(files) == set(RELATIONS)
    assert {name for name, count in files.items() if count is not None} == dimensions  # a view has no data file
    rows = {name: content["sections"]["part 5"][name]["rows"] for name in dimensions}
    assert shown.splitlines() == [f"{name}: {rows[name]} rows, {files[name]} data files" for name in sorted(dimensions)]


def test_the_data_files_of_a_table_are_counted(kit: LakeKit) -> None:
    env = {ENCRYPTION_KEY_ENV: TEST_KEY}
    cat = WorkingCatalog.open(kit.storage, kit.settings, StubLease(), work_dir=kit.base / "work-enc", env=env)
    try:
        cat.conn.execute("CREATE TABLE lake.main.dim_teams AS SELECT range AS team_key FROM range(5)")
        cat.conn.execute("INSERT INTO lake.main.dim_teams VALUES (5)")
        cat.conn.execute("CREATE VIEW lake.main.fct_actions AS SELECT * FROM lake.main.dim_teams")
        counts = SCRIPT.data_file_counts(cat.conn, ["dim_teams", "fct_actions"])
    finally:
        cat.close()
    assert counts == {"dim_teams": 2, "fct_actions": None}


def test_a_state_of_two_versions_leaves_no_file(lake: LakeKit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    answers = _a_version_that_changes(lake, monkeypatch)
    code, text = _run("state", "--out", str(tmp_path / "state.json"), env=_env(lake))
    assert code == 2 and "changed during the read" in text
    assert answers == [] and not (tmp_path / "state.json").exists()


# --- the checks of one run (CT-6) -----------------------------------------------------------------------------------

MODELS = (*RELATIONS, "fct_workflow_matches", "fct_workflow_runs")
HOUR = 3600.0  # `run-b` starts one hour after `run-a`: the `at` of a visit is in seconds after T0
GROUP = "pitch_control+shape_graphs"  # the column `step` of a visit of a step group


def _log(run: str, states: Mapping[str, Sequence[str]] | None = None) -> list[str]:
    """The output that a run printed: a line that is no JSON, the lines of the dbt models, and the last line with
    the run id. A model has one line with the state `ok`, or one line for each state that `states` gives for it."""
    chosen: Mapping[str, Sequence[str]] = {} if states is None else states
    lines = ["Running with dbt=1.11.1", "[1, 2]"]
    for model in sorted(MODELS):
        lines += [
            json.dumps({"level": "INFO", "msg": "lakehouse.dbt.model", "model": model, "state": state})
            for state in chosen.get(model, ("ok",))
        ]
    return [*lines, json.dumps({"command": "run", "status": "ok", "run_id": run})]


def _runs(cat: WorkingCatalog, visits: Iterable[Mapping[str, Any]], errors: Sequence[ErrorRow] = ()) -> None:
    """The `ops_runs` rows of `run-a` (T0) and `run-b` (T0 + 1 h), the visits, and the errors of `run-b`."""
    write_run(cat.conn, _run_row("run-a", T0))
    write_run(cat.conn, _run_row("run-b", T0 + timedelta(hours=1)))
    seed(cat.conn, visits=visits)
    write_errors(cat.conn, "run-b", errors)


def _error(kind: str, severity: Any, message: str) -> ErrorRow:
    return ErrorRow(
        module_run_id=None,
        module_id=None,
        native_match_id=None,
        kind=kind,
        severity=severity,
        message=message,
        recorded_at=T0 + timedelta(hours=1),
    )


def test_run_check_gives_the_visits_the_models_and_the_errors(kit: LakeKit) -> None:
    visits = [
        visit("run-a", "pitch_control", 1, "written", step=GROUP),
        visit("run-a", "shape_graphs", 1, "empty", step=GROUP),
        visit("run-b", "shape_graphs", 1, "empty", at=HOUR, step=GROUP),
        visit("run-b", "pitch_control", 1, "done", at=HOUR + 1, step=GROUP),
    ]
    with kit.working("seed") as cat:
        _runs(cat, visits, [_error("compute_deferred", "warning", "1 match")])
        lines = SCRIPT.run_check(cat.conn, "run-b", _log("run-b", {"fct_actions": ("ok", "ok")}))
    assert lines[:3] == ["run run-b; the run before: run-a", "visit 1 pitch_control done", "visit 1 shape_graphs empty"]
    models = [line for line in lines if line.startswith("model ")]
    assert models == [f"model {name} {'ok, ok' if name == 'fct_actions' else 'ok'}" for name in sorted(MODELS)]
    assert lines[3 + len(MODELS)] == "error warning compute_deferred: 1 match"
    assert lines[-3:] == [
        "no compute: yes (0 of 2 visits against it)",
        "models built: yes (21 of 21)",
        "dbt failed: no",
    ]
    assert len(lines) == 3 + len(MODELS) + 1 + 3


@pytest.mark.parametrize("outcome", ["written", "failed", "abandoned", "empty"])
def test_a_visit_that_is_not_settled_is_against_no_compute(kit: LakeKit, outcome: str) -> None:
    visits = [
        visit("run-a", "pitch_control", 1, "written"),
        # an `empty` of another card and one of another match in the run before settle nothing for this visit
        visit("run-a", "shape_graphs", 1, "empty"),
        visit("run-a", "pitch_control", 2, "empty"),
        visit("run-b", "pitch_control", 1, outcome, at=HOUR),
    ]
    with kit.working("seed") as cat:
        _runs(cat, visits)
        lines = SCRIPT.run_check(cat.conn, "run-b", _log("run-b"))
    assert lines[1] == f'visit 1 pitch_control {outcome} (against "no compute")'
    assert lines[-3] == "no compute: no (1 of 1 visits against it)"


def test_a_run_with_no_visit_does_not_show_no_compute(kit: LakeKit) -> None:
    with kit.working("seed") as cat:
        _runs(cat, [visit("run-a", "pitch_control", 1, "done")])
        lines = SCRIPT.run_check(cat.conn, "run-b", _log("run-b"))
        first = SCRIPT.run_check(cat.conn, "run-a", _log("run-a"))
        assert SCRIPT.newest_run(cat.conn, before=T0) is None
        assert SCRIPT.newest_run(cat.conn, before=T0 + timedelta(seconds=1)) == "run-a"
    assert lines[0] == "run run-b; the run before: run-a"
    assert not [line for line in lines if line.startswith("visit ")]
    assert lines[-3] == "no compute: no (the run recorded no visit)"
    assert first[0] == "run run-a; the run before: none"
    assert first[-3] == "no compute: yes (0 of 1 visits against it)"


@pytest.mark.parametrize(
    ("states", "line"),
    [
        (("ok", "failed"), "model dim_teams ok, failed"),
        (("skipped",), "model dim_teams skipped"),
        ((), "model dim_teams no line"),
    ],
)
def test_a_model_is_built_when_each_of_its_lines_is_ok(kit: LakeKit, states: tuple[str, ...], line: str) -> None:
    with kit.working("seed") as cat:
        _runs(cat, [visit("run-b", "pitch_control", 1, "done", at=HOUR)])
        lines = SCRIPT.run_check(cat.conn, "run-b", _log("run-b", {"dim_teams": states}))
    assert line in lines
    assert lines[-2] == "models built: no (20 of 21)"


def test_a_failed_dbt_build_is_shown(kit: LakeKit) -> None:
    with kit.working("seed") as cat:
        _runs(
            cat,
            [visit("run-b", "pitch_control", 1, "done", at=HOUR)],
            [_error("dbt_failed", "error", "dbt build failed: x")],
        )
        lines = SCRIPT.run_check(cat.conn, "run-b", _log("run-b"))
    assert "error error dbt_failed: dbt build failed: x" in lines
    assert lines[-1] == "dbt failed: yes"


def test_a_run_that_the_lake_lacks_and_the_log_of_another_run_are_refused(kit: LakeKit) -> None:
    with kit.working("seed") as cat:
        _runs(cat, [visit("run-b", "pitch_control", 1, "done", at=HOUR)])
        with pytest.raises(SCRIPT.CompareError, match="run-z"):
            SCRIPT.run_check(cat.conn, "run-z", _log("run-z"))
        with pytest.raises(SCRIPT.CompareError, match="log"):
            SCRIPT.run_check(cat.conn, "run-b", _log("run-a"))


def test_run_check_reads_the_published_version(kit: LakeKit, tmp_path: Path) -> None:
    cat = kit.catalog(run_id="seed")
    try:
        _runs(cat, [visit("run-b", "pitch_control", 1, "done", at=HOUR)])
        kit.commit(cat)
    finally:
        cat.close()
    log = tmp_path / "run-b.log"
    log.write_text("".join(f"{line}\n" for line in _log("run-b")), encoding="utf-8")
    code, text = _run("run-check", "--run", "run-b", "--log", str(log), env=_env(kit))
    assert code == 0, text
    assert text.splitlines()[0] == "run run-b; the run before: none"
    assert text.splitlines()[-3] == "no compute: yes (0 of 1 visits against it)"


# --- the candidates of the resolution (CT-7) ------------------------------------------------------------------------

COUNT_NAMES = (
    "ops_resolution_bands",
    "gold_competition_links",
    "gold_team_links",
    "gold_player_links",
    "gold_match_links",
    "ops_review_queue",
    "hand_decisions",
)
PAIR_VALUES = {"score", "layer", "method", "runner_up"}


def _teams() -> duckdb.DuckDBPyConnection:
    """An in-memory lake with Germany and Mexico in statsbomb (1, 2) and in wyscout (10, 20)."""
    conn = memory_lake()
    statsbomb_teams(conn, [(1, "Germany"), (2, "Mexico")])
    wyscout_teams(conn, [(10, "Germany"), (20, "Mexico")])
    return conn


def _link(conn: duckdb.DuckDBPyConnection) -> None:
    """One stored team link: statsbomb 1 to wyscout 10."""
    a, b = team("statsbomb", "1"), team("wyscout", "10")
    row = {**_LINK_ROW, "native_id_a": "1", "key_a": team_key_of(a), "native_id_b": "10", "key_b": team_key_of(b)}
    insert(conn, "gold_team_links", [row])


def test_a_candidate_is_written_with_its_ids_and_its_numbers() -> None:
    conn = _teams()
    sections = SCRIPT.candidate_sections(conn)
    assert tuple(sections) == ENTITIES
    assert sections["team"] == {
        f"{found.a.provider}:{found.a.native_id}|{found.b.provider}:{found.b.native_id}": {
            "score": found.score,
            "layer": found.layer,
            "method": found.method,
            "runner_up": found.runner_up,
        }
        for found in team_candidates(load_records(conn, "team"))
    }
    assert set(sections["team"]) == {"statsbomb:1|wyscout:10", "statsbomb:2|wyscout:20"}
    germany = sections["team"]["statsbomb:1|wyscout:10"]
    assert (germany["score"], germany["layer"], germany["method"]) == (100.0, 1, "team_name_rapidfuzz")
    assert isinstance(germany["runner_up"], float) and 0.0 < germany["runner_up"] < 100.0
    assert [sections[entity] for entity in ("competition", "player", "match")] == [{}, {}, {}]


def test_the_match_candidates_get_the_clusters_of_the_stored_team_links(monkeypatch: pytest.MonkeyPatch) -> None:
    conn = _teams()
    _link(conn)
    given: list[Mapping[RecordRef, RecordRef]] = []

    def spy(records: Mapping[str, Sequence[Any]], team_clusters: Mapping[RecordRef, RecordRef]) -> list[Any]:
        given.append(team_clusters)
        return []

    monkeypatch.setattr(SCRIPT, "match_candidates", spy)
    SCRIPT.candidate_sections(conn)
    [clusters] = given
    assert clusters == SCRIPT.stored_team_clusters(conn, load_records(conn, "team"))
    assert len(clusters) == 4
    assert clusters[team("statsbomb", "1")] == clusters[team("wyscout", "10")]
    # the two Mexico records have a candidate and no stored link, so they stay apart
    assert clusters[team("statsbomb", "2")] != clusters[team("wyscout", "20")]


def test_the_counts_say_what_a_difference_could_change(kit: LakeKit) -> None:
    conn = memory_lake()
    assert SCRIPT.decision_counts(conn, kit.storage) == dict.fromkeys(COUNT_NAMES, 0)
    band = {
        "entity": "team",
        "auto_link_min": 95.0,
        "reject_max": 60.0,
        "margin": 5.0,
        "truthset_rows": 10,
        "measured_by": "tester",
        "measured_at": LATER,
    }
    insert(conn, "ops_resolution_bands", [band])
    _link(conn)
    store = DecisionStore(kit.storage)
    for kind, a, b in ((MustLink, "1", "10"), (CannotLink, "2", "20")):
        store.add(
            kind(
                entity="team",
                a=team("statsbomb", a),
                b=team("wyscout", b),
                decided_by="tester",
                decided_at=LATER,
                reason="a test decision",
            )
        )
    counts = SCRIPT.decision_counts(conn, kit.storage)
    assert tuple(counts) == COUNT_NAMES
    changed = {"ops_resolution_bands": 1, "gold_team_links": 1, "hand_decisions": 2}
    assert counts == {**dict.fromkeys(COUNT_NAMES, 0), **changed}


def test_the_candidates_file_holds_no_name(kit: LakeKit, tmp_path: Path) -> None:
    cat = kit.catalog(run_id="seed")
    try:
        statsbomb_teams(cat.conn, [(1, "Testovia Wanderers"), (2, "Fabelburg Athletic")])
        wyscout_teams(cat.conn, [(10, "Testovia Wanderers"), (20, "Fabelburg Athletic")])
        kit.commit(cat)
    finally:
        cat.close()
    file = tmp_path / "candidates.json"
    code, text = _run("candidates", "--out", str(file), env=_env(kit))
    assert code == 0, text
    content = file.read_text(encoding="utf-8")
    written = json.loads(content)
    assert set(written["sections"]["team"]) == {"statsbomb:1|wyscout:10", "statsbomb:2|wyscout:20"}
    assert written["info"]["counts"] == dict.fromkeys(COUNT_NAMES, 0)
    assert text.splitlines() == [
        "competition: 0 candidates",
        "team: 2 candidates",
        "player: 0 candidates",
        "match: 0 candidates",
        *(f"{name}: 0" for name in COUNT_NAMES),
    ]
    for name in ("Testovia", "Wanderers", "Fabelburg", "Athletic"):
        assert name not in content and name not in text


def test_two_candidates_files_of_one_lake_are_equal_and_hold_four_values_for_a_pair(
    lake: LakeKit, tmp_path: Path
) -> None:
    files = [tmp_path / "a.json", tmp_path / "b.json"]
    for file in files:
        code, text = _run("candidates", "--out", str(file), env=_env(lake))
        assert code == 0, text
    code, text = _run("diff", str(files[0]), str(files[1]))
    assert code == 0, text
    content = SCRIPT.read_document(files[0])
    assert content["kind"] == "candidates" and set(content["sections"]) == set(ENTITIES)
    values = [value for section in content["sections"].values() for value in section.values()]
    assert values and all(set(value) == PAIR_VALUES for value in values)


# --- the backlog, and the reasons of the computed matches (CT-9) ----------------------------------------------------

INVENTED = 77  # a match key that no table of the fixture lake holds
THREE_CARDS = ("pitch_control", "shape_graphs", "line_breaking")
NO_MARK = "only by backlog kind 2, 3 or 4: 0"
VERDICT = "each computed match has a reason: "


def first(card: str, match_key: int, outcome: str = "written") -> dict[str, Any]:
    """A visit of `run-a`, at T0."""
    return visit("run-a", card, match_key, outcome)


def second(card: str, match_key: int, outcome: str = "written") -> dict[str, Any]:
    """A visit of `run-b`, one hour later."""
    return visit("run-b", card, match_key, outcome, at=HOUR)


def _at(run: str, card: str, match_key: int, outcome: str, when: datetime) -> dict[str, Any]:
    """A visit with its own time: the runs of the fixture lake are of NOW and LATER, and not of T0."""
    return {**visit(run, card, match_key, outcome), "started_at": when}


def _backlog(records: Mapping[str, str] | None = None, newest: datetime = T0) -> dict[str, Any]:
    """A backlog document with `newest_visit` = T0, or the time that `newest` gives."""
    return SCRIPT.document(
        "backlog",
        {"backlog": dict(records or {})},
        info={"newest_visit": newest.isoformat()},
        version=SCRIPT.LakeVersion(seq=1, sha256="ab"),
    )


def _lines(conn: duckdb.DuckDBPyConnection, records: Mapping[str, str] | None = None) -> list[str]:
    """The lines of `computed` for `run-b` without the first one."""
    return SCRIPT.computed_lines(conn, "run-b", _backlog(records))[1:]


def _computed(
    conn: duckdb.DuckDBPyConnection, *visits: Mapping[str, Any], records: Mapping[str, str] | None = None
) -> list[str]:
    """Write the `ops_runs` row of `run-b` and the visits; give the lines without the first one."""
    write_run(conn, _run_row("run-b", T0 + timedelta(hours=1)))
    seed(conn, visits=visits)
    return _lines(conn, records)


def _step(conn: duckdb.DuckDBPyConnection, match_key: int, outcome: Any, run: str = "run-b") -> None:
    """One `ops_match_steps` row: the outcome of the ingest of one match in one run."""
    step = MatchStep(
        step_id=f"{run}.{match_key}.{outcome}",
        run_id=run,
        module_run_id=f"{run}.module",
        module_id="a_module",
        match_key=match_key,
        native_match_id=str(match_key),
        outcome=outcome,
        visibility="public",
        recorded_at=T0,
    )
    write_steps(conn, [step])


def _move(
    conn: duckdb.DuckDBPyConnection, entity: str, record_key: int, run: str = "run-b", old: int | None = None
) -> None:
    """One `ops_pointer_moves` row to the canonical key 1. Its old canonical key is `old`, or the record key."""
    row = {
        "entity": entity,
        "provider": "idsse",
        "native_id": "a-record",
        "record_key": record_key,
        "old_canonical_key": record_key if old is None else old,
        "new_canonical_key": 1,
        "reason": "a test move",
        "run_id": run,
        "moved_at": T0 + timedelta(hours=1),
    }
    insert(conn, "ops_pointer_moves", [row])


def _match_of(conn: duckdb.DuckDBPyConnection, provider: str) -> int:
    return int(_one(conn, "SELECT match_key FROM lake.main.ops_matches WHERE provider = ?", provider))


def _idsse(conn: duckdb.DuckDBPyConnection) -> int:
    """The match key of the IDSSE match."""
    return _match_of(conn, "idsse")


def _run_0(conn: duckdb.DuckDBPyConnection) -> str:
    """The id of the run of the fixture lake, which started at NOW."""
    return str(_one(conn, "SELECT run_id FROM lake.main.ops_runs WHERE started_at = ?", NOW))


def _records(conn: duckdb.DuckDBPyConnection) -> dict[str, str]:
    return SCRIPT.read_backlog(conn).records


def test_the_backlog_holds_each_pair_that_is_not_settled(kit: LakeKit) -> None:
    visits = [
        first("pitch_control", 1),
        second("pitch_control", 1, "done"),
        first("pitch_control", 2, "failed"),
        second("pitch_control", 2),
        first("pitch_control", 3),
        second("pitch_control", 3, "failed"),
        second("shape_graphs", 1, "empty"),
        first("shape_graphs", 2),
        second("shape_graphs", 3, "abandoned"),
    ]
    with kit.working("seed") as cat:
        empty = SCRIPT.read_backlog(cat.conn)
        _runs(cat, visits)
        backlog = SCRIPT.read_backlog(cat.conn)
    assert (empty.records, empty.all_pairs, empty.stale, empty.newest_visit) == ({}, 0, 0, None)
    assert backlog.records == {
        "pitch_control|3": "failed",
        "shape_graphs|1": "empty",
        "shape_graphs|2": "not reached",
        "shape_graphs|3": "abandoned",
    }
    assert backlog.all_pairs == 6
    assert backlog.newest_visit == T0 + timedelta(hours=1)
    states = ("empty", "failed", "abandoned", "not reached", "no visit", "follows spadl_actions:idsse")
    assert [SCRIPT.kind_of(state) for state in states] == [1, 1, 1, 2, 3, 4]
    assert dict(SCRIPT.KIND_NAMES) == {1: "not settled", 2: "not reached", 3: "no visit", 4: "follows SPADL"}
    with pytest.raises(SCRIPT.CompareError, match="queued"):
        SCRIPT.kind_of("queued")


def test_a_later_run_with_no_visit_puts_a_settled_pair_in_the_backlog(linked: WorkingCatalog) -> None:
    conn = linked.conn
    c, run_0 = _match_of(conn, "statsbomb"), _run_0(conn)
    pitch, shape = f"pitch_control|{c}", f"shape_graphs|{c}"
    assert read_table(conn, "ops_card_matches") == []
    assert {row["run_id"] for row in read_table(conn, "ops_runs")} == {run_0, "run-later"}
    seed(conn, visits=[_at(run_0, "pitch_control", c, "done", NOW), _at(run_0, "shape_graphs", c, "written", NOW)])
    records = _records(conn)
    assert (records[pitch], records[shape]) == ("not reached", "not reached")
    seed(conn, visits=[_at("run-later", "pitch_control", c, "done", LATER)])
    records = _records(conn)
    assert pitch not in records and records[shape] == "not reached"
    # a killed run has visits and no row in `ops_runs`
    seed(conn, visits=[_at("run-killed", "pitch_control", INVENTED, "done", LATER + timedelta(hours=1))])
    assert _records(conn)[pitch] == "not reached"


def test_a_skipped_later_run_does_not_put_a_settled_pair_in_the_backlog(linked: WorkingCatalog) -> None:
    conn = linked.conn
    c = _match_of(conn, "statsbomb")
    seed(conn, visits=[_at("run-later", "pitch_control", c, "done", LATER)])
    write_run(conn, _run_row("run-skip", LATER + timedelta(hours=1), status="skipped"))
    assert f"pitch_control|{c}" not in _records(conn)
    write_run(conn, _run_row("run-d", LATER + timedelta(hours=2)))
    assert _records(conn)[f"pitch_control|{c}"] == "not reached"


def test_the_backlog_counts_the_kind_2_pairs_that_no_step_would_visit(linked: WorkingCatalog) -> None:
    conn = linked.conn
    c, run_0 = _match_of(conn, "statsbomb"), _run_0(conn)
    seed(
        conn,
        visits=[_at(run_0, "pitch_control", c, "done", NOW), _at(run_0, "pitch_control", INVENTED, "done", NOW)],
    )
    backlog = SCRIPT.read_backlog(conn)
    assert backlog.records[f"pitch_control|{c}"] == backlog.records[f"pitch_control|{INVENTED}"] == "not reached"
    assert backlog.stale == 1
    assert SCRIPT.backlog_lines(backlog)[5] == "kind 2 that no step would visit now: 1"


def test_the_backlog_holds_a_match_that_no_run_visited(working: WorkingCatalog) -> None:
    conn = working.conn
    assert read_table(conn, "ops_card_matches") == []  # the run of the fixture lake got no card-row buffer
    backlog = SCRIPT.read_backlog(conn)
    assert {record.rsplit("|", 1)[0] for record in backlog.records} == set(STEP_NAMES)
    assert set(backlog.records.values()) == {"no visit"}
    # 5 SPADL cards, 2 tracking cards of 3 tracking matches, and `line_breaking` of the same 3
    assert (len(backlog.records), backlog.all_pairs, backlog.stale) == (14, 14, 0)
    params = int(_one(conn, "SELECT count(*) FROM lake.main.fct_match_params"))
    conn.execute(
        "INSERT INTO lake.main.idsse_match_information "
        "SELECT * REPLACE (CAST(? AS BIGINT) AS match_key) FROM lake.main.idsse_match_information",
        [INVENTED],
    )
    # a row of `fct_match_params` with no tracking row and no action: no step would visit it
    assert int(_one(conn, "SELECT count(*) FROM lake.main.fct_match_params")) == params + 1
    assert _records(conn) == backlog.records


def test_the_backlog_names_the_line_breaking_that_follows_a_pending_spadl(working: WorkingCatalog) -> None:
    conn = working.conn
    i = _idsse(conn)
    conn.execute("DELETE FROM lake.main.spadl_actions WHERE match_key = ?", [i])
    records = _records(conn)
    assert records[f"spadl_actions:idsse|{i}"] == "no visit"
    assert records[f"line_breaking|{i}"] == "follows spadl_actions:idsse"
    seed(conn, visits=[second("spadl_actions:idsse", i, "empty")])
    records = _records(conn)
    assert records[f"spadl_actions:idsse|{i}"] == "empty"
    assert f"line_breaking|{i}" not in records


def test_the_backlog_joins_the_two_match_keys_of_a_linked_match(linked: WorkingCatalog) -> None:
    conn = linked.conn
    i, c = _idsse(conn), _match_of(conn, "statsbomb")
    assert i != c
    moves = [
        (row["entity"], row["run_id"], row["record_key"], row["new_canonical_key"])
        for row in read_rows(conn, "ops_pointer_moves")
    ]
    assert moves == [("match", "run-later", i, c)]
    assert match_record_keys(conn, c) == tuple(sorted((i, c)))
    seed(conn, visits=[_at("run-later", "spadl_actions:statsbomb", c, "empty", LATER)])
    records = _records(conn)
    assert records[f"spadl_actions:idsse|{i}"] == "no visit"
    assert records[f"line_breaking|{c}"] == "follows spadl_actions:idsse"
    assert f"line_breaking|{i}" not in records
    seed(conn, visits=[_at("run-later", "spadl_actions:idsse", i, "empty", LATER)])
    assert f"line_breaking|{c}" not in _records(conn)


def test_the_backlog_counts_each_kind_and_all_pairs(linked: WorkingCatalog) -> None:
    conn = linked.conn
    c, run_0 = _match_of(conn, "statsbomb"), _run_0(conn)
    later = LATER + timedelta(hours=1)
    write_run(conn, _run_row("run-c", later))
    visits = [
        _at(run_0, "spadl_actions:statsbomb", c, "empty", NOW),
        _at(run_0, "pitch_control", c, "done", NOW),
        _at("run-c", "shape_graphs", c, "done", later),
    ]
    seed(conn, visits=visits)
    assert SCRIPT.backlog_lines(SCRIPT.read_backlog(conn)) == [
        "kind 1 (not settled): 1",
        "kind 2 (not reached): 1",
        "kind 3 (no visit): 10",
        "kind 4 (follows SPADL): 1",
        "all pairs: 14 (13 in the backlog)",
        "kind 2 that no step would visit now: 0",
        "line_breaking follows spadl_actions:idsse: 1",
        "line_breaking no visit: 2",
        "pitch_control no visit: 2",
        "pitch_control not reached: 1",
        "shape_graphs no visit: 2",
        "spadl_actions:gradientsports no visit: 1",
        "spadl_actions:idsse no visit: 1",
        "spadl_actions:skillcorner no visit: 1",
        "spadl_actions:statsbomb empty: 1",
        "spadl_actions:wyscout no visit: 1",
    ]


def test_backlog_refuses_while_a_failure_record_waits(kit: LakeKit, tmp_path: Path) -> None:
    cat = kit.catalog(run_id="seed")
    try:
        write_run(cat.conn, _run_row("run-a", T0))
        kit.commit(cat)
    finally:
        cat.close()
    for run in ("run-y", "run-x"):
        record = FailureRecord(
            run_id=run, trigger="cli", started_at=T0, ended_at=T0, stage=None, error_type="ValueError", error="x"
        )
        write_failure_record(kit.storage, record)
    file = tmp_path / "backlog.json"
    code, text = _run("backlog", "--out", str(file), env=_env(kit))
    refusal = "refused: CompareError: a failed run waits for the next run to record it in ops_runs: run-x, run-y\n"
    assert (code, text) == (2, refusal)
    assert not file.exists()
    for run in ("run-x", "run-y"):
        kit.storage.delete("lake", f"{FAILED_PREFIX}{run}.json")
    code, text = _run("backlog", "--out", str(file), env=_env(kit))
    assert code == 0, text
    assert SCRIPT.read_document(file)["sections"] == {"backlog": {}}


# The caps of a discovery query (spec D13). A discovery query of a compute step runs with the caps of a run of the
# lake, and each other read keeps the one thread of the tool.
Seen = list[tuple[str, int, str]]  # a statement, and the thread count and the memory limit before it


def _settings(conn: duckdb.DuckDBPyConnection) -> tuple[int, str]:
    """The thread count and the memory limit of a session, as DuckDB gives them."""
    row = conn.execute("SELECT current_setting('threads'), current_setting('memory_limit')").fetchone()
    assert row is not None
    return int(row[0]), str(row[1])


def _limit(text: str) -> str:
    """What DuckDB gives for the memory limit `text`: 3GB reads as 2.7 GiB."""
    conn = duckdb.connect(config={"memory_limit": text})
    try:
        return _settings(conn)[1]
    finally:
        conn.close()


class _Recorder:
    """A session that records each statement with the settings before it. Each other attribute is the attribute of
    the connection."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, seen: Seen) -> None:
        self._conn = conn
        self._seen = seen

    def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any:
        self._seen.append((sql, *_settings(self._conn)))
        return self._conn.execute(sql, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._conn, name)


def _discovery_queries() -> frozenset[str]:
    """Each discovery query of a registered compute step, and the query of the tracking matches."""
    spadl = {spadl_discovery_sql(step.events_table) for step in REGISTERED_COMPUTE_STEPS if isinstance(step, SpadlStep)}
    return frozenset(spadl | set(SCRIPT._DISCOVERY.values()) | {TRACKING_DISCOVERY_SQL})


def _recorded(monkeypatch: pytest.MonkeyPatch, *argv: str, env: dict[str, str]) -> tuple[int, str, Seen]:
    """A lake subcommand whose session records each statement. The last record is a statement after the command's
    own reads, so it holds the settings at the end of the session."""
    seen: Seen = []

    class _RecordingReader(CatalogReader):
        @contextmanager
        def session(self) -> Generator[Any, None, None]:
            with super().session() as conn:
                recorder = _Recorder(conn, seen)
                yield recorder
                recorder.execute("SELECT 'end of the session'")

    monkeypatch.setattr(SCRIPT, "CatalogReader", _RecordingReader)
    code, text = _run(*argv, env=env)
    return code, text, seen


@pytest.fixture
def saved_caps(lake: LakeKit) -> Iterator[ResourceCaps]:
    """For one test, the saved config of the fixture lake has caps that are not the default caps. The first config
    is saved again after the test, so each other test of the module reads the default caps."""
    store = ConfigStore(lake.storage)
    first, version = store.load()
    caps = ResourceCaps(threads=3, memory_limit="2GB")
    store.save(first.model_copy(update={"caps": caps}), expected_version=version, operator="test")
    try:
        yield caps
    finally:
        store.save(first, expected_version=version + 1, operator="test")


@pytest.mark.parametrize("command", ["backlog", "state"])
def test_a_command_runs_each_discovery_query_with_the_caps_of_the_saved_config(
    command: str, lake: LakeKit, saved_caps: ResourceCaps, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    code, text, seen = _recorded(monkeypatch, command, "--out", str(tmp_path / "out.json"), env=_env(lake))
    assert code == 0, text
    queries = _discovery_queries()
    assert TRACKING_DISCOVERY_SQL in {sql for sql, _, _ in seen}  # the test cannot pass on nothing
    expected = (saved_caps.threads, _limit(saved_caps.memory_limit))
    assert {(threads, limit) for sql, threads, limit in seen if sql in queries} == {expected}
    others = {threads for sql, threads, _ in seen if sql not in queries and not sql.startswith("SET ")}
    assert others == {1}  # each content read, and each other read
    assert seen[-1] == ("SELECT 'end of the session'", 1, _limit("3GB"))


def test_one_discovery_read_has_the_given_caps_and_leaves_the_caps_of_the_tool() -> None:
    conn = duckdb.connect(config={"threads": 1, "memory_limit": "3GB"})
    seen: Seen = []
    caps = ResourceCaps(threads=3, memory_limit="4GB")
    assert SCRIPT.discovered(_Recorder(conn, seen), "SELECT 42", caps) == [(42,)]
    assert [(threads, limit) for sql, threads, limit in seen if sql == "SELECT 42"] == [(3, _limit("4GB"))]
    assert _settings(conn) == (1, _limit("3GB"))
    with pytest.raises(duckdb.Error):
        SCRIPT.discovered(conn, "SELECT * FROM no_such_table", caps)
    assert _settings(conn) == (1, _limit("3GB"))  # also after a query that fails
    conn.execute("SET threads = 2")
    assert SCRIPT.discovered(conn, "SELECT 42", None) == [(42,)]
    assert _settings(conn)[0] == 2  # `None` leaves a session that is not the tool's as it is


def test_the_caps_of_a_run_are_those_of_the_saved_config(kit: LakeKit) -> None:
    assert SCRIPT.run_caps(kit.storage) == ResourceCaps()  # no saved config: the default caps
    caps = ResourceCaps(threads=3, memory_limit="2GB")
    draft = load_defaults("laptop").model_copy(update={"caps": caps})
    ConfigStore(kit.storage).save(draft, expected_version=0, operator="test")
    assert SCRIPT.run_caps(kit.storage) == caps


@pytest.mark.parametrize(
    ("outcome", "reason"),
    [
        ("added", "new match"),
        ("changed", "changed source data"),
        ("moved", "changed visibility"),
        ("unchanged", None),
        ("failed", None),
        ("quarantined", None),
    ],
)
def test_a_computed_match_gets_the_reason_of_its_ingest_step(kit: LakeKit, outcome: str, reason: str | None) -> None:
    with kit.working("seed") as cat:
        _step(cat.conn, 1, outcome)
        lines = _computed(cat.conn, second("pitch_control", 1), second("shape_graphs", 1, "done"))
    assert lines == [
        f"computed 1 pitch_control written: {reason or 'no reason found'}",
        NO_MARK,
        VERDICT + ("yes (0 of 1 have none)" if reason else "no (1 of 1 have none)"),
    ]


def test_a_computed_match_gets_no_reason_from_another_run_or_match(working: WorkingCatalog) -> None:
    conn = working.conn
    i, c = _idsse(conn), _match_of(conn, "statsbomb")
    _step(conn, i, "changed", run="run-a")
    _move(conn, "match", i, run="run-a")
    _step(conn, _wyscout_match(conn), "changed")
    _move(conn, "player", int(_one(conn, "SELECT player_key FROM lake.main.skillcorner_players LIMIT 1")))
    # a changed listing names no match: it gives no reason to a match of the listing
    [listing] = [row for row in read_table(conn, "ops_listings") if row["kind"] == "matches/43/106"]
    changed = {**listing, "content_sha256": "0" * 64, "run_id": "run-b", "updated_at": T0 + timedelta(hours=1)}
    replace_listing(conn, changed)
    lines = _computed(conn, second("pitch_control", i), second("spadl_actions:statsbomb", c))
    assert lines == [
        f"computed {i} pitch_control written: no reason found",
        f"computed {c} spadl_actions:statsbomb written: no reason found",
        NO_MARK,
        VERDICT + "no (2 of 2 have none)",
    ]


def test_a_computed_match_gets_the_reason_of_the_visibility_ledger(kit: LakeKit) -> None:
    with kit.working("seed") as cat:
        for match_key, run in ((1, "run-b"), (2, "run-a")):
            change = VisibilityChange(match_key=match_key, new_visibility="private", changed_at=T0, run_id=run)
            record_visibility_change(cat.conn, change)
        lines = _computed(cat.conn, second("pitch_control", 1), second("pitch_control", 2))
    assert lines[:2] == [
        "computed 1 pitch_control written: changed visibility",
        "computed 2 pitch_control written: no reason found",
    ]


def test_a_computed_match_gets_the_reason_of_a_moved_pointer(working: WorkingCatalog) -> None:
    conn = working.conn
    i = _idsse(conn)
    keys = {
        "match": i,
        "team": _one(conn, "SELECT team_key FROM lake.main.idsse_teams LIMIT 1"),
        "competition": _one(
            conn,
            "SELECT competition_key FROM lake.main.ops_entity_records WHERE entity = 'match' AND record_key = ?",
            i,
        ),
        # a tracked player with no action
        "player": _one(
            conn,
            "SELECT player_key FROM lake.main.idsse_tracking_players WHERE player_key NOT IN "
            "(SELECT player_key FROM lake.main.idsse_events WHERE player_key IS NOT NULL) LIMIT 1",
        ),
    }
    assert _computed(conn, second("pitch_control", i))[0] == f"computed {i} pitch_control written: no reason found"
    for entity, key in keys.items():
        conn.execute("DELETE FROM lake.main.ops_pointer_moves")
        _move(conn, entity, int(key))
        assert _lines(conn)[0] == f"computed {i} pitch_control written: moved {entity} pointer"
    # each reason of one visit, in the order of D9 step 7
    conn.execute("DELETE FROM lake.main.ops_pointer_moves")
    for entity, key in keys.items():
        _move(conn, entity, int(key))
    _step(conn, i, "changed")
    assert SCRIPT.reasons(conn, "run-b", "pitch_control", i) == [
        "changed source data",
        "moved match pointer",
        "moved team pointer",
        "moved player pointer",
        "moved competition pointer",
    ]


def _three_visits(i: int, c: int) -> list[dict[str, Any]]:
    """The visits of `run-b` of a tracking card of the linked match and of the SPADL card of each of its records."""
    return [second("pitch_control", c), second("spadl_actions:idsse", i), second("spadl_actions:statsbomb", c)]


def test_a_computed_tracking_match_has_the_reasons_of_each_of_its_records(linked: WorkingCatalog) -> None:
    conn = linked.conn
    i, c = _idsse(conn), _match_of(conn, "statsbomb")
    both = tuple(sorted((i, c)))
    assert SCRIPT.record_keys(conn, "pitch_control", c) == both
    assert SCRIPT.record_keys(conn, "spadl_actions:idsse", i) == both  # the records of its canonical match
    for card in STEP_NAMES:  # each other SPADL card reads its own record only
        if card.startswith("spadl_actions:") and card != "spadl_actions:idsse":
            assert SCRIPT.record_keys(conn, card, c) == (c,), card
    _step(conn, i, "changed")
    assert _computed(conn, *_three_visits(i, c)) == [
        f"computed {i} spadl_actions:idsse written: changed source data",
        f"computed {c} pitch_control written: changed source data",
        f"computed {c} spadl_actions:statsbomb written: no reason found",
        NO_MARK,
        VERDICT + "no (1 of 3 have none)",
    ]
    conn.execute("DELETE FROM lake.main.ops_match_steps WHERE run_id = 'run-b'")
    _step(conn, c, "changed")
    assert _lines(conn) == [
        f"computed {i} spadl_actions:idsse written: changed source data",
        f"computed {c} pitch_control written: changed source data",
        f"computed {c} spadl_actions:statsbomb written: changed source data",
        NO_MARK,
        VERDICT + "yes (0 of 3 have none)",
    ]


def test_a_computed_card_gets_the_reason_of_a_record_that_left_its_linked_match(linked: WorkingCatalog) -> None:
    conn = linked.conn
    i, c = _idsse(conn), _match_of(conn, "statsbomb")
    _move(conn, "match", INVENTED, old=c)
    assert INVENTED not in match_record_keys(conn, c)
    assert _computed(conn, *_three_visits(i, c)) == [
        f"computed {i} spadl_actions:idsse written: moved match pointer",
        f"computed {c} pitch_control written: moved match pointer",
        f"computed {c} spadl_actions:statsbomb written: no reason found",  # that card reads its own record only
        NO_MARK,
        VERDICT + "no (1 of 3 have none)",
    ]


def test_a_computed_match_gets_the_reason_backlog_for_its_card_only(kit: LakeKit) -> None:
    visits = [second("shape_graphs", 1, "empty"), second("pitch_control", 1)]
    with kit.working("seed") as cat:
        lines = _computed(cat.conn, *visits, records={"shape_graphs|1": "empty"})
    assert lines == [
        "computed 1 pitch_control written: no reason found",
        "computed 1 shape_graphs empty: backlog (empty)",
        NO_MARK,
        VERDICT + "no (1 of 2 have none)",
    ]


def test_a_match_that_passes_only_by_backlog_kind_2_3_or_4_is_marked_and_counted(kit: LakeKit) -> None:
    records = {
        "pitch_control|1": "not reached",
        "shape_graphs|1": "no visit",
        "line_breaking|1": "follows spadl_actions:idsse",
    }
    with kit.working("seed") as cat:
        marked = _computed(cat.conn, *(second(card, 1) for card in THREE_CARDS), records=records)
        _step(cat.conn, 1, "changed")
        with_a_step = _lines(cat.conn, records)
    assert marked == [
        "computed 1 line_breaking written: backlog (follows spadl_actions:idsse) (only by backlog kind 4)",
        "computed 1 pitch_control written: backlog (not reached) (only by backlog kind 2)",
        "computed 1 shape_graphs written: backlog (no visit) (only by backlog kind 3)",
        "only by backlog kind 2, 3 or 4: 3",
        VERDICT + "yes (0 of 3 have none)",
    ]
    assert with_a_step == [
        "computed 1 line_breaking written: changed source data, backlog (follows spadl_actions:idsse)",
        "computed 1 pitch_control written: changed source data, backlog (not reached)",
        "computed 1 shape_graphs written: changed source data, backlog (no visit)",
        NO_MARK,
        VERDICT + "yes (0 of 3 have none)",
    ]


def test_a_run_with_no_computed_match_and_a_run_with_no_visit(kit: LakeKit) -> None:
    with kit.working("seed") as cat:
        no_visit = _computed(cat.conn)
        seed(cat.conn, visits=[second("pitch_control", 1, "done")])
        one_done = _lines(cat.conn)
    assert no_visit == [NO_MARK, VERDICT + "no (the run recorded no visit)"]
    assert one_done == [NO_MARK, VERDICT + "yes (0 of 0 have none)"]


def test_a_backlog_that_cannot_judge_the_run_is_refused_for_computed(kit: LakeKit) -> None:
    with kit.working("seed") as cat:
        conn = cat.conn
        _computed(conn, second("pitch_control", 1))
        with pytest.raises(SCRIPT.CompareError, match="run-z"):
            SCRIPT.computed_lines(conn, "run-z", _backlog())
        # the visit of the run is of T0 + 1 h: a backlog of that time or of a later time is newer than the run
        for hours in (2, 1):
            with pytest.raises(SCRIPT.CompareError, match="newer"):
                SCRIPT.computed_lines(conn, "run-b", _backlog(newest=T0 + timedelta(hours=hours)))
        with pytest.raises(SCRIPT.CompareError, match="backlog"):
            SCRIPT.computed_lines(conn, "run-b", _state_document())


def test_backlog_and_computed_read_the_published_version(kit: LakeKit, tmp_path: Path) -> None:
    cat = kit.catalog(run_id="seed-a")
    try:
        write_run(cat.conn, _run_row("run-a", T0))
        seed(cat.conn, visits=[first("pitch_control", 1), first("pitch_control", 2, "failed")])
        kit.commit(cat)
    finally:
        cat.close()
    file = tmp_path / "backlog.json"
    code, text = _run("backlog", "--out", str(file), env=_env(kit))
    assert code == 0, text
    assert text.splitlines() == [
        "kind 1 (not settled): 1",
        "kind 2 (not reached): 0",
        "kind 3 (no visit): 0",
        "kind 4 (follows SPADL): 0",
        "all pairs: 2 (1 in the backlog)",
        "kind 2 that no step would visit now: 0",
        "pitch_control failed: 1",
    ]
    written = SCRIPT.read_document(file)
    assert (written["kind"], written["sections"]) == ("backlog", {"backlog": {"pitch_control|2": "failed"}})
    assert written["info"] == {"newest_visit": T0.isoformat()}
    cat = kit.catalog(run_id="seed-b")
    try:
        write_run(cat.conn, _run_row("run-b", T0 + timedelta(hours=1)))
        seed(cat.conn, visits=[second("pitch_control", 1, "done"), second("pitch_control", 2)])
        kit.commit(cat)
    finally:
        cat.close()
    code, text = _run("computed", "--run", "run-b", "--backlog", str(file), env=_env(kit))
    assert code == 0, text
    assert text.splitlines() == [
        f"run run-b; the backlog holds visits up to {T0.isoformat()}",
        "computed 2 pitch_control written: backlog (failed)",
        NO_MARK,
        VERDICT + "yes (0 of 1 have none)",
    ]


# --- the rules of each lake subcommand (CT-8) ----------------------------------------------------------------------

LAKE_COMMANDS = ("state", "candidates", "paths", "run-check", "backlog", "computed")


def _only_run(lake: LakeKit) -> str:
    """The id of the one run of `ops_runs` of the fixture lake, read through a reader that closes again."""
    reader = CatalogReader(lake.storage)
    try:
        with reader.session() as conn:
            return str(_one(conn, "SELECT run_id FROM lake.main.ops_runs"))
    finally:
        reader.close()


def _arguments(command: str, lake: LakeKit, folder: Path) -> list[str]:
    """A command line of `command` that ends with exit 0 on the fixture lake. Each file that it names is in `folder`,
    which is outside the lake."""
    run = _only_run(lake)
    log, backlog = folder / "run.log", folder / "backlog-before.json"
    log.write_text("".join(f"{line}\n" for line in _log(run)), encoding="utf-8")
    SCRIPT.write_document(backlog, _backlog())
    lines = {
        "state": ["--out", str(folder / "state.json")],
        "candidates": ["--out", str(folder / "candidates.json")],
        "paths": ["--root", str(lake.base)],
        "run-check": ["--run", run, "--log", str(log)],
        "backlog": ["--out", str(folder / "backlog.json")],
        "computed": ["--run", run, "--backlog", str(backlog)],
    }
    assert tuple(lines) == LAKE_COMMANDS
    return [command, *lines[command]]


def _files(lake: LakeKit) -> list[tuple[str, int, int, str]]:
    """Path, size, `mtime_ns` and SHA-256 of each file under both roots of the lake."""
    found: list[tuple[str, int, int, str]] = []
    for root in (lake.roots.lake.local_path, lake.roots.restricted.local_path):
        assert root is not None  # both roots of the fixture lake are local folders
        for path in sorted(root.rglob("*")):
            if path.is_file():
                stat = path.stat()
                found.append((str(path), stat.st_size, stat.st_mtime_ns, hashlib.sha256(path.read_bytes()).hexdigest()))
    return found


@pytest.mark.parametrize("command", LAKE_COMMANDS)
def test_a_subcommand_starts_the_process_before_it_opens_the_lake(
    command: str, lake: LakeKit, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    argv = _arguments(command, lake, tmp_path)
    calls: list[tuple[str, Any]] = []
    start_process, open_lake = SCRIPT.start_process, SCRIPT.open_lake

    def started(env: Any) -> Any:
        calls.append(("start_process", env))
        return start_process(env)

    def opened(env: Any) -> Any:
        calls.append(("open_lake", env))
        return open_lake(env)

    monkeypatch.setattr(SCRIPT, "start_process", started)
    monkeypatch.setattr(SCRIPT, "open_lake", opened)
    code, text = _run(*argv, env=_env(lake))
    assert code == 0, text
    assert [name for name, _ in calls] == ["start_process", "open_lake"]
    assert calls[0][1] is calls[1][1]  # the start puts the encryption key into the environment that the lake opens with


@pytest.mark.parametrize("command", LAKE_COMMANDS)
def test_a_subcommand_writes_nothing_to_the_lake(command: str, lake: LakeKit, tmp_path: Path) -> None:
    argv = _arguments(command, lake, tmp_path)
    before = _files(lake)
    code, text = _run(*argv, env=_env(lake))
    assert code == 0, text
    assert before
    assert _files(lake) == before
