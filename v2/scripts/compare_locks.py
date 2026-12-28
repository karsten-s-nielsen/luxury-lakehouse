"""The proofs of a dependency bump: record a state under one lock and compare it with the state under another lock
(D11 of the spec of 2026-12-25, the Dependabot resolution cycle).

Usage:

    <environment>/bin/python -B <branch tree>/v2/scripts/compare_locks.py <subcommand>

The interpreter of `<environment>` decides which libraries do the work, so one copy of this file runs under the
environment of each lock. `-B` keeps the interpreter from writing a cache file into the tree.

A result is a document: a JSON file with its kind, a header (the Python version, the library versions, the published
version of the lake, and the time zone), the sections with their records, and the information that is not compared.
A record has an id that is used once in its section.

Subcommands:

- `static-part [--out <file>]` gives the part of the skip key of each registered compute step that does not depend
  on the match (the code digest, the library versions, the backend), and each `SILLY_KICKS_*` variable of its
  process. It opens no lake. It prints the document, and with `--out` it also writes it.
- `paths --root <folder>` reads the published version of the lake that the environment names. It counts each kind of
  path that the catalog stores: the data path, the paths of the schemas and the tables, the data files, the delete
  files, and the files that are scheduled for deletion. It prints each path that is not in `<folder>` as `outside:
  <what> <path>`, and such a path gives exit 1. So it shows that a rehearsal lake names no file of another lake.
- `state --out <file>` writes the state of the published version of the lake that the environment names. The six
  parts: the hash of each read of each compute step for each match; the keys that the output tables store; the rows
  of each bronze table of each match; the rows of each output table of each match; the rows of each dbt relation;
  and the review queue, the links and the pointers. The columns that depend on the run are left out. It prints the
  number of rows and of data files of each dbt relation that is a table.
- `run-check --run <run id> --log <file>` gives the checks of one run: each visit of a match and a card with its
  outcome, each dbt model with the states of its lines in the output that the run printed (the file), each error of
  the run, and three verdicts: no compute, models built, dbt failed. The exit code is 0 when the tool could read the
  run, for each verdict.
- `candidates --out <file>` writes each candidate pair of the resolution, computed from the records of the published
  version with the installed libraries: the two record ids, the score, the layer, the method and the runner-up
  score, and no name. It prints the number of candidates of each entity, and the counts that say what a difference
  could change: the measured bands, the stored links, the review queue and the hand decisions.
- `backlog --out <file>` writes the backlog of a lake: each pair of a match and a card that is not settled, with its
  state. The four kinds: the newest visit is not `done` or `written`; a later run did not reach the pair; a step
  would visit the pair and no run did; `line_breaking` of a tracking match whose SPADL card is in the backlog. It
  prints the number of pairs of each kind, the number of all pairs, and the number of pairs that no step would visit
  now. It refuses, and writes no file, while a failure record of a run waits.
- `computed --run <run id> --backlog <file>` lists each visit of one run whose outcome is not `done`, with each
  reason that the records of the lake show for it: a new match, changed source data, changed visibility, a moved
  pointer of its match, of a team, of a player or of its competition, or the backlog of the file. A visit with no
  reason has the text `no reason found`. The exit code is 0 when the tool could read the run.
- `diff <a> <b>` compares two documents of one kind. It prints the counts and the record ids of each difference, and
  no value of a record. For two `state` documents it gives the result of each part by its number.

Exit codes: 0 for no difference; 1 for a difference; 2 for a refusal, with a line that starts with `refused: `. An
error that the tool does not expect ends with a traceback, and Python gives that exit 1 too. So a caller that
accepts exit 1 must also read the result lines: a traceback has none.

A subcommand that reads a lake opens it as a `lakehouse` command does: it loads the credentials file, masks the
secret values in the output of the process, and reads one published version with one read-only session and one
DuckDB thread. A discovery query of a compute step is the one exception: it runs with the DuckDB thread count and
the memory limit of a run of that lake. A version that changes during the read is a refusal.

The tool writes to no lake. Each output file has the mode of the owner only (0600), because a document can hold
record ids, match keys and scores of private matches. On Windows the tool sets no file mode.

The tool uses only interfaces of `lakehouse` that exist at `170d0e61`, because an older release runs it too: the
environment of the lock of `main` records the state before the bump.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import platform
import sys
from collections import Counter
from collections.abc import Generator, Iterable, Mapping, MutableMapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, TextIO, cast

from lakehouse.catalog.publish import read_current
from lakehouse.catalog.reader import CatalogReader
from lakehouse.catalog.tables import table_exists
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.compute.input_key import (
    ACTIONS_INPUT_READ,
    HOME_TEAM_READ,
    LINE_BREAKING_DISCOVERY_SQL,
    TRACKING_DISCOVERY_SQL,
    TRACKING_LIBRARIES,
    library_versions,
    match_record_keys,
    read_content_hash,
    read_sums,
    spadl_discovery_sql,
    static_part,
    sums_sql,
)
from lakehouse.compute.reads import InputRead
from lakehouse.compute.registry import REGISTERED_COMPUTE_STEPS, STEP_OUTPUTS
from lakehouse.compute.spadl_actions import SpadlStep
from lakehouse.config.model import ResourceCaps
from lakehouse.config.store import ConfigStore
from lakehouse.errors import LakehouseError
from lakehouse.ids.native import PROVIDERS
from lakehouse.resolve.competitions import competition_candidates
from lakehouse.resolve.decisions import DecisionStore
from lakehouse.resolve.matches import match_candidates
from lakehouse.resolve.model import ENTITIES, Candidate, RecordRef
from lakehouse.resolve.nway import resolve_clusters
from lakehouse.resolve.players import player_candidates
from lakehouse.resolve.records import load_records
from lakehouse.resolve.tables import link_table, read_rows
from lakehouse.resolve.teams import team_candidates
from lakehouse.runs.dbt import project_dir
from lakehouse.runs.failures import list_failure_records
from lakehouse.runs.history import read_table
from lakehouse.startup import start_process
from lakehouse.storage.roots import normalise_root
from lakehouse.wiring import open_lake

if TYPE_CHECKING:
    import duckdb

    from lakehouse.ids.native import Provider
    from lakehouse.resolve.model import EntityRecord
    from lakehouse.storage.base import Storage

__all__ = [
    "AUDIT_COLUMNS",
    "BUMPED_PACKAGES",
    "KEY_COLUMN",
    "KINDS",
    "KIND_NAMES",
    "PART_NAMES",
    "RUN_COLUMNS",
    "RUN_VIEWS",
    "TRACKING_READS",
    "Backlog",
    "CompareError",
    "Document",
    "LakeVersion",
    "SectionResult",
    "add",
    "backlog_lines",
    "candidate_sections",
    "compare",
    "computed_lines",
    "data_file_counts",
    "dbt_relations",
    "decision_counts",
    "discovered",
    "document",
    "header",
    "installed_versions",
    "kind_of",
    "main",
    "newest_run",
    "opened_lake",
    "outside",
    "read_backlog",
    "read_document",
    "reasons",
    "record_keys",
    "refuse_waiting_failures",
    "result_lines",
    "run_caps",
    "run_check",
    "state_sections",
    "static_sections",
    "step_reads",
    "stored_paths",
    "stored_team_clusters",
    "write_document",
]

Document = dict[str, Any]  # the keys: "kind", "header", "sections", "info"
KINDS: Final = ("static-part", "state", "candidates", "backlog")
# The 23 packages of R6: the pins that the cycle moves, the development tools, and the packages that follow them in
# the lock. The header of each document names their versions, so a reader sees which lock made the document.
BUMPED_PACKAGES: Final = (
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
# The six parts of a `state` document. `diff` gives the result of each part by its number.
PART_NAMES: Final[Mapping[str, str]] = {
    "part 1": "read hashes",
    "part 2": "stored keys",
    "part 3": "bronze rows",
    "part 4": "output rows",
    "part 5": "dbt relations",
    "part 6": "queue, links and pointers",
}
# The columns of a bronze table and of an output table that name the run that wrote a row, and the column that
# holds the stored key. A state leaves them out of the rows of parts 3 and 4: part 2 holds the stored keys.
AUDIT_COLUMNS: Final = ("_ingested_at", "_run_id")
KEY_COLUMN: Final = "_source_hash"
# The two dbt models that show the runs. Their rows differ after each run, so they are no part of a state.
RUN_VIEWS: Final = ("fct_workflow_matches", "fct_workflow_runs")
# The columns of the resolution tables that depend on the run. An automatic batch holds the run id.
RUN_COLUMNS: Final[Mapping[str, frozenset[str]]] = {
    **{link_table(entity): frozenset({"run_id", "linked_at", "batch_id"}) for entity in ENTITIES},
    "ops_review_queue": frozenset({"run_id", "queued_at"}),
    "ops_canonical_pointers": frozenset({"run_id", "updated_at"}),
}
# The reads of each tracking step, in the order of its key. The steps of `lakehouse.compute.tracking_steps` expose
# no public reads, so this is a copy. The test of the stored keys holds it equal to them: it computes each stored
# key of the fixture lake from these reads.
TRACKING_READS: Final[Mapping[str, tuple[InputRead, ...]]] = {
    "pitch_control": (*FRAME_INPUT_READS, HOME_TEAM_READ),
    "shape_graphs": FRAME_INPUT_READS,
    "line_breaking": (*FRAME_INPUT_READS, ACTIONS_INPUT_READ),
}
# The query that gives the matches of each tracking step, with their providers.
_DISCOVERY: Final[Mapping[str, str]] = {
    "pitch_control": TRACKING_DISCOVERY_SQL,
    "shape_graphs": TRACKING_DISCOVERY_SQL,
    "line_breaking": LINE_BREAKING_DISCOVERY_SQL,
}
# The relations that each tracking discovery query reads. A query with an absent relation gives no pair.
_DISCOVERY_RELATIONS: Final[Mapping[str, tuple[str, ...]]] = {
    TRACKING_DISCOVERY_SQL: ("fct_tracking_frames",),
    LINE_BREAKING_DISCOVERY_SQL: ("fct_actions", "fct_match_params"),
}
# The four kinds of a backlog record (D9 step 7), and the states of each kind.
KIND_NAMES: Final[Mapping[int, str]] = {1: "not settled", 2: "not reached", 3: "no visit", 4: "follows SPADL"}
_SETTLED: Final = frozenset({"done", "written"})  # the outcomes of a visit that leave nothing to do
_KIND_1: Final = frozenset({"empty", "failed", "abandoned"})
_NOT_REACHED: Final = "not reached"
_NO_VISIT: Final = "no visit"
_FOLLOWS: Final = "follows "
_LINE_BREAKING: Final = "line_breaking"  # the card that reads the output of the SPADL cards
# The newest visit of each pair of a card and a match, in the order of `lakehouse.services.workflows`.
_NEWEST_VISITS_SQL: Final = (
    "SELECT card, match_key, outcome, run_id FROM lake.main.ops_card_matches "
    "QUALIFY row_number() OVER (PARTITION BY card, match_key ORDER BY started_at DESC, run_id DESC) = 1"
)
_VISIT_STARTS_SQL: Final = "SELECT run_id, min(started_at) FROM lake.main.ops_card_matches GROUP BY run_id"
_NEWEST_VISIT_SQL: Final = "SELECT max(started_at) FROM lake.main.ops_card_matches"
_RUN_VISITS_SQL: Final = (
    "SELECT match_key, card, outcome, started_at FROM lake.main.ops_card_matches WHERE run_id = ? "
    "ORDER BY match_key, card, started_at"
)
# The key columns of the row of a match in `ops_entity_records`, for each entity whose pointer can move.
_RECORD_COLUMNS: Final[Mapping[str, tuple[str, ...]]] = {
    "team": ("home_team_key", "away_team_key"),
    "player": (),
    "competition": ("competition_key",),
}
# The tables whose row counts say what a difference of the candidates could change.
_COUNTED_TABLES: Final = ("ops_resolution_bands", *(link_table(entity) for entity in ENTITIES), "ops_review_queue")
# The name of the log line of one dbt model of a build (`lakehouse.runs.dbt.record_model_spans`).
_MODEL_LINE: Final = "lakehouse.dbt.model"
_KEYS: Final = ("kind", "header", "sections", "info")
# The kinds of path that a DuckLake catalog stores, in the order in which `stored_paths` gives them.
_PATH_KINDS: Final = (
    "data_path",
    "schema",
    "table",
    "ducklake_data_file",
    "ducklake_delete_file",
    "ducklake_files_scheduled_for_deletion",
)
_META: Final = "__ducklake_metadata_lake"  # the metadata catalog of the DuckLake that a session attaches as `lake`
# One DuckDB thread for each read: `fct_tracking_metrics` holds an `avg` over doubles and an `arg_max`, which can
# depend on the order in which the rows reach them. One thread makes two reads of one published version equal. It
# does not make part 5 independent of the stored row order. When equal rows are stored in another order, the last
# digits of `mean_controlled_fraction` can differ, and `modal_position` can differ where two labels of a player tie
# for the highest count. The hash of that view then differs, and no stored value changed. A discovery query of a
# compute step is the one exception: `discovered` gives it the caps of a run (spec D13).
_CAPS: Final = ResourceCaps(threads=1)
_OWNER_ONLY: Final = 0o600
_DIFFERENCE: Final = 1
_REFUSED: Final = 2


class CompareError(Exception):
    """A refusal, or a read that is not one published version."""


@dataclass(frozen=True)
class LakeVersion:
    """The published version of a lake that a document was read from."""

    seq: int
    sha256: str


def installed_versions(names: Sequence[str]) -> dict[str, str]:
    """The installed version of each distribution, in list order (`absent` when it is not installed)."""
    versions: dict[str, str] = {}
    if not names:
        return versions
    for part in library_versions(names).split(";"):
        name, _, version = part.partition("==")
        versions[name] = version
    return versions


def header(version: LakeVersion | None) -> dict[str, Any]:
    """What made a document: Python, the libraries, the published version of the lake (None when the document reads
    no lake), and the `TZ` of the process (None when it is not set). The time zone enters a read hash, so two
    documents of different zones can differ for that reason alone. A release environment has no development tools,
    so ruff and the others read `absent` there."""
    return {
        "python": platform.python_version(),
        "libraries": installed_versions([*BUMPED_PACKAGES, *TRACKING_LIBRARIES]),
        "lake_version": None if version is None else dataclasses.asdict(version),
        "tz": os.environ.get("TZ"),
    }


def document(
    kind: str, sections: Mapping[str, Mapping[str, Any]], *, info: Mapping[str, Any], version: LakeVersion | None
) -> Document:
    """A document of `kind`: `sections` are compared record by record, and `info` is not compared."""
    if kind not in KINDS:
        raise CompareError(f"{kind!r} is no kind of document: the kinds are {', '.join(KINDS)}")
    return {
        "kind": kind,
        "header": header(version),
        "sections": {label: dict(records) for label, records in sections.items()},
        "info": dict(info),
    }


def add(section: dict[str, Any], record: str, value: Any) -> None:
    """Put one record into a section. A record id that is there already would hide a record from the comparison."""
    if record in section:
        raise CompareError(f"the record id {record} is there two times: an id must name one record of its section")
    section[record] = value


def _text(content: Document) -> str:
    """The one text form of a document. A value that JSON cannot hold (a NaN) raises `ValueError`."""
    return json.dumps(content, sort_keys=True, indent=1, ensure_ascii=False, allow_nan=False) + "\n"


def write_document(path: Path, content: Document) -> None:
    """Write a document with the mode of the owner only. The whole text is made first, so a value that JSON cannot
    hold leaves no file."""
    text = _text(content)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, _OWNER_ONLY)
    with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
        if sys.platform != "win32":
            os.fchmod(fd, _OWNER_ONLY)  # a file that was there keeps its old mode without this; before the first byte
        stream.write(text)


def read_document(path: Path) -> Document:
    """A document of this tool. A file that is no JSON raises the error of the JSON reader."""
    loaded: Any = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise CompareError(f"{path} is no document of this tool: it holds no JSON object")
    content = cast("Document", loaded)
    missing = [key for key in _KEYS if key not in content]
    if missing:
        raise CompareError(f"{path} is no document of this tool: it has no {', '.join(missing)}")
    if content["kind"] not in KINDS:
        raise CompareError(f"{path} has the kind {content['kind']!r}: the kinds are {', '.join(KINDS)}")
    return content


@dataclass(frozen=True)
class SectionResult:
    """The comparison of one section: the number of records of each side, and the ids that differ."""

    label: str
    records_a: int
    records_b: int
    changed: tuple[str, ...]
    only_a: tuple[str, ...]
    only_b: tuple[str, ...]

    @property
    def equal(self) -> bool:
        return not (self.changed or self.only_a or self.only_b)


def _python_minor(content: Document) -> str:
    return ".".join(str(content["header"]["python"]).split(".")[:2])


def _refuse_unlike(a: Document, b: Document) -> None:
    """Refuse two documents whose comparison would say nothing about the libraries."""
    kind = a["kind"]
    if kind != b["kind"]:
        raise CompareError(f"the two files are of different kinds: {kind} and {b['kind']}")
    versions = (a["header"]["lake_version"], b["header"]["lake_version"])
    if kind == "candidates" and versions[0] != versions[1]:
        # two states differ in their version by design, because each run publishes one; two sets of candidates must
        # come from the same records, so also two lakes with one version number are refused
        raise CompareError(
            f"the two files read different published versions of a lake: {versions[0]} and {versions[1]}"
        )
    if kind == "static-part" and _python_minor(a) != _python_minor(b):
        raise CompareError(
            f"the two files are of different Python minor versions: {a['header']['python']} and {b['header']['python']}"
        )
    if set(a["sections"]) != set(b["sections"]):
        raise CompareError(
            f"the two files have different sections: {sorted(a['sections'])} and {sorted(b['sections'])}"
        )


def compare(a: Document, b: Document) -> list[SectionResult]:
    """The result of each section, in the order of the labels. `info` and the headers are not compared: a different
    `TZ` is shown by `diff` and not refused."""
    _refuse_unlike(a, b)
    results: list[SectionResult] = []
    for label in sorted(a["sections"]):
        left: Mapping[str, Any] = a["sections"][label]
        right: Mapping[str, Any] = b["sections"][label]
        results.append(
            SectionResult(
                label=label,
                records_a=len(left),
                records_b=len(right),
                changed=tuple(sorted(record for record in left if record in right and left[record] != right[record])),
                only_a=tuple(sorted(record for record in left if record not in right)),
                only_b=tuple(sorted(record for record in right if record not in left)),
            )
        )
    return results


def result_lines(results: Sequence[SectionResult]) -> list[str]:
    """One line for each section, and under a section with a difference one line for each record id. No line holds
    a value of a record."""
    lines: list[str] = []
    for result in results:
        name = f"{result.label} ({PART_NAMES[result.label]})" if result.label in PART_NAMES else result.label
        if result.equal:
            lines.append(f"{name}: equal ({result.records_a} records)")
            continue
        lines.append(
            f"{name}: DIFFERENT ({result.records_a} records in a, {result.records_b} in b; "
            f"{len(result.changed)} changed, {len(result.only_a)} only in a, {len(result.only_b)} only in b)"
        )
        for what, records in (("changed", result.changed), ("only in a", result.only_a), ("only in b", result.only_b)):
            lines.extend(f"  {what}: {record}" for record in records)
    return lines


def _source_line(name: str, path: Path, content: Document) -> str:
    head = content["header"]
    version = head["lake_version"]
    seq = "none" if version is None else version["seq"]
    return f"{name} = {path} (python {head['python']}, TZ {head['tz'] or 'none'}, lake version {seq})"


def _diff(args: argparse.Namespace, out: TextIO) -> int:
    a, b = read_document(args.a), read_document(args.b)
    results = compare(a, b)
    lines = [_source_line("a", args.a, a), _source_line("b", args.b, b), *result_lines(results)]
    out.write("\n".join(lines) + "\n")
    return 0 if all(result.equal for result in results) else _DIFFERENCE


@contextmanager
def opened_lake(
    env: MutableMapping[str, str],
) -> Generator[tuple[duckdb.DuckDBPyConnection, Storage, LakeVersion], None, None]:
    """The one way in which a subcommand opens a lake: the start of a `lakehouse` process (the credentials file and
    the masking of the secret values), the roots that `env` names, and one read-only session on the published
    version. `CURRENT` is read before and after the session. A version that changed is a `CompareError`, because
    the read is then no read of one version."""
    start_process(env)
    storage, _ = open_lake(env)
    before = read_current(storage)
    reader = CatalogReader(storage, env=env, caps=_CAPS)
    try:
        with reader.session() as conn:
            yield conn, storage, LakeVersion(seq=before.seq, sha256=before.sha256)
    finally:
        reader.close()
    after = read_current(storage)
    if (after.seq, after.sha256) != (before.seq, before.sha256):
        raise CompareError(
            f"the published version changed during the read: {before.seq} to {after.seq} "
            f"(sha256 {before.sha256[:12]} to {after.sha256[:12]})"
        )


def run_caps(storage: Storage) -> ResourceCaps:
    """The caps of a run of the lake of `storage`: those of its saved config. A lake with no saved config gets the
    default caps of the model, which a reader of the product also uses when it gets none."""
    try:
        settings, _ = ConfigStore(storage).load()
    except FileNotFoundError:
        return ResourceCaps()
    return settings.caps


def discovered(conn: duckdb.DuckDBPyConnection, sql: str, caps: ResourceCaps | None) -> list[tuple[Any, ...]]:
    """The rows of `sql`, the discovery query of a compute step. With `caps`, the query runs with that DuckDB
    thread count and memory limit, and the session has the two values of the tool again after it, also when the
    query fails. With `None`, the session stays as it is.

    The rule (spec D13): a discovery query runs in the tool with the caps of a run of that lake, and each other
    read keeps one thread and the limit of the tool. A run executes the same query with those caps each night. On a
    lake of the live size the query of the tracking matches fails with one thread at the limit of the tool, and it
    passes with the caps of a run. The result is a set of rows, which the caller sorts or makes a set of, so the
    thread count changes no result. An error of DuckDB stays the error of the command."""
    if caps is None:
        return conn.execute(sql).fetchall()
    try:
        conn.execute(f"SET threads = {caps.threads}")
        conn.execute(f"SET memory_limit = '{caps.memory_limit}'")
        return conn.execute(sql).fetchall()
    finally:
        conn.execute(f"SET threads = {_CAPS.threads}")
        conn.execute(f"SET memory_limit = '{_CAPS.memory_limit}'")


def stored_paths(conn: duckdb.DuckDBPyConnection) -> list[tuple[str, str]]:
    """Each path that the catalog `lake` of `conn` stores, as `(what it is, the resolved path)`, in the order of the
    six kinds. A relative path of a file stands under its table, the table under its schema, and the schema under
    the data path, as the cleanup resolves them (`lakehouse.catalog.cleanup`). A file that is scheduled for deletion
    stands under the data path. The cleanup reads no delete file, so a delete file gets the rule of a data file.
    Each row of a schema or a table is listed. The parent of a path is the row of its id with the highest
    `begin_snapshot`."""
    found = conn.execute(
        f"SELECT value FROM {_META}.ducklake_metadata WHERE key = 'data_path' AND scope IS NULL"  # noqa: S608 - a constant name
    ).fetchone()
    if found is None:
        raise CompareError("the catalog names no data path: ducklake_metadata has no row `data_path` without a scope")
    data_path = str(found[0])
    paths: list[tuple[str, str]] = [("data_path", data_path)]
    schemas: dict[int, str] = {}
    for schema_id, path, relative in conn.execute(
        f"SELECT schema_id, path, path_is_relative FROM {_META}.ducklake_schema "  # noqa: S608 - a constant name
        "ORDER BY schema_id, begin_snapshot"
    ).fetchall():
        schemas[schema_id] = (data_path if relative else "") + str(path or "")
        paths.append(("schema", schemas[schema_id]))
    tables: dict[int, str] = {}
    for table_id, schema_id, path, relative in conn.execute(
        f"SELECT table_id, schema_id, path, path_is_relative FROM {_META}.ducklake_table "  # noqa: S608 - a constant name
        "ORDER BY table_id, begin_snapshot"
    ).fetchall():
        tables[table_id] = (schemas.get(schema_id, "") if relative else "") + str(path or "")
        paths.append(("table", tables[table_id]))
    for kind in ("ducklake_data_file", "ducklake_delete_file"):
        rows = conn.execute(
            f"SELECT table_id, path, path_is_relative FROM {_META}.{kind} ORDER BY path"  # noqa: S608 - constant names
        ).fetchall()
        paths.extend(
            (kind, (tables.get(table_id, "") if relative else "") + str(path)) for table_id, path, relative in rows
        )
    rows = conn.execute(
        f"SELECT path, path_is_relative FROM {_META}.ducklake_files_scheduled_for_deletion ORDER BY path"  # noqa: S608 - a constant name
    ).fetchall()
    paths.extend((_PATH_KINDS[-1], (data_path if relative else "") + str(path)) for path, relative in rows)
    return paths


def outside(root: str, paths: Iterable[tuple[str, str]]) -> list[tuple[str, str]]:
    """The paths that are not the folder `root` and not in it. Each side is compared in the form of
    `normalise_root`, so a path with `..` counts where it ends, and a bucket is outside each folder."""
    base = normalise_root(root)
    found: list[tuple[str, str]] = []
    for what, path in paths:
        value = normalise_root(path)
        if value != base and not value.startswith(base + "/"):
            found.append((what, path))
    return found


def _paths(args: argparse.Namespace, out: TextIO) -> int:
    root: Path = args.root
    if not root.is_dir():
        raise CompareError(f"{root} is no folder: --root names the folder that must hold each stored path")
    with opened_lake(args.env) as (conn, _, _):
        paths = stored_paths(conn)
    counts = Counter(what for what, _ in paths)
    found = outside(str(root), paths)
    lines = [f"{what}: {counts[what]}" for what in _PATH_KINDS]
    lines.extend(f"outside: {what} {path}" for what, path in found)
    out.write("\n".join(lines) + "\n")
    return _DIFFERENCE if found else 0


def _models() -> tuple[str, ...]:
    """The name of each dbt model of the project, sorted."""
    return tuple(sorted(path.stem for path in (project_dir() / "models").rglob("*.sql")))


def dbt_relations() -> tuple[str, ...]:
    """The name of each dbt model without the two run views, sorted."""
    return tuple(name for name in _models() if name not in RUN_VIEWS)


def step_reads() -> dict[str, tuple[InputRead, ...]]:
    """The reads of each registered compute step, in the order in which the step puts their hashes into its key."""
    reads: dict[str, tuple[InputRead, ...]] = {}
    for step in REGISTERED_COMPUTE_STEPS:  # the registry, so that a new step comes in by itself
        for name in step.code_modules:
            if isinstance(step, SpadlStep):
                reads[name] = step.reads
            elif name in TRACKING_READS:
                reads[name] = TRACKING_READS[name]
            else:
                raise CompareError(f"the compute step {name} has no reads in this tool: add them to TRACKING_READS")
    return reads


def _content(count: int, upper: int | None, lower: int | None) -> dict[str, Any]:
    """The number of rows and the hash of a set of rows. The hash is the SHA-256 of `"{count}:{upper}:{lower}"`,
    the formula of `read_content_hash`, so it does not depend on the order of the rows."""
    return {"rows": count, "hash": hashlib.sha256(f"{count}:{upper}:{lower}".encode()).hexdigest()}


def _columns(conn: duckdb.DuckDBPyConnection) -> dict[str, list[str]]:
    """The columns of each table and each view of `lake.main`."""
    found: dict[str, list[str]] = {}
    for table, column in conn.execute(
        "SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = 'lake' AND schema_name = 'main' "
        "ORDER BY table_name, column_index"
    ).fetchall():
        found.setdefault(str(table), []).append(str(column))
    return found


def _match_providers(conn: duckdb.DuckDBPyConnection) -> dict[int, str]:
    """The provider of each match of `ops_matches`. A lake with no run has no such table and no match."""
    if not table_exists(conn, "ops_matches"):
        return {}
    matches: dict[int, str] = {}
    for match_key, provider in conn.execute(
        "SELECT match_key, provider FROM lake.main.ops_matches ORDER BY match_key"
    ).fetchall():
        if provider not in PROVIDERS:
            raise CompareError(f"the match {match_key} has the provider {provider!r}, which this release does not know")
        matches[int(match_key)] = str(provider)
    return matches


def _read_hashes(conn: duckdb.DuckDBPyConnection, discovery: ResourceCaps | None) -> dict[str, Any]:
    """Part 1: the hash of each read of each compute step for each match that the step visits, read as the step
    reads it. The tracking steps share the frame reads, so each pair of match and read is hashed one time. Each
    discovery query runs with the caps `discovery` (`discovered`), and each content read with one thread."""
    section: dict[str, Any] = {}
    shared: dict[tuple[InputRead, int, str], str] = {}
    for step in REGISTERED_COMPUTE_STEPS:
        if isinstance(step, SpadlStep):
            if not table_exists(conn, step.events_table):
                continue  # a lake that never held the provider: the step visits no match
            provider = step.name.split(":", 1)[1]
            present = {
                read.name: read.optional_table is None or table_exists(conn, read.optional_table) for read in step.reads
            }
            for (match_key,) in sorted(discovered(conn, spadl_discovery_sql(step.events_table), discovery)):
                for read in step.reads:
                    value = read_content_hash(conn, read, match_key, provider) if present[read.name] else "absent"
                    add(section, f"{step.name}|{provider}|{match_key}|{read.name}", value)
            continue
        for name in step.code_modules:
            reads = step_reads()[name]
            for match_key, provider in sorted(discovered(conn, _DISCOVERY[name], discovery)):
                record_keys = match_record_keys(conn, match_key)
                for read in reads:
                    slot = (read, int(match_key), str(provider))
                    if slot not in shared:
                        shared[slot] = read_content_hash(conn, read, match_key, provider, record_keys=record_keys)
                    add(section, f"{name}|{provider}|{match_key}|{read.name}", shared[slot])
    return section


def _stored_keys(conn: duckdb.DuckDBPyConnection, matches: Mapping[int, str]) -> dict[str, Any]:
    """Part 2: the keys that each output table stores for each match. The SPADL steps share one output table: the
    step of a match there is the step of the provider of the match."""
    section: dict[str, Any] = {}
    spadl = {
        step.output_table: step.name.split(":", 1)[0]
        for step in REGISTERED_COMPUTE_STEPS
        if isinstance(step, SpadlStep)
    }
    names = {name for name, _ in STEP_OUTPUTS}
    done: set[str] = set()
    for step_name, table in STEP_OUTPUTS:
        if table in done or not table_exists(conn, table):
            continue
        done.add(table)
        for match_key, keys in conn.execute(
            f"SELECT match_key, list(DISTINCT {KEY_COLUMN} ORDER BY {KEY_COLUMN}) "  # noqa: S608 - registered names
            f'FROM lake.main."{table}" GROUP BY match_key ORDER BY match_key'
        ).fetchall():
            name = step_name
            if table in spadl:
                if match_key not in matches:
                    raise CompareError(f"the match {match_key} of {table} has no row in ops_matches")
                name = f"{spadl[table]}:{matches[match_key]}"
                if name not in names:
                    raise CompareError(
                        f"the match {match_key} of {table} needs the step {name}, which is not registered"
                    )
            add(section, f"{name}|{match_key}", list(keys))
    return section


def _match_rows(
    conn: duckdb.DuckDBPyConnection, table: str, columns: Sequence[str], match_key: int, left_out: Sequence[str]
) -> dict[str, Any]:
    """The rows of one match in a table, without the columns `left_out` that the table has."""
    names = [name for name in left_out if name in columns]
    exclude = f" EXCLUDE ({', '.join(names)})" if names else ""
    read = InputRead(
        table,
        f'SELECT *{exclude} FROM lake.main."{table}" WHERE match_key = ?',  # noqa: S608 - names of the catalog
        with_provider=False,
    )
    return _content(*read_sums(conn, read, match_key, ""))


def _bronze_rows(
    conn: duckdb.DuckDBPyConnection, columns: Mapping[str, Sequence[str]], matches: Mapping[int, str]
) -> dict[str, Any]:
    """Part 3: the rows of each match in each bronze table of its provider. A table with no row of the match gives
    no record."""
    section: dict[str, Any] = {}
    tables = sorted(
        str(name)
        for (name,) in conn.execute(
            "SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'main'"
        ).fetchall()
    )
    for match_key, provider in sorted(matches.items()):
        for table in tables:
            if table.startswith(f"{provider}_") and "match_key" in columns[table]:
                value = _match_rows(conn, table, columns[table], match_key, AUDIT_COLUMNS)
                if value["rows"]:
                    add(section, f"{table}|{match_key}", value)
    return section


def _output_rows(conn: duckdb.DuckDBPyConnection, columns: Mapping[str, Sequence[str]]) -> dict[str, Any]:
    """Part 4: the rows of each match in each output table of a compute step, also without the stored key."""
    section: dict[str, Any] = {}
    for table in dict.fromkeys(table for _, table in STEP_OUTPUTS):
        if not table_exists(conn, table):
            continue
        for (match_key,) in conn.execute(
            f'SELECT DISTINCT match_key FROM lake.main."{table}" ORDER BY match_key'  # noqa: S608 - a registered name
        ).fetchall():
            value = _match_rows(conn, table, columns[table], match_key, (*AUDIT_COLUMNS, KEY_COLUMN))
            add(section, f"{table}|{match_key}", value)
    return section


def _relation_rows(conn: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Part 5: the rows of each dbt relation, with all columns. No dbt model except the two run views names a
    column of the run or a clock. The tool reads each row of each relation."""
    section: dict[str, Any] = {}
    for name in dbt_relations():
        read = InputRead(name, f'SELECT * FROM lake.main."{name}"', with_provider=False)  # noqa: S608 - a model name
        found = conn.execute(sums_sql(read)).fetchone()
        count, upper, lower = (0, None, None) if found is None else found
        add(
            section,
            name,
            _content(int(count), None if upper is None else int(upper), None if lower is None else int(lower)),
        )
    return section


def _resolution_rows(conn: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Part 6: the review queue, the links and the pointers, without the columns that depend on the run. A link
    table has no column `entity`: the name of the table gives it."""
    section: dict[str, Any] = {}
    entities: dict[str, str | None] = {link_table(entity): entity for entity in ENTITIES}
    entities.update({"ops_review_queue": None, "ops_canonical_pointers": None})
    for table, entity in entities.items():
        for row in read_rows(conn, table):
            if table == "ops_canonical_pointers":
                records = f"{row['provider']}:{row['native_id']}"
            else:
                records = f"{row['provider_a']}:{row['native_id_a']}|{row['provider_b']}:{row['native_id_b']}"
            value = {name: content for name, content in row.items() if name not in RUN_COLUMNS[table]}
            add(section, f"{table}|{entity or row['entity']}|{records}", value)
    return section


def state_sections(
    conn: duckdb.DuckDBPyConnection, *, discovery: ResourceCaps | None = None
) -> dict[str, dict[str, Any]]:
    """The six parts of the state of the lake that `conn` has as `lake`, in their order. A lake that has not each
    dbt relation is refused: two states with the same gap would compare equal. `discovery` is the caps of each
    discovery query of part 1 (`discovered`)."""
    columns = _columns(conn)
    absent = [name for name in dbt_relations() if name not in columns]
    if absent:
        raise CompareError(f"the lake has no dbt relation {', '.join(absent)}: a state needs each of them")
    matches = _match_providers(conn)
    return {
        "part 1": _read_hashes(conn, discovery),
        "part 2": _stored_keys(conn, matches),
        "part 3": _bronze_rows(conn, columns, matches),
        "part 4": _output_rows(conn, columns),
        "part 5": _relation_rows(conn),
        "part 6": _resolution_rows(conn),
    }


def data_file_counts(conn: duckdb.DuckDBPyConnection, relations: Sequence[str]) -> dict[str, int | None]:
    """The number of current data files of each relation that is a table, and None for a view. A table whose rows
    are all stored in the catalog has 0."""
    counts: dict[str, int | None] = {}
    for name in relations:
        table = conn.execute(
            f"SELECT table_id FROM {_META}.ducklake_table WHERE table_name = ? AND end_snapshot IS NULL",  # noqa: S608 - a constant name
            [name],
        ).fetchone()
        if table is None:
            counts[name] = None
            continue
        files = conn.execute(
            f"SELECT count(*) FROM {_META}.ducklake_data_file WHERE table_id = ? AND end_snapshot IS NULL",  # noqa: S608 - a constant name
            [table[0]],
        ).fetchone()
        counts[name] = 0 if files is None else int(files[0])
    return counts


def _state(args: argparse.Namespace, out: TextIO) -> int:
    with opened_lake(args.env) as (conn, storage, version):
        sections = state_sections(conn, discovery=run_caps(storage))
        files = data_file_counts(conn, dbt_relations())
    # the file is written only after the lake was read as one version
    write_document(args.out, document("state", sections, info={"data_files": files}, version=version))
    lines = [
        f"{name}: {sections['part 5'][name]['rows']} rows, {count} data files"
        for name, count in files.items()
        if count is not None
    ]
    out.write("".join(f"{line}\n" for line in lines))
    return 0


def _run_starts(visits: Iterable[Mapping[str, Any]]) -> dict[str, datetime]:
    """The start of each run that recorded a visit: the first `started_at` of its rows of `ops_card_matches`."""
    starts: dict[str, datetime] = {}
    for row in visits:
        run, at = row["run_id"], row["started_at"]
        if run not in starts or at < starts[run]:
            starts[run] = at
    return starts


def _newest(starts: Mapping[str, datetime], before: datetime) -> str | None:
    earlier = [(at, run) for run, at in starts.items() if at < before]
    return max(earlier)[1] if earlier else None


def newest_run(conn: duckdb.DuckDBPyConnection, *, before: datetime) -> str | None:
    """The newest run with a visit that started before `before`, or None. The order of the runs is the order of
    `lakehouse.services.workflows`: the first `started_at` of the visits of a run, then the run id. A run that was
    killed counts when it recorded a visit, although it has no row in `ops_runs`."""
    return _newest(_run_starts(read_table(conn, "ops_card_matches")), before)


def _log_objects(log: Iterable[str]) -> list[dict[str, Any]]:
    """The JSON objects of the lines of the output of a run. A line that is no JSON object is passed over: dbt and
    the libraries print such lines."""
    found: list[dict[str, Any]] = []
    for line in log:
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            found.append(cast("dict[str, Any]", value))
    return found


def _verdict(passed: bool) -> str:
    return "yes" if passed else "no"


def run_check(conn: duckdb.DuckDBPyConnection, run_id: str, log: Iterable[str]) -> list[str]:
    """The checks of the run `run_id` as lines: the run and the run before it, each visit, each dbt model with the
    states of its lines in `log` (the output that the run printed), each error of the run, and the three verdicts.

    A visit is not against "no compute" when its outcome is `done`, or `empty` where each visit of the same match
    and card in the run before was `empty`. A model is built when it has one line or more and each line is `ok`."""
    visits = read_table(conn, "ops_card_matches")
    starts = _run_starts(visits)
    recorded = {row["run_id"]: row["started_at"] for row in read_table(conn, "ops_runs")}
    if run_id not in starts and run_id not in recorded:
        raise CompareError(f"the lake has no run {run_id}: no row in ops_runs and no visit in ops_card_matches")
    objects = _log_objects(log)
    if not any(found.get("run_id") == run_id for found in objects):
        raise CompareError(f"the log has no JSON line with the run id {run_id}: it is the output of another run")

    # the start of a run is its first visit; a run with no visit has only its row in `ops_runs`
    before = _newest(starts, starts[run_id] if run_id in starts else recorded[run_id])
    outcomes_before: dict[tuple[int, str], set[str]] = {}
    for row in visits:
        if row["run_id"] == before:
            outcomes_before.setdefault((row["match_key"], row["card"]), set()).add(row["outcome"])
    lines = [f"run {run_id}; the run before: {before or 'none'}"]
    mine = sorted((row for row in visits if row["run_id"] == run_id), key=lambda row: (row["match_key"], row["card"]))
    against = 0
    for row in mine:
        slot = (row["match_key"], row["card"])
        settled = row["outcome"] == "done" or (row["outcome"] == "empty" and outcomes_before.get(slot) == {"empty"})
        against += not settled
        mark = "" if settled else ' (against "no compute")'
        lines.append(f"visit {row['match_key']} {row['card']} {row['outcome']}{mark}")  # the card, not the step group

    states: dict[str, list[str]] = {name: [] for name in _models()}
    for found in objects:
        if found.get("msg") != _MODEL_LINE:
            continue
        model = found.get("model")
        if model not in states:
            raise CompareError(f"the log has a line of the dbt model {model!r}, which this release does not have")
        states[model].append(str(found.get("state")))
    built = [name for name, found in states.items() if found and all(state == "ok" for state in found)]
    lines.extend(f"model {name} {', '.join(found) if found else 'no line'}" for name, found in states.items())

    errors = [row for row in read_table(conn, "ops_errors") if row["run_id"] == run_id]
    # one line for each error: a message of more than one line must not make a line that reads as a verdict
    lines.extend(f"error {row['severity']} {row['kind']}: {' '.join(str(row['message']).split())}" for row in errors)

    if mine:
        lines.append(f"no compute: {_verdict(against == 0)} ({against} of {len(mine)} visits against it)")
    else:
        lines.append("no compute: no (the run recorded no visit)")  # a check must not pass on nothing
    lines.append(f"models built: {_verdict(len(built) == len(states))} ({len(built)} of {len(states)})")
    lines.append(f"dbt failed: {_verdict(any(row['kind'] == 'dbt_failed' for row in errors))}")
    return lines


def _run_check(args: argparse.Namespace, out: TextIO) -> int:
    log = args.log.read_text(encoding="utf-8", errors="replace").splitlines()  # before the lake opens
    with opened_lake(args.env) as (conn, _, _):
        lines = run_check(conn, args.run_id, log)
    out.write("".join(f"{line}\n" for line in lines))
    return 0


def stored_team_clusters(
    conn: duckdb.DuckDBPyConnection, records: Mapping[Provider, Sequence[EntityRecord]]
) -> dict[RecordRef, RecordRef]:
    """Each team record mapped to the canonical member of its cluster, by the team links that the lake stores, as
    `lakehouse.resolve.links` builds the clusters of a run. A link that names an absent record raises: the version is
    then not consistent, so no subcommand catches that error."""
    refs = [record.ref for found in records.values() for record in found]
    links = [
        Candidate.of(
            RecordRef(row["provider_a"], row["native_id_a"]),
            RecordRef(row["provider_b"], row["native_id_b"]),
            score=row["confidence"],
            layer=row["layer"],
            method=row["method"],
        )
        for row in read_rows(conn, link_table("team"))
    ]
    return resolve_clusters(refs, links)


def candidate_sections(conn: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]:
    """The candidate pairs of each entity, as the resolution of a run computes them from the records of the lake.
    The records go to the candidate function as `load_records` gives them, with no sort and no filter. The match
    candidates get the team clusters of the stored team links. A value holds numbers and the method, and no name."""
    sections: dict[str, dict[str, Any]] = {}
    for entity in ENTITIES:
        records = load_records(conn, entity)
        if entity == "competition":
            found = competition_candidates(records)
        elif entity == "team":
            found = team_candidates(records)
        elif entity == "player":
            found = player_candidates(records)
        else:
            found = match_candidates(records, stored_team_clusters(conn, load_records(conn, "team")))
        section: dict[str, Any] = {}
        for candidate in found:
            a, b = candidate.a, candidate.b
            value = {
                "score": float(candidate.score),  # as computed, with no rounding
                "layer": candidate.layer,
                "method": candidate.method,
                "runner_up": None if candidate.runner_up is None else float(candidate.runner_up),
            }
            add(section, f"{a.provider}:{a.native_id}|{b.provider}:{b.native_id}", value)
        sections[entity] = section
    return sections


def _row_count(conn: duckdb.DuckDBPyConnection, table: str) -> int:
    """The number of rows of a table of the lake; 0 for an absent table."""
    if not table_exists(conn, table):
        return 0
    found = conn.execute(f'SELECT count(*) FROM lake.main."{table}"').fetchone()  # noqa: S608 - a constant name
    return 0 if found is None else int(found[0])


def decision_counts(conn: duckdb.DuckDBPyConnection, storage: Storage) -> dict[str, int]:
    """The counts that say what a difference of the candidates could change: the measured bands, the stored links
    of each entity, the review queue, and the hand decisions (the must-links and the cannot-links)."""
    counts = {table: _row_count(conn, table) for table in _COUNTED_TABLES}
    decisions = DecisionStore(storage).load()  # a read: it takes no lock
    counts["hand_decisions"] = len(decisions.must_links) + len(decisions.cannot_links)
    return counts


def _candidates(args: argparse.Namespace, out: TextIO) -> int:
    with opened_lake(args.env) as (conn, storage, version):
        sections = candidate_sections(conn)
        counts = decision_counts(conn, storage)
    # the file is written only after the lake was read as one version
    write_document(args.out, document("candidates", sections, info={"counts": counts}, version=version))
    lines = [f"{entity}: {len(section)} candidates" for entity, section in sections.items()]
    lines.extend(f"{name}: {count}" for name, count in counts.items())
    out.write("".join(f"{line}\n" for line in lines))  # the counts only, and no record
    return 0


@dataclass(frozen=True)
class Backlog:
    """The backlog of a lake (D9 step 7). `records` maps `<card>|<match key>` to the state of the pair. `all_pairs`
    is the number of pairs that have a visit record, that a step would visit, or that are of kind 4. `stale` is the
    number of pairs of kind 2 that no step would visit now. `newest_visit` is the start of the newest visit."""

    records: dict[str, str]
    all_pairs: int
    stale: int
    newest_visit: datetime | None


def kind_of(state: str) -> int:
    """The kind of the state of a backlog record, 1 to 4, by the table of the kinds (D9 step 7)."""
    if state in _KIND_1:
        return 1
    if state == _NOT_REACHED:
        return 2
    if state == _NO_VISIT:
        return 3
    if state.startswith(_FOLLOWS):
        return 4
    raise CompareError(f"{state!r} is no state of a backlog record")


def _pair(card: str, match_key: int) -> str:
    return f"{card}|{match_key}"


def _spadl_cards() -> list[str]:
    return sorted(step.name for step in REGISTERED_COMPUTE_STEPS if isinstance(step, SpadlStep))


def _visitable(
    conn: duckdb.DuckDBPyConnection, discovery: ResourceCaps | None
) -> tuple[dict[str, frozenset[int]], frozenset[int]]:
    """For each card, the matches that its step would visit now, and the tracking matches. The matches come from
    the discovery query of the step itself. Each query runs as it is, one time, with the caps `discovery`
    (`discovered`). A query with an absent relation gives no pair. The relations come from `duckdb_columns()`,
    because `table_exists` sees no view."""
    relations = set(_columns(conn))
    results: dict[str, frozenset[int]] = {}

    def matches(sql: str, needed: Sequence[str]) -> frozenset[int]:
        if sql not in results:
            present = all(name in relations for name in needed)
            rows = discovered(conn, sql, discovery) if present else []
            results[sql] = frozenset(int(row[0]) for row in rows)
        return results[sql]

    found: dict[str, frozenset[int]] = {}
    for step in REGISTERED_COMPUTE_STEPS:  # the registry, so that a new step comes in by itself
        if isinstance(step, SpadlStep):
            found[step.name] = matches(spadl_discovery_sql(step.events_table), (step.events_table,))
            continue
        for name in step.code_modules:
            found[name] = matches(_DISCOVERY[name], _DISCOVERY_RELATIONS[_DISCOVERY[name]])
    return found, matches(TRACKING_DISCOVERY_SQL, _DISCOVERY_RELATIONS[TRACKING_DISCOVERY_SQL])


def read_backlog(conn: duckdb.DuckDBPyConnection, *, discovery: ResourceCaps | None = None) -> Backlog:
    """The backlog of the lake that `conn` has as `lake`. A pair has one record, with the first kind that fits, so
    the numbers of the four kinds add up to the backlog. `discovery` is the caps of each discovery query
    (`discovered`)."""
    visited = table_exists(conn, "ops_card_matches")
    newest: dict[tuple[str, int], tuple[str, str]] = {}
    starts: dict[str, datetime] = {}
    if visited:
        for card, match_key, outcome, run in conn.execute(_NEWEST_VISITS_SQL).fetchall():
            newest[(str(card), int(match_key))] = (str(outcome), str(run))
        # a killed run has visits and no row in `ops_runs`: it counts from its first visit
        starts = {str(run): at for run, at in conn.execute(_VISIT_STARTS_SQL).fetchall()}
    for row in read_table(conn, "ops_runs"):
        # a run with the status `skipped` did not get the lease and changed no table: it is no later run
        if row["status"] != "skipped":
            starts[row["run_id"]] = row["started_at"]
    latest = max(starts.values(), default=None)
    visitable, tracking = _visitable(conn, discovery)

    records: dict[str, str] = {}
    stale = 0
    for (card, match_key), (outcome, run) in newest.items():
        if outcome not in _SETTLED:
            records[_pair(card, match_key)] = outcome  # kind 1
        elif latest is not None and latest > starts[run]:  # a run started after the run of the newest visit
            records[_pair(card, match_key)] = _NOT_REACHED  # kind 2
            stale += match_key not in visitable.get(card, frozenset())
    pairs = set(newest)
    for card, matches in visitable.items():
        for match_key in matches:
            pairs.add((card, match_key))
            if (card, match_key) not in newest:
                records[_pair(card, match_key)] = _NO_VISIT  # kind 3

    # kind 4: the two match keys of a linked match are joined by the records of the canonical match
    pointers = table_exists(conn, "ops_canonical_pointers")
    spadl_cards = _spadl_cards()
    for match_key in sorted(tracking) if _LINE_BREAKING in visitable else ():
        if _pair(_LINE_BREAKING, match_key) in records:
            continue
        keys = match_record_keys(conn, match_key) if pointers else (match_key,)
        pending = [
            card for card in spadl_cards if any(records.get(_pair(card, key), "empty") != "empty" for key in keys)
        ]
        if pending:
            records[_pair(_LINE_BREAKING, match_key)] = f"{_FOLLOWS}{pending[0]}"
            pairs.add((_LINE_BREAKING, match_key))

    found = conn.execute(_NEWEST_VISIT_SQL).fetchone() if visited else None
    return Backlog(
        records=dict(sorted(records.items())),
        all_pairs=len(pairs),
        stale=stale,
        newest_visit=None if found is None else found[0],
    )


def backlog_lines(backlog: Backlog) -> list[str]:
    """The lines of `backlog`: the four kinds, all pairs, the pairs of kind 2 that no step would visit now, and
    one line for each card and state."""
    kinds = Counter(kind_of(state) for state in backlog.records.values())
    lines = [f"kind {kind} ({name}): {kinds[kind]}" for kind, name in KIND_NAMES.items()]
    lines.append(f"all pairs: {backlog.all_pairs} ({len(backlog.records)} in the backlog)")
    lines.append(f"kind 2 that no step would visit now: {backlog.stale}")
    states = Counter((record.rsplit("|", 1)[0], state) for record, state in backlog.records.items())
    lines.extend(f"{card} {state}: {count}" for (card, state), count in sorted(states.items()))
    return lines


def refuse_waiting_failures(storage: Storage) -> None:
    """Refuse while a failure record of a run waits. A run that failed before its history row can have published
    source data, and it is not in `ops_runs` until the next run records it. Kind 2 would then miss that run."""
    waiting = [record.run_id for record in list_failure_records(storage)]
    if waiting:
        raise CompareError(f"a failed run waits for the next run to record it in ops_runs: {', '.join(waiting)}")


def _backlog(args: argparse.Namespace, out: TextIO) -> int:
    with opened_lake(args.env) as (conn, storage, version):
        refuse_waiting_failures(storage)  # first: it reads nothing of a lake whose history is not complete
        backlog = read_backlog(conn, discovery=run_caps(storage))
    section: dict[str, Any] = {}
    for record, state in backlog.records.items():
        add(section, record, state)
    newest = None if backlog.newest_visit is None else backlog.newest_visit.astimezone(UTC).isoformat()
    # the file is written only after the lake was read as one version
    write_document(args.out, document("backlog", {"backlog": section}, info={"newest_visit": newest}, version=version))
    out.write("".join(f"{line}\n" for line in backlog_lines(backlog)))
    return 0


def _canonical_spadl_cards() -> frozenset[str]:
    """The SPADL cards whose step also reads by the canonical match key. The IDSSE step reads `fct_match_params` by
    it, so its reasons come from each record of its canonical match, as for a tracking card."""
    return frozenset(
        step.name
        for step in REGISTERED_COMPUTE_STEPS
        if isinstance(step, SpadlStep) and any("canonical_match_key" in read.sql for read in step.reads)
    )


def _card_canonical(conn: duckdb.DuckDBPyConnection, card: str, match_key: int) -> int | None:
    """The canonical match key by which the step of a card reads; None for a SPADL card that reads its own provider
    record only. A tracking card visits the canonical key. A SPADL card visits the key of the provider record."""
    if card not in _spadl_cards():
        return match_key
    if card not in _canonical_spadl_cards():
        return None
    if not table_exists(conn, "ops_canonical_pointers"):
        return match_key
    found = conn.execute(
        "SELECT canonical_key FROM lake.main.ops_canonical_pointers WHERE entity = 'match' AND record_key = ?",
        [match_key],
    ).fetchone()
    return match_key if found is None else int(found[0])


def record_keys(conn: duckdb.DuckDBPyConnection, card: str, match_key: int) -> tuple[int, ...]:
    """The match records whose changes can be a reason for a visit of `card` and `match_key`: the records of the
    canonical match for a card that reads by the canonical key, and the match key alone for another card."""
    canonical = _card_canonical(conn, card, match_key)
    if canonical is None or not table_exists(conn, "ops_canonical_pointers"):
        return (match_key,)
    return match_record_keys(conn, canonical)


class _Reasons:
    """The reasons that the records of one run show for a visit (D9 step 7), without the backlog."""

    def __init__(self, conn: duckdb.DuckDBPyConnection, run_id: str) -> None:
        self._conn = conn
        self._steps: dict[str, set[int]] = {}
        if table_exists(conn, "ops_match_steps"):
            rows = conn.execute(
                "SELECT outcome, match_key FROM lake.main.ops_match_steps WHERE run_id = ?", [run_id]
            ).fetchall()
            for outcome, match_key in rows:
                self._steps.setdefault(str(outcome), set()).add(int(match_key))
        self._visibility: set[int] = set()
        if table_exists(conn, "ops_visibility_changes"):
            rows = conn.execute(
                "SELECT match_key FROM lake.main.ops_visibility_changes WHERE run_id = ?", [run_id]
            ).fetchall()
            self._visibility = {int(row[0]) for row in rows}
        # the moves of the run are read first: with no move of an entity, no bronze table is read for it
        self._moves: dict[str, list[dict[str, Any]]] = {}
        for row in read_rows(conn, "ops_pointer_moves"):
            if row["run_id"] == run_id:
                self._moves.setdefault(row["entity"], []).append(row)
        self._held: dict[tuple[int, str], bool] = {}
        self._match_records: dict[int, dict[str, Any]] | None = None
        self._bronze: tuple[dict[str, list[str]], dict[int, str]] | None = None

    def of(self, card: str, match_key: int) -> list[str]:
        """The reasons of one visit, in the order of D9 step 7."""
        records = record_keys(self._conn, card, match_key)
        found: list[str] = []
        if any(key in self._steps.get("added", ()) for key in records):
            found.append("new match")
        if any(key in self._steps.get("changed", ()) for key in records):
            found.append("changed source data")
        if any(key in self._steps.get("moved", ()) or key in self._visibility for key in records):
            found.append("changed visibility")
        # a record that left the match is in no list of its records: the move names the canonical key of the card
        canonical = _card_canonical(self._conn, card, match_key)
        if any(
            move["record_key"] in records
            or (canonical is not None and canonical in (move["old_canonical_key"], move["new_canonical_key"]))
            for move in self._moves.get("match", ())
        ):
            found.append("moved match pointer")
        for entity in _RECORD_COLUMNS:
            moved = frozenset(int(move["record_key"]) for move in self._moves.get(entity, ()))
            if moved and any(self._holds(key, entity, moved) for key in records):
                found.append(f"moved {entity} pointer")
        return found

    def _holds(self, record_key: int, entity: str, moved: frozenset[int]) -> bool:
        """Whether the match record holds one of the moved keys of `entity`: in its row of `ops_entity_records`, or
        in a key column of a bronze table of its provider. So a tracked player with no action is found."""
        slot = (record_key, entity)
        if slot not in self._held:
            self._held[slot] = self._in_record(record_key, entity, moved) or self._in_bronze(record_key, entity, moved)
        return self._held[slot]

    def _in_record(self, record_key: int, entity: str, moved: frozenset[int]) -> bool:
        if self._match_records is None:
            rows = read_rows(self._conn, "ops_entity_records", entity="match")
            self._match_records = {int(row["record_key"]): row for row in rows}
        row = self._match_records.get(record_key)
        return row is not None and any(row[column] in moved for column in _RECORD_COLUMNS[entity])

    def _in_bronze(self, record_key: int, entity: str, moved: frozenset[int]) -> bool:
        if self._bronze is None:
            self._bronze = (_columns(self._conn), _match_providers(self._conn))
        columns, providers = self._bronze
        provider = providers.get(record_key)
        if provider is None:
            return False  # a match of a listing with no file: it has no bronze row
        for table, names in columns.items():
            if not table.startswith(f"{provider}_") or "match_key" not in names:
                continue
            for column in names:
                if entity not in column or not column.endswith("_key"):
                    continue
                found = self._conn.execute(
                    f'SELECT 1 FROM lake.main."{table}" WHERE match_key = ? '  # noqa: S608 - names of the catalog
                    f'AND list_contains(CAST(? AS BIGINT[]), "{column}") LIMIT 1',
                    [record_key, sorted(moved)],
                ).fetchone()
                if found is not None:
                    return True
        return False


def reasons(conn: duckdb.DuckDBPyConnection, run_id: str, card: str, match_key: int) -> list[str]:
    """The reasons that the records of the run `run_id` show for a visit of `card` and `match_key`, without the
    backlog. A changed listing gives no reason: `ops_listings` records the change for the whole listing and names
    no match, and a reason for each match of the listing would hide a real finding."""
    return _Reasons(conn, run_id).of(card, match_key)


def computed_lines(conn: duckdb.DuckDBPyConnection, run_id: str, backlog: Document) -> list[str]:
    """The lines of `computed`: one line for each visit of the run whose outcome is not `done`, with its reasons,
    then the number of visits that pass only by a backlog kind 2, 3 or 4, and the verdict. The lines hold keys,
    cards, outcomes and reasons, and no name."""
    if backlog["kind"] != "backlog":
        raise CompareError(f"the file is of the kind {backlog['kind']}: computed needs a backlog file")
    records = backlog["sections"]["backlog"]
    visits: list[Any] = []
    if table_exists(conn, "ops_card_matches"):
        visits = conn.execute(_RUN_VISITS_SQL, [run_id]).fetchall()
    if not visits and not any(row["run_id"] == run_id for row in read_table(conn, "ops_runs")):
        raise CompareError(f"the lake has no run {run_id}: no row in ops_runs and no visit in ops_card_matches")
    newest: str | None = backlog["info"]["newest_visit"]
    if newest is not None:
        limit = datetime.fromisoformat(newest)
        old = sum(1 for visit in visits if visit[3] <= limit)
        if old:
            raise CompareError(
                f"the backlog is newer than the run {run_id}: it holds visits up to {newest}, "
                f"and {old} of the {len(visits)} visits of the run are not later"
            )

    lines = [f"run {run_id}; the backlog holds visits up to {newest or 'none'}"]
    found_by = _Reasons(conn, run_id)
    computed = [
        (int(match_key), str(card), str(outcome)) for match_key, card, outcome, _ in visits if outcome != "done"
    ]
    marked = none = 0
    for match_key, card, outcome in computed:
        found = found_by.of(card, match_key)
        state = records.get(_pair(card, match_key))
        mark = ""
        if state is not None:
            if not found and kind_of(state) != 1:
                mark = f" (only by backlog kind {kind_of(state)})"
                marked += 1
            found.append(f"backlog ({state})")
        none += not found
        lines.append(f"computed {match_key} {card} {outcome}: {', '.join(found) if found else 'no reason found'}{mark}")
    lines.append(f"only by backlog kind 2, 3 or 4: {marked}")
    if visits:
        lines.append(f"each computed match has a reason: {_verdict(none == 0)} ({none} of {len(computed)} have none)")
    else:
        lines.append("each computed match has a reason: no (the run recorded no visit)")  # no pass on nothing
    return lines


def _computed(args: argparse.Namespace, out: TextIO) -> int:
    backlog = read_document(args.backlog)  # before the lake opens
    with opened_lake(args.env) as (conn, _, _):
        lines = computed_lines(conn, args.run_id, backlog)
    out.write("".join(f"{line}\n" for line in lines))
    return 0


def static_sections(env: Mapping[str, str]) -> dict[str, dict[str, Any]]:
    """The key part of each registered compute step, and the `SILLY_KICKS_*` variables of `env`: such a variable can
    change what a step computes, so a difference of them is a difference."""
    parts: dict[str, Any] = {}
    for step in REGISTERED_COMPUTE_STEPS:  # the registry, so that a new step comes in by itself
        for name, modules in step.code_modules.items():
            add(parts, name, static_part(modules))
    variables = {name: value for name, value in sorted(env.items()) if name.startswith("SILLY_KICKS_")}
    return {"static part": parts, "silly_kicks variables": variables}


def _static_part(args: argparse.Namespace, out: TextIO) -> int:
    content = document("static-part", static_sections(args.env), info={}, version=None)
    out.write(_text(content))
    if args.out is not None:
        write_document(args.out, content)
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="compare_locks.py", description="The proofs of a dependency bump (D11).")
    commands = parser.add_subparsers(dest="command", required=True)
    diff = commands.add_parser("diff", help="compare two documents of one kind")
    diff.add_argument("a", type=Path)
    diff.add_argument("b", type=Path)
    diff.set_defaults(run=_diff)
    static = commands.add_parser("static-part", help="the key part of each registered compute step")
    static.add_argument("--out", type=Path, help="also write the document to this file")
    static.set_defaults(run=_static_part)
    state = commands.add_parser("state", help="the state of the published version of a lake")
    state.add_argument("--out", type=Path, required=True, help="write the document to this file")
    state.set_defaults(run=_state)
    backlog = commands.add_parser("backlog", help="the pairs of a match and a card of a lake that are not settled")
    backlog.add_argument("--out", type=Path, required=True, help="write the document to this file")
    backlog.set_defaults(run=_backlog)
    computed = commands.add_parser("computed", help="the reasons of each computed match of one run of a lake")
    computed.add_argument("--run", dest="run_id", required=True, help="the id of the run")
    computed.add_argument("--backlog", type=Path, required=True, help="the backlog file from before the run")
    computed.set_defaults(run=_computed)
    candidates = commands.add_parser("candidates", help="the candidate pairs of the resolution of a lake")
    candidates.add_argument("--out", type=Path, required=True, help="write the document to this file")
    candidates.set_defaults(run=_candidates)
    check = commands.add_parser("run-check", help="the checks of one run of a lake")
    # `run` is the function of the subcommand, so the run id has another name
    check.add_argument("--run", dest="run_id", required=True, help="the id of the run")
    check.add_argument("--log", type=Path, required=True, help="the file with the output that the run printed")
    check.set_defaults(run=_run_check)
    paths = commands.add_parser("paths", help="the paths that the catalog of a lake stores")
    paths.add_argument("--root", type=Path, required=True, help="the folder that must hold each stored path")
    paths.set_defaults(run=_paths)
    return parser


class _StandardOutput:
    """The standard output of the process at the time of each write. `start_process` puts a stream that masks the
    secret values in the place of `sys.stdout`, so a subcommand that opens a lake must not keep the stream that was
    there before."""

    def write(self, text: str) -> int:
        return sys.stdout.write(text)


def main(
    argv: Sequence[str] | None = None, *, env: MutableMapping[str, str] | None = None, out: TextIO | None = None
) -> int:
    """Run one subcommand. `env` is the environment that a subcommand reads (the default is that of the process)."""
    args = _parser().parse_args(argv)
    args.env = os.environ if env is None else env
    stream = cast("TextIO", _StandardOutput()) if out is None else out
    try:
        return int(args.run(args, stream))
    except (CompareError, LakehouseError, OSError) as exc:
        stream.write(f"refused: {type(exc).__name__}: {exc}\n")
        return _REFUSED


if __name__ == "__main__":
    sys.exit(main())
