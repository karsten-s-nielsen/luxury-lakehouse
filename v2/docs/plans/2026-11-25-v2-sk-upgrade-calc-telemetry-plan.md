# v2 silly-kicks 4.145.0 Upgrade, Calc-Layer Telemetry and the AI/ML Workflows Page — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: use `superpowers:executing-plans`. The author session implements this
> plan inline, task by task. Subagents and worktrees are not used (owner rule). Steps use checkbox (`- [ ]`) syntax
> for tracking.

**Status:** APPROVED by the owner on 2026-11-25. Reviewers A and B approved round 3 (sha256
`55fcf81c872cca059d8cf4c2315cab11bbf52c3304ec91c87df8ccee295ab105`). After that approval only this status line
changed. Both review rounds are answered in the last two sections.

**Goal:** Move v2 to silly-kicks 4.145.0, make the calc layer report through the OpenTelemetry seam into the lake,
and fill the AI/ML Workflows page from that data.

**Architecture:** The compute driver (`compute/base.py`) opens one span per step and per match visit and gives each
step a visit recorder for times and item counts. An exporter sink turns the span events into rows of three lake
tables, drained before every catalog publish. Two gold views and a typed `WorkflowService` feed the page. The
upgrade replaces three private silly-kicks imports with public batch functions and rebuilds the idsse SPADL input on
the DFL event contract.

**Tech Stack:** Python 3.12, uv, DuckDB 2.0.0 with DuckLake, dbt (in-process), OpenTelemetry API and SDK 1.45.2,
silly-kicks 4.145.0, numba, Taipy GUI, pytest, ruff, pyright, import-linter.

**Spec:** `v2/docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md` (approved by the owner on 2026-11-25;
sha256 `b25d6b13020654947020f1bcd6454b3548c5fb53926140489715ed32bf1b3c7f`). Section names such as "A4", "B7" or
"§8 item 14" in this plan are sections of that spec. The executor reads both documents.

**Branch:** `feat/v2-sk-upgrade-calc-telemetry`. **Ledger:**
`.superpowers/sdd/2026-11-25-v2-sk-upgrade-calc-telemetry-plan/progress.md` (one line per finished step, with the
command and its result).

## Global Constraints

- **One commit for the cycle.** No task commits. Task 28 shows the diff and asks the owner. A push, a pull request
  and a merge each need their own owner approval.
- **Where things run.** The AI-PC runs only `ruff`, `pyright`, `lint-imports` and targeted unit tests. Every heavy
  job runs on the Mac (`karsten@192.168.68.59`, code at `/Volumes/Development/lakehouse/v2`): the default pytest tier,
  the bench tier, every run on the Mac lake. Source `/Volumes/Development/lakehouse/env.sh` before each Mac command.
  Unset `LAKEHOUSE_ENCRYPTION_KEY` before pytest, but not before the bench.
- **Mac sync.** Use `D:\Temp\claude-skunk\scratch\mac_sync_verify.sh` only (the archive of the root tree with the path
  `v2`, then a hash check of every file). Never sync while a run is live on the Mac.
- **Secrets.** No secret value is read, printed or typed. HF jobs get secrets by name (`--secrets NAME`).
- **silly-kicks** is never edited from this session. The pin is exactly `silly-kicks[parse-dfl]==4.145.0`; `uv.lock`
  stays at revision 5. The v1 tree (`src/`, `hf_taipy_app/`) does not change.
- **Names are registered first.** A span, event, metric, attribute or resource-attribute name is added to its
  registry in `telemetry.py` before any code uses it, as a literal at every call site (ADR-009).
- **Digest rule.** No module on a digested list (`TRACKING_CODE_MODULES`, `SPADL_CODE_MODULES`, `PITCH_CODE_MODULES`,
  `SHAPE_CODE_MODULES`, `LINE_BREAKING_CODE_MODULES`) imports `lakehouse.telemetry`.
- **Fixed numbers from the spec.** Lists: 30 last runs of a card, 500 matches of one run of a card. Page budget: 3 s
  first load, 500 ms cached. Baseline of a timing limit: the last 7 comparable runs, at least 3, at least 5 matches
  each. Lease: 10 minutes plus 2 minutes grace. Calibration margin: 25 % or more.
- **Every new guard is seen failing first** (spec §8). The step that adds a guard names the failure it must show.
- **TDD.** Each code step follows its test step. A test that passes before its code exists is wrong; fix the test.
- **A STOP gate ends the task.** Record the evidence in the ledger, report to the owner, and wait. Do not continue
  with a later task that depends on the stopped one.
- **Value changes are named** (A9). Each changed expected value or golden file cites its cause: ADR-133, or an
  ADR-137 rule (for example R14).
- **Prose** in code comments, docs and commit text is Simplified Technical English. Lines are 120 characters or
  fewer.

**The gate commands** (from `v2/`):

| Name in this plan | Command | Where |
|---|---|---|
| static gate | `uv run ruff check . && uv run ruff format --check . && uv run pyright && uv run lint-imports && uv run python scripts/pip_audit.py` | AI-PC |
| unit test | `uv run pytest <path>::<test> -q` | AI-PC |
| default tier | `uv run pytest -m "not live and not hf and not bench" -q` | Mac |
| bench tier | `uv run pytest -m bench -q` (with the encryption key set) | Mac |

## Review Focus

The spec does not name these cases, and a user will meet them. Each line has a test in the task that owns the code.

1. **A card with no run, or a step that visits no match** (a provider that was never ingested). Expected: the step
   still gets its `ops_card_runs` row with zero matches; a card with no row shows "not run", "never run" and "not
   priced", never a zero cost or an error. Tests in Tasks 14, 17, 20 and 21.
2. **A dbt build with no usable timing**: `run_results.json` is missing, or a model has status `skipped` and no
   timing. Expected: no span for that model, one warning line, and the card shows "no telemetry for this run". Test
   in Task 15.
3. **Text from data inside the static SVG and the tables**: a match label or a warning class name with `<`, `&` or a
   quote. Expected: escaped text, a valid SVG, no script. Tests in Task 21.
4. **The previous run of a card was interrupted or failed.** Expected: "what changed" and the timing baseline use
   only earlier runs that have an `ops_card_runs` row; an `open` run is never a baseline. Tests in Tasks 17 and 18.
5. **A window edge.** A run that starts before the 30-day edge and ends after it, and a run at exactly 30 days.
   Expected: the window is on the run's start time, inclusive at 30 days, in UTC. Test in Task 20.

## File Map

New files (all under `v2/`):

| File | Responsibility |
|---|---|
| `src/lakehouse/platform_info.py` | The platform resolver, the processor facts, the resource attributes (B12). |
| `src/lakehouse/compute/recorder.py` | The visit recorder: time split and item counts of one match visit (B5). Infra. |
| `src/lakehouse/compute/tuning.py` | The wave and chunk sizes of the tracking scorers (A6, A7). Infra. |
| `src/lakehouse/card_rows.py` | The exporter's second sink: buffers card rows and drains them into the three tables (B7). |
| `src/lakehouse/runs/budget.py` | The budget rule against the job's own limit (R4). |
| `src/lakehouse/runs/limits.py` | The limit check at the run end (B13). |
| `src/lakehouse/services/workflows.py` | `WorkflowService` (C1). |
| `src/lakehouse/ui/pages/_workflows_data.py` | Row and text builders of the page (C3, C4, C8). |
| `src/lakehouse/ui/pages/_workflows_charts.py` | Pure SVG builders: timeline, distribution, trend (C3, C4). |
| `dbt/models/gold/fct_workflow_matches.sql`, `fct_workflow_runs.sql` | The read model (B10). |
| `docs/adrs/ADR-019-calc-layer-telemetry.md` | The telemetry model and the page's data contract (§9). |

Changed files, by responsibility:

| File | Change |
|---|---|
| `pyproject.toml`, `uv.lock` | The pin (A1) and the version. |
| `src/lakehouse/compute/backend.py` | Public backend API (A2). |
| `src/lakehouse/compute/spadl_actions.py` | `cross_native`, the three adapters, the kept reports (A4). Digested. |
| `src/lakehouse/compute/line_breaking.py`, `pitch_control.py`, `shape_graphs.py` | Public and batch functions (A5 to A7). Digested. |
| `src/lakehouse/compute/tracking_steps.py` | Recorder calls, wave and chunk loops (A6, A7, B5). Digested. |
| `src/lakehouse/compute/base.py` | Spans, events, warning counts, the checkpoint at the end of a visit (B2 to B4, B7). Infra. |
| `src/lakehouse/compute/registry.py`, `src/lakehouse/cards/slice.py`, `cards/model.py` | Re-entry and card fields (A8, C5). |
| `src/lakehouse/compute/input_key.py` | `_INFRA_REASONS` gains `lakehouse.compute.recorder`. |
| `src/lakehouse/telemetry.py`, `telemetry_export.py` | Registries, seam functions, resource, second sink (B6, B7). |
| `src/lakehouse/observability.py`, `cli.py` | The log object's hold rule, the failure rule, the rate table (B8, B9, B12). |
| `src/lakehouse/runs/run.py`, `runs/history.py`, `runs/dbt.py` | Run context, drain, dbt model spans, tables, budget, limit check. |
| `src/lakehouse/storage/lease.py`, `services/runs.py` | The lease status reader; running or interrupted (B10). |
| `src/lakehouse/ui/pages/workflows.py`, `_workflows_dag.py`, `ui/shell.py` | The page (C3, C4). |
| `dbt/models/gold/_gold__models.yml`, `_ops__sources.yml`, `fct_actions.sql`, `dbt/models/staging/compute/*` | Contracts and `cross_native`. |
| `tests/…` | Named in each task. |
| `docs/…`, `AGENTS.md`, `architecture.dsl`, `architecture.html` | Task 25. |

---

## Phase 0 — Base and facts

### Task 0: Branch base and ledger

**Files:** Create the ledger file (outside `v2/`, not committed).

- [ ] **Step 1: Check the base.** Run `gh pr view 662 --json state --jq .state`.
  - `MERGED`: run `git fetch origin main`, then move the branch to `origin/main`
    (`git checkout feat/v2-sk-upgrade-calc-telemetry && git reset --keep origin/main`). The branch holds no commit of
    its own, so nothing is lost; the untracked spec and plan stay.
  - `OPEN`: STOP gate. Ask the owner to merge pull request #662 first. The cycle must start from `main`.
- [ ] **Step 2: Confirm the base.** `git log --oneline -1` shows the merge of #662, and
  `grep -n "opentelemetry-api==1.45.2" v2/pyproject.toml` finds one line.
- [ ] **Step 3: Start the ledger** with the plan's sha256, the spec's sha256 and the base commit.

### Task 1: The values of the platform's variables (R7)

**Files:** None in the repo. Log: `D:\Development\_handoffs\v2-sk-upgrade-calc-telemetry\2026-11-25-hf-values.log`.

- [ ] **Step 1: Run one read-only job** on the job image Space, flavour `cpu-basic`, with no secret:
  `hf jobs run --flavor cpu-basic --timeout 600 <job image> python -c "import os; [print(k, repr(os.environ.get(k)))
  for k in ('HF_JOB_FLAVOR', 'HF_JOB_TIMEOUT', 'CPU_CORES')]"`. The image name is in the memory note
  `project_v2_hf_production_topology.md`; read it there and do not guess it.
- [ ] **Step 2: Compare with R7.** Expected: `HF_JOB_FLAVOR` is `'cpu-basic'`; `HF_JOB_TIMEOUT` is `'600'`;
  `CPU_CORES` is a whole number (`'2'`).
- [ ] **Step 3: STOP gate.** If a value has another form, stop. The spec is amended before Tasks 13 and 18.
- [ ] **Step 4:** Save the log and record the three values in the ledger.

### Task 2: The five other releases (spec §3)

**Files:** None in the repo.

- [ ] **Step 1:** Read the `CHANGELOG.md` entries of silly-kicks 4.141.0 to 4.143.x and any other release between
  4.139.1 and 4.145.0 that the spec's table does not list (copy at `D:\Temp\claude-skunk\sk-4.145.0\CHANGELOG.md`,
  from tag `v4.145.0`).
- [ ] **Step 2:** For each entry, search v2 for the changed name:
  `git grep -n "<name>" -- v2/src v2/tests`. Record each name and its hit count in the ledger.
- [ ] **Step 3: STOP gate.** If an entry changes a function that v2 calls and the spec does not cover it, stop.

---

## Phase 1 — The pin and the visit contract

After Task 3 the unit tests of the SPADL, line_breaking and shape_graphs modules can be red, because the library
changed under them. Each task of Phase A makes its own tests green. The default tier runs first at Task 11.

### Task 3: The pin and the backend guard (A1, A2)

**Files:**
- Modify: `pyproject.toml` (the `silly-kicks` line), `uv.lock`
- Modify: `src/lakehouse/compute/backend.py`, `src/lakehouse/runs/run.py` (the `"compute backend"` line)
- Test: `tests/unit/test_compute_backend.py`

**Interfaces:**
- Produces: `backend.numba_active() -> bool` (unchanged meaning), `backend.pitch_control_backend() -> str`,
  `backend.backend_report() -> dict[str, str]` (the silly-kicks function, re-exported).

- [ ] **Step 1: Change the pin** to `"silly-kicks[parse-dfl]==4.145.0"`, set `version = "0.2.0"` (plan decision
  13), and run `uv lock --upgrade-package silly-kicks`. Expected: `grep -n '^revision' uv.lock` prints
  `revision = 5`. If the revision differs: discard that lock, build it on the Mac with the Mac's uv, copy it back,
  and run `uv lock --check` here. If the Mac's lock has another revision too, STOP.
- [ ] **Step 2: Record the lock diff** in the ledger:
  `git diff v2/uv.lock | grep -E '^[-+](name|version) '`. Run `uv sync --locked`, then:

  ```bash
  uv run python -c "import numba, numpy, silly_kicks.backends as b; \
  print(numba.__version__, numpy.__version__, b.backend_report())"
  ```

  Expected: no import error, and `PITCH_CONTROL` is `numba`. A numba that refuses the installed numpy is a STOP gate.
- [ ] **Step 3: Write the failing tests** (replace the tests of the private flag):

```python
def test_numba_active_asks_the_public_api_for_the_pitch_control_family(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    monkeypatch.setattr(backend, "active_backend", lambda family: seen.append(family) or "numba")
    assert backend.numba_active() is True
    assert seen == ["PITCH_CONTROL"]


def test_numba_active_is_false_on_the_forced_numpy_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(backend, "active_backend", lambda family: "numpy")
    assert backend.numba_active() is False
    assert backend.pitch_control_backend() == "numpy"


def test_a_missing_numba_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(family: str) -> str:
        raise NumbaUnavailableError("numba cannot be imported")

    monkeypatch.setattr(backend, "active_backend", missing)
    with pytest.raises(NumbaUnavailableError):
        backend.numba_active()


def test_the_run_environment_uses_numba() -> None:  # the environment guard of the last cycle, on the public API
    assert backend.pitch_control_backend() == "numba"
```

- [ ] **Step 4: Run them.** `uv run pytest tests/unit/test_compute_backend.py -q`. Expected: an import error for
  `_spearman._HAS_NUMBA` or `AttributeError: active_backend`.
- [ ] **Step 5: Implement** in `backend.py`: import `NumbaUnavailableError`, `active_backend` and `backend_report`
  from `silly_kicks.backends`; `pitch_control_backend()` returns `active_backend("PITCH_CONTROL")`; `numba_active()`
  returns `pitch_control_backend() == "numba"`. Delete the private import and rewrite the module docstring.
  In `run.py`, the `"compute backend"` line keeps `run_id` and `numba` and gains the field `backends` with
  `backend_report()`.
- [ ] **Step 6: Run the tests.** Expected: 4 passed. Run `uv run pyright src/lakehouse/compute/backend.py`.

### Task 4: The visit recorder and the `produce` contract (B5, without emission)

**Files:**
- Create: `src/lakehouse/compute/recorder.py`
- Modify: `src/lakehouse/compute/base.py`, `tracking_steps.py`, `spadl_actions.py`, `input_key.py` (`_INFRA_REASONS`)
- Test: `tests/unit/test_compute_recorder.py` (new), `tests/unit/test_compute_write_loop.py`,
  `tests/unit/test_input_key.py`

**Interfaces:**
- Produces, in `recorder.py`:

```python
PhaseName = Literal["check", "build", "score", "write"]
ItemKind = Literal["input", "excluded", "rejected", "warning"]


@dataclass(frozen=True)
class ItemCount:
    card: str
    kind: ItemKind
    reason: str  # "" for the kind "input"
    items: int


class Visit:
    """The time split and the item counts of one match visit of a step or a step group."""

    def __init__(self, cards: Sequence[str], *, clock: Callable[[], float] = time.perf_counter) -> None: ...
    def phase(self, name: PhaseName, *cards: str) -> AbstractContextManager[None]: ...  # equal split among `cards`
    def count(self, card: str, kind: ItemKind, reason: str, items: int) -> None: ...  # adds to earlier counts
    def milliseconds(self, card: str) -> dict[PhaseName, int]: ...  # all four keys, 0 when a phase did not run
    def counts(self) -> tuple[ItemCount, ...]: ...  # sorted by card, kind, reason; a zero sum is kept for "input"


NO_VISIT: Final[Visit]  # for a call outside the driver: it accepts every card name and keeps nothing
```

- Changes: `run_per_match_group(..., produce: Callable[[Any, int, Visit], Mapping[str, GroupResult]], ...)` and
  `run_per_match_bronze(..., produce: Callable[[Any, int, Visit], MatchBronze | SkipReason], ...)`. A card name
  that is not one of the visit's cards raises `ValueError`.
- The `"compute match"` log line gains `check_ms`, `build_ms`, `score_ms` and `write_ms`. Its other fields stay.

- [ ] **Step 1: Write the failing recorder tests** in `tests/unit/test_compute_recorder.py`:

```python
class _Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_a_shared_phase_is_split_equally_among_its_cards() -> None:
    clock = _Clock()
    visit = Visit(("pitch_control", "shape_graphs"), clock=clock)
    with visit.phase("build", "pitch_control", "shape_graphs"):
        clock.now += 0.100
    assert visit.milliseconds("pitch_control")["build"] == 50
    assert visit.milliseconds("shape_graphs")["build"] == 50


def test_the_four_times_of_a_card_are_its_process_time() -> None:
    clock = _Clock()
    visit = Visit(("line_breaking",), clock=clock)
    for name, seconds in (("check", 0.010), ("build", 0.200), ("score", 0.300), ("write", 0.040)):
        with visit.phase(name, "line_breaking"):
            clock.now += seconds
    assert visit.milliseconds("line_breaking") == {"check": 10, "build": 200, "score": 300, "write": 40}


def test_a_phase_that_raises_still_counts_its_time() -> None:
    clock = _Clock()
    visit = Visit(("a",), clock=clock)
    with pytest.raises(RuntimeError), visit.phase("score", "a"):
        clock.now += 0.020
        raise RuntimeError("scorer failed")
    assert visit.milliseconds("a")["score"] == 20


def test_counts_add_by_card_kind_and_reason() -> None:
    visit = Visit(("spadl_actions:idsse",))
    visit.count("spadl_actions:idsse", "input", "", 1500)
    visit.count("spadl_actions:idsse", "rejected", "unrecognized_event", 2)
    visit.count("spadl_actions:idsse", "rejected", "unrecognized_event", 3)
    assert visit.counts() == (
        ItemCount("spadl_actions:idsse", "input", "", 1500),
        ItemCount("spadl_actions:idsse", "rejected", "unrecognized_event", 5),
    )


def test_a_card_outside_the_visit_is_refused() -> None:
    with pytest.raises(ValueError, match="not a card of this visit"):
        Visit(("a",)).count("b", "input", "", 1)
```

- [ ] **Step 2: Run them.** Expected: `ModuleNotFoundError: lakehouse.compute.recorder`.
- [ ] **Step 3: Implement `recorder.py`.** It imports only the standard library. Add
  `"lakehouse.compute.recorder": "times and counts a visit; it never shapes an output value"` to `_INFRA_REASONS`.
- [ ] **Step 4: Run them.** Expected: 5 passed.
- [ ] **Step 5: Write the failing driver test** in `tests/unit/test_compute_write_loop.py`:

```python
def test_the_driver_gives_produce_a_visit_and_logs_the_time_split(caplog: pytest.LogCaptureFixture) -> None:
    seen: list[Visit] = []

    def produce(row: Any, match_key: int, visit: Visit) -> MatchBronze | SkipReason:
        seen.append(visit)
        with visit.phase("check", "step_a"):
            pass
        return SkipReason.DONE

    # run_per_match_bronze over two matches, with the fake catalog of this file
    ...
    assert len(seen) == 2 and seen[0] is not seen[1]
    lines = [r for r in caplog.records if r.msg == "compute match"]
    assert all({"check_ms", "build_ms", "score_ms", "write_ms"} <= set(vars(r)) for r in lines)
    assert all(r.outcome == "done" for r in lines)
```

  Add a second test, `test_a_written_member_has_its_write_time`, that returns a `MatchBronze` with a fake writer and
  asserts `write_ms >= 0` and that the other members of a group keep `write_ms == 0`.
- [ ] **Step 6: Run them.** Expected: `TypeError: produce() missing 1 required positional argument: 'visit'`.
- [ ] **Step 7: Implement in `base.py`.** The loop makes one `Visit((m.step for m in members))` for each match,
  passes it to `produce`, and wraps each member's `_write_match_bronze` call in `visit.phase("write", member.step)`.
  `_log_match` takes the visit and adds the four fields. Update `run_per_match_bronze` (`produce_one` passes the
  visit on).
- [ ] **Step 8: Use the visit in the steps.**
  - `tracking_steps.py`, group: `phase("check", "pitch_control", "shape_graphs")` around the record-key lookup, the
    read hashes, the keys and the skip lookups; `phase("build", *stale)` around `frame_builder`;
    `phase("score", member.step)` around `_score`.
  - `tracking_steps.py`, `LineBreaking`: `check` around the key and the skip lookup, `build` around the frame build
    and the actions read, `score` around the scorer.
  - `spadl_actions.py`, `SpadlStep`: `check` around the hashes and the skip lookup, `build` around the `_fetch`
    reads, `score` around `self.convert`.
  - Every test double of `produce` in `tests/` takes the third argument.
- [ ] **Step 9: Write the digest guard** in `tests/unit/test_input_key.py`:

```python
def test_no_digested_module_imports_the_telemetry_seam() -> None:
    lists = (
        ik.TRACKING_CODE_MODULES,
        ik.SPADL_CODE_MODULES,
        tracking_steps.PITCH_CODE_MODULES,
        tracking_steps.SHAPE_CODE_MODULES,
        tracking_steps.LINE_BREAKING_CODE_MODULES,
    )
    offenders = sorted(
        module
        for module in {m for names in lists for m in names}
        if any(target.split(".")[:2] == ["lakehouse", "telemetry"] for target in _runtime_imports(module))
    )
    assert offenders == []
```

  `_runtime_imports` is the AST helper that this file already uses for the closure test. **See it fail first:** add
  `import lakehouse.telemetry` to `compute/control.py`, run the test, read
  `assert ['lakehouse.compute.control'] == []`, and remove the import.
- [ ] **Step 10: Run** `uv run pytest tests/unit/test_compute_recorder.py tests/unit/test_compute_write_loop.py
  tests/unit/test_input_key.py tests/unit/test_tracking_steps.py -q`. Expected: all passed.

---

## Phase A — The silly-kicks upgrade

### Task 5: `cross_native`, the kept reports and the item counts of SPADL (A4, B4)

**Files:**
- Modify: `src/lakehouse/compute/spadl_actions.py`
- Modify: `dbt/models/staging/compute/stg__spadl_actions.sql` (both branches), `_compute__sources.yml`,
  `dbt/models/gold/fct_actions.sql`, `_gold__models.yml`
- Test: `tests/unit/test_spadl_actions_compute.py`

**Interfaces:**
- `SPADL_ACTIONS_SCHEMA` has 15 columns; the last is `pa.field("cross_native", pa.bool_())`, nullable.
- `SpadlStep.convert: Callable[[SpadlInputs, int, Visit], pa.Table | None]`.
- Each `_<provider>_actions_df` returns `tuple[pd.DataFrame, ConversionReport]`.
- Produces `_count_report(visit: Visit, card: str, report: ConversionReport) -> None`: `input` is
  `report.total_events`; `excluded` / `excluded_event` is the sum of `report.excluded_counts`; `rejected` /
  `unrecognized_event` is the sum of `report.unrecognized_counts`. A zero sum is not recorded, but `input` is.

- [ ] **Step 1: Write the failing tests:**

```python
def test_the_schema_ends_with_cross_native() -> None:
    assert SPADL_ACTIONS_SCHEMA.names[-1] == "cross_native"
    assert len(SPADL_ACTIONS_SCHEMA.names) == 15
    assert SPADL_ACTIONS_SCHEMA.field("cross_native").type == pa.bool_()


def test_statsbomb_actions_carry_cross_native_and_pass_validate_spadl(statsbomb_inputs: SpadlInputs) -> None:
    table = _convert_statsbomb(statsbomb_inputs, MATCH_KEY, Visit(("spadl_actions:statsbomb",)))
    assert table is not None and "cross_native" in table.column_names
    validate_spadl(_actions_df_of(table))  # raises when the column is missing


def test_the_conversion_report_becomes_item_counts() -> None:
    visit = Visit(("spadl_actions:wyscout",))
    report = ConversionReport(
        provider="Wyscout",
        total_events=10,
        total_actions=7,
        mapped_counts={1: 7},
        excluded_counts={2: 2},
        unrecognized_counts={99: 1},
    )
    _count_report(visit, "spadl_actions:wyscout", report)
    assert visit.counts() == (
        ItemCount("spadl_actions:wyscout", "excluded", "excluded_event", 2),
        ItemCount("spadl_actions:wyscout", "input", "", 10),
        ItemCount("spadl_actions:wyscout", "rejected", "unrecognized_event", 1),
    )
```

- [ ] **Step 2: Run them.** Expected: `assert 'bodypart_id' == 'cross_native'` and an import error for
  `_count_report`.
- [ ] **Step 3: Implement.** Append the field; `_canonical_table` copies `cross_native` from the converter's frame
  (nullable boolean); the five `_<provider>_actions_df` functions return the report; each `_convert_<provider>`
  takes the visit and calls `_count_report`. No value is derived by v2.
- [ ] **Step 4: Update dbt.** `stg__spadl_actions.sql`: `cast(cross_native as boolean) as cross_native` in the
  populated branch and `cast(null as boolean) as cross_native` in the empty branch. `fct_actions.sql`: select it.
  `_gold__models.yml`: the contract column `cross_native` (`boolean`), with the description "the provider's own
  crossed label; null where the provider has none". `_compute__sources.yml`: the source column.
- [ ] **Step 5: Fix the expected values** of the StatsBomb and Wyscout tests that count `cross` or `pass` actions.
  Each changed value gets the comment `# ADR-133: one open-play cross rule for every converter`.
- [ ] **Step 6: Run** `uv run pytest tests/unit/test_spadl_actions_compute.py -q -k "statsbomb or wyscout or schema or
  report"`. Expected: all passed. The dbt contract is checked by the default tier at Task 11.

### Task 6: The Gradient Sports adapter (A4)

**Files:**
- Modify: `src/lakehouse/compute/spadl_actions.py` (`_gradientsports_spadl_input`, `_GS_DIRECT`)
- Test: `tests/unit/test_spadl_actions_compute.py`

**Interfaces:**
- Consumes: bronze `gradientsports_events.event_time` (GS `eventTime`) and `.start_time` (GS `startTime`).
- Deleted: `_gs_period_relative`, `_gs_nominal_start`, `_GS_NOMINAL_PERIOD_START_SECONDS`.

- [ ] **Step 1: Write the failing tests:**

```python
def test_the_gs_input_has_the_two_times_and_keeps_the_kickoff_game_events(gs_events: pd.DataFrame) -> None:
    spadl_input = _gradientsports_spadl_input(gs_events, GS_EVENT_OBJECTS)
    assert {"event_time", "start_time"} <= set(spadl_input.columns)
    assert "time_seconds" not in spadl_input.columns  # the converter derives it
    kickoffs = spadl_input[spadl_input["game_event_type"] == GS_KICKOFF_TYPE]
    assert len(kickoffs) == gs_events["game_events_period"].nunique()


def test_the_old_clock_helpers_are_gone() -> None:
    for name in ("_gs_period_relative", "_gs_nominal_start", "_GS_NOMINAL_PERIOD_START_SECONDS"):
        assert not hasattr(spadl_actions, name)


def test_gs_time_is_event_time_minus_the_kickoff_start_time(gs_events: pd.DataFrame) -> None:
    actions, _report = _gradientsports_actions_df(gs_events, GS_EVENT_OBJECTS, **GS_MATCH_FACTS)
    first = actions.sort_values(["period_id", "time_seconds"]).iloc[0]
    assert first["time_seconds"] == pytest.approx(GS_FIRST_EVENT_TIME - GS_PERIOD_1_KICKOFF_START_TIME, abs=1e-6)


def test_a_period_without_its_kickoff_event_fails_loud(gs_events: pd.DataFrame) -> None:
    without = gs_events[gs_events["game_events_game_event_type"] != GS_KICKOFF_TYPE]
    with pytest.raises(ValueError):
        _gradientsports_actions_df(without, GS_EVENT_OBJECTS, **GS_MATCH_FACTS)
```

  The constants come from the repository fixture of this file. `GS_KICKOFF_TYPE` is the converter's kickoff game
  event type; read it from `silly_kicks/spadl/gradientsports.py` at the tag and write the literal in the test.
- [ ] **Step 2: Run them.** Expected: the first fails with a missing `event_time`; the second finds the helpers.
- [ ] **Step 3: Implement.** Map `event_time` and `start_time` through `_GS_DIRECT`; drop the `time_seconds` line;
  do not filter the kickoff game events out of the input; delete the three helpers. If the converter raises another
  exception type than `ValueError` for a missing kickoff, use that type in the fourth test.
- [ ] **Step 4: Run** `uv run pytest tests/unit/test_spadl_actions_compute.py -q -k gradientsports`. Expected: all
  passed. Changed expected values cite `# ADR-133: GS time is event_time minus the period kickoff start_time`.

### Task 7: The SkillCorner adapter (A4)

**Files:**
- Modify: `src/lakehouse/compute/spadl_actions.py` (`_skillcorner_spadl_input`)
- Test: `tests/unit/test_spadl_actions_compute.py`

- [ ] **Step 1: Write the failing tests:**

```python
def test_the_skillcorner_input_has_time_end_in_the_clock_format(sk_events: pd.DataFrame) -> None:
    spadl_input = _skillcorner_spadl_input(sk_events)
    assert {"time_end", "x_end", "y_end"} <= set(spadl_input.columns)
    row = sk_events.iloc[0]
    minutes, seconds = divmod(row["time_end_ms"] / 1000.0, 60.0)
    assert spadl_input["time_end"].iloc[0] == f"{int(minutes)}:{seconds:.3f}"


def test_a_null_time_end_stays_null(sk_events: pd.DataFrame) -> None:
    sk_events.loc[sk_events.index[0], "time_end_ms"] = pd.NA
    assert _skillcorner_spadl_input(sk_events)["time_end"].iloc[0] is None
```

- [ ] **Step 2: Run them.** Expected: `time_end` is missing.
- [ ] **Step 3: Implement.** Format `time_end` from `time_end_ms` with the helper that formats `time_start` (extract
  one local function, so the two cannot differ).
- [ ] **Step 4: Run** `-k skillcorner`. Expected: all passed. Changed expected values cite
  `# ADR-133: SkillCorner rows move from the reception to the kick; synthetic carries appear`.

### Task 8: The idsse chain on the DFL event contract (A4)

**Files:**
- Modify: `src/lakehouse/compute/spadl_actions.py` (`_idsse_spadl_input`, `_idsse_actions_df`, `_convert_idsse`,
  `SPADL_ACTIONS_IDSSE.reads`)
- Modify: `src/lakehouse/compute/input_key.py` (`SPADL_CODE_MODULES`, `_INFRA_REASONS`)
- Test: `tests/unit/test_spadl_actions_compute.py`, `tests/unit/test_idsse_spadl_parity.py` (new)

**Interfaces:**
- Consumes, all public: from `silly_kicks.providers.sportec` the names `complete_dfl_event_bronze`,
  `dfl_event_column`, `dfl_actor_columns`, `DFL_EVENT_TYPE_PREFIX`, `DFL_NESTED_PREFIX`, `shape_events_to_native`,
  `MatchInfo` and `DflPeriodReport`; from `silly_kicks.spadl.sportec` the function `convert_to_actions`.
- **The rename map follows the parser's own bronze rule** (silly-kicks `providers/sportec/parse.py` at tag
  `v4.145.0`: the event-level table at lines 156 to 170, and the row builder at lines 739 to 795). A v2 column comes
  from one key of `parsers.idsse_fields.EVENTS_ATTRIBUTES`, which is a path below `PutDataRequest/Event`:
  1. An attribute of the `Event` element. `_IDSSE_EVENT_LEVEL_COLUMNS: Final[Mapping[str, str]]` gives the contract
     name of each of the 13 attributes of the parser's event-level table: `match_id_raw`, `event_id`, `event_time`,
     `start_frame`, `end_frame`, `calculated_frame`, `calculated_timestamp`, `x`, `y`, `x_source_position`,
     `y_source_position`, `x_position_from_tracking`, `y_position_from_tracking`. A position that v2 stores in
     millimetres goes back to metres.
  2. An attribute of the event-type element (the first child). It is mapped only when the type is a key of
     `DFL_EVENT_TYPE_PREFIX`. The name is `dfl_event_column(event_type, attribute)`.
  3. An attribute of a direct child of the event-type element. It is mapped only when the child's tag is a key of
     `DFL_NESTED_PREFIX`. The name is `dfl_event_column(event_type, attribute, nested=tag)`.
  4. A deeper path is not mapped. The parser never reads it (for example `FreeKick/Play/Cross@Side`).
  5. When a type-level column and a nested column of one row give one contract name, the nested value wins when it
     is not null. The parser writes the nested attributes last.
  6. `shot_outcome_type`: the parser sets it from the nested outcome tag of a `ShotAtGoal` (`successful`, `saved`,
     `wide`, `woodwork`, `blocked`, `other`). The adapter sets it from v2's presence column of the same tag.
- A repeated nested tag needs no rule. The v2 parser refuses an event with two children of one tag
  (`UnexpectedPayloadError`, `parsers/xmlmap.py`), so a match in the lake has at most one. The parser's rule "a later
  one overwrites an earlier one" can therefore not differ on a lake match.
- Produces:
  - `_idsse_contract_columns() -> dict[str, str]`: v2 column name to contract name, by rules 2 to 4.
  - `_idsse_contract_events(events: pd.DataFrame) -> pd.DataFrame`: the rows in `event_index` order, renamed by
    rules 1 to 6, with `event_time` as a timezone-aware UTC `datetime64` series and the three KickOff columns of
    `dfl_actor_columns("KickOff")`.
  - `_idsse_match_info(match_information: Any, teams: pd.DataFrame, persons: pd.DataFrame) -> MatchInfo`.
- `convert_to_actions` gets `home_team_id="home"`: the `team` column that the chain produces holds the labels
  `home` and `away` (spec A4 step 7; `parse.py` lines 766 to 767).
- The step's reads: `idsse_events`, `idsse_match_information` (all the columns that `MatchInfo` needs), `idsse_teams`,
  `idsse_persons`, `fct_match_params` (`home_team_start_left`, `home_team_start_left_extra_time` only) and the pointer
  read. The `idsse_period_bounds` read is deleted, and the step no longer reads `frame_rate`.
- Deleted: `_IDSSE_PLAYER_COLS`, `_IDSSE_TEAM_COLS`, `_coalesce_first`, the `calculated_frame` locator.
- **The import closure.** `spadl_actions.py` now imports `lakehouse.parsers.idsse_fields`, which imports
  `lakehouse.parsers.xmlmap`, which imports `lakehouse.exact` and `lakehouse.errors`. Each gets a class:

  | Module | Class | Reason |
  |---|---|---|
  | `lakehouse.parsers.idsse_fields` | digest (`SPADL_CODE_MODULES`) | Its field table decides which columns the map holds. |
  | `lakehouse.parsers.xmlmap` | digest | Its naming rule gives the v2 column names of the map. |
  | `lakehouse.exact` | digest | It is on the value path of `xmlmap`. |
  | `lakehouse.errors` | infra (`_INFRA_REASONS`) | "exception types; they never shape a value" |

  A change in a digested one re-keys every SPADL match of every provider. Such a change is rare, and a SPADL
  recompute is cheap next to the tracking steps.

- [ ] **Step 1: Make the column inventory.** Read the parser's row builder at the tag. Write in the ledger each
  bronze column that it writes, its source, and how the adapter gives it: rule 1, 2, 3 or 6, or "added by
  `complete_dfl_event_bronze`". Count the keys of `EVENTS_ATTRIBUTES` that are not mapped, by reason: no type
  prefix, no nested prefix, deeper path. The mapped count is the constant `IDSSE_MAPPED_COLUMNS` of the next step.
  A column of the parser's bronze that v2 bronze cannot give is a STOP gate: report the column and what v2 lacks. A
  column that the converter path never reads can be exempt. It then goes into `EXEMPT_PARSER_COLUMNS` of the next
  step, with its reason and the lines of silly-kicks that show that no later stage reads it.
- [ ] **Step 2: Write the failing unit tests:**

```python
def test_the_map_follows_the_parsers_bronze_rule() -> None:
    columns = _idsse_contract_columns()
    assert columns["tackling_game_winner"] == dfl_event_column("TacklingGame", "Winner") == "tackle_winner"
    assert columns["kick_off_play_height"] == dfl_event_column("KickOff", "Height", nested="Play") == "play_height"
    assert "free_kick_play_cross_side" not in columns  # a deeper path: the parser never reads it
    assert len(columns) == IDSSE_MAPPED_COLUMNS  # the count of Step 1


def test_the_event_level_columns_are_the_thirteen_of_the_parser() -> None:
    assert set(_IDSSE_EVENT_LEVEL_COLUMNS.values()) == {
        "match_id_raw",
        "event_id",
        "event_time",
        "start_frame",
        "end_frame",
        "calculated_frame",
        "calculated_timestamp",
        "x",
        "y",
        "x_source_position",
        "y_source_position",
        "x_position_from_tracking",
        "y_position_from_tracking",
    }


def test_a_nested_value_wins_over_a_type_value_on_one_contract_name() -> None:
    events = _one_event(type_level={"play_height": "flat"}, nested={"kick_off_play_height": "high"})
    assert _idsse_contract_events(events)["play_height"].tolist() == ["high"]


def test_the_v2_parser_refuses_a_repeated_nested_tag(tmp_path: Path) -> None:
    with pytest.raises(UnexpectedPayloadError, match="more than one"):
        _parse_v2_events(_events_xml_with_two_plays_in_one_kickoff(tmp_path))


#: A parser-bronze column that v2 does not give, with the reason (Step 1). It is empty unless Step 1 finds one.
EXEMPT_PARSER_COLUMNS: Final[Mapping[str, str]] = {}


def test_the_completed_events_hold_every_column_of_the_parser_bronze(tmp_path: Path) -> None:
    info = parse_dfl_match_info(str(_matchinformation("J03WPY")))
    reference = parse_dfl_events(str(_events("J03WPY")), match_info=info, match_id="J03WPY")
    completed, _report = complete_dfl_event_bronze(_idsse_contract_events(_v2_events("J03WPY", tmp_path)), info)
    assert set(reference.columns) - set(EXEMPT_PARSER_COLUMNS) <= set(completed.columns)


def test_the_contract_events_keep_document_order_and_a_utc_event_time(idsse_events: pd.DataFrame) -> None:
    shuffled = idsse_events.sample(frac=1.0, random_state=7)
    contract = _idsse_contract_events(shuffled)
    assert contract["event_index"].is_monotonic_increasing
    assert str(contract["event_time"].dtype) == "datetime64[ms, UTC]"
    assert set(dfl_actor_columns("KickOff")) <= set(contract.columns)


def test_rows_without_a_period_are_dropped_and_counted(idsse_inputs: SpadlInputs) -> None:
    visit = Visit(("spadl_actions:idsse",))
    _convert_idsse(idsse_inputs, MATCH_KEY, visit)
    counts = {(c.kind, c.reason): c.items for c in visit.counts()}
    assert counts[("excluded", "pre_kickoff")] == IDSSE_FIXTURE_PRE_KICKOFF
    assert ("rejected", "unparseable_time") not in counts  # the fixture has none; a zero sum is not recorded


def test_the_old_idsse_helpers_and_the_frame_read_are_gone() -> None:
    for name in ("_IDSSE_PLAYER_COLS", "_IDSSE_TEAM_COLS", "_coalesce_first"):
        assert not hasattr(spadl_actions, name)
    assert "idsse_period_bounds" not in {read.name for read in SPADL_ACTIONS_IDSSE.reads}
    assert all("idsse_tracking_frames" not in read.sql for read in SPADL_ACTIONS_IDSSE.reads)
```

- [ ] **Step 3: Write the failing parity test** in `tests/unit/test_idsse_spadl_parity.py`:

```python
#: The one fixture match whose events file has KickOff events. The six `*_cover` files have none, so every row of
#: them has no period and both paths give no action: a comparison of them proves nothing.
PARITY_MATCHES = ("J03WPY",)
PARITY_COLUMNS = (
    "period_id",
    "time_seconds",
    "type_id",
    "result_id",
    "bodypart_id",
    "start_x",
    "start_y",
    "end_x",
    "end_y",
    "player_id",
    "team_id",
)


@pytest.mark.parametrize("match_id", PARITY_MATCHES)
def test_v2_spadl_equals_the_silly_kicks_parser_path(match_id: str, tmp_path: Path) -> None:
    info = parse_dfl_match_info(str(_matchinformation(match_id)))
    bronze = parse_dfl_events(str(_events(match_id)), match_info=info, match_id=match_id)
    # one orientation source for both paths, so the test compares the adapter chain and nothing else
    start_left = derive_idsse_home_team_start_left(bronze, info.home_team_id)
    native = shape_events_to_native(bronze[bronze["period"].notna()])
    expected, _ = convert_to_actions(native, "home", home_team_start_left=start_left)
    assert len(expected) > 0  # a reference with no action would pass for any adapter

    actual, _report = _idsse_actions_df(
        *_v2_bronze_of(match_id, tmp_path), home_team_start_left=start_left, home_team_start_left_extratime=None
    )

    assert len(actual) == len(expected)
    pd.testing.assert_frame_equal(
        actual[list(PARITY_COLUMNS)].reset_index(drop=True),
        expected[list(PARITY_COLUMNS)].reset_index(drop=True),
        check_dtype=False,
    )
```

  `_v2_bronze_of` parses the same two files with the v2 parser (`parsers/idsse.py`) and returns the frames that the
  step's reads return. The comparison is before the canonical key mapping, so both sides hold native ids. The
  orientation that v2 itself derives (`fct_match_params`) is compared on the lake, in Task 22 Step 3.
- [ ] **Step 4: Run both files.** Expected: import errors for the new functions.
- [ ] **Step 5: Implement the chain** in the order of spec A4, steps 1 to 8. `goalkeeper_ids` is not passed. Count
  from the `DflPeriodReport`: `excluded` / `pre_kickoff` from `n_pre_kickoff`, `rejected` / `unparseable_time` from
  `n_unparseable_time`, `rejected` / `incomparable_time` from `n_incomparable_time`. Then the converter's report
  through `_count_report`.
- [ ] **Step 6: Run both files.** Expected: all passed.
- [ ] **Step 7: STOP gates** (spec A4). Stop and report if:
  - a public idsse match is absent from the lake because the v2 parser refused a repeated nested tag (a KickOff with
    more than one nested `Play` is such a case);
  - `event_time` cannot reproduce the parser's `timestamp_seconds`;
  - the parity test shows a difference that no named rule explains.
- [ ] **Step 8: Run** `uv run pytest tests/unit/test_input_key.py -q`. Expected: passed, with the three modules on
  `SPADL_CODE_MODULES` and `lakehouse.errors` on `_INFRA_REASONS`. **See the closure test fail first:** run it
  after the import is added and before the lists change; it names `lakehouse.parsers.idsse_fields`.

### Task 9: line_breaking on the public API (A5)

**Files:**
- Modify: `src/lakehouse/compute/line_breaking.py`, `src/lakehouse/compute/tracking_steps.py` (`LineBreaking`)
- Test: `tests/unit/test_line_breaking_compute.py`

**Interfaces:**
- `from silly_kicks.tracking import detect_line_breaking, link_actions_to_frames`.
- `line_breaking_values(actions, frame, *, visit: Visit = NO_VISIT) -> pa.Table`. The card name is
  `"line_breaking"`.
- `check_action_keys` joins the pointers to the actions on `action_row`.
- Counts: `input` is the number of actions; `excluded` / `outside_frame_coverage` is the number of actions that
  `_covered` leaves out; `rejected` / `unlinked_action` is the number of covered actions with no frame.

- [ ] **Step 1: Write the failing tests:** `test_the_pointers_join_on_action_row` (two actions with the same
  `action_id` in two periods: the join on `action_row` keeps both rows apart; the old join on `action_id` mixed them),
  `test_link_counts_are_recorded` (a frame that covers 3 of 5 actions and links 2 of them: `input` 5,
  `outside_frame_coverage` 2, `unlinked_action` 1) and `test_on_low_coverage_stays_ignore` (the call passes
  `on_low_coverage="ignore"`, and v2's `check_link_rate` still raises `TimeBaseError` below `MIN_LINK_RATE`).
- [ ] **Step 2: Run them.** Expected: failures on the `action_row` join and on the missing counts.
- [ ] **Step 3: Implement.** Replace the private import. Move `check_action_keys` to `action_row`. Record the three
  counts on the visit. `LineBreaking.produce` passes its visit.
- [ ] **Step 4: Run** the file. Expected: all passed.

### Task 10: pitch_control in waves (A6)

**Files:**
- Create: `src/lakehouse/compute/tuning.py`
- Modify: `src/lakehouse/compute/pitch_control.py`, `tracking_steps.py` (`_score`), `input_key.py`
  (`_INFRA_REASONS`)
- Test: `tests/unit/test_pitch_control_compute.py`

**Interfaces:**
- `pitch_control_values(frame, *, home_team_id, away_team_id, wave_frames: int, max_frames_per_chunk: int,
  params=None, should_stop=None, visit: Visit = NO_VISIT) -> pa.Table`. The two sizes have no default. The
  parameter `check_every` is removed from this function; the stop check runs between waves.
- `compute/tuning.py` (infra): `WAVE_FRAMES: Final = 2048`, `MAX_FRAMES_PER_CHUNK: Final = 512` and, for Task 11,
  `SHAPE_CHUNK_FRAMES: Final = 5000`. These are first values; Task 23 sets them from the measurements.
  `tracking_steps._score` passes them. The module joins `_INFRA_REASONS` with the reason "wave and chunk sizes;
  tests prove that they never change a value". So a new size does not re-key a match.
- Count: `input` is the number of distinct frames.

- [ ] **Step 1: Write the failing tests:**

```python
def test_the_batch_values_equal_the_per_frame_call(pitch_frame: pd.DataFrame) -> None:
    batch = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=7, **CHUNK)
    expected = _per_frame_reference(pitch_frame, HOME, AWAY)  # compute_pitch_control per frame, as the old code did
    assert batch.column("control_fraction").to_pylist() == expected  # bit-identical, no tolerance


def test_the_wave_size_does_not_change_the_values(pitch_frame: pd.DataFrame) -> None:
    one = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=1, **CHUNK)
    many = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=10_000, **CHUNK)
    small = pitch_control_values(
        pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=10_000, max_frames_per_chunk=1
    )
    assert one.equals(many) and one.equals(small)


def test_a_stop_between_waves_abandons_with_no_rows(pitch_frame: pd.DataFrame) -> None:
    calls = iter([False, True])
    with pytest.raises(ComputeAbandoned):
        pitch_control_values(
            pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, should_stop=lambda: next(calls), **CHUNK
        )


def test_the_index_is_built_once(pitch_frame: pd.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[int] = []
    real = pitch_control.build_pitch_control_index
    monkeypatch.setattr(pitch_control, "build_pitch_control_index", lambda f: built.append(len(f)) or real(f))
    pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, **CHUNK)
    assert len(built) == 1
```

  `CHUNK` is `{"max_frames_per_chunk": 512}`.
- [ ] **Step 2: Run them.** Expected: `TypeError: unexpected keyword argument 'wave_frames'`.
- [ ] **Step 3: Implement.** Derive the velocities as today. Build the index once. Make one request
  `((game_id, period_id, frame_id), home_team_id, False)` for each frame, in sorted frame order. For each wave of
  `wave_frames` requests: call `should_stop` first, then `compute_pitch_control_batch_from_index`, then take the grid
  mean of each surface and drop the surfaces. The output rows and their order are those of the old code.
- [ ] **Step 4: Run** the file. Expected: all passed. The real-match proof is Task 22.

### Task 11: shape_graphs on the batch API, the private-import guard and the re-entry (A3, A7, A8)

**Files:**
- Modify: `src/lakehouse/compute/shape_graphs.py`, `tracking_steps.py`, `registry.py`, `src/lakehouse/cards/slice.py`,
  `src/lakehouse/compute/base.py` (the module docstring)
- Test: `tests/unit/test_shape_graphs_compute.py`, `tests/unit/test_compute_seam.py`,
  `tests/unit/test_workflow_cards.py`

**Interfaces:**
- `shape_graph_values(frame, *, chunk_frames: int, should_stop=None, visit: Visit = NO_VISIT) -> pa.Table`.
  `chunk_frames` counts whole frames and has no default; `tracking_steps._score` passes
  `tuning.SHAPE_CHUNK_FRAMES`. `check_every` is removed from this function.
- Deleted: `_ATTACKING_DIRECTION`, `_MIN_OUTFIELD` and the private import.
- Counts: `input` is the number of team-frames; `rejected` / `too_few_players`, `rejected` / `degenerate` and
  `rejected` / `direction_unresolved` from `frames_summary["shape_graph_source"]`.
- `EXCLUDED_COMPUTE_STEPS == ()`.

- [ ] **Step 1: Write the private-import guard** in `tests/unit/test_compute_seam.py`:

```python
def test_the_calc_layer_imports_no_private_silly_kicks_name() -> None:
    offenders: list[str] = []
    for path in sorted((SRC / "lakehouse" / "compute").glob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("silly_kicks"):
                parts = [*(node.module or "").split("."), *(alias.name for alias in node.names)]
                if any(part.startswith("_") for part in parts):
                    offenders.append(f"{path.name}:{node.lineno}")
    assert offenders == []
```

  **See it fail first:** run it now. Expected: one offender, `shape_graphs.py` with its `_shape_graph` import.
- [ ] **Step 2: Write the failing scorer tests:**

```python
def test_only_ok_team_frames_give_rows_and_the_rest_are_counted(shape_frame: pd.DataFrame) -> None:
    visit = Visit(("shape_graphs",))
    table = shape_graph_values(shape_frame, chunk_frames=5000, visit=visit)
    counts = {(c.kind, c.reason): c.items for c in visit.counts()}
    assert counts[("input", "")] == SHAPE_FIXTURE_TEAM_FRAMES
    assert counts[("rejected", "too_few_players")] == SHAPE_FIXTURE_TOO_FEW
    assert ("rejected", "direction_unresolved") not in counts
    assert table.num_rows == SHAPE_FIXTURE_OK_PLAYERS


def test_a_team_that_attacks_right_to_left_gets_team_relative_labels(rtl_frame: pd.DataFrame) -> None:
    # ADR-137 rule R14: "L" is the left of a player who faces the goal that the team attacks.
    labels = dict(_labels_by_player(shape_graph_values(rtl_frame, chunk_frames=5000)))
    assert labels[RTL_LEFT_BACK] == "LB"


def test_the_chunk_size_does_not_change_the_rows(shape_frame: pd.DataFrame) -> None:
    assert shape_graph_values(shape_frame, chunk_frames=1).equals(shape_graph_values(shape_frame, chunk_frames=10**9))


def test_a_stop_between_chunks_abandons_with_no_rows(shape_frame: pd.DataFrame) -> None:
    calls = iter([False, True])
    with pytest.raises(ComputeAbandoned):
        shape_graph_values(shape_frame, chunk_frames=1, should_stop=lambda: next(calls))
```

- [ ] **Step 3: Run them.** Expected: `TypeError` for `chunk_frames` and `visit`.
- [ ] **Step 4: Implement.** Split the frame rows on whole `(period_id, frame_id)` frames in row order, as the
  silly-kicks docstring shows. For each chunk: `should_stop` first, then `compute_shape_graphs(chunk)`. Keep the rows
  of `batch.players` whose `shape_graph_source` is `"ok"`. Count the team-frames by source from `frames_summary`.
  The output columns and types stay.
- [ ] **Step 5: Run** the two test files. Expected: all passed, and the guard of Step 1 is green.
- [ ] **Step 6: The re-entry.** In `registry.py` set `EXCLUDED_COMPUTE_STEPS` to `()`. In `cards/slice.py` the seven
  cards of G2 become `active` and lose their notes. Update the docstring of `base.py` (the two scorers are in the
  default run). The tests `test_workflow_cards.py` (the D10 edge rule and the card-to-registry test) must pass with
  every card but `publish` at `active`:

```python
def test_only_the_publish_sink_is_not_active() -> None:
    assert {card.id for card in SLICE_CARDS if card.status != "active"} == {"publish"}
```

- [ ] **Step 7: Static gate** on the AI-PC. Expected: all five commands pass.
- [ ] **Step 8: Default tier on the Mac** (sync first). Expected: 0 failed. Record the counts. Each changed expected
  value in this run cites its rule (A9).

---

## Phase B — Calc-layer telemetry

### Task 12: The seam: registries and functions (B6)

**Files:**
- Modify: `src/lakehouse/telemetry.py`
- Test: `tests/unit/test_telemetry.py`

**Interfaces (all produced here):**

```python
# SpanName gains "lakehouse.compute.step", "lakehouse.compute.match", "lakehouse.dbt.model".
EventName = Literal["lakehouse.compute.result", "lakehouse.compute.count", "lakehouse.compute.summary"]
MetricName = Literal["lakehouse.compute.items"]
ResourceAttributeName = Literal[
    "service.name",
    "service.version",
    "lakehouse.platform",
    "lakehouse.platform_source",
    "lakehouse.instance_type",
    "lakehouse.cpu_count",
    "host.arch",
    "host.cpu.model.name",
    "os.type",
]
EVENT_NAMES: Final[frozenset[str]]
METRIC_NAMES: Final[frozenset[str]]
RESOURCE_ATTRIBUTE_NAMES: Final[frozenset[str]]
# AttributeName gains the 19 names of spec B6, and "lakehouse.platform_source" (plan decision 2).


class Step:
    def set(self, name: AttributeName, value: AttributeValue) -> None: ...  # as today
    def event(self, name: EventName, attributes: Mapping[AttributeName, AttributeValue]) -> None: ...
    def fail(self, error_type: str) -> None: ...  # error status and lakehouse.error_type; it does not raise


def unit_span(
    name: SpanName, attributes: Mapping[AttributeName, AttributeValue] | None = None
) -> AbstractContextManager[Step]: ...  # a span and no log line


def record_span(
    name: SpanName,
    attributes: Mapping[AttributeName, AttributeValue],
    *,
    start: datetime,
    end: datetime,
    log: logging.Logger,
) -> None: ...  # a finished span with these times, and one log line


def count_items(card: str, kind: str, reason: str, items: int) -> None: ...  # adds to lakehouse.compute.items


def install_providers(
    mode: Literal["off", "memory", "export"],
    *,
    exporter: object | None = None,
    resource: Mapping[ResourceAttributeName, AttributeValue] | None = None,
    metric_reader: object | None = None,
) -> TelemetryProviders: ...
```

- [ ] **Step 1: Write the failing tests:**

```python
def test_a_unit_span_carries_its_events_and_writes_no_log_line(caplog: pytest.LogCaptureFixture) -> None:
    providers = install_providers("memory")
    with unit_span("lakehouse.compute.match", {"lakehouse.step": "s", "lakehouse.match_key": 7}) as visit:
        visit.event("lakehouse.compute.result", {"lakehouse.card": "s", "lakehouse.outcome": "written"})
    (span,) = providers.span_exporter.get_finished_spans()
    assert [event.name for event in span.events] == ["lakehouse.compute.result"]
    assert not [record for record in caplog.records if record.msg == "lakehouse.compute.match"]


def test_fail_sets_the_error_status_and_does_not_raise() -> None:
    providers = install_providers("memory")
    with unit_span("lakehouse.compute.match") as visit:
        visit.fail("ValueError")
    (span,) = providers.span_exporter.get_finished_spans()
    assert span.status.status_code is StatusCode.ERROR
    assert span.attributes["lakehouse.error_type"] == "ValueError"


def test_record_span_keeps_the_given_times(caplog: pytest.LogCaptureFixture) -> None:
    providers = install_providers("memory")
    start = datetime(2026, 11, 25, 3, 0, 0, tzinfo=UTC)
    record_span(
        "lakehouse.dbt.model",
        {"lakehouse.model": "fct_actions"},
        start=start,
        end=start + timedelta(seconds=2),
        log=logging.getLogger("lakehouse.test"),
    )
    (span,) = providers.span_exporter.get_finished_spans()
    assert span.end_time - span.start_time == 2_000_000_000
    assert [r.elapsed_ms for r in caplog.records if r.msg == "lakehouse.dbt.model"] == [2000]


@pytest.mark.parametrize(
    "call",
    [
        lambda step: step.event("lakehouse.compute.unknown", {}),
        lambda step: step.event("lakehouse.compute.result", {"lakehouse.unknown": 1}),
    ],
)
def test_an_unregistered_name_is_refused(call: Callable[[Step], None]) -> None:
    install_providers("memory")
    with pytest.raises(ValueError), unit_span("lakehouse.compute.match") as visit:
        call(visit)


def test_count_items_reaches_an_in_memory_reader() -> None:
    reader = InMemoryMetricReader()
    install_providers("memory", metric_reader=reader)
    count_items("pitch_control", "input", "", 5)
    count_items("pitch_control", "input", "", 7)
    (point,) = _points(reader, "lakehouse.compute.items")
    assert point.value == 12
    assert dict(point.attributes) == {
        "lakehouse.card": "pitch_control",
        "lakehouse.kind": "input",
        "lakehouse.reason": "",
    }


def test_the_resource_takes_registered_names_only() -> None:
    providers = install_providers("memory", resource={"service.name": "lakehouse", "lakehouse.platform": "local"})
    with unit_span("lakehouse.compute.match"):
        pass
    (span,) = providers.span_exporter.get_finished_spans()
    assert span.resource.attributes["lakehouse.platform"] == "local"
    with pytest.raises(ValueError):
        install_providers("memory", resource={"deployment.environment": "x"})  # type: ignore[dict-item]


def test_an_operators_resource_attribute_is_on_the_resource(monkeypatch: pytest.MonkeyPatch) -> None:  # spec B12
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.environment=staging")
    providers = install_providers("memory", resource={"service.name": "lakehouse"})
    with unit_span("lakehouse.compute.match"):
        pass
    (span,) = providers.span_exporter.get_finished_spans()
    assert span.resource.attributes["deployment.environment"] == "staging"  # for a Collector; never stored


def test_export_mode_installs_no_metric_reader() -> None:
    install_providers("export", exporter=_NullExporter())
    count_items("pitch_control", "input", "", 1)  # no reader: it stores nothing and does not raise
```

- [ ] **Step 2: Run them.** Expected: import errors for `unit_span`, `record_span` and `count_items`.
- [ ] **Step 3: Implement.** `Step` holds its span, so `event` calls `span.add_event` and `fail` calls
  `span.set_status(StatusCode.ERROR)`. `unit_span` shares its body with `step_span` (one private context manager
  with a `log` switch), so the two cannot differ. `record_span` starts the span with `start_time` and ends it with
  `end_time`, both in nanoseconds. `count_items` uses one counter that `install_providers` creates. The resource is
  `Resource.create(given)`, so an operator's `OTEL_RESOURCE_ATTRIBUTES` are on it too, for a Collector later (spec
  B12). The mapping that the code gives must hold registered names only, and the store keeps registered names only
  (Task 15).
- [ ] **Step 4: Extend the three ADR-009 guards** of this test file to the events, the metric and the resource
  names: a literal registered name at every call site; no span, event or instrument outside `lakehouse.telemetry`;
  every registered name is used. **See them fail first:** call `count_items` with a name in a variable from a
  scratch test module, read the failure, remove it. The guard "every registered name is used" is red until Task 15
  Step 9 for the new names. Do not weaken it.
- [ ] **Step 5: Run** the file. Expected: all passed but that one guard.

### Task 13: Platform, processor, resource and the rate table (B12)

**Files:**
- Create: `src/lakehouse/platform_info.py`
- Modify: `src/lakehouse/observability.py`, `src/lakehouse/runs/run.py` (`_run_attrs`), `src/lakehouse/cli.py`
- Test: `tests/unit/test_platform_info.py` (new), `tests/unit/test_observability.py`,
  `tests/unit/test_run_observability_pins.py`

**Interfaces:**

```python
# platform_info.py
PlatformSource = Literal["detected", "key", "default"]


@dataclass(frozen=True)
class PlatformInfo:
    platform: str  # "local", "hf_jobs", or the unknown value of a key
    source: PlatformSource
    instance_type: str | None


@dataclass(frozen=True)
class ProcessorInfo:
    arch: str
    model: str | None  # None where the operating system gives no model name
    os_type: str  # "linux", "darwin" or "windows"
    cpu_count: int


def resolve_platform(env: Mapping[str, str]) -> PlatformInfo: ...
def execution_context_of(platform: str) -> str: ...  # "hf_jobs" -> "hf_job"; every other value unchanged
def read_processor(env: Mapping[str, str], *, cpuinfo: Path = Path("/proc/cpuinfo")) -> ProcessorInfo: ...
def resource_attributes(
    platform: PlatformInfo, processor: ProcessorInfo, *, service_version: str
) -> dict[ResourceAttributeName, AttributeValue]: ...  # no key for a None value


# observability.py
RATES_USD_PER_HOUR: Final[dict[tuple[str, str], float]] = {
    ("hf_jobs", "cpu-basic"): 0.01,
    ("hf_jobs", "cpu-upgrade"): 0.03,
}  # replaces FLAVOUR_RATES_USD_PER_HOUR; RATE_TABLE_DATE stays "2026-10-26"


def platform_rate(platform: str, instance_type: str | None) -> tuple[float | None, str | None]: ...
```

- `run_cost(execution_context, flavour, duration_hours)` keeps its signature and its result for every input.
- The model name: `/proc/cpuinfo` (`model name`) on Linux; `sysctl -n machdep.cpu.brand_string` on macOS, called
  with an argument list, no shell and a 5 s timeout; `platform.processor()` elsewhere. Any failure gives `None`.
- The CPU count: `CPU_CORES` when it is a whole number (R7); else the affinity count where the system has one; else
  `os.cpu_count()`.

- [ ] **Step 1: Write the failing resolver tests:**

```python
@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic"}, PlatformInfo("hf_jobs", "detected", "cpu-basic")),
        (
            {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic", "LAKEHOUSE_EXECUTION_CONTEXT": "local"},
            PlatformInfo("hf_jobs", "detected", "cpu-basic"),
        ),  # the marker wins over a key
        ({"HF_JOB_ID": "j1"}, PlatformInfo("hf_jobs", "detected", None)),
        (
            {"LAKEHOUSE_EXECUTION_CONTEXT": "hf_job", "LAKEHOUSE_HF_FLAVOUR": "cpu-upgrade"},
            PlatformInfo("hf_jobs", "key", "cpu-upgrade"),
        ),
        ({"LAKEHOUSE_EXECUTION_CONTEXT": "local"}, PlatformInfo("local", "key", None)),
        ({"LAKEHOUSE_EXECUTION_CONTEXT": "mainframe"}, PlatformInfo("mainframe", "key", None)),
        ({}, PlatformInfo("local", "default", None)),
    ],
)
def test_the_resolver_order_is_marker_then_key_then_default(env: dict[str, str], expected: PlatformInfo) -> None:
    assert resolve_platform(env) == expected


def test_the_processor_model_comes_from_cpuinfo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cpuinfo = tmp_path / "cpuinfo"
    cpuinfo.write_text("processor\t: 0\nmodel name\t: Test CPU @ 2.90GHz\n", encoding="utf-8")
    monkeypatch.setattr(platform_info.platform, "system", lambda: "Linux")
    assert read_processor({}, cpuinfo=cpuinfo).model == "Test CPU @ 2.90GHz"
    assert read_processor({}, cpuinfo=tmp_path / "missing").model is None


@pytest.mark.parametrize(("value", "expected"), [("2", 2), ("2000m", None), ("", None)])
def test_cpu_cores_counts_only_as_a_whole_number(value: str, expected: int | None) -> None:
    count = read_processor({"CPU_CORES": value}).cpu_count
    assert count == expected if expected is not None else count == _system_count()
```

- [ ] **Step 2: Write the failing price tests** in `tests/unit/test_observability.py`:

```python
RUN_COST_TODAY = [
    (("local", None, 2.0), (0.0, None)),
    (("local", "cpu-basic", 2.0), (0.0, None)),
    (("hf_job", "cpu-basic", 2.0), (0.02, None)),
    (("hf_job", "cpu-upgrade", 0.5), (0.015, None)),
    (("hf_job", None, 1.0), (None, "missing flavour for an hf_job run")),
    (("hf_job", "gpu-x", 1.0), (None, "unknown flavour 'gpu-x' (not in the rate table dated 2026-10-26)")),
    ((None, None, 1.0), (None, "missing or unknown execution_context None")),
    (("mainframe", None, 1.0), (None, "missing or unknown execution_context 'mainframe'")),
]


@pytest.mark.parametrize(("args", "expected"), RUN_COST_TODAY)
def test_run_cost_gives_the_results_of_before_this_cycle(args: tuple[Any, ...], expected: tuple[Any, ...]) -> None:
    assert run_cost(*args) == expected


def test_the_run_and_the_card_read_one_rate_row() -> None:
    rate, error = platform_rate("hf_jobs", "cpu-basic")
    assert (rate, error) == (0.01, None)
    assert run_cost("hf_job", "cpu-basic", 1.0) == (rate, None)
    assert platform_rate("local", None) == (0.0, None)
    assert platform_rate("hf_jobs", "gpu-x")[0] is None
```

  Before the code change, run the first test alone against the present `run_cost`. It must pass: it records today's
  results. It must still pass after the change.
- [ ] **Step 3: Write the failing run test** in `tests/unit/test_run_observability_pins.py`:

```python
def test_an_hf_job_run_span_says_hf_job_and_its_flavour_with_no_key() -> None:
    attrs = _run_attrs("r1", "schedule", {"HF_JOB_ID": "j1", "HF_JOB_FLAVOR": "cpu-basic"})
    assert attrs["lakehouse.execution_context"] == "hf_job"
    assert attrs["lakehouse.flavour"] == "cpu-basic"
    assert attrs["lakehouse.platform_source"] == "detected"


def test_a_run_with_no_marker_and_no_key_is_local_and_says_default() -> None:
    attrs = _run_attrs("r1", "cli", {})
    assert attrs["lakehouse.execution_context"] == "local"
    assert attrs["lakehouse.platform_source"] == "default"
```

- [ ] **Step 4: Run** the three files. Expected: import errors, and the present `_run_attrs` gives no source.
- [ ] **Step 5: Implement.** `_run_attrs` calls `resolve_platform`; the flavour is the instance type.
  `cli.py` passes `resource=resource_attributes(...)` to `install_providers("export", ...)`; the service version is
  `importlib.metadata.version("lakehouse")`. Replace every use of `FLAVOUR_RATES_USD_PER_HOUR`
  (`git grep -n FLAVOUR_RATES_USD_PER_HOUR`).
- [ ] **Step 6: Run** the three files and `uv run pyright src/lakehouse/platform_info.py`. Expected: all passed.

### Task 14: The driver's spans, events and warning counts; the checkpoint after the visit (B2, B3, B4, B7)

**Files:**
- Modify: `src/lakehouse/compute/base.py`, `recorder.py`, `tracking_steps.py`, `spadl_actions.py`
- Test: `tests/unit/test_compute_seam.py`, `tests/unit/test_compute_recorder.py`, `tests/unit/test_run_checkpoints.py`

**Interfaces:**
- Each step class gains the property `code_modules: Mapping[str, tuple[str, ...]]` (card to digested module list):
  `SpadlStep` gives `{self.name: ik.SPADL_CODE_MODULES}`; `TrackingFrameMetrics` gives the pitch and the shape
  lists; `LineBreaking` gives its list. Both protocols declare it.
- `run_per_match_group(..., step: str, ...)`: the name of the step or the group, for the span. A group's name is its
  member names joined with `+` (`"pitch_control+shape_graphs"`).
- `run_compute` opens `step_span("lakehouse.compute.step", {"lakehouse.step": ..., "lakehouse.layer": layer,
  "lakehouse.backend": pitch_control_backend(), "lakehouse.library_versions": ik.library_versions(...)}, log=_log)`
  around each step or group.
- A visit span has `lakehouse.step`, `lakehouse.match_key` and `lakehouse.visibility` (from `_match_visibility`).
- `Visit.phase` also counts the library warnings that are raised inside it, by class name, for each card of the
  phase (kind `warning`). Inside the phase the filter is `always`.
- The log line `"compute warnings"` (new): one per step, card and class, with the count.

- [ ] **Step 1: Write the failing driver tests** (in-memory exporter; a fake catalog and two fake members):

```python
def test_each_visit_has_one_span_with_one_result_event_for_each_card() -> None:
    spans, _lines = _run_group(matches=[11, 12, 13], results={"a": "written", "b": "done"})
    visits = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert [s.attributes["lakehouse.match_key"] for s in visits] == [11, 12, 13]
    for span in visits:
        results = [e for e in span.events if e.name == "lakehouse.compute.result"]
        assert {e.attributes["lakehouse.card"]: e.attributes["lakehouse.outcome"] for e in results} == {
            "a": "written",
            "b": "done",
        }
        assert all(
            {"lakehouse.check_ms", "lakehouse.build_ms", "lakehouse.score_ms", "lakehouse.write_ms", "lakehouse.rows"}
            <= set(e.attributes)
            for e in results
        )


def test_the_events_hold_what_the_log_lines_hold() -> None:  # spec §8 item 12
    spans, lines = _run_group(matches=[11, 12], results={"a": "written", "b": "empty"})
    from_events = sorted(
        (
            e.attributes["lakehouse.card"],
            s.attributes["lakehouse.match_key"],
            e.attributes["lakehouse.outcome"],
            e.attributes["lakehouse.rows"],
        )
        for s in spans
        for e in s.events
        if e.name == "lakehouse.compute.result"
    )
    from_lines = sorted((r.step, r.match_key, r.outcome, r.rows) for r in lines if r.msg == "compute match")
    assert from_events == from_lines
    summaries = {
        e.attributes["lakehouse.card"]: e.attributes
        for s in spans
        for e in s.events
        if e.name == "lakehouse.compute.summary"
    }
    for record in (r for r in lines if r.msg == "compute step"):
        assert summaries[record.step]["lakehouse.matches"] == record.matches
        assert summaries[record.step]["lakehouse.deferred_matches"] == record.deferred_matches


def test_a_failed_member_marks_the_visit_and_names_the_error_type() -> None:
    spans, _ = _run_group(matches=[11], results={"a": ValueError("bad frame"), "b": "written"})
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert visit.status.status_code is StatusCode.ERROR
    failed = next(e for e in visit.events if e.attributes["lakehouse.card"] == "a")
    assert failed.attributes["lakehouse.outcome"] == "failed"
    assert failed.attributes["lakehouse.error_type"] == "ValueError"
    assert "bad frame" not in str(dict(failed.attributes))  # the message stays in ops_errors


def test_a_match_that_is_not_reached_has_no_span_and_is_in_the_summary() -> None:
    spans, _ = _run_group(matches=[11, 12, 13], results={"a": "written"}, may_start=[True, False])
    assert len([s for s in spans if s.name == "lakehouse.compute.match"]) == 1
    (summary,) = [e for s in spans for e in s.events if e.name == "lakehouse.compute.summary"]
    assert summary.attributes["lakehouse.deferred_matches"] == 2


def test_an_abandoned_visit_reports_abandoned_for_every_member() -> None:
    spans, _ = _run_group(matches=[11], results=ComputeAbandoned("stop"), members=("a", "b"))
    (visit,) = [s for s in spans if s.name == "lakehouse.compute.match"]
    assert {e.attributes["lakehouse.outcome"] for e in visit.events} == {"abandoned"}


def test_a_step_that_visits_no_match_still_reports_its_summary() -> None:  # Review Focus 1
    spans, _ = _run_group(matches=[], results={"a": "written"})
    (summary,) = [e for s in spans for e in s.events if e.name == "lakehouse.compute.summary"]
    assert summary.attributes["lakehouse.matches"] == 0 and summary.attributes["lakehouse.card"] == "a"


def test_the_summary_names_the_code_digest_of_the_cards_key() -> None:
    spans, _ = _run_group(matches=[11], results={"a": "written"}, code_modules={"a": ("lakehouse.compute.control",)})
    (summary,) = [e for s in spans for e in s.events if e.name == "lakehouse.compute.summary"]
    assert summary.attributes["lakehouse.code_digest"] == ik.code_digest(("lakehouse.compute.control",))


def test_count_events_and_the_counter_hold_the_same_sums() -> None:
    spans, reader = _run_group_with_reader(matches=[11, 12], counts=[("a", "rejected", "unrecognized_event", 2)])
    events = sum(
        e.attributes["lakehouse.items"] for s in spans for e in s.events if e.name == "lakehouse.compute.count"
    )
    assert events == 4 == _points(reader, "lakehouse.compute.items")[0].value


def test_with_telemetry_off_the_log_lines_are_the_same() -> None:
    install_providers("off")
    _, lines = _run_group(matches=[11], results={"a": "written"}, install=False)
    assert [r.msg for r in lines if r.msg.startswith("compute ")] == ["compute match", "compute step"]
    assert [r.msg for r in lines][-1] == "lakehouse.compute.step"  # the one new line, from the step span
```

- [ ] **Step 2: Write the failing warning test** in `tests/unit/test_compute_recorder.py`:

```python
def test_a_warning_raised_twice_from_one_location_counts_twice() -> None:
    visit = Visit(("a", "b"))
    with visit.phase("build", "a", "b"):
        for _ in range(2):
            warnings.warn("slow path", RuntimeWarning, stacklevel=1)  # one code location
    assert ItemCount("a", "warning", "RuntimeWarning", 2) in visit.counts()
    assert ItemCount("b", "warning", "RuntimeWarning", 2) in visit.counts()


def test_a_warning_that_the_step_filters_itself_is_not_counted() -> None:
    visit = Visit(("a",))
    with visit.phase("score", "a"), warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="expected dtype")
        warnings.warn("expected dtype", UserWarning, stacklevel=1)
    assert visit.counts() == ()
```

- [ ] **Step 3: Write the failing checkpoint test** in `tests/unit/test_run_checkpoints.py`:

```python
def test_the_checkpoint_is_asked_after_the_visit_span_once_for_each_written_member() -> None:
    order: list[str] = []
    _run_group(
        matches=[11],
        results={"a": "written", "b": "written"},
        on_written=lambda: order.append("checkpoint"),
        on_span_end=lambda name: order.append(name),
    )
    assert order == ["lakehouse.compute.match", "checkpoint", "checkpoint"]
```

- [ ] **Step 4: Run them.** Expected: no span is found, and the checkpoint comes before the span end.
- [ ] **Step 5: Implement in `base.py`.**
  - `run_compute`: the step span; after the step returns, one `lakehouse.compute.summary` event for each outcome,
    with `code_digest` from `ik.code_digest(step.code_modules[card])`. A step that raises as a whole gets one summary
    event for each of its cards with zero counts, and its span ends `failed` (plan decision 3). Then one
    `"compute warnings"` line for each card and class.
  - `run_per_match_group`: one `unit_span` for each visited match. Before the span ends: the `"compute match"` lines
    (so they carry the span id), one `result` event for each member, one `count` event and one `count_items` call for
    each `ItemCount` of the visit. A failed member calls `fail(type(exc).__name__)`.
  - Count the written members of the visit, and call `control.on_written()` that many times after the span has
    ended.
- [ ] **Step 6: Implement the warning capture** in `Visit.phase`.
- [ ] **Step 7: Run** the three files and `tests/unit/test_tracking_steps.py`. Expected: all passed.

### Task 15: The store: three tables, the second sink, the drain, the dbt model spans (B7, B2)

**Files:**
- Create: `src/lakehouse/card_rows.py`
- Modify: `src/lakehouse/telemetry_export.py`, `src/lakehouse/runs/history.py` (`TABLES`),
  `src/lakehouse/runs/dbt.py` (`DbtNodeResult`), `src/lakehouse/runs/run.py`, `src/lakehouse/cli.py`,
  `dbt/models/gold/_ops__sources.yml`
- Test: `tests/unit/test_card_rows.py` (new), `tests/unit/test_run_history.py`, `tests/unit/test_observability.py`,
  `tests/e2e/test_compute_local.py`

**Interfaces:**

```python
# runs/history.py, TABLES gains (name, DuckDB type):
"ops_card_matches": (
    ("run_id", "VARCHAR NOT NULL"), ("card", "VARCHAR NOT NULL"), ("step", "VARCHAR NOT NULL"),
    ("match_key", "BIGINT NOT NULL"), ("visibility", "VARCHAR NOT NULL"), ("outcome", "VARCHAR NOT NULL"),
    ("rows", "BIGINT NOT NULL"), ("check_ms", "BIGINT NOT NULL"), ("build_ms", "BIGINT NOT NULL"),
    ("score_ms", "BIGINT NOT NULL"), ("write_ms", "BIGINT NOT NULL"), ("error_type", "VARCHAR"),
    ("started_at", "TIMESTAMPTZ NOT NULL"), ("trace_id", "VARCHAR NOT NULL"), ("span_id", "VARCHAR NOT NULL"),
),
"ops_card_counts": (
    ("run_id", "VARCHAR NOT NULL"), ("card", "VARCHAR NOT NULL"), ("match_key", "BIGINT NOT NULL"),
    ("kind", "VARCHAR NOT NULL"), ("reason", "VARCHAR NOT NULL"), ("items", "BIGINT NOT NULL"),
),
"ops_card_runs": (
    ("run_id", "VARCHAR NOT NULL"), ("card", "VARCHAR NOT NULL"), ("unit", "VARCHAR NOT NULL"),  # step | dbt_model
    ("name", "VARCHAR NOT NULL"), ("layer", "BIGINT"), ("state", "VARCHAR NOT NULL"),  # ok | failed | skipped
    ("matches", "BIGINT"), ("rows", "BIGINT"), ("empty_matches", "BIGINT"), ("failed_matches", "BIGINT"),
    ("deferred_matches", "BIGINT"), ("backend", "VARCHAR"), ("library_versions", "VARCHAR"),
    ("code_digest", "VARCHAR"), ("started_at", "TIMESTAMPTZ NOT NULL"), ("duration_ms", "BIGINT NOT NULL"),
    ("platform", "VARCHAR NOT NULL"), ("platform_source", "VARCHAR NOT NULL"), ("instance_type", "VARCHAR"),
    ("cpu_model", "VARCHAR"), ("cpu_arch", "VARCHAR NOT NULL"), ("os_type", "VARCHAR NOT NULL"),
    ("cpu_count", "BIGINT NOT NULL"), ("service_version", "VARCHAR NOT NULL"),
    ("rate_usd_per_hour", "DOUBLE"), ("rate_table_date", "VARCHAR NOT NULL"),
    ("trace_id", "VARCHAR NOT NULL"), ("span_id", "VARCHAR NOT NULL"),
),


# card_rows.py
class CardRowBuffer:
    def __init__(self, *, rate_usd_per_hour: float | None, rate_table_date: str) -> None: ...
    def add_span(self, span: ReadableSpan) -> None: ...  # the three card span kinds; others are refused
    def pending(self) -> int: ...
    def drain(self, conn: duckdb.DuckDBPyConnection, *, run_id: str) -> int: ...  # inserts, then clears; row count


# telemetry_export.py
CARD_SPAN_NAMES: Final = frozenset({"lakehouse.compute.step", "lakehouse.compute.match", "lakehouse.dbt.model"})
class LakeSpanExporter(SpanExporter):
    def __init__(self, sink: SpanSink, *, cards: CardRowBuffer | None = None) -> None: ...


# runs/dbt.py: DbtNodeResult gains started_at: datetime | None and completed_at: datetime | None
# (the "execute" entry of the node's timing list in run_results.json).
```

- A card span goes to `cards` only and makes no write of the steps object. Every other span goes to `sink` only.
- `cli.py` makes one `CardRowBuffer`, and gives it to the exporter and to the run:
  `run_ingestion(..., card_rows: CardRowBuffer | None = None)` and the same parameter on `reparse_matches`. With
  `None` the run drains nothing.
- The platform, the processor and the service version of an `ops_card_runs` row come from the span's resource.
- `history.create_card_tables(conn) -> None` creates the three tables when they are absent. `finish()` calls it
  before the first dbt build, so the views of Task 17 always find their tables (spec B7).
- **The two drain points.** `run.py` registers the drain with `checkpoints.on_publish(...)`, so each in-run
  checkpoint and the run end drain first. `finish()` also drains once after the final dbt build and before the limit
  check and the maintenance (plan decision 14). A stopped run skips that point with its other phases; its rows drain
  at the run-end publish.
- After each dbt build the run calls `record_span("lakehouse.dbt.model", ...)` for each model result that has both
  times, inside the `lakehouse.run.dbt` span. The attributes are `lakehouse.model`, `lakehouse.state` (`ok`,
  `failed` or `skipped`) and `lakehouse.card` when the model name is the id of a card of `SLICE_CARDS`.

- [ ] **Step 1: Write the failing buffer tests** (spans from the in-memory exporter of Task 14's helper):

```python
def test_a_visit_span_becomes_match_rows_and_count_rows(conn: duckdb.DuckDBPyConnection) -> None:
    buffer = CardRowBuffer(rate_usd_per_hour=0.01, rate_table_date="2026-10-26")
    for span in _visit_spans(
        matches=[11], results={"a": "written", "b": "done"}, counts=[("a", "rejected", "unrecognized_event", 2)]
    ):
        buffer.add_span(span)
    assert buffer.drain(conn, run_id="r1") == 3
    assert _rows(conn, "SELECT card, outcome FROM lake.main.ops_card_matches ORDER BY card") == [
        ("a", "written"),
        ("b", "done"),
    ]
    assert _rows(conn, "SELECT card, kind, reason, items FROM lake.main.ops_card_counts") == [
        ("a", "rejected", "unrecognized_event", 2),
    ]
    assert buffer.pending() == 0 and buffer.drain(conn, run_id="r1") == 0


def test_a_match_row_holds_the_ids_of_its_visit_span(conn: duckdb.DuckDBPyConnection) -> None:
    (span,) = _visit_spans(matches=[11], results={"a": "written"})
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    buffer.add_span(span)
    buffer.drain(conn, run_id="r1")
    assert _rows(conn, "SELECT trace_id, span_id FROM lake.main.ops_card_matches") == [
        (format(span.context.trace_id, "032x"), format(span.context.span_id, "016x")),
    ]


def test_a_step_span_becomes_one_run_row_for_each_card_with_the_run_context(conn: Any) -> None:
    buffer = CardRowBuffer(rate_usd_per_hour=0.01, rate_table_date="2026-10-26")
    buffer.add_span(_step_span(cards=("a", "b"), resource=HF_RESOURCE))
    buffer.drain(conn, run_id="r1")
    assert _rows(
        conn,
        "SELECT card, unit, platform, instance_type, cpu_count, rate_usd_per_hour "
        "FROM lake.main.ops_card_runs ORDER BY card",
    ) == [
        ("a", "step", "hf_jobs", "cpu-basic", 2, 0.01),
        ("b", "step", "hf_jobs", "cpu-basic", 2, 0.01),
    ]


def test_an_unregistered_resource_attribute_is_never_stored(conn: Any) -> None:
    buffer = CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    buffer.add_span(_step_span(cards=("a",), resource={**LOCAL_RESOURCE, "team.secret": "x"}))
    buffer.drain(conn, run_id="r1")
    row = conn.execute("SELECT * FROM lake.main.ops_card_runs").fetchone()
    assert "x" not in [str(value) for value in row]
```

- [ ] **Step 2: Write the failing exporter test:**

```python
def test_a_card_span_goes_to_the_card_sink_only() -> None:
    sink, cards = _RecordingSink(), CardRowBuffer(rate_usd_per_hour=None, rate_table_date="2026-10-26")
    exporter = LakeSpanExporter(sink, cards=cards)
    exporter.export(_visit_spans(matches=[11], results={"a": "written"}))
    assert sink.exports == 0 and cards.pending() == 1  # no write of the steps object
    exporter.export([_plain_span("lakehouse.run.dbt")])
    assert sink.exports == 1 and cards.pending() == 1
```

- [ ] **Step 3: Write the failing dbt span tests** (Review Focus 2):

```python
def test_each_timed_model_result_becomes_a_span_inside_the_dbt_span() -> None:
    spans = _run_dbt_step(
        results=[
            _node("model.lakehouse.fct_actions", "success", start=T0, end=T0 + timedelta(seconds=3)),
            _node("model.lakehouse.dim_teams", "success", start=T0, end=T0 + timedelta(seconds=1)),
        ]
    )
    models = {s.attributes["lakehouse.model"]: s for s in spans if s.name == "lakehouse.dbt.model"}
    assert models["fct_actions"].attributes["lakehouse.card"] == "fct_actions"
    assert "lakehouse.card" not in models["dim_teams"].attributes
    parent = next(s for s in spans if s.name == "lakehouse.run.dbt")
    assert all(s.parent.span_id == parent.context.span_id for s in models.values())


def test_a_model_without_timing_gets_no_span_and_one_warning_line(caplog: pytest.LogCaptureFixture) -> None:
    spans = _run_dbt_step(results=[_node("model.lakehouse.fct_actions", "skipped", start=None, end=None)])
    assert not [s for s in spans if s.name == "lakehouse.dbt.model"]
    assert [r.model for r in caplog.records if r.msg == "dbt model without timing"] == ["fct_actions"]


def test_a_build_with_no_run_results_gives_no_model_span() -> None:
    assert not [s for s in _run_dbt_step(results=[]) if s.name == "lakehouse.dbt.model"]
```

- [ ] **Step 4: Run them.** Expected: import errors.
- [ ] **Step 5: Implement** the tables, the buffer, the exporter switch, the `DbtNodeResult` times and the dbt
  spans. Add the three tables to `_ops__sources.yml`.
- [ ] **Step 6: Write the failing run-level tests** in `tests/unit/test_run_history.py`:

```python
def test_the_three_card_tables_exist_empty_before_the_first_build(conn: Any) -> None:
    history.create_card_tables(conn)
    for table in ("ops_card_matches", "ops_card_counts", "ops_card_runs"):
        assert conn.execute(f"SELECT count(*) FROM lake.main.{table}").fetchone() == (0,)


def test_every_publish_drains_first() -> None:
    order: list[str] = []
    policy = _policy(on_guard=lambda: order.append("guard"))
    policy.on_publish(lambda: order.append("drain"))
    policy.now("test")
    policy.run_end()
    assert order == ["drain", "guard", "drain", "guard"]
```

  Add `test_the_steps_object_of_a_calc_run_is_as_before` to `tests/unit/test_observability.py` (spec §8 item 16):
  for a calc run with telemetry on, the object's row keys are those of `TaskRow`, exactly one row is priced, and the
  number of writes equals the number of spans that are not card spans. Add
  `test_the_maintenance_merges_the_files_of_the_card_tables`: after two in-run publishes, the drain of `finish()`
  and the maintenance, each of the three tables has one data file, and the run-end publish adds none. If
  `maintain_tables` selects its tables by a list, add the three names to that list
  (`git grep -n "def maintain_tables" v2/src`).
- [ ] **Step 7: Implement** the registration in `run.py` and the buffer construction in `cli.py` (the rate comes
  from `platform_rate` of the resolved platform).
- [ ] **Step 8: Write the drain-rule tests** in `tests/e2e/test_compute_local.py` (spec §8 items 13 and 14; Mac):
  - `test_a_published_version_holds_each_finished_visit_with_its_rows`: a run with `checkpoint.matches=1`; read
    version N of the catalog through `CatalogReader`; each match that has rows in `spadl_actions` has its row in
    `ops_card_matches`, and both members of the tracking group are in the same version;
  - `test_the_version_of_an_in_run_publish_holds_match_rows_and_no_run_row`: the run publishes at a checkpoint
    inside a step. The test opens the catalog version of that publish (`PublishRecord.seq`), as
    `tests/e2e/test_read_during_run.py` does. That version is what a kill right after the publish leaves: match rows,
    and no `ops_card_runs` row for the running step. A clean stop is not a kill, because it still writes the run row;
  - `test_card_counts_equal_the_reports_over_two_publishes`: the sums of `ops_card_counts` for a card equal the
    sums of the `ConversionReport`, `DflPeriodReport`, link and shape-source counts that the test collects from
    the same matches with a recording visit.
- [ ] **Step 9: Run.** AI-PC: the unit files and the usage guard of Task 12 (now green). Mac: the three e2e tests.
  Expected: all passed.

### Task 16: The log object's hold rule and the failure rule (B8, B9)

**Files:**
- Modify: `src/lakehouse/observability.py` (`_LogCollector`, `ObservabilityWriter`), `src/lakehouse/telemetry.py`,
  `src/lakehouse/compute/base.py`, `src/lakehouse/runs/run.py`, `src/lakehouse/cli.py`
- Test: `tests/unit/test_observability.py`, `tests/unit/test_compute_write_loop.py`

**Interfaces:**

```python
# telemetry.py (the driver calls these; with no collector they do nothing)
def held_log_lines() -> AbstractContextManager[None]: ...  # the compute match loop
def tick() -> None: ...
def write_held_log_lines() -> None: ...  # before a catalog publish
def set_log_holder(holder: LogHolder | None) -> None: ...  # cli.py sets and clears it


class LogHolder(Protocol):
    def hold(self) -> None: ...
    def release(self) -> None: ...  # writes the held lines
    def tick(self) -> None: ...
    def write_held(self) -> None: ...


# observability.py
LOG_FLUSH_INTERVAL_SECONDS: Final = 30.0  # a first value; Task 23 sets it from the measurement


class _LogCollector(logging.Handler):  # implements LogHolder
    def __init__(self, storage: _Store, run_id: str, *, clock: Callable[[], float] = time.monotonic) -> None: ...

    write_failed: bool  # set by a failed write; cleared by the next good write


class ObservabilityWriter:
    write_failed: bool


def telemetry_write_failures(collector: logging.Handler, writer: ObservabilityWriter) -> list[str]: ...
```

- `run_per_match_group` wraps its loop in `held_log_lines()`, calls `tick()` after each visit, and the run's stop
  callable calls `tick()` (`run.py`, `_compute_control`). `run.py` registers `write_held_log_lines` with
  `checkpoints.on_publish`, before the drain of Task 15.
- Every write of the log object runs under the handler's lock (`self.acquire()` / `self.release()` of `Handler`).
- A failed write marks its writer. The run records one `telemetry_failed` warning for each marked object at its
  next drain and at the run end, once for each object and run. After the last catalog publish it writes the log line
  only.

- [ ] **Step 1: Write the failing collector tests:**

```python
def test_a_line_outside_the_loop_is_written_at_once(store: _CountingStore) -> None:
    collector = _collector(store)
    _emit(collector, "lakehouse.run.dbt")
    assert store.puts == 1 and _lines(store) == ["lakehouse.run.dbt"]  # no tick, and a long step may follow


def test_inside_the_loop_a_line_waits_for_a_tick_after_the_interval(store: _CountingStore) -> None:
    clock = _Clock()
    collector = _collector(store, clock=clock)
    collector.hold()
    _emit(collector, "compute match")
    collector.tick()
    assert store.puts == 0  # younger than the interval
    clock.now += LOG_FLUSH_INTERVAL_SECONDS + 1
    collector.tick()
    assert store.puts == 1 and _lines(store) == ["compute match"]
    collector.tick()
    assert store.puts == 1  # nothing held: a tick writes nothing


def test_a_publish_and_the_loop_end_write_the_held_lines(store: _CountingStore) -> None:
    collector = _collector(store)
    collector.hold()
    _emit(collector, "compute match")
    collector.write_held()
    assert store.puts == 1
    _emit(collector, "compute match")
    collector.release()
    assert store.puts == 2 and len(_lines(store)) == 2


def test_the_put_count_of_a_loop_does_not_grow_with_the_matches(store: _CountingStore) -> None:
    def puts(matches: int) -> int:
        store.puts = 0
        clock = _Clock()
        collector = _collector(store, clock=clock)
        collector.hold()
        for _ in range(matches):  # the whole loop takes 100 s of the fake clock
            _emit(collector, "compute match")
            clock.now += 100.0 / matches
            collector.tick()
        collector.release()
        return store.puts

    assert puts(1000) == puts(100) <= 100.0 // LOG_FLUSH_INTERVAL_SECONDS + 1


def test_a_failed_write_is_retried_by_the_next_write_and_reported_once(store: _CountingStore) -> None:
    collector = _collector(store)
    store.fail_next = True
    _emit(collector, "first")
    assert collector.write_failed is True
    _emit(collector, "second")
    assert collector.write_failed is False and _lines(store) == ["first", "second"]
```

- [ ] **Step 2: Write the failing driver and run tests:**
  - `test_the_match_loop_holds_ticks_and_releases` (`test_compute_write_loop.py`): a fake `LogHolder`; the calls for
    two matches are `["hold", "tick", "tick", "release"]`, and `release` is called when the loop raises;
  - `test_a_failing_drain_records_telemetry_failed_and_the_run_ends_ok` (spec §8 item 15);
  - `test_a_write_failure_is_recorded_by_the_runs_thread_once`: a failed log write on a second thread adds no
    `ops_errors` row from that thread; the next drain adds one; a second failure in the same run adds none;
  - `test_a_write_that_fails_after_the_last_publish_gives_the_log_line_only`: no catalog write follows it.
- [ ] **Step 3: Run them.** Expected: today's collector writes on every line, and the new functions are missing.
- [ ] **Step 4: Implement.** In `emit`: append; outside a hold, write; inside a hold, remember the time of the oldest
  held line. `tick` writes when that time is older than the interval. A write that raises sets `write_failed` and
  calls `handleError`, as today. `ObservabilityWriter.export` catches a failed write, sets `write_failed` and keeps
  its rows, so the next export writes them.
- [ ] **Step 5: Run** the two files. Expected: all passed.

### Task 17: The read model, the lease status and the card cost (B10)

**Files:**
- Create: `dbt/models/gold/fct_workflow_matches.sql`, `dbt/models/gold/fct_workflow_runs.sql`
- Modify: `dbt/models/gold/_gold__models.yml`, `src/lakehouse/storage/lease.py`, `src/lakehouse/services/runs.py`
- Test: `tests/unit/test_lease.py`, `tests/unit/test_services.py`, `tests/e2e/test_dbt_handoff.py`

**Interfaces:**
- `lease.run_lease_status(storage: Storage, run_id: str, *, clock: Clock = _utc_now) -> Literal["live", "ended",
  "unknown"]`: `live` while the run's generation is not released and `expires_at + TAKEOVER_GRACE` is in the future;
  `ended` when it is released or expired; `unknown` when no generation names the run.
- `RunService.history()`: a run with no history row is `running` only when its lease is `live`; otherwise
  `interrupted`.
- `fct_workflow_matches` (view, contract enforced): the columns of `ops_card_matches`, and `process_ms` (the sum of
  the four times).
- `fct_workflow_runs` (view, contract enforced), one row for each run and card:
  `run_id`, `card`, `state` (`ok`, `partial`, `failed`, `open`), `started_at`, `duration_ms`, `builds`, `layer`,
  `matches_written`, `matches_done`, `matches_empty`, `matches_failed`, `matches_deferred`, `rows`, `check_ms`,
  `build_ms`, `score_ms`, `write_ms`, `process_ms`, `first_written_seconds`, `median_written_seconds`,
  `p90_written_seconds`, `median_done_check_seconds`, `items_input`, `items_excluded`, `items_rejected`,
  `items_warning`, `backend`, `library_versions`, `code_digest`, `platform`, `platform_source`, `instance_type`,
  `cpu_model`, `cpu_arch`, `os_type`, `cpu_count`, `service_version`, `rate_usd_per_hour`, `rate_table_date`,
  `cost_usd`, `cost_note`, and the seven flags `changed_library_versions`, `changed_backend`, `changed_platform`,
  `changed_instance_type`, `changed_processor`, `changed_service_version`, `changed_code_digest`.
- **The state rule.** `open`: match rows and no `ops_card_runs` row. `failed`: a failed match, a failed build, or a
  run row with the state `failed`. `partial`: deferred matches and no failure. `ok`: the rest.
- **The cost rule.** For a card with match rows: `rate_usd_per_hour * process_ms / 3600000`, rounded to 6 places. It
  is `0` on the platform `local`, and `0` with the note `"no match visited"` for a step that visited no match. It is
  null, with `cost_note`, for an unknown instance type (`"unknown instance type"`), an `open` run (`"run not
  finished"`) and a dbt model row (`"not priced"`: the card is not a compute card).
- **The previous run** of a card is its newest earlier run that has an `ops_card_runs` row. The first such run has
  null flags.
- **The item sums by reason** stay in `ops_card_counts`; the service reads them for the detail view.

- [ ] **Step 1: Write the failing lease tests:** `test_a_held_lease_is_live`, `test_a_released_lease_is_ended`,
  `test_an_expired_lease_is_live_inside_the_grace_and_ended_after_it` (a fixed clock at `expires_at + 1 min`, then at
  `expires_at + 3 min`), `test_a_run_with_no_generation_is_unknown`.
- [ ] **Step 2: Write the failing service tests:**

```python
def test_a_run_with_no_history_row_is_running_only_while_its_lease_is_live() -> None:
    service = _service(progress={"r1": "running"}, lease={"r1": "live"})
    assert [run.status for run in service.history()] == ["running"]
    service = _service(progress={"r1": "running"}, lease={"r1": "ended"})
    assert [run.status for run in service.history()] == ["interrupted"]
```

- [ ] **Step 3: Write the failing view tests** in `tests/e2e/test_dbt_handoff.py` (a seeded catalog, a dbt build of
  the two views; Mac):
  - `test_the_view_sums_equal_the_source_tables`: for each run and card, the outcome counts, the rows and the four
    time sums equal a direct query of `ops_card_matches`;
  - `test_a_dbt_card_with_two_builds_gets_one_row_with_the_sum` (`builds == 2`, the first start time, the state
    `failed` when one build failed);
  - `test_match_rows_without_a_run_row_are_open`;
  - `test_the_state_rule` (one seeded run for each of `ok`, `partial`, `failed`);
  - `test_the_cost_is_rate_times_process_time_and_never_a_silent_zero` (HF: the formula; `local`: `0`; an unknown
    instance type: null with its note; an `open` run: null with its note);
  - `test_the_sum_of_the_card_costs_is_at_most_the_run_spend` (spec §8 item 18: a group visit with a shared build;
    the sum of `process_ms` is at most the wall time of the compute spans);
  - `test_the_flags_compare_with_the_previous_finished_run` (Review Focus 4: run 1 finished, run 2 `open`, run 3
    finished with another code digest; run 3 has `changed_code_digest` true and compares with run 1);
  - `test_a_card_with_no_match_visits_has_a_row_with_zero_matches` (Review Focus 1).
- [ ] **Step 4: Run them.** Expected: the function and the models are missing.
- [ ] **Step 5: Implement.** The percentiles use `quantile_cont` over the `written` rows. The contracts list every
  column with its type and a description that gives the unit and the good direction.
- [ ] **Step 6: Run.** AI-PC: the two unit files. Mac: the e2e file. Expected: all passed.

### Task 18: The limit check and the budget rule (B13, R4)

**Files:**
- Create: `src/lakehouse/runs/limits.py`, `src/lakehouse/runs/budget.py`
- Modify: `src/lakehouse/runs/run.py`, `src/lakehouse/cards/model.py` (the limit fields; Task 19 fills the cards)
- Test: `tests/unit/test_run_limits.py` (new), `tests/unit/test_run_budget.py` (new)

**Interfaces:**

```python
# cards/model.py
class CardLimits(BaseModel):  # frozen, extra="forbid"; None means "no limit set"
    rejected_share: Mapping[str, float] = {}  # reason -> largest accepted share of the input items
    done_check_factor: float | None = None  # largest accepted ratio to the baseline
    written_process_factor: float | None = None
    freshness_hours: float | None = None


# runs/limits.py
BASELINE_RUNS: Final = 7
BASELINE_MIN_RUNS: Final = 3
BASELINE_MIN_MATCHES: Final = 5


@dataclass(frozen=True)
class LimitBreach:
    card: str
    measure: str  # "rejected_share:<reason>", "done_check_seconds" or "written_process_seconds"
    value: float
    limit: float


@dataclass(frozen=True)
class LimitReport:
    breaches: tuple[LimitBreach, ...]
    notes: Mapping[tuple[str, str], str]  # (card, measure) -> "no baseline yet (2 of 3 runs)" or "no value this run"


def check_limits(conn: duckdb.DuckDBPyConnection, *, run_id: str, limits: Mapping[str, CardLimits]) -> LimitReport: ...


# runs/budget.py
@dataclass(frozen=True)
class BudgetFit:
    config: ComputeConfig  # the configuration in force
    limit_seconds: int | None
    problem: str | None  # None, "reduced" or "unreadable"


def fit_budget(config: ComputeConfig, limit: str | None) -> BudgetFit: ...
```

- **Comparable runs** (B13): the same platform, instance type, backend, library versions and code digest; on a
  platform with no instance type also the same `cpu_model`, `cpu_arch`, `os_type` and `cpu_count`.
- The run calls `check_limits` in `finish()`, right after the drain point of Task 15 (after the final dbt build,
  before the maintenance). Each breach is one `ops_errors` warning of the kind `quality_limit`. It never sets the run
  failed. A stopped run makes no limit check.
- The run calls `fit_budget(settings.compute, env.get("HF_JOB_TIMEOUT"))` at its start. `reduced` and `unreadable`
  each give one `ops_errors` warning of the kind `compute_budget`. A run that reads a limit writes the log line
  `"compute budget"` with `limit_seconds`, `configured_budget_seconds` and `budget_seconds`.

- [ ] **Step 1: Write the failing limit tests** (a seeded catalog with the three tables):

```python
def test_a_rejected_share_over_its_limit_is_one_breach(conn: Any) -> None:
    _seed_run(conn, "r1", card="spadl_actions:idsse", items={"input": 1000, ("rejected", "unrecognized_event"): 30})
    limits = {"spadl_actions:idsse": CardLimits(rejected_share={"unrecognized_event": 0.01})}
    assert check_limits(conn, run_id="r1", limits=limits).breaches == (
        LimitBreach("spadl_actions:idsse", "rejected_share:unrecognized_event", 0.03, 0.01),
    )


def test_a_run_inside_its_limits_has_no_breach(conn: Any) -> None: ...


def test_a_timing_check_needs_three_comparable_runs(conn: Any) -> None:
    for run_id in ("r1", "r2"):
        _seed_run(conn, run_id, card="line_breaking", written_seconds=[10.0] * 5)
    _seed_run(conn, "r3", card="line_breaking", written_seconds=[100.0] * 5)
    limits = {"line_breaking": CardLimits(written_process_factor=1.5)}
    report = check_limits(conn, run_id="r3", limits=limits)
    assert report.breaches == ()
    assert report.notes[("line_breaking", "written_process_seconds")] == "no baseline yet (2 of 3 runs)"


def test_a_slow_run_against_three_comparable_runs_is_a_breach(conn: Any) -> None: ...  # value 100, limit 15


@pytest.mark.parametrize("change", ["instance_type", "library_versions", "code_digest", "backend", "platform"])
def test_a_run_after_a_change_has_no_baseline(conn: Any, change: str) -> None: ...


def test_on_hf_a_new_processor_model_keeps_the_baseline_and_on_local_it_does_not(conn: Any) -> None: ...


def test_an_open_or_failed_earlier_run_is_not_a_baseline(conn: Any) -> None: ...  # Review Focus 4


def test_a_run_with_fewer_than_five_done_matches_makes_no_skip_check_comparison(conn: Any) -> None: ...
```

- [ ] **Step 2: Write the failing budget tests:**

```python
CONFIG = ComputeConfig()  # budget 21300, startup allowance 300


@pytest.mark.parametrize(
    ("limit", "budget", "problem"),
    [
        (None, 21300, None),  # no limit: no check
        ("21600", 21300, None),  # it fits exactly
        ("30000", 21300, None),
        ("10000", 9700, "reduced"),  # the limit less the startup allowance
        ("6h", 21300, "unreadable"),
        ("", 21300, "unreadable"),
    ],
)
def test_the_budget_fits_the_jobs_own_limit(limit: str | None, budget: int, problem: str | None) -> None:
    fit = fit_budget(CONFIG, limit)
    assert (fit.config.budget_seconds, fit.problem) == (budget, problem)


def test_with_no_time_left_the_compute_starts_no_match() -> None:
    fit = fit_budget(CONFIG, "400")  # 100 s of budget, less than the reserves
    control = ComputeControl.for_layer(
        fit.config, started_at=T0, layer=1, now=lambda: T0, stop=lambda: False, on_written=lambda: None
    )
    assert control.may_start_match() is False
```

  and in the run tests: `test_a_reduced_budget_records_one_compute_budget_warning_with_both_values`,
  `test_a_local_run_records_nothing_for_the_budget`,
  `test_a_seeded_breach_records_quality_limit_and_the_run_ends_ok` and
  `test_the_limit_check_reads_a_step_that_no_checkpoint_drained`. The last one runs `finish()` with the real
  `CardRowBuffer` and checkpoint thresholds that never fire inside the compute. The rows of the last step reach the
  tables only through the drain of `finish()`. A zero limit on a rejected share then gives one `quality_limit`
  warning.
- [ ] **Step 3: Run them.** Expected: the modules are missing.
- [ ] **Step 4: Implement.** `fit_budget` makes the reduced configuration with
  `config.model_copy(update={"budget_seconds": ...})`. `model_copy` does not run the `_room` validator. That is
  intended: a budget below the reserves is the stated case "no time is left". `check_limits` reads the three source
  tables with SQL, not the views, because dbt builds the views and the check runs inside the run.
- [ ] **Step 5: Run** the two files and `tests/unit/test_compute_control.py`. Expected: all passed.

---

## Phase C — The AI/ML Workflows page

### Task 19: The card model and the card texts (C5, B4)

**Files:**
- Modify: `src/lakehouse/cards/model.py`, `src/lakehouse/cards/slice.py`
- Test: `tests/unit/test_workflow_cards.py`

**Interfaces:**

```python
class CardReference(BaseModel):  # frozen, extra="forbid"
    citation: str
    role: str  # what the card takes from the work
    source: str  # where the citation was copied from: a path in this repository, or "silly-kicks ADR-<number>"


class CardSource(BaseModel):  # frozen, extra="forbid"
    module: str  # for example "src/lakehouse/compute/pitch_control.py"
    test: str


# WorkflowCard gains, all optional:
description: str = ""
references: tuple[CardReference, ...] = ()
no_reference_note: str = ""  # the reason, when the card has no recorded reference
reasons: Mapping[str, tuple[str, ...]] = {}  # item kind -> the closed list of its reasons (spec B4)
monitoring: CardLimits = CardLimits()  # the limits; Task 23 sets the values
measured: str = ""  # the measurement that the limits come from, with its date
idempotency: str = ""
source: CardSource | None = None
```

- [ ] **Step 1: Write the failing tests:**

```python
def test_every_compute_card_explains_itself() -> None:
    for card in (c for c in SLICE_CARDS if c.type == "compute"):
        assert card.description.strip(), card.id
        assert card.idempotency.strip(), card.id
        assert card.source is not None, card.id
        assert (V2_ROOT / card.source.module).is_file() and (V2_ROOT / card.source.test).is_file(), card.id


def test_a_card_has_references_or_says_that_it_has_none() -> None:
    for card in (c for c in SLICE_CARDS if c.type == "compute"):
        assert bool(card.references) != bool(card.no_reference_note.strip()), card.id


def test_a_reference_from_this_repository_is_in_its_source_file() -> None:
    for card in SLICE_CARDS:
        for reference in card.references:
            if not reference.source.startswith("silly-kicks ADR-"):
                assert reference.citation in (REPO_ROOT / reference.source).read_text(encoding="utf-8"), card.id


def test_the_reasons_of_a_card_are_the_closed_lists_of_the_spec() -> None:
    reasons = {card.id: card.reasons for card in SLICE_CARDS}
    assert reasons["spadl_actions:idsse"] == {
        "excluded": ("excluded_event", "pre_kickoff"),
        "rejected": ("unrecognized_event", "unparseable_time", "incomparable_time"),
    }
    assert reasons["spadl_actions:statsbomb"] == {
        "excluded": ("excluded_event",),
        "rejected": ("unrecognized_event",),
    }
    assert reasons["line_breaking"] == {"excluded": ("outside_frame_coverage",), "rejected": ("unlinked_action",)}
    assert reasons["shape_graphs"] == {"rejected": ("too_few_players", "degenerate", "direction_unresolved")}
    assert reasons["pitch_control"] == {}
```

- [ ] **Step 2: Run them.** Expected: `AttributeError: 'WorkflowCard' object has no attribute 'description'`.
- [ ] **Step 3: Implement the fields.** Fill the eight compute cards: the description, the idempotency text (the
  skip-key rule of the card, in one or two sentences), the source and the reasons. Copy each reference from the v1 card
  of the same method (`workflow-cards/wf-pitch-control.yaml`, `wf-shape-graphs.yaml`, `wf-line-breaking.yaml`; for the
  SPADL cards the v1 card that holds the SPADL reference, found with `git grep -n -i spadl -- workflow-cards`) or
  from a silly-kicks ADR, as spec C5 says. Record each citation that comes from a silly-kicks ADR in the ledger with
  its file and line, because no test can read that repository. The view, mart and source cards get a description.
- [ ] **Step 4: Run** the file. Expected: all passed.

### Task 20: `WorkflowService` (C1, C2)

**Files:**
- Create: `src/lakehouse/services/workflows.py`
- Modify: `src/lakehouse/ui/shell.py` (`Services.workflows`) and the place that builds `Services`
  (`git grep -n "RunService(" v2/src`)
- Test: `tests/unit/test_services.py`

**Interfaces:**

```python
RUN_LIST_CAP: Final = 30
MATCH_LIST_CAP: Final = 500
WINDOW_DAYS: Final = 30

CardRunState = Literal["ok", "partial", "failed", "running", "interrupted"]


@dataclass(frozen=True)
class CardRun:
    run_id: str
    started_at: datetime
    state: CardRunState
    trigger: str | None
    platform: str
    platform_is_default: bool
    instance_type: str | None
    processor: str  # the model name, else the architecture
    matches: Mapping[str, int]  # written, done, empty, failed, deferred
    rows: int
    check_seconds: float
    work_seconds: float  # build, score and write
    first_written_seconds: float | None
    median_written_seconds: float | None
    p90_written_seconds: float | None
    cost_usd: float | None
    cost_note: str | None
    changed: tuple[str, ...]  # the names of the flags that are true


@dataclass(frozen=True)
class CardRecord:
    card: WorkflowCard
    last_run: CardRun | None
    missing: str | None  # "not run", "planned" or "no telemetry for this run"; None when last_run is set
    cost_30d_usd: float | None
    mean_cost_usd: float | None
    cost_note: str | None  # "not priced" (not a compute card), "no match visited", or the note of the view
    freshness: Literal["fresh", "stale", "never run"]
    freshness_hours: float | None
    breaches: tuple[LimitBreach, ...]
    limit_notes: Mapping[str, str]  # measure -> "no baseline yet (2 of 3 runs)" or "no value this run"


@dataclass(frozen=True)
class CardDetail:
    record: CardRecord
    runs: tuple[CardRun, ...]
    runs_cut: bool
    visits: tuple[CardVisit, ...]  # the last run: match label, outcome, rows, the four times, error type, span id
    visits_cut: bool
    item_sums: tuple[ItemSum, ...]  # the last run: kind, reason, items, share of the input
    reads: tuple[str, ...]
    read_by: tuple[str, ...]


@dataclass(frozen=True)
class TimelineItem:
    label: str
    kind: Literal["step", "card"]
    started_at: datetime
    seconds: float
    state: str


class WorkflowService:
    def __init__(
        self, storage: Storage, *, cards: Sequence[WorkflowCard] = SLICE_CARDS, clock: Callable[[], datetime] = _utc_now
    ) -> None: ...
    def records(self) -> list[CardRecord]: ...
    def stats(self) -> WorkflowStats: ...  # the six figures of the stats bar (C3)
    def detail(self, card_id: str) -> CardDetail: ...
    def timeline(self) -> tuple[TimelineItem, ...]: ...  # the last run: its steps and its cards
    def visit_log_lines(self, run_id: str, span_id: str) -> list[LogRecord]: ...
```

- Sums and counts run in SQL over the whole window. Every list query has a `LIMIT` one above its cap, so the service
  can tell that a list was cut.
- The match label of a visit comes from `dim_matches`. No match key leaves the service as display text.
- The event-source cards read `ops_module_runs` of the provider's modules (C2). The `publish` card is `planned`.

- [ ] **Step 1: Write the failing tests** (a seeded local lake; the fixture pattern of this file):
  - `test_there_is_one_record_for_each_card`: 18 records; `publish` has `missing == "planned"`;
  - `test_a_card_with_no_run_says_not_run_never_run_and_not_priced` (Review Focus 1): `last_run is None`,
    `missing == "not run"`, `freshness == "never run"`, `cost_30d_usd is None`, and no figure is `0`;
  - `test_a_30_day_sum_is_exact_over_more_runs_than_the_list_cap`: 40 seeded runs of one card; `detail().runs` has
    30 with `runs_cut is True`; `cost_30d_usd` equals the sum over the 40;
  - `test_the_window_is_on_the_start_time_and_inclusive_at_30_days` (Review Focus 5): a run that started exactly 30
    days before the fixed clock counts; one that started one second earlier does not; a run that started inside the
    window and ended after it counts whole;
  - `test_an_open_card_run_is_running_under_a_live_lease_and_interrupted_after_it` (spec §8 item 14);
  - `test_the_event_source_cards_read_the_run_history`;
  - `test_the_last_full_run_needs_every_active_compute_card_with_no_failed_and_no_deferred_match`;
  - `test_the_visit_log_lines_are_those_of_the_span` (spec §8 item 24): the lines of `read_logs` whose `span_id`
    is the visit's;
  - `test_a_visit_shows_the_match_label_and_never_the_key`;
  - `test_a_dbt_card_reads_its_model_builds` (`fct_actions`: `builds`, the duration, the state);
  - `test_a_card_without_a_baseline_says_so_with_the_count` (B13: `limit_notes` holds "no baseline yet (2 of 3
    runs)", and `breaches` is empty).
- [ ] **Step 2: Run them.** Expected: `ModuleNotFoundError: lakehouse.services.workflows`.
- [ ] **Step 3: Implement.** Read through the catalog reader that `RunService` uses. The lease rule is
  `lease.run_lease_status` of Task 17.
- [ ] **Step 4: Run** the file and `uv run lint-imports`. Expected: all passed; the UI contract still holds.

### Task 21: The page (C3, C4, C8)

**Files:**
- Create: `src/lakehouse/ui/pages/_workflows_data.py`, `src/lakehouse/ui/pages/_workflows_charts.py`
- Modify: `src/lakehouse/ui/pages/workflows.py`, `src/lakehouse/ui/pages/_workflows_dag.py`
- Test: `tests/unit/test_workflows_page.py`, `tests/unit/test_workflows_charts.py` (new),
  `tests/e2e/test_page_latency.py`

**Interfaces:**

```python
# _workflows_charts.py: pure functions; the module imports the standard library only.
@dataclass(frozen=True)
class TimelineBar:
    label: str
    offset_seconds: float  # from the start of the run
    seconds: float
    state: str
    kind: str  # "step" or "card"


def build_timeline_svg(bars: Sequence[TimelineBar]) -> str: ...
def build_distribution_svg(seconds: Sequence[float], *, bins: int = 20) -> str: ...
def build_trend_svg(points: Sequence[tuple[str, float]]) -> str: ...  # (run label, median seconds)


# _workflows_data.py
TABLE_HEADERS: Final = (
    "Name",
    "Type",
    "Platform",
    "Trigger",
    "Status",
    "Last Run",
    "First match",
    "Guard Duration",
    "Workflow Duration",
    "Entities",
    "Cost (30d)",
    "Avg/Run",
    "Freshness",
    "Note",
)
HELP: Final[Mapping[str, str]]  # one text for each header and each stat: the unit and the good direction
DETAIL_SECTIONS: Final = (
    "Overview",
    "Data Flow",
    "Execution",
    "Monitoring",
    "Cost Transparency",
    "Academic Provenance",
    "Dependencies",
    "Idempotency & Source Code",
)


def timeline_bars(items: Sequence[TimelineItem]) -> list[TimelineBar]: ...  # the service's items as chart bars
def card_row(record: CardRecord) -> dict[str, str]: ...
def stats_cells(stats: WorkflowStats) -> list[tuple[str, str, str]]: ...  # label, value, help
def detail_markdown(detail: CardDetail, section: str) -> str: ...
```

- [ ] **Step 1: Write the failing chart tests:**

```python
EVENT_ATTRIBUTE = re.compile(r"\son[a-z]+\s*=")  # for example onclick=
BUILDERS = [
    lambda: build_timeline_svg([TimelineBar('A&B <FC> "x"', 0.0, 12.0, "ok", "step")]),
    lambda: build_distribution_svg([1.0, 2.5, 2.5, 40.0]),
    lambda: build_trend_svg([("run <1>", 2.0), ("run 2", 2.4)]),
]


@pytest.mark.parametrize("build", BUILDERS)
def test_a_chart_is_a_static_svg(build: Callable[[], str]) -> None:
    svg = build()
    defusedxml.ElementTree.fromstring(svg)  # well-formed
    lowered = svg.lower()
    for banned in ("<script", "<image", "<foreignobject", "href=", "javascript:"):
        assert banned not in lowered, banned
    assert EVENT_ATTRIBUTE.search(lowered) is None


def test_text_from_data_is_escaped() -> None:  # Review Focus 3
    svg = build_timeline_svg([TimelineBar("A&B <FC>", 0.0, 12.0, "ok", "step")])
    assert "A&amp;B &lt;FC&gt;" in svg and "<FC>" not in svg


@pytest.mark.parametrize(
    "build",
    [
        lambda: build_timeline_svg([]),
        lambda: build_distribution_svg([]),
        lambda: build_trend_svg([]),
    ],
)
def test_a_chart_with_no_data_says_so(build: Callable[[], str]) -> None:
    assert "no data" in build()


def test_the_distribution_size_does_not_grow_with_the_matches() -> None:
    assert build_distribution_svg([float(i % 97) for i in range(5000)]).count("<rect") <= 22
```

- [ ] **Step 2: Write the failing page tests:**
  - `test_the_table_has_the_v1_columns_and_the_note` (`TABLE_HEADERS`, in this order);
  - `test_every_header_and_every_stat_has_help_text` (C8);
  - `test_a_missing_value_shows_its_reason`, with one case for each of "not run", "planned", "not priced",
    "running", "interrupted" and "no telemetry for this run"; no cell of a row is empty or a bare `0`;
  - `test_a_default_platform_is_marked` (the cell reads `local (default)`);
  - `test_the_detail_view_has_the_eight_sections_of_v1`;
  - `test_the_detail_view_shows_what_changed`, `test_the_detail_view_lists_failed_visits_by_error_type` (spec §8
    items 25 and 26);
  - `test_a_cut_list_says_that_it_is_cut`;
  - `test_the_filters_are_type_status_and_freshness`;
  - `test_the_dag_marks_the_last_run_state_and_the_freshness_of_each_node`;
  - `test_a_cell_with_text_from_data_is_escaped` (Review Focus 3: a warning class named `A<b>`);
  - `test_the_page_stays_operator_only` (`"workflows"` is not in `ANON_VIEWABLE_ROUTES`);
  - `test_warnings_are_shown_by_card_and_never_summed_over_cards` (plan decision 6);
  - `test_a_compute_card_with_no_visit_says_no_match_visited_and_another_card_says_not_priced` (C8).
- [ ] **Step 3: Run them.** Expected: the modules and the constants are missing.
- [ ] **Step 4: Implement.** The page reads `services.workflows` only and holds no query. The stats bar, the
  filters and the table follow C3. The card selector follows the Run selector of `runs.py`. The timeline, the
  distribution and the trend go through `Content` elements with `RawHtml`, like the graph. The visit selector shows
  `visit_log_lines`.
- [ ] **Step 5: Extend** `tests/e2e/test_page_latency.py::test_page_render_within_budget` to the Workflows page on a
  seeded lake of 30 runs and 500 matches for each card: 3 s for the first load, 500 ms cached.
- [ ] **Step 6: Run.** AI-PC: the two unit files and the static gate. Mac: the latency test and the default tier.
  Expected: all passed.

---

## Phase R — Real-scale runs, calibration, documents and the commit

### Task 22: The Mac lake run and its measurements (R1, R2; spec §8 items 4 to 8, 10 and 21)

**Files:** None in the repo, but `tests/bench/budget.json`. The measurement scripts live in
`D:\Temp\claude-skunk\scratch\` and run on the Mac from `$TMPDIR`. Each result goes to the ledger with its command.

- [ ] **Step 1: Sync** the working tree to the Mac with the sync script. Check first that no run is live there
  (`pgrep -fl "lakehouse|pytest"` prints nothing).
- [ ] **Step 2: Run** `lakehouse run` on the Mac lake in the background. Repeat it until no card reports a deferred
  match. Report progress every few minutes. Expected: each run ends `ok` with no `compute_failed`.
- [ ] **Step 3: idsse parity on the lake** (spec §8 item 4). For each public idsse match: SPADL from the lake
  against the silly-kicks parser path on the raw DFL files of the raw archive, on the columns of Task 8. The lake
  side has v2's own orientation (`fct_match_params`); the reference takes `derive_idsse_home_team_start_left`.
  Expected: 0 differences. Name each match whose raw files are not in the archive, and each public idsse match that
  is absent from the lake, with the reason of its ingest error. A difference with no named rule is a STOP gate.
- [ ] **Step 4: Times.** The Gradient Sports action clock gap, measured as in the last cycle (the median was 0.8
  s): expected about 0. The bronze-time spot checks of the no-duration plan for all five providers (A9).
- [ ] **Step 5: pitch_control.** The S oracle of the performance plan (Task 9 there) on real matches: the batch
  values equal the per-frame values bit for bit. Measure the peak memory and the time for three pairs of
  `WAVE_FRAMES` and `MAX_FRAMES_PER_CHUNK` on the largest match.
- [ ] **Step 6: shape_graphs.** The share of each `shape_graph_source` by provider, from `ops_card_counts`.
  `direction_unresolved` above 0 is a STOP gate.
- [ ] **Step 7: The bench tier.** Record `tests/bench/budget.json` again. Write a table of each old and new value in
  the ledger. A new scorer that is slower per frame than the code it replaces is a STOP gate. Run the pitch_control
  backend bench and the line_breaking chunk gate (A10).
- [ ] **Step 8: The page on the Mac.** Start the web app, sign in with the local `test-user` account, and compare
  the Workflows page with the run: every card has its last run, the timeline shows the run, and no cell is blank.
- [ ] **Step 9: Read the numbers for Task 23** from `fct_workflow_runs` and `fct_workflow_matches`: the rejected
  shares by card and reason, the skip-check and process times, the run cadence, and the time of one write of the log
  object.

### Task 23: The values that come from measurements (C6, B8, A6)

**Files:**
- Modify: `src/lakehouse/cards/slice.py`, `src/lakehouse/compute/tuning.py`, `src/lakehouse/observability.py`
- Test: `tests/unit/test_workflow_cards.py`

- [ ] **Step 1: Write the failing test:**

```python
def test_every_limit_names_its_measurement() -> None:
    for card in (c for c in SLICE_CARDS if c.type == "compute"):
        limits = card.monitoring
        has_limit = bool(limits.rejected_share) or any(
            value is not None
            for value in (limits.done_check_factor, limits.written_process_factor, limits.freshness_hours)
        )
        assert has_limit, card.id
        assert re.search(r"20\d\d-\d\d-\d\d", card.measured), card.id
```

- [ ] **Step 2: Set the values** from the numbers of Task 22 Step 9, each with a margin, and write the measurement
  and its date in `measured`: the rejected-share limits, the two timing factors, the freshness limit in hours.
  Set `WAVE_FRAMES`, `MAX_FRAMES_PER_CHUNK` and `SHAPE_CHUNK_FRAMES` (peak memory under the 16 GB of `cpu-basic`
  with a margin of 25 % or more) and `LOG_FLUSH_INTERVAL_SECONDS`. Record each value and its reason in the ledger.
- [ ] **Step 3: Run** the file and the unit tests of Tasks 10, 11 and 16. Expected: all passed.

### Task 24: The rollback rehearsal (R5; spec §8 item 20)

**Files:** None in the repo.

- [ ] **Step 1: On the Mac, make a copy** of the lake that the new code wrote, and a config folder that points at
  the copy. The real lake is not used in this task.
- [ ] **Step 2: Extract the old code** (the base commit of Task 0) into a temporary folder on the Mac with the
  sync script's archive form, and run `uv sync --locked` there.
- [ ] **Step 3: Run the old code on the copy:** `lakehouse run`. Expected: `ok`.
- [ ] **Step 4: Start the old web app on the copy** and open the Monitoring, Runs and Workflows pages. Expected:
  each renders with no error.
- [ ] **Step 5:** If a step fails, STOP. The real rollback steps are then written into `docs/ops/deploy.md` before
  any HF deploy.
- [ ] **Step 6: List, then remove** the copy and the two temporary folders. They are this task's own artifacts.

### Task 25: Documents (spec §9)

The documents are written before the implementation review, so the reviewers read them with the code. The values
that only the HF lake gives (Task 27 Step 8) are added there and are part of the delta review of Task 28.

**Files:**
- Modify: `docs/adrs/ADR-009-otel-api-seam.md`, `ADR-012-observability-object.md`,
  `ADR-017-tracking-compute-scale.md`, `docs/specs/2026-11-04-v2-calc-layer-tracking-metrics-design.md`,
  `docs/ops/deploy.md`, `AGENTS.md`, `architecture.dsl`, `architecture.html`
- Create: `docs/adrs/ADR-019-calc-layer-telemetry.md`

- [ ] **Step 1: ADR-009 amendment:** the new names, the three new registries and the new seam functions.
- [ ] **Step 2: ADR-012 amendment:** the three tables, the drain rule with its two drain points, the write rule of
  the log object inside the compute match loop, the failure rule of both objects, the per-card share of the spend
  estimate, the platform resolver with the amended OBS-B24 rule, the key of the rate table.
- [ ] **Step 3: ADR-017 amendment:** the two scorers back in the default run, where the calibration reads from, the
  budget rule against the job's own limit. The calibration values come in Task 27.
- [ ] **Step 4: ADR-019 (new, Nygard format):** the telemetry model (signals, the card as the unit, the store) and
  the page's data contract.
- [ ] **Step 5: The calc-layer spec:** D10 closed with the date; D4 replaced by §6 of this cycle's spec.
- [ ] **Step 6: `docs/ops/deploy.md`:** the tables, how a run finds its platform, the rollback steps.
  **`AGENTS.md`:** one rule for the calc-layer telemetry seam, and one rule for the version: each v2 cycle commit
  raises `version` in `v2/pyproject.toml`, because `service.version` is what "what changed" compares. Each rule has
  its pointer.
- [ ] **Step 7: The architecture model:** update `architecture.dsl` (the telemetry path from the run to the page)
  and render `architecture.html` with the `mad-scientist-skills:c4` skill.
- [ ] **Step 8: Owner gate.** Ask the owner whether the ingest-loop item of spec §10 O3 gets an entry in the
  repository's `TODO.md`. Write nothing there without the answer.

### Task 26: The gate and the A/B implementation review

No code goes to the HF lake before this review. The card tables are append-only, and a finding that changes a value
after an HF recompute costs more nights of recompute.

- [ ] **Step 1: Static gate** on the AI-PC. Expected: all five commands pass.
- [ ] **Step 2: Default tier and bench tier on the Mac**, on the exact tree (sync script). Expected: 0 failed.
  Record the counts.
- [ ] **Step 3: `mad-scientist-skills:final-review`** over the cycle's diff against `main`. Fix what it finds.
- [ ] **Step 4: Audit the diff against the spec**, not against this task list: each goal and each item of spec §8
  that does not need the HF lake has its evidence in the ledger.
- [ ] **Step 5: A/B implementation review.** Send the requests to reviewers A and B. Wait for both reports. Fix or
  answer each finding. Take a disagreement between A and B to the owner. A fix that changes a computed value means
  Task 22 runs again for the cards it touches.

### Task 27: The HF lake (R3, R4, R6; spec §8 items 14, 19, 21, 22, 23 and 29)

**Files:**
- Modify (Step 8): `src/lakehouse/config/model.py`, `tests/unit/test_config_model.py`, `docs/ops/deploy.md`,
  `docs/adrs/ADR-017-tracking-compute-scale.md`

Read `project_v2_hf_production_topology.md` first. It holds the Space, bucket and job ids and the redeploy
procedure. Never guess an id.

- [ ] **Step 1: The profile job (read-only).** One job on `cpu-basic` runs `scripts/profile_tracking_compute.py`
  for pitch_control and shape_graphs on the largest match of each provider, with the sizes of Task 23. Record the
  seconds per match and the peak memory.
- [ ] **Step 2: Owner gate O1.** Compute the number of nights that the backfill of the two scorers needs at the
  present budget. Report it. The owner chooses: the nightly runs catch up, or a backfill on a larger flavour.
- [ ] **Step 3: Deploy** the job image Space and the ops Space, as `docs/ops/deploy.md` says. **Owner's go first**
  for any step that changes the lake's configuration or the schedule.
- [ ] **Step 4: The first runs.** As the owner chose in Step 2. Each run ends `ok` with no `compute_failed`.
- [ ] **Step 5: Verify on the HF lake**, through the Space's storage (the HF token only):
  - the card rows of a scheduled run show `hf_jobs`, the flavour, a processor and the service version `0.2.0`; the
    run's spend on the Monitoring page is the rate times the run's hours, with no cost error; the card cost uses the
    same rate (item 23);
  - the `"compute budget"` log line shows the limit that the run read and the budget in force (item 29);
  - during a live run, after a publish, the page shows the card's run as `running`; the lease state is readable
    with the Space's token (item 14);
  - the page render stays inside 3 s and 500 ms on the Space (item 19).
- [ ] **Step 6: Owner step: the live HF tier** (spec §8 item 22). Ask the owner to launch the live HF tier
  (`tests/hf`, the markers `hf_job` and `hf_space`) on the deployed tree, with the test-bucket token that only the
  owner holds. Expected: 0 failed. If the owner does not launch it, record the owner's words in the ledger; the
  item is then open, not done.
- [ ] **Step 7: The owner checks** the Workflows, Runs and Monitoring pages on the ops Space. They need the
  owner's HF sign-in.
- [ ] **Step 8: Re-calibrate** (R4). Read from `fct_workflow_matches` and `fct_workflow_runs` on the HF lake: the
  slowest match of any card, and the skip-check segment of a night with no new match. Set the `compute.*` values
  with a margin of 25 % or more: the defaults in `config/model.py` (with its test), `docs/ops/deploy.md` and
  ADR-017. **Owner's go first**, then set the same values on the HF config.

### Task 28: The delta review, the final gate and the commit

- [ ] **Step 1: The gate again** on the final tree: the static gate on the AI-PC, the default tier on the Mac.
  Expected: all pass, 0 failed.
- [ ] **Step 2: A/B delta review.** Send both reviewers the diff since the review of Task 26: the fixes of that
  review, the calibration values and the documents of Task 27. Wait for both reports. Fix or answer each finding.
- [ ] **Step 3: Audit against the spec:** each goal G1 to G8 and each item of spec §8 has its evidence in the
  ledger. The definition of done of spec §12 holds.
- [ ] **Step 4: Ask the owner for the commit.** Show `git status --short` and `git diff --stat main`. One commit:
  `feat(v2): silly-kicks 4.145.0, calc-layer telemetry, AI/ML Workflows page`, with the documents of Task 25.
- [ ] **Step 5:** The push and the pull request each need their own approval.

---

## Plan decisions for the reviewers

The spec leaves these open. Each is the author's call.

1. The visit recorder and the `produce(row, match_key, visit)` contract come before Phase A (Task 4), so each
   adapter records its counts from its first version. Emission comes in Phase B.
2. `lakehouse.platform_source` is a resource attribute and also an attribute of the `lakehouse.run` span. The spec
   wants it on the `lakehouse.run` log line (B12), and a step log line holds span attributes only.
3. A step that raises as a whole gets one summary event for each of its cards, with zero counts, and its
   `ops_card_runs` state is `failed`. The spec's B3 does not name this case.
4. `lakehouse.layer` on a `lakehouse.compute.step` span is the compute layer number (1 or 2).
5. A group's step name is its member names joined with `+`.
6. `Visit.phase` counts the warnings, for each card of the phase. So a warning in a shared build counts for each
   card that used the build. The page shows warnings by card only, and never a sum over cards.
7. The wave and chunk sizes live in the infra module `compute/tuning.py`, so a new size re-keys no match.
8. `history.create_card_tables` creates the three tables before the first dbt build of a run.
9. `fit_budget` allows a budget below the reserves; the compute then starts no match.
10. The item sums by reason are not columns of `fct_workflow_runs`. The service reads `ops_card_counts`.
11. The idsse rename map is built from `parsers.idsse_fields.EVENTS_ATTRIBUTES` by the parser's own bronze rule
    (Task 8). `lakehouse.parsers.idsse_fields`, `lakehouse.parsers.xmlmap` and `lakehouse.exact` join
    `SPADL_CODE_MODULES`; `lakehouse.errors` joins the infra list.
12. A reference that was copied from a silly-kicks ADR is checked by hand and recorded in the ledger. A reference
    from this repository is checked by a test.
13. The v2 version goes from `0.1.0` to `0.2.0` in Task 3, before the first real run, so every card row of this
    cycle holds it. `AGENTS.md` gets the rule that each v2 cycle commit raises the version (Task 25).
14. The run drains the card rows at one more point than spec B7 names: in `finish()`, after the final dbt build and
    before the limit check and the maintenance. B7 does not forbid it. Without it the limit check reads a partial
    run, and the maintenance cannot merge the files of the last drain.
15. The A/B implementation review (Task 26) comes before the HF deploy (Task 27). A delta review (Task 28) covers
    what changes after it.

## Owner gates in this plan

| Where | Gate |
|---|---|
| Task 0 | Pull request #662 is merged before the cycle starts. |
| Task 25 Step 8 | A `TODO.md` entry for the ingest loop. |
| Task 27 Step 2 | O1: the HF backfill of the two scorers. |
| Task 27 Steps 3 and 8 | A change of the lake's configuration or of the schedule. |
| Task 27 Step 6 | The owner launches the live HF tier. |
| Task 27 Step 7 | The owner's check of the pages on the ops Space. |
| Task 28 Steps 4 and 5 | The commit, the push, the pull request. |
| Any STOP gate | Tasks 1, 2, 3, 8, 22 and 24. |

## Spec coverage

| Spec item | Task |
|---|---|
| G1, §8 items 1 and 2 | 3, 9, 10, 11 |
| G2, §8 items 3 to 9 | 5 to 11 (code), 22 (the lake) |
| A9, A10, §8 item 10 | 5 to 8, 22 |
| G3, B2 to B6, §8 items 11 to 13 | 4, 12, 14, 15 |
| G4, B7, §8 items 13 to 15 | 14, 15, 16 |
| B8, B9, §8 items 15 and 16 | 15, 16 |
| B10, §8 items 17 and 18 | 17 |
| G8, B12, R7, §8 items 23 and 30 | 1, 13, 15, 27 |
| B13, §8 item 27 | 18, 23 |
| R4, §8 item 29 | 18, 27 |
| G5, G7, B11, C1 to C8, §8 items 19, 24 to 26 and 28 | 19, 20, 21 |
| G6, R3, R4 | 27 |
| R1, R2, §8 item 21 | 22, 27 |
| R5, §8 item 20 | 24 |
| R6 | 1, 27 |
| §9 | 25, 27 |
| §8 item 22 | 26 (static gate, default tier), 27 Step 6 (live HF tier) |
| §12 | 28 |

## Dispositions (round 1)

Reviewer A: REQUEST CHANGES, 6 SHOULD FIX, 5 CONSIDER. Reviewer B: REQUEST CHANGES, 3 SHOULD FIX, 3 CONSIDER. Two
findings are the same in both reports. The reports do not contradict each other, so no point went to the owner.

| Finding | Severity | Disposition |
|---|---|---|
| CALT-PLAN-A-01 the parity reference: the home team id, the orientation, six fixtures with no action | SHOULD FIX | Fixed. The reference gets `"home"`; both paths take one orientation value; the test asserts that the reference has actions and runs on the one fixture with KickOff events, with the reason (Task 8 Step 3). |
| CALT-PLAN-A-02 the rename map is not the parser's rule | SHOULD FIX | Fixed. Task 8 states the parser's bronze rule with its lines: the event-level table, prefixed types only, direct children with a mapped prefix only, the nested value last, `shot_outcome_type`. It tests a deeper path, the v2 parser's refusal of a repeated tag, and the column set against the parser's bronze. No conflict raises. |
| CALT-PLAN-A-03 / SKTP-B-01 no drain before the limit check and the maintenance | SHOULD FIX | Fixed. A second drain point in `finish()` (plan decision 14; Task 15). Task 18 tests the check on rows that a run produced and that no checkpoint drained. The maintenance test follows the stated order. |
| CALT-PLAN-A-04 Task 12 dropped `OTEL_RESOURCE_ATTRIBUTES` | SHOULD FIX | Fixed. The resource is made as spec B12 says: the operator's attributes are on the resource, and the store keeps the registered ones only (Tasks 12 and 15). |
| CALT-PLAN-A-05 the HF deploy before the implementation review; the version bump after the runs | SHOULD FIX | Fixed. The version changes in Task 3. The implementation review is Task 26, before the HF task; a delta review is in Task 28 (plan decision 15). |
| CALT-PLAN-A-06 / SKTP-B-03 the live HF tier of spec §8 item 22 has no step | SHOULD FIX | Fixed. Task 27 Step 6, and the gate table. |
| SKTP-B-02 the closure of the parser imports | SHOULD FIX | Fixed. Task 8 names the whole closure and the class and the reason of each module. |
| A C1 "STOP and rebuild" | CONSIDER | Applied. Task 3 Step 1 says which comes first. |
| A C2 the "killed" test used a clean stop | CONSIDER | Applied. The test reads the version of the in-run publish, which is what a kill leaves (Task 15 Step 8). |
| A C3 / SKTP-B-04 the helper name; the expected failure text | CONSIDER | Applied. `_runtime_imports`; "missing 1 required positional argument: 'visit'". |
| A C4 where `TimelineBar` lives | CONSIDER | Applied. The service returns `TimelineItem`; the chart module owns `TimelineBar`; the data module converts (Tasks 20 and 21). |
| A C5 "not priced" for a compute card with no visit | CONSIDER | Applied. Its cost is `0` with the note "no match visited"; "not priced" is for a card that is not a compute card (Tasks 17, 20, 21). |
| SKTP-B-05 the source of the references | CONSIDER | Applied. The v1 card files (`workflow-cards/wf-*.yaml`) or a silly-kicks ADR, as spec C5 says (Task 19). |
| SKTP-B-06 the bump rule | CONSIDER | Applied. The rule goes into `AGENTS.md` (Task 25 Step 6; plan decision 13). |
| B, note on decision 6: never a sum over cards | note | Applied. Plan decision 6 and Task 21. |

## Dispositions (round 2)

Reviewer A: APPROVE, no finding; its six findings and five notes of round 1 are resolved. Reviewer B: APPROVE, 1
CONSIDER; its six findings of round 1 are resolved.

| Finding | Severity | Disposition |
|---|---|---|
| SKTP-B-07 the inventory gives no action for a parser-bronze column that v2 cannot supply | CONSIDER | Applied. Such a column is a STOP gate. A column that no later stage reads can be exempt, by name and with its reason (Task 8 Steps 1 and 2). |

## Addendum 1 (2026-11-28) — the repair after the owner's look (spec §20)

Status: rev 9 (2026-11-28). Both reviewers approved rev 3 in round 3. Rev 4 added the owner's two decisions of
2026-11-28: C9.6 (reviewer B's form) and O15 (the repair of the read path of the page services, in this cycle).
Rev 5 to rev 8 answered rounds 4 to 7 and the author's finding on the growth of the history. Both reviewers
approved rev 8 in round 8. Rev 9 applies the two points to consider of reviewer A (two sentences in Task 41), and
both reviewers approved it in round 9. The last section of this addendum names each change. Tasks 29 to 41 come
before Step 4 of Task 28 (the commit request), which is the last step of Task 41. Steps 1 to 3 of Task 28 run again
on the final tree, as Tasks 38 and 41 say.

**Order of the tasks:** 29, 30, 31, 32, 33, 34, 34A, 35, 36, 37, 38, 39, 40, 41.

**Why.** The owner rejected the Workflows page and ordered a review of the whole cycle. Spec §20 holds the owner's
words, the seven decisions, and the rules. Read §20 first.

### Constraints of the addendum

- **The template first.** No page task starts before Task 31 is done. A page task gives a `PageConfig`, a `refresh`
  and data. It gives no layout.
- **Read before code.** Task 29 reads every design of spec §20.2 and records what it found.
- **No digested module changes.** A change in a module that a card's code digest covers makes every match compute
  again. The modules are `compute.frames`, `compute.pitch_control`, `compute.shape_graphs`, `compute.line_breaking`,
  `compute.control`, `compute.tracking_steps`, `compute.spadl_actions`, `ids.keys`, `ids.native`,
  `parsers.idsse_fields`, `parsers.xmlmap` and `exact` (`compute/input_key.py:143-162`). If a fix needs one, stop
  and report to the owner. Task 34A changes `catalog/reader.py` and `services/catalog.py`; neither is in the list.
- **No new behaviour.** A page shows the values and the words of today. The only changes are the seven of spec
  §20.4, "What a page shows differently". Task 34A changes the time of a page read, and no value.
- **An action outside this machine needs the owner's go:** an upload of an image, a job in HF, a deploy. Tasks 39,
  40 and 41 name each one. A tree that goes to HF is a tree that both reviewers reviewed as an implementation.
- **The literal-name rule of ADR-009 stays.** `tests/unit/test_skeleton.py` is not changed.
- **Each guard check is seen to fail.**
- **The rules of the plan stay:** TDD, one commit for the cycle with the owner's approval, no subagent, no heavy
  job on the AI-PC, STE prose, nothing put off without the owner's word.

### Task 29: Read the governing designs

**Files:** none (the ledger).

- [ ] **Step 1:** Read every design of the table in spec §20.2: the template design and the page-state-binding
  design in full; ADR-001, ADR-007, ADR-008, ADR-009, ADR-012, ADR-013, ADR-015, ADR-016, ADR-017 and ADR-019;
  observability spec §7.3; the ingestion design §10.4, §19.1, §19.5, §20, §26 item 3, §29.18 and §29.19; the
  designs M1, T3 (with D4), T6, T12 and S1; and the v1 template (`hf_taipy_app/src/page_template.py`,
  `hf_taipy_app/AGENTS.md`). For each one, write to the ledger: each rule that binds this cycle's diff, and whether
  the diff follows it, with the file and line.
- [ ] **Step 2:** A rule that the diff does not follow, and that spec §20 does not name, is a new finding. Report it
  to the owner before the next task.
  Expected: the ledger has one entry for each row of spec §20.2.

### Task 30: The two guards, each check seen to fail (spec §20.5 item 34)

**Files:** Modify `tests/unit/test_ops_ui_guards.py`.

- [ ] **Step 1: Write the source guard** as a function
  `structure_problems(source: str, *, svg_module: bool) -> list[str]`
  and the test `test_no_page_module_writes_structure`, which runs it on every `*.py` under `ui/pages` (also the
  modules with a leading underscore). Through the AST it takes each string constant that is not a docstring. A
  problem is: a Markdown heading at the start of a line (one to six `#` and a space); a thematic break line; a
  Markdown table row; an HTML tag; `<|`; `class_name=`; a string that is one name in braces (a binding). The two SVG
  modules (`_workflows_charts.py`, `_workflows_dag.py`) are exempt from the HTML check only, by name (ADR-016).
- [ ] **Step 2: Write one test for each check** on a scratch source text (the pattern of
  `tests/unit/test_skeleton.py`, its scratch-module cases): a text with the form gives the problem, and the same
  text without it gives none. Seven pairs, and one pair for the SVG exemption (an SVG tag is a problem in a page
  module and none in an SVG module).
- [ ] **Step 3: Run.** Expected: the eight pairs pass. `test_no_page_module_writes_structure` FAILS and names
  `workflows.py` (headings; three bindings), `runs.py`, `monitoring.py` and `settings.py` (headings). Record the
  output.
- [ ] **Step 4: Write the text guard** `text_problems(value: str) -> list[str]` for the limits of C9.6 that the
  source cannot show. Three checks: a paragraph that is only emphasis; a text that names the place of another
  element, which is an element word with a place word (`the table below`, `the list above`, `the first chart`, `the
  second chart`); a label paragraph directly before a list (the owner's decision of 2026-11-28 on C9.6). A label
  paragraph is a paragraph of one line that ends with a colon; the check asks for a list item on the next line that
  is not blank. A place word alone is no problem ("often above the median"). One failing and one passing case for
  each check. The test
  `test_no_text_value_holds_a_forbidden_form` fills every page on the seeded lake of the page tests and checks each
  `Text` value. Expected now: FAIL on the Workflows page (the place words and the labelled groups) and on the Runs
  and Monitoring pages (the spend line is a paragraph of emphasis only, `runs.py:198`, `monitoring.py:68`).
- [ ] **Step 5:** Keep the two page tests failing until Tasks 32 and 33 end. Do not mark them as expected failures.

### Task 31: The template (spec C9.1 to C9.6, O9, O10, O11)

**Files:**
- Modify: `src/lakehouse/ui/template.py`, `src/lakehouse/ui/styles.css`, `src/lakehouse/ui/palette.py`,
  `src/lakehouse/ui/shell.py`
- Create: `src/lakehouse/formats.py`, `src/lakehouse/ui/text.py`, `src/lakehouse/ui/cells.py`
- Test: `tests/unit/test_ui_template.py`, `tests/unit/test_ops_ui_guards.py`,
  `tests/integration/test_page_binding.py`, `tests/unit/test_formats.py` (new), `tests/unit/test_ui_cells.py` (new)

**Interfaces (Produces):**
- `StatCard(label: str, var: str, help_text: str, detail_var: str = "")`; `PageConfig.stats: tuple[StatCard, ...] = ()`
- `Expandable(title: str, items: tuple[Element, ...], expanded: bool = False)`, a member of `Element`
- `Table.cell_kinds: tuple[tuple[str, CellKind], ...] = ()`, `CellKind = Literal["type", "state", "freshness"]`
- `Content.height_var: str = ""`; `frame_height(content_px: int) -> str`
- `formats.duration_text(seconds: float) -> str`, `formats.utc_text(moment: datetime) -> str`,
  `formats.usd_text(value: float) -> str`
- `text.plain(value: str) -> str`, `text.code(value: str) -> str` (moved, not changed)
- `cells.cell_class(kind: CellKind, text: str) -> str`; in `shell`: `ll_cell_type`, `ll_cell_state`,
  `ll_cell_freshness` with Taipy's cell callback signature
- `palette.GOOD_ON_PAPER`, `palette.state_colour(state: str) -> str`

- [ ] **Step 1: Write the failing tests** (`test_ui_template.py`):
  - `test_a_stat_card_with_a_blank_help_text_is_refused` (`""` and `"  "` raise `ValueError`);
  - `test_the_stats_bar_has_the_v1_classes_and_a_help_icon` (the markup of `build_page` has `ll-stats-bar`, one
    `ll-stat-card` for each card, `ll-stat-label`, the `ll-help` span with the help text as its title, the value as
    a bound text, and `ll-stat-detail` only for a card with `detail_var`);
  - `test_the_stats_bar_is_after_the_header_and_before_the_body`;
  - `test_a_page_with_no_stats_has_no_stats_bar`;
  - `test_an_expandable_is_a_closed_panel_with_its_items` and `..._open_when_asked`;
  - `test_a_section_can_hold_a_section` (the markup of a `Section` inside a `Section`);
  - `test_a_table_names_a_cell_callback_for_each_marked_column`;
  - `test_a_content_with_a_height_var_binds_the_height`, `test_the_frame_height_adds_the_frame_chrome`;
  - `test_a_help_text_with_a_quote_a_pipe_or_a_brace_does_not_break_the_markup`.
- [ ] **Step 2: Write the failing tests** of the new modules:
  - `test_formats.py`: `duration_text`: 0 gives `0 s`, 0.008 gives `8.0 ms`, 0.429 gives `429 ms`, 24 gives
    `24.0 s`, 576 gives `9.6 min`, 13 680 gives `3.8 h`; `utc_text` converts a time of another zone and refuses a
    time with no zone; `usd_text`: 0 gives `0 USD`, 0.0035 gives `0.0035 USD`, 0.0000106 gives `0.000011 USD`,
    0.0000004 gives `below 0.000001 USD`, and for each value of a grid from 1e-9 to 100 the text has a digit that is
    not zero;
  - `test_ui_cells.py`: each row of the table of spec C9.4; each word of the typed state and freshness sets of the
    services layer gives a class that is not the class of no mark, apart from the words that the table gives that
    class (a test over the members of the types, so a new word with no class fails);
  - `test_ops_ui_guards.py`: extend `test_every_emittable_class_has_a_css_rule` with a page that has stats, an
    `Expandable` and a table with `cell_kinds`, and with each class of spec C9.4;
  - `tests/integration/test_page_binding.py`: `test_taipy_resolves_each_cell_callback_by_name`, beside
    `test_taipy_resolves_the_control_change_callback_by_name` and with its built fixture;
  - a palette test: each state colour has a contrast of 4.5 or more on the two papers.
- [ ] **Step 3: Run them.** Expected: FAIL (the names are missing).
- [ ] **Step 4 (find out first):** In a test on a built Gui, set one more colour key in the stylekit and read
  whether the page gets it as a CSS variable. If yes: the state colours go through the stylekit and
  `css_root_block`, and `styles.css` holds no state colour. If no: `styles.css` holds the colours, and a test fails
  when one differs from the palette. Record which in the ledger (spec O10).
- [ ] **Step 5: Implement.** The stat card markup follows `hf_taipy_app/src/page_template.py` `_build_stat_card` and
  `_build_stats_bar`. The CSS rules are those of `hf_taipy_app/src/style_v2.css` section 9 (the stats bar; the form
  of the cell marks), with the classes of spec C9.4. `duration_text` moves from `_workflows_charts.py`; `plain`,
  `code` and their patterns move from `_workflows_data.py`; `utc_text` and `usd_text` take the rules of `_when` and
  `_usd`. Escape a help text for the HTML attribute.
- [ ] **Step 6: Run.** The five test files, then ruff, the format check, pyright and the import contracts.
  Expected: all pass; the two page tests of Task 30 still fail.

### Task 32: The Workflows page through the template (spec C9, O1, O3, O10)

**Files:**
- Modify: `src/lakehouse/ui/pages/workflows.py`, `_workflows_data.py`, `_workflows_charts.py`, `_workflows_dag.py`,
  `src/lakehouse/services/workflows.py`
- Test: `tests/unit/test_workflows_page.py`, `tests/unit/test_workflows_charts.py`,
  `tests/unit/test_workflow_cards.py`, `tests/unit/test_workflow_service.py`

- [ ] **Step 1: Write the failing tests.**
  - `test_the_page_declares_six_stat_cards_each_with_a_help_text` (the labels of spec C9.1; each help text has its
    unit or its good direction, as today);
  - `test_the_stat_values_and_details` (a seeded overview: the six values and details of the table in C9.1);
  - `test_each_title_is_a_section_title` and `test_the_detail_view_has_one_section_for_each_of_the_eight`;
  - `test_the_run_table_and_the_charts_are_inside_execution`,
    `test_the_visits_and_their_logs_are_inside_monitoring`;
  - `test_the_column_help_is_one_closed_panel_with_14_entries`;
  - `test_the_cards_table_marks_type_status_and_freshness`, `test_the_run_table_marks_status`;
  - `test_each_frame_takes_its_height_from_the_one_helper` (the three charts and the graph);
  - O10: `test_a_state_has_one_colour_in_the_graph_and_in_the_timeline` (each state of the typed set; the colour is
    `palette.state_colour`);
  - O1 (`test_workflow_service.py`): `test_a_card_with_a_failed_match_is_failed_in_the_timeline_too` and
    `test_a_card_with_a_deferred_match_is_partial_in_the_timeline_too` (the cases of SKTI-R-B02);
  - O3: `test_a_visit_gives_the_process_time_of_the_view`; the chart and the list of the slowest visits use it.
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement.** `CONFIG` gets `stats`; the titles become `Section`s; the detail view becomes the
  `Section`s of C9.2; `Expandable` holds the column help; `Table` gets `cell_kinds`; `Content` gets `height_var`.
  Delete `stats_markdown`, `columns_markdown`, the heading code of `workflows.py`, the tuple slices,
  `chart_frame_height` and `dag_frame_height`. The timeline reads the state of a card from the kept view rows.
  `CardVisit` gets `process_ms`. The charts and the graph take each state colour from `palette.state_colour`.
  The sentences that name the place of another element are written again without it. Each labelled group of a
  section body becomes a nested `Section` with its list (C9.6, the owner's decision of 2026-11-28): six in
  Monitoring, two in Data Flow, two in Dependencies.
- [ ] **Step 4:** Rewrite each test of `test_workflows_page.py` that pins the Markdown shape (for example
  `test_the_stats_text_has_each_figure_with_its_help`) to the new shape. Do not delete a check of a value or of a
  missing-value reason. Record the number of tests before and after.
- [ ] **Step 5: Run** the four files and the two guards. Expected: pass; the guards name no line and no value of
  the Workflows page.

### Task 33: One pattern on the other pages (spec C9.7, O9, O11)

**Files:**
- Modify: `src/lakehouse/ui/pages/runs.py`, `monitoring.py`, `settings.py`, `schedule.py`, `_monitoring_data.py`,
  `src/lakehouse/services/review.py`, `src/lakehouse/web/public.py`
- Test: `tests/unit/test_pages_runs.py`, `test_monitoring_pages.py`, `test_monitoring_data.py`, `test_pages.py`,
  `test_services.py`, the public page tests, `tests/unit/test_formats.py`

The format call sites of today (each one moves to `lakehouse/formats.py`): `runs.py:131-146` (duration), `:153`,
`:164`, `:197` (time); `monitoring.py:67` (time); `settings.py:133` (time); `schedule.py:41` (time);
`_monitoring_data.py:22` (duration), `:35` (cost); `web/public.py:64` (duration); `services/review.py:224` (time in
a selector label). The block quotes of a note stay (`runs.py:213`, `monitoring.py:83`, `filters.py:59,125`,
`modules.py:183`).

- [ ] **Step 1: Write the failing tests:** each of the eight headings is a `Section` title; the Runs table and the
  step tables mark their state column; each call site above gives the text of `formats`; `test_monitoring_data.py`
  expects `Spend: est. 0.0200 USD at … rates (process time)` in place of `est. $0.02`; the spend line of the Runs
  and Monitoring pages is a plain paragraph (`runs.py:198`, `monitoring.py:68`); a dependency note with Markdown
  marks shows as it is written; the public page still imports no Taipy;
  `test_no_module_makes_a_format_by_hand` (`test_formats.py`): a scan of `src/lakehouse/ui`, `web` and `services`
  for a date format, a duration made with a number format and an `s`, and a cost made with a number format, outside
  `lakehouse/formats.py`; its two exemptions are named in the test (the played date of a match label in
  `services/workflows.py`; the time text of a log line). The scan has a failing and a passing scratch case.
- [ ] **Step 2: Run them.** Expected: FAIL.
- [ ] **Step 3: Implement.** Keep the order and the words of each page. Only the form of a heading, the three
  formats, the escape and the bold marks of the spend line change.
- [ ] **Step 4: Run** the page tests and the guards. Expected: pass. **The two page tests of Task 30 pass now.**
  Record it.

### Task 34: One definition for each thing (spec O2, O4 to O8, O12 to O14, O16)

**Files:**
- Modify: `src/lakehouse/storage/lease.py`, `services/runs.py`, `services/workflows.py`,
  `observability.py`, `platform_info.py`, `card_rows.py`, `runs/limits.py`, `runs/run.py`,
  `dbt/models/gold/_gold__models.yml`, `dbt/models/gold/_ops__sources.yml`, and each module outside the digested
  list that has a copy of a helper of O12
- Create: `src/lakehouse/clock.py` (`utc_now`), `src/lakehouse/catalog/tables.py` (`table_exists`)
- Test: `tests/unit/test_lease.py`, `test_services.py`, `test_workflow_service.py`, `test_observability.py`,
  `test_platform_info.py`, `test_card_rows.py`, `test_run_limits.py`, `test_run_checkpoints.py`,
  `test_workflow_views_contract.py`

- [ ] **Step 1 (check first):** Compare the files of this task with the digested list of the constraints. Expected:
  none is in it. `_table_present` of `compute/spadl_actions.py` stays as it is.
- [ ] **Step 2: Write the failing tests.**
  - O2: `test_the_state_of_an_unended_run_comes_from_one_function` (both services give the same word for each lease
    status);
  - O4: `test_the_medians_of_the_limit_check_equal_those_of_the_view` (a seeded lake with written and done visits);
  - O5: `test_a_change_of_the_service_version_is_a_change_and_the_run_is_still_comparable`;
    `test_a_run_with_no_code_digest_is_not_a_change_of_the_code`;
    `test_a_run_with_no_code_digest_is_comparable_only_with_runs_with_no_digest`;
  - O6: a table test of `run_cost`: for each input of today's tests the result and the error text are the same;
    `test_run_cost_reads_the_rate_through_platform_rate` (a rate table with one changed row changes both);
  - O7: `test_the_platform_names_have_one_definition`;
  - O8: `test_each_name_that_the_card_rows_read_is_in_the_register` and the same for the page service; the names of
    the two readers have the Literal types of `telemetry.py`. `tests/unit/test_skeleton.py` passes with no change;
  - O12: `test_a_helper_has_one_definition` for `utc_now`, `table_exists`, the id hex text and the span time (a scan
    of `src/lakehouse` that skips the digested modules by the list of `compute/input_key.py`);
  - O13: `test_both_entry_points_wire_the_card_rows_and_the_budget_through_one_function`;
  - O14: `test_the_provider_of_a_module_and_of_a_table_come_from_one_function`;
  - O16: `test_no_reader_decides_access_from_the_visibility_copy` (a scan of the readers of `ops_card_matches` and
    of `fct_workflow_matches`); the contract test holds the two column texts.
- [ ] **Step 3: Run them.** Expected: FAIL.
- [ ] **Step 4: Implement**, one row of the table of spec §20.4 at a time, each with its tests. O15 is Task 34A.
- [ ] **Step 5: Run** the nine files, `tests/unit/test_skeleton.py`, the import contracts and pyright. Expected:
  pass. `run_cost` and the limit check give the values of today.

### Task 34A: The read path of the page services (spec O15, rules 1 to 8; items 46 to 51, 54 and 55)

**Files:**
- Modify: `src/lakehouse/catalog/reader.py`, `src/lakehouse/services/catalog.py`, `services/runs.py`,
  `services/review.py`, `services/modules.py`, `services/filters.py`, `services/workflows.py`,
  `src/lakehouse/wiring.py`, `src/lakehouse/web/main.py`, `src/lakehouse/cli.py`
- Create: `scripts/page_render_times.py`
- Test: `tests/conftest.py` (the fixtures `reads` and `attaches`), `tests/support/workflowkit.py` (the seeding of
  a card history moves here from the latency test, with the count of runs and the counts of matches as
  parameters), `tests/unit/test_reader.py`, `test_services_catalog.py`, `test_services.py`,
  `test_workflow_service.py`, `test_web_entry.py`, `test_cli.py`, `test_taipy_shape.py`,
  `test_page_render_times.py` (new),
  `tests/e2e/test_read_during_run.py`, `tests/e2e/test_page_latency.py`, `tests/e2e/test_web_stop.py` (new),
  `tests/bench/test_workflows_page_history.py` (new), `tests/hf/test_space_hf_live.py` (it passes a reader; this
  session does not start that tier), and each test file that builds a page service (35 call sites) or calls
  `build_services` (4)

**Interfaces (Produces):**
- `CatalogReader.session()` releases the attachment of the session when its block raises `duckdb.Error`. A session
  whose pointer is not that of the active attachment reads `CURRENT` again under the lock of the reader and uses
  that pointer. The signatures do not change.
- `services.catalog.CatalogReads(storage: Storage, *, env: Mapping[str, str] | None = None)` with
  `read[T](read: Callable[[duckdb.DuckDBPyConnection], T], *, empty: T) -> T`, `close() -> None`, the property
  `attach_count: int`, and the two methods of a context manager. The function `read_catalog` is removed.
- Each page service takes the reader as a keyword that has no default: `RunService(storage, *, trigger, catalog)`,
  `ReviewService(storage, *, catalog, clock=None)`, `ModuleService(storage, *, env, catalog)`,
  `FilterService(storage, adapters, *, catalog)`, `WorkflowService(storage, *, catalog, cards=..., clock=...)`.
- `build_services(storage, resolved, *, env, catalog: CatalogReads)` gives the one reader to the five services. The
  type `Services` does not change.
- `serve()` builds the reader, keeps it in `app.config["LAKEHOUSE_CATALOG_READS"]`, closes it when the build of the
  app fails and when the server call ends, and makes SIGTERM end the server call in the normal way. It sets the
  handler whenever `run` is true: with the real server, and with a runner.
- `tests/conftest.py`: `reads(kit) -> Iterator[CatalogReads]`, closed at the end of the test; `attaches` counts
  every call of `CatalogReader._attach` in the process.
- `tests/support/workflowkit.py`: `seed_card_history(kit, *, runs: int, matches: Mapping[str, int])`, where
  `matches` gives the count of visited matches of each compute card.
- `scripts/page_render_times.py --renders N [--route NAME ...]`. A render is
  `render_for(route, services, "operator")`. The detail (`workflows_detail`) is
  `workflows.on_pick_card(state, services, card_id)` for the first active compute card, after one
  `workflows.refresh(state, services)`. It prints one JSON line for each lake page and one for `workflows_detail`,
  with the keys `page`, `first_s`, `warm_s` (a list), `same_version` (a list: the count of attachments did not
  change in that render), `attach_count` and `peak_rss_mb` (null on Windows). It renders until it has N warm renders
  of one version, at most 4 N times. The first line has `current_seq` and the tree of the code if the environment
  names it; the last line has `current_seq` again and `RENDER_DONE`. If a page has fewer than N warm renders of one
  version after 4 N renders, the script prints `RENDER_INVALID` with the page and ends with a non-zero exit code:
  that run is not a measurement. The script has no option that changes what a service does.

- [ ] **Step 1 (read first, and find out):** The ingestion design §10.4, the T3 design D4, `catalog/reader.py` and
  `tests/unit/test_reader.py`. Compare the files of this task with the digested list. Expected: none is in it. Find
  out how the server of the web process runs (`gui._server._ws.async_mode` of a built Gui) and how a SIGTERM
  handler must be set for that mode. Expected: `gevent`, the default of Taipy
  (`taipy/gui/_default_config.py:45`). If it is another mode, STOP and correct rule 5 of spec O15 first. Record both
  in the ledger.
- [ ] **Step 2: Write the failing tests.**
  - `test_reader.py`: `test_a_session_that_raises_a_duckdb_error_releases_its_attachment` (the next session attaches
    again: `attach_count` is 2); `test_an_error_that_is_not_of_duckdb_keeps_the_attachment` (`attach_count` stays
    1); `test_a_release_does_not_close_an_attachment_that_another_session_uses` (two open sessions on one
    attachment; one raises; the other still reads its rows);
    `test_a_session_with_an_older_pointer_uses_the_newer_attachment` (a storage that gives one session the pointer
    of version N after another session attached N+1: no new attach, and the rows are those of N+1);
    `test_the_checks_run_on_the_pointer_that_the_session_uses` (the pointer that the reader reads again has other
    storage roots: the session raises the error of the roots check; it has another `encrypted` value than the key
    gives: the session raises the error of the encryption check);
    `test_a_kept_session_has_the_caps_of_a_reader` (`current_setting('threads')` and
    `current_setting('memory_limit')` against `ResourceCaps()`).
  - `test_services_catalog.py`: each of its tests calls `CatalogReads(storage).read(...)` and keeps its assertions.
    New: `test_ten_reads_of_one_version_attach_one_time`; `test_a_new_version_attaches_one_more_time`;
    `test_the_read_after_a_duckdb_error_attaches_again_and_gives_its_rows`;
    `test_eight_threads_read_through_one_reader` (each thread gets its rows; `attach_count` is 1);
    `test_two_sessions_each_have_their_own_temporary_table` (each makes `workflow_runs` with its own rows and reads
    its own; a later session finds no such table);
    `test_a_close_removes_the_private_folder` (an encrypted lake; each folder that `tempfile.mkdtemp` gave the
    reader is gone after `close()`).
  - `test_services.py`: `test_build_services_gives_each_page_service_the_one_reader`;
    `test_only_the_seam_and_the_builders_name_a_reader` (a scan of `src/lakehouse`: `CatalogReader(` is in
    `services/catalog.py` and `catalog/restore.py` only; `CatalogReads(` is in `web/main.py` and `cli.py` only; for
    each of the two names a scratch case that fails and one that passes);
    `test_stale_reader_after_move_shows_error` (a test of today) keeps its assertions on the kept reader.
  - `test_web_entry.py`: `test_the_entry_point_closes_the_reader_when_the_server_stops` (a runner that returns, and
    a runner that raises); `test_a_failure_of_the_build_closes_the_reader` (the build of the Gui raises);
    `test_a_caller_that_does_not_run_the_server_can_close_the_reader`
    (`app.config["LAKEHOUSE_CATALOG_READS"]`).
  - `tests/e2e/test_web_stop.py` (skipped on Windows, with the reason):
    `test_a_sigterm_stops_the_web_process_and_closes_the_reader`. A child process runs `serve()` on an encrypted
    lake with its own temporary folder (`TMPDIR`). Its runner makes one read through the reader, prints a line, and
    then calls the real server. The test waits for the line, sees one `lakehouse-reader-` folder, sends SIGTERM, and
    expects exit code 0 inside 30 s and no such folder.
  - `test_cli.py`: `test_the_decisions_command_closes_its_reader`.
  - `tests/e2e/test_read_during_run.py`: `test_a_kept_reader_does_not_block_a_run` (a reader reads version N; a run
    publishes and prunes; the run ends `ok`; the next read gives the new rows; `attach_count` is 2).
  - `tests/e2e/test_page_latency.py`: the services of the test share one reader; with the fixture `attaches`, the
    renders of all pages and the picks of the compute card make one attach; a new session at the end finds no table
    and no view outside `lake` that the instance did not have after the attach, and each row of `duckdb_settings()`
    has its value of after the attach.
  - `tests/unit/test_taipy_shape.py`: `test_the_server_runs_in_gevent_mode` (the async mode of a built Gui is
    `gevent`; rule 5 of spec O15 and `docs/ops/deploy.md` rest on it).
  - `tests/bench/test_workflows_page_history.py` (the marker `bench`): `test_the_workflows_page_at_one_year`. It
    seeds 365 runs with the visit counts of the newest full run of the HF lake of 2026-11-28 (`current_seq` 139):
    64, 7 and 20 visits for the SPADL cards of Gradient Sports, IDSSE and SkillCorner, 0 for the SPADL cards of
    StatsBomb and Wyscout (no match visited), and 91 for each of pitch control, team shape and line breaking (364
    rows a run). The test holds the counts as named constants with that
    source. It asserts 3 s for the first render and 0.5 s for each of five warm renders, for the page and for the
    detail, and it prints each time.
  - `test_page_render_times.py`: on a seeded lake, `--renders 2` prints one line for each lake page and for
    `workflows_detail`, each with the six keys, and ends with `RENDER_DONE` and exit code 0; a run in which a page
    cannot get its warm renders of one version ends with `RENDER_INVALID` and a non-zero exit code.
- [ ] **Step 3: Run them** (the bench on the Mac only, in Step 6). Expected: FAIL (the names are missing;
  `read_catalog` attaches for each call).
- [ ] **Step 4: Implement.** In `CatalogReader.session()`: an `except duckdb.Error` that marks the attachment of the
  session as retired, clears it as the active one if it is the active one, and raises again; the release closes it
  when no session uses it. In `_acquire`: when the pointer is not that of the active attachment, read `CURRENT`
  again and go on with that pointer. The checks of the roots and of the encryption run on the pointer that the
  session uses, so a pointer that `_acquire` read again is checked before its attach. `CatalogReads.read` is the
  body of `read_catalog` on the kept reader, with no
  close after a read. The reader reads the process environment, as `read_catalog` does today. Each service calls
  `self._catalog.read(...)`. `serve()` as the Interfaces say; the SIGTERM handler is set in the form that Step 1
  found, whenever `run` is true (with the real server and with a runner), and the old handler comes back at the
  end. `_decisions` of `cli.py`
  builds its reader in a `with` block. The module text of `services/catalog.py` says what the seam does now.
  `WorkflowService` keeps `_Kept` in this task.
- [ ] **Step 5: Run** the files of the task, `tests/unit/test_workflows_page.py`, `tests/integration`, pyright, ruff
  and the import contracts. Expected: pass, and the page tests give the values of today. On the AI-PC,
  `test_web_stop.py` is skipped.
- [ ] **Step 6 (the Mac):** Sync the staged tree (no sync while a run is live). Run
  `uv run pytest tests/e2e/test_page_latency.py tests/e2e/test_web_stop.py -q` five times. Run
  `uv run python scripts/page_render_times.py --renders 5` on the Mac lake (read-only; source `env.sh`
  first; never print the key). Run the bench of one year one time. Record each output in the ledger, beside the times
  of 2026-11-26. Expected: five passes of five; one attachment for the run of the script; the bench passes.
- [ ] **Step 7 (the stop rule of spec O15, "the growth of the history"):** The bench runs with the code as built:
  the kept result is in, so the first render is the part that grows with the history. If the bench fails (a first
  render above 3 s, or a warm render above 0.5 s), STOP. Report the numbers to the owner. A bound of the history is
  the owner's decision.

### Task 35: The test helpers, and the scan in the repository (self-audit A11)

**Files:** Create `scripts/dup_audit.py` and `tests/unit/test_dup_audit.py`. Modify `tests/support/driverkit.py`,
`workflowkit.py`, `trackingkit.py`, `lakekit.py`; `tests/unit/test_telemetry.py`, `test_compute_write_loop.py`,
`test_tracking_steps.py`, `test_shape_graphs_compute.py`, `test_run_budget.py`, `test_run_checkpoints.py`;
`tests/e2e/test_spadl_cross_native_upgrade.py`, `test_events_only_skillcorner_match.py`, `test_spadl_skip_guard.py`

- [ ] **Step 1:** Move the scan of 2026-11-28 into the repository as `scripts/dup_audit.py`
  (`python scripts/dup_audit.py --scope src|tests --base <rev>`): it prints the groups of functions with equal
  bodies and the near copies (0.80) that have a member which is new or changed against the base, and it ends with
  the two counts. First a test (`test_dup_audit.py`): two scratch functions with one body are one group; two that
  differ are none.
- [ ] **Step 2:** One home for each: `points` (the kit), the fakes `_Row`, `_Conn` and `_Writer` (the kit), the log
  filter of warnings (the kit), the e2e fixture `lake` (one fixture for the three files), `canonical_frame` (the
  kit's). `workflowkit` writes `amd64`.
- [ ] **Step 3: Run** `uv run --no-sync python scripts/dup_audit.py --scope tests --base 82deba9d`. Expected: no
  group of equal bodies with a member of this cycle. Record the counts beside those of 2026-11-28 (5 groups, 6 near
  copies).
- [ ] **Step 4: Run** the files that changed. Expected: pass, with the same number of tests as before the step.

### Task 36: Documents (spec §20.6)

- [ ] **Step 1:** The template design: an amendment of 2026-11-28 with the owner's words and decisions, the new
  elements and fields, the rule of C9.6 as the owner decided it, the guards, and `Content` in the element list.
- [ ] **Step 2:** ADR-016 (the frame height; a height from a variable). ADR-013 (the page list of today).
  Observability spec §7.3 and the docstring of `run_cost`. ADR-019 (O5, O16). C7 of the cycle spec and the citation
  of the template design in its §6. `docs/ops/deploy.md`: the web process keeps one attachment of the current
  version: the caps of 4 threads and 3 GB, and the worst case of two instances during a change of the version; the
  private folder; what each way to stop the process does (a normal stop and SIGTERM close the reader; a kill leaves
  the folder); the serving model of rule 5 of spec O15 (one OS thread; a read blocks the other requests for its
  time). The numbers of ADR-001 and the result in ADR-019 are written in Task 40. The cite of the page-load
  bound is corrected from §19.4 to §19.5 in the ingestion design §29.18 and §29.19, in
  `tests/e2e/test_page_latency.py` and in `tests/hf/test_space_hf_live.py`.
- [ ] **Step 3:** `v2/AGENTS.md`: the UI rules and the rule of the one reader of the page services, inside the size
  budget of the file.
- [ ] **Step 4:** `architecture.dsl` and `architecture.html` if a component of the model changed. Render as Task 25
  Step 7 did.

### Task 37: Visual acceptance and the page budgets (spec items 41 and 42)

- [ ] **Step 1:** Sync the staged tree to the Mac (the script of Task 21; no sync while a run is live). Run the
  latency test. Expected: 3 s first load, 500 ms cached, for each page.
- [ ] **Step 2:** Make a copy of the Mac lake and a config folder that points at the copy, as Task 24 Step 1 did,
  with the test login of that task (the copies of Task 24 were removed on 2026-11-26; the real lake is not used).
  Start the app on the copy. At the end of the task, list the copy and remove it. Take a screenshot in Chrome of the
  Workflows page
  (the top with the stats bar, the cards table, the detail view of a compute card with its nested sections and the
  open column help), the Runs page, the Monitoring page, the Settings page and the public page, each at 1900 px and
  at 768 px.
- [ ] **Step 3:** Render the v1 page config (`hf_taipy_app/src/pages/workflows.py` `page_config`) through the v1
  template and `style_v2.css` with stand-in values, on the AI-PC (the Mac holds `v2/` only). Take the same
  screenshot. If the v1 render cannot be made, stop and ask the owner for a screenshot of the v1 page.
- [ ] **Step 4:** Compare: the stats bar (a row of cards, the label, the help icon, the value, the detail), the marks
  of the cells, the sections. Write each difference to the ledger with its reason.
- [ ] **Step 5:** Store the screenshots under `v2/docs/evidence/2026-11-28-ops-ui/` with a README that names the
  tree, the lake and the command of each. Send them to the owner with the result.

### Task 38: The gate and the A/B implementation review

- [ ] **Step 1:** The static gate (five commands) and the Mac default tier on the staged tree. Expected: 0 failed.
- [ ] **Step 2:** `uv run --no-sync python scripts/dup_audit.py --scope src --base 82deba9d` and `--scope tests`.
  Record the counts beside those of 2026-11-28 (source: 0 groups, 1 near copy).
- [ ] **Step 3:** Check `git diff --cached --name-only 628b002c` against the digested list: no digested module
  changed.
- [ ] **Step 4:** An A/B review of the implementation of this addendum, each reviewer with its own request. The
  request names the designs of spec §20.2 as the bar, and the read path of spec O15. Answer each finding. Record
  the tree that both reviewers approve.

### Task 39: The owner's look (spec item 44)

It comes before the measurement, so that no fix is expected after the numbers.

- [ ] **Step 1:** Ask the owner for the go to upload the reviewed tree to the ops Space.
- [ ] **Step 2:** The owner's second look at the ops Space.
- [ ] **Step 3:** Each fix that the look asks for: a failing test first, then the fix, then a delta review by both
  reviewers, each with its own request. Then the static gate and the Mac default tier again. Record the tree.

### Task 40: The measurement in HF, and the kept result (spec O15; items 52, 53 and 57)

Each tree that goes to HF is a tree that both reviewers reviewed.

**Files:** `docs/adrs/ADR-001-storage-engine.md`, `docs/adrs/ADR-019-calc-layer-telemetry.md`. If the rule removes
the kept result: `src/lakehouse/services/workflows.py` and `tests/unit/test_workflow_service.py`.

- [ ] **Step 1 (the owner's go):** The go is asked with the approval of this revision, once, with each action
  named: at most two uploads of a reviewed tree to the test image `karstenskyt/jobs-test`, and at most three
  `cpu-basic` jobs of at most 20 minutes each that read the production lake (job 1, job 2, and one repeat of a job
  that was not a measurement). A further job needs a new go. The request tells the owner three facts. (a) Job 1
  runs the tree of Task 39, and job 2 runs that tree with the removal, after a delta review of the removal. (b) The
  job of 2026-11-26 held the write-role token `luxury-lakehouse-write`: such a job is read-only by what the pages
  do, and not by its token. The owner chooses the token: that one, or a token with a read role that the owner
  names. (c) The owner's rule for the kept result had one condition, the one in HF. This plan adds two conditions on
  the Mac (the latency test, and the lake of one year). They can keep the kept result although the page holds
  500 ms in HF today. With no go, this task waits, and the commit request waits with it (items 52, 53, 56 and 57
  are open). Read the memory file `project_v2_hf_production_topology.md` before any action in HF.
- [ ] **Step 2 (job 1):** Check that no run is live (the stage of the scheduled job; print names and stages only,
  and never `hf jobs inspect` raw). Upload the tree of Task 39 to the test image, by the procedure of the topology
  file. Record the tree. Start one job in the form of 2026-11-26 (`hf jobs run --flavor cpu-basic --timeout 1200`,
  the roots of the production lake in the environment, the token by name with `--secrets`). The job runs
  `scripts/page_render_times.py --renders 5`. Never print the token. Record in the ledger: the job id, the output,
  `current_seq` at the start and at the end, and the size of the lake (the count of runs, and the count of matches
  of each compute card). A job that failed, that timed out, or that ended with `RENDER_INVALID` is not a
  measurement: record it, and run the one repeat of the go.
- [ ] **Step 3:** Write the times of job 1 and of the Mac (Task 34A Step 6) into ADR-001, with the tree, the size of
  the lake, the state of the lake and the peak resident memory, beside the times of 2026-11-26 (taken with a run
  live); and correct its sentence on the catalog session of a warm render. A lake page or the detail that is above
  0.5 s warm, or above 3 s in its first render, the Workflows page too: write it to the ledger and report it to the
  owner with its numbers (spec O15, "a page above a budget"). Do not add a kept result to a page.
- [ ] **Step 4 (the removal, test-first):** Record the staged tree: it is the tree of before the removal. Write the
  failing test `test_each_page_read_opens_one_session` (two calls of `page()` on one version: two sessions, and
  `attach_count` is 1). Run it. Expected: FAIL (the second call opens no session). Remove `_Kept`, `_window_holds`,
  the version check of `_read`, each SQL text that only they use, and the tests of the kept result
  (`test_a_repeat_read_of_one_catalog_version_opens_no_catalog_session`,
  `test_a_kept_read_is_used_only_while_the_cost_window_holds_the_same_runs`,
  `test_a_read_during_which_the_catalog_version_changed_is_not_kept`). The tests
  `test_a_new_catalog_version_is_read_at_the_next_call`, `test_the_steps_of_the_timeline_are_read_at_each_call`,
  `test_the_cards_of_one_run_are_checked_in_one_call` and `test_the_limit_check_of_a_finished_card_run_is_made_once`
  stay. Run the unit tests of the service and of the page. Expected: pass.
- [ ] **Step 5 (conditions 1 and 2, the Mac):** Sync to the Mac (no sync while a run is live). Run
  `tests/e2e/test_page_latency.py` five times, and the bench of one year one time. If one run fails, the kept result
  stays: go to Step 8.
- [ ] **Step 6 (the delta review):** Send the diff of the removal to both reviewers, each with its own request.
  Answer each finding.
- [ ] **Step 7 (condition 3, job 2):** Check that no run is live. Upload the tree with the removal to the test
  image, and run the job as in Step 2. The condition: each warm render of `workflows` and of `workflows_detail` is
  at or under 0.5 s. If it holds, the removal stays: write the times into ADR-001 and the result into ADR-019. The
  reference tree is then the tree of job 2. If it does not hold, the kept result stays: go to Step 8.
- [ ] **Step 8 (the kept result stays):** Put the whole tree of the removal back, so that the removal and the fixes
  of its delta review are gone together, with each file that they added:
  `git restore --source=<tree> --staged --worktree -- v2/src v2/tests v2/scripts v2/dbt`, with the tree of before the
  removal. Then check: `git diff --cached --name-only <tree> -- v2/src v2/tests v2/scripts v2/dbt` prints no file,
  and `git status --porcelain -- v2/src v2/tests v2/scripts v2/dbt` prints no untracked file. Run the unit tests of
  the service and of the page. Write into ADR-019 the condition that did not hold, and its numbers. The reference
  tree is then the tree of job 1.

### Task 41: The audit, the last compare, and the commit request

- [ ] **Step 1:** The static gate and the Mac default tier on the staged tree. Expected: 0 failed.
- [ ] **Step 2 (the audit):** The audit of Task 28 Step 3 again, on spec §8 items 1 to 57. G5 is checked against
  the stored screenshots. An item that does not hold: write the failing test, make the fix, send the diff to both
  reviewers for a delta review, each with its own request, and do Step 1 again.
- [ ] **Step 3 (the live HF tier, Task 27 Step 6):** If the test image does not hold the staged tree, ask the owner
  for the go to upload it. The owner starts that tier; this session does not. A test of the tier that fails on a
  page budget is a case of spec O15, "a page above a budget": the owner gets the output and decides. Another
  failure: the failing test is there; make the fix, send the diff to both reviewers for a delta review, and do
  Step 1 again. If the owner does not start the tier before the commit request, the commit request says that the
  tier is open.
- [ ] **Step 4 (the last compare, item 56):** It is the last step before the commit request. Compare the staged
  tree with the reference tree of Task 40:
  `git diff --name-only <reference tree> <staged tree> -- v2/src/lakehouse v2/dbt v2/uv.lock v2/pyproject.toml`.
  Expected: no file. If a file differs, the numbers are not of this tree. For a tree with no kept result, first
  check conditions 1 and 2 again on the Mac (Task 40 Step 5); if one of them does not hold, STOP here, before a go
  request, and report the numbers to the owner. Then ask the owner for a new go that names one upload
  of the staged tree to the test image and one job, and measure the staged tree with that job; for a tree with no
  kept result, condition 3 is checked in it. With no go, the commit request waits. Step 3 of Task 40 holds for the
  job. If each budget holds, and for a tree with no kept result each of the three conditions, the reference tree is
  then the tree of that job. If one does not hold, STOP. No step puts the kept result back here: a restore to the
  tree of before the removal would also take away the fixes of Steps 2 and 3. Report the numbers to the owner. What
  the owner decides comes back into this task as a fix of Step 2 (a failing test, the change, a delta review).
- [ ] **Step 5:** If the staged tree changed after Step 2, for any reason, do Steps 1, 2 and 4 again. Then Task 28
  Step 4: the commit request, with the file list and the message. The request names the tree that the live HF tier
  ran on, and it says so if the staged tree differs from that tree.

### Review focus of the addendum

1. A page module that still builds structure in a way that neither guard sees.
2. A format that one page still makes by hand.
3. A second definition that stays behind a helper (the SQL of the limit check; the card cost in the view).
4. A digested module in the diff.
5. A change of a value on a page that is not one of the seven of spec §20.4.
6. A page read that still builds a reader of its own, or a builder that does not close its reader.
7. State that a read leaves in the kept instance: a table, a view, or a setting that one session changes for the
   next.
8. A kept attachment that stays broken after an error, or that blocks a writer.
9. A time of the measurement that is of another tree than the tree of the commit request, or of a lake with a
   run live.

### Dispositions (round 1 of the addendum, 2026-11-28)

The table of spec §20.8 holds each finding of both reviewers on the two texts. For the plan: Task 29 reads every row
of spec §20.2 (AM1-A-02, SKTI-AM-B07). Task 30 has a failing and a passing case for each check and a second guard
for the text values (AM1-A-04, SKTI-AM-B03, SKTI-AM-C05). Task 31 pins the smallest cost and the true examples of a
duration, and its lookup test is in `tests/integration/test_page_binding.py` (AM1-A-05, SKTI-AM-B04, AM1-A-C1,
SKTI-AM-C04). Task 33 lists each format call site and has the scan (SKTI-AM-B05, AM1-A-C5, AM1-A-C7). Task 34 keeps
the literal names and types the two readers, checks its files against the digested list, and states the rules of O5
in the names of its tests (AM1-A-01, SKTI-AM-B01, AM1-A-03, AM1-A-06). Task 35 moves the scan into the repository
(SKTI-AM-B06, AM1-A-C6). Task 32 holds the colour test of the graph and the timeline (reviewer A, item 40 had no
task).

**Round 2 (2026-11-28).** Task 30 Step 4 states the checks of the text guard for both forms of C9.6 and names the
spend line; the place words need an element word (AM1-A-04 PARTIAL, reviewer A r2 C9, AM2-C01). Task 31 tests a cost
below 0.000001 (AM1-A-05 PARTIAL, AM2-C02). Task 33 changes the spend line.

**Revision 4 (2026-11-28).** The owner decided the two open points of spec §20 (decisions 6 and 7 of §20.1).

- C9.6, reviewer B's form: Task 30 Step 4 has three checks, and Task 32 Step 3 makes the ten labelled groups nested
  `Section`s.
- O15, the repair of the read path in this cycle. Task 34A is new: the reader, the seam, the five services, the
  entry point, the CLI and the script. Task 35A is new: the measurement in HF and the rule for the kept result.
  Task 34 loses O15 and `services/catalog.py`. Task 29 reads the ingestion design and T3 D4. Task 36 gets ADR-001,
  ADR-019, `docs/ops/deploy.md` and the line of `v2/AGENTS.md`. Task 38 audits items 1 to 53. The constraints name
  the two files of Task 34A and the owner's go for an action outside this machine. The review focus has three more
  points.
- Two corrections of text that revision 3 had wrong. The count of the page changes is seven, not six (the
  constraints, the review focus). Task 37 Step 2 named a lake that was removed on 2026-11-26; the step makes a copy
  again.

**Revision 5 (2026-11-28).** It answers round 4 on revision 4 (the table of spec §20.8 holds each finding) and the
author's finding on the growth of the history.

- Task 34A. The scan takes both names over `src/lakehouse`, and the latency test counts every attach of the process
  (CALT-AM1-A-08). The script has no option that changes a service; its render paths, its keys and its rule for a
  warm render are named (CALT-AM1-A-09). `serve()` closes the reader when the build fails and makes SIGTERM a normal
  stop, with a test in a child process (CALT-AM1-A-C11, SKTI-AM4-C01). The reader does not go back to an older
  version, the caps of a kept session have a test, and the script has a pass with threads (CALT-AM1-A-C12,
  SKTI-AM4-C02). The latency test compares `duckdb_settings()` (CALT-AM1-A-C13, SKTI-AM4-C03). The bench of one
  year and its stop rule are new (the author's FINDING 24).
- Task 35A of revision 4 is now Task 38A, after the A/B implementation review of Task 38, so each tree that goes to
  HF is a reviewed tree, and the go request names the token (CALT-AM1-A-C15). The removal of the kept result is made
  first and each condition is measured on that tree; job 2 is condition 3 itself; a delta review comes before its
  upload (CALT-AM1-A-09, CALT-AM1-A-10). Step 10 compares the read path with the last measured tree
  (CALT-AM1-A-10). The audit of items 1 to 56 is its last step.
- Task 30 Step 4 states what a label paragraph is (SKTI-AM4-C04). Task 29 Step 1 and Task 36 Step 2 cite the
  ingestion design §19.5 for the budgets, and Task 36 corrects the older wrong cites (CALT-AM1-A-C14). Task 29 also
  reads the ingestion design §19.1 and §20.

**Revision 6 (2026-11-28).** It answers round 5 on revision 5 (the table of spec §20.8 holds each finding).

- The end of the plan has a new order: Task 38 (the gate and the A/B implementation review), Task 39 (the owner's
  look and its fixes), Task 40 (the measurement in HF and the kept result; it was Task 38A), Task 41 (the audit and
  the commit request). The measurement comes after the owner's look, so no fix is expected after the numbers
  (CALT-AM1-A-10, point 2).
- Task 41 Step 2 compares the tree of the commit request with the reference tree: every `.py` file of the package
  and every file of the models, not a list (CALT-AM1-A-10, point 1; SKTI-AM5-C03). The reference tree is that of
  job 1 when the kept result stays and that of job 2 when it is removed; Task 40 Step 8 puts the whole tree of the
  removal back (CALT-AM1-A-10, point 3).
- Task 40 Step 1: the go has one repeat for a job that was not a measurement, and the request tells the owner that
  the two conditions on the Mac are additions to the owner's one condition (CALT-AM1-A-C16, CALT-AM1-A-C18). Step 3
  reports each page above a budget, the Workflows page too (SKTI-AM5-C02).
- Task 34A: the pass with threads is removed, the async mode is found out and pinned by a test, and the script ends
  with `RENDER_INVALID` when a run is not a measurement (SKTI-AM5-C01, CALT-AM1-A-C18). The handler is set whenever
  `run` is true (CALT-AM1-A-C17). The bench names the visit counts of the HF lake and says that the kept result is
  in (reviewer A's note).

**Revision 7 (2026-11-28).** It answers round 6 on revision 6 (the table of spec §20.8 holds each finding).

- Task 41 is written again. Its order: the gate, the audit, the live HF tier, the last compare, the commit request.
  The compare is the last step before the commit request and runs again after any later change of the staged tree;
  a failed audit item and a failed test of the live tier each have a path; the compare takes every file of the
  package and of the dbt project, the lock file and the project file; a re-measure checks the three conditions
  again, and its go names each upload and job (CALT-AM1-A-10 part 2, C19, C20, C22).
- Task 40 Step 8 uses `git restore --source=<tree> --staged --worktree` and checks the result (SKTI-AM6-B01,
  CALT-AM1-A-C21).
- Task 34A: the sentence on the checks of the pointer that a session uses is back in Step 4, with the test
  `test_the_checks_run_on_the_pointer_that_the_session_uses` (SKTI-AM6-B02; revision 6 lost it by the author's
  error). The bench names the SPADL cards of StatsBomb and Wyscout with 0 visits (reviewer A).

**Revision 8 (2026-11-28).** It answers round 7 on revision 7 (reviewer A approved; reviewer B asked for one change;
the table of spec §20.8 holds it).

- Task 41 Step 4: a re-measured tree on which a condition or a budget does not hold stops the task, and the owner
  decides. The step no longer calls Step 8 of Task 40: that restore would take away the reviewed fixes of Steps 2
  and 3 (SKTI-AM7-B01). The Mac conditions run before the job is asked for, and with no go the commit request waits
  (SKTI-AM7-C01).
- Task 41 Step 5: after any change of the staged tree that follows the audit, the gate, the audit and the compare
  run again (SKTI-AM7-B01).

**Revision 9 (2026-11-28).** Both reviewers approved revision 8 in round 8. Revision 9 applies the two points to
consider of reviewer A. Task 41 Step 4: a failure of condition 1 or 2 on the Mac stops the step before a go request
(CALT-AM1-A-C23). Task 41 Step 5: the commit request names the tree that the live HF tier ran on (CALT-AM1-A-C24).
