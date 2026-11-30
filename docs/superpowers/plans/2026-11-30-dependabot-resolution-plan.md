# Dependabot resolution Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task by task,
> inline in one session. The owner bans subagents, so superpowers:subagent-driven-development is not an option.
> Steps use checkbox (`- [ ]`) syntax for tracking. The cycle has ONE commit (Task 9); no task commits on its own.

**Revision 3, APPROVED by the owner on 2026-11-30** (question dialog, verbatim: "Approve, start Phase A
(Recommended)"), after both reviewers approved it in round 3. It answers the plan reviews of rounds 1 and 2
(`D:\Development\_reviews\2026-11-30-dependabot-resolution-plan-{A,B}.md` and `...-plan-r2-{A,B}.md`; the tables at
the end). Revisions 1 and 2: `D:\Temp\claude-skunk\scratch\plan-dependabot-r{1,2}.md`.

**Goal:** Resolve every open Dependabot PR and alert, make the weekly CVE review green, and redeploy the two v1
Spaces, with one cycle commit and owner-gated outward steps.

**Architecture:** Phase A works on the branch, before the commit: v1 lock bumps with the ADR-046 locksteps, ignore
entries proven by the blocker probe, the v2 pin bumps, a new v2 weekly probe with its guards, the v2 entry
corrections, and the alert triage on the final locks. Phase B runs after the commit, and the owner says yes to each
step: the merge, the env check, the Terraform provider PRs, the Space redeploy, the PR closes and the alert
dismissals.

**Tech Stack:** uv, pip-audit, Python 3.10 (v1) and 3.12 (v2), pytest, GitHub Actions, Terraform, the gh CLI, HF
Spaces (`scripts/manage_space.py`), Databricks Jobs (OAuth).

**Spec:** `docs/superpowers/specs/2026-11-30-dependabot-resolution-design.md`, revision 4.3 (revision 4.1 approved by
the owner on 2026-11-30; 4.2 adds the owner's O7 and names the env tasks; 4.3 makes the gated env run the path of
D4). The spec is the authority; the D, R and O numbers below are its sections and decisions.

## Global Constraints

- One commit for the cycle, on `chore/dependabot-resolution` (Task 9). No commit, push, PR, merge, deploy, alert
  dismissal, PR close, PR comment, workflow dispatch or Databricks run without the owner's explicit yes for that action
  (spec §6). An admin merge needs the owner's words each time.
- No subagents. No worktrees. No `git stash`, and no `git checkout --` of a file that this cycle changed.
- The targets, exact (spec §3). v1: psycopg2-binary 2.9.13, ruff 0.17.6, pyright 1.1.414, pytest 9.2.0,
  pytest-benchmark 5.3.1, sqlfluff 4.5.0, pip 26.3, anyio 4.16.0, sqlparse 0.6.1, dbt-databricks 1.13.0,
  huggingface-hub 2.4.0. v2: boto3 1.44.7, pydantic 2.14.4, huggingface-hub 2.4.0, import-linter 2.17, ruff 0.17.5,
  types-boto3[s3] 1.44.5, types-requests 2.33.0.20261030. A newer release (huggingface-hub 2.5.0, for example) is D9's.
- dbt-core stays 1.11.14 (O5).
- On the AI-PC, prefix each uv, pytest and pip-audit command with
  `UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk`. In v1, run tools
  with `uv run --no-sync` (a plain `uv run` re-syncs without the CI extras and removes them).
- A command that can take more than about 30 seconds (an audit, a probe loop, a Mac run) runs in the background and
  is polled every 15 to 30 seconds, with progress in the ledger (`AGENTS.md`, failure investigation).
- Heavy runs stay off the AI-PC: the full v1 pytest runs in the PR's CI; the v2 default tier runs on the Mac
  (`karsten@192.168.68.59`, `/Volumes/Development/lakehouse/v2`; `pgrep -fl "lakehouse|pytest"` is empty first;
  `unset LAKEHOUSE_ENCRYPTION_KEY` before pytest). `audit_resolutions.py` is network-bound, not a test run; it runs on
  the AI-PC in the background, as the Space runbook ran it.
- Run `scripts/manage_space.py` with `.venv/Scripts/python.exe`, never with `uv run` (a nested `uv build` deadlocks).
- Secrets: never print a token or a key. `HF_TOKEN` comes from the environment. Databricks uses OAuth
  (`DATABRICKS_CONFIG_PROFILE=OAUTH`, `scripts/mint_databricks_oauth.py`).
- Prose in docs, comments, commit text and PR text is STE.
- Records outside the repo: the ledger `.superpowers/sdd/2026-11-30-dependabot-resolution-plan/progress.md`
  (gitignored), and the evidence in `D:\Development\_handoffs\dependabot-resolution\`.

## Review Focus

1. **A probe that cannot fail.** A v2 probe whose fake runner hides a real `uv lock` result would report every entry
   as held. Task 5 pins each outcome with its own test, Task 6 Step 5 runs the real probe once in an isolated bare
   interpreter, and Task 14 runs it in CI.
2. **A lock change outside the targets.** A bump can move other packages through the resolution forks (#476). The
   lock-diff checks of Tasks 1 and 4 name each moved package and the target that requires it; any other move stops the
   task.
3. **An alert matched to the wrong entry.** Alerts carry GHSA and CVE ids; entries carry PYSEC, CVE or GHSA ids. A
   wrong match would dismiss a live advisory. Task 8 matches through the OSV aliases, and each dismissal comment names
   the matched entry id (Task 16).
4. **The Space compile pins newer versions than the lock.** `manage_space.py` compiles from `pyproject.toml`, so the
   Space can get huggingface-hub 2.5.0, not 2.4.0. Task 13 Step 4 repeats the D4 check for the version that the
   compile pins.
5. **A stale `hf_taipy_app/requirements.txt`.** `uv pip compile -o` keeps the old pins as preferences. Task 13 deletes
   the file first and compares the compiled pins of the R6 packages with the deployed ones.

---

## Phase A — on the branch, before the commit

### Task 1: v1 bumps and locksteps (D3, D5, R5)

**Files:**
- Modify: `pyproject.toml:112`, `pyproject.toml:137` (`psycopg2-binary==2.9.13`)
- Modify: `uv.lock` (by `uv lock`)
- Modify, by `scripts/sync_tf_env_pins.py`: `terraform/modules/workflows/main.tf:1997,2026,2044`,
  `.pre-commit-config.yaml:8`, and the CI dbt pins that the script owns
- Test (existing): `src/tests/test_terraform_env_dep_parity.py`, `src/tests/test_ci_dbt_pin_parity.py`,
  `src/tests/test_precommit_ruff_pin_parity.py`

**Interfaces:**
- Produces: the final v1 lock and a `.venv` synced to it (consumed by Tasks 2, 3 and 8).

- [ ] **Step 1: Keep the base lock.** `cp uv.lock D:/Temp/claude-skunk/scratch/uv.lock.base`.
- [ ] **Step 2: Set the exact pin** `psycopg2-binary==2.9.13` at `pyproject.toml:112` and `:137`.
- [ ] **Step 3: Lock the targets.**

  ```bash
  uv lock --upgrade-package psycopg2-binary==2.9.13 --upgrade-package ruff==0.17.6 \
    --upgrade-package pyright==1.1.414 --upgrade-package pytest==9.2.0 --upgrade-package pytest-benchmark==5.3.1 \
    --upgrade-package sqlfluff==4.5.0 --upgrade-package pip==26.3 --upgrade-package anyio==4.16.0 \
    --upgrade-package sqlparse==0.6.1 --upgrade-package dbt-databricks==1.13.0 --upgrade-package huggingface-hub==2.4.0
  ```

  Expected: exit 0.
- [ ] **Step 4: Sync the CI environment.** `uv sync --frozen --extra analytics --extra embeddings --extra mlflow
  --extra jax` (the `python-ci.yml:81` set). Expected: exit 0. If the editable build fails on
  `dbt_project/dbt_packages`, run `dbt deps` in `dbt_project/` first (`python-ci.yml:73`), then sync again.
- [ ] **Step 5: Watch the parity tests fail.**
  `uv run --no-sync pytest src/tests/test_terraform_env_dep_parity.py src/tests/test_ci_dbt_pin_parity.py src/tests/test_precommit_ruff_pin_parity.py -q`.
  Expected: FAIL. `main.tf` pins `dbt-databricks==1.12.5` and `huggingface_hub==1.28.0` against 1.13.0 and 2.4.0 in
  the lock, the pre-commit ruff rev is 0.16.8 against 0.17.6, and the CI dbt pins lag.
- [ ] **Step 6: Run the lockstep tool.** `uv run --no-sync python scripts/sync_tf_env_pins.py`, then the same with
  `--check`. Expected: the first names each pin that it rewrote; the second exits 0.
- [ ] **Step 7: Run Step 5's command again.** Expected: PASS, with no edit other than the tool's.
- [ ] **Step 8: Check the lock diff.** Write `D:/Temp/claude-skunk/scratch/lock_diff.py BASE NEW` (it reuses
  `scripts.check_cve_blockers.lock_versions` and prints each package whose versions differ). Run it on
  `uv.lock.base` and `uv.lock`. For each moved package that is not a target, run
  `uv tree --frozen --invert --package <name> --depth 2`. Expected: each moved package is a target, one of httpx2,
  httpcore2 and truststore (#648), or a package that a target's new version requires. Any other move stops the task,
  and it goes to the owner.

### Task 2: huggingface-hub 2.4 in v1 (D4, R8)

**Files:**
- Modify: `scripts/deploy_wheel.py:66`, `scripts/manage_space.py:15`, `scripts/manage_space.py:458`,
  `src/ingestion/utils.py:812`, `docs/huggingface-setup.md:259` (`huggingface-cli login` becomes `hf auth login`)
- Modify: `.github/workflows/cve-blocker-review.yml:110` (the comment names 2.4.0) and `:127`
  (`--with huggingface-hub==2.4.0`)

**Interfaces:**
- Consumes: Task 1's `.venv` (huggingface_hub 2.4.0).

- [ ] **Step 1: Confirm the version.** `.venv/Scripts/python.exe -c "import huggingface_hub as h; print(h.__version__)"`.
  Expected: `2.4.0`.
- [ ] **Step 2: Check each name and keyword.** `.venv/Scripts/python.exe D:/Temp/claude-skunk/scratch/hf_calls.py check`
  (it reads `hf_calls.json`, which was collected under 1.28.0). Expected: `checking against huggingface_hub 2.4.0`
  and `problems: 0; names checked: 25`.
- [ ] **Step 3: Check the private module by name.**
  `.venv/Scripts/python.exe -c "from huggingface_hub._jobs_api import JobInfo, JobStage"`. Expected: exit 0.
- [ ] **Step 4: Type-check the CI target.**
  `uv run --no-sync pyright src/ hf_taipy_app/src/ scripts/_tf_env_pins.py scripts/sync_tf_env_pins.py`
  (`python-ci.yml:92`). Expected: `0 errors`.
- [ ] **Step 5: Run the tests that use the hub's job API.**
  `uv run --no-sync pytest src/tests/test_hf_jobs_backend.py src/tests/test_sk3_mig_b_orchestrator_apis.py src/tests/test_sync_hf_costs.py -q`.
  Expected: PASS.
- [ ] **Step 6: Fix the five texts.** Replace `huggingface-cli login` with `hf auth login` at the five sites. Verify:
  `git grep -n "huggingface-cli" -- . ':!docs/superpowers' ':!v2'`. Expected: no output. Ruling to ledger: a
  text-only change with no behavior, verified by the grep; the plans and specs under `docs/superpowers/` are records.
- [ ] **Step 7: Align the CI tool's pin.** At `cve-blocker-review.yml:127` set `--with huggingface-hub==2.4.0`, and
  at `:110` make the comment say "(2.4.0)". Reason: the comment's own rule says that the pin is the lock's version
  and that it is re-checked whenever `uv.lock` moves; `fetch_space_requirements` (R8 check) uses it. Verify:
  `grep -n "huggingface-hub==" .github/workflows/cve-blocker-review.yml` shows `==2.4.0`, and the lock's
  `name = "huggingface-hub"` block holds `version = "2.4.0"`.

### Task 3: v1 entries for the reported advisories, and the Dependabot policy file (D2, D10 (b), O3, O6, D12)

**Files:**
- Modify: `.pip-audit-ignores.yml` (new entries, in the format of the existing entries)
- Modify: `src/tests/test_pip_audit_ignores.py:33` (`_EXPECTED_CHECKABLE_IDS`), and `:128`
  (`_EXPECTED_UNFIXABLE_IDS`) only for an entry with `fix_in: "NONE"`
- Modify: `.github/dependabot.yml` (root `ignore` entries for `pymongo` and `dnspython`; the comment at line 101)

**Interfaces:**
- Consumes: Task 1's lock.
- Produces: the ids of the new entries, each with its probe scope and verdicts (consumed by Task 8 and Task 16).

- [ ] **Step 1: List the reported advisories with no entry.** Write `D:/Temp/claude-skunk/scratch/audit_ids.py`. For
  each lock resolution of `scripts.audit_resolutions.RESOLUTIONS` it calls `export_resolution(extra)`, writes the
  file, runs pip-audit on it as `audit()` does, and prints each unignored advisory with its package, version, id and
  fix versions. Run it in the background (about 15 to 20 minutes) with `PYTHONPATH=.`, and save the output to the
  handoff folder. Then run the CI audit:
  `uv run --no-sync python scripts/pip_audit_ignores.py --check` and
  `uv run --no-sync pip-audit $(uv run --no-sync python scripts/pip_audit_ignores.py)`.
  Expected: `base`, `dbt` and `sdk` report the three R1 pillow ids; `taipy-app` reports those and the advisories of
  dnspython, pymongo and twisted (R6); the CI audit reports the three R1 ids. Compare the packages with the
  `FINDINGS` of today's weekly run 46487548678 (job `audit-resolutions`, the freshest baseline). Any other package
  stops the task, and it goes to the owner.
- [ ] **Step 2: Write one entry for each listed id.** Read its advisory first (`gh api /advisories/<GHSA id>`, or OSV
  for a PYSEC id). The six required fields, and the optional `scope:` key (`.pip-audit-ignores.yml:20-24`):
  - `id`; `package` (`<name> <locked version>`); `fix_in` (the first fixed release, or `"NONE"`);
  - `blocked_by`: pillow and dnspython, "the fix requires Python>=3.11; v1 is pinned to 3.10 (the Databricks
    serverless runtime)"; pymongo, "taipy-core 4.1.1 requires pymongo[srv]<=4.7.2,>=4.2.0"; twisted, the text of the
    existing entry `PYSEC-2026-160`;
  - `justification`: the CVE, what it affects, "VERIFIED 2026-11-30:" with the Step 5 verdict, and how v1 uses the
    package against the affected code path;
  - `review_trigger`: pillow and dnspython, the text of the existing pillow entries; pymongo, "a taipy-core release
    that relaxes the pymongo<=4.7.2 cap"; twisted, the text of `PYSEC-2026-160`;
  - `scope:` only as Step 5 decides it.
- [ ] **Step 3: Watch the id-set test fail.** `uv run --no-sync pytest src/tests/test_pip_audit_ignores.py -q`.
  Expected: FAIL with `drift: only-file=[...]` that names the new ids.
- [ ] **Step 4: Pin the new ids.** Add each to `_EXPECTED_CHECKABLE_IDS`, or to `_EXPECTED_UNFIXABLE_IDS` for a
  `"NONE"` entry. Run Step 3 again. Expected: PASS.
- [ ] **Step 5: Prove each blocker, and decide its scope.** Write `D:/Temp/claude-skunk/scratch/probe_entries.py`: it
  copies `pyproject.toml` and `uv.lock` into a temporary folder (`[tool.uv.sources]` names only the `pytorch-cu128`
  index, no local path, so the two files resolve alone), points the module globals `_REPO`, `_PYPROJECT` and `_LOCK`
  of `scripts.check_cve_blockers` at the copy, replaces `restore_probe_files` with a write-back of the saved bytes, and
  calls `check_entry` for each id given, with an optional scope override. Run it in the background:
  `PYTHONPATH=. .venv/Scripts/python.exe D:/Temp/claude-skunk/scratch/probe_entries.py <new ids>`. For each entry:
  - the `lock` probe gives `BLOCKED` or `COLLATERAL`: the entry has no `scope:` (the default);
  - the `lock` probe gives `MOVED`: probe it again with the `production` scope. `BLOCKED` or `COLLATERAL` there means
    that the cap exists only in the production compile (the file's header rule), so the entry gets
    `scope: production`. `MOVED` there too means that the fix is free: take a floored pin with its CVE comment
    instead of the entry, check that the Space compile still resolves
    (`uv pip compile pyproject.toml --extra taipy-app --python-version 3.10 --python-platform linux -o <temp file>`
    exits 0), and run Task 1 Steps 5 to 8 again;
  - `UNKNOWN` in a scope stops the task for a diagnosis.

  Record each entry's scope and its verdicts in the handoff folder. Ruling to ledger: the real script refuses
  uncommitted changes to the two files, and its restore is `git checkout --`, which would discard Task 1; the harness
  changes only the file handling, and Task 14 runs the real script in CI.
- [ ] **Step 6: Edit the Dependabot policy file.** In the root block's `ignore` list, next to the 2026-11-03
  advisory-flood entries, add `- dependency-name: "pymongo"` with the comment "taipy-core 4.1.1 caps
  pymongo[srv]<=4.7.2 (<ids>)" and `- dependency-name: "dnspython"` with the comment "the fix (2.9.x) requires
  Python>=3.11; v1 is pinned to 3.10 (<ids>)". Rewrite the comment at line 101 as D12 says. Verify:
  `.venv/Scripts/python.exe -c "import yaml; yaml.safe_load(open('.github/dependabot.yml', encoding='utf-8'))"` exits 0,
  and `uv run --no-sync pytest src/tests/test_terraform_env_dep_parity.py -q` passes
  (`test_dependabot_only_dev_deps_grouped`).
- [ ] **Step 7: Confirm a clean audit.** Run the CI audit of Step 1. Expected: no unignored advisory. Then run the
  real script for each lock resolution (spec §5), in the background:
  `PYTHONPATH=. .venv/Scripts/python.exe scripts/audit_resolutions.py --only <target>` for `base`, `taipy-app`, `dbt`
  and `sdk`. Expected: `CLEAN` for each. The findings of `space-production` and `space-staging` stay until Task 13.

### Task 4: v2 bumps (D6)

**Files:**
- Modify: `v2/pyproject.toml:3` (`version = "0.2.1"`), `:9` (`boto3==1.44.7`), `:17` (`huggingface-hub==2.4.0`),
  `:22` (`pydantic==2.14.4`), `:40` (`import-linter==2.17`), `:47` (`ruff==0.17.5`), `:48`
  (`types-boto3[s3]==1.44.5`), `:49` (`types-requests==2.33.0.20261030`)
- Modify: `v2/uv.lock`

**Interfaces:**
- Produces: the final v2 lock (consumed by Tasks 6 and 8).

- [ ] **Step 1: Keep the base lock.** `cp v2/uv.lock D:/Temp/claude-skunk/scratch/v2-uv.lock.base`.
- [ ] **Step 2: Set the pins and the version.**
- [ ] **Step 3: Lock.** `cd v2 && uv lock`. Expected: exit 0.
- [ ] **Step 4: Check the lock diff** with `lock_diff.py` on the two v2 locks. Expected: the targets, the root
  `lakehouse` 0.2.1, and packages that a target's new version requires (`uv tree --frozen --invert`). Any other move
  stops the task.
- [ ] **Step 5: Run the v2 static gate.** `cd v2 && uv sync --locked`, then `uv run ruff check .`,
  `uv run ruff format --check .`, `uv run pyright`, `uv run lint-imports` and `uv run python scripts/pip_audit.py`.
  Expected: each clean; pip_audit prints "clean apart from 15 justified ignores".
- [ ] **Step 6: Run the HF storage tests.**
  `cd v2 && uv run pytest tests/unit/test_storage_hf_mocked.py tests/unit/test_checkpoint_policy.py tests/unit/test_ledger.py tests/unit/test_no_hf_dependency.py -q`.
  Expected: PASS.
- [ ] **Step 7: Find other statements of the v2 version.** `git grep -n "0\.2\.0" -- v2 ':!v2/uv.lock'`. Update each
  that states the current version of v2. Leave the test fixtures (their "0.2.0" values are data) and the records of
  past cycles.

### Task 5: The v2 blocker probe (D8)

**Files:**
- Create: `v2/scripts/cve_blockers.py`
- Create: `v2/tests/unit/test_cve_blockers.py`

**Interfaces:**
- Consumes: `load_ignores(path: Path) -> list[Ignore]`, `Ignore` and `IGNORES_FILE` of `v2/scripts/pip_audit.py`,
  loaded by file path with `importlib` (the way `sourcekit.load_script` loads a script), because `v2/scripts/` is not a
  package.
- Produces (Tasks 6 and 7 use them):
  - `NO_FIX: Final = "NONE"`
  - `class Outcome(StrEnum)` with `BLOCKED`, `COLLATERAL`, `MOVED`, `UNKNOWN`; `PASSING: Final = frozenset({Outcome.BLOCKED, Outcome.COLLATERAL})`
  - `@dataclass(frozen=True) class Result: id: str; floor: str; outcome: Outcome; detail: str; changes: tuple[str, ...] = ()`
  - `def is_checkable(entry: Ignore) -> bool` (False only for `fix_in == NO_FIX`)
  - `def package_name(entry: Ignore) -> str` (the PEP 503 name of the first word of `package`)
  - `def lock_versions(lock_text: str) -> dict[str, tuple[str, ...]]`
  - `def inject_constraint(pyproject_text: str, requirement: str) -> str`
  - `def classify(returncode: int, output: str, *, changes: Sequence[str], target_vanished: bool) -> tuple[Outcome, str]`
  - `LockRunner = Callable[[Path, int], subprocess.CompletedProcess[str]]`, and `run_uv_lock`, which runs `uv lock`
    in the given folder with that timeout
  - `def probe(entry: Ignore, *, project: Path, run_lock: LockRunner = run_uv_lock, timeout_s: int = 900) -> Result`
  - `def main(argv: Sequence[str] | None = None, *, project: Path = V2_ROOT, run_lock: LockRunner = run_uv_lock) -> int`

The rules come from the v1 probe (spec §2): the floor is `<package>>=<fix_in>` in `[tool.uv]
constraint-dependencies`, in a copy of `pyproject.toml` and `uv.lock` in a temporary folder. A package not in the
lock gives `UNKNOWN` with no resolve (the constraint would be inert). A non-zero exit gives `BLOCKED` when the output
holds "No solution found when resolving", and `UNKNOWN` otherwise; a timeout gives `UNKNOWN`. A clean exit gives
`COLLATERAL` when the target left the lock or another package moved, and `MOVED` otherwise. `main` probes each
checkable entry, prints one line for each entry (a `NONE` entry prints "not probed: no patched release"), and returns
1 when an outcome is not in `PASSING`. `v2/pyproject.toml` has `[tool.uv]` with `override-dependencies` and no
`constraint-dependencies`, so `inject_constraint` adds the list to that table, extends a list that exists, or adds the
table. Both `cve_blockers.py` and `pip_audit.py` import only the standard library: CI runs the probe in a bare
interpreter with no project environment (Task 7), and a third-party import would fail there first.

- [ ] **Step 1: Write the failing tests.** Each probe test uses a fake `LockRunner` that writes a `uv.lock` into the
  temporary folder, or returns a failure, and a small project folder in `tmp_path`:
  - `test_no_solution_gives_blocked`
  - `test_any_other_failure_gives_unknown_never_blocked`
  - `test_a_timeout_gives_unknown`
  - `test_a_change_of_another_package_gives_collateral`
  - `test_a_target_that_leaves_the_lock_gives_collateral`
  - `test_a_resolution_with_no_other_change_gives_moved`
  - `test_a_package_not_in_the_lock_gives_unknown_without_a_resolve` (the runner is never called)
  - `test_a_no_fix_entry_is_not_probed` (`main` with a `NONE` entry: the runner is never called; the output names it)
  - `test_the_probe_never_changes_the_project_files` (the bytes of the two files are equal before and after)
  - `test_inject_constraint_adds_the_list_to_tool_uv`, `test_inject_constraint_extends_an_existing_list`,
    `test_inject_constraint_adds_a_tool_uv_table`
  - `test_main_returns_1_on_moved_or_unknown_and_0_on_blocked_or_collateral`
  - `test_the_import_check_reports_a_third_party_import`: a helper of the test module,
    `third_party_imports(source: str) -> set[str]`, parses the source with `ast` and returns each top-level imported
    module that is not in `sys.stdlib_module_names`; on `"import os\nimport packaging.version\n"` it returns
    `{"packaging"}`.
  - `test_the_probe_imports_only_the_standard_library`: `third_party_imports` of `scripts/cve_blockers.py` and of
    `scripts/pip_audit.py` is empty.
- [ ] **Step 2: Watch them fail.** `cd v2 && uv run pytest tests/unit/test_cve_blockers.py -q`. Expected: FAIL (no
  `scripts/cve_blockers.py`); `test_the_import_check_reports_a_third_party_import` passes, which proves that the
  check can fail.
- [ ] **Step 3: Write `v2/scripts/cve_blockers.py`** to the interfaces above, with a module docstring that says what
  it re-tests and why (ADR-020).
- [ ] **Step 4: Watch them pass.** Run Step 2 again. Expected: PASS. Then `uv run ruff check .`,
  `uv run ruff format --check .` and `uv run pyright` in `v2/`. Expected: clean. The real run of the probe is Task 6
  Step 5: before Task 6, `PYSEC-2026-4304` has `fix_in = "none listed"`, which the probe would floor and report as
  `UNKNOWN`.

### Task 6: The v2 ignore file and its id-set test (D8)

**Files:**
- Modify: `v2/pip-audit-ignores.toml:7` and each `blocked_by` that names taipy-gui 4.1.1 (it becomes 4.1.2;
  taipy-common stays 4.1.1); `:77` (`fix_in = "NONE"` for `PYSEC-2026-4304`)
- Modify: `v2/tests/unit/test_pip_audit_ignores.py`

**Interfaces:**
- Consumes: `NO_FIX` and `is_checkable` of Task 5; Task 4's lock.

- [ ] **Step 1: Write the failing tests** in `v2/tests/unit/test_pip_audit_ignores.py`:
  - `test_each_fix_in_is_a_version_or_the_no_fix_sentinel`: each entry's `fix_in` is `NO_FIX`, or
    `packaging.version.Version(fix_in)` parses it.
  - `test_the_probed_and_the_unfixable_ids_are_pinned`: the ids with `is_checkable` equal
    `_EXPECTED_CHECKABLE_IDS` (the other 14 ids), and the ids with `fix_in == NO_FIX` equal
    `_EXPECTED_UNFIXABLE_IDS = {"PYSEC-2026-4304"}`, as sets.
- [ ] **Step 2: Watch them fail.** `cd v2 && uv run pytest tests/unit/test_pip_audit_ignores.py -q`. Expected: FAIL;
  `PYSEC-2026-4304` has `fix_in = "none listed"`.
- [ ] **Step 3: Set `fix_in = "NONE"`** at line 77, and change taipy-gui 4.1.1 to 4.1.2 in the header and in the
  `blocked_by` texts.
- [ ] **Step 4: Watch them pass.** Run Step 2 again. Expected: PASS. Then `uv run python scripts/pip_audit.py`.
  Expected: "clean apart from 15 justified ignores".
- [ ] **Step 5: Run the real probe once, as CI runs it.** Record `sha256sum v2/pyproject.toml v2/uv.lock`. Then, in
  the background, `cd v2 && uv run --isolated --no-project --python 3.12 python scripts/cve_blockers.py` (an isolated
  bare interpreter: it finds neither packaging nor yaml). Expected: `BLOCKED` or `COLLATERAL` for each of the 14
  checkable entries, "not probed" for `PYSEC-2026-4304`, and exit 0. The two sha256 values are the same after the
  run.

### Task 7: The weekly v2 job, its guards and its record (D8, O7)

**Files:**
- Modify: `.github/workflows/cve-blocker-review.yml` (a new job, `check-v2-blockers`)
- Modify: `.github/workflows/v2-ci.yml:6-12` (the `paths` of `push` and `pull_request` add
  `.github/workflows/cve-blocker-review.yml`)
- Create: `v2/tests/unit/test_cve_blockers_workflow.py`
- Create: `v2/docs/adrs/ADR-020-weekly-retest-of-ignores.md`

**Interfaces:**
- Consumes: `v2/scripts/cve_blockers.py` of Task 5.

The guard reads two files outside `v2/`. To keep it in reach: v2 CI runs on each PR that changes
`cve-blocker-review.yml` (the new `paths` entry, itself guarded); the Mac sync of Task 9 sends that workflow file
from the same tree; and when the file is absent, the test fails if the environment variable `CI` is set and skips
with a reason otherwise (a copy of `v2/` alone).

- [ ] **Step 1: Write the failing tests** in `v2/tests/unit/test_cve_blockers_workflow.py`. A fixture reads
  `V2_ROOT.parent / ".github" / "workflows" / <name>` with `yaml.safe_load` (PyYAML reads the key `on` as `True`, so the
  test reads `data.get("on", data.get(True))`), and applies the absent-file rule above:
  - `test_the_weekly_review_runs_the_v2_probe_independently`: the job `check-v2-blockers` exists; it has no `needs`;
    its `defaults.run.working-directory` is `v2`; one step installs Python 3.12; one step runs
    `uv run --isolated --no-project --python 3.12 python scripts/cve_blockers.py`.
  - `test_v2_ci_runs_when_the_weekly_review_changes`: the `paths` of `push` and of `pull_request` in `v2-ci.yml`
    hold `.github/workflows/cve-blocker-review.yml`.
- [ ] **Step 2: Watch them fail.** `cd v2 && uv run pytest tests/unit/test_cve_blockers_workflow.py -q`. Expected:
  FAIL (no such job; no such path).
- [ ] **Step 3: Add the job** after `audit-resolutions`, with the action pins of the other jobs:

  ```yaml
    check-v2-blockers:
      runs-on: ubuntu-latest
      timeout-minutes: 45
      defaults:
        run:
          working-directory: v2
      steps:
        - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        - name: Install uv
          uses: astral-sh/setup-uv@37802adc94f370d6bfd71619e3f0bf239e1f3b78 # v7.6.0
        - name: Set up Python 3.12
          run: uv python install 3.12
        - name: Re-test every v2 ignore's blocker
          run: uv run --isolated --no-project --python 3.12 python scripts/cve_blockers.py
  ```

  Add a comment above it: an independent job (no `needs:`), so that a v1 failure never skips it; it outlives the
  v1 jobs; it needs only the standard library. Add the path to `v2-ci.yml`.
- [ ] **Step 4: Watch them pass.** Run Step 2 again. Expected: PASS.
- [ ] **Step 5: Write ADR-020** (Nygard format, as ADR-019). Context: v1 re-tests each entry weekly (ADR-075 and
  `check_cve_blockers.py`); v2 had no such job; the owner's O2 and O7. Decision: a v2-native probe in `v2/scripts/`
  on a temporary copy, standard library only, the four outcomes, the `NONE` sentinel and the two pinned id sets, an
  independent weekly job, and v2 CI on a change of the weekly workflow. Consequences: the job fails on `MOVED` (take
  the fix) and on `UNKNOWN` (a broken probe); a `NONE` entry is not probed, and adding one is a reviewed change.

### Task 8: The alert triage list, on the final locks (D10 step 1, D8)

**Files:**
- Create: `D:\Development\_handoffs\dependabot-resolution\2026-11-30-alert-triage.md` (outside the repo)

**Interfaces:**
- Consumes: the final v1 lock (Task 1) and its entries with their scopes (Task 3); the final v2 lock (Task 4) and its
  entries (Task 6); the scratch scripts `dep_alerts.py` and `dep_alias.py`.
- Produces: the dismissal batches of Task 16.

- [ ] **Step 1: Match the open alerts again.** `.venv/Scripts/python.exe D:/Temp/claude-skunk/scratch/dep_alerts.py`,
  then `dep_alias.py` (they read the working tree's ignore files). Expected: on `uv.lock`, the alerts with no entry
  are Pillow #77, virtualenv (4), oauthlib (2), and each twisted, pymongo or dnspython alert whose advisory no audit
  reports; on `v2/uv.lock`, none.
- [ ] **Step 2: Check that each alert's package is still at the locked version** of the final locks (a bump of Task 1
  or Task 4 can close an alert). Record each closed one.
- [ ] **Step 3: Class each alert with no entry (class (c)).** Record its range against the locked version, its cap,
  and the entry with the same blocker: Pillow #77, the pillow entries; virtualenv, the 8 virtualenv entries; oauthlib,
  the 2 oauthlib entries; twisted, pymongo and dnspython, the entries of their package. The free-fix check is that
  entry's Task 3 Step 5 verdict when the floor is the same; a different floor gets its own harness run. Expected: no
  free fix. A free fix becomes a floored pin with its CVE comment in the group of its parent (the transitive-CVE
  pattern), and Task 1 Steps 5 to 8 run again.
- [ ] **Step 4: Write the triage file.** One row for each open alert: number, manifest, package, GHSA id, CVE id,
  class, the entry id (and its scope) or the evidence, the dismissal reason (`tolerable_risk` for a capped version,
  `inaccurate` for a version outside the range), and the dismissal comment (280 characters or fewer, naming the entry
  id).
- [ ] **Step 5: Stop on a class (c) alert with no entry of the same blocker.** It goes to the owner before the commit.

### Task 9: Versions, records, the final gate, the reviews and the commit request

**Files:**
- Modify: `pyproject.toml:3` (`version = "0.5.125"`) and the consumers that `scripts/bump_wheel.py` rewrites
- Modify: `TODO.md:5` (the "Last updated" line)

- [ ] **Step 1: Bump the v1 wheel.** Set the version, run `uv run --no-sync python scripts/bump_wheel.py`, then
  `--check`. Expected: exit 0.
- [ ] **Step 2: Replace the `TODO.md` "Last updated" line** with a summary of this cycle in one to three sentences.
- [ ] **Step 3: Run `/final-review`** (`mad-scientist-skills:final-review`) on the tree, and fix what it finds.
- [ ] **Step 4: Stage the final tree.** `git add -A`, then `TREE=$(git write-tree)`. Record the tree id in the ledger.
  Steps 5 to 7 run on this tree; any change after this step returns to this step (stage, gate and delta to both
  reviewers again).
- [ ] **Step 5: Run the final gate on that tree.**
  - The seven v1 checks on the AI-PC (`AGENTS.md`): `uv run --no-sync ruff check .`, `uv run --no-sync ruff format --check .`,
    `uv run --no-sync lint-imports`, `bump_wheel.py --check`, `pip_audit_ignores.py --check`, the pyright of Task 2
    Step 4, and pytest on the test files of Tasks 1 to 3. The full v1 pytest runs in the PR's CI (Task 10).
  - The v2 static gate on the AI-PC: `cd v2 && uv run ruff check . && uv run ruff format --check . && uv run pyright
    && uv run lint-imports && uv run python scripts/pip_audit.py`.
  - The v2 default tier on the Mac, in the background: the exact-tree sync and blob check of
    `D:\Temp\claude-skunk\scratch\mac_t40_step5.sh` for `v2/`; then the workflow file from the same tree,
    `git archive --format=tar "$TREE" .github/workflows/cve-blocker-review.yml .github/workflows/v2-ci.yml | ssh karsten@192.168.68.59 'tar xf - -C /Volumes/Development/lakehouse'`;
    then `cd /Volumes/Development/lakehouse/v2 && unset LAKEHOUSE_ENCRYPTION_KEY && uv sync --locked && uv run pytest -m "not live and not hf and not bench"`.

  Expected: each clean; the Mac tier passes with no skip of the workflow guard.
- [ ] **Step 6: Ask both reviewers for `/review-impl`** of that tree id (each request names only that reviewer's own
  findings). Answer each finding; take an A/B disagreement to the owner.
- [ ] **Step 7: Ask the owner for the commit.** Show the file list and the commit message (Conventional Commits, STE,
  ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`). On the owner's yes, make the one commit.

## Phase B — after the commit (the owner says yes to each outward step)

### Task 10: Push, PR and merge

- [ ] **Step 1: On the owner's yes for each, push** the branch, then open the PR. The PR body lists the spec, the
  superseded PRs (#668, #667, #666, #663, #652, #661, #656, #655, #651, #648), the triage file and the gates of Phase
  B, and ends with `🤖 Generated with [Claude Code](https://claude.com/claude-code)`. It has no bare `@name`.
- [ ] **Step 2: Watch the PR's CI** (Python CI with the full v1 pytest, v2 CI, dbt CI, Terraform plan). Expected:
  green. The Terraform plan shows the env pin changes of `main.tf` only.
- [ ] **Step 3: On the owner's yes, merge.** Watch the CI of `main` and the Terraform Apply of the merge. Expected:
  green.

### Task 11: The deployed copy of the envs `embeddings` and `hf` (D4)

The env tasks of the job `soccer-analytics-ingestion-dev` (`databricks_job.data_ingestion`, `main.tf:49`):
`embeddings` runs `compute_embeddings_v2` and `compute_embeddings_360` (they compute and write the player
embeddings); `hf` runs `hf_sync` (the HF Hub exports, ADR-074), `import_obso_results` and `import_psxg_predictions`
(they import results from the HF Hub into tables) and `publish_spadl_vaep` (it publishes to the HF Hub). The job's
daily schedule (`main.tf:139-142`) is paused in dev by Terraform
(`pause_status = var.environment == "dev" ? "PAUSED" : "UNPAUSED"`), so no scheduled run checks the envs. One task of
each env is enough, because the env is under test: `compute_embeddings_v2` and `import_psxg_predictions` (table
writes that a re-run repeats; no HF Hub publish).

- [ ] **Step 1: Find the job id** with OAuth, read-only: `databricks jobs list --name soccer-analytics-ingestion-dev`.
  Expected: one job (the memory names 302697362345215). Read its schedule's `pause_status`. Expected: `PAUSED`. If it
  shows `UNPAUSED`, record that, and the owner chooses between the next scheduled run and Step 2.
- [ ] **Step 2: On the owner's yes, run the two tasks once each** (and `dbt_build_input_marts`, env `dbt`, by O8; it
  rebuilds the input marts, a table write that a re-run repeats) with OAuth, through the Jobs API `run-now` with `only`
  set to that task. Expected: success, and each env's log shows huggingface_hub 2.4.0 and the versions of
  httpx2, httpcore2 and truststore that it installed; record them. If a log does not show a version, record that; the
  env spec of `databricks jobs get` (its exact pins) and the task's success on it are then the proof. If `only`
  cannot run a task alone, the owner decides.

### Task 12: The Terraform provider PRs (D7)

Each merge request to the owner quotes that PR's current `plan` summary (spec D7). Each next plan reads the applied
state, so each PR is rebased after the apply before it.

- [ ] **Step 1: On the owner's yes, comment `@dependabot rebase` on #665** (aws 6.74.0). Read its new `plan`.
  Expected: no changes.
- [ ] **Step 2: On the owner's yes, merge #665.** Wait for its Terraform Apply. Expected: green.
- [ ] **Step 3: On the owner's yes, comment `@dependabot rebase` on #664.** Read its new `plan`. Expected: only the
  in-place update of `module.lakebase.databricks_postgres_project.soccer_analytics`, with values equal to the live
  `status` (spec §3). Anything else goes to the owner.
- [ ] **Step 4: On the owner's yes, merge #664.** Wait for its Terraform Apply. Expected: green.

### Task 13: The two deployed v1 Spaces (D11)

- [ ] **Step 1:** `git checkout main && git pull --ff-only`, then delete `hf_taipy_app/requirements.txt`.
- [ ] **Step 2: Check the app locally.** The app has no venv of its own: `uv sync --frozen --extra taipy-app` (the
  root `.venv`), then `cd hf_taipy_app && ../.venv/Scripts/python.exe src/main.py`, and check its pages with
  Puppeteer: no JSX error, the metrics show their defaults, the dropdowns have options. Expected: each page renders.
- [ ] **Step 3: Compile without an upload.** `.venv/Scripts/python.exe scripts/manage_space.py deploy staging --dry-run`.
  Expected: "Compiled requirements" with a sha256, and no upload.
- [ ] **Step 4: Validate the file.** For the huggingface-hub version that it pins: if it is not 2.4.0, install that
  version in `D:/Temp/claude-skunk/hf24` and run `hf_calls.py check` with it (expected: `problems: 0`). Compare the
  pins of aiohttp, anyio, certifi, dnspython and filelock with R6 (expected: newer, or covered by an entry). Run
  pip-audit on the file with `--no-deps` and the ignore flags, as `audit_resolutions.audit()` does. Expected: no
  unignored advisory. In the same run, print `sha256sum hf_taipy_app/requirements.txt`; that is the digest. A finding
  that no entry covers stops the task, and it goes to the owner.
- [ ] **Step 5: On the owner's yes, deploy staging.**
  `.venv/Scripts/python.exe scripts/manage_space.py deploy staging --no-compile --expect-sha256 <digest>`. Watch
  `HfApi().get_space_runtime("luxury-lakehouse/staging").stage` in separate calls. Expected: `RUNNING` (if it stays at
  `APP_STARTING`, ask the owner for `manage_space.py rebuild staging`). Verify the staging app through its
  server-side query paths.
- [ ] **Step 6: On the owner's yes, deploy production** with the same digest and `--no-compile --expect-sha256`.
  Expected: `RUNNING`; the server-side query paths return data.

### Task 14: The weekly review, for real (§5)

- [ ] **Step 1:** In the background, `PYTHONPATH=. .venv/Scripts/python.exe scripts/audit_resolutions.py`. Expected:
  `CLEAN` for `base`, `taipy-app`, `dbt`, `sdk`, `space-production` and `space-staging`.
- [ ] **Step 2: On the owner's yes,** `gh workflow run cve-blocker-review.yml --ref main`, and watch it. Expected:
  `check-blockers`, `audit-resolutions` and `check-v2-blockers` are green.

### Task 15: The superseded Dependabot PRs (D1, §6)

- [ ] **Step 1:** After Dependabot's next scan of `main`, run `gh pr list --author app/dependabot --state open`.
  Record which of the ten Python PRs Dependabot closed itself.
- [ ] **Step 2: On the owner's yes, close each of the ten that is still open** with
  `gh pr close <n> --comment "Superseded by #<cycle PR>, which takes this version with its locksteps."`.

### Task 16: The alert dismissals (D8, D10 step 2)

- [ ] **Step 1:** Run `dep_alerts.py` and `dep_alias.py` on `main`. Compare the open alerts with the triage file.
  An alert that is not in the file goes to the owner.
- [ ] **Step 2: Show each batch to the owner, and dismiss it on the owner's yes:** the 15 v2 alerts; the root alerts of
  class (a), the R1 alerts and the new entries among them; the class (c) alerts. For each alert:
  `gh api -X PATCH repos/karsten-s-nielsen/luxury-lakehouse/dependabot/alerts/<n> -f state=dismissed -f dismissed_reason=<reason> -f dismissed_comment="<comment>"`,
  with the reason and the comment of the triage file.
- [ ] **Step 3:** `gh api "repos/karsten-s-nielsen/luxury-lakehouse/dependabot/alerts?state=open" --jq length`.
  Expected: 0.

### Task 17: Convergence and the close of the cycle (D9)

- [ ] **Step 1:** List the open Dependabot PRs. Each new one goes to the owner with a recommendation.
- [ ] **Step 2:** Watch the next Dependabot security-update runs for `/` and `/v2`. Expected: green, or no run because
  no alert is open. A failure goes to the owner with its log.
- [ ] **Step 3:** Update the cycle memory and the handoff folder, and report the end state to the owner.

---

## Owner decision O8 (after the implementation review) — the delta to Phase A

The implementation reviews (`...-impl-{A,B}.md`) found that dbt-databricks 1.13.0 (`packaging<26.0`,
`databricks-sql-connector<4.4.1`), not Python 3.11, held the virtualenv and oauthlib fixes. The owner decided O8 (spec
4.4). The delta, executed with the same checks:

1. `[tool.uv] constraint-dependencies`: the virtualenv floor becomes `virtualenv>=21.14.10`, and `oauthlib>=4.0.0` is
   added, each with its CVE comment; the comments that called those floors unsatisfiable go. `uv lock
   --upgrade-package dbt-databricks==1.13.1`. Expected moves: dbt-databricks 1.13.1, databricks-sql-connector,
   databricks-sdk (the dbt fork), packaging, distlib, virtualenv and oauthlib.
2. The parity tests fail on `main.tf`'s 1.13.0; `scripts/sync_tf_env_pins.py` moves the `dbt` env pin and the CI dbt
   pin; the tests pass.
3. The 13 virtualenv and 2 oauthlib entries leave `.pip-audit-ignores.yml`; the id-set test fails (`only-expected`),
   then passes with the 15 ids out of `_EXPECTED_CHECKABLE_IDS`. The `virtualenv` and `oauthlib` ignores leave
   `.github/dependabot.yml`.
4. A-14: the seven Twisted entries record the stable fix 26.10.0 (the file's convention, as `PYSEC-2026-160` records
   26.4.0); the probe at the 26.10.0 floor stays BLOCKED.
5. The CI audit and `audit_resolutions.py` for the four lock resolutions are clean again; the triage marks the 16
   virtualenv and oauthlib alerts as fixed (no dismissal).
6. Task 11 also runs `dbt_build_input_marts` (env `dbt`) once on the owner's yes, and records the
   databricks-sql-connector and databricks-sdk versions that the env installed (spec 4.4 D4).
7. Task 9 Steps 3 to 7 run again on the new staged tree, and both reviewers re-review the delta.

## Round 2 dispositions (plan reviews; both APPROVE WITH CHANGES)

| Finding | Severity | Disposition |
|---|---|---|
| A-12 / B10: Terraform pauses the dev schedule (`main.tf:142`), so the next scheduled run never comes | SHOULD FIX | Fixed: Task 11 (the pause rule; `PAUSED` expected; the owner-gated run of `compute_embeddings_v2` and `import_psxg_predictions` is the path); spec 4.3 D4, §5, §6 |

## Round 1 dispositions (plan reviews)

| Finding | Severity | Disposition |
|---|---|---|
| A-8: the env tasks listed were `depends_on` targets; no job id source | SHOULD FIX | Fixed: Task 11 lists the six env tasks with what they write or publish, names the job by name and its id source, and reads the next scheduled run (spec 4.2 D4) |
| A-9 / B08: the workflow guard is out of reach of a workflow-only PR and of the Mac's `v2/`-only sync | SHOULD FIX | Fixed: Task 7 (v2 CI `paths` gain the workflow, guarded; the CI-or-skip rule for an absent file), Task 9 Step 5 (the Mac gets the workflow files from the same tree) |
| A-10: v2 files change after the last v2 gate; `/final-review` fixes are not re-checked | SHOULD FIX | Fixed: Task 9 Steps 3 to 7 (one staged tree; the v1 checks, the v2 static gate and the Mac tier on it; any later change returns to Step 4) |
| A-11: no step decides the probe scope; `MOVED` under `lock` can mean a production-only cap | SHOULD FIX | Fixed: Task 3 Steps 2 and 5 (the `scope:` key; `MOVED` under `lock` is probed under `production`; both `MOVED` means a free fix, checked against the Space compile) |
| B09 / A-C18: the CI job runs a bare interpreter, the local runs use the project env | SHOULD FIX (B), CONSIDER (A) | Fixed: Task 5 (two tests: the import check can fail, and both scripts import only the standard library), Task 6 Step 5 and Task 7 (`uv run --isolated --no-project`) |
| A-C14: ADR-020 is not in the spec's document list | CONSIDER | The owner decided O7, "Include ADR-020 (Recommended)"; spec 4.2 D1 |
| A-C15: the triage ran before the v2 lock changed | CONSIDER | Applied: the triage is now Task 8, after Tasks 4 to 7 |
| A-C16: `git status` cannot show whether the probe changed the files | CONSIDER | Applied: Task 6 Step 5 compares sha256 values |
| A-C17: #665's plan predates the cycle's apply | CONSIDER | Applied: Task 12 Step 1 rebases #665 too |
| A-C19 / C18: record httpx2, httpcore2 and truststore | CONSIDER | Applied: Task 11 Step 2 |
| A-C20: the "0.2.0" test fixtures are data | CONSIDER | Applied: Task 4 Step 7 |
| C16: `hf_taipy_app/.venv` does not exist | CONSIDER | Applied: Task 13 Step 2 (the root `.venv` with the `taipy-app` extra) |
| C17: long loops are not marked for the background | CONSIDER | Applied: Global Constraints, and Tasks 3, 6, 9, 14 |
| C19: today's weekly run 46487548678 is the freshest baseline | CONSIDER | Applied: Task 3 Step 1 |
