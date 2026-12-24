# v2 Local Install as a First-Class Install — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: superpowers:executing-plans (inline, in this session). The owner bans
> subagents, so superpowers:subagent-driven-development is not an option. Steps use checkbox (`- [ ]`) syntax.

**Status:** APPROVED by the owner on 2026-12-01 ("Approve the plan (Recommended)"), with the spec amendments PA-1 to
PA-3. Reviewers A and B approved round 3 (sha256 `cd2db6c41898c0e3ea2106a43c7c57a03b7701c098e04cd173698e33d77ae8aa`;
reports `D:\Development\_reviews\2026-12-01-v2-local-install-plan-r3-{A,B}.md`). After that approval the text changed
to record the owner's approval in this status line and, after the merge of PR #676, to add Task 23, which carries out
owner decision O15 (the owner chose option "A" on 2026-12-04; spec §15). The owner approved the text of Task 23 on
2026-12-04 ("Approve Task 23 (Recommended)"). After the merge of PR #688 the text changed to add Task 24, which fixes
the install tier's `init` (Task 20 Step 8; the owner chose "Fix the test now (Recommended)" on 2026-12-04). The owner
approved the text of Task 24 on 2026-12-04 ("Approve Task 24 (Recommended)"). After the merge of PR #689 the text
changed to add Task 25, which carries out owner decisions O16 and O17: the nightly of 2026-12-05 waited on a macOS
privacy dialog, and on 2026-12-05 the owner chose "Plan Task 25 now (Recommended)" and, for dbt's usage tracking, "Yes,
turn it off (Recommended)". The owner approved the text of Task 25 on 2026-12-05 ("Approve Task 25 (Recommended)").
After the merge of PR #696 the text changed to add Task 29, which carries out owner decision O20 (the owner said "Yes"
to the fix cycle and its four items on 2026-12-22). Reviewers A and B approved the text of Task 29 in round 3, and the
owner approved it on 2026-12-23 ("Yes").
Rounds 2 and 3 answered rounds 1 and 2 (§ "Dispositions").

**Goal:** Make a local v2 install, first the Mac Mini, a first-class install like HF: scheduled and button runs that get
their secrets and keep their output, a failure reason for every run, the web app as a supervised OS service, the
commands `doctor`, `status`, `deploy` and `service`, the HF code deploy, and the removal of TODO V2-3.

**Architecture:** A secret registry and a strict credentials loader feed one start function that every entry point
runs in a real process. The existing out-of-process wrapper `lakehouse.mask` gains `--log`, `--keep-alive` and
`--hold-file`, and it launches every task, the web service and each Run-button run from the resolved release. An
install manifest describes each install; the new commands read it. A deploy builds a release folder and switches the
`current` link while the web process is held and a deploy form of the lake lease is held.

**Tech stack:** Python 3.12 and the standard library (`tomllib`, `subprocess`, `ctypes` on Windows), pydantic (in use),
`huggingface_hub` (in use; the HF deploy and `doctor --hf` only), launchd, systemd, Windows Task Scheduler.

**Spec:** `v2/docs/specs/2026-12-01-v2-local-install-first-class-design.md` (APPROVED by the owner on 2026-12-01; A/B
approved round 5, sha256 `91a0a7c8…`). Section numbers below (§n) are the spec's.

## Global Constraints

- One git commit for the whole cycle (Task 22), only after the owner's explicit yes for that commit; the push, the
  pull request and the merge each need their own yes. No task has a commit step.
- Branch `feat/v2-local-install`, no worktree. No subagents.
- The session never reads, prints or forwards a secret value. The owner writes every credentials file. Tests use fake
  values only.
- Every outward action needs the owner's yes at that time: a deploy to the Mac, a `config prune` of a lake, an HF
  deploy, an HF job, a reboot of the Mac, and the OS tests that install real tasks (Task 17). The owner's approval of
  this plan covers the session's writes under the Mac's scratch folder `/Volumes/Development/lakehouse/tier/` (outside
  the install, the lake and the config: Tasks 0 and 17); every other write to the Mac needs its own go.
- No heavy job on the AI-PC. The AI-PC runs the static gates and the tests of the task at hand. The full default tier
  and the macOS OS tests run on the Mac; the Linux OS tests run in CI.
- AI-PC command prefix (never C: for caches or temp): `UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache
  TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk`, from `v2/`.
- Python 3.12; no new runtime dependency. The import-linter contracts hold; Task 13 adds the two
  `huggingface_hub` ignores that the HF deploy and `doctor --hf` need.
- ruff (rules of `pyproject.toml`), `ruff format`, pyright on the whole v2 tree, `lint-imports`, all green at the end of
  each task for the files it touched.
- No `print` in `src/` (logs are JSON lines through `lakehouse.logging`); the CLI writes its results through
  `_Context.emit` (`cli.py:151-153`).
- STE prose in every document, comment and message. The spec's anti-goals (§2) bind every task.
- The `v2` version becomes `0.3.0` (spec §17 call 16), with `uv lock` refreshed.

## Plan amendments to the spec (for the A/B review and the owner's approval)

- **PA-1 (§12.6): the deploy is known by its run id, not by a new `kind` field.** `LeaseState` forbids extra fields
  (`storage/lease.py:193`), and `_read_state` returns `None` for an object that fails validation
  (`storage/lease.py:256-261`). So a release older than this cycle (the Mac's old nightly task until the owner reinstalls
  it, §14.1 step 5) would read a generation object with `kind` as unparsable and treat the lease as held until it
  expires, even after the deploy released it. The run id prefix `deploy-` (§12.6 already fixes the id's form) carries
  the same fact with no schema change. `is_deploy_run_id(run_id)` is the one test of it.
- **PA-2 (§12.1, §12.4): `deploy --commit` takes any tree-ish.** The acceptance of §14.2 runs before the cycle commit
  (Task 20), so it deploys the staged tree (`git write-tree`). `git archive <tree> -- v2` works for a root tree as for
  a commit. For a tree, `BUILD.json` records `commit: null`, the `v2` tree hash and the root tree hash. A root tree that
  no ref reaches can be pruned by `git gc` (after about two weeks), so a later rollback or `previous` never depends on
  it alone: it first looks for a commit (on any local ref) whose `:v2` tree equals the recorded `v2` tree, then for the
  root tree object; it stops with the reason when it finds neither. After the cycle commit, Task 22 proves that each
  deployed `v2` tree equals `<commit>:v2`, so the commit search finds the cycle commit.
- **PA-3 (§16): where the OS tests run.** CI runs the OS tests of all three OSes after the push
  (`.github/workflows/v2-ci.yml:34,60` set the three-OS matrix and `LAKEHOUSE_OS_TESTS=1`; `tests/conftest.py` runs each
  OS marker on its own OS). Before the commit, the session runs the macOS OS tests on the Mac and the Windows OS tests on
  the AI-PC, each with the owner's go; Linux runs only in CI. The stop-and-ask point of spec §8 (the Windows restart)
  applies to the first run that shows the result. A CI failure after the push is fixed in the same cycle commit, with
  the owner's yes for the amended commit and a separate yes for the force-push.

## Review Focus

1. **A network drop during a deploy leaves a partial release.** A reasonable person expects the next deploy to
   detect it and build the release again, and `current` never to point at a release without its `BUILD.json`. Test:
   Task 12 `test_a_release_without_its_stamp_is_built_again`.
2. **The Mac boots, and launchd starts the service before `Development` mounts.** A reasonable person expects the
   service and the next nightly run to come up once the volume mounts. Test: Task 20 step 9, one reboot of the Mac with
   the owner's go, then `doctor` clean within 5 minutes of the boot; if it fails, the plan stops and asks the owner.
3. **A credentials file saved by a Windows editor:** CRLF line ends or a UTF-8 BOM. A reasonable person expects it to
   load. Test: Task 1 `test_parse_accepts_crlf_and_a_bom`.
4. **A token whose value holds `=` (base64 padding) or `#`.** A reasonable person expects the exact value. Test: Task 1
   `test_parse_splits_at_the_first_equals_sign_and_keeps_a_hash`.
5. **Two deploys at once, or a deploy during `service restart`.** A reasonable person expects the second to stop and
   name the first. Test: Task 5 `test_a_second_hold_is_refused_with_its_holder`.

## File structure

| Path (under `v2/`) | Responsibility |
|---|---|
| `src/lakehouse/credentials.py` (new) | The secret registry, the credentials file: path, parse, checks, load. |
| `src/lakehouse/startup.py` (new) | `start_process`: the start function of every entry point. |
| `src/lakehouse/mask.py` | The process wrapper's entry: today's masking plus `--log`, `--keep-alive`, `--hold-file`. |
| `src/lakehouse/wrapper/` (new: `logsink.py`, `release.py`, `supervise.py`, `hold.py`, `winjob.py`) | The wrapper's parts. |
| `src/lakehouse/runs/failures.py` (new) | The failure record: write, list, fold. |
| `src/lakehouse/install/` (new: `manifest.py`, `taskenv.py`) | The install manifest; the task environment and command. |
| `src/lakehouse/service/` (new: `base.py`, `launchd.py`, `systemd.py`, `windows.py`) | The web service's OS backends. |
| `src/lakehouse/ops/` (new: `preflight.py`, `doctor.py`, `doctor_hf.py`, `status.py`) | `run --preflight`, `doctor`, `status`. |
| `src/lakehouse/deploy/` (new: `hosts.py`, `archive.py`, `build.py`, `local.py`, `switch.py`, `hf.py`) | The deploys. |
| `deploy/credentials.example`, `deploy/hosts.example.toml` (new) | The templates; `deploy/lakehouse.env.example` is deleted. |
| `tests/install/` (new) | The install tier (marker `install`). |
| `docs/adrs/ADR-021-local-install-operations.md` (new) | The ADR of §13.2. |

---

### Task 0: Prove the release layout and find `uv` on the Mac (before any code; spec §12.2)

Tasks 4, 5, 8 and 12 build on two assumptions: a virtual environment works through the `current` link and from the
resolved release folder, and the install side of a deploy can find `uv` without the interactive shell. uv writes
absolute paths into a venv (`pyvenv.cfg`, `.pth` files), so prove both on the Mac first. The work stays in the scratch
folder `/Volumes/Development/lakehouse/tier/layout-proof/`.

- [ ] **Step 1: Find `uv` and `git` for a non-interactive process, without loading `env.sh`.** `env.sh` holds the key
  and the pining token until Task 20 Step 1, so no session process sources it. `git` is `/usr/bin/git` (checked read-only
  by reviewer A: 2.50.1). For `uv`, run a read-only search for an executable file named `uv` under
  `/Volumes/Development`, `~/.local/bin`, `~/.cargo/bin`, `/opt/homebrew/bin` and `/usr/local/bin`. When the search
  finds exactly one, record its path; otherwise ask the owner to run `command -v uv` in the owner's own shell and to
  give the path (an owner step). Then run `<uv path> --version` and `<uv path> sync --help` with the minimal PATH
  `/usr/bin:/bin:/usr/sbin:/sbin`. Expected: the version runs, and the help lists `--check` and `--locked`. Record both
  paths and the version in the ledger.
- [ ] **Step 2: Build two releases.** `git archive c8dc3db2 -- v2`, unpacked with the `v2/` prefix stripped
  (`tar --strip-components=1`), into `releases/a/` and into `releases/b/`, so each release folder holds `pyproject.toml`,
  `src/` and, after the sync, `.venv/` at its top. Then `<uv path> sync --locked` in each, with `UV_CACHE_DIR` and
  `UV_PYTHON_INSTALL_DIR` on `Development` (the values of the Mac's task definition). Make `current` a symlink to
  `releases/a`.
- [ ] **Step 3: The checks, each recorded with its output:**
  1. `current/.venv/bin/python -c "import lakehouse, duckdb, sys; print(sys.prefix, lakehouse.__file__)"` runs.
  2. `releases/a/.venv/bin/python -c` the same runs, and its `lakehouse.__file__` lies under `releases/a/`.
  3. A process started from `releases/a/.venv/bin/python` keeps importing from `releases/a/` after `current` is switched
     to `releases/b` (with `os.replace` of a new link over `current`).
  4. A process started through `current` imports a new module from `releases/b/` after the switch (this shows why the
     wrapper starts children from the resolved folder).
  5. `os.execv` of the resolved `releases/b/.venv/bin/python` after the switch runs and imports from `releases/b/`.
  6. A subprocess with `PATH=/usr/bin:/bin:/usr/sbin:/sbin` runs `<uv path> --version` and `<uv path> sync --locked
     --check` in `releases/a/`.
- [ ] **Step 4: The fail path.** When check 1, 2, 3, 5 or 6 fails, stop and ask the owner before Task 4: the release
  layout of spec §12.2 then needs a change. Otherwise record the result and remove the scratch folder.

### Task 1: The secret registry and the credentials file

**Files:**
- Create: `src/lakehouse/credentials.py`
- Modify: `src/lakehouse/mask.py:21-30` (`SECRET_ENV_VARS` comes from the registry), `src/lakehouse/schedule/base.py:77-88`
  (`check_env` refuses every registry name)
- Test: `tests/unit/test_credentials.py`, `tests/unit/test_secret_registry_guard.py`

**Interfaces:**
- Consumes: `lakehouse.errors.ConfigError` (`errors.py:36`), `lakehouse.storage.roots.default_bootstrap_file`
  (`roots.py:66-79`, for the per-OS user config folder).
- Produces:
  - `SecretSpec(name: str, description: str, scope: str, used_by: tuple[str, ...])` (frozen dataclass);
  - `SECRET_REGISTRY: Final[Mapping[str, SecretSpec]]` with exactly these 12 names: `LAKEHOUSE_ENCRYPTION_KEY`,
    `PINING_FOR_THE_DATA_TOKEN`, `PINING_LIST_TOKEN`, `LAKEHOUSE_SESSION_SECRET`, `HF_TOKEN`,
    `LAKEHOUSE_HF_JOBS_TOKEN`, `HF_S3_ACCESS_KEY_ID`, `HF_S3_SECRET_ACCESS_KEY`, `OAUTH_CLIENT_SECRET`,
    `GITHUB_TOKEN`, `HF_LAKE_TEST`, `LAKEHOUSE_HF_DEPLOY_TOKEN`;
  - `CREDENTIALS_FILE_ENV: Final = "LAKEHOUSE_CREDENTIALS_FILE"`;
  - `class CredentialsError(ConfigError)` (so the CLI maps it to exit 2, `cli.py:701-702`);
  - `default_credentials_path(env: Mapping[str, str], *, platform: str | None = None) -> Path`;
  - `parse_credentials(text: str, *, source: str) -> dict[str, str]`;
  - `check_credentials_file(path: Path, *, lake_root: Path | None) -> tuple[str, ...]` (raises for a stop, returns
    warnings);
  - `read_credentials(env: Mapping[str, str], *, lake_root: Path | None = None) -> LoadedCredentials` (reads, never
    touches the environment);
  - `load_credentials(env: MutableMapping[str, str], *, lake_root: Path | None = None) -> LoadedCredentials` (reads,
    applies the equal-value rule, sets the names in `env`);
  - `LoadedCredentials(path: Path | None, values: Mapping[str, str], names: frozenset[str], warnings: tuple[str, ...])`
    with `__repr__` that shows names only.

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_credentials.py` (fake values only, each 16+ characters so
  a test can assert that no message holds one):
  - `test_registry_holds_the_twelve_secret_names`: `set(SECRET_REGISTRY) ==` the 12 names above.
  - `test_mask_reads_the_registry`: `set(mask.SECRET_ENV_VARS) == set(SECRET_REGISTRY)`.
  - `test_parse_reads_names_values_comments_and_blank_lines`.
  - `test_parse_splits_at_the_first_equals_sign_and_keeps_a_hash`: `"HF_TOKEN=ab=cd#ef\n"` → `{"HF_TOKEN": "ab=cd#ef"}`.
  - `test_parse_accepts_crlf_and_a_bom`: `"\ufeffHF_TOKEN=x\r\n"` → `{"HF_TOKEN": "x"}`.
  - `test_parse_refuses_an_unknown_name_with_its_line_and_never_its_value`: message holds `"line 1"` and the name;
    not the value.
  - `test_parse_refuses_whitespace_quotes_and_export`: `"HF_TOKEN =x"`, `"HF_TOKEN=x "`, `'HF_TOKEN="x"'`,
    `"export HF_TOKEN=x"` each raise.
  - `test_parse_refuses_an_empty_value`: `"HF_TOKEN="` raises, and the message says to remove the line or give a value.
  - `test_file_with_group_or_other_bits_is_refused_with_the_chmod_fix` (POSIX): mode `0o640` → message holds
    `"chmod 600"`.
  - `test_symlinked_file_is_refused` (POSIX); `test_file_of_another_owner_is_refused` (POSIX, `os.getuid` patched).
  - `test_windows_access_list_with_another_user_is_refused`: the access-list parser over fixture `icacls` text.
  - `test_file_on_the_lake_volume_gives_the_residual_warning`: equal `st_dev` → one warning that names
    `S1-IMPL-18`; no stop.
  - `test_explicitly_named_missing_file_is_an_error`; `test_missing_default_file_loads_nothing`.
  - `test_default_path_ignores_lakehouse_config_dir`: for `darwin`, `linux` (with and without `XDG_CONFIG_HOME`) and
    `win32` (with `APPDATA`), the path is `lakehouse/credentials.env` in the user config folder, whatever
    `LAKEHOUSE_CONFIG_DIR` says.
  - `test_equal_values_load_and_a_different_value_is_refused_with_the_fix`: the message names the variable, the file
    and "environment", holds the fix text of §4.2, and holds neither value.
  - `test_names_are_every_name_that_the_file_sets`.
  - `test_check_env_refuses_every_registry_name`: `check_env({"HF_LAKE_TEST": "x"})` raises `ValueError`.
- In `tests/unit/test_secret_registry_guard.py`:
  - `test_every_secret_like_name_in_the_code_is_in_the_registry`: scan the string literals of `src/`, `scripts/` and
    `tests/` (AST) for names that match `(^|_)(TOKEN|SECRET|PASSWORD|PASSWD|KEY)(_|$)` or hold `TOKEN`; each is in the
    registry or in a short allowlist in the test with a reason per entry.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_credentials.py tests/unit/test_secret_registry_guard.py -q`
  Expected: FAIL (`ModuleNotFoundError: lakehouse.credentials`).

- [ ] **Step 3: Implement `lakehouse/credentials.py`** to the interfaces. A line ends at `\n` or `\r\n`; a leading
  UTF-8 BOM is removed; a comment line starts with `#` in column 1; a name must match `^[A-Z][A-Z0-9_]*$` before the
  first `=`. The Windows access-list check runs `icacls <path>` with an argument list and parses its output in a pure
  function. Make `mask.SECRET_ENV_VARS = tuple(SECRET_REGISTRY)` and make `check_env` refuse a registry name.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2, then `uv run pytest tests/unit -q -k "mask or schedule or check_env"`.
  Expected: PASS.

### Task 2: The start function in every entry point

**Files:**
- Create: `src/lakehouse/startup.py`; `deploy/credentials.example`
- Modify: `src/lakehouse/cli.py:686-705` (`main`), `src/lakehouse/web/__main__.py` (a `main()` that the `__main__`
  guard calls), `scripts/check_hf_token.py` (its `main`), `src/lakehouse/mask.py:123-130` (calls the steps in the
  wrapper's order, Task 4)
- Delete: `deploy/lakehouse.env.example`
- Test: `tests/unit/test_startup.py`

**Interfaces:**
- Consumes: Task 1 (`load_credentials`, `LoadedCredentials`); `lakehouse.limits.raise_open_file_limit`;
  `lakehouse.logging.install_secret_masking`.
- Produces:
  - `start_process(env: MutableMapping[str, str] | None = None) -> StartResult`, where
    `StartResult(limit: OpenFileLimit | None, credentials: LoadedCredentials)`. Order: open-file limit, credentials
    (with the lake root hint below), masking.
  - `lake_root_hint(env: Mapping[str, str]) -> Path | None`: `LAKEHOUSE_LAKE_ROOT` when it is a local path, else the
    local lake root of the bootstrap file, else `None`. It never opens the lake.

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_startup.py`:
  - `test_start_process_loads_the_file_and_masks_its_values`: a temp file with a fake `HF_TOKEN`; after the call the
    env holds it and `active_masker().mask_text(value) == "***"`; `remove_secret_masking()` in `finally`.
  - `test_cli_main_with_injected_deps_loads_no_file`: `Cli(env)("config", "show")` with `LAKEHOUSE_CREDENTIALS_FILE`
    naming a file with a bad line in `env` → no `CredentialsError`, `os.environ` unchanged, no masker installed.
  - `test_cli_main_in_a_real_process_runs_the_start_function`: a subprocess `python -m lakehouse.cli config show` with
    the same bad file → exit 2 and the JSON line names `line 1`.
  - `test_web_main_runs_the_start_function_before_serve`: patch `serve` and `start_process`; the call order is
    `start_process`, then `serve`.
  - `test_windows_task_entry_applies_its_env_then_starts`: `schedule.windows.main(["--env",
    "LAKEHOUSE_CREDENTIALS_FILE=<tmp>", "--", "config", "show"])` with `start_process` spied → called with that variable
    set.
  - `test_check_hf_token_runs_the_start_function`.
  - `test_credentials_example_names_every_registry_name_with_an_empty_value_and_a_comment`.
  - `test_the_old_secrets_template_is_gone`: `not (V2 / "deploy/lakehouse.env.example").exists()`.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_startup.py -q`
  Expected: FAIL (`ModuleNotFoundError: lakehouse.startup`).

- [ ] **Step 3: Implement `start_process`**, call it from `cli.main` only when `deps is None` (keep
  `raise_open_file_limit()` for injected `deps`, as `test_entry_points_raise_limit.py` expects), from
  `web/__main__.main`, and from `check_hf_token.main`. Write `credentials.example` (each name: one comment line with
  what it is, its scope, the install kind or machine, where the owner gets it; then `NAME=`). Delete
  `lakehouse.env.example`.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: `uv run pytest tests/unit/test_startup.py tests/unit/test_entry_points_raise_limit.py tests/unit/test_cli.py -q`
  Expected: PASS.

### Task 3: The test suite: each test sees only the secrets it declares

**Files:**
- Modify: `tests/conftest.py` (an autouse fixture, a session fixture, the `secrets` marker), `pyproject.toml` markers
  (add `install` and `secrets`), `tests/live/test_pining_live.py:55-57,172-174`, `tests/live/test_statsbomb_live.py:34`,
  `tests/live/test_skillcorner_live.py:31`, `tests/hf/conftest.py:57`, `tests/hf/test_mask_hf_live.py:21-54`,
  `../.github/workflows/v2-ci.yml:57`
- Test: `tests/unit/test_suite_secret_seal.py` (uses `pytester`)

**Interfaces:**
- Consumes: Task 1 (`SECRET_REGISTRY`, `read_credentials`, `CREDENTIALS_FILE_ENV`).
- Produces: the marker `@pytest.mark.secrets(*required, optional=(...))`; the opt-in markers `live`, `hf`, `hf_job`,
  `hf_space`, `bench`, `heavy`, `install`. A test with `secrets` and no opt-in marker is a collection error.
  `secret_for_session(name: str) -> SecretStr` in `tests/support/` gives a session-scoped fixture of an opt-in tier its
  secret from the session-start environment or the private map, and fails with the name when it is missing; such a
  fixture never reads `os.environ`, because it runs before the per-test fixture (`tests/hf/conftest.py:57` moves to
  it, and the conftest's tests declare `HF_TOKEN`).

- [ ] **Step 1: Write the failing tests** in `tests/unit/test_suite_secret_seal.py` (inner pytest sessions):
  - `test_the_suite_never_reads_the_default_credentials_file`: a fake home with a key-bearing default file; an inner
    default-tier test makes an in-process CLI call and a subprocess CLI call; neither process sees
    `LAKEHOUSE_ENCRYPTION_KEY`.
  - `test_an_opt_in_test_gets_its_secrets_and_fails_without_them`: an inner `live` test that declares
    `PINING_FOR_THE_DATA_TOKEN`; with a fixture file it passes and sees the fake value; without it the outcome is
    `failed`, never `skipped`.
  - `test_a_test_sees_only_the_secrets_it_declares`: a file with two fake secrets, a test that declares one; the other
    is absent from `os.environ`.
  - `test_a_default_tier_test_cannot_declare_a_secret`: collection error.
  - `test_ci_excludes_the_install_tier`: `v2-ci.yml` holds `-m "not live and not hf and not bench and not install"`.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_suite_secret_seal.py -q`
  Expected: FAIL (the marker is unknown; the default file is read).

- [ ] **Step 3: Implement** the autouse fixture: for every test, delete every registry name from `os.environ`
  (monkeypatch), set `LAKEHOUSE_CREDENTIALS_FILE` to an empty file in the session's temp folder, then set the declared
  names from the session-start environment (an HF Job's platform secrets) or else from a session-scoped private map
  (`read_credentials` of the operator's file, read once, never put in the environment); a required name that is
  missing calls `pytest.fail` with the name. Convert the opt-in tests' reads: `test_pining_live.py` declares the owner
  and list tokens as required (the two `pytest.skip` calls go); the GitHub live tests declare `GITHUB_TOKEN` as
  optional; the HF tests declare `HF_TOKEN` and the S3 key names they read. Add `and not install` to the CI expression.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: `uv run pytest tests/unit/test_suite_secret_seal.py -q` and `uv run pytest --collect-only -q -m "live or hf" | tail -3`
  Expected: PASS; the collection of the opt-in tiers succeeds.

### Task 4: The process wrapper, once mode: log, masking, resolved release

**Files:**
- Create: `src/lakehouse/wrapper/__init__.py`, `wrapper/logsink.py`, `wrapper/release.py`
- Modify: `src/lakehouse/mask.py` (option parsing, the start order of §4.4 with the log between the first two steps,
  the child's environment, the resolved interpreter)
- Test: `tests/unit/test_wrapper_log.py`, `tests/unit/test_wrapper_release.py`, `tests/unit/test_wrapper_imports.py`,
  the existing mask tests (unchanged behaviour with no option)

**Interfaces:**
- Consumes: Task 1 (`read_credentials`, `LoadedCredentials`), `mask.Masker`, `mask.MaskingStream`.
- Produces:
  - `RotatingLog(path: Path, *, cap_bytes: int = LOG_CAP_BYTES, keep: int = LOG_KEEP)` with `write(data: bytes) ->
    None` (never raises), `close() -> None`, `lost_bytes: int`; `LOG_CAP_BYTES: Final = 10 * 1024 * 1024`,
    `LOG_KEEP: Final = 5`.
  - `rotate_native_log(path: Path, *, cap_bytes: int = 1024 * 1024, keep: int = 2) -> None`.
  - `resolve_release(interpreter: Path) -> Path`: replaces a `current` folder link in the path with its target;
    never resolves the interpreter's own link.
  - `child_environment(env: Mapping[str, str], loaded: frozenset[str]) -> dict[str, str]`.
  - `mask.main(argv)`: `python -m lakehouse.mask [--log FILE] [--keep-alive] [--hold-file FILE] -- <command...>`.

- [ ] **Step 1: Write the failing tests:**
  - `test_log_masks_a_c_level_write_and_a_childs_write`: a child that writes a fake secret with `os.write(1, ...)` and
    a grandchild that prints it → the log holds `***` and not the value.
  - `test_log_is_bounded_in_one_long_lived_process`: cap 1 KiB, keep 2, write 10 KiB in one process → at most 3 files,
    each at most cap plus one write.
  - `test_a_failing_log_write_never_blocks_the_child`: an opener that raises `OSError` for a while → `write` returns,
    `lost_bytes` counts, and the log holds the lost-byte line after recovery.
  - `test_the_wrapper_drains_everything_after_the_child_exits`: a child writes 200 KiB, then `os._exit(0)` → the log
    holds all of it.
  - `test_the_wrapper_exits_with_the_childs_code`: exit 3 → 3; killed by SIGKILL (POSIX) → 137.
  - `test_the_wrapper_opens_its_log_before_it_loads_the_credentials`: a credentials file with an unknown name → exit 2,
    and the log holds the error line.
  - `test_the_child_gets_no_name_that_the_wrapper_loaded_from_the_file` and `test_a_platform_secret_passes_through`.
  - `test_resolve_release_replaces_the_current_link_only` (a symlink on POSIX, a junction on Windows).
  - `test_the_wrapper_starts_the_child_from_the_resolved_release`.
  - `test_the_wrapper_modules_import_nothing_inside_functions` (AST over `mask.py`, `wrapper/*.py`, `credentials.py`,
    `limits.py`).
  - `test_the_wrapper_imports_nothing_from_the_venv_after_the_child_starts`: run `mask.main` in process with a short
    child; the modules added to `sys.modules` after the start hold none whose file is under `site-packages`.
  - `test_no_option_keeps_todays_behaviour`: `main(["--", sys.executable, "-c", "print('x')"])` writes `x` to stdout.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_wrapper_log.py tests/unit/test_wrapper_release.py tests/unit/test_wrapper_imports.py -q`
  Expected: FAIL (`ModuleNotFoundError: lakehouse.wrapper`).

- [ ] **Step 3: Implement** the wrapper's once mode: the start order is open-file limit, open the log (with
  `rotate_native_log` of the definition's native file when the variable `LAKEHOUSE_NATIVE_LOG` names it), credentials,
  masker, child. The child's `argv[0]`, when it is the wrapper's own interpreter path through `current`, becomes the
  resolved path. All imports sit at module level.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2 and the existing mask tests (`uv run pytest tests/unit -q -k mask`).
  Expected: PASS.

### Task 5: The process wrapper, service mode: keep-alive and hold

**Files:**
- Create: `src/lakehouse/wrapper/supervise.py`, `wrapper/hold.py`, `wrapper/winjob.py`
- Modify: `src/lakehouse/mask.py` (wires `--keep-alive` and `--hold-file`)
- Test: `tests/unit/test_wrapper_supervise.py`, `tests/unit/test_wrapper_hold.py`

**Interfaces:**
- Consumes: Task 4.
- Produces:
  - `supervise(command: Sequence[str], *, log: RotatingLog, keep_alive: bool, hold_file: Path | None, load:
    Callable[[], LoadedCredentials], reexec: Callable[[], NoReturn], sleep: Callable[[float], None] = time.sleep) ->
    int`;
  - `RESTART_BACKOFF_S: Final = (1.0, 2.0, 5.0, 10.0, 30.0)` (the last one repeats; the step resets after 600 s of
    health); `HOLD_STOP_TIMEOUT_S: Final = 30.0`; `RESTART_EXIT_CODE: Final = 75` (Windows: the wrapper exits with it
    after a hold release, and Task Scheduler starts it again);
  - `hold_service(hold_file: Path, *, holder: str, timeout_s: float = 60.0) -> None` (creates the file exclusively;
    raises `HoldBusy` naming the holder and the time when it exists; waits for `<hold_file>.ack`; on timeout removes the
    file and raises `HoldTimeout`); `release_hold(hold_file: Path) -> None`; `service_running(...)` is Task 9's.
  - `KillOnCloseJob` (Windows, `ctypes`, `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`).

- [ ] **Step 1: Write the failing tests:**
  - `test_keep_alive_restarts_after_an_abnormal_exit_with_backoff`: exits 1, 1, then runs → 3 starts, sleeps 1.0, 2.0.
  - `test_keep_alive_stops_after_a_normal_exit`: exit 0 → `supervise` returns 0 after 1 start.
  - `test_keep_alive_rereads_the_credentials_before_each_start`: `load` called once per start.
  - `test_hold_stops_the_child_writes_the_ack_and_reexecutes_after_the_release` (POSIX: `reexec` called; Windows:
    returns `RESTART_EXIT_CODE`).
  - `test_hold_writer_times_out_without_an_ack`: no wrapper → the file is gone and `HoldTimeout` names the timeout.
  - `test_a_second_hold_is_refused_with_its_holder` (Review Focus 5).
  - `test_sigterm_to_the_wrapper_stops_the_child_and_exits_zero` (POSIX).
  - `test_the_child_dies_with_the_wrapper_on_windows` (marker `windows`).

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_wrapper_supervise.py tests/unit/test_wrapper_hold.py -q`
  Expected: FAIL (`ImportError`).

- [ ] **Step 3: Implement** `supervise`, `hold.py` and `winjob.py`. On POSIX `reexec` is `os.execv` of
  `resolve_release(<install root>/current/.venv/bin/python)` with the wrapper's own arguments.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2.
  Expected: PASS.

### Task 6: The failure record and the run's error fields

**Files:**
- Create: `src/lakehouse/runs/failures.py`
- Modify: `src/lakehouse/runs/run.py` (`_one_run` at `:1262-1340`: the record on an exception before the history row;
  `_Run.fold_failures()` beside `fold_skips()` at `:415-423`), `src/lakehouse/observability.py` (`TaskRow` gains
  `error_type: str | None = None` and `error: str | None = None`), the `lakehouse.run` span and log line (the run
  shell's `step_span`), `src/lakehouse/services/runs.py:144-207` (`history` lists unfolded records; `RunSummary` gains
  `reason: str | None`), the Runs page's table (a Reason column through the template)
- Test: `tests/unit/test_run_failures.py`; Task 19 adds the HF test

**Interfaces:**
- Consumes: `storage.lease.write_skip_record` and `fold_skip_records` as the pattern (`storage/lease.py:221-244`);
  `logging.active_masker`.
- Produces: `FAILED_PREFIX: Final = "runs/failed/"`; `FailureRecord(run_id, trigger, started_at, ended_at, stage,
  error_type, error)` (pydantic, frozen, `extra="forbid"`); `write_failure_record(storage, record) -> None`;
  `list_failure_records(storage) -> list[FailureRecord]`; `fold_failure_records(storage, *, record:
  Callable[[FailureRecord], None]) -> list[FailureRecord]`; the `ops_errors` kind `run_failed`.

- [ ] **Step 1: Write the failing tests** (a `kit` lake; `WorkingCatalog.open` patched to raise `ConfigError`):
  - `test_a_run_that_fails_before_its_catalog_leaves_a_failure_record`: one record with `error_type == "ConfigError"`,
    the message, and the stage `lakehouse.run.config`; no history row.
  - `test_the_next_run_folds_the_record_into_history`: an `ops_runs` row with status `failed`, an `ops_errors` row of
    kind `run_failed`; the record is gone.
  - `test_the_run_line_and_the_task_row_carry_the_error`.
  - `test_the_error_message_is_masked`.
  - `test_the_runs_page_lists_unfolded_records_with_their_reasons`.
  - `test_the_listing_is_bounded_and_gives_the_total`: more records than the row cap → the newest up to the cap and
    the total count.
  - `test_older_task_rows_without_the_error_fields_still_read`.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_run_failures.py -q`
  Expected: FAIL (`ModuleNotFoundError: lakehouse.runs.failures`).

- [ ] **Step 3: Implement** the record, the write in `_one_run` (the stage is the last step span that ended ok), the
  fold, and the fields. Keep the import-linter run-engine layers (`pyproject.toml`, contract M1).

- [ ] **Step 4: Run the tests to verify they pass**
  Run: `uv run pytest tests/unit/test_run_failures.py tests/unit -q -k "run or lease or observ"`
  Expected: PASS.

### Task 7: The deploy form of the lease (§12.6, PA-1)

**Files:**
- Modify: `src/lakehouse/storage/lease.py:415-458` (`acquire` gains `record_skip: bool = True`; a ledger lake refuses a
  deploy)
- Test: `tests/unit/test_lease_deploy.py`

**Interfaces:**
- Consumes: `runs.run.new_run_id` (`run.py:171-173`).
- Produces: `DEPLOY_RUN_ID_PREFIX: Final = "deploy-"`; `is_deploy_run_id(run_id: str) -> bool`;
  `Lease.acquire(storage, *, holder_id, run_id, clock=utc_now, record_skip=True)`; `lease_holder(storage) ->
  LeaseHolder | None` with `LeaseHolder(kind: Literal["run", "deploy"], run_id: str, holder_id: str, since: datetime,
  live: bool)`. The deploy module builds its id as `DEPLOY_RUN_ID_PREFIX + new_run_id(now)`.

- [ ] **Step 1: Write the failing tests:**
  - `test_a_refused_deploy_writes_no_skip_record`: a live run generation; `acquire(record_skip=False)` → `None`, and
    `runs/skipped/` stays empty.
  - `test_a_deploy_generation_reads_as_a_deploy`: `lease_holder(...).kind == "deploy"`.
  - `test_a_run_refused_during_a_deploy_names_the_deploy`: the skip record's `blocking_run_id` starts with `deploy-`.
  - `test_every_object_of_the_runs_around_a_deploy_stays_covered`: objects written in run generations g1 and g3 with a
    deploy generation g2 between → each is covered by its own anchor interval.
  - `test_a_deploy_on_a_ledger_lake_is_refused`.
  - `test_the_deploy_id_has_the_run_id_form`: `re.fullmatch(r"deploy-\d{8}T\d{6}Z-[0-9a-f]{8}", ...)`.
  - `test_an_older_reader_sees_a_released_deploy_generation_as_released`: the generation object has only today's
    fields.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_lease_deploy.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement** `record_skip`, `is_deploy_run_id`, `lease_holder` and the ledger refusal.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: `uv run pytest tests/unit/test_lease_deploy.py tests/unit/test_lease.py tests/unit/test_lease_callers.py -q`
  Expected: PASS.

### Task 8: The install manifest, the task environment, the schedule, the Settings page and the Run button

**Files:**
- Create: `src/lakehouse/install/__init__.py`, `install/manifest.py`, `install/taskenv.py`
- Modify: `src/lakehouse/cli.py:197-246` (`_init` writes the manifest; on an existing lake with the same roots it writes
  only the manifest), `:498-529` (`_task_env` and `_schedule` use `install.taskenv`; system mode stages and prints),
  `src/lakehouse/schedule/base.py` (`ScheduleBackend` gains `render(...)`, `stage_system(...)`, `drift()`), the four
  backends (`launchd.py`, `systemd.py`, `windows.py`, `cron.py`: the wrapper command and, for launchd, the side file
  and the native log keys), `src/lakehouse/services/schedule.py:65-128` (system mode: save, report stale, return the
  commands), `src/lakehouse/wiring.py:160-175` (the task environment and the mode from the manifest),
  `src/lakehouse/services/runs.py:83-113` (`LocalRunTrigger`: the wrapper command, the button log, the environment
  without registry names), the Settings page (the stale state and the commands, through the template)
- Test: `tests/unit/test_install_manifest.py`, `tests/unit/test_taskenv.py`, `tests/unit/test_schedule_render.py`
  (additions), `tests/unit/test_schedule_drift.py`, `tests/unit/test_schedule_system_stage.py`,
  `tests/unit/test_settings_system_mode.py`, `tests/unit/test_run_button_command.py`

**Interfaces:**
- Consumes: Tasks 1, 4, 5.
- Produces:
  - `InstallManifest` (pydantic, frozen, `extra="forbid"`): `kind`, `install_root`, `lake_root`, `restricted_root`,
    `mode: Literal["system", "user"]`, `run_as: str | None`, `environment: dict[str, str]`, `credentials_file: str |
    None`, `log_dir`, `app_port: int`, `app_origins: list[str]`, `tools: dict[str, str]` (the absolute paths of `uv`
    and `git`, because a task or an SSH command has the minimal PATH: `init --tool uv=<path> --tool git=<path>` sets
    them, and without the options `init` looks them up with `shutil.which` in its own environment and stops with the
    fix when it finds none; Task 0 records the Mac's), `schedule: TaskRecord | None`, `service: TaskRecord | None`,
    `build: BuildRef | None`,
    `updated_at`; a validator refuses a registry name or a secret-like name in
    `environment`. `TaskRecord(backend, label, digest)`. `BuildRef(commit: str | None, tree: str, version: str)` (Task
    12's stamp and the HF stamp use it too).
  - `MANIFEST_FILE_NAME: Final = "install.json"`; `manifest_path(env) -> Path` (beside `bootstrap.json`);
    `read_manifest(path) -> InstallManifest | None`; `write_manifest(path, manifest) -> None`.
  - `task_environment(manifest) -> dict[str, str]` (the manifest's environment, the two roots, and
    `LAKEHOUSE_CREDENTIALS_FILE` only when `manifest.credentials_file` is set);
    `task_command(manifest, *, log_name: str, child: Sequence[str], keep_alive: bool = False, hold_file: Path | None =
    None) -> list[str]`.
  - `Drift(state: Literal["current", "stale", "missing"], differing: tuple[str, ...])`; `PrivilegedSteps(files:
    tuple[Path, ...], commands: tuple[str, ...])`.

- [ ] **Step 1: Write the failing tests:**
  - `test_manifest_round_trips_and_refuses_secret_names` (`HF_TOKEN`, `FOO_SECRET` in `environment` raise).
  - `test_init_records_the_absolute_tool_paths`, `test_init_takes_explicit_tool_paths_with_a_minimal_path`,
    `test_init_without_a_findable_tool_stops_with_the_fix` and `test_a_tool_path_that_is_not_absolute_is_refused`.
  - `test_init_on_an_existing_lake_writes_only_the_manifest`: the lake's files and their hashes are unchanged.
  - `test_task_environment_names_the_credentials_file_only_when_the_install_has_one`.
  - `test_the_cli_and_the_web_composition_build_the_same_task_environment`: with the key and a token in
    `os.environ`, the web composition's schedule service holds no registry name (RED against `wiring.py:172`).
  - `test_each_backend_renders_the_wrapper_command` (launchd `ProgramArguments`, systemd `ExecStart`, Windows `Exec`,
    cron line) and `test_launchd_renders_the_side_file_and_the_native_log_keys`.
  - `test_drift_reports_current_stale_with_keys_and_missing`.
  - `test_system_mode_stages_the_files_and_prints_the_exact_commands`: the macOS commands copy the plist and the
    `.cron` file to `/Library/LaunchDaemons/`, set `root:wheel` and `0644`, and run `launchctl bootstrap system`.
  - `test_the_settings_page_on_a_system_install_saves_reports_stale_and_installs_no_user_task`.
  - `test_the_run_button_starts_the_wrapper_with_the_button_log_and_no_registry_names`: `start_new_session` stays.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_install_manifest.py tests/unit/test_taskenv.py tests/unit/test_schedule_drift.py tests/unit/test_schedule_system_stage.py tests/unit/test_settings_system_mode.py tests/unit/test_run_button_command.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement** to the interfaces. The web composition reads the manifest through `wiring` (the composition
  root), so the "UI and web reach the lake only through the services layer" contract holds.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2 and `uv run pytest tests/unit/test_schedule_render.py tests/unit/test_cli.py -q`
  Expected: PASS.

### Task 9: The web service command and its OS tests

**Files:**
- Create: `src/lakehouse/service/__init__.py`, `service/base.py`, `service/launchd.py`, `service/systemd.py`,
  `service/windows.py`
- Modify: `src/lakehouse/cli.py` (`service install|uninstall|status|restart`)
- Test: `tests/unit/test_service_render.py`, `tests/unit/test_service_cli.py`, `tests/os/test_service_macos.py`,
  `tests/os/test_service_linux.py`, `tests/os/test_service_windows.py`

**Interfaces:**
- Consumes: Tasks 5 and 8 (`task_command(..., keep_alive=True, hold_file=<install root>/run/web.hold)`,
  `PrivilegedSteps`, `Drift`, `hold_service`, `release_hold`).
- Produces: `SERVICE_NAME: Final = "lakehouse-v2-web"`; `ServiceBackend` protocol (`render`, `install_user`,
  `stage_system`, `uninstall`, `status -> ServiceStatus`, `drift`); `service_for_host() -> ServiceBackend`;
  `ServiceStatus(backend, installed, running, pid, last_result, restarts)`.

- [ ] **Step 1: Write the failing tests:**
  - `test_launchd_service_keeps_alive_on_failure_only`: `KeepAlive == {"SuccessfulExit": False}`, `RunAtLoad`, no
    `AbandonProcessGroup`, the native log keys, `ExitTimeOut`.
  - `test_systemd_service_restarts_on_failure_in_its_control_group`: `Restart=on-failure`, `KillMode=control-group`.
  - `test_windows_service_has_no_time_limit_and_restarts`: `PT0S`, a boot trigger (system) or a logon trigger (user),
    restart settings.
  - `test_service_restart_holds_and_releases`; `test_service_restart_without_a_running_service_says_so`.
  - OS tests (marker per OS, `LAKEHOUSE_OS_TESTS=1`), each under a test label with a tiny heartbeat child:
    `test_a_killed_child_is_restarted_by_the_wrapper` (within 30 s), `test_a_killed_wrapper_is_restarted_by_the_os_and_leaves_no_orphan`
    (within 60 s), `test_a_normal_stop_is_not_restarted` (30 s), `test_install_status_uninstall`.

- [ ] **Step 2: Run the unit tests to verify they fail**
  Run: `uv run pytest tests/unit/test_service_render.py tests/unit/test_service_cli.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement** the backends and the command, reusing `check_env`, `check_run_as` and `resolve_tool` of
  `schedule/base.py`.

- [ ] **Step 4: Run the unit tests to verify they pass**
  Run: the command of Step 2.
  Expected: PASS. (The OS tests run in Task 17.)

### Task 10: `lakehouse run --preflight` and `lakehouse doctor` (local)

**Files:**
- Create: `src/lakehouse/ops/__init__.py`, `ops/preflight.py`, `ops/doctor.py`
- Modify: `src/lakehouse/cli.py` (`run --preflight`, `doctor [--json]`)
- Test: `tests/unit/test_preflight.py`, `tests/unit/test_doctor.py`

**Interfaces:**
- Consumes: Tasks 1, 6, 7, 8, 9; `catalog.publish.read_current`, `check_roots`, `check_encryption`;
  `sources.pining.token_from_env`.
- Produces: `preflight(env: Mapping[str, str]) -> PreflightReport` (no lease, no write); `CheckResult(id: str, proves:
  str, result: Literal["ok", "warn", "fail", "skip"], detail: str, fix: str | None)`; `DoctorContext(env, manifest,
  open_storage, schedule_backend, service_backend, clock, run_child)` (every outside call injectable); `run_local_checks(ctx:
  DoctorContext) -> list[CheckResult]`, with these ids in the order of §10.2 (`secrets.file` also warns when a service
  is installed and the file holds no `LAKEHOUSE_SESSION_SECRET`, §8): `install.code`, `install.venv`,
  `lake.roots`, `lake.catalog`, `secrets.file`, `pining.listing`, `schedule.task`, `service.web`,
  `schedule.preflight`, `lake.lease`, `runs.last`, `runs.failures`, `host.limits`, `account.operator`,
  `service.secrets_age`, `config.retired_keys`, `service.hold`.

- [ ] **Step 1: Write the failing tests:** `test_preflight_takes_no_lease_and_writes_nothing` (the lake's file list and
  hashes are unchanged); `test_preflight_names_a_missing_key`; and, for each of the 17 checks, one test with a fixture
  install that gives `ok` and one that gives `warn` or `fail` with its fix text
  (`test_<check id with underscores>_ok` and `..._fails_with_its_fix`). Also: `test_doctor_never_prints_a_secret`,
  `test_doctor_exits_1_when_a_check_fails`, `test_doctor_json_gives_one_object_per_check`,
  `test_preflight_child_runs_without_the_wrapper_and_returns_its_output`,
  `test_the_venv_check_runs_the_manifest_uv_with_a_minimal_path` (`PATH=/usr/bin:/bin:/usr/sbin:/sbin`), and
  `test_the_venv_check_fails_with_the_fix_when_uv_has_no_check_option`. `install.code` also names the commit whose
  `:v2` tree equals the deployed tree, when one exists (PA-2).

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_preflight.py tests/unit/test_doctor.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement** the preflight and the checks; check 9 runs `python -m lakehouse.cli run --preflight` with
  the installed task's environment, read from the installed definition, without the wrapper.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2.
  Expected: PASS.

### Task 11: `lakehouse status`

**Files:**
- Create: `src/lakehouse/ops/status.py`
- Modify: `src/lakehouse/cli.py` (`status [--json] [--runs N]`)
- Test: `tests/unit/test_status.py`

**Interfaces:**
- Consumes: Tasks 6 and 7; `services.runs.RunService.history`; `storage.lease.unended_run_states`; the Workflows
  service's card counts.
- Produces: `status_report(...) -> StatusReport` (runs with reasons and totals per kind, completeness per step and
  provider, the lease holder, the next scheduled run, the deployed build).

- [ ] **Step 1: Write the failing tests:** `test_status_merges_history_failures_skips_and_unended_with_totals`;
  `test_status_shows_a_deploy_on_the_lease_line_and_not_as_a_run`; `test_status_gives_completeness_per_step_and_provider`;
  `test_status_reads_the_lake_read_only`.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_status.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement** through the one catalog reader (v2 AGENTS.md rule on `CatalogReads`).

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2.
  Expected: PASS.

### Task 12: `lakehouse deploy` to a local install, and the switch

**Files:**
- Create: `src/lakehouse/deploy/__init__.py`, `deploy/hosts.py`, `deploy/archive.py`, `deploy/build.py`,
  `deploy/local.py`, `deploy/switch.py`; `deploy/hosts.example.toml`
- Modify: `src/lakehouse/cli.py` (`deploy <host> [--commit REV] [--rollback | --reactivate]`; the install-side
  `deploy-activate --release HASH [--rollback]`, hidden from `--help`). `--reactivate` runs the switch of §12.3 step 4
  again for the release that `current` names: the hold, the deploy lease, the link replaced by an equal link, the
  release, the re-execution. It re-runs an activation that a live run stopped, and it is how Task 20 proves the switch
  with the system-mode service running.
- Test: `tests/unit/test_deploy_hosts.py`, `tests/unit/test_deploy_archive.py`, `tests/unit/test_deploy_local.py`,
  `tests/unit/test_deploy_switch.py`

**Interfaces:**
- Consumes: Tasks 5, 7, 8, 9, 10.
- Produces:
  - `HostsFile`, `LocalHost(name, ssh: str, install_root: str, app_origin: str)` (`ssh = "local"` runs on this
    machine, for the install tier), `HfTarget(ops_space, job_space, lake_bucket, restricted_bucket, scheduled_job_id)`;
    `load_hosts(path: Path | None = None) -> HostsFile` (errors name `deploy/hosts.example.toml` and the missing key);
  - `archive_v2(rev: str, *, repo: Path) -> ArchivedTree(data: bytes, tree: str, commit: str | None, blobs:
    Mapping[str, str])` (PA-2);
  - `BuildStamp(stamp_version: Literal[1], commit: str | None, tree: str, root_tree: str | None, version: str,
    deployed_at, files_digest: str, previous: BuildRef | None, floor: bool, rollback_note: str | None)` (`floor` is true
    on a release that has no stamped release before it, spec §12.2); `BUILD_FILE: Final = "BUILD.json"`;
  - `resolve_build_rev(ref: BuildRef, *, repo: Path) -> str` (PA-2): the commit when the stamp names one; else a commit
    on any local ref whose `:v2` tree equals `ref.tree`; else the root tree when its object exists; else an error that
    names the tree and says that no ref reaches it;
  - `RELEASES_KEPT: Final = 3`;
  - `activate(install_root: Path, release: str, *, rollback: bool, storage: Storage, holder: str) -> ActivateResult`.

- [ ] **Step 1: Write the failing tests:**
  - `test_missing_hosts_file_or_entry_names_the_example_and_the_key`.
  - `test_archive_uses_the_pathspec_form_and_gives_lf_bytes` (a repo with `core.autocrlf=true`);
    `test_archive_accepts_a_tree` (PA-2).
  - `test_a_hash_mismatch_stops_the_deploy`.
  - `test_a_release_without_its_stamp_is_built_again` (Review Focus 1).
  - `test_the_stamp_is_written_last` (after `uv sync`).
  - `test_the_switch_holds_takes_the_deploy_lease_switches_releases_and_unholds_in_order`.
  - `test_a_live_run_stops_the_switch_and_the_web_process_starts_on_the_old_release`.
  - `test_a_scheduled_run_during_the_switch_is_skipped_with_the_deploy_named` (`kit` lake).
  - `test_rollback_switches_to_the_previous_release`; `test_rollback_without_an_earlier_release_says_so`.
  - `test_retention_keeps_current_previous_and_every_release_in_use`.
  - `test_the_deploy_runs_doctor_and_names_rollback_when_it_fails`.
  - `test_reactivate_reruns_the_switch_with_a_running_service` (the hold, the deploy lease and the re-execution are each
    recorded, in that order).
  - `test_rollback_finds_a_tree_recorded_build_by_its_commit` and
    `test_rollback_stops_when_no_ref_or_object_reaches_the_recorded_tree`.
  - `test_the_first_stamped_release_is_the_floor`.
  - `test_the_install_side_runs_the_manifest_uv_with_a_minimal_path`.
  - `test_the_release_folder_holds_the_v2_tree_at_its_top` (`releases/<hash>/pyproject.toml` exists; no
    `releases/<hash>/v2/`).

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_deploy_hosts.py tests/unit/test_deploy_archive.py tests/unit/test_deploy_local.py tests/unit/test_deploy_switch.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement.** The workstation side sends the archive with the system `ssh` and argument lists; the
  install side unpacks it with the `v2/` prefix stripped into `releases/<hash>/` (so the release folder holds the `v2`
  tree at its top, as in Task 0), and hashes with the manifest's `git` against `git ls-tree -r <rev>:v2` (paths relative
  to the release folder; `git hash-object --no-filters --stdin-paths`, so no release venv is
  needed for the check), runs the manifest's `uv` (`uv sync --locked`) with the manifest's environment, writes the
  stamp last, then runs the new release's `python -m lakehouse.cli deploy-activate`. The workstation reads the
  install's manifest over SSH first; no install-side step relies on the SSH session's PATH.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2.
  Expected: PASS.

### Task 13: The HF code deploy and `doctor --hf`

**Files:**
- Create: `src/lakehouse/deploy/hf.py`, `src/lakehouse/ops/doctor_hf.py`
- Modify: `src/lakehouse/cli.py` (`deploy hf-space|hf-job --confirm SPACE [--commit REV] [--rollback]`,
  `doctor --hf`), `pyproject.toml` (import-linter ignores `lakehouse.deploy.hf -> huggingface_hub` and
  `lakehouse.ops.doctor_hf -> huggingface_hub`)
- Test: `tests/unit/test_deploy_hf.py`, `tests/unit/test_doctor_hf.py`, `tests/unit/test_deploy_token_confinement.py`

**Interfaces:**
- Consumes: Tasks 1, 12 (`archive_v2`, `BuildStamp`, `HfTarget`); `schedule.hf_jobs.HfJobsSchedule` (the jobs seam,
  `LAKEHOUSE_HF_JOBS_TOKEN`); `storage` HF reads with `HF_TOKEN`.
- Produces: `deploy_space(target: HfTarget, kind: Literal["ops", "job"], *, rev: str, confirm: str, token: SecretStr,
  rollback: bool, api: HfApiLike) -> HfDeployResult`; `JOB_IMAGE_READY: Final = "no lake root configured"`;
  `run_hf_checks(...) -> list[CheckResult]` (§10.3, 6 checks).

- [ ] **Step 1: Write the failing tests** (a fake API that records every call and its `token`):
  - `test_a_wrong_or_missing_confirm_is_refused`.
  - `test_the_ops_stage_and_the_job_stage_hold_the_files_of_deploy_md`.
  - `test_every_space_call_passes_the_deploy_token`: an `HF_TOKEN` with another value in the env is never used.
  - `test_hf_job_refuses_while_a_job_runs`.
  - `test_hf_job_suspends_uploads_polls_after_the_upload_and_resumes`.
  - `test_hf_job_accepts_only_the_runtime_error_of_a_built_image`: `RUNTIME_ERROR` with `JOB_IMAGE_READY` → ok;
    `BUILD_ERROR`, `CONFIG_ERROR` or a traceback → fail, the job stays suspended, the result says so.
  - `test_the_restore_point_is_recorded_before_the_job_upload`.
  - `test_rollback_deploys_previous_and_stops_when_previous_is_empty`.
  - `test_only_the_deploy_module_reads_the_deploy_token` (as `test_jobs_token_confinement.py` does).
  - `test_doctor_hf_checks_ok_fail_and_skip_with_the_token_name`.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_deploy_hf.py tests/unit/test_doctor_hf.py tests/unit/test_deploy_token_confinement.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement** to `deploy.md` "Hugging Face Space" and "Job image and scheduled job"; `previous` comes
  from the Space's current `BUILD.json`.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: the command of Step 2 and `uv run lint-imports`.
  Expected: PASS.

### Task 14: TODO V2-3: the dead setting and `config prune`

**Files:**
- Modify: `src/lakehouse/config/model.py:182-200` (remove `check_every_frames` and its docstring text),
  `src/lakehouse/compute/control.py:46,81,92` (remove `check_every`), `src/lakehouse/config/store.py:135-` (the retired
  keys; `prune`), `src/lakehouse/cli.py` (`config prune`), `tests/support/driverkit.py`,
  `tests/unit/test_config_model.py`, `tests/unit/test_compute_control.py`, `tests/unit/test_tracking_steps.py`,
  `tests/unit/test_compute_write_loop.py`, `docs/ops/deploy.md:377`, `docs/adrs/ADR-017-tracking-compute-scale.md`
- Test: `tests/unit/test_config_retired_keys.py`

**Interfaces:**
- Produces: `RETIRED_KEYS: Final[Mapping[str, str]] = {"compute.check_every_frames": "removed 2026-12 (TODO V2-3)"}`;
  `ConfigStore.load()` drops a retired key and logs one warning that names it; `ConfigStore.prune(*, operator: str) ->
  int` (the new version; no change when nothing is retired).

- [ ] **Step 1: Write the failing tests:** `test_a_config_with_a_retired_key_loads_and_warns`;
  `test_prune_saves_without_the_retired_key`; `test_prune_without_a_retired_key_changes_nothing`;
  `test_compute_control_has_no_check_every`; `test_the_settings_model_has_no_check_every_frames`.

- [ ] **Step 2: Run the tests to verify they fail**
  Run: `uv run pytest tests/unit/test_config_retired_keys.py -q`
  Expected: FAIL.

- [ ] **Step 3: Implement**, update the four test files and `driverkit.py`, remove the row of `deploy.md:377`, add the
  rollback order (any order is safe, §13.3), and amend ADR-017 where it names the setting.

- [ ] **Step 4: Run the tests to verify they pass**
  Run: `uv run pytest tests/unit/test_config_retired_keys.py tests/unit/test_config_model.py tests/unit/test_compute_control.py tests/unit/test_tracking_steps.py tests/unit/test_compute_write_loop.py -q`
  Expected: PASS.

### Task 15: Documents, ADR-021, the version and TODO.md

**Files:**
- Modify: `docs/ops/deploy.md` (the command path for the Mac and laptops; `:163`; `:624-636`; the five lines with the
  Mac's address get placeholders; the HF sections name `deploy hf-space`, `deploy hf-job` and the deploy token; the
  launch procedure of the live HF tiers, which today lives only in Claude memory, §13.4),
  `docs/ops/troubleshooting.md` (one entry per check id; the restart after a change of a secret), `README.md` (a fresh
  clone's install path, ending with `doctor`), `AGENTS.md` (the three rules of §13.2),
  `docs/adrs/ADR-012-observability-object.md` (the error fields and the failure record), `tests/unit/test_socket.py:22-23`
  (`192.0.2.10`), `pyproject.toml` (`version = "0.3.0"`), `uv.lock` (`uv lock`), the root `TODO.md` (the V2-3 row goes)
- Create: `docs/adrs/ADR-021-local-install-operations.md`
- Test: `tests/unit/test_docs_install.py`

- [ ] **Step 1: Write the failing tests:** `test_no_lan_address_outside_the_dated_plans` (no `192.168.` under
  `v2/docs` except `v2/docs/plans/`, and none under `v2/tests` or `v2/README.md`); `test_troubleshooting_has_an_entry_per_check_id`
  (ids from `ops.doctor`); `test_adr_021_exists_and_names_the_mechanisms`.
- [ ] **Step 2: Run them to verify they fail.** Run: `uv run pytest tests/unit/test_docs_install.py -q`. Expected: FAIL.
- [ ] **Step 3: Write the documents** in STE. ADR-021 records the reasons of spec §13.2.
- [ ] **Step 4: Run them to verify they pass, and check the lock.** Run: the command of Step 2 and `uv lock --check`.
  Expected: PASS; the lock is current.

### Task 16: The install tier

**Files:**
- Create: `tests/install/conftest.py`, `tests/install/test_install_live.py`

- [ ] **Step 1: Write the tests** (marker `install`; they fail when no manifest is found):
  `test_doctor_is_clean_on_this_install`; `test_preflight_with_the_task_environment_passes`;
  `test_a_button_style_run_and_a_forced_failure_on_a_throwaway_lake` (a throwaway lake with its own config folder; a
  run under the wrapper ends ok; a run without its key leaves a failure record that `status` shows and the next run
  folds); `test_deploy_rollback_round_trip_on_a_throwaway_root` (a hosts entry with `ssh = "local"`; two releases from
  the cycle's tree, one with a marker file; deploy, rollback, deploy; `doctor` clean after each).
- [ ] **Step 2: Verify that they are collected and excluded by default.**
  Run: `uv run pytest tests/install --collect-only -q` and `uv run pytest -m "not live and not hf and not bench and not install" --collect-only -q tests/install`
  Expected: 4 collected; 0 selected.
- [ ] **Step 3: Run them on the Mac in Task 20.**

### Task 17: The gates

- [ ] **Step 1: The static gates on the AI-PC.** Run: `uv run ruff check . && uv run ruff format --check . && uv run
  pyright && uv run lint-imports`. Expected: clean.
- [ ] **Step 2: Send the staged tree to the Mac test folder.** `git write-tree`; `git archive <tree> -- v2` into
  `/Volumes/Development/lakehouse/tier/` (a test folder, never the install's code); check every blob hash.
- [ ] **Step 3: The full default tier on the Mac.** Run there: `uv sync --locked && uv run pytest -m "not live and not
  hf and not bench and not install" -q`. Expected: all pass (the plain suite no longer needs an `unset`).
- [ ] **Step 4: The macOS OS tests on the Mac, with the owner's go.** Run: `LAKEHOUSE_OS_TESTS=1 uv run pytest -m
  macos tests/os -q`. Expected: all pass, no test label left in `launchctl list`.
- [ ] **Step 5: The Windows OS tests on the AI-PC, with the owner's go.** Run: `LAKEHOUSE_OS_TESTS=1 uv run pytest -m
  windows tests/os -q`. Expected: all pass; the Task Scheduler restart of §8 is proved. If it is not proved, stop and
  ask the owner (spec §8).

### Task 18: The A/B implementation review

- [ ] **Step 1:** write the review package (the staged diff against `c8dc3db2`, this plan, the spec, the ledger's
  rulings) and send it to reviewers A and B (`/review-impl`, reports `D:\Development\_reviews\2026-12-01-v2-local-install-impl-{A,B}.md`).
- [ ] **Step 2:** wait for both reports; take any disagreement between them to the owner.
- [ ] **Step 3:** fix each finding test-first (each fix: a test that fails, the fix, the task's tests and the static
  gates), and send delta rounds until both approve.

### Task 19: The HF tier: the failure-record test (owner's go)

- [ ] **Step 1: Write** `tests/hf/test_run_hf_live.py::test_a_run_that_fails_before_its_catalog_leaves_a_failure_record`
  (marker `hf_job`, declares its secrets; a run against the test buckets with a deliberately wrong encryption setting
  fails before the catalog and leaves a record in `lake-test`).
- [ ] **Step 2: With the owner's go,** deploy the staged tree to the test job image and launch the `hf_job` tier as
  `reference_v2_live_hf_tier_launch` describes (the procedure moves into `deploy.md` in Task 15). Expected: the tier
  passes in full, the new test included.

### Task 20: The Mac: migration and acceptance (spec §14.1, §14.2)

- [ ] **Step 1 (owner):** create the Mac's credentials file from the secret lines of `env.sh`, `chmod 600`, and delete
  those lines from `env.sh`.
- [ ] **Step 2 (owner):** convert `D:\Development\lakehouse.env` into the workstation's credentials file (§14.1 step 2),
  with `LAKEHOUSE_HF_DEPLOY_TOKEN`.
- [ ] **Step 3 (session, owner's go):** write the hosts file and the Mac's install manifest (`init` on the existing lake,
  with `--tool uv=<the path of Task 0> --tool git=/usr/bin/git`, because the SSH session has the minimal PATH).
- [ ] **Step 4 (session, owner's go):** `lakehouse deploy mac-mini --commit <staged tree>` (PA-2). Expected: `doctor`
  runs; the schedule and service checks fail until Step 5, with the commands. The old `v2/` folder stays until the
  owner approves its removal (§14.1).
- [ ] **Step 5 (owner):** run the printed `sudo` commands for the schedule and the service.
- [ ] **Step 6 (session, owner's go):** `lakehouse config prune` on the Mac lake.
- [ ] **Step 7:** `lakehouse doctor` on the Mac. Expected: no failed check.
- [ ] **Step 8 (acceptance):** a Run-button run ends ok and shows on the Runs page; the nightly at 03:00 ends ok (or ok
  with deferred matches, §14.3), and the Settings page shows "Last result: ok"; `kill -9` of the web process and of
  the wrapper: both restart, no orphan, the operator stays signed in; `lakehouse service restart` without `sudo`;
  `lakehouse deploy mac-mini --reactivate` (owner's go) with the system-mode service running, without `sudo`: the ledger
  records the hold, the deploy lease, the link switch and the re-execution, and `doctor` is clean after it (§14.2); the
  install tier of Task 16 passes on the Mac.
- [ ] **Step 9 (owner's go): one reboot** (Review Focus 2). Expected: `doctor` clean within 5 minutes of the boot.

### Task 21: HF acceptance (owner's yes at that time)

- [ ] **Step 1:** `lakehouse deploy hf-space --confirm <ops space>` and `lakehouse deploy hf-job --confirm <job
  space>` of the staged tree. Expected: each ends with its accepted state; `doctor --hf` runs.
- [ ] **Step 2:** `lakehouse config prune` on the HF lake (owner's go). Expected: `doctor --hf` clean.
- [ ] If the owner declines, the ledger records that the HF deploy commands are proved by their tests only (§14.2).

### Task 22: The final review, the cycle commit, the push, the pull request, the merge

- [ ] **Step 0:** a code change that Tasks 19 to 21 caused goes back to a delta round of the A/B implementation review
  (Task 18) before this task starts.
- [ ] **Step 1:** run the `final-review` skill on the staged tree; then the TODO.md summary line of the cycle.
- [ ] **Step 2:** show the owner the commit's file list and diff summary, and ask for the commit. Commit only on the
  owner's yes. The message ends with the attribution line of the session.
- [ ] **Step 3 (PA-2):** prove that `<commit>:v2` equals each deployed `v2` tree: the Mac's (`lakehouse status --json`,
  the build) and the two HF Spaces' (`doctor --hf`). Where one differs (Step 1 or a CI fix changed `v2/` after the
  deploys), redeploy that target with the owner's go. Repeat this step after any amended commit.
- [ ] **Step 4:** the push, the pull request and, after CI (all three OS tiers, PA-3) is green, the merge: each on its
  own owner yes. A CI failure is fixed in the same cycle commit: the amended commit needs the owner's yes, and its
  force-push needs a separate yes; then Step 3 runs again.

### Task 23: launchd's native capture on the internal disk (owner decision O15, after the merge of PR #676)

Task 20 Step 5 put both LaunchDaemons in place, but launchd never started the web service: macOS denied launchd's
spawn helper the native file on `Development` (spec §5, §15 O15). One branch `fix/v2-launchd-native-log` from `main`,
one commit, each gate on the owner's yes.

**Files:**
- Modify: `src/lakehouse/schedule/base.py` (the location rule `native_log_file`, `account_home`), `schedule/launchd.py`
  and `service/launchd.py` (the backends find the file at render time, make its folder before launchd loads the job,
  and read the exit code's number), `service/base.py` (the backend names its native file; `service_native_log` goes),
  `service/systemd.py`, `service/windows.py`, `install/taskenv.py` (`ScheduleSetup.native_log` becomes a switch),
  `cli.py`, `wiring.py`, `ops/doctor.py` (checks 7 and 8 name a launchd start that failed with 78).
- Test: `tests/unit/test_schedule_render.py` (the location rule, the folder, `account_home`, no staging as root, the
  exit code's number), `test_service_render.py`, `test_doctor.py`, and `tests/os/test_service_macos.py` (the
  product's location, on `Development`).
- Docs: spec §5, §10.2, §15, §16; ADR-021; `deploy.md` (step 4: the SSH login for the printed commands, the native
  log's folder); `troubleshooting.md`; `TODO.md`; the `v2` version 0.3.1 with `uv lock`.

**Interfaces:**
- `native_log_file(label: str, *, home: Path) -> Path` in `schedule/base.py`: `home/Library/Logs/lakehouse/<label>.native.log`.
- `account_home(user: str) -> Path` in `schedule/base.py`: the account's home folder from the user database; an
  unknown account is a `ValueError`.
- `LaunchdBackend` and `LaunchdService` take `native_log: bool` and `home_of: Callable[[str], Path] = account_home`, and
  give `native_log_path(*, system: bool, run_as: str | None) -> Path | None`: the run-as account's home in system mode,
  the backend's `home` in user mode. `ServiceBackend.native_log_path` is `None` for systemd and Windows.

- [ ] **Step 1: RED on the Mac.** Run `tests/os/test_service_macos.py` of `main` from the tier tree on `Development`
  (no O7 copy). Expected: FAIL; launchd shows `last exit code = 78: EX_CONFIG` and the native file never appears.
- [ ] **Step 2: Write the failing unit tests.** The plist's `StandardOutPath` is `<home>/Library/Logs/lakehouse/
  <label>.native.log` for each mode (the run-as account's home in system mode); `install` and `stage_system` make the
  folder before `launchctl bootstrap`, and a folder that the install cannot make stops with the account's name; the
  status reads `78` from `last exit code = 78: EX_CONFIG`; `last_result_text` gives `failed (exit 78)`; `doctor`
  checks 7 and 8 fail on 78 with `/usr/bin/log show` and the label in the fix. Expected: each fails. After the A/B
  review (A27 to A29): `account_home` gives a known account's home from the user database and refuses an unknown one
  (a guessed `/Users/<name>` fails it); an exit 78 under Task Scheduler or systemd is an ordinary failure; the
  staging refuses to make the native log's folder as root.
- [ ] **Step 3: Implement** to the interfaces above. Expected: the unit tests pass; ruff, format and pyright for
  Windows, Linux and Darwin are clean.
- [ ] **Step 4: GREEN on the Mac.** The OS tests from `Development` with the product's location, then the full Mac tier.
  Expected: all pass; the test's native file is in `~/Library/Logs/lakehouse/` and the test removes it.
- [ ] **Step 5:** the docs above, the version and `TODO.md`; the A/B implementation review of the branch.
- [ ] **Step 6 (owner's yes, each):** the commit, the push, the pull request, the merge after green CI; then
  `deploy mac-mini` (and the HF targets, if the owner says so) and the re-stage of both LaunchDaemons.
- [ ] **Step 7 (owner):** the printed `sudo` commands: log in with `ssh karsten@192.168.68.59` and paste them at the
  Mac's prompt (an `ssh host '<command>'` line loses its inner quotes in Windows PowerShell 5.1).
- [ ] **Step 8:** Task 20 Steps 7 to 9 (`doctor`, the acceptance, one reboot), and the native files belong to `karsten`.

### Task 24: The install tier passes the manifest's tools to `init` (after the merge of PR #688)

Task 20 Step 8 ran the install tier on the Mac: `test_a_button_style_run_and_a_forced_failure_on_a_throwaway_lake`
failed at its `init`, which has no `--tool`, because the tier's minimal PATH has no `uv` (owner decision O13). With the
`uv` folder on PATH the same test passed in full, so the install is sound and the test is wrong. One branch
`fix/v2-install-tier-tools` from `main`, one commit, each gate on the owner's yes.

**Files:**
- Modify: `tests/install/test_install_live.py` (one helper runs `init` for both throwaway tests, with `--tool uv=` and
  `--tool git=` from the install manifest).
- Docs: `TODO.md` (the cycle summary). The `v2` version stays 0.3.1: no product code changes.

**Interfaces:**
- `_init(install: Install, env: Mapping[str, str], *args: str) -> subprocess.CompletedProcess[str]` in
  `tests/install/test_install_live.py`: `lakehouse init <args>` by the release's interpreter, with the manifest's `uv`
  and `git`.

- [ ] **Step 1: RED on the Mac (done in Task 20 Step 8).** The install tier of `main` (`95ecc4de`) from the tier tree,
  in the minimal environment (`env -i`, no `uv` on PATH): 3 passed, 1 failed with "init cannot find uv on this PATH".
- [ ] **Step 2: The fix.** Both throwaway tests run `init` through `_init`. Expected: ruff, format and pyright are
  clean; `uv run pytest tests/install --collect-only -q` collects 4, and the default tier selects none of them.
- [ ] **Step 3: GREEN on the Mac.** The full install tier of the staged tree from the tier folder, in the environment of
  Step 1. Expected: 4 passed.
- [ ] **Step 4:** `TODO.md`; the A/B implementation review of the branch.
- [ ] **Step 5 (owner's yes, each):** the commit, the push, the pull request, the merge after green CI (and
  `deploy mac-mini`, if the owner says so).

### Task 25: `-P`, the install root as the working folder, and no dbt tracking (owner decisions O16 and O17)

After the merge of PR #689, the nightly of 2026-12-05 stopped where its dbt build starts and waited on a macOS privacy
dialog (Task 20 Step 8; the ledger has the evidence). launchd starts a job in `/`, and `python -m` puts the working
folder first on `sys.path`. dbt's plugin scan (`pkgutil.iter_modules()`, `dbt/plugins/manager.py:138`) lists each
folder there. On macOS `/home` is an autofs mount, so macOS asked for access to a network volume, and nobody answered
at 03:00. The tests run over SSH; none starts a run in `/` under launchd with a desktop session. A Task Scheduler task
without a working folder starts in `C:\Windows\System32`, with the same `sys.path` rule. dbt's anonymous usage
tracking is on in every run (dbt wrote its `.user.yml`). On 2026-12-05 the owner chose "Leave it blocked" for that
nightly, "Plan Task 25 now (Recommended)", and "Yes, turn it off (Recommended)" for the tracking. One branch
`fix/v2-safe-path` from `main`, one commit, each gate on the owner's yes.

**Files:**
- Modify: `src/lakehouse/wrapper/release.py` (`SAFE_PATH`); `install/taskenv.py` (`SCHEDULE_CHILD`, `BUTTON_CHILD`,
  `task_command` and `default_button_command` carry `-P`; `ScheduleSetup.working_dir`); `service/base.py` (`WEB_CHILD`,
  `service_for_host`); `schedule/base.py` (`default_command`, `backend_for_host`); `mask.py` (the re-exec keeps `-P`);
  `schedule/launchd.py` and `service/launchd.py` (`WorkingDirectory`); `schedule/windows.py` and `service/windows.py`
  (`<WorkingDirectory>`, `entry_arguments`, `task_keys`); `schedule/systemd.py` and `service/systemd.py`
  (`WorkingDirectory=`); `schedule/cron.py` (a comment: cron has no working folder, and `-P` keeps the home folder off
  `sys.path`); `ops/doctor.py` (the preflight child gets `-P`); `runs/dbt.py` (`_invoke`); `cli.py` and `wiring.py`
  (they pass the working folder; after the A/B review `cli.py` builds each OS manager in one helper); after the A/B
  review, `deploy/local.py` and `deploy/switch.py` (the deploy's own commands on the install, and the repair that a
  failed switch prints, start with `-P`; the owner chose "Yes, add -P to them (Recommended)" on 2026-12-05).
- Test: `tests/unit/test_wrapper_release.py`, `test_taskenv.py`, `test_schedule_render.py`, `test_service_render.py`,
  `test_schedule_drift.py`, `test_wrapper_hold.py`, `test_doctor.py`, a new `test_dbt_tracking.py`, and
  `tests/os/test_service_macos.py` (launchd starts the wrapper in the install root).
- Docs: spec §6.3, §7, §8, §10.4, §15 (O16, O17), §16; ADR-021; `troubleshooting.md` (a run whose log stops: find a
  privacy dialog with `log show`); `deploy.md` (the re-stage after this release); `TODO.md`; the `v2` version 0.3.2
  with `uv lock`.

**Interfaces:**
- `SAFE_PATH: Final = "-P"` in `wrapper/release.py`: Python's flag that keeps the working folder off `sys.path`. It
  comes right after the interpreter in each Python command of a task, the web service, a Run-button run, their
  children, the wrapper's re-exec and `doctor`'s preflight.
- `ScheduleSetup.working_dir: Path | None`: the install root with a manifest, `None` without one.
- `backend_for_host(..., working_dir: Path | None = None)` and `service_for_host(..., working_dir: Path | None = None)`
  give it to each backend. launchd writes `WorkingDirectory`, Task Scheduler `<WorkingDirectory>` after `<Arguments>`,
  and systemd `WorkingDirectory=`. `None` leaves the key out; cron has no such key.
- `entry_arguments(command, env)` in `schedule/windows.py` takes only `<python> -P -m lakehouse.cli ...` and
  `<python> -P -m lakehouse.mask ...`, and its action starts `-P -m lakehouse.schedule.windows`.
- `_invoke(args)` in `runs/dbt.py` gives each dbt invocation `--no-send-anonymous-usage-stats` (dbt-core 1.12.6: a
  global flag of each command, on by default).

- [ ] **Step 1: RED on the Mac (done in Task 20 Step 8).** The nightly of 2026-12-05 under the system LaunchDaemon:
  no log line after the resolve step at 08:00:52Z; the main thread in `os.listdir` → `open()` in 713 of 713 samples;
  tccd `AUTHREQ_PROMPTING` for `kTCCServiceSystemPolicyNetworkVolumes` with the run's `python3.12`, and no answer.
- [ ] **Step 2: Write the failing unit tests.** Each command builder puts `-P` after the interpreter, for the wrapper
  and for its child (`task_command` for the schedule, the service and the Run button; `default_button_command`;
  `default_command`). The plists have `WorkingDirectory` (the install root) and `-P` in `ProgramArguments`; the
  Windows XML has `<WorkingDirectory>` and arguments that start with `-P`; the systemd units have `WorkingDirectory=`;
  without a manifest, no key. `entry_arguments` refuses a command without `-P`. A changed working folder is drift on
  each backend. The wrapper's re-exec has `-P`. `doctor`'s preflight child has `-P` (it already runs in the install
  root). A module in the working folder runs by `python -m <name>` and does not run with `SAFE_PATH`.
  `parse_manifest` writes no `.user.yml` in its profiles folder, with `DBT_SEND_ANONYMOUS_USAGE_STATS` and
  `DO_NOT_TRACK` removed from the environment. Expected: each fails (the `SAFE_PATH` test at its import). After the
  A/B review (A-T25-01, A-T25-02, B-T25-01): `status`, `doctor` (the task and the service) and the web composition
  each build their OS manager with the install root, each test watched failing with that argument removed; systemd
  refuses a folder that ends in a backslash; each Python command of the deploy on the install, and the repair that a
  failed switch prints, start with `-P`.
- [ ] **Step 3: Implement** to the interfaces above. Expected: the unit tests pass; ruff, format and pyright for
  Windows, Linux and Darwin are clean.
- [ ] **Step 4: GREEN on the Mac.** The OS tests from `Development`, with a check that launchd starts the wrapper in
  the install root (`lsof -a -d cwd -p <pid>`), then the full Mac tier. Expected: all pass.
- [ ] **Step 5:** the docs above, the version and `TODO.md`; the A/B implementation review of the branch.
- [ ] **Step 6 (owner's yes, each):** the commit, the push, the pull request, the merge after green CI.
- [ ] **Step 7 (owner):** the blocked nightly of 2026-12-05 holds the lake's lease, so it ends first; the owner
  chooses how at that time. Then `deploy mac-mini` (the owner's yes; the HF targets only if the owner says so) and the
  re-stage of both LaunchDaemons: the printed `sudo` commands, pasted at the Mac's prompt after
  `ssh karsten@192.168.68.59`.
- [ ] **Step 8:** `doctor` shows no drift, and the install tier gives 4 passed. A scheduled run under launchd ends ok,
  and `log show` has no `AUTHREQ` of the run's `python3.12` for network volumes: the next 03:00 nightly, or
  `sudo launchctl kickstart system/lakehouse-v2-ingestion` if the owner wants it sooner. Then Task 20 Steps 8 and 9:
  Settings and `doctor` read "Last result: ok", one reboot, and the native files belong to `karsten`.

### Task 26: a launchd reload waits until launchd has removed the old job (owner decision O18)

At the Mac's re-stage of 2026-12-14 (Task 25 Step 7) the printed root steps stopped after the web service's
`bootout`: launchd's log has the bootout at 21:07:09.763, the bootstrap at 21:07:09.774 failing with "37: Operation
already in progress" (launchctl: "Bootstrap failed: 5: Input/output error"), and the removal of the service at
21:07:09.921. The web service stayed down until the owner ran the steps again. `launchctl bootout <domain>/<label>`
returns before launchd has removed the job. The user-mode installs use the path form `bootout <domain> <plist>`, which
on the Mac waited until the removal (2.3 s against 15 ms for a job that took 2 s to stop); they wait as well, so
neither form relies on that difference. The owner
chose "yes, fold it in" on 2026-12-14. One branch `fix/v2-launchd-reload` from `main`, one commit, each gate on the
owner's yes. The `doctor` check for a run past its time budget, planned on 2026-12-05 as Task 26, becomes Task 27.

**Files:**
- Create: `src/lakehouse/schedule/launchctl.py`.
- Modify: `schedule/launchd.py` and `service/launchd.py` (`stage_system`, the user-mode install, `sleep` and `clock`).
- Test: a new `tests/unit/test_launchd_reload.py`; a new `tests/os/test_launchd_reload_macos.py` and a reinstall of the
  running service in `tests/os/test_service_macos.py` (after the review of B, LR-1); `test_schedule_system_stage.py`, `test_service_render.py` (the
  printed steps); `test_schedule_render.py`, `test_schedule_drift.py` (their fakes: launchd holds a job from its
  `bootstrap` to its `bootout`).
- Docs: spec §7 and §15 (O18), §16; ADR-021; `deploy.md`; `troubleshooting.md`; `TODO.md`; the `v2` version 0.3.3
  with `uv lock`.

**Interfaces:**
- `UNLOAD_MARGIN_SECONDS: Final = 15` and `POLL_SECONDS: Final = 0.5` in `schedule/launchctl.py`.
- `reload_commands(label: str, plist: Path, *, stop_seconds: int, domain: str = "system", sudo: str = "sudo") ->
  tuple[str, str, str]`: `sudo launchctl bootout system/<label> || true`; `for i in $(seq 1 <stop_seconds + 15>); do
  launchctl print system/<label> >/dev/null 2>&1 || break; sleep 1; done`; `sudo launchctl bootstrap system <plist>`.
  `domain="gui/<uid>"` and `sudo=""` give the same lines for a LaunchAgent without privileges (the OS test). The schedule passes
  `STOP_GRACE_SECONDS`, the service `SERVICE_STOP_SECONDS` (each the job's `ExitTimeOut`).
- `wait_unloaded(loaded, *, stop_seconds, sleep, clock) -> None`: polls `loaded()` every `POLL_SECONDS` until it is
  false or `stop_seconds + UNLOAD_MARGIN_SECONDS` have passed; the caller's `bootstrap` then reports a job that
  launchd still holds.
- `LaunchdBackend(..., sleep=time.sleep, clock=time.monotonic)` and `LaunchdService(..., sleep=..., clock=...)`.

- [ ] **Step 1: RED.** The new tests: the printed steps, run in `sh` and in `zsh` with a stand-in `launchctl` that
  holds a booted-out job for three polls, end with a loaded job (calls `bootout`, four `print` with three `sleep`,
  `bootstrap`); with a job that never goes, `print` runs 75 times and the steps fail at `bootstrap`; each user-mode
  install waits two polls (1.0 s on the fake clock), does not wait on a first install, and raises launchd's
  `CalledProcessError` after 75 s when the job never goes. The two command-tuple tests expect the wait line.
  Expected: the import of `schedule.launchctl` fails; the tuple tests fail at index 3 and 2.
- [ ] **Step 2: Implement** to the interfaces. Expected: the unit tests pass; ruff, format and pyright for Windows,
  Linux and Darwin are clean.
- [ ] **Step 3: GREEN on the Mac.** The new tests in `sh` and `zsh`, the macOS OS tests, then the full Mac tier.
  Expected: all pass. After the review of B (LR-1): `test_launchd_reload_macos.py` runs the steps in the user domain
  against a job that takes 2 s to stop; its control, the steps without the wait line (as in afb9da44), fails with
  "Bootstrap failed: 5", and the steps with it load the new job in bash and in zsh. A reinstall of the running web
  service runs a new wrapper.
- [ ] **Step 4:** the docs above, the version and `TODO.md`; the A/B implementation review of the branch.
- [ ] **Step 5 (owner's yes, each):** the commit, the push, the pull request, the merge after green CI.
- [ ] **Step 6 (owner):** `deploy mac-mini` (the owner's yes) and the re-stage of both LaunchDaemons with the printed
  steps; they end without `Bootstrap failed`, launchd's log (`log show`) has each `bootstrap` after the removal of the
  old job, and `doctor` shows no drift.
  Owner decision O19 (2026-12-18): no paste. The deploy of `965f762b` ran; the three staged files were byte-identical
  to the installed ones, so the re-stage was not run. Task 28 Step 7 does this step's proof through the root helper.

### Task 28: a root helper loads each LaunchDaemon, and no root step needs the owner at the Mac (owner decision O19)

After the deploy of `965f762b` on 2026-12-18, `schedule install` and `service install` printed nine root steps for
the owner to paste, although the staged files were byte-identical to the installed ones. The owner rejected the paste
and any reliance on local access to the Mac, and chose "sudo helper (Recommended)". Spec §7 (O19), §10.2 check 18,
§16. One branch `feat/v2-root-helper` from `main` at `965f762b`, one commit, each gate on the owner's yes. Read-only
facts on the Mac (macOS 26.2, 2026-12-18): `plutil -convert xml1` puts each top-level key on a line with one tab and
each nested key with two or more; `/Library/PrivilegedHelperTools` is `root:wheel` `drwxr-xr-t` under `root:wheel`
`/Library`; `/private/etc/sudoers.d` exists (`root:wheel`, `0755`, empty); `/etc/sudoers` is readable by root only;
`sudo -n -l /bin/echo` exits 1 without a rule; `dscl`, `id`, `install`, `shasum`, `visudo` and `launchctl` are in
`/usr/bin`, `/usr/sbin` and `/bin`. Round 2 facts (as `karsten`, in `/private/tmp`, removed after): `plutil -convert
json` keeps booleans, integers and arrays and `plutil -convert xml1` turns that JSON back with the same types; `plutil
-lint` accepts a plist with two `UserName` keys and its JSON keeps the last one; a `date` value fails the JSON
conversion; `osascript -l JavaScript -` with arguments runs over SSH without a desktop, reads and writes files through
`Foundation`; `~/Library/Logs/lakehouse/lakehouse-v2-ingestion.native.log` was born 2026-12-05 03:00:02 (the first
launchd start of that daemon), uid 501, and the code makes only its folder. Round 3 facts (read-only):
`/private/var/db` is `root:wheel` `0755`; `karsten` is in neither `wheel` nor `daemon`; `/bin/sh` is bash 3.2;
`/usr/bin/head -c` is BSD `head`.

**Files:**
- Create: `deploy/macos/lakehouse-launchd` (the helper, POSIX `sh`, with its JavaScript check inside);
  `deploy/macos/root-helper-setup.sh` (the setup); `src/lakehouse/schedule/roothelper.py`.
- Modify: `schedule/launchd.py`, `service/launchd.py` (the system-mode apply and removal); `cli.py` (`schedule
  install`, `schedule uninstall`, `service install`, `service uninstall`: the JSON line; `deploy --root-setup`);
  `deploy/remote.py` (an interactive SSH run); `ui/pages/schedule.py` and its composition (the Settings page applies
  the schedule); `ops/doctor.py` (check 18); `.github/workflows/v2-ci.yml` (a `shellcheck -s sh` step on both
  scripts).
- Test: new `tests/unit/test_root_helper.py`; new `tests/os/test_root_helper_macos.py` (marker `macos`; it runs only
  where `sudo -n true` passes, which is the CI macOS runner, and skips elsewhere with that reason);
  `test_schedule_system_stage.py`, `test_service_render.py`, `test_doctor.py`, the deploy CLI tests, the Settings page
  tests.
- Docs: spec §7, §8, §10.2, §14.1, §15 (O19), §16, §17; ADR-021; `deploy.md` (step 4, step 7's count, a section
  "The root helper (macOS)"); `troubleshooting.md` (check 18, and `schedule.task` and `service.web` on macOS);
  `TODO.md`; the `v2` version 0.4.0 (a new install part, a new command option and a new `doctor` check) with `uv lock`.

**Interfaces:**
- `roothelper.py`: `HELPER_PATH: Final = Path("/Library/PrivilegedHelperTools/lakehouse-launchd")`, `SUDOERS_PATH:
  Final = Path("/etc/sudoers.d/lakehouse-launchd")`, `SETUP_RELPATH: Final = "deploy/macos/root-helper-setup.sh"`,
  `HELPER_SHA256: Final[str]` (the digest of `deploy/macos/lakehouse-launchd`; a unit test keeps it equal to the file
  and to the digest in the setup script), `setup_hint(host: str | None) -> str` (`lakehouse deploy <host>
  --root-setup`, run on the workstation; `<host>` when the install does not know its name).
- `HELPER_TMP: Final = Path("/private/var/db/lakehouse-launchd")`; `HELPER_CAP: Final = 1048576`.
- `HelperState = Literal["ok", "missing", "unsafe", "other-digest", "not-allowed", "setenv", "env-keep"]`; `class
  RootHelper(*, run=subprocess.run, sudo: str = "/usr/bin/sudo", path: Path = HELPER_PATH)` with `state(account: str) ->
  HelperState` (the file and folder checks of check 18, `HELPER_TMP` `root:wheel` `0700`, the digest, then `sudo -n -l
  <helper>`: allowed, no `SETENV`, `!env_keep` listed), `install(label: str, plist: bytes, cron: str | None) ->
  subprocess.CompletedProcess[str]` and `remove(label: str) -> CompletedProcess[str]` (each `sudo -n <helper> ...` as an
  argument list, the plist on standard input).
- `SystemApply` (frozen dataclass): `state: Literal["current", "applied", "stale"]`, `detail: str`, `setup: str | None`.
  `LaunchdBackend.apply_system(cron, *, env, run_as, helper: RootHelper) -> SystemApply` and
  `LaunchdService.apply_system(*, env, run_as, helper) -> SystemApply`: `current` when the drift check is `current` and
  `launchctl print system/<label>` exits 0 (no helper call); else `stale` with the reason when the rendered plist is
  above `HELPER_CAP` (no helper call); else, with the helper `ok`, `install` and `applied` (exit 0) or `stale` with
  launchd's error line (or the helper's exit-64 or exit-75 line); else `stale` with `setup`. `remove_system(helper) ->
  SystemApply` replaces `system_removal` on macOS.
- The JSON line of `schedule install` and `service install` on macOS system mode: `"root": "current" | "applied" |
  "stale"`, `"detail"`, and `"setup"` when the helper is not `ok`; no `"commands"` key. systemd and Windows keep
  `"staged"` and `"commands"`.
- `doctor` check 18 id `root.helper`: `skip` with the reason off macOS system mode; `ok`; else `fail` with
  `setup_hint(...)`.
- `lakehouse deploy <host> --root-setup [--commit <rev>]` (a local host whose manifest says macOS system mode): resolves
  the commit on the workstation (default `HEAD`, as `deploy`), never reads the host's `BUILD.json`, prints the commit,
  reads `v2/deploy/macos/root-helper-setup.sh` at that commit from the workstation's git (`git show <commit>:<path>`),
  computes its SHA-256, and runs through `SshRemote.interactive(argv) -> int` (`ssh -t <target> <one quoted command>`,
  the workstation's terminal on stdin, stdout and stderr) the command `/usr/bin/sudo /bin/sh -c '<make a root-only
  folder with mktemp -d; copy <install root>/current/<setup path> into it with /bin/cat; check the copy with
  /usr/bin/shasum -a 256 -c against the digest; run the copy with /bin/sh; remove the folder>'`; when the check fails,
  the message says that the host's release holds another setup script and to deploy that commit first. It refuses a host
  that is not local or not macOS system mode, a commit that the workstation's git does not hold, and a run without a
  terminal (stdin is not a TTY). It returns the remote exit code and prints the setup's JSON line.
- The helper (`lakehouse-launchd`): `install <label> [<cron text>]` (plist on standard input) and `remove <label>`; any
  other argument list exits 64. It sets `PATH=/usr/bin:/bin:/usr/sbin:/sbin` and `umask 077`, names each tool by its
  absolute path, and reads no environment variable except `SUDO_USER` and `SUDO_UID`. Its order: the caller checks
  (root, `SUDO_USER` not root, `SUDO_UID` = `id -u "$SUDO_USER"`); the label and cron checks; the check of `HELPER_TMP`
  (owner root, `0700`, not a symlink) and `mktemp -d "$HELPER_TMP/run.XXXXXX"`; `/usr/bin/head -c 1048577` of standard
  input into the folder (it reads to end of input) and a refusal above 1048576 bytes; `plutil -lint -s`; `plutil
  -convert json`; the JavaScript check (`/usr/bin/osascript -l JavaScript - <json in> <json out> <label> <SUDO_USER>
  <home> <groups>`, the program from a here-document in the helper), which applies spec §7's key and value table and
  writes the checked document; `plutil -convert xml1` of that document; the symlink check of the log folder and files;
  then `trap '' HUP INT TERM`, `launchctl bootout`, the wait (at most `ExitTimeOut` plus 15 s), a last `launchctl print
  system/<label>` that exits `75` with `launchd still holds <label> after <n> s; nothing changed` when it finds the job,
  `install -m 0644 -o root -g wheel` into `/Library/LaunchDaemons/`, the `.cron` file and `launchctl bootstrap system`;
  `remove` sets the same `trap ''` before its `bootout`, and the same last `print` comes before its deletes. The home
  comes from `dscl . -read /Users/<account> NFSHomeDirectory`, the groups from `id -Gn <account>`. Every child runs as
  `/usr/bin/env -i PATH=/usr/bin:/bin:/usr/sbin:/sbin HOME=/var/root TMPDIR=<its run folder> LANG=C <tool> ...`; the
  `mktemp -d` that makes the run folder runs with `TMPDIR=$HELPER_TMP`. Its first lines set and export `LC_ALL=C`; every
  pattern is an explicit character list, never a range; a `trap` on `EXIT` removes the run folder, and a `trap` on
  `HUP`, `INT` and `TERM` removes it and exits `129`, `130` or `143` (in `sh` a handler that does not exit lets the
  script go on).
- The setup script: refuses without root or without `SUDO_USER` (or with `SUDO_USER` root); stops with the reason when
  `/etc/sudoers` has no `#includedir` or `@includedir` line for `/private/etc/sudoers.d` (it never edits
  `/etc/sudoers`); makes `HELPER_TMP` (`root:wheel`, `0700`) or checks it; copies the helper from its own release
  (`$(dirname "$0")` is the root-only copy's folder, so the workstation's command passes the release folder as `$1`)
  into a root-only file, checks its SHA-256 against the digest in the script, installs it with `install -m 0755 -o root
  -g wheel`, writes the sudoers line `<SUDO_USER> ALL=(root) NOPASSWD: NOSETENV: <helper path>` and the line
  `Defaults!<helper path> !env_keep` to a root-only file, runs `visudo -cf` on it, installs it with mode `0440`, and
  prints `{"setup": "ok", "helper": "<path>", "sudoers": "<path>", "account": "<SUDO_USER>"}`. Run again, it replaces
  both.

- [ ] **Step 1: RED.** Unit tests with a fake `run` and fake files: `apply_system` is `current` with no helper call when
  the drift check and launchd agree; it calls `install` with the rendered plist bytes and the cron text when one key
  differs or launchd has no job; `stale` with `setup` and no `install` for each helper state other than `ok`; `stale`
  with launchd's line when the helper exits 5 and with the helper's line when it exits 64 or 75; `stale` with the reason
  and no helper call for a rendered plist above `HELPER_CAP` (the cron `0-24 0-9 * * 1-2`, 500 intervals, is below it);
  the CLI's JSON line for each state, and no `commands` on macOS; the Settings page applies a saved cron and shows
  `applied`, launchd's error, or the setup hint; `doctor` check 18 passes once and fails once for each broken condition
  (missing, wrong owner, a group- or other-writable file or folder, another digest, `sudo -n -l` refused, `SETENV`
  listed, `!env_keep` not listed, `HELPER_TMP` missing or open); `deploy --root-setup` builds the exact remote command
  from the digest of the setup script at the workstation's commit, prints the commit, reads no `BUILD.json`, and refuses
  a non-macOS or non-local host, a commit that git lacks, and no TTY; `HELPER_SHA256` equals the helper file's digest
  and the digest in the setup script; both scripts are LF-only and start with `#!/bin/sh`; the helper's text names no
  environment variable other than `SUDO_USER`, `SUDO_UID`, `PATH` (set, not read) and its own locals, and no subcommand
  other than `install` and `remove`, each tool call in it runs under `/usr/bin/env -i`, `LC_ALL=C` is set and exported
  before the first pattern, no pattern holds a range such as `a-z`, and each signal trap ends with its `exit`, and the
  `install` into `/Library/LaunchDaemons/` and each delete there come after the `trap ''`, the wait and a last
  `launchctl print` whose success exits `75` (a static scan). Expected: the import of `schedule.roothelper` fails; the
  changed CLI and page tests fail on the missing `root` key.
- [ ] **Step 2: Implement** to the interfaces, the helper and the setup script included. Expected: the unit tests pass;
  ruff, format, import-linter and pyright for Windows, Linux and Darwin are clean; `sh -n` passes on both scripts, and
  `shellcheck -s sh` passes on them (on the workstation through `uv run --with shellcheck-py`, and as the new CI step).
- [ ] **Step 3: the OS test, RED then GREEN in one CI run.** `test_root_helper_macos.py` on the CI macOS runner, which
  is thrown away after the job. Its fixture runs the shipped setup script with `sudo`, checks that the installed
  helper's digest is `HELPER_SHA256`, asserts that `sudo -n -l` lists the helper without `SETENV` and with its
  `!env_keep` default (check 18 relies on that listing; if sudo does not print it, the task stops and the plan amends
  check 18 before Step 4), and removes the helper, the sudoers file and every test LaunchDaemon at the end.
  - The premise (spec §7): a test LaunchDaemon that runs as the runner's account, with its log path a symlink to a
    root-owned target in a root-only folder, and another with its log folder a symlink to a root-only folder, start;
    each target stays uncreated and unwritten, and an existing target keeps its owner and bytes. If a target is
    written, the task stops here and the owner decides (spec §7).
  - The cases of spec §16, each run twice. The RED: a stand-in helper that the test writes into its own temporary
    folder (never a file of the release, never a switch of the shipped helper), which installs and loads its standard
    input without checks; each case whose plist launchd accepts loads its job (for `UserName` absent or root, the
    job's marker file belongs to root). The GREEN: the shipped helper, through the real sudoers line; each case exits
    64 with one line that names its check, `/Library/LaunchDaemons` is unchanged and `launchctl print` finds no job.
  - The good path through the shipped helper: install, reload with the O18 wait, the installed plist equal in keys
    and values to the input, and `remove`; a valid plist written in three writes with pauses installs whole; an input
    over 1 MiB written in several writes is refused with the size line.
  - The environment: a call through `sudo` with `TMPDIR` and `HOME` set to folders of the runner's account leaves
    them empty, and the helper's run folder is under `HELPER_TMP`; a call with `LC_ALL` and `LANG` set to
    `en_US.UTF-8` and an upper-case letter in the label is refused (exit 64, the label line).
  - The daemon context: a test LaunchDaemon that runs as the runner's account calls the shipped helper to install and
    remove another test job (as the web service does for the Settings page), and records exit 0 for both.
  Expected: the premise holds; each RED case loads; each GREEN case refuses; the good path, the environment and the
  daemon context pass; nothing is left, and `HELPER_TMP` is empty after each call, a refused one included; a helper
  that gets `TERM` while it reads its input exits `143` within 10 s after the test closes its input (`sh` runs a trap
  only after the foreground child returns), changes nothing and leaves `HELPER_TMP` empty; a helper that gets `TERM`
  during its O18 wait (a test job whose program ignores `TERM` for 5 s and has `ExitTimeOut` 10) exits 0 with the new
  plist installed and the job loaded; a helper that the test kills with `KILL` (as root) during that wait leaves the
  old plist and `.cron` unchanged and `launchctl print` finding no job; a reload whose old job has `ExitTimeOut` 60
  and ignores `TERM`, with a new plist whose `ExitTimeOut` is 1, exits `75` with its line after about 16 s and leaves
  the old plist and `.cron` unchanged (the test then waits until launchd has removed the old job and cleans up).
- [ ] **Step 4: GREEN on the Mac.** The full Mac tier (the new OS test skips there: no `sudo -n`). Expected: all pass.
- [ ] **Step 5:** the docs above, the version and `TODO.md`; the A/B implementation review of the branch.
- [ ] **Step 6 (owner's yes, each):** the commit, the push, the pull request, the merge after green CI; then `deploy
  mac-mini` (the owner's yes).
- [ ] **Step 7 (owner, once):** on the workstation, `uv run lakehouse deploy mac-mini --root-setup --commit <the merge
  commit>` from `v2/`, then the Mac password at the `sudo` prompt. It prints the setup's JSON line. This is the only
  owner step of the task.
- [ ] **Step 8 (session, with the owner's yes at that time for the two reloads):** on the Mac, `doctor` check 18 `ok`;
  `schedule install` and `service install` report `current` with no root step; the helper reloads the web service
  and the schedule from their installed files (`sudo -n <helper> install <label> [<the installed .cron text>] <
  /Library/LaunchDaemons/<label>.plist`), so no setting changes and nothing needs a restore; the web service is
  down for a few seconds; launchd's log (`log show`) has each `bootstrap` after the removal of the old job (this closes
  Task 26 Step 6); a plist with no `UserName` and one with `UserName` root are refused with exit 64 and nothing
  changed; a test LaunchDaemon `lakehouse-v2-test-helper` that runs as `karsten` calls the helper to install and
  remove `lakehouse-v2-test-probe` (the web service's context, `osascript` included), and the helper then removes
  the test daemon; `doctor` has no failed check. Expected: all hold; the ledger records each.

### Task 29: normal priority, the interrupted open, the backlog and the reason (owner decision O20)

The nightly took 3 h 40 min to 3 h 56 min on each of eight nights and ended `failed` on 2026-12-22. The evidence and the
owner's words are in spec §15 (O20). Spec §6.4, §6.5, §7, §10.2 check 11, §11 and §16. One branch
`feat/v2-nightly-speed-and-status` from `main` at `89a13b47`, one commit, each gate on the owner's yes. Review and CI
fixes stay uncommitted until the reviews close, and the merge is a squash merge. Task 27 (the doctor check for a stalled
run) stays open and comes after this task.

**Files:**
- Modify: `schedule/launchd.py` (`ProcessType`); a new `catalog/interrupted.py` (the test of the error, the waits and
  the repeat of one call); `catalog/working.py` (`attach`); `compute/base.py` (`run_per_match_group`, `run_compute`);
  `runs/run.py` (`_error` masks, `_dbt_build`); `runs/dbt.py` (`run_dbt` deletes the older `run_results.json`);
  `services/runs.py` (the reason, its kind, the count of repeats); `services/workflows.py` (`StepCompleteness.outdated`
  and its SQL); `ops/status.py` (the column, the heading, the masking); `ops/doctor.py` (`_runs_last`);
  `ui/pages/runs.py` (the words of a kind).
- Not changed: every module of `TRACKING_CODE_MODULES` and `SPADL_CODE_MODULES`; `deploy/macos/*` (so check 18 stays
  ok and no new root setup is needed); `schedule/systemd.py`, `schedule/windows.py`.
- Test: `test_schedule_render.py`, `test_schedule_drift.py`, a new `test_interrupted_open.py`, `test_run_steps.py`,
  `test_status.py`, `test_workflow_service.py`, `test_doctor.py`, `test_pages_runs.py`. The assertion
  `"boom" not in error.message` of `test_run_steps.py` changes: the text of the failed node is now in the message (spec
  §6.4). No document gives a reason for that assertion, and `run_results.json` holds the same text in the same root.
- Docs: `deploy.md`; `troubleshooting.md` (the interrupted open, `outdated`); ADR-021; `TODO.md`; the `v2` version 0.4.1
  with `uv lock`.

**Interfaces:**
- In `catalog/interrupted.py`, which `compute` and `runs` may both import and which `INFRA_MODULES` covers:
  - `INTERRUPTED: Final = "Interrupted system call"` and `INTERRUPTED_WAITS: Final = (1.0, 5.0)`;
  - `is_interrupted_open(exc: BaseException) -> bool`: `True` exactly for a `duckdb.IOException` whose text holds
    `INTERRUPTED`;
  - `repeat_interrupted[T](call: Callable[[], T], *, told: Callable[[int, str], None], sleep: Callable[[float], None] =
    time.sleep) -> T`: at most `1 + len(INTERRUPTED_WAITS)` calls. It calls `told(tries, text)` once, after the last try
    and only when there was a repeat. The error of the last try goes to the caller. `attach`, the visibility lookup and
    the step call use it.
- `run_per_match_group(..., sleep: Callable[[float], None] = time.sleep)` has its own loop over the tries of a visit,
  because it settles members between them: a new `Visit` for each try; the settled members are written, told and counted
  from their own try, and later tries do not touch them, an abandoned one too. Before each repeat, in this order and
  outside the `except` block: drop the results and the exception, `gc.collect()`, `sleep`, `control.should_stop()`.
  `on_written` runs after the visit span, as today. The warning is `error(kind="interrupted_open", severity="warning",
  message="<step>: match_key=<key>: <n> tries: <text>")`, once for a visit, after its last try.
- `run_compute` calls a step through `repeat_interrupted`. It gives the step `dataclasses.replace(control, stop=...)`,
  whose `stop` notes that the loop asked for a match. After that note an interrupted open goes on as a failure.
- `_dbt_build` has no loop: one `if` for the second build. `DBT_REPEAT_WAIT: Final = 5.0`. The run's `sleep` is an
  argument with the default `time.sleep`. The message is `dbt build failed: <text of the first failed node> (failed:
  <names>; see <run_results_key>)`. `DbtResult.run_results_key` is `None` for a build that wrote no results, and the
  message of such a build names no key.
- `REASON_LIMIT: Final = 1000` in `services/runs.py`, for the message without `(and <n> more)`.
- `RunSummary` gains `reason_kind: str | None` (set when the reason comes from `ops_errors`) and `interrupted: int` (its
  `interrupted_open` warnings). `reason` keeps its type and its meaning.
- `KIND_WORDS: Final[Mapping[str, str]]` in `ui/pages/runs.py` covers every kind that the source writes as a constant
  with severity `error`; a test takes these from the source and compares. A kind that is an exception's class name (a
  match that failed in the ingest) shows "an error".
- `StepCompleteness.outdated: int`, after `done`. `status --json` gains the key; `done` now counts current results only.

- [ ] **Step 1: RED.** The unit tests of spec §16 (O20), each seen failing for the expected reason: the plist test gives
  `Background`; the retry tests give one try and one `compute_failed`; the `outdated` tests fail on the missing field;
  the reason tests give `None`; the visibility test visits one match of four.
- [ ] **Step 2: Implement** to the interfaces. Expected: the unit tests pass; ruff, format, lint-imports and pyright for
  Windows, Linux and Darwin are clean. The script of spec §16 gives equal digests for every step at `89a13b47` and at
  the branch, and different ones for a scratch change of `compute/frames.py`.
- [ ] **Step 3: GREEN on the Mac.** The new tests and the macOS schedule OS tests, then the full Mac tier, while no run
  is live. Expected: all pass. Then the proof of `outdated` on a known backlog that is not zero: a script reads
  `ops_card_matches`, `ops_card_runs` and `ops_matches` of the Mac's lake read-only into an in-memory DuckDB, drops the
  rows of every run after `20261222T080011Z-d901983e`, and runs the new completeness query. The two card tables only
  grow. `ops_matches` changes, but the query takes only each match's provider and each provider's total from it. So
  the counts of done, `outdated`, deferred and failed are those before the run by hand at any later time; the total and
  "not computed" can be higher when new matches came. Expected over
  all providers, of 169 matches: 124 done, 44 `outdated` and 1 deferred for `pitch_control` and for `shape_graphs`; 168
  done, 0 `outdated` and 1 failed for `line_breaking`. A draft of the query gave these figures on the Mac's lake on
  2026-12-22 at 13:01Z.
- [ ] **Step 4:** the docs above, the version and `TODO.md`; the A/B implementation review of the branch.
- [ ] **Step 5 (owner's yes, each):** the commit, the push, the pull request, the squash merge after green CI; then
  `deploy mac-mini`.
- [ ] **Step 6 (session, with the owner's yes for the deploy):** on the Mac, `doctor` names `schedule.task` as `stale`
  with `ProcessType`; `lakehouse schedule install` reports `applied` through the helper with no owner step; `doctor`
  check 7 is ok. No run is live during the install.
- [ ] **Step 7 (session, read-only, in and after the next nightly):** `launchctl print system/lakehouse-v2-ingestion`
  gives `spawn type = daemon (3)` and the pid of the wrapper; `ps -o pid,ppid,pri,command` gives priority 20 for that
  pid and for its child, the run. The run ends ok, and `doctor` has no failed check. Two alarms (spec §16 O20): with no
  match to compute it ends within 15 min; with matches its median is at most 2.3 ms per frame. Expected: all hold; the
  ledger records each. The speed under launchd `Standard` was measured on the Mac on 2026-12-22, before the change (spec
  §15 O20: 1.76 ms per frame, 8.25 with `Background`), so this step does not wait for a new match. When a figure is not
  met, the session reports it and changes nothing; the owner chooses.

---

## Dispositions

### Round 1

Reports: `D:\Development\_reviews\2026-12-01-v2-local-install-plan-A.md` (REQUEST CHANGES: 4 SHOULD FIX, 5 CONSIDER;
PA-1 to PA-3 accepted) and `...-plan-B.md` (APPROVE WITH CHANGES: 2 SHOULD FIX, 5 CONSIDER; PA-1 sound, PA-3
imprecise). They overlap on four points and disagree on none.

| Finding | Answer |
|---|---|
| A-13 / B LI-P02 — no proof of the venv through `current` before Tasks 4 to 16 build on it | Task 0 proves it on the Mac in a scratch folder (six named checks) and stops and asks the owner when it fails. |
| A-14 — no deploy runs with the system-mode service in place | `deploy --reactivate` (Task 12) and Task 20 Step 8: the switch with the service running, without `sudo`, each part recorded. |
| A-15 / B LI-P01 — a tree-deployed build has no archivable rev, and nothing proves deployed = committed | PA-2 now records the root tree; `resolve_build_rev` finds the commit by its `:v2` tree first and stops when nothing reaches the tree; Task 22 Step 3 proves deployed = `<commit>:v2` after the commit and after any amend, or redeploys with the owner's go; tests named in Task 12. |
| A-16 / B C41 — the Mac's non-interactive PATH has no `uv`; the version check has no step | Task 0 Step 1 finds both tools and the version; the manifest's `tools` holds absolute paths; the deploy and `doctor` use them; tests with the minimal PATH (Tasks 8, 10, 12). |
| A C-23 — the stamp has no rollback floor | `BuildStamp.floor` (spec §12.2). |
| A C-24 — an amend after the push is a force-push | Task 22 Step 4: a separate yes. |
| A C-25 — do the Mac tier writes need a go | The Global Constraints: the plan's approval covers writes under `/Volumes/Development/lakehouse/tier/` only. |
| A C-26 / B C40 — CI runs the OS tests of all three OSes | PA-3 says so, with the stop-and-ask point of spec §8. |
| A C-27 — `_one_run` is at `run.py:1262` | Fixed in Task 6. |
| B C42 — Task 20 omits "Last result: ok" and the old `v2/` folder | Task 20 Steps 4 and 8. |
| B C43 — session-scoped fixtures run before the per-test fixture | `secret_for_session` in Task 3; `tests/hf/conftest.py:57` moves to it. |
| B C44 — a code fix found in Tasks 19 to 21 | Task 22 Step 0: a delta round of the implementation review first. |

### Round 2

Reports: `D:\Development\_reviews\2026-12-01-v2-local-install-plan-r2-A.md` (APPROVE: A-13 to A-16 resolved, 3 optional
notes) and `...-plan-r2-B.md` (APPROVE WITH CHANGES: LI-P01 and LI-P02 resolved, 1 new SHOULD FIX, 1 CONSIDER). They
agree: B's LI-P03 is A's C-30, and B's C45 is A's C-29.

| Finding | Answer |
|---|---|
| B LI-P03 / A C-30 — Task 0 sources `env.sh`, the secrets file | Task 0 Step 1 finds `uv` by a read-only search and `git` at `/usr/bin/git`, with no session process that sources `env.sh`; when the search does not find exactly one `uv`, the owner gives the path. |
| B C45 / A C-29 — how `init` over SSH gets the tool paths | `init --tool uv=<path> --tool git=<path>` (Task 8, with tests); Task 20 Step 3 passes Task 0's paths. |
| A C-28 — `git archive -- v2` unpacks to `releases/<x>/v2/` | Task 0 Step 2 and Task 12 strip the `v2/` prefix; a Task 12 test checks the release folder's top. |

### Task 28 (O19), round 1

Reports: `D:\Development\_reviews\2026-12-18-v2-root-helper-spec-plan-A.md` (REQUEST CHANGES: 1 BLOCKING, 3 SHOULD
FIX, 7 CONSIDER) and `...-spec-plan-B.md` (REQUEST CHANGES: 2 BLOCKING, 2 SHOULD FIX, 3 CONSIDER). They agree on the
substance: A's O19-PLAN-01 is B's T28-TEST-02 (a) and (b); A's O19-SPEC-02 is B's T28-SEC-01; A's O19-PLAN-03 is B's
T28-TEST-02 (d); A's O19-PLAN-04 is B's T28-TEST-04; A's O19-SPEC-08 is B's T28-SEC-03. They disagree on none.

| Finding | Answer |
|---|---|
| A O19-PLAN-01 / B T28-TEST-02 (a, b) — no case for a plist without `UserName`, an empty one, or another account; launchd runs a daemon without `UserName` as root | Spec §7: `UserName` and `GroupName` are required, `UserName` equal to `SUDO_USER`, absent or empty refused, with the reason. Spec §16 and Step 3: cases for no `UserName`, an empty one, root, another existing account, an array, and two keys with the last one root; the RED shows each load (as root where it applies). |
| B T28-TEST-02 (c) — one key case passes a denylist | Cases for an unknown key, `Sockets`, `MachServices`, a non-letter key and `KeepAlive.PathState`. |
| A O19-PLAN-03 / B T28-TEST-02 (d) — no case for the 64 KiB cap, `plutil -lint`, `..`, a non-letter key, a wrong type, an extra argument | One case each (spec §16, Step 3), plus `ExitTimeOut` 0 and a real number, a `date` value, `ProcessType` `Interactive`, no `GroupName`, a symlinked log folder, and `SUDO_USER` root. |
| A O19-SPEC-02 / B T28-SEC-01 — the argument rests on who opens the log files; a symlink can appear after the check | Spec §7 states the premise with its evidence (the native file born at the first launchd start of the daemon, uid 501; the code makes only the folder; the O15 `xpcproxy` deny). Step 3 proves it on the runner with a symlinked file and a symlinked folder to root-owned targets; a write stops the task for the owner. The helper also refuses a symlink at install time, as a second line only. |
| A O19-PLAN-04 / B T28-TEST-04 — the mechanism of the RED | Step 3: a stand-in helper that the test writes into its own temporary folder, in the same CI run (no extra push); the GREEN checks that the installed helper's digest is `HELPER_SHA256`. Step 1: a static scan proves that the shipped helper reads no other environment variable and has no other subcommand. |
| A O19-SPEC-08 / B T28-SEC-03 — the setup's trust root is in the account-writable release | `lakehouse deploy <host> --root-setup` on the workstation: it takes the setup script's digest from the workstation's git at the host's commit and has root check a root-only copy against it before it runs; the helper's digest is inside that script. The residuals that stay (an admin account; the owner runs a script as root) are named in §7 and ADR-021. |
| B T28-SEC-05 — `SUDO_USER` relies on `env_reset` | The sudoers line carries `NOSETENV`; the helper also checks `SUDO_UID` against `id -u "$SUDO_USER"`; check 18 fails when `sudo -n -l` lists `SETENV`. |
| B T28-OPS-06 — Step 8 changes production without a stated go or restore | Step 8 needs the owner's yes at that time; it reloads both daemons from their installed files, so no setting changes and nothing needs a restore. |
| B T28-SPEC-07 — `current` does not prove what launchd loaded | Spec §7 states the limit and why it holds: only root writes `/Library/LaunchDaemons`, and the helper always reloads after it writes. |
| A O19-SPEC-05 — how values are read; the installed file is the checked file; a duplicate key | The helper parses the plist (`plutil` to JSON, a JavaScript check) and installs a new plist written from the checked values only. On the Mac, `plutil -lint` accepts two `UserName` keys and its JSON keeps the last; a case covers it. |
| A O19-SPEC-06 — the line-regex key scan | Gone: the JSON is parsed. |
| A O19-SPEC-07 — nested keys (`KeepAlive.PathState`) and `ProcessType` | Spec §7's table checks nested values: `KeepAlive` exactly `{SuccessfulExit = false}`, `SoftResourceLimits` exactly `{NumberOfFiles}`, `StartCalendarInterval` entries, `ProcessType` `Background` or `Standard`. |
| A O19-PLAN-09 — `shellcheck` only "when present" | A required `shellcheck -s sh` step in `v2-ci.yml`; on the workstation through `uv run --with shellcheck-py`. |
| A O19-SPEC-10 — "Drift is visible" still names commands on macOS | Amended: on macOS `doctor` names `schedule install` or `service install`, or the setup command. |
| A O19-SPEC-11 — the web service calls the helper | Named in §7 ("The root helper" and the security bullet). |

### Task 28 (O19), round 2

Reports: `D:\Development\_reviews\2026-12-18-v2-root-helper-spec-plan-r2-A.md` (REQUEST CHANGES: every round-1
finding resolved, no regression; 2 new SHOULD FIX, 1 CONSIDER, 1 outside-the-round note) and `...-r2-B.md` (REQUEST
CHANGES, wording only: all 7 round-1 findings resolved; 1 SHOULD FIX, 2 CONSIDER). They agree: A's O19-SPEC-14 is B's
T28-SEC-08 and T28-SEC-09. They disagree on none.

| Finding | Answer |
|---|---|
| A O19-PLAN-12 — `dd bs=65537 count=1` does one read on a pipe; split input is cut, large input passes the size check | The helper reads with `/usr/bin/head -c 1048577`, which reads to end of input. Step 3: a valid plist in three writes with pauses installs whole; an input over the cap in several writes is refused with the size line. |
| A outside the round — the 64 KiB cap is below the renderer (`0-24 0-9 * * 1-2`: 500 intervals, 77,041 bytes) | The cap is 1 MiB (`HELPER_CAP`). `apply_system` refuses a rendered plist above it with the reason before any helper call (unit test). |
| A O19-SPEC-13 — root children inherit sudo's kept variables; a kept `TMPDIR` puts the root-only folder under the account | The sudoers file holds `Defaults!<helper> !env_keep`; the helper runs each child under `/usr/bin/env -i` with `PATH`, `HOME=/var/root`, its own `TMPDIR` and `LANG=C`; its run folders live under `/private/var/db/lakehouse-launchd` (`root:wheel`, `0700`, made by the setup, checked before each use). Step 1 scans the helper for the `env -i` form; Step 3 calls it with `TMPDIR` and `HOME` set to the account's folders; check 18 checks the default and the folder. |
| B T28-SEC-08 / A O19-SPEC-14 — `ssh -t` runs through the account's login shell (`~/.zshenv`); "the account cannot change what root runs" is too strong | Spec §7 and ADR-021: the digest protects the release files only; the account's shell startup files are named in the admin-account residual (it could change the command or fake the prompt). |
| B T28-SEC-09 / A O19-SPEC-14 — `BUILD.json` lets the account pick an older commit | `--root-setup` takes the commit on the workstation (`--commit`, default `HEAD`), prints it, and never reads `BUILD.json`; a host whose release holds another setup script fails the check and is told to deploy that commit first. Step 7 names the merge commit. |
| B T28-TEST-10 — no proof of the helper from a daemon context | Step 3: a test LaunchDaemon that runs as the runner's account calls the helper (install and remove of another test job). Step 8: the same on the Mac with `lakehouse-v2-test-helper` and `lakehouse-v2-test-probe`, removed after. |

### Task 28 (O19), round 3

Reports: `D:\Development\_reviews\2026-12-18-v2-root-helper-spec-plan-r3-A.md` (REQUEST CHANGES: O19-PLAN-12,
SPEC-13, SPEC-14 and the cap note resolved, no regression; 1 new SHOULD FIX, 1 CONSIDER, 1 could-not-verify) and
`...-r3-B.md` (APPROVE: SEC-08, SEC-09 and TEST-10 resolved, no new finding). They do not disagree: B's approval
predates A's new finding, which B did not judge.

| Finding | Answer |
|---|---|
| A O19-SPEC-15 — sudo still passes its `env_check` variables (`LANG`, `LC_*`, ...) to the helper's own shell; with a UTF-8 locale `[a-z]` matches `B` | Spec §7: the helper's first lines set and export `LC_ALL=C`, every pattern is an explicit character list, and the claim is now "no variable of the caller changes a check or reaches a child". Step 1's static scan checks both; Step 3 refuses an upper-case label under `LC_ALL=en_US.UTF-8` and `LANG=en_US.UTF-8`. |
| A O19-PLAN-16 — (a) the run folder on every exit; (b) the `mktemp` of the run folder | (a) A `trap` on `EXIT`, `HUP`, `INT` and `TERM` removes it; Step 3 asserts that `HELPER_TMP` is empty after each call, a refused one included. (b) That `mktemp -d` runs with `TMPDIR=$HELPER_TMP`. |
| A could not verify — `sudo -n -l` printing the command-specific `!env_keep` | Step 3's fixture asserts it on the runner; if sudo does not print it, the task stops and the plan amends check 18 before Step 4. |

### Task 28 (O19), round 4

Reports: `D:\Development\_reviews\2026-12-18-v2-root-helper-spec-plan-r4-A.md` (APPROVE: O19-SPEC-15 and
O19-PLAN-16 resolved, no regression; 1 CONSIDER) and `...-r4-B.md` (APPROVE: the delta breaks nothing, no new finding).

| Finding | Answer |
|---|---|
| A O19-PLAN-17 (a) — in `/bin/sh` a trap handler for `INT`, `HUP` or `TERM` runs and then the script goes on | Spec §7 and the plan: the `EXIT` trap removes the run folder; the `HUP`, `INT` and `TERM` traps remove it and exit `129`, `130` or `143`. Step 1's static scan checks that each signal trap ends with its `exit`; Step 3: a helper that gets `TERM` while it reads its input exits `143`, changes nothing and leaves `HELPER_TMP` empty. |
| A O19-PLAN-17 (b) — ADR-021 "sudo keeps none" says less than the spec | ADR-021 now says that sudo keeps no `env_keep` variable and passes only its `env_check` list (such as `LANG` and `LC_*`) to the helper's shell, which the helper neutralizes with `LC_ALL=C` first. |

### Task 28 (O19), round 5

Reports: `D:\Development\_reviews\2026-12-18-v2-root-helper-spec-plan-r5-A.md` (APPROVE: O19-PLAN-17 (a) and (b)
resolved, the delta breaks nothing; 1 CONSIDER) and `...-r5-B.md` (APPROVE: the delta breaks nothing; 1 CONSIDER).

| Finding | Answer |
|---|---|
| B T28-SPEC-11 — a signal between the install of the plist and the reload leaves the new file with the old job; the drift check reads `current` | The helper writes the files only after `bootout` and the O18 wait, then runs `bootstrap`; from `bootout` to `bootstrap` (and in `remove`) it ignores `HUP`, `INT` and `TERM` (`trap ''`; the `EXIT` trap stays), and the account cannot send a root process `KILL`. A helper stopped in that window leaves no loaded job, which reads `stale`. Spec §7 (the limit, the steps) and §16; Step 1's static scan checks the order; Step 3: `TERM` during the wait finishes the reload; `KILL` (as root) during the wait leaves the old files and no job. |
| A O19-PLAN-18 — `sh` runs a trap only after the foreground child returns, so the `TERM`-while-reading case exits only when the test closes the input | Spec §16 and Step 3 state it: the case closes the input and expects exit `143` within 10 s after that. |

### Task 28 (O19), round 6

Reports: `D:\Development\_reviews\2026-12-18-v2-root-helper-spec-plan-r6-A.md` (REQUEST CHANGES: O19-PLAN-18
resolved; 1 new SHOULD FIX) and `...-r6-B.md` (APPROVE: T28-SPEC-11 resolved, no new finding). They do not disagree:
B's approval predates A's new finding.

| Finding | Answer |
|---|---|
| A O19-SPEC-19 — on O18's timeout path the r6 order installs the new files under the still-loaded old job, and the drift check reads `current` | After the wait the helper runs a last `launchctl print system/<label>`; when it finds the job, the helper exits `75` with `launchd still holds <label> after <n> s; nothing changed`, installs nothing and runs no `bootstrap`; `remove` deletes nothing on the same path. The caller reports `stale` with that line. Spec §7 (the limit, the steps), the O18 note in §15, §16 and ADR-021 now match on every path. Step 1: the static scan checks that the install and each delete come after that last `print`; `apply_system` maps exit `75` to `stale` with the helper's line. Step 3: an old job with `ExitTimeOut` 60 that ignores `TERM`, reloaded with `ExitTimeOut` 1, exits `75` after about 16 s and leaves the old files. |

### Task 29 (O20), round 1

Reports: `D:\Development\_reviews\2026-12-22-v2-nightly-speed-spec-plan-A.md` (REQUEST CHANGES: 2 blocking, 5 SHOULD
FIX, 8 CONSIDER) and `...-spec-plan-B.md` (REQUEST CHANGES: 1 blocking, 6 SHOULD FIX, 5 CONSIDER). They agree on the
design. They differ on one point, the text of a dbt failure: A asks to state the limit (names only), B asks for the
cause. The spec takes B's answer, because the owner's item is the real failure reason.

| Finding | Answer |
|---|---|
| B O20-SPEC-01, A O20-SP-06 — `Standard` gives priority 20, not 31, and its speed under launchd was not measured | Measured on the Mac on 2026-12-22 with two temporary LaunchDaemons (the owner's yes; both are removed): `Standard` has priority 20 and 1.754 and 1.763 ms per frame; SSH has 31 and 1.758 and 1.756; `Background` has 4 and 8.247. Spec §7, §15 and §16, ADR-021 decision 3 and Step 7 have these figures. Step 7's proof is the priority and the spawn type of the live run, and the time of the whole run when it computes no match. When a figure is not met, the owner chooses. |
| A O20-SP-01, B O20-SPEC-02 — a repeat on the same `Visit` counts items and times twice | Spec §6.5: each try has its own `Visit`, and a member's counts and phase times come from the try that settled it. The two-member test in §16 pins it. |
| A O20-SP-02, B O20-SPEC-07 — the visibility lookup and the discovery query are outside the retry | Spec §6.5: the lookup is repeated by itself, and then only that match fails; the step is called again when it had not asked for its first match. The list "Not repeated" names the rest. Tests in §16. |
| A O20-SP-03, B O20-SPEC-04 — an id, a path or a private value can reach the Runs page | Spec §6.4: the page shows no error text, only the kind in words. The run masks each message before it stores it, and `status` masks its output. The page test uses the error text of 2026-12-22 in its real form; the match key and the file name are invented. |
| A O20-SP-04, B O20-SPEC-03 — the dbt repeat has two contracts, and its side effects are not stated | At most two builds, 5 s apart, with one test for the text of every failed node. The lease is confirmed and a stop is checked before the second build. Only the last build gives model spans. `_dbt_build` does not use `repeat_interrupted`. An interrupted `ATTACH` is covered in `WorkingCatalog.attach`. |
| A O20-SP-05 — nobody sees the warning | `doctor` check 11 gives `warn` with the count, and the run writes a WARNING log line (spec §6.5, §10.2). |
| B O20-SPEC-05, A O20-SP-14 — a failed dbt model gives names and no cause | The `dbt_failed` message holds the text of the first failed node. The old assertion of `test_run_steps.py` changes, with the reason in this task. |
| B O20-SPEC-06, A O20-SP-10 — the order of the run's first error | By `recorded_at`, then by the number of the id. The test has `e2` and `e10`. |
| A O20-SP-07, B O20-PLAN-08 — the check of `outdated` can compare zero with zero | Step 3 rebuilds the state before the run by hand from the two tables that only grow. It names the expected counts for each step; a draft of the query gave them on the Mac. |
| A O20-SP-08 — the warning is written before the wait, on the same volume | One warning after the last try (spec §6.5). |
| A O20-SP-09 — a repeat throws the other member's good result away | The good result is written before the repeat, and the repeated `produce` skips it (spec §6.5). |
| B O20-PLAN-09 — two match frames in memory during a repeat | The loop keeps the text of the error, not the exception. A test in §16 checks it. |
| A O20-SP-11 — a third limit of `outdated` | Spec §11 names it. |
| A O20-SP-12, B O20-PLAN-12 — the pin of the code digests | One check for this cycle by a script, not a committed test (spec §16). |
| A O20-SP-13 — dbt-duckdb's own `retries` | ADR-021 decision 4 names it as rejected, with the reason. |
| A O20-SP-15, B O20-SPEC-10 — 3.1 times against 5 times | Spec §15: the benchmark times the whole step under `cProfile`, so it is no base for the ratio. The ratio comes from the same frames under both types (4.7) and from real matches (5.1). |
| B O20-SPEC-11 — line breaks in the reason | All white space becomes one space (spec §6.4). |

The author found one more error in this round: §15 said that no match starts after about 3 h 14 min. That is the code's
default. The Mac's saved settings give 12,300 s (3 h 25 min), and the last starts of the nine runs agree with it.

### Task 29 (O20), round 2

Reports: `D:\Development\_reviews\2026-12-22-v2-nightly-speed-spec-plan-r2-A.md` (REQUEST CHANGES: round 1 closed; 1
blocking, 2 SHOULD FIX, 5 CONSIDER) and `...-spec-plan-r2-B.md` (REQUEST CHANGES: round 1 closed but for O20-SPEC-05; 2
SHOULD FIX, 4 CONSIDER). They do not disagree. Both say that the speed is proven without a new match.

| Finding | Answer |
|---|---|
| A O20-SP-16, B O20-SPEC-13 — the limit of 300 characters cuts off the cause of a dbt failure | Spec §6.4: the text of the first failed node comes first, before the names and the key. The limit is 1,000 characters, and `(and <n> more)` is outside it. The test has three failed nodes in dbt's real form with a path of 250 characters and looks for "Interrupted system call" in `doctor` and `status`. |
| A O20-SP-17 — a scorer that abandons during a repeat is not defined | Spec §6.5: it affects only the members that are not settled. The test asserts one count and one row in `ops_card_matches` for each member. |
| A O20-SP-18 — to keep only the text does not free the first frame | Spec §6.5: the loop drops the results and the exception and runs `gc.collect()` before the repeat. The test uses the real step group and a weak reference to the frame. |
| B O20-SPEC-14, A O20-SP-20 — the phase times cannot equal those of a match with no repeat | Spec §6.5 and §16: equal item counts, and the phase times of the try that settled the member, with the whole build time. No digested module changes. |
| B O20-SPEC-17, A O20-SP-19 — a settled member that failed or was empty is scored again | Spec §6.5 says so, and that the loop ignores the second result. The test has a settled failed member. |
| B O20-SPEC-16 — the stop check and the lease come before the wait | They come after the wait, for a match and for dbt (spec §6.5). |
| B O20-SPEC-15, A O20-SP-22 — the Runs page still shows a history row's reason, and its Logs table each line's message | Spec §6.4 limits the rule to texts from `ops_errors`; the other reasons show as before this task. The log line of an interrupted open has a fixed message, and DuckDB's text is in its extra fields. |
| A O20-SP-21 — `KIND_WORDS` cannot be complete | It covers the constant kinds. A class name shows "an error" (spec §6.4). |
| B O20-SPEC-18 — `status` cannot show the backlog of 2026-12-22 any more, and `ops_matches` does not only grow | Spec §16 gives the proof to the script of Step 3, and Step 3 says what it takes from `ops_matches`. |
| A O20-SP-23 — which process `ps` reads, and the 15 minutes prove no priority | Step 7 names the wrapper and the run. Both time limits are alarms and not part of the proof. |

### Task 29 (O20), round 3

Reports: `D:\Development\_reviews\2026-12-22-v2-nightly-speed-spec-plan-r3-A.md` (APPROVE: round 2 resolved; 2 CONSIDER
that need no further round) and `...-spec-plan-r3-B.md` (APPROVE: rounds 1 and 2 resolved, no new finding, one note).
Both approved the spec with sha256 `bc76e294...` and the plan with `e5479b6c...`. The answers below came after that.

| Finding | Answer |
|---|---|
| A O20-SP-24 — the dbt message has no rule for a failed build without a node text, and a second build that raises shows the first build's error | Spec §6.4: the exception's text when dbt raised, else the first failed node that has a text, else "no node result". `run_dbt` deletes the older `run_results.json` before each build. Tests in §16. |
| A O20-SP-25, B's note — the query of Step 3 also takes each provider's total from `ops_matches` | Step 3 says so. The four expected counts hold; the total and "not computed" can grow. |
