# v2: no DuckDB connection is alive when a test session ends (the live-connection gate), design

**Status:** APPROVED by the owner on 2026-12-28, as revision 5 (sha256 `deaefb67...`), with his answers to §9.
Reviewers A and B approved revision 5 with no open finding (§12). Revision 6 records the approval and the answers,
and it corrects one sentence of §6. Revisions 7 to 9 change D4 after the plan review: one added rule for a walk that
ends with no root, and an exact sentence on where the gate's line stands (§12, the last entries). Revision 10
corrects a count in §12. The owner approved the two changes of D4 on 2026-12-28, with the plan: the approval
question named both. Revision 11 records that and changes no other line. Revision 12 changes D5 on the owner's
answer of 2026-12-28 to §9 P6, during the implementation: the opt-in mode also scans before the first test, and it
has three lines in place of one. It adds T24 and T25 (§5.1, §11). No rule of the gate itself (D1 to D4) changes.
Revision 13 follows round 1 of the implementation review (§12, the last entry): the scan ends a freeze of the
collector (D3), D4 says what the report writes for a walk that stopped before a root, D12 refuses three more forms
and lists what a static rule cannot see, and §5.1 has T26 to T28. Revision 14 follows round 2 of that review, in
which both reviewers approved: D12 refuses two more forms and says where the rule refuses more than it must, G1 and
D12 no longer say "each way that the source shows", and §5.1 has T29. The owner accepted three limits of D12 on
2026-12-29; §9 P7 says which, and names the two that his question left out. He sees revisions 13 and 14, and
those two limits, in the question for the commit.

**Spec owner:** Karsten. **Author session:** `lakehouse (Skunk): Works`, 2026-12-28.
**Branch:** `feat/v2-live-connection-gate`, cut from `main` at `4cb630ec`. One commit for the cycle. The commit, the
push, the pull request and the squash merge each need the owner's yes.

**Adds:** `docs/adrs/ADR-022` (§4 D10), the gate module under `v2/tests/support/`, and its tests under
`v2/tests/unit/`. **Amends:** `v2/tests/conftest.py` (the registration), the test files that hold a connection today
(D8), `v2/AGENTS.md` (one rule), `TODO.md` (the summary line), `v2/pyproject.toml` and `v2/uv.lock` (the version).
By the owner's answers to §9, no file of `v2/src` changes and no dependency line changes.

**Owner words, verbatim:**

- 2026-12-25, to the question "Do you want this check built as its own small cycle, or do you want to leave it out?":
  "Yes, i also want to resolve any dependabot prs properly". The check of that question was: turn the DuckDB leak
  notice into a red result on the Mac tier and in CI.
- 2026-12-28, in a dialog. The question: "On 2026-12-25 you approved a DuckDB leak check: fail the Mac tier and CI
  when the test log holds the line 'nanobind: leaked N instances!'. Recon today found three facts against that design.
  (1) On Windows, pytest's output capture loses the line, so the Windows runner can never fail on it. (2) The line
  appears only when something keeps the leaked object alive through interpreter exit; the defect of 2026-12-23 showed
  only on macOS, through an accident in one test, and the same defect prints nothing on Linux and Windows. (3) DuckDB
  2.0.1 removes the line from release builds, so the check stops working at the next DuckDB bump. Which check do you
  want me to write the spec for?" The answer: "Live-connection check (Recommended)". The text of that option: "A
  pytest plugin in v2 counts the DuckDB connections that are still alive when the test session ends, reports each one
  with the object that holds it, and fails the run. It works on Windows, Linux and macOS and in every tier, and it does
  not depend on the notice line or on the DuckDB version. Cost: the tests that hold a connection today must be cleaned
  in the same cycle. About three holders are known from the Mac run of 2026-12-23; the full count is the first
  measurement of the plan."
- 2026-12-28 (recorded at 21:19Z), in a dialog with four questions, after the reviews of revision 5. To "Do you approve
  revision 5 of the spec for the live-connection gate [...]?": "Approve (Recommended)". To "Which test tiers should
  this cycle run under the new gate before the merge?": "Default tier (Recommended)". To "Where should that
  import go, and how should pathspec be declared?": "Tests, no pin (Recommended)". To "Should the gate also cover
  child processes that tests start?": "Pytest process only (Recommended)". §9 holds the text of each option.
- 2026-12-28 (recorded at 23:19Z), in a dialog with three questions, during the implementation. To "The opt-in mode
  of the gate (--trace-live-connections) names the test after which a connection was alive for the first time. Two
  cases are wrong or silent today: a connection made before the first test (at collection) prints the name of the
  first test, and a connection made after the last test prints no line. Should the mode tell these two cases
  apart?": "Add both lines (Recommended)". §9 P6 holds the text of each option.
- 2026-12-29 (recorded at 02:51Z), in a dialog with two questions, after round 1 of the implementation review. To
  the question on the static test and what no test that reads source code can see ("[...] a library that uses the
  default connection, the duckdb module fetched by its name at run time (importlib, sys.modules), and the text
  :default: built from parts at run time. v2 does none of these today. Is that acceptable?"): "Accept the limits
  (Recommended)". §9 P7 holds the text of each option.

**Evidence outside the repository.** The probes of 2026-12-28 are in `D:\Temp\claude-skunk\scratch\leak\`
(`recon.json` holds the six recon results; `mechanics\`, `critic\` and `design\` hold the probe scripts and their
output). The probes and results of 2026-12-23 are in `D:\Temp\claude-skunk\scratch\t29\impl\`. The probes of the two
reviewers are named in their reports (`D:\Development\_reviews\2026-12-28-v2-live-connection-gate-spec-A.md` and
`-B.md` for round 1, `-spec-r2-A.md` and `-spec-r2-B.md` for round 2, `-spec-r3-A.md` and `-spec-r3-B.md` for round
3, `-spec-r4-A.md` and `-spec-r4-B.md` for round 4). A reviewer can read them; no file of them
goes into the repository.

Tags: `[owner]` marks a decision of the owner. `[call]` marks a decision of the author that the review should test
(§10). A fact without a tag has its evidence beside it.

## 1. Intent

A test, a fixture or product code that keeps a DuckDB connection alive after its work is a defect. It holds file
handles and memory for the rest of the run. Today such a defect turns no result red. On 2026-12-23 one was found only
because a person read the last lines of a macOS log.

This cycle makes that defect a failed test run: on each operating system, in each tier, with the holder named in the
report.

## 2. Goals, non-goals, anti-goals

**Goals**

- **G1.** A v2 pytest session whose tests pass, and which ends with a live DuckDB connection object in the pytest
  process, ends with exit status 1. `[owner]` Two things are not a connection object, and the gate does not count
  them (R16): the default connection of the `duckdb` module while no Python code holds a handle to it, and a native
  result (an Arrow reader) that lives longer than its connection. For v2's own code, a static rule refuses the
  ways to the default connection that D12 lists. A static rule cannot see each way: a library can use the default
  connection (R16), and code can take the module by a text or build the name at run time (D12 lists those forms).
  Those, and the second, are stated limits. `[owner]` for the three limits of the static rule that §9 P7 names.
- **G2.** The report names, for each live connection, the objects that hold it, up to a root (D4). An opt-in mode
  names the first test after which the connection was alive. `[owner]` for the holder; `[call]` for the opt-in mode.
- **G3.** The gate gives the same result on Windows, Linux and macOS. It does not read the notice line, the standard
  error stream or the DuckDB version. `[owner]`
- **G4.** Each tier gets the gate without a change of its command: CI, the Mac tier, the HF tiers, a developer run.
  `[owner]` ("in every tier")
- **G5.** At the merge of this cycle, each tier that §9 P1 names is green under the gate. Each holder that the gate
  finds there is removed in this cycle, by the class rules of D8. `[owner]` for the cleaning ("the tests that hold a
  connection today must be cleaned in the same cycle"). The tiers are the owner's answer to P1: the default tier.

**Non-goals**

- **N1.** A scan of a log for the notice line. `[owner]` (the dialog of 2026-12-28). §3 R3 to R5 give the reasons.
- **N2.** Connections in a child process that a test starts. `[owner]` (§9 P4).
- **N3.** A change of product code (`v2/src`) by the author's own decision. `[call]` Where a holder has its cause in
  product code or in a library, the owner decides (D8, §9 P3).
- **N4.** The reason why `tests/integration/test_live_web.py` leaves two greenlets active (R4). `[call]` That fact
  matters for the notice, not for this gate. If one of those greenlets holds a connection, the classes of D8 apply:
  class 1 when test code can end the greenlet or free the connection, class 4 when it cannot.
- **N5.** v1. `[call]` The root environment holds no DuckDB (§3 R13).
- **N6.** Other resources: open files, threads, sockets. `[call]`

**Anti-goals**

- **A1.** A gate that cannot fail. Each operating system must show the gate red in a test of the gate, and a test
  must fail when the suite stops loading the gate.
- **A2.** An allowlist of holders, or a switch that turns the gate off. `[call]`
- **A3.** A gate that makes the default tier slower by more than a few seconds.
- **A4.** A red gate for a session that is red already for another reason.
- **A5.** A gate whose result depends on which tests a run selects, or on their order.
- **A6.** A report that prints a value. The CI logs are public, and `v2/AGENTS.md:33` forbids a secret in a log.

## 3. Current state, with evidence

- **R1. The notice.** DuckDB 2.0.0 (`v2/pyproject.toml:14`) is built with nanobind. When an instance of one of its
  types is still alive at the end of interpreter shutdown, nanobind prints `nanobind: leaked N instances!` and more
  count lines. It writes with C `fprintf(stderr)` from a `Py_AtExit` handler (nanobind v3.1.0,
  `src/nb_internals.cpp:907-1008` and `:1255`; the version is inferred from one marker, and the cleanup code is the
  same in v3.0.1). No environment variable and no Python call switches it.
- **R2. No exit code.** The notice comes after pytest has chosen its exit code. Probe: `1 passed`, then the notice,
  exit code 0 (`mechanics\`, `critic\drive_child.py`).
- **R3. Windows loses the notice.** With the default capture of pytest (`--capture=fd`) the notice of the pytest
  process reaches neither stream: `default_fd: rc=0 out_has=False err_has=False err_len=0` (`critic\drive_pt.py`, the
  AI-PC with the locked wheel). The extension links the C runtime statically, so it keeps the handle that descriptor
  2 had when it loaded. `--capture=sys` is not enough: one test with the `capfd` fixture removes the notice too, and
  v2 has two such tests (`tests/unit/test_wrapper_imports.py:78`, `tests/unit/test_wrapper_log.py:161`). Not
  measured on the hosted Windows runner.
- **R4. The notice needs a pin.** A connection that a module global, a class attribute or a reference cycle holds is
  freed during shutdown and prints nothing. The shape of the defect of 2026-12-23 (an exception object shared by two
  `parametrize` cases, whose traceback holds a frame with a catalog) prints nothing on Windows and on Linux when
  nothing pins it (`critic\pt\test_shape.py`: `shape_capture_sys: rc=0 err_has=False` on both). On the Mac it printed
  the notice because `tests/integration/test_live_web.py` leaves two `engineio` greenlets active, and pytest's session
  and items then live to the end of the process (ledger of 2026-12-23, `t29\impl\ledger-final-tier.txt`; one host; the
  path from the greenlets to the session is not found). This is a fact about the notice. At the hook of this gate
  the session holds its items on each operating system (reviewer A's probe on Windows: a connection kept on
  `request.node` gives `alive=1`).
- **R5. The notice goes away.** The release notes of duckdb-python 2.0.1 say: "The `nanobind: leaked N instances!`
  report at exit is gone from release builds." v2 holds 2.0.0 under the skip-key hold (`.github/dependabot.yml:176`)
  until a re-key cycle.
- **R6. The logs prove nothing.** The three job logs of pull request 704 (run 52354676085) hold 0 lines with
  `nanobind`. By R3 and R4 that says nothing about Windows and Linux.
- **R7. The event of 2026-12-23.** A full default tier on the Mac passed (3224 passed, exit 0) and printed
  `nanobind: leaked 29 instances!`. One new test function with two `parametrize` cases kept a catalog alive (the
  four holder chains of that day name that one function). The fix was in the test file. Nothing but a read of the
  log tail showed it (`t29\impl\mac-tier-result.txt`).
- **R8. Connections that are alive at session end today.**
  - The Mac, the branch tree of 2026-12-23, full default tier: 6 connections alive at the end of the session, in 8
    chains, 6 of them with no root (`t29\impl\mac-diag-result.txt`). Two connections came from the defect of that
    day. The other entries: the class `test_run_checkpoints.Recording` (its class list `instances`), a list on
    `MatchWriter.flush_unchanged`, and a frame of `tests/e2e/test_compute_local.py:154`. No run measured `main`
    itself.
  - That frame is not a root. The function of the frame had ended, and the walk of that day stopped after 16 to 40
    steps. R15 gives the root that both reviewers found for the same test on Windows. Inferred, not measured: the
    Mac entry has the same root, and so has the `flush_unchanged` list, which hangs on the working catalog of the
    same run (reviewer B).
  - The AI-PC, `main` at `4cb630ec`, a prototype of the gate (`design\gate_probe.py`), two unit files
    (`test_run_checkpoints.py`, `test_interrupted_open.py`): `62 passed`, `alive=2`, exit code 1
    (`design\real1.log`). `test_run_checkpoints.py:62` and `:289` empty the class list at the start of a test, and
    nothing empties it after the last test.
- **R9. What the collector sees** (`design\p1.py`, Windows, duckdb 2.0.0): the type `duckdb.DuckDBPyConnection` is
  tracked by the cyclic collector, and `gc.get_objects()` gives each live instance. A cursor is a second instance. A
  closed connection that is still referenced stays in the list. A relation keeps its connection alive. A connection in
  a reference cycle is gone after `gc.collect()`. A weak reference to a connection is possible. The collector does
  not give the locals of a frame that still runs as a referrer (reviewer A's probe: `thread: live 1, referrers: []`).
  The docstring of the older probe `t29\impl\diag\diag_leaks.py` says that the collector does not track nanobind
  objects. That statement is wrong for this type: the probe here and reviewer A's repeat (`HAVE_GC True`) show it
  tracked. Not probed on Linux and macOS; inferred equal, because the type comes from the same source.
- **R10. The prototype.** A `pytest_sessionfinish` hook that sets `session.exitstatus` gives exit code 1 with the
  summary `3 passed`; a session with no kept connection gives exit code 0 (`design\inner\`). One scan took 0.027 s
  with 44,002 tracked objects and 0.203 s with 230,629; reviewer B measured 0.35 s with 461,214. The Mac tier of
  2026-12-23 had 687,721 tracked objects. Inferred: one scan of a full tier takes less than 1 s.
- **R11. Hooks today.** v2 has no hook at the end of a session and no `atexit` use. `tests/conftest.py:84` has the
  collection hook, which calls `check_declarations` of the support module `secretseal` (`:19`).
  `tests/bench/conftest.py:28` adds options. So the pattern exists: a hook in the conftest, its code in
  `tests/support`. v2 has no `pytest-xdist` (0 lines in `pyproject.toml` and `uv.lock`): each session is one process.
- **R12. Entry points.** CI runs `uv run pytest -m "not live and not hf and not bench and not install"`
  (`.github/workflows/v2-ci.yml:78`), and two tests pin that text (`tests/unit/test_docs_install.py:110`,
  `tests/unit/test_suite_secret_seal.py:162`). That command leaves 99 tests out on each runner (the jobs of the merge
  commit `4cb630ec`: `99 deselected`). The Mac tier has no tracked script: the plan of a cycle holds the command, and
  each cycle writes its own script. The HF tiers run `python -m lakehouse.mask -- pytest ...`
  (`docs/ops/deploy.md:1106`). Each of them collects under `v2/tests`, so each loads `tests/conftest.py`.
- **R13. v1.** `duckdb` occurs 0 times in the root `pyproject.toml` and the root `uv.lock`.
- **R14. Where connections come from.** Product code opens a connection at `catalog/duck.py:123`,
  `catalog/compact.py:95`, `catalog/relocate.py:93` and `catalog/restore.py:153`, and makes cursors at four
  places (`bronze/writers.py:182` and `:418`, `catalog/reader.py:106`, `catalog/visibility.py:24`). In
  `v2/tests`, 51 files name DuckDB and 26 lines call `duckdb.connect(`. Not read: where dbt-duckdb opens its own.
- **R15. The first import of dbt keeps its callers alive.** Found by both reviewers, repeated by the author.
  - The cause: `pathspec` 1.0.4 (`uv.lock:1357`; `dbt-common` and `dbt-core` need it, `uv.lock:413` and `:444`)
    tries to import two optional modules at its first import. It keeps each `ModuleNotFoundError` in a module global
    (`hyperscan_error` in `_backends/hyperscan/base.py`, `re2_error` in `_backends/re2/_base.py`). The traceback of
    such an error holds each frame of the call stack of that first import, with the locals of each frame.
  - The path: product code imports dbt inside a function (`src/lakehouse/runs/dbt.py:181-182`, with the comment
    "dbt imports are slow: only when needed"). So the frames of `_invoke`, `run_dbt`, the run, and the test that
    started the run stay alive until the process ends, with each connection in their locals.
  - The evidence. Reviewer A: `tests/unit/test_dbt_materialisation.py::test_run_dbt_hands_off_and_keeps_run_results`
    alone gives `alive=1`, exit 1; after another dbt test it gives `alive=0`, exit 0. Reviewer B:
    `test_compute_populates_the_tracking_metrics_mart` alone gives 2 live connections; with `import pathspec` before
    the session it gives 0. The author (`design\p2.py`): the import inside a function that holds a connection gives
    `alive 1`; with the import before, `alive 0`. The walk of `design\p4.py` from that connection ends at the module
    global `pathspec._backends.agg.hyperscan_error` after 119 levels; the chain has 116 frames.
  - The consequence for a gate: the first test of a process that starts dbt becomes the holder. Which test that is
    depends on the selection and on the order. 61 files under `v2/tests` name `run_dbt`, `run_ingestion` or
    `_invoke`; two of them are HF tests.
  - The effect in the product: `run_ingestion` is referenced from `src/lakehouse/cli.py:206` only (one search), so
    it runs in a command-line process that ends after the run. Inferred: the frames of that run stay alive until its
    process ends, and nothing of the install changes by it. Not measured.
  - The version: `dbt-core` 1.12.8 and `dbt-common` 1.39.0 require `pathspec<1.1,>=0.9` (their `METADATA` files).
    The newest final release is 1.1.1, and no release after 1.0.4 is below 1.1 (PyPI, read on 2026-12-28). So dbt
    holds `pathspec` at 1.0.4 today. `tests/unit/test_declared_dependencies.py` reads the imports of
    `src/lakehouse` only (`:81`); it accepts a transitive import through its table `TRANSITIVE_IMPORTS` (`:20`,
    five entries, `jinja2` through `dbt-core`). The caps rule of the repository (`v2/dependency-caps.toml`, an
    `ignore` item in `.github/dependabot.yml`, three tests) holds two caps, each on a major. Its record and its
    probe take a cap on a minor as they are: reviewer B called `load_caps` and `plan_caps` with `first_capped`
    1.1.0, and `plan_caps` builds the floor from `first_capped` (`scripts/cve_blockers.py:313`). Its `ignore` item
    and the test of that item (`tests/unit/test_dependabot_policy.py:199-222`) know a major only.
  - The size of the class: `v2/src` has 134 indented `import` lines (some stand under `TYPE_CHECKING`). Not read:
    which of them is the first import of a library with the same habit.
- **R16. What the scan of revision 1 gets wrong** (the reviewers' probes, repeated in `design\p2.py`, `p3.py`, `xf\`).
  - `isinstance` reads `__class__`. A dead `weakref.proxy` in the process makes the scan raise `ReferenceError`, and
    a `Mock(spec=DuckDBPyConnection)` counts as a connection. A test on `type(obj)` does neither.
  - A used default connection (`duckdb.sql(...)`) gives `alive 0`. v2 calls no function of the `duckdb` module but
    `connect` and its error types: the two `duckdb.sql(` occurrences are text of a child script in
    `tests/hf/test_mask_hf_live.py:24-28`. A library can call such a function:
    `huggingface_hub/_dataset_viewer.py:214` calls `duckdb.execute` (reviewer B). `v2/src` names that module 0
    times.
  - `duckdb.connect(":default:")` gives a handle to the default connection (revision 13; both reviewers in round 1
    of the implementation review, repeated in `design\default_name.py`). With the handle: `alive 1`. After the code
    drops it: `alive 0`, and a second handle still reads the table that the first made. A connection of
    `duckdb.connect()` does not read it (`CatalogException`). v2 has 0 texts `:default:`, 0 reads of a function of
    the module without a call, and 0 uses of the module object as a value (`design\duckdb_forms.py`).
    DuckDB reads that name without regard to the case of its letters (revision 14; reviewer A, repeated in
    `design\default_case.py`): `:DEFAULT:` and `:Default:` give the default connection too. A text with a space
    before or after the name does not: `IOException`. v2 has 0 texts of the name in any case, 0 imports of the
    name `duckdb` from another module, 0 attributes with the name `duckdb`, and no `import duckdb as`
    (`design\duckdb_forms2.py`).
  - After `gc.freeze()`, `gc.get_objects()` gives no object that was alive at the freeze (revision 13; reviewer A).
    A session that keeps a connection in a module global and then freezes ended `ok`, exit 0, before the fix of D3
    (`logs\r2-new-red.log`). v2 has no call of `gc.freeze` under `src`, `tests` and `scripts` but the one of T27.
  - An Arrow reader that outlives its connection gives `alive 0`, and the reader still reads. v2 has 0 lines with
    `to_arrow_reader`, `fetch_arrow_reader` or `fetch_record_batch` under `src` and `tests`.
  - A test with an expected failure (`xfail`) that runs last gives `1 passed, 1 xfailed`, `alive=1`, exit 1. pytest
    keeps the exception of a failing call in `sys.last_exc`, `sys.last_value` and `sys.last_traceback` for a
    debugger, and removes them before the call of the next test (`_pytest/runner.py:176-193`, pytest 9.2.0). With
    those names removed before the scan: `alive=0`, exit 0 (`design\gate_probe2.py`). v2 has no `xfail` today.
- **R17. Where the lines of a plugin land** (`design\gate_probe3.py`). A section that the plugin writes in the
  terminal summary stands before pytest's count line. A line that a wrapper of `pytest_sessionfinish` with
  `tryfirst` prints after its `yield` stands after the count line, as the last line of the session.
- **R18. The walk at tier size** (`design\p4.py`). The walk goes level by level: one `gc.get_referrers` call takes
  the whole level. For the chain of R15, 119 levels took 0.08 s with 22,945 tracked objects and 1.34 s with 622,939.
  The collector also gives each exception object that is alive. After a first `pathspec` import inside a function
  it gives the two `ModuleNotFoundError` objects, which seven module globals name. At the end of three clean
  sessions it gives 0 exceptions with a traceback (`design\gate_probe4.py`: an inner session, the session with
  the expected failure, and `tests/unit/test_card_rows.py` with 19 tests). A connection can have two roots at one
  level: on the shape of 2026-12-23, reviewer A's walk finds at level 12 the locals of `wrap_session` (through
  the pytest item) and the globals of the test module (through the `Mark` of the test function). Reviewer B's walk
  finds both at level 10, and on two different levels with another way to count the root.

## 4. Design

- **D1. The rule.** When a v2 test session ends, no object of the type `duckdb.DuckDBPyConnection` is alive in the
  pytest process. "Alive" means: `gc.get_objects()` still gives it after a full `gc.collect()`. A cursor counts. A
  closed connection that something still references counts. `[call]` The reason for "alive" and not "open": no cheap
  test tells an open connection from a closed one without a statement on it, and an object that is alive keeps the
  catalog and the objects around it alive too.
- **D2. When the gate runs.** In the `pytest_sessionfinish` hook, after the other implementations of that hook. All
  fixtures are torn down at that point. The gate is evaluated only when the exit status of the session is 0. With
  each other status (a failed test, an interrupt, an internal error, a usage error, no test collected) the gate is not
  evaluated, and its line says so (D4). `[call]` The reason: a failed test keeps its frames alive through its
  traceback, so the gate would report holders that are no defect, and the run is red already (A4). For the same
  reason the gate removes `sys.last_exc`, `sys.last_value`, `sys.last_traceback` and `sys.last_type` before it
  collects, as pytest does before each test (R16). `[call]` Those names hold the exception of the last failing
  call, and an expected failure sets them in a session that passes.
- **D3. How it finds a connection.** One `gc.collect()`, then one pass over `gc.get_objects()` with a test on
  `type(obj)` (R16). Before the collection the scan ends a freeze of the collector (`gc.unfreeze()`, revision 13):
  after `gc.freeze()` the collector gives neither a frozen connection nor a frozen holder (R16), so that session
  would pass. `[call]` The gate adds no wrapper around `duckdb.connect` and changes no object of DuckDB, so the code
  under test runs as without the gate. One exception: with the option of D5, a scan between two tests ends a freeze
  that a test made. An error inside the gate is never a green result: the gate catches it at the hook,
  sets the exit status to 3 (`pytest.ExitCode.INTERNAL_ERROR`), and its line says `ERROR` with the type of the
  error and the place in the gate's code. `[call]`
- **D4. The result.** The gate prints one line after the last line of pytest, on standard output (R17):
  - `live-connection gate: ok, 0 live DuckDB connections (scans: <k>, <t> s)`;
  - `live-connection gate: FAILED, <n> live DuckDB connections, exit status 1`;
  - `live-connection gate: not evaluated, exit status <n>` (D2);
  - `live-connection gate: ERROR, <type>, exit status 3` (D3).

  `<k>` is the number of scans of the session: 1 without the option of D5.

  A reader finds that line as the last line that starts with `live-connection gate:`. It is not always the last
  line of a stream (revision 9). At the end of the process DuckDB can write its notice after it: to standard
  error, and on Windows under pytest now and then to standard output. Reviewer A measured that, only in sessions
  that the gate fails. The cause is not found; R3 gives a likely one.

  With one or more live connections the gate sets the exit status of the session to 1
  (`pytest.ExitCode.TESTS_FAILED`) and writes the section `live DuckDB connections` in the terminal summary:
  - the number of live connections;
  - for each of the first 10: the chain of holders from the connection to each root of its first level (below);
  - "and N more" above 10;
  - a hint for the opt-in mode of D5, with its cost.

  A root is one of these: a global of a module (printed as `module.name`); an attribute of a class; the locals of a
  frame that still runs on the stack of a live thread (with thread, file, line and function); an object that has no
  tracked referrer (printed as "held from native code" with its type). A frame whose function has ended is not a
  root: the walk goes on through the object that holds it (a later frame of the same stack, a traceback, a
  generator). The gate reads the frames that still run from `sys._current_frames()`, because the collector does
  not give them (R9). A run of frames that are linked by their callers prints as its first frame, its last frame
  and the count. When a chain passes through a pytest item, the report names its node id.

  A walk can end with no such root (revisions 7 and 8). Each referrer of the last level is then an object that
  the walk has seen, so the objects that the walk has seen above the connection are a group that no other object
  holds. After the full collection of D1 such a group lives only when something that the collector does not give
  holds one or more of its objects. The walk does not know which. The report then prints one root for that
  connection, "held from native code, one or more of the `<k>` objects of the group". In place of a chain it
  prints the objects of the group: the nearest to the connection first, 20 at most, and the count of the rest.

  A connection can have more than one root (R18). For each connection the walk stops at the first level that has
  a root. The report prints each root of that level with its chain, in a fixed order: by the kind of the root
  (module global, class attribute, running frame, native code), then by the printed name. So the report does not
  depend on the order in which the collector gives the referrers (G3). A holder at a deeper level shows at the
  next run, after the first is removed.

  The object that counts as the root is the object that the name refers to: the value of the module global, of the
  class attribute or of the local of the running frame, and for native code the object itself. The level of the
  root is the level of that object. `[call]` Without that rule two walks count one shape in two ways (R18).

  The report prints type names, module and attribute names, paths of source files, line numbers, and the names of
  functions, threads and tests. It prints no value, no `repr`, no exception message and no content of a local (A6).

  The walk goes level by level for all live connections together (R18). Its limits: 1,000 levels and 60 s. At a
  limit it writes what it has and says that it stopped. The exit status is 1 in each case.

  "What it has" is exact since revision 13. A connection whose walk found a root before the limit prints as
  without the limit. For a connection whose walk found no root before the limit, the report prints no "root:"
  line: it does not know a root. It prints one line, "no root before the limit; found so far:", with the objects
  that the walk has found above the connection: the nearest first, 20 at most, and the count of the rest. After
  the connections, one line says that the walk stopped, with the two limits.
- **D5. The opt-in mode.** `[call]` With the option `--trace-live-connections`, the gate also scans once before
  the first test and after each test. In a weak map it keeps, for each connection that it sees for the first time,
  where it saw it. At the end each live connection is reported with one of three lines (`[owner]`, §9 P6):
  - "alive before the first test": the scan before the first test saw it, so it was made at the collection or
    before it, and no test made it;
  - "first alive after `<node id>`": the scan after that test was the first one that saw it;
  - "not alive after the last test": no scan of the mode saw it, so it was made after the last test.

  The mode is off by default, because it adds one scan for each test. Inferred from R10, not measured: 0.2 to
  0.6 s for each test at tier size, so 12 to 35 minutes more for a full default tier. The hint of D4 says that, and
  tells the reader to run the mode on the smallest selection that still fails. The mode is the tool for a chain
  that ends "held from native code", where no walk can name the test. Revision 1 gave a second reason (six of eight
  chains of 2026-12-23 had no root); that reason is weaker now, because the deeper walk of D4 finds those roots
  (R15, R18).
- **D6. Where the code lives.** One module in `v2/tests/support/` holds the scan, the walk, the report and the hook
  code. `v2/tests/conftest.py` registers it through one function of that module (the pattern of R11). The tests of
  the gate run inner pytest sessions that call the same function, so they prove the code that the real tiers run.
  One more test proves the registration itself (T20). pyright strict covers the module (`pyproject.toml`:
  `include = ["src", "tests", "scripts"]`). No workflow file and no command in a document changes. No file
  of `v2/src` changes (§9 P3).
- **D7. No allowlist and no switch.** `[call]` The gate has no list of permitted holders and no option that turns it
  off.
- **D8. The holders of today.** The first step of the plan after the gate exists is a measurement (§5.2). Each
  holder that it finds belongs to one class:
  1. **Test code:** a fixture, a class list, a module global, an object on a pytest item, a shared exception, or a
     thread or greenlet that a test leaves active and that test code can end. The fix is in test code, in this
     cycle: a fixture empties what it filled, a fixture closes what it opened, a test
     does not share an object that holds a traceback. Known: the class list of R8.
  2. **A library keeps an error of its first import, and product code imports it inside a function** (R15). Known:
     `pathspec` under dbt. The owner chose the place of the fix: the test session (§9 P3). A new case of this
     class that the measurement finds goes to the owner with the same choice.
  3. **Product code keeps a connection after its work.** The work stops and the owner decides, because a product
     change can change a code digest, and a changed digest computes matches again.
  4. **A library keeps a connection, and test code cannot free it** (dbt-duckdb, gevent, engineio). The work stops
     and the owner decides.

  The measurement must also find a holder that depends on the order of the tests (A5). So it prints, beside the
  result of the gate, each exception with a traceback that is alive at the end of the session, with its root by
  the walk of D4. The collector gives those objects, whatever holds them (R18). That listing is a tool of the
  measurement and not a part of the gate. `[call]` A gate on it would be red for the library's own habit in each
  session.
- **D9. Tiers.** The gate is active in each tier from the merge on (G4). This cycle runs the default tier under the
  gate before the merge (§9 P1), as §5.2 says.
- **D10. Documents.** ADR-022 records the rule, the reason, the limits of G1, and the two rejected designs (the scan
  for the notice line; a hard check after each test). `v2/AGENTS.md` gets one rule line with a pointer to the ADR.
  `TODO.md` gets the summary line of the cycle. The v2 version goes from 0.4.3 to 0.4.4, with the lock written by uv
  0.13.7, as each shipping cycle of v2 does.
- **D11. The defect of 2026-12-23 as a test.** One test of the gate builds that shape (R4) in an inner session. The
  gate must fail it on each operating system. The notice did not.
- **D12. The default connection.** `[call]` A static test reads each Python file under `v2/src`, `v2/tests` and
  `v2/scripts` and fails when code calls a function of the `duckdb` module other than `connect`, or imports such a
  function by name. Those functions use the default connection of the module, which the gate cannot see (R16).
  Today the rule holds (R16), so the test adds no change to other code.

  Revision 13 adds three forms that reach the default connection past that rule (R16). The test also fails on:
  - a function of the module that the code reads and does not call there (`run = duckdb.sql`);
  - the module object as a value (`d = duckdb`, `getattr(duckdb, name)`): each function is then one step away;
  - the text `:default:`, in each file: `duckdb.connect` gives the default connection for that name, and another
    file can pass the text to the call.

  The rule reads the source, so it has limits, and G1 states them. It does not see: a library that uses the
  default connection; the module taken by its name (`importlib.import_module("duckdb")`, `sys.modules["duckdb"]`,
  `__import__("duckdb")`); a function of the module that a text names (`monkeypatch.setattr("duckdb.sql", ...)`);
  and the name `:default:` when the code builds it from parts at run time. Today no call of `import_module` or
  `__import__` under the three folders names `duckdb`, and no line takes the `duckdb` module from `sys.modules`
  (a search at revision 13). The one text `duckdb.sql(` is the child script of `tests/hf/test_mask_hf_live.py`
  (R16).

  Revision 14, after round 2 of the implementation review. Two more forms are refused, and the rule reads the
  three folders as one set of files:
  - the name of the default connection in each case of its letters (`:DEFAULT:`), because DuckDB reads it so (R16);
  - the module through another module of v2: `from holder import duckdb`, `holder.duckdb.sql(...)`, a file that
    takes the name with `from holder import *`, and a second name of the module (`import duckdb as ddb` in one
    file, `from holder import ddb` in another). A name of the module counts in each file, as a name and as an
    attribute.

  The rule reads names and does not follow objects. So it refuses more than it must, on purpose, and a test fixes
  that: each lower-case name of the module but `connect`, also one that is no function (`duckdb.typing`,
  `duckdb.apilevel`), and each name or attribute that has a name of the module, also when the object is another
  one. v2 has none of these (R16). A use of one is a change of the rule with its own test. One more limit joins the
  list above: the module taken from another module by a text (`getattr(holder, "duckdb")`).

## 5. Verification

### 5.1 Tests of the gate

Each test is written first and seen red. Each test of the table runs an inner pytest session in a child process, in
a folder under `tmp_path`, with the gate registered. The tests are in the default tier, so they run on the three CI
runners and on the Mac. That closes the open point of R9 for Linux and macOS: if the collector does not give the
connections there, T1 fails there.

| Test | Inner session | Expected |
|---|---|---|
| T1 | a test puts a connection in a module global | exit 1; the report names `module.name` |
| T2 | a test opens a connection and drops it | exit 0; the `ok` line with 0; no section |
| T3 | a test leaves a connection in a reference cycle | exit 0 |
| T4 | a test keeps a closed connection | exit 1 |
| T5 | a test keeps a cursor and drops its connection | exit 1 |
| T6 | a test keeps a relation | exit 1 |
| T7 | a class list keeps an object that holds a connection (the shape of `Recording`) | exit 1; names the class |
| T8 | the shape of 2026-12-23 (D11) | exit 1; the report names the test; see below |
| T9 | a live thread holds a connection in a frame that runs | exit 1; names the thread and the frame |
| T10 | a session-scoped fixture closes and drops its connection at teardown | exit 0 |
| T11 | one test fails and one keeps a connection | exit 1; the `not evaluated` line; no section |
| T12 | 12 kept connections | the chains of 10 connections and "and 2 more" |
| T13 | the option of D5; test `a` keeps a connection, test `b` runs after it | "first alive after" names `a`, not `b` |
| T14 | the option of D5 is off | the `ok` line says `scans: 1` |
| T15 | one test holds a connection in a local and then starts dbt through `lakehouse.runs.dbt` | exit 0; see below |
| T16 | a module keeps an import error; 100 frames lie between it and a connection (the shape of R15) | see below |
| T17 | a dead `weakref.proxy` and a `Mock(spec=DuckDBPyConnection)` are alive; no connection is | exit 0 |
| T18 | the scan raises an error | exit 3; the `ERROR` line; no `ok` line |
| T19 | the last test is an expected failure that held a connection in a local | exit 0 |
| T21 | the `repr` of a holder and the message of a kept exception hold a marker text | exit 1; no marker |
| T23 | two module globals name one list that holds a connection | exit 1; both roots, in the order of D4 |
| T24 | the option of D5; a test module keeps a connection that it makes at its import | "alive before the first test" |
| T25 | the option of D5; a hook keeps a connection made after the last test | "not alive after the last test" |
| T26 | a module global keeps a connection under 1,100 nested lists (above the level limit of D4) | see below |
| T27 | a test keeps a connection in a module global and then calls `gc.freeze()` | exit 1; the root and the chain |

- **T8** expects that each printed chain passes the ended frame, and that the report names the test of the shape:
  by the module global of the test function, or by the node id of its item. It does not fix which of the two roots
  (R18) is nearer. That depends on the object layout of pytest and Python, and it can differ between versions.
  The inner session keeps the exception in the `parametrize` list only. A module global that names it would be
  the nearest root, and the report would then name that global and not the test (reviewer A).
- **T23** fixes the rule of D4 for more than one root, on a shape that the test controls.
- **T15** runs in a fresh process, so its dbt start is the first dbt import of that process. It takes the fix
  from its real place. For §9 P3 (a) that is the registration function of the gate module, which the inner
  session calls as `v2/tests/conftest.py` does (D6). For P3 (b) it is the product module, which the test imports.
  The inner session has no import of `pathspec` of its own. T15 is seen red with that one line removed. It
  proves A5 for the known case: the result does not depend on which test imports dbt first.
  Since revision 13 the dbt command of T15 is `--help`. It makes the same first import of dbt, and it reads no
  network. `dbt --version` asks PyPI for the newest release, and the default tier reads no public network source
  (reviewer B, round 1 of the implementation review). The inner test fails on a socket event (`socket.getaddrinfo`,
  `socket.connect`), so a later change of the command cannot bring the request back. T15 is seen red in two
  ways: with `--version` by the socket test, and with `--help` without the line of `pathspec`.
- **T16** expects exit 1, the root `module.name` of the kept error, and the run of frames printed as two ends and a
  count.
- **T20** is not an inner session. It asks the plugin manager of the running session for the gate, so it fails when
  `v2/tests/conftest.py` stops registering it (A1).
- **T22** is the static test of D12. It is seen red on a file with `duckdb.sql(` in a temporary folder.
- **T26** expects exit 1, no "root:" line, the line "no root before the limit; found so far:" with 20 lists and
  "and 980 more", and the line that the walk stopped at its limit (D4).
- **T27** is seen red without the `gc.unfreeze()` of D3: the inner session then ends `ok`, exit 0.
- **T28** is the static test of D12 on the three forms of revision 13. Each form is seen red on a file in a
  temporary folder. The test of v2 itself is seen red with the text `:default:` in one file under `v2/tests`.
- **T29** is the static test of D12 on the forms of revision 14: the name in another case, the module through
  another module (four files), and a second name of the module (four files). Each is seen red first. One more
  test fixes that the rule goes by the name (`duckdb.apilevel`, `duckdb.typing`); it is seen red with those two
  names allowed.
- **T24** and **T25** fix the two lines that revision 12 adds to D5. Each expects exit 1 and that one line of D5,
  and no other. Before revision 12, the mode printed the name of the first test for the connection of T24, and no
  line for the connection of T25.

Unit tests of the pure functions (the name of a holder, the choice of a root, the limits) come beside them.

Since revision 13 the limits and the order of the walk have unit tests that run the walk with a small level limit,
and each of these changes of the gate's module was seen to turn a test red (both reviewers, round 1 of the
implementation review): the walk has no level limit; the flag of a stop is not set; the line that the walk stopped
is not printed; a walk that stopped gives nothing of what it found; in a level of more than 500 objects the gate's
own container counts as a holder; a level is not sorted; two kinds of root change places; the scan does not end a
freeze; the walk keeps the frame of its own call.

### 5.2 The suite under the gate

The order follows two rules of the owner: a heavy test run does not run on the AI-PC, and the cycle has one commit.
So Windows and Linux get their first full run on the pull request.

1. The AI-PC: the tests of the gate; each test file that a fix changes, each alone; one dbt test alone (R15).
2. The Mac, before the commit: the default tier with `LAKEHOUSE_OS_TESTS=1` under the gate, once with the listing of
   D8 for the measurement and once on the final tree. Each run is an owner gate (§6).
3. The reviews of A and B on the final tree. Then the one commit, the push and a draft pull request, each on the
   owner's yes.
4. CI: `v2 checks` on the three runners on the draft pull request.
5. If a runner shows a holder that the Mac did not show: the fix follows D8, the reviewers read the change, and the
   fix goes into the one commit by an amend and a force-push with lease. Each of the two is its own owner gate (§6).
   The pull request stays a draft until the three runners are green.

Expected on the final tree: each run passes, and the gate's line of each is the `ok` line with 0 live connections.

### 5.3 Static checks

`uv lock --check`, ruff check, ruff format, import-linter, pyright strict, pip-audit, and the pre-commit hooks on the
changed files.

### 5.4 Cost

The `ok` line gives the time of the scan. Expected: under 5 s in the full default tier on the Mac and on each
runner. `[call]` A longer time stops the work and goes to the owner.

## 6. Owner gates

- This spec with the answers to §9, then the plan: each after the reviews of A and B.
- The Mac: two runs of the default tier. Each writes under a new folder
  `/Volumes/Development/lakehouse/tier/lcg-tier/`, which is removed after a listing. With `LAKEHOUSE_OS_TESTS=1`
  (§5.2) the macOS OS tests of the tier also install LaunchAgents under test-only labels in this account's
  `~/Library`, and remove them at their end (`tests/os/test_launchd_reload_macos.py:74-76`). No run starts
  between 07:30Z and the end of the nightly, or while a run of the install is live.
- The commit, the push, the pull request and the squash merge: each its own yes.
- A fix after the first CI run (§5.2 step 5): the amend of the one commit and the force-push with lease, each its
  own yes.
- No deploy belongs to this cycle. Version 0.4.4 changes tests and documents only (§9 P3). The deploy question of
  0.4.3 is open from the Dependabot cycle; the owner chooses at that time which commit of `main` the install gets.
- This cycle sends nothing to a project outside the repository (P3).

## 7. Risks

- **A holder that test code cannot remove.** dbt-duckdb, gevent or engineio can keep a connection (D8 class 4), and
  a library can keep the frames of its first import (class 2). The measurement shows each. The owner decides each;
  the gate gets no silent exception.
- **A new library with the habit of R15.** After this cycle, a dependency bump can bring a library that keeps an
  import error. The gate is then red on the first test that imports it inside a function, and the red moves with
  the order of the tests. The report names the module global, so the cause is one read away. The fix is again a
  choice as in P3.
- **The collector on Linux or macOS.** R9 is measured on Windows only. T1 to T9 fail loudly on a platform where it
  does not hold.
- **A frame that the collector does not give.** The frame of a suspended greenlet can be such a place (recon; not
  probed). A chain then ends "held from native code", and the opt-in mode names the test.
- **A later pytest.** If a new pytest stops honouring `session.exitstatus`, or changes the names of R16, T1 or T19
  fails.
- **A later DuckDB.** A new type name or a type that the collector does not track makes T1 fail in the re-key cycle
  that brings it.
- **Tiers that this cycle does not run.** An old holder in a test of such a tier shows at the next run of that tier:
  the tests pass, and the session ends with exit status 1 and the report (§9 P1).
- **Time.** The scan grows with the number of tracked objects. §5.4 measures it.

## 8. Not verified yet

- The behaviour of the collector for the connection type on Linux and macOS (R9). T1 to T9 in CI close it.
- The holders of `main` on each operating system (R8). The measurement of D8 closes it for the tiers of P1.
- Whether `import pathspec` before the session is enough on Linux and macOS (R15 is measured on Windows). T15 on the
  three runners closes it.
- That no other holder depends on the order of the tests. The listing of D8 covers the class of R15. Another class
  is not known, and no run proves that none exists.
- The size of the listing of D8 on a full tier. Three small sessions gave 0 entries (R18).
- The walk of D4 on a full tier with several live connections (R18 is one connection). The measurement closes it.
- The scan time at the size of the full tier (R10 is an estimate). §5.4 closes it.
- The cost of the opt-in mode (D5 is inferred).
- Whether a hosted runner behaves as the local hosts do (R3 is a local measurement). The gate does not depend on it.

## 9. Owner decisions

The owner answered each point on 2026-12-28 (the header has his words). Each answer is option (a). The options
stay below as the record of what he was offered.

- **P1. Which tiers does this cycle run under the gate before the merge? Decision: (a).** The gate is active in
  each tier in each answer.
  - (a) The default tier: three CI runners and the Mac with the OS tests. The 99 tests of the live, heavy, bench,
    install and HF tiers (R12) get the gate without a run. An old holder there shows at the next run of that tier
    as exit status 1 with passing tests, and it is fixed then. Tests of those tiers start dbt too (R15), and the fix
    of P3 is proven in the default tier only. **Recommended.** It needs no HF Job and no long Mac run.
  - (b) Also the live, heavy, bench and install tiers on the Mac. Several hours of Mac time, with downloads.
  - (c) Also the two HF tiers. Two HF Jobs that the owner starts.
- **P2. Withdrawn in revision 2.** It asked what to do if the greenlets of `test_live_web.py` hold a connection.
  The classes of D8 answer it (N4). When test code can end the greenlet or free the connection, it is class 1, and
  the owner's option text says that such a holder is cleaned in this cycle. When it cannot, it is class 4, and the
  owner decides then.
- **P3. Where is the fix for the holder of R15 (`pathspec` under the first dbt import)? Decision: (a).**
  - (a) In the test session: the registration function of the gate module imports `pathspec` before the first
    test, with a comment that names R15 (D6). T15 is red without that line. No product file changes. Cost: about
    0.2 s for each session (the import took 0.206 s on the AI-PC). The product keeps the habit, and the suite no
    longer shows it; no harm from it is known (R15, inferred). It is a list of one name: each new name needs the
    same proof. **Recommended.**
  - (b) In the product: `src/lakehouse/runs/dbt.py` imports `pathspec` when the module loads. The pin is gone in the
    product too. Cost: about 0.2 s at each start of a `lakehouse` command (`cli.py:83` loads `runs/run.py`, and
    `run.py:79` loads this module), one product file changes, and the deploy of 0.4.4 then carries a product
    change. That change computes no match again: `runs/dbt.py` is not in `TRACKING_CODE_MODULES`
    (`compute/input_key.py:143`: six modules, all under `lakehouse.compute`).
  - (c) Neither: the work stops, and the owner names another way.

  In each answer, a report of the habit to the `pathspec` project is possible. It is a post outside the repository
  and needs its own yes. This spec does not plan it.
- **P4. Does the gate cover a child process that a test starts? Decision: (a), no.**
  - (a) No (N2). The gate checks the pytest process. 56 places in `v2/tests` start a child process (recon); its
    connections end with it. A defect of the kind of 2026-12-23 is in the pytest process. **Recommended.**
  - (b) Yes. That needs a second mechanism: code that runs at the exit of each child Python process and reports to
    the session. It is a larger design, it can change the exit code of a child that a test asserts, and it reaches
    product commands. It would be its own spec revision.
- **P5. How is `pathspec` declared, when v2 code imports it by name (P3 (a) or (b))? Decision: (a), no pin.** dbt
  caps it below 1.1, and the newest release is 1.1.1 (R15). The two reviewers named two practices of the
  repository.
  - (a) No pin. `pathspec` stays a transitive package, and dbt decides its version. Dependabot sees no new direct
    dependency. For P3 (a) no other file changes, because the declared-dependency test reads `src/lakehouse`
    only. For P3 (b) the table `TRANSITIVE_IMPORTS` gets the entry `pathspec` through `dbt-core`, as `jinja2`
    has. If dbt drops `pathspec`, the import fails at the start of the session or of the command, loudly.
    **Recommended.**
  - (b) An exact pin `pathspec==1.0.4` (the practice of `pyproject.toml:10`): in the `dev` group for P3 (a), in
    `dependencies` for P3 (b). `pathspec` is then a direct dependency that Dependabot cannot move while dbt caps
    it, so it gets a record in the caps rule. The record and the probe take a cap on a minor as they are (R15).
    What changes: the pin (`v2/pyproject.toml`, `v2/uv.lock`); the record (`v2/dependency-caps.toml`); an
    `ignore` item for `pathspec` in `.github/dependabot.yml` that also stops the minor updates; the test of the
    items (`v2/tests/unit/test_dependabot_policy.py:199-222`, which knows a major-only item today); the list of
    records in `v2/tests/unit/test_dependency_caps.py:46`. Not verified: what Dependabot does with a member of
    the weekly group that cannot resolve (reviewer A); that this list of files is complete.
- **P6. Does the opt-in mode tell apart a connection that no test made? Decision: (a).** Asked on 2026-12-28
  during the implementation. The author found the point while he wrote the mode: its first scan came after the
  first test. So a connection that was alive before the first test got the name of the first test, and a
  connection that came after the last test got no line.
  - (a) One more scan before the first test, in the opt-in mode only, and two new lines: "alive before the first
    test" and "not alive after the last test". It changes D5 and one test of the plan (the count of scans with
    the option: 3 becomes 4 for two tests). **Recommended.**
  - (b) No code change. ADR-022 states the two cases as limits of the opt-in mode.
- **P7. Are the limits of the static rule acceptable? Decision: (a).** Asked on 2026-12-29, after round 1 of the
  implementation review. Revision 5 said that D12 closes the default connection for v2's own code. Both reviewers
  showed three ways past the test. The test refuses them since revision 13, and v2 uses none.
  - (a) "The stricter static test stays, and the three remaining ways stay as stated limits in spec revision 13,
    ADR-022 and TODO.md. No further work on this point in this cycle." The three ways of the question: a library
    that uses the default connection, the module fetched by its name at run time, and the text `:default:` built
    from parts at run time. **Recommended.**
  - (b) The owner does not accept the limits. The author stops before the commit question and brings options for
    a run-time check, with their cost and risk.

  After the answer, round 2 of the review found two more forms that the source shows. Revision 14 refuses both,
  so they are no new limits. Revision 14 adds one form to the list of what the rule cannot see: the module taken
  from another module by a text (`getattr(holder, "duckdb")`). It is of the kind of the second way of the
  question (the module by its name at run time).

  So the answer covers three limits of D12, as the question named them. It does not cover two: the form
  `getattr(holder, "duckdb")`, and a function of the module that a text names
  (`monkeypatch.setattr("duckdb.sql", ...)`), which D12 lists since revision 13 and which the question left out
  (reviewer A, round 3 of the implementation review). The owner sees both in the question for the commit.

## 10. Author's calls that the review should test

1. "Alive", not "open", is the rule (D1).
2. A session that did not pass is not evaluated (D2).
3. The gate removes the `sys.last_*` names before it collects (D2).
4. An error inside the gate gives exit status 3 (D3).
5. The opt-in mode belongs to this cycle, with the cost of D5.
6. No allowlist and no switch (D7). Both reviewers read the import of P3 (a) as no allowlist in the sense of A2:
   the gate still counts each connection.
7. The scan uses the collector and adds no wrapper around `duckdb.connect` (D3).
8. The listing of kept import errors is a tool of the measurement, not a gate (D8).
9. The static rule for the default connection belongs to this cycle (D12).
10. The cycle raises the version although it changes tests and documents only (D10).
11. An ADR is the right record (D10).
12. The cost limit of 5 s (§5.4) and the limits of the report (10 chains, 1,000 levels, 60 s).
13. The non-goals N3 to N6.
14. With more than one root, the report prints each root of the first level in a fixed order (D4).
15. The object that counts as a root is the object that the name refers to (D4).
16. T8 does not fix which root is nearer; T23 fixes the rule on a controlled shape (§5.1).

## 11. Definition of done

- T1 to T29 and the unit tests pass on the three CI runners and on the Mac, and each was seen red first: by its
  own red run before the code, or, for a test of behaviour that the code had already, by a change of the code that
  turns it red.
- Each tier of P1 passes under the gate, with the `ok` line and 0 live connections.
- Each holder that the measurement found has a fix by its class in D8, or an owner decision.
- ADR-022, the rule line in `v2/AGENTS.md`, the `TODO.md` line and version 0.4.4 are in the one commit.
- Reviewers A and B approved the implementation on one tree id.

## 12. Dispositions of the findings

Round 1, revision 1 (sha256 `5ab32ac8...`). Reviewer A and reviewer B: REQUEST CHANGES. Each finding is accepted.
The author repeated the probes of the blocking finding and of the scan findings before the change (R15, R16).

| Finding | Subject | Change in revision 2 |
|---|---|---|
| A 01, B 01 (blocking) | the first dbt import keeps its callers alive | R15, R8, D8 classes, A5, T15, §9 P3 |
| A 02, B 06 | CI can measure only after the commit | G5 "at the merge", §5.2 steps, §6 amend gate |
| A 03, B 05 | no test fails when the conftest drops the gate | A1, D6, T20 |
| A 04, B 03 | the default connection and the Arrow reader | G1, R16, D12, T22 |
| A 05, B 04 | `isinstance`, a dead proxy, a mock, an error in the gate | R16, D3, T17, T18 |
| A 06, B 08 | "alive on macOS only" is wrong | R4, N4, §7; P2 withdrawn |
| A 07, B 02 | an ended frame is no root; a running frame is no referrer | D4 roots, R9, R18, T8, T9, T16 |
| A 08, B 10 | an expected failure as the last test | R16, D2, T19 |
| A 09 | the line of a green run | D4 lines, R17, T2, §5.2, §5.4, §11 |
| A 10, B 09 | the cost of the opt-in mode | D5 |
| A 11 | the report must print no value | A6, D4, T21 |
| A 12 | R9 against the docstring of `diag_leaks.py` | R9 |
| A 13, B 07 | non-goals without a tag; child processes | N1 to N6 tags, §9 P4, §10 item 13 |
| B 11 | the tag of G5 presumes P1 (a) | G5, D9, §11 |
| A rows R7, R12 | imprecise wording | R7, R12 |

Round 2, revision 2 (sha256 `716bdf4f...`). Reviewer A: APPROVE, findings 01 to 13 resolved, two SHOULD FIX and four
CONSIDER. Reviewer B: APPROVE, findings 01 to 11 resolved, one SHOULD FIX and three CONSIDER. Each is accepted. No
finding of one reviewer contradicts a finding of the other.

| Finding | Subject | Change in revision 3 |
|---|---|---|
| A 14, B 12 | T15 does not load the real conftest | D6, T15, §9 P3 (a) |
| A 15 | two roots at one level | D4 rule, R18, T8, T12, §10 item 14 |
| A 16 | P3 (b) and the code digest | §9 P3 (b) |
| A 17 | N4 and P2 against D8 class 4 | N4, D8 classes 1 and 4, P2 |
| A 18, B 14 | T14 reads a counter that no line has | D4 lines, T14 |
| A 19, B 15 | the listing sees module globals only | D8, R18, §8 |
| B 13 | D12 does not close the default connection for a library | G1, R16 |
| B, point 1 | the suite no longer shows the product's habit; the pin of `pathspec` | header, §9 P3 (a) and (b) |

Round 3, revision 3 (sha256 `c52cfa37...`). Reviewer A: APPROVE, findings 14 to 19 resolved, one SHOULD FIX. Reviewer
B: APPROVE, findings 12 to 15 resolved, one CONSIDER. Each is accepted. In round 2 reviewer B named the pin practice
of `pyproject.toml:10` for `pathspec`; in round 3 reviewer A named the cap of dbt and the table practice. The two
practices are the two answers of §9 P5, so the owner decides between them.

| Finding | Subject | Change in revision 4 |
|---|---|---|
| A 20 | `pathspec` is capped by dbt, so Dependabot cannot move a pin | header, R15, §9 P3, §9 P5 |
| B 16 | which object counts as a root; T8 depends on it | D4 rule, R18, T8, T23, §10 items 15 and 16 |

Round 4, revision 4 (sha256 `3fbc182d...`). Reviewer A: APPROVE, finding 20 resolved, no new finding, one condition
for T8. Reviewer B: APPROVE, finding 16 resolved, one SHOULD FIX. Both are accepted. Both reviewers agree with the
recommendation of §9 P5 (a).

| Finding | Subject | Change in revision 5 |
|---|---|---|
| B 17 | P5 (b) states a cost that is too high | R15, §9 P5 (b) |
| A, condition for T8 | the exception stands in the `parametrize` list only | T8 |

Round 5, revision 5 (sha256 `deaefb67...`). Reviewer A: APPROVE, both changes correct, one CONSIDER (21) that applies
to P5 (b) only. Reviewer B: APPROVE, finding 17 resolved, no new finding, one note for P5 (b) only. The owner chose
P5 (a), so neither applies. The owner approved revision 5 after this round.

Revision 6, a correction by the author at plan time. §6 of revision 5 said that each Mac run writes only under
the new folder. §5.2 asks for the OS tests in those runs, and they write LaunchAgents under test-only labels
outside that folder. No reviewer and not the author saw the conflict. §6 now names those writes. The plan shows
it to the owner as its decision 7, and each Mac run is his gate.

Revision 7, after round 1 of the plan review. Both reviewers built a connection in a reference cycle that native
code holds (A LCG-PLAN-04, B LCG-PLAN-02). The walk of D4 then ended with no root and no line, because the rule for
native code asked for an object with no tracked referrer. D4 now has the rule for a walk that ends with no root. D4
also says that the last line is the last line of standard output: DuckDB can write its notice to standard error
after it (A LCG-PLAN-07, B LCG-PLAN-05). No other item changed.

Revision 8, after round 2 of the plan review. The rule of revision 7 named each object of the last level as held
from native code. That does not follow: native code holds one or more objects of the group, and the last level is
only where the walk found no new object (A LCG-PLAN-08, B LCG-PLAN-06; each built a group where the report named
the wrong object). The rule now claims only what the walk knows, and the report prints the group.

Revision 9, after round 4 of the plan review. Revision 7 said that the gate's line is the last line of standard
output. Reviewer A measured, on Windows under pytest, the notice of DuckDB on standard output after that line, in 6
of 75 sessions that the gate fails, and in 0 of 45 sessions that end `ok` (A LCG-PLAN-11). D4 and §5.2 now give the
rule that holds in each case: the gate's line is the last line that starts with `live-connection gate:`. No rule of
the gate changed.

Revision 10, after round 5 of the plan review. The entry of revision 9 said "6 of 45 sessions". The log has 75
sessions that the gate fails, 6 of them with the notice on standard output (B LCG-PLAN-08, A LCG-PLAN-12). The entry
and the status are corrected. No D item, no T row and no rule changed.

Revision 12, during the implementation. No finding of a review: the author's own point on the opt-in mode, and the
owner's answer to §9 P6. D5 has the scan before the first test and the three lines. §5.1 has T24 and T25, and §11
names them. D1 to D4, the four lines of the gate and each other T row are as in revision 11. The reviewers read this
change with the implementation.

Revision 13, after round 1 of the implementation review (tree `c458653d`; reviewer A: REQUEST CHANGES with 0
blocking findings, reviewer B: APPROVE with 0 blocking findings; the findings do not conflict, and each is
accepted). The plan has the disposition of each finding. These change the spec:

| Finding | Subject | Change in revision 13 |
|---|---|---|
| B 01 | T15 reads PyPI in the default tier | T15 (§5.1) |
| A 01, B 02, A 05 | the limits and the order of the walk have no test | T26, the unit tests (§5.1), §11 |
| A 06 | a walk that stopped prints nothing of what it found, against D4 | D4, T26 |
| A 04 (a) | after `gc.freeze()` the scan sees no older object | D3, R16, T27 |
| A 04 (b), B 03 | `:default:`, a function read without a call, the module as a value | D12, G1, R16, T28 |

G1 said that D12 closes the default connection for v2's own code. That was too strong: a static rule cannot see
each way. G1 and D12 now say what the rule refuses and what it cannot see. The four lines of the gate, D1, D2, D5
to D11 and the rows T1 to T25 are as in revision 12, but for the note on T15.

Revision 14, after round 2 of the implementation review (tree `97d54105`; reviewer A: APPROVE, reviewer B: APPROVE;
each with two CONSIDER points, the same two subjects; both accepted). One subject changes the spec:

| Finding | Subject | Change in revision 14 |
|---|---|---|
| A 09, B 06 | "each way that the source shows" is too strong (`:DEFAULT:`, another module) | D12, G1, R16, T29 |
| A 09 | the rule refuses `duckdb.typing` and `duckdb.apilevel`, which are no functions | D12, a test |

The other subject (A 10, B 07) is a sentence of the plan. The owner's answer of 2026-12-29 to §9 P7 is recorded
there and in G1.

Round 3 of the implementation review (the diff `97d54105..7cbc30c5`; reviewer A: APPROVE with one CONSIDER,
reviewer B: APPROVE) changed three sentences of revision 14, with no new revision number. A 11: the texts said that
the owner accepted each limit of the static rule, and his question named three of five. The status, G1 and §9 P7 now
say which limits his answer covers.
