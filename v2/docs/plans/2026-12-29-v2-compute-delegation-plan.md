# v2 compute delegation: implementation plan

**Status:** APPROVED by the owner on 2026-12-29 (revision 5), together with spec revision 8. Reviewers A and B
approved the same text in round 5: sha256 `616b9184...` is the reviewed text, before this status line changed. The
last section gives the disposition of each finding. On 2026-12-30 `ruff format` changed the layout of the Python
blocks of this file (blank lines, line breaks and the trailing comma of a wrapped signature; no name, type or
value changed), because the CI check formats them. One row of the file table has a comma where it had a
semicolon, because the secret scan of the commit hooks read the row as a secret.

**Changes of Task 19** (2026-12-31, after the runs on real data). The blocks below keep the approved text, but for the
line of `unit_peak_bytes` and the text of Task 19 Step 7. In these points the code and ADR-023 replace them:

- `StagingStore` has one more method: `put_all(self, files: Sequence[tuple[str, bytes]]) -> None`.
- `compare_card` takes no tolerance: the rule has three numbers of `compute/backend.py` (spec D9, P22). A test of equal
  rows reads `largest_difference == 0.0`.
  `compute/backend.py` also has `CPU_MODEL_CELL_TOLERANCE` and `CPU_MODEL_CELL_ROWS`.
- In the table of constants `PERIOD_PEAK_SHARE` is gone, and `KEY_CHECK_SHARE` (0.5) and `UPLOAD_BATCH_BYTES`
  (32 * 2**20) are new.
- The time limit of a unit is two times its predicted seconds plus 300 s (`UNIT_TIME_FACTOR` is 2). The text of
  Task 8 says four times.
- A key process counts in the admission with `KEY_CHECK_SHARE` of the peak of its match. `test_admission` in Task 8
  says the peak of its match.
- The predictions of decision 16 have the constants of run 3 and are not provisional any more.

**Changes before the commit** (2026-12-31, on the owner's word: no duplicated code). They move code and change no
result of a run; the ledger names the few texts and corner cases that differ. In these points the code replaces the
blocks below:

- `delegate/commands.py` is three modules: `prove.py`, `purge.py` and `command.py`, which holds what both use.
- A fan-out and a proof stage with one class, `Stage` in `delegate/stage.py`. It uploads the code archive, the stored
  parts and the run part, writes each job file and gives its launch request.
- `delegate/account.py` holds the two limits of the account (storage, active jobs) for both.
- `results.found_manifest` and `results.with_rows` read a result for both. `identity.claim` makes the checks of the
  store before the first upload.
- `StepEntry.kept_reads` holds the reads, not their names.
- `delegate/layout.py` is the one place of the path rules: the roots, the pattern of a name, the folders of a code id
  and of a unit, and `result_path`, which reads the parts of a result path.
- `plan_step` and `plan_units` go over the matches with one loop. `units_of` is a helper of `delegatekit`.
- `check_owner` has no `write`: `doctor` and a purge read the mark with `read_owner`, and `wrong_owner` has the text.
- `Unit.form` gives the `UnitForm` of a match, and `match_rows` its player rows.
- `ports.ObjectReader` is what a reader of a result needs, so `ProofStore` lists and reads and has no write call.
- `FanoutState.end_unavailable` and `end_not_private` are the two reactions to a port that failed, for each caller.
- `compare_joined` compares the joined rows of a card, for `compare_card` and for a proof. `results.by_match` is the
  index of a listing for both.
- One function for each small rule: `hashing.checked_bytes`, `formats.spend_text`, `formats.refused_fields`,
  `storage.lease.own_holder_id`, `DelegateHfConfig.bucket_id`, `ProcessorInfo.name`.
- `storage.lease.command_lease` takes the lease for a maintenance command: sweep, restore, relocate, proof and purge.
- Test helpers that more than one test file had are in the kits of `tests/support/`.

**Goal:** With `delegate.mode: hf`, a run computes its stale tracking matches in parallel HF Jobs and writes the rows
that a local run writes (spec G1). With the default `off`, a run computes as it does today, with one hash pass less
(spec G3, G7).

**Architecture:** A new package `lakehouse.delegate` holds the planner, the bundle code, the worker, the fan-out and
two ports. `compute/base.py` defines the seam: `run_compute` opens a fan-out before a step, the per-match loop asks
it before `produce`, and a served result is settled by the code that settles a produced one. A worker runs the
unchanged step of the registry on the input of one period or one match. No digested module changes.

**Tech stack:** Python 3.12, duckdb 2.0.0, pyarrow, huggingface_hub 2.8.0, the OpenTelemetry SDK, pytest 9.2.0.

**Spec:** `v2/docs/specs/2026-12-29-v2-compute-delegation-design.md`. The owner approved revision 5 on 2026-12-29
(reviewed text sha256 `d9049746...`). Round 1 of the review of this plan found three points of the spec that
cannot stand as written: run 4 on a copy of the lake, run 1 with one job, and no word on `lakehouse reparse`.
Revision 6 of the spec changed those points. Round 2 found five more: the least result of run 4 with an `empty`
card of its further run, the storage check before a new launch, the jobs of an opening that raises, a visit that
ends before its ask, and a job with no end time. Revision 7 changed those points. Round 3 approved revision 7, and
two of its notes are about the spec: the free memory of a worker with the start of a unit when nothing runs, and
the unit form in the least result of run 4. Revision 8 changes those points and no other. It is reviewed with this
plan, and the owner approves both together. "Spec D4" below means item D4 of that file, and "T12" means test T12
of its §5.1.

**Execution:** inline by the author session, with `superpowers:executing-plans` and
`superpowers:test-driven-development`. No subagent runs in the execution. No box of this plan is ticked: the ledger
`.superpowers/sdd/2026-12-29-v2-compute-delegation-plan/progress.md` records each done step, with times from the
clock.

## Global constraints

- **One commit for the cycle**, at Task 21, after the owner's yes for that commit. No step before Task 21 commits.
  The push, the pull request, an amend, a force-push with lease and the squash merge each need their own yes.
- **No digested module changes** (spec G5): `compute/frames.py`, `compute/control.py`, `compute/tracking_steps.py`,
  `compute/pitch_control.py`, `compute/shape_graphs.py`, `compute/line_breaking.py`. Task 0 takes the static part
  on `main`, and Task 16 compares it with the branch.
- **Off is the default** for every install kind. No key of the block `delegate` is saved in a lake before its
  install runs a release of this cycle. No credentials file of an install or of a workstation gets the name
  `LAKEHOUSE_HF_STAGING_TOKEN` before that (spec D12, D18).
- **Secrets.** The session reads no secret and prints none. The owner writes each credentials file. No token goes
  into a job, a command line, a label or a job file (spec D11).
- **Owner's yes, by name,** for each HF job launch, each bucket that is made or deleted, each upload of match data
  and each Mac step. An upload request says that bundles hold names of persons and native ids. The organisation
  buckets `luxury-lakehouse/lake`, `/restricted` and `lake-control` are never touched. `/Volumes/Development/sk-w0`
  is never touched.
- **The AI-PC runs named test files only**, never a full tier, and no real match. pyright and pytest never run at
  the same time. Each command uses `export UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk
  TEMP=D:/Temp/claude-skunk` and `uv run --frozen` from `v2/`. A command over 30 s runs in the background.
- **The Mac Mini.** A Mac step writes only under `/Volumes/Development/lakehouse/hfdel/`. Before each step: read
  the clock, run `guard`, and read `lakehouse status` through the release of `current`. The state must be `not
  running`. No step starts between 07:30Z and the end of the nightly, and no tier starts from 06:45Z.
- **The owner is remote.** Tasks 0 to 18 need no token and no credentials file. Task 19 waits until he says that
  he can make the tokens, the second credentials file and the buckets.
- **No script goes into the repository.** The scratch folder is `D:\Temp\claude-skunk\scratch\hfdel\plan\`.
- **Documents:** ASD-STE100, lines of 120 characters at most, no em dash.
- **Each test is written first and seen red** (spec §5.1). A test that is green before its code is a finding about
  the test.
- **The version** goes from 0.4.4 to 0.5.0 in `v2/pyproject.toml`; only `uvx uv@0.13.7 lock` writes `v2/uv.lock`.
- **Nothing is deferred without the owner.** A step that cannot be done as written stops the work with a report.

## Decisions of this plan where the spec leaves a choice

The reviewers test each. Each is the author's call until the owner approves the plan.

1. **The seam has three answer types and two protocols** in `compute/base.py` (the section "Interfaces"). The loop
   asks the fan-out once for a visit: in the first try, before `produce`. `Served` is settled in that try and has
   no other try, because `_settle` repeats no write ("A bronze write is not repeated", `base.py:547`). `NotMine`
   and `Compare` go on with the tries of today. For `Compare` the loop keeps, for each card, the result that it
   settled, and it tells the fan-out once, after the last try. An exception goes to the fan-out as a
   `LocalFailure` with its class name, so the fan-out keeps no traceback and no frame build. The context variable
   holds the fan-out with a flag `ended`; a guarded failure sets the flag for the rest of the step. A visit that
   ends before its first try gets no ask: its visibility lookup failed after its repeats (`base.py:422-424`).
2. **The fan-out gets no span of the loop.** Its records have spans of their own (decision 5), so `base.py` knows
   no row of a delegate table. After the flag `ended` is set, the loop asks no more. It keeps the key of each
   match that it visits with no answer and gives the keys to `close` as `unasked`, which records them with the
   reason `ended` (spec D17). Before the flag is set, a visit that ends before its first try has no answer too.
   `close` gets those keys as `no_ask` and records them with the reason `no_ask` (spec D17 in revision 7). The
   loop makes no call for such a match, so the fan-out has no local side for it. When it is a first canary, the
   fan-out makes no comparison for it. Its class then has no cover, and the next match of the class gets
   "compare" by the rule of spec D9.
3. **An exception that leaves a call into the delegation object** gets the kind `delegate_failed` in `base.py`
   (spec D3). The package records its other kinds itself and then answers "not mine". So `base.py` holds one kind
   name and no knowledge of HF.
4. **The memo is a context manager** `input_key.kept_hashes(names)` over a context variable. `finish` opens it
   around both compute layers with the names of the four frame reads. A fan-out opens a nested block with the
   names of `ACTIONS_INPUT_READ` and `HOME_TEAM_READ`; the entries of a nested block leave at its end (spec D16).
5. **The four tables are filled from finished spans**, as the card tables are (ADR-019). The SDK drops an event
   that is added to a span after its end, so no row waits for the visit span of its match. The package opens and
   ends three kinds of span itself, each when its facts are complete:
   - `lakehouse.delegate.match` holds the step and the key of one match, source events and the unit events of the
     results that were read for it. A stale card of a match has one source event in a run, in one of three
     spans. The span of an answer: the fan-out makes it when it gives `Served` or `NotMine`, with `served` or
     `local` for each stale card. The span of a comparison: the fan-out makes it when it makes the comparison of
     a `Compare` match, with `compared`. A comparison is made in the call `compared` when the results are there,
     else in a later ask or at the close. The span of the close: one for each match that has no source event
     then. That is a match of `unasked` (`local`, `ended`), a match of `no_ask` (`local`, `no_ask`), and a
     `Compare` match that the loop told and whose comparison was not made. Such a match gets `local` with the
     reason that an answer `NotMine` has for the same state of its units. The answer `Compare` makes no span. A
     `Compare` match that the loop did not tell, because its visit was abandoned, counts as not reached and has
     no source event.
   - `lakehouse.delegate.jobs` holds job events. The fan-out makes one at once after the launches of an opening
     and after a new launch (`launched` rows), one at an opening for the jobs of earlier runs, and one at the
     close (`ended` rows).
   - `lakehouse.delegate.fanout` lasts from the opening to the close and holds the fan-out row.

   The SDK keeps 128 events for a span by its default (`opentelemetry-sdk` 1.46.2), and `telemetry.py` sets no
   other limit. So a span of the first two kinds gets at most 100 events, and a further span of the same name
   takes the rest.
6. **A match without a plan** (spec D4) gets one `local` row with the reason `no_plan` for each card of the step.
   Its stale cards are not known.
7. **Seven tables in two places.** `create_card_tables` makes the four new tables with the three card tables
   (spec D17). The drain also writes each of the four, with or without rows, as it writes the card tables
   (`card_rows.py:134-141`); a write makes an absent table (`runs/history.py:339-340`). So a run with no dbt step,
   where `create_card_tables` does not run (`runs/run.py:875-878`), has them after its first drain. Such a run
   computes nothing, because the compute layers are in the same branch (`runs/run.py:875-896`). So it opens no
   fan-out.
   `history.CARD_TABLES` keeps its three names, so the limit check of a lake that the release before wrote still
   finds its card tables and reports its breaches. A reader of a delegate table accepts a lake without it
   (decision 30).
8. **The job spend goes into `spend_line`**, which three callers share: the Monitoring page
   (`ui/pages/monitoring.py:90`), the Runs page (`ui/pages/runs.py:275`) and the public page (`web/public.py:62`).
   Spec D23 names the Workflows and the Monitoring page. Spec G12 says that no ops page shows a cost that leaves
   out the jobs. One function gives the line, so all three callers show the job spend. The line reads the run
   object of a run (`observability.py:157`), not a view, so `RunService` gets one read of the job spend. The
   spec's list of amended files leaves out the modules that carry the new facts to the pages: `observability.py`,
   `services/workflows.py`, `services/runs.py`, `ui/pages/monitoring.py`, `ui/pages/runs.py` and `web/public.py`.
   This plan changes them. The approval question names this point.
9. **`lakehouse status` reads the lake only.** It shows a block as the end state `blocked` of the newest fan-out
   row and as the kind `delegate_blocked`. `doctor --hf` reads the bucket (spec D19).
10. **T23 gets a new marker**, `hf_launch`: its tests launch real jobs from the machine that runs them. The
    marker `hf` says "always with hf_job or hf_space" today (`pyproject.toml:103`), and both of those run inside a
    job. Its text gets the third name. The test file has both markers, so the selection `not hf` of CI leaves it
    out (`.github/workflows/v2-ci.yml:78`). The file declares its two tokens with the marker `secrets`, and the
    set `OPT_IN_MARKERS` of the test seal gets the new name (`tests/support/secretseal.py:48`). No rule of a tier
    skips an opt-in test, and a declared secret that is missing fails the test. So each test also needs two plain
    variables that no file names, and without them it fails before it makes a port (Task 14).
11. **The job records of T11** come from a public file of silly-kicks, which Reviewer A named:
    `tests/scripts/hf_jobs/fixtures/real_jobinfo.json` (commit `a1a3b52f`). It holds real records with a stage, a
    message and three times. Task 11 copies those five fields of one record for each case into
    `tests/fixtures/delegate/job_records/`, and shortens each mount message so that it names no bucket. No real
    record of `not_scheduled` exists: its record is made from the client's types, the test says so, and Task 19
    replaces it if a run shows one. Two of the mount records are a 403 of the storage limit. They keep the class
    `mount_failed`: the one new launch of spec D15 is their limit. The storage check of spec D14 runs at the
    opening and again before each new launch (spec D14 in revision 7; Task 9 Part C). So a full account gets no
    new launch, and the run records the cause `storage limit`.
12. **Parquet bytes in memory** (spec U6). `bundle.table_bytes` uses the Arrow writer on the Arrow table of the
    query. T9 proves equal keys on the fixture lake. Task 19 Step 3 measures both candidates on the Mac lake before
    the first proof; if the Arrow bytes give another key there, the DuckDB writer into an in-memory file system
    replaces the body, with a red test first.
13. **The folder forms run real processes** (spec §5.1). An e2e test of a fan-out starts one child for a job, and
    the worker starts one child for each unit. A worker reads its cores and its memory from the cgroup of its job
    and waits 30 s before its write check. A test host has no cgroup of a job. So `main` has three options for
    the folder executor of the tests: `--cores`, `--memory-bytes` and `--write-check-wait-seconds`. The job
    command of `delegate/hf.py` is a constant text with none of them, and a test holds that (Task 11). With no
    option and no cgroup limit the worker stops with an error. The free memory of an admission (spec D14) is the
    memory limit of the cgroup minus its present use, read again before each admission. The use leaves out the
    file cache that the kernel can take back: `inactive_file` of `memory.stat` (`total_inactive_file` in the
    older layout). Without that, the cache of `uv sync` and of the input reads counts as used, and the worker
    starts fewer units than the memory permits. When no unit and no key process runs, the worker starts the
    longest waiting unit whatever the memory rules say, so it never waits with nothing running (spec D14 in
    revision 8). With the two options the worker reads no cgroup file. The free memory is then the value of
    `--memory-bytes` minus the predicted peaks of the running units, so on a test host the peak rule alone
    decides. The e2e tests that only read records share one delegated run of module scope. Task 16 measures the
    time of the new e2e file on the AI-PC; more than 10 minutes there is a finding for the owner.
14. **The code archive holds the whole `lakehouse` package** (spec D20). So each release has a new code id, and
    stored results never pass a deploy. Stored parts do. The wheel gets `pyproject.toml` and `uv.lock` under
    `lakehouse/_release/`, by the `force-include` that carries the dbt project (`pyproject.toml:63-64`).
15. **The job command** is one `sh -c` text that `delegate/hf.py` builds. It checks the SHA-256 of the archive,
    installs `uv==0.9.28` by its wheel hash, runs `uv sync --frozen --no-dev --no-build --no-install-project`
    without the four packages of spec R41, and starts the worker. The image is the Python image by digest that the
    experiments used. Both pins are constants with their evidence (T22).
16. **The predictions** of spec D14 are linear in the player rows of a unit, with one pair of constants for each
    provider, from spec R11 and R15. They are provisional until Task 19 sets them from run 3.
17. **Run 4 uses a rehearsal lake** (spec §5.3 run 4 in revisions 6 to 8; U15). A copy of the Mac lake does not
    open at another path. The lake is encrypted, `check_roots` refuses other roots (`catalog/publish.py:80-91`),
    and `relocate` refuses an encrypted lake (`catalog/relocate.py:144-154`). `docs/ops/deploy.md:977` says the
    same. So the commands of the branch build a small lake of its own, by the procedure "The rehearsal lake" of
    that document: three public matches of each of `idsse_public`, `skillcorner_public` and
    `gradientsports_public`. One local run computes them. A scratch script keeps the rows of the three output
    tables as the reference and removes them from the lake, under the lease of the rehearsal lake. Then every
    module is set to not active, and one run with `mode: hf` computes the nine matches again. A run passes over
    a module that is not active (`runs/run.py:508`). The rehearsal lake holds no match of a pining module, so the
    visibility pass lists nothing (`runs/visibility.py:52-80`). So the delegated run calls no provider. Each
    point of the "Expected" list of the spec stays: the reference is the local run of the same lake. Run 3 proves
    the rows of the private matches of the Mac lake. A change of the product that opens a copy of an encrypted
    lake is not part of this cycle. The approval question names this point.
18. **The version is 0.5.0**: a new package and a new config block.
19. **The implementation review comes before the real runs.** Runs 1 to 4 wait for the owner. Run 3 sets
    constants, which changes code. So Task 18 reviews the tree, Task 19 makes the runs, and Task 20 is a review of
    the delta of Task 19. Inside Task 19, run 4 uses the tree that holds the constants of run 3, and the two time
    limits `layer_time_share` and `fanout_seconds` are set after run 4 (spec D14).
20. **`prove` chooses its matches** by one of three options: `--match <key>` (repeatable), `--sample` (the match
    with the fewest and the match with the most player rows of each provider) or `--all`. It refuses a match whose
    stored rows are not current: the lake then holds no reference for it.
21. **The unit seconds of a served card** are the check, build and score seconds of its units, from the newest
    valid attempt of each unit.
22. **The facts read of spec D6** is one SQL constant of `delegate/plan.py`. `input_key.CONTROL_READS` does not
    change: it lists the control reads of the step modules, and the planner is not one of them.
23. **The end states of a fan-out.** The spec names `below_min` and `no_time`. The others are the author's:
    `complete`, `blocked`, `unavailable`, `not_private`, `wrong_lake`, `wait_limit`, `stopped`, `mismatch`,
    `refused`, `failed`. A fan-out has the first of these that applies, in the order of the list in "Interfaces".
24. **One SQL text gives the spend of a job** for `status` and for `RunService`: `delegate/report.py`. The view
    `fct_workflow_runs` needs its own SQL, because a dbt model imports no Python. A test holds the two equal on
    one seeded lake (Task 13).
25. **The limits of spec D14 that are not settings** live in `delegate/limits.py`, each with its evidence in one
    mapping, `EVIDENCE`. The entry of each setting default and of the tolerance is in the same mapping (T22).
26. **The page texts** of Task 13 are the author's. Spec D23 gives their sense. A served visit gets one new
    column, "Computed in", for the unit seconds and the CPU model, and a run row gets one, "From jobs". The
    Workflows page shows a cost of a card in seven places: "Cost" of a run row, "Cost (30d)" and "Avg/Run" of the
    card table, the figure "Compute cost (30 days)" of the stats bar, and three lines of the part "Cost
    Transparency". The process cost of the Mac Mini is 0. So each of the seven names the job spend beside the
    process cost, with "at most" when a spend in it is not final. None reads as a bare zero after a night that
    paid for jobs (spec G12, D23). A figure with no job spend reads as today.
27. **The worker writes one start line to its log**: the CPU model, the cores and the memory of its cgroup, the
    names of the environment variables whose name ends with `TOKEN` or holds `SECRET` (names, never a value), and
    whether its input folder refuses a write. The spec does not name this line. T23 needs it to prove that a real
    job holds no token and has a read-only input mount. The test reads the log itself, with the call
    `fetch_job_logs` of the pinned Hub client and the launch token. No port gets a method that reads a log. The
    approval question names this point.
28. **The default tier on the Mac Mini** (spec §11) is a gate of its own in Task 19, as in the cycle before. A
    guard of the workstation refuses a test run on a whole folder, so no tier runs on the AI-PC.
29. **`lakehouse reparse` delegates as `lakehouse run` does.** A CLI reparse runs the calc layer too
    (`cli.py:824`), and both commands share `_one_run` (`runs/run.py:1353`). A new parser version can make every
    match stale, which is the case that this cycle is for. So `reparse_matches` gets the parameter `delegation`,
    and `cli._reparse` gives `open_delegation(...)`. Revision 6 of the spec says so in D2. The approval question
    names this point.
30. **A lake that the release before wrote.** After a deploy, the web service reads the views of release 0.4.4
    until the first run of the new release builds them again. Those views lack the six new columns, and the lake
    lacks the four tables. A missing column raises `BinderException`, which the row reader of the service does
    not handle. So no SQL text of a service names a column that such a view lacks. The visits query reads `v.*`,
    and a row gives each new field with `Mapping.get`: a row without the field gives None. The runs are read
    through the snapshot table `workflow_runs` of the session (`services/workflows.py:290`). After its
    `SELECT *`, `_snapshot_runs` adds each of the three run columns that the snapshot lacks, with null values:
    `ALTER TABLE workflow_runs ADD COLUMN IF NOT EXISTS`. A probe of 2026-12-29 on DuckDB 2.0.0 passed, with the
    source database attached read-only. So a query over the snapshot can name a new column, which the sums need
    (decision 26), and on a lake of the release before that column is null. A page shows None as `not recorded`
    in a new cell, and a cost figure with a null job spend reads as today. The timing query of `runs/limits.py`
    has its anti-join only when the lake has `ops_delegate_matches`. A lake without that table has no served
    visit, so the query without the anti-join is exact there. `run_job_spend` gives None and `delegation_report`
    gives `()` on such a lake. So no page fails in that window, and no breach is hidden (Tasks 10, 12 and 13).
    The approval question names the text `not recorded`.
31. **The lake of the e2e tests.** The fixture lake of today has one match for each provider. Each of its tracking
    matches would be a first canary, and none could be served. So `delegate_lake` holds three IDSSE matches
    beside the SkillCorner match and the Gradient Sports match: `J03WPY` and two copies with the ids `X00001` and
    `X00002`. A copy is made in memory, by a replacement of the id text in the three fixture files. A probe of
    2026-12-29 ran the IDSSE module alone with these three matches: the run was `ok`, each match had two periods,
    and the local steps wrote 1,100 `pitch_control_values` rows, 2,000 `shape_graph_labels` rows and 49
    `line_breaking_results` rows for each (88 s on the AI-PC). The tests of a fan-out use `min_matches: 1`. A tie
    of player rows goes to the smaller match key, so the first canary is fixed.
32. **A launch is recorded before the loop goes on.** `run_compute` gets one more parameter, `record_now`, from
    the run. It stores the finished spans and publishes a checkpoint at once: `CheckpointPolicy.now`, the barrier
    site of `runs/checkpoint.py:116`, which other barriers of a run use today. The fan-out calls it after the
    launches of an opening and after a new launch. So a `launched` row is in the lake also when the run is killed
    in its first wait (spec D17: "written at the launch"). The approval question names this point.
33. **An opening is all or nothing.** `open` has effects before it returns: the nested memo block, the uploads
    and the launches. `record_now` comes directly after the launches, and a publish can raise. An opening that
    raises gives no fan-out, so no `close` follows. So `open` cleans up itself. When an exception leaves it after
    the entry into the memo block, also a type of `FATAL` and `ComputeAbandoned`, it first cancels each job that
    it launched, makes the jobs span of the `ended` rows whose state is final, ends the fan-out span with the end
    state that a close gives for that cause (`failed` for an error), and leaves the memo block. Then the exception
    goes on, and the guard of `base.py` handles it as before. A failure of one clean-up step is logged with its
    class name. It does not stop the other steps, and it does not replace the first exception. The stored parts
    stay, and the next opening uses them. After an error the step computes every match locally, and after a type
    of `FATAL` the run ends. In both cases no code of this run reads the results of those jobs. Spec D15 in
    revision 7 names this cancel.

## Review focus

These cases are implied by the spec, and a person can meet them. Each has a test in the task that owns the code.

1. A served match whose bronze write fails. Expected: the card fails for that match as a local write failure does;
   the stored result stays, and the next run serves it (Task 2, test P1).
2. A run with no dbt step and a run with no card buffer. A run with no dbt step computes nothing
   (`runs/run.py:875-896`). Expected: it makes no call into the delegation object, and its drain leaves the four
   tables. A run with no card buffer still computes. Expected: a served match is still written, and no row of a
   delegate table is stored (Tasks 9 and 10).
3. `lakehouse config set delegate.hf.max_jobs 25` on a config that was saved before this release. Expected: the
   value is saved, and the saved config holds the block (Task 3, T36).
4. A stop request while the loop waits in an ask. Expected: the wait ends within one poll, the jobs are cancelled,
   the match counts as not reached, and no settled local row is lost (Task 9, T18 and T43).
5. More events than one span keeps. Expected: 130 job rows of one close and 130 unit rows of one match are all
   stored (Task 10, test P3).
6. The web service of the new release on a lake that release 0.4.4 wrote, before the first run. Expected: each
   page shows its rows; a new cell reads `not recorded`; a breach of the last run is still shown (Task 13).
7. A night that paid for jobs on an install with no process cost. Expected: no cost figure of the Workflows page
   is a bare zero; each names the job spend (Task 13).
8. A publish that fails directly after the launches of an opening. Expected: the jobs are cancelled, the memo
   block is left, the step computes locally, and the run records `delegate_failed` (Task 9).

## File structure

| File | Change | Responsibility |
|---|---|---|
| `src/lakehouse/delegate/__init__.py` | create | the docstring of the package; no import |
| `src/lakehouse/delegate/ports.py` | create | `Executor`, `StagingStore`, their value types, `PortUnavailable` |
| `src/lakehouse/delegate/layout.py` | create | the paths of spec D13, and their parts |
| `src/lakehouse/delegate/limits.py` | create | the limits of spec D14 that are not settings; `EVIDENCE` |
| `src/lakehouse/delegate/identity.py` | create | the lake id and the owner mark |
| `src/lakehouse/delegate/archive.py` | create | the code archive and the code id (spec D20) |
| `src/lakehouse/delegate/steps.py` | create | the two step entries; the one module that names private names |
| `src/lakehouse/delegate/plan.py` | create | the planner, the unit facts, the units (spec D4 to D6) |
| `src/lakehouse/delegate/bundle.py` | create | the view closure, the address, the Parquet bytes (spec D7) |
| `src/lakehouse/delegate/predict.py` | create | predicted seconds and peaks, the packing into jobs (spec D14) |
| `src/lakehouse/delegate/results.py` | create | the result manifest, "done is a file", the join (spec D3, D15) |
| `src/lakehouse/delegate/unit.py` | create | the key process and one unit: the step with a collector (spec D8) |
| `src/lakehouse/delegate/worker.py` | create | the job: the admission, the processes, the write check (spec D8) |
| `src/lakehouse/delegate/compare.py` | create | the comparison and the cover classes (spec D9) |
| `src/lakehouse/delegate/clean.py` | create | the clean rules and the block (spec D13) |
| `src/lakehouse/delegate/fanout.py` | create | the fan-out and the delegation object (spec D2, D3, D5, D15) |
| `src/lakehouse/delegate/state.py`, `opening.py`, `waits.py`, `cover.py`, `jobs.py` | create | the parts of the fan-out: state, opening, waits, canaries, jobs |
| `src/lakehouse/delegate/kinds.py`, `records.py`, `patience.py`, `health.py` | create | the error kinds; the rows; the repeated ask of a port; the checks of `doctor` |
| `src/lakehouse/delegate/hf.py` | create | the HF form of both ports; the one reader of the two tokens |
| `src/lakehouse/delegate/open.py` | create | `open_delegation`: settings and ports to the delegation object |
| `src/lakehouse/delegate/prove.py`, `purge.py`, `command.py` | create | `prove`, `purge` and their shared part (spec D19) |
| `src/lakehouse/delegate/stage.py` | create | the uploads and the job files of a step (spec D7, D13, D14) |
| `src/lakehouse/delegate/account.py` | create | the storage limit and the job cap of the account (spec D14) |
| `src/lakehouse/delegate/report.py` | create | the reads of the four tables for `status` |
| `src/lakehouse/compute/base.py` | modify | the seam (decisions 1 to 3) |
| `src/lakehouse/compute/recorder.py` | modify | `Visit.add` |
| `src/lakehouse/compute/input_key.py` | modify | `kept_hashes` |
| `src/lakehouse/compute/backend.py` | modify | `CPU_MODEL_TOLERANCE` |
| `src/lakehouse/runs/run.py` | modify | the memo; the delegation object and `record_now`, for a run and a reparse |
| `src/lakehouse/runs/history.py`, `src/lakehouse/card_rows.py` | modify | the four tables and their rows |
| `src/lakehouse/telemetry.py` | modify | the names of the new spans, events and attributes |
| `src/lakehouse/runs/limits.py` | modify | the timing query leaves out served visits |
| `src/lakehouse/config/model.py`, `credentials.py` | modify | the block `delegate`; one secret name and two places |
| `src/lakehouse/ops/status.py`, `ops/doctor.py`, `ops/doctor_hf.py`, `cli.py` | modify | spec D19 |
| `dbt/models/gold/fct_workflow_*.sql`, `_ops__sources.yml`, `_gold__models.yml` | modify | spec D23 |
| `src/lakehouse/services/workflows.py`, `services/runs.py`, four page files | modify | decisions 8 and 30 |
| `src/lakehouse/errors.py`, `formats.py`, `hashing.py`, `platform_info.py`, `storage/lease.py`, `config/store.py` | modify | the shared small rules above |
| `src/lakehouse/catalog/cleanup.py`, `relocate.py`, `restore.py` | modify | `command_lease` |
| `pyproject.toml`, `uv.lock`, `deploy/credentials.example` | modify | contracts, package data, marker, version |
| `tests/support/delegatekit.py` | create | the folder forms of the ports; the lakes of the tests |
| `tests/support/secretseal.py`, `tests/support/workflowkit.py` | modify | the marker `hf_launch`, an older lake |
| `tests/unit/test_delegate_*.py` (14 files), `tests/e2e/test_delegate_local.py` | create | T1 to T22, T24 to T49 |
| `tests/hf/test_delegate_job_hf_live.py`, `tests/fixtures/delegate/` | create | T23; the job records of T11 |
| `tests/unit/test_jobs_token_confinement.py` and the tests of each changed module | modify | T20; the changes |
| `docs/adrs/ADR-023-compute-delegation.md`, `docs/evidence/2026-12-29-delegation-ui/` | create | spec D21, D23 |
| the documents of spec D21, `docs/ops/deploy.md`, `docs/ops/troubleshooting.md`, C4 files | modify | Task 15 |

## Interfaces

Each name below is used by more than one task. A later task uses the name as it stands here.

**`compute/base.py`** (Task 2).

```python
DELEGATE_FAILED_KIND: Final = "delegate_failed"


@dataclass(frozen=True)
class NotMine:
    waited_seconds: float = 0.0


@dataclass(frozen=True)
class Compare:
    waited_seconds: float = 0.0


@dataclass(frozen=True)
class Served:
    results: Mapping[str, MatchBronze | SkipReason]  # one for each card of the step
    counts: Sequence[ItemCount]  # of the served cards
    waited_seconds: float = 0.0


FanoutAnswer = NotMine | Compare | Served


@dataclass(frozen=True)
class LocalFailure:
    error_type: str  # the class name of the exception
    interrupted_open: bool


LocalResult = MatchBronze | SkipReason | LocalFailure


class Fanout(Protocol):
    def order(self, matches: Sequence[Any], match_key_of: Callable[[Any], int]) -> Sequence[Any]: ...
    def check_seconds(self, match_key: int) -> float: ...
    def ask(self, match_key: int, should_stop: Callable[[], bool]) -> FanoutAnswer: ...
    def compared(self, match_key: int, local: Mapping[str, LocalResult]) -> None: ...


class Delegation(Protocol):
    def open(
        self,
        step: ComputeStep | ComputeStepGroup,
        cat: WorkingCatalog,
        *,
        run_id: str,
        control: ComputeControl,
        error: ErrorSink,
        now: Callable[[], datetime],
        record_now: Callable[[], None],
    ) -> Fanout | None: ...
    def close(self, fanout: Fanout, *, failed: bool, unasked: Sequence[int], no_ask: Sequence[int]) -> None: ...


def run_compute(
    ..., delegation: Delegation | None = None, record_now: Callable[[], None] | None = None
) -> ComputeResult: ...
```

`run_compute` keeps its other parameters (`base.py:826-836`). The open fan-out is in a module context variable,
`_FANOUT`, for the time of the step call. `local` of `compared` has one entry for each card that the visit
settled: the result that `_settle` or `_fail` got, with an exception as a `LocalFailure`. A card of an abandoned
visit has no entry. `unasked` of `close` holds the key of each match that the loop visited with no answer, after
the flag `ended` was set. `no_ask` holds the key of each match whose visit ended before its first try while the
flag was not set. A key is in one of the two at most. With no `record_now`, `open` gets a function that does
nothing.

**`compute/recorder.py`.** `Visit.add(self, name: PhaseName, seconds: float, *cards: str) -> None` adds a time to a
phase and divides it between `cards` as `phase` does (`recorder.py:75-78`). `NO_VISIT.add` does nothing.

**`compute/input_key.py`.** `kept_hashes(names: Collection[str]) -> Generator[None, None, None]`, a context manager.
Inside it, `read_content_hash` keeps the hash of a read whose name is in `names`, by the read name, the match key,
the provider and the record keys.

**`compute/backend.py`.** `CPU_MODEL_TOLERANCE: Final[float] = 1e-6`.

**`config/model.py`** (Task 3).

```python
class DelegateHfConfig(_Frozen):
    namespace: str | None = None
    bucket: str | None = None
    flavor: Literal["cpu-basic", "cpu-upgrade"] = "cpu-upgrade"
    max_jobs: int = Field(default=12, ge=1)
    account_jobs_cap: int = Field(default=40, ge=1)
    job_timeout_seconds: int = Field(default=7200, ge=1200)
    scheduling_timeout_seconds: int = Field(default=600, ge=60)
    stage_seconds: int = Field(default=1800, ge=0)
    api_outage_seconds: int = Field(default=600, ge=30)
    storage_limit_bytes: int = Field(default=1_000_000_000_000, ge=0)
    layer_time_share: float = Field(default=0.5, gt=0, le=1)
    fanout_seconds: int = Field(default=7200, ge=0)


class DelegateConfig(_Frozen):
    mode: Literal["off", "hf"] = "off"
    min_matches: int = Field(default=4, ge=1)
    hf: DelegateHfConfig = Field(default_factory=DelegateHfConfig)
```

`Settings.delegate: DelegateConfig = Field(default_factory=DelegateConfig)`. A validator of `DelegateConfig` raises
a `ValueError` for `mode == "hf"` with no namespace or no bucket.

**`delegate/ports.py`** (Task 4).

```python
EndClass = Literal[
    "completed", "mount_failed", "out_of_memory", "not_scheduled", "timed_out", "cancelled", "other", "unknown"
]


@dataclass(frozen=True)
class StoredObject:
    path: str
    size: int


class StagingStore(Protocol):
    def private(self) -> bool: ...
    def put(self, path: str, data: bytes) -> None: ...
    def list(self, prefix: str) -> Sequence[StoredObject]: ...
    def read(self, path: str) -> bytes: ...
    def delete(self, paths: Sequence[str]) -> None: ...


@dataclass(frozen=True)
class JobRequest:
    job_file: str  # a path under `in/`
    code_id: str
    flavor: str
    timeout_seconds: int
    scheduling_timeout_seconds: int
    labels: Mapping[str, str]  # lake, run, step


@dataclass(frozen=True)
class JobState:
    job_id: str
    stage: Literal["waiting", "running", "ended"]
    end_class: EndClass | None  # set when `stage` is `ended`
    labels: Mapping[str, str]
    created_at: datetime | None
    started_at: datetime | None
    ended_at: datetime | None


class Executor(Protocol):
    def launch(self, request: JobRequest) -> str: ...
    def state(self, job_id: str) -> JobState | None: ...  # None: the job is not known any more
    def cancel(self, job_id: str) -> None: ...
    def active(self) -> Sequence[JobState]: ...  # every active job of the namespace, of any program
    def storage_used_bytes(self) -> int: ...  # of the namespace (spec D14, C10)


class PortUnavailable(Exception):
    """A port cannot be used. `cause` is one of the causes of spec D10; `phase` names the act."""

    def __init__(self, cause: str, phase: str) -> None: ...


class NotPrivate(Exception):
    """The bucket is not private: no upload and no launch is made (spec D13)."""


def private_ports(executor: Executor, store: StagingStore) -> tuple[Executor, StagingStore]: ...
```

`private_ports` gives a wrapper of each port. Each `put` and each `launch` of a wrapper first calls
`store.private()` and raises `NotPrivate` when the answer is False. Every other call goes to the wrapped object.

**`delegate/steps.py`** (Task 5).

```python
@dataclass(frozen=True)
class StepEntry:
    step: str  # the name of the step on its spans: "pitch_control+shape_graphs" or "line_breaking"
    cards: tuple[GroupMember, ...]
    discovery_sql: str
    reads: tuple[InputRead, ...]  # every read that a key of the step uses
    kept_reads: tuple[str, ...]  # the names that a fan-out keeps from its open to its close (spec D16)
    registered: ComputeStep | ComputeStepGroup

    def keys(self, hashes: Mapping[str, str]) -> dict[str, str]: ...  # card -> key


def entry_for(step: ComputeStep | ComputeStepGroup) -> StepEntry | None: ...
def read_hashes(conn, entry: StepEntry, match_key: int, provider: str, record_keys: tuple[int, ...]) -> dict[str, str]
def current(conn, table: str, match_key: int, key: str) -> bool: ...
```

**`delegate/plan.py`** (Task 5).

```python
@dataclass(frozen=True)
class MatchPlan:
    row: Any  # the row of the discovery query
    match_key: int
    provider: str
    record_keys: tuple[int, ...]
    hashes: Mapping[str, str]
    keys: Mapping[str, str]  # card -> key
    stale: tuple[str, ...]  # cards
    check_seconds: float


@dataclass(frozen=True)
class StepPlan:
    entry: StepEntry
    matches: tuple[MatchPlan, ...]
    no_plan: tuple[int, ...]  # match keys


@dataclass(frozen=True)
class Unit:
    match_key: int
    provider: str
    period: int | None  # None: the whole match
    cards: tuple[str, ...]
    player_rows: int

    @property
    def name(self) -> str: ...  # "p<period>" or "match"


def plan_step(cat, entry: StepEntry, *, control: ComputeControl, sleep: Callable[[float], None]) -> StepPlan: ...
def units_of(conn, entry: StepEntry, plan: MatchPlan) -> tuple[Unit, ...]: ...
```

**`delegate/results.py`** (Task 7). `ResultManifest` is a frozen pydantic model with the fields of spec D8: `key`,
`code_id`, `card`, `match_key`, `unit`, `attempt`, `job_id`, `outcome` (`rows`, `empty`, `raised`, `no_visit`),
`error_type`, `rows`, `size`, `sha256`, `counts`, `seconds`, `peak_bytes`, `cpu_model`, `library_versions`.
`peak_bytes` is None on a host that gives no peak (Windows). `valid(listing, manifest, *, key, code_id) -> bool` is
the list part of "done". `read_rows(store, manifest) -> pa.Table` reads the file and checks its SHA-256.
`join(units, key) -> MatchBronze | SkipReason | None` is the rule of spec D3; None means "not mine".

**`delegate/open.py`** (Task 9). `Ports = Callable[[], tuple[Executor, StagingStore]]`.
`open_delegation(settings: Settings, storage: Storage, env: Mapping[str, str], *, ports: Ports | None = None) ->
Delegation | None`. It gives None for `mode: off`. It makes no port: the delegation object calls `ports` at its
first opening, and with no `ports` that call is `delegate.hf.open_ports`. So a run with no token starts, and its
first fan-out records `delegate_unavailable`.

**The four tables** (Task 10), in `runs/history.py`, each with `run_id VARCHAR NOT NULL` first.

- `ops_delegate_fanouts`: `step`, `code_id`, `opened_at`, `budget_seconds`, `stale_matches`, `job_matches`, `units`,
  `jobs`, `served_matches`, `compared_matches`, `local_matches`, `no_plan_matches`, `plan_seconds`, `stage_seconds`,
  `wait_seconds`, `uploaded_bytes`, `comparisons`, `largest_difference`, `differences`, `end_state`, `trace_id`,
  `span_id`
- `ops_delegate_matches`: `step`, `card`, `match_key`, `source`, `reason`, `trace_id`, `span_id`
- `ops_delegate_units`: `step`, `card`, `match_key`, `period`, `attempt`, `job_id`, `outcome`, `rows`, `check_seconds`,
  `build_seconds`, `score_seconds`, `peak_bytes`, `cpu_model`, `error_type`, `trace_id`, `span_id`
- `ops_delegate_jobs`: `row_kind`, `job_id`, `launched_run_id`, `step`, `flavor`, `timeout_seconds`, `created_at`,
  `started_at`, `ended_at`, `end_class`, `rate_usd_per_hour`, `rate_table_date`, `trace_id`, `span_id`

`source` is `served`, `compared` or `local`. `reason` is one of the nine reasons of spec D17, and null for the other
two sources. `row_kind` is `launched` or `ended`. `differences` is a JSON text with one entry for each comparison:
the match, the card and the largest difference. `end_state` is the first that applies of `not_private`,
`wrong_lake`, `blocked`, `mismatch`, `refused`, `failed`, `unavailable`, `stopped`, `below_min`, `no_time`,
`wait_limit`, `complete` (decision 23). A span `lakehouse.delegate.match` gives the rows of the second and the
third table, a span `lakehouse.delegate.jobs` those of the fourth, and the span `lakehouse.delegate.fanout` the
row of the first (decision 5). `trace_id` and `span_id` of a row are those of its span.

**`observability.py`** (Task 13). `JobSpend` is a frozen dataclass: `usd: float`, `final: bool`, `jobs: int`.
`RunService.job_spend(run_id: str) -> JobSpend | None` gives None for a run with no job, and for a lake without
the four tables (decision 30). `spend_line(rows: list[TaskRow], jobs: JobSpend | None = None) -> str`.

**`services/workflows.py`** (Task 13). `CardRecord` gets `job_spend_30d_usd: float | None`,
`mean_job_spend_usd: float | None` and `job_spend_final: bool | None`: the sum and the mean of `job_spend_usd`
over the runs of the card in the window, and whether each spend of the window is final. `WorkflowStats` gets
`job_spend_30d_usd: float | None` and `job_spend_final: bool | None`, for the compute cards together. Each of the
five is None on a lake of the release before (decision 30). `ui/pages/_workflows_data.py` gets one function for
the cost figures of a card: `_with_jobs(process: str, spend: float | None, final: bool | None) -> str`.

## The step pattern of each task

Tasks 1 to 13 and Task 15 have the same four steps. The task gives the files, the tests and the code facts. A
task that has a further step says so, with the words "Before" or "After".

1. **Write the tests** of the task's table, in the files that the task names. A row gives the test name and what
   the test asserts. The values in a row are exact.
2. **See them fail.** Run `bash D:/Temp/claude-skunk/scratch/hfdel/plan/run_files.sh <the task's test files>`.
   Expected: each new test fails, by a missing name or by its assertion; each older test of those files passes.
   A new test that passes is a finding about the test: correct the test before the code.
3. **Write the code** of the task's "Code" list. A signature in "Interfaces" is exact.
4. **See them pass.** Run the same command, then the files under "Also run". Expected: no failure and no error.
   The ledger gets the command, the counts and the time of each of the two runs.

A command that takes more than 30 s runs in the background, and the session reads its output file.

## Task 0: Setup

**Files:** none in the repository. Scratch: `D:\Temp\claude-skunk\scratch\hfdel\plan\`.

1. **The tree.** Run `git status --short`, `git rev-parse --abbrev-ref HEAD` and `git merge-base HEAD origin/main`.
   Expected: the branch `feat/v2-hf-compute-delegation`; the merge base `0905299f`; two untracked files, the spec
   and this plan. Another state stops the work with a report.
2. **The ledger.** Make `.superpowers/sdd/2026-12-29-v2-compute-delegation-plan/progress.md` with the first line
   of the skill, which names this plan file. Write one pre-flight row for each interface that two tasks share:
   the seam types (Tasks 2, 9), the config block (3, 9, 11, 12), the ports (4, 9, 11), `StepEntry` and the plan
   types (5, 6, 8, 9), `ResultManifest` (7, 8, 9), the four tables (10, 13), `JobSpend` (12, 13).
3. **The helper.** Write `run_files.sh` in the scratch folder: it sets `UV_CACHE_DIR`, `TMP` and `TEMP` to the
   values of "Global constraints", changes to `v2/`, and runs `uv run --frozen pytest "$@" -q -p no:cacheprovider`.
4. **The static part of `main`.** Run `uv run --frozen python scripts/compare_locks.py static-part --out
   D:/Temp/claude-skunk/scratch/hfdel/plan/static-main.txt`. The tree has the code of `main` at this step.
   Expected: exit 0 and a file with one line for each card. Task 16 compares it with the branch.
5. **The baseline.** Run the helper, in the background, on the older test files that this plan changes:
   `tests/unit/test_input_key.py tests/unit/test_compute_recorder.py tests/unit/test_compute_backend.py
   tests/unit/test_compute_seam.py tests/unit/test_compute_write_loop.py tests/unit/test_config_model.py
   tests/unit/test_credentials.py tests/unit/test_secret_registry_guard.py tests/unit/test_jobs_token_confinement.py
   tests/unit/test_card_rows.py tests/unit/test_run_history.py tests/unit/test_run_limits.py
   tests/unit/test_telemetry.py tests/unit/test_status.py tests/unit/test_doctor.py tests/unit/test_doctor_hf.py
   tests/unit/test_cli.py tests/unit/test_workflows_page.py tests/unit/test_monitoring_data.py
   tests/unit/test_pages_runs.py tests/unit/test_workflow_service.py tests/unit/test_workflow_views_contract.py
   tests/unit/test_docs_install.py`. Expected: no failure. A failure here is on `main` and stops the work.

## Task 1: The memo, the tolerance and the added phase time

**Files:**
- Modify: `src/lakehouse/compute/input_key.py`, `src/lakehouse/compute/recorder.py`,
  `src/lakehouse/compute/backend.py`, `src/lakehouse/runs/run.py` (`finish`, lines 863-900).
- Test: `tests/unit/test_input_key.py`, `tests/unit/test_compute_recorder.py`,
  `tests/unit/test_compute_backend.py`, `tests/unit/test_delegate_run.py` (create).

**Interfaces.** Produces `kept_hashes`, `Visit.add` and `CPU_MODEL_TOLERANCE` as in "Interfaces".

- `test_kept_hash_is_read_once` (T14): inside `kept_hashes`, two calls for one read, match, provider and record key list
  execute the sums query once; both values equal the value of a call outside the block
- `test_kept_hash_key_holds_every_argument`: another match key, another provider and another record key list each
  execute their own query
- `test_read_not_named_is_not_kept`: a read whose name is not in `names` executes at each call
- `test_no_block_keeps_nothing`: outside a block each call executes
- `test_nested_block_drops_its_entries`: an entry of an inner block is gone after it; an entry of the outer block stays
- `test_add_puts_seconds_on_a_phase`: `add("check", 2.0, "a", "b")` on a visit of two cards adds 1,000 ms to `check` of
  each card
- `test_no_visit_add_does_nothing`: `NO_VISIT.add("check", 2.0)` raises nothing
- `test_cpu_model_tolerance`: `CPU_MODEL_TOLERANCE == 1e-6` and `BACKEND_TOLERANCE == 1e-9`
- `test_finish_keeps_the_frame_hashes_over_both_layers` (T14): in one run with a stub step in layer 1 and one in layer
  2, each stub calls `read_content_hash` for the first frame read of one match on one counting connection: the
  connection executes once
- `test_finish_keeps_nothing_after_the_compute`: a call after the run executes again

**Code.** The memo is a context variable that holds a stack of `(names, dict)`. `read_content_hash` looks in each
level whose names hold the read's name, from the inner level out. `finish` opens `kept_hashes` with the names of
`FRAME_INPUT_READS` (`compute/frames.py:64`) around the first compute layer, the middle build and the second layer.
`CPU_MODEL_TOLERANCE` stands beside `BACKEND_TOLERANCE` (`compute/backend.py:25`), with a comment that names spec
P6 and R17.

**Also run:** `tests/e2e/test_compute_local.py` (background).

## Task 2: The seam of the loop

**Files:**
- Modify: `src/lakehouse/compute/base.py` (`_tell_match` :223, `_GroupVisits` :395-612, `run_per_match_group` :614,
  `run_compute` :826-902).
- Create: `tests/support/delegatekit.py` (first part: `ScriptedFanout`, `ScriptedDelegation`),
  `tests/unit/test_delegate_seam.py`.

**Interfaces.** Produces the names of `compute/base.py` in "Interfaces". `ScriptedFanout(answers: Mapping[int,
FanoutAnswer], *, raises: str | None = None)` is a stand-in of the protocol for these tests only. It records each
call with its arguments.

- `test_served_match_is_settled_like_a_produced_one` (T1): the writer gets one `Put` for each `MatchBronze` card, with
  the served `source_hash`; `produce` is not called; the result event says `written` with the row count; the count
  events equal the served counts; the control's `on_written` is called once for each written card
- `test_served_done_and_empty_cards` (T1): a `DONE` card writes nothing and has the result of a `DONE` card of today; an
  `EMPTY` card has the result `empty`
- `test_no_delegation_calls_only_produce` (T2): with `delegation=None`, `produce` is called for each match, and the
  spans and the log lines equal those of a call without the parameter
- `test_not_mine_calls_produce` (T2): `NotMine` gives one `produce` call and the settle of today
- `test_fanout_orders_the_matches`: the loop visits the matches in the order that `order` returns
- `test_check_seconds_go_to_the_check_phase`: `check_seconds` of 2.0 gives 2,000 ms more `check` time, divided between
  the cards
- `test_check_seconds_reach_a_card_of_a_second_try`: in the frame group, try 1 settles card A and gives an interrupted
  open for card B, and try 2 settles B. Each card has its share of 1,000 ms once
- `test_waited_seconds_are_a_field_of_their_own`: the log line `compute match` has `waited_seconds` 3.0; the four phase
  fields hold no part of it
- `test_ask_is_made_once_for_a_visit`: with `NotMine` and an interrupted open in try 1, `ask` is called once and
  `produce` twice
- `test_served_match_has_one_try`: a served card whose write raises an interrupted open fails as a local write failure
  does; `ask` is called once, `produce` never, and the visit has one try
- `test_served_write_failure_fails_the_card` (review focus 1): a writer that raises for a served card gives the failure
  record of a local write failure; no call tells the fan-out to delete
- `test_compare_settles_then_tells_the_fanout` (T3): for `Compare`, the writer has the local rows before `compared` is
  called; `compared` is called once and gets the `MatchBronze` of each card
- `test_compare_after_two_tries`: in the frame group, try 1 writes card A and gives an interrupted open for card B; in
  try 2 `produce` gives `DONE` for A and rows for B. `compared` is called once, with the `MatchBronze` of A from try 1
  and the `MatchBronze` of B from try 2; no entry is `DONE`
- `test_compare_tells_a_failure_and_an_abandoned_visit`: a failed card is a `LocalFailure` with the class name; an
  interrupted open that stays has `interrupted_open` true; a card of an abandoned visit has no entry; no entry is an
  exception object
- `test_stop_in_a_later_ask_loses_no_local_row` (T43): match 1 is `Compare`; the ask of match 2 raises
  `ComputeAbandoned`: the rows of match 1 are written, and match 2 is abandoned as today
- `test_exception_in_each_call` (T31): for each of `open`, `order`, `check_seconds`, `ask`, `compared` and `close`: one
  `delegate_failed` error; `produce` computes that match and each later match; no `compute_failed`
- `test_matches_after_a_guarded_failure_go_to_close`: an exception in the ask of match 2 of 4: `close` gets `unasked`
  with the keys of the matches 2, 3 and 4; a step with no failure gives `()`
- `test_visit_that_ends_before_its_first_try_goes_to_close` (T51): a visibility lookup that fails after its repeats
  for match 2 of 3: no call into the fan-out is made for match 2; `close` gets `no_ask` with its key and `unasked`
  `()`; the matches 1 and 3 are asked. After a guarded failure, the key of such a match is in `unasked` only
- `test_fatal_and_abandoned_pass` (T31): each type of `FATAL`, and `ComputeAbandoned`, leaves the call as it does from
  `produce` today
- `test_open_failure_does_not_fail_the_step`: the step runs and gives its outcomes
- `test_close_gets_failed_when_the_step_raised`: `close(fanout, failed=True, ...)`; and `close` is called once for each
  opened fan-out
- `test_a_step_without_a_fanout_is_untouched`: `open` gives None: no further call into the delegation object
- `test_record_now_reaches_the_opening`: `run_compute(record_now=f)` gives `f` to `open`; with no `record_now` the
  opening gets a function that does nothing

**Code.**
- `run_compute` takes one control for a step, `control_for(layer)`, and gives it to the opening and to
  `_call_step`. The opening is inside the step span and before the `try` at `base.py:866`. A `finally` resets the
  context variable and calls `close` with the keys of `unasked` and of `no_ask`.
- `run_per_match_group` reads the context variable once, calls `order`, and gives the holder to `_GroupVisits`.
- The first try asks before `produce`. `Served`: put each count on the recorder with `Visit.count`, settle each
  card with `_settle`, and end the visit with no other try. `NotMine` and `Compare`: the tries of today.
- Each try adds `check_seconds` to its own recorder with `Visit.add`. A card is settled in one try, and its times
  come from that try (`base.py:503-505`), so each card gets its share once.
- A try keeps the result of each card that it gives to `_settle` or to `_fail`. After the last try of a `Compare`
  visit the loop calls `compared` once with those results. An exception becomes
  `LocalFailure(type(exc).__name__, is_interrupted_open(exc))` at once, so no traceback is kept.
- One helper guards each call: `FATAL` and `ComputeAbandoned` pass; any other exception records
  `DELEGATE_FAILED_KIND` with severity `error`, sets `ended`, and the caller goes on as for `NotMine`. From then
  the loop adds the key of each match that it visits to `unasked`.
- `visit` adds the key of a match to `no_ask` when its visibility lookup fails (`base.py:422-424`) and `ended` is
  not set. It makes no call into the fan-out for that match.

**Also run:** `tests/unit/test_compute_seam.py tests/unit/test_compute_write_loop.py
tests/unit/test_run_compute_stop.py tests/unit/test_interrupted_open.py`.

## Task 3: The settings and the secret names

**Files:**
- Modify: `src/lakehouse/config/model.py` (after `ComputeConfig` :182; `Settings` :211),
  `src/lakehouse/credentials.py` (`_SPECS` :60-133), `deploy/credentials.example`.
- Test: `tests/unit/test_config_model.py`, `tests/unit/test_cli.py`, `tests/unit/test_credentials.py`,
  `tests/unit/test_secret_registry_guard.py`.

**Interfaces.** Produces `DelegateConfig` and `DelegateHfConfig` as in "Interfaces".

- `test_delegate_defaults` (T36): for each install kind of `load_defaults`: `mode` `off`, `min_matches` 4, `flavor`
  `cpu-upgrade`, `max_jobs` 12, `account_jobs_cap` 40, `job_timeout_seconds` 7200, `scheduling_timeout_seconds` 600,
  `stage_seconds` 1800, `api_outage_seconds` 600, `storage_limit_bytes` 10**12, `layer_time_share` 0.5, `fanout_seconds`
  7200
- `test_mode_hf_needs_namespace_and_bucket` (T36): `mode: hf` with no namespace, and with no bucket, is a validation
  error that names the missing key
- `test_config_saved_before_this_release_loads` (T36): a saved config with no `delegate` key loads, with the defaults
- `test_unknown_delegate_key_is_refused`: `delegate.hf.jobs: 1` is a validation error
- `test_config_set_changes_a_limit` (T36, review focus 3): on a store that was saved with no `delegate` key, `config set
  delegate.hf.max_jobs 25` and `config set delegate.hf.account_jobs_cap 49` end with exit 0, and the saved config holds
  both values
- `test_staging_token_is_a_registry_name`: `SECRET_REGISTRY` holds `LAKEHOUSE_HF_STAGING_TOKEN`; its scope names
  `delegate/hf.py`
- `test_launch_token_names_both_readers`: the scope of `LAKEHOUSE_HF_JOBS_TOKEN` names `schedule/hf_jobs.py` and
  `delegate/hf.py`; its places hold the local install
- `test_example_holds_the_staging_token_as_a_comment`: `deploy/credentials.example` names the token in a comment line
  that says: add it after the install runs release 0.5.0 or later

**Code.** The two models as in "Interfaces". The registry entry of the staging token says: a fine-grained token
with write on the one staging bucket; in the interim the classic `write` token (spec D12). The packaged
`defaults.yaml` gets no key: the defaults are those of the model.

**Also run:** `tests/unit/test_config_store.py tests/unit/test_config_actions.py tests/unit/test_docs_install.py`.

## Task 4: The ports, the layout, the lake id and the folder forms

**Files:**
- Create: `src/lakehouse/delegate/__init__.py`, `ports.py`, `layout.py`, `limits.py`, `identity.py`.
- Modify: `tests/support/delegatekit.py` (`FolderStore`, `FolderExecutor`).
- Test: `tests/unit/test_delegate_store.py` (create), `tests/unit/test_delegate_constants.py` (create).

**Interfaces.** Produces the names of `delegate/ports.py` in "Interfaces", and:

```python
# delegate/layout.py: each gives a path with "/" and no leading "/"
OWNER_MARK: Final = "owner.json"


def step_slug(step: str) -> str: ...  # "+" becomes "-"; the result matches [a-zA-Z0-9_-]{1,100}
def code_path(code_id: str) -> str: ...  # in/code/<code id>
def bundle_prefix(match_key: int, address: str) -> str: ...  # in/bundles/<match key>/<address>/
def fanout_prefix(run_id: str, step: str) -> str: ...  # in/fanouts/<run id>/<step slug>/
def result_prefix(code_id: str, card: str, match_key: int, key: str, unit: str, attempt: int) -> str: ...
def block_path(code_id: str, step: str) -> str: ...  # out/blocked/<code id>/<step slug>
def proof_prefix(proof_id: str) -> str: ...  # out/proofs/<proof id>/


# delegate/identity.py
IDENTITY_KEY: Final = "delegate/identity.json"


class WrongLake(Exception): ...  # the mark of the bucket names another lake id


def read_lake_id(storage: Storage) -> str | None: ...
def lake_id(storage: Storage) -> str: ...  # reads it, or makes it with `put_if_absent` and reads it again
def check_owner(store: StagingStore, lake: str, *, write: bool) -> None: ...  # raises WrongLake


# tests/support/delegatekit.py
class FolderStore:  # StagingStore over a folder
    private_now: bool  # a test can change it after an opening

    def __init__(self, root: Path, *, private: bool = True, hide: Callable[[str], bool] | None = None) -> None: ...


class FolderExecutor:  # Executor: one child process for a job, `python -m lakehouse.delegate.worker`
    def __init__(
        self,
        store: FolderStore,
        *,
        ends: Mapping[int, EndClass] | None = None,
        hold: bool = False,
        others_active: int = 0,
        storage_used: int = 0,
        cores: float = 2.0,
        memory_bytes: int = 8 * 2**30,
        write_check_wait_seconds: float = 0.0,
    ) -> None: ...
```

`ends` gives the launch with that number (from 1) an end class and starts no process for it. `hold` leaves each
job in the stage `waiting`. `hide` leaves a path out of each listing, as a write that the store lost. The executor
gives `cores`, `memory_bytes` and `write_check_wait_seconds` to the worker as its three test options (decision 13).
`delegate/limits.py` holds the constants below and `EVIDENCE: Final[Mapping[str, str]]`.

| Constant | Value | Evidence text starts with |
|---|---|---|
| `POLL_SECONDS` / `POLL_SECONDS_MAX` | 30 / 300 | `spec D15` / `spec D14` |
| `MOUNT_READS` / `MOUNT_READ_SECONDS` | 4 / 300 | `R26` |
| `STORAGE_HEADROOM_BYTES` | 20 * 10**9 | `R26` |
| `MEMORY_RESERVE_BYTES` | 4 * 2**30 | `R15` |
| `JOB_TARGET_SECONDS` / `JOB_CORES` | 900 / 8 | `R15` |
| `JOB_TIMEOUT_FLOOR_SECONDS` | 1200 | `spec D5` |
| `PERIOD_PEAK_SHARE` | 0.75 | `R19` |
| `WRITE_CHECK_WAIT_SECONDS` / `WRITE_CHECK_ROUNDS` | 30 / 3 | `R26` |
| `API_REPEATS` | 3 | `spec D11` |

- `test_layout_paths`: each function gives the exact path of spec D13 for one example
- `test_step_slug_is_a_label`: `pitch_control+shape_graphs` gives `pitch_control-shape_graphs`; a step with another
  character raises
- `test_lake_id_is_made_once` (T13): two calls give one id; the object `delegate/identity.json` of the lake root holds
  it
- `test_two_lakes_with_equal_paths_differ` (T13): two lakes that are made at one path, one after the other, have
  different ids
- `test_a_moved_lake_keeps_its_id` (T13): after a copy of the lake root to another folder, `read_lake_id` gives the same
  id
- `test_owner_mark` (T13): the first `check_owner(write=True)` writes the mark; a second lake raises `WrongLake`;
  `write=False` on an empty store writes nothing
- `test_folder_store_is_a_staging_store`: put, list with sizes, read, delete; `private()` gives the flag
- `test_private_ports` (spec D13): each `put` and each `launch` of a wrapper calls `private` first; with a store that
  is not private both raise `NotPrivate`, and the wrapped object gets no call; `list`, `read`, `delete`, `state`,
  `cancel` and `active` make no privacy read
- `test_each_limit_names_its_evidence` (T22): each constant of `limits.py`, each numeric default of the two config
  models and `CPU_MODEL_TOLERANCE` has an entry in `EVIDENCE` that starts with a record id (`R<n>`, `P<n>`, `spec D<n>`
  or `ADR-023`) and holds the value as text

**Also run:** none.

## Task 5: The step entries and the planner

**Files:**
- Create: `src/lakehouse/delegate/steps.py`, `src/lakehouse/delegate/plan.py`,
  `tests/unit/test_delegate_plan.py`, `tests/e2e/test_delegate_local.py`.
- Modify: `tests/support/delegatekit.py`:
  - `idsse_copies(*natives)`: an adapter of `idsse_public` that lists `J03WPY` and one copy for each name. A copy
    has the three fixture files of `J03WPY` with each occurrence of that id text replaced (decision 31).
  - `delegate_lake`: a lake of module scope with one run of `idsse_copies("X00001", "X00002")`,
    `skillcorner_public` and `gradientsports_public`, with the default compute steps. It has helpers that remove
    the output rows of a match and change one input row.
  - `FANOUT_TEST_CONFIG`: the block `delegate` of the fan-out tests: `mode: hf`, `min_matches: 1`, the namespace
    and the bucket `test`, and every other key at its default.

**Interfaces.** Produces `StepEntry`, `entry_for`, `read_hashes`, `current`, `MatchPlan`, `StepPlan`, `Unit`,
`plan_step` and `units_of` as in "Interfaces", and:

```python
# delegate/plan.py
UNIT_FACTS_SQL: Final[str]  # one row for a match and a period: the facts of spec D6, from the two frame views


@dataclass(frozen=True)
class PeriodFacts:
    period: int | None  # None: the rows with a null period
    player_rows: int
    team_ids: frozenset[int]
    ball_rows: int
    repeated_ball_frames: int  # frame numbers with more than one ball row, for the null period
    keeper_teams: frozenset[int]  # teams with a keeper of the roster in the period (SkillCorner)
    actions: int  # for `line_breaking`
    actions_without_period: int


def unit_form(entry: StepEntry, provider: str, facts: Sequence[PeriodFacts]) -> Literal["period", "match"]: ...
```

`delegate/steps.py` uses these private names of `tracking_steps`, and no other: `_PITCH`, `_SHAPE`, `_PITCH_READS`,
`_LINE_BREAKING_READS`, `_read_hashes`, `_key`, `_frame_metric_keys`, `_already_computed`. It also uses the public
`PITCH_CODE_MODULES`, `SHAPE_CODE_MODULES`, `LINE_BREAKING_CODE_MODULES`, `TRACKING_FRAME_METRICS`, `LINE_BREAKING`,
and from `input_key`: `TRACKING_DISCOVERY_SQL`, `LINE_BREAKING_DISCOVERY_SQL`, `match_record_keys`, `static_part`.

- `test_private_names_and_signatures` (T5): each private name above exists; the text of `inspect.signature` of each
  function equals the pinned text; `_PITCH` and `_SHAPE` are `GroupMember` with the pinned table names
- `test_entry_for`: the frame group gives the entry with two cards and `kept_reads` `actions` none, `home_team` yes;
  `LINE_BREAKING` gives one card; a SPADL step gives None
- `test_entry_keys_equal_the_step_keys` (T5): on the lake of `driverkit.tracking_lake`, the keys of the entry equal
  `tracking_steps.match_keys` for the frame cards, and the key that `LineBreaking` gives to its writer
- `test_unit_form_conditions` (T7): one case for each failed condition 1 to 5 of spec D6 gives `match`; the passing case
  gives `period`; a fifth period gives `period`
- `test_null_period_cases` (T7): a player row with a null period: `match`. A ball row with a null period of Gradient
  Sports or IDSSE: `match`. Two SkillCorner ball rows with a null period and one frame number: `match`. SkillCorner ball
  rows with a null period and different frame numbers: `period`
- `test_line_breaking_units` (T7): a period with tracking rows and no action gets no unit; an action with no period
  gives `match`
- `test_planner_finds_the_stale_cards` (T6, e2e): three cases on `delegate_lake`: after a run, no card is stale; after
  the removal of the `pitch_control` rows of one match, that one card is stale; after a change of one input row, both
  frame cards of that match are stale. In each case the stale cards equal the cards that the registry step writes on a
  copy of the lake
- `test_planner_one_bad_match` (T32, e2e): a match whose record keys read raises is in `no_plan`; every other match has
  its plan; no error is recorded
- `test_planner_repeats_an_interrupted_open` (T32): a connection that raises an interrupted open once gives the plan
  after one repeat, with the waits of `INTERRUPTED_WAITS`
- `test_planner_stops_between_two_matches` (T32): a control whose `may_start_match` is false after two matches: two
  plans, the rest in `no_plan`
- `test_plan_keeps_the_hash_time`: `check_seconds` of each plan is the time of its hash pass, from an injected clock
- `test_delegate_lake_can_serve_a_match` (decision 31, e2e): `delegate_lake` has three IDSSE matches, each with two
  periods and the unit form `period`; the run wrote rows of the three cards for each of them; the three have equal
  player rows, so the one with the smallest key is the first canary (Task 9), and two are left to be served

**Code.** `plan_step` opens no memo: its caller does (Task 9). It executes the discovery query of the entry, and
for each row: the record keys, `read_hashes`, `entry.keys`, and `current` for each card. It uses
`repeat_interrupted` (`catalog/interrupted.py:44`) for each match. `units_of` executes `UNIT_FACTS_SQL` once for a
match, and gives one unit for a period, or one whole-match unit. The cards of a unit are the stale cards of the plan.

**Also run:** `tests/unit/test_compare_locks.py`.

## Task 6: The bundle

**Files:**
- Create: `src/lakehouse/delegate/bundle.py`, `tests/unit/test_delegate_bundle.py`.
- Test: `tests/e2e/test_delegate_local.py`.

**Interfaces.**

```python
LAYOUT_NUMBER: Final = 1

@dataclass(frozen=True)
class Closure:
    views: tuple[tuple[str, str], ...]  # (name, definition), in creation order
    tables: tuple[str, ...]  # base tables, sorted

@dataclass(frozen=True)
class FileEntry:
    path: str  # under the prefix of its part
    table: str
    period: int | None
    rows: int
    size: int
    sha256: str

def view_closure(conn, reads: Sequence[InputRead]) -> Closure: ...
def stored_address(hashes: Mapping[str, str], columns: Mapping[str, Sequence[tuple[str, str]]]) -> str: ...
def table_bytes(conn, sql: str, parameters: Sequence[object]) -> tuple[bytes, int]: ...  # Parquet bytes, rows
def stored_part(conn, plan: MatchPlan, closure: Closure) -> Iterator[tuple[FileEntry, bytes]]: ...
def run_part(conn, entry: StepEntry, plans: Sequence[MatchPlan], closure: Closure) -> Iterator[tuple[FileEntry, bytes]]
def manifest_bytes(entries: Sequence[FileEntry]) -> bytes: ...  # JSON; it is uploaded last
```

- `test_closure_of_the_frame_reads` (T14, e2e): on `delegate_lake`, the closure of the four frame reads holds no table
  of `STEP_OUTPUTS`; the closure of `ACTIONS_INPUT_READ` holds no output table of `line_breaking`; the closure of
  `HOME_TEAM_READ` holds no output table of the frame group
- `test_closure_stops_at_an_unknown_name`: a view that names a relation which is no table and no view raises, with both
  names
- `test_views_are_in_creation_order`: each view comes after every view that its definition names
- `test_address_changes_with_the_input` (T33): another read hash, another table name, another column name and another
  column type each give another address; the same input gives the same address in two processes
- `test_old_address_is_not_used` (T33): with a store that holds a part under another address, the part of the present
  address is staged, and the reader takes no file of the other
- `test_stored_part_files`: the two tracking tables of the provider have one file for each period and one for the null
  period; every other table of the closure has one file; a table with no row of the match has a file with zero rows
- `test_run_part_files`: the view definitions, `ops_canonical_pointers` whole, the `ops_matches` rows of the matches,
  and for `line_breaking` one `spadl_actions` file for each period
- `test_manifest_names_each_file`: size and SHA-256 of each entry equal the bytes
- `test_bytes_are_made_in_memory` (T19 part): `table_bytes` with a watched temp folder leaves no file
- `test_key_from_a_bundle_equals_the_lake_key` (T9, e2e): for each provider of `delegate_lake`: a lake that is made from
  the bundle bytes gives the keys of the entry that the source lake gives

**Code.** A table of the closure is cut by the proven rule of spec R14: by `canonical_match_key` when it has that
column, by `match_key` in the record keys when it has that one, else whole (`ops_canonical_pointers`). The closure
reads the view definitions with `duckdb_views()` and follows each name `lake.main.<name>` or `main.<name>` of a
definition, as the experiment did. `table_bytes` writes the Arrow table of the query with
`pyarrow.parquet.write_table` into a `BytesIO` (decision 12).

**Also run:** none.

## Task 7: The results and the comparison

**Files:**
- Create: `src/lakehouse/delegate/results.py`, `src/lakehouse/delegate/compare.py`,
  `tests/unit/test_delegate_results.py`, `tests/unit/test_delegate_compare.py`.

**Interfaces.** `ResultManifest`, `valid`, `read_rows` and `join` as in "Interfaces", and:

```python
# delegate/results.py
@dataclass(frozen=True)
class UnitResult:
    unit: Unit
    card: str
    manifest: ResultManifest
    rows: pa.Table | None  # None for `empty`, `raised` and `no_visit`


def newest_valid(
    listing: Sequence[StoredObject], *, code_id: str, card: str, match_key: int, key: str, unit: str
) -> str | None: ...  # the manifest path of the newest valid attempt


# delegate/compare.py
@dataclass(frozen=True)
class CoverClass:
    card: str
    provider: str
    form: Literal["period", "match"]
    cpu_model: str


@dataclass(frozen=True)
class Comparison:
    passed: bool
    covers: bool  # False for a local `EMPTY` or `DONE`, a card with no local result and an interrupted open
    largest_difference: float
    reason: str  # "" when it passed


# `local` is None when the visit settled no result for the card (an abandoned visit)
def compare_card(
    local: LocalResult | None, units: Sequence[UnitResult], schema: pa.Schema, *, tolerance: float = CPU_MODEL_TOLERANCE
) -> Comparison: ...
def classes_of(units: Sequence[UnitResult], provider: str) -> frozenset[CoverClass]: ...
```

- `test_done_is_a_file` (T24): not valid: no manifest; a file that is shorter than the manifest says; a manifest of
  another code id; a manifest of another key. `read_rows` raises for a file with one changed byte
- `test_newest_valid_attempt`: of three attempts, the newest valid one is taken; an attempt with no manifest is passed
  over
- `test_join_rule` (T1, spec D3): units with `rows` give the rows in the order of the periods; an `empty` unit adds no
  row; all `empty` gives `SkipReason.EMPTY`; one `raised`, `no_visit` or absent unit gives None
- `test_join_sets_the_key`: the `MatchBronze` of a join has the coordinator's key as `source_hash`
- `test_join_refuses_another_schema`: rows with another column or type raise `Refused`
- `test_equal_rows_pass`: the same rows in another order pass, with the largest difference 0.0
- `test_tolerance`: a `control_fraction` difference of 9e-7 passes; of 1.1e-6 fails; a difference of 1e-12 in another
  float column fails
- `test_repeated_key_and_row_counts` (T27): `line_breaking` rows with one `action_id` twice on both sides pass; one row
  less on a side fails with a reason that names both counts
- `test_what_covers` (T26): a local `EMPTY` with all-`empty` units: passed, covers nothing; no local result (an
  abandoned visit): passed, covers nothing; a local `DONE`: passed, covers nothing
- `test_empty_against_rows_is_a_mismatch` (T26): a local `EMPTY` with job rows fails; local rows with all-`empty` units
  fail
- `test_local_failure_against_job_rows` (T26): a `LocalFailure` with units that are all `rows` or `empty` fails; with
  one `raised` unit it passes and covers nothing
- `test_interrupted_open_is_no_mismatch` (T47): a `LocalFailure` with `interrupted_open` true passes and covers nothing
- `test_classes` (T25): two units of two CPU models give two classes; the class holds the card, the provider and the
  form

**Code.** `compare_card` selects the columns of the schema on both sides, sorts both by every column that is not
`control_fraction` and then by `control_fraction`, and compares row by row (spec D9). It uses `pyarrow.compute`,
with no loop over rows in Python.

**Also run:** none.

## Task 8: The unit and the worker

**Files:**
- Create: `src/lakehouse/delegate/unit.py`, `src/lakehouse/delegate/worker.py`, `src/lakehouse/delegate/predict.py`,
  `tests/unit/test_delegate_worker.py`.
- Test: `tests/e2e/test_delegate_local.py`.

**Interfaces.**

```python
# delegate/predict.py
SECONDS: Final[Mapping[str, tuple[float, float]]]  # provider -> (base, seconds for one player row)
PEAK_BYTES: Final[Mapping[str, tuple[float, float]]]  # provider -> (base, bytes for one player row)
def unit_seconds(unit: Unit) -> float: ...
def unit_peak_bytes(unit: Unit) -> int: ...  # by the own rows of the unit (Task 19 Step 7 removed `match_rows`)
def pack(units: Sequence[Unit], *, max_jobs: int) -> list[list[Unit]]: ...  # units of one match can be in two jobs
def job_timeout_seconds(units: Sequence[Unit], *, ceiling: int) -> int: ...

# delegate/unit.py
class JobFile(BaseModel): ...  # frozen: code_id, time_zone, run part, result root, units, keys, addresses
def key_process(job: JobFile, match_key: int, *, in_dir: Path) -> Mapping[str, str] | Refusal: ...
def run_unit(job: JobFile, unit: Unit, *, in_dir: Path, out_dir: Path, attempt: int) -> None: ...

# delegate/worker.py
def cgroup_limits(root: Path = Path("/sys/fs/cgroup")) -> tuple[float, int]: ...  # (cores, memory bytes)
def cgroup_free_bytes(root: Path = Path("/sys/fs/cgroup")) -> int: ...  # limit minus use, without inactive_file
def host_limits(cores: float | None, memory_bytes: int | None) -> tuple[float, int]: ...  # options, else cgroup
def admit(waiting: Sequence[Unit], running: Sequence[Unit], *, cores: float, memory: int, free: int) -> Unit | None
def main(argv: Sequence[str] | None = None) -> int: ...
```

`main` takes `--in <dir> --out <dir> <job file path under in>`. It has three options for a test host
(decision 13): `--cores <n>` with `--memory-bytes <n>`, and `--write-check-wait-seconds <s>`.

- `test_worker_import_closure` (T12): a child process that imports `lakehouse.delegate.worker` has in `sys.modules` none
  of `taipy`, `dbt`, `boto3`, `gitignore_parser`, `lakehouse.delegate.hf`, `lakehouse.schedule`, `lakehouse.deploy`,
  `lakehouse.ui`
- `test_cgroup_limits` (T17): a folder with `cpu.max` `800000 100000` and `memory.max` `34359738368` gives 8.0 and 32
  GiB; a folder with the older files `cpu/cpu.cfs_quota_us`, `cpu/cpu.cfs_period_us` and `memory/memory.limit_in_bytes`
  gives the same; a folder with no limit raises; the worker never calls `os.cpu_count` (the test replaces it by a
  function that raises)
- `test_host_limits` (decision 13): with both options, `host_limits` gives their values and reads no cgroup file; one
  of the two options alone ends `main` with exit 2; with no option the values are those of the cgroup; with no option
  and no limit file the error names the folder
- `test_cgroup_free_bytes` (T17): a folder with `memory.max` `34359738368` (32 GiB), `memory.current` `6442450944`
  (6 GiB) and the line `inactive_file 2147483648` (2 GiB) in `memory.stat` gives `30064771072` (28 GiB): the use is 6
  GiB less 2 GiB of file cache. A folder with the older files `memory/memory.limit_in_bytes` and
  `memory/memory.usage_in_bytes`, and `total_inactive_file` in `memory/memory.stat`, gives the same 28 GiB from the
  same three numbers. A folder with the same limit and use and no `memory.stat` counts the whole use and gives
  `27917287424` (26 GiB)
- `test_free_memory_of_an_admission` (decision 13): with both options, `main` gives `admit` the option's memory minus
  the predicted peaks of the running units as `free`, and it reads no cgroup file; with no option it gives the value
  of `cgroup_free_bytes`, read again before each admission
- `test_admission` (T17): no unit with no free core; no unit when the predicted peaks of the running units and of the
  unit are above the limit minus `MEMORY_RESERVE_BYTES`; no unit when the free memory is below the unit's peak; else the
  longest waiting unit. A key process counts like a unit with the peak of its match. With no unit and no key process
  running, the longest waiting unit is started also when its peak is above the limit minus the reserve, and also when
  the free memory is below its peak (spec D14 in revision 8)
- `test_mount_reads` (T38): with 6 readers in threads, at most 4 are inside the read at one time; a read whose bytes
  have another SHA-256 than the manifest raises; a read that takes longer than the limit raises
- `test_pack` (T17): the number of jobs is the predicted seconds divided by `JOB_TARGET_SECONDS * JOB_CORES`, rounded
  up, and at most `max_jobs`; every unit is in one job
- `test_job_timeout`: twice the predicted time plus 600, at least 1200, at most the ceiling
- `test_unwanted_card_gets_no_row_scorer` (T45): a unit with one wanted card of the frame group: the result of the
  wanted card has the whole build time; no result is written for the other card
- `test_unit_with_no_visit` (T45): a unit whose lake gives the step no match writes the outcome `no_visit`
- `test_worker_start_line` (decision 27): the first log line of a job names the CPU model, the cores and the
  memory of its limits, `token_names` and `in_read_only`; with `HF_TOKEN` in the environment, `token_names` holds
  that name and the line holds no part of its value
- `test_worker_logs_no_value`: the log of a unit that raises holds the class name of the exception and no part of its
  message
- `test_peak_bytes`: the manifest of a unit holds the peak of its process from `runs.memory.peak_rss_mb`, as bytes;
  where that function gives None (Windows), the manifest holds None
- `test_period_units_equal_the_local_step` (T8, e2e): for each provider of `delegate_lake`: the joined rows of the
  period units equal the rows of the registry step on the lake, with tolerance 0.0, for the three cards; also for a
  match with a period that has no action; also when the units of one match run in two jobs
- `test_key_check_refuses` (T9, e2e): the key process gives a refusal, and no unit runs, for: one changed byte in a file
  (the read raises), one dropped row, one changed view definition, another version of a library of the key. The
  connection of the unit has the `TimeZone` of the job file
- `test_write_check`: a result file that is removed after the units is written again; after 3 rounds the job ends with a
  nonzero exit. The wait before the check is 30 s with no option and the value of the option with one (an injected
  sleep records it). The log has one line `write check` with the number of files compared and written again
- `test_whole_match_source_hash`: in a whole-match unit, a `source_hash` of the step that differs from the expected key
  gives a refusal

**Code.**
- `run_unit` makes an in-memory DuckDB database attached as `lake`, loads each table from checked bytes, makes
  the views in order, and sets `TimeZone`. It runs `dataclasses.replace(entry.registered, writer=collector, ...)`
  with a scorer that returns no row for an unwanted card. The collector implements `write_table` and `swap` of
  `BronzeWriter` (`bronze/writers.py:91-104`), keeps `put.data` and drops its `match_key` column.
- The unit gathers its result and count events with `install_providers("export", ...)` and a `CardRowBuffer`, as
  `cli.observe_run` does (`cli.py:442`), drains the buffer into its own lake and reads the rows back.
- The peak of a unit is `peak_rss_mb` of its process at its end (`runs/memory.py:27`), as bytes. That function
  gives None on Windows, and the manifest then holds None.
- `main` reads its limits with `host_limits`, and the free memory of each admission as decision 13 says. It
  starts one child process for a key process and for a unit, with `OMP_NUM_THREADS`, `NUMBA_NUM_THREADS` and
  DuckDB `threads` at 1, and a time limit for a unit of four times its predicted seconds plus 300 s.

**Also run:** `tests/unit/test_card_rows.py`.

## Task 9: The fan-out and the delegation object

This task has three parts. Each part uses the step pattern on its own tests, so each has a red run that a person
can read.

**Files:**
- Create: `src/lakehouse/delegate/fanout.py`, `src/lakehouse/delegate/clean.py`, `src/lakehouse/delegate/archive.py`,
  `src/lakehouse/delegate/open.py`, `tests/unit/test_delegate_fanout.py`, `tests/unit/test_delegate_clean.py`.
- Modify: `src/lakehouse/runs/run.py` (`_Run.__init__` :230, `_compute_layer` :1018, `reparse_matches` :1219,
  `run_ingestion` :1302, `_one_run` :1353), `src/lakehouse/cli.py` (`Deps` :198, `_run` :771, `_reparse` :810),
  `pyproject.toml` (the wheel `force-include`).
- Test: `tests/unit/test_delegate_run.py`, `tests/e2e/test_delegate_local.py`.

**Interfaces.** `open_delegation` as in "Interfaces", and:

```python
# delegate/archive.py
def code_archive(root: Path | None = None) -> tuple[bytes, str]: ...  # (tar bytes, code id); kept for the process

# delegate/clean.py
def blocked(listing: Sequence[StoredObject], code_id: str, step: str) -> bool: ...
def block(store: StagingStore, code_id: str, step: str, cards: Sequence[str]) -> None: ...  # the block first
def to_delete(listing, *, code_id, entry, plans: Sequence[MatchPlan], no_plan: Sequence[int], lake_matches,
              run_id: str) -> list[str]: ...

# delegate/fanout.py
class JobDelegation:  # implements `Delegation`
    def __init__(self, config: DelegateConfig, storage: Storage, ports: Ports,
                 *, sleep: Callable[[float], None] = time.sleep, clock: Callable[[], float] = time.monotonic) -> None
```

`run_ingestion`, `reparse_matches`, `_one_run` and `_Run` get the parameter `delegation: Delegation | None = None`.
`cli._run` and `cli._reparse` give `open_delegation(settings, storage, env)` (decision 29). `Deps` gets the field
`open_delegation`, so a CLI test gives its own. `_Run._compute_layer` gives `run_compute` the delegation object and
`record_now`: a function that calls `self.checkpoints.now("delegate_launch")` (decision 32).

### Part A: the archive, the clean rules and the wiring

- `test_archive_is_stable` (T22): two calls on one tree give the same bytes; a changed byte of one module gives another
  code id; the archive holds `pyproject.toml`, `uv.lock` and no `__pycache__`
- `test_release_files_are_package_data`: the `force-include` of `pyproject.toml` maps `pyproject.toml` and `uv.lock`
  to `lakehouse/_release/`; `code_archive` finds the two files in a folder that is laid out as an installed package
- `test_clean_rules` (T13): one case for each rule of spec D13: a result and an archive of another code id; a result
  whose key the lake holds; a result whose key is not the present key; a run part of an earlier run; a stored part of
  another address; a stored part of a match that left the lake. `out/proofs/` is never in the list
- `test_clean_keeps_a_match_without_a_plan` (T44): the stored part and the results of a match in `no_plan` are not in
  the list
- `test_run_gives_the_delegation_to_the_compute`: `run_ingestion(delegation=x)` reaches `run_compute` for both layers,
  with a `record_now`; with `mode: off`, `open_delegation` gives None and `cli._run` passes None
- `test_reparse_gives_the_delegation_to_the_compute` (decision 29): `reparse_matches(delegation=x)` reaches
  `run_compute` for both layers; `cli._reparse` passes the object of `Deps.open_delegation`
- `test_run_with_no_dbt_step_opens_no_fanout` (review focus 2): `run_ingestion(dbt=None, delegation=x)` ends with no
  call of `x.open`, because such a run has no compute layer (`runs/run.py:875-896`)
- `test_record_now_publishes_a_checkpoint` (decision 32): the `record_now` of a run drains the card buffer and
  publishes one version with the reason `delegate_launch`, also when no match was written since the last publish

**Code.**
- The archive: the files of the `lakehouse` package in sorted order with fixed times and modes, and the two
  release files. A source tree has them beside `src/`; a wheel has them in `lakehouse/_release/`.
- `to_delete` holds the rules of spec D13 and reads no port. `open.py` is the function of "Interfaces".
- The parameter `delegation` goes from the two entry functions through `_one_run` to `_Run`, which both share.

### Part B: the opening

- `test_not_private_stops_everything` (T16): a store that is not private: no `put`, no `launch`, one
  `delegate_not_private` error, the end state `not_private`, and every ask is `NotMine`
- `test_privacy_is_read_before_each_put_and_launch` (spec D13): the store counts its `private` calls: one before each
  `put` and one before each `launch`. A store that stops being private after two puts gets no further `put` and no
  `launch`; one `delegate_not_private` error; the end state `not_private`; every ask is `NotMine`
- `test_wrong_lake` (T13): a mark of another lake: no `put`, no `launch`, `delegate_wrong_lake`
- `test_below_min` (T37): with `min_matches: 4` and three matches that need a job: no `put`, no `launch`, the end state
  `below_min`, no error row; a match with stored results is still served or compared
- `test_no_time`: a budget of 1,199 s: no launch, the end state `no_time`
- `test_job_limits` (T17): `max_jobs` 2: at most two launches. `account_jobs_cap` 40 with 39 other active jobs: one
  launch. Storage use plus the planned upload plus 20 GB above the limit: no `put`, `delegate_unavailable` with the
  cause `storage limit`
- `test_no_launch_token_no_fanout`: `PortUnavailable("token", "open")` from `ports` gives `delegate_unavailable`
  with that phase and cause, and the end state `unavailable`; the run itself starts and computes locally
- `test_blocked_step_does_not_start` (T30): with a block object: `delegate_blocked` warning, no launch, the end state
  `blocked`. With another code id the fan-out starts, and no result of the old code id is taken
- `test_clean_cancels_jobs_of_an_earlier_run` (T13): an active job with the label of this lake and another run id is
  cancelled; a job of another lake is not
- `test_staged_part_is_not_uploaded_again`: a stored part whose manifest the store holds gives no `put`
- `test_fanout_keeps_its_two_reads`: inside an open fan-out, `ACTIONS_INPUT_READ` or `HOME_TEAM_READ` is hashed once for
  a match; after the close it is hashed again
- `test_budget`: soft deadline in 11,050 s, share 0.5: budget 5,525 s; with no soft deadline: `fanout_seconds`; never
  above `fanout_seconds`
- `test_opening_records_its_launches_at_once` (decision 32): `record_now` is called once after the launches and before
  `open` returns; an opening with no launch does not call it; a new launch after `mount_failed` calls it again
- `test_opening_that_raises_cleans_up` (T50, decision 33, review focus 8): three cases. A `record_now` that raises
  `OSError`: each launched job gets one `cancel`; finished spans hold the `launched` rows, the `ended` rows and a
  fan-out row with the end state `failed`; after the call `ACTIONS_INPUT_READ` is hashed again for a match; the
  `OSError` leaves `open`. A `record_now` that raises a type of `FATAL`: the same clean-up, and that exception
  leaves. A `cancel` that raises for the first job: each other job still gets its `cancel`, the memo block is left,
  and the first exception leaves
- `test_opening_that_raises_before_a_launch`: an exception of `plan_step`: no `cancel`, no `put`; the memo block is
  left; the exception leaves `open`

**Code.**
- `open`: `entry_for`; the block and the privacy; the lake id and the owner mark; the budget from the control; the
  nested `kept_hashes(entry.kept_reads)`; `plan_step`; `to_delete` and the deletes; the listing of valid results;
  the start conditions of spec D5; the storage and the account checks; the archive; the staging with its budget;
  `pack`; one job file and one launch for a job; then the job span of the launches and `record_now`.
- `open` is all or nothing (decision 33). One `try` holds every step from the entry into the nested memo block.
  When an exception leaves it, the clean-up comes first: one `cancel` for each launched job, the jobs span of
  the `ended` rows whose state is final, the end of the fan-out span with its end state, and the exit of the
  memo block. Each clean-up step has a guard of its own, which logs the class name of a failure. Then the first
  exception goes on.
- The fan-out uses its two ports through `private_ports` (Task 4), so each `put` and each `launch` reads the
  privacy first. `NotPrivate` becomes `delegate_not_private` and ends the fan-out.
- Each `PortUnavailable` becomes `delegate_unavailable` with its phase and cause. Any other exception leaves the
  call and gets `delegate_failed` from the guard of `base.py`.

### Part C: the asks and the close

- `test_first_canary_gets_compare_at_once` (T3): the match with the fewest player rows of each provider and form is
  first in `order`; a tie goes to the smaller match key; its ask returns `Compare` with no sleep
- `test_canary_compared_when_its_units_are_there` (T3, T43): the comparison is made in a later ask; at the close when no
  later ask comes
- `test_fanout_keeps_rows_of_first_canaries_only`: after `compared`, the fan-out holds the `MatchBronze` of each
  compared card of a first canary until its comparison; for a match whose results are there it compares at once and
  holds nothing
- `test_other_match_waits_for_a_pending_comparison` (T46): with the canary's units running, the ask of the next match
  sleeps and polls; it returns `Served` after the comparison passes; `produce` is not needed inside the budget
- `test_uncovered_class_is_compared` (T25): results of another CPU model than the canary's give `Compare`, and the match
  is not served
- `test_canary_that_covers_nothing` (T26): after an `EMPTY` canary, the next match of the class gets `Compare`
- `test_mismatch` (T4): a comparison above the tolerance: one `delegate_mismatch` error; `cancel` for each active job;
  the block object is written before the results of the step are deleted; every later ask is `NotMine`; the end state
  `mismatch`
- `test_refusal_blocks` (T30): a refusal object of a job: `delegate_refused`, block, deletion, as a mismatch
- `test_each_wait_ends` (T18): one case each: a stop request ends the wait within one poll and cancels the jobs; the
  hard deadline raises `ComputeAbandoned`; a job that does not start ends as `not_scheduled` with no new launch; a store
  that raises for `api_outage_seconds` gives `delegate_unavailable` and ends the fan-out; the staging budget gives
  `delegate_stage_limit` with the number of matches; the budget with one job that runs gives `delegate_wait_limit` with
  the number, and no `cancel`
- `test_after_the_budget` (T49): after the end of the budget, an ask makes a comparison whose results are there, and
  serves a covered match with complete results; an ask that needs a wait is `NotMine` at once
- `test_job_classes_and_actions`: `mount_failed`: one new launch of the job. `out_of_memory`: one new launch of the
  unfinished units with one worker. `timed_out` and `other`: no launch, `delegate_job_failed` with the class. A unit
  with a valid result is in no new launch
- `test_storage_check_before_a_new_launch` (T52, decision 11): a job ends as `mount_failed` while the storage use plus
  20 GB is above the limit: no new launch; one `delegate_unavailable` with the cause `storage limit`; the end state
  `unavailable`; every later ask is `NotMine`. With the use below the limit, the new launch follows one read of
  `storage_used_bytes` and one count of the active jobs of the account
- `test_canary_with_no_ask` (T51, decision 2): the first canary of a class gets no ask and no `compared`: when its
  units have results, the fan-out makes no comparison for it and raises nothing; the next match of the class gets
  `Compare`; the match after that is served
- `test_unit_lost_and_raised`: a job that ended with a unit that has no valid result: `delegate_unit_lost`, the match is
  `NotMine`. A `raised` unit: `delegate_unit_raised` with the class name
- `test_rate_limit_doubles_the_poll`: after a rate-limit signal of a port, the sleeps are 60, 120, 240, 300, 300
- `test_a_worker_result_is_served_and_stored` (T1, e2e): on `delegate_lake` with the output rows of the three IDSSE
  matches removed, one delegated run with `FANOUT_TEST_CONFIG` and the folder forms: the first canary is compared; the
  other two IDSSE matches have the source `served`; the lake holds their rows of the three cards, equal to the rows
  before the removal by the rule of spec D9, with the coordinator's key as `source_hash`
- `test_fanout_leaves_no_file` (T19, e2e): on the encrypted lake of `encryptedkit`, a delegated run leaves in the temp
  folder and in the work folder of the run no file that a local run of the same lake does not leave
- `test_empty_is_served_and_stored_results_start_no_job` (T29, e2e): a match whose units are all `empty` is served as
  `empty`; in a second run with the same input and removed output rows, a stored `empty` and a stored `raised` result
  start no job
- `test_unit_that_raises` (T41, e2e): a period whose guard raises: `delegate_unit_raised` with the class; the match goes
  to the local loop, which fails it as a local run does

**Code.**
- `ask`: the rule of spec D9, as the tests give it. The poll is one listing of the fan-out's results and one
  `state` for each active job. While it waits it calls `should_stop` and raises `ComputeAbandoned` when it is true,
  after the cancel on a stop request.
- `compared`: for a first canary, keep the `MatchBronze` of each compared card, and for another entry only its
  kind. For a match whose results are there, compare at once.
- A new launch of a job: first the storage check of the opening, with no planned upload; then the count of the
  active jobs of the account; then the launch, the jobs span and `record_now`. A storage stop ends the fan-out as
  an outage of the store ends it.
- `close`: the last comparisons; the cancel on a stop; the exit of the nested memo; the records of Task 10, with
  the matches of `unasked` and of `no_ask`, and with each `Compare` match whose comparison was not made
  (decision 5).

**Also run:** `tests/unit/test_cli.py tests/unit/test_run_steps.py tests/unit/test_run_compute_stop.py`.

## Task 10: The four tables and their rows

**Files:**
- Modify: `src/lakehouse/runs/history.py` (`TABLES` :55, `create_card_tables` :348, `write_card_rows` :355),
  `src/lakehouse/card_rows.py`, `src/lakehouse/telemetry.py` (the name lists),
  `src/lakehouse/runs/limits.py` (`_TIMING_SQL` :103-168, `check_limits` :182), `src/lakehouse/delegate/fanout.py`.
- Test: `tests/unit/test_run_history.py`, `tests/unit/test_card_rows.py`, `tests/unit/test_telemetry.py`,
  `tests/unit/test_run_limits.py`, `tests/unit/test_delegate_records.py` (create),
  `tests/e2e/test_delegate_local.py`.

**Interfaces.** The four tables as in "Interfaces". `history.DELEGATE_TABLES` is the tuple of the four names;
`history.CARD_TABLES` does not change (decision 7). New names in `telemetry.py`: the spans
`lakehouse.delegate.fanout`, `lakehouse.delegate.match` and `lakehouse.delegate.jobs`; the events
`lakehouse.delegate.source`, `lakehouse.delegate.unit` and `lakehouse.delegate.job`; one attribute
`lakehouse.delegate.<column>` for each column of the four tables that no existing attribute holds.
`card_rows.CARD_SPAN_NAMES` gets the three span names.

- `test_delegate_tables_exist_on_a_lake_that_never_delegated`: `create_card_tables` makes the seven tables;
  `write_card_rows` accepts each of the four names and refuses another
- `test_drain_writes_the_four_tables`: a match span with one source event and two unit events, a jobs span with two job
  events and a fan-out span give the rows of the four tables, with the values of the events and the ids of their spans
- `test_drain_with_no_delegate_row_makes_the_tables` (review focus 2): a drain with card rows only leaves the four
  tables, empty
- `test_many_events` (review focus 5): a close with 130 job rows stores 130 rows; a match with 130 unit events stores
  130 rows; no span of the two kinds holds more than 100 events
- `test_source_rows`: for each answer and cause, the row of each stale card: `served`; `compared`; `local` with each of
  the nine reasons of spec D17
- `test_one_source_row_for_a_card` (decision 5): a first canary whose comparison is made in a later ask, and one whose
  comparison is made at the close, each have one row for a card, `compared`. A `Compare` match that the loop told and
  whose units have no result at the close has one row for a card: `local`, with the reason of its units. A `Compare`
  match of an abandoned visit has no row
- `test_unit_rows_of_a_first_canary`: two cases: the comparison is made in the ask of another match, and at the close.
  In each case the unit rows of the canary are stored, with the match key of the canary and not that of the other
  match
- `test_unit_rows_for_a_result_of_an_earlier_run`: a unit whose result an earlier run made has a row in the run that
  reads it, with the job id of the manifest
- `test_rows_of_the_unasked_matches`: `close(unasked=(k,))` stores one `local` row with the reason `ended` for each
  stale card of the match `k`; a match of `unasked` that has no plan gets the reason `no_plan`
- `test_rows_of_the_matches_with_no_ask` (T51): `close(no_ask=(k,))` stores one `local` row with the reason `no_ask`
  for each stale card of the match `k`; a match of `no_ask` that has no plan gets the reason `no_plan`
- `test_job_rows`: the `launched` rows are in a jobs span that has ended when `open` returns; the `ended` rows are
  stored at the close, with the times, the end class, the rate 0.03 and the date of the rate table
- `test_launched_row_is_in_the_lake_at_the_launch` (decision 32, e2e): a checkpoint policy reads the published
  catalog at each publish (the way of `tests/e2e/test_compute_local.py:325`). The version with the reason
  `delegate_launch` holds the `launched` row of each job. At that time the step has made no visit and no close. So a
  run that is killed in its first wait, and never closes its fan-out, leaves that row
- `test_job_that_outlives_its_run` (T42, e2e): run 1 ends with a job that runs: one `launched` row. Run 2 opens: one
  `ended` row with `launched_run_id` of run 1
- `test_job_that_hf_no_longer_knows` (T48): `state` gives None: an `ended` row with the end class `unknown` and no times
- `test_timing_query_leaves_out_served_visits` (T15): a run with one served and one local visit: the median of the limit
  query is the time of the local visit; `check_limits` gives no timing finding for the served visit
- `test_timing_query_on_a_lake_without_the_delegate_tables` (decision 30): on a lake with the three card tables and no
  delegate table, `check_limits` gives the breaches that the same card rows give on a lake with the seven tables
- `test_records_of_a_delegated_run` (T15, e2e): one run on `delegate_lake` with a served match, a compared match and a
  match whose results the folder store hides: the rows of the four tables say `served`, `compared` and `local` with
  `unit_lost`; the same run with no card buffer still writes the served match, and it stores no row of the four
  tables (review focus 2)
- `test_counts_of_a_served_match` (T28, e2e): for each card, the `input`, `excluded` and `rejected` counts of a served
  visit equal those of the local visit of the same match; the `warning` count is the sum over the units

**Code.**
- The fan-out makes its three kinds of span with `unit_span` of `telemetry.py`, each at the moment of decision 5.
  A match span has the attributes `lakehouse.step` and `lakehouse.match_key`. A span of the match kind or of the
  jobs kind takes at most 100 events; a further span of the same name takes the next 100.
- `CardRowBuffer.add_span` accepts the three span names, and `drain` writes the seven tables.
- `_TIMING_SQL` has two forms. With the table `ops_delegate_matches` in the lake, its `visits` have an anti-join
  on the `served` rows, by run, card and match. Without the table the query is that of today.
- At its opening the fan-out reads the `launched` rows of the lake that have no `ended` row, asks the executor for
  the state of each job, and makes an `ended` event for each job that has ended or that HF no longer knows. A lake
  without the table has no such job.

**Also run:** `tests/unit/test_observability.py tests/unit/test_workflow_service.py tests/e2e/test_dbt_handoff.py`
(background).

## Task 11: The HF form of the two ports

**Files:**
- Create: `src/lakehouse/delegate/hf.py`, `tests/unit/test_delegate_hf.py`,
  `tests/fixtures/delegate/job_records/` (one JSON file for each end class).
- Modify: `pyproject.toml` (the import contracts, lines 167-178), `tests/unit/test_jobs_token_confinement.py`.

**Interfaces.**

```python
STAGING_TOKEN_ENV: Final = "LAKEHOUSE_HF_STAGING_TOKEN"
IMAGE: Final = "python:3.12.14-bookworm@sha256:dbbe4ceb97851e2e5fa83798b239811f871cb743b259ba3563737349f6bcfaa0"
UV_REQUIREMENT: Final = "uv==0.9.28 --hash=sha256:7b8460a2b624d8ab27cb293a2c9f2393f9efc4e36e0fb886a6c2360e23fb48be"
NOT_INSTALLED: Final = ("dbt-core-experimental-parser", "gitignore-parser", "taipy-common", "taipy-gui")


def end_class(stage: str, message: str | None) -> EndClass: ...
def job_command(code_id: str, job_file: str) -> list[str]: ...  # ["sh", "-c", <one text>]
def open_ports(config: DelegateHfConfig, env: Mapping[str, str]) -> tuple[Executor, StagingStore]: ...


class HfExecutor: ...  # Executor; `HfExecutor(config, token, *, api=None, sleep=time.sleep)`


class HfStagingStore: ...  # StagingStore; `HfStagingStore(config, token, *, api=None, sleep=time.sleep)`
```

`open_ports` raises `PortUnavailable("token", "open")` when a token name has no value. The two classes take a
stand-in of `HfApi` in tests. A rate-limit answer raises `PortUnavailable("rate limit", <phase>)`.

This task has one step before the step pattern and one after it.

**Before: the job records** (decision 11). Read the public file of silly-kicks,
`D:\Development\karstenskyt__silly-kicks_ragnarok\tests\scripts\hf_jobs\fixtures\real_jobinfo.json`. This session
changes nothing there. Store one fixture for each of these records: `oom_137`, `mount_401_auth`, one mount record
with a 403, `job_timeout`, `exit_1`, one `COMPLETED` and the `CANCELED` record. A fixture holds the fields `stage`,
`message`, `created_at`, `started_at` and `finished_at`. Shorten each mount message so that it names no bucket and
no namespace. Write the `not_scheduled` fixture from the types of the pinned client, and say so in the file.

- `test_launch_holds_no_token` (T10): with both tokens in the environment under marker values, the launch call has no
  `secrets` argument, and no marker value is in its `env`, its `command`, a label or the bytes of the job file
- `test_launch_call`: the image is `IMAGE`; the flavour, the `timeout` and the `scheduling_timeout` are those of the
  request; `attempts` is 1; the labels are `lake`, `run` and `step`, each `[a-zA-Z0-9_-]{1,100}`; two volumes of the
  bucket: `in/` read-only and `out/` read-write; the namespace of the config
- `test_end_classes` (T11): each fixture gives its class: `out_of_memory`, `mount_failed` for both mount records,
  `timed_out`, `other`, `completed`, `cancelled` and `not_scheduled`; a message that no rule knows gives `other`; an
  active stage gives no class
- `test_token_readers` (T20): the launch token is read in two modules, `schedule/hf_jobs.py` and `delegate/hf.py`; the
  staging token in one; `delegate/hf.py` names no `HF_TOKEN`; with `HF_TOKEN` set and no launch token, `open_ports`
  raises `PortUnavailable`
- `test_pins` (T22): `UV_REQUIREMENT` holds the version of `deploy/job/Dockerfile:8`; `IMAGE` holds a digest; the
  command text holds `sha256sum -c`, `--require-hashes`, `uv sync --frozen --no-dev --no-build --no-install-project`,
  one `--no-install-package` for each name of `NOT_INSTALLED`, and `python -m lakehouse.mask -- python -m
  lakehouse.delegate.worker`; it holds none of `--cores`, `--memory-bytes` and `--write-check-wait-seconds`
- `test_calls_have_timeouts_and_repeats`: a stand-in that fails twice with a 503 and then answers is called three times,
  with a growing pause; a fourth failure raises `PortUnavailable`; each call of the client gets an explicit timeout
- `test_active_counts_every_job_of_the_namespace`: `active` lists the jobs of every label
- `test_storage_used_reads_sizes_only`: `storage_used_bytes` calls no read of a file
- `test_store_reads_into_memory`: `read` returns bytes and gives the client no local path

**Code.** The launch arguments are those of the experiment (`D:\Temp\claude-skunk\scratch\hfdel\spike3\launch.py:
336-360`), which ten jobs proved, with the two limits and the labels of spec D11. `delegate/hf.py` takes the name
of the launch token from `schedule/hf_jobs.py:34`.

**After: the contracts.** Run `uv run lint-imports`. Expected: the contract "Only storage and the HF Jobs
scheduler import huggingface_hub" fails and names `lakehouse.delegate.hf`. Add that module to its
`ignored_imports`. Add two contracts: `lakehouse.compute` does not import `lakehouse.delegate`;
`lakehouse.delegate.worker` and `lakehouse.delegate.unit` do not import `lakehouse.delegate.hf`. Put
`import lakehouse.delegate` into `compute/base.py` for one run of `lint-imports`. Expected: the first new contract
fails. Remove the line and run it again. Expected: every contract passes. The ledger records the three runs.

**Also run:** `tests/unit/test_no_hf_dependency.py tests/unit/test_secret_registry_guard.py`.

## Task 12: Status, doctor and the two commands

**Files:**
- Create: `src/lakehouse/delegate/report.py`, `src/lakehouse/delegate/commands.py`,
  `tests/unit/test_delegate_commands.py`.
- Modify: `src/lakehouse/observability.py` (`JobSpend`), `src/lakehouse/ops/status.py` (:60-198),
  `src/lakehouse/ops/doctor.py` (`CHECKS` :771), `src/lakehouse/ops/doctor_hf.py` (`HF_CHECKS` :197),
  `src/lakehouse/cli.py` (`build_parser` :1264, `Deps` :198).
- Test: `tests/unit/test_status.py`, `tests/unit/test_doctor.py`, `tests/unit/test_doctor_hf.py`,
  `tests/unit/test_cli.py`, `tests/e2e/test_delegate_local.py`.

**Interfaces.**

```python
# delegate/report.py
JOB_SPEND_SQL: Final[str]  # one row for a job: launched run, step, usd, final (decision 24)


@dataclass(frozen=True)
class FanoutReport:
    step: str
    end_state: str
    counts: Mapping[str, int]  # the count columns of ops_delegate_fanouts
    spend: JobSpend | None
    kinds: Mapping[str, int]  # each kind of spec D10 that the run recorded for this step


def delegation_report(conn, run_id: str) -> tuple[FanoutReport, ...]: ...  # () for a lake without the tables
def run_job_spend(conn, run_id: str) -> JobSpend | None: ...


# delegate/commands.py
def prove(
    storage,
    settings,
    config: DelegateConfig,
    *,
    matches: Sequence[int] | Literal["sample", "all"],
    env: Mapping[str, str],
    work_dir: Path,
    out: Callable[[str], None],
    ports=None,
) -> int: ...
def purge(
    storage,
    settings,
    *,
    blocks_only: bool,
    confirm: Callable[[str], str],
    env: Mapping[str, str],
    out: Callable[[str], None],
    ports=None,
) -> int: ...
```

The spend of a job has three cases. An `ended` row with both times: the rate multiplied by `ended_at` minus
`started_at`; this spend is final. An `ended` row with no `started_at` whose class is not `unknown`: 0, because
the job never ran; this spend is final. Every other case has no known run time: no `ended` row, the class
`unknown`, or a `started_at` with no `ended_at`. The spend is then the rate multiplied by the `timeout` of the
`launched` row, and it is not final. So the `launched` row also holds the rate and its date.
`lakehouse delegate prove` has `--match` (repeatable), `--sample`, `--all`, and one option for each key of the
block, with the name of the key (`--bucket`, `--max-jobs`, ...). `lakehouse delegate purge` has `--blocks`. The
typed confirmation of a purge is the name of the bucket.

- `test_status_shows_delegation` (T21): the text has a part "Delegation" with the mode; for the newest run, each fan-out
  with its counts, its end state, its spend and each kind with its count; the JSON form has the key `delegation` with
  the same facts
- `test_status_with_mode_off_and_no_table`: "Delegation: off"; a lake without the four tables gives no error
- `test_reads_on_a_lake_without_the_tables` (decision 30): on a lake with no delegate table, `run_job_spend` gives None
  and `delegation_report` gives `()`
- `test_status_shows_a_block`: a fan-out with the end state `blocked` is shown with the words "blocked for this release"
  and the name of the purge command
- `test_spend_at_most` (T48): a job with no `ended` row and a `timeout` of 7,200 s at 0.03 USD: "at most" and the text
  of `usd_text(0.06)`; a job with the class `unknown`: the same; an `ended` job with a `started_at` and no `ended_at`:
  the same; a job that ran 600 s: the text of `usd_text(0.005)` and no "at most"; a cancelled job with no time, as the
  real record of Task 11: the text of `usd_text(0)` and no "at most"
- `test_doctor_delegate_config` (T21): `mode: off`: ok. `mode: hf` with both names: ok. `mode: hf` with one name absent:
  fail, and the text holds the name and no value
- `test_doctor_hf_staging` (T21): one case each: no bucket: fail; not private: fail; a mark of another lake: fail; a
  block object: fail, with the step; a probe object is written, listed and deleted; the launch token reads the job list;
  equal values of the two tokens: warn; no text holds a value
- `test_new_checks_are_registered`: `CHECK_IDS` holds `delegate.config`; `HF_CHECK_IDS` holds `hf.staging`; each has a
  `proves` text
- `test_cli_delegate_options`: the parser takes each option of `prove`; `prove` with no choice of matches ends with exit
  2; `purge --blocks` reaches `purge(blocks_only=True)`
- `test_prove_takes_the_lease` (T34): with a held lease, `prove` ends with exit 3 and makes no call of a port
- `test_prove` (T34, e2e): on `delegate_lake`: every row equal gives exit 0, and the output names the largest difference
  of `control_fraction` and whether the row order was equal; the results are under `out/proofs/<proof id>/` only; a
  valid result under `out/results/` is not read; the tables and the row counts of the lake are unchanged; the saved
  config has the bytes of before; the lake root has one new object, the lake id; the bucket has the owner mark; the
  proof folder is gone at the end
- `test_prove_finds_a_difference` (T34, e2e): a changed row of the lake gives exit 1 with the match, the card and the
  difference
- `test_prove_refuses_a_match_that_is_not_current`: a match with a stale card is named and not computed (decision 20)
- `test_purge` (T35): with a held lease: exit 3. A wrong confirmation deletes nothing. The right one deletes every
  object, the blocks and the mark. `--blocks` deletes the block objects only. A mark of another lake:
  `delegate_wrong_lake`, nothing deleted
- `test_prove_stops_when_the_bucket_is_not_private`: a store that stops being private after the first put gets no
  further put and no launch; the output names `delegate_not_private`; the exit code is 1

**Code.** `prove` and `purge` take the lease with the pattern of `catalog/cleanup.py` (`_held_catalog`): a
`ConflictError` gives exit 3 (`cli.py`). `prove` uses the planner, the bundle code, `pack`, the ports and
`compare_card`, with the rows of the lake as the local side. Its ports go through `private_ports`, so each upload
and each launch of a proof reads the privacy first (spec D13). Its job file names `out/proofs/<proof id>` as the
result root, and its jobs have the label `proof`. `status` reads through `delegation_report`. `delegation_report`
and `run_job_spend` first ask whether the lake has the table `ops_delegate_fanouts` (decision 30).

**Also run:** `tests/unit/test_clikit.py tests/unit/test_service_cli.py`.

## Task 13: The views, the services and the pages

**Files:**
- Modify: `dbt/models/gold/fct_workflow_matches.sql`, `dbt/models/gold/fct_workflow_runs.sql`,
  `dbt/models/gold/_gold__models.yml`, `dbt/models/gold/_ops__sources.yml`,
  `src/lakehouse/services/workflows.py` (`CardRun` :109, `CardRecord` :142, `CardVisit` :156, `WorkflowStats` :209,
  `_COSTS_SQL` :361, `_VISITS_SQL` :387, `_snapshot_runs` :488, `_cost` :810, the stats :846-862),
  `src/lakehouse/services/runs.py` (`RunService` :259), `src/lakehouse/ui/pages/_workflows_data.py` (:91-102,
  :139-163, :234-239, :301-305, :357-392, :595-619), `src/lakehouse/ui/pages/_monitoring_data.py` (:48),
  `src/lakehouse/ui/pages/monitoring.py` (:90),
  `src/lakehouse/ui/pages/runs.py` (:275), `src/lakehouse/web/public.py` (:62), `tests/support/workflowkit.py`.
- Test: `tests/unit/test_workflow_views_contract.py`, `tests/unit/test_workflow_service.py`,
  `tests/unit/test_workflows_page.py`, `tests/unit/test_monitoring_data.py`, `tests/unit/test_monitoring_pages.py`,
  `tests/unit/test_pages_runs.py`, `tests/unit/test_public_page.py`, `tests/e2e/test_delegate_local.py`.

**Interfaces.** `fct_workflow_matches` gets `computed_in` (`run` or `job`), `unit_seconds` and `cpu_model` (both
null for `run`). `fct_workflow_runs` gets `job_spend_usd`, `job_spend_final` and `served_matches`. `CardVisit` and
`CardRun` get fields of the same names. Each of the six fields is optional: it is None when the view of the lake
has no such column (decision 30). `CardRecord` and `WorkflowStats` get the job-spend fields of "Interfaces", and
`_with_jobs` writes each cost figure of a card. `JobSpend`, `RunService.job_spend` and `spend_line` as in
"Interfaces".
`workflowkit.as_release_before(conn)` gives a test the lake of the release before: it replaces each of the two
views by one without the six new columns, and it drops the four delegate tables.

The page texts are exact (decision 26):
- A served visit: the cells "Build" and "Score" read `in a job`. A new column "Computed in", before "Rejected",
  reads `this run`, or `a job (<unit seconds as a duration>, <CPU model>)`.
- A run row: a new column "From jobs", after "90th pct", reads `none` or `<n> of <m> matches`. "Cost" reads as
  today for a run with no job spend. With one it reads `<today's text> process + <spend> jobs`, and
  `<today's text> process + at most <spend> jobs` when the spend is not final.
- The other cost figures of a card have the form of "Cost", from the one function `_with_jobs(process, spend,
  final)`: "Cost (30d)" and "Avg/Run" of the card table, and the lines "Cost estimate of the last run", "Sum
  over the last 30 days" and "Mean for a run" of the part "Cost Transparency". The spend of "Cost (30d)" and of
  the sum line is the sum of `job_spend_usd` over the runs of the window. The spend of "Avg/Run" and of the mean
  line is its mean over every run of the window. The process part of a mean leaves out a run with no known cost,
  as today. So the two parts of a mean can have different bases: the text names them apart and never adds them.
  Either has "at most" when one run of the window has a spend that is not final. A figure with no spend reads as
  today. On an install with no process cost, a figure with a spend reads
  `<usd_text(0)> (no charge for a local run) process + <spend> jobs`.
- The stats figure "Compute cost (30 days)": with no job spend it reads as today. With one, the figure is the
  `usd_text` of the process cost plus the job spend, after `at most ` when a spend is not final. A process cost
  of None counts as 0 in that sum. Its detail is `<process> process + <spend> jobs, ` and then the detail of
  today. `<process>` is the `usd_text` of the process cost, or `no priced run`.
- The help texts of "Cost (30d)", "Avg/Run" and "Compute cost (30 days)", and the closing text of "Cost
  Transparency", each get two sentences: `The jobs part is the card's share of the run time of its HF Jobs at
  the rate of each job.` and `"At most" means that the end of a job is not known yet, so its whole time limit
  counts.` The closing text starts `The process part is the card's process time at a dated rate.` in place of
  `The figure is the card's process time at a dated rate.`
- The spend line: `... (process time) + <spend> of jobs`, and `+ at most <spend> of jobs`. With no job it is the
  line of today. The line never holds the word "match": the public page has a guard on that word
  (`web/public.py:47-50`).
- A row of a lake of the release before (decision 30): the cells "Computed in" and "From jobs" read
  `not recorded`. Each other cell and each cost figure reads as today.

- `test_view_columns`: the two views have the six new columns with their types; the contract of the models file names
  them
- `test_computed_in` (T39): `job` for a card with a `served` row; `run` for a compared match and for a match of the
  local loop; `unit_seconds` is the sum of the check, build and score seconds of the newest valid attempt of each unit
- `test_median_leaves_out_served_visits` (T39): the median and the 90th percentile of a run are those of the visits that
  the run computed; `served_matches` counts the others
- `test_job_spend_of_a_run` (T39): the spend of a job counts for the run that launched it; two cards share it by their
  unit seconds; with no unit row they share it in equal parts; unit rows that two runs wrote for one result count once
- `test_spend_sql_equals_the_view` (decision 24): on one seeded lake with a job of each case of the spend rule (Task
  12), the sum of `job_spend_usd` over the cards of a run, and its final flag, equal `run_job_spend`
- `test_lake_that_never_delegated` (T39, e2e): after a local run, both views build; `computed_in` is `run` for each row;
  `job_spend_usd` is 0 and final
- `test_views_of_a_delegated_run` (T39, e2e): after the delegated run of Task 10: a served, a compared and a local match
  have the values above
- `test_served_visit_row` (T40): the row of a served visit reads `in a job` twice and `a job (13m 32s, AMD EPYC 7R13)`,
  with the duration as `duration_text` writes 812 s; a local visit reads its durations and `this run`
- `test_run_row_cost` (T40): a card with 0.02 USD of process cost and 0.11 USD of final job spend names both; a spend
  that is not final has "at most"; a run with no job reads as today
- `test_run_row_from_jobs` (T40): `12 of 40 matches`; `none`
- `test_card_costs_with_jobs` (`test_workflow_service.py`): a card with two runs in the window, of 0.02 and 0.04 USD
  process cost and of 0.11 USD final and 0.07 USD not final job spend, and one run before the window with a spend:
  `cost_30d_usd` 0.06, `job_spend_30d_usd` 0.18, `mean_job_spend_usd` 0.09, `job_spend_final` False. With both spends
  final it is True. A card with no job has 0 and True. `WorkflowStats` has the sums of the compute cards. With a
  third run of the window that has no known process cost and no job, `mean_cost_usd` stays 0.03 and
  `mean_job_spend_usd` is 0.06
- `test_cost_figures_name_the_jobs` (T40, review focus 7, `test_workflows_page.py`): for a card with a final spend, a
  card with a spend that is not final and a card with no job: the texts of "Cost (30d)" and "Avg/Run", the stats
  figure with its detail, and the three lines of "Cost Transparency". A card with the process cost 0, the note `no
  charge for a local run` and a job spend names both in each figure, and the stats figure is the job spend
- `test_cost_help_names_the_jobs`: the help texts of "Cost (30d)", "Avg/Run" and "Compute cost (30 days)" and the
  closing text of "Cost Transparency" hold the two new sentences
- `test_snapshot_adds_the_run_columns` (decision 30, `test_workflow_service.py`): after `as_release_before`, the
  snapshot table has the three run columns with null values; on a lake of this release it has the values of the view;
  a lake with no runs view gives the reads of today
- `test_spend_line_with_jobs` (T40, `test_monitoring_data.py`): the three forms of the line; no form holds "match"
- `test_monitoring_page_gives_the_job_spend` (`test_monitoring_pages.py`), `test_runs_page_gives_the_job_spend`
  (`test_pages_runs.py`) and `test_public_page_gives_the_job_spend` (`test_public_page.py`): each page calls `job_spend`
  for the run that it shows, and its text holds the job part of the line. The public page with a job spend passes its
  guard on the word "match"
- `test_services_on_a_lake_of_the_release_before` (decision 30, `test_workflow_service.py`): after
  `as_release_before`, the reads of the runs, the visits and the costs give the rows that they gave before it; each of
  the six fields is None, and so is each job-spend field of `CardRecord` and `WorkflowStats`; `job_spend` gives None;
  the limit report still holds a seeded breach
- `test_page_on_a_lake_of_the_release_before` (decision 30), one test in each of the four page files: after
  `as_release_before`, the Workflows page reads `not recorded` in its two new columns and the texts of today in the
  others, also in each of its cost figures; the Monitoring page, the Runs page and the public page give the spend line
  of today

**Code.** The unit rows are made unique by job, card, match, period and attempt before a sum. `_VISITS_SQL` reads
`v.*` in place of its list of columns, and a row gives each new field with `Mapping.get`. The snapshot of the
runs reads `SELECT *` today (`workflows.py:290`). `_snapshot_runs` then adds each of the three run columns that
the snapshot lacks, inside the guard that it has today for a lake with no view (decision 30). `_COSTS_SQL` gets
`sum(job_spend_usd)`, `avg(job_spend_usd)` and `bool_and(job_spend_final)` over the runs of the window, beside
its two sums of today. So no SQL text names a column that a view of the release before lacks. The page modules
change their data functions only; the layout comes from the page template (`ui/template.py`), which does not
change. `RunService.job_spend` reads through its `catalog` with `run_job_spend`.

**After: the rendered pages.** Start the app on a lake of `pagekit` with one delegated run, in the way of the
evidence of `docs/evidence/2026-11-28-ops-ui/`. Take a full-page picture of the Workflows page of a frame card
and of the Monitoring page. The picture of the Workflows page shows the card table, the stats bar and the part
"Cost Transparency" of a card with a job spend. Compare each with the texts above. Store the lossless pictures in
`docs/evidence/2026-12-29-delegation-ui/`. The owner's visual acceptance is a gate of Task 21.

**Also run:** `tests/unit/test_ui_template.py tests/unit/test_run_limits.py tests/e2e/test_dbt_handoff.py`
(background).

## Task 14: The live test of two real jobs

**Files:**
- Create: `tests/hf/test_delegate_job_hf_live.py`.
- Modify: `pyproject.toml` (the marker list, lines 100-113), `tests/support/secretseal.py` (`OPT_IN_MARKERS` :48).
- Test: `tests/unit/test_suite_secret_seal.py`.

**Interfaces.** The marker `hf_launch`: "launches real HF jobs from this machine; needs
`LAKEHOUSE_HF_JOBS_TOKEN` and `LAKEHOUSE_HF_STAGING_TOKEN`". The text of the marker `hf` becomes "always with
hf_job, hf_space or hf_launch". The test file starts with these markers:

```python
pytestmark = [
    pytest.mark.hf,
    pytest.mark.hf_launch,
    pytest.mark.secrets("LAKEHOUSE_HF_JOBS_TOKEN", "LAKEHOUSE_HF_STAGING_TOKEN"),
]
```

The seal gives a declared secret from the environment of the session or from the credentials file that the
session names (`tests/support/secretseal.py:68-70`), and it fails a test whose required secret is missing. The
file reads the namespace and the scratch bucket from `LAKEHOUSE_DELEGATE_TEST_NAMESPACE` and
`LAKEHOUSE_DELEGATE_TEST_BUCKET`. No file of the repository and no CI workflow sets them. A fixture of the file
fails the test, before a port is made, when one of the two has no value. So a start of the file by mistake
launches nothing, also on a machine whose credentials file holds both tokens.

1. **The seal**, with the step pattern. `test_hf_launch_is_an_opt_in_tier` in
   `tests/unit/test_suite_secret_seal.py`: an inner session with one test that has only the marker `hf_launch`
   and declares the two tokens collects the test, and the seal accepts the declaration. Red: the inner session
   ends with an error for the unknown marker. Then add the name to `OPT_IN_MARKERS` and to the marker list.
2. **Write the live test** `test_two_real_jobs` (T23). A real job is the only red state of this test. It makes
   the synthetic lake of `delegatekit`, opens the real ports and stages one match. Then it makes two launches.
   - Job 1 runs to its end. The test asserts:
     - the bucket is private, and the launch call had no secret;
     - the start line of the job's log names no token (`token_names` is empty) and says `in_read_only: true`.
       The test reads the log with `HfApi.fetch_job_logs` of the pinned client and the launch token
       (decision 27);
     - the log holds the line of the archive check and the line `write check`; the end class is `completed`;
     - each result is valid by the rule of "done", and the joined rows equal the rows of the local step on the
       same lake, by the rule of spec D9;
     - during the uploads and the reads, no new file under the temp folder, the working folder or `HF_HOME` holds
       the bytes of a staged file or of a result (spec U7, U17). The test writes the names and sizes of every new
       file to its record.
   - Job 2 is the same job file with the attempt 2. The test cancels it with the launch token at once after the
     launch. It asserts the stage `ended` with the class `cancelled`, and that the job wrote no result.

   The test writes one record file with the two job ids, the times, the CPU model, the queue time and those
   facts.
3. **Check the selection** with two collect-only runs, which start no test body. Run the helper on
   `tests/hf/test_delegate_job_hf_live.py --collect-only -q`. Expected: one test collected. Run it again with
   `-m "not live and not hf and not bench and not install"`, the selection of CI (`.github/workflows/v2-ci.yml:78`).
   Expected: no test selected and one deselected.
4. The test runs once, in Task 19, behind the owner's yes. Task 19 Step 4 records its first result as it is.

## Task 15: The documents and the version

**Files:**
- Create: `docs/adrs/ADR-023-compute-delegation.md`.
- Modify: `AGENTS.md` (lines 13, 21, 22 and one new line), `TODO.md`, `docs/ops/deploy.md`,
  `docs/ops/troubleshooting.md`, `architecture.dsl`, `architecture.html`, `pyproject.toml`, `uv.lock`,
  `docs/adrs/ADR-006-visibility-and-restricted-root.md`, `docs/adrs/ADR-014-hf-job-control-token-confinement.md`,
  `docs/adrs/ADR-017-tracking-compute-scale.md`, `docs/adrs/ADR-019-calc-layer-telemetry.md`,
  `docs/specs/2026-10-26-v2-ingestion-design.md`, `docs/specs/2026-11-04-v2-calc-layer-tracking-metrics-design.md`,
  `docs/specs/2026-11-05-v2-tracking-compute-performance-design.md`,
  `docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md`.
- Test: `tests/unit/test_docs_install.py`, `tests/unit/test_delegate_constants.py`.

This task uses the step pattern, with step 3 as below and one step after it.

- `test_each_kind_and_check_has_its_entry` (T21): `docs/ops/troubleshooting.md` has an entry for each of the twelve
  kinds of spec D10 and for `delegate.config` and `hf.staging`
- `test_deploy_document_has_both_orders`: `docs/ops/deploy.md` holds the deploy order (release, staging token, settings)
  and the rollback order (`mode: off`, the config without the block, the credentials file without the staging token, the
  older release) of spec D18
- `test_deploy_document_names_reparse_and_the_first_run`: `docs/ops/deploy.md` says that `lakehouse reparse` delegates
  as a run does, and that the new page cells read `not recorded` from a deploy until the first run of the new release
- `test_agents_line`: `AGENTS.md` holds the new line with the five rules of spec D21

**Step 3, the documents.**
- ADR-023 in the form of ADR-021: Status, Context, Decision, Consequences. Then the rejected alternatives of
  spec §10 and a part "Measurements", which Task 19 fills.
- One dated amendment in each document of spec D21, with the sense that D21 gives. The date is the day of the
  commit.
- `docs/ops/deploy.md`: the two orders; the steps of a first use (the bucket, the two tokens, the settings,
  `doctor --hf`, `delegate prove`); the rule that a copy of a lake needs its own bucket (spec K11); the steps for
  the HF install, with `mode: off` until its next deploy (spec D22); `purge` and `purge --blocks`; that
  `lakehouse reparse` delegates as a run does (decision 29); that the new page cells read `not recorded` from a
  deploy until the first run of the new release (decision 30).
- `docs/ops/troubleshooting.md`: one entry for each kind and each check: what it means, what the run did, and
  what the operator does.
- `architecture.dsl`: the staging bucket and the worker jobs. Make `architecture.html` again with the `c4` skill,
  and read the coverage warnings of the assembler.
- `TODO.md`: the summary line of the cycle at the top. Line 5 says that 0.4.3 and 0.4.4 are not deployed; the
  Mac Mini has 0.4.4 since 2026-12-29, so the line is corrected. No item is added to a list.

**After: the version.** Set `version = "0.5.0"` in `pyproject.toml`. Run `uvx uv@0.13.7 lock`, then
`uv lock --check`. Expected: `uv.lock` changes in the version line of `lakehouse` only; the check passes. Read
the diff of `uv.lock`: another changed line stops the work with a report.

## Task 16: Static checks and the test time

1. Run, one after the other and each in the background when it is long: `uv lock --check`, `uv run ruff check .`,
   `uv run ruff format --check .`, `uv run lint-imports`, `uv run pyright`, `uv run python scripts/pip_audit.py`.
   Expected: each ends with exit 0. pyright does not run while a test run is active.
2. Run `uv run --frozen python scripts/compare_locks.py static-part --out
   D:/Temp/claude-skunk/scratch/hfdel/plan/static-branch.txt`, then compare the two files of the scratch folder.
   Expected: no difference (spec G5). A difference stops the work with a report: it names the digested module.
3. Run `pre-commit run --files` on every changed and new file. Expected: every hook passes.
4. Run the helper on `tests/e2e/test_delegate_local.py --durations=15`, in the background. Expected: no failure.
   Write the total time and the fifteen longest tests to the ledger. A total above 10 minutes on the AI-PC is a
   finding for the owner (decision 13).
5. Run the helper on every test file that this plan created or changed, in the background, as one command with
   each file named. Expected: no failure. This is not the default tier: Task 19 and CI run that.

## Task 17: Audit against the spec

1. Read spec §11 line by line. For each line, write to the ledger the evidence of this tree, or "open: Task 19"
   for the lines about the runs, T23 and the constants.
2. Read spec §5.1. For each of T1 to T49, write the test names and the ledger line that shows the red run and
   the green run. A test with no red run is written again from its red state.
3. Read the list "Amends" of the spec header and decision 8. For each file, `git status --short` shows a change,
   or the ledger says why the file needs none. A changed file outside `tests/` that is in neither list is a
   finding.
4. Search the changed files for a deferral: `TODO`, `FIXME`, `later`, `follow-up`. Each hit is a finding.

## Task 18: The implementation review

1. Stage from the repository root with `git add -A v2 TODO.md`: `TODO.md` is a file of the root, not of `v2/`.
   Read `git status --porcelain`. Expected: no unstaged line and no untracked line. Compare the staged paths with
   the files of this plan. A file of the plan that is not staged is a finding, and so is a staged file that the
   plan does not name. Take the tree id with `git write-tree`.
2. Send `/review-impl` to "(Ragna): Reviewer A" and to "(D32): Reviewer B": the spec, this plan, the branch, the
   tree id, the ledger path and the "Review focus" list. Each report goes to `D:\Development\_reviews\`.
3. Verify each finding against the code. Fix it with a test that is seen red first, or answer it with evidence.
   A disagreement between A and B goes to the owner.
4. Send `/re-review` with the new tree id. Repeat until both approve one tree id.

## Task 19: The runs on real data

This task waits for the owner. Each step with a gate asks him by name, in one message of numbered questions when
he is there for several. The Mac rules of "Global constraints" apply to each step. The numbers of each run go
into ADR-023.

1. **Ask the owner** whether he can make the tokens and the files now. With no yes, the work stops here with a
   report of what is done and what waits.
2. **The Mac scratch folder and the default tier.** Gates: the folder
   `/Volumes/Development/lakehouse/hfdel/branch/` on the Mac Mini; the start of the default tier there. Copy the
   staged tree to the folder and run `uv sync --frozen`. Start the default tier of the tree through a wrapper
   script on the Mac, as the runs of the cycle before did, and read its result file. Expected: no failure (spec
   §11). No tier runs on the AI-PC: a guard of the workstation refuses a test run on a folder.
3. **U6.** Gate: one read of six matches of the Mac lake by a scratch script, which writes nothing to the lake.
   Under the time rule of the Mac, compute the keys of the six matches from bundle bytes of the Arrow writer and
   of the DuckDB writer. Expected: the Arrow bytes give the keys of the lake. If not, decision 12 changes the body
   of `table_bytes`, with a red test first.
4. **Run 1 (T23).** Gates: the scratch bucket for run 1; the second credentials file, which the owner writes; two
   job launches, of which the second is cancelled at once. No match data is uploaded. Run `test_two_real_jobs`
   on the Mac Mini with `LAKEHOUSE_CREDENTIALS_FILE`, `LAKEHOUSE_DELEGATE_TEST_NAMESPACE` and
   `LAKEHOUSE_DELEGATE_TEST_BUCKET` set for that command only. Expected: the test passes, and its record says
   that no new file holds staged bytes. A file that holds them stops the work: the owner decides (spec §5.3).
5. **Run 2.** Gates: the staging bucket of the Mac lake; the upload of six matches, with the words that bundles
   hold names of persons and native ids, and that 162 of the 169 matches are private; the job launch of the
   proof; the lease of the Mac lake for its time. Run `lakehouse delegate prove --sample` from the scratch
   folder, with the settings as options. Expected: exit 0; every row equal by the rule of spec D9.
6. **Run 3.** Gates: the upload of the other matches; a launch of at most 12 jobs. Run `lakehouse delegate prove
   --all`. Expected: exit 0. Record every point of spec §5.3 run 3 and the facts of spec D6 for each match.
   A difference above 1e-6 returns spec P6 to the owner.
7. **The constants of run 3.** Set `predict.SECONDS`, `predict.PEAK_BYTES`, `PERIOD_PEAK_SHARE` and
   `stage_seconds` from run 3. Each change has a red test first: the evidence entry of the constant names run 3.
   A value that stays names the measurement that confirms it. Run 3 showed that the peak follows the own rows of a
   unit, so `PERIOD_PEAK_SHARE` goes and `KEY_CHECK_SHARE` comes. The two time limits `layer_time_share` and
   `fanout_seconds` wait for run 4 (spec D14).
8. **The new tree on the Mac.** Run the named test files of each changed module and Task 16 Steps 1 and 2 on the
   AI-PC. Copy the new tree to the Mac scratch folder of Step 2 and run `uv sync --frozen`. Write the tree id of
   the copy to the ledger. Run 4 uses this tree.
9. **Run 4.** Gates: the folder `/Volumes/Development/lakehouse/hfdel/run4/`; a scratch bucket of its own; the
   upload of nine public matches, with the words that bundles hold names of persons and native ids; the job
   launches of one run. Each command sets the variables of the procedure "The rehearsal lake"
   (`docs/ops/deploy.md`) with that folder as `<proof>`, and the credentials file of the proofs.
   1. A scratch script makes the adapter of each of the modules `idsse_public`, `skillcorner_public` and
      `gradientsports_public`, reads its listing and prints the native match ids. It writes nothing to a lake.
      The matches of the run are the three smallest ids of each module, in text order.
   2. `lakehouse init` with the options of the procedure. Expected: `encrypted: true`. Then `lakehouse config
      set`: the filter of each of the three modules with its three ids; `modules.gradientsports_public.active
      true`; `modules.statsbomb_public.active false`; `modules.wyscout_public.active false`.
   3. **The local run:** one `lakehouse run`, with `mode: off`. Expected: the run is `ok`; the lake holds nine
      tracking matches; each of the three cards has the outcome `written` or `empty` for each match.
   4. **The reference.** A scratch script takes the lease of the rehearsal lake. It writes the rows of the three
      output tables to Parquet files under `<proof>/reference/`. Then it removes those rows from the lake, by
      the calls of the helper of `delegatekit` that removes the output rows of a match (Task 5). Expected:
      `lakehouse verify` passes, and the three tables hold no row. Then the script calls `plan_step` and
      `units_of` (Task 5) for each of the two steps. It prints, for each match, its unit form and the cards that
      had rows in the reference. Expected: for each card and each provider, at least two matches with rows have
      the same unit form. A served match with rows needs that: the first match with rows of a class is compared,
      and a class holds the unit form (spec D9). With fewer for a card and a provider, the step stops with a
      report before any upload: the owner decides.
   5. `lakehouse config set`: `active false` for each of the three modules; then `delegate.hf.namespace`,
      `delegate.hf.bucket` and `delegate.mode hf`, in that order.
   6. **The delegated run:** one `lakehouse run`. Expected, by spec §5.3 run 4: the run is `ok`; it lists and
      fetches nothing; a served match has the outcome that the local run gave it; the three tables equal the
      reference by the rule of spec D9; the item counts of the served matches equal those of their visits in the
      local run; `ops_delegate_matches` says `served`, `compared` or `local` for each card; for each of the three
      cards and each of the three providers, at least one match has the source `served` and the outcome
      `written`. With fewer for a card and a provider, the write path is not proven for that pair, also when
      every other point holds: a result of another CPU model is compared, and a match with a lost unit goes to
      the local loop. The run is then not accepted. The step reports the rows of `ops_delegate_matches`,
      `ops_delegate_units` and `ops_delegate_jobs` that say why, and it stops. A repeat of run 4 has new
      launches, so it needs the owner's yes.
   7. **A further run:** one `lakehouse run`. Expected: each card of each match is `done`, or `empty` where it
      was `empty` in the delegated run, because an `empty` card stores no row; no job starts, because a stored
      `empty` result serves such a card (T29); the job spend of the delegated run is final.

   A fetch of a public module that fails in the local run stops the step with a report: the owner decides.
10. **The time limits.** Set or confirm `layer_time_share` and `fanout_seconds` from the fan-out times of run 4
    and the job times of run 3. Each change has a red test first, as in Step 7.
11. **Clean up.** Gates, each by name: the deletion of the scratch bucket of run 1 and of run 4; the removal of
    the two Mac folders of this task.

## Task 20: The review of the changes of Task 19

1. Run Task 16 again on the new tree.
2. Gate: the start of the default tier on the Mac Mini for the new tree. Expected: no failure.
3. Stage again as in Task 18 Step 1. Send `/re-review` to A and B with the new tree id, the diff against the tree
   of Task 18 and the records of the runs. Repeat until both approve one tree id.

## Task 21: The commit, the pull request and the merge

Each step with a gate asks the owner by name and waits for his yes.

1. **The final review.** Run `mad-scientist-skills:final-review` on the staged tree. Fix a Critical or a High
   finding with a red test first; such a fix returns to Task 20.
2. **The visual acceptance.** Gate: the owner looks at the pictures of `docs/evidence/2026-12-29-delegation-ui/`
   and accepts the two pages.
3. **The commit.** Show `git status --short` and `git diff --cached --stat`. Expected: the staged tree has the
   tree id that both reviewers approved, and no file is unstaged or untracked. Gate: one commit of the staged
   files on `feat/v2-hf-compute-delegation`, with a Conventional Commits message that ends with the attribution
   line.
4. **The push.** Gate: the push of that branch.
5. **The pull request.** Gate: a draft pull request into `main`. Its text holds no address of a person and no IP.
6. **CI.** Wait for the checks of the pull request. A failure is investigated at its root, fixed with a red test,
   and returns to Task 20. A further commit or an amend, and its push, each need their own yes. The merge is a
   squash, so `main` gets one commit.
7. **The merge.** Gate: the pull request marked ready, and its squash merge. No other kind of merge.

## Task 22: After the merge

1. Wait for the CI of `main`. No Mac step and no job before it is green.
2. **The deploy.** Gate: the deploy of the merge commit to the Mac Mini, by the procedure of `docs/ops/deploy.md`.
   The owner then adds the two token names to the credentials file of the install and removes the second file.
3. **The switch.** Gate: the change of `delegate.hf.namespace`, `delegate.hf.bucket` and `delegate.mode` in the
   saved config of the Mac lake. Then `lakehouse doctor` and `lakehouse doctor --hf`. Expected: `delegate.config`
   and `hf.staging` are ok, or `hf.staging` warns for equal token values in the interim.
4. **Run 5.** Read the next two nightly runs, read-only, after 08:30Z. Expected: no job, no upload, and a run
   time below the 504 s of spec R10 by about the cost of one hash pass. Report the numbers to the owner, and ask
   him where they are recorded: ADR-023 gets them in a commit that he approves.
5. **Close.** Update the memory note of the cycle. Ask the owner about the removal of the Mac folders `hfdel` and
   `dep2`. Delete the ledger folder of this plan.

## Owner gates of this plan

| Gate | Task |
|---|---|
| The approval of this plan and of spec revision 8 (decisions 8, 10, 17, 18, 19, 26, 27, 29, 30, 32) | before Task 0 |
| The Mac scratch folder for the code of the branch; the start of the default tier there | 19 Step 2, 20 Step 2 |
| One read of six matches of the Mac lake by a scratch script | 19 Step 3 |
| The scratch bucket of run 1; the second credentials file; two job launches, the second cancelled at once | 19 Step 4 |
| The staging bucket of the Mac lake; the upload of six matches; the launch of the sample proof | 19 Step 5 |
| The upload of the other matches; the launch of at most 12 jobs | 19 Step 6 |
| The Mac folder of run 4; its scratch bucket; the upload of nine public matches; the launches of one run | 19 Step 9 |
| A repeat of run 4, with its launches, after a result that is not accepted | 19 Step 9 |
| The deletion of each scratch bucket; the removal of each Mac folder | 19 Step 11 |
| The visual acceptance of the two pages | 21 Step 2 |
| The commit; the push; the pull request; the squash merge: each its own yes | 21 Steps 3, 4, 5, 7 |
| The deploy to the Mac Mini; the change of the settings | 22 Steps 2, 3 |
| The removal of the Mac folders `hfdel` and `dep2` | 22 Step 5 |

A reviewer message, a green test run and a finished task are not a yes of the owner.

## Self-review of the author

**Spec coverage.** Each design item has its task.

| Spec | Task | Spec | Task |
|---|---|---|---|
| D1 package, ports, contracts | 4, 11 | D13 staging store | 4, 9, 12 |
| D2 where the run asks | 2, 9 | D14 limits | 3, 4, 8, 9 |
| D3 answers, guard | 2, 7 | D15 waits, budget | 9 |
| D4 planner | 5 | D16 one hash pass | 1, 6, 9 |
| D5 start conditions | 9 | D17 records, cost | 10, 12, 13 |
| D6 units | 5 | D18 settings | 3, 15 |
| D7 bundle | 6, 9 | D19 status, doctor, commands | 12 |
| D8 worker | 8 | D20 archive, packages | 9, 11 |
| D9 comparison | 7, 9 | D21 rules and records | 15 |
| D10 kinds | 2, 9, 15 | D22 HF install | 15 |
| D11 executor, job | 9, 11 | D23 pages | 13 |
| D12 tokens | 3, 11, 15 | §5.3 runs 1 to 5 | 19, 22 |

**Tests.** T1, T2, T31, T43: Task 2. T36: Task 3. T13, T22: Tasks 4, 9, 11. T5, T6, T7, T32: Task 5. T9, T14,
T33: Tasks 1, 6, 8. T24, T26, T27, T47: Task 7. T8, T12, T17, T38, T45: Task 8. T3, T4, T16, T18, T19, T25, T29,
T30, T37, T41, T44, T46, T49, T50, T52: Task 9. T51: Tasks 2, 9, 10. T15, T28, T42, T48: Tasks 10, 12. T10, T11,
T20: Task 11. T21, T34, T35: Tasks 12, 15. T39, T40: Task 13. T23: Tasks 14, 19.

**Not verified in this plan, by the spec's own text.** Run 3 measures U2, U3, U12, U13, U18, U19, U21, U22 and
U25. Run 1 shows U7, U17 and U20. Task 19 Step 3 closes U6. U8, U9 and U10 need the fine-grained tokens, which
the interim does not have (spec P9, P15); they stay open in ADR-023 by name.

**Points that the reviewers should test first.** The one ask, and the settled results that `compared` gets
(decision 1). The three kinds of span, each ended when its facts are complete (decision 5). The checkpoint at a
launch (decision 32). The services on a lake of the release before (decision 30). The rehearsal lake of run 4 and
the three changes of spec revision 6 (decisions 17 and 29, Task 14). New in revision 3: the seven cost figures and
the columns that the snapshot adds (decisions 26 and 30). The opening that cleans up itself (decision 33). The
matches with no ask, and the one source event of a card (decisions 2 and 5). The least result of run 4 (Task 19
Step 9) and the five changes of spec revision 7. New in revision 4: the free memory without the file cache, and
the start of a unit when nothing runs (decision 13). The unit form in the check before the upload of run 4 (Task
19 Step 9). The two changes of spec revision 8.

## Dispositions of the review findings

Round 1, 2026-12-29, revision 1 (sha256 `6d795cb2...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-A.md` and `...-plan-B.md`. Both: REQUEST CHANGES.
"A-n" is `DEL-PLAN-n` of Reviewer A, "B-n" of Reviewer B. The author verified each finding against the code at
`0905299f`. Every finding is accepted. No finding of one reviewer contradicts a finding of the other.

| Finding | Disposition |
|---|---|
| A-01, B-08 | Fixed. The services read a lake of the release before; a new cell reads `not recorded` (decision 30) |
| A-02, B-05 | Fixed. One ask, in the first try; a served match has one try, by the rule of `_settle` (decision 1) |
| A-02, B-06 | Fixed. `compared` gets the settled result of each card, once; a `DONE` covers nothing (Tasks 2, 7) |
| A-03, B-03 | Fixed. The package ends spans of its own; two tests hold the unit rows of a first canary (decision 5) |
| A-04, B-10 | Fixed. The staging names `v2` and `TODO.md`; a step compares the staged list with the plan (Task 18) |
| A-05, B-01 | Fixed. Run 4 uses a rehearsal lake of public matches; spec revision 6 (decision 17, Task 19 Step 9) |
| A-06 | Fixed. Three test options of the worker, never in the job command; the source of the peak (decision 13) |
| A-07 | Fixed. The privacy is read before each upload and each launch, also in `prove` (Tasks 4, 9, 12) |
| A-08, B-12 | Fixed. T23 has two launches; the test reads the log with the pinned client (decision 27, Task 14) |
| A-09 | Fixed. Run 4 uses the tree with the constants of run 3; two limits wait for run 4 (Task 19 Steps 7 to 10) |
| A-10, B-07 | Fixed. A reparse delegates as a run does; spec D2 in revision 6 (decision 29; Tasks 9, 15) |
| A-11 | Fixed. A match that is visited after a guarded failure gets rows with the reason `ended` (Tasks 2, 10) |
| A-12 | Fixed. The check seconds go on the recorder of each try (Task 2) |
| A-13 | Fixed. The fan-out gets a `LocalFailure` with a class name and never an exception object (decision 1) |
| A-14, B-09 | Fixed. The secret declaration; the marker in the seal; a selection check that starts no test (Task 14) |
| A-15 | Fixed. Task 9 has three parts, each with its own red run |
| B-02 | Fixed. `delegate_lake` has three IDSSE matches; a test stores rows that a worker made (decision 31, Task 9) |
| B-04 | Fixed. A launch is recorded and published at once, with a test of the published version (decision 32) |
| B-11 | Fixed. `test_public_page.py` is in the lists; each page has its own job-spend test (Task 13) |
| A, job records | Taken. The fixtures come from the public file of silly-kicks; no message is sent (decision 11) |

Three findings change the approved spec: A-05 with B-01 (run 4), A-08 (run 1 has two launches) and A-10 with B-07
(a reparse delegates). Revision 6 of the spec holds these three changes and no other. The reviewers read it with
this revision, and the owner approves both together.

The author found two more points during the verification. Task 12 changes `observability.py`, which no list
named: decision 8 names it now. The module `gradientsports_public` gives public matches of the third provider, so
run 4 has matches of all three providers and needs no private match.

Round 2, 2026-12-29, revision 2 (sha256 `96132494...`) with spec revision 6 (sha256 `8abb4098...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-r2-A.md` and `...-plan-r2-B.md`. Both: REQUEST
CHANGES. Both closed every finding of round 1 and accepted the three changes of spec revision 6. The numbers go
on from round 1: A-16 to A-22 and B-13 to B-17. The author verified each finding against the code at `0905299f`.
Every finding is accepted. No finding of one reviewer contradicts a finding of the other.

| Finding | Disposition |
|---|---|
| A-16, B-13 | Fixed. Each of the seven cost figures of the Workflows page names the job spend (decisions 26, 30) |
| A-17, B-16 | Fixed. An opening that raises cancels its jobs and leaves its memo block (decision 33; Task 9) |
| A-18 | Fixed. Run 4 needs a served match with rows for each card and provider, or it stops (Task 19 Step 9) |
| A-19 | Fixed. A run with no dbt step opens no fan-out; the test names a run with no card buffer (Tasks 9, 10) |
| A-20 | Fixed. A stale card has one source event in a run; the answer `Compare` makes no span (decision 5) |
| A-21 | Fixed. Such a match goes to `close` as `no_ask` and gets a row; its class gets "compare" (decision 2) |
| A-22 | Fixed. A start time with no end time gives no known run time: "at most" the `timeout` (Task 12) |
| B-14 | Fixed. The storage check runs again before each new launch, with a test (decision 11; Task 9 Part C) |
| B-15 | Fixed. The free memory comes from the cgroup, and with the test options from the option (decision 13) |
| B-17 | Fixed. A card that was `empty` is `empty` again in the further run (Task 19 Step 9) |

Six findings change the spec: A-17 with B-16 (D15), A-18 and B-17 (§5.3 run 4), A-21 (D17), A-22 (D17) and B-14
(D14). Revision 7 of the spec holds these changes, the tests T50 to T52 for three of them, and no other change.
The reviewers read it with this revision, and the owner approves both together.

A-16 with B-13 needs a sum of the job spend in SQL. So decision 30 has a new way for the runs: the snapshot table
of the session gets the three columns when the view of the lake lacks them. The rule for the visits query stays.
The author ran one probe for it on DuckDB 2.0.0, in a scratch folder: the statement adds a column to the
temporary table, a second call is no error, and a sum over an absent spend gives null.

Round 3, 2026-12-29, revision 3 (sha256 `bb1f538a...`) with spec revision 7 (sha256 `642110ea...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-r3-A.md` and `...-plan-r3-B.md`. Both: APPROVE, with
no blocking point and no point to fix. Both closed every finding of round 2 and accepted the five changes of spec
revision 7. They gave six notes of the grade "consider": A-23, A-24 and B-18 to B-21. The author verified each.
Revision 4 answers each with a change of the text. So both reviewers look at the diff of revision 4 before the
owner approves.

| Finding | Disposition |
|---|---|
| A-23, B-18 | Fixed. The free memory leaves out the file cache; a unit starts when nothing runs (decision 13) |
| A-24 | Fixed. Decision 5 names the call `compared` as a place of a comparison |
| B-19 | Fixed. The check before the upload of run 4 counts matches of one unit form (Task 19 Step 9) |
| B-20 | Fixed. Decision 33 says that the run ends after a type of `FATAL` |
| B-21 | Fixed. The two parts of a mean can have different bases; the text says so, and a test holds each mean |

Two notes change the spec: A-23 with B-18 (D14) and B-19 (§5.3 run 4). B-20 changes one sentence of D15. Revision
8 of the spec holds these changes and no other.

Round 4, 2026-12-29, revision 4 (sha256 `d3adcf4c...`) with spec revision 8 (sha256 `8eb357f5...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-r4-A.md` and `...-plan-r4-B.md`. Both approved
spec revision 8 and each change of revision 4, and both requested one change of the plan: the same wrong value
of one test. The numbers are A-25 and B-22.

| Finding | Disposition |
|---|---|
| A-25, B-22 | Fixed. `test_cgroup_free_bytes` expects 28 GiB, and 26 GiB with no `memory.stat` (Task 8) |

The error was the author's: 32 GiB minus a use of 4 GiB was written as 30 GiB in revision 3 and again in revision
4. Revision 5 changes that test line, the status line and this entry, and nothing else. The spec does not change.
