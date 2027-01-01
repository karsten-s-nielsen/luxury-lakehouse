# v2: a run delegates the tracking computes to parallel HF Jobs and writes the same rows (compute delegation), design

**Status:** APPROVED by the owner on 2026-12-29 (revision 8), together with plan revision 5. The owner approved
revision 5 first. The review of the plan then changed nine points, in revisions 6 to 8: run 1 has two jobs (T23,
§5.3, §6); run 4 uses a rehearsal lake (§5.3, §6, U15) and has a least result (§5.3); a reparse delegates as a run
does (D2); the storage check before a new launch, the free memory of a worker and the start of a unit when nothing
runs (D14); the jobs of an opening that raises (D15); the reason `no_ask` and the spend of a job with no end time
(D17). T50 to T52 are tests of those changes. Reviewers A and B approved the text of revision 8: sha256
`8eb357f5...` is the reviewed text, before this status line changed. §12 holds the disposition of each finding.
The owner decided P1 to P16 of §9 on 2026-12-29. The plan is
`v2/docs/plans/2026-12-29-v2-compute-delegation-plan.md`. Revision 9 (2026-12-30) holds the changes of the review of
the implementation. After round 1, D5, D7, D8, D10, D11, D14, D15, D17 and D19 are more exact. The owner approved
them, the five non-goals that no earlier question named, and two deviations (P17 to P20). Round 2 changed D5, D7,
D15 and D19 again, with a new time rule for the uploads (D7). The owner approved that text after it (P21).
Revision 10 (2026-12-31) holds the results of runs 1 to 4: the batched upload (D7), the place of a fault in the log of
a worker (D8), the two-part rule for `control_fraction` (D9, decided by the owner as P22), the measured constants
(D14), a worker with no installed project (D20, T12), the corrected records R13 and R17, the rule for `warning` in run
4 (§5.3), the measured cost (§5.4) and the closed points of §8. It also puts results in place of open points in §1, in
G8 and in K12. The owner approved the text of revision 10 on 2026-12-31. Reviewers A and B approved it in round 7:
sha256 `cb09f329...` is the reviewed text, before this status line changed.

**Spec owner:** Karsten. **Author session:** `lakehouse (Skunk): Works`, 2026-12-29.
**Branch:** `feat/v2-hf-compute-delegation`, cut from `main` at `0905299f`. One commit for the cycle. The commit, the
push, the pull request and the squash merge each need the owner's yes.

**Adds:** the package `v2/src/lakehouse/delegate/` (D1), `docs/adrs/ADR-023` (D21), four ops tables (D17), the
config block `delegate` (D18), one secret name (D12), one object in the lake root (D13), the command group
`lakehouse delegate` and two `doctor` checks (D19), tests under `v2/tests/`, and page evidence under
`docs/evidence/` (D23).
**Amends:** the infrastructure modules `compute/base.py`, `compute/input_key.py`, `compute/recorder.py` and
`compute/backend.py` (none is in a skip key, R6); `runs/run.py`, `runs/limits.py`, `runs/history.py`, `card_rows.py`,
`telemetry.py`, `credentials.py`, `config/model.py`, `ops/status.py`, `ops/doctor.py`, `ops/doctor_hf.py`, `cli.py`;
the gold views `fct_workflow_runs` and `fct_workflow_matches` with their source and model files, and the pages
`ui/pages/_workflows_data.py` and `ui/pages/_monitoring_data.py` (D23); `pyproject.toml` (import contracts, package
data, version) and `uv.lock` (version); `deploy/credentials.example`; `docs/ops/deploy.md`,
`docs/ops/troubleshooting.md`, `architecture.dsl`, `architecture.html`, `AGENTS.md`, `TODO.md`; ADR-006, ADR-014,
ADR-017, ADR-019 and four specs, each with a dated amendment (D21). No digested module changes (G5).

Paths in this spec are relative to `v2/`, and `src/lakehouse/` is left out where the package is clear. `TODO.md` is
the file of the repository root.

**Owner words, verbatim:**

- 2026-12-29, the request for the cycle: "for the next cycle, I want to focus on optimizing the existing
  calculations (of any kind). specifically, I want to leverage the ability to run HF jobs, given that cpu-upgrade is
  almost free, and my paid HF account has 1 TB storage (making temporary files easy to store). While v1 runs jobs
  like training on HF (using larger cpu models for more memory and power), I want to utilize an approach very similar
  to silly-kicks, which by now has extensive experience and code for delegating retraining and refitting jobs to HF,
  using up to 25 parallel jobs to complete tasks much faster. While I assume that things like ingestion are mostly
  limited by writing to local space (do check and correct me if I am wrong), things like calculating values of any
  kind should be a shoe in for delegating to a small army of HF tasks. consider options like chaining calculations,
  but for now investigate without making any changes. Reviewer A is running in a silly-kicks repo and should have
  full access to the shared context, so message with any questions. The idea is that it should still be possible to
  run it entirely locally (like on the Mac Mini), but with the option to delegate to HF tasks. Ideally, we can use
  the exact same approach from the v2 HF installation, so the one cpu running the app space does not have to perform
  all calculations either, but can delegate the HF jobs using the same code as the local installations."
- 2026-12-29, on silly-kicks: "silly-kicks is still finishing the harness code, and it also has other changes coming
  that will change the workflow here (strongly types parquet file approach to avoid id comparison issues in numerous
  places)". And: "part of what is coming in the next silly-kicks cycles is the "upload one shared, superset format of
  data that can be reused by multiple calculations, rather than data limited to the specific columns needed by each
  calculation"".
- 2026-12-29, on private data: "I would expect data to be private when we place it in HF space for calculations,
  similar to how silly-kicks utilizes the space (doesn't matter if the match data is public or private, gets uploaded
  the same way)".
- 2026-12-29, on the upload format: "ideally, once ingestion has been done once, we can use that stored format
  directly for the HF data uploads, i.e. there should be no reason to re-do ingestion once silly-kicks and the
  parsers reach a stable state (regardless of what calculations are changed downstream)".
- 2026-12-29, on the unit of work: "another thing to consider is whether matches can be calculated by halves/periods
  rather than entire matches, which would also allow for further parallelization".
- 2026-12-29, after the experiments: "D1:tolerance. D2:periods rather than matches. D3: delegation first." The three
  questions, in the author's words: D1, are the `pitch_control` values of two CPU models compared with a tolerance or
  bit for bit; D2, is the unit of work a match or a period; D3, does delegation come before the silly-kicks upgrade.
- 2026-12-29: "yes, go ahead with spec & plan (and a feature branch when needed)".
- 2026-12-29, the decisions on the points of §9. Two were typed and are quoted there: the job limits (P8) and the
  launch token of the HF install (P9). The others were choices from the options of §9.

**Evidence outside the repository.** The measurements of §3 come from experiments of 2026-12-29 that the owner
approved one by one. Scripts, job records, receipts and logs are in `D:\Temp\claude-skunk\scratch\hfdel\` on the
AI-PC (no match rows are left there). The answers of the silly-kicks session are in
`D:\Development\_handoffs\2026-12-29-v2-hf-delegation-answers-A.md` and `...-answers-A-2.md`. These files are
scratch and can be gone. Each number of §3 that comes from them has the mark [M] (measured in the experiments) or
[SK] (a record of the silly-kicks harness). The plan copies the job records that the tests use into `tests/` (T11).

## 1. Intent

A full recompute of the tracking cards takes 9.2 hours on the Mac Mini and about 22 hours on the HF install (R10).
The work is one scorer on one core, match after match. A silly-kicks upgrade computes every match again, and the HF
install has never finished its cold backfill inside one night.

This cycle lets the run hand that work to parallel HF Jobs. The run stays the only writer of its lake. It sends the
stored input of each stale match to a private staging bucket, starts jobs that hold no token, takes the results back,
checks them against its own skip key, and writes them through the write path of today. For a full recompute, a
model of the job time gives about 23 minutes with 12 jobs, and the jobs cost less than one US dollar (R18). The
hash pass, the first upload and the writes come on top: about 28 minutes for 169 matches (U21).

The same code runs on every install. A local install and the HF install each delegate from the run that holds the
lease. With delegation off, which is the default, a run computes as it does today.

## 2. Goals, non-goals, anti-goals

**Goals.**

- **G1.** With `delegate.mode: hf`, a run computes its stale tracking matches in parallel HF Jobs and writes the rows
  that a local run writes: equal in every column for `shape_graph_labels` and `line_breaking_results`, and equal
  within the tolerance of P6 in `control_fraction` for `pitch_control_values`.
- **G2.** One code path for every install. The coordinator is the run that holds the lease (R8). The worker is one
  module, and the same module runs in a job and in the tests.
- **G3.** Delegation is off by default. With delegation off, the order of the run, the code that computes a match and
  the rows are those of today. The hash memo of G7 is the one change that also applies with delegation off.
- **G4.** Each failure of delegation ends in the local loop of today, for the matches that it concerns, and every
  wait has a limit that leaves the local loop time to work. No failure is silent: each has a named kind in
  `ops_errors`, and `lakehouse status` shows it.
- **G5.** No digested module changes, so no match computes again because of this cycle. Proof: `scripts/
  compare_locks.py static-part` gives the same output on `main` and on the branch (R6).
- **G6.** The unit of work is one period of one match (owner, P2). A match whose data does not meet a condition of
  the split goes as one unit.
- **G7.** A run hashes each of the four frame reads of a match once, with delegation on and off. Today it hashes
  them twice (R5).
- **G8.** Staged data is private. The staging bucket is private, or nothing is uploaded and no job starts. A worker
  job holds no token and reaches no lake. The coordinator writes no input file and no result file to its disk. Run 1
  of §5.3 showed that the Hub client writes neither (U7, U17).
- **G9.** The input of a match is uploaded once. Its address comes from the input content, not from a code version,
  so a change of a calculation causes no new upload and no new ingestion (owner, P5).
- **G10.** The run records where each delegated row was computed, on which CPU model, in which job and at what cost.
- **G11.** Each measured limit that the design relies on is a constant with a test that names its evidence.
- **G12.** A delegated run is judged like a local run: the item counts of a served match equal those of a local
  visit, so the quality limits see every match. No ops page shows a job-computed match as a fast local compute, or
  a cost that leaves out the jobs (D23).

**Non-goals.**

- **N1.** The five SPADL steps stay in the coordinator (owner, P17). A SPADL visit takes 1.6 to 2.7 s on HF, and the
  full SPADL work of the HF lake is 169 s (ADR-017:221; R11). A fan-out costs more than it saves.
- **N2.** Ingestion and parsing are not delegated (owner, P17). The parsers change with the silly-kicks upgrade, and
  resolution needs every match (R12).
- **N3.** The silly-kicks upgrade and the typed files are a later cycle (owner, P3).
- **N4.** No step is restructured (owner, P17). One frame build for all three outputs needs `line_breaking` in the
  step group, which changes a digested module and computes every match again. It belongs to the cycle that re-keys
  (P7).
- **N5.** The rule that the HF lake holds public data only does not change (D21; owner, P17).
- **N6.** The ops Space starts no job and collects no result (owner, P17). It computes nothing today (R8).
- **N7.** No local process pool as a second mode (owner, P10).
- **N8.** No timing limits for delegated units; the run records their times (owner, P12).
- **N9.** `TODO.md` V2-1, the write pattern of the ingest match loop, is not part of this cycle (owner, P13).
- **N10.** The HF install does not start to delegate in this cycle (owner, P14).

**Anti-goals.** Each is a failure of the cycle, also when every test is green.

- **A1.** A row in a lake that differs from the row of a local run by more than the rule of G1, with no error. This
  includes a row that is served with no passed comparison of its class, and a stored result that outlives the code
  that made it.
- **A2.** A worker job that holds a token, or a job or a second process that writes a lake.
- **A3.** Match data in a public place, in a place that two lakes share, in a log, or in a file on the disk of a
  coordinator whose lake is encrypted.
- **A4.** A quiet night with delegation on that hashes a read twice, starts a job or uploads a file. The one
  permitted extra cost against delegation off is the planner's skip lookups and one listing of the bucket, and run
  5 of §5.3 measures it.
- **A5.** A skip key that changes by accident.
- **A6.** A number of jobs or a storage use with no limit.
- **A7.** A unit that counts as done because a job reports success.
- **A8.** A wait for a job or for an API that holds the run until its deadline, so that no local work is done.

## 3. Current state, with evidence

All facts were read at `0905299f`. [M] and [SK] are defined in the header.

**The compute seam.**

- **R1.** `run_compute` runs the steps of one layer (`compute/base.py:826-902`). `finish` calls it twice: dbt full,
  layer 1, dbt `+fct_actions`, layer 2, dbt `+fct_tracking_metrics` (`runs/run.py:863-900`, `:1018-1033`). The
  registry order is five SPADL steps, the group `TRACKING_FRAME_METRICS` (layer 1) and `LINE_BREAKING` (layer 2)
  (`compute/registry.py:32-40`).
- **R2.** Both tracking steps are frozen dataclasses in `compute/tracking_steps.py`. Each makes its `produce`
  function inside `__call__` as a closure and gives it to the loop of `base.py` with fixed arguments (`:160-207`,
  `:266-301`). So no code outside that module can replace `produce` or add an argument to the loop call.
- **R3.** The loop `run_per_match_group` (`base.py:614-693`) visits a match in one span. `_one_try` calls `produce`
  and settles each member (`:490-534`): `_settle` writes a `MatchBronze` through `_write_match_bronze`, counts the
  rows and tells the result (`:536-586`). After the span, `control.on_written()` asks the run for a checkpoint
  (`:676-678`). A single step uses the same loop (`run_per_match_bronze`, `:294`).
- **R4.** The skip key of an output is a SHA-256 of the content hashes of its declared reads and a static part: a
  digest of the listed code modules, ten library versions and the numba flag (`compute/input_key.py:197-200`,
  `:237-247`, `:286-301`). It holds no CPU model and no operating system.
- **R5.** `pitch_control` reads the four `FRAME_INPUT_READS` and `HOME_TEAM_READ`; `shape_graphs` reads the four;
  `line_breaking` reads the four and `ACTIONS_INPUT_READ` (`tracking_steps.py:74-77`, `frames.py:64-89`,
  `input_key.py:71-81`). The group hashes the four in layer 1, and `line_breaking` hashes them again in layer 2
  (`tracking_steps.py:167`, `:271`).
- **R6.** The digested modules are `compute.frames`, `compute.control`, `compute.tracking_steps`,
  `compute.pitch_control`, `compute.shape_graphs` and `compute.line_breaking` (`tracking_steps.py:66-72`). The
  modules `base`, `input_key`, `reads`, `recorder`, `backend`, `tuning` and the bronze writers are infrastructure
  (`input_key.py:166-181`). `scripts/compare_locks.py static-part` prints the static part of each card (`:17`).
- **R7.** A visit records four phase times (`check`, `build`, `score`, `write`) on a recorder (`compute/recorder.py:
  42-99`). `ops_card_matches` holds them for each card of each visited match and has no machine column
  (`runs/history.py:163-181`). `ops_card_runs` holds the platform, the instance type, the CPU model and a rate for
  each card run (`:190-219`). The timing limits compare a run with earlier runs of the same platform, instance type,
  backend, library versions and code digest (`runs/limits.py:103-168`). The card cost is the rate of the run's
  platform multiplied by the process time (`dbt/models/gold/fct_workflow_runs.sql:161-163`).
- **R8.** The run holds the lease from its first act to its end. A thread renews it every 60 s (`storage/lease.py:
  95-96`, `:637-642`). A wait of 30 to 90 minutes inside a compute step breaks no lease rule while that
  thread runs. The ops Space computes nothing; the scheduled job does (`docs/ops/deploy.md:438`).
- **R9.** Deadlines: `ComputeControl.for_layer` gives layer 1 a hard deadline of the budget minus the finish reserve
  and the layer-2 reserve, and a soft deadline one worst match earlier (`compute/control.py:59-81`). Defaults: budget
  21,300 s, layer-2 reserve 7,200 s, worst match 1,950 s (`config/model.py:194-198`). A match that starts before the
  soft deadline can run to the hard deadline; past it the visit is abandoned and counts as deferred (`base.py:
  512-514`, `:671-675`).

**Where the time goes.** [M], from the lakes and from ADR-017.

- **R10.** Full tracking recompute: Mac Mini 9.2 h for 169 matches (three runs); HF `cpu-basic` 21.8 h for 91
  matches (seven runs). A quiet night: Mac 504 s, of which 436 s are skip checks; HF 20.9 min, of which 17.6 min.
  One hash pass for the four frame reads costs up to 198 s on the Mac and 446 s on HF.
- **R11.** Per phase, the largest match of each provider, one core, cpu-upgrade x86 and Mac (s):

  | | Gradient Sports | IDSSE | SkillCorner |
  |---|---|---|---|
  | key | 7.1 / 4.6 | 4.5 / 3.2 | 1.9 / 1.5 |
  | frame build | 13.9 / 7.0 | 9.8 / 3.7 | 5.6 / 2.4 |
  | `pitch_control` | 366 / 120 | 249 / 80 | 108 / 33 |
  | `shape_graphs` | 1,133 / 328 | 584 / 184 | 247 / 79 |
  | `line_breaking` | 9.4 / 3.1 | 5.5 / 2.2 | 2.2 / 0.9 |

  The two frame scorers are more than 97 % of the work. The frame build is about 1 %.
- **R12.** The owner asked whether ingestion is limited by writes. It is not. In the clean rebuild of 91 matches on
  HF, parsing is 60 % of the span time, fetching 23 %, the raw archive 8 %, the bronze write 5 % and the commit 4 %.
  A normal night ingests no new match.
- **R13.** The Mac lake holds 169 tracking matches: 64 Gradient Sports (3.8 M to 5.6 M player rows), 7 IDSSE (3.0 M
  to 3.6 M) and 98 SkillCorner (0.8 M to 1.4 M). 162 of the 169 are private. The first text of this record had two
  times the rows for Gradient Sports; run 3 corrected it with the counts of the planner.

**What the experiments proved.** [M], spikes 1 to 8 of 2026-12-29.

- **R14.** A bundle of the match's rows of the base tables that the declared reads use (16 tables in the Mac lake),
  the view definitions and nothing else reproduces the skip keys, the frame and the three outputs. 14 tables are
  cut by `list_contains([record keys]::BIGINT[], match_key)`, `spadl_actions` by `canonical_match_key`, and
  `ops_canonical_pointers` goes whole (3,741 rows, 0.1 MB). The worker attaches an in-memory database as `lake`,
  makes each table from its file and makes the 10 views in their creation order. No view needs a row of another
  match. Bundle sizes: 74.4 / 36.3 / 11.7 MB for the largest match of each provider; the export takes under 2 s.
- **R15.** A cpu-upgrade job has 8 CPUs by cgroup quota and 32 GB (`os.cpu_count()` says 64). One process uses one
  core. Whole match on one core: 1,533 / 856 / 368 s. Peak memory of one process: 6,408 / 4,137 / 2,311 MiB.
  Several processes in one job cost 0.966 to 1.157 of the time alone; with 8 processes the mean is 1.10. So all 8
  cores are usable and memory is the limit. Between two jobs, the largest Gradient Sports match differed by 21 %
  (1,385 to 1,681 s). One phase of one unit in a mixed job was 1.37 times slower than alone.
- **R16.** A job that mounts one private bucket twice (read-only input, read-write output) works with no token in
  the job. The job is ready 18 to 32 s after its creation with a plain Python image by digest, a code archive from
  the bucket and `uv sync --frozen`.
- **R17.** `shape_graphs` and `line_breaking` are equal in every row on the Mac and on the AMD hosts, for the largest
  match of each provider. `pitch_control` is not: 2.6 % to 13.4 % of the values differ between the Mac and x86, almost
  all in the last bit; the largest difference is 2.6e-7 on a fraction of 0 to 1 (one SkillCorner match of 98), 2.0e-8
  (Gradient Sports) and 3.6e-10 (IDSSE). AMD against AMD: none. Every measured `cpu-upgrade` job ran on one CPU model,
  AMD EPYC 7R13. Intel was measured once: one Gradient Sports match on a `cpu-basic` job, with equal `shape_graphs`
  and `line_breaking` rows and at most 8.6e-10 in `pitch_control` against AMD. The cause of the difference was not
  established here; run 3 established it (U13). `BACKEND_TOLERANCE = 1e-9` is for numba against numpy only
  (`compute/backend.py:24-25`).
- **R18.** Packing model (`spike4`, 30 core-hours for 169 matches): mixed providers in each job, a unit admitted when
  a core is free and the predicted peaks fit in 28 GB. Whole matches: 80 / 40 / 28 / 28 minutes with 4 / 8 / 12 / 25
  jobs. Period units: 64 / 32 / 22 / 18 / 14.5 minutes with 4 / 8 / 12 / 16 / 25 jobs. With the limits of D14,
  Reviewer A's run of the model gives 63.6 / 33.9 / 22.8 / 19.9 / 14.5 minutes. This is a model of the job time
  only: it leaves out the hash pass, the upload, the download and the writes (U21). The seven jobs of the
  experiment cost about 0.12 USD.
- **R19.** Per period, all three outputs are equal to the rows of the whole match, on the three largest matches. The
  period form loads one period of the two tracking tables, builds the frame with the unchanged views and
  `build_match_frame`, and scores. The sum of the period times equals the whole match. The peak of the largest
  period is 0.60 / 0.64 / 0.71 of the whole-match peak on the Mac.
- **R20.** Lake facts for the split (169 matches): period sets `1,2` for 164 matches and `1,2,3,4` for 5; always two
  teams in each period; no period without a keeper of the roster for each team; no action with a null period; two
  Gradient Sports matches have actions in periods with no tracking frames. Every SkillCorner match has ball rows
  with a null period; they reach no frame today. For Gradient Sports and IDSSE, a ball row with a null period
  reaches `astype("int64")` and fails the match today (`compute/frames.py:256-258`; a probe of spike 6 gave
  `ValueError: cannot convert NA to integer`). Whether the lake holds such a match is not on record (U22).
- **R21.** Not proven by the experiments: the worker called the scorers directly (`TRACKING_FRAME_METRICS._score`
  and `line_breaking_values`). No experiment ran a step object in a worker, gave a result to the loop of `base.py`,
  or wrote a delegated row to a lake. §8 lists this and the other open points.

**HF today.**

- **R22.** The scheduled job `lakehouse-ingest` runs in the personal namespace on `cpu-basic` with a timeout of
  21,600 s. Its secrets are `HF_TOKEN`, the two gateway keys and the pining token; it holds no job-control token
  (`docs/ops/deploy.md:430-443`). A change of its secrets needs the job made again.
- **R23.** ADR-014: `HF_TOKEN` is a fine-grained data token. `LAKEHOUSE_HF_JOBS_TOKEN` is a classic token of the
  `write` role, read only in `schedule/hf_jobs.py` and never given to storage. In a personal namespace only a
  classic token manages jobs. A classic `write` token reaches every repository and bucket of the user, also those of
  the organisation (`docs/ops/deploy.md:242-250`). `tests/unit/test_jobs_token_confinement.py:43-60` holds the rule.
  `schedule/hf_jobs.py` creates no job and sends no secret (`:3-5`); with no jobs token it falls back to `HF_TOKEN`
  (`:60-72`). The secret registry gives the places of the jobs token as the ops Space and the workstation
  (`credentials.py:91-96`). No nightly process holds it today.
- **R24.** Only `lakehouse.storage.**`, `lakehouse.schedule.hf_jobs`, `lakehouse.deploy.hf` and
  `lakehouse.ops.doctor_hf` may import `huggingface_hub` (`pyproject.toml:167-178`, pin 2.8.0). The packages
  `compute`, `cards` and `publish` may not import it and may hold no `hf://` literal (`tests/unit/
  test_no_hf_dependency.py:18-35`).
- **R25.** Hub client 2.8.0, read from the installed source and not called: `create_bucket` without `private=True`
  gives a public bucket; `bucket_info` gives `private` and `size`; `batch_bucket_files(add=[(bytes, path)])` takes
  bytes; `download_bucket_files` writes local files only; `HfFileSystem` reads `hf://buckets/<bucket>/<path>`;
  `run_job` takes `volumes`, `secrets`, `labels`, `namespace`, `timeout`, `scheduling_timeout` and `attempts`
  (`hf_api.py:12785-12800`). HF counts `timeout` only while a job runs. A job that waits for hardware is bounded by
  `scheduling_timeout`, whose default is 24 hours by the HF documentation (U23). A transfer goes through `hf_xet`,
  whose binary names a chunk cache and a staging folder; the client keeps its cache under `HF_HOME/xet`.
- **R26.** silly-kicks [SK], with the limit of each record. A mount of a private bucket fails at the start of a job
  with a 401 in 0.15 to 0.35 % of mounts (0.44 % of jobs since 2026-11-24). The rate shows no upward trend up to 25
  other live jobs; above that the record is too small, and the cause is not known. The job ends in ERROR after a
  median of 487 s. A later job of the same stage completed for 57 of 64 such jobs; the other 7 had no later job.
  A rename on the mount is lost in 0.27 to 0.46 % of cases under load. A file that is written directly under its
  final name has no measurement under load. On a dataset mount, 1, 2 and 4 readers at one time are clean, 6 stall
  and 8 fail; a bucket mount has one bad record with five readers of one file. A `403` with `storage limit reached`
  stops everything, and above the limit a large file can be lost with no error. The sizes that the API gives for
  `karstenskyt` add up to 369 GB of 1,000 GB; this is not the billing figure. Buckets count. The job records show
  49 jobs at one time and no refusal, but a refused launch leaves no job record; no account limit is documented.
  Of 12,916 jobs, the median wait for a start is 5 s, 10 waited more than 600 s, and the longest wait is 1,972 s.
  A job label takes `[a-zA-Z0-9_-]` and 100 characters at most (harness code and client documentation).

**Written rules that this design touches.**

- **R27.** `AGENTS.md:21` and the calc-layer spec (`docs/specs/2026-11-04-v2-calc-layer-tracking-metrics-design.md:
  58-62`): "The calc layer is a clean forward DAG, no HF round-trips" and "nothing may depend on a published HF
  dataset or model".
- **R28.** The ingestion spec §10.9 (`docs/specs/2026-10-26-v2-ingestion-design.md:408`): "A run processes one heavy
  match at a time and avoids extra in-memory copies of large tables." The performance spec says that the rule stands
  and that HF scale-out is "owner-scheduled future work" (`docs/specs/2026-11-05-v2-tracking-compute-performance-
  design.md:30-32`).
- **R29.** The performance spec `:24`: "The lake holds only public data, so HF is acceptable." ADR-017 `:22`: "HF
  governs (the lake holds public data only)".
- **R30.** `AGENTS.md:22`: output logic lives only in digested modules; every input read is declared.
- **R31.** On an encrypted local lake the bronze writer writes no external file: "no plaintext window"
  (`bronze/writers.py:8-10`, `:250`).
- **R32.** `TODO.md:104` (V2-1, the write pattern of the ingest match loop): "Deferred by the owner (2026-11-25:
  "Backfill cycle"). It belongs to the HF cold-backfill cycle."

**Rules and code that revisions 2 and 3 add to this list.**

- **R33.** `AGENTS.md:13`: "every bronze file of a private match and every raw file of a private delivery lives only
  in the restricted root". ADR-006 decides it. The stored part of a bundle is a copy of bronze rows of private
  matches in another place.
- **R34.** The scorers record item counts on the visit (`compute/pitch_control.py:99`, `compute/shape_graphs.py:
  102-104`, `compute/line_breaking.py:96-98`), and `_tell_counts` reports them (`base.py:270-291`). The rejected-share
  limits divide the rejected items by the input items of a run (`runs/limits.py:271-273`). A warning of a library is
  counted once for each time that it is raised, by its class name (`compute/recorder.py:56-80`).
- **R35.** The loop reads the visibility of a match from `ops_matches` and `ops_canonical_pointers` and takes
  `private` when it finds no row (`base.py:113-116`, `:156-166`). Both tracking steps have a public `writer` field
  (`tracking_steps.py:138`, `:245`). A visit repeats an interrupted file open (`base.py:447-455`), and an exception of
  `produce` fails the match (`base.py:515-520`).
- **R36.** An `action_id` is not a key: it can repeat (`compute/line_breaking.py:146-149`). `spadl_actions` holds one
  set of rows for each provider record of a canonical match (`input_key.py:123-125`).
- **R37.** The config of a lake is the object `config/settings.json` in the lake root, outside the catalog
  (`config/store.py:3`, `:35`). `_lake_identity` is `local:<path>` or `hf:<bucket>` (`:61-65`); the lake has no id
  of its own. `lakehouse relocate` moves a lake to another path (`docs/ops/deploy.md:182-191`).
- **R38.** A command that is not a run can hold the run lease: `sweep --dry-run` does. A command that finds the
  lease held ends with exit code 3 (`cli.py:9-13`).
- **R39.** The ops pages today: the card cost of a run on the platform `local` is `0.0`, three lines below the rule
  "never a silent zero" (`dbt/models/gold/fct_workflow_runs.sql:157-160`). The Workflows page shows that cost, the
  median time of a written match and the Build and Score time of each visit (`ui/pages/_workflows_data.py:369-371`,
  `:386-387`). ADR-019 item 12 says that the page shows a value so that a reader needs no other source.
- **R40.** Rows with a null period, from the code and from probes of both reviewers in round 2. A SkillCorner player
  row with a null period fails the whole match at `astype("int64")` (`compute/frames.py:334-335`). Two SkillCorner
  ball rows with a null period and one frame number fail it at the check of repeated keys
  (`compute/frames.py:92-104`). One such ball row, or several with different frame numbers, passes, and those rows
  join no player row. A load of one period drops every row with a null period.
- **R41.** Code facts that revision 3 uses, read or executed at HEAD. `compute/control.py` is a digested module
  (`compute/tracking_steps.py:10-11`); `ComputeControl` has the public fields `soft_deadline` and `now`
  (`compute/control.py:40-45`). The import of `lakehouse.compute.registry` loads `huggingface_hub` and `botocore`,
  through `compute.base`, `bronze.writer`, `catalog.*`, `storage.roots` and `storage.hf`; it loads no `boto3`, no
  `taipy` and no `dbt`. The four locked packages with no wheel, which the experiment jobs left out, are
  `taipy-common`, `taipy-gui`, `dbt-core-experimental-parser` and `gitignore-parser`. `Settings` refuses an unknown
  key (`config/model.py:56-57`). The loop adds a `match_key` column to the table that it gives to the writer
  (`compute/base.py:189-190`). The discovery query of `line_breaking` joins the actions, so a lake with frames and
  no action gives the step no match (`compute/input_key.py:85-89`). A phase that serves two cards gives each card
  half of its time (`compute/recorder.py:75-78`).
- **R42.** Code facts that revision 4 uses, read at HEAD. A release reads its credentials file at every entry point,
  and a `CredentialsError` stops the process (`startup.py:51-56`); the wrapper `lakehouse.mask` reads it too
  (`mask.py:164-167`). The parser refuses a name that the release does not know (`credentials.py:355-377`). The
  file is the one that `LAKEHOUSE_CREDENTIALS_FILE` names, or the default one (`credentials.py:136`, `:567-569`).
  `is_interrupted_open` is true for a file call of DuckDB that the operating system interrupted
  (`catalog/interrupted.py:36-41`). The frame build reads the player rows from the view `fct_tracking_frames` and
  the ball rows from the view `fct_tracking_ball` (`compute/frames.py:66-74`). The SkillCorner rows of the ball
  view come from the bronze table `skillcorner_tracking_frames` (`dbt/models/gold/fct_tracking_ball.sql:56`).

## 4. Design

The terms: the **coordinator** is the run that holds the lease. A **fan-out** is the delegation of one step in one
run. A **card** is one output of a step: `pitch_control`, `shape_graphs` or `line_breaking`. A **unit** is the work
of one step for one period of one match, or for the whole match. A **worker** is a process that computes one unit.
A **job** runs several workers. A **bundle** is the stored input of one match. A **result** is the output of one
unit for one card. The **staging store** is the private bucket that holds bundles and results. The **code id** is
the SHA-256 of the code archive of D20.

- **D1. One package, two ports, one seam.** The new package `lakehouse.delegate` holds the planner, the bundle code,
  the worker, the fan-out and two ports in `delegate/ports.py`: `Executor` (launch jobs, read their states, cancel
  them, count the active jobs of the account) and `StagingStore` (put bytes, list, read bytes, delete, read the
  privacy and the size). `delegate/hf.py` holds the HF form of both and is the one module that imports
  `huggingface_hub`; the contract of R24 gets that one more name. The tests have a folder form of both ports in
  `tests/support/`. `lakehouse.compute` does not import the package: `compute/base.py` defines the protocols of the
  seam, and `runs/run.py` gives `run_compute` the object of the package when `delegate.mode` is not `off`. An import
  contract holds that direction. One module, `delegate/steps.py`, names private names of the digested module
  `tracking_steps`, and only for keys: the reads, the key functions, the skip lookup and the discovery query. A
  test pins each name and signature that it uses (T5). It holds no output logic (D8).
- **D2. Where the run asks.** For each step of a layer, `run_compute` asks the delegation object to open a fan-out
  before it calls the step, and closes the fan-out after the step. The opening is outside the block that records a
  failed step (`base.py:875-887`), so a failure of the opening never costs the step. The object answers "none" for a
  step with no entry in `delegate/steps.py`. A fan-out that starts no job because of `min_matches`, a limit of D14
  or the time (D5) is still open: it serves or compares the matches that have stored results. The two entries of
  this cycle are the frame group (layer 1) and `line_breaking` (layer 2). So the order of the run does not change,
  and each fan-out computes exactly the work of the step that follows it (owner, P7). A CLI reparse runs the calc
  layer too (`cli.py:824`). So `lakehouse reparse` gives the compute the same delegation object as `lakehouse run`.
- **D3. How a result reaches the loop.** The step calls the loop with fixed arguments (R2). So `run_compute` puts the
  open fan-out into a context variable of `base.py`, and the loop reads it once at its start. The loop first lets
  the fan-out order the matches (D9). In `_one_try`, before `produce`, the loop asks the fan-out for the match. The
  fan-out gives one of three answers.
  1. "Not mine": the match is not in the fan-out, a unit of it has no valid result, or the budget of D15 ended
     while the ask waited. The loop calls `produce`.
  2. "Compare": the match is a first canary, or its results are there and a class of them has no cover (D9). The
     loop calls `produce` and settles the local results at once, as it does today, so no wait can lose a finished
     row. It gives the fan-out a reference to the local results, and the fan-out compares them with its own as
     soon as the results of the units are there (D9).
  3. "Served": for each card of the step, one of `MatchBronze` (with the coordinator's key as `source_hash`),
     `SkipReason.EMPTY`, or `SkipReason.DONE` for a card that was current at plan time; and the item counts of each
     served card. The loop puts the counts on the visit recorder and settles the mapping with `_settle`, as it
     settles the mapping of `produce`: the write, the row count, the result event, the count events, the checkpoint.
     The join of the units of a card has one rule. The units with the outcome `rows` give the rows, in the order
     of the periods. A unit with the outcome `empty` adds no row. The answer is `SkipReason.EMPTY` only when every
     unit of the card is `empty`. A unit that is `raised`, `no_visit` or lost makes the answer "not mine" (D8).
  A match is served whole or not at all: when one stale card of a match has no valid result, the answer is "not
  mine", and `produce` computes every stale card. The ask can wait for the jobs (D15). The wait is outside every
  phase of the visit, and the visit's log line shows it in a field of its own, `waited_seconds`.
  Each call from `base.py` into the delegation object (open, order, ask, compare, close) is guarded. `FATAL` and
  `ComputeAbandoned` pass as they do today (`base.py:510-514`). Every other exception gets a kind of D10, ends the
  fan-out, and leaves the match and all later matches to `produce`. It never reaches the handler that fails a
  match (`base.py:515-520`).
- **D4. The planner.** When a fan-out opens, the planner reads the matches of the step with the step's discovery
  query. For each match it computes the record keys, the read hashes and the key of each card with the functions of
  the step itself, and asks the skip lookup of each card. A card whose key the lake holds is current. The matches
  with a stale card are the work. The planner treats each match alone, with the protections that a visit has:
  - It repeats an interrupted file open with the helper of the loop (`base.py:447-455`).
  - A match whose plan raises is left out of the fan-out. The planner records nothing for it; the loop visits it
    and records its failure as today. The fan-out row counts it (D17).
  - Between two matches it asks `control.should_stop()` and `control.may_start_match()`. A stop request or the soft
    deadline ends the plan; the matches without a plan are "not mine".
  The planner keeps the hash time of each match, and the loop adds it to the `check` phase of that match's visit,
  so the cards still show what a skip check costs (R7).
- **D5. Start conditions.** A stale match needs a job when the staging store holds no valid result of the present
  code id and key for one of its stale cards (D13). A fan-out launches jobs only when all hold: at least
  `delegate.min_matches` matches need a job (default 4); the checks of D13 pass; the limits of D14 leave at least
  one job; the budget of D15 leaves at least 1,200 s, the shortest `timeout` of a job. With fewer matches the
  fan-out starts no job and stages nothing: its row has the end state `below_min` (D17), and no error kind is
  recorded, because this is the normal state of a quiet night. With too little time the end state is `no_time`.
  The time and the free places of the account must hold at each launch, not only before the staging, which can use
  the time. So the staging leaves time for the launches of its matches (D7), and its stored parts stay.
  A match with stored results and no job is still served or compared by the rule of D9.
- **D6. Units and the period split.** The unit of a match is the period when all of these hold, else the whole match.
  The planner reads the facts with one declared control read for each match.
  1. The match has more than one period.
  2. The player rows of each period hold exactly the same two team ids. The scorer takes the away team from the
     frame that it gets (`compute/pitch_control.py:134-139`), so a period with one team would change the result.
  3. For SkillCorner: each team has a keeper of the roster in each period.
  4. For `line_breaking`: each action has a period, and each period with actions has tracking rows. The two
     Gradient Sports matches of R20 fail this and go as whole matches. A period with tracking rows and no action
     gets no `line_breaking` unit: the step finds no match in it (R41), and it adds no row to the whole match.
  5. No row with a null period that the whole-match path refuses (R20, R40). The condition reads the two views of
     the frame build, not a bronze table (R42). For every provider: no row of `fct_tracking_frames`, the player
     rows, has a null period. For Gradient Sports and IDSSE: no row of `fct_tracking_ball`, the ball rows, has a
     null period. For SkillCorner: no two rows of `fct_tracking_ball` with a null period have the same frame
     number. A load of one period drops these rows and gives rows, so such a match goes whole and fails as it
     fails today. A SkillCorner match whose ball rows with a null period all have different frame numbers stays
     split into periods.
  A whole-match unit is the path of R14 and is always valid. The SkillCorner ball rows with a null period that
  condition 5 permits belong to no period unit. They join no player row today (R40), and the key process of D8
  reads them.
  The guards that this spec found judge each period by itself: the time base, the link rate and the action keys of
  `line_breaking` (`compute/line_breaking.py:114-126`, `:170-184`, `:187-201`), and the repeated keys of a frame
  for the rows that have a period (`compute/frames.py:92-104`). With condition 5, a period unit raises when the
  whole match raises for that period. The unit is then `raised`, and the match goes to the local loop, which fails
  it as today (D10). A guard of the whole match in a deeper function of silly-kicks is not excluded (U24). D9
  treats a local failure against rows of the jobs as a mismatch, and run 3 compares every match.
- **D7. The bundle.** The bundle of a match has two parts.
  - The stored part: the match's rows of each base table in the view closure of the four frame reads and
    `HOME_TEAM_READ`, one Parquet file for each table. The two tracking tables of the provider have one file for
    each period, and one for the rows with a null period. The planner derives the table list from the view
    definitions of the lake; no list is typed by hand. The address of the stored part is a SHA-256 of a layout
    number, the hashes of those five reads, and the name, the column names and the column types of each stored
    table. So it changes when the input of a calculation changes, and when a release needs another table or
    column. It never changes because code or a library changes (G9). A stored part that the staging store already
    holds is not uploaded again.
  - The run part, for each fan-out: the view definitions in creation order, `ops_canonical_pointers`, the
    `ops_matches` rows of the match (the visibility read of the loop, R35), and for `line_breaking` the match's rows
    of `spadl_actions`, one file for each period. These change between runs, and they are small (R14).
  The coordinator makes the Parquet bytes in memory and gives the bytes to the store. The files of a part go up in
  batches: a batch is sent as soon as it holds 32 MiB, because one upload call takes about 0.9 s for a small file too
  (run 2). A manifest with the size and the SHA-256 of each file is uploaded last, in a call of its own. The bundle
  holds names of persons and native ids. Staging has a time budget, `delegate.hf.stage_seconds`, and asks
  `control.should_stop()` before it makes the next file. A batch that is on its way goes to its end. Staging ends at
  that budget or 1,200 s before the end of the budget of the fan-out (D5, D15), whichever comes first. It starts no
  further match after half of the time that this budget has above 1,200 s, so the staged matches get their jobs. One
  match whose upload takes longer than the other half can leave no time for a launch: the end state is then `no_time`.
  The matches that are not staged are "not mine", and the kind `delegate_stage_limit` is recorded with their number.
  The stored parts stay, so the next run goes on from there. A match that has its stored part from an earlier run
  needs no upload, so it gets its job also after the end of the staging time.
- **D8. The worker.** A job runs `python -m lakehouse.mask -- python -m lakehouse.delegate.worker` with one job file
  from the read-only mount. The job file names the units, the cards that each unit must compute, the keys that the
  coordinator expects, and the `TimeZone` setting of the coordinator's DuckDB connection. The worker sets that value
  on its own connection, because the time zone enters a read hash (`scripts/compare_locks.py:322-326`).
  - **Reads.** A process that needs a file reads it whole into memory, compares its SHA-256 with the manifest, and
    loads the table from those bytes. So every load is checked, not only the first. At most 4 reads of the mount
    run at one time in a job, and a read has a time limit (D14, R26). When the worker ends a process in a read, it
    gives the place of that read back.
  - **The key process.** For each match of the job, one short process loads the whole match and computes the keys
    with the functions of `delegate/steps.py`. When a key differs from the expected key, the job computes no unit of
    that match and writes a refusal. An equal key proves equal input, equal digested modules, equal library versions
    and an equal numba flag (R4). The code id proves the rest of the code (D20).
  - **A unit.** Each unit runs in its own process, with one thread. It makes an in-memory lake that holds the small
    tables and the files of its period, makes the views, and runs the step object of the registry, unchanged. It
    replaces only public fields of the step (`tracking_steps.py:138`, `:245`): the `writer`, by a collector that
    keeps the table of each `Put` in memory and writes nothing, and the scorer of a card that the unit must not
    compute, by a function that returns no row. So the check, the frame build, the actions read, the empty rule,
    the guards and the scorer call are the digested code of today. No copy of that logic exists outside the skip
    key. The loop adds a `match_key` column to the table for the bronze writer (R41); the worker removes it,
    because the coordinator's write adds it again. In a whole-match unit the `source_hash` that the step gives to
    the collector must equal the expected key.
  - **What a unit returns.** The worker gathers the result events and the count events of the loop with the span
    buffer of ADR-019 (`card_rows.py`), as a run does. For each card it writes one result: the outcome, a Parquet
    file when the outcome is `rows`, and a manifest last. The outcomes are `rows`, `empty`, `raised` with the class
    name of the exception, and `no_visit` when the step visits no match in the unit. The planner makes no unit
    that the step cannot visit (D6), so the coordinator treats `no_visit` as a lost unit. The manifest holds the
    expected key, the code id, the row count, the size and the SHA-256 of the file, the item counts, the seconds
    of each phase, the peak memory, the CPU model and the library versions. A build that serves two cards gives
    each half of its time (R41). When the unit must not compute one of them, the worker adds the seconds of that
    card to the other, so the unit seconds and the spend of a card hold the whole build.
  - **The write check.** A file is written under its final name. When all units of the job have ended, the job
    waits 30 s, lists its output folder, and compares each name and size with the manifests. It writes a missing or
    short file again, in at most 3 rounds. The coordinator still decides what is done (D15).
  A worker logs counts, keys and times, and never a value of the data. It takes an exception and a library warning
  by the class name only; for an exception that ends a unit it adds the module and the line in the code.
- **D9. The comparison, its classes and the tolerance.** A match is served only when a passed comparison covers it.
  - **Class.** The class of a unit result is its card, the provider of the match, the unit form (period or whole
    match) and the CPU model of the job that computed it. A passed comparison of a match covers the classes of the
    units of that match, for the cards that were compared. A match is served when every class of its results is
    covered. The CPU model of a result is known only when the result is there, so the cover of a match is decided
    then and not before.
  - **The first canaries.** For each provider and unit form of its matches, the fan-out puts the match with the
    fewest player rows first in the loop. That match is the first canary of its provider and form, so the first
    canaries are small and the choice is fixed. A first canary gets the answer "compare" at once, with no wait. The
    loop settles it and goes on (D3), so the first canaries of all forms run while the jobs run. The fan-out keeps
    the local results of a first canary until its comparison: the output rows of one small match for each provider
    and unit form.
  - **Every other match.** The ask waits, inside the budget of D15, until the results of the match are there and
    no comparison that can cover them is pending. A comparison is pending while a unit of the first canary of the
    same provider and form has no result and its job is active. Then the answer is fixed. It is "served" when every
    class of the results is covered. It is "compare" when a class has no cover: the job ran on another CPU model
    than the job of the canary, or the canary covered nothing. Such a match is compared at once, because its
    results are there. It is "not mine" when a unit is lost or `raised`, or when the budget ends in the wait. So no
    match is computed locally only because a comparison is pending, and the fan-out keeps no local rows other than
    those of the first canaries.
  - **A comparison** takes one card of one match: the local rows and the joined rows of the units, each with the
    columns of the card's output schema. Both sides are sorted by every column that is not `control_fraction`, then
    by `control_fraction`. The row counts must be equal. Row by row, every column must be equal, with one exception:
    `control_fraction` can differ by `CPU_MODEL_TOLERANCE` at most (owner, P6: `1e-6`). A few rows can differ by
    more: at most one row in `CPU_MODEL_CELL_ROWS` (10,000) of the match, each by at most `CPU_MODEL_CELL_TOLERANCE`
    (1/1600, one cell of the grid of a frame; owner, P22). A match with fewer than 10,000 rows can have no such row.
    This rule needs no unique key, so a repeated `action_id` (R36) gives no false difference and hides no lost row.
    The fan-out makes the comparison of a first canary as soon as the results of its units are there: in a later
    ask, also after the end of the budget, or at the close of the fan-out. A proof names the number of such rows of
    each card (`cell_rows`).
  - **What passes.** A comparison passes for a card only when the local result is a `MatchBronze` with at least one
    row and the rule above holds. A local result that is `EMPTY` or an abandoned visit covers nothing; the next
    match of the class is compared. When the local result is `EMPTY` and the jobs gave rows, or the other way
    round, that is a mismatch. A local failure of a compared match is a mismatch when every unit of the match has
    the outcome `rows` or `empty`: the units did not see a failure that the whole match has (R40). One local
    failure is left out: an interrupted file open that stays after its repeats (R42) says nothing about the data,
    so it covers nothing and is no mismatch. When a unit of the match is `raised`, both sides agree, and nothing is
    covered. K15 names the case of another local failure with a cause on the coordinator.
  - **A mismatch** ends the fan-out. The run records the error `delegate_mismatch`, which fails the run. The fan-out
    cancels its jobs, deletes the results of its step under the present code id, and blocks the step for that code
    id (D13). Every other match is computed locally. The local rows of the canary are already written (D3).
  The fan-out records the largest difference of each comparison (D17). The constant lives in `compute/backend.py`,
  beside `BACKEND_TOLERANCE`, which keeps its meaning. Run 3 of §5.3 measures the difference on every match; a
  value above the tolerance returns P6 to the owner. It did, and P22 is the answer.
- **D10. Failures and their kinds.** Every failure leaves the matches that it concerns to `produce`. A compared match
  also gets the kind of a unit that raised or made no visit: the loop computed it, so the job is not like the machine.

  | Kind | Severity | When |
  |---|---|---|
  | `delegate_unavailable` | warning | the store or the job API cannot be used; it names the phase and the cause |
  | `delegate_stage_limit` | warning | the staging budget ended; it names the number of matches left out (D7) |
  | `delegate_wait_limit` | warning | the budget of the fan-out ended; it names the number of matches left out (D15) |
  | `delegate_job_failed` | warning | a job ended with a fault and has no further launch (D11); it names the class |
  | `delegate_unit_lost` | warning | a unit has no valid result when its job has ended: missing file, wrong size |
  | `delegate_unit_raised` | warning | the step raised in a unit; it names the class of the exception |
  | `delegate_blocked` | warning | the step is blocked for the present code id after an earlier error (D13) |
  | `delegate_failed` | error | an exception of the delegation code that is not a fault of the store or the API |
  | `delegate_refused` | error | a key of a worker differs from the coordinator's key; a result has another schema |
  | `delegate_mismatch` | error | a comparison failed (D9) |
  | `delegate_not_private` | error | the staging bucket is not private (D13) |
  | `delegate_wrong_lake` | error | the owner mark of the bucket names another lake (D13) |

  The causes of `delegate_unavailable` are: the storage limit, the account cap, a token that is absent or refused, a
  job API or a store that gives no answer for `delegate.hf.api_outage_seconds`, and a rate limit that does not end
  in that time. An error fails the run, as every `error` of `ops_errors` does. The rows of the run are still those
  of the local loop. A warning does not fail the run; D19 shows it. `delegate_refused` ends the fan-out, deletes its
  results and blocks the step, as a mismatch does.
- **D11. The executor and the HF job.** The launch call of the HF executor sets the image by digest, the command, the
  flavour `cpu-upgrade`, a `timeout`, a `scheduling_timeout`, one attempt, labels, the namespace and two volumes of
  the staging bucket: `in/` read-only and `out/` read-write. It never sets `secrets`, and no token is in the
  environment, the command, a label or the job file. The labels hold the lake id, the run id and the step, in the
  characters that HF permits (R26). A job installs a hash-pinned `uv` and the locked packages of the coordinator's
  release, unpacks the code archive, and starts the worker (D20). The executor maps the end of a job to a class by
  its state and message.

  | Class | Sign | Action |
  |---|---|---|
  | `mount_failed` | the 401 of R26, "volume mount failed" | one new launch of the job |
  | `out_of_memory` | a kill for memory | one new launch of the unfinished units, one worker in the job |
  | `not_scheduled` | the job did not start within `scheduling_timeout` | none |
  | `timed_out` | the job passed its `timeout` | none |
  | `other` | every other end with a fault | none |

  After the action, the unfinished units go to the local loop. A unit that has a valid result is never computed
  again. A new launch is made only while the budget of D15 has not ended. Every API call has explicit timeouts and
  at most 3 repeats with a growing pause. An upload and a delete are the exception (owner, P18): the batch call of
  `huggingface_hub` repeats its request itself, 5 times, and waits for the reset time after a 429. The port cannot
  send that request, so it adds no repeat. A test fails when an upgrade of the client removes these repeats.
- **D12. Tokens.** Two tokens. `delegate/hf.py` is the only module of the package that reads them.
  - The launch token is `LAKEHOUSE_HF_JOBS_TOKEN`. It starts, reads and cancels jobs, counts the active jobs and
    reads the storage use of the namespace (D14). It has two reader modules: `schedule/hf_jobs.py` and
    `delegate/hf.py`; the test of R23 holds both. The delegation has no fallback to `HF_TOKEN`: with no launch
    token, no fan-out starts (`delegate_unavailable`).
  - The staging token is new: `LAKEHOUSE_HF_STAGING_TOKEN`, a fine-grained token with write on the one staging
    bucket. It uploads, lists, reads and deletes staged files.
  - No token goes into a worker job. HF authorises a mount "with your Hugging Face identity when the Job is
    created"; whether the limits of a fine-grained token apply to a mount is not known (U9).
  - The secret registry names the places of both tokens: the local install is new for the launch token
    (`credentials.py:91-96`).
  - **The order at an install.** A release reads its credentials file at every start and refuses a name that it
    does not know (R42). So `LAKEHOUSE_HF_STAGING_TOKEN` goes into the credentials file of an install only after
    the install runs a release of this cycle, and it leaves the file before a rollback to an older release (D18).
    The same holds for the credentials file of a workstation: every `lakehouse` command of every checkout loads it
    (`docs/ops/deploy.md:1098`). Before the deploy, each run of §5.3 reads a credentials file of its own (D19).
    `LAKEHOUSE_HF_JOBS_TOKEN` is a name that the release of today knows, so it can be written at any time.
  - **The interim (owner, P9 and P15).** Until a fine-grained Jobs token is proven, the launch token is the classic
    `write` token, on the Mac Mini and later in the HF job. Until the owner can make the staging token, the same
    classic value can stand under both secret names. `doctor` says so on each run of the check (D19). The code has
    one path for both states.
- **D13. The staging store.** One private bucket for each lake, in the namespace that runs the jobs; `delegate.hf.
  bucket` names it.
  - **Private or nothing.** Before every upload and every launch the coordinator reads the privacy of the bucket
    and stops with `delegate_not_private` when it is not private.
  - **The lake id.** A lake gets a random id at its first fan-out or its first `lakehouse delegate prove`, in the
    object `delegate/identity.json` of the lake root, beside `config/settings.json` (R37). It moves with the lake,
    so `lakehouse relocate` keeps it, and two lakes with equal paths differ. The bucket root holds an owner mark
    with the lake id. The first use writes it. A fan-out, a proof and a purge stop with `delegate_wrong_lake` when
    the mark names another id. A copy of a lake has the id of its source: the ops document says that a copy needs
    its own bucket (K11).
  - **Layout.** `in/code/<code id>`, `in/bundles/<match key>/<address>/`, `in/fanouts/<run id>/<step>/`,
    `out/results/<code id>/<card>/<match key>/<key>/<unit>/<attempt>/`, `out/blocked/<code id>/<step>`, and
    `out/proofs/<proof id>/` for `lakehouse delegate prove` (D19). Each attempt of a unit writes to its own folder.
    A result is stored for one card under the key of that card, so the two cards of the frame group are taken apart.
  - **What a later run takes.** A stored result is valid for a run only when its code id is the present code id,
    its key is the present key of its card and match, and its files pass the check of D15. A result of another
    code id is never taken. A taken result is served only under the rule of D9, in the run that takes it.
  - **The block.** After `delegate_mismatch` or `delegate_refused`, the fan-out first writes the block object of
    its step and code id, then deletes the results of the step under that code id. A fan-out of a blocked step
    does not start (`delegate_blocked`). A release with other code has another code id, so the block ends with the
    fix. `lakehouse delegate purge` also ends it.
  - **Cleaning.** Each opening of a fan-out cleans after its plan, also when it starts no job, so cleaning runs
    each night with `mode: hf`. It lists the bucket once and deletes: each result and code archive of another code
    id; each result of the cards of its step whose key the lake holds or whose key is not the present key; a run
    part of an earlier run; and, in the opening of the frame group, each stored part whose address is not the
    present address of its match, or whose match the lake no longer has. A match of the lake that has no plan
    (D4) keeps its stored part and its results, because their present address and keys are not known. The
    cleaning cancels jobs of an earlier run of the same lake that are still active, and it records the end of each
    job of an earlier run that has no `ended` row (D17). It never touches `out/proofs/`.
  - **Retention (owner, P16).** A stored part stays while it is current. Nothing else has a time limit.
- **D14. Limits.** Each is a setting with a default, changed with `lakehouse config set`, and each default names its
  evidence in a test (G11).
  - Jobs of one fan-out: `delegate.hf.max_jobs`, default 12. The number of jobs is the predicted work divided by
    one job of 15 minutes on 8 cores, and at most this (owner, P8).
  - Jobs of the account: before a launch the executor counts every active job of the namespace, of any program, and
    launches only up to `delegate.hf.account_jobs_cap`, default 40 (owner, P8). An opening counts before its
    staging, so that it uploads nothing in vain, and again before each launch. A proof does the same.
  - Storage: before a fan-out, and before each new launch of a job, the executor reads the storage use of the
    namespace. It stops when the use, the planned upload and 20 GB are above `delegate.hf.storage_limit_bytes`
    (default 1e12; R26). A new launch has no planned upload. A stop at a new launch ends the fan-out with the
    kind `delegate_unavailable` and the cause of the storage limit, so a full account gets no further launch.
  - Workers in a job: the worker reads the CPU quota and the memory limit of its cgroup, never `os.cpu_count()`
    (R15). It starts the longest waiting unit when a core is free, when the predicted peaks of the running units
    and of that unit fit under the memory limit minus 4 GiB, and when the cgroup shows that much memory free. The
    free memory is the limit minus the use, and the use leaves out the file cache that the kernel can take back
    (`inactive_file`). When no unit and no key process runs, the worker starts the longest waiting unit whatever
    the two memory rules say. A unit that runs alone has all the memory of the job, and a worker that waits with
    nothing running would wait to its `timeout`.
  - Reads of the mount in a job: at most 4 at one time; one read has 300 s (R26).
  - The predicted seconds and peak of a unit come from its own player rows and constants for each provider, which run
    3 measured (ADR-023). The seconds are those of the frame step for both steps. The peak is an upper bound.
  - A job has a `timeout` of twice its predicted time plus 10 minutes, at least 20 minutes and at most `delegate.hf.
    job_timeout_seconds` (default 7,200). A unit has its own time limit in the job, twice its predicted time plus 5
    minutes, so one stuck unit does not hold the results of the others. `delegate.hf.scheduling_timeout_seconds` has
    the default 600 (R26).
  - Staging: `delegate.hf.stage_seconds`, default 1,800. Run 3 uploaded 163 matches in 798 s.
  - A rate-limit answer (429) doubles the poll interval from 30 s up to 300 s. `delegate.hf.api_outage_seconds`
    has the default 600.
  - The time of a fan-out: `delegate.hf.layer_time_share`, default 0.5, and `delegate.hf.fanout_seconds`, default
    7,200 (D15). Run 4 confirmed both: the longest fan-out of a full recompute needs about 3,700 s (U21).
  - The key process of a match counts in the admission like a unit, with half the predicted seconds and peak of a
    whole-match unit (U25).
- **D15. Waiting, deadlines, stop.** The fan-out polls every 30 s: one listing of the results of the run and one
  state read for each active job.
  - **Done is a file.** "Done" for a unit means that its manifest and its file are listed with the sizes of the
    manifest, that the manifest names the expected key and the present code id, and that the SHA-256 of the file is
    right after the read. A job state is never proof (A7).
  - **The budget of a fan-out.** At its opening the fan-out reads the time that is left to the soft deadline of
    its layer, from the public fields `soft_deadline` and `now` of the layer's control (R41). The control is a
    digested module and does not change. The budget is that time multiplied by `layer_time_share`, and at most
    `fanout_seconds`; with no soft deadline it is `fanout_seconds`. The plan, the staging and every wait count
    against the budget from the opening. When the budget ends, the fan-out waits no more: an ask that needs a wait
    gets "not mine", and the kind `delegate_wait_limit` is recorded with the number of matches left to the local
    loop. An ask after the end of the budget still makes each comparison whose results are there, and it serves a
    match whose results are complete and covered. The jobs go on to their own timeouts, and their
    results stay for the next run (D13). So the time of a fan-out has one limit for any number of jobs and for
    both layers, and the local loop keeps the other share of the layer's time. With the defaults, the soft deadline
    of layer 1 is 11,650 s after the start of the run. A fan-out that opens 600 s after the start has a budget of
    5,525 s. A fan-out of layer 2 has about 2,600 s when layer 1 used all of its time (`docs/ops/deploy.md:534`),
    and more on other nights.
  - **Every wait ends.** Inside the budget: a job that does not start ends by `scheduling_timeout`; a job that
    runs ends by `timeout`; a job has at most one new launch; a job API or a store that gives no answer ends the
    fan-out after `api_outage_seconds`.
  - **A call that fails is a poll that failed.** This holds for each call of a poll and of the work after it: a
    state, the listing, a manifest, a refusal, a rows file, and the two account reads before a new launch. The
    fan-out acts on the end of a job only after every one of these calls had its answer, so the next poll does what
    a failed poll did not. The time of an outage counts from its first failed call. A rate limit of a new launch
    says that no job was made, so a later poll makes it. A launch with no answer is not made again: its job can
    still come. After a launch call with no clear answer, each later failure of the same launch counts as "no
    answer", also a rate limit of the look for its job.
  - **The close ends too.** The first call of a close that gets no answer is its last read, and after an outage
    that ended the fan-out the close reads nothing. A later opening makes the `ended` rows that are missing (D17).
    The cancels of a stop, a mismatch or a refusal start no further call after 120 s. One call has at most four
    tries of 60 s and 14 s of pauses, so with an API that gives no answer a close takes at most about 11 minutes
    after a stop, and else about 4 minutes, for any number of jobs. The next run cancels each job that still runs (D13).
  - **Deadlines and stop.** The loop waits for the match that it has reached. While it waits it asks
    `control.should_stop()`, so the log object ticks, a stop request ends the wait, and the hard deadline abandons
    the visit as it does today (R9). At the soft deadline the loop starts no further match; the jobs go on to
    their own timeouts, and their results stay for the next run (D13). On a stop request, a mismatch and a refusal
    the fan-out cancels its jobs. An opening that raises after a launch also cancels the jobs that it launched,
    and it leaves its memo block (D16), before the exception goes on. No fan-out exists then that could read
    their results: the step computes every match locally, or the run ends.
- **D16. One hash pass.** `input_key.read_content_hash` keeps the hash of a read for the compute phase of one run,
  for the four frame reads. The planner, the group and `line_breaking` then hash a match once. This is correct
  because no step between the two layers writes a table that those reads use: a test computes the view closure of
  the four reads on a lake and fails when it holds an output table of a compute step (T14). This part of the memo
  applies with delegation on and off (G7). `ACTIONS_INPUT_READ` and `HOME_TEAM_READ` are kept only from the opening
  of a fan-out to its close, so the step that follows the planner hashes nothing twice (A4). In that time the step
  writes only its own output tables, and the same test holds that neither read uses one of them.
- **D17. What the run records.**
  - **Four append-only ops tables**, filled through the span buffer of ADR-019. `create_card_tables` makes them
    with the card tables (`runs/run.py:878`), so they exist on a lake that never delegated.
    `ops_delegate_fanouts`: one row for each opening: the step, the code id, the budget, the counts of stale
    matches, matches that need a job, units, jobs, served matches, compared matches, local matches and matches
    without a plan, the plan, stage and wait times, the uploaded bytes, the largest difference of each comparison,
    the end state. A fan-out that a failed call of the delegation code ended has the end state `failed`.
    `ops_delegate_matches`: one row for each stale card of each match that the loop reaches while the fan-out is
    open. It says where the rows of that card came from: `served`, `compared` or `local`, and for `local` the
    reason (`no_plan`, `not_staged`, `no_job`, `unit_lost`, `unit_raised`, `job_failed`, `wait_limit`, `ended` or
    `no_ask`). `no_ask` is for a visit that ends before the loop can ask, because its visibility lookup failed
    (`base.py:422-424`). A first canary with such a visit has no comparison, so its class has no cover (D9).
    This row is the one fact that the views, the timing limits and the pages read (D23). A `served` row also has the
    unit seconds and the CPU model of its card, from its unit rows, so the view of the visits needs one join.
    `ops_delegate_units`: one row for each unit and card whose result a run reads, also when a job of an earlier
    run made it: the match, the period, the job, the outcome, the rows, the phase seconds, the peak memory, the CPU
    model. A compared match and a match that went to the local loop can have unit rows; they do not say `served`.
    `ops_delegate_jobs`: two kinds of row for a job. The row `launched` is written at the launch: the id, the run,
    the step, the flavour, the `timeout`. The row `ended` is written by the run that first reads the final state:
    the id, the run that launched the job (from its label), the times, the end class, the rate and its table date.
    A fan-out writes it at its close for each of its jobs that has ended. The cleaning of a later opening writes
    it for each job of an earlier run that has none (D13). So a job that outlives its run gets its end and its
    spend from the next opening.
  - **A served visit** keeps the outcome `written` or `empty`. Its `build` and `score` times are 0, because the
    run's process did not build or score. Its item counts are those of its units: for `input`, `excluded` and
    `rejected` the sum over the units, which equals the count of a local visit, so the rejected-share limits judge
    a delegated run as they judge a local run (R34). For `warning` it is also the sum; it can be higher than the
    count of a local visit, because a library can warn once for each call. No limit reads that kind.
  - **Cost.** The spend of a job is its rate multiplied by its run time, with the rate table of
    `observability.py:54-61`. It counts for the run that launched the job. A job's spend is divided between its
    cards by their unit seconds, and in equal parts between the cards of its step when no unit row exists. A job
    with no `ended` row has no known run time. Its spend then counts as its rate multiplied by its `timeout`, which
    the `launched` row holds: the most that the job can cost. The same holds for a job that HF no longer knows:
    its `ended` row has the end class `unknown` and no times. It also holds for a job whose final record has a
    start time and no end time. A job that ended with no start time never ran: its spend is 0, and that is final.
    The views give the job spend of a run with a column
    that says whether it is final. `status` and the pages show a spend that is not final as "at most" that sum
    (D19, D23). So after a change to `mode: off`, and for a job that HF no longer knows, the reader sees a true
    upper limit and never a number that looks final.
  - **Timing limits** leave out the visits that have a `served` row (owner, P12).
  No existing table gets a column. The gold views get columns (D23).
- **D18. Settings.** A block `delegate` on `Settings`, with defaults, so an older saved config still loads:
  `mode` (`off` | `hf`, default `off` for every install kind), `min_matches`, and under `hf`: `namespace`, `bucket`,
  `flavor`, `max_jobs`, `account_jobs_cap`, `job_timeout_seconds`, `scheduling_timeout_seconds`, `stage_seconds`,
  `api_outage_seconds`, `storage_limit_bytes`, `layer_time_share`, `fanout_seconds`. `lakehouse config set` changes
  each of them; no value needs a code change (owner, P8). `mode: hf` with no namespace or no bucket is a config
  error. A saved key of this block blocks a rollback to a release without it (`docs/ops/deploy.md:547-548`), and
  so does the staging token in the credentials file (D12). The deploy document gets both orders. Deploy: the
  release first, then the staging token in the credentials file, then the settings. Rollback: `mode: off`, the
  config without the `delegate` block, the credentials file without the staging token, then the older release.
  For the same reason no key of this block is saved in a lake before its install has a release with the block:
  the proofs of §5.3 take their settings as options (D19).
- **D19. What the operator sees and does.**
  - `lakehouse status` gets a part "Delegation" for the newest run: the mode, and for each fan-out the counts of
    D17, the spend, each kind of D10 with its count, and a block if one is set. A spend that is not final is shown
    as "at most" (D17).
  - `lakehouse doctor` gets the check `delegate.config`: the mode, the settings and the presence of the two secret
    names agree. `lakehouse doctor --hf` gets the check `hf.staging`: the bucket exists and is private, its owner
    mark names this lake or is absent, no step is blocked, the staging token writes, lists and deletes a probe
    object, and the launch token reads the job list. It warns when the two tokens have the same value (D12). It
    compares in the process and prints no value. Each check has its entry in `docs/ops/troubleshooting.md`. With no
    `[hf]` target in the hosts file, `doctor --hf` skips the checks of the target, says what to add, runs
    `hf.staging` and ends with exit code 0 (owner, P18): the Mac install needs only that check.
  - `lakehouse delegate prove` computes chosen matches in jobs and compares the joined rows with the rows that the
    lake holds, by the rule of D9. It takes the run lease, as `sweep --dry-run` does (R38), so no nightly opens a
    fan-out at the same time; with a lease held it ends with exit code 3. It uses its own folder `out/proofs/
    <proof id>/` and its own job label, takes no stored result, and deletes its folder at its end. Before that it
    cancels its jobs and waits for their ends, because a job can write until it has ended. After a launch with no
    answer it looks for an active job with its own label, and ends that job too. When it finds none, it says that
    such a job can still start, and it fails. It makes each call that
    gets no answer again, by the rule of the polls (D14), so one rate limit does not stop a proof. It writes no
    row and no table to the lake. It uses the stored parts of the bucket and uploads the missing ones, so it makes
    the lake id when the lake has none, and it checks and writes the owner mark as a fan-out does (D13). Each
    setting of the `delegate` block has an option of the command, and `prove` saves no setting. So a proof can run
    on a lake whose installed release has no `delegate` block: that release refuses an unknown key (R41), and the
    proofs of §5.3 put none into the saved config. For the same reason a proof before the deploy reads a
    credentials file of its own, which `LAKEHOUSE_CREDENTIALS_FILE` names for the proof command only (R42). The
    owner writes it: a copy of the file of the install, with the launch token and the staging token added. The
    file of the install does not change. `prove` is the acceptance tool of §5.3.
  - `lakehouse delegate purge` takes the run lease and deletes every staged object of the lake's bucket, with the
    blocks and the owner mark, after a typed confirmation. It stops with `delegate_wrong_lake` and deletes nothing
    when the owner mark names another lake (D13). It cancels the jobs of the lake first and waits for their ends, at
    most `api_outage_seconds`, and it names a job whose end it did not see. `lakehouse delegate purge --blocks`
    deletes only the blocks, for a block whose cause was on the coordinator (K15).
- **D20. Code and packages of a job.** The coordinator makes one archive of its own `lakehouse` package, its
  `pyproject.toml` and its `uv.lock`, with a fixed file order and fixed times, and stores it under its SHA-256, the
  code id. A local release has the two files beside `src/` (`docs/ops/deploy.md:110-112`); the wheel of the job
  image gets them as package data, as it gets the dbt project today (`runs/dbt.py:132-137`, `pyproject.toml:63-64`).
  The job compares the SHA-256, installs `uv==0.9.28` with required hashes (the pin of `deploy/job/Dockerfile`), and
  runs `uv sync --frozen --no-dev` without the project and without the four locked packages that have no wheel
  (R41). The project is not installed, so no code of a worker asks for the installed version of `lakehouse`. In the
  first real job each unit failed on such a lookup (run 1, 2026-12-30). A worker process of the tests now has the
  same view of the project (`tests/support/jobsite/`).
  The worker imports none of the four packages: a test holds the import closure of `lakehouse.delegate.worker`
  (T12). The closure does hold `huggingface_hub` and `botocore`: the step objects import the storage package (R41),
  and the job installs both. A worker makes no client of either. The job has no token (D11, T10), and the closure
  holds no `lakehouse.delegate.hf`, `lakehouse.schedule`, `lakehouse.deploy` or `lakehouse.ui`. The import chain of
  the step objects does not change: that would change modules outside this design, with no gain in safety. So a
  worker always runs the code and the locked versions of its coordinator, on every install, with no image to deploy.
  The code id covers `lakehouse.delegate` and every infrastructure module, which the skip key does not cover (R6).
- **D21. Rules and records.** ADR-023 records the decision, the consequences and the rejected alternatives. Each
  touched rule gets a dated amendment in the document that owns it. The proposed sense of each:
  - `AGENTS.md:21` and the calc-layer spec (R27): a run can delegate the computation of a step to HF Jobs. The staged
    files are copies of the run's own input and scratch results of that run. The run can compute each unit itself,
    and no step reads a published HF dataset or model.
  - The ingestion spec §10.9 (R28): the rule holds for each process. The coordinator and each worker hold one frame
    at a time; a job runs several workers under the memory rule of ADR-023.
  - The performance spec and ADR-017 (R29): the sentence is about the HF lake, which still holds public data only. A
    delegated compute uploads the input of a match, public or private, to a private staging bucket (owner,
    2026-12-29).
  - `AGENTS.md:13` and ADR-006 (R33): the restricted root is still the only place of a private match in a lake. The
    private staging bucket of a delegation is the one further place of a copy of its bronze rows, and only while
    the copy is current (owner, P4 and P16).
  - `AGENTS.md:22` (R30): a delegated unit runs the step of the registry, unchanged, on the input of one period or
    one match. Three things are outside the skip key: the load of one period, the join of the periods, and the key
    functions that `delegate/steps.py` names. The code id, the comparison of each class in each fan-out, the
    equality tests and `lakehouse delegate prove` hold them.
  - ADR-014 (R23): the second reader module of the launch token, the staging token, the places of both, the interim
    of P9 and P15, and the rule that no worker job holds a token.
  - ADR-019 and the telemetry spec: the four tables, the counts of a served visit, and the page rule of D23.
  - A new line in `AGENTS.md`: delegation never trusts a job. Off is the default; the bucket is private or nothing
    starts; a unit is done when its files have the run's key and code id; a result is served only under a passed
    comparison of its class; the run is the only writer.
  `architecture.dsl` and `architecture.html` get the staging bucket and the worker jobs.
- **D22. The HF install.** The scheduled job is the coordinator of the HF lake, with the same settings and the same
  code. It needs the two tokens of D12 as job secrets, so the owner makes the job again (R22). The owner decided
  (P9, P14): the HF install starts to delegate at its next deploy, which he schedules, and not in this cycle. The
  deploy document gets the steps: the test of a fine-grained Jobs token first, the classic token as the interim.
  Until then the HF install runs with `mode: off`.
- **D23. The ops pages.** The owner chose `status` and `doctor` only, on the condition that the Workflows page does
  not show a job-computed match as a fast local compute (P11). Both reviewers found that it does (R39). So this
  cycle changes the pages, through the page template (`ui/template.py`), and no more than this:
  - `fct_workflow_matches` gets `computed_in` (`run` or `job`) and, for `job`, the unit seconds and the CPU model.
    It is `job` only for a card with a `served` row in `ops_delegate_matches` (D17); a compared match and a match
    of the local loop are `run`. `fct_workflow_runs` gets the job spend of the card in the run, whether that spend
    is final, and the number of its served matches.
  - The Workflows page shows "in a job" with the unit seconds in place of a zero for Build and Score of a served
    visit. The median and the 90th percentile of a run count the visits that the run computed, and the row says how
    many matches came from jobs. The cost of a card is its process cost plus its job spend, and the text names
    both. A job spend that is not final is shown as "at most" (D17). The Monitoring page adds the job spend to the
    cost of a run, with the same mark, so a local run that paid for jobs is not shown as free.
  - The change has the visual acceptance of a UI change: the rendered pages are compared with this description on
    a lake with a delegated run, and the evidence goes into `docs/evidence/`.

## 5. Verification

### 5.1 Tests

Each test is written first and seen red. The default tier uses the folder forms of the two ports in
`tests/support/`: they run the real worker module as local processes over a temporary folder with a synthetic lake.
No default test calls HF.

| # | The test proves | Tier |
|---|---|---|
| T1 | A served match is settled like a produced one: rows, `written` result, counts, one checkpoint ask | unit |
| T2 | With no delegation object, and for a match that is "not mine", the loop only calls `produce` | unit |
| T3 | A first canary is computed locally with no wait, its local rows are written, each card is compared | unit |
| T4 | A difference above the tolerance: `delegate_mismatch`, jobs cancelled, results deleted, step blocked | unit |
| T5 | Each private name of `tracking_steps` that `delegate/steps.py` uses exists with its signature | unit |
| T6 | The planner finds exactly the stale cards that the step's own check finds (three cases) | e2e |
| T7 | D6: each failed condition and each null-period case goes whole; unique null-period ball rows stay split | unit |
| T8 | Joined period units equal the local step, also with a period without actions; 1 job equals 2 jobs | e2e |
| T9 | The key check refuses a changed byte, a dropped row, a changed view, a library version; `TimeZone` is set | e2e |
| T10 | A launch holds no token: not in `secrets`, the environment, the command, a label or the job file | unit |
| T11 | The classes of D11 on job records captured from real jobs, and the action of each class | unit |
| T12 | The worker's import closure: no package that D20 leaves out, no `boto3`, no `delegate.hf`, no `ui`; a unit runs with no installed `lakehouse` | unit |
| T13 | The clean rules of D13, each; a moved lake keeps its id; equal paths differ; `delegate_wrong_lake` | unit |
| T14 | The memo: kept hash equals fresh hash; one hash for each read in a run; no closure holds an output table | e2e |
| T15 | The four ops tables with a served, a compared and a fallen-back match; the timing query; `check` | e2e |
| T16 | A bucket that is not private: no upload, no launch, `delegate_not_private` | unit |
| T17 | The limits of D14: jobs, account cap, storage stop, admission of units and key processes in a cgroup | unit |
| T18 | Each wait ends: stop, hard deadline, no start, API outage, staging budget, the budget with one job | unit |
| T19 | On a synthetic encrypted lake, a fan-out leaves no file of input or result outside the lake | e2e |
| T20 | Token confinement: two reader modules for the launch token, one for the staging token, no fallback | unit |
| T21 | `status` shows "Delegation"; each new `doctor` check and each new error kind has its text (D19) | unit |
| T22 | Each constant of D14 and the tolerance name their evidence; the archive of D20 is stable for one tree | unit |
| T23 | Two real jobs, synthetic bundle: mounts, no token, archive, results, write check, files on disk, cancel | `hf` |
| T24 | "Done": a missing manifest, a short file, a changed byte or another code id is never done | unit |
| T25 | A match with a card, provider, unit form or CPU model that has no cover is compared and not served | unit |
| T26 | A canary that is `EMPTY` or abandoned covers nothing; a local failure against job rows is a mismatch | unit |
| T27 | The comparison with a repeated key and with different row counts (`line_breaking`) | unit |
| T28 | The item counts of a served match equal those of a local visit, for each card; the `warning` rule | e2e |
| T29 | `EMPTY` is served; a stored `empty` or `raised` result starts no job in the next run | e2e |
| T30 | No result of another code id is taken; none after a mismatch or refusal; a new code id unblocks | unit |
| T31 | An exception in open, order, ask, compare or close gives its kind, then `produce`; `FATAL` passes | unit |
| T32 | The planner: one bad match alone, an interrupted open repeated, a stop between two matches | e2e |
| T33 | The address of a stored part changes with another table or column; the old part is not used | unit |
| T34 | `prove`: lease, own folder, no stored result, no row in the lake, options for settings, the lake id | e2e |
| T35 | `purge`: lease, confirmation, every object, block and the mark; `--blocks`; stop at another lake's mark | unit |
| T36 | Config: `mode: hf` without a bucket is an error; an old config loads; `config set` changes a limit | unit |
| T37 | Below `min_matches`: no job, no upload, the fan-out row says `below_min`, no error kind | unit |
| T38 | Mount reads: at most 4 at one time, each read compared with its SHA-256, the read time limit | unit |
| T39 | The gold views: `computed_in` for served, compared and local; job spend; a lake that never delegated | e2e |
| T40 | The pages: a served visit shows "in a job", a cost names process cost and job spend (D23) | unit |
| T41 | A unit that raises: `delegate_unit_raised` with the class; a guard of one period sends the match local | e2e |
| T42 | A job that outlives its run: the next opening records its end; until then the cost reads "at most" | e2e |
| T43 | A canary is settled at once; a stop in a later wait loses no local row; the comparison comes later | unit |
| T44 | Cleaning keeps the stored part and the results of a match that has no plan | unit |
| T45 | A unit with one wanted card gives it the whole build time; a unit with no visit counts as lost | unit |
| T46 | A match waits while a comparison of its form is pending; it is not computed locally inside the budget | unit |
| T47 | A local failure by an interrupted open covers nothing and is no mismatch | unit |
| T48 | A job with no recorded end, and a job that HF no longer knows, cost "at most" rate times `timeout` | unit |
| T49 | After the budget, an ask makes a comparison whose results are there and serves a covered match | unit |
| T50 | An opening that raises after a launch cancels its jobs and leaves its memo block | unit |
| T51 | A visit that ends before its ask gets the reason `no_ask`; a first canary of that kind covers nothing | unit |
| T52 | No new launch of a job when the storage use is above the limit; the cause is the storage limit | unit |

### 5.2 Static checks

`uv lock --check`, `ruff check`, `ruff format --check`, `pyright`, `lint-imports` (with the contracts of D1),
`scripts/pip_audit.py`, and `scripts/compare_locks.py static-part` on `main` and on the branch with equal output
(G5). The default tier runs on the three CI runners and on the Mac Mini. T23 is in the tier `hf`: it runs once,
behind the owner's yes, and its record goes into ADR-023.

### 5.3 Runs on real data

Each run needs the owner's yes (§6). None runs on the AI-PC. The owner is remote at the time of writing; the runs
wait for the steps that only he can do.

1. **The real client, synthetic data (T23).** Two jobs with a synthetic bundle in a scratch bucket. The first runs
   to its end. The second is cancelled with the launch token at once after its launch: one job cannot show both
   its write check and a cancel. The jobs start on the Mac Mini from the scratch folder of the branch, with the
   credentials file of the proofs (D19). So no credentials file of an install or of a workstation gets a new name.
   The run also shows what the Hub client writes to disk during an upload and a read (U7, U17). No match data is
   uploaded before this run has shown that no data byte is written to disk, or the owner has decided on what it
   showed.
2. **Proof on a sample.** On the Mac Mini, `lakehouse delegate prove` for six matches: the smallest and the largest
   of each provider. The code of the branch runs from a scratch folder against the Mac lake, with the settings as
   options of the command and with a credentials file of its own (D19). The saved config and the credentials file
   of the install do not change, so each process of the installed release starts as before. The proof writes one
   object to the lake root, the lake id, and the owner mark to the bucket. Both stay, and the later nightly uses
   them. Expected: every row equal by the rule of D9; the largest difference of `control_fraction` recorded.
3. **Proof on all 169 matches**, with 12 jobs, run as run 2. Expected: the same. It confirms the tolerance of P6 on
   every match. It also measures what §8 leaves open: equal rows, time and peak of period units on x86, the peak of
   the key process, the upload time from the Mac, the queue time, lost writes with 12 jobs, the rate of failed
   mounts, and the time from start to end. It records the facts of D6 for each match (U22). The constants of D14
   are set from this run before the commit.
4. **The write path.** On the Mac Mini, a rehearsal lake in a scratch folder. A copy of the Mac lake does not open
   at another path: the lake is encrypted, and `lakehouse relocate` refuses an encrypted lake (`docs/ops/deploy.md`,
   "The rehearsal lake"). So the commands of the branch build a small lake of its own from public matches: three
   of each of the modules `idsse_public`, `skillcorner_public` and `gradientsports_public`. One local run computes
   them. A scratch script keeps the rows of the three output tables as the reference and removes them from the
   lake. Then every module is set to not active, and one `lakehouse run` with `mode: hf` computes the nine matches
   again. The rehearsal lake uses a scratch bucket of its own: not the bucket of the Mac lake, and not the bucket
   of run 1, which holds the owner mark of a synthetic lake (D13). Its settings are saved in its own config, and
   it reads the credentials file of the proofs. Expected: the delegated run is `ok`, and it lists and fetches
   nothing; a served card has the outcome of its local visit, `written` or `empty`; the three tables equal the
   reference by the rule of D9; the item counts of the served matches equal those of their visits in the local
   run, with the rule of D17 for `warning`; `ops_delegate_matches` says `served`, `compared` or `local` for each
   card; for each card and each provider, at least one match is `served` with the outcome `written`; a further run
   finds each card `done`, or `empty` where it was `empty` before, starts no job, and makes the job spend of the
   delegated run final. With no served match that has rows for a card and a provider, the write path is not proven
   for that pair, and the run is not accepted: a repeat is a new decision of the owner. So the local run must give,
   for each card and provider, at least two matches with rows that have the same unit form, because the first match
   with rows of a class is compared (D9). A scratch script checks this before any upload. Run 3 proves the rows of
   the private matches of the Mac lake, and this run proves the write path.
5. **A quiet night.** Two nights of the Mac install after the deploy, with `mode: hf`. Expected: no job, no upload,
   and a run time below the 504 s of R10 by about the cost of one hash pass.

The HF install is not a run of this cycle (owner, P14).

### 5.4 Cost

A proof of all 169 matches took 5.7 job-hours at 0.03 USD in run 3, about 0.17 USD (R18 gave 4 to 5 job-hours). The
stored parts of 169 matches are 6.2 GB in the staging store.

## 6. Owner gates

The owner is remote and cannot make a token or write a credentials file now. The code, the default tests and the
reviews do not need him. Each gate below waits for him.

- This spec, then the plan: each after the reviews of A and B.
- One private staging bucket for the Mac lake, one scratch bucket for run 1 and another for run 4: each made by the
  owner, or by the session after his yes for that bucket. Each scratch bucket is deleted after its run, behind his
  yes.
- The Mac lake before the deploy (runs 2 and 3): the run lease of the lake for the time of a proof, and one new
  object in the lake root, `delegate/identity.json`, which stays. No saved setting changes.
- The secrets. For runs 1 to 4 the owner writes a second credentials file for the proofs: a copy of the file of the
  install, with the launch token and the staging token added. `LAKEHOUSE_CREDENTIALS_FILE` names it for the proof
  commands only. The credentials file of the install does not get the staging token before the deploy: the
  installed release refuses the name, and then no process of the install starts (D12). After the deploy the owner
  adds the two names to the file of the install and removes the second file. In the interim both names can hold
  the classic `write` token (P9, P15). The session reads no secret.
- Each upload of match data, by name. The bundles hold names of persons and native ids, and 162 of the 169
  tracking matches of the Mac lake are private (R13). The nine matches of run 4 are public.
- Each launch of jobs, by name and number: run 1 (two jobs, the second cancelled at once), run 2, run 3 and run 4
  of §5.3.
- The Mac Mini: a scratch folder for the code of the branch (runs 1 to 3), a scratch folder for run 4, and their
  removal; no Mac step between 07:30Z and the end of the nightly.
- The commit, the push, the pull request and the squash merge: each its own yes.
- The deploy of the merged release to the Mac Mini, and the change of `delegate.mode` there: each its own yes.
- The visual acceptance of the two pages (D23).
- Later, outside this cycle (P14): the launch token of the HF job, the scheduled job made again, the HF deploy.
- The removal of the Mac folders `hfdel` and `dep2` of the experiments.

## 7. Risks

- **K1. A different row that no check sees.** The load of a period or the join has a defect that the synthetic lake
  does not show. Held by the unchanged step in the worker (D8), by T8, by run 3 on every real match, by the
  comparison of each class in each fan-out (D9) and by `prove` at any later time. A defect that shows only in one
  match of a class, and not in the compared match of that class, is not found by a fan-out; run 3 and `prove` are
  the guards for it.
- **K2. A CPU model gives a larger difference** than the tolerance. Its units have a class of their own, so a match
  with such a unit is compared before it is served (D9). The comparison then fails the run and blocks the step.
  That is loud and safe, and it can be a false alarm. The recorded differences of D17 show the trend.
- **K3. The classic token.** With the interim of P9 and P15, the nightly process of the Mac Mini holds a token that
  reaches the whole account and the production buckets of the organisation. That process is unattended and parses
  provider files. This is new: today only the ops Space and the workstation hold that token (R23). The owner
  accepted it for the interim. One module reads it, and no job gets it.
- **K4. The account is shared with silly-kicks.** Two programs launch jobs and use storage. Held by the account cap
  and the storage stop of D14; a full account means a local night, with a warning.
- **K5. A lost write on the mount.** A direct write has no measurement under load (R26). Held by the write check of
  the job (D8), by "done is a file" (D15) and by the local loop; run 3 measures it.
- **K6. Package index or image not reachable.** A job cannot start. Its units go to the local loop (D11).
- **K7. Host variation.** The same match differed by 21 % between two jobs, and one phase of a unit in a mixed job
  was 1.37 times slower (R15). Held by the timeout rule of D14.
- **K8. The memo is wrong after a later change.** A new step writes a table that a frame read uses. T14 fails then.
- **K9. A first upload from the Mac is slow.** The upload speed is not measured (§8). The staging budget bounds
  it for one night (D7), and the upload goes on in the next night. It happens once for each match.
- **K10. Rollback.** A saved `delegate` key and the staging token in the credentials file each stop an older
  release at its start, until they are removed (D12, D18). The deploy document gives the order.
- **K11. Two lakes, one bucket.** The clean rules of one lake would delete the files of the other, and one would
  cancel the jobs of the other. The owner mark holds this for two lakes (D13). It does not hold it for a copy of a
  lake, which has the id of its source. A shared bucket then costs work and gives no wrong row: a result is taken
  only by its key and code id.
- **K12. The Hub client writes to disk.** The upload goes through `hf_xet`, which has a chunk cache and a staging
  folder (R25). For an upload of bytes it writes small index files and one log, and none of them holds a byte of the
  upload (run 1, U17). A later version of the client can write more. Run 1 on the new version shows it.
- **K13. The cost of the comparisons on HF.** On `cpu-basic`, the local compute of one small match of each provider
  can take about an hour in all (U16). That is paid in each fan-out that has work for all three providers.
- **K14. Private data in a second place.** The stored parts hold names of persons for as long as they are current
  (P16). Held by the private check before each upload, by `purge`, and by the cleaning of each night.
- **K15. A block with a cause on the coordinator.** A local failure of a compared match against rows of the jobs
  is a mismatch (D9). Its cause can be on the coordinator and not in the data. D9 leaves out the one such cause
  that the code can recognise, an interrupted file open. For another cause the step is blocked with no defect in
  the jobs. The run shows the failed match in each case. `lakehouse delegate purge --blocks` ends the block and
  keeps the stored parts.
- **K16. A fan-out that needs more than its budget.** With few jobs or a slow upload, one night serves a part of
  the matches (D15). The jobs go on, and the next run takes their results under a new comparison. The night is not
  lost, and no wait holds the local loop.

## 8. Not verified yet

- **U1.** A result that the loop serves and writes, and the step of the registry in a worker with a collecting
  writer (R21). Reviewer A served a match through the seam in a scratch copy with a patched `base.py`; no worker
  ran a step. T1, T8 and run 4 close it.
- **U2. Closed on 2026-12-31** (run 3; ADR-023, "Measurements"). Period units on x86 give the rows of the whole
  match for 167 of the 169 matches in the frame step and for 165 in `line_breaking`, by the rule of D9 but for the
  three frames of U13. The other matches go as a whole (D6). This includes the `frame_rate` of a match, which a view
  reads with `any_value` (`dbt/models/gold/fct_match_params.sql:97`).
- **U3. Closed on 2026-12-31** (run 3). The planner put the periods of 153 of the 169 matches in more than one
  job of the frame step, and their rows join.
- **U4.** A fifth period (penalty shoot-out). The lake has none (R20). T7 and T8 use a synthetic one.
- **U5.** A period with actions and no frames inside a period unit. The design avoids it (D6, condition 4).
- **U6. Closed on 2026-12-30** (ADR-023, "Measurements"). Parquet bytes made in memory give the keys of R14. Six
  matches of the Mac lake, two of each provider, gave equal keys for each card with both candidates: DuckDB's writer
  into an in-memory file system, and the Arrow writer. The code uses the Arrow writer. The DuckDB writer marks a
  column with no null value as `not null`, so two files of one table have two schemas.
- **U7. Closed on 2026-12-31** (run 1; ADR-023, "Measurements"). A read of a bucket file into memory with the pinned
  Hub client works, and it writes no file to the disk of the coordinator.
- **U8.** A fine-grained token for one bucket of a personal namespace (documented by HF, proven for an organisation
  bucket only). The `hf.staging` check proves it at the first gate.
- **U9.** A fine-grained token that manages jobs in a personal namespace (P9), and whether the limits of a
  fine-grained token apply to a mount.
- **U10.** Whether a job log of a personal namespace is visible to another user. D8 writes no data value to it.
- **U11.** The row order of a joined result against the row order of the local step. The rule of G1 is about rows,
  not their order; the bronze writers do not sort (`bronze/writer.py:141-171`). `prove` reports the order.
- **U12.** The cost of the facts query of D6 on a cold lake. The plan of run 3, with the facts and the hashes of all
  169 matches, took 9 minutes, so the facts cost less than 4 s for each match. They have no time of their own.
- **U13. Closed on 2026-12-31** (run 3; ADR-023, "The cause of the difference between two CPU models"). The rounding of
  the smoothed positions to 32 bits makes the difference. It is at most 9.3e-7 on 166 of 169 matches. On three
  SkillCorner matches one frame has a grid cell that switches, with a difference of 7.0e-6 to 4.3e-5.
- **U14.** The time zone. The experiments set none, and the keys were equal on the Mac and in the jobs; the zones of
  the two sides were not recorded. D8 sets the zone, and the key check refuses a match when a key still differs.
- **U15.** Closed in revision 6. Run 4 of §5.3 does not use a copy of the lake, which does not open. Its delegated
  run is a full `lakehouse run` on a rehearsal lake with every module set to not active. A run passes over such a
  module (`runs/run.py:508`), and the visibility pass lists a pining module only for a lake that holds its matches
  (`runs/visibility.py:52-80`). So that run fetches from no provider, and a local lake publishes only to itself.
- **U16.** The local time of a comparison on HF `cpu-basic`. No whole match was timed there; ADR-017 has medians.
- **U17. Closed on 2026-12-31** (run 1; ADR-023, "Measurements"). During an upload of bytes the Hub client (`hf_xet`,
  K12) writes small index files and one log. None of them holds a byte of the upload, a token or a file name.
- **U18.** Many readers on one bucket mount. The record is for a dataset mount: 1, 2 and 4 readers are clean, 6
  stall and 8 fail (R26). D8 takes 4. In run 3 no read of 20 jobs failed or stalled with 4.
- **U19. Closed on 2026-12-31** (run 3). 10 jobs wrote to one bucket at the same time, 2,072 files in the two steps,
  and the write check found each file in its first round.
- **U20.** The queue time of a job on this account at night, and a cancel of a job with the launch token.
- **U21. Closed on 2026-12-31** (runs 3 and 4). R18 is a model of the job time only. The longest fan-out of a full
  recompute of 169 matches needs about 3,700 s: 540 s for the plan, 798 s for the first upload, 2,040 s for the jobs
  and about 320 s for the writes. It is a sum of measured parts (ADR-023).
- **U22. Closed on 2026-12-31** (run 3). Only SkillCorner has rows with a null period: ball rows, in each of its 98
  matches, with no repeated frame number. No period has frames and no action. Two Gradient Sports matches have
  actions in periods with no frames, and they go as a whole in `line_breaking`. Two IDSSE matches have player rows
  with no team in both periods, and they go as a whole in both steps.
- **U23.** The default of 24 hours for `scheduling_timeout` comes from the HF documentation and was not tested.
- **U24.** A guard of the whole match in a function of silly-kicks below the three converter modules. Reviewer A
  read those three modules only, and the author read no deeper. The comparison of each class, the rule for a local
  failure (D9), run 3 on every match and `prove` are the guards.
- **U25. Closed on 2026-12-31** (runs 3 and 4). The key process of a match in a job. Eight together held at most
  21.6 GB (run 3). One held at most 2.55 GB, which is 0.44 of the predicted peak of its whole match, and took 5 to
  18 s with eight at one time (run 4, ADR-023).

## 9. Owner decisions

All points are decided: P1 to P16 on 2026-12-29, P17 to P21 on 2026-12-30, and P22 on 2026-12-31. The words in quotes
are the owner's, typed on 2026-12-29.

- **P1. Decided ("D1:tolerance").** `pitch_control` values of two CPU models are compared with a tolerance.
- **P2. Decided ("D2:periods rather than matches").** The unit is the period.
- **P3. Decided ("D3: delegation first").** Delegation comes first, on silly-kicks 4.145.0.
- **P4. Decided.** The staging store is private; public and private matches are uploaded the same way.
- **P5. Decided.** The upload is the stored ingestion output, and a change of a calculation needs no new ingestion.
- **P6. The tolerance for `control_fraction` between CPU models.** Options: (a) 1e-6, about four times the largest
  measured value of 2.6e-7; (b) 5e-7; (c) 1e-5. **Decision: (a), 1e-6.** Run 3 confirms it on every match; a larger
  measured difference returns the point to the owner (D9).
- **P7. One fan-out for each step, or one chained fan-out.** Options: (a) one fan-out for the frame group in layer 1
  and one for `line_breaking` in layer 2; (b) one chained unit after dbt `+fct_actions`, which moves the frame group
  to layer 2. **Decision: (a).** The clean form of (b) is `line_breaking` as a third member of the step group; it
  changes a digested module and belongs to the cycle that re-keys (N4).
- **P8. The job limits.** Options: (a) 12 jobs for one fan-out, account cap 40; (b) 25 jobs, account cap 49; (c) 12
  jobs, no account cap. **Decision:** "A is fine to start, but must be easily configurable to so we can test B
  later". Both limits are settings that `lakehouse config set` changes (D14, D18, T36).
- **P9. The launch token of the HF install.** Options: (a) test a fine-grained Jobs token first, and use it on every
  install if it exists; (b) the classic `write` token as a secret of the scheduled job; (c) the HF install does not
  delegate. **Decision:** "A long term, but I am remote right now and cannot create anything for now, so maybe B in
  the interim". The interim is confirmed at the gate of the HF deploy, which is outside this cycle (P14). A fourth
  way was not shown to the owner: a job in the organisation namespace with a fine-grained token
  (`schedule/hf_jobs.py:7-14`, `docs/ops/deploy.md:347`). ADR-014 decided the personal namespace. The point is open
  for him if he wants it.
- **P10. A local process pool as a second mode.** Options: (a) not in this cycle; (b) `mode: local` in this cycle.
  **Decision: (a).** The two ports exist; a product mode `local` is a later decision (N7).
- **P11. The ops pages.** Options: (a) `status` and `doctor` only, on the condition that the Workflows page does not
  show a job-computed match as a fast local compute; (b) delegation on the Workflows page in this cycle.
  **Decision: (a).** The condition is not met: both reviewers found that a served visit shows two zeros and that a
  local run shows a cost of 0 USD (R39). So the pages get the marks of D23 in this cycle, and no more.
- **P12. Timing limits for delegated units.** Options: (a) record only; (b) a limit in this cycle. **Decision: (a)**
  (N8).
- **P13. `TODO.md` V2-1.** Options: (a) not this cycle; (b) this cycle. **Decision: (a)** (N9).
- **P14. When the HF install delegates.** Options: (a) at its next deploy, which the owner schedules; (b) inside
  this cycle. **Decision: (a)** (N10, D22).
- **P15. The launch token on the Mac Mini.** Raised by Reviewer B. Options: (a) the classic `write` token in the
  interim, written by the owner into the credentials file, replaced by the fine-grained token when it is proven;
  (b) the Mac waits for the fine-grained token; (c) a second HF account only for delegation. **Decision: (a).** The
  consequence is K3.
- **P16. How long the uploaded input of a match stays.** Raised by both reviewers. Options: (a) while it is current:
  until the input of the match changes or the match leaves the lake; (b) 30 days after its last use; (c) deleted
  after each run. **Decision: (a)** (D13, K14).
- **P17. The non-goals N1, N2, N4, N5 and N6.** Revisions 1 to 8 had them, but no question named them.
  Options: (a) accept all five; (b) change one or more. **Decision: (a).**
- **P18. Two deviations of the implementation.** Raised by Reviewer A (IA-03). An upload and a delete have the 5
  repeats of the client (D11), and `doctor --hf` with no `[hf]` target ends with exit code 0 (D19). Options: (a) accept
  both; (b) only the repeats; (c) only the command. **Decision: (a).**
- **P19. The more exact text of revision 9**, with the two new columns of `ops_delegate_matches` (D17). Options: (a)
  approve; (b) read the text first. **Decision: (a).** Reviewers A and B check the text.
- **P20. The time of the new e2e tests.** They take about 21 minutes on the AI-PC, and the plan named 10 minutes as the
  limit for a question. Options: (a) accept for now; (b) split the CI test run in this cycle. **Decision: (a).**
- **P21. The time rule of the uploads (D7), and the changed text of D5, D15 and D19 after round 2.** Raised by
  Reviewer A (IA-10). Options: (a) accept: no further match upload starts after half of the time above 1,200 s, so on
  a short night some matches are uploaded one night later; (b) upload to the last moment, so a short night can end
  with no job. **Decision: (a).** Run 3 confirmed the value: 163 matches in 798 s.
- **P22. The rule for `control_fraction` after run 3 (D9).** Three SkillCorner matches of 169 have one frame each
  above 1e-6, at most 4.3e-5, with a proven cause (U13). Both values are right. Under the rule of P6 about 3 % of the
  compared SkillCorner matches would fail a run and block the step. Options: (a) a two-part rule: every row within
  1e-6, but at most one row in 10,000 of a match can differ by up to one grid cell, 0.000625; (b) one tolerance of
  0.000625 for every row, which hides a real error of that size; (c) no change. Recommended: (a). Owner,
  2026-12-31: "Two-part rule (Recommended)".

## 10. Author's calls that the review should test

- **C1.** The seam is a context variable of `base.py` (D3). Rejected: the injectable builder and scorers of the
  step objects on the coordinator, because a stand-in frame would pass through digested code and the wait would
  count as build time. In the worker the public fields are the right tool, and D8 uses them: the collector is the
  `writer`, and a card that is not wanted gets a scorer that returns no row.
- **C2.** The planner makes the hash pass before the loop, and the loop reads the memo. The loop does not compute
  the plan while it visits, because a visit cannot be put aside and taken up again without a change of the span
  model of the telemetry spec. The planner has the protections of a visit (D4).
- **C3.** A comparison takes a whole match that the unchanged step computes on the coordinator. It covers its
  classes, not the fan-out (D9). The fan-out orders the smallest match of each provider and unit form first. The
  price is one small local match for each class in each fan-out; on HF `cpu-basic` that is K13.
- **C4.** The load of a period, the join and the key functions are outside the skip key (D21). A digest entry for
  `lakehouse.delegate` would compute every match again now, and the stored rows would stop being the reference of
  §5.3. The code id is the identity of that code for every stored result (D13).
- **C5.** `delegate_mismatch`, `delegate_refused`, `delegate_failed`, `delegate_not_private` and
  `delegate_wrong_lake` fail the run, although its rows are right. Each means that a guard found a defect, and a
  warning is not shown as an error of the run.
- **C6.** The worker gets its code as an archive and its packages from the package index (D20), not from the job
  image. The image would make the Mac install wait for an image deploy of the same commit.
- **C7.** The address of a stored part is the hash of the read hashes and of the stored tables' columns (D7), not a
  hash of bronze files.
- **C8.** `ops_canonical_pointers` goes whole (R14), because that is the measured form. It holds the native ids of
  every match of the lake, with each fan-out.
- **C9.** A staging token of its own (D12), and no reuse of `HF_TOKEN`. In the interim the same classic value can
  stand under both names, and `doctor` warns. No second code path exists for the interim.
- **C10.** The storage stop reads the use of the whole namespace with the launch token (D14). ADR-014 says that this
  token goes to no bucket read; the amendment names this one read of sizes.
- **C11.** `delegate.min_matches` is 4 and counts the matches that need a job (D5).
- **C12.** Jobs that still run at the soft deadline or at the end of the budget are not cancelled (D15). They cost
  cents and save a night. Their results are taken only with the same code id and under a new comparison (D13).
- **C13.** The worker runs the unchanged step of the registry with a collecting `writer` (D8). Revision 1 called
  the scorers from an adapter, which put a copy of the driver logic outside the skip key (Reviewer A, finding 17).
- **C14.** A mismatch and a refusal block the step for the present code id (D13). `delegate_failed` does not block.
- **C15.** `not_scheduled` has no new launch (D11): a second launch would wait for the same hardware.
- **C16.** `prove` and `purge` take the run lease (D19). A nightly that finds the lease held is skipped, as today.
- **C17.** The lake id lives in the lake root, outside the config (D13). It is not a setting that an operator edits.
- **C18.** The page change of D23 is the smallest one that meets the condition of P11.
- **C19.** `lakehouse delegate purge --blocks` (D19). Without it, a block with a cause on the coordinator costs a
  new upload of every stored part, against G9.
- **C20.** The budget of a fan-out is a share of the time of its layer, and it limits the wait, not the jobs (D15).
  Rejected: a `timeout` of each job that fits the budget, because a cut job loses its work for the next night too.
- **C21.** `prove` makes the lake id and takes its settings as options (D19). Rejected: a proof without the owner
  mark, because the proofs upload stored parts that the later nightly uses.
- **C22.** The import closure of the worker holds the Hub client (D20). The safety is that a job has no token, not
  that a package is absent.
- **C23.** A first canary is settled at once and compared later (D3, D9). The fan-out holds the local rows of one
  small match for each provider and unit form in memory until then.
- **C24.** A fourth ops table, `ops_delegate_matches`, in place of a column on an existing table (D17). A unit row
  cannot say `local` for a match that has no unit.
- **C25.** A second credentials file for the proofs before the deploy (D12, D19). Rejected: a fallback from the
  staging name to the launch name, because it is a second code path for the interim (C9); and a change of the
  installed release before the proofs, because the proofs are the evidence for that release.
- **C26.** Only a first canary is computed locally with no wait. Every other match waits for its results and for a
  pending comparison of its form (D9). The price is a wait in the loop, and the budget of D15 limits it.

## 11. Definition of done

- Each test of §5.1 in the default tier is green on the three CI runners and on the Mac Mini, and each was seen red.
  T23 ran once, and its record is in ADR-023.
- The static checks of §5.2 pass. The static part is equal on `main` and on the branch.
- Runs 1 to 4 of §5.3 gave the expected results, and their numbers are in ADR-023. Run 5 is read after the deploy.
- The constants of D14 and the tolerance name the measurement that sets them.
- The two pages passed the visual acceptance (D23).
- ADR-023, the amendments of D21, the `AGENTS.md` lines, the `TODO.md` summary line, the two ops documents, the C4
  files and the version in `pyproject.toml` and `uv.lock` are in the one commit.
- Reviewers A and B approve one tree. Each finding has a disposition in §12.
- Nothing is deferred without the owner. The non-goals N1 to N10 are his decisions or are in the approval question
  by name.

## 12. Dispositions of the findings

Round 1, 2026-12-29, revision 1 (sha256 `1593cd47...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-spec-A.md` and `...-spec-B.md`. Both: REQUEST CHANGES.
"A-n" is `DEL-SPEC-n` of Reviewer A, "B-n" of Reviewer B. Every finding is accepted, with one answer (A-19).

| Finding | Disposition |
|---|---|
| A-01, B-06 | Fixed. `scheduling_timeout`, `not_scheduled`, the API outage, the bound of a wait (D11, D14, D15, T18) |
| A-02, B-07 | Fixed. A lake id in the lake root; run 4 has a scratch bucket of its own (D13, §5.3, §6, T13) |
| A-03, B-03 | Fixed. Classes of card, provider, unit form and CPU model; what passes; the order (D9, K2, T25, T26) |
| A-04 | Fixed. The address covers the tables and columns of the stored part (D7, T33) |
| A-05, B-04, B-05 | Fixed. The planner and staging: protections, a budget, kinds (D3, D4, D7, D10, T31, T32) |
| A-06, B-08 | Fixed. `EMPTY` is served; stored `empty` and `raised` results start no job (D3, D5, D8, T29, T41) |
| A-07 | Fixed. Condition 5 of D6; R20 and U22 say what is known (T7) |
| A-08 | Fixed. 4 readers, a read limit, every load compared, the write check described (D8, D14, T38) |
| A-09 | Fixed. R33, and the amendment of `AGENTS.md:13` and ADR-006 in D21 |
| A-10, B-09 | Fixed. The condition of P11 (a) is not met, so the pages get the marks of D23 (R39, T39, T40) |
| A-11 | Fixed. U17 and K12; run 1 shows what the client writes before any match data is uploaded; G8 says so |
| A-12 | Fixed. T10, T11, T24, T25, T34 to T37 |
| A-13, B-17 | Fixed. `prove` and `purge` take the lease; `prove` has its own folder and takes no stored result (D19) |
| A-14, B-10 | Fixed. P15 and P16 are decided by the owner; cleaning runs each night; a match that left the lake (D13) |
| A-15 | Fixed. R26 states the limit of each record |
| A-16 | Fixed. R15, R17, R18, §1, D8, D12; §8 has U18 to U21 |
| A-17 | Fixed, and taken further: the worker runs the unchanged step (D8, C13); D21 names what is outside the key |
| A-18 | Fixed. The ports `Executor` and `StagingStore` in `delegate/ports.py` (D1) |
| A-19 | Answered. The organisation namespace is named in P9 as a way that was not shown to the owner |
| A-20 | Fixed. T3 follows D9; T23 is apart in §5.2 and §11; the labels hold the lake id; `waited_seconds` (D3) |
| B-01 | Fixed. The counts of a served match reach `ops_card_counts`; the join rule (D3, D8, D17, T28) |
| B-02 | Fixed. The code id in the path and in "done"; the block after a mismatch or a refusal (D13, D15, T30) |
| B-11 | Fixed. The comparison needs no unique key and includes the row count (D9, R36, T27) |
| B-12 | Fixed. A result is stored for one card under the key of that card (D13) |
| B-13 | Fixed. An opening cleans the results of the cards of its own step (D13) |
| B-14 | Fixed. Below `min_matches` the fan-out row says `below_min`, and no error kind is recorded (D5, T37) |
| B-15 | Fixed. `delegate_wrong_lake` is a kind of its own (D10) |
| B-16 | Fixed. Two reader modules, and no fallback to `HF_TOKEN` (D12, T20) |
| B §8 | Fixed. U2 (equal rows on x86), U13 (the base of the tolerance), U20 (queue time, cancel) |

No finding of A contradicts a finding of B. B agreed with C7, and A found the gap of A-04 in it; the gap is real.

Round 2, 2026-12-29, revision 2 (sha256 `9705b235...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-spec-r2-A.md` and `...-spec-r2-B.md`. Both: REQUEST
CHANGES with no blocking finding. Each reviewer numbered its new findings after its own round 1, so "A-21" and
"B-21" are different findings. Every finding is accepted. The author checked each against the code (R40, R41).

| Finding | Disposition |
|---|---|
| A-21, B-23 | Fixed. The budget of a fan-out limits plan, staging and waits for any job count (D5, D14, D15, T18) |
| A-22 | Fixed. `prove` takes settings as options and makes the lake id; §6 names what stays (D19, §5.3) |
| A-23, B-18 | Fixed. Condition 5 for all providers; a local failure against job rows is a mismatch (D6, D9, T7, T26) |
| A-24, B-19 | Fixed. The closure holds the Hub client; T12 states a closure that the design can have (D20, R41) |
| A-25, B-22 | Fixed. No unit for a period without actions; `no_visit`; the join rule (D3, D6, D8, T8, T45) |
| A-26 | Fixed. A canary is settled at once and compared later (D3, D9, C23, T43) |
| A-27 | Fixed. A match without a plan keeps its files (D13, T44) |
| A-28 | Fixed. A scratch bucket for run 1 and another for run 4 (§6); the `Put` wording (D8); the header lists R21 |
| B-20 | Fixed. `ops_delegate_matches` says `served`, `compared` or `local` for each card (D17, D23, T15, T39) |
| B-21 | Fixed. `launched` and `ended` rows; the next opening records the end; "not final" until then (D13, D17, T42) |
| B-24 | Fixed. The wanted card of a unit holds the whole build time (D8, T45) |
| B-25 | Fixed. The key process counts in the admission of a job (D14, U25) |
| B, wording | Fixed. The collector keeps the table of a `Put`, and the worker removes `match_key` (D8) |
| B, note | Recorded. A view reads the `frame_rate` of a match with `any_value`; U2 names it |

Four findings were found by both reviewers apart: A-21 and B-23, A-23 and B-18, A-24 and B-19, A-25 and B-22. No
finding of one contradicts a finding of the other.

The author changed one more sentence without a finding: D2 said that a fan-out is not opened when a start
condition fails, and D5 and D13 need it open to clean and to serve stored results. D2 now agrees with them.

Round 3, 2026-12-29, revision 3 (sha256 `96f34a3f...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-spec-r3-A.md` and `...-spec-r3-B.md`. B: APPROVE with
three notes. A: REQUEST CHANGES with one blocking finding. The verdicts differ because A found a point that B did
not test. No finding of one contradicts a finding of the other. Every finding is accepted.

| Finding | Disposition |
|---|---|
| A-29 | Fixed. The proofs read a credentials file of their own; deploy and rollback orders (D12, D18, D19, §6, K10) |
| A-30 | Fixed. A first canary is compared with no wait; every other match waits; each answer is defined (D3, D9, T46) |
| A-31 | Fixed. A local failure by an interrupted open covers nothing and is no mismatch (D9, K15, T47) |
| A-32, B-26 | Fixed. Condition 5 names the two views of the frame build; T7 has the permitted case (D6, R42) |
| B-27 | Fixed. A spend with no recorded end shows as "at most" the cost of the `timeout` (D17, D19, D23, T48) |
| B-28 | Fixed. `purge` stops when the owner mark names another lake (D13, D19, T35) |

Round 4, 2026-12-29, revision 4 (sha256 `f238156c...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-spec-r4-A.md` and `...-spec-r4-B.md`. Both: APPROVE, with
no blocking and no should-fix finding. A has one note and B has two; one is the same note. Each is accepted.

| Finding | Disposition |
|---|---|
| A-33, B-29 | Fixed. Run 1 starts on the Mac Mini with the credentials file of the proofs (D12, §5.3, §6) |
| B-30 | Fixed. An ask after the end of the budget makes a comparison whose results are there (D9, D15, T49) |

Review of the plan, round 1, 2026-12-29 (plan revision 1, sha256 `6d795cb2...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-A.md` and `...-plan-B.md`. Three findings of that
review are about this spec. "PA-n" is `DEL-PLAN-n` of Reviewer A, and "PB-n" of Reviewer B. Revision 6 holds the
three changes. The plan holds the disposition of every finding of that review.

| Finding | Disposition |
|---|---|
| PA-05, PB-01 | Fixed. A copy of the encrypted lake does not open, so run 4 uses a rehearsal lake (§5.3, §6, U15) |
| PA-08 | Fixed. One job cannot show its write check and a cancel, so run 1 has two jobs (T23, §5.3, §6) |
| PA-10, PB-07 | Fixed. `lakehouse reparse` delegates as `lakehouse run` does (D2) |

Review of the plan, round 2, 2026-12-29 (plan revision 2, sha256 `96132494...`, with revision 6 of this spec).
Reports: `D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-r2-A.md` and `...-plan-r2-B.md`. Both
reviewers accepted the three changes of revision 6. Five findings of round 2 are about this spec. Revision 7 holds
their changes. The plan holds the disposition of every finding of that review.

| Finding | Disposition |
|---|---|
| PA-18 | Fixed. Run 4 needs one served match with rows for each card and provider, or it is not accepted (§5.3) |
| PB-17 | Fixed. A card that was `empty` is `empty` again in the further run of run 4 (§5.3) |
| PB-14 | Fixed. The storage check also runs before each new launch of a job (D14, T52) |
| PA-17, PB-16 | Fixed. An opening that raises after a launch cancels its jobs and leaves its memo block (D15, T50) |
| PA-21 | Fixed. A visit that ends before its ask gets a row with the reason `no_ask` (D17, T51) |
| PA-22 | Fixed. A job with a start time and no end time costs "at most" its `timeout` (D17) |

Review of the plan, round 3, 2026-12-29 (plan revision 3, sha256 `bb1f538a...`, with revision 7 of this spec,
sha256 `642110ea...`). Reports: `D:\Development\_reviews\2026-12-29-v2-compute-delegation-plan-r3-A.md` and
`...-plan-r3-B.md`. Both approved the two texts and gave notes of the grade "consider". Three notes are about
this spec. Revision 8 holds their changes. The plan holds the disposition of every note.

| Finding | Disposition |
|---|---|
| PA-23, PB-18 | Fixed. The free memory leaves out the file cache; a unit starts when nothing runs (D14) |
| PB-19 | Fixed. The least result of run 4 counts matches with rows of one unit form (§5.3) |
| PB-20 | Fixed. After an opening that raises, the step computes locally or the run ends (D15) |

Review of the implementation, round 1, 2026-12-30 (staged tree `27c6ab33...`). Reports:
`D:\Development\_reviews\2026-12-29-v2-compute-delegation-impl-A.md` and `...-impl-B.md`. Both: REQUEST CHANGES. A has
one blocking, two should-fix and four consider findings. B has four should-fix and two consider findings. "IA-n" is
`DEL-IMPL-n` of Reviewer A, and "IB-n" of Reviewer B. No finding of one contradicts a finding of the other. Each
finding of the code was seen red in a test before its fix. The author found "IS-1" in the same round.

| Finding | Disposition |
|---|---|
| IA-01 | Fixed. A failed call of a poll is a failed poll, and a job is settled only after each answer (D15) |
| IA-02 | Fixed. The row of a fan-out that a failed call ended says `failed` (D17) |
| IA-03 | The owner accepted both deviations on 2026-12-30. D11 and D19 have them (P18) |
| IA-04 | Fixed. A proof makes a call that gets no answer again, by the rule of the polls (D19) |
| IA-05 | Fixed. A proof and a purge wait for the ends of the jobs that they cancel, then delete (D19) |
| IA-06 | Fixed. The worker gives the place of a killed child in the mount gate back (D8) |
| IA-07, IB-06 | Fixed. `lakehouse status` says "not known" for a spend with no rate or time limit (D19) |
| IB-01 | Fixed. A compared match with a unit that raised or made no visit gets the kind of it, once (D10) |
| IB-02 | Fixed. An opening and a proof count the jobs of the account after the staging and before each launch (D14) |
| IB-03 | Fixed. The 1,200 s hold at each launch, and the staging ends when no launch can follow (D5, D7) |
| IB-04 | Fixed. The close and the cancels have one time limit for any number of jobs (D15) |
| IB-05 | Fixed. The text of `schedule/hf_jobs.py` names both readers of the token |
| IS-1 | The Workflows page was slower than its budget. Fixed: shorter views, and the times on the `served` row (D17) |

Round 2, 2026-12-30 (staged tree `583f36c1...`). Reports: `...-impl-r2-A.md` and `...-impl-r2-B.md`. Both: REQUEST
CHANGES, with no blocking finding, and both resolved each finding of round 1. A has one should-fix and one consider
finding, and B has two should-fix findings. IA-08 and IB-07 are the same defect. Each new finding came from a fix of
round 1. The author found "IS-2" at the fix of IB-08.

| Finding | Disposition |
|---|---|
| IA-08, IB-07 | Fixed. After an unclear launch call each later failure of the launch says "no answer" (D15) |
| IA-09 | Fixed. A proof looks for the job of a launch with no answer, ends it, or names it (D19) |
| IB-08 | Fixed. The staging starts no further match after half of the time above 1,200 s (D5, D7) |
| IS-2 | A match with a stored part got no job after the end of the staging time. Fixed (D7) |

Round 3, 2026-12-30 (staged tree `4a4a7124...`). Reports: `...-impl-r3-A.md` and `...-impl-r3-B.md`. Both resolved each
finding of round 2. A: REQUEST CHANGES for one question to the owner, and the code is ready. B: APPROVE, with one
consider finding.

| Finding | Disposition |
|---|---|
| IA-10 | The owner accepted the time rule and the changed text on 2026-12-30 (P21) |
| IB-09 | Fixed. A staging that is cut in its first match and leaves no time ends as `no_time` (D7) |
