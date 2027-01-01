# ADR-017: Tracking compute at scale — exact skip key, one frame build, deadline and resume

## Status

Accepted (2026-11-06). Spec `docs/specs/2026-11-05-v2-tracking-compute-performance-design.md` and plan
`docs/plans/2026-11-06-v2-tracking-compute-performance-plan.md`, both A/B-reviewed and owner-approved. Uncommitted,
pending the owner's commit approval. Item 8 (line_breaking) records the Mac e2e measurement (plan Task 9 Step 6,
2026-11-23). Amended 2026-11-23 (item 9): pitch_control and shape_graphs are excluded from the default run. Amended 2026-11-23 (item 4): the key reads push the match filter down.
Amended 2026-11-26 (see the amendment at the end): the two scorers are in the default run again, the frame has one
row order, the run checks its budget against the job's own limit, and the calibration reads from the lake.
Amended 2026-12-25 (see the second amendment at the end): a skip-key library moves only in a re-key cycle, and the
weekly review reports its age.
Amended 2026-12-30 (see the third amendment at the end): a run can delegate the tracking computes to parallel HF
Jobs, and a delegated unit is outside the skip key in three named points.

## Context

- The calc layer (pitch_control, shape_graphs, line_breaking) was too slow for the governing runtime: the HF scheduled
  job `lakehouse-ingest` on `cpu-basic` (2 vCPU, 16 GB), `--timeout 21600`. HF sends SIGKILL about 2 s after SIGTERM,
  so on HF only a deadline the run sets for itself ends a run cleanly.
- The old per-step skip keys were not exact: they hashed a subset of the built frame (`player_id`, `period_id`,
  `frame_id`, `x`, `y`) or of `fct_actions`, so a change to `team_id`, `is_goalkeeper` or most action columns did not
  re-compute. They also needed the whole frame built before the skip decision.
- Owner decisions (2026-11-06): HF governs (the lake holds public data only); the cold backfill completes across
  nightly runs (resume); add numba and pin the parity oracle to it; no in-process parallelism this cycle (HF scale-out
  with parallel `cpu-upgrade` tasks is later, owner-scheduled work); **no downsampling** ("gold standard with no loss
  in quality": every tracking frame is scored).

## Decision

1. **Change classification rule.** An *optimization* keeps the output rows the same (gate: a parity oracle on real
   production-scale frames). A *backend change* runs the same algorithm with another floating-point order (gate: a
   recorded maximum absolute difference inside a stated tolerance). A *scope change* computes a different set of rows
   and is not allowed without the owner's explicit sign-off. The parity comparator is the per-match output rows
   without audit columns, sorted by the table's keys, compared value for value.
2. **Lever N — numba (backend change).** `silly-kicks[parse-dfl,numba]`; the parity oracle runs on numba;
   `compute.backend.BACKEND_TOLERANCE = 1e-9` against numpy. `numba_active()` is logged per run ("compute backend").
3. **Lever S — one frame build per match.** pitch_control and shape_graphs run as one step group
   (`TrackingFrameMetrics`): one frame build, two outputs, each with the semantics of a separate step.
4. **Lever K — an exact skip key, decided before the frame build.** The key has three parts:
   - *Input content*, computed in DuckDB over the SAME declared reads the step makes (`frames.FRAME_INPUT_READS`, and
     `ACTIONS_INPUT_READ` for line_breaking): `sum` of the 128-bit MD5 of `to_json(row)` (as two `HUGEINT` halves) plus
     the row count. Independent of row order, sensitive to duplicates, every column of every read. Control reads
     (match discovery, presence checks, visibility, the skip lookup) are declared separately and stay out of the key;
     a recording-connection test fails on any read in neither declaration.
   - *Code digest*, derived, never hand-kept: SHA-256 of the docstring-free `ast` dump of every module in
     `TRACKING_CODE_MODULES`. A guard test fails if a `lakehouse` module the builder or a scorer imports is in neither
     that list nor `INFRA_MODULES`. `INFRA_MODULES` are modules that read, write, log or control but never shape an
     output value (the write loop, the key itself, the backend flag, bronze, catalog, logging, hashing, the error
     sink, config); a change to them does not re-compute.
   - *Library versions* of every library on the path (`TRACKING_LIBRARIES`), with a guard test that maps each
     third-party import of the declared modules to its distribution.
   The combined key is stored as each output's `_source_hash`, so the existing skip comparison is unchanged.
   **One known exception to the "any input change re-computes" anti-goal:** `to_json` writes `-0.0` as `0.0`, so a
   change from `0.0` to `-0.0` alone does not change the key. The values are numerically equal, and no scorer branches
   on the sign of zero.
   **Read pushdown (amended 2026-11-23, spec §7.4a).** A filter on the derived `canonical_match_key` alone did not
   reach the gradientsports dedup window, so the steady state spent 56 min in skip checks. The frames and ball reads
   also filter on the match's provider record keys (`list_contains(?::BIGINT[], match_key)`). One declared control
   read finds those keys in `ops_canonical_pointers`. The canonical filter stays, so the row set is provably the same.
   `tracking_cross_provider` resolves pointers with scalar subqueries, because per-match filtering made the planner
   flip the pointer joins and hash on one thread. `fct_tracking_ball` does the same, so the owner ruling below holds
   for both views. Consequence (owner ruling 2026-11-23, "fail loud + writer
   guard"): a duplicate `(entity, record_key)` pointer no longer silently duplicates rows. A scalar lookup raises
   DuckDB's multiple-rows error in every read that evaluates it for the duplicated key. A duplicate match pointer
   fails the affected match's reads and every whole-view or canonical-only reader, because each one filters or
   projects `canonical_match_key`. A duplicate player or team pointer fails the affected match's reads and every
   reader that projects the looked-up key; a reader that projects none of them, such as `TRACKING_DISCOVERY_SQL`,
   may still succeed (spec §7.4a item 2). The resolution writer refuses to write such a pointer, so the error appears
   at its source.
5. **Lever R — deadline, durable progress, stop handling.** `ComputeConfig` (`compute.*`), calibrated on HF
   `cpu-basic` on 2026-11-24 (perf plan Task 11 Step 3; `docs/ops/deploy.md` gives each measurement): `budget_seconds`
   21300, `startup_allowance_seconds` 300, `finish_reserve_seconds` 450, `layer2_reserve_seconds` 7200,
   `worst_match_seconds` 105, `check_every_frames` 500 (the initial values were 18000, 600, 2700, 1800, 1200 and 500).
   The plan put the uninterruptible pre-check segment into `finish_reserve`; it is not added, because only line_breaking
   runs on HF and `worst_match` covers its whole match. Add it when pitch_control or shape_graphs return to the default
   run (calc-layer spec D10). A match that is already done still costs its skip check: on HF a median 7.9 s per
   line_breaking match and 0.5-0.7 s per SPADL match (the 2026-11-24 steady-state run).
   Per layer, hard deadline = budget − finish_reserve (layer 1 also leaves layer2_reserve); soft
   deadline = hard − worst_match. No match starts after the soft deadline; a scorer checks `should_stop()` every
   `check_every_frames` frames and raises `ComputeAbandoned` past the hard deadline or on a stop: the match writes
   nothing and counts as deferred. Each written match calls `checkpoints.maybe("compute")`, so progress publishes
   during the run. A stop skips every later `finish` phase, cleanup included, and goes to the run-end commit.
   `budget_seconds + startup_allowance_seconds` must stay within the job `--timeout` (a config test).
6. **Visible coverage, no silent gap.** A match not reached is *deferred*, not failed: `ComputeOutcome.deferred_matches`
   and one `compute_deferred` warning per step. The v1 rule "never silently substitute data" (v1 `AGENTS.md`) is
   adopted for v2: any later page that shows `fct_tracking_metrics` must show its coverage.
7. **Lever C — batched TTI: not built.** The gate was: build C only if TTI is ≥ 20 % of pitch_control's per-match
   time under numba. Measured on the Mac (largest match per provider, 2026-11-06): TTI is 6.5 % (gradientsports,
   56.2 s of 863.8 s), 3.7 % (idsse, 17.6 of 471.4 s) and 3.2 % (skillcorner, 7.2 of 229.9 s). numba alone cut TTI by
   about 63 % (gradientsports 152.4 → 56.2 s). C would not fuse the phases that dominate: player extraction
   (`extract`, gradientsports 325 s), ball resolution (`ball`, 91 s) and velocity derivation (182 s), all per-frame
   silly-kicks work. shape_graphs dominates the whole match (gradientsports 4,858 s wall) and numba does not change
   it. These are reported to silly-kicks (handoff `D:\Development\_handoffs\2026-11-06-sk-tracking-batch-gaps-handoff.md`).
8. **line_breaking: no chunk fallback (measured on the Mac, 2026-11-23, plan Task 9 Step 6).**
   `detect_line_breaking` is one silly-kicks call per match, so line_breaking is checked between matches only. The
   gate: build lakehouse-side action chunks (with a "chunked = whole-match" parity oracle) only if one match's
   `detect_line_breaking` time is above 30 s, half the local 60 s stop grace. Measured on the largest match per
   provider: gradientsports 28.5 s (1.5 s under the gate), idsse 14.8 s, skillcorner 6.3 s. The idsse number covers the incomplete idsse action set (D10: 18 to 27 actions per
   match), so the upgrade cycle re-runs the gate after the DFL derive (calc-layer spec D10 item 6). **Decision:** no
   chunk fallback is built. The slowest whole line_breaking match (key, frame build, scorer and write) in the
   recompute of all 169 matches was 35.2 s (median 7.5 s). A stop therefore waits at most about 35 s, inside the
   60 s grace. On HF `cpu-basic` the slowest whole match is 83.3 s, and it sets `worst_match_seconds` (105 s; item 5).
9. **pitch_control and shape_graphs leave the default run (owner, 2026-11-23; calc-layer spec D10).** The
   silly-kicks batch upgrade (`compute_pitch_control_batch`, `compute_shape_graphs`) replaces both scorers, and the
   silly-kicks cycle is late. `DEFAULT_COMPUTE_STEPS` is now `REGISTERED_COMPUTE_STEPS` minus
   `EXCLUDED_COMPUTE_STEPS` (the `TrackingFrameMetrics` group). The code, its skip key, its tests, the bronze tables
   and the mart columns stay. The Workflows page marks the two cards `excluded` and the cards below them `incomplete`,
   so the excluded and partial outputs are not silent (item 6). Two real-scale gates did not run in this cycle and move with the group
   to the upgrade cycle: the lever S oracle on the largest real match per provider, and the lever N backend bench on
   the Mac. The lever N tolerance stays proven on the fixtures and the Task 2 profile. The upgrade cycle puts the group
   back in the default run.

## Consequences

- A nightly run on `cpu-basic` stops cleanly inside its window and the next one continues: the cold backfill takes as
  many nights as the measured cost needs, and after it each night computes only new or changed matches.
- The skip key re-computes on any input change, any declared code change and any library change, and never on a
  docstring or format edit. The cost is one in-DuckDB scan of each match's input rows per run.
- A deferred match has no mart row until a later run reaches it; that is visible in ops, never silent.
- `Settings` is `extra="forbid"`: once a lake config holds a `compute.*` key, older code cannot load it. A rollback
  first restores the config without those keys, then redeploys the older image (`docs/ops/deploy.md`).
- Further speed comes from silly-kicks batch kernels and the owner's later HF scale-out, never from fewer frames.

## Alternatives rejected

- **Downsampling frames (round 1 lever B):** a scope change; the owner rejected it (no loss in quality).
- **In-process parallelism (round 1 lever A):** conflicts with "one heavy match at a time"; withdrawn by the owner.
- **An enumerated lineage fingerprint (round 2):** misses macro branches (`lake_table_present`) in the input views.
- **A hand-kept code-version constant:** easy to forget; the derived code digest replaces it.

## Amendment (2026-11-26, silly-kicks upgrade and calc-layer telemetry cycle)

Spec `docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md` (A6 to A10, R4). This amendment reverses item 9
and changes items 3, 5 and 8. ADR-019 gives the telemetry that the numbers below come from.

**Item 9 is reversed: pitch_control and shape_graphs are in the default run again.** silly-kicks 4.145.0 has the
batch scorers. `EXCLUDED_COMPUTE_STEPS` is empty, so `DEFAULT_COMPUTE_STEPS` is every registered step. No card has
the status `excluded` or `incomplete`. idsse SPADL uses the DFL derive of the library and holds every action
(calc-layer spec D10, closed).

**The two scorers (item 3).** One frame build serves both, as before.

- pitch_control builds the frame index of the match once (`build_pitch_control_index`) and scores in waves of
  `WAVE_FRAMES` frames. The library scores a wave in chunks of at most `MAX_FRAMES_PER_CHUNK` frames
  (`compute_pitch_control_batch_from_index`). The scorer keeps one number for each surface.
- shape_graphs gives the library chunks of `SHAPE_CHUNK_FRAMES` whole frames (`compute_shape_graphs`). It writes
  the players of a team-frame whose source is `ok` and counts every other team-frame by its reason.
- The three sizes are in `compute/tuning.py`. That module is infrastructure for the skip key: a size bounds the
  time between two stop checks, and it never changes a row (`test_the_wave_size_does_not_change_the_values`,
  `test_the_chunk_size_does_not_change_the_rows`).

**One row order for the frame (new).** `build_match_frame` gives the frame in one row order (`in_row_order`:
period, frame, the players before the ball, team, player). The frame reads have no ORDER BY, and DuckDB scans in
parallel, so two runs can get the same rows in another order. The gradientsports and sportec converters keep the
order of their input. The shape graph takes the players of a team-frame in row order and breaks a tie between two
edges by that order. Without the one order, the position labels of some frames depended on the scan order. On the
largest gradientsports match of the Mac lake, three scorings of the same rows gave three results (2026-11-26). About
200 of 5 085 212 labels differed: pairs of players of one team that exchange their labels, in about 100 frames. With
the one order, two processes gave the same rows. So the output of a tracking scorer is a function of the rows of the
match and of the code, which is what the skip key states. A change of `compute/frames.py` is on the digested lists,
so every tracking match was computed again once after this change.

**The stop check (item 5).** A scorer checks for a stop before each wave (pitch_control) or each chunk
(shape_graphs). No code reads `compute.check_every_frames` any more. Amendment 2026-12 (TODO V2-3, local-install
spec §13.3): the setting and `ComputeControl.check_every` are gone. A saved config that still holds the key loads,
because the loader drops a retired key with one warning; `lakehouse config prune` removes it from a lake's config.

**The gates that moved with the two scorers (the last paragraph of item 9), on the Mac lake on 2026-11-26**
(264 matches, 169 with tracking; Apple M4 Pro; numba backend):

| Gate | Result |
|------|--------|
| Lever S oracle: the batch scorer against one `compute_pitch_control` call for each frame, on the largest match of each provider | skillcorner 125 190 values, idsse 291 934, gradientsports 508 484: no value differs |
| Lever N backend bench (`tests/bench/test_bench_pitch_control_backend.py`, numba against numpy on a real match) | passed |
| A new scorer is not slower per frame than the code that it replaces (the same profiler, the largest match) | pitch_control 0.56 to 0.67 ms a frame (before: 3.2 to 3.6); shape_graphs 2.6 ms a frame (before: 5.7 to 19.1) |
| Three pairs of (`WAVE_FRAMES`, `MAX_FRAMES_PER_CHUNK`) and three values of `SHAPE_CHUNK_FRAMES`, largest gradientsports match | the same time (1 % and 0.3 %) and the same peak (10.3 to 11.0 GB) |
| line_breaking chunk gate (item 8: build chunks only above 30 s for one `detect_line_breaking` call) | 4.25 s for the largest match (before: 28.5 s): no chunk fallback |

`tests/bench/budget.json` has a new section, `tracking_scorers`, with the milliseconds a frame and the peak memory
of both scorers for each provider. The bench test measures them from this cycle on.

**Memory.** The peak of a scoring process is the frame build of the match, not a scorer call: 10.3 GB for the
largest gradientsports match, 5.7 to 5.8 GB for idsse and 3.2 GB for skillcorner. No size of `tuning.py` moves
it. A whole run over the Mac lake peaked at 11.0 to 13.2 GB (the six runs that scored matches).
So a 16 GB Mac has less than a quarter of its memory free on a lake with gradientsports matches. The HF lake holds
the 64 public gradientsports matches too (its saved config has `gradientsports_public` active). On `cpu-basic`
(Linux, 16 GB) a process that scored one step of the largest gradientsports match peaked at 5.5 to 5.6 GB, idsse
at 4.1 to 4.2 GB and skillcorner at 2.0 to 2.1 GB (`ru_maxrss` of the process; the read-only profile job of plan
Task 27, 2026-11-26). The Mac numbers of this paragraph are the resident memory that the bench samples with psutil.
On the Mac, `ru_maxrss` gave 9.3 GB for the line_breaking step of that gradientsports match, so the measure does
not explain the difference between the two systems. Its cause is not measured.

**The budget and the job's own limit (new; spec R4).** `runs/budget.py` compares `budget_seconds` plus
`startup_allowance_seconds` with the limit that the platform gives the job (`HF_JOB_TIMEOUT`) at the start of a
run. A budget that does not fit becomes the limit less the startup allowance, and the run records one
`compute_budget` warning. Before, only a config test held the two numbers together, and a job started with
another `--timeout` could be killed inside a match.

**Where the calibration reads from.** The values of item 5 came from job logs, read by scripts. From this cycle
they come from the lake: `fct_workflow_matches` has the four time parts of each match visit, and
`fct_workflow_runs` has the medians, the first written match and the check time of a current match for each run
and card. A value of `ComputeConfig` is the measured value with a margin of 25 % or more.

Measured on the Mac lake (2026-11-25 and 2026-11-26, eight runs). The numbers of the three tracking steps are
from the four runs after the change of the frame row order, which computed each of the 169 tracking matches once:

- a written match, median by provider: pitch_control 90.3 s (gradientsports), 76.7 s (idsse), 25.1 s
  (skillcorner); shape_graphs 234.5, 186.0 and 56.6 s; line_breaking 8.9, 7.8 and 3.7 s; SPADL 0.1 to 0.6 s;
- the slowest written match: pitch_control 124.5 s, shape_graphs 334.7 s, line_breaking 12.8 s;
- a current match (the skip check), median: the tracking group 0.7 s, line_breaking 0.7 s, SPADL 0.02 to 0.20 s;
- a run with no new match: 8.2 and 8.3 minutes for 264 matches (two runs).

`worst_match_seconds` must now cover one visit of the tracking group (the frame build, both scorers and their
writes), and `finish_reserve_seconds` must hold the segment that a stop cannot interrupt (the key reads and the
frame build).

**The values for `cpu-basic` (item 5; measured on the HF lake, 2026-11-26 to 2026-11-28; plan Task 27).** Seven
scheduled runs computed each of the 91 tracking matches once (64 gradientsports, 7 idsse, 20 skillcorner):

- a written match of the tracking group (one visit: the frame build, both scorers and their writes), median by
  provider: 1 028.7 s (gradientsports), 817.9 s (idsse), 258.2 s (skillcorner); the slowest visit: 1 539.7 s;
- line_breaking, a written match: median 23.8 s, the slowest 37.6 s; SPADL, median by provider: 1.6 to 2.7 s;
- the key check and the frame build of one tracking visit: median 18.8 s, the largest 43.1 s;
- a current match (the skip check), median: the tracking group 7.4 s, line_breaking 6.3 s, SPADL 0.4 to 0.6 s
  (the seven runs and the eighth run of the next line);
- a run with no new match: 20.9 minutes for 91 matches (one run, the eighth, 2026-11-28); its skip checks took
  17.6 minutes (SPADL 52.9 s, the tracking group 557.9 s, line_breaking 446.5 s);
- a stop at the hard deadline was seen 1.6 s to 18.2 s after it (five runs); the work after the last compute step
  took 18 s to 23 s;
- the peak resident memory of a whole run (`peak_rss_mb`, MiB): 6 102 to 7 752 in the six runs that wrote 11 to 18
  tracking matches, 5 775 in the run that wrote two, and 3 780 in the run that wrote none.

So item 5 has two new values. `worst_match_seconds` is 1950: the slowest visit, x1.25, rounded up to 50 (before:
105, the line_breaking match of item 8). `finish_reserve_seconds` is 500: (the 34 s tail + the merge budget 300 s +
one publish 6.3 s + the largest check and frame build 43.1 s) x1.3, rounded up to 50 (before: 450). `budget_seconds`,
`startup_allowance_seconds` and `layer2_reserve_seconds` do not change.

What the two values change. With 105 s, a run started a tracking visit that it could not finish: five of the six
runs that reached the layer 1 deadline abandoned one visit and lost 293 s to 740 s of work. With 1950 s, a run
starts no visit in the last 1 950 s before a hard deadline. So a run that reaches the layer 1 deadline writes one
tracking match fewer (in each of the six runs, one written visit started in that window), and it abandons no
visit. One value serves both layers: line_breaking can start new matches for about 5 250 s of its reserve (7 200
less 1 950), about 220 matches at its median.

## Amendment (2026-12-25, Dependabot resolution cycle)

Spec `docs/superpowers/specs/2026-12-25-dependabot-resolution-design.md` of the repository root (D2, R4; owner
decisions O1, O4 and P6 of 2026-12-25). This amendment extends item 4. The library versions are a part of the skip
key. Until now no rule said when one of them can change. Now a rule does.

**Why.** A change of one library version changes the key of every tracking match, so each match computes again.
Dependabot pull request #672 (pyarrow 26.0.0 to 26.0.1, a patch release) re-keyed the 169 tracking matches of the Mac
lake. The work took nine long nightlies. A new re-key costs about 13.5 h on the Mac lake, which is about 4 nightlies
at the layer budget of 12,300 s. For the 91 tracking matches of the HF lake it costs about 21.3 h. Both numbers are
inferred from one measured run (44 matches in 3 h 31 min) and from the calibration of this ADR. A rollback of such a
release re-keys back, so it costs the same time again.

**The hold.** `TRACKING_LIBRARIES` names ten libraries.

- Six are direct pins of `pyproject.toml`: defusedxml, duckdb, numpy, pyarrow, silly-kicks and xxhash. The `/v2`
  entry of `.github/dependabot.yml` has one `ignore` item for each, with the three version update types (major,
  minor and patch). So Dependabot opens no version pull request for them. A security update still arrives, because
  an item of that form does not stop it.
- Four are transitive: numba, llvmlite, scipy and pandas. Dependabot opens no version pull request for them. Only a
  relock can move them, for example when another package raises a requirement.

**The two guards** are in `tests/unit/test_skip_key_hold.py`.

- Guard 1 (`test_the_hold_list_equals_the_direct_skip_key_libraries`): the hold list equals the direct skip-key
  libraries, and each item has the one form that keeps the security updates. It fails when a library joins the key
  with no hold, and when a hold stays for a library that left the key.
- Guard 2 (`test_the_lock_holds_exactly_the_recorded_versions`): `uv.lock` holds exactly the one version that
  `skip-key-hold.toml` records for each of the ten. So each change of one of the ten in the lock turns v2 CI red: a
  security update, a grouped pull request that moves a transitive library, or a manual relock. The pull request
  stays red until a commit changes the record.

**The re-key cycle** is the only way a skip-key library moves. It moves all outdated skip-key libraries together,
and it changes the record in the same commit. Four conditions start one: a security update on one of the ten that
the owner accepts; a fix that v2 needs; a cycle that changes the code digest of every step in any case; or the bound
below. The procedure is in `docs/ops/deploy.md`, "The re-key cycle of the skip-key libraries".

**The weekly table.** The job `check-v2-blockers` of the weekly review (ADR-020) runs `scripts/held_versions.py`.
The script writes one row for each of the ten libraries: the locked version, the newest release, and the days
behind. The days behind are the whole days since the upload of the oldest release that counts and is newer than the
locked version. Only a final release counts. A pre-release, a dev release and a yanked release do not count. A
release at or above a version that `dependency-caps.toml` records as capped does not count while that record
stands. The table shows such a release in a column of its own, with its age. pandas 3 is such a release: taipy-gui
caps pandas below 3.

**The bound (P6).** The step is red when a library is more than 180 days behind. On 2026-12-25 the largest number
was 45 before 13:46Z and 46 after it: the lock holds xxhash 4.0.2, and xxhash 4.1.0 is from 2026-11-09T13:46Z. The
number of xxhash is 180 on 2027-05-08, a Saturday, and the scheduled review runs on Mondays. So the first red
scheduled run is that of Monday 2027-05-10, if no re-key cycle runs before.

**Rejected.**

- *duckdb 2.0.1 and xxhash 4.1.0 in this cycle* (O1). Each of them re-keys every match, so the owner holds both.
- *A hold with no notice.* A hold that nothing reports becomes permanent, and nobody decides that. The weekly table
  and the bound make the age of the hold visible.

## Amendment (2026-12-30, compute delegation cycle)

Spec `docs/specs/2026-12-29-v2-compute-delegation-design.md` (D8, D16, D21, R29, R30; owner decisions P1 to P16 of
2026-12-29) and ADR-023. This amendment extends item 4 (the skip key) and two sentences of the context. Item 5
(the deadlines) does not change.

- **"HF governs (the lake holds public data only)".** The sentence is about the HF lake, which still holds public
  data only. A delegated compute is another thing: it uploads the stored input of a match, public or private, to a
  private staging bucket of the lake that runs it (owner, 2026-12-29). ADR-006 has the amendment for that place.
- **"No in-process parallelism this cycle (HF scale-out ... is later, owner-scheduled work)".** That later work is
  ADR-023. A run with `delegate.mode: hf` computes its stale tracking matches in parallel `cpu-upgrade` jobs. The
  coordinator still computes one match at a time, and every limit of this ADR (the budget, the two deadlines, the
  finish reserve) holds for it unchanged.
- **The skip key and a delegated unit.** No digested module changed, so no key changed. A delegated unit runs the
  step object of the registry, unchanged, on the input of one period or one match. Three things are outside the
  skip key: the load of one period, the join of the periods, and the key functions that `delegate/steps.py` names.
  Four things hold them. The code id is the SHA-256 of the coordinator's code archive, and a result of another code
  id is never taken. Each class of result (card, provider, unit form, CPU model) is compared with a local match in
  each fan-out before a result of that class is served. The equality tests hold the period form against the whole
  match. `lakehouse delegate prove` compares chosen matches of a real lake.
- **One hash pass.** `input_key.read_content_hash` keeps the hash of each of the four frame reads for the compute
  phase of one run. The frame group and `line_breaking` then hash a match one time, not two. This applies with
  delegation on and off. A test computes the view closure of the reads and fails when it holds an output table of
  a compute step, so the kept hash is the hash that a second pass gives.
- **The tolerance between CPU models.** `CPU_MODEL_TOLERANCE = 1e-6` is new in `compute/backend.py`, for
  `control_fraction` of `pitch_control` between the coordinator and a job (owner, P6). At most one row in 10,000 of a
  match can differ by more, up to one grid cell of a frame, 1/1600 (owner, P22; ADR-023). `BACKEND_TOLERANCE` keeps
  its value and its meaning: numba against numpy.
