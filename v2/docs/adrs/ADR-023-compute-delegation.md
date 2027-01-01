# ADR-023: A run delegates the tracking computes to parallel HF Jobs

## Status

Accepted (2026-12-29). The delegation spec `docs/specs/2026-12-29-v2-compute-delegation-design.md` (revision 8) and
its plan `docs/plans/2026-12-29-v2-compute-delegation-plan.md` (revision 5), both A/B-reviewed and owner-approved
(owner decisions P1 to P16 of 2026-12-29). Revision 9 of the spec holds the changes of the review of the
implementation and the owner decisions P17 to P21 of 2026-12-30. Revision 10 holds the results of runs 1 to 4 and the
owner decision P22 of 2026-12-31. The part "Measurements" holds the records that the design uses and the runs on real
data of spec §5.3. A run that has no record there has not run yet.

## Context

- A full recompute of the three tracking cards takes 9.2 hours on the Mac Mini and about 22 hours on the HF install
  (spec R10). The work is one scorer on one core, match after match. A silly-kicks upgrade computes every match
  again, and the HF install has never finished its cold backfill inside one night.
- An HF Job of the flavour `cpu-upgrade` has 8 usable cores and 32 GB, and its cost is small: the seven jobs of the
  experiment cost about 0.12 USD (R15, R18). The owner's account has 1 TB of storage.
- The owner's requirements (2026-12-29): the calculations run in parallel HF Jobs; a run can still compute
  everything on its own machine; a local install and the HF install use the same code; staged data is private, for
  public and for private matches; the upload is the stored ingestion output, so a change of a calculation needs no
  new ingestion; the unit of work is the period; the rows of two CPU models are compared with a tolerance.
- Rules that the decision touches: the calc layer has no HF round-trip; a run holds one heavy match at a time; the
  restricted root is the only place of a private match; output logic lives only in digested modules; the
  job-control token has one reader module. Each of them gets an amendment (decision 14).

## Decision

1. **One package, two ports, one seam.** The package `lakehouse.delegate` holds the planner, the bundle code, the
   worker and the fan-out. `delegate/ports.py` defines two ports: `Executor` (launch, state, cancel, the active jobs
   and the storage use of the account) and `StagingStore` (put one object or several, list, read, delete, privacy).
   `delegate/hf.py` holds the HF form of both and is the one module of the package that imports `huggingface_hub`
   and reads a token.
   `lakehouse.compute` does not import the package: `compute/base.py` defines the protocols, and `runs/run.py` gives
   the compute the delegation object when `delegate.mode` is not `off`. Import contracts hold that direction.
2. **Off is the default, and the run is the only writer.** `delegate.mode` is `off` for every install kind. With
   `off`, the order of the run, the code that computes a match and the rows are those of a run before this ADR.
   With `hf`, the run that holds the lease is the coordinator. For each step with an entry in `delegate/steps.py`
   (the frame group in layer 1, `line_breaking` in layer 2) it opens a fan-out before the step and closes it after
   the step. `lakehouse reparse` delegates as `lakehouse run` does. No job and no second process writes a lake: a
   served result goes through the write path of the loop (`_settle`), as a local result does.
3. **Three answers for a match.** Before the loop computes a match, it asks the open fan-out. "Not mine": the loop
   computes the match. "Compare": the loop computes the match, settles it at once, and the fan-out compares its rows
   with the rows of the jobs. "Served": the fan-out gives the joined rows of the units and their item counts, and
   the loop settles them. A match is served whole or not at all.
4. **Every failure ends in the local loop, and every wait has a limit.** A failure of the delegation leaves the
   matches that it concerns to the local loop, and it has one of twelve named kinds in `ops_errors`
   (`delegate/kinds.py`). Seven are warnings. Five are errors, and an error fails the run although its rows are
   right, because a guard found a defect. A fan-out has a time budget: a share of the time to the soft deadline of
   its layer (`delegate.hf.layer_time_share`), at most `delegate.hf.fanout_seconds`. When the budget ends, the
   fan-out waits no more. The jobs go on to their own time limits, and their results stay for the next run.
5. **The unit is the period.** A match goes as one unit for each period when its data meets the conditions of spec
   D6 (two teams in each period, a keeper of the roster in each period for SkillCorner, a period on each action for
   `line_breaking`, no row with a null period that the whole-match path refuses). Every other match goes as one
   whole-match unit.
6. **A worker runs the unchanged step.** A job gets one job file and no token. Each unit runs in its own process
   with one thread. It makes an in-memory lake from the files of its period and runs the step object of the
   registry, unchanged. It replaces only public fields of the step: the `writer`, by a collector that writes
   nothing, and the scorer of a card that the unit must not compute. So no copy of output logic exists outside the
   skip key. One key process for each match computes the skip keys with the functions of the step. A key that
   differs from the coordinator's key stops every unit of that match (`delegate_refused`).
7. **Done is a file with the run's key and code id.** A unit is done when its manifest and its file are listed with
   the sizes of the manifest, the manifest names the expected key and the present code id, and the SHA-256 of the
   file is right after the read. The state of a job is never proof. The code id is the SHA-256 of the archive of
   the coordinator's own `lakehouse` package, its `pyproject.toml` and its `uv.lock`. A job installs the locked
   packages and runs that archive, so a worker always runs the code and the versions of its coordinator, and no
   image deploy is needed. A stored result of another code id is never taken.
8. **A result is served only under a passed comparison of its class.** The class of a result is its card, the
   provider, the unit form (period or whole match) and the CPU model of its job. For each provider and unit form, the
   smallest match is the first canary: the coordinator computes it locally and compares. A comparison sorts both sides
   and needs equal row counts and equal values in every column. One column has a tolerance: `control_fraction` of
   `pitch_control` can differ by `CPU_MODEL_TOLERANCE = 1e-6` (owner, P6), because two CPU models differ in the last
   bits (R17). At most one row in 10,000 of a match can differ by more, up to one of the 1,600 grid cells of a frame,
   0.000625 (owner, P22). A last bit can switch such a cell ("Measurements", run 3). Every difference is in the
   telemetry of the fan-out. A failed comparison is the error `delegate_mismatch`: the fan-out cancels its jobs,
   deletes the results of the step under the code id and blocks the step for that code id.
9. **The staging store is one private bucket for each lake.** Before every upload and every launch the coordinator
   reads the privacy of the bucket and stops when it is not private (`delegate_not_private`). A lake has a random
   id in `delegate/identity.json` of its lake root, and the bucket root holds an owner mark with that id. A fan-out,
   a proof and a purge stop when the mark names another lake (`delegate_wrong_lake`). The stored input of a match
   has an address that comes from the hashes of its reads and from the columns of its tables, not from code. So it
   is uploaded once and stays while it is current (owner, P16). Each opening of a fan-out cleans the bucket.
10. **Two tokens, and no token in a job.** The launch token is `LAKEHOUSE_HF_JOBS_TOKEN`. The staging token is the
    new `LAKEHOUSE_HF_STAGING_TOKEN`, a fine-grained token with write on the one staging bucket. `delegate/hf.py` is
    the second reader module of the launch token and the only reader of the staging token. The launch call sets no
    secret, and the environment, the command, the labels and the job file hold no token. A job mounts the staging
    bucket two times: the input read-only and the output read-write. Until a fine-grained Jobs token is proven, the
    launch token is the classic `write` token, and the same classic value can stand under both names; `doctor`
    warns on each run of its check (owner, P9 and P15).
11. **Every limit is a setting with a default, and each default names its evidence.** The block `delegate` of the
    config holds the mode, `min_matches` and the HF settings: the jobs of one fan-out (12), the jobs of the account
    (40), the storage limit, the time limits and the shares. `lakehouse config set` changes each of them (owner,
    P8). A test fails when a limit has no record behind it (`delegate/limits.py`, `EVIDENCE`).
12. **The run records where each row was computed.** Four append-only ops tables hold the fan-outs, the matches,
    the units and the jobs. A served visit keeps its outcome and has the item counts of its units, so the quality
    limits judge a delegated run as they judge a local run. The timing limits leave out served visits. The spend of
    a job is its rate multiplied by its run time. A job with no recorded end counts with its time limit, and
    `status` and the pages show that spend as "at most". The Workflows page shows "in a job" for a served visit.
    That page, and the spend line of a run on Monitoring, Runs and the public page, name the job spend beside the
    process cost.
13. **The operator's commands.** `lakehouse status` has a part "Delegation". `lakehouse doctor` has the check
    `delegate.config`, and `lakehouse doctor --hf` has the check `hf.staging`. `lakehouse delegate prove` computes
    chosen matches in jobs and compares them with the rows that the lake holds; it writes no row.
    `lakehouse delegate purge` deletes every staged object of the lake, and `purge --blocks` deletes only the
    blocks. `lakehouse config prune --block delegate` saves the config without the block, for a rollback.
14. **Amended rules.** Each rule that this decision touches has a dated amendment in the document that owns it:
    `AGENTS.md`, ADR-006, ADR-014, ADR-017, ADR-019, the ingestion spec, the calc-layer spec, the performance spec
    and the telemetry spec. One new rule in `AGENTS.md` holds the five rules that a change must not break:
    delegation never trusts a job.

## Consequences

- With `delegate.mode: hf`, a full recompute is a fan-out of up to 12 jobs in place of a night of one core. In run 3
  the jobs of the two steps took 34 and 4 minutes for 169 matches. The plan took 9 minutes and the first upload 13.
  Run 4 measured the writes: about 2 s for each match. With these times a full recompute of the 169 matches needs
  about 1.1 hours, first upload included, and the Mac alone about 8.8 hours (the times of run 4 for each provider).
  Both numbers are sums of measured parts. No run has done it from start to end with the writes.
- A quiet night with `mode: hf` starts no job and uploads nothing. Its extra cost against `mode: off` is the skip
  lookups of the planner and one listing of the bucket.
- A run hashes each of the four frame reads of a match once, with delegation on and off. Before this ADR it hashed
  them two times. This is the one change that also applies with `mode: off`.
- No digested module changed, so no match computes again because of this ADR. `scripts/compare_locks.py
  static-part` gives the same output on `main` and on the branch.
- The private staging bucket is a further place of a copy of bronze rows of private matches, with names of persons
  and native ids, while the copy is current. The rule of the restricted root has an amendment for it (ADR-006).
- Three things are outside the skip key: the load of one period, the join of the periods, and the key functions
  that `delegate/steps.py` names. The code id, the comparison of each class in each fan-out, the equality tests and
  `lakehouse delegate prove` hold them.
- A saved `delegate` block and the staging token in the credentials file each stop an older release at its start.
  `docs/ops/deploy.md` gives the deploy order and the rollback order.
- A copy of a lake has the lake id of its source, so a copy needs its own bucket.
- With the classic `write` token as the launch token, the nightly process of an install holds a token that reaches
  the whole account and the buckets of the organisation. The owner accepted this for the interim (spec K3). One
  module reads the token, and no job gets it.
- The HF install runs with `mode: off` until its next deploy, which the owner schedules (P14).
- Jobs that still run at the soft deadline are not cancelled. They cost cents, and their results serve the next
  run under a new comparison.
- A comparison needs one small local match for each class in each fan-out. On HF `cpu-basic` that is the largest
  fixed cost of a fan-out (spec K13).

## Alternatives rejected

- **An injectable builder and scorer on the coordinator** as the seam. A stand-in frame would pass through digested
  code, and the wait would count as build time. The seam is a context variable of `compute/base.py`.
- **A plan that the loop computes while it visits.** A visit cannot be put aside and taken up again without a change
  of the span model of ADR-019. The planner makes one hash pass before the loop, and the loop reads the memo.
- **A comparison of every match, or of none.** Every match costs the whole local time. None trusts a job. A passed
  comparison covers its class, and the smallest match of each class is compared first.
- **A digest entry for `lakehouse.delegate`.** It would compute every match again now, and the stored rows would
  stop being the reference of the proofs. The code id is the identity of that code.
- **Warnings for a mismatch, a refusal, a bucket that is not private and a wrong lake.** Each means that a guard
  found a defect, and a warning is not shown as an error of the run.
- **The worker code in the job image.** The Mac install would wait for an image deploy of the same commit. A job
  gets the code as an archive and the packages from the package index.
- **An address of a stored part from the hashes of bronze files.** The address comes from the read hashes and the
  columns of the stored tables. The read hashes are the input of the skip key, so the address changes exactly when
  the input of a calculation changes.
- **`HF_TOKEN` as the staging token, or a fallback from one secret name to the other.** The data token of an HF
  install writes the lake. A fallback is a second code path for the interim.
- **A `timeout` of each job that fits the budget of the fan-out.** A cut job loses its work for the next night too.
  The budget limits the wait, not the jobs.
- **A new launch for a job that was not scheduled.** A second launch would wait for the same hardware.
- **A proof without the owner mark, or with saved settings.** The proofs upload stored parts that the later nightly
  uses, and a saved key stops the installed release. `prove` makes the lake id and takes its settings as options.
- **A column on an existing ops table in place of `ops_delegate_matches`.** A unit row cannot say `local` for a
  match that has no unit.
- **One chained fan-out after dbt `+fct_actions`** (owner, P7). Its clean form makes `line_breaking` a third member
  of the step group, which changes a digested module. It belongs to a cycle that re-keys.
- **A local process pool as a second mode** (owner, P10), **timing limits for delegated units** (owner, P12) and
  **delegation of ingestion and of the SPADL steps.** A SPADL visit takes 1.6 to 2.7 s on HF, so a fan-out costs
  more than it saves. The parsers change with the next silly-kicks upgrade.
- **A block that is left out of a saved config when each value is a default**, as the way to a rollback. It changes
  the rule that a lake keeps the values of its saved config. `lakehouse config prune --block delegate` removes the
  block as one named step.

## Measurements

**Before the cycle** (spec §3 names the source of each record):

| Record | Fact |
|---|---|
| R10 | Full recompute: Mac Mini 9.2 h (169 matches); HF `cpu-basic` 21.8 h (91 matches). Quiet night: Mac 504 s. |
| R15 | A `cpu-upgrade` job has 8 CPUs by cgroup quota and 32 GB. Eight processes cost 1.10 of the time alone. |
| R15 | Whole match on one core, the largest of each provider: 1,533 / 856 / 368 s; peak 6,408 / 4,137 / 2,311 MiB. |
| R16 | A job that mounts one private bucket two times works with no token. It is ready 18 to 32 s after its creation. |
| R17 | `shape_graphs` and `line_breaking`: equal rows on the Mac and on AMD. `pitch_control`: at most 2.6e-7 apart. |
| R18 | Model of the job time for 169 matches in period units: 64 / 32 / 22 / 14.5 minutes with 4 / 8 / 12 / 25 jobs. |
| R19 | Per period, the three outputs equal the rows of the whole match. The peak of a period is 0.60 to 0.71 of it. |
| R26 | A mount of a private bucket fails at the start of a job in 0.15 to 0.35 % of mounts (silly-kicks records). |

**The runs on real data** (spec §5.3). Each run needs the owner's yes.

| Run | What it shows | Record |
|---|---|---|
| 1 | Two real jobs with synthetic data (T23): no token, the write check, a cancel, the disk writes | passed on 2026-12-31, second attempt |
| 2 | `lakehouse delegate prove` for six matches of the Mac lake | passed on 2026-12-31 |
| 3 | `lakehouse delegate prove` for all 169 matches; the constants of decision 11 | ran on 2026-12-31: 504 of 507 cards equal |
| 4 | The write path: one delegated run on a rehearsal lake of nine public matches | passed on 2026-12-31 |
| 5 | Two quiet nights of the Mac install with `mode: hf` | not run yet |

**The first attempt of run 1**, 2026-12-30 (22:11Z to 22:14Z): failed, with one job on synthetic data. The job started
after 5 s, passed the archive check, held no token and could not write to its input. Then both units ended with
`PackageNotFoundError`: the telemetry of a unit asked for the installed version of `lakehouse`, and a job installs the
packages without the project (spec D20). The fan-out would have computed each match itself. A unit now takes the
version from the package, the worker processes of the tests have no installed project either, and a worker names the
place of a fault in the code. No file on the Mac held a byte of the 26 staged objects (U17: the client keeps 26 small
index files of the uploads and one log). The job and the staged objects are gone.

**Run 1, second attempt**, 2026-12-31 (01:44Z to 01:47Z): passed. Job 1 waited 4.5 s and ran 59 s on 8 cores (AMD EPYC
7R13): archive check good, no token, input read-only, two of two units computed, and eight result files that the write
check did not need to write again. The rows equal the rows of the Mac: `pitch_control` at most 2.2e-16 apart,
`shape_graphs` with no difference. Job 2 was cancelled at once and left no result. The upload of 26 objects (3.6 MB)
took 20 s. On the disk of the Mac the uploads left 42 index files of at most 3 KB and one log of the client, and no
file held a staged byte (U17). The log holds no token and no name of a staged file. The reads of the results wrote no
file (U7). The test deleted its objects. One empty placeholder, `out/.keep`, stays in the bucket.

**Run 2**, 2026-12-31 (01:49Z to 02:18Z): passed with exit code 0. The command took the match with the fewest and the
match with the most player rows of each provider, and it compared 18 cards with the rows of the lake. All 18 are equal
by the rule of D9: `shape_graphs` and `line_breaking` with no difference, `pitch_control` at most 2.6e-7 apart (the
tolerance is 1e-6).

| Part of run 2 | Time | What it did |
|---|---|---|
| The plan on the Mac | 8 min | The hashes of the inputs of all 169 matches, before the choice of the six |
| The upload | 119 s | 122 files of the six matches, the code archive and the run part, 286 MB: one call for each file |
| The job of the frame step | 950 s | 15 units (five matches in periods, one match as a whole) on 8 cores, 5 s in the queue |
| The job of `line_breaking` | 105 s | 14 units, 5 s in the queue |

The two jobs had 1,054 s of run time together, about 0.01 USD at 0.03 USD for each hour. Each file of the write check
was there at the first look (60 files in the first job). At its end the command deleted its own folder, and the stored
parts of the six matches stay in the bucket. On the disk of the Mac the Hub client left 159 index files (383 KB in
all) and one log with no token and no file name. Two facts of this run changed the code:

- **One upload call took about 0.9 s, whatever the size of the file.** A match has 19 to 23 files, so it took 13 to
  24 s, and 163 more matches would need about 50 minutes: more than `stage_seconds` has. The files of a part now go up
  in batches of 32 MiB, and the manifest still goes last, in a call of its own.
- **The Hub client drew progress bars into the log**: 4,700 lines for this run. The delegation now asks the client for
  none.

**Run 3**, 2026-12-31 (04:20Z to 05:30Z): ended with exit code 1. The command compared 507 cards of 169 matches with
the rows of the lake. 504 cards are equal by the rule of that day. `shape_graphs` and `line_breaking` have no
difference in any match. Three `pitch_control` cards, all of SkillCorner matches, have one frame each above the
tolerance of 1e-6: 4.3e-5, 2.2e-5 and 7.0e-6. The other `pitch_control` cards are at most 9.3e-7 (SkillCorner), 7.5e-8
(Gradient Sports) and 1.9e-8 (IDSSE) apart. 20 jobs ran, each on an AMD EPYC 7R13. None failed, none was launched
again, and no write needed a repeat.

| Part of run 3 | Time | What it did |
|---|---|---|
| The plan on the Mac, up to the first upload | 9 min | The facts and the hashes of the inputs of all 169 matches |
| The upload | 798 s | The stored parts of 163 matches, 5.9 GB, 4.9 s for each match |
| The jobs of the frame step | 34 min | 10 jobs, 346 units, 1,565 to 2,039 s for each job, 5 s in the queue |
| The comparison of 338 cards on the Mac | 7 min | The rows of the lake against the results |
| The jobs of `line_breaking` | 4 min | 10 jobs, 344 units, 160 to 230 s for each job |
| The comparison of 169 cards on the Mac | 3 min | The rows of the lake against the results |

The jobs had 5.7 hours of run time together, about 0.17 USD.

**The cause of the difference between two CPU models** (R17), established on the three matches of run 3. silly-kicks
stores the smoothed positions as 32-bit numbers and takes the velocities from them. At the end of a track the smoothed
value often lies in the middle between two 32-bit numbers. The last bit of the 64-bit value, which depends on the CPU,
then decides the rounding. One rounding step is 4e-6 m, up to 5e-5 m/s in a velocity, and about 1e-7 in a frame. In 31
of the 36 largest differences of these matches one such step gives the value of the job exactly. The kernel also has a
hard limit: a player has no influence on a grid cell that the ball reaches first. When the two times are equal to
about 1e-7, a rounding step switches the cell, and one of the 1,600 cells of the grid changes a frame by at most
6.25e-4. That is what the three frames show: with that one cell switched, the value of the Mac is the value of the
job. Both values are right results of the formula. The owner answered with the two-part rule of decision 8 (P22).
The rule of run 3 was 1e-6 for every row. By the new rule all 507 cards are equal: each of the three matches has two
rows above 1e-6, the two teams of one frame. The cause is in silly-kicks. A session of that project was told on
2026-12-31, and no change is decided there.

**Run 4**, 2026-12-31 (11:00Z to 12:05Z): passed. A local run built a small encrypted lake from nine public matches,
three of each provider, and computed them. A script then took the rows of the three output tables out of the lake and
kept them as the reference. A second run with `mode: hf` computed the nine matches again. It ended `ok`, and it listed
and fetched nothing. Of its 27 cards, 15 were served from jobs and 12 were compared and computed on the Mac (four
matches, the first of each provider and unit form). Each card has a served match with rows for each provider. The
three tables equal the reference: `pitch_control` at most 1.9e-7 apart, the other two with no difference. The counts
of input and excluded items are equal. A library warning counts one time for each unit, as spec D17 says. A third run
found each card done, started no job and made the job spend final.

| Part of run 4 | Local run | Delegated run |
|---|---|---|
| The frame step, nine matches | 2,010 s | 1,000 s |
| `line_breaking`, nine matches | 51 s | 99 s |
| One match of the frame step on the Mac | 78 to 338 s | 1.5 to 2.8 s for a served match |

- **The fan-out of the frame step** planned in 15 s and uploaded 364 MB in 44 s. The Mac computed the four compared
  matches in 884 s while the two jobs ran (850 and 935 s). It then waited 31 s, and it wrote the five served matches
  in 10 s. With so few matches the compared ones set the time. Their number does not grow with the number of matches.
- **`line_breaking` alone is slower with jobs.** Its jobs need about 90 s to start, check the inputs and compute, and
  the Mac computes nine matches in 51 s. With these times the two ways are equal at about 18 matches.
- **The jobs:** 4, each on an AMD EPYC 7R13, 5 s in the queue, none launched again, 0.55 hours of run time together,
  about 0.02 USD.

**The constants that run 4 confirms** (decision 11):

- **The key check.** One key check held 0.50 GB (SkillCorner), 0.88 to 1.00 GB (IDSSE) and 2.49 to 2.55 GB (Gradient
  Sports), and it took 5 to 18 s with eight at one time. That is at most 0.44 of the predicted peak of a whole match.
- **The time of a fan-out.** For all 169 matches the longest fan-out needs about 3,700 s: 540 s for the plan, 798 s
  for the first upload, 2,040 s for the jobs (run 3), and about 320 s for the writes at 2 s for each match (run 4).
  The limits stay at half of the time to the soft deadline, which was 5,821 s in run 4, and at most 7,200 s.

**The constants of run 3** (decision 11, `delegate/predict.py` and `delegate/limits.py`):

- **Seconds.** A unit of the frame step takes 348 / 361 / 302 s for one million of its own player rows (Gradient
  Sports / IDSSE / SkillCorner), and each of the 346 units took 0.76 to 1.32 of that. The first constants were too
  small for Gradient Sports, by a factor of 2.5: run 3 had 10 jobs in place of 12, with a small margin to their time
  limits.
- **Peak.** The peak of a unit follows its own player rows, not those of its match: 1.48 GB and 1,100 bytes for each
  row (Gradient Sports) is an upper bound, and the frame step used 0.86 to 1.00 of the bound. The job with the
  highest use held 27.2 of 32 GB.
- **The key check.** The first eight key checks of a job held 18.0 to 21.6 GB together. That is at most 0.45 of eight
  whole-match units, so a key check counts with 0.5 of one. The last key check of a job ended at most 146 s after its
  start.
- **The time limit of a unit** is now two times its predicted seconds plus 300 s. With the larger seconds, four times
  would end after the time limit of the job.
- **The stored bytes.** A stored part has at most about 21.5 bytes for each player row, so the storage check plans 24.
- **Confirmed:** the upload budget of 1,800 s, and no match upload after half of the time above 1,200 s.

**The check of the upload format** (spec U6), 2026-12-30, one read of the Mac lake: six matches, two of each
provider, and the three cards. The lake that is made from the uploaded bytes gave the 18 keys of the source lake. The
18 stored results carry the same keys, so the code of this cycle does not make them stale.
