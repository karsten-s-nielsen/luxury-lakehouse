# v2 Local Install as a First-Class Install, and the Install Toolkit — Design

**Status:** APPROVED by the owner on 2026-12-01 ("Approve the spec (Recommended)"). Reviewers A and B approved round 5
(sha256 `91a0a7c85d1b35698e9852efba4e09ddff16bbee47a9d4afdf60e74258b23f6a`; reports
`D:\Development\_reviews\2026-12-01-v2-local-install-spec-r5-{A,B}.md`). After that approval the text changed only to
record the owner's approval in this status line, and the owner's decisions made during execution (O6 to O20, §15) with
the text that each of them changes. Rounds 2 to 5 answered rounds 1 to 4 (§19). The owner's decisions are in §15. No
code until a plan is written, reviewed and approved.

**Spec owner:** Karsten. **Author session:** `lakehouse (Skunk)`, 2026-12-01.
**Branch:** `feat/v2-local-install`, cut from `main` at `c8dc3db2`.
**Round copies:** `D:\Development\_handoffs\v2-local-install\2026-12-01-spec-r{2,3,4,5}.md` (the r1 text was not
kept).

**Amends:**
- the ingestion design (`2026-10-26-v2-ingestion-design.md`): §18 (how a scheduled task gets its secrets, its log
  file, and how the Settings page applies a system-level schedule) and §22.3 (a second exception outside
  `Development`, §15 O4);
- the S1 design (`2026-10-30-v2-s1-encryption-at-rest-design.md`), "Key delivery across processes (owner
  decision 2)": this spec defines the per-platform mechanism that decision left to "the plan";
- the observability design and ADR-012: a run that fails before its history row leaves a failure record, and the
  run's objects carry the error;
- ADR-017 and TODO V2-3: the dead setting `compute.check_every_frames` goes (§13.3);
- `v2/docs/ops/deploy.md`, `v2/docs/ops/troubleshooting.md`, `v2/README.md`, `v2/AGENTS.md` (§13).

**Owner words (2026-12-01), verbatim:**
- "Let's get the Mac Mini to run fully first"
- "I am fine with just the 264 capped matches, but I want to get the installation to work fully. Mostly a POC right
  now (once v2 is done, we will probably take the time to populate all available matches from pining), but it needs
  to be a first class citizen just like the HF install. The Mac Mini is only used by me (literally no other users have
  access), and sitting locally with no access remotely"
- "Picture looks good. In general going forward, I also want to focus on eliminating the need to guess/rediscover by
  future Claude sessions. Not sure what the best design is (tools, MCP, or something else?), but I want to make easy
  for anybody else to close the repos and get installs going without leaving anything to chance that we don't have
  to."
- "approved, proceed" — the approval of the author's outline of 2026-12-01, which §4 to §12 write out: the seven
  items of the Mac picture, the recommendation (the `lakehouse` command line is the one tool, no MCP server now), the
  credentials file in the owner's home folder on the Mac's internal disk, and the scope (this cycle builds everything
  and proves it on the Mac; `doctor` also covers the HF install; scripting an HF setup from a fresh account is a later
  cycle). An `[owner]` tag with quoted words in §4 to §12 quotes that outline, which the owner approved; no file holds
  it.
- The question dialog, after round 1 began: "Yes, in this cycle (Recommended)" (O1, an HF code-deploy command);
  "Warning (Recommended)" (O2); "Accept the recompute (Recommended)" (O3); "Approve the exception (Recommended)" (O4);
  and, after the round-1 reports, "Yes, include V2-3 (Recommended)" (O5).

Tags in this document: **[owner]** the owner decided it; **[call]** the author's call, open to review; **[open]** the
owner must decide (§15 holds none at round 3).

---

## 1. Intent

The Mac Mini holds a v2 lake that is complete for its 264 capped matches. But the install does not work on its own.
Every good run on it was started by hand by a Claude session. The nightly task and the Run button have never
succeeded on this lake, and no failure left a reason. The owner wants the Mac to be a first-class install, like the
HF install: it runs on schedule and from the button, it shows every failure with its reason, it updates by one
command, and it proves its own health.

The owner also wants no future session or person to guess or rediscover how an install works. Today the facts that
operate the Mac live in Claude memory files on one workstation, and a session reads run state with ad-hoc scripts.
This cycle moves those facts into the repo as commands, a manifest and documents, so a fresh clone can set up and
check an install.

## 2. Goals, non-goals, anti-goals

**Goals**
- G1. A scheduled run on a local install gets the secrets it needs and succeeds unattended (§4, §7).
- G2. The Run button starts a run that succeeds, and its output is kept (§6).
- G3. No run fails without a kept reason, on a local install and on HF, including a run that fails before it opens
  the catalog (§6).
- G4. The web app runs as an OS service on a local install: it starts at boot and restarts after a crash, on each
  backend (§8).
- G5. One command checks an install end to end and names the fix for each failed check (`lakehouse doctor`, §10).
- G6. One command shows what has run and how complete the compute is (`lakehouse status`, §11).
- G7. One command deploys a chosen commit to a local install, verifies every file, and can roll back
  (`lakehouse deploy`, §12).
- G8. The repo holds every fact and procedure that an operator or a session needs to set up and operate an install
  (§13).
- G9. The Mac Mini install passes all of the above on its real lake (§14).
- G10. One command redeploys the HF install's code, the ops Space and the job image, and refuses without an explicit
  confirmation (§12.5) [owner O1].
- G11. The dead setting `compute.check_every_frames` is gone from the code and from each lake's saved config
  (§13.3) [owner O5].

**Non-goals**
- The uncapped match set on the Mac [owner]. The owner plans it after v2 is done.
- A retune of the Mac lake's compute timing (`finish_reserve_seconds` 450, `worst_match_seconds` 105; open point 5 of
  the telemetry cycle) [owner: the approved outline leaves it out].
- Scripting an HF setup from a fresh account [owner: a later cycle]. Some of its steps exist only in the HF web
  interface.
- An MCP server [owner]. The command line serves people and agents (§3.6).
- TODO rows V2-1 and V2-2 [owner: deferred earlier, V2-1 to the HF cold-backfill cycle on 2026-11-25 and V2-2 "at an
  opportune time" on 2026-11-26; neither is tied to this cycle's work].

**Anti-goals** (a result that would be a failure even if every test passes)
- A secret in a task definition, a manifest, a log, a page, `doctor` output or the repo.
- A file with a secret that v2 writes (S1 decision 2: "The key is never written to a file the app produces").
- Two sources for one secret that can disagree without a loud error.
- A check that cannot fail. Each new check and guard is watched failing first. A test that needs a secret fails, and
  never skips, when its tier is selected and the secret is missing.
- Python running as root. A privileged step is a printed command that the owner runs.
- A check or a test that writes to the real lake or to HF production. A deploy, its lease and a `config prune` change
  them only with the owner's yes at that time.
- A process that runs old and new code at once.
- A failure that is visible only to someone who already knows where to look.

## 3. Current state, with evidence

All facts below were read on 2026-12-01 without a change to the Mac: the run log objects (`lake/runs/logs/*.json`,
plain JSON), one read-only catalog query (`open_lake` plus `CatalogReader`, with the key in the process only), a read
of the task file with Python's `plistlib` (secret-like names hidden), and the code on `main` at `c8dc3db2`. Reviewers
A and B confirmed the Mac facts independently with read-only checks (§19).

### 3.1 The Mac lake is complete for its capped set

- 264 matches: statsbomb 95, skillcorner 98, gradientsports 64, idsse 7. The Mac has no Wyscout module.
- Run `20261126T150531Z-65d830e3` (trigger `cli`, status ok, 514 s) shows all 8 default compute steps `done` for every
  match: the five SPADL steps (95, 0, 7, 98, 64) and `pitch_control`, `shape_graphs`, `line_breaking` on all 169
  tracking matches. Deferred 0, failed 0, empty 0. `EXCLUDED_COMPUTE_STEPS` is empty
  (`compute/registry.py:44`), and numba runs all six kernels.
- The lake is 8.2 GB and encrypted. The catalog opens with the key.

### 3.2 No run that a person did not start by hand has ever succeeded

Over the lake's life (rebuilt 2026-11-07): 32 runs with trigger `cli` ended ok; 38 runs with trigger `button` and 21
with trigger `schedule` ended with `status: error`; 4 log objects have no `lakehouse.run` line. Since the last good run,
22 runs failed (17 button, 5 schedule). Each lasted 95 ms or less. The catalog has no `ops_runs` or `ops_errors` row
after `20261126T150531Z-65d830e3`.

### 3.3 Why the scheduled run fails

- The task file `/Library/LaunchDaemons/lakehouse-v2-ingestion.plist` (installed 2026-10-27, with the `.cron` side file
  beside it) runs `.venv/bin/python -m lakehouse.cli run --trigger schedule` as the operator. It names 9 variables:
  `HF_HOME`, `LAKEHOUSE_BENCH_CACHE`, `LAKEHOUSE_CONFIG_DIR`, `LAKEHOUSE_DUCKDB_EXTENSION_DIR`, `LAKEHOUSE_LAKE_ROOT`,
  `LAKEHOUSE_RESTRICTED_ROOT`, `TMPDIR`, `UV_CACHE_DIR`, `UV_PYTHON_INSTALL_DIR`. It names no log file.
- v2 refuses every secret-like name in a task definition (`schedule/base.py:45,83-84`). That is correct: the file is
  readable by every local user.
- A run reads the encryption key and the pining token from its environment only (`storage/encryption.py:56`,
  `sources/pining.py:146-150`). No v2 mechanism fills that environment for a scheduled task. S1 decision 2 left "the
  per-platform mechanism" to a plan that did not define it (S1 spec, "Key delivery across processes").
- So the run raises `ConfigError("this lake is encrypted: set LAKEHOUSE_ENCRYPTION_KEY to open it")`
  (`catalog/publish.py:102-103`), and the CLI exits 2 (`cli.py:701-702`). With the key, the run would fall back to the
  public pining token (`sources/pining.py:150`), which cannot fetch the owner's pining artifacts that the Mac's four
  pining modules need.
- The CLI writes the failure as one JSON line to stdout (`cli.py:707-709`). The task names no log file, so the line
  is lost. `launchctl print` gave "last exit code = 2" on 2026-11-29 (telemetry-cycle ledger, Task 37).
- The installed file lacks `ExitTimeOut` and `SoftResourceLimits`, which the current generator writes
  (`schedule/launchd.py:91-93`). Nothing reports that the installed file is stale.

### 3.4 Why the Run button fails, and why the reason is lost

- The button starts `python -m lakehouse.cli run --trigger button` as a child of the web process, in its own session,
  with stdout and stderr sent to `DEVNULL` (`services/runs.py:101-113`). The child inherits the web process's
  environment.
- With the `env.sh` environment the lake opens (the read-only query above). So the 38 failures most likely came from
  web processes started without the key. **Not proven:** nothing recorded how those web processes were started.
- The run fails before `_Run` exists (`runs/run.py:1300-1309`), so it writes no progress object, no history row and
  no error row. Its log object holds a `lakehouse.run` line with `status: error` and no reason. The Runs page lists
  runs from `ops_runs` only (`services/runs.py:150-158`), so these runs are invisible there.

### 3.5 Other gaps that this cycle touches

- **The Settings page cannot apply a schedule on the Mac.** The web composition gives the schedule service the whole
  process environment (`wiring.py:172`), not the filtered task environment of the CLI (`cli.py:498-511`), and always
  `system=False` (`services/schedule.py:72`, a default that `wiring.py` never overrides). With the key in that
  environment, `check_env` raises. Without it, the page would install a second, user-level task beside the system
  task. (Read from the code; the plan proves it with a failing test first.)
- **Two secrets are not masked.** `mask.SECRET_ENV_VARS` (`mask.py:21-30`) lacks `LAKEHOUSE_SESSION_SECRET`
  (`web/app.py:35`) and `LAKEHOUSE_HF_JOBS_TOKEN` (`schedule/hf_jobs.py:33`).
- **In-process masking is Python-level only.** `install_secret_masking` wraps `sys.stdout` and `sys.stderr`
  (`logging.py:170-171`). The `mask.py` docstring (lines 1-5) says that C-level prints and child output escape an
  in-process filter, which is why every HF Job runs under the out-of-process wrapper `python -m lakehouse.mask`.
- **dbt runs in-process.** `runs/dbt.py:136-143` calls `dbtRunner().invoke`; it is not a subprocess. Its output is
  the run process's output.
- **A local web restart signs the operator out.** Without `LAKEHOUSE_SESSION_SECRET`, local mode makes a new session
  key per process (`web/app.py:108-116`).
- **The plain test suite depends on the operator's shell.** It fails en masse when `LAKEHOUSE_ENCRYPTION_KEY` is set;
  sessions remember to `unset` it (Claude memory, not the repo). The opt-in tiers read tokens from the environment
  (`tests/hf/conftest.py:57`, `tests/hf/test_mask_hf_live.py:21,25`, `tests/live/test_pining_live.py:55-57,172`, and
  `GITHUB_TOKEN` in the statsbomb and skillcorner live tests), and the owner-tier pining tests skip without the owner
  token.
- **An owner secrets file and its template exist already.** `v2/deploy/lakehouse.env.example` is the template of an
  owner-only file that the owner keeps at `D:\Development\lakehouse.env`. It names `HF_TOKEN`,
  `LAKEHOUSE_HF_JOBS_TOKEN`, `HF_LAKE_TEST`, `PINING_FOR_THE_DATA_TOKEN`, `PINING_LIST_TOKEN`, `GITHUB_TOKEN` and
  `LAKEHOUSE_HF_SCHEDULED_JOB_ID`. `deploy.md:163` and `scripts/check_hf_token.py` (`--token-env`) refer to it.
  `HF_LAKE_TEST` is a token whose name the secret-like pattern does not match (`schedule/base.py:45`), and
  `LAKEHOUSE_HF_SCHEDULED_JOB_ID` is not a secret.
- **One name, two scopes.** The ops Space's `HF_TOKEN` is the lake-only data token (`deploy.md:110,195`); a Space code
  deploy needs write access to the two Space repos. `HfApi()` takes `HF_TOKEN` from the environment before the cached
  login (`deploy.md:202-211` uses `HfApi()` with no token).
- **The job-image upload is not one commit** (`deploy.md:240-245`): two or three commits, minutes apart, and a job that
  starts between them gets a part of the tree.
- **The code on the Mac is a plain copy, updated by tar over SSH** (`deploy.md:44-65`). Nothing records which commit
  it is. It reports `lakehouse 0.2.0`; `main` is 0.2.1.
- **The Mac's address sits in 12 places in the repo:** `deploy.md:37,54,74,77,83`; `v2/tests/unit/test_socket.py:22-23`
  (a test literal); one line each in three v2 plans (`2026-11-01-v2-t12-file-counts-and-open-files-plan.md`,
  `2026-11-06-v2-tracking-compute-performance-plan.md`, `2026-11-25-v2-sk-upgrade-calc-telemetry-plan.md`); and two
  lines in `docs/superpowers/plans/2026-11-30-dependabot-resolution-plan.md`. §13.4 says which ones move.
- **The Windows task template stops a task after 12 hours** (`<ExecutionTimeLimit>PT12H`, `schedule/windows.py:165`).
- **The dead setting of TODO V2-3:** `ComputeConfig.check_every_frames` (`config/model.py:200`, default 500) and
  `ComputeControl.check_every` (`compute/control.py:46,81,92`). No scorer reads them since 2026-11-25.
  `compute/control.py` is in the code digest of every compute step, and `Settings` forbids unknown keys
  (`config/model.py:57`).

### 3.6 Why the command line and not an MCP server [owner]

An MCP server serves agents only; a person at a terminal cannot use it. It would duplicate the command line, and it
would be one more long-running process with lake access and secrets. The `lakehouse` CLI already writes one JSON
object per result line (`cli.py:151-153`), so an agent reads it as it is. An MCP server can wrap the same service
calls later if a need appears.

## 4. Secrets on a local install: the credentials file

### 4.1 The file [owner: a file in the owner's home folder; call: the details]

- **One secrets file per machine and one template.** The credentials file replaces the owner's
  `D:\Development\lakehouse.env`, and `v2/deploy/credentials.example` replaces `v2/deploy/lakehouse.env.example`, which
  this cycle deletes. The owner writes the file by hand. v2 never writes, edits, copies or prints it (S1 decision 2).
- **Format:** UTF-8 text, one `NAME=value` per line. Blank lines and lines that start with `#` are ignored. No quotes,
  no `export`, no interpolation, no line continuation. A value runs to the end of the line, and whitespace around the
  name or the value is an error. The strict form leaves nothing to guess.
- **Names:** only names of the secret registry (§4.3). An unknown name is an error that names the line number and the
  name, never the value. So a typo fails loudly. `LAKEHOUSE_HF_SCHEDULED_JOB_ID` is not a secret, so it leaves the
  file and goes to the hosts file (§12.1).
- **Path:** `LAKEHOUSE_CREDENTIALS_FILE` names it. Without that variable the default is `lakehouse/credentials.env` in
  the user config folder that `default_bootstrap_file` uses when `LAKEHOUSE_CONFIG_DIR` is unset
  (`storage/roots.py:66-79`): `~/Library/Application Support/lakehouse/credentials.env` on macOS,
  `%APPDATA%\lakehouse\credentials.env` on Windows, `$XDG_CONFIG_HOME/lakehouse/credentials.env` (else
  `~/.config/...`) on Linux. The default does NOT follow `LAKEHOUSE_CONFIG_DIR`, because on the Mac that folder is on
  the lake's disk (verified by both reviewers: the home folder and `Development` are different devices).
- **Missing file:** a missing file at the default path is not an error, so an install that needs no secret (a laptop
  with public modules and no key) works without one. A path that `LAKEHOUSE_CREDENTIALS_FILE` names and that does not
  exist IS an error: an explicit name that leads nowhere is a mistake.
- `v2/deploy/credentials.example` lists every registry name with an empty value and one comment line each: what it
  is, which install kind or machine needs it, its scope, and where the owner gets it.

### 4.2 The checks at load [call; owner O2 for the volume rule]

- POSIX: the file is a regular file (not a symlink), owned by the process's user, with no group or other permission
  bits (mode `0600` or stricter). Windows: the file's access list grants access to the current user only (and to
  SYSTEM, Administrators and OWNER RIGHTS, which Windows adds; OWNER RIGHTS stands for the file's owner, owner decision
  O10). The Windows check reads the file's security descriptor and compares SIDs, never display names, so it holds on
  any display language (owner decision O11). On Windows too the file must belong to the user (or to SYSTEM or
  Administrators), and the check takes the user's SID from the process token, so no tool runs (owner decision O12). A
  failed check stops the process with the exact fix (`chmod 600 <path>`; on Windows `icacls` commands, by the tool's
  absolute path, that name SIDs).
- **Owner decision O13 (2026-12-03).** The checks and the read go through one open of the file. The open never follows
  a link at the path (POSIX `O_NOFOLLOW`; Windows `FILE_FLAG_OPEN_REPARSE_POINT`, so a link or another reparse point
  is refused). Every check that decides is made on the open file (`fstat`; on Windows the security descriptor of the
  handle). So a file or a link put at the path after a look at it is never read. A file that is not UTF-8 text stops
  with that fix, and the message holds no byte of it.
- A parse error names the line and the reason. It names a variable only when it is a registry name, never other text
  of the line: the text before `=` of a mistyped line can be a value (owner decision O12).
- The file is on a different volume from the lake root (S1 decision 2). A file on the lake's volume gives a warning
  that names the accepted residual (audit S1-IMPL-18), not a stop [owner O2: "Warning"].
- A name that is set both in the process environment and in the file must have the same value. A different value is
  an error that names the variable and both sources, never a value, and names the fix: "remove `<NAME>` from the
  environment of the process that started this one, or restart that process after the change" [call; §4.5].

### 4.3 One registry of secret names [call]

- One module holds the complete list of secret names that v2 reads, each with a short description, its scope and the
  install kinds or machines that use it:
  - `LAKEHOUSE_ENCRYPTION_KEY`, `PINING_FOR_THE_DATA_TOKEN`, `PINING_LIST_TOKEN`, `LAKEHOUSE_SESSION_SECRET`;
  - `HF_TOKEN` (on HF: the data token of the Space or the Job, `deploy.md:110-116`; on a workstation: Read on the lake
    bucket, for `doctor --hf`), `LAKEHOUSE_HF_JOBS_TOKEN`, `HF_S3_ACCESS_KEY_ID`, `HF_S3_SECRET_ACCESS_KEY`,
    `OAUTH_CLIENT_SECRET`, `GITHUB_TOKEN`;
  - `HF_LAKE_TEST` (the token of the HF test buckets, for the `hf_space` tier and `scripts/check_hf_token.py`);
  - `LAKEHOUSE_HF_DEPLOY_TOKEN` (new, workstation only: Write on the two Space repos, §12.5).
- Masking (`logging.install_secret_masking`, the process wrapper of §5), the credentials loader, `check_env` and
  `credentials.example` all read this one registry. `check_env` refuses every registry name as well as the
  secret-like pattern, so `HF_LAKE_TEST` cannot reach a task definition either.
- The registry is the complete list. A guard test is the net under it: it fails when `src/`, `scripts/` or `tests/`
  reads an environment name that matches the secret-like pattern or holds `TOKEN` and the registry does not list it.
- This closes the masking gap of §3.5 for `LAKEHOUSE_SESSION_SECRET` and `LAKEHOUSE_HF_JOBS_TOKEN`.

### 4.4 Where the file is read: the start function and the process wrapper [owner: "a launcher that loads a credentials file into the environment when a process starts"; call: the seams]

- **The start function** runs first in every v2 entry point, before it reads any setting:
  - `lakehouse.cli.main`, `lakehouse.web` (its `__main__`), `lakehouse.mask.main` (the process wrapper, §5);
  - `lakehouse.schedule.windows.main`, which applies its `--env` pairs first and then calls `cli.main`
    (`schedule/windows.py:260-276`); the start function then runs inside `cli.main`;
  - each script in `v2/scripts/` that reads a registry name (`check_hf_token.py` today; the guard of §4.3 finds any
    other).
- It runs only in a real process. `cli.main(argv, deps=...)` with injected `deps` (the in-process test form,
  `cli.py:686-688`, `tests/support/clikit.py:24-27`) never loads a file and never changes `os.environ`. [call]
- In this order, it: raises the open-file limit (as today); loads the credentials file into the process environment
  (§4.1, §4.2); installs Python-level secret masking with the registry's loaded values. In the process wrapper, one
  step comes between the first two: it opens its log (§5), so that its own credentials error lands in the log.
- **The process wrapper** (§5) runs every task, service and Run-button process. It loads the credentials file too, so
  it can mask the values. It gives its child its own inherited environment minus the names that it loaded from the
  file, so the child's start function loads them from the file itself. A name that the wrapper inherited (on HF, a
  platform secret) passes through unchanged.
- A run, the web app and dbt keep reading secrets from their environment, through the seams of today. This keeps the
  rule of S1 decision 2: "the app reads the environment the launcher gives it, never a plist or unit file".
- On HF nothing changes: the platform puts the secrets in the environment, there is no credentials file, and the Job
  keeps running under `python -m lakehouse.mask --`.

### 4.5 A change of the file, per process kind [call]

| Process | When it reads the file | After the owner edits the file |
|---|---|---|
| A scheduled run | its wrapper and the run, at their start | uses the new values from its next start |
| A command run by hand | at its start | uses the new values; a stale value exported in the shell gives the §4.2 error with its fix |
| The web service | the wrapper before each start of the web process; the web process at its start | keeps its old values until it restarts; `doctor` check 15 warns and names `lakehouse service restart` (§8) |
| A Run-button run | its wrapper and the run, at their start; the web process gives the wrapper an environment with every registry name removed (§6.3) | uses the new values, so no equal-value conflict |

`deploy.md` and `troubleshooting.md` name the restart step after a change of a secret.

## 5. The task log: the out-of-process wrapper [call]

- **One wrapper.** Every scheduled task, the web service and each Run-button run start under the existing
  out-of-process wrapper `python -m lakehouse.mask`, which every HF Job already uses (`mask.py:1-5`). This cycle gives
  it three options: `--log <file>` (append the child's masked output to a file instead of the wrapper's stdout),
  `--keep-alive` (the service mode, §8) and `--hold-file <file>` (the deploy seam, §12.3). With no option it behaves as
  today, so the HF Job command does not change.
- **Why a separate process.** The writer (the child) and the reader (the wrapper's pump threads) share no interpreter
  and no GIL. An in-process pump could deadlock when native code that holds the GIL fills the pipe, and it would lose
  the tail of the output at `os._exit`. The wrapper has neither hazard. (Round 2 answer to A-08.)
- **What the log keeps, masked by the wrapper:** everything that the child process and its own children write to file
  descriptors 1 and 2: Python logging and `print`, C-level writes (DuckDB, numba, native libraries), the in-process
  dbt run (`runs/dbt.py:136-143`), and subprocesses such as `git` or `uv`. It also keeps the child's failures before
  its start function runs: an import error, a broken virtual environment, a credentials error.
- **What the log cannot keep, and what covers it.**
  - The wrapper's own failure before it opens the log (its interpreter or its import fails). That output goes to the
    definition's native capture: systemd's journal on Linux, and on macOS launchd's `StandardOutPath` and
    `StandardErrorPath`, the file `<home of the run-as account>/Library/Logs/lakehouse/<label>.native.log` on the
    internal disk (owner decision O15). Task Scheduler has no native capture, and the task's last result covers it.
    The wrapper rotates the native file at its start. A wrapper that cannot import cannot rotate it: each restart
    attempt then adds one error, launchd throttles restarts to one per 10 s, and `doctor` check 8 reports the loop.
    This output holds no secret: the task definition holds none (`check_env`), and the loader never prints a value.
  - Why launchd's file is not on `Development` (O15). macOS does not let launchd's spawn helper create a file on that
    external disk: the kernel logs `System Policy: xpcproxy(<pid>) deny(1) file-write-create <path>`. launchd then
    never starts the program, ends the attempt with exit 78 (`EX_CONFIG`), and tries the service again every 10 s. A
    program that launchd starts may read, write and run from `Development`. The install makes the folder as the run-as
    account before launchd loads the job: `install` in user mode, and the staging in system mode, which the operator
    (the run-as account, §18) runs. A root step never makes it, because root acts on no path that the operator's
    account can change (O12). An install that cannot make the folder stops and names the account that must.
  - The wrapper opens its log before it loads the credentials file, so a credentials error of the wrapper lands in the
    task log, not in the native file.
  - A missing `Development` volume: the interpreter path does not exist, so nothing starts. The OS exit code covers
    it, and `doctor` check 3 names the volume.
- **Where.** `<install root>/logs/` (on the Mac, `/Volumes/Development/lakehouse/logs/`, on `Development` like the rest
  of the install, ingestion §22.3): one file per task, one for the service, one for Run-button runs. launchd's native
  capture is the one log off `Development` (above).
- **The bound.** The wrapper checks the file's size after each write. Above a size cap it closes the file, renames it
  with a numeric suffix, and opens a new one; it keeps a fixed number of old files. So a web service that runs for
  weeks stays within cap × (count + 1). The plan sets the cap and the count.
- **Failure behaviour of the wrapper.** When a write to the log fails (for example a full disk), the wrapper keeps
  draining the pipes, so the child never blocks. It writes one line to its own stderr (the native capture), counts the
  lost bytes, and writes the count into the log when writes succeed again. After the child exits, the wrapper joins
  its pump threads, so nothing that reached the pipe is lost, and it exits with the child's code (`128 + n` for a
  child killed by signal `n`, as today).
- **The child starts from the resolved release.** The wrapper resolves the install's `current` link (the folder, never
  the interpreter's own link) and starts the child with `releases/<hash>/.venv/bin/python`. So a later switch of
  `current` never changes the code of a running child (§12.3).
- **The wrapper's own code never changes release.** The wrapper itself starts through `current` and can run for a whole
  run or for weeks. So it imports every module that it needs at its start, before it starts the child, and imports none
  later. A guard test fails on an `import` inside a function of the wrapper's modules (`lakehouse.mask` and the modules
  it imports from `lakehouse`), and a test asserts that no module from the release's virtual environment (`lakehouse`
  or a third-party package) is imported after the child starts. The standard library comes from the base interpreter,
  outside `releases/`, so a switch does not reach it. On macOS and Linux its re-execution after a hold (§8) starts it
  again from the new release. On Windows it keeps the code of its start until its next start (§8, owner decision O6).
- The run's own log object stays the full record (ADR-012); the task log keeps what never reaches it.

## 6. No failure without a kept reason (G2, G3)

### 6.1 The run's own objects [call]

- When a run ends with an exception, the `lakehouse.run` span records the exception type and the masked message.
  The `lakehouse.run` log line and the run's task row in the observability object carry them as `error_type` and
  `error`. ADR-012 gains the two fields.

### 6.2 The failure record [call]

- A run that ends with an exception before it wrote its history row writes `runs/failed/<run_id>.json` in the lake
  root: run id, trigger, start and end times, the stage it reached, the exception type and the masked message. It
  needs no lease and no catalog, like the skip record (`storage/lease.py:94`, `:221-227`).
- The next run that opens the catalog folds each failure record into `ops_runs` (status `failed`) and `ops_errors`
  (kind `run_failed`, the message), then deletes the record, as `fold_skip_records` does (`storage/lease.py:230-244`).
- The Runs page and `lakehouse status` list the records that are not folded yet, with their reasons. While every
  run fails (the Mac today), nothing folds them, and the page still shows each one.
- **No storage bound** [call]: a record is about 1 KB, so even ten thousand records are about 10 MB. The listings are
  bounded instead: the page and `status` show the newest records up to their row cap, with the total count. `doctor`
  check 12 fails while any record is older than the last good run.
- The rule holds on HF too: a job that fails before its catalog opens leaves a record in the lake bucket. The
  `hf_job` tier proves it (§16).

### 6.3 The Run button [call]

- The Run button starts `python -P -m lakehouse.mask --log <install root>/logs/button-runs.log -- python -P -m
  lakehouse.cli run --trigger button` (O16), in its own session as today, with an explicit environment: the web
  process's environment with every registry name removed. The wrapper and the run each load the credentials file, so
  the run always has the file's current values (§4.5). Its output is masked and kept, not sent to `DEVNULL`.
- Its run failures land in its run objects and its failure record (§6.1, §6.2).

### 6.4 The reason of a run that ended `failed` [owner O20: doctor shows the real reason; call: the form]

- A run that records an error and goes on (one match that fails, a dbt model that fails) ends `failed` with a history
  row. That row has a reason only for a stop request (`terminated`), so `doctor` check 11 said "no reason kept" although
  `ops_errors` held the error.
- The reason comes from `ops_errors` when the history is read, in one place (`RunService`): the row's own reason, else
  the run's first error of severity `error` as `<kind>: <message>`, and `(and <n> more)` when the run has more. "First"
  is the order of `recorded_at`, then of the number at the end of `error_id`; the id itself sorts as text, so `e10`
  comes before `e2`. All white space becomes one space. The message is cut after 1,000 characters, and `(and <n> more)`
  comes after that and is never cut. A file error names its cause last, after a path of up to a few hundred characters,
  so a short limit would hide the cause. The runs that are already in the history show their reasons too. No table
  changes.
- "No reason kept" stays for a failed run that has no error row.
- **A dbt failure names its cause:** the `dbt_failed` message gives the text of the first failed node first, and after
  it the names of all failed nodes and the key of `run_results.json`: `dbt build failed: <text> (failed: <names>; see
  <key>)`. When dbt itself raised, `<text>` is the text of that exception. Without a failed node that has a text it is
  "no node result", as today. Each build deletes `run_results.json` of the build before it, so a build that raises
  before it writes its results never shows the older error. Such a build names no key in its message: every build of a
  run has the same key, so the object under it is then that of an earlier build, or is not there. Until now the message
  held the names and the key only. The text is no new exposure: the run already keeps the same text in
  `runs/dbt/<run id>/run_results.json`, in the same root as `ops_errors`.
- **Masking:** the run masks the message of every error before it stores it, as the failure record does (§6.2).
  `status` masks its output, as `doctor` does, for the rows that older releases stored.
- **`doctor` and `status` show the stored text**, with the match key and the path, also for a private match. They run on
  the machine that holds the lake, for its operator, who needs both to find the match.
- **The Runs page shows no text from `ops_errors`.** A text can hold a match key, a native id, a file path (a bronze
  file name starts with the match key) or a value of a private match. The page shows the kind of the error in words from
  a fixed list ("a match could not be computed"), the count of the other errors, and that `lakehouse doctor` gives the
  full text. A kind that the list does not have shows as "an error". The list cannot be complete: a match that fails in
  the ingest has the class name of its exception as its kind. The reason that a history row or a failure record holds
  shows as today, also when it is the masked message of an exception.

### 6.5 A file open that the operating system interrupted is tried again [owner O20; call: where and how often]

- An `open()` can fail with `EINTR` ("Interrupted system call") on a file that is whole and allowed. On macOS this
  happens when the privacy check of an external volume gets no answer in time. Python repeats such a call by itself
  (PEP 475). DuckDB does not: it raises `duckdb.IOException`, and the same connection then reads the same file (Reviewer
  A proved both with a real `EINTR` on DuckDB 2.0.0).
- One test names the error: a `duckdb.IOException` whose text holds "Interrupted system call". No other error is tried
  again: a missing file, a wrong key and a full disk fail at once, as today.
- A repeat waits 1 s, and a second repeat 5 s, so there are at most three tries. The compute repeats in three places
  (`compute/base.py`):
  - **The visit of a match.** The loop calls the match's `produce` again. Each try has its own recorder (`Visit`).
    - The loop first settles each member of the step group whose result is not an interrupted open: it writes a good
      result, and it records a failure. It then repeats for the other members only. The repeated `produce` finds a
      written result current and skips it, so a written score is not lost and not done twice. A member that is settled
      as failed or as empty has no written result: the repeat scores it again, and the loop ignores that result.
    - The item counts and the four phase times of a member come from the try that settled it. So the counts of a
      repeated match equal those of a match with no repeat. Its build time can be higher: `produce` splits the build
      time among the members that it builds for, and in a repeat that can be one member. The `seconds` of the visit
      hold every try and the waits.
    - The first try's frame is freed before the second frame is built, because a frame build is the memory peak of a
      run (ADR-017). To drop the exception is not enough: `produce` stores a scorer's exception in its own results, and
      the exception's traceback holds `produce` with the results and the frame. That is a reference cycle. So the loop
      keeps only the text of the error, drops the results and the exception, and runs `gc.collect()` before the repeat.
    - The order of a repeat is: settle, free, wait, ask for a stop, call `produce`. The stop is asked after the wait, so
      a stop or a hard deadline that comes during the wait counts.
    - When a stop or the hard deadline comes before a repeat or during it (a scorer then raises `ComputeAbandoned`),
      only the members that are not settled count as not reached and are told as `abandoned`. A settled member stands:
      it has one result, one count and one row in `ops_card_matches`.
    - A bronze write is not repeated.
  - **The visibility lookup of a match.** The loop reads it before the visit, outside the failure handling of the match,
    so one interrupted open there ended the whole step for the night. It is now repeated by itself. When the last try
    fails too, that match alone fails, for each member, and the next match is visited. Its telemetry then says
    `private`, the rule of that lookup for a match that it cannot resolve.
  - **The discovery query of a step.** When an interrupted open leaves a step before the step asked for its first match,
    the run calls the step again. After the first match it does not.
- **The working copy:** `WorkingCatalog.attach` repeats its `ATTACH` with the same waits. A run attaches again after
  each commit and after each dbt build.
- **dbt:** a build runs once more, after 5 s, when it has a failed node and the text of every failed node holds
  "Interrupted system call". So there are at most two builds. After the wait and before the second build the run asks
  for a stop and confirms the lease; on a stop request there is no second build. A build replaces each model as a whole,
  so a repeat is safe. Only the last build gives model spans: with both, a model that the second build made would show
  as `failed` on the Workflows page.
- **A repeat is visible.** After the last try the run records one `interrupted_open` warning in `ops_errors` for the
  match, the step or the dbt build, with the number of tries, and writes one log line at level WARNING. The message of
  that line is a fixed text, and DuckDB's text is in its extra fields, because the Logs table of the Runs page shows the
  message of each line. A warning does not fail the run. `doctor` check 11 gives `warn` with the count when the last
  scheduled or the last button run has such a warning, so a disk or an operating system that gets worse shows before it
  fails a run. An `ATTACH` that was repeated leaves only the log line: a row needs the attached catalog.
- When the last try fails too, the match, the step or the build fails as today, with its reason (§6.4).
- **Not repeated:** a bronze write, the commits, and the phases listing, ingest, resolution and maintenance. They end
  with their reason, and the next run does their work.
- `compute/base.py` and `lakehouse.catalog` are not in the code digest of the skip keys (`compute/input_key.py`,
  `INFRA_MODULES`), so this change recomputes no match.

## 7. Scheduled tasks (G1)

- **The task's command** [call]: `<install root>/current/.venv/bin/python -P -m lakehouse.mask --log <task log> --
  python -P -m lakehouse.cli run --trigger schedule`; the wrapper starts the run from the resolved release (§5).
- **No working folder on `sys.path`, and the install root as the working folder** (owner decision O16, 2026-12-05):
  every Python command of a task, of the web service, of a Run-button run and of their children has `-P` right after
  the interpreter, the wrapper's re-execution, `doctor` check 9 and the deploy's own commands on the install
  (`deploy-stamp`, `deploy-activate`, `doctor`) included. Each OS manager starts the task and the
  service in the install root: launchd `WorkingDirectory`, Task Scheduler `<WorkingDirectory>`, systemd
  `WorkingDirectory=`. cron has no such setting; its line runs in the home folder, which `-P` keeps off `sys.path`.
  The Task Scheduler entry takes only the two `-P` command forms. Without both, launchd started the nightly in `/`,
  `python -m` put `/` first on `sys.path`, and dbt's plugin scan listed `/home`, an autofs mount, so macOS held the
  run on a privacy dialog that nobody answered (§15 O16).
- **The task's environment** [call]: the non-secret install environment (the variables of the install manifest, §9)
  and, when the install has a credentials file (the manifest records it at install time), `LAKEHOUSE_CREDENTIALS_FILE`
  as that file's absolute path. So a task never depends on how its platform sets `HOME`, and an install with no file
  names none, so the default-path rule (a missing default is not an error) applies. A file that the owner adds later
  makes the rendered definition differ, and `doctor` reports the task `stale` with the command. `check_env` stays. One
  function builds this environment, and the CLI and the web composition both call it (fixes §3.5).
- **Mode from the manifest** [call]: system or user mode and the run-as account come from the install manifest, so
  the CLI and the Settings page apply the same mode.
- **No Python as root** [call]: for system mode, `lakehouse schedule install` runs as the operator. It renders the task
  definition and its side files (launchd: the plist and the `.cron` side file, `schedule/launchd.py:137,172`) into the
  install's folder, and prints the exact privileged commands that put them in place (macOS: copy both files to
  `/Library/LaunchDaemons/` with owner `root:wheel` and mode `0644`, then `launchctl bootout` of the loaded job, a wait
  until launchd has removed it (O18), and `launchctl bootstrap system`). The owner runs them with `sudo`. User mode
  installs directly, as today. The same rule applies to systemd and Windows.
  **Owner decision O12 (2026-12-03):** root never installs a staged file that the operator's account can still change.
  Each printed step copies the staged file into a new file that only root can read or write, checks that copy's
  SHA-256 against the digest of the rendered bytes, only then installs it in place (a new file, with the target
  folder's own security label), and always removes the copy. On Windows the steps are for an
  elevated PowerShell: the XML is copied under `%SystemRoot%\Temp` and checked there, and `schtasks` runs by its
  absolute path.
  **Owner decision O19 (2026-12-18):** on macOS no root step needs the owner at the Mac. The printed steps above stay
  for systemd and Windows only.
  - **Nothing to do when current.** `schedule install` and `service install` compare the installed files with the
    rendered ones (the same keys and values, as the drift check does), and ask launchd whether it holds the job. When
    both hold, they report `current` and run no root step. A deploy changes no LaunchDaemon file, because each plist
    names `<install root>/current`. A rendered plist above the helper's cap of 1 MiB is refused here, with the reason,
    before any helper call (a cron such as `0-24 0-9 * * 1-2` gives 500 intervals, 77,041 bytes). The limit: `current`
    does not prove that launchd loaded the job from those bytes. Only root can write `/Library/LaunchDaemons`, and in
    this design the only root writer is the helper. It writes the files only when `launchctl print` finds no job for the
    label, and loads the job right after; from its `bootout` to its `bootstrap` it ignores `HUP`, `INT` and `TERM`, and
    the calling account cannot send a root process `KILL`. So a helper that stops in that window (killed by root, or a
    power loss) leaves no loaded job, which the drift check reports as `stale`, never as `current`.
  - **The root helper.** Else they run `sudo -n /Library/PrivilegedHelperTools/lakehouse-launchd install <label> [<cron
    text>]` with the rendered plist on its standard input. The Settings page runs it the same way, from the web
    service's account. One sudoers file lets the run-as account run that helper, and no other command, without a
    password, without `SETENV` and without kept variables. The helper is a POSIX `sh` script, owned by `root:wheel` with
    mode `0755`, in a folder that only root can change. It never runs Python and never reads the install's folders. It
    takes exactly the arguments above, and no argument or environment variable turns a check off.
  - **The helper reads the plist by its structure, and installs only what it checked.** It copies its standard input
    to its end with `/usr/bin/head -c 1048577`, which reads until end of input however the caller writes it, and
    refuses more than 1 MiB. The copy goes into a new folder (`mktemp -d`) under `/private/var/db/lakehouse-launchd`,
    which the setup makes (`root:wheel`, `0700`) and the helper checks (owner root, no access for group or other, not
    a symlink) before each use. `plutil -lint` must accept the copy, and
    `plutil -convert json` must convert it, so a `date` or `data` value is refused. An `osascript -l JavaScript`
    program, written inside the helper, parses that JSON, checks each key and value below, and writes a new document
    from the checked values only. `plutil -convert xml1` turns it into the plist that the helper installs. So the
    installed file holds one value per key, the one that was checked. A duplicate key cannot give launchd another
    value: on the Mac (macOS 26.2), `plutil -lint` accepts a plist with two `UserName` keys, and its JSON keeps the
    last one.
  - **The helper's environment.** sudo passes the helper only its own variables: the sudoers file holds
    `Defaults!/Library/PrivilegedHelperTools/lakehouse-launchd !env_keep` (so no `env_keep` entry, such as macOS's
    `HOME` or `TMPDIR` from the caller, passes) and the line has `NOSETENV`. sudo itself removes `BASH_ENV`, `ENV`,
    `SHELLOPTS` and exported functions, and `/bin/sh` (bash 3.2 in POSIX mode on the Mac) reads no startup file when it
    runs a script. Then the helper runs each child (`plutil`, `osascript`, `mktemp`, `install`, `launchctl`, `dscl`,
    `id`, `head`) under `/usr/bin/env -i` with only `PATH=/usr/bin:/bin:/usr/sbin:/sbin`, `HOME=/var/root`, `TMPDIR=<its
    own root-only folder>` and `LANG=C`. sudo still passes the helper's own shell the variables of its `env_check` list
    (`LANG`, `LC_*`, `TZ`, `TERM` and the like). So the helper's first lines set and export `LC_ALL=C`, and every
    pattern in the helper is an explicit character list, never a range such as `[a-z]` (on the Mac, with
    `LC_ALL=en_US.UTF-8`, `[a-z]` matches `B`). The helper reads no other variable. So no variable of the caller changes
    a check or reaches a child. The helper removes its run folder on every exit: a `trap` on `EXIT` removes it, and a
    `trap` on `HUP`, `INT` and `TERM` removes it and exits with `128` plus the signal's number (`129`, `130`, `143`),
    because in `sh` a signal handler that does not exit lets the script go on.
  - **The helper's checks.** A failed check stops the helper with exit 64 and one line that names the check, before
    it changes anything.
    - The caller: the helper runs as root through `sudo`. `SUDO_USER` is set and is not `root`, and `SUDO_UID` is that
      account's uid (`id -u`). sudo sets both itself; the sudoers line has no `SETENV`, so a caller cannot set them.
    - The label matches `^lakehouse-v2-[a-z0-9-]{1,40}$` (ASCII lower-case letters, digits and `-` only) and equals the
      plist's `Label`. The cron text is one line of at most 100 characters from `[0-9A-Za-z*/,@ -]`.
    - The keys: the document is a dictionary whose keys are only these fourteen, which the two renderers write.
      `Label` (string), `UserName` (string, required, equal to `SUDO_USER`; absent or empty is refused, because
      launchd runs a LaunchDaemon without `UserName` as root), `GroupName` (string, required, one of that account's
      groups), `ProgramArguments` (a non-empty array of strings), `StartCalendarInterval` (an array of dictionaries
      with only the integer keys `Minute` 0-59, `Hour` 0-23, `Day` 1-31, `Weekday` 0-7 and `Month` 1-12),
      `RunAtLoad` (boolean), `KeepAlive` (exactly `{SuccessfulExit = false}`), `ProcessType` (`Background` or
      `Standard`), `ExitTimeOut` (an integer from 1 to 600), `SoftResourceLimits` (exactly `{NumberOfFiles = <an
      integer from 1 to 1048576>}`), `EnvironmentVariables` (a dictionary of strings, names from
      `^[A-Za-z_][A-Za-z0-9_]*$`), `WorkingDirectory` (an absolute path), `StandardOutPath` and `StandardErrorPath`.
      Any other key, at the top or inside these values (for example `Sockets`, `MachServices`, `KeepAlive.PathState`),
      and any value of another type, is refused.
    - The log paths: each is `<home of SUDO_USER>/Library/Logs/lakehouse/<name>`, with `<name>` from
      `[A-Za-z0-9._-]` and not `.` or `..`. When the helper runs, neither that folder nor the file may be a symlink.
      This check is a second line only: the account owns the folder and can put a symlink there later.
  - **Who opens the log files (the premise of the next bullet).** launchd's spawn helper opens `StandardOutPath` and
    `StandardErrorPath`, and enters `WorkingDirectory`, as the job's `UserName`, after it has dropped root. Evidence
    on the Mac: the code makes only the folder `~/Library/Logs/lakehouse`, never the file (`make_native_log_folder`);
    `lakehouse-v2-ingestion.native.log` was created at the first launchd start of that LaunchDaemon (born 2026-12-05
    03:00:02, uid 501); and at O15 the kernel denied `xpcproxy` the create of the native file on `Development`. A
    create as root followed by a `chown` would leave the same owner, so the OS test of §16 proves the premise: a
    symlink at the log path to a root-owned target leaves that target uncreated and unchanged. If that test shows a
    write as root, Task 28 stops and the owner decides before any code ships.
  - **The helper's steps.** When every check has passed, it sets `trap '' HUP INT TERM` (the `EXIT` trap stays), so a
    signal of the caller cannot stop it half way. Then it runs `launchctl bootout system/<label>` and waits until
    `launchctl print` no longer finds the job (at most the plist's `ExitTimeOut` plus 15 s, O18). When the wait ends and
    launchd still holds the job (for example an old job whose `ExitTimeOut` is longer than the new plist's), the helper
    exits `75` with the line `launchd still holds <label> after <n> s; nothing changed`: it installs nothing and runs no
    `bootstrap`, and the caller reports `stale` with that line (the old job is still being removed, so the next install
    loads the new one). Only when `launchctl print` finds no job does it install the checked plist as
    `/Library/LaunchDaemons/<label>.plist` (`root:wheel`, `0644`) and the cron text as `<label>.cron` beside it, and run
    `launchctl bootstrap system`. Its exit code is then `bootstrap`'s, with launchd's error. `remove <label>` ignores
    the same signals, boots the job out, waits the same way, exits `75` and deletes nothing when launchd still holds the
    job, and else deletes both files.
  - **Why the sudoers line gives no more than it must.** With these checks, and with the premise above, the run-as
    account can only load a LaunchDaemon that runs as itself, under a `lakehouse-v2-` label, with the keys that the
    renderers write. That account can already load the same job as a LaunchAgent; the daemon adds only the start at
    boot without a login. No key that acts as root (`Sockets`, `MachServices`, `RootDirectory`, `HardResourceLimits`,
    `KeepAlive.PathState` and the like) passes the checks. The web service calls the helper too (the Settings page),
    so a flaw in the web app reaches the helper with the same limits. Two residuals stay, both of the admin account.
    The account's password gives root anyway. And the setup (below) runs through the account's login shell on the Mac
    (`ssh -t` runs the command with `$SHELL -c`, so `zsh` reads `~/.zshenv`, which the account can write). From there
    the account could change the command before `sudo` runs or fake the password prompt. The setup's digest check
    protects the release files only, not that shell.
  - **The one-time setup (owner), with a trust root outside the Mac's account.** On the workstation, `lakehouse deploy
    <host> --root-setup [--commit <rev>]`. The workstation reads the setup script from its own git, at that commit
    (default `HEAD`, as `deploy`; it never reads the host's `BUILD.json`, which the account can write), prints the
    commit, and computes the script's SHA-256. The host's release must hold the same script; else the check below
    fails and the message says to deploy that commit first. Then it runs `ssh -t <host> sudo /bin/sh -c '<copy the
    release's setup script into a root-only file; check the copy against that digest; run the copy>'`. The owner types
    the Mac password at the `sudo` prompt; nothing else is typed. The script itself:
    - stops with the reason when `/etc/sudoers` has no `#includedir` or `@includedir` line for `/private/etc/sudoers.d`
      (it never edits `/etc/sudoers`);
    - makes `/private/var/db/lakehouse-launchd` (`root:wheel`, `0700`), or checks it when it exists;
    - copies the helper into a root-only file, checks the copy's SHA-256 against the digest written in the script (a
      unit test keeps the two equal), and installs it;
    - writes `/etc/sudoers.d/lakehouse-launchd` (`root:wheel`, `0440`) with the line `<SUDO_USER> ALL=(root) NOPASSWD:
      NOSETENV: <helper path>` and the line `Defaults!<helper path> !env_keep`, after `visudo -cf` accepts the file;
    - prints one JSON line.

    So the release files are checked from the workstation's git: the setup script by its digest, the helper by the
    digest inside it. An account on the Mac that changes either file in the release makes the setup stop. The
    account's own shell is outside this check (the residual above). A new helper digest in a later
    release makes `doctor` fail with the same one command.
  - **Without the helper.** When `sudo -n -l` refuses the helper, lists it with `SETENV` or without `!env_keep`, the
    temporary folder's parent is missing or open to others, or the installed helper's
    digest is not the release's, `schedule install`, `service install` and the Settings page report `stale` with the
    one setup command. They never print the long root steps on macOS.
- **The nightly runs at normal priority** (owner decision O20, 2026-12-22): the LaunchDaemon and the LaunchAgent of the
  schedule have `ProcessType` `Standard`, as the web service has. With `Background`, macOS gives the run scheduling
  priority 4, and its compute takes about 4.7 times as long as with `Standard`, which gives priority 20 and the speed of
  a process over SSH (measured, §15 O20). The run is one heavy process on a machine that has no other work at that hour.
  The helper of O19 accepts both values, so it does not change, and no new root setup is needed. After the deploy the
  installed plist is `stale`, and `lakehouse schedule install` applies the new one through the helper. systemd sets no
  lower priority, so it does not change. Task Scheduler's default priority (7, below normal) stays [call]: the only
  Windows install is the owner's workstation, where a run must not slow the owner's own work.
- **Drift is visible** [call]: `schedule status` compares the installed definition and side files with the ones the
  current code renders, and reports `current`, `stale` (with the differing keys) or `missing`. `doctor` turns `stale`
  into a failed check with the exact commands; on macOS (O19) with `lakehouse schedule install` (or `lakehouse service
  install`), which applies it through the helper, or with the setup command when the helper is missing.
- **The Settings page** [call]: on a system-mode install the page saves the setting, shows that the OS task is stale,
  and shows the exact commands. It never fails silently, and it never installs a second, user-level task. On macOS
  (O19) the page applies the saved schedule through the root helper at once and shows launchd's result; without the
  helper it shows `stale` and the one setup command.

## 8. The web app as a service (G4)

- `lakehouse service install|uninstall|status|restart`, beside `schedule` [owner for the command; call for
  `restart`]. Backends: launchd, systemd, Windows Task Scheduler [call: all three, like `schedule`; each tested on its
  own OS in CI (§23.4 of the ingestion design)].
- The service's command is `<install root>/current/.venv/bin/python -P -m lakehouse.mask --log <service log>
  --keep-alive --hold-file <install root>/run/web.hold -- python -P -m lakehouse.web`. It runs as the operator, starts
  at boot (system mode) or at login (user mode), has no run-time limit, and starts in the install root, which the web
  process and its Run-button runs inherit (§7, O16).
- **Two layers of restart** [call]:
  - The wrapper restarts the web process after an abnormal exit (non-zero, or killed by a signal), with a backoff that
    the plan sets, and logs each restart. After a normal exit (0, for example after a SIGTERM that the wrapper
    forwarded), it exits 0. This is the same on every backend, so G4 does not depend on Task Scheduler. Before each
    start of the web process, an automatic restart included, the wrapper reads the credentials file again (§4.5).
  - The OS manager restarts the wrapper itself if it dies: launchd `KeepAlive` as `{SuccessfulExit = false}`; systemd
    `Restart=on-failure`; Windows Task Scheduler restart settings with `<ExecutionTimeLimit>PT0S</ExecutionTimeLimit>`
    (no limit; the schedule's `PT12H`, `schedule/windows.py:165`, does not apply). The Windows OS test proves that Task
    Scheduler starts the wrapper again after it dies. If it does not, the plan stops and asks the owner before it
    narrows G4 for Windows.
  - **Owner decision O6 (2026-12-02).** The Windows OS test showed that Task Scheduler does not start a wrapper again
    that ended itself with a restart code after a hold release (status `Ready`, last result 75, no next run). So on
    Windows the wrapper does not end after a hold: it starts the web process again in place (below).
  - **Owner decision O8 (2026-12-02).** The Windows OS test showed that the restart settings do not start the task
    again when the wrapper dies either (status `Ready`, last result 1, no next run): they cover a task that fails to
    start. So the Windows service task has a watchdog: a trigger that starts the task every minute, with no end, from
    a start in the past (so from the registration on). `IgnoreNew` drops each start while the wrapper runs, so a dead
    wrapper runs again within about a minute. A task that is only ended comes back too: the lasting stop on Windows
    is `lakehouse service uninstall`, which disables the task, ends it, waits until no instance runs, and deletes it.
  - **No window on Windows (the owner's condition of O8).** A console window takes the focus, so typing on the PC
    goes astray. The service and schedule tasks run the wrapper with `pythonw.exe`, which has no console. The wrapper
    starts its child as `python.exe` with a console that has no window (`CREATE_NO_WINDOW`), whenever the wrapper has
    no console window itself. The child's own console programs (dbt, git) share that console, so none of them opens a
    window. A wrapper in a terminal shares the terminal's console instead, so Ctrl+C reaches its child. The Run
    button starts its wrapper with `CREATE_NO_WINDOW` too, never detached: the venv's `python.exe` is a launcher, and a
    detached launcher has no console, so Windows would give the interpreter that it starts a console with a window.
- **No orphan** [call]: the web process dies with its wrapper on every OS: launchd kills the job's process group when
  the job exits (`AbandonProcessGroup` stays false); systemd kills the unit's control group (`KillMode=control-group`);
  on Windows the wrapper puts the child in a job object that kills it when the wrapper's handle closes.
- **Restart without root** [call]: `lakehouse service restart` and the deploy (§12.3) use the hold file. While
  `<install root>/run/web.hold` exists, the wrapper stops the web process (SIGTERM, then SIGKILL after a timeout),
  writes `web.hold.ack`, and starts none. When the file is gone, the web process starts again from `current`, with no
  `sudo` and no web process across the switch:
  - On macOS and Linux the wrapper first re-executes itself in place (the same process id, so the OS manager keeps
    tracking it). So the wrapper and the web process both run the new release.
  - On Windows the same wrapper starts the web process again (O6), so the web process runs the new release. The
    wrapper keeps the code of its start until its next start: the log-on or the boot, or `lakehouse service install`,
    which ends a running wrapper, waits until the task no longer runs, and runs the task again (Task Scheduler drops a
    `/Run` while the task runs). A deploy keeps the release that the wrapper runs from: the retention keeps every
    release that a live process runs from, by its command line or by its executable (§12.3).

  The writer of the hold file waits for the acknowledgement up to a
  timeout (the plan sets it); without it, it removes the file and stops with the reason. When the manifest names no
  installed service, or `service status` shows that the wrapper does not run, no web process exists to hold: the
  writer skips the hold and says so.
- Its environment follows §7, with its own task log. Its port is `APP_PORT` (default 7860, `web/main.py:32,113`), and
  its LAN origins are `LAKEHOUSE_APP_ORIGINS`, both from the install manifest.
- `LAKEHOUSE_SESSION_SECRET` comes from the credentials file, so a restart keeps the operator signed in. `doctor`
  warns when a service install has no session secret [call].
- The privileged install step and the drift check work as in §7. On the Mac, the service plist joins the schedule's
  files in `/Library/LaunchDaemons/`, and `service install` and `service uninstall` use the root helper (O19).

## 9. The install manifest [call]

- `install.json` beside `bootstrap.json`. It describes the install and holds no secret: install kind; the lake and
  restricted roots; schedule and service mode (system or user) and the run-as account; the non-secret install
  environment (names and values); the credentials file path, when the install has one; the log folder; the port and
  the LAN origins; the installed task and service definitions (backend, label, digest of the rendered definition and
  side files); the deployed build (§12.4); and the times of its last change.
- `lakehouse init` writes it. On an existing lake with the same roots, `init` writes or updates the manifest and does
  nothing else; the plan proves that with a test, or adds `init --manifest-only` if `init` cannot hold the rule.
  `schedule install`, `service install` and `deploy` update it. A guard refuses any registry name or secret-like name
  in it.
- **Owner decision O13 (2026-12-03).** Without `--tool`, `init` finds `uv` and `git` only in the absolute folders of
  its PATH, never in the current folder: it skips an empty, `.` or relative entry (Windows searches the current folder
  first for a bare name). Its JSON line names the tool paths that it recorded.
- **Owner decision O9 (2026-12-02).** `relocate` keeps the manifest in step. Every task takes its roots from the
  manifest (§7), so after a move the nightly, the web service, `doctor` and `deploy` used the old roots. When the
  manifest names the old roots, `relocate` writes the new ones into it, as it does into the bootstrap file. It then
  names the commands that render the installed task files again (`schedule install`, `service install`, then
  `doctor`). A manifest of other roots stays as it is. `deploy.md`, "Move a lake", gives the steps.
- `doctor` checks the install against it, so a session reads what the install should be instead of guessing.

## 10. `lakehouse doctor` (G5)

### 10.1 Form [call]

- Each check has a stable id, a one-line statement of what it proves, a result (`ok`, `warn`, `fail`, `skip` with the
  reason) and, for `warn` and `fail`, the exact fix: a command, or the name of the manual step in `deploy.md`.
- Output: a readable table, or one JSON object per check with `--json`. Exit 0 when no check fails, 1 when one fails.
- `doctor` never prints a secret value and never writes to the lake. A secret check reports present, absent or
  invalid only.

### 10.2 The local checks [call]

1. Code: the build stamp exists, matches the files of the release, and matches the manifest's build.
2. The virtual environment matches `uv.lock` (`uv sync --locked --check`; uv 0.9.28 has both flags, and the plan
   checks the Mac's uv).
3. Roots: the lake and restricted roots exist (the `Development` volume is mounted), and the restricted root is a
   folder.
4. Catalog: `CURRENT` reads, its roots match, and the encryption flag matches the key's presence.
5. Credentials: the file passes §4.2; each secret that the lake and the active modules need is present.
6. Pining: with a pining module active, the token lists the module's entries (one read call, no download).
7. Schedule: the OS task is `current` (§7), its last result is ok, and its next run time is known. A launchd last exit
   code of 78 (`EX_CONFIG`) means that launchd could not start the task; the fix names the system log (O15).
8. Service: the OS service is `current`, the wrapper and the web process run, `GET /signin` on localhost answers 200,
   and neither the OS manager nor the wrapper is in a restart loop. A service that does not run gives launchd's last
   exit code, and for 78 the same fix as check 7 (O15).
9. Preflight of the task environment (§10.4).
10. Lease: no live lease, a live lease of a known run, or a live lease of a deploy (its holder `deploy@<host>`).
11. Last runs: the last scheduled and the last button run ended ok, or their failure reasons (§6.4); `warn` when one of
    them has an `interrupted_open` warning (§6.5).
12. Failure records: no record older than the last good run is left unfolded (§6.2).
13. Open-file limit, the DuckDB extension folder and free space on the lake's volume.
14. The operator account exists (local mode), without touching it.
15. The web process started after the last change of the credentials file; else `warn` with `lakehouse service
    restart` (§4.5).
16. The saved config holds no retired key (§13.3); else `warn` with the command.
17. No hold file is left without a deploy or restart in progress (§8).
18. Root helper (a system-mode install on macOS, O19): the helper exists, is owned by `root:wheel` with no write for
    group or other, each folder above it is owned by root with no write for group or other, its SHA-256 is the
    release's, `sudo -n -l` allows it for the run-as account without `SETENV` and lists its `!env_keep` default, and
    `/private/var/db/lakehouse-launchd` is `root:wheel` `0700`. Else `fail` with the setup command
    (`lakehouse deploy <host> --root-setup`, run on the workstation).

### 10.3 The HF checks, read-only from a workstation (`lakehouse doctor --hf`) [owner: doctor covers HF; call: the list]

1. The ops Space runs (`RUNNING`). The `BUILD.json` of each Space repo names its deployed build (§12.5); `doctor`
   compares the two Spaces' builds with each other and with the workstation's `main`, and warns when they differ.
2. The scheduled job exists, with its cron, flavour, timeout and suspended state; the ops Space variable
   `LAKEHOUSE_HF_SCHEDULED_JOB_ID` names it.
3. The last scheduled job's stage, and the last run's failure reason when it failed (§6).
4. The variable names that the Space contract needs (`v2/deploy/space/README.md`) are set; the secret names are set
   where the HF API lists them, and otherwise the check is `skip` with the manual step.
5. The lake bucket answers a read.
6. The saved config holds no retired key (§13.3).

Each check names the token it uses (`HF_TOKEN` for the lake reads, `LAKEHOUSE_HF_JOBS_TOKEN` through the existing
jobs seam for checks 2 and 3, `LAKEHOUSE_HF_DEPLOY_TOKEN` for the Space repos), from the workstation's credentials
file. A check whose token is missing is `skip` with the token's name.

### 10.4 Preflight [call]

`lakehouse run --preflight` does everything a run does before it takes the lease: it loads the credentials, resolves
the roots, reads `CURRENT`, checks the roots and the encryption, and reaches the pining listing. It takes no lease and
writes nothing. `doctor` check 9 runs it in a child process with the scheduled task's environment, without the
wrapper, so the child's output comes back on the pipe to `doctor` and never enters the real task log. The child starts
as the task does: with `-P`, in the install root (O16).

## 11. `lakehouse status` (G6) [call]

- The last runs (default 20), newest first: run id, trigger, status, duration and, for a failure, the reason. The list
  merges `ops_runs`, the unfolded failure records (§6.2), the unfolded skip records and the unended runs
  (`storage/lease.py:343` `unended_run_states`), and gives the total count of each kind. A deploy is not a run, so it
  is not in this list; a live lease of a deploy shows on the lease line.
- Compute completeness per step and provider: matches done, outdated, deferred, failed and not yet computed, from the
  card tables (`ops_card_matches`, `ops_card_counts`, `ops_card_runs`) through the Workflows service.
  **Outdated** (owner decision O20): the newest visit left a good result, but from other code or other library versions
  than the step's newest run, so a next run computes the match again. `ops_card_runs` holds the code digest, the library
  versions and the backend of each step run. A match is `done` only when those of its newest visit equal those of the
  step's newest run that has a digest; else it is `outdated`. A run writes its match rows during the step and its step
  row at the end, so a visit of a live or killed run has no digest: it counts as `done` when it is newer than the
  step's newest run with a digest, else as `outdated`. `done` and `outdated` never overlap, and the five counts add up
  to the provider's matches. Before O20 `status` showed "64 of 64 done" while 45 matches waited for a new result.
  Three limits. The text of the command states the first two: a deploy shows its recompute after the first finished run
  of the new release, and new or changed input data shows when a run finds it. The third is on the safe side: a match
  that only a killed run computed counts as `outdated` until a finished run visits it.
- The lease (its holder, a run or a deploy, and since when), the schedule's next run and the deployed build.
- Readable text, or JSON with `--json`. It reads the lake read-only through the one catalog reader.

## 12. `lakehouse deploy` (G7, G10)

### 12.1 Targets and the hosts file [owner: host details in a local file that git ignores; call: the form]

- `lakehouse deploy <host> [--commit <rev>]` runs on a workstation and deploys to a local install over SSH. `<host>`
  names an entry of the hosts file: `lakehouse/hosts.toml` in the workstation's user config folder (§4.1 gives the
  folder per OS). A local entry holds the SSH target, the install root and the LAN origin. The `[hf]` entry holds the
  ops Space id, the job-image Space id, the bucket names and the scheduled job id (§12.5).
- The repo holds `v2/deploy/hosts.example.toml` with placeholder values. `deploy` with no hosts file, or with a host
  that the file lacks, stops and names the example to copy and the key to add.
- The deploy uses the system `ssh` client with argument lists, never a shell string on the workstation side.

### 12.2 Release folders and the rollback contract [call]

- The install root holds `releases/<v2-tree-hash>/` and a `current` link to one of them. The release is named by the
  hash of the commit's `v2` subtree (`git rev-parse <commit>:v2`). The task and service definitions name `current`;
  the wrapper starts each child from the resolved release (§5). `--rollback` switches back to the previous release.
  The deploy keeps a fixed number of releases (the plan sets it), and it never deletes the release of a live process.
- The lake, the restricted root, the config folder, the log folder and the credentials file are outside `releases/`,
  so no deploy touches them (`deploy.md` "Invariant: data lives outside the code tree").
- The plan proves on the Mac that a virtual environment works through the `current` link and from the resolved
  release folder before it builds on it.
- **The rollback contract:** a rollback changes code only. A release may add a config key, a table, a column or a
  record kind that an older release ignores; it may not require one that an older release refuses. A release that
  must break that rule says so in its build stamp, and `deploy --rollback` across it stops with the reason.
- **The rollback floor:** the first release of this cycle is the oldest release that the new task and service
  definitions can run (they name the wrapper's new options). Its build stamp records it as the floor, and
  `--rollback` never goes below it. On the Mac the first deploy of this cycle therefore has no release to roll back to;
  `--rollback` says so.

### 12.3 The steps of one deploy [call]

1. On the workstation: `git archive <commit> -- v2`, the pathspec form, so the repo root's `.gitattributes`
   (`* text=auto eol=lf`) applies; never the subtree form `<commit>:v2`, which skips it and, with this clone's
   `core.autocrlf=true`, sends CRLF.
2. On the install: unpack into `releases/<v2-tree-hash>/`; hash every file and compare with `git ls-tree -r
   <commit>:v2` (blob hashes); stop on any mismatch.
3. `uv sync --locked` in the release, then write the build stamp (§12.4). Steps 1 to 3 touch only the new release
   folder.
4. **The switch**, run by the new release's CLI on the install:
   1. write the service's hold file and wait for its acknowledgement (§8: with a timeout, and no hold when no service
      runs): the web process is down, so no Run-button run can start;
   2. take the lake's single-writer lease in its deploy form (§12.6). A run that holds the lease stops the deploy here
      with the run's id;
   3. switch `current`;
   4. release the lease, and remove the hold file. On macOS and Linux the wrapper re-executes from `current`, so it
      and the web process run the new release. On Windows the same wrapper starts the web process again from
      `current` (§8, O6).

   The deploy then removes old releases, except the newest three, the one that it switched from, and every release
   that a live process runs from: a path in the release on its command line (a child), or its executable in the
   release (the Windows wrapper, whose command line names only `current`).

   When step 4.2 stops the deploy, the deploy removes the hold file, so the web process starts again on the old
   release, and the new release stays built for the next `deploy`. A scheduled run that starts while the deploy holds
   the lease is skipped with a skip record ("a deploy holds the lease"). A run's process never changes release: its
   wrapper started it from the resolved release folder (§5). A deploy that dies while it holds the lease leaves a lease
   that expires by the normal rule (`LEASE_TTL` plus `TAKEOVER_GRACE`, `storage/lease.py:89-91`), and `doctor` check 17
   names a hold file that is left behind.
5. Run `doctor`. When it fails, the deploy says so and names `--rollback`; it does not roll back by itself.

`--rollback` runs step 4 with the previous release, then step 5.

### 12.4 The build stamp [call]

`BUILD.json` in the release: the commit, the `v2` tree hash, the `v2` version, the deploy time, the digest of the file
list, the rollback floor (§12.2) and the rollback note (§12.2) when one applies. Git ignores it. `doctor` and `status`
read it, and the install manifest records it.

### 12.5 The HF code deploy [owner O1; call: the form]

- `lakehouse deploy hf-space --confirm <space id>` deploys the ops Space; `lakehouse deploy hf-job --confirm
  <space id>` deploys the job-image Space. Each refuses unless `--confirm` repeats the target's Space id from the
  hosts file. Each use is an outward action and needs the owner's yes at that time (ingestion §22.2).
- **The credential:** `LAKEHOUSE_HF_DEPLOY_TOKEN` from the workstation's credentials file, with Write on the two Space
  repos. The deploy passes it as `token=` to every Space call, so neither an `HF_TOKEN` in the environment nor the
  cached login is used. A confinement test, like the one of the jobs token (`deploy.md:111`), proves that only the
  deploy module reads it. The schedule calls of `hf-job` go through the existing jobs seam with
  `LAKEHOUSE_HF_JOBS_TOKEN`.
- **The stage** comes from `git archive <commit> -- v2` (§12.3 step 1) in the Space repo layouts of `deploy.md`
  ("Hugging Face Space"; "Job image and scheduled job": the job image also takes `tests/` and `scripts/`, and keeps
  its README so that HF does not report `CONFIG_ERROR`), plus `BUILD.json`. A member name must be parts of the
  characters `A-Z a-z 0-9 . _ @ + = , -`, none empty, none ending in a dot and none named like a Windows device (`CON`,
  `PRN`, `AUX`, `NUL`, `COM0`-`COM9`, `LPT0`-`LPT9`, alone or before a dot), and each write must resolve inside the
  stage; else the deploy stops before any upload (owner decision O14: a backslash, a colon, a space or a trailing dot
  passed the POSIX check but meant another path to a Windows write, and a write to a device name reaches the device;
  review R19-C01). The upload is
  `upload_folder(..., delete_patterns=["**"])`. It never sets or reads a Space variable or secret value; they persist
  across uploads.
- **The job image's part-tree window** (`deploy.md:240-245`): `hf-job` records the lake's `CURRENT` seq (the restore
  point of `deploy.md` "Rollback of this release", read with the workstation's `HF_TOKEN`); refuses while a job runs;
  suspends the scheduled job; uploads; starts to poll only after the upload call returns; and accepts the image when
  the Space reports `RUNTIME_ERROR` with the message "no lake root configured" (`CONFIG_ERROR`, `BUILD_ERROR` or a
  traceback is a failure). Then it resumes the job if it was enabled before. After a failure it leaves the job
  suspended and says so; `doctor --hf` check 2 shows it.
- **The ops Space:** the deploy waits until the Space reports `RUNNING`.
- **Rollback:** each `BUILD.json` records the build that it replaced (`previous`: commit and `v2` tree hash).
  `--rollback` deploys that commit. It never uses the Space repo's previous revision, which can be a part-tree commit.
  The first deploy of a Space with this command finds no earlier `BUILD.json`, so its `previous` is empty and
  `--rollback` says so and stops: that is the HF rollback floor.
- A job that runs keeps its image; the next scheduled job uses the new one.
- After a deploy, `doctor --hf` runs.

### 12.6 The deploy's lease [call]

- A local deploy takes the lease through the generation chain of `Lease.acquire` (`storage/lease.py:415-458`), with the
  same refusal rule as a run, in a deploy form:
  - its run id is `deploy-` followed by an id of the form that `new_run_id` gives today, for example
    `deploy-20261201T080013Z-5965e2e7`: no colon, so it is valid under `_RUN_ID` (`storage/lease.py:101`); its holder id is
    `deploy@<host>:<pid>`; its generation object records `kind: "deploy"` (a new field with the default `"run"`, so
    the generation objects of today read as runs);
  - when it is refused, it writes no skip record (a refused run writes one, `storage/lease.py:427-429,443-445,
    452-454`); the deploy reports the blocking run itself, so no `ops_runs` row appears for it;
  - when it wins, it stores the run anchor and the acquisition marker as a run does (T3 spec D5,
    `storage/lease.py:454`); a deploy writes no lake object in its interval, so its anchor protects nothing more, and
    the next sweep removes it;
  - it sends the heartbeat of a run, and it releases the lease at the end of §12.3 step 4.
- A run that is refused while a deploy holds the lease writes its skip record as today, with the deploy's run id as
  `blocking_run_id`; the Runs page and `status` show "skipped: a deploy held the lease".
- `status` and `doctor` check 10 show a generation of kind `deploy` as a deploy, never as a run. `unended_run_states`
  is asked only about run ids from progress objects (`services/runs.py:192`) and from open card rows
  (`services/workflows.py:602-608`); a deploy writes neither, so it never shows as an unended run.
- On an HF lake (a lease ledger, `storage/lease.py:418-420`) the deploy form is not used: an HF deploy takes no lake
  lease (§12.5).

## 13. Documents, agent pointers and the move out of Claude memory (G8)

### 13.1 The test suite stops depending on the operator's machine [call]

- **The in-process CLI form** never loads a credentials file (§4.4).
- **Each test gets only the secrets that it declares.** An autouse fixture of the root `conftest.py` gives every test
  an environment that holds exactly the registry names that the test declares (below), and points
  `LAKEHOUSE_CREDENTIALS_FILE` at an empty credentials file in the session's temporary folder, so no subprocess that
  the test starts can load the operator's file. A test with no opt-in marker (`live`, `hf`, `hf_job`, `hf_space`,
  `bench`, `heavy`, `install`) declares none, so the default tier is sealed. The encrypted tests set their own key, as
  today.
- **Where a declared secret comes from.** In an HF Job, from the platform's environment. On a local machine, a session
  fixture reads the operator's credentials file once (the loader of §4.1, in-process) into a private map, not into
  the environment; a test gets only its declared names from it, for the length of the test.
- **No silent skip.** Each opt-in test names the secrets it needs with a marker, each required or optional. A required
  secret that is missing fails the test with the secret's name; it never skips. Today's skips for a missing token
  (`tests/live/test_pining_live.py:55-57`) become such failures. An optional secret (a `GITHUB_TOKEN` that only raises
  a rate limit) may be absent.
- **Named tests:** `test_the_suite_never_reads_the_default_credentials_file` puts a key-bearing credentials file at the
  default path of a fake home folder, runs an in-process CLI call and a subprocess CLI call in the default tier, and
  asserts that neither process got the key. `test_an_opt_in_test_gets_its_secrets_and_fails_without_them` runs an
  opt-in test with a fixture credentials file that holds a fake token (the test sees it) and without it (the test
  fails, and does not skip). `test_a_test_sees_only_the_secrets_it_declares` gives a fixture file with two fake
  secrets to a test that declares one, and asserts that the other is absent from its environment.
- The new marker `install` (§16) joins the CI exclusion: `-m "not live and not hf and not bench and not install"`
  (`.github/workflows/v2-ci.yml:57`).

### 13.2 Documents and pointers

- `deploy.md`: the Mac and laptop sections become the command path: `init`, credentials file, `schedule install`,
  `service install`, `deploy`, `doctor`. Each manual step that only the owner can do (writing the credentials file,
  the `sudo` commands, the HF web-interface steps) is a named step with its command and the `doctor` check that proves
  it. The paragraph "Scheduled runs (launchd / systemd / Task Scheduler)" of "Encryption key at rest"
  (`deploy.md:624-636`) is replaced by the owner's decision: the credentials file, off the lake's volume where one
  exists, with the S1-IMPL-18 residual. `deploy.md:163` names the credentials file instead of `lakehouse.env`. The HF
  sections name `deploy hf-space` and `deploy hf-job` and the deploy token.
- `troubleshooting.md`: one entry per `doctor` check id, with the fix; the restart after a change of a secret.
- `v2/README.md`: an install path for a fresh clone (laptop, public modules, no secrets), which ends with `doctor`.
- `v2/AGENTS.md`: operate and check an install through `lakehouse doctor`, `status` and `deploy`, never by hand; a
  secret name lives in the registry; the default test tier is sealed from secrets, and an opt-in test names its
  secrets.
- A new ADR-021, "Local install operations": the credentials file, the start function and the process wrapper; why a
  file and not the macOS keychain, systemd `LoadCredential=` or Windows Credential Manager (one mechanism on three OSes;
  no dependence on a login session; the owner's threat model of one user and local access only; the residual
  S1-IMPL-18 stays accepted and documented); why the wrapper and not an in-process pump; the failure record; the
  install manifest; release folders, the hold file, the switch under the lease, the rollback contract and floor; and
  why the command line and not an MCP server.

### 13.3 TODO V2-3: the dead compute setting goes [owner O5]

- Remove `ComputeConfig.check_every_frames` (`config/model.py:200`) and `ComputeControl.check_every`
  (`compute/control.py:46,81,92`), their tests, the row of `deploy.md:377`, and the text of ADR-017 that names them.
- `Settings` forbids unknown keys (`config/model.py:57`). So the config loader gets a list of retired keys, with this
  one key in it: a loaded config that still holds a retired key loads, the key is dropped, and one warning names it.
  `lakehouse config prune` saves the config without its retired keys; that is a change of a lake's configuration, so
  it needs the owner's go on each lake. `doctor` checks 16 (local) and 6 (HF) warn until it is done.
- **Rollback order:** any order is safe. The older release fills the default (500) when the key is gone, and the new
  release drops the key when it is present. `deploy.md` states this.
- `compute/control.py` is in the code digest of every compute step, so this change recomputes every match on each lake
  at its first deploy of this cycle's code. On the Mac and on HF that recompute happens anyway (§14.3), so V2-3 adds
  none [owner O5]. TODO.md loses the V2-3 row in the cycle commit.

### 13.4 The move out of Claude memory, and the host details

- The facts that now live only in Claude memory move into the repo: the Mac layout (the install manifest and
  `deploy.md`), the run-state reads (now `status`), the CRLF archive trap and the per-file hash check (now `deploy`),
  the `uv run` venv sync trap (commands call the release's interpreter), the one-local-account rule (`doctor` check 14),
  the `unset` of the key before the tests (now §13.1), the HF deploy steps (now `deploy hf-space` and `hf-job`), and the
  LAN sign-in rules (already in `deploy.md`).
- **The 12 places of the Mac's address** (§3.5): the five lines of `deploy.md` take placeholders and point to the hosts
  file; `test_socket.py:22-23` uses a documentation-range address (RFC 5737, for example `192.0.2.10`); the four dated
  plans keep their text, because a plan is a record of its time. Git history is out of scope.

## 14. The Mac Mini: migration and acceptance (G9)

### 14.1 One-time migration (owner steps marked)

1. **Owner:** create the Mac's credentials file at the default path on the internal disk from the secret lines of
   `/Volumes/Development/lakehouse/env.sh`, `chmod 600` it, and delete those lines from `env.sh`. The session never
   reads or moves a secret (`deploy.md` "Secrets are owner-only").
2. **Owner:** convert `D:\Development\lakehouse.env` into the workstation's credentials file: remove
   `LAKEHOUSE_HF_SCHEDULED_JOB_ID` (it goes to the hosts file), add `LAKEHOUSE_HF_DEPLOY_TOKEN` (a token with Write on
   the two Space repos), and move the file to the default path, or keep its path and set `LAKEHOUSE_CREDENTIALS_FILE`
   to it in the workstation's user environment.
3. Session, with the owner's go: write the hosts file on the workstation, and the install manifest of the existing
   Mac lake (§9). The Mac uses system mode for the schedule and the service (ingestion §22.3).
4. Session, with the owner's go: the first `lakehouse deploy` of the cycle's commit into the release layout. The old
   `v2/` folder stays until the owner approves its removal.
5. **Owner:** run the printed `sudo` commands for the schedule and the service. Since O19 (macOS): run `lakehouse
   deploy <host> --root-setup` on the workstation once instead and type the Mac password; the session then installs
   both LaunchDaemons.
6. Session, with the owner's go: `lakehouse config prune` on the Mac lake (§13.3).
7. `lakehouse doctor` on the Mac: no failed check.

### 14.2 Acceptance

On the real Mac lake:
- A Run-button run from the service ends ok and shows on the Runs page.
- The nightly run at 03:00 (Mac local time) ends ok, or ends ok with deferred matches (§14.3). The Settings page shows
  "Last result: ok".
- After `kill -9` of the web process, the wrapper restarts it; after `kill -9` of the wrapper, launchd restarts it and
  no orphan web process remains; the operator stays signed in.
- `lakehouse service restart` works without `sudo` on the system-mode service, and so does the switch step of a deploy
  (§12.3 step 4).

On a throwaway install root on the Mac (the `install` tier): two releases built from the cycle's commit, one with a
marker file; `deploy`, `deploy --rollback` and a second `deploy` each end with `doctor` clean. The real Mac has one
release of this cycle, the rollback floor, so its rollback round trip waits for the next cycle's release.

On HF, with the owner's yes at that time: `deploy hf-space` and `deploy hf-job` of the cycle's commit, `config prune`
on the HF lake, and `doctor --hf` clean. If the owner declines at that time, the record says that the HF deploy
commands are proved by their tests only.

### 14.3 Consequence: the first deploy recomputes each lake [owner O3]

- The Mac environment has `pyarrow 26.0.0`; `main`'s `v2/uv.lock` has `26.0.1` (Dependabot #672). `pyarrow` is in the
  input key of the compute steps (`compute/input_key.py:184-193`). The code digest of the Mac's unrecorded 0.2.0 tree
  can differ from this cycle's code too, and §13.3 changes `compute/control.py`. So the first deploy makes every
  compute step run every match again on the Mac lake: about 10 hours (TODO V2-3), spread over nightly runs by the
  compute budget, which defers and resumes. This is the designed behaviour, and a full exercise of the unattended
  nightly.
- The HF job image predates `pyarrow 26.0.1` too. So the HF lake recomputes at its next image deploy, in this cycle
  when the owner approves it (§14.2), spread over nightly jobs by the compute budget.

## 15. Owner decisions

**Made (2026-12-01):** the 264 capped matches; a first-class install like HF; one user, local only; no guessing, for
people and sessions; the command line and not an MCP server; the credentials file in the home folder on the internal
disk; the seven items of the Mac picture; `doctor` covers HF; HF setup from a fresh account is a later cycle; and the
question dialog:
- **O1.** An HF code-deploy command in this cycle: "Yes, in this cycle (Recommended)" (§12.5).
- **O2.** A credentials file on the lake's volume: "Warning (Recommended)" (§4.2).
- **O3.** The recompute of each lake at its first deploy: "Accept the recompute (Recommended)" (§14.3).
- **O4.** The credentials file as a second exception to ingestion §22.3: "Approve the exception (Recommended)". The
  first exception, the system task's files in `/Library/LaunchDaemons/`, now holds the schedule's plist and `.cron`
  side file and the service's plist.
- **O5.** TODO V2-3 in this cycle: "Yes, include V2-3 (Recommended)" (§13.3).

**Made during execution (2026-12-02):**
- **O6.** On Windows the wrapper restarts the web process in place after a hold (§8).
- **O7.** The macOS OS tests run from a throwaway copy on the Mac's internal disk, because a LaunchAgent on
  `/Volumes/Development` fails with EX_CONFIG (78). The plan's ledger (Task 17) records it. Retired by O15.
- **O8.** A watchdog trigger on Windows starts a dead wrapper again, on the condition that no console window opens
  (§8).
- **O9.** `relocate` keeps the install manifest in step (§9).
- **O10 (2026-12-03).** The Windows check of the credentials file allows OWNER RIGHTS (SID S-1-3-4), the file's
  owner (§4.2). The first Windows CI run of the cycle failed 38 tests because the GitHub runner adds that entry.
- **O11 (2026-12-03).** The Windows check compares SIDs from the file's security descriptor, not display names, and
  its printed fix names SIDs (§4.2; review A18, which reopened A06).
- **O12 (2026-12-03).** The four findings of the automated security review of PR #676 are fixed in this cycle: the
  Windows owner check; parse errors that never echo text that is not a registry name; no tool by a bare name (the
  user's SID from the token, `icacls` and `schtasks` by absolute path); and root steps that install a staged file only
  from a checked copy (§4.2, §7).
- **O13 (2026-12-03).** Two more findings of that review are fixed: the credentials file is checked and read through
  one open of it (§4.2); and `init` finds its tools only in the absolute PATH folders and names them in its JSON line
  (§9). The review said that a tool planted in the current folder would be recorded. That was wrong: `init` already
  refused the relative path that the current folder gave, so the fix removes a misleading stop, not a recorded tool.
- **O14 (2026-12-03).** A further finding of that review is fixed: the HF deploy wrote the stage from the archive with
  a POSIX check of each member name, so on a Windows workstation a name with a backslash could write outside the stage
  (§12.5). The stage now takes only names of a fixed character set and checks that each write stays inside it.

**Made after the merge of PR #676 (2026-12-04):**
- **O15.** The Mac acceptance (plan Task 20) found that the system-mode web service never started. macOS denies
  launchd's spawn helper a new file on the external `Development` disk, so launchd ended each start with exit 78
  (`EX_CONFIG`) and tried again every 10 s; the nightly task has the same setting. The owner chose "A": launchd's native
  capture moves to `<home of the run-as account>/Library/Logs/lakehouse/` on the internal disk (§5), a further log off
  `Development`. The rejected option "B", a capture by the wrapper itself, would lose a failure before the wrapper
  starts, which is the reason for the capture. With it:
  - `doctor` names a launchd start that failed this way and the command that shows why (§10.2 checks 7 and 8). The
    launchd status read `78: EX_CONFIG` as the text `78:`, so check 7 passed a task that launchd could not start; it
    now reads the number.
  - O7 is retired. It moved the macOS OS tests off `Development` after the same exit 78, and the cause was not found
    then (the plan's ledger, Task 17). So no test met the install's own disk. The OS tests now run on `Development` and
    use the product's location of the capture (§16).
  - The acceptance checks that the native file belongs to the run-as account, not to root.

**Made after the merge of PR #689 (2026-12-05):**
- **O16.** The first nightly under the system LaunchDaemon (2026-12-05 03:00 Mac time) stopped where its dbt build
  starts and waited on a macOS privacy dialog. The evidence: no log line after the resolve step; the main thread in
  `os.listdir` → `open()` in every stack sample; tccd's `AUTHREQ_PROMPTING` for `kTCCServiceSystemPolicyNetworkVolumes`
  with the run's `python3.12`, and no answer. The cause: launchd starts a job in `/`, `python -m` puts the working
  folder first on `sys.path`, and dbt's plugin scan (`pkgutil.iter_modules()`) lists each folder there; `/home` is an
  autofs mount, which macOS treats as a network volume. The tests run over SSH, so none started a run in `/` under
  launchd with a desktop session. The owner chose "Plan Task 25 now (Recommended)": every Python command of a task,
  the web service, a Run-button run and their children gets `-P`, and each OS manager starts them in the install root
  (§7, §8, §10.4). A Task Scheduler task without a working folder starts in `C:\Windows\System32`, with the same
  `sys.path` rule, so the fix covers Windows too. The owner chose "Leave it blocked" for that nightly until the fix.
  After the A/B review the owner chose "Yes, add -P to them (Recommended)": the deploy's own commands on the install,
  which run over SSH in the home folder, start with `-P` too, so a module there cannot shadow an import.
- **O17.** dbt-core's anonymous usage tracking was on in every run: dbt wrote its cookie `.user.yml` into the run's
  profiles folder. The owner chose "Yes, turn it off (Recommended)": every dbt invocation gets
  `--no-send-anonymous-usage-stats`, so no run sends usage events to dbt Labs. This holds for every run, HF Jobs
  included.
- **O18.** `launchctl bootout <domain>/<label>`, the form of the printed root steps, returns before launchd has removed
  the job: launchd sends SIGTERM and removes the job when its process has ended, up to the job's `ExitTimeOut`. A
  `bootstrap` in that window fails. (On the Mac the path form `bootout <domain> <plist>`, which the user-mode installs
  use, waited until the removal: 2.3 s against 15 ms for a job that took 2 s to stop.) At the Mac's re-stage
  of 2026-12-14 the bootout of the web service started at 21:07:09.763, the bootstrap at 21:07:09.774 failed (launchd:
  "37: Operation already in progress"; launchctl: "Bootstrap failed: 5: Input/output error"), and launchd removed the
  service at 21:07:09.921. The root steps stopped there, and the web service stayed down until the owner ran them
  again. The owner chose "yes, fold it in": the printed root steps and the user-mode installs of the schedule and the
  service wait until `launchctl print` no longer finds the job, for at most the job's stop time plus 15 seconds, and
  only then run `bootstrap`; a job that launchd still holds after that stops the steps with launchd's own error
  (§7). On macOS the root helper of O19 replaces the printed steps; it stops before it writes any file when launchd
  still holds the job after the wait (§7).

**Made after the merge of PR #693 (2026-12-18):**
- **O19.** After the deploy of `965f762b`, `schedule install` and `service install` printed nine root steps for the
  owner to paste, although the three staged files were byte-identical to the installed ones. The owner: "this
  constant need to have me manually paste mile long commands to do things on the mac mini does not work. you need to
  find a different approach", and "you cannot rely on me having local access to the mac mini". The owner chose "sudo
  helper (Recommended)" over a root LaunchDaemon that watches a staged folder (asynchronous, and a root job that reads
  the `Development` disk may meet the privacy rules of O15 and O16) and over LaunchAgents (they run only while the
  account is logged in; an automatic login is off with FileVault). The design is in §7: no root step when the
  installed files are current; else a root-owned helper that one sudoers line allows without a password, which checks
  the plist and loads it; a one-time setup that the owner starts on the workstation; `doctor` check 18. systemd and
  Windows keep the printed steps: no Linux install exists, and the Windows install is the owner's workstation [call].
  Reviewers A and B (round 1, REQUEST CHANGES) found test gaps that would let a helper with a missing check pass (a
  plist without `UserName` runs as root), an unstated premise (who opens the log files), and a setup whose trust root
  the Mac's account could write. Round 2 answers them (§7; the plan's dispositions, Task 28).

**Made after the merge of PR #696 (2026-12-22):**
- **O20.** The owner asked: "How are scheduled runs still taking this many hours, day after day, week after week?" The
  evidence from the Mac:
  - The nightly had scheduling priority 4 (`ps -o pri`), from `ProcessType` `Background` in the schedule's plist. It is
    in the code since the first v2 commit (`e83ffc77`).
  - The proof for launchd: on 2026-12-22 two temporary LaunchDaemons and two processes over SSH scored the same 15,000
    frames of one SkillCorner match on the Mac, one after the other, with the installed code and without the lake (the
    owner's yes). The time is that of `pitch_control` and `shape_graphs` together, per frame:

    | Started by | Scheduling priority | ms per frame |
    |---|---|---|
    | SSH, before the two services | 31 | 1.758 |
    | launchd, `Standard`, two repetitions | 20 | 1.754 and 1.763 |
    | launchd, `Background` | 4 | 8.247 |
    | SSH, after the two services | 31 | 1.756 |

    So `Standard` is as fast as a process over SSH, and `Background` takes 4.7 times as long. With `Background` the
    process had 123.0 s of processor time in 123.7 s, so it did not wait for a processor: the processor did the same
    work more slowly. The web service, which has `Standard`, has priority 20 too.
  - The proof on real matches: on 2026-12-22 the session started the nightly's command with its environment over SSH
    (priority 31, trigger `cli`, the owner's yes). Its 44 computed matches took 1.79 to 1.90 ms per frame, median 1.83.
    The 124 matches that the nightlies computed took 8.08 to 10.16 ms per frame, median 9.40, which is 5.1 times as
    long. (A visit's `seconds` from the "compute match" line of `shape_graphs`, which holds the whole visit, divided by
    its rows / 20.)
  - The benchmark is not a base for this ratio. For the IDSSE match `J03WMX` it has 475 s (`tests/bench/budget.json`,
    3.25 ms per frame), and the nightly of 2026-12-21 took 1,458 s, 3.1 times as long. The benchmark times the whole
    step under `cProfile`, so it is slower than a run. How much slower was not measured.
  - The deploy of 2026-12-14 made all 169 tracking matches compute again (O3). Eight nightlies computed 124 of them,
    each once, in about 26 hours. With the settings that the Mac's lake keeps, layer 1 starts no match later than
    12,300 s (3 h 25 min) after the run's start (18,000 - 2,700 - 1,800 - 1,200 s), so each of these nights ended after
    3 h 40 min to 3 h 56 min.
  - `lakehouse status` counted a match by its newest visit, so it showed the matches as done while 45 waited.
  - The run over SSH computed 44 of the 45 in 3 h 31 min and stopped at the compute budget with one left. Three runs
    with no match to compute took 8.1, 8.2 and 8.5 min on 2026-11-26, over SSH.
  - The nightly of 2026-12-22 ended `failed` because of one match: DuckDB got "Interrupted system call" when it opened a
    12 KB Parquet file. In the same tenth of a second the kernel logged "watchdog expired for approval entry 60221
    (kTCCServiceSystemPolicyRemovableVolumes, pid 27612)" for the run's process. The access is granted (tccd answers
    `authValue=2`) and no dialog waited. Why macOS gave no answer in time is not known. `schedule.log`, which starts on
    2026-12-05 for this wrapper, has the text "Interrupted system call" for this one match only.
  - `doctor` said "no reason kept" for that run.
  The owner said "Yes" to one fix cycle with four items: the nightly at `ProcessType` `Standard` (§7), a retry of an
  interrupted file open (§6.5), the backlog in `lakehouse status` (§11) and the real failure reason in `doctor` (§6.4).
  Not in this cycle: more than one heavy match at a time (the owner's rule stands), and the compute budget. The Mac's
  saved values differ from the code's defaults, which are the HF calibration; this cycle changes neither. Reviewers A
  and B approved this text in round 3, and the owner approved the design on 2026-12-23 ("Yes").

**Open:** none.

## 16. Verification

- **Unit (CI, three OSes):**
  - the credentials parser and its checks, each error watched failing first (unknown name, bad mode, symlink, other
    owner, whitespace, explicitly named missing file, equal-value conflict with its fix text);
  - the registry and its guard; `check_env` refusing `HF_LAKE_TEST`; the deploy-token confinement;
  - the start function in a real process and not under injected `deps`;
  - the task environment function: the CLI and the web composition give the same result; the credentials path is named
    exactly when the install has a file;
  - the rendered task and service definitions and side files per backend (launchd `KeepAlive`
    `{SuccessfulExit = false}`, systemd `Restart=on-failure`, Windows `PT0S`); drift detection;
  - the process wrapper: masking of a C-level write and of a child's write, the log's size bound in one long-lived
    process, a log write that fails while the child keeps writing (no block, the lost-byte count), the full drain at
    the child's exit, the start from the resolved release, the removal of the names it loaded from the file, the
    keep-alive restart and its backoff, the hold file and its acknowledgement, the acknowledgement timeout and the
    skip when no service runs, the log opened before the credentials load (a credentials error lands in the task log),
    the re-read of the credentials file before each start, and the import guard with no `lakehouse` import after the
    child starts;
  - the failure record and its fold; the `lakehouse.run` error fields; the Run button's command and environment;
  - the manifest guard; each `doctor` check against a fixture install with a failing and a passing case; `status`
    against a fixture lake;
  - the deploy against a local folder: the hash check, the hold, the lease refusal at the switch with the restart on
    the old release, the skip of a run that starts while the deploy holds the lease, the link switch, the rollback
    floor;
  - the deploy form of the lease (§12.6): a refused deploy leaves no skip record and no `ops_runs` row; a deploy that
    wins leaves a generation of kind `deploy` that `status` shows as a deploy; a run refused during a deploy names the
    deploy as its blocker; the anchor intervals of the runs before and after a deploy generation stay as they are;
  - the HF deploy against a fake API: the confirmation refusal, the stage, the explicit token, the suspend and resume
    around the job-image upload, the acceptance of `RUNTIME_ERROR` with "no lake root configured" only, the rollback to
    `previous`, and the stop of `--rollback` when `previous` is empty;
  - the retired-key load, warning and prune;
  - the three named tests of §13.1;
  - O16 and O17: each command builder puts `-P` after the interpreter, for the wrapper and its child; a module in the
    working folder is not found with `-P`; each launchd, Task Scheduler and systemd definition names the install root
    as its working folder, and a definition without it is `stale`; `status`, `doctor`, the web composition and the
    CLI's `schedule` and `service` commands build their OS managers with the install root; the Task Scheduler entry
    refuses a command without `-P`; systemd's folder doubles `%` and refuses a line break, a NUL, a trailing
    backslash and a relative folder; the wrapper's re-execution keeps `-P`; `doctor` check 9 and the deploy's
    commands on the install start with `-P`; dbt writes no tracking cookie;
  - O18: the printed root steps, in sh and in zsh, and the user-mode installs of the schedule and the service, load
    the job only after launchd has removed the old one, do not wait on a first install, and stop with launchd's error
    when the old job is still there after its stop time plus the margin; on macOS the same steps in the user domain,
    against a job that takes 2 s to stop, fail without the wait line and load the new job with it, and a reinstall
    of the running web service runs a new wrapper;
  - O19: `schedule install` and `service install` run no root step when the installed files are current and launchd
    holds the job; they call the helper with the rendered plist on its standard input otherwise; without the helper
    they report `stale` with the one setup command and print no root step; the Settings page applies a saved schedule
    through the helper and shows its result; a rendered plist above 1 MiB is refused before any helper call; the
    digest in the setup script equals the helper's; the helper's text reads no environment variable other than
    `SUDO_USER` and `SUDO_UID`, has no other subcommand than `install` and `remove`, and runs each child under
    `/usr/bin/env -i`; `deploy --root-setup` builds its remote command from the digest of the setup script at the
    workstation's commit (never the host's `BUILD.json`) and prints that commit; `doctor` check 18 fails for each
    broken condition (missing, wrong owner, a writable file or folder, another digest, `sudo -n -l` refused, `SETENV`
    listed, `!env_keep` not listed, the temporary folder's parent missing or open). `shellcheck -s sh` passes on
    both scripts in CI.
- **OS (CI, markers `macos`/`linux`/`windows`):** `service install/status/uninstall/restart` under a test label, as
  `tests/os/test_schedule_macos.py` does for the schedule; per backend, a kill of the web process (the wrapper restarts
  it), a kill of the wrapper (the OS manager restarts it, and no orphan remains), no restart after a normal stop, each
  within a stated time (the plan sets it); the service definition has no run-time limit. On the Mac they run from the
  tier tree on `Development`, and the service's launchd job writes its native capture where the product puts it, so the
  tests meet the install's own disk (O15). launchd starts the wrapper, and so its child, in the definition's working
  folder (O16). O19, on the macOS runner, which has `sudo` without a password:
  - The setup script installs the helper and the sudoers file at their real paths on that throwaway runner. The
    helper loads, reloads and removes a test LaunchDaemon that runs as the runner's account.
  - The premise of §7: a job whose log path is a symlink to a root-owned target, and one whose log folder is a
    symlink to a root-owned folder, leave the target uncreated, unwritten and with its owner.
  - Each check of §7 has its own case, run twice. First through a stand-in helper that the test writes, which installs
    and loads without checks: each case whose plist launchd accepts loads its job (for example a plist without
    `UserName` loads a job that runs as root), which proves the case is real. Then through the shipped helper, whose
    digest the test checks against the release's: each case exits 64 with nothing changed and no job loaded. The cases:
    no `UserName`; an empty `UserName`; `UserName` root; `UserName` another existing account; `UserName` as an array;
    two `UserName` keys, the last one root; no `GroupName`; a foreign `GroupName`; an unknown top-level key; `Sockets`;
    `MachServices`; a key with a non-letter; `KeepAlive.PathState`; `ProcessType` `Interactive`; `ExitTimeOut` 0 and a
    real number; a `date` value; a log path outside `Logs/lakehouse`, one with `..`, and one whose folder is a symlink;
    a label without the prefix; a label with an upper-case letter while `LC_ALL` and `LANG` name a UTF-8 locale; a label
    that differs from the plist's; a bad cron text; input over 1 MiB, written in
    several writes; input that is not a plist; an extra argument; a call without `sudo`; a call whose `SUDO_USER` is
    root.
  - Input and environment: a valid plist written in several writes with pauses installs whole; a call with `TMPDIR`
    and `HOME` set to folders of the account leaves those folders empty, and the helper's folder is under
    `/private/var/db/lakehouse-launchd`; a call from inside a test LaunchDaemon that runs as the account (the context of
    the web service) installs and removes another test job, `osascript` included.
  - The test removes all of it at its end; `/private/var/db/lakehouse-launchd` is empty after each call, a refused one
    included; a helper that gets `TERM` while it reads its input exits `143` once the test closes that input (`sh` runs
    a trap only after the foreground child returns; the case has a time limit), changes nothing and leaves that folder
    empty; a helper that gets `TERM` during its O18 wait finishes (exit 0, the new plist installed, the job loaded); a
    helper that root kills with `KILL` during that wait leaves the old files unchanged and no loaded job; a reload whose
    old job has `ExitTimeOut` 60 and ignores `TERM`, with a new plist whose `ExitTimeOut` is 1, ends its wait after 16 s
    with the job still held, exits `75` with its line, and leaves the old plist and `.cron` unchanged.
- **HF (`hf_job` tier, test buckets):** `test_a_run_that_fails_before_its_catalog_leaves_a_failure_record`. The plan
  names which other HF tests re-run, because the run path changes.
- **Install tier (new marker `install`, on a real local install, outside CI):** `doctor` is clean; the preflight with
  the task's environment passes; a button-style run and a forced failure on a throwaway lake that the test creates and
  removes, with the failure record shown and folded; the deploy and rollback round trip on a throwaway install root
  (§14.2). The tier never writes to the real lake.
- **Gates:** ruff, format, import-linter, pyright, the full v2 suite on the Mac, and the HF tiers that the plan names.
- **Acceptance:** §14.2.

- **O20, unit (each watched failing first):**
  - the schedule's plist has `ProcessType` `Standard` in system and in user mode, and an installed `Background` plist is
    `stale` with that key named;
  - the compute loop: an interrupted open in the skip check, in the frame build and as a scorer's result succeeds on the
    second try with one warning and no error; three interrupted tries fail the match with one error; another
    `IOException` ("No such file or directory") is tried once; the waits are 1 s and 5 s on a fake clock;
  - a group of two members, one interrupted after the other finished: the good result is written before the repeat, its
    scorer runs once, the item counts of both equal those of a match with no repeat, and the phase times of each are
    those of the try that settled it, with the whole build time for the repeated member; when the repeats fail too, the
    written member stands; a member that failed in the first try has one error and one count after the repeat;
  - a stop request that comes during the wait, and a scorer that raises `ComputeAbandoned` in the second try: the
    written member stays written and the other one is not reached, and each has one count and one row in
    `ops_card_matches`;
  - the frame of the first try is not alive when the second build starts (a weak reference), with the real step group
    and an interrupted read inside its scorer, so that the exception has the traceback of `produce`;
  - the visibility lookup: interrupted once for the second of four matches, all four are visited; interrupted three
    times, only the second one fails, and the third and the fourth are visited;
  - the discovery query: interrupted once, the step runs and gives its outcome; an interrupted open that leaves the step
    after its first match does not call the step again;
  - `WorkingCatalog.attach`: an interrupted `ATTACH` succeeds on the second try with a log line; a wrong key is tried
    once;
  - dbt: a build whose failed nodes were all interrupted runs a second time, and never a third; with one other failure
    it does not; the lease is confirmed after the wait and before the second build; a stop request during the wait
    prevents it; the model spans are those of the last build, and the Workflows page shows the repeated model `ok`;
  - `doctor` check 11 gives `warn` with the count for a last run with an `interrupted_open` warning, and `ok` without;
  - `status`: a match whose newest visit has another digest, other library versions or another backend is `outdated`;
    a match that the newest run visited is `done`; a step run without a digest does not make every match outdated; a
    visit of a run with no step row is `done` when it is the newest and `outdated` when it is older; the five counts
    add up to the total;
  - the reason: a failed run with one error, with none, and with a warning only; a run whose first error is `e2` and
    that has another at `e10` shows `e2`; a message with line breaks shows on one line; a dbt build with three failed
    nodes, each with dbt's real form of a file error and a path of 250 characters, gives a reason that holds
    "Interrupted system call" in `doctor` and in `status`; a second build that raises before it writes its results gives
    the text of its own exception and not that of the first build; a failed build with no failed node, and one whose
    node has no text, give "no node result"; a registered secret in a message is `***` in the stored row
    and in the output of `status`;
  - the Runs page, with the error text of 2026-12-22 in its real form and a bronze path (the match key and the file
    name are invented), with a native id and with an unknown kind: the cell holds the words of the kind and no key,
    path, id or message text; the log line of an interrupted open has no path and no key in its message.
- **O20, one check for this cycle, not a committed test:** a script gives the code digest of every step at `89a13b47`
  and at the branch, and they are equal (no recompute). A committed pin would fail at every later, intended change.
- **O20, on the Mac:** `schedule install` applies the new plist through the helper with no owner step. A script runs the
  new completeness query on the state of the lake before the run over SSH and gives the known backlog of 2026-12-22 (44
  `outdated` and 1 deferred of 169 for `pitch_control` and `shape_graphs`); `status` itself shows the present state.
  The speed that launchd `Standard` gives was measured before the change (§15 O20), so its proof needs no new match. The
  first nightly after the deploy shows that the installed schedule has it: `ps -o pri` gives 20 for the wrapper that
  launchd started and for its child, the run, and `launchctl print` gives `spawn type = daemon (3)`. Two limits are
  alarms and not part of that proof: a nightly that computes no match ends within 15 min (8.5 min was the longest of the
  three in §15), and a nightly that computes matches has a median of at most 2.3 ms per frame (the 1.83 ms of 2026-12-22
  and 25 %). When one of these figures is not met, the session reports it, and the owner chooses the next step.

## 17. Author's calls that the review should test

1. Every v2 entry point runs one start function, in a real process only (§4.4).
2. The strict file format, the unknown-name error, and the error for an explicitly named missing file (§4.1).
3. The equal-value rule with the fix in its text, and the wrapper that passes on no name it loaded from the file
   (§4.2, §4.4, §4.5).
4. The failure record beside the skip record, folded by the next run, with bounded listings and no storage bound
   (§6.2).
5. Printed privileged commands, side files included, for installs only; no `sudo` for a restart or a deploy (§7, §8).
   On macOS (O19) a root helper that one sudoers line allows replaces the printed commands, and an install whose
   files are current runs no root step.
6. `service` for all three OS backends, with the wrapper's restart on every backend and the OS manager as the backstop
   (§8).
7. Release folders with a `current` link, children started from the resolved release, and the switch under the lease
   with the web process held (§5, §12.2, §12.3).
8. `doctor` does not roll back by itself after a failed deploy check (§12.3).
9. The default credentials path ignores `LAKEHOUSE_CONFIG_DIR`; a task names the absolute path when the install has a
   file (§4.1, §7).
10. The out-of-process wrapper `lakehouse.mask` with `--log`, `--keep-alive` and `--hold-file`, instead of an
    in-process pump (§5).
11. The retired-key list and `config prune` for V2-3, with "any order is safe" for rollback (§13.3).
12. The HF deploy with its own token, the typed confirmation, the suspended schedule around the job-image upload, and
    the rollback to `previous` (§12.5).
13. Each test sees only the secrets that it declares: the default tier none; an opt-in test fails, and does not skip,
    without a required secret (§13.1).
14. The deploy form of the lease: no skip record when refused, a generation of kind `deploy`, the anchor and the marker
    kept (§12.6).
15. The wrapper imports everything at its start, so its own code never changes release (§5).
16. The `v2` version rises to 0.3.0 (new commands).
17. O20: the reason is read from `ops_errors` and not written into the history row, the text of a failed dbt node is
    stored, and the Runs page shows only the kind (§6.4); the retry sits in the compute loop, the step call, `attach`
    and the dbt step, not under every read, and an `interrupted_open` warning gives `warn` in `doctor` (§6.5);
    `outdated` compares with the step's newest run, not with the installed code (§11); Task Scheduler's priority stays
    (§7).

## 18. Definition of done

Every goal G1 to G11 holds with evidence: the tests of §16 green, `doctor` clean on the Mac, the acceptance of §14.2
seen and recorded, the documents of §13 written, and the owner's decisions of §15 recorded here.

## 19. Dispositions of the findings

### 19.1 Round 1

Reports: `D:\Development\_reviews\2026-12-01-v2-local-install-spec-A.md` (REQUEST CHANGES: 1 BLOCKING, 6 SHOULD FIX,
10 CONSIDER) and `...-spec-B.md` (APPROVE WITH CHANGES: 6 SHOULD FIX, 7 CONSIDER). The author checked the evidence of
each finding in the code before the answer. A and B disagree on nothing of substance. They rate V2-3 differently
(A BLOCKING, B SHOULD FIX); both ask the owner, and the owner decided it (O5). Both round-2 reports confirm every
round-1 finding resolved.

| Finding | Answer |
|---|---|
| A-01 / B LI-B04 — V2-3 deferred without an owner tag | Owner decision O5: V2-3 joins the cycle (§13.3), with the retired-key load, `config prune` and the rollback order. V2-1 and V2-2 carry their earlier owner tags (§2). |
| A-02 / B LI-B03 — the existing secrets template and the owner's workstation file | One secrets file per machine, one template: `credentials.example` replaces `lakehouse.env.example`; `HF_LAKE_TEST` joins the registry; the job id goes to the hosts file; `deploy.md:163` and `check_hf_token.py` change; owner step 14.1-2 (§4.1, §4.3, §4.4, §13.2). |
| A-03 / B LI-B01 — the test suite and the default credentials path | The start function runs in a real process only; the default tier is sealed; named tests (§4.4, §13.1; refined in round 3 for the opt-in tiers). |
| A-04 / B LI-B02 — the lease window of the deploy | The switch runs under the lake's lease with the web process held; a live run stops the deploy at the switch; a run that starts meanwhile is skipped with a record (§12.3; refined in round 3). |
| A-05 — the level of the task log and its masking | Round 2 chose an in-process pump; round 3 replaces it with the out-of-process wrapper (§5, §19.2 A-08). |
| A-06 — no restart proof for G4 | A kill-and-restart test per backend; `PT0S` on Windows; `KeepAlive` `{SuccessfulExit = false}`; round 3 adds the wrapper's own restart on every backend (§8, §16). |
| A-07 / B C28 — the 12 places of the address | All 12 listed; `deploy.md` and the test change; the dated plans stay; history out of scope; `deploy` names the fix when the hosts entry is missing (§3.5, §12.1, §13.4). |
| B LI-B05 — the service's task log has no bound | Rotation on each write, in the wrapper (§5). |
| B LI-B06 / A C-05 — a changed secret and the Run button | The Run button's wrapper gets no registry names from the web process; the behaviour per process kind; `doctor` check 15; the error names the fix (§4.2, §4.5, §6.3). |
| A C-01 — the `.cron` side file | In the printed commands, the drift check and the O4 wording (§7, §15). |
| A C-02 — the rollback contract | Stated, with the rollback floor (§12.2). |
| A C-03 — "whole tree" and the tree hash | `git archive <commit> -- v2`; the release is named by `<commit>:v2` (§12.2, §12.3). |
| A C-04 — an explicitly named missing file | An error (§4.1); a task names the file only when the install has one (§7, round 3). |
| A C-06 — the log folder | `<install root>/logs/` on `Development`; a missing volume is covered by the exit code and `doctor` check 3 (§5). |
| A C-07 / B C27 — `deploy.md` prefers the keychain | Replaced by the owner's decision; ADR-021 records why (§13.2). |
| A C-08 — the pining fallback | §3.3 says the run falls back to the public token (`pining.py:150`). |
| A C-09 — no HF test for the failure record | Named in the `hf_job` tier (§16). |
| A C-10 — the source of the §4.4 quote | The header says that `[owner]` quotes in §4 to §12 come from the approved outline. |
| B C22 — `lakehouse.schedule.windows` | Named as an entry point (§4.4). |
| B C23 — the `install` marker in CI | The CI expression excludes it (§13.1). |
| B C24 — the preflight writes to the real task log | The preflight child runs without the wrapper, so its output returns to `doctor` (§10.4). |
| B C25 — the cause of the recompute | §14.3 names the code digest too. |
| B C26 — unbounded failure records | No storage bound, bounded listings with counts, `doctor` check 12 (§6.2). |
| Both, "could not verify": `HOME` of a system daemon | A task names the absolute credentials path when the install has a file (§7). |

### 19.2 Round 2

Reports: `D:\Development\_reviews\2026-12-01-v2-local-install-spec-r2-A.md` (REQUEST CHANGES: 5 new SHOULD FIX, no
BLOCKING) and `...-spec-r2-B.md` (APPROVE WITH CHANGES: 1 new SHOULD FIX, 5 CONSIDER). The author checked each new
claim: `deploy.md:110,195,202-211,240-245`, `runs/dbt.py:136-143`, the opt-in tests' token reads. A and B overlap on
the opt-in tiers (A-09 = LI-B07), on the wrapper's failure behaviour (A-08, B C31) and on the deploy lease's
identity (A C-12 = B C33). They disagree on nothing.

| Finding | Answer |
|---|---|
| A-08 / B C31 — the in-process pump: GIL deadlock, no drain at exit, no failure behaviour | Replaced by the out-of-process wrapper `lakehouse.mask` with `--log`: no shared GIL, a full drain after the child exits, the child's pre-start errors kept, a log write error never blocks the child (§5). |
| A-09 / B LI-B07 — the sealed suite starves the opt-in tiers | The seal applies to the default tier only; the opt-in tiers load the operator's credentials file once or use the platform's secrets; a required secret that is missing fails the test, never skips; named test (§13.1). |
| A-10 — an always-named credentials path breaks a no-secret laptop | A task names the path only when the install has a credentials file; a file added later makes the task `stale` (§7). |
| A-11 — a system-mode service cannot be stopped and started without root | The hold file: the wrapper stops the web process and re-executes from `current` when the file is gone; `service restart` and the deploy need no `sudo`; proved on the Mac (§8, §12.3, §14.2). |
| A-12 — the HF deploy credential, the part-tree window, the rollback revision | A new registry secret `LAKEHOUSE_HF_DEPLOY_TOKEN`, passed as `token=` and confined; `hf-job` suspends the schedule around the upload, accepts only "no lake root configured", records the restore point; rollback to `BUILD.json`'s `previous` (§4.3, §12.5). |
| A C-11 — dbt is in-process | §3.5 and §5 say so. |
| A C-12 / B C33 — the deploy lease's identity | Holder `deploy@<host>`, the run's heartbeat; `status` and `doctor` check 10 show it; not a run, so not in the run list; a dead deploy's lease expires by the normal rule; `doctor` check 17 names a hold file left behind (§10.2, §11, §12.3). |
| A C-13 — the registry, not the guard, is the complete list | §4.3 says so. |
| A, outside the round — no rollback after the first deploy | The rollback floor; the round trip runs on a throwaway install root; the real Mac's round trip waits for the next release (§12.2, §14.2). |
| B C29 — a run that starts just before the switch | The wrapper starts every child from the resolved release, so no process changes release (§5, §12.3). |
| B C30 — a refused switch leaves the service down | The deploy removes the hold file, so the web process starts again on the old release (§12.3). |
| B C32 — the supervisor and the equal-value rule | The wrapper passes on no name that it loaded from the file (§4.4); the separate Windows supervisor is gone, because the wrapper restarts the web process on every backend (§8). |

### 19.3 Round 3

Reports: `D:\Development\_reviews\2026-12-01-v2-local-install-spec-r3-A.md` (APPROVE: A-08 to A-12 resolved, 6 optional
CONSIDER) and `...-spec-r3-B.md` (APPROVE WITH CHANGES: LI-B07 resolved, 1 new SHOULD FIX, 1 CONSIDER). The author
checked LI-B08 against `storage/lease.py:96-110,405-458` and the anchor rules (`storage/lease.py:17-31,264`). A and B
disagree on nothing. The author applied every CONSIDER, because each one makes a stated rule exact.

| Finding | Answer |
|---|---|
| B LI-B08 — the deploy through `Lease.acquire` shows as a run | The deploy form of the lease: a run id `deploy-<UTC time>-<random>`, the generation's `kind: "deploy"`, no skip record when refused, the anchor and the marker kept; `status` and `doctor` show it as a deploy; a run refused during a deploy names it; tests named (§12.6, §16). |
| B C34 — the wrapper itself runs through `current` | The wrapper imports everything at its start; a guard and a runtime test (§5). |
| A C-14 — the Windows hold release depends on the Task Scheduler restart | Named in the stop-and-ask clause of §8. |
| A C-15 — a credentials error of the wrapper lands in the native file | The wrapper opens its log first (§5). |
| A C-16 — no timeout for the hold acknowledgement; no service running | A timeout that removes the hold file and stops; no hold when no service runs (§8, §12.3). |
| A C-17 — the first HF deploy has no `previous` | The HF rollback floor (§12.5). |
| A C-18 — the opt-in fixture exposes the whole file | Each test gets only the secrets that it declares; the file goes into a private map, not the environment; named test (§13.1). |
| A C-19 — does the wrapper re-read the file at an automatic restart | Yes: before each start of the web process (§8). |

### 19.4 Round 4

Reports: `D:\Development\_reviews\2026-12-01-v2-local-install-spec-r4-A.md` (APPROVE, 3 optional CONSIDER) and
`...-spec-r4-B.md` (APPROVE, one note). The author applied all four; none changes the design.

| Finding | Answer |
|---|---|
| B's note — the deploy's run id is valid only without a colon | The form of `new_run_id`, with an example (§12.6). |
| A C-20 — the callers of `unended_run_states` | §12.6 names them: progress objects and open card rows. |
| A C-21 — §4.4 and §5 give two orders | §4.4 gives the wrapper's extra step (open the log) between the first two. |
| A C-22 — the runtime test covers only `lakehouse` modules | It covers every module from the release's virtual environment (§5). |
