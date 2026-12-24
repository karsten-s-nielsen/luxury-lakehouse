# ADR-021: Local install operations

## Status

Accepted (2026-12-01). The local-install spec `docs/specs/2026-12-01-v2-local-install-first-class-design.md` and its
plan `docs/plans/2026-12-01-v2-local-install-plan.md`, both A/B-reviewed and owner-approved (owner decisions O1-O5).
Amended 2026-12-02 by owner decisions O6 and O8: on Windows the wrapper restarts the web process in place after a
hold, a watchdog trigger starts a dead wrapper again, and no task opens a console window (decision 3). Amended
2026-12-02 by owner decision O9: `relocate` keeps the install manifest in step (decision 5). Amended 2026-12-03 by owner
decisions O10 to O12: the Windows check of the credentials file reads SIDs (owner and access list), and root steps
install a staged file only from a checked copy (decision 1). Amended 2026-12-03 by owner decision O13: the credentials
file is checked and read through one open of it (decision 1), and `init` finds its tools only in the absolute folders
of its PATH (decision 5). Amended 2026-12-03 by owner decision O14: the HF deploy's stage refuses a member name that a
Windows write reads as another path (decision 9). Amended 2026-12-04 by owner decision O15: on macOS, launchd's native
capture lives in the run-as account's `~/Library/Logs/lakehouse/` on the internal disk, because macOS does not let
launchd create it on the external `Development` disk (decision 3). Amended 2026-12-05 by owner decisions O16 and O17:
every Python command of a task, the web service and their children runs with `-P`, each OS manager starts them in the
install root, and dbt runs without its anonymous usage tracking (decision 3). Amended 2026-12-14 by owner decision
O18: on macOS each reload of a job waits until launchd has removed the old one before `bootstrap` (decision 3).
Amended 2026-12-18 by owner decision O19: on macOS a root-owned helper, which one sudoers line allows without a
password, checks and loads each LaunchDaemon, so no root step needs the owner at the Mac; an install whose files are
current runs no root step (decision 1). Amended 2026-12-22 by owner decision O20: the nightly runs at normal priority on
macOS, an interrupted file open is tried again, `status` shows the matches that wait for a new result, and every failed
run shows its reason (decisions 3, 4 and 8).

## Context

- The Mac Mini install computed all its matches, but it never ran unattended: the scheduled run failed at once on a
  missing key, with no reason recorded, and the web app ran as a background shell job (`nohup`) that nothing started
  again after a crash or a reboot.
- What an install needed lived in session memory and in the operator's head: the layout, the address, the order of the
  commands, the traps (CRLF in an archive, a venv that `uv run` re-syncs, the open-file limit). A new session or a new
  person had to rediscover them.
- The owner's goal: the local install is a first-class citizen like the HF install, and anybody who clones the repo
  can install, deploy and check it without guessing. The owner's threat model: one user, local access only.

## Decision

1. **The credentials file.** Each machine has one owner-written file, `lakehouse/credentials.env` in the user config
   folder (mode `0600`; on Windows only the owner may read it), with one `NAME=value` line per secret. A secret name
   must be in `credentials.SECRET_REGISTRY`, the one list that the loader, the masker and the task-definition guard
   read. A task definition, the install manifest, a log, a page and `doctor` output never hold a secret value. On
   Windows the check reads the file's owner and access list from its security descriptor as SIDs, with the user's SID
   from the process token, so it holds on any display language and runs no tool (owner decisions O10 to O12). The
   checks and the read go through one open of the file, which never follows a link at its path, so a file put in its
   place after a look at it is never read (owner decision O13).
   - **Root steps from a checked copy (O12):** a system-mode install prints the root steps; each copies a staged file
     into a file that only root can read or write, checks its SHA-256 against the rendered bytes, only then installs
     it, and always removes the copy. So the operator's account, which wrote the staged file, cannot change what root
     installs, nor read a file through a failed step.
   - **Why a reload waits for launchd (O18):** `launchctl bootout <domain>/<label>` returns before launchd has removed
     the job, and a
     `bootstrap` before the removal fails with "Bootstrap failed: 5: Input/output error" (launchd: "37: Operation
     already in progress"), as at the Mac's re-stage of 2026-12-14. The root steps and the user-mode installs wait until
     `launchctl print` no longer finds the job, for at most its `ExitTimeOut` plus 15 seconds; after that `bootstrap`
     runs and fails with launchd's own error, so no install waits without end.
   - **A root helper on macOS, not printed steps (O19):** the printed steps needed the owner at the Mac for each
     install, and printed them even when nothing had changed. Now an install whose files are current runs no root step,
     and any other macOS root step is `sudo -n /Library/PrivilegedHelperTools/lakehouse-launchd`, which one sudoers line
     allows for the run-as account without a password and without `SETENV`. The helper is a root-owned `sh` script. It
     reads the plist from its standard input into a root-only folder, parses it (`plutil` to JSON, a JavaScript check
     through `osascript`), checks every key and value against what the renderers write (`UserName` present and equal to
     the calling account, no key such as `Sockets` or `KeepAlive.PathState`, log paths in the account's
     `Logs/lakehouse`), and writes a new plist from the checked values only, so a duplicate key cannot give launchd
     another value. Then, ignoring `HUP`, `INT` and `TERM`, it boots the old job out, waits (O18), and installs and
     loads the new plist only when launchd no longer holds the job; when the wait ends with the job still held, it
     changes nothing and exits `75`. So a stopped or timed-out helper never leaves a new file under an old job. With the
     premise that launchd opens the log files as the job's user (evidence on the Mac, proved by a symlink test on the CI
     runner), the sudoers line gives the account one power it lacks: its own job starts at boot without a login. No
     variable of the caller changes a check or reaches a tool: sudo keeps no `env_keep` variable (`!env_keep`,
     `NOSETENV`) and passes the helper's shell only its `env_check` list (such as `LANG` and `LC_*`), the helper sets
     `LC_ALL=C` first and matches only explicit character lists, and it runs each tool under `env -i` with a run folder
     that only root can read. The owner sets the helper up once from the workstation (`lakehouse deploy <host>
     --root-setup`, then the Mac password); the workstation checks the release's setup script by its digest at the
     workstation's own commit, so a changed release file stops the setup. That check does not cover the account's login
     shell, through which `ssh -t` runs the command (`~/.zshenv`): like the account's password, it stays in the
     admin-account residual. `doctor` check 18 fails when the helper or the line is missing, changed, writable by
     another account, or allows `SETENV` or kept variables. Rejected: a root daemon that watches a staged folder
     (asynchronous, and a root job that reads the `Development` disk may meet the macOS privacy rules of O15 and O16),
     and LaunchAgents (they need a login, and an automatic login is off with FileVault). systemd and Windows keep the
     printed steps.
   - **Why a file, and not the macOS keychain, systemd `LoadCredential=` or Windows Credential Manager:** one mechanism
     on three OSes; no dependence on a login session, which a system-mode task does not have; and the owner's threat
     model (one user, local access only) does not need more. The residual S1-IMPL-18 stays accepted and documented:
     the encryption key is in plaintext in that file, on the same host as the ciphertext. The file stays off the
     lake's volume where another volume exists, and `doctor` warns when it is on it.
2. **The start function.** Every entry point (the CLI, the web app, the wrapper) starts with the same function: it
   raises the open-file limit, loads the credentials file into the process environment (a name that the environment
   already holds with another value is an error, not a silent choice), and installs secret masking. The in-process
   CLI of the tests never loads a credentials file.
3. **The process wrapper `python -m lakehouse.mask`.** Every scheduled run, every Run-button run and the web service
   start under the wrapper. It loads the credentials file before the child starts and drops the loaded names from the
   child's environment (the child's own start function loads them again, so an edit of the file never meets a stale
   value). It writes the child's output, masked, into a rotating log; with `--keep-alive` it restarts the web process
   with a backoff; with `--hold-file` it stops the web process while a deploy or a restart holds it. When the hold
   ends, the wrapper re-executes from `current` on macOS and Linux; on Windows the same wrapper starts the web process
   again from `current`. It starts each child from the resolved release folder, so a deploy never changes the code of
   a running process.
   - **Why a wrapper, and not an in-process pump:** the wrapper outlives a child that crashes, and its log and its
     masking catch everything that the child writes, a native crash and an import error included. An in-process pump
     dies with the process that it guards, at the moment that the log matters most.
   - **Why the Windows wrapper does not end after a hold (O6):** Task Scheduler does not start a task again that ended
     itself (the OS test showed status `Ready`, last result 75, no next run), and `os.execv` on Windows starts a new
     process, which Task Scheduler does not track. So the Windows wrapper keeps the code of its start until its next
     start: the log-on or the boot, or `lakehouse service install`, which ends a running wrapper, waits until the task
     no longer runs, and runs it again. The retention keeps the release that the wrapper runs from (its executable).
   - **Why a watchdog trigger on Windows (O8):** Task Scheduler's restart settings do not start the task again when the
     wrapper dies (the OS test: status `Ready`, last result 1, no next run). A trigger that starts the task every
     minute, with `IgnoreNew`, starts a dead wrapper within about a minute and does nothing while it runs. So the
     lasting stop on Windows is `lakehouse service uninstall`, not `schtasks /End`. The tasks run the wrapper with
     `pythonw.exe`, and the wrapper gives its child a console without a window, so no console window opens and takes
     the focus (the owner's condition).
   - **Why launchd's native capture is on the internal disk (O15):** the wrapper's own failure before its log opens
     goes to launchd's `StandardOutPath`. On the Mac the install is on the external `Development` disk, and macOS does
     not let launchd's spawn helper create a file there (`System Policy: xpcproxy deny(1) file-write-create`), so
     launchd never started the job and reported exit 78 (`EX_CONFIG`). The file is now
     `~/Library/Logs/lakehouse/<label>.native.log` of the run-as account, which the install makes as that account,
     never as root. A capture by the wrapper alone was rejected: it loses a failure before the wrapper starts.
   - **Why `-P` and the install root as the working folder (O16):** launchd starts a job in `/` and Task Scheduler in
     `C:\Windows\System32`, and `python -m` puts that folder first on `sys.path`. dbt's plugin scan
     (`pkgutil.iter_modules()`) then listed each folder in `/`; `/home` is an autofs mount, so macOS held the first
     system-mode nightly on a privacy dialog for network volumes that nobody answered. `-P` keeps the working folder
     off `sys.path` (it also closes the import of a module planted there), and the OS managers' own working-folder
     settings put each task and the service in the install root, which the operator owns. cron has no such setting;
     `-P` covers it. Both are visible in the rendered definitions, so `doctor`'s drift check reports an older one. The
     deploy's own commands on the install, which run over SSH in the home folder, use `-P` too.
   - **Why dbt runs without usage tracking (O17):** dbt-core sends anonymous events about each invocation to dbt Labs
     unless told not to. A private, encrypted lake sends none; every invocation passes
     `--no-send-anonymous-usage-stats`, on every install, HF Jobs included.
   - **Normal priority on macOS (O20):** launchd's `ProcessType` `Background` gave the nightly scheduling priority 4.
     The schedule has `Standard`, as the web service has, which gives priority 20. Measured on the Mac on 2026-12-22
     with the same frames: 8.25 ms per frame with `Background`, 1.76 with `Standard` and 1.76 over SSH. Rejected: more
     than one match at a time, which changes the memory rule of one heavy match, and a longer compute budget, which
     hides the slow run. Windows keeps Task Scheduler's default, because its only install is a workstation that a person
     uses.
4. **The failure record.** A run that fails before its history row writes `runs/failed/<run id>.json` with the error
   type and the masked message; the next run folds it into the history (ADR-012 amendment 2026-12-01). A failed run is
   never silent again. A run that ends `failed` after its history row has its reason in `ops_errors`, and the reader of
   the history gives it (O20). An `open()` that the operating system interrupted (`EINTR`, which DuckDB does not repeat)
   is tried at most three times in the compute and in the `ATTACH` of the working copy, and a dbt build that failed only
   on it runs once more. After its last try, a match, a step or a dbt build that such an open made wait leaves one
   warning, and `doctor` gives their count; a repeated `ATTACH` leaves only a log line (O20).
   Rejected: the `retries` option of dbt-duckdb, which repeats every `IOException`, a missing file too, and only inside
   dbt.
5. **The install manifest.** `install.json`, beside `bootstrap.json`, says what the install should be: its kind, roots,
   mode and run-as account, its non-secret environment, its credentials file, its log folder, port and LAN origins,
   its tools by absolute path (`uv`, `git`), its installed task and service (backend, label, digest), and its deployed
   build. `init` writes it; `schedule install`, `service install` and `deploy` update it; a guard refuses a secret name
   in it. `doctor` checks the install against it. `init` finds `uv` and `git` only in the absolute folders of its PATH,
   never in the current folder, and names them in its JSON line (owner decision O13).
   - **Why `relocate` writes the manifest (O9):** every task of the install takes its roots from the manifest, so a
     moved lake whose manifest kept the old roots ran its tasks, `doctor` and `deploy` against the old folder. When
     the manifest names the old roots, `relocate` writes the new ones into it, as it does into the bootstrap file, and
     names the commands that render the installed task files again.
6. **Release folders, the hold file and the switch under the lease.** A deploy unpacks the `v2` tree of a commit into
   `releases/<v2 tree hash>/`, checks each file against its blob hash, builds its virtual environment, and writes the
   build stamp `BUILD.json` last. The switch holds the web service (the hold file), takes the lake's lease in its
   deploy form (a live run stops the deploy; a run that starts during the switch is skipped), switches the `current`
   link, then releases both. The lake, the config, the logs and the credentials file are outside `releases/`.
7. **The rollback contract and floor.** A rollback changes code only. A release may add a config key, a table, a
   column or a record kind that an older release ignores; it may not require one that an older release refuses, unless
   its tree says so in `deploy/rollback-note.txt`, and then `--rollback` stops with that reason. The first stamped
   release is the rollback floor: `--rollback` never goes below it. On HF, each Space's `BUILD.json` names the build
   that it replaced, and the first deploy with the command is the HF rollback floor.
8. **The command line, and not an MCP server.** `lakehouse doctor` (17 local checks, 6 HF checks), `lakehouse status`,
   `lakehouse run --preflight` and `lakehouse deploy` are the interface for a person and for a session alike. Each
   check names what it proves and the exact fix. `status` counts a match as done only when its newest result comes from
   the code and the libraries of the step's newest run; the others are `outdated` and wait for a next run (O20). A
   command line works over SSH, in CI and in a terminal with nothing more to install or to secure; an MCP server would
   be a second, long-running process with its own credentials and its own way to fail, and a person could not use it
   without an agent.
9. **The HF code deploy and its token (owner decision O1).** From a workstation, `lakehouse deploy hf-space --confirm
   <id>` and `lakehouse deploy hf-job --confirm <id>` upload a Space's stage of the `v2` tree, wait for its build, and
   run `doctor --hf`. `hf-job` records the lake's catalog version as a restore point and suspends the scheduled job
   while its image builds. The stage takes only member names of a fixed character set (no backslash, colon, space or
   trailing dot, and no Windows device name such as `NUL`) and checks that each write stays inside it, so a crafted
   tree cannot write outside the stage on a Windows workstation (owner decision O14; review R19-C01). The credential is `LAKEHOUSE_HF_DEPLOY_TOKEN`, a registry secret in the workstation's
   credentials file with Write on the two Space repos. Only `deploy/hf.py` reads it, and it passes it as `token=` to
   each Space call; a guard test fails when another module reads it.
   - **Why a token of its own, confined to one reader:** a deploy needs Write on the Space repos, and no other code
     path does. One reader keeps that write power away from the lake path and the pages, as ADR-014 does for the
     job-control token. Neither an `HF_TOKEN` in the environment nor the cached login takes part in a Space upload.
     The other steps of a deploy keep their own tokens: the restore point and `doctor --hf` read the lake with
     `HF_TOKEN`, and the suspend and the resume of the scheduled job use the jobs seam of ADR-014, which takes
     `LAKEHOUSE_HF_JOBS_TOKEN`, else `HF_TOKEN`, else huggingface_hub's own login.

## Consequences

- An install is reproducible from the repo: `deploy.md` gives the command path, `troubleshooting.md` gives the fix of
  each check, and the hosts file (which git ignores) holds the addresses and ids. No fact that an install needs lives
  only in session memory.
- A deploy is a step that can be checked and reversed: a damaged copy, a run in progress, a failed `doctor` and a
  rollback below the floor each stop it with the reason.
- The suite is sealed from the operator's secrets: a test sees only the secrets that it declares, and a missing
  required secret fails the test instead of skipping it.
- The plaintext key in the credentials file remains the accepted residual S1-IMPL-18.
