# v2 Ops deploy and refresh runbook

This runbook is the canonical procedure to install, deploy and check v2 on each target without losing lake data.
It is the one source: a session operates and checks an install through `lakehouse doctor`, `lakehouse status` and
`lakehouse deploy`, never by hand, and reads the host details from the hosts file ("The hosts file" below).

## Targets (design G11)

1. **Laptop / local** — a developer or operator machine.
2. **Mac Mini staging** — the always-on staging install on the external Development SSD.
3. **Hugging Face Space** — the public Ops Space `karstenskyt/ops`.

## Invariant: data lives outside the code tree

A code refresh must never touch the lake. This holds on every target because the lake and its config live
outside the code:

- **Local and Mac:** the lake root, the restricted root, the config folder (`bootstrap.json`, `install.json`), the
  logs and the credentials file are outside `releases/`, so no deploy touches them. The config resolves from
  `LAKEHOUSE_CONFIG_DIR`, the OS config folder, or the `--lake` flag / `LAKEHOUSE_LAKE_ROOT` variable.
- **HF:** the lake is two private HF Storage Buckets named by Space variables; it is never in the image.

So refreshing the code by copy, by `git pull`, or by `upload_folder` leaves the data intact, and it does not
matter how the files arrived.

## Local install: the command path

Every local install (a laptop, the Mac Mini, a Linux host) uses the same commands. Each step names the `doctor` check
that proves it; `docs/ops/troubleshooting.md` gives the fix of each check. A step marked **(owner)** is one that only
the owner can do: it holds a secret or needs `sudo`. A session never writes, reads or prints a secret value.

### A fresh clone (laptop, public modules, no secrets)

`v2/README.md`, "Install from a fresh clone", gives the short path: `uv sync --locked`, `lakehouse init`,
`lakehouse account create`, the web app, then `lakehouse doctor`.

### An install that runs unattended

1. **(owner) The credentials file.** Write `lakehouse/credentials.env` in the user config folder of the account that
   runs the install (Windows `%APPDATA%`, macOS `~/Library/Application Support`, Linux `$XDG_CONFIG_HOME` or
   `~/.config`), in the form of `deploy/credentials.example`: one `NAME=value` line per secret, mode `0600` (on Windows
   only the owner may read it). Keep it off the lake's volume where another volume exists ("Encryption key at rest"
   below). Proves: `secrets.file`.
2. **The install manifest.** `uv run lakehouse init --lake <lake root> --install-root <install root> --mode
   <system|user> [--run-as <user>] --tool uv=<absolute path> --tool git=<absolute path> [--env NAME=VALUE]
   [--port 7860] [--origin http://<host>:7860]` writes `bootstrap.json` and `install.json` in the config folder and
   records the credentials file. Without `--tool`, it takes `uv` and `git` from the absolute folders of its PATH, never
   from the current folder; its JSON line names the tool paths that it recorded (owner decision O13). On an existing
   lake with the same roots it writes the manifest only. The manifest holds
   no secret; a guard refuses a secret name in it. Proves: `lake.roots`, `lake.catalog`.
3. **The first release.** From a workstation: `uv run lakehouse deploy <host>` ("Deploy a release" below). Proves:
   `install.code`, `install.venv`.
4. **The schedule.** `lakehouse schedule install` on the install. On macOS in system mode no root step needs the
   owner (owner decision O19): the command applies the LaunchDaemon through the root helper ("The root helper
   (macOS)" below). When the installed plist is the rendered one and launchd holds the job, its JSON line says
   `"root": "current"` and nothing changes. Else the helper installs and loads it (`"root": "applied"`). A helper
   that is not set up gives `"root": "stale"`, exit 1 and the setup command in `"setup"`. Before the helper call, the
   command makes the folder of launchd's native log, `~/Library/Logs/lakehouse/` of the run-as account, on the
   internal disk: launchd cannot create that log on an external disk such as the Mac's `Development`, and it then
   never starts the task (owner decision O15). On Linux and Windows in system mode the command stages the task file
   under `<install root>/staged` and prints the `sudo` commands; **(owner)** run them. Each command copies a staged
   file into a new file that only root can read or write, checks its SHA-256 against the rendered file, and only then
   installs it, so a staged file that changed after the render never reaches its place, and the copy is always
   removed (owner decision O12). Run them in a shell on the install machine: from a workstation, log in with `ssh
   <user>@<host>` and paste them at its prompt. A one-line `ssh <host> '<commands>'` from Windows PowerShell 5.1
   loses the commands' inner double quotes, and cmd splits it at `&&`. On Windows the commands are for an elevated
   PowerShell. On macOS the schedule's job has launchd's `ProcessType` `Standard`, as the web service has (owner
   decision O20): with `Background` macOS gave a run scheduling priority 4, and its compute took 4.7 times as long.
   Proves: `schedule.task`, `schedule.preflight`.
5. **The web service.** `lakehouse service install`: on macOS in system mode through the root helper, as in step 4;
   on Linux and Windows in system mode the same **(owner)** step. Proves: `service.web`,
   `service.hold`, `service.secrets_age`. On Windows a watchdog trigger starts the task every minute and does nothing
   while the wrapper runs, so a dead wrapper runs again within about a minute (Task Scheduler's restart settings do
   not do it). So `schtasks /End` is not a lasting stop there: the lasting stop is `lakehouse service uninstall`. No
   Windows task opens a console window: the wrapper runs under `pythonw.exe`, and its child has a console without a
   window.
6. **(owner) The operator account.** `lakehouse account create <name>` prompts for the password. Proves:
   `account.operator`.
7. **The check.** `lakehouse doctor` runs the 19 local checks (`--json` gives one object per check; exit 1 when one
   fails). `lakehouse status` shows the last runs with their reasons, the compute completeness per step and provider,
   the lease, the next scheduled run and the deployed build. `lakehouse run --preflight` checks every step of a run up
   to the lease and writes nothing.
   - **The reason of a failed run** is the reason of its history row, else its first error as `<kind>: <message>`,
     with `(and <n> more)` when the run has more errors (owner decision O20). `status` gives it for each run, and
     `doctor` check `runs.last` for the last scheduled and the last button run. Both show the stored text, with the
     match key and the file path, on the machine that holds the lake. The Runs page shows the kind of the error in
     words and no text of it.
   - **The completeness** counts each match of a provider once for a compute step: `done`, `outdated`, `failed`,
     `deferred` or `not computed`. An `outdated` match has a good result from other code, other library versions or
     another backend than the step's newest run, so the next run computes it again. After a deploy the count shows
     from the first finished run of the new release, and new or changed input data shows when a run finds it.

After a change of the credentials file, run `lakehouse service restart`: the web process reads the file when it
starts (`doctor` check `service.secrets_age` warns until then). The scheduled run reads it at each start.

### The hosts file

`lakehouse/hosts.toml` in the workstation's user config folder names each install, in the form of
`deploy/hosts.example.toml`: `[local.<name>]` holds the SSH target (`local` for this machine), the install root, the
install's config folder and the LAN origin; `[hf]` holds the two Space ids, the bucket names and the scheduled job id.
Git ignores the real file; it holds addresses and ids, never a secret. `deploy` with no hosts file, or with a host that
the file lacks, stops and names the example and the key to add.

### Deploy a release

`uv run lakehouse deploy <host> [--commit <commit or tree>]`, from a clone on a workstation:

1. `git archive <rev> -- v2`, the pathspec form, so the root `.gitattributes` gives LF files (the subtree form
   `<rev>:v2` skips it, and this clone's `core.autocrlf=true` would send CRLF).
2. On the install: the archive unpacks into `releases/<v2 tree hash>/`, and every file is checked against its blob hash
   with the manifest's `git` (`hash-object --no-filters`); a mismatch stops the deploy.
3. `uv sync --locked` in the release with the manifest's `uv` and environment, then the build stamp `BUILD.json`,
   written last. A release folder without its stamp is a deploy that stopped; the next deploy builds it again.
4. The switch, by the new release's CLI: the service's hold file (its wrapper stops the web process), the lake's lease
   in its deploy form (a run that holds the lease stops the deploy, and the web process starts again on the old
   release), the `current` link, then the lease and the hold end. On macOS and Linux the wrapper re-executes from
   `current`; on Windows the same wrapper starts the web process again from `current`, and the wrapper's own code
   changes at its next start (`lakehouse service install` ends a running wrapper and runs the task again). A
   scheduled run that starts during the switch is skipped with "a deploy held the lease".
5. `doctor` on the install. When a check fails, the deploy says so and names `--rollback`; it never rolls back by
   itself.

`--rollback` switches back to the build that the current release replaced (`previous` in its stamp). The first
release of this cycle is the rollback floor: `--rollback` stops there and says so. A release that a rollback must not
cross says why in `deploy/rollback-note.txt` of its tree, and `--rollback` stops with that reason. `--reactivate` runs
the switch again for the release that `current` names. The deploy keeps the newest three releases, the one it switched
from, and every release that a live process runs from (a path in it on the process's command line, or the process's
executable in it). No install-side step relies on the SSH session's PATH: each
tool runs by the absolute path of the manifest.

A release that changes a task or service definition (0.3.2: `-P` on each Python command and the install root as the
working folder, owner decision O16; 0.4.1: `ProcessType` `Standard` in the schedule's job on macOS, owner decision
O20, which changes the schedule only) leaves the installed definitions `stale` until they are installed again:
`doctor` fails `schedule.task` and `service.web` with the commands. Run `lakehouse schedule install` and
`lakehouse service install` on the install. On macOS in system mode the root helper applies them. On Linux and
Windows in system mode **(owner)** run the printed `sudo` commands (step 4 and step 5 of "An install that runs
unattended": log in with `ssh`, then paste them at the prompt).

### The root helper (macOS)

On macOS in system mode, a root helper installs, loads and removes the install's LaunchDaemons, so no root step needs
the owner at the Mac (owner decision O19; spec §7; ADR-021).

- **The one-time setup (owner).** Deploy the commit first. Then, on the workstation, from `v2/`: `uv run lakehouse
  deploy <host> --root-setup [--commit <commit>]` (default `HEAD`). Its first JSON line names the commit and the
  SHA-256 of `deploy/macos/root-helper-setup.sh` at that commit, read from the workstation's git; it never reads the
  host's `BUILD.json`. It then runs `ssh -t <host> sudo /bin/sh -c '...'`: type the Mac's password at the `sudo`
  prompt, and nothing else. On the host, that command copies the release's setup script into a root-only folder,
  checks the copy against the SHA-256, runs it and removes the folder. A release that holds another script stops the
  setup, and the message names the commit to deploy first. The last JSON line gives `"root_setup"` (the exit code).
- **What the setup does.** It installs `/Library/PrivilegedHelperTools/lakehouse-launchd` (`root:wheel`, `0755`)
  after it checks the helper against the digest written in the script. It writes `/etc/sudoers.d/lakehouse-launchd`
  and checks it with `visudo`. It makes `/private/var/db/lakehouse-launchd` (`root:wheel`, `0700`), the parent of the
  helper's run folders. It never edits `/etc/sudoers`: it stops when that file has no `#includedir
  /private/etc/sudoers.d` line. Run again, it replaces both files.
- **The sudoers file** holds two lines: `<run-as account> ALL=(root) NOPASSWD: NOSETENV:
  /Library/PrivilegedHelperTools/lakehouse-launchd` and `Defaults!/Library/PrivilegedHelperTools/lakehouse-launchd
  !env_keep`. So the account runs the helper, and no other command, without a password, and sudo passes it no
  variable of the account.
- **The refusals of `--root-setup`.** A host with `ssh = local` (the script must come from the workstation's git), a
  run without a terminal (the `sudo` prompt needs one), a commit without the setup script, an install that is not in
  system mode, and a host that is not macOS. `--root-setup` takes no `--rollback`, `--reactivate` or `--confirm`, and
  no HF host.
- **What the helper does.** `sudo -n /Library/PrivilegedHelperTools/lakehouse-launchd install <label> [<cron
  text>]`, with the plist on its standard input, or `remove <label>`. It loads only a LaunchDaemon that runs as the
  calling account, under a `lakehouse-v2-` label, with the keys that the lakehouse renderers write; a log path must be
  a file in `~/Library/Logs/lakehouse/` of that account, and neither the file nor its folder may be a symlink. It
  refuses anything else with exit 64 and one line that names the check, before it changes a file. It then stops the
  loaded job and waits until launchd has removed it, for at most the new plist's `ExitTimeOut` plus 15 seconds
  (`launchctl bootout` returns before the removal, and a `bootstrap` before it fails; owner decision O18). Then it
  installs the files and loads the job. A job that launchd still holds after the wait gives exit 75 and changes
  nothing: run the install again. launchd's own refusal of the load gives its exit code (5).
- **Who calls it.** `schedule install` and `uninstall`, `service install` and `uninstall`, and the Settings page when
  it saves, pauses or resumes the schedule. Each JSON line holds `"root"` (`current`, `applied` or `stale`),
  `"detail"`, and `"setup"` when the helper is not set up; `stale` exits 1, and the install manifest records the task
  only when it is `current` or `applied`.
- **After a release that changes the helper**, `doctor` check `root.helper` fails (the SHA-256 differs) and the
  installs give `stale` with the setup command: run the setup again with that release's commit.

### Move a lake

DuckLake records each data file by its absolute path, so a lake that moved needs `lakehouse relocate` (ADR-001). On a
local install, run each command on the install with `LAKEHOUSE_CONFIG_DIR` set to the install's config folder (the
`config_dir` of its hosts-file entry; "The Mac Mini" below names the Mac's), so that `relocate` finds the bootstrap
file and the install manifest:

1. Stop the web service: `lakehouse service uninstall` (on macOS in system mode the root helper removes it; on Linux
   and Windows in system mode it prints the `sudo` commands; **(owner)** run them).
2. Move the lake folder and its restricted folder while no run holds the lease and none is due (`lakehouse status`
   shows both).
3. Run `lakehouse relocate --from <old root> --to <new root>`. Add `--from-restricted <old> --to-restricted <new>`
   when the restricted folder is not the lake folder's `-restricted` sibling. The command writes a catalog version
   with the new paths. When the bootstrap file and the install manifest name the old roots, it writes the new roots
   into them (owner decision O9). When it finds neither (another config folder), it says so and prints the
   `lakehouse init --lake <new root> --restricted <new restricted root>` that records them: run it with
   `LAKEHOUSE_CONFIG_DIR` set. On an existing lake `init` writes the bootstrap file and the manifest only, and the
   manifest keeps its task records and its credentials file. A second `relocate` is refused, because the catalog
   already names the new roots.
4. Render the task files again, because they still hold the old roots: `lakehouse schedule install`, then `lakehouse
   service install` (on macOS in system mode the root helper applies each; on Linux and Windows in system mode each
   prints its `sudo` commands; **(owner)** run them). Then run `lakehouse doctor`.

On an HF lake, `relocate` runs only inside an HF Job that the owner launches (`README.md`, "Other commands").

### The Mac Mini

- The hosts file names it `[local.mac-mini]`: the SSH target `<operator>@<mac address>` (key-only), the install root
  `/Volumes/Development/lakehouse`, the config folder `/Volumes/Development/lakehouse/config-home`, and the LAN origin
  `http://<mac address>:7860`.
- The lake (`lake/`), the restricted root (`lake-restricted/`) and the config folder are siblings of `releases/` and
  `current`, outside every release. The restricted root must exist as a folder, or the app refuses to start; an empty
  folder is correct when there are no private matches.
- The schedule and the web service run in system mode as the operator, from launchd LaunchDaemons that the root
  helper installs ("The root helper (macOS)" above). The owner sets the helper up once, from the workstation:
  `uv run lakehouse deploy mac-mini --root-setup --commit <the deployed commit>`.
- Until its first `lakehouse deploy`, the Mac ran from a `v2/` copy that a tar over SSH refreshed and from `env.sh`
  beside the lake. The migration (spec §14.1) replaces both; the old `v2/` folder stays until the owner approves its
  removal.

### Sign in from another LAN host

The operator app is reached over plain http. In local mode the session cookie is not Secure (HF mode keeps it), so
sign-in works over http from any host, not only `localhost`. For a browser on another LAN host, the Taipy socket must
also accept that host's origin. The install manifest holds the LAN origins (`lakehouse init --origin
http://<mac address>:7860`), and the web service gets them as `LAKEHOUSE_APP_ORIGINS`.

Without the origin, `localhost:7860` and `127.0.0.1:7860` work on the Mac itself, but a browser at
`http://<mac address>:7860` is refused at the socket (`… is not an accepted origin`) and the operator shell stays blank
after sign-in. A matching-port SSH tunnel is the no-config alternative from a workstation (the tunnel port must equal
the app port, so the origin is `localhost:7860`):

```sh
ssh -N -L 7860:127.0.0.1:7860 <operator>@<mac address>   # then open http://localhost:7860
```

## HF credentials and token scopes

Every HF credential is a Hugging Face User Access Token, or an S3 key derived from one. Each role needs an exact
scope. A wrong scope either fails a write, or lets a read that must be denied succeed (a visibility leak). This
section is the source of truth for the scopes; the Space and Job sections below only name where each one is set.

**Token roles.** A Hugging Face token has one role:

- `read`: read every repository and bucket you can read.
- `write`: read and write every repository and bucket you can write.
- `fine-grained`: an explicit per-resource permission list.

Organization membership widens `read` and `write`. A member of `luxury-lakehouse` with a `read` or `write` token
reaches **every** bucket and repository in the org, which includes `restricted` and the control repository. So a
role-scoped token can never be lake-only. Use a **fine-grained** token for any lake-only role, scoped to the one
bucket. (HF docs: User access tokens; Storage Buckets security and S3 compatibility.)

**Resources.** `luxury-lakehouse/lake` and `luxury-lakehouse/restricted` are HF Storage Buckets
(`hf://buckets/<namespace>/<name>`, AES-256 at rest). The lease ledger `luxury-lakehouse/lake-control` is a private HF
**dataset** repository (not a bucket), named `<lake bucket>-control` (T6). A fine-grained token grants Read or Write
per bucket and per repository; an S3 gateway key inherits the token's scope.

| Credential | Where it is set | Token type and scope |
| --- | --- | --- |
| Ops Space `HF_TOKEN` | `karstenskyt/ops` Space secret | fine-grained, **Write on the `luxury-lakehouse/lake` bucket only** (bucket-level Write covers the Space's config-side writes through `HfApi`; without the gateway key the Space still cannot write catalog or data). No `restricted`, no `lake-control`. The **data** credential: every bucket and page read uses it. |
| Ops Space `LAKEHOUSE_HF_JOBS_TOKEN` | `karstenskyt/ops` Space secret | the **job-control** credential. In the Space it is read ONLY by `HfJobsSchedule.from_env` (the Settings schedule: status, reschedule, suspend, resume, trigger). A scheduled job under a **personal** namespace can only be managed by a classic **`write`-role** token (HF's fine-grained Jobs permission is organisation-only; HF OAuth has no jobs scope). That token can also read the owner's other repos, so it is kept SEPARATE from the lake-only `HF_TOKEN` and is wired only into the two job seams (`schedule/hf_jobs.py`, and `delegate/hf.py` for a run that delegates computes), enforced by `test_jobs_token_confinement.py`. If the job is under an **org**, use a fine-grained token with org **Jobs** read+write instead, and this secret may be omitted (`from_env` then falls back to `HF_TOKEN`). |
| Job `HF_TOKEN` | the Job's `--secrets` | **Write** on `luxury-lakehouse/lake`, `luxury-lakehouse/restricted` and the `luxury-lakehouse/lake-control` dataset repo. A `write`-role token is enough; a fine-grained token lists the three with Write. |
| Job `HF_S3_ACCESS_KEY_ID` / `HF_S3_SECRET_ACCESS_KEY` | the Job's `--secrets-file` | the S3 gateway key generated from the Job token; it inherits Write. |
| Job `PINING_FOR_THE_DATA_TOKEN` | the Job's `--secrets` | the pining API token (not an HF token). |
| Delegation `LAKEHOUSE_HF_JOBS_TOKEN` | the credentials file of an install that delegates computes (`delegate.mode: hf`); for the HF install a secret of the scheduled job, from its next deploy | the **launch token** of the compute delegation (ADR-023), read by `delegate/hf.py`: it starts, reads and cancels the worker jobs, counts the active jobs of the namespace and reads its storage use. It reads no object of a bucket. In a personal namespace it is a classic **`write`-role** token; that is the interim until a fine-grained Jobs token is proven (owner decisions P9 and P15). The delegation has no fallback to `HF_TOKEN`. No worker job gets a token. |
| Delegation `LAKEHOUSE_HF_STAGING_TOKEN` | the same places | fine-grained, **Write on the one staging bucket of the lake only**. Read ONLY by `delegate/hf.py`: it uploads, lists, reads and deletes staged files. In the interim it can hold the value of the classic `write` token; `lakehouse doctor --hf` then warns (`hf.staging`). A release before 0.5.0 refuses this name: see "Delegation: the deploy order". |
| Workstation `LAKEHOUSE_HF_DEPLOY_TOKEN` | the workstation's credentials file | fine-grained, **Write on the two Space repos** (`karstenskyt/ops`, `karstenskyt/jobs`) only. Read ONLY by `lakehouse.deploy.hf`, which passes it as `token=` to every Space call (`test_deploy_token_confinement.py`), so neither the environment's `HF_TOKEN` nor the cached login is used. `lakehouse doctor --hf` reads the Space repos with it. |
| hf_space test `HF_TOKEN` | the `jobs-test` hf_space Job `--secrets` | fine-grained, **Write on the `luxury-lakehouse/lake-test` bucket only**. No `restricted-test`, no `lake-test-control`. The mirror of the Ops Space token. |
| hf_job test `HF_TOKEN` + S3 key | the `jobs-test` hf_job Job | Write on `lake-test`, `restricted-test` and `lake-test-control`, plus an S3 key generated from it. |

**Why the Ops Space DATA token is lake-only.** The Ops UI must never read Confidential restricted-match data (§9) or
the lease ledger (§29.9, T6). Two tests enforce it on the `HF_TOKEN` data credential:
`tests/hf/test_space_hf_live.py::test_space_token_cannot_read_the_restricted_bucket` (the restricted read must return
401, 403 or 404 — a fine-grained token denied an existing private bucket gets 404) and
`::test_space_token_cannot_touch_the_control_repo` (the control repository must return 401, 403 or 404). A `read`/`write`-role token, or any org-wide token, fails both because it reads restricted and the control
repository. That failure is correct, not a test defect.

**Why the job-control token can be broad, and how it is contained.** A personal-namespace scheduled job forces a
classic role token (see the credential table). That token could read restricted, so it never touches the data path.
It has two reader modules: `schedule/hf_jobs.py` (`HfJobsSchedule.from_env`) and, since ADR-023, `delegate/hf.py`,
which uses it as the launch token of a compute delegation and gives it to no job and to no bucket read.
`tests/unit/test_jobs_token_confinement.py` fails if any other module reads `LAKEHOUSE_HF_JOBS_TOKEN`. The lake-only
guarantee above is unaffected, because every page and bucket read still uses the `HF_TOKEN` data credential — the
restricted-bucket tests above run against that token and stay green.

**Create a fine-grained token.** Settings, then Access Tokens, then **Create new token**, then **Fine-grained**. Add
the one **bucket** `luxury-lakehouse/lake` (or, for the Job token, the three resources) to the permission list and set
its permission to **Write** (bucket-level Write covers read and write of that bucket). Two traps that silently grant
nothing: a bucket added with an **empty** permission grants no access, so set the Read/Write box on the bucket row; and
a grant on your **user namespace** (`karstenskyt`) does **not** reach an `luxury-lakehouse` **org** bucket, so grant on
the bucket, never on your account. Copy the token value; it shows once.

**Generate the S3 gateway key** (Job and hf_job only). Open the token's dropdown menu in the Access Tokens list, then
**Generate S3 credentials**. Copy the access key id (prefixed `HFAK`) and the secret; the secret shows once. The key
inherits the token's Read or Write scope. No API creates it.

**Verify a token's scope before use.** `HfApi(token=...).whoami()["auth"]["accessToken"]` reports the token's `role`
and name, with no secret value. A `role` of `read` or `write` on a lake-only credential is wrong; a lake-only token
reports `fineGrained`. Read `fineGrained.scoped`: it must list the lake **bucket** with a non-empty permission, and
nothing on your user namespace, `restricted` or `lake-control`. A bucket entry with `permissions: []`, or a grant on
the `karstenskyt` user instead of the bucket, gives a token that cannot read the lake at all (both show as HTTP 404
`BucketNotFoundError`, "Repository not found"). To prove the token end to end, run the hf_space tier against the test
buckets: the reader and config-write tests pass only with Write on the lake bucket, and the two denial tests pass only
when `restricted` and the control repository are absent.

**The repeatable create-and-verify loop.** HF has no API to create a token, and service accounts and resource groups
need a paid org tier (Team or Enterprise), so a token is made by hand in the UI, where the wording changes and is easy
to get wrong. Do not trust the UI alone: create the token, then run the committed checker, which exercises the token
against the live buckets and names the exact defect. Fix what it names and run it again until it prints `PASS`.

```sh
# the Ops Space token (production lake): set HF_TOKEN to the token value. --read-only skips the lake
# write probe, so the check never writes to the production lake (it still proves read + the two denials).
HF_TOKEN=<value> uv run python scripts/check_hf_token.py space --read-only \
  --lake luxury-lakehouse/lake --restricted luxury-lakehouse/restricted \
  --control luxury-lakehouse/lake-control

# the hf_space test token held in the workstation's credentials file as HF_LAKE_TEST, against the test buckets
uv run python scripts/check_hf_token.py space --token-env HF_LAKE_TEST \
  --lake luxury-lakehouse/lake-test --restricted luxury-lakehouse/restricted-test \
  --control luxury-lakehouse/lake-test-control
```

The checker reads the token from the named environment variable, never from an argument, and never prints it. It
prints the token's role and fine-grained grants, then one line per probe (`lake_read`, `lake_write`,
`restricted_read`, `control_read`), then `PASS` or `FAIL` with the fix. A grant placed on your user account instead of
the bucket reports "cannot read the lake bucket ... grant on the BUCKET resource itself, not your user account"; a
bucket added with an empty permission reports the same. Use role `job` for a Job token (it requires Write on all
three resources).

## Hugging Face Space

- Space: `karstenskyt/ops` (Docker Space, HF OAuth sign-in, allow-list). The Job image is `karstenskyt/jobs`.
- Buckets: `hf://buckets/luxury-lakehouse/lake` and `hf://buckets/luxury-lakehouse/restricted`.
- `HF_TOKEN` comes from the environment and is never printed. `huggingface_hub` 2.8.0 is in the venv.

### Space configuration (the authoritative list)

Set every row below in the Space (Settings → Variables and secrets). This table is the single source of truth; the
credential table above gives the token scopes, and this one gives every name a setup must enter. Nothing else is read.

| Name | Kind | Required | What it is | Verify |
| --- | --- | --- | --- | --- |
| `LAKEHOUSE_LAKE_ROOT` | variable | yes | `hf://buckets/luxury-lakehouse/lake` | — |
| `LAKEHOUSE_RESTRICTED_ROOT` | variable | yes | `hf://buckets/luxury-lakehouse/restricted` | — |
| `OPS_ALLOWED_USERS` | variable | yes | HF usernames allowed to sign in (e.g. `karstenskyt`), comma/space separated | — |
| `LAKEHOUSE_HF_SCHEDULED_JOB_ID` | variable | yes | the owner-created scheduled job's id (set after you create the job) | — |
| `OAUTH_CLIENT_ID`, `OPENID_PROVIDER_URL`, `OAUTH_SCOPES` | variable | auto | the OAuth client | HF sets these from `hf_oauth: true` |
| `OAUTH_CLIENT_SECRET` | secret | auto | the OAuth client secret | HF sets it |
| `HF_TOKEN` | secret | yes | the **data** token: fine-grained, Write on `luxury-lakehouse/lake` only (credential table) | `check_hf_token.py space` |
| `LAKEHOUSE_HF_JOBS_TOKEN` | secret | yes for a **personal-namespace** job (optional for an org job) | the **job-control** token: classic **write-role**; the Settings schedule reads it | `check_hf_token.py jobs --job-id <id>` |
| `LAKEHOUSE_SESSION_SECRET` | secret | yes | a random session-signing key, 32+ bytes | — |
| `PINING_LIST_TOKEN` | secret | optional | the list-only pining token (lists private pining tournaments) | — |

Deploy or update the code, from a workstation, with the owner's yes for each use:

```sh
uv run lakehouse deploy hf-space --confirm karstenskyt/ops [--commit <commit or tree>] [--rollback]
```

`--confirm` must repeat the Space id of the hosts file. The command stages the tree (below) with its `BUILD.json`,
uploads it with `LAKEHOUSE_HF_DEPLOY_TOKEN` (`upload_folder(..., delete_patterns=["**"])`), waits until the Space runs
its new build, then runs `lakehouse doctor --hf`. It never sets or reads a Space variable or secret value. `--rollback`
deploys the build that the Space's `BUILD.json` names as `previous`; the first deploy with this command is the HF
rollback floor.

Stage layout: `README.md` from `deploy/space/README.md` (it carries the HF front matter), `Dockerfile` from
`deploy/space/Dockerfile`, plus `pyproject.toml`, `uv.lock`, `src/` and `dbt/`. Exclude `__pycache__`, the
caches and `dbt/{target,logs,dbt_packages}`. HF builds the image from these files; there is no GitHub and no
external registry. After the upload HF rebuilds; poll
`HfApi().get_space_runtime("karstenskyt/ops").stage` until it reports `RUNNING`.

The Space variables and secrets are set server-side and persist across uploads. Do not re-set them on a code
redeploy. The full set is the "Space configuration" table above.

## Job image and scheduled job

The Job image is the Docker Space `karstenskyt/jobs`. It holds the image only; its command is the scheduled run,
so the Space boots into `RUNTIME_ERROR`, which is its expected state. HF Jobs is the only production writer.

Deploy or update the Job image, from a workstation, with the owner's yes for each use:

```sh
uv run lakehouse deploy hf-job --confirm karstenskyt/jobs [--commit <commit or tree>] [--rollback]
```

The command does the steps below in order: it records the restore point, refuses while a job runs, suspends the
scheduled job, uploads, polls only after the upload returned, accepts only the runtime error of a built image, and
resumes the job when it was enabled before. Then it runs `lakehouse doctor --hf`.

A deploy to either Space that stops after its first change on HF prints the cause, the steps that are done and the
command that deploys the same tree again. Run that command. Do not add `--rollback` to it: the Space can hold the stamp
of the stopped deploy already, and a rollback then goes to the build that you wanted to leave. After a stop or a
failed build, the scheduled job can be suspended (`doctor --hf` check `hf.schedule` shows it). Do not resume it before a
deploy of the job image ends well: the Space can hold a part of the tree, and an image that builds does not prove the
opposite. A later deploy finds the job suspended, leaves it so and says so. Resume it then
(`HfApi().resume_scheduled_job`).

- Before the upload, record the catalog version of the lake: the `current_seq` that `lakehouse verify` prints (it is
  the `seq` of the lake's `catalog/CURRENT` object). It is the restore point if the release must be rolled back; see
  "Rollback of this release".
- Stage: `README.md` from `deploy/job/README.md`, `Dockerfile` from `deploy/job/Dockerfile`, plus `pyproject.toml`,
  `uv.lock`, `src/`, `dbt/`, `tests/` and `scripts/`. Exclude `__pycache__`, the caches and
  `dbt/{target,logs,dbt_packages}`.
- Keep the README in the stage. The upload mirrors the stage (`delete_patterns=["**"]`); a stage without the README
  removes the Space's front matter and HF reports `CONFIG_ERROR`.
- Upload with `HfApi().upload_folder(repo_id="karstenskyt/jobs", repo_type="space", folder_path=<stage>,
  delete_patterns=["**"])`. Poll `HfApi().get_space_runtime("karstenskyt/jobs").stage`: `RUNTIME_ERROR` means the
  image built; `CONFIG_ERROR` or `BUILD_ERROR` means it failed.
- The upload is not one commit. For a tree of this size `upload_folder` makes two or three commits, minutes apart
  (2026-11-26, the test image: 15:27:30Z, 15:31:12Z and 15:31:14Z), and HF builds the image after each. Between the
  first commit and the last, the image holds a part of the tree: the Space then reported `RUNTIME_ERROR` with an
  import error of the new `cli.py`. A job that starts in that time can get that image. So upload when no job is
  live and none is due soon, start the poll only after the upload call returns, and read the error message of the
  runtime: the built image stops with "no lake root configured", not with a traceback.
- The scheduled job reads the image at run time, so a code redeploy needs no change to the job.

Job environment (variables, not secrets):

```sh
LAKEHOUSE_LAKE_ROOT=hf://buckets/luxury-lakehouse/lake
LAKEHOUSE_RESTRICTED_ROOT=hf://buckets/luxury-lakehouse/restricted
LAKEHOUSE_LAKE_S3_PATH=s3://luxury-lakehouse/lake
LAKEHOUSE_RESTRICTED_S3_PATH=s3://luxury-lakehouse/restricted
LAKEHOUSE_CONTROL_REPO=luxury-lakehouse/lake-control
```

`LAKEHOUSE_CONTROL_REPO` names the lease ledger (T6): a private HF dataset repository, exactly `<lake bucket>-control`.
The HF S3 gateway does not make create-if-absent atomic under concurrency, so a Job wins the lease only by an HF Hub
commit to this repository whose parent is the head it read. A Job with gateway credentials stops before any work when
the variable is missing (`MissingRootError`), names another repository (`ConfigError`, exit 2), or the repository does
not exist or the Job token cannot read it. Only the Job token writes it; the Ops Space token needs no access.

The S3 path has the form `s3://<namespace>/<name>`. The first path token is the HF namespace, which the S3 gateway
treats as the bucket; the second is the bucket name. `s3://lake` and `s3://<namespace>--<name>` fail with
`NoSuchBucket` ("Repository not found"), and the gateway's own error reads "Missing namespace in request path".
Each S3 path must equal the `s3://<namespace>/<name>` that its `hf://buckets/<namespace>/<name>` root implies. A run
whose paths differ stops before any work, with a configuration error (exit code 2) that names the variable, its value
and the expected path (audit T4).

Job secrets: `HF_TOKEN`, `HF_S3_ACCESS_KEY_ID`, `HF_S3_SECRET_ACCESS_KEY`, `PINING_FOR_THE_DATA_TOKEN`. <!-- pragma: allowlist secret -->

- The S3 gateway key exists only through the HF web UI: Access Tokens, the token's menu, "Generate S3
  credentials". The key id starts with `HFAK`; the secret shows once. No API creates it.
- Keep the key pair in an owner-only dotenv file outside the repo and pass it with `--secrets-file`. Pass the
  other secrets with `--secrets NAME`; the CLI reads the value from the environment. A session never reads or
  prints these values.

Scheduled job: name `lakehouse-ingest`, cron `0 3 * * *` UTC, `--no-concurrency`, `cpu-basic`, `--timeout 21600`.
The ops Space variable `LAKEHOUSE_HF_SCHEDULED_JOB_ID` holds its id.

HF has no in-place edit for a scheduled job's environment or secrets. The API offers create, delete, suspend,
resume, trigger, update schedule and update labels only. To change the environment or the secrets, recreate the
job:

1. Create the new job suspended, so it cannot fire before it is checked:

   ```sh
   hf jobs scheduled run --suspend --no-concurrency --flavor cpu-basic --timeout 21600 \
     --label name=lakehouse-ingest --env-file <job.env> --secrets-file <secrets.env> \
     --secrets HF_TOKEN --secrets PINING_FOR_THE_DATA_TOKEN \
     "0 3 * * *" hf.co/spaces/karstenskyt/jobs \
     sh -c "python -m lakehouse.mask -- lakehouse run --trigger schedule"
   ```

   Run the `hf` CLI of the v2 environment (`uv run hf …`). Its behaviour here was observed with huggingface_hub
   2.3.0: `hf jobs run` and `hf jobs scheduled run` have `--dry-run`: the CLI prints the resolved configuration,
   with each secret as `***`, and submits nothing ("(dry run) Job not submitted."). An older `hf` on the `PATH` has
   no such option (1.7.1 was seen on the Windows machine). It takes an unknown option before the image as the image
   name: `hf jobs run --dry-run …` then starts a real job that fails with "Invalid image name …
   docker.io/--dry-run". So read `hf --version` before a dry run. After the create, check the resolved
   configuration with `inspect_scheduled_job` (step 5).
2. Note the new id. Resume it (`HfApi().resume_scheduled_job(...)`) only after step 5.
3. Point the ops variable at it:
   `HfApi().add_space_variable("karstenskyt/ops", "LAKEHOUSE_HF_SCHEDULED_JOB_ID", "<new id>")`.
4. Delete the old job: `HfApi().delete_scheduled_job(scheduled_job_id="<old id>")`.
5. Verify: `HfApi().inspect_scheduled_job(scheduled_job_id="<new id>").job_spec.environment` shows the four paths.

Wrap a container command that holds `--` in `sh -c "..."`; otherwise the CLI consumes the separator.

**Lease-ledger cutover (T6, once).** A Job of an image without the ledger fences on the bucket only and cannot see the
ledger, so the two must never run together:

1. Suspend the scheduled job (`HfApi().suspend_scheduled_job(...)`).
2. Wait until `hf jobs ps` shows no Job of the old image.
3. Create the private dataset repository `luxury-lakehouse/lake-control`.
4. Deploy the Job image; recreate the scheduled job with `LAKEHOUSE_CONTROL_REPO` in its environment (the procedure
   above) and point `LAKEHOUSE_HF_SCHEDULED_JOB_ID` at it.
5. Resume, trigger one run, and read its log: `lease acquired` with `"fence": "ledger"` (the first acquisition starts
   from the highest bucket generation).

After the cutover, every lease taker against the HF lake (`run`, `reparse`, `sweep`, `restore`, `relocate`) runs as an
HF Job on the Job image with the Job token. Never run a CLI of older code against the HF lake: it would fence on the
bucket only. T6 tests run on the separate test image `karstenskyt/jobs-test`, the test buckets and
`luxury-lakehouse/lake-test-control`, never on the production image.

A one-off ingest uses the same image:

```sh
hf jobs run -d --flavor cpu-basic --timeout 21600 --env-file <job.env> --secrets-file <secrets.env> \
  --secrets HF_TOKEN hf.co/spaces/karstenskyt/jobs \
  sh -c "python -m lakehouse.mask -- lakehouse run --trigger schedule"
```

Always pass `--timeout`. On 2026-10-31 the cold public ingest on `cpu-basic` needed more than 2 hours, and a
2-hour timeout stopped it. A stopped run resumes: the next run skips the matches already committed.

On Windows, write the logs to a file: `PYTHONIOENCODING=utf-8 hf jobs logs <namespace>/<id> > <file>`. Without it
the console codec crashes the CLI.

## Catalog checkpoints and version retention

A run publishes its catalog by a checkpoint policy, not after every match (T3,
`docs/specs/2026-10-31-v2-t3-catalog-checkpoint-design.md`). The `checkpoint` block of the saved settings holds:

| Setting | Default | Meaning |
|---|---|---|
| `checkpoint.minutes` (T) | 5 | Publish when this many minutes passed since the last publish. |
| `checkpoint.matches` (M) | 50 | Publish when this many units (match writes, lineage records, listing writes) are pending. |
| `checkpoint.grace_minutes` (G) | 2 | Delete a superseded catalog version only after its successor was `CURRENT` this long, so a page that opened it keeps reading. |
| `checkpoint.move_batch` (B) | 50 | Publish a private-to-public move batch after this many moves. Public-to-private moves always publish at once. |
| `checkpoint.warn_versions` | 200 | Record a `catalog_growth` warning when more versions than this are retained. |
| `checkpoint.warn_catalog_mb` | 1024 | Record a `catalog_growth` warning when a published catalog copy is larger than this. On HF the warning fires at half the single-part limit (2,048 MiB) at the latest, because a larger copy cannot be published. |

Change one with `lakehouse config set checkpoint.<field> <n>` (each value is an integer of at least 1). A crashed or
killed run loses at most one checkpoint interval of work; the next run redoes it. A stopped run (SIGTERM) publishes
its pending work at the run end. The rendered launchd plist (`ExitTimeOut`) and systemd unit (`TimeoutStopSec`) give
it 60 seconds before SIGKILL; reinstall a schedule that was installed earlier (`lakehouse schedule install ...`) to
pick this up. HF Jobs sends SIGKILL about 2 seconds after SIGTERM (measured 2026-10-31; no setting exists), so a
cancelled or timed-out HF run is a crash: the next run redoes the lost interval once the lease has expired (10 minutes
plus a 2-minute takeover grace). Version retention (`retention.version_days`) and snapshot retention
(`retention.snapshot_days`) are unchanged: in-run versions are pruned after G, run-end versions after
`version_days`.

### Compute budget (ADR-017)

On HF only a deadline the run sets for itself ends a run cleanly, so the compute phase stops at its own deadline
and a later run continues (resume across nights). The `compute` block of the saved settings holds:

| Setting | Default | Meaning |
|---|---|---|
| `compute.budget_seconds` | 21300 | The run's time budget, counted from the run's start: the job `--timeout` (21600) minus the startup allowance. |
| `compute.startup_allowance_seconds` | 300 | Job start to run start (measured 14-17 s on `cpu-basic`; the margin covers a cold image pull, which is not measured). `budget + startup_allowance` must stay within the job `--timeout` (21600). |
| `compute.finish_reserve_seconds` | 500 | Time kept for the work after the compute: the dbt builds, maintenance, cleanup, a publish and the run-end commit. It also holds the part of a match visit that a stop cannot interrupt: the key check and the frame build (measured: a 34 s tail + `maintenance.merge_budget_seconds` 300 + one publish 6.3 s + the largest check and frame build of a tracking visit 43.1 s, x1.3, rounded up to 50). Raise it with the merge budget. |
| `compute.layer2_reserve_seconds` | 7200 | Time layer 1 leaves for layer 2 (line_breaking), so both progress every night. Layer 2 can start new matches for about 5,250 s of it (7200 less `worst_match_seconds`): about 220 new line_breaking matches at the measured 23.8 s median, less the skip checks of done matches (median 6.3 s each on `cpu-basic`; the 91 done matches took 446.5 s to 578.8 s in a run). A new match costs layer 1 about 1.6 to 2.7 s for SPADL. A new tracking match also costs one visit of the tracking group: a median of 258 s (skillcorner), 818 s (idsse) or 1,029 s (gradientsports). |
| `compute.worst_match_seconds` | 1950 | The worst time of one match visit. The tracking group sets it: one visit builds the frame and runs pitch_control and shape_graphs (the slowest visit on `cpu-basic` took 1,539.7 s, a gradientsports match; x1.25, rounded up to 50). No match starts later than this before the hard deadline. One value serves both layers, so line_breaking (slowest match 37.6 s) also starts no match in the last 1,950 s before its hard deadline. |

Hard deadline = budget − finish_reserve (layer 1 also subtracts layer2_reserve); soft deadline = hard − worst_match.
A match not reached is deferred (a `compute_deferred` warning, not a failure); the next run continues it. The
defaults are the HF `cpu-basic` calibration of 2026-11-24 (perf plan Task 11 Step 3). `finish_reserve_seconds` and
`worst_match_seconds` are from the calibration of 2026-11-28 (telemetry plan Task 27 Step 8), after pitch_control and
shape_graphs came back to the default run; ADR-017 has the measurements. In-run checkpoint publishes took about 2 %
of the compute window, so the checkpoint defaults stay. Change a value with
`lakehouse config set compute.<field> <n>`. A lake keeps the values of its saved config: a new default does not
change them. A lake that was saved before 2026-11-28 holds 450 and 105 until an operator sets the two values (on HF
with a one-off job on the Job image, as in "Job image and scheduled job" above).

**Rollback order.** `Settings` forbids unknown keys, so code older than ADR-017 cannot load a config that holds a
`compute.*` key. To roll back, first restore the config without the `compute` block, then redeploy the older image.

**The retired key `compute.check_every_frames` (2026-12, TODO V2-3).** No scorer read it after 2026-11-25, and it
left the settings model in 2026-12. A saved config that still holds it loads: the loader drops the key and logs one
warning that names it. `lakehouse config prune` saves the config without it; that changes a lake's configuration, so
it needs the owner's go on each lake. `doctor` check 16 (local) and check 6 of `doctor --hf` warn until then. Rollback
order: any order is safe. An older release fills its default (500) when the key is gone, and this release drops the
key when it is present.

A bump of a skip-key library computes every match again. "The re-key cycle of the skip-key libraries" below gives the
cost and the order of the steps.

### The budget and the job's own limit (2026-11-25)

HF Jobs gives a job its time limit in `HF_JOB_TIMEOUT`, in whole seconds. A run reads it at its start and compares
it with `compute.budget_seconds` plus `compute.startup_allowance_seconds`:

- No limit is given (a local run): no check, and nothing is recorded.
- The budget fits: no change.
- The budget does not fit: the run uses the limit less the startup allowance as its budget. The deadlines of each
  layer follow the smaller budget. The run records one `compute_budget` warning with both values. With no time left,
  the compute starts no match and reports the matches as deferred.
- The value is not a whole number of seconds: one `compute_budget` warning, and the run keeps its configured budget.

A run that reads a limit writes one log line, `"compute budget"`, with `limit_seconds`,
`configured_budget_seconds` and `budget_seconds` (the budget in force). To check a scheduled run, read that line in
its log. A `compute_budget` warning means that the saved budget and the job's `--timeout` do not agree: set one of
the two.

## Calc-layer telemetry and the AI/ML Workflows page (ADR-019, 2026-11-25)

A run records what each step of the calc layer did, and the AI/ML Workflows page reads it. No setting turns it on or
off.

**What a run writes.** Three append-only tables in the catalog, beside the run history:

| Table | One row for |
|---|---|
| `ops_card_matches` | each card of each match that the run visited: outcome, rows, the four time parts, the error type |
| `ops_card_counts` | each item count of a visit: card, kind (`input`, `excluded`, `rejected`, `warning`), reason, items |
| `ops_card_runs` | each finished card unit of the run: a card's part of a step run, or one dbt model build, with the platform, the instance type, the processor, the version and the rate |

The run writes the rows before each catalog publish and after the last build. The run-end maintenance merges their
small files with those of the other tables. Two gold views read them: `fct_workflow_matches` and
`fct_workflow_runs`. A row holds keys, counts, names and times, and no data value. The tables and the page are
operator-only.

**How a run finds its platform.** The run names where it executes: `platform` (`local` or `hf_jobs`) and
`instance_type` (the HF Jobs flavour). It reads them in this order:

1. The markers that HF Jobs sets in every job: `HF_JOB_ID` (the run is on `hf_jobs`) and `HF_JOB_FLAVOR` (the
   instance type). So the scheduled job needs no key for this.
2. With no marker, the two keys that an operator can set: `LAKEHOUSE_EXECUTION_CONTEXT` (`local` or `hf_job`) and
   `LAKEHOUSE_HF_FLAVOUR`.
3. With neither: `local`, as a default. The page shows `local (default)`.

The run also records the processor (architecture, model name, operating system type) and the number of CPUs that the
process may use (`CPU_CORES` on HF Jobs). The Monitoring page prices a run with the rate of its platform and
instance type (`RATES_USD_PER_HOUR` in `observability.py`, dated by `RATE_TABLE_DATE`). The Workflows page gives
each compute card its share: the same rate times the card's process time. An instance type that the rate table does
not hold gives a cost error on the Monitoring page and "unknown instance type" on the Workflows page: add the rate
to the table.

**Warnings of this part.** Each is a row of `ops_errors` with the severity `warning`. None fails a run.

| Kind | Meaning | What to do |
|---|---|---|
| `quality_limit` | A compute card passed a limit that it declares: a rejected share, the median check time of a current match, or the median process time of a written match. The message names the card, the measure, the value and the limit. | Open the card on the Workflows page. "What changed" names a change of code, library, backend or machine. The limits are in `cards/slice.py`, each with its measurement. |
| `telemetry_failed` | The run could not store its card rows, could not write a per-run object (`log` or `steps`), or could not finish its limit check. The message names the object and the cause. The results of the run are stored. | Read the cause. The next write tries again, so one warning with a later good run needs no action. |
| `compute_budget` | See "The budget and the job's own limit" above. | Set the budget or the job `--timeout`. |

**A run that was killed.** A killed job leaves the rows of its published visits and no `ops_card_runs` row for its
last step. The Workflows page and the Runs page show such a run as `running` while its lease is live (at most 10
minutes plus the 2-minute takeover grace) and as `interrupted` after that. The next run does the lost work again.

**Library warnings that a card counts.** The page shows the class and the count of the warnings that a library
raised in a card's work, never the text. These are the classes seen on the Mac lake on 2026-11-26 (264 matches).
None of them needs an action.

| Card | Class | Text of the warning | Meaning |
|---|---|---|---|
| `shape_graphs` | `UserWarning` | "Delaunay triangulation failed (likely collinear points)" | The middle players of a team-frame are on one line, and the library splits them by its fallback rule. The team-frame keeps the source `ok`. About 0.8 % of the Gradient Sports team-frames (63 of its 64 matches); rare for the other providers (74 warnings in 8 matches). |
| `pitch_control` | `PlausibilityWarning` | "Plausibility guard: NaN'd N frame(s) with speed > 40.0 m/s ..." | The velocity guard of the library removed implausible speeds. One for each match. |
| `pitch_control`, `shape_graphs`, `line_breaking` | `GoalkeeperClampWarning` | "gk position clamp: ... keeper unit(s) show a hard ceiling ..." | Gradient Sports holds a goalkeeper inside a zone of 27.5 m. One for a match, in 62 of the 64 matches of that provider. |
| `pitch_control`, `shape_graphs`, `line_breaking` | `UserWarning` | "skillcorner.convert_to_frames: N row(s) off-pitch beyond the S1 tolerance ..." | A few positions of a SkillCorner match are outside the pitch (20 to 25 rows in 6 of 98 matches). |
| `line_breaking` | `FutureWarning` | "The behavior of DataFrame concatenation with empty or all-NA entries is deprecated ..." | A pandas notice inside the library (2 matches). |
| `spadl_actions:skillcorner` | `DeprecationWarning` | "Bitwise inversion '~' on bool is deprecated ..." | A Python notice inside the library, about 1000 for a match. The values are right. |
| `spadl_actions:statsbomb`, `spadl_actions:idsse` | `UserWarning` | "... unrecognized event types dropped: {...}" | The converter's own report of the events that the card counts as `rejected` / `unrecognized_event`. StatsBomb also has one "Inferred xy_fidelity_version" line for a match. |

To read the text of a warning again, convert or score one match with `warnings.simplefilter("always")` in a
read-only session (`CatalogReader`); a run does not store the text.

**Times on every page are UTC** (telemetry spec O9, 2026-11-28). Each page, each selector label and the public page
convert a time to UTC and write `UTC` after it (`lakehouse.formats.utc_text`): the Runs, Monitoring, Settings,
Schedule, Review and Workflows pages alike. Before this release the other pages printed the wall time of the machine
with no zone. A duration and a cost have one form too (`duration_text`, `usd_text`).

## The web process and its catalog reader (telemetry spec O15, 2026-11-28)

The web process has one catalog reader for all its page services. The entry point builds it, and every page read
goes through it.

**One attachment of the current version.** A read reads `CURRENT` first. The reader attaches a version once and
keeps that attachment for the later reads of that version. It attaches again only when `CURRENT` names a new version,
or after a read that raised a DuckDB error (the reader does not keep an attachment that may be damaged). The instance
has the caps of a reader: 4 threads and 3 GB. While the version changes, the old instance lives until the reads that
use it end, so the worst case is two instances of 3 GB each.

**The private folder.** Each attachment has a folder of its own in the temporary folder of the process
(`lakehouse-reader-*`). It holds the spill of an encrypted lake (the spill is encrypted), and in HF the local copy of
the version. The reader removes the folder when it closes the attachment.

| A stop of the web process | What happens |
|---|---|
| a normal end of the server call | the entry point closes the reader; the folder is gone |
| SIGTERM (a restart of the Space; `launchctl` on the Mac) | the same: SIGTERM is a normal stop of the server call |
| SIGKILL, a loss of power, the end of a Windows console | the folder stays; no code removes the folder of another process |

**The serving model.** The web process serves its requests as greenlets on one OS thread (the `gevent` mode of
Taipy; `tests/unit/test_taipy_shape.py` holds it). A read blocks the other requests for its time, and an attach of a
new version blocks them for the time of the attach. The exception is a read that sleeps: in this mode `time.sleep`
lets another greenlet run, and the code sleeps in a retry (a torn `CURRENT`, a transient HTTP error). So two reads can
overlap, and the reader waits for its lock with a try and a short sleep: a blocking wait for a lock that a sleeping
greenlet holds would stop the one thread.

**SIGTERM.** A Python signal handler runs in the greenlet that runs at that moment. The handler of the web process
raises nothing there: it hands the stop to the main greenlet through the loop. (engineio catches an exception of a
socket event handler with a bare `except:`, so a stop raised in such a greenlet was lost, and the server went on.)

**No browser.** Taipy opens a browser when its server starts, by default. The web process turns that off
(`run_browser=False`). Before this release the web process called `webbrowser.open("http://localhost:7860")` at each
start; where the process runs in a session with a desktop, that opens a tab.

### Rollback of this release (rehearsed on the Mac, 2026-11-26)

**A redeploy of the older code alone is not a rollback of this release.** The release adds the column
`cross_native` to the table `spadl_actions`. The table writer admits additive changes only (`bronze/evolve.py`), so
the older code cannot write that table after the first SPADL write of the new code. Each SPADL visit of the older
code then fails with `IntegrityError: the write no longer carries column cross_native of spadl_actions`, and each
run ends `failed` (rehearsal: 68 of 68 visits). The rest of an older run is not affected, and the older web app
renders the Monitoring, Runs and Workflows pages on a lake that the new code wrote. The rule is general: a release
that adds a column to a table cannot be rolled back by a redeploy alone.

**Before the deploy, record the catalog version.** Run `lakehouse verify` and keep its `current_seq`. It is the
version that a rollback restores.

**To roll back while that version is kept** (`retention.version_days`, 7 days by default, counted from the time
the version was written):

1. Stop the writers. HF: the owner suspends the scheduled job and pauses the ops Space. Local: unload the schedule
   and stop the web app.
2. Redeploy the older Job image and the older Space code (HF), or put the older code and its environment back
   (local). The saved config needs no change: this release adds no settings key.
3. With the older code, run `lakehouse restore --to <the recorded current_seq>`. Its result names the versions that
   it removed (`dropped_seqs`).
4. With the older code, list the files that only the removed versions hold, and check the list:
   `lakehouse sweep --dry-run --list-file <file>`. Then delete them: `lakehouse sweep --allow-large --expect <file>`.
   This step is needed after this release: the new code writes the actions of every match again and the rows of
   the two scorers, so the orphans are more than 10 % of the data files. Without it each run stops at the 10 % guard
   of its cleanup, changes nothing and ends `failed` ("the sweep would delete N of M objects ...").
5. Run the older code once and read its result: `ok`.
6. Start the writers again.

On the HF lake the owner launches steps 3 and 4 as HF Jobs with the gateway key (`restore`, `sweep --dry-run` and
`sweep --allow-large` write or list catalog-control objects; see "Job image and scheduled job").

**What the restore removes.** `CURRENT` points at a copy of the recorded version. Every result that the new code
wrote is gone from the catalog: the actions of silly-kicks 4.145.0, the pitch control and team shape rows of the
default run, the three telemetry tables, and the run history after the recorded version. A match that arrived
after the recorded version is fetched again by the next run. The per-run objects of the removed runs stay in
storage. A restore does not change the saved config.

**After the recorded version is no longer kept**, a restore is not possible. The lake is then rebuilt from a clean
slate with the older code, by the steps of "Bronze schema rebuild", or the new code is corrected and deployed
again. v2 lakes are not migrated in place.

**After a rollback** the older code prices an HF run as a local run again (0 USD), as it did before this release.

The rehearsal (two small lakes on the Mac; statsbomb, wyscout, idsse and skillcorner; 68 matches, 2 with tracking):

| Step | Result |
|---|---|
| The older code runs on a lake that the new code built, with no other step | `failed`: 68 of 68 SPADL visits, `IntegrityError` (`cross_native`) |
| The older web app on that lake | Monitoring, Runs and Workflows render |
| The older code builds a lake; the new code runs on it | `ok` (the upgrade) |
| The older code restores the version from before the upgrade | `ok`; three versions removed |
| The older code runs, with no sweep | `failed` at the 10 % guard (97 of 635 objects); nothing changed |
| `sweep --dry-run`, then `sweep --allow-large --expect` | 135 files deleted (654 to 519 data files) |
| The older code runs twice | `ok`, `ok` |
| The new code runs again with one more match in the filter | `ok`, 1 match added |
| The older code restores the version from before that run; the two sweep commands | `ok`; 103 files deleted |
| The older code runs twice | `ok` with 1 match added (it fetches the match again), then `ok` |

## Run-end file merge and the open-file limit (T12, 2026-11-01)

Every insert into an ops table (and any native dimension or link) writes one DuckLake data file, and v2 never runs
DuckLake's auto-compaction (ADR-001), so these tables accumulate small files. At each run end the run merges them,
under one setting:

| Setting | Default | Meaning |
|---|---|---|
| `maintenance.merge_budget_seconds` | 300 | Merge the small catalog data files at each run end for up to this many seconds; the rest waits for the next run. 0 turns the merge off. |

Change it with `lakehouse config set maintenance.merge_budget_seconds <n>`. Bronze tables are never merged (they keep
`auto_compact = false`; a run stops loudly and records a `maintenance_guard` error if a bronze table lost that option).
The merge deletes no file: the replaced files leave through the normal cleanup once their snapshots expire.

One DuckLake scan of a large table opens hundreds of file descriptors (measured: 300 files → 369–478 open; 10,000 →
834), so **every lakehouse process raises its open-file soft limit** at start (target 65,536, capped by the hard limit
and, on macOS, by `kern.maxfilesperproc`). A command that opens a catalog (`run`, `reparse`, `verify`, `restore`,
`relocate`, `sweep`, `decisions`, `init`, the web app) stops with a clear error when the soft limit is below 4,096,
naming `ulimit -n` (local/launchd), the launchd `NumberOfFiles` key and the systemd `LimitNOFILE` key. The rendered
launchd plist carries `SoftResourceLimits.NumberOfFiles = 65536` and the systemd unit carries
`LimitNOFILE=65536:524288`; **reinstall a schedule installed before T12** (`lakehouse schedule install ...`) to pick
these up, otherwise the scheduled run inherits the platform default (256 on macOS launchd) and stops at the limit.

`lakehouse sweep` gained `--dry-run` (list what a large sweep would delete, write the keys to `--list-file`, delete
nothing) and `--allow-large --expect <list file>` (delete only the keys in the list, and stop before any delete if the
sweep's own computation finds another). Use the dry run to check a large sweep before you lift the 10 % guard.

## Encryption key at rest (per platform)

A **local** lake is encrypted at rest only when `LAKEHOUSE_ENCRYPTION_KEY` is present in the lakehouse process's
environment. The app reads the key from the environment through one seam and never knows how the environment was
populated; the operator sets it per platform, out of band, never through the app and never in a scheduled task
file. The key must be at least 64 characters of the hex/base64url charset (>= 256 bits) — generate it with
`openssl rand -hex 32`. The same one key is generated once on the AI-PC and applied to the local/Mac lake; HF stays
platform-encrypted and takes no key.

- **Local / laptop (Windows):** set it as a user- or machine-scope environment variable
  (`setx LAKEHOUSE_ENCRYPTION_KEY <key>`), or in the shell/profile that launches the app. Re-create the lake with
  the key set (`lakehouse init`); an existing unencrypted lake cannot be encrypted in place in this cycle (the
  migration is deferred — see the S1 spec Non-goals).
- **Mac Mini staging:** store the key in the standard Mac toolchain (for example the login keychain or a
  machine-scope launchd/`launchctl setenv` entry) and export it into the app's environment; recreate the lake with
  the key set. The app itself is agnostic to how the key was retrieved.
  - The key is in the install's credentials file (`lakehouse/credentials.env` in the operator's user config
    folder, on the internal disk, mode `0600`), off the lake's volume. Until the migration of spec §14.1 the old install
    kept it in `env.sh` beside the lake (the residual S1-IMPL-18). Losing the key makes the encrypted lake
    unrecoverable (S1 has no key recovery), so the owner keeps a copy in a password manager.
- **Hugging Face Space:** do **not** set the key. An `hf://` lake resolves no key and ignores the variable; HF
  Storage Buckets are platform-encrypted (AES-256).
- **Scheduled runs and the web service (launchd / systemd / Task Scheduler):** a task or service definition holds no
  secret. It names the credentials file (`LAKEHOUSE_CREDENTIALS_FILE`), and the wrapper `python -m lakehouse.mask`
  loads the file before its child starts; a guard refuses a secret name in a definition or in the install manifest.
  The owner chose one mechanism for the three OSes (ADR-021): the credentials file, off the lake's volume where another
  volume exists, mode `0600`, owner-only. Not the macOS keychain, systemd `LoadCredential=` or Windows Credential
  Manager: each is a second mechanism per OS, and the keychain and Credential Manager need a login session that a
  system-mode task does not have. `doctor` check `secrets.file` warns when the file is on the lake's volume.

  **Residual (accepted, audit S1-IMPL-18):** the key is in plaintext in that file, on the same host as the ciphertext.
  An attacker who can read the file can decrypt the lake. The owner's threat model (one user, local access only)
  accepts this.

## Bronze schema rebuild (durations)

ADR-018 replaces every bronze `pa.duration` with an int64 time that carries its unit suffix (`_us`, `_ms`, `_s`) and
bumps the parser version of statsbomb, idsse, skillcorner and gradientsports. v2 lakes are rebuilt from a CLEAN SLATE,
never migrated in place: a lake on the old bronze shape cannot take a write from the new code (additive-only schema
evolution raises `IntegrityError`).

Per lake, in this order:

1. **Stop the writers.** Mac: unload a local schedule (launchd or cron) if installed, and stop the web app. HF: the
   owner suspends the scheduled job in ops Settings (the job definition is not changed) and pauses the ops Space,
   whose token can write the config.
2. **Record the config** that is not secret (the active modules and their filters), so the fresh install gets it.
3. **Delete the lake's data.** This is irreversible and needs the owner's yes.
   - Local: delete the `lake` and `lake-restricted` roots. That removes bronze, the catalog, the raw archive, the runs
     and `config/` (the settings and their `history/`, the operator account, the review `decisions` and `requests`).
     Tar-over-ssh never deletes, so a code refresh does not do this.
   - HF: empty the `luxury-lakehouse/lake` and `luxury-lakehouse/restricted` buckets. The buckets, their tokens and
     their grants stay. KEEP the lease ledger repository `luxury-lakehouse/lake-control`: `open_storage` checks it,
     and the lease heals a kept ledger over an emptied bucket.
4. **Install fresh.** Deploy the code, then save the first config:
   - Local: `lakehouse init --lake <root> --restricted <root> --profile staging` (or `laptop`), with
     `LAKEHOUSE_ENCRYPTION_KEY` in the environment for an encrypted lake (`env.sh` on the Mac). init creates the roots
     and the bootstrap file. Re-create the operator account: generate the password on that machine into an owner-only
     file and pass it with `lakehouse account create ops --password-stdin`; the password never enters a development
     session.
   - HF: a one-off `hf jobs run --flavor cpu-basic` with the scheduled job's image, env and secrets, command
     `sh -c "python -m lakehouse.mask -- lakehouse init --lake hf://buckets/luxury-lakehouse/lake --restricted
     hf://buckets/luxury-lakehouse/restricted --profile hf"`. init creates no bucket and no bootstrap file; it saves
     the `hf` defaults when the lake has no config and keeps an existing one. The ops Space signs in with OAuth, so
     there is no account to create.
   Then set the recorded modules with `lakehouse config set modules.<id>.<field> <value>` (on HF as one-off jobs).
5. **Ingest fresh.** `lakehouse run` (it computes too). Local: repeat until no compute step reports
   `deferred_matches > 0`. HF: one one-off `hf jobs run --flavor cpu-basic --timeout 21600`, or more only until the
   ingest is complete (after a `--timeout` kill wait 12 minutes for the lease, or re-run after a `skipped` result).
   Keep the job ids and logs: they are the cpu-basic calibration data. After the resume, the nightly runs continue
   the backfill.
6. **Verify.**
   - `catalog/CURRENT` records the expected `encrypted` flag: `true` for an encrypted local lake (the
     `LocalNativeWriter` path), `false` for HF (platform-encrypted buckets, the `RegisterWriter` path).
   - `DESCRIBE` of the tracking frames and the statsbomb and skillcorner bronze shows every time column as `BIGINT`
     with its unit suffix and no `INTERVAL`.
   - `fct_tracking_ball.time_seconds` is period-relative seconds; statsbomb SPADL `time_seconds` are seconds, not
     about 1e-6 of them; the run records no `compute_failed`.
7. **Restart** the web app (Mac), or **resume** the ops Space and the schedule (HF, owner), only after step 6.

## Dependency bumps: the re-key cycle and the proofs before a deploy

A dependency bump can change the compute time of the nightlies, the sign-in, or the data that a lake stores. CI does
not prove each of these. This section has four procedures for such a bump. Each write on an install, each deploy and
each upload needs the owner's yes at that time.

### The re-key cycle of the skip-key libraries

The installed versions of ten libraries are a part of the compute skip key (`TRACKING_LIBRARIES`; ADR-017, item 4 and
its amendment of 2026-12-25). A change of one version computes every tracking match again. So a skip-key library
moves only in a re-key cycle. Four conditions start one:

- a security update on one of the ten that the owner accepts;
- a fix that v2 needs;
- a cycle that changes the code digest of every step in any case, for example a silly-kicks adoption;
- the bound: a library is more than 180 days behind, so the weekly step that runs `scripts/held_versions.py` is red.

1. **State the cost, and get the owner's yes for the cycle.** Take the newest nightly that wrote tracking matches. The
   cost is the number of tracking matches of the lake times the time of one match in that run. The numbers of
   2026-12-25 (ADR-017): a Mac run at normal priority computed 44 matches in 3 h 31 min, which is about 288 s for
   each. So the 169 tracking matches of the Mac lake cost about 13.5 h, which is about 4 nightlies at the layer budget
   of 12,300 s. The 91 tracking matches of the HF lake cost about 21.3 h, by the calibration of ADR-017. Both numbers
   are inferred.
2. **Bump every outdated skip-key library together.** Change the direct pins in `pyproject.toml`. The relock moves
   the transitive ones (`uv lock --upgrade-package <name>`). Leave a version that `dependency-caps.toml` records as
   capped. Two cycles cost twice the time of one, so one cycle takes each library.
3. **Change `skip-key-hold.toml` in the same commit:** each version that moved, and the date `recorded`.
   `tests/unit/test_skip_key_hold.py` is red until the record equals the lock.
4. **Deploy when the nightlies have room.** Make no other deploy that re-keys while the backlog of this one stands. A
   rollback of the release re-keys back, at the same cost.
5. **Read `lakehouse status` after each nightly.** The count `outdated` of each compute step falls to 0. A match that
   a run did not reach is deferred, and the next run continues with it.

### Before a deploy that brings authlib 1.10 or newer

| Point | What to know or to do |
|---|---|
| Why | The check is for HF mode only: only the sign-in of the Space uses authlib (`web/auth_hf.py`). authlib 1.10 percent-encodes the client id and the client secret for `client_secret_basic`, and it checks the issuer of the discovery document. `test_the_lock_holds_the_authlib_line_that_was_checked` in `tests/unit/test_web_auth.py` keeps the pull request for 1.10 red until this check is done. |
| The read **(owner)** | Hugging Face sets `OAUTH_CLIENT_SECRET` in the Space only, and the owner does not hold its value. This runbook knows no terminal in the Space. Where the owner has one, the command is `python -c "import os, re; print(bool(re.fullmatch('[A-Za-z0-9._~-]+', os.environ['OAUTH_CLIENT_SECRET'])), os.environ['OPENID_PROVIDER_URL'])"`. It prints no secret: `True` when the encoding changes no character of the secret, and then the value of the second variable. Where the owner has none, the value cannot be read, and the rule below applies. | <!-- pragma: allowlist secret -->
| The rule | The variable must be the `issuer` of `<OPENID_PROVIDER_URL>/.well-known/openid-configuration`. Hugging Face publishes `https://huggingface.co`. On `False`, on another issuer, or on a value that cannot be read: stop. There is no deploy, and the owner decides. |
| One commit | The authlib pin, the authlib line test, the end of `exclude-patterns: ["authlib"]` in the group `v2-minor-patch` of `.github/dependabot.yml`, and the value of that group in `tests/unit/test_dependabot_policy.py`. |
| After the HF deploy | The owner signs in one time. A sign-in that is in progress during the upgrade fails one time, so start it again. |

### The proofs before a deploy that bumps a name-matching library, dbt-duckdb, cryptography or zstandard

**Why.** The name-matching libraries are rapidfuzz, scikit-learn, sparse-dot-topn and unidecode. A lake stores their
output, and a moved pointer computes the SPADL of its matches again. dbt-duckdb builds every view and every dimension
table. cryptography and zstandard read every raw object. CI pins synthetic values only
(`tests/unit/test_raw_encryption.py`, `tests/unit/test_resolve_golden.py`, `tests/unit/test_dbt_materialisation.py`
and `tests/unit/test_dbt_visibility_carry.py`). No automated step forces the proofs, so the person who prepares the
deploy runs them. A bump of one of the named libraries needs all three proofs.

**The trees.** Make a proof folder on the host, outside each root of the install. It holds two trees: `<old>` is the
tree of the live release, and `<new>` is the tree to deploy. Check each file of a tree against its blob hash. Run
`uv sync --locked` in each tree, with the Python minor version of the live release.

**The call.** `<old or new>/.venv/bin/python -B <new>/scripts/compare_locks.py <subcommand>`. The option `-B` writes
no bytecode into a tree. Never use `uv run` in the live release. The tool writes nothing to a lake. A discovery query
of a compute step runs with the thread count and the memory limit of the saved config of the lake, as in a run. Each
other read has one thread.

**The live lake.** A command that opens the live lake keeps the root variables and `LAKEHOUSE_CREDENTIALS_FILE` of the
installed tasks. It sets `TMPDIR` and `LAKEHOUSE_DUCKDB_EXTENSION_DIR` to folders of the proof folder: the reader
makes its private temp folder under `TMPDIR`, and DuckDB takes its extensions from that extension folder, which the
rehearsal fills. It sets no `SILLY_KICKS_*` variable.

**Proof 1: the code part and the library part of the skip key.** Run `static-part --out <file>` under the interpreter
of the live release and under the interpreter of `<new>`. Then run `diff <file a> <file b>`. Pass: both files name
the same Python minor version, neither file holds a `SILLY_KICKS_*` variable, and each value is the same. Then no
stored key of the live lake changes because of the code or of a library.

**Proof 2: the name matching on every real name.** Run `candidates --out <file>` on the live lake, one time under
`<old>` and one time under `<new>`. Both must read the same published version of the lake. Then run `diff`. Pass: no
difference in any pair, score, layer, method or runner-up value. The command also prints the counts of the bands, the
links, the review queue and the hand decisions. With no band and no link, a library can change the review queue only.

**Proof 3: the rehearsal lake.** Do "The rehearsal lake" below. Pass: each step passes.

**The files and their validity.** The output files hold record ids and numbers, of private matches too, and no name.
The tool gives each the file mode of the owner only. They stay in the proof folder, and a session reads counts and
record ids only. That folder is removed when the first nightly is judged. A proof holds for one git tree id of `v2`.
For another tree, repeat the proofs. A difference stops the deploy, and it goes to the owner with the numbers.

**Before the deploy.**

1. Read `lakehouse status`. When the newest run that is not `skipped` is `running` or `interrupted`, it has no end.
   Stop: the owner decides whether the deploy waits for the next run.
2. Record the completeness that `lakehouse status` shows.
3. Run `backlog --out <file>` on the live lake. It records each pair of a match and a card of four kinds:

   | Kind | Name | The pair is of this kind when |
   |---|---|---|
   | 1 | `not settled` | the outcome of its newest visit is not `done` or `written` |
   | 2 | `not reached` | its newest visit is `done` or `written`, and a run that started after the run of that visit did not visit the pair |
   | 3 | `no visit` | a step would visit it, and no run did |
   | 4 | `follows SPADL` | it is `line_breaking` of a tracking match whose SPADL card is in the backlog and is not `empty` |

   For kind 2, each later run of `ops_runs` counts, also a run that visited no match. A run with the status `skipped`
   does not count. A run with visit records and no row in `ops_runs` counts too.
4. Read the lines that the command prints: `kind 1 (not settled): <n>`, `kind 2 (not reached): <n>`,
   `kind 3 (no visit): <n>`, `kind 4 (follows SPADL): <n>`, `all pairs: <m> (<n> in the backlog)`,
   `kind 2 that no step would visit now: <n>`, and then one line `<card> <state>: <n>` for each card and state.
5. Ask for the deploy. The request names the number of pairs of each kind, the number of all pairs, the number of
   kind 2 pairs that no step would visit now (no run can clear those), and the state of the newest run. A large kind 2
   makes the rule of the first nightly weak. The owner decides whether the deploy waits for a run that visits each
   match.

While a failure record of a run waits, `backlog` refuses with exit 2 and writes no file:
`refused: CompareError: a failed run waits for the next run to record it in ops_runs: <run id>[, <run id> ...]`. Let
the next run record it, then repeat the command.

**After the first nightly.** `computed --run <run id> --backlog <file>` prints one line for each visit that is not
`done`: `computed <match key> <card> <outcome>: <reason>[, <reason> ...]`.

- The reasons are `new match`, `changed source data`, `changed visibility`, `moved match pointer`,
  `moved team pointer`, `moved player pointer`, `moved competition pointer` and `backlog (<state>)`.
- A SPADL card has the match key of the provider, and a tracking card has the canonical match key. The reasons of a
  tracking card come from each record of its canonical match. The reasons of a SPADL card come from its own provider
  record alone. The IDSSE SPADL card is the one exception: its reasons come from each record of its canonical match.
- `no reason found` is a finding for the owner, because the static part was equal before the deploy. One known cause
  is a changed listing: it names no match, so the tool gives no reason for it, and the owner judges it.
- A match that passes only by a kind 2, 3 or 4 has the mark `(only by backlog kind <2, 3 or 4>)`. The line
  `only by backlog kind 2, 3 or 4: <n>` gives their count, for the owner to judge.
- The last line must be `each computed match has a reason: yes (0 of <n> have none)`. The lines
  `no (<m> of <n> have none)` and `no (the run recorded no visit)` go to the owner. Read the lines, not the exit code.
- The command refuses a backlog that is newer than the run.

### The rehearsal lake

**Why.** A copy of an encrypted lake does not open at another path, and `lakehouse relocate` refuses it. So the
commands of the product build a small lake of its own. `<proof>` is the proof folder. The first rehearsal used
`/Volumes/Development/lakehouse/dep2` on the Mac Mini (2026-12).

**The variables.** Every command of the rehearsal sets all of them, each `uv sync` too.

| Variable | Value |
|---|---|
| `LAKEHOUSE_LAKE_ROOT` | `<proof>/lake` |
| `LAKEHOUSE_RESTRICTED_ROOT` | `<proof>/lake-restricted`; it stays empty |
| `LAKEHOUSE_CONFIG_DIR` | `<proof>/config` |
| `LAKEHOUSE_CACHE_DIR` | `<proof>/cache`; without it a run writes the listing cache of the live install |
| `LAKEHOUSE_DUCKDB_EXTENSION_DIR` | `<proof>/duckdb-extensions` |
| `TMPDIR` | `<proof>/tmp` |
| `UV_CACHE_DIR` | `<proof>/uv-cache` |
| `UV_PYTHON_INSTALL_DIR` | `<proof>/uv-python` |
| `TZ` | one value, the zone of the host (the Mac: `America/New_York`); it enters a read hash, and each output file names it |
| `LAKEHOUSE_CREDENTIALS_FILE` | the path that the installed tasks name; no session reads that file |
| `SILLY_KICKS_*` | no variable of this form is set |

**No write outside.** The rehearsal uses public matches only. No command writes to the live lake, the live restricted
root, the live config folder, the live release or the cache folder of the live install. No command writes to a uv
folder outside `<proof>`, to a schedule or to a service. Four reads touch the live install: the task definitions (for
the path of the credentials file, the cache folder and the two tools), the listing of steps 1 and 8,
`lakehouse status` for the time rule, and the proofs 1 and 2 above.

**The time.** All steps run in one window with no live run. On the Mac no step starts between 07:30Z and the end of
the nightly of 08:00Z. `lakehouse status` of the live install shows the same last run before the first step and after
the last one.

**The key.** The rehearsal lake is encrypted with the key of the live lake. Each `lakehouse` command loads the key
from the credentials file itself, so no command names the key. `lakehouse init` must report
`encrypted: true`: the key reached the process. If it does not, stop and ask the owner. After the first run,
`<proof>/lake/catalog/CURRENT` must hold `encrypted: true`: the lake is encrypted.

**The settings**, with the `lakehouse` command of `<old>`. The profile `staging` keeps the raw archive, which a
reparse needs. The module `wyscout_public` takes a whole competition by default, so the rehearsal switches it off.

```bash
lakehouse init --lake <proof>/lake --restricted <proof>/lake-restricted --profile staging \
  --tool uv=<path of uv> --tool git=<path of git>
lakehouse config set modules.statsbomb_public.filter '[{"kind": "match", "match_ids": ["3869685", "3857254"]}]'
lakehouse config set modules.idsse_public.filter '[{"kind": "match", "match_ids": ["J03WPY"]}]'
lakehouse config set modules.skillcorner_public.filter '[{"kind": "match", "match_ids": ["1899585"]}]'
lakehouse config set modules.wyscout_public.active false
```

**The checks of a run.** Keep the output of each run in a file. After each run, do `lakehouse verify`,
`paths --root <proof>`, `run-check --run <run id> --log <file>` and `state --out <file>`.

- "No compute": each visit of the run has the outcome `done`, or `empty` where the same match and card was `empty` in
  the run before.
- "Each model is built": each dbt model has a `lakehouse.dbt.model` line with the state ok in the output of the run,
  and the run has no `dbt_failed` error.
- "Each relation reads": `state` reads each row of each relation. `lakehouse verify` alone does not show that,
  because it opens no data file.
- `run-check` exits 0 when it could read the run. So read its lines `no compute:`, `models built:` and
  `dbt failed:`, not the exit code.
- `state` writes six parts, and `diff` gives the result of each: part 1 (read hashes), part 2 (stored keys), part 3
  (bronze rows), part 4 (output rows), part 5 (dbt relations), part 6 (queue, links and pointers).

**The steps.**

| Step | Tree | Action | Pass |
|---|---|---|---|
| 1 | none | Record the bytes of the live `catalog/CURRENT`. List each file (size, time) of the live lake root, restricted root, config folder and lakehouse cache folder. | The record exists. |
| 2 | old | `init`, the settings, one `lakehouse run`, the checks. | `encrypted: true` in `CURRENT`; each dimension table has more than 10 rows and has data files. |
| 3 | old | State 1. | The file exists. |
| 4 | new | One `lakehouse run`, the checks, state 2. | Each model is built; no compute; state 2 equals state 1 in the parts 1 to 6; each relation reads. |
| 5 | new | `lakehouse reparse --match <provider>:<id>` for each of the four matches, state 3. | Each reparse reads its raw object, which the old lock wrote; parts 3 and 4 equal those of state 2; the SPADL step of the provider computes each match one time; no other step computes. |
| 6 | new | Add a fifth public match with tracking data to its filter; `backlog --out <file>`; one `lakehouse run`, the checks, state 4; `computed` on that run. | Each step that applies computes the fifth match; no step computes another match; each model is built; each relation reads. In the output of `computed`, no line reads `no reason found`; each listed visit of the fifth match has the reason `new match`; each other listed visit is an `empty` visit of a match and card that was `empty` in the run before, which the backlog names (kind 1, `backlog (empty)`). |
| 7 | old | One `lakehouse run`, the checks, state 5; then a reparse of the fifth match, state 6. | Each model is built; no compute; state 5 equals state 4 in the parts 1 to 6; each relation reads; the reparse reads the raw object that the new lock wrote; parts 3 and 4 of state 6 equal those of state 5; the SPADL step computes the match one time. |
| 8 | none | Repeat step 1. | Each byte of `CURRENT` and each line of the list is equal. |

Step 1 and step 8 read the content of `CURRENT` only. Of each other file they read the path, the size and the time.

**The limits.** A reparse writes new audit values, and the SPADL key hashes them. So after a reparse only the parts 3
and 4 are compared. Step 7 proves the direction of a rollback. A new lake has no link and no band, so the proof on
real names is `candidates` on the live lake (proof 2 above).

Part 5 can also differ while each stored value is equal, and also under one lock. The view `fct_tracking_metrics`
has two columns that depend on the order of the stored rows. `mean_controlled_fraction` is an average of doubles, so
its last digits depend on that order. `modal_position` is an `arg_max`, so it depends on that order where two labels
of a player tie for the highest count. `state` reads with one DuckDB thread, and that makes two reads of one
published version equal. One thread does not make the hash of this view independent of the stored row order: probes
with one lock and one thread gave other values for equal rows in another order (2026-12-26, 2026-12-27).

On 2026-12-26 this hash differed between the states 2 and 3, and no other relation of part 5 differed. Parts 3 and 4
of the two states were equal, and the lake had no player with two labels that tie for the highest count. The bronze
rows of the two states do not come from one lock. The old lock wrote each bronze row of state 2 in step 2: the run of
step 4 parses no unchanged match again, and it computes nothing. Each reparse of step 5 parses its match again, with
the new lock. So this pair does not show what changed the row order: the rewrite, or a new library.

The steps 4 and 7 compare two states with no reparse between them, and on 2026-12-26 the states 1 and 2 were equal
in each part. So these two steps require part 5 to be equal, and a difference there stops the rehearsal, also when
it is in this view alone.

**The end.** A step that does not pass stops the rehearsal, and the result goes to the owner before any fix. `<proof>`
is removed when the first nightly is judged, after a listing and with the owner's yes.

## Compute delegation to HF Jobs (ADR-023)

A run can compute its stale tracking matches in parallel HF Jobs (`delegate.mode: hf`). The default is `off` on
every install kind: a run then computes each match itself, as before. The delegation changes where a match is
computed, never what a lake holds. The run that holds the lease is the only writer, a job holds no token, and a
result is served only under a passed comparison of its class. ADR-023 has the decision; the delegation spec
(`docs/specs/2026-12-29-v2-compute-delegation-design.md`) has the design.

**What a run with `mode: hf` does.** For the frame group (`pitch_control`, `shape_graphs`) in layer 1 and for
`line_breaking` in layer 2 the run opens one fan-out. It plans the stale matches, uploads the stored input of each
match that the bucket does not hold yet, starts jobs, and takes the results back. It computes the smallest match of
each provider and unit form itself and compares the rows. A match that the jobs did not give in time is computed by
the run, as with `mode: off`. With fewer than `delegate.min_matches` matches that need a job, no job starts and
nothing is uploaded: that is the state of a quiet night. `lakehouse reparse` delegates as a run does: it runs the
calc layer with the same settings, so a reparse that makes many matches stale starts jobs.

**The settings** are the block `delegate` of the saved config. `lakehouse config set <key> <value>` changes each one,
and a lake keeps the values of its saved config.

| Setting | Default | Meaning |
|---|---|---|
| `delegate.mode` | `off` | `off`: the run computes each match. `hf`: the run delegates; the namespace and the bucket must be set first. |
| `delegate.min_matches` | 4 | A fan-out starts jobs only when at least this many matches need a job. |
| `delegate.hf.namespace` | none | The HF namespace that runs the jobs and owns the staging bucket. |
| `delegate.hf.bucket` | none | The one private staging bucket of this lake, without the namespace. |
| `delegate.hf.flavor` | `cpu-upgrade` | The hardware of a job. `cpu-upgrade` has 8 cores and 32 GB. |
| `delegate.hf.max_jobs` | 12 | The most jobs of one fan-out (owner decision P8; 25 is the value to test later). |
| `delegate.hf.account_jobs_cap` | 40 | A launch counts every active job of the namespace, of any program, and stays at or below this number (49 goes with 25 jobs). |
| `delegate.hf.job_timeout_seconds` | 7200 | The longest time limit of a job. A job gets twice its predicted time plus 10 minutes, and at least 20 minutes. |
| `delegate.hf.scheduling_timeout_seconds` | 600 | A job that does not start in this time ends, and the run computes its units. |
| `delegate.hf.stage_seconds` | 1800 | The upload budget of one fan-out. The run computes the matches that are not staged then, and the next run goes on with the upload. |
| `delegate.hf.api_outage_seconds` | 600 | A job API or a store that gives no answer for this time ends the fan-out. |
| `delegate.hf.storage_limit_bytes` | 1000000000000 | The storage of the account. A fan-out stops when the use, the planned upload and 20 GB are above it. |
| `delegate.hf.layer_time_share` | 0.5 | The share of the time to the soft deadline of a layer that a fan-out can use. The run keeps the other share. |
| `delegate.hf.fanout_seconds` | 7200 | The longest time of one fan-out. When it ends, the fan-out waits no more; its jobs go on, and the next run takes their results. |

**What the operator sees.** `lakehouse status` has a part "Delegation" for the newest run: the mode, and for each
fan-out its counts, its job spend, each error kind with its count, and a block if one is set. A spend that is not
final reads "at most": a job has no recorded end yet, so its cost counts up to its time limit. A spend reads "not
known" when a job has no recorded rate or time limit. The AI/ML Workflows
page shows "in a job" for a match whose rows came from jobs. That page, and the spend line of a run on Monitoring,
Runs and the public page, name the job spend beside the process cost. `docs/ops/troubleshooting.md` has one row for
each error kind of the delegation.

**After a deploy of this release, the new cells of the pages read `not recorded` until the first run of the new
release.** The web process reads the views that the run of the release before built, and those views have no column
for the new cells. The first run of the new release builds the views again. That text is no fault.

**The staging bucket.** Each lake has one private bucket in the namespace that runs the jobs. It holds the stored
input of each tracking match (bronze rows, with names of persons and native ids, for public and for private
matches), the code archive of the release, and the results of the jobs. Before every upload and every launch the
run reads the privacy of the bucket, and it stops when the bucket is not private. The bucket root holds an owner
mark with the id of its lake (`delegate/identity.json` in the lake root). A run of another lake stops there. The
mark does not tell a lake from its copy, because a copy has the id of its source: **a copy of a lake needs its own
bucket.** Two lakes on one bucket delete the files of each other and cancel the jobs of each other. A stored input
stays while it is current, so a match is uploaded one time; each fan-out deletes what is not current.

**`lakehouse delegate prove`** is the acceptance tool. It computes chosen matches in jobs and compares the joined
rows with the rows that the lake holds: `--sample` takes the match with the fewest and the match with the most
player rows of each provider, `--all` takes every match, and `--match <key>` takes one match (repeatable). It
holds the run lease for its time, so a scheduled run that starts then is skipped, and with a run in progress it
ends with exit code 3. It writes no row to the lake. At its end it cancels each job that has not ended, waits for
the ends, and deletes its own folder of the bucket. It makes
the lake id when the lake has none, and it writes the owner mark. Each setting of the block has an option of the
command (`--namespace`, `--bucket`, `--max-jobs` and so on), and the command saves no setting. Its first line is
`planning`: it hashes the inputs of every match first, which takes 8 to 9 minutes for 169 matches on the Mac Mini.

**`lakehouse delegate purge`** deletes every staged object of the lake's bucket, with the blocks and the owner
mark, after the operator types the name of the bucket. It cancels the active jobs of the lake first and waits for their
ends, because a job can write into the bucket until it has ended. The next
fan-out uploads each stored input again. **`lakehouse delegate purge --blocks`** deletes only the blocks. A block
stops the delegation of one step for one release after a failed comparison or a refused key, so the run computes
that step itself. Correct the cause that `lakehouse status` shows, then delete the block. A bucket whose owner mark
names another lake stops both commands, and nothing is deleted.

Both commands ask a port that gives no answer again, for at most `delegate.hf.api_outage_seconds`, and each wait
prints a line `waiting`. They wait the same time at most for the end of a cancelled job. The line `left` names what
is still there, and a job whose end was not seen: such a job can still write. It also names a launch of a proof that
had no answer, because its job can still start. The command fails then (exit code 1). Run `lakehouse delegate purge`
after that job has ended.

### Delegation: a first use

The install runs a release with the delegation (0.5.0 or later). Each bucket, token and job is the owner's: see
"Secrets are owner-only" and "Deploy is an outward action" below.

1. **(owner) The bucket.** Make one private bucket for this lake in the namespace that runs the jobs, with the
   owner's HF login: `HfApi().create_bucket("<namespace>/<bucket>", private=True)`. Use a bucket of its own for each
   lake, and never a bucket of a lake (`lake`, `restricted`).
2. **(owner) The two tokens.** Add two names to the credentials file of the install, in the form of
   `deploy/credentials.example`. `LAKEHOUSE_HF_JOBS_TOKEN` is the launch token: it starts, reads and cancels the
   jobs, and it reads the storage use of the namespace. In a personal namespace only a classic `write` token manages
   jobs. `LAKEHOUSE_HF_STAGING_TOKEN` is the staging token: a fine-grained token with Write on the one staging
   bucket. In the interim the same classic value can stand under both names; `doctor --hf` then warns.
3. **The settings.** `lakehouse config set delegate.hf.namespace <namespace>`, then
   `lakehouse config set delegate.hf.bucket <bucket>`, then `lakehouse config set delegate.mode hf`. The last one is
   refused while the namespace or the bucket is not set.
4. **The checks.** `lakehouse doctor` runs `delegate.config`: the mode, the settings and the two secret names
   agree. `lakehouse doctor --hf` runs `hf.staging`: the bucket exists and is private, its owner mark names this
   lake or is absent, no step is blocked, the staging token writes, lists and deletes a probe object, and the
   launch token reads the job list.
5. **The proof.** `lakehouse delegate prove --sample` computes the smallest and the largest match of each provider
   in jobs and compares them with the rows of the lake. It starts jobs and uploads match data, so it needs the
   owner's go. Exit code 0 says that each row is equal by the rule of ADR-023.

The next scheduled run delegates. A run never depends on the proof: it compares each class of result in each
fan-out before it serves one.

### Delegation: the deploy order

A release reads its credentials file at every start and refuses a name that it does not know, and it refuses a
saved config with a key that it does not know. So the order matters for an install that runs a release before
0.5.0.

1. **The release.** `lakehouse deploy <host>` brings a release with the delegation, and `doctor` passes on the
   install. The saved config and the credentials file do not change in this step.
2. **(owner) The staging token.** Only now add `LAKEHOUSE_HF_STAGING_TOKEN` to the credentials file of the install.
   `LAKEHOUSE_HF_JOBS_TOKEN` is a name that each release knows, so it can be there earlier. The same rule holds for
   the credentials file of a workstation: each `lakehouse` command of each checkout loads it.
3. **The settings.** Save the keys of the block as in "Delegation: a first use", and last
   `lakehouse config set delegate.mode hf`.

A proof before the deploy (the runs of the delegation spec §5.3) changes neither file of the install. It runs the
code of the branch from a scratch folder, takes each setting as an option, and reads a credentials file of its own
that `LAKEHOUSE_CREDENTIALS_FILE` names for the proof command only.

### Delegation: the rollback order

A rollback to a release before 0.5.0 needs these steps first, in this order. Without them the older release does
not start: it refuses the saved config or the credentials file.

1. **The mode.** `lakehouse config set delegate.mode off`. The next run starts no job. Jobs that still run end at
   their own time limits. If nothing of the bucket is to stay, `lakehouse delegate purge` cancels them and empties
   the bucket. Run it in this step: it reads the name of the bucket from the saved config.
2. **The config without the block.** `lakehouse config prune --block delegate` saves the config without the
   `delegate` block, as a new version. It is refused while the mode is `hf`. The values of the block stay in the
   config history (`config/history/` in the lake root). Save no config after this step, on the command line or on
   a page, until the older release runs: each save of this release writes the block again.
3. **(owner) The credentials file without the staging token.** Take the line `LAKEHOUSE_HF_STAGING_TOKEN` out of
   the credentials file of the install.
4. **The older release.** `lakehouse deploy <host> --rollback`.

The lake keeps what the release wrote: the four `ops_delegate_*` tables, the lake id, and the rows that the jobs
computed, which are the rows of a local run. An older release reads none of the four tables and not the lake id.
The bucket keeps its objects until a purge. Tests hold the two refusals and the prune
(`tests/unit/test_config_prune_block.py`). This rollback has no rehearsal on a real install.

### Delegation: the HF install

The HF install runs with `mode: off` until its next deploy, which the owner schedules (owner decision P14). Its
scheduled job is then the coordinator of the HF lake, with the same code and the same settings as a local install.
The steps for that deploy:

1. **(owner) Test a fine-grained Jobs token first.** A fine-grained token has a Jobs permission only for an
   organisation ("HF credentials and token scopes"). If such a token can launch, read and cancel the jobs of the
   delegation, it is the launch token of every install. Until that is proven, the classic `write` token is the
   interim (owner decisions P9 and P15).
2. **(owner) The bucket**, as in "Delegation: a first use": one private staging bucket for the HF lake.
3. **(owner) The scheduled job again.** A job gets its secrets when it is made, so the owner makes the scheduled
   job again with two more secrets, `LAKEHOUSE_HF_JOBS_TOKEN` and `LAKEHOUSE_HF_STAGING_TOKEN` ("Job image and
   scheduled job"). No worker job of a fan-out gets a secret.
4. **The settings**, with a one-off job on the Job image: the namespace, the bucket, then `delegate.mode hf`.
5. **The checks.** `lakehouse doctor --hf` from a workstation whose hosts file names the HF install. Its check
   `hf.staging` reads the saved config of the HF lake and proves the bucket with the two tokens of the workstation's
   credentials file.
6. **The proof.** `lakehouse delegate prove --sample` as a one-off job on the Job image, with the gateway key and the
   two tokens among its secrets. The command holds the run lease and opens a working catalog, so on HF it stops with
   exit code 2 outside such a job.

A purge of the HF install is a one-off job too, for the same reason. A job has no keyboard, so the name of the
bucket comes from a pipe:

```sh
sh -c "echo <bucket> | python -m lakehouse.mask -- lakehouse delegate purge"
```

A comparison computes one small match of each provider on the coordinator. On `cpu-basic` that can take about an
hour for the three providers, in each fan-out that has work for all three.

## Live HF test tiers (`tests/hf`)

The session runs the live HF tier itself, with the owner's go for the jobs; read "HF credentials and token scopes"
first. The tier runs on the test image `karstenskyt/jobs-test`, which holds the tree under test (its upload is an
outward action with its own go), against the test buckets.

- **Upload the test image:** stage the tree with the job image's own stage (`lakehouse.deploy.hf._stage(archive,
  "job", folder)`, the same files as `karstenskyt/jobs`), then `HfApi().upload_folder(repo_id="karstenskyt/jobs-test",
  repo_type="space", folder_path=<stage>, delete_patterns=["**"])` with the owner's HF login on the workstation
  (`HfApi()` with no token: the `HF_TOKEN` of the environment, or the saved login). The deploy token cannot do it: its
  scope is the two production Spaces only. Poll as for the job image until `RUNTIME_ERROR` says "no lake root
  configured".
- **What the image holds:** the work folder of the job image has `src`, `dbt`, `tests`, `scripts`, `pyproject.toml`
  and `uv.lock`: what the stage of the deploy keeps and the `COPY` lines of `deploy/job/Dockerfile` take. It has no
  `deploy/` and no `docs/`. Pytest imports each test file of the image before it selects by mark. So a test file,
  or a helper that it imports, that needs another file of the tree at import stops both tiers before a test runs
  (2026-12-27: `Interrupted: 5 errors during collection`). `tests/unit/test_job_image_collects.py` makes that
  folder from the tree and collects it.
- **Where the secrets come from:** the workstation's credentials file holds `HF_LAKE_TEST` and
  `LAKEHOUSE_HF_JOBS_TOKEN`; the hf_job `HF_TOKEN` is the owner's HF login. The test S3 pair (`HF_S3_ACCESS_KEY_ID`,
  `HF_S3_SECRET_ACCESS_KEY`) stays in the owner's `D:\Development\lakehouse.env`, never in the workstation's
  credentials file: every workstation `lakehouse` command loads that file, and a gateway key in the environment makes
  each HF lake open demand the S3 paths ("gateway credentials are set ..."). The launch reads them in its own process
  and prints no value.

- **Check the test token first:** `uv run python scripts/check_hf_token.py space --read-only --token-env HF_LAKE_TEST
  --lake luxury-lakehouse/lake-test --restricted luxury-lakehouse/restricted-test --control
  luxury-lakehouse/lake-test-control`.
- **Start both jobs together** (the hf_space reader needs the hf_job writer), `cpu-basic`, with the command
  `sh -c "cd /home/app/app && python -m lakehouse.mask -- pytest -m 'hf and hf_job' -v -p no:cacheprovider"` (and
  `'hf and hf_space'`). Each took about 3.5 minutes (2026-11-30: hf_job 23 of 23, hf_space 6 of 6).
- **hf_job environment:** `LAKEHOUSE_LAKE_ROOT=hf://buckets/luxury-lakehouse/lake-test`,
  `LAKEHOUSE_RESTRICTED_ROOT=hf://buckets/luxury-lakehouse/restricted-test`,
  `LAKEHOUSE_LAKE_S3_PATH=s3://luxury-lakehouse/lake-test`, `LAKEHOUSE_RESTRICTED_S3_PATH=s3://luxury-lakehouse/restricted-test`,
  `LAKEHOUSE_CONTROL_REPO=luxury-lakehouse/lake-test-control` (it must equal `<lake bucket>-control` when gateway keys
  are set), and `LAKEHOUSE_HF_TEST_LAKE=1` (the committing tests refuse without it and without `*-test` roots).
  Secrets: `HF_TOKEN` (Write on the three test resources), `HF_S3_ACCESS_KEY_ID` and `HF_S3_SECRET_ACCESS_KEY`. <!-- pragma: allowlist secret -->
- **hf_space environment:** the two test roots and `LAKEHOUSE_HF_TEST_SCHEDULED_JOB_ID=6ae675bc0e0338d1bb7d4976`, a
  throwaway scheduled job (`python:3.12-slim`, `python -c "import time; time.sleep(600)"`, secret name
  `LAKEHOUSE_TEST_SECRET`) that the test triggers, cancels and suspends again. Secrets: `HF_TOKEN` = the value of <!-- pragma: allowlist secret -->
  `HF_LAKE_TEST` (fine-grained, Write on `lake-test` only) and `LAKEHOUSE_HF_JOBS_TOKEN` (the schedule test needs it).
- **Launch with the Python API, not the CLI:** `HfApi().run_job(image="hf.co/spaces/karstenskyt/jobs-test",
  command=[...], env={...}, secrets={name: value})`, with each value from the workstation's credentials file, read in
  the process only. The CLI's `--secrets HF_TOKEN` takes the shell's `HF_TOKEN`, which also authenticates the CLI, so
  the test-lake token cannot go in by name.
- **Rebuild the test lake** after a bronze-shape change (ADR-018), with the owner's go: delete every file of the two
  test buckets (`HfApi.batch_bucket_files(bucket, delete=[...])`) and keep `lake-test-control`. The symptom is a dbt
  failure of the run test (2026-11-30: a Binder Error on `frame_rate` in `fct_match_params`).
- **The `hf_launch` tier** (`tests/hf/test_delegate_job_hf_live.py`, ADR-023) does not run in a job. It launches two
  real worker jobs of the compute delegation from the machine that runs it, with synthetic data, in a scratch
  bucket: the first job runs to its end, and the second is cancelled at once. It needs the owner's go for the two
  jobs and for the bucket, each time. It reads `LAKEHOUSE_HF_JOBS_TOKEN` and `LAKEHOUSE_HF_STAGING_TOKEN`, and the
  variables `LAKEHOUSE_DELEGATE_TEST_NAMESPACE` and `LAKEHOUSE_DELEGATE_TEST_BUCKET` name the scratch bucket, which
  must be private and must hold no owner mark. Set the variables for that one command only. The command is
  `pytest tests/hf/test_delegate_job_hf_live.py -m "hf and hf_launch"`. The test deletes each object that it wrote
  and writes one record file, `delegate-two-real-jobs.json`, in the base folder of the pytest session, or in the
  file that `LAKEHOUSE_DELEGATE_TEST_RECORD` names. The record holds the states of the jobs, the log lines of the
  worker, and each file that the Hub client wrote to the disk of the machine during an upload and a read.

## Secrets are owner-only

The operator account password and every Space or Job secret are secret values. The owner sets them in the
owner's own terminal or the HF settings UI. A development session never reads, prints, types or forwards a
secret value, and never sets one through a peer session.

## Deploy is an outward action

Creating or deploying the Space, a bucket, or the scheduled job needs the owner's explicit approval each time
(design: "The owner names the Space, bucket and job before deploy").
