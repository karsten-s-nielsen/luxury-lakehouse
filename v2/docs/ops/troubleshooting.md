# v2 Ops troubleshooting

Problem → cause → fix for the failures seen in setup and operation. For the full deploy procedure and the credential
scopes, see `deploy.md`.

## Hugging Face Space and tokens

| Symptom | Cause | Fix |
| --- | --- | --- |
| Settings page shows `403 Forbidden ... missing permissions: job.read ... /scheduled-jobs/...` | The job-control token (`LAKEHOUSE_HF_JOBS_TOKEN`) is missing, or it is a fine-grained token (fine-grained cannot manage a personal-namespace job) | Set the Space secret `LAKEHOUSE_HF_JOBS_TOKEN` to a classic **write-role** token. Verify: `uv run python scripts/check_hf_token.py jobs --token-env LAKEHOUSE_HF_JOBS_TOKEN --job-id <id>` |
| Settings shows the config but the schedule section reads "Schedule status unavailable" | Same as above — the schedule read was refused | Fix the token as above. The rest of Settings still renders by design; only the schedule section is affected |
| A token check or `whoami` returns `401 Invalid user token` | The token value is wrong — a truncated or mis-pasted copy, or a revoked token | Re-copy the token value exactly and set it again. A valid HF token is `hf_` + 34 characters |
| `check_hf_token.py space` fails: "reads the restricted bucket; it must be denied" | The token is a role token (read/write) or org-wide, not lake-only | Create a **fine-grained** token scoped to the `luxury-lakehouse/lake` bucket only, Write |
| `check_hf_token.py` prints `RESULT: INCONCLUSIVE` (exit 2) | A probe hit a 5xx, a timeout or a network error — not a denial, so the run proves nothing | Re-run. A real denial is HTTP 401/403/404 |
| The Space stays on an old build after an upload | HF rebuilds asynchronously | Poll `HfApi().get_space_runtime("karstenskyt/ops").stage` until `RUNNING`; confirm `.raw["sha"]` matches the upload commit |
| A newly set Space secret has no effect | The running container keeps the old environment | `HfApi().restart_space(repo_id="karstenskyt/ops")`, then poll to `RUNNING` |
| Local sign-in returns `CSRF token missing or wrong` | A stale session cookie — cookies ignore the port, so two local instances on different ports share one cookie | Reload `/signin` (it issues a fresh CSRF token) and submit again; or clear the site cookie |

## Job image and scheduled job

| Symptom | Cause | Fix |
| --- | --- | --- |
| The Job Space reports `RUNTIME_ERROR` | Expected: the Job image's command is the ingest run, so the Space cannot boot as a web app | Not a failure. `RUNTIME_ERROR` means the image built. Use it as a Job image only |
| The Job Space reports `CONFIG_ERROR` | The upload stage had no `README.md`, so HF lost the front matter (`delete_patterns=["**"]` mirrors the stage) | Keep `deploy/job/README.md` in the stage and re-upload |
| A run stops at once with a configuration error (exit 2) naming an S3 path | `LAKEHOUSE_*_S3_PATH` is the wrong form, or does not match its `hf://` root | Use `s3://<namespace>/<name>` — e.g. `s3://luxury-lakehouse/lake`. `s3://lake` and `s3://<ns>--<name>` fail with `NoSuchBucket` / "Missing namespace in request path" |
| A run exits 3 "Skipped" | Another run holds the single-writer lease | Wait for that run to finish, then retry |
| A run on `cpu-basic` is killed near 2 hours | A cold full public ingest needs more than 2 hours | Always pass `--timeout` (production uses `--timeout 21600`). A stopped run resumes: the next run skips committed matches |
| `hf jobs logs` crashes on Windows (console codec error) | The Windows console codec cannot encode the log bytes | `PYTHONIOENCODING=utf-8 hf jobs logs <namespace>/<id> > <file>` |
| A changed job env or secret does not take effect | HF has no in-place edit for a scheduled job's env/secrets | Recreate the job (delete + `hf jobs scheduled run`), then repoint `LAKEHOUSE_HF_SCHEDULED_JOB_ID` (deploy.md, "Job image and scheduled job") |

## Local and lake

| Symptom | Cause | Fix |
| --- | --- | --- |
| A command stops with a missing-root error and writes nothing | The lake folder is unreachable (a disconnected drive), or no source named a root | Reconnect the drive, or pass `--lake` / set `LAKEHOUSE_LAKE_ROOT` (see `README.md`, "Where the lake lives") |
| After moving a lake, paths are wrong | The catalog still holds the old file paths | `uv run lakehouse relocate --from <old root> --to <new root>`; on an install, all the steps of deploy.md, "Move a lake" |
| macOS: a scheduled run stays `running` for hours, its log stops after one step, and its process uses no CPU | A macOS privacy dialog holds the run: something read a folder that macOS protects (a network volume, `/home`, `Desktop`, `Documents`). A release before 0.3.2 started its tasks in `/` without `-P`, so dbt's plugin scan listed `/home` (owner decision O16) | Confirm: `/usr/bin/log show --style compact --last 1d --predicate 'process == "tccd"' \| grep -E "AUTHREQ_PROMPTING\|AUTHREQ_RESULT"` shows `AUTHREQ_PROMPTING` for the run's `python3.12` and no result. Deploy 0.3.2 or later and re-stage the task (deploy.md); to end the held run now, answer the dialog on the Mac's screen ("Don't Allow": the lake needs no such folder) |
| `lakehouse status` shows matches of a compute step as `outdated` | The stored result of each such match is from other code, other library versions or another backend than the step's newest run. A deploy that changes the code of a compute step has this effect | None: the next runs compute these matches again, and the count goes down. After a deploy the count shows from the first finished run of the new release |

## A file open that the operating system interrupted

On macOS the open of a file on an external volume can fail with "Interrupted system call" (`EINTR`), although the file
is whole and allowed. This happens when the privacy check of the volume gets no answer in time. DuckDB does not repeat
such an open, so a run does (local-install spec §6.5, owner decision O20):

- A compute step tries three operations again, after 1 s and after 5 s: the visit of a match, the visibility lookup of
  a match, and the query that finds its matches.
- The attach of the working copy is tried again with the same waits.
- A dbt build runs once more after 5 s, when each of its failed models failed with this error.

A repeat does not fail the run. Each operation that an interrupted open made wait leaves one warning of kind
`interrupted_open` in `ops_errors` and one line at WARNING in the run's log (`<log folder>/schedule.log` or
`button-runs.log`). The line says that a file open was interrupted. Its `error` field holds the text of the first such
error with the path of the file, and its `tries` field holds the number of tries. When the last try is interrupted too,
the operation fails with its own error, and the warning is there as well. The attach is the exception: it leaves the log
line only, because a warning needs the attached working copy.

| Symptom | Cause | Fix |
| --- | --- | --- |
| `lakehouse doctor`: `runs.last` warns that operations of the last run met an interrupted file open, and that run ended ok | The operating system interrupted an open. A later try was good, or the compute deadline of the run came first and the match is `deferred` to the next run | None for a few: the run lost nothing. The check is `ok` again after a run with no such warning |
| The count that `runs.last` gives grows from run to run | The volume of the lake or the operating system gets worse | Read the `error` field of the WARNING lines for the paths. When they are on one volume, check that volume and its connection before a run fails |
| A run ends `failed`, and its reason in `lakehouse status` holds "Interrupted system call" | Every try was interrupted (three tries for the visit of a match, for a visibility lookup, for the query of a step and for the attach of the working copy; two builds for dbt), or the open was in a part that a run does not try again (a bronze write, a commit, and the phases listing, ingest, resolution and maintenance) | None for one run: the next run does that work again. `runs.last` fails with the reason. It gives a count only for the operations that leave a warning: the attach and a part that a run does not try again leave none. When each run fails so, use the row above |

## `lakehouse doctor` checks

`lakehouse doctor` runs the local checks and `lakehouse doctor --hf` the HF checks; each failed or warned check prints
its fix. This table gives each check id, what it proves, and the fix when it fails. `--json` gives one object per
check; the exit code is 1 when a check fails.

| Check | What it proves | Fix when it fails |
| --- | --- | --- |
| `install.code` | The release behind `current` is the build that its `BUILD.json` and the install manifest name | From a workstation: `lakehouse deploy <host> --commit <commit>`. A damaged release in use is switched away first (`--rollback`, or a deploy of another commit) |
| `install.venv` | The release's virtual environment matches `uv.lock` (`uv sync --locked --check` with the manifest's `uv`) | `cd <release> && <uv> sync --locked`; a `uv` without `--check` needs 0.9.28 or later (`<uv> self update`) |
| `lake.roots` | The lake and the restricted roots are folders | Mount the volume that holds them; after a move, `lakehouse relocate --from <old root> --to <new root>` and the other steps of deploy.md, "Move a lake" |
| `lake.catalog` | `CURRENT` reads, its roots match, and the encryption matches the key | A missing key: add `LAKEHOUSE_ENCRYPTION_KEY` to the credentials file; a key for an unencrypted lake: remove it; moved roots: `lakehouse relocate --from <old root> --to <new root>` (deploy.md, "Move a lake") |
| `secrets.file` | The credentials file passes its checks and holds the secrets that the lake and the active modules need | Edit the file in the form of `deploy/credentials.example`; add the missing names; move it off the lake's volume where another volume exists |
| `pining.listing` | The pining token lists each active pining module | Check `PINING_FOR_THE_DATA_TOKEN` in the credentials file |
| `schedule.task` | The OS task is current, its last start ended ok, and its next run is known | `lakehouse schedule install`: on macOS in system mode it applies the LaunchDaemon through the root helper (check `root.helper`); on Linux and Windows in system mode it prints the `sudo` commands. Read `<log folder>/schedule.log`. A last exit code 78 (`EX_CONFIG`): launchd could not start the task, so it wrote no log; `/usr/bin/log show --last 1d --style compact --predicate 'eventMessage CONTAINS "lakehouse-v2-ingestion"'` shows launchd's reason. On macOS, `"root": "stale"` with `the old job is still being removed` (the helper's exit 75): launchd still held the old job after the helper's wait (O18); run `lakehouse schedule install` again. `"root": "stale"` with `launchd refused the job`: the helper's line gives launchd's reason |
| `service.web` | The web service is current, runs, answers `GET /signin`, and does not loop | `lakehouse service install`; `lakehouse service status`; read `<log folder>/web.log` and the native log, on macOS `~/Library/Logs/lakehouse/lakehouse-v2-web.native.log` of the run-as account. A last exit code 78 (`EX_CONFIG`): launchd could not start the service; the same `log show` command with `lakehouse-v2-web` shows launchd's reason. On macOS, `lakehouse service install` applies the service through the root helper; a `"root": "stale"` result reads as for `schedule.task`, and until an install applies it, no web service is loaded |
| `schedule.preflight` | A run with the task's environment gets as far as the lease | `lakehouse run --preflight` with the task's environment names the step that fails |
| `lake.lease` | No lease is live, or a known run or deploy holds it | An unreadable newest generation frees itself after the lease time and its grace (12 minutes); if it stays, look at `runs/lease/` in the lake |
| `runs.last` | The last scheduled and the last button run ended ok, with no warning of an interrupted file open | The detail gives the reason of a failed run: its first error (`lakehouse status` gives it for each run). Read `<log folder>/schedule.log` or `button-runs.log`; `lakehouse run --preflight` names a step that fails. For the warning of an interrupted file open, see troubleshooting.md, "A file open that the operating system interrupted" |
| `runs.failures` | No failure record older than the last good run waits | `lakehouse run` folds the records into the history; if they stay, look at `runs/failed/` in the lake |
| `host.limits` | The open-file limit, the DuckDB extension folder and the free space on the lake's volume | Raise the open-file limit to 4,096 or more (deploy.md); create the extension folder; free space |
| `account.operator` | The operator account exists | **(owner)** `lakehouse account create <name>` |
| `service.secrets_age` | The web process started after the last change of the credentials file | `lakehouse service restart` |
| `config.retired_keys` | The saved config holds no retired key | **(owner's go, per lake)** `lakehouse config prune` |
| `service.hold` | No hold file is left without a deploy or restart in progress | When no deploy or restart runs (`lakehouse service status`), remove the hold file that the check names |
| `root.helper` | macOS system mode: the root helper is the release's (its SHA-256), it and each folder above it belong to root with no write for group or other, `/private/var/db/lakehouse-launchd` is `root:wheel` `0700`, and `sudo -n -l` allows the helper for the run-as account without `SETENV` and with its `!env_keep` default (skipped on other systems and in user mode) | **(owner)** On the workstation, from `v2/`: `uv run lakehouse deploy <host> --root-setup`, then the Mac's password at the `sudo` prompt (deploy.md, "The root helper (macOS)"). After a release that changes the helper, run it again with that release's commit |
| `hf.space` | The ops Space runs, and both Spaces run the build of `main` | `lakehouse deploy hf-space --confirm <id>` and `lakehouse deploy hf-job --confirm <id>`, each with the owner's go |
| `hf.schedule` | The scheduled job exists, the ops Space variable names it, and it is not suspended | Set `LAKEHOUSE_HF_SCHEDULED_JOB_ID` in the Space; resume a suspended job once its image builds |
| `hf.last_job` | The last scheduled job did not fail | Read the job's log: `hf jobs logs <namespace>/<job id>` |
| `hf.variables` | The Space holds the variables of its contract | Set the missing variables (deploy.md, "Space configuration"); check the secret names by hand: the HF API lists none |
| `hf.bucket` | The lake bucket answers a read with `HF_TOKEN` | Check `HF_TOKEN` in the workstation's credentials file (`scripts/check_hf_token.py`) |
| `hf.retired_keys` | The saved config of the HF lake holds no retired key | **(owner's go)** `lakehouse --lake hf://buckets/<lake bucket> --restricted hf://buckets/<restricted bucket> config prune` |

A check whose token is missing is `skip` and names the token; add it to the workstation's credentials file.

**After a change of a secret.** The scheduled run reads the credentials file at each start. The web process reads it
when it starts: run `lakehouse service restart` after an edit of the file (`service.secrets_age` warns until then). On
HF, a newly set Space secret needs a Space restart (the table "Hugging Face Space and tokens" above).

**After a deploy on Windows.** The web process runs the new release at once, but the wrapper keeps the code of its
start (spec §8, owner decision O6). When a release changes the wrapper (`lakehouse.mask` and the modules it imports),
run `lakehouse service install`: it ends the running wrapper, waits until the task no longer runs, and runs the task
again. A log-off or a reboot is never needed. When it stops with "the web service still runs", run the
`schtasks /End` command that it names, then `lakehouse service install` again.
