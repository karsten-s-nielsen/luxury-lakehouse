# v2: each request to the Hugging Face Hub has a time limit, design

**Status:** APPROVED by the owner, revision 4 (2027-01-01), with Q1 to Q4 as recommended. Reviewers A and B
approved it in round 4.

**Spec owner:** Karsten. **Author session:** `lakehouse (Skunk): Works`.
**Branch:** `fix/v2-hub-client-limits`, cut from `main` at `4c554391`. One commit for the cycle. The commit, the push,
the pull request, the squash merge and each deploy need the owner's yes.

**Adds:** `v2/src/lakehouse/storage/hub.py`, `v2/tests/unit/test_storage_hub.py`, `v2/tests/support/hubwire.py` (moved
code), `docs/adrs/ADR-024`. **Amends:** the files of §4 D6 to D8, `v2/AGENTS.md` (one line), `deploy.md`,
`troubleshooting.md`, `TODO.md` (the row V2-3 goes), `v2/pyproject.toml` and `v2/uv.lock` (0.5.1).

**Owner words, verbatim:**

- 2026-12-31, in a dialog, on the faults of the Hub calls of the HF storage: "Before the HF deploy (Recommended)" (a
  small cycle of its own after the merge of the delegation and before the next HF deploy), and "Yes, both files
  (Recommended)" (`storage/hf.py` and `storage/ledger.py`).
- 2026-12-31: "While we always look for gold standard, it also needs to be minimal and clean. I will not accept bloated
  sloppy code with unnecessary duplication and failure to reuse or refactor where possible".
- 2027-01-01: "do not wait until 3 am before doing more work, what can be done now".

Tags: `[owner]` marks a decision of the owner. `[call]` marks a decision of the author that the review should test. The
probes are in `D:\Temp\claude-skunk\scratch\v23\`; none goes into the repository.

## 1. Intent

A connection that is dead but not closed must not hold a run, a page or a command for ever. Today it can: the pinned
client of the Hub (`huggingface_hub` 2.8.0) sends most of its requests with no time limit.

## 2. Goals and non-goals

- **G1.** Each HTTP request that v2 sends through the Hub client has a connect, a read, a write and a pool limit.
- **G2.** G1 holds for each repeat of a request, for a lazy listing and after a new session.
- **G3.** The client draws no progress bar into a log.
- **G4.** One place in the code holds these rules, and a test refuses a second one.
- **G5.** A request that ends by its limit gives a clear result to its reader.
- **N1.** No change of the repeats of the pinned client, and none of its wait for the reset time of a rate limit (Q4).
- **N2.** No limit for a whole call. A read limit counts from one received part to the next, so a server that sends one
  byte each minute is not stopped.
- **N3.** No change of the S3 gateway calls: they have `(10, 30)` and 3 attempts (`storage/hf.py:59-60`).
- **N4.** No change of the byte transfer of `hf_xet`. It is a library of its own, and it ends by itself (F6, Q3).

## 3. Current state, with evidence

`probe_timeouts.py` runs the real client on a mock transport and records the limits of each request.

- **F1. No limit on the lake channel.** `paths-info`, `tree`, `batch` and the `HEAD` on `/resolve/` have
  `(None, None, None, None)`. So have the three requests of the ledger: `/api/datasets/<repo>`, `/preupload/` and
  `/commit/`. Only the `HEAD` of `hf_hub_download` has a limit (10 s).
- **F2. The same fault outside the two files.** `schedule/hf_jobs.py` (the scheduled job: read, trigger, change) and
  the client of `deploy/hf.py`, which `ops/doctor_hf.py` uses too, have no limit. `TODO.md` names two files only.
- **F3. The fix of the delegation has a gap.** `delegate/hf.py` puts a hook on the live session (`_bounded`). The
  client repeats a failed `batch` by itself. After a `ConnectError` it first closes its session
  (`utils/_http.py`, `_http_backoff_base`), and the next attempt uses a new session that has no hook. The probe shows
  `(10, 60, 60, 10)` for the first attempt and `(None, None, None, None)` for the second. So a `put` or a `delete` of a
  delegated run can still wait for ever. This code runs on the Mac Mini since 2027-01-01.
- **F4. A limit around a call misses a lazy list.** `list_bucket_tree` and `get_bucket_paths_info` are generators. Their
  requests leave when the caller reads the result, after a wrapper of the call has ended. The probe shows it.
- **F5. A default of the session is not enough.** `dataset_info` and the paging helper pass `timeout=None` with each
  request, and that value wins over the default of the session. A request hook sees the final value.
- **F6. The byte transfer ends by itself, and late.** `hf_xet` 1.8.2 moves the bytes of a `put` and of a download. On a
  local server that takes each connection and never answers (`probe_xet.py`), one try ends after 300 s. A download with
  all defaults ended after 2,036 s (34 minutes) and 6 tries (measured in the review). An upload makes 12 or 13 tries,
  and its pauses add about 9 minutes, so it needs somewhat more than an hour. That end is computed, not seen. The
  upload then raises `ConnectionError`, which is an `OSError`: the delegation takes it as an outage. The download raises
  `RuntimeError`. A run, a doctor check and a page take it; a command of the CLI ends in a traceback.
- **F7. A ledger commit is sent one time.** `create_commit` does not repeat its POST (`_commit_api.py`,
  `retry_on_error` is off; the probe shows one request). So a commit that landed, and whose answer was lost, cannot
  come back as the 409 of its own repeat. `Lease._acquire_on_ledger` reads the head again after each unclear failure
  (`storage/lease.py:599`), so a limit on this request needs no new rule.
- **F8. Who sees a missing answer.** `httpx2.ReadTimeout` is an `httpx2.HTTPError` and no `OSError`. A run records it,
  most doctor checks report it as failed, and a page that cannot load shows a notice. These readers have no right text:
  - `cli.main` (`cli.py:1564-1569`) does not catch it: the command ends in a traceback with no JSON line.
  - `deploy hf-job` suspends the scheduled job before the upload (`deploy/hf.py:318`). A failure after that leaves the
    job suspended, and no text says so, against `deploy.md`. A second deploy then does not resume the job, and its
    last message does not say that either.
  - A save, a pause and a resume of the schedule store the setting first (`services/schedule.py:259`). The page then
    says "That action did not apply" (`web/live_actions.py:126`), which is false.
  - The Settings page (`ui/pages/settings.py:161`) and "Run now" (`services/runs.py:191`) expect `HttpStatusError` only.
  - The check `hf.schedule` of the doctor (`ops/doctor_hf.py:160`) gives each `LakehouseError` the advice to check the
    token.
- **F9. Five files make a client.** `HfApi(token=...)` stands in `storage/hf.py`, `schedule/hf_jobs.py` (two
  times), `deploy/hf.py`, `delegate/hf.py` and `scripts/check_hf_token.py`.
- **F10. "Run now" says that a run started when none did.** The notice is a fixed text (`ui/actions.py:82`) and does not
  read the result. With a refused start (HTTP 409) the page says "Done: a run started" (`probe_runnow.py`). So no text
  for a missing answer could reach the reader there.

## 4. Design

- **D1. One module makes the client `[call]`.** `lakehouse/storage/hub.py` has `hub_api(token) -> HfApi` and
  `limited_client() -> httpx2.Client`. When the module loads, it gives `limited_client` to `set_client_factory`. So
  each session of the process has the limit: the first one, the one after a `ConnectError`, and the one after a fork.
  The module is in `storage` because the import rules allow that package the Hub library, and because
  `schedule`, `deploy` and `delegate` may import it.
- **D2. The limit is a request hook.** `limited_client` takes the session of the pinned client
  (`default_client_factory`) and adds one hook. The hook fills each limit that a request does not have, and it keeps a
  limit that the request has. The name `default_client_factory` is not public. A session made by hand would lose the
  client's own hook, which writes the request id and refuses a request in offline mode. The pin and T1 hold the name.
- **D3. The values `[call]`.** Connect 10 s, read 60 s, write 60 s, pool 10 s: the values of the delegation
  (`delegate/hf.py:104`), which its runs 1 to 4 used. `v2/AGENTS.md` says `(10, 30)`. One `batch` request can name
  1,000 objects, and its time at the server is not measured, so 30 s can break a call that works today. The line of
  `AGENTS.md` gets this exception. The upload of a Space gets no value of its own: the pinned client sends it in
  commits of 250 files at the start and aims at 40 s for each. It repeats a failed commit, and then it splits the commit
  (`_upload_pipeline.py`). The time of such a commit is not measured (§8).
- **D4. What a dead connection costs then.** On a connection that is open and dead, a request with no repeat ends after
  at most about 70 s. A request that the client repeats (5 times, with pauses of 1, 2, 4, 8 and 8 s) ends after about
  7.5 minutes, and so does the first read of a page of an HF lake. The connect limit counts for each address of the
  host, so a host that does not answer at all can take longer. The upload of a Space on a dead connection ends after
  about 50 minutes, because the client splits the failed commit 6 times and repeats each part (measured in the review,
  with a virtual clock).
- **D5. No progress bar.** The module calls `disable_progress_bars()` one time, when it loads. `deploy hf-space` and
  `deploy hf-job` then draw none either. A person who wants them sets `HF_HUB_DISABLE_PROGRESS_BARS=0`, which wins. The
  line of `scripts/check_hf_token.py` that sets this variable goes.
- **D6. Each client comes from D1.** `storage/hf.py`, `schedule/hf_jobs.py`, `deploy/hf.py`, `delegate/hf.py` and
  `scripts/check_hf_token.py` call `hub_api`. `delegate/hf.py` loses `_TIMEOUTS`, `_scope`, `_bound`, `_bounded` and its
  `disable_progress_bars` block. `storage/ledger.py` needs no change: it gets the client of `storage/hf.py`.
- **D7. Each reader of a missing answer has a right text.** One rule says what a missing answer is:
  `no_clear_answer(exc)` in `storage/hub.py`, for a transport failure, a 408 and a 5xx. `delegate/hf.py` has this rule
  for the status today and uses the shared one. A new `NoAnswerError(LakehouseError)` carries it to the code that does
  not know the Hub library.

  | Reader | After the change |
  |---|---|
  | The six calls of `schedule/hf_jobs.py` | One helper: a refusal is `HttpStatusError`, a missing answer `NoAnswerError` |
  | Settings page, schedule status | For a missing answer: "Hugging Face gave no answer. The saved settings below are complete. Load the page again in a few minutes." The advice on the token stays for a refusal |
  | Save, pause and resume of the schedule | The result says: "the setting is saved, but Hugging Face did not confirm it (<error>). Look at the schedule status below. If it is not what you want, check the fields and press the same button again". It holds for a refusal too. When the status cannot be read, the fields show the saved setting and not an empty schedule (`unavailable_view`), so each button sends what the operator asked for |
  | Each other action of a page | `ActionRegistry.dispatch`, the one place that each action passes, raises `NoAnswerError`. It loads the rule only after an action failed, so the permission guard still loads no Hub library. The notice says: "Hugging Face gave no clear answer, so it is not known whether the action applied. Load the page again and look before you repeat it." |
  | "Run now" with a refused start | "That action did not apply: not started: a run is already active" (F10) |
  | `doctor --hf`, `hf.schedule` | The advice on the token is for `HttpStatusError` only. A missing answer goes to the general handler |
  | A command of the CLI | One JSON line with the status `failed` and exit code 1, for each `httpx2.HTTPError`. For a missing answer it adds that a change of the command can have happened. `hf_hub_download` turns a missing answer into a `FileNotFoundError`; that stays `error` with exit code 2 |
  | `deploy hf-space`, `deploy hf-job` | See D8 |

  A trigger is not repeated by v2 or by the client.
- **D8. A deploy that stops says what it did.** From the first change on HF (the suspend request for a job image, the
  upload for a Space) to the end of the deploy, each failure becomes a `DeployError`. It names the failure and the steps
  that are done, with the restore point, and it gives one advice for each place of the failure: "the Space can hold a
  part of this tree. Deploy this tree again: lakehouse deploy <host> --confirm <Space> --commit <commit or root tree>".
  The command names the build and never `--rollback`: after a rollback that stopped, the stamp on the Space can name the
  bad build as its `previous`, and a second `--rollback` would deploy that one. For the job image it adds: "the
  scheduled job can be suspended: do not resume it before a deploy ends well". A build that fails gets this sentence on
  the job too, in place of "resume it once the image builds". The upload is several commits, and HF builds an image
  after each, so an image that builds proves nothing. `doctor --hf` compares the stamps only and does not see a part
  upload. A deploy that finds the job suspended and ends well says that the job stays suspended and how to resume it. A
  second deploy of the same tree keeps the `previous` of the first try (`_stamp`), so a rollback still leads to the last
  good build. The poll takes a missing answer as no answer yet and asks again, at most 3 times in a row.
- **D9. A guard.** A test reads the source of `v2/src` and `v2/scripts`. Outside `storage/hub.py` it refuses a call of
  `HfApi` and of `set_client_factory`. It also refuses a module that takes a function of `huggingface_hub`, for example
  `get_session`, and does not import `storage/hub.py`.
- **D10. ADR-024** records D1, D2, D3, D7 and D9, and that `hub_api` keeps no token, so the job-control token stays in
  its two modules. The docstring of `delegate/hf.py` holds the old rule of the hook (lines 10 to 12), and it changes.

## 5. Verification

Each test fails first, on the code of today or on a named break. The tests replace the send function below the client
(`httpx2.HTTPTransport.handle_request`), not the session factory. So they run the factory that `storage/hub.py`
installed: with the line `set_client_factory(limited_client)` removed, T1, T2 and T3 are red (`probe_installed.py`).

| # | Test | Fails today |
|---|---|---|
| T1 | Each request of `HfStorage`, `HubLedger`, `HfJobsSchedule`, the Space client and the ports has the four limits | yes, F1 and F2 |
| T2 | After a `ConnectError` the repeat has the limits: a `delete` of `HfStorage` (a key outside the gateway) and a `delete` of the staging store | yes, F3 |
| T3 | `HfStorage.list` and `HfStorage.stat` have the limits on their lazy requests | yes, F4 |
| T4 | A request with its own limit keeps it (`hf_hub_download`, 10 s) | no; break: a hook that overwrites |
| T5 | After the import of `storage/hub.py`, `are_progress_bars_disabled()` is true | yes |
| T6 | The guard of D9. Breaks: a made-up second client, and a made-up module that takes `get_session` alone | yes, F9 |
| T7 | The six calls of the scheduled job: `ReadTimeout` and 504 give `NoAnswerError`, 403 gives `HttpStatusError` | yes, F8 |
| T8 | A ledger commit that landed and whose answer timed out: the run gets the lease. `test_landed_commit_with_lost_reply_is_a_win` gets the case `httpx2.ReadTimeout` | no; break: no second read of the head |
| T9 | The Settings page with no answer keeps its configuration and does not name the token | yes, F8 |
| T10 | Page actions: a save, a pause and a resume with no answer, and a save with a 403, say that the setting is saved and do not say that the schedule is paused or resumed; after a pause with no answer, "Pause" pressed again sends "off" and the same cron, with a status and without one; "Run now" with a 409 says "not started"; "Run now" and a filter save with no answer do not say "did not apply" | yes, F8 and F10 |
| T11 | `deploy hf-job`: no answer at the suspend, the upload and the resume names the steps and the suspended job; an upload whose first commit landed and whose next one failed gives the advice of D8 and does not name a built image as the condition; after a `--rollback` that stopped, with its stamp on the Space and without it, the command of the message deploys the tree of that rollback; a second deploy of the same tree keeps `previous`; one missing answer of the poll does not end the deploy, and the fourth in a row does; a good deploy with a job that was suspended before says so | yes, F8 |
| T12 | `cli.main` with a `ReadTimeout` and with a 403 of the Hub: one JSON line, exit code 1 | yes, F8 |
| T13 | `hf.schedule` with no answer fails and does not name the token | no; break: the handler of today with `NoAnswerError` |

Six old tests change. Two hold an old rule: `test_each_port_call_sets_the_timeouts_and_no_other_call_does` (its last
line) and `test_an_upload_draws_no_progress_bar` (the setting stays off after the call). Four use a seam that moves:
`test_calls_have_timeouts_and_repeats`, `test_the_batch_call_of_the_pinned_client_repeats_by_itself`,
`test_missing_control_repo_fails_at_open` and `test_from_env_prefers_the_jobs_token_then_falls_back`.

A `put` sends its bytes over `hf_xet`, which a mock transport cannot answer. So the tests use `delete`: both end in the
same `batch` request. The mock transport of `test_delegate_hf.py` moves to `tests/support/hubwire.py`, one copy for all.

The full suite runs in CI. No Hugging Face job, no upload and no call of the real Hub belongs to this cycle. The live HF
tier runs at the next HF deploy, as `deploy.md` says.

## 6. Owner gates

Spec and plan, the commit, the push, the pull request, the merge. A deploy to the Mac Mini is a question of its own. It
needs the three proofs of `deploy.md` first, because `main` has `sparse-dot-topn` 1.3.0.

## 7. Risks

- **A call that works today takes more than 60 s for one answer.** It would now fail or repeat. The delegated runs 1 to
  4 used the same read limit for uploads and deletes and had no such failure. They sent no commit to a Space. If such a
  commit fails, D8 says what to do, and a second deploy of the same tree sends the files that are missing.
- **A limit for the whole process.** Each later user of the Hub client in v2 gets it with no action. That is the aim.
- **The code id of the delegation changes**, as with each release: it covers the source tree. Stored results of the old
  code are not taken again, and the skip keys of the lake do not change (plan Task 6 proves it).
- **A new version of the pinned client.** It can rename `default_client_factory`. Then the import fails at once, in CI.

## 8. Not verified yet

- Whether the read limit of `hf_xet` also counts while a large block is on its way up. If it does, a limit of 60 s would
  stop an upload of 64 MB on a line slower than about 9 Mbit/s. Q3 depends on it.
- The time of a full `batch` request with 1,000 objects, and of a commit to a Space, at the server (D3).
- Whether the Hub reports the delete of a missing object as a failure. A repeat after a delete that landed would then
  fail a `delete` of `HfStorage`. `delete(..., missing_ok=True)` depends on the same answer today. The live HF tier gets
  a case that deletes one object two times. The first commit of a Space upload has the same open question for its
  deletes.

## 9. Owner decisions

- **Q1. The scope.** `TODO.md` names two files. F2 and F3 show the same fault in three more, and one of them runs on the
  Mac Mini. Recommended: all of them, because one shared client is less code than a second copy of the fix. D7 and D8
  correct the texts of each reader of a missing answer, and the false notice of "Run now" (F10) and the lost
  rollback record (D8) go with them.
- **Q2. The progress bars of the two HF deploy commands** go too (D5). Recommended: yes.
- **Q3. The byte transfer on a dead server** holds a call for about half an hour (download) or somewhat more than an
  hour (upload), and then fails (F6). (a) Leave it, and write the two times into `troubleshooting.md`. (b) Set a shorter
  limit for `hf_xet` in `storage/hub.py`. That needs a measurement of §8 first, because it can stop a slow but good
  upload. Recommended: (a).
- **Q4. The number of repeats.** `v2/AGENTS.md` says at most 3. The pinned client makes 5, and for a rate limit it waits
  as long as the server says. It has no setting for either. (a) Keep both, and name them in the exception of
  `AGENTS.md`. (b) Replace a private function of the client. Recommended: (a).
