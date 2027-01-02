# Hub client limits, implementation plan

> **For agentic workers:** execute inline with superpowers:executing-plans. No subagents, no worktree, no commit per
> task: the cycle has one commit, and only after the owner's yes.

**Goal:** each request of the Hub client in v2 has a time limit, held in one place.

**Spec:** `docs/specs/2027-01-01-v2-hub-client-limits-design.md` (revision 4: D1 to D10, T1 to T13).

**Architecture:** `storage/hub.py` gives the pinned client a session factory with one request hook, and it is the only
maker of `HfApi`. The five modules that make a client today call it. The limit code of `delegate/hf.py` goes.

## Global constraints

- Limits: connect 10 s, read 60 s, write 60 s, pool 10 s. A request that has a limit keeps it.
- No Hugging Face job, no upload, no request to the real Hub, no Mac step.
- No change of a module that the skip key covers. `compare_locks.py static-part` proves it (Task 6).
- Named test files only on the AI-PC, with `"-mnot live and not hf and not bench and not install"`. CI runs the suite.
- No code before the owner approved spec and plan and answered Q1 to Q4. The steps below assume the recommended answers.
- Each new test is seen red first: on the code of today, or on the break that the spec names.

## Review focus

- A session that another thread uses while the factory is set: the module sets it at import, before any client exists.
- A test that puts a factory of its own in place: it is then green with no limit in production.
- A proxy or an offline host: the client's own hook must still run.
- A trigger with no answer: the reader must not start a second run by mistake.
- The text of a refused read, trigger or status (403, 409) of the scheduled job must not change.
- A deploy that fails between suspend and resume: the cause must stay in the message.

### Task 1: the shared test transport

**Files:** create `tests/support/hubwire.py`; modify `tests/unit/test_delegate_hf.py:884-962`.

**Produces:** `class Wire` (moved, plus the routes `paths-info`, `/api/datasets/<repo>`, `/preupload/`, `/commit/`,
`/api/scheduled-jobs/`, `/api/spaces/`), `Wire.errors: list[type[httpx2.TransportError]]` (each next request raises
one), and `hub_wire(monkeypatch) -> Wire`. It replaces `httpx2.HTTPTransport.handle_request` and calls `close_session()`
before and after the test. It sets no session factory.

- [ ] Move the class and the fixture. Run `tests/unit/test_delegate_hf.py`. Expected: the same count of passed tests as
  on `main`.

### Task 2: `storage/hub.py` (D1, D2, D3, D5, the rule of D7)

**Files:** create `src/lakehouse/storage/hub.py`, `tests/unit/test_storage_hub.py`; modify `src/lakehouse/errors.py`.

**Produces:** `hub_api(token: str | bool | None) -> HfApi`, `limited_client() -> httpx2.Client`,
`LIMITS: Final[Mapping[str, float]]`, `no_clear_answer(exc: BaseException) -> bool`, and
`errors.NoAnswerError(LakehouseError)`.

- [ ] Write T4, T5, T2 and T3 on a bare `hub_api` client, and a table test of `no_clear_answer` (`ReadTimeout`,
  `ConnectError`, 408, 504: true; 403, 409, 429, `ValueError`: false). Expected: red, the module does not exist.
- [ ] Write the module: the hook of spec D2, `set_client_factory(limited_client)` and `disable_progress_bars()` at
  import. Expected: green.
- [ ] Break 1: the hook overwrites a given limit. Expected: T4 red. Break 2: the line
  `set_client_factory(limited_client)` is gone. Expected: T2 and T3 red. Take both out.

### Task 3: each client comes from `hub_api` (D6, D9)

**Files:** modify `src/lakehouse/storage/hf.py` (`_default_api` goes), `src/lakehouse/schedule/hf_jobs.py`,
`src/lakehouse/deploy/hf.py`, `src/lakehouse/delegate/hf.py`, `scripts/check_hf_token.py` (lines 206 and 212); tests
`test_storage_hub.py`, `test_delegate_hf.py`, `test_ledger.py:94` and `test_schedule_render.py:415`.

- [ ] Write T1, T2 and T3 on `HfStorage`, `HubLedger`, `HfJobsSchedule`, `space_api()` and the ports, and T6.
  Expected: red for each caller except the first attempt of a port call.
- [ ] Change the five modules. Delete `_TIMEOUTS`, `_scope`, `_bound`, `_bounded` and the `disable_progress_bars` block
  of `delegate/hf.py`; `_once` calls `work()`, `_failure` uses `no_clear_answer` for the status. Its first
  branch stays: an `OSError` and a body that is no JSON have no status. Correct the docstring, lines 10 to 12.
- [ ] Change the six old tests of spec §5. `test_ledger.py:94` and `test_schedule_render.py:415` replace `hub_api` in
  the module under test; the second still proves which token goes to HF. The name and the last line of
  `test_each_port_call_…` and the last line of `test_an_upload_draws_no_progress_bar` get the new rule. Expected: green.
- [ ] Put a second `HfApi(` into a copy of a source file that the guard reads, then a module that takes `get_session`
  alone. Expected: T6 red for each.

### Task 4: the readers of a missing answer (D7)

**Files:** modify `src/lakehouse/schedule/hf_jobs.py`, `src/lakehouse/services/schedule.py:91-98, 252-279`,
`src/lakehouse/services/authz.py:155-161`, `src/lakehouse/ui/actions.py:62-72, 108`,
`src/lakehouse/ui/pages/settings.py:158-166`, `src/lakehouse/ui/pages/schedule.py:65-71`,
`src/lakehouse/web/live_actions.py:120-127`, `pyproject.toml` (the import contract),
`src/lakehouse/ops/doctor_hf.py:160`, `src/lakehouse/cli.py:1564-1569`; tests `test_schedule_render.py`,
`test_services.py`, `test_config_actions.py`, `test_pages_settings.py`, `test_doctor_hf.py`, `test_cli.py`,
`test_lease_ledger.py`.

- [ ] Write T7, T9, T10, T12 and T13. Expected: red, each for the reason in spec §5.
- [ ] `hf_jobs.py`: one helper holds both mappings for the six calls. The three mappings of today go into it.
  `reschedule`, `suspend` and `resume` map nothing today: a refusal there is `HttpStatusError` after the change.
- [ ] `ScheduleSaved` gets `status: ScheduleStatus | None` and `unconfirmed: str | None = None`. `ScheduleService.set`
  fills `unconfirmed` for `HttpStatusError` and `NoAnswerError` of the HF schedule. `_schedule_outcome` shows it in
  place of its fixed message. `unavailable_view` takes the cron and the switch from the saved setting that it loads
  already.
- [ ] `ActionRegistry.dispatch` raises `NoAnswerError` from each exception with `no_clear_answer`, which it imports in
  that branch. The dispatcher of the
  page has its own text for it. `on_run_now` raises `ServiceError` with the message of a start that is
  refused. The fake of `test_config_actions.py:83` then returns a `TriggerResult`.
- [ ] The Settings page, `hf.schedule` and `cli.main` as spec D7 says. `ops/doctor_hf.py` then imports no name of
  `huggingface_hub`, so its line in the import contract of `pyproject.toml` goes. Expected: all green.
- [ ] T8: give the lost reply of `test_landed_commit_with_lost_reply_is_a_win` the case `httpx2.ReadTimeout`. Expected:
  green. Break: no second read of the head. Expected: red.

### Task 5: the deploy (D8)

**Files:** modify `src/lakehouse/deploy/hf.py:218-262, 306-345`; test `tests/unit/test_deploy_hf.py`.

- [ ] Write T11: a failure at each of the three places, an upload whose first commit landed, a `--rollback` that stopped
  with its stamp on the Space and without it, a second deploy of the same tree, the poll with one and with four missing
  answers in a row, and the good deploy of a job that was suspended before. Expected: red.
- [ ] One handler from the first change on HF to the end of the deploy raises `DeployError` from the cause, with its
  class, its text, the steps and the command of D8, which names
  `archived.commit or archived.root_tree` (`archive_v2` refuses the `v2` tree). The sentence of D8
  on the job is one constant, which the failed build uses too, so its old text "resume it once the image builds" goes.
  `_stamp` keeps `current.previous` when the tree is the same. Expected: green, and each older test of the file green.

### Task 6: documents, version, checks

**Files:** create `docs/adrs/ADR-024-one-hub-client.md`; modify `AGENTS.md:18` (limits and repeats),
`docs/ops/deploy.md:388-390` (what D8 prints), `docs/ops/troubleshooting.md` (three rows: a missing answer of the Hub, a
deploy that stopped, the two times of spec F6 with the 50 minutes of D4), `tests/hf/test_storage_hf_live.py` (the second
delete of spec §8; not run), `../TODO.md` (the summary line; the row V2-3 goes), `pyproject.toml` and `uv.lock` (0.5.1).

- [ ] Write the texts. Run the tests that read these documents.
- [ ] `compare_locks.py static-part` on `main` and on the branch, then `diff`. Expected: `diff 0`.
- [ ] The test files of each changed module and of each importer of it, by name. `ruff check`, `ruff format --check`,
  `lint-imports`, `pre-commit`, and `pyright` for Windows, Linux and Darwin. Expected: each green.
- [ ] `dup_audit.py` (scratch) and the size of the diff: source, tests, documents. Expected: fewer lines in
  `delegate/hf.py`, and no copied block.
- [ ] Reviews of the implementation by A and B. Each finding is fixed or answered.

### Task 7: owner gates

- [ ] Show the file list, the size and the test results. Ask for the commit, the push and the pull request.
- [ ] After green CI on three systems: ask for the squash merge with admin rights.
- [ ] The Mac deploy is a question of its own, with the three proofs of `deploy.md`.
