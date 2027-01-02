# ADR-024: One client of the Hugging Face Hub, with a limit on each request

## Status

Accepted (2027-01-01). The spec `docs/specs/2027-01-01-v2-hub-client-limits-design.md` and its plan
`docs/plans/2027-01-01-v2-hub-client-limits-plan.md`, both A/B-reviewed and owner-approved, with the answers Q1 to Q4
of spec §9.

## Context

- The pinned client (`huggingface_hub` 2.8.0) sends most of its requests with no time limit. A connection that is dead
  but not closed then holds a run, a page or a command for ever (spec F1, F2).
- The delegation (ADR-023) had a limit of its own, a hook on the live session. The client closes that session after a
  `ConnectError`, and the next one had no hook (F3). A limit around a call misses a listing, whose requests leave when
  the caller reads the result (F4). A default of the session loses against the `timeout=None` that the client passes
  with some requests (F5).
- A request that ends by its limit has no clear result: the change can have landed. Most readers of such a failure said
  something false, for example "That action did not apply", or advised a new token (F8, F10).

## Decision

1. **One maker.** `storage/hub.py` makes each client (`hub_api`). When it loads, it gives the library a session
   factory, so each session of the process has the limits: the first, the one after a `ConnectError` and the one after
   a fork. The limit is a request hook. It fills each limit that a request does not have, and it keeps one that the
   request has. `tests/unit/test_storage_hub.py` refuses a second maker in `src/` and `scripts/`.
2. **The values.** Connect 10 s, read 60 s, write 60 s, pool 10 s. The rule of `AGENTS.md` is `(10, 30)`. One request
   can name 1,000 objects, and its time at the server is not measured, so 30 s can break a call that works today.
3. **The repeats of the library stay.** It repeats some requests 5 times, and it waits for the reset time of a rate
   limit. It has no setting for either (owner, Q4).
4. **The byte transfer stays.** `hf_xet` has limits of its own: on a dead server a download ends after about 34 minutes
   and an upload after somewhat more than an hour (owner, Q3; `docs/ops/troubleshooting.md`).
5. **No progress bar.** Each redraw would be a line of a log. `HF_HUB_DISABLE_PROGRESS_BARS=0` keeps the bars (Q2).
6. **A missing answer is not a refusal.** `no_clear_answer` is the one rule: a transport failure, a 408 or a 5xx.
   `NoAnswerError` carries it to code that does not know the library. A reader of it says that the change can have
   happened. It never says "did not apply", and it never blames the token. v2 does not repeat such a change by itself.
7. **A deploy that stops says what it did**: the cause, the steps that are done, and the command that deploys the same
   tree. The command never holds `--rollback`, because the stamp of a stopped rollback can name the bad build as its
   `previous`. A second deploy of one tree keeps the `previous` of the first.
8. **`hub_api` keeps no token.** The job-control token stays in its two reader modules
   (`tests/unit/test_jobs_token_confinement.py`).

## Consequences

- A new user of the Hub gets the limits with no action. The limits hold for the whole process.
- On a dead connection a request with no repeat ends after about 70 s, a repeated one after about 7.5 minutes, and the
  upload of a Space after about 50 minutes (spec D4).
- A read limit counts from one received part to the next. A server that sends one byte each minute is not stopped.
- `default_client_factory` is not a public name of the library. A version that renames it stops the import, in CI.
- Not measured: the time of a request with 1,000 objects and of a commit to a Space at the server (spec §8).

## Alternatives considered

- **A limit around each call**, or a hook on the live session: both have the gaps of F3 and F4.
- **A session made by hand**: it loses the hook of the library, which refuses a request in offline mode.
- **A shorter limit for `hf_xet`**: it can stop a slow but good upload, and no measurement says where that starts.
