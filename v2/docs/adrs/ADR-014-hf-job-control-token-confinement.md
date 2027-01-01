# ADR-014: Two HF tokens for the Ops Space — a lake-only data token and a confined job-control token

## Status

Accepted (2026-11-03). Decided after the Settings schedule read returned `403 Forbidden ... missing permissions:
job.read` on the production Space. Investigated against the HF docs and the live tokens; the owner chose the two-token
design (personal namespace, no org). Uncommitted, pending the owner's commit approval. Relates to ADR-011 (the authz
model) and spec §29.9 (the Ops Space is lake-only and never reads restricted-match data).
Amended 2026-12-30 (see the amendment at the end): the compute delegation is a second reader of the job-control
token, and it adds a staging token.

## Context

- The Ops Space Settings page manages the HF scheduled job: it reads its status and reschedules, suspends, resumes
  and triggers it (`HfJobsSchedule`). Those calls need an HF token with job access to the job's namespace.
- The scheduled job lives under the **personal** namespace `karstenskyt`. HF constraints, verified this cycle:
  - HF OAuth exposes no jobs scope (`docs/hub/oauth` scope list), so the signed-in operator's token cannot manage the
    job.
  - A fine-grained token's Jobs permission is **organisation-only**; the user-level and per-repo sections offer no
    Jobs toggle. A fine-grained token scoped to `spaces/karstenskyt/ops` with Write contents returns 403 on
    `inspect_scheduled_job` (proven live).
  - So the only token that can manage a personal-namespace job is a **classic `read`/`write`-role token**.
- A classic role token also reads every repo the owner can read, including the `luxury-lakehouse/restricted` bucket.
  The Ops UI must never be able to read restricted-match data (§9, §29.9). The single lake-only `HF_TOKEN` (a
  fine-grained token, Write on `luxury-lakehouse/lake` only) cannot manage the job, and a role token that can manage
  the job cannot stay lake-only. The two requirements cannot be met by one token on a personal namespace.

## Decision

1. **Two Space secrets, separation of duties.**
   - `HF_TOKEN` — the **data** credential. Unchanged: fine-grained, Write on `luxury-lakehouse/lake` only. Every
     bucket read, page render and config write uses it. The lake-only guarantee (and its two `hf_space` denial tests)
     is preserved on this token.
   - `LAKEHOUSE_HF_JOBS_TOKEN` — the **job-control** credential. A classic `write`-role token. The Settings schedule
     reads it for status, reschedule, suspend, resume and trigger.
2. **The job-control token is confined to the schedule seam.** `HfJobsSchedule.from_env` is its only reader; it is
   never handed to `HfStorage` or any bucket read. `from_env` reads `LAKEHOUSE_HF_JOBS_TOKEN`, falling back to
   `HF_TOKEN` when unset (the org case, where a fine-grained org-Jobs token is the single token). The amendment of
   2026-12-30 at the end adds a second reader, `delegate/hf.py`, for a run that delegates computes.
3. **The confinement is test-enforced.** `test_jobs_token_confinement.py` fails if any module other than the schedule
   seam reads the env (an AST scan for the constant or the literal in an env lookup), and asserts the storage builder
   reads `HF_TOKEN`, never the jobs token. `check_hf_token.py jobs --job-id <id>` verifies the token can read the job.

## Consequences

- The hard lake-only guarantee for all data and page reads is unchanged (same data token, same denial tests). The new
  surface — "the job-control token could read restricted if misused" — is sealed structurally by the one-reader seam
  and the confinement test, not by token scope (HF cannot scope a personal-namespace job token narrowly).
- Setup gains one Space secret. Solo users create one classic write token; org users may omit the secret and let the
  schedule fall back to a fine-grained org-Jobs `HF_TOKEN`. Both paths work without code change.
- The deploy runbook carries the authoritative Space configuration table and the two-token scopes
  (`docs/ops/deploy.md`); the Space README points to it; `docs/ops/troubleshooting.md` documents the 403.
- A missing or wrong `LAKEHOUSE_HF_JOBS_TOKEN` degrades gracefully: the Settings page shows a "Schedule status
  unavailable" note and still renders the config section (ADR-015 is unrelated; the resilience is in `settings.refresh`).

## Amendment (2026-12-30, compute delegation cycle)

Spec `docs/specs/2026-12-29-v2-compute-delegation-design.md` (D11, D12, D14, R23; owner decisions P9 and P15 of
2026-12-29) and ADR-023. This amendment changes decisions 2 and 3.

- **A second reader module.** `LAKEHOUSE_HF_JOBS_TOKEN` now has two reader modules: `schedule/hf_jobs.py`, as
  before, and `delegate/hf.py`. The delegation starts, reads and cancels its worker jobs with it, counts the active
  jobs of the namespace, and reads the storage use of the namespace. That one read of sizes is the only use of this
  token on storage: it reads no object of a bucket and it is never given to `HfStorage`.
  `test_jobs_token_confinement.py` holds both reader modules and fails for a third.
- **No fallback for the delegation.** The schedule seam still falls back to `HF_TOKEN` when the token is unset.
  `delegate/hf.py` does not: with no launch token, no fan-out starts (`delegate_unavailable`, cause `token`).
- **A staging token.** `LAKEHOUSE_HF_STAGING_TOKEN` is a fine-grained token with write on the one staging bucket of
  the lake. It uploads, lists, reads and deletes staged files. `delegate/hf.py` is its only reader. It is not
  `HF_TOKEN`: the data token of an HF install writes the lake, and the staging token reaches no lake.
- **The places of both tokens.** The secret registry names them (`credentials.SECRET_REGISTRY`). The launch token
  is new on a local install: its credentials file holds it when the install delegates. The scheduled job of the HF
  install gets both as job secrets when that install starts to delegate, at its next deploy (owner, P14).
- **No worker job holds a token.** The launch call sets no secret. The environment, the command, the labels and
  the job file of a worker job hold no token. A job reads its input and writes its output through two mounts of the
  staging bucket, which HF authorises with the identity that creates the job.
- **The interim (owner, P9 and P15).** A fine-grained token has no Jobs permission in a personal namespace
  (Context). Until a fine-grained Jobs token is proven, the launch token is the classic `write` token, on the Mac
  Mini and later in the scheduled job of the HF install. So an unattended nightly process holds a token that
  reaches the whole account and the buckets of the organisation; the owner accepted this for the interim. Until
  the owner makes the staging token, the same classic value can stand under both secret names. `lakehouse doctor
  --hf` warns on each run of the check `hf.staging`; it compares in the process and prints no value. The code has
  one path for both states.
- **The order at an install.** A release refuses a secret name that it does not know. So the staging token goes
  into the credentials file of an install only after the install runs a release with the delegation, and it leaves
  the file before a rollback to an older release (`docs/ops/deploy.md`, "Compute delegation to HF Jobs").
