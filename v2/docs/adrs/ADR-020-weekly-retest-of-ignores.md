# ADR-020: A weekly re-test of the v2 pip-audit ignores, by execution

## Status

Accepted (2026-11-30). The repository-level spec `docs/superpowers/specs/2026-11-30-dependabot-resolution-design.md`
(D8; the owner's decisions O2 and O7) and its plan, both A/B-reviewed and owner-approved.

## Context

- `pip-audit-ignores.toml` holds each advisory that v2 cannot fix yet. Each entry has six fields; `blocked_by` names
  the cap that stops the fix, and `review_trigger` names the event that retires the entry. `scripts/pip_audit.py`
  fails a PR on a reported advisory with no entry, and on a stale entry.
- Nothing re-tested a blocker over time. When taipy-gui relaxes a cap, the fix becomes free, but the entry stays, and
  the advisory stays ignored. Until 2026-11-30 only a failing Dependabot security-update job kept that reminder; the
  owner's decision O2 dismisses those alerts with the reason of their entry.
- v1 has a weekly re-test (v1 ADR-075 and `scripts/check_cve_blockers.py`, the job `check-blockers` of
  `.github/workflows/cve-blocker-review.yml`). It floors each entry's package at `fix_in`, resolves, and gives one of
  four outcomes. v1 is to be decommissioned around 2026-12, and its jobs go with it.

## Decision

1. **A v2-native probe, `scripts/cve_blockers.py`.** For each entry with a fixed release, it adds the floor
   `<package>>=<fix_in>` to `[tool.uv] constraint-dependencies` in a temporary copy of `pyproject.toml` and
   `uv.lock`, runs `uv lock` on the copy, and compares the two locks. It never changes the checked-out files.
2. **The four outcomes of the v1 probe, with the same meaning.** `BLOCKED` (uv finds no solution) and `COLLATERAL`
   (it resolves only by moving other packages, or by dropping the target) keep the entry. `MOVED` (it resolves with no
   other change: the fix is free) and `UNKNOWN` (any other result: a failed resolve, a timeout, a package that is not
   in the lock) fail the run.
3. **No patched release is a declared state.** An entry with `fix_in = "NONE"` (the v1 sentinel) is not probed.
   `tests/unit/test_pip_audit_ignores.py` pins the probed ids and the unfixable ids as two sets, so a new no-fix entry
   is a visible, reviewed change, and it fails on a `fix_in` that is neither a version nor `NONE`.
4. **The standard library only.** The weekly job runs the probe in a bare interpreter
   (`uv run --isolated --no-project --python 3.12`). `tests/unit/test_cve_blockers.py` fails on a third-party import
   in the probe or in `scripts/pip_audit.py`, whose loader the probe reuses.
5. **An independent weekly job.** `check-v2-blockers` in `.github/workflows/cve-blocker-review.yml` has no `needs:`,
   so a failure of a v1 job never skips it, and it outlives the v1 jobs. `tests/unit/test_cve_blockers_workflow.py`
   guards the job, and v2 CI runs on each change of that workflow file.

## Consequences

- A relaxed cap reaches a person within a week: the job fails with `MOVED`, and it quotes the entry's `blocked_by`
  and `review_trigger`. The person takes the fix and drops the entry.
- `UNKNOWN` fails the job too. A probe that cannot reach a verdict (no network, a broken resolve) must not read as a
  held blocker.
- An entry with no patched release is not re-tested; its `review_trigger` and the pinned id set are its only guard.
- The guard test reads two workflow files outside `v2/`. In CI each must exist; a copy of `v2/` alone skips the
  guard with a reason.

## Alternatives rejected

- **Extend the v1 probe to read the v2 file.** It would die with the v1 decommission, and it would tie v2 to v1
  tooling.
- **Keep the Dependabot alerts open as the reminder.** The security-update job fails on each run, so its signal is
  noise, and the alert does not say when the cap moves.
- **Probe in place, as v1 does** (edit the files, then restore them from git). A failed restore would leave a changed
  lock in the checkout; a temporary copy cannot.
