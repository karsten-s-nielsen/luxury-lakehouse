# ADR-020: A weekly re-test of the v2 pip-audit ignores, by execution

## Status

Accepted (2026-11-30). The repository-level spec `docs/superpowers/specs/2026-11-30-dependabot-resolution-design.md`
(D8; the owner's decisions O2 and O7) and its plan, both A/B-reviewed and owner-approved.
Amended 2026-12-25 (see the end): the probe also re-tests a version cap, and the weekly job reports the age of the
skip-key libraries.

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

## Amendment (2026-12-25, Dependabot resolution cycle)

Spec `docs/superpowers/specs/2026-12-25-dependabot-resolution-design.md` of the repository root (D2 item 8 and D3;
owner decisions P5 and P6 of 2026-12-25). This amendment extends items 1, 2, 4 and 5.

**A version cap is a hold too.** A cap is a package whose newer versions another dependency refuses. No advisory
names a capped release, so no ignore entry exists for it. Without a re-test, nothing would report the end of the
cap.

**The caps file.** `dependency-caps.toml` has one record for each cap, with four facts: the package, the first
capped version, the requirement that caps it, and the event that ends it. It has two records.

- rapidfuzz 4.0.0: metricflow requires `rapidfuzz<4.0,>=3.0`, and dbt-core requires metricflow. rapidfuzz is a
  direct dependency, so the `/v2` entry of `.github/dependabot.yml` has an `ignore` item for its major updates only.
- pandas 3.0.0: taipy-gui requires `pandas<3`. pandas is a transitive skip-key library (ADR-017), so it has no
  `ignore` item. Its record serves the age table below.

**The probe reads the file (item 1).** It reads it through `scripts/dependency_caps.py`, the one reader, as
`scripts/held_versions.py` does. The run fails when the file is absent, cannot be parsed or has no record. The
commit that ends the last cap changes that rule.

**The floor of a cap (item 1).** For a direct dependency, the probe replaces the exact pin of the package by the
floor in its temporary copy, because a floor beside an exact pin can never resolve. It must replace exactly one pin
line. For none or more than one, the result is `UNKNOWN`. For a transitive package, it adds the floor as a
constraint, as it does for an advisory. Each other direct pin stays exact. So a cap that only a newer dbt-core lifts
shows in the first week after v2 takes that dbt-core.

**The outcomes of a cap (item 2).** Only `BLOCKED` passes: the cap still binds. `MOVED` and `COLLATERAL` fail the
job, because the capped version resolves now and the cap ended. The person then removes the record and, for a direct
dependency, its `ignore` item. A package that left the lock gives `UNKNOWN`, because that result proves nothing for
a cap. `UNKNOWN` fails the job, as it does for an advisory.

**The guard.** `tests/unit/test_dependabot_policy.py` has two assertions on the caps. The major-only `ignore` items
of `/v2` equal the direct dependencies of the caps file (`test_the_major_only_items_equal_the_direct_caps`). The
planning step of the probe, on the real `pyproject.toml` and the real caps file, plans exactly the recorded caps and
replaces the real rapidfuzz pin (`test_the_probe_plans_each_recorded_cap_on_the_real_project`).

**The age of the skip-key libraries (items 4 and 5).** `scripts/held_versions.py` runs in a step of its own in
`check-v2-blockers`. It writes two tables to the step summary: one row for each skip-key library, and one row for
each record of the caps file. It fails in four cases: a library is more than 180 days behind; PyPI cannot be read; a
held version is not in the release list or is yanked; a capped version is not a release of its package. ADR-017
gives the rule for the numbers. The script and `scripts/dependency_caps.py` import the standard library only, and
the import test of item 4 covers both.

**The two steps (item 5).** GitHub skips a later step after a failed one by default. The later of the two steps has
the condition `if: ${{ !cancelled() }}`. So each of the two runs whatever the result of the other, and the job fails
when one of them fails. `tests/unit/test_cve_blockers_workflow.py` asserts the condition.

**Rejected: no `ignore` item for the rapidfuzz major.** The Dependabot job of that update then fails each week while
the cap binds, and a job that always fails is noise.
