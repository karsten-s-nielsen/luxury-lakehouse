# Dependabot resolution, 2026-12-25: design

**Status:** revision 18. Reviewers A and B approved revision 5 in round 5, with no new finding. Then the draft of the
plan found one false sentence, one date that was one run early, and points where the design left a decision open.
Revision 6 corrects them (§9, "The plan draft"). Revision 7 answers the three findings of round 6 (§9, "Round 6"), and
reviewers A and B approved it in round 7 with one common point to consider. Revision 8 answers that point and five
points of the plan draft, all in the backlog rule of D9 step 7 (§9, "Round 7"). A and B approved it in round 8, each
with one point to consider. Revision 9 answers the two (§9, "Round 8"), and A and B approved it in round 9 with no new
finding. The owner approved revision 9 on 2026-12-25, with the recommendation for each of P1 to P13. Revision 10
records that approval (§9, "The owner's approval"). It changes no decision, no pin and no step. Revision 11 adds D12
by the owner's decision O7 of 2026-12-27: the live HF tiers of §5.1 ran no test, because a test helper of `main`
reads a file at import that the job image does not hold (§9, "The stop of the live HF tiers"). It changes no other
decision and no pin. A and B approved revision 11 in round 10, A with one point: the guard of D12 did not read the
`COPY` lines of the job Dockerfile. Revision 12 answers it in D12 (§9, "The amendment review"). The cycle commit of
revision 12 is in `main` as `f649010f` (pull request #702, a squash merge of 2026-12-28; its branch was
`chore/dependabot-resolution-2026-12`, from `main` at `170d0e61`). Revision 13 adds D13 by the owner's decision O8
of 2026-12-28: the backlog read of D9 step 7 failed on the live lake, because the tool reads a discovery query with
one DuckDB thread (§9, "The stop of the backlog read"). It adds P14 and P15 for the owner, and it records the result
of D9 step 3 (§9, "The first Dependabot jobs after the merge"). It changes no pin and no other decision. A and B
approved revision 13 in round 12, A with three points and B with two. Revision 14 answers them (§9, "The stop of
the backlog read"). A and B approved revision 14 in round 13, with no finding. Revision 15 makes one sentence
exact, in two places: the removal of `dep2` waits for both reads after a deploy of 0.4.3 (a point of the plan
round). The owner approved revision 15 on 2026-12-28, with the recommendation for P14 and for P15. Revision 16
records that approval and those answers (the block of 2026-12-28 below, and §6.1). It changes no decision, no
pin and no step. Revision 17 records the owner's decision O9 of 2026-12-28: the proof run on Databricks of D5
and its load probe do not happen (§9, "The proof on Databricks"). It changes no pin. Revision 18 answers the
review of that record: §5.4 says what a later run of the four tasks proves and what it does not. No pin changed
since revision 5. The work of D13 is one commit on the branch
`fix/v2-compare-locks-run-caps` (from `main` at `f649010f`), with a second pull request.

**The owner's request (verbatim, 2026-12-25):** "Yes, i also want to resolve any dependabot prs properly".

**The owner's decisions (2026-12-25, by the question dialog; the labels are verbatim):**

- O1, the two v2 bumps that change the compute skip key (duckdb 2.0.1, xxhash 4.1.0): "Hold both (Recommended)".
- O2, the state of v1: "v1 retires within weeks". The text of that option: take the mlflow-skinny fix with its
  ADR-046 lockstep; add the 27 filelock entries and the 1 pillow entry, then dismiss the 28 alerts; close the four
  other root pull requests (#687, #686, #685, #680) with a note; switch off Dependabot version updates for the root.
- O3, the weekly CVE Review and the held production Space: "Report the hold apart (Recommended)". The text of that
  option: a target under a recorded owner hold lists its findings, and the job fails only for findings elsewhere.
- O4, the width of the hold: "All six (Recommended)". The text of that option: Dependabot opens no version pull
  request for any of the six direct v2 pins of the skip key. Security updates still arrive. The six are bumped
  together in a deliberate re-key cycle. A guard test keeps the hold list equal to the skip-key list.
- O5, the three pull requests that serve only the v1 infrastructure (#694, which is #700 since the run of
  2026-12-25; #692; #677): "Close and switch off (Recommended)". The text of that option: close the three with a
  note; switch off Dependabot version updates for Terraform; hold the AWS credentials action. No Terraform Apply
  runs for them.
- O6, the v2 queue behind Dependabot's limit of 5 open pull requests: "Whole queue now (Recommended)". The text of
  that option: the cycle takes every outdated v2 direct dependency that is not held and is past the 7-day wait, in
  the one cycle commit. Each bump gets a changelog check against the v2 code that uses it, by a research workflow
  with a second agent that tries to refute each result. A major bump that the check cannot clear comes back to the
  owner. Dependabot then sends one grouped pull request each week for v2 minor and patch updates.

**The owner's decision of 2026-12-27 (by the question dialog; the label is verbatim):**

- O7, the place of the fix for the fault that stopped the live HF tiers (D12): "Fix in this cycle (Recommended)".
  The text of that option: "I amend the spec and the plan with this fix and a guard test that fails today.
  Reviewers A and B review the amendment and the fix. Then the local checks, the Mac tier, the rehearsal and the HF
  tier run again on the new tree. One pull request. Your choice approves this scope; the text comes back to you only
  if a reviewer point needs your decision."

**The owner's decision of 2026-12-28 (by the question dialog; the label is verbatim):**

- O8, the way to the backlog record after the stop of D9 step 7 (D13): "Wrapper now, fix as cycle PR (Recommended)".
  The text of that option: "I run the backlog read once through a scratch wrapper in the dep2 folder that sets the
  tool to 4 threads. Read-only, no repo change. The deploy question follows today with those numbers. The tool fix
  then comes as an amendment of this cycle: spec and plan text, a test first, reviewers A and B, one commit, a second
  pull request."

**The owner's answers of 2026-12-28 to the amendment of D13 (by the question dialog; each question, label and
option text is verbatim):**

- The amendment. The question: "Do you approve the amendment for the tool fix of your decision O8: spec revision 15
  (new decision D13, section 5.6, P14, P15) and plan revision 10 (new Phase C, tasks FX-1 to FX-8) of the Dependabot
  resolution cycle? Reviewers A and B approved revisions 14 and 9; revisions 15 and 10 add only the three small
  corrections that the reviewers asked for. The fix: the script v2/scripts/compare_locks.py runs each discovery query
  with the thread count and memory limit of the lake's saved config (4 threads on the Mac Mini), and each other read
  keeps one thread. The approval starts the work on the branch fix/v2-compare-locks-run-caps, test first. It approves
  no commit, no push, no pull request, no merge and no deploy." The answer: "Approve (Recommended)".
- P14 (§6.1). The question: "P14: which proofs run on the tree of the second commit (the tool fix)? The commit changes
  eight files: the proof tool, its test file, one runbook sentence, the version (0.4.2 to 0.4.3) in v2/pyproject.toml
  and v2/uv.lock, TODO.md, the spec and the plan. It changes no file below v2/src, v2/dbt or v2/deploy and no library
  version." The answer: "Section 5.6 (Recommended)".
- P15 (§6.1). The question: "P15: what happens on the Mac Mini after the second commit (version 0.4.3) is merged? The
  Mac Mini runs 0.4.2 since today. 0.4.3 differs only in the proof tool, its tests, one runbook sentence and the
  version number. The install does not run the tool." The answer: "Deploy 0.4.3 later (Recommended)". The text of that
  option: "After the merge, and only after you have judged the first nightly of 0.4.2, I ask you for the deploy of
  0.4.3 as its own question at that time. The order keeps the rollback on 0.4.1 until that nightly is judged. Then the
  install runs the tree of main."
- Pull request #703. The question: "What do you want for Dependabot pull request 703 (pyarrow-stubs 26.0.1.20261216 to
  26.0.1.20261221 in v2, a type-stub package for development only)? Its three v2 checks are green. It changes
  v2/pyproject.toml and v2/uv.lock, the same two files that the tool fix changes for the version number." The answer:
  "After the fix (Recommended)". The text of that option: "Pull request 703 stays open until the second commit is
  merged. Dependabot then rebases it by itself, and I ask you for its merge at that time. main does not move while the
  fix is in work, so no check and no review has to repeat."

**The owner's decision of 2026-12-28 on the proof on Databricks (a message; verbatim):**

- O9, the proof of mlflow-skinny on Databricks (D5, D9 step 6, P11): "databricks auth is not happening, I am
  remote, and there is no need to waste compute resources on it either way". The sign-in of the session to
  Databricks was not valid, and the session had asked the owner to sign in. So the run of the four tasks and
  the load probe do not happen, and no gate asks for them.

**The owner's answer to P1 to P13 (§6.1), 2026-12-25:** the recommendation for each. The question (verbatim): "Do you
approve spec revision 9 of the Dependabot resolution cycle, with the recommendation for each of P1 to P13? Your
approval covers the spec only: no commit, push, pull request, merge, Mac write or Databricks run." The answer
(verbatim): "Yes". P5 to P13 were new in revision 2. The reviews found P5 to P11. The author's check of that revision
found P12 and P13, and it changed P2, P4, P6, P7 and P11 (§9). The spec was written for the recommended answer of
each, so the answer changes no other text.

## 1. Goal

Resolve every open Dependabot pull request and every open Dependabot alert the proper way of this repository, and
remove the causes that let them pile up, so that:

- no Dependabot pull request stays open without a decision of the owner (13 are open, R1);
- each open alert has one recorded resolution: a fix, a justified ignore entry (ADR-075), or a dismissal that cites
  its entry (29 are open, R2);
- no direct v2 dependency stays outdated, except the held skip-key libraries (D2), a release inside the 7-day wait,
  and a release that a named cap blocks (R5, D3);
- a dependency bump can no longer change the library part of the compute skip key without a deliberate decision (D2).
  One patch bump of pyarrow cost nine long nightlies in 2026-12 (R4). The key has two more parts: the code and the
  input content. For its own bumps the cycle proves before the deploy that the code part and the library part do not
  change on the live lake (§5.3). It proves the input content on a rehearsal lake of public matches (§5.2) and, for
  the name matching, on every real name (§5.3). The input content of the private matches is judged at the first
  nightly after the deploy (§5.4, D9 step 7);
- the checks on `main` are green: v2 CI, the audit step of Python CI, the weekly CVE Review, and the Dependabot
  security job of the root (R3);
- the live HF tiers can run their tests in the job image again, and a guard in the default tier keeps that (D12,
  added by the owner's decision O7 of 2026-12-27);
- the backlog read of the runbook works at the size of the live lake, and unit tests keep the rule behind it (D13,
  added by the owner's decision O8 of 2026-12-28);
- after the cycle, v2 gets one grouped pull request each week for its minor and patch updates, and one pull request
  for each major update (D4). The GitHub Actions keep their grouped pull request (D7). The root gets security updates
  only (D7). Terraform gets no Dependabot update: Dependabot has no security updates for Terraform (R7), and D7
  switches off its version updates (O5).

The cycle does not promise that the pull request list stays empty. The merge changes `.github/dependabot.yml`, and
Dependabot starts its jobs within minutes of such a change (R7). The 7-day wait applies on the day of the merge too.
Those jobs open the grouped v2 pull request when a minor or patch release exists that is 7 days old on that day and
newer than a pin of the commit; sparse-dot-topn 1.3.0 is free from 2027-01-01. They open one pull request for each
major update that is open then. From 2026-12-28 they open one pull request for authlib 1.10.0, which stays red until
its check is done (D4, T7, P2). That is the intended steady state.

## 2. Governing documents

- `CLAUDE.md` (owner, global): scope is the owner's; no commit, push, pull request or merge without the owner's yes
  for that action; one commit for a cycle; one feature branch; two independent reviewers.
- `AGENTS.md` (root): the seven local checks; ADR-046; ADR-075; no silent degradation.
- `v2/AGENTS.md`: exact pins; each v2 cycle commit raises `version` in `v2/pyproject.toml`.
- `.github/workflows/v2-ci.yml`: the static checks of v2 (ruff check, ruff format check, pyright, lint-imports,
  `scripts/pip_audit.py`) and its test run on 3 systems.
- ADR-046 (`docs/superpowers/adrs/`): the serverless environments pin exact versions that equal `uv.lock`.
  `scripts/sync_tf_env_pins.py` writes them; `src/tests/test_terraform_env_dep_parity.py` guards them.
- ADR-075: an exception records the condition or the date that ends it, and something automated notices it.
- v2 ADR-017 (`v2/docs/adrs/`): the compute skip key; item 4 puts the library versions in the key.
- v2 ADR-020: the weekly re-test of the v2 ignore entries.
- The spec of the last Dependabot cycle, `docs/superpowers/specs/2026-11-30-dependabot-resolution-design.md`: the
  precedents for one commit (its D1), an entry for each reported advisory (its D2), the owner-gated task run that
  proves an environment pin (its D4), and the order of the outward actions (its §6).
- `v2/docs/specs/2026-12-01-v2-local-install-first-class-design.md`, lines 1165 to 1206: the measured cost of the
  last re-key.
- `TODO.md` D67: the owner holds the production Space `luxury-lakehouse/soccer-analytics-app` on its 2026-09-01
  code and requirements.

## 3. Inventory (2026-12-25, `main` at `170d0e61`)

Evidence files are in `D:\Temp\claude-skunk\scratch\dep2\`. `triage.json` holds the result of a triage workflow
(6 research agents and 3 verifying agents; of 127 claims, 115 confirmed, 9 partly, 1 refuted, 2 not verifiable).
The facts below use the corrected values.

**R1. The 13 open pull requests** (read at 13:58Z, after the weekly Dependabot run of 2026-12-25; all from
Dependabot; each has one commit; each is blocked only by the review rule of `main`).

| PR | Scope | Change | State of its checks | This cycle |
| --- | --- | --- | --- | --- |
| #701 | v2, dev group | import-linter 2.17 to 2.18; ruff 0.17.6 to 0.17.8 | v2 CI green on 3 systems | D3 supersedes it |
| #684 | v2 | duckdb 2.0.0 to 2.0.1 | v2 CI green | closed under the hold (D2) |
| #682 | v2 | xxhash 4.0.2 to 4.1.0 | v2 CI green | closed under the hold (D2) |
| #681 | v2 | authlib 1.9.1 to 1.9.10 | v2 CI green | D3 supersedes it |
| #679 | v2 | pyyaml 6.0.3 to 6.0.4 | v2 CI green | D3 supersedes it (6.0.5) |
| #687 | root | plotly 7.1.0 to 7.2.0 | green, run of 2026-12-04 | closed (O2) |
| #686 | root | sparse-dot-topn 1.2.0 to 1.2.1 | red: `test_tf_exact_pins_match_uv_lock` | closed (O2) |
| #685 | root | click 8.4.2 to 8.5.1 | green, run of 2026-12-04 | closed (O2) |
| #683 | root | mlflow-skinny 3.16.1 to 3.18.0 | red: the same test | D5 supersedes it (3.18.2) |
| #680 | root | pyyaml 6.0.3 to 6.0.4 | green, run of 2026-12-04 | closed (O2); see P1 |
| #700 | Terraform | provider databricks 1.145.0 to 1.149.0 (its notes list breaking changes) | plan green | closed (O5) |
| #692 | Terraform | provider aws 6.74.0 to 6.75.0 | plan: "No changes" | closed (O5) |
| #677 | Actions | aws-actions/configure-aws-credentials 6.3.1 to 6.3.3 | plan green | closed (O5) |

The four older v2 runs are on bases 5 to 8 commits behind `main`. The five root runs are from 2026-12-04 13:55Z,
before the advisories of R2 existed.

The weekly run of 2026-12-25 (13:51Z to 13:54Z) replaced #695 with #701 and #694 with #700, and it moved #677 to
6.3.3. `/v2` still has 5 open pull requests, so its queue stays blocked. The job of the group `v2-dev-tooling`
ended as a failure (run 51795376952): the newest types-boto3[s3] past the wait is 1.45.3, and it does not resolve
(R6). Dependabot left that member out, closed #695 and opened #701 with the other two members. The log of that
job shows how a group is built: one `uv lock --upgrade-package <name>==<version>` for each member, in sequence.

**R2. The 29 open alerts.** All are on the root `uv.lock`. `v2/uv.lock` has no open alert.

- 27 on filelock (alerts 178 to 204, created 2026-12-06). 26 are fixed in filelock 4.3.0 and 1 in 4.2.12. Both
  need Python 3.11 or newer. The root pins `requires-python ==3.10.*` and locks filelock 4.1.0. No alert has an
  entry in `.pip-audit-ignores.yml`. 23 are low and 4 are medium.
- 1 on pillow (alert 206, GHSA-rr9w-vmjp-9cg9, CVE-2026-137940, medium, published 2026-12-22). The range is
  `<= 13.0.0`. No fixed release exists. The fault is in the divide and modulo operators of `ImageMath`. The root
  locks pillow 12.3.0. No `*.py` file of the repository uses `ImageMath`. v2 has no pillow.
- 1 on mlflow-skinny (alert 205, high, GHSA-28fh-3wp4-rx6v, CVE-2026-150441). The range is `>=3.7.0,<3.18.0`. An
  authenticated user of an MLflow server reads the artifacts of another trace. The fix is 3.18.0. The root locks
  3.16.1. The highest release for Python 3.10 is 3.18.2 (2026-12-17); 3.19.0 needs Python 3.11.

**R3. Checks that are red or will be red.**

- The weekly CVE Review (`.github/workflows/cve-blocker-review.yml`, job `audit-resolutions`) was red on
  2026-12-07, 2026-12-15 and 2026-12-21. Each run reports filelock 4.1.0 in the four lock resolutions (`base`,
  `taipy-app`, `dbt`, `sdk`) and in `space-staging`, and 69 findings in 10 packages in `space-production` (the held
  Space, `TODO.md` D67). Inferred: the run of Monday 2026-12-28 also reports the pillow advisory.
- The Dependabot security job "uv in /. for filelock, ..." fails at each run since 2026-12-06 with
  `all_versions_ignored`. It is the grouped security job of the root (`python-security`). pillow and filelock have a
  whole-dependency `ignore`. The job stops before it can open the mlflow-skinny security update.
- Python CI last ran on `main` on 2026-11-30 (success). Inferred: its step "Audit dependencies" is red at its next
  run, because 29 advisories have no entry. mlflow-skinny is in the Python CI environment (extra `mlflow`) and not
  in the four resolutions of the weekly audit.
- In `python-ci.yml`, on a push to `main`, "Upload wheel to HF Hub" (line 119) and "Deploy wheel to Databricks"
  (line 159) run before "Audit dependencies" (line 173). A red audit on `main` comes after the deploy.

**R4. A library bump re-keys every match.** `TRACKING_LIBRARIES` (`v2/src/lakehouse/compute/input_key.py:184`) names
ten libraries: silly-kicks, numba, llvmlite, numpy, scipy, pandas, pyarrow, duckdb, xxhash, defusedxml. Their
installed versions are in the skip key of each compute step. Six of the ten are direct pins of `v2/pyproject.toml`:
defusedxml, duckdb, numpy, pyarrow, silly-kicks, xxhash. Dependabot bumps direct pins only (`allow: direct`).

Dependabot pull request #672 (pyarrow 26.0.0 to 26.0.1, merged 2026-11-30) reached the Mac Mini with the deploy of
2026-12-14. It re-keyed all 169 tracking matches. Eight nightlies of 3 h 40 min to 3 h 56 min computed 124 of them.
A run at normal priority on 2026-12-22 computed 44 more in 3 h 31 min (the local-install spec, lines 1165 to 1206).
Inferred for a new re-key at normal priority: about 13.5 h, which is about 4 nightlies at the layer budget of
12,300 s. The HF lake has 91 tracking matches, about 21.3 h. A rollback of a release re-keys back.

**R5. The v2 queue.** Dependabot keeps at most 5 open version pull requests for one ecosystem entry. `/v2` has been
at that limit since 2026-12-04. `uv tree --frozen --outdated --depth 1 --all-groups` in `v2/` lists 23 outdated
direct dependencies (`v2-outdated.txt`). The target of each is the newest release that was at least 7 days old on
2026-12-25 (cutoff 2026-12-18) and that resolves (`v2-targets.json`, from the PyPI upload times).

| Package | Now | Target | Newer, inside the wait | Class |
| --- | --- | --- | --- | --- |
| authlib | 1.9.1 | 1.9.12 | 1.10.0 (2026-12-21) | take |
| boto3 | 1.44.10 | 1.45.5 | 1.45.6 to 1.45.8 | take |
| cryptography | 50.0.2 | 51.0.1 | | take (a major) |
| dbt-core | 1.12.6 | 1.12.8 | | take |
| dbt-duckdb | 1.11.1 | 1.12.0 | | take (a minor) |
| filelock | 4.3.3 | 4.7.0 (uploaded 2026-12-18T23:46Z) | | take |
| huggingface-hub | 2.4.0 | 2.8.0 | | take |
| opentelemetry-api | 1.45.2 | 1.46.2 | | take |
| opentelemetry-sdk | 1.45.2 (pin `>=1.45.1`) | 1.46.2 in the lock; the pin stays (D3) | | take |
| pyyaml | 6.0.3 | 6.0.5 | | take |
| rapidfuzz | 3.14.6 | 3.14.7 | | take; the major 4.0.1 is blocked by a cap (R6, P5) |
| scikit-learn | 1.9.1 | 1.10.0 | | take (a minor) |
| sparse-dot-topn | 1.2.0 | 1.2.1 | 1.3.0 (2026-12-25) | take |
| zstandard | 0.25.0 | 0.26.0 | | take |
| import-linter (dev) | 2.17 | 2.18 | | take |
| pyarrow-stubs (dev) | 20.0.0.20260819 | 26.0.1.20261216 | three newer | take (a major) |
| ruff (dev) | 0.17.6 | 0.17.8 | | take |
| types-boto3[s3] (dev) | 1.44.10 | 1.45.5, as two pins (D3) | | take; the extra does not resolve at 1.45 (R6) |
| duckdb | 2.0.0 | | 2.0.1 is outside the wait | held (D2) |
| numpy | 2.5.4 | | 2.5.5 is outside the wait | held (D2) |
| pyarrow | 26.0.1 | | 27.0.0 (2026-12-21) | held (D2) |
| silly-kicks | 4.145.0 | | 4.159.0 outside; 4.162.0 newest | held (D2) |
| xxhash | 4.0.2 | | 4.1.0 is outside the wait | held (D2) |

defusedxml 0.7.1 is current.

**R6. The trial resolution.** A copy of `v2/pyproject.toml` and `v2/uv.lock` in `v2-trial\` got the target pins and
one `uv lock` (authlib at 1.10.0 for the trial).

- rapidfuzz 4.0.1 does not resolve. dbt-core 1.12.8 needs metricflow 0.213.0 or newer, and metricflow needs
  `rapidfuzz<4.0,>=3.0` (PyPI metadata of metricflow 0.214.0).
- types-boto3[s3] 1.45.5 does not resolve. It needs `types-boto3-s3>=1.45.0,<1.46.0`, and the newest
  `types-boto3-s3` is 1.44.6 (2026-11-19).
- With rapidfuzz 3.14.7 and types-boto3[s3] 1.44.23 the resolution succeeds. 23 packages change: the 18 direct ones
  of R5 and 5 transitive ones (botocore 1.44.15 to 1.45.8, dbt-core-experimental-parser 2.0.8 to 2.0.15, grimp 3.20
  to 3.21, hf-xet 1.7.0 to 1.8.2, opentelemetry-semantic-conventions 0.66b2 to 0.67b2).
- botocore 1.45.8 was uploaded on 2026-12-23, inside the wait. boto3 1.45.5 accepts botocore 1.45.5. Of the 23
  packages of the trial, only botocore and the trial's authlib 1.10.0 are newer than the cutoff.
- None of the ten skip-key libraries moves.
- The trial of the design of D3 (`v2-trial3\`): authlib 1.9.12, psutil as a production pin, the two stub pins
  `types-boto3==1.44.23` and `types-boto3-s3==1.44.6`, `opentelemetry-sdk>=1.45.1` unchanged, and
  `uv lock --upgrade-package "botocore==1.45.5"`. It resolves. The same 23 packages change, with botocore at
  1.45.5. opentelemetry-sdk moves to 1.46.2 by itself, because it requires the api of its own version. None of
  the ten skip-key libraries moves.
- The trial of the stub target (`v2-trial-boto\`, the author's check of revision 2): the lock of `v2-trial3\` with
  `types-boto3==1.45.5` beside `types-boto3-s3==1.44.6`. It resolves, and types-boto3 is the one package that changes.
  A strict pyright run on v2 with these two stub versions gave 0 errors. So without the extra the target rule of R5
  gives 1.45.5 (uploaded 2026-12-18T23:24Z).
- The root trial (`root-trial\`, `uv lock --upgrade-package "mlflow-skinny==3.18.2" --upgrade-package
  "pyyaml==6.0.5"`): exactly three packages change (mlflow-skinny, python-multipart 0.0.32 added, pyyaml), and the
  revision stays 3.
- The local uv (0.9.28) writes lock `revision = 3`. `v2/uv.lock` on `main` has `revision = 5`, written by Dependabot
  with uv 0.13.7 (the log of run 51795376952). The root lock has revision 3.

**R7. Upstream facts** (verified in the triage unless marked).

- pyyaml 6.0.4 has a merge-key regression. 6.0.5 (2026-12-15) fixes it, and it fixes CVE-2026-142207
  (GHSA-q489-h3j7-j39m, medium): a CPU denial of service in `construct_yaml_int` through 6.0.4, reachable by
  `safe_load`. The advisory is unreviewed, so no tool reports it yet. v2 and v1 parse their own YAML.
- authlib 1.9.2 to 1.9.12 are security fixes on paths that v2 does not use. v2 uses only the Flask OAuth client
  (`v2/src/lakehouse/web/auth_hf.py`), in HF mode. GHSA-7wgf-r6fq-5h3c (medium, published 2026-12-23) has the range
  `< 1.10.0`. 1.10.0 changes client-side rules for the ID token. No CI test runs authlib's token exchange.
- duckdb-python 2.0.1 removes the `nanobind: leaked N instances!` report from release builds. This matters for the
  next cycle (the DuckDB leak check), not for this one.
- The root `scripts/submit_ac1_oneshot.py:64-65` mirrors environment pins by hand. It is stale (for example
  mlflow-skinny 3.13.0). No guard covers it.
- Three model loaders catch `Exception` and return no model (VAEP, DEFCON, and `src/ingestion/xg_shot_scorer.py:517`).
  The xG task and the DEFCON task then continue without an error; the VAEP preflight ends its task with an error. The
  xG loader logs "Loaded xg_model_v3 @Champion from MLflow" on success and "xg_model_v3 @Champion not found in MLflow
  registry" on the fallback.
- The dev schedule of the Databricks job is paused (`terraform/modules/workflows/main.tf:142`).
- GitHub documentation (repository `github/docs`): "`update-types` only affects _version_ updates, not _security_
  updates. Security updates will always be created regardless of the `update-types` setting."
  `open-pull-requests-limit` is marked "Version updates only"; a value of zero disables the version updates of a
  package manager; security updates have a separate fixed limit of 10.
- Dependabot has no security updates for Terraform. GitHub's table of supported ecosystems
  (`data/reusables/dependabot/supported-package-managers.md` of `github/docs`, read on 2026-12-25) gives for
  Terraform: version updates "Supported", security updates "Not supported". The GitHub Advisory Database names no
  Terraform ecosystem in its list of supported ecosystems. So the version updates are the one Dependabot signal for a
  Terraform provider, today too. The same table gives security updates as supported for `pip` and `github-actions`;
  the security job of the root shows them for `uv` (R3).
- A grouped Dependabot job updates one member at a time (R1). A member that cannot resolve is left out, and the
  job ends as a failure. So two exact pins that require each other's exact version can never move: each single
  update is unsatisfiable. opentelemetry-sdk requires `opentelemetry-api` of its own version; boto3 requires
  botocore of its own patch level or newer.
- A change of `.github/dependabot.yml` on the default branch starts Dependabot jobs at once. GitHub's documentation
  says so (`data/reusables/dependabot/initial-updates.md` of `github/docs`), and this repository shows it: the push of
  `7bfdfde0` on 2026-11-30 at 23:01Z started six Dependabot jobs within 10 seconds, and the pull requests #671 to #674
  followed within 3 minutes (reviewer A, round 1).
- An `ignore` item with a `versions` key stops the security updates of those versions (the source of
  `dependabot-core`, `ignore_condition.rb`). An item that names the dependency with no `update-types` and no
  `versions` stops them in this repository: the two such items of the root end the grouped security job with
  `all_versions_ignored` (R3). The main branch of that source file does not show this second rule for a single
  security update, so R3 is its evidence. The name comparison lowers the case, turns each run of `-`, `_` and `.` into
  one `-`, and drops an extra (`name_normaliser.rb`), so `Silly_Kicks[parse-dfl]` matches `silly-kicks`. A wildcard
  name matches each dependency that fits its pattern (`update_config.rb`).
- Dependabot moved the opentelemetry pair once already. Pull request #650 (merged 2026-11-25) changed the pin
  `opentelemetry-api==1.45.1` to `1.45.2`, and its lock diff also moved opentelemetry-sdk to 1.45.2 under the floor
  pin. That was an individual update, not a group.
- GHSA-7wgf-r6fq-5h3c is a repository advisory of `authlib/authlib` (published 2026-12-23T12:05Z, medium, range `<
  1.10.0`). The global advisory database of GitHub does not hold it yet (the request answers "Not Found"), so
  Dependabot does not report it. Reviewer A got the same answer from OSV.
- The merge of this cycle starts three automatic actions on live systems. Terraform Apply runs for a change under
  `terraform/**`. Python CI runs for a change of the root `uv.lock`; it builds the wheel, uploads it to the HF Hub and
  deploys it to Databricks. Lakebase Maintenance (`.github/workflows/lakebase-grants.yml:54-57`) runs after each
  successful Terraform Apply run on `main`; its job is skipped for another conclusion (line 85). As its daily run
  does, it applies ownership, grants, workspace permissions and indexes to the live Lakebase, and its first step can
  delete a synced table whose checkpoint is broken and create it again (lines 152 to 161).
- The key part "input content" of the skip key is `read_content_hash` for each declared read of a step: the row count
  and sums of MD5 over `to_json(row)`. The key part "code and libraries" is `static_part(<code modules>)`
  (`v2/src/lakehouse/compute/input_key.py`). No module that this cycle edits is in a code-module list of the key (a
  parser checked `bronze/arrow.py`, `runs/dbt.py`, `storage/ledger.py`, `deploy/hf.py`, `web/auth_hf.py`,
  `storage/hf.py`, `config/store.py`, `storage/local.py`, `deploy/switch.py` and `ops/doctor.py`).
- A copy of the Mac lake does not open at another path, and a way around that is unsafe.
  `v2/docs/evidence/2026-11-28-ops-ui/README.md:17-18` records it: the check of the roots refuses the copy, and
  `lakehouse relocate` refuses an encrypted lake. DuckLake stores an absolute `data_path` in the catalog. Reviewer A
  probed a copied, unencrypted catalog on duckdb 2.0.0: a table that was dropped and created again wrote its new file
  into the folder of the original lake. The same record gives the method that works: a lake that the code builds in
  its own folder on the Mac, with `LAKEHOUSE_LAKE_ROOT`, `LAKEHOUSE_RESTRICTED_ROOT` and `LAKEHOUSE_CONFIG_DIR` set to
  that folder.
- A `lakehouse` command loads the owner's credentials file itself at its start (`lakehouse.startup`, `start_process`;
  `cli.py` calls it before each handler). The path of that file never follows `LAKEHOUSE_CONFIG_DIR`
  (`credentials.py`, `default_credentials_path`); `LAKEHOUSE_CREDENTIALS_FILE` names another path. The encryption key
  is read from the environment only (`storage/encryption.py`). `v2/docs/ops/deploy.md:781-790` records that the key of
  the Mac lake is in that file and that the scheduled tasks name the file through `LAKEHOUSE_CREDENTIALS_FILE`. A
  script gets the key only when it calls `start_process` itself; the callers of today are `cli.py`, `web/__main__.py`
  and `scripts/check_hf_token.py`. No code ties the key to one lake, so a second lake can use it.
- `CatalogReader` (`v2/src/lakehouse/catalog/reader.py`) attaches the published version of a lake with `READ_ONLY`,
  and it uses a private temp folder outside the lake. The operator app reads the live lake that way.
  `resolve.records.load_records(conn, entity)` reads the input records of the name matching from a connection. The
  candidate functions (`team_candidates`, `competition_candidates`, `player_candidates`, `match_candidates`) give the
  same result for the same records in the same order; `player_candidates` breaks a tie by the smaller index.
  `match_candidates` also takes the team clusters, which `resolve_all` computes with `resolve_clusters`
  (`resolve/links.py:362`). No public function gives those clusters outside `resolve_all`. `resolve_clusters(records,
  links)` is pure (`resolve/nway.py:79`), so a script can build them from the stored team links of the published
  version. The hand decisions are objects of the lake's config store (`resolve/decisions.py`, `DecisionStore`), not a
  table. Only `tfidf.py`, `teams.py`, `players.py` and `matches.py` call the bumped libraries; the clustering
  (`nway.py`, `links.py`) does not. An `EntityRecord` holds the name, the short name, the birth date, the jersey, the
  position and the team of a player (`resolve/model.py:53-70`).
- The weekly probe `v2/scripts/cve_blockers.py` (v2 ADR-020) floors a package at a release in a temporary copy of
  `v2/pyproject.toml` and `v2/uv.lock`, runs `uv lock`, and gives `BLOCKED`, `COLLATERAL`, `MOVED` or `UNKNOWN`. It
  reads `v2/pip-audit-ignores.toml` only.
- `lakehouse init` creates the two roots, `bootstrap.json`, the config folder and `install.json` (`cli.py`, `_init`).
  It needs the option `--lake`; the variable `LAKEHOUSE_LAKE_ROOT` alone is refused. It opens no catalog. The first
  `lakehouse run` creates the catalog, and its `DATA_PATH` is `<lake root>/data/` of the resolved lake root
  (`catalog/working.py`, `catalog/duck.py:130-137`). The line `encrypted` of the init output says only that a valid
  key was in the environment. The lake's own record is `encrypted` in `catalog/CURRENT`, which the first commit
  writes. init exits with 2 when `uv` or `git` is not on the `PATH` and no `--tool` option names it. Its default
  profile `laptop` has `raw_archive: false`; `staging` and `hf` have `raw_archive: true`
  (`config/defaults.yaml:50-52`). A reparse without the raw archive fails with "no raw copy".
- With `LAKEHOUSE_LAKE_ROOT`, `LAKEHOUSE_RESTRICTED_ROOT` and `LAKEHOUSE_CONFIG_DIR` set, the roots, the lease,
  `bootstrap.json` and `install.json` are under those folders (`storage/roots.py`, `install/manifest.py`). Five things
  do not follow them: the credentials file; the listing cache, which a run writes (`LAKEHOUSE_CACHE_DIR`, else
  `lakehouse/cache` under the user's cache folder, which is `~/Library/Caches` on macOS; `wiring.py:61-73`); the temp
  folders (`TMPDIR`); the DuckDB extension folder (`LAKEHOUSE_DUCKDB_EXTENSION_DIR`; `catalog/duck.py:36`); and the
  folders of uv, which `uv sync` writes: its cache (`UV_CACHE_DIR`) and a Python that it downloads
  (`UV_PYTHON_INSTALL_DIR`). The launchd labels are one set for a machine.
- A reparse writes the bronze rows of its match again, with a new `_ingested_at` and a new `_run_id`
  (`parsers/columns.py:37-47`; `bronze/schemas.py:67-74`). Each SPADL step hashes `SELECT *` of the event rows of the
  match (`compute/spadl_actions.py`). So each reparse computes the SPADL of that match again, with no change of a
  library. The tables that the tracking steps read have no audit column. `_ingested_at` is a `TIMESTAMPTZ` inside
  `to_json`, so the read hash also depends on the time zone of the session: a probe on duckdb 2.0.0 gave different
  sums for UTC and for America/New_York. `v2/tests/unit/test_reparse.py` passes no compute step, so no test shows the
  recompute. Nobody ran a real reparse for this check.
- A new lake has no measured bands: `load_bands` gives `None` before a measurement (`resolve/bands.py:41-47`), and
  `write_bands` has no caller in `v2/src`, `v2/scripts` or `v2/tests`. Without bands and without hand decisions the
  resolver makes no link, and each pointer is its own record. The candidates, the scores and the runner-ups are then
  stored in `ops_review_queue` only. Nobody read whether the live lake holds bands, links or decisions (§5.3 reads
  it).
- The records of a run. `ops_card_matches` (the view `fct_workflow_matches`) has one row for each run, card and
  visited match, with the outcome `written`, `done`, `empty`, `failed` or `abandoned` (`compute/base.py:220`). `done`
  means that the skip guard matched. `empty` stores no key, so each run scores that match again. The run also prints
  one `compute match` line for each of those visits (`compute/base.py:241`). No CLI command prints the rows of
  `ops_card_matches`. `ops_match_steps` gives the ingest outcome of a match (`runs/history.py:52`: added, changed,
  unchanged, failed, excluded, moved, quarantined). `ops_pointer_moves` names the record whose pointer moved, with the
  run. A run makes up to three dbt builds, and `run_results.json` holds only the last one; `record_model_spans` writes
  one `lakehouse.dbt.model` log line for each model, and a failed build writes an `ops_errors` row of the kind
  `dbt_failed` (`runs/run.py:1013`). Each run publishes a new version of the lake at its end (`runs/run.py:950`).
  `lakehouse status` reads stored state and does not compute a key (`services/workflows.py:618`).
- A compute step computes a match for more reasons than a changed key part. A match that an earlier run deferred,
  failed or did not reach is computed by a later run (`compute/base.py`, `deferred_matches`; the soft deadline of a
  layer). A step records each visit of a match with one of five outcomes: `written`, `done` (the skip key matched),
  `empty`, `failed` or `abandoned` (`compute/base.py:218-220`). A match that a run did not reach gets no visit record:
  the loop only counts it (`compute/base.py:672-675`). A change of the visibility of a match updates `_visibility` in
  its bronze rows (`catalog/visibility.py`, `reapply_visibility`), and `_visibility` is inside `SELECT *`.
- `lakehouse verify` checks each kept version file against the size and the SHA-256 of its manifest, and that each
  named data file exists (`catalog/verify.py`). It opens no data file.
- The VAEP model is loaded with `mlflow.pyfunc.load_model` (`src/ingestion/spadl_vaep.py:472`) in production only by
  the task `preflight_spadl_vaep`, and only when the preflight finds new work (`spadl_vaep.py:1436-1450`). The
  iterations of `compute_spadl_vaep` read cached model bytes from the UC Volume and do not call mlflow.
  `compute_defcon_lite` ends as skipped ("No new work") before any load when its guards count 0
  (`src/ingestion/defcon_lite.py:69`). The unit tests of both loaders replace `mlflow.pyfunc` by a mock.
  `scripts/submit_psxg_oneshot.py` is the precedent for a one-off run on serverless; it calls an entry point of the
  wheel.
- `scripts/manage_space.py:233-247` compiles the Space requirements with `uv pip compile` into the existing output
  file, with no upgrade option; uv keeps the pins of an existing output file. The local
  `hf_taipy_app/requirements.txt` (not in git) pins plotly 7.2.0. The production deploy that `TODO.md` D67 plans ships
  the pins of 2026-11-30 and does not compile.
- Python CI does not run for a change of `.github/dependabot.yml` alone (the `paths` of `python-ci.yml`). So
  `test_dependabot_only_dev_deps_grouped` in `src/tests` does not run for such a change. v2 CI will run for it (D2
  item 5).
- The skip-key libraries against PyPI on 2026-12-25 (final releases that are not yanked; `held_table.py` in the
  scratch folder): silly-kicks 4.145.0 is 25 days behind (4.146.0, 2026-11-29; the newest is 4.162.0); numpy 2.5.4 is
  39 days behind; duckdb 2.0.0 is 34 days behind; xxhash 4.0.2 is 45 days behind (4.1.0, 2026-11-09); pyarrow 26.0.1
  is 3 days behind (27.0.0). numba, llvmlite, scipy and defusedxml are current. pandas 2.3.3 is 337 days behind pandas
  3.0.0 (2026-01-21), and no newer 2.x release exists. taipy-gui 4.1.2 requires `pandas<3` (PyPI metadata). The v2
  lock holds taipy-gui and no taipy-core. So no v2 lock can take pandas 3.
- The Mac install, read on 2026-12-25 with no write. The live release is
  `releases/98947e65d6befadc2d33940a20a70b4c43d1c826`, with Python 3.12.16. That name is the git tree id of `v2` at
  `170d0e61`, so the live code is the tree of `main`. The time zone of the Mac is America/New_York. The two task
  definitions set no `TZ`, no `SILLY_KICKS_*` variable and no `LAKEHOUSE_CACHE_DIR`, so the listing cache is
  `~/Library/Caches/lakehouse`. They name the credentials file (`~/Library/Application
  Support/lakehouse/credentials.env`; the path has a space) and, under `/Volumes/Development/lakehouse`, the temp
  folder, the extension folder and the two uv folders. The lake settings hold `raw_archive: true` and
  `auto_accept_recommended: false`, the values of the staging profile. The restricted root holds no file. The web
  service was live and no run was live; in the 180 minutes before the read, no file under the lake root, the config
  folder or that cache folder changed. The nightly of that day ran for about 8 minutes. The folder `tier/` holds 19 GB
  of earlier cycles (`full-tier`, `base-tier`, `install-tier`, `layout-proof`, `diag`, `wrapper-check`) and two files
  with the time of the last nightly (`status.json`, `doctor.json`).

**R8. The changelog check of the v2 queue** (workflow `wf_09059143-cb3`: 5 research agents and 3 verifying agents;
the result is `queue.json`). Each research agent matched the upstream changes between the two versions against the
v2 code that uses the package. Each verifying agent tried to refute each claim. Of 71 claims, 62 are confirmed,
4 partly, 2 refuted and 3 not verifiable. The two refuted claims predicted new pyright errors; a strict pyright run
found none. Each of the 17 packages of this check got the verdict "take". pyyaml, the 18th package of the
queue, was checked in the triage (R7). The facts that shape the design:

- **cryptography 51.0.1.** v2 calls HKDF-SHA256 and AES-GCM only (`v2/src/lakehouse/raw/encryption.py`). No change
  of 51.0.0 or 51.0.1 reaches those calls. The wheels now hold OpenSSL 4.1.1 (before: 4.0.3). A run in both
  directions on Windows gave the same derived key and the same ciphertext, and it refused a changed blob. macOS and
  Linux are not proven. No test holds a stored ciphertext: each round trip writes and reads with one version.
- **zstandard 0.26.0.** The bundled zstd goes to 1.6.0. A raw object is AES-GCM over zstd, and the archive checks
  the SHA-256 of the decoded bytes on read. Nobody ran a read of a frame that the other version wrote.
- **authlib.** The result is 1.9.12. A diff of the two wheels shows the same Flask client code in 1.9.1 and
  1.9.12. One class on the ID-token path changes (`authlib/oauth2/claims.py`), without effect for v2, which passes
  no `claims_options`. GHSA-7wgf-r6fq-5h3c needs a private JWK from an attacker; the v2 client path reads the
  public keys of the provider. 1.10.0 percent-encodes the client secret for `client_secret_basic`, checks the
  issuer of the discovery document, checks the audience, and ships type hints. Nobody read the live Space variable
  `OPENID_PROVIDER_URL` or the characters of the client secret. A scratch run of the unchanged
  `lakehouse.web.auth_hf` with a replaced HTTP transport completed the real token exchange on 1.9.1, 1.9.12 and
  1.10.0, and it refused a bad nonce, a bad state and a foreign audience. Two findings about the code of today:
  the authlib client has no HTTP timeout (`auth_hf.py:57`; `v2/AGENTS.md:17` requires timeouts), and the two
  `/auth/login` tests request the discovery document from `https://huggingface.co` in the default tier.
- **filelock 4.7.0.** v2 uses `FileLock(path, timeout=30)` and `Timeout` in `config/store.py` and
  `storage/local.py`. No change touches the native lock calls. No test covers the timeout path.
- **huggingface-hub 2.8.0** (with hf-xet 1.8.2). No called signature breaks. One change makes an existing weakness
  worse. `HubLedger._read` (`v2/src/lakehouse/storage/ledger.py:125-128`) and `space_stamp`
  (`v2/src/lakehouse/deploy/hf.py:158-160`, also called from `ops/doctor_hf.py:80`) catch `EntryNotFoundError`.
  `hf_hub_download` raises its subclass `LocalEntryNotFoundError` when the metadata request fails and no file is
  cached. So a network failure reads as "the file does not exist": a fresh ledger at the lease acquisition, and
  "no earlier build" for the stamp. In 2.8.0 more network errors take that path (`ReadError`, `NetworkError`,
  `RemoteProtocolError`); in 2.4.0 they stopped the call. Other changes need a live check: the job calls use the
  namespace `me`; bucket batches retry HTTP 409; the metadata request sends a new `Accept` header. No default-tier
  test makes a real Hub request.
- **boto3 1.45.5.** The S3 model and the endpoint rules are the same for the calls of `storage/hf.py`. Since
  botocore 1.44.20 a short response body raises and is retried. Only the live tier shows the gateway's answer.
- **types-boto3 1.45.5.** The check covered 1.44.23. `types-boto3-s3` stays at 1.44.6, so the S3 types do not change.
  No rule ties the stub version to the boto3 version. The target became 1.45.5 after the check (R6): a strict pyright
  run on v2 with 1.45.5 gave 0 errors.
- **opentelemetry 1.46.2.** The breaking changes are in the Logs API, which v2 does not use. A strict pyright run
  with the 1.46.2 wheels gave no new error. `opentelemetry-sdk` is the one v2 pin that is not exact
  (`>=1.45.1`, since the first v2 commit `e83ffc77`).
- **dbt-core 1.12.8.** No change touches the v2 use.
- **dbt-duckdb 1.12.0.** This is the largest behaviour change of the queue. DuckLake has no rename. 1.11.1 built
  each SQL table as `<name>__dbt_tmp` and renamed it. 1.12.0 drops each view and each SQL table and creates it
  under its final name, in one transaction. It accepts duckdb 2.0.0. Probes with the same SQL on duckdb 2.0.0 and
  DuckLake (not with dbt): a failed create rolls back and keeps the old relation; dependent views still read;
  8 repeated builds of 30 views and 5 tables at 4 and at 8 threads gave no error; a loop of 200 rebuilds at
  8 threads without a pause gave 3 commit failures ("Exceeded the maximum retry count of 10 set by the
  ducklake_max_retry_count setting"); the old pattern was not run in that loop. After a rebuild in place, the files
  of a table move from the path `<name>__dbt_tmp/` to `<name>/`; v2's own cleanup was not run on such a lake. No v2
  test builds twice on an encrypted lake, fails a rebuild, or builds over a lake of the old pattern. The comment
  at `v2/src/lakehouse/runs/dbt.py:189` becomes wrong.
- **rapidfuzz 3.14.7, scikit-learn 1.10.0, sparse-dot-topn 1.2.1.** v2 uses them for the name matching of the
  entity resolution (`TfidfVectorizer`, `sp_matmul_topn`, `token_sort_ratio`, `process.extract`). The output is
  stored (link tables, the review queue, canonical pointers), and each run writes it again. The SPADL steps read
  the pointers as a declared input, so a pointer that changes recomputes the SPADL of its matches. By a reading
  of the source no change reaches the calls with the arguments of v2. Nobody ran old and new side by side, and no
  test pins a score near a threshold. sparse-dot-topn 1.2.1 also fixes an import failure when the core count is
  unknown. A finding about the code of today: `deploy/switch.py:23` and `ops/doctor.py:25` import psutil, and
  `v2/pyproject.toml` lists psutil in the dev group only; the production installs get it only as a dependency of
  sparse-dot-topn.
- **ruff 0.17.8.** `ruff check` and `ruff format --check` give the same result with 0.17.6 and 0.17.8, on v2 and
  on the root paths that root CI lints (measured with `uvx`).
- **import-linter 2.18.** The search of the forbidden contracts was rewritten. No v2 contract has overlapping modules.
  The option names `ignore_imports` and `unmatched_ignore_imports_alerting` still work and now give a deprecation
  warning; the new names are `ignored_imports` and `unmatched_ignored_imports_alerting` (`domain/contract.py:17-18` of
  2.18). v2 has four forbidden contracts (`v2/pyproject.toml:116`, `:139`, `:156`, `:164`). Three of them have the two
  options, and each of those has one source module. The first one ("UI and web reach the lake only through the
  services layer") has neither option. It has two source modules, twelve forbidden modules and
  `allow_indirect_imports`, so it is the only one that uses the direct-import branch of the new search
  (`contracts/forbidden.py:289-295` of 2.18). The new search starts at the source modules when a contract has no more
  source modules than forbidden modules (`:292`). That holds for all four, so no v2 contract uses the other direction.
  The verbose mode skips the new search and checks each pair of modules (`:283`). On the source of `170d0e61`, 2.17
  with the old names reports 14, 1 and 5 ignored imports for the three contracts, and 6 contracts kept. 2.18 prints,
  with `--verbose`, the number of matching imports of each ignored-import expression. Six of the 13 expressions match
  no import. All six are in the Taipy and Flask contract, and its other two expressions match 7 imports each. The
  contracts allow an expression with no match: that is the alerting value "none". 2.18 needs grimp 3.21 or newer, and
  the new lock holds 3.21.
- **pyarrow-stubs 26.0.1.20261216.** A strict pyright run on v2 with the new stubs gave 0 errors, as with the old
  stubs (on Windows, with the other packages at their current versions). In `v2/src/lakehouse/bronze/arrow.py`
  the `ignore` comments at lines 33 and 41 become stale, and two texts name the old stubs.

Not done by the check: a test run, a pyright run with all targets together, a run of dbt 1.12, a build of the two
v2 Docker images, and any live call to the Hub or to the S3 gateway.

## 4. Design

**D1. One cycle, one commit, two phases.** Branch `chore/dependabot-resolution-2026-12`, one commit, one pull request,
one squash merge. Phase A is the work on the branch and its verification (§5.1 to §5.3). Phase B is the set of outward
actions: the commit, the push, the pull request, the merge, and each action after the merge (D9). Each needs the
owner's yes at that time (§6). The commit holds:

- the hold of the skip-key libraries, its two guards, its record file and its weekly table (D2);
- the v2 bumps with `v2/uv.lock`, the tests that the changelog check asks for, the weekly re-test of the two version
  caps, and v2 version 0.4.2 (D3);
- the Dependabot policy for v2 (D4), for the root, for Terraform and for the Actions (D7);
- the root lock change for mlflow-skinny with its lockstep (D5) and the 28 entries (D6);
- the change of the weekly audit that reports a held target apart (D8);
- the documents (D10);
- the tool for the proofs of a bump (D11).

The rejected alternative is to finish each Dependabot branch and to merge 13 pull requests one by one. That is 13
squash commits, 13 rebases on two moving lock files, and a deploy of the wheel for each root merge.

**D2. The skip-key hold (O1, O4).**

1. *The hold.* The `/v2` entry of `.github/dependabot.yml` gets one `ignore` item for each of defusedxml, duckdb,
   numpy, pyarrow, silly-kicks and xxhash, with `update-types` of `version-update:semver-major`,
   `version-update:semver-minor` and `version-update:semver-patch`. By R7 this stops version pull requests and
   keeps security updates. A comment gives the reason, the owner's decision and the pointer to the runbook.
2. *The four transitive libraries* (numba, llvmlite, scipy, pandas) get no version pull request today
   (`allow: direct`). Any relock can still move them, for example when another package raises a requirement.
   Guard 2 covers that.
3. *Guard 1: the hold list equals the skip-key list, and each hold has the one form that keeps security updates.* A
   new v2 unit test (`v2/tests/unit/test_skip_key_hold.py`) reads `.github/dependabot.yml`, `v2/pyproject.toml` and
   `TRACKING_LIBRARIES`. It compares names as Dependabot does (R7): lower case, each run of `-`, `_` and `.` as one
   `-`, no extra, and a wildcard pattern as a match. It asserts:
   - exactly one entry of a Python ecosystem (`uv` or `pip`) covers `/v2`, through `directory` or `directories`, with
     or without a final slash, or through a pattern;
   - for each skip-key library that is a direct dependency, exactly one `ignore` item of that entry matches its name;
   - that item has the keys `dependency-name` and `update-types` and no other key, its name is the plain name with no
     wildcard, and its `update-types` are exactly the three version update types;
   - for each of the four transitive skip-key libraries, no `ignore` item of that entry matches its name;
   - no item with all three update types names a package that is not a direct skip-key library.

   So the test fails when a library joins `TRACKING_LIBRARIES` without a hold, and when a hold stays for a library
   that left the list. It also fails when an edit would stop the security updates of one of the ten: a `versions` key,
   a second item for the same name in any spelling, a wildcard item that covers the name, or an item for a transitive
   library (R7). It fails when a second entry would open version pull requests for `/v2`. It follows the convention of
   `v2/tests/unit/test_cve_blockers_workflow.py` for a file outside `v2/`: in CI the file must exist; a copy of `v2/`
   alone skips with a reason.
4. *Guard 2: a re-key is deliberate.* A new record file `v2/skip-key-hold.toml` holds the version of each of the ten
   skip-key libraries and the date of the record. A test in the same test file asserts that the recorded names equal
   `TRACKING_LIBRARIES`, and that the set of versions that `v2/uv.lock` holds for each name is exactly the one
   recorded version. A second version of a name in the lock (a resolution fork) fails the test. The key uses the
   installed versions, and each v2 install takes its versions from the lock (`uv sync --locked` in
   `deploy/local.py:183`; the two images install an export of the lock). Any change of one of the ten in the lock
   turns v2 CI red: a Dependabot security update, a grouped pull request that drags a transitive library, or a manual
   relock. So Guard 2 freezes all ten, the four transitive ones included. The failure message names the cost (R4) and
   the runbook. A deliberate re-key changes the record file in the same commit.
5. *v2 CI runs when the policy file changes.* `.github/workflows/v2-ci.yml` gets `.github/dependabot.yml` in its
   `paths` for `push` and for `pull_request`. Guard 1 asserts that, as `test_cve_blockers_workflow.py` does for the
   review workflow. No other workflow runs a test for a change of the policy file alone (R7), so each policy test of
   this cycle is a v2 test (D4, D7).
6. *The re-key cycle* is the only way a skip-key library moves. `v2/docs/ops/deploy.md` gets its procedure: bump every
   outdated skip-key library together; change the record file; state the expected compute time from the measured rate;
   deploy when the nightlies have room; read the backlog in `lakehouse status`. Four conditions start one: a security
   update on one of the ten that the owner accepts; a fix that v2 needs; a cycle that changes the code digest of every
   step in any case (for example a silly-kicks adoption); or the bound of item 8.
7. Pull requests #684 and #682 are closed in Phase B with a comment that names the hold.

8. *The age of the hold is reported, and it has a bound (P6).* A new script `v2/scripts/held_versions.py` uses the
   standard library only, as `v2/scripts/cve_blockers.py` does; the test that keeps that script free of other imports
   covers it too. It reads `v2/skip-key-hold.toml` and `v2/dependency-caps.toml` (D3). From PyPI it reads the release
   list of each of the ten libraries and of each package that the caps file names; rapidfuzz has a cap and is not one
   of the ten. The request follows `v2/AGENTS.md:17`: HTTPS with the certificate check of `urllib`, a timeout of 30 s
   (`urllib` takes one value), and at most 3 tries with a backoff.
   - *The releases that count.* A final release only: a version of integers and dots, with an optional `.postN`. A
     pre-release, a dev release and a yanked release do not count. Versions are ordered by the tuple of their integers
     and then by the post number: 1.0 is before 1.0.post1, and that is before 1.0.1. Tests cover `rc`, `dev`, `post`
     and versions of different lengths.
   - *The number.* The table has one row for each of the ten libraries: the locked version, the newest release, and
     the days behind, which are the days since the upload of the oldest release that counts and is newer than the
     locked version. The days are whole days: a part of a day does not count.
   - *A cap.* A release at or above a version that `v2/dependency-caps.toml` records as capped does not count while
     that record stands. The table shows it in a column of its own with its age, so the cap is not hidden. A second,
     short table lists each record of the caps file: the package, the capped version, its age and the requirement that
     caps it. rapidfuzz is in that table only. The probe of D3 tests each cap each week. pandas 3 is such a release
     today (R7).
   - *The result.* The job `check-v2-blockers` of the weekly review runs the script in a step of its own and writes
     the tables to the step summary. GitHub skips a later step after a failed one by default. So the later of the two
     steps (the probe and the table) gets a condition such as `if: ${{ !cancelled() }}`: each of the two runs whatever
     the result of the other, and the job fails when one of them fails. `v2/tests/unit/test_cve_blockers_workflow.py`
     asserts the condition. The table step fails when a library is more than 180 days behind, when PyPI cannot be
     read, when a locked version is not in the release list or is yanked (the message gives the reason of the yank),
     and when a capped version of the caps file is not a release of its package on PyPI. The failure message names the
     re-key cycle (item 6) and its cost (R4).
   - *The first run.* On 2026-12-25 the largest number is 45 days (xxhash), and pandas 3.0.0 is capped (R7). xxhash
     4.1.0 is from 2026-11-09 (R7), so the number of xxhash is 180 on 2027-05-08, a Saturday. The step fails for more
     than 180 days, and the scheduled review runs on Mondays. So the first red scheduled run is that of Monday
     2027-05-10, if no re-key cycle runs before.

The skip-key hold is a standing policy. Three automated signals belong to it: a security update on one of the ten
(Guard 2 turns that pull request red, and the owner decides), the weekly table, and the bound of 180 days.

**D3. The v2 queue (O6).** The cycle sets the direct pins of R5 to their targets and relocks `v2/uv.lock`. 17 pin
lines change, one of them into two lines (the stub pin). The pin of opentelemetry-sdk stays as it is.

- The 5 transitive packages of R6 move with them. No skip-key library moves; Guard 2 proves it.
- rapidfuzz goes to 3.14.7. The major 4.0.1 does not resolve (R6), and O6 sends such a major back to the owner (P5).
  The recommended answer holds it, with an automated end:
  - the `/v2` entry of `.github/dependabot.yml` gets an `ignore` item for rapidfuzz with `version-update:semver-major`
    only;
  - a new record file `v2/dependency-caps.toml` names, for each cap: the package, the first capped version, the
    requirement that caps it, and the event that ends it. It gets two records. rapidfuzz 4.0.0: metricflow requires
    `rapidfuzz<4.0,>=3.0`, and dbt-core requires metricflow. pandas 3.0.0: taipy-gui requires `pandas<3` (R7). pandas
    is a transitive skip-key library, so it needs no `ignore` item; its record serves the table of D2 item 8;
  - the weekly probe `v2/scripts/cve_blockers.py` (R7) reads that file too. It fails when the file is absent, cannot
    be parsed or has no record; the commit that ends the last cap changes that rule with it. For a cap on a direct
    dependency it replaces the exact pin of the package by the floor (`rapidfuzz>=4.0.0`) in its temporary copy,
    because a floor beside the exact pin can never resolve. It searches the production list and the dev group, and it
    must replace exactly one pin line; if it finds none or more than one, the result is `UNKNOWN`. For a cap on a
    transitive package it adds the floor, as it does for an advisory. `BLOCKED` means that the cap still binds. A
    resolve that holds the package at or above the floor means that the capped version resolves now, with other
    changes (`COLLATERAL`) or without (`MOVED`): the weekly job fails with the message that the cap ended, and that
    the record and the `ignore` item must go. The probe of today also gives `COLLATERAL` when the package left the
    lock (`cve_blockers.py:147-148`). For a cap that result proves nothing, so it is `UNKNOWN`. `UNKNOWN` fails as
    today;
  - the probe keeps each other direct pin exact. So a cap that only a newer dbt-core lifts shows in the first week
    after v2 takes that dbt-core;
  - two tests in `v2/tests/unit/test_dependabot_policy.py`. One asserts that the major-only `ignore` items of `/v2`
    equal the direct dependencies of the record file. The other runs the planning step of the probe on the real
    `v2/pyproject.toml` and the real record file, and asserts that it plans exactly the recorded caps and replaces the
    real rapidfuzz pin.
- boto3 goes to 1.45.5 (R8). The relock holds botocore at 1.45.5 with
  `uv lock --upgrade-package "botocore==1.45.5"`, because 1.45.8 is inside the wait (R6).
- The dev pin `types-boto3[s3]` becomes two exact pins, `types-boto3==1.45.5` and `types-boto3-s3==1.44.6`. The extra
  ties the two packages to one minor line, and the S3 stubs are released only when the S3 API changes. That tie made
  the weekly group job fail on 2026-12-25 (R1), and it would fail each week until the S3 stubs follow. Without the
  extra, types-boto3 takes its own target (R6).
- authlib goes to 1.9.12, by the target rule and by R8. 1.10.0 is not taken (P2, §7).
- `opentelemetry-sdk` keeps its pin `>=1.45.1`. The lock moves it to 1.46.2 with the api. An exact pin would stop
  each later update of the pair (R7). The pin gets a comment with that reason, and `v2/AGENTS.md` names it as the
  one exception to the exact-pin rule.
- The relock of `v2/uv.lock` uses uv 0.13.7, the version that wrote the lock of `main` (R6), so that the diff holds
  only the version changes. No newer uv was tried. The root relock uses the local uv 0.9.28, which keeps revision 3.
- `version` in `v2/pyproject.toml` goes from 0.4.1 to 0.4.2 (`v2/AGENTS.md`).
- The cycle does not follow releases that appear after the cutoff. They arrive in the first grouped pull request
  (D4). The newest target is filelock 4.7.0 (uploaded 2026-12-18T23:46Z). The relock does not run before
  2026-12-25T23:46Z, so each target is then at least 7 times 24 hours old.

*Tests that the cycle adds, because R8 found that a green CI would not prove the bump.* Each test that records an
expected value is written and passes on the lock of `main` first. It must then pass unchanged on the new lock. v2 CI
runs each on 3 systems.

- T1, the raw archive across versions (`v2/tests/unit/test_raw_encryption.py`). Two stored raw objects that the lock
  of `main` wrote (cryptography 50.0.2, zstandard 0.25.0) from a fixed synthetic key and a synthetic payload: one in
  the keyed form (a 12-byte nonce, then AES-256-GCM over the zstd frame) and one in the plain form (the zstd frame
  alone). They are stored as base64 text, because `.gitattributes` normalises line ends. `RawArchive.read` must return
  the payload of each. The same file gets a test that a changed byte of the keyed object is refused with the error of
  today, and a direct test of `decrypt_raw`. The other direction (the lock of `main` reads an object that the new lock
  wrote) cannot run in the CI of one lock; §5.2 step 7 covers it.
- T2, the name matching (`v2/tests/unit/test_resolve_golden.py`, new). (a) The pair search `tfidf.top_pairs` on a
  synthetic name list, at the three layer thresholds 0.4, 0.3 and 0.25 with `top_n=5` and `ngram_size=3`: the set of
  index pairs must be equal, and each similarity must be equal within 1e-6, because the values are float32. No list
  has more than `top_n` names with an equal similarity, because the library chooses among ties. (b) The fuzzy scores:
  `score_candidate` for pairs just below and just above 90, 80, 75 and 70; `match_names` at the cutoff 70; and the
  team cutoff 70 of the match resolution (`resolve/matches.py:33`, `:56-59`). A stored score is compared after the
  rounding that the code applies. A runner-up value is compared at full precision, because the code stores the
  second-best target unrounded (§7). (c) `team_candidates`, `competition_candidates`, `player_candidates` and
  `match_candidates` on one synthetic record set in one fixed order: the candidate lists must be equal. The player
  records hold no position text with "midfield" and no code `MF`, so that the test does not pin a defect of today's
  code (§7). T1 and T2 run with the lock of `main` on the three systems before a pin moves (§5.1). If the three
  systems disagree on the lock of `main`, that is a finding before any bump.
- T3, the dbt rebuild on DuckLake (`v2/tests/unit/test_dbt_materialisation.py`, and
  `v2/tests/unit/test_dbt_visibility_carry.py` for the encrypted lake). The tests share one new helper for an
  encrypted lake in `v2/tests/support`; no shared fixture of that kind exists today. (a) Two builds in sequence on an
  encrypted lake. (b) A build, then two models that fail after the contract check, then a second build. One is a view
  model that another model reads (for example `stg__spadl_actions`). A view can fail only when dbt creates it, with a
  bind error; a staging model has no contract. The other is a dimension model. It must pass its contract check and
  fail when dbt creates the table. The test asserts first that each failure is reported at that step and not at the
  contract check. No model reads a dimension model, so only its data tests depend on it. Pass: both old relations
  still read with their old content; the model that reads the view and the data tests of the dimension are reported as
  skipped; the run reports the failure. (c) A lake whose dimension tables have the old pattern. The fixture makes each
  with SQL (create `<name>__dbt_tmp`, then rename) and with more than 10 rows, and the build of the test writes more
  than 10 rows too. 10 is the DuckLake default below which the attach of dbt keeps rows inline; v2's own attach of an
  encrypted lake sets 0. The test asserts that the files are under `<name>__dbt_tmp/`. Then a build, then v2's
  cleanup. The test publishes versions and moves the clock of the cleanup past the snapshot days, because the cleanup
  deletes nothing before that and nothing when no version is published. Pass: each relation reads; each replaced file
  under `<name>__dbt_tmp/` is deleted or scheduled for deletion; no file of a current relation is deleted. The other
  direction (a build by dbt-duckdb 1.11.1 over tables that 1.12.0 built) cannot run in the CI of one lock; §5.2 step 7
  covers it.
- T4, the real token exchange (`v2/tests/unit/test_web_auth.py`). The unchanged `auth_hf` blueprint runs against a
  synthetic OpenID provider (a replaced HTTP transport and a synthetic RS256 key): the login redirect, the callback
  and the session. It refuses a bad nonce, a bad state and a foreign audience. The foreign-audience token has no
  `azp`, because authlib 1.9 accepts a foreign `aud` when `azp` is the client id. The two present `/auth/login` tests
  use the same transport, so the default tier sends no request to `huggingface.co`.
- T5, the ledger and the stamp (`v2/tests/unit/test_ledger.py`, `test_lease_ledger.py`, `test_deploy_hf.py` and
  `test_doctor_hf.py`). A network failure (`LocalEntryNotFoundError`) in `HubLedger._read` and in `space_stamp` must
  raise. Only `RemoteEntryNotFoundError` means that the file is absent. A lease acquisition stops on the network
  failure with `LeaseLedgerError`. `lakehouse doctor --hf` reports a failure that names the error of the hub library,
  not a missing file. These tests fail on the code of today. The lease tests use `HubLedger` with a fake hub client,
  because the fake ledger of the existing tests does not run `HubLedger._read`. The test of a held lease changes the
  head of the repository first, because the read is kept for one head (`ledger.py:113-121`).
- T6, the lock timeout (`v2/tests/unit/test_config_store.py` and `test_storage_local.py`). A held lock makes the
  second writer of `config/store.py` and of `storage/local.py` fail with `ConflictError`, which the CLI reports as
  exit 3 (`cli.py:1412-1413`). The test sets the lock timeout low before it builds the store (`_LOCK_TIMEOUT_S`,
  `config/store.py:39`), so that it does not wait 30 s.
- T7, the authlib line (`v2/tests/unit/test_web_auth.py`). The test asserts that `v2/uv.lock` holds authlib 1.9. Its
  failure message names the check that 1.10 needs before a deploy to HF (`v2/docs/ops/deploy.md`, D10): the characters
  of the client secret, and the value of the Space variable `OPENID_PROVIDER_URL`. So a pull request that brings
  authlib 1.10 is red until a person does that check and changes the test in the same commit. D4 keeps authlib out of
  the weekly group, so that T7 holds back the authlib pull request only.

*Code that the cycle changes with the bumps.*

- The fix that T5 asks for, in `storage/ledger.py` and `deploy/hf.py`. `lakehouse doctor --hf` then reports the
  failure with the error class and the text of the hub library, not as "has no BUILD.json" (`ops/doctor_hf.py:80`).
  The silent path exists today, on 2.4.0, for a connection error, a timeout and the HTTP statuses 403, 429 and 5xx;
  2.8.0 adds three more error classes to it (R8). A false "fresh ledger" also needs the earlier `repo_info` call of
  the same read to succeed (`ledger.py:114`). After the fix, each production caller of the ledger read wraps the
  failure: a lease acquisition gets `LeaseLedgerError` and a held lease gets `LeaseLostError`
  (`storage/lease.py:414-420`, `:659-666`), and the CLI reports both as exit 1 (`cli.py:1416-1417`). Only
  `space_stamp` in a deploy (`deploy/hf.py:290`) can give the CLI the raw `FileNotFoundError` subclass, which is exit
  2 (`cli.py:1414-1415`). The read of a lake object from a bucket (`storage/hf.py`, `_api_download`) catches the base
  class `EntryNotFoundError`. It needs no change: in 2.4.0 and in 2.8.0 only `file_download.py` and
  `_snapshot_download.py` raise `LocalEntryNotFoundError`, and the bucket download calls neither.
- The rename of the two import-linter options to `ignored_imports` and `unmatched_ignored_imports_alerting`, in the
  three contracts of `v2/pyproject.toml` that have them (R8). Two proofs follow. First, no match is lost. For each of
  the three contracts, the numbers of matching imports that `lint-imports --verbose` of 2.18 prints for its
  expressions, with the new names, must add up to the number of ignored imports that 2.17 reported with the old names
  (14, 1 and 5, R8), and all 6 contracts must be kept. The expressions of one contract name different importers or
  different targets, so no import matches two of them. An expression with no match is allowed, and six have none today
  (R8). Second, each forbidden contract still catches an import. The plan plants one forbidden import for each of the
  four forbidden contracts, one at a time, sees the plain `lint-imports` fail with that contract named, and removes
  the import. That run has no `--verbose` option, because the verbose mode skips the new search (R8).
- `v2/src/lakehouse/bronze/arrow.py`: the two stale `ignore` comments and the two texts about the stubs.
- The comment at `v2/src/lakehouse/runs/dbt.py:189`.
- Each text that names a version of a bumped package, where the bump makes the text false. For huggingface-hub R8
  lists `v2/docs/ops/deploy.md:331` and `:455`, `storage/hf.py:103`, `storage/ledger.py:69` and three test comments;
  they say 2.3.0 today, and `main` pins 2.4.0. A text that names the version as the pinned one gets the new version. A
  text that records behaviour that was observed with a version keeps that version and says "observed" (D10). The plan
  classes each text. The comment at `v2/pyproject.toml:65` names dbt-core 1.12.6 and is in this list too.
- P4 (§6.1): the HTTP timeout of the authlib client, and the imports that `v2/pyproject.toml` does not declare.

*The risk that stays.* dbt-duckdb 1.12.0 changes how each view and each dimension table is rebuilt. T3 and the
rehearsal lake (§5.2) cover it before the deploy, in both directions. The rehearsal lake is small and holds public
matches only, so the first build on the full Mac lake is the first nightly after the deploy (§5.4). The commit
failures of R8 appeared only in a loop that v2 does not run; a commit failure in a real run is recorded as a failed
dbt layer and is not silent.

**D4. The v2 Dependabot policy after the cycle (O6).** The `/v2` entry gets one version group for every minor and
patch update, of production and of development dependencies:

- group `v2-minor-patch`: `applies-to: version-updates`, `patterns: ["*"]`, `exclude-patterns: ["authlib"]`,
  `update-types: ["minor", "patch"]`, and no `dependency-type`. It replaces the group `v2-dev-tooling`. The root
  comment in the same file records that Dependabot's development and production classes are unreliable for uv, so the
  group does not use them.
- A major update stays an individual pull request.
- authlib is not in the group (P2). Its updates come as a pull request of their own, so that T7 holds back that one
  pull request and not the group. The exclusion ends with T7, in the same commit.
- The skip-key libraries are not in the group, because their `ignore` wins (D2).
- No member of the group is tied to another pin by an exact version (R7, D3), so no member fails each week.
- The 7-day `cooldown` stays. The security group `v2-python-security` stays.
- The `/v2` entry gets `open-pull-requests-limit: 10` (P13). No entry of the file sets a limit today, so the default
  of 5 applies (R5). Inferred: the grouped pull request counts as one; the documentation that was read does not say
  it. A limit of 10 leaves room for the majors and for the authlib pull request beside the group, so that open pull
  requests cannot block the group as the queue was blocked in 2026-12.
- The major of rapidfuzz is held while its cap binds (D3, P5).
- A test guards these values (`v2/tests/unit/test_dependabot_policy.py`): the group `v2-minor-patch` with its four
  keys and with no `dependency-type`, the limit of 10, the `cooldown` of 7 days, and `allow: direct`. The same file
  holds the tests of D3 and of D7.

One grouped pull request each week gets one v2 CI run on 3 systems. The root keeps its rule against a production
group (`test_dependabot_only_dev_deps_grouped` reads the first `uv` entry, which is the root). That rule exists
for the conflict forks of the root lock and for the ADR-046 lockstep. v2 has neither.

**D5. v1: the mlflow-skinny fix (O2).**

- The root `uv.lock` moves mlflow-skinny from 3.16.1 to 3.18.2. python-multipart 0.0.32 joins the lock as a new
  dependency of mlflow-skinny. No other version moves.
- `scripts/sync_tf_env_pins.py` writes the lockstep: `terraform/modules/workflows/main.tf:1976` becomes
  `"mlflow-skinny==3.18.2"`. `test_tf_exact_pins_match_uv_lock` is green again.
- The floor `mlflow-skinny>=2.19.0` in `pyproject.toml` (extra `mlflow`) stays. `pyproject.toml` does not change.
- The wheel version stays 0.5.125. The wheel packages (`src/ingestion`, `src/analytics`, `src/shared`,
  `src/workflows`, `src/evolve`) do not change in this cycle. The precedents for a root lock change with no wheel
  bump are `a260eecd` (the lock only) and `ab75df65` (the lock, `pyproject.toml`, the ignore list and a test). A
  wheel bump would change about 30 consumer files and `pyproject.toml`, and that would start the condition
  "validate a fresh compile first" of the held Space deploy (`TODO.md` D67).
- The merge changes `terraform/**`, so Terraform Apply runs on `main` and changes the dependency list of the
  `analytics` environment of the Databricks job. The plan on the pull request must show that one change and no
  other.
- Each successful Terraform Apply run on `main` starts Lakebase Maintenance (R7). It does what its daily run does:
  ownership, grants, workspace permissions and indexes of the synced tables, and the repair of a synced table whose
  checkpoint is broken. D9 step 2 reads its result.
- Proof on Databricks, by the precedent of D4 of the last cycle: after the apply and after a green Python CI on
  `main`, one owner-gated run of four tasks of the dev job (P11): `compute_xg_shot_scores`, `preflight_spadl_vaep`,
  `compute_spadl_vaep` and `compute_defcon_lite`. Their code runs in the `analytics` environment. The dev schedule is
  paused, so no other run uses the new pin first.
  - *The pin.* After the apply, the settings of the job list `mlflow-skinny==3.18.2` in the `analytics` environment.
    No code logs the installed version. Inferred: an environment that cannot install an exact pin fails its task.
  - *xG.* `compute_xg_shot_scores` loads its model in each run, with `MlflowClient` and `download_artifacts`
    (`xg_shot_scorer.py:503-504`). Pass: its log holds "Loaded xg_model_v3 @Champion from MLflow". This line proves
    the install, the import and the registry access.
  - *VAEP and DEFCON.* Both use `mlflow.pyfunc.load_model` (`spadl_vaep.py:472`, `defcon_lite_common.py:62`), and both
    load only when they find new work (R7). When `preflight_spadl_vaep` reports matches, its log must hold "Loaded
    VAEP @Champion models from MLflow". When `compute_defcon_lite` does not end as skipped, its log must hold "Loaded
    DEFCON @Champion from MLflow". A fallback line is a failure of the check.
  - *A task with no new work.* Its load did not run, so the run proves nothing for it. The check then calls the loader
    of that task from the AI-PC, in the root environment of the new lock, with read access to the registry. Pass: the
    loader returns the model, and the environment reports mlflow-skinny 3.18.2. This proves the library and the
    registry. It does not prove the serverless runtime, and the owner is told so (§5.4).
  - *The owner's decision O9 (2026-12-28).* This proof does not run: not the four tasks, and not the loader
    call from the AI-PC. The apply ran on `main` at `f649010f`, with the one change `mlflow-skinny==3.16.1` to
    `mlflow-skinny==3.18.2`. So the pin is in the `analytics` environment of the job. Inferred: no run has used
    it, because the dev schedule is paused; the session read no run list. A later run of a task of that
    environment proves the install by its result, and a model load only by the success line of its loader
    (§5.4).
- The merge changes the root `uv.lock`, so Python CI runs on `main`. As for each root change, it builds the wheel
  0.5.125 again, uploads it to the HF Hub and deploys it to Databricks (`python-ci.yml`, the steps "Upload wheel to
  HF Hub" and "Deploy wheel to Databricks"). The wheel sources do not change.
- P1: the root lock also takes pyyaml 6.0.5 in the same relock.
- P3: the root lock also takes ruff 0.17.8 in the same relock, and `scripts/sync_tf_env_pins.py` writes
  `rev: v0.17.8` in `.pre-commit-config.yaml`.

**D6. v1: 28 entries (O2).** Each advisory of R2 that an audit reports and that has no fix on Python 3.10 gets an
entry in `.pip-audit-ignores.yml` with the six required fields.

- 27 filelock entries. `fix_in` is the fixed release of each advisory (4.3.0 or 4.2.12). `blocked_by` is the
  Python requirement of that release against `requires-python ==3.10.*`. `scripts/check_cve_blockers.py` must give
  `BLOCKED` for each. The ids join `_EXPECTED_CHECKABLE_IDS` in `src/tests/test_pip_audit_ignores.py`.
- 1 pillow entry with `fix_in: "NONE"`. Its `review_trigger` names the awaited fixed release and the v1
  retirement. Its justification states the fault (R2) and that the repository does not call `ImageMath`. The id
  joins `_EXPECTED_UNFIXABLE_IDS`.
- Each entry uses the id that the audit reports. The plan reads the ids from an audit run on the branch, and the
  text of each advisory before it writes a justification.
- The whole-dependency `ignore` items for pillow and filelock in `.github/dependabot.yml` stay.
- No entry is added for mlflow-skinny; D5 fixes it.

**D7. The Dependabot policy for v1 and for the infrastructure (O2, O5).**

- The root `uv` entry gets `open-pull-requests-limit: 0`. By R7 that stops version updates and keeps security
  updates. Its groups and its `ignore` list stay, because they still shape the security updates and because
  `test_dependabot_only_dev_deps_grouped` reads them.
- The `terraform` entry gets `open-pull-requests-limit: 0`. Dependabot has no security updates for Terraform (R7). So
  this entry gives no update of any kind after the change, and no automated signal reports a release of a Terraform
  provider until the end condition below (§7). The comment of the entry says so.
- The `github-actions` entry gets an `ignore` item for `aws-actions/configure-aws-credentials` with the three
  version update types. Only `terraform-plan.yml` and `terraform-apply.yml` use that action.
- The other Actions keep their grouped pull request.
- A test guards these values: the limit of 0 on the root entry and on the Terraform entry, the item for the AWS action
  with its three update types, and the group of the other Actions. It is in `v2/tests/unit/test_dependabot_policy.py`,
  because v2 CI is the one workflow that runs for a change of the policy file (D2 item 5, R7).
- Each change has a comment with the owner's decision, the date and the condition that ends it (the v1
  retirement, or the first Terraform change that the owner wants).

**D8. The weekly audit reports a held target apart (O3).** `scripts/audit_resolutions.py` gets a registry of owner
holds next to `SPACE_REPOS`.

- A hold names one deployed Space target and records: the sha256 of the deployed `requirements.txt` that the owner
  holds, the reason, the reference (`TODO.md` D67), the date of the record, an expiry date, and the baseline. The
  baseline is each finding that the audit reported for that target on the date of the record: the package, its
  version, and the advisory id with its aliases. The audit gives each target the shared ignore list
  (`audit_resolutions.py:405`), and pip-audit leaves an ignored id out of its report. So the baseline and the block
  below hold the findings that the ignore list does not cover. The plan reads the baseline after the 28 entries of D6
  are in the list.
- The sha256 is taken over the UTF-8 bytes of the text that `fetch_space_requirements` returns. The function reads the
  file as text, so the line ends are `\n`. For `space-production` it is
  `46868cdf9d4d770f07c5dc4d1a02574b6c6d0f7082aee43f34877ba484b566b5` (8,455 bytes, 434 lines, read on 2026-12-25).
- A hold applies only while the fetched text has the recorded sha256 and the day is before the expiry date. Then the
  findings of that target do not fail the job. The script prints them in a block of their own ("HELD") with the reason
  and the dates. The block lists each reported finding in full: the package, its version and each advisory id. No list
  is cut. A held target with no reported finding is in the block too, with 0 findings. `classify_audit` keeps a count
  and at most five package names today (`_MAX_NAMED_PACKAGES`), so the findings are carried out of it as data. The
  short text of the other targets does not change.
- The block also gives the number of vulnerabilities that the ignore list suppressed for the target. The one source of
  that number is the summary sentence that pip-audit writes to stderr. It has two forms (`pip_audit/_cli.py:616-647`
  of 2.10.1): "Found 69 known vulnerabilities, ignored 88 in 10 packages" and "No known vulnerabilities found, 88
  ignored". The first form uses the singular for the number 1: "Found 1 known vulnerability, ignored 88 in 1 package".
  pip-audit leaves the ignored part out when the number is 0. The block reads each of these, and it prints 0 for a
  sentence with no ignored part. The JSON report does not hold the number, and it counts vulnerabilities, not entries
  of the list. The number is information only: no outcome depends on it, as `test_stderr_never_changes_the_verdict`
  requires. When no such sentence is found, the block prints "suppressed: not reported", and no outcome changes.
- A finding that the baseline does not hold is marked "NEW" in the block, and the block starts with the count of new
  findings (P9). A finding matches the baseline when its id or one of its aliases is in the baseline for that package
  and version; so a feed that changes the first id of an advisory makes no false "NEW". A new finding does not fail
  the job: O3 says that a held target fails the job only for findings elsewhere.
- A hold never covers `UNKNOWN`. A target whose audit did not run fails the job as today. A hold also needs a complete
  report: when the report of the held target holds a skipped dependency, the outcome is `UNKNOWN`. pip-audit runs with
  `--strict` today and stops on such a dependency (`audit_resolutions.py:402`); the rule keeps the hold safe if that
  option goes.
- A hold never covers a lock resolution. A test asserts that each key of the registry is a Space target.
- When the sha256 differs, the requirements of the Space changed, and the hold is void: the job fails with a message
  that says so and asks for the removal of the record, whatever the audit found. A deploy that ships the same
  requirements keeps the hold, because the findings depend on the requirements only. On the expiry date and after it,
  the hold is void in the same way, and the findings fail the job again. This is the ADR-075 rule: the exception ends
  by a condition that the weekly run itself evaluates.
- The final line names each held target with its count of findings and its count of new findings, so a green run
  cannot hide the hold. The final line of today counts clean targets; a held target is not counted as clean. When
  `GITHUB_STEP_SUMMARY` is set, the script writes the HELD block and the final line there too, uncut.
- Tests (`src/tests/test_audit_resolutions.py`): a held target with 12 packages, one of them with several advisory
  ids, prints each package, version and id; a held target with no finding is listed with 0; a finding outside the
  baseline is marked and the job stays green; a finding whose first id changed and whose alias is in the baseline is
  not marked; each form of the summary sentence, the singular included, gives its number, a sentence with no ignored
  part gives 0, and a report with no summary sentence prints "suppressed: not reported", each with a green job; the
  day before the expiry date holds, and the expiry date does not; a wrong sha256, a skipped dependency and an
  `UNKNOWN` outcome each fail the job; a lock resolution cannot be held. Each test passes its own date and its own
  registry to the code. No test compares the real registry with the real clock, so Python CI does not turn red on the
  expiry date; the weekly job does.
- The one hold of this cycle is `space-production`. Its expiry is 2027-03-25 (P8), 90 days after 2026-12-25. The date
  of the record is the day on which the plan reads the baseline. That can be a later day, and the expiry does not move
  with it. The plan reads the baseline from an audit of the deployed requirements on Linux, the system of the weekly
  job, with the command of the job `audit-resolutions`. A requirement with an environment marker can give another
  finding list on Windows. The plan reads the list there too and records each difference.
- ADR-075 gets an amendment that records this rule. `TODO.md` D67 gets one sentence that points to the hold and to its
  expiry.

**D9. Phase B, in this order.** Each step needs the owner's yes at that time.

1. The commit, the push, the pull request, and the squash merge with admin rights, each on its own. A fix for a red
   check of the pull request is folded into the one commit: an amend, then a push with `--force-with-lease`, each with
   its own yes.
2. Read the checks of `main`: v2 CI, Python CI (with its audit and SBOM steps), Terraform Apply, and Lakebase
   Maintenance, which a successful Terraform Apply starts (R7). The latest run on the final `main` decides.
3. The merge changes `.github/dependabot.yml`, so Dependabot starts its jobs within minutes (R7). Wait until each of
   those jobs has ended. Then read the result of each job, which pull requests Dependabot closed by itself, and which
   it opened. The expectation is computed on that day from the 7-day wait: the grouped v2 pull request if a member has
   a release that is free then; at most one pull request for each major update that is open; the authlib pull request
   from 2026-12-28, red by T7; the grouped Actions pull request if an action is outdated. No job fails, except the
   security job of the root, which fails until step 4 (R3). Then close each old pull request that is still open, with
   a comment that gives the reason: the v2 ones that D3 supersedes, the two under the skip-key hold, the four root
   ones of O2, and the three of O5. Another failed job, or a pull request outside the expectation, is a finding for
   the owner.
4. Dismiss the 27 filelock alerts and the pillow alert as tolerable risk, with a comment that cites the entry. Then
   read that alert 205 closed by itself and that the Dependabot security job of the root no longer fails.
5. One `workflow_dispatch` run of `cve-blocker-review.yml`: its three jobs are green; the audit lists
   `space-production` in the HELD block with each reported finding; the v2 job reports rapidfuzz and pandas as
   `BLOCKED` and writes the table of the skip-key libraries.
6. The run of the four Databricks tasks, and the load probe for a task that had no new work (D5, P11). By the
   owner's decision O9 this step does not run.
7. The deploy of the merge commit to the Mac Mini with `lakehouse deploy`.
   - *Before the deploy.* The proofs of §5.2 and §5.3 hold for the merge commit when its `v2` tree is the tree that
     they ran on (the same git tree id). If the tree differs, both are repeated first. Then the backlog of the live
     lake is recorded: the completeness that `lakehouse status` shows, and the output of `compare_locks.py backlog`
     (D11). The backlog holds each pair of a match and a card of one of four kinds. Kind 1: the outcome of its newest
     visit is not `done` or `written`. Kind 2: its newest visit is `done` or `written`, and a run that started after
     the run of that visit did not visit it. Each later run of `ops_runs` counts, also a run that visited no match. A
     stop skips the compute (`runs/run.py:875-892`), and the soft deadline counts from the start of the run
     (`compute/control.py:71-73`), so a long ingest can use it up. Such a run can commit new source data or a moved
     pointer, and it writes no visit record. Two cases differ. A run with the status `skipped` does not count: it did
     not get the lease, and it changed no table of the lake (`storage/lease.py:226-234`, `runs/run.py:446-454`). Its
     row can be later than the start of the run that records it, when the refusal falls between that start
     (`runs/run.py:293`) and the read of the skip records. It would then put each pair that this run visits into kind
     2. A run that has visit records and no row in `ops_runs` counts, from its first visit: a killed run writes no
     history row (`storage/lease.py:401-411`). Kind 3: a step would visit it, and no run did. Kind 4: the card
     `line_breaking` of a tracking match whose SPADL card is in the backlog and is not `empty`. A match that a run did
     not reach has no visit record (R7). So the newest outcome alone would hide the kinds 2 to 4, and the first
     nightly would then report a false finding. The gate of the deploy names the number of pairs of each kind and the
     number of all pairs (§6). It also names how many pairs of kind 2 no step would visit now. A match that got a new
     canonical key leaves such pairs, and no run can clear them. A large kind 2 makes the rule of the first nightly
     weak, and the owner decides whether the deploy waits for a run that visits each match.
   - *The newest run.* The backlog is complete only when the history holds each run that wrote to the lake. A run that
     failed before its history row waits as a failure record until the next run records it (`runs/failures.py:1-10`),
     and it can have published source data (`runs/match_writer.py:344`). So `backlog` refuses while a failure record
     waits. A killed run leaves no failure record, and `lakehouse status` shows it as `interrupted`
     (`services/runs.py:339-346`). So the step reads `lakehouse status` before the backlog. When the newest run that
     is not `skipped` has no end (`running` or `interrupted`), the step stops, and the owner decides whether the
     deploy waits for the next run.
   - *After the deploy.* The first nightly is read with `compare_locks.py computed` (D11). It must compute no match
     without a reason in its own records. A match that a compute step computed passes when one of these holds: it is
     new in that run; that run records a moved pointer for one of its own records (its match, a team, a player or its
     competition); its source data changed in that run; the recorded backlog names it for that card; or its visibility
     changed in that run (R7). Any other computed match is a finding for the owner. The report lists apart each match
     that passes only by a backlog kind 2, 3 or 4, so that the owner can judge those. The code part and the library
     part of the key cannot be the cause, because §5.3 proves them equal before the deploy.
   - *The end.* When the nightly is judged, the folder `dep2` is listed and removed (§6).
8. After the first weekly Dependabot run that follows the merge (a Friday): read the pull request list and the result
   of each Dependabot job again, with the expectation of step 3.

**D10. Documents.** This spec and its plan. The amendment of v2 ADR-017, whose item 4 holds the library versions: the
skip-key hold, the re-key cycle, the weekly table and its bound. The amendment of v2 ADR-020: the probe also re-tests
a version cap, and the weekly job reports the age of the skip-key libraries (D2, D3). A section of
`v2/docs/ops/deploy.md` with four procedures: the re-key cycle (D2); the check before a deploy that brings authlib
1.10 or newer (T7); the proofs before a deploy that bumps a name-matching library, dbt-duckdb, cryptography or
zstandard (D11); and the rehearsal lake of §5.2 with its variables. Two rules in `v2/AGENTS.md`: one that points to
the amendment of ADR-017, and the one exception to the exact-pin rule (D3, P10). The amendment of ADR-075 (D8). The
dated audit note in the header of `.pip-audit-ignores.yml`. The comments in `.github/dependabot.yml`. The texts that
name a version of huggingface-hub (the list of D3, and v2 ADR-001:178): a text that names the pinned version gets
2.8.0; a text that records observed behaviour keeps its version and says "observed" (`v2/docs/ops/deploy.md:455-460`
and ADR-001:178 are of that kind). The "Last updated" line of `TODO.md`, and the sentence of D8 in its row D67.
The line of `SECURITY.md` about Dependabot (line 92), which names Terraform: it states what Dependabot gives for each
ecosystem after D4 and D7.

**D11. A repo tool for the proofs of a bump (P12).** `v2/scripts/compare_locks.py`, with unit tests
(`v2/tests/unit/test_compare_locks.py`): its pure parts, and each subcommand that reads a lake on a small fixture
lake. The rehearsal (§5.2) and the read-only proofs (§5.3) need a state record, the check of one run, a path check,
the key part of each step and the name matching of each lock. The rule for the first nightly (D9 step 7) needs the
backlog of a lake, and the reason for each match that a run computed. No product command gives them. The tool also
answers the question that R8 left open: nobody ran the old and the new libraries side by side on real names. T2 pins
synthetic names in CI; this tool covers the real names before a deploy.

- *How it runs.* It is one file. It imports the installed `lakehouse` package and the standard library only, and it
  uses only interfaces that exist at `170d0e61`. So the interpreter of each environment can run the same file:
  `<environment>/bin/python -B <branch tree>/v2/scripts/compare_locks.py`. The option `-B` writes no bytecode into a
  tree. Each subcommand that opens a lake calls `lakehouse.startup.start_process()` first, as the CLI does (R7), and
  opens the lake through `CatalogReader`, which attaches the published version read-only. No subcommand writes to a
  lake. Each output file names the Python version, the installed versions of the packages of R6 and of
  `TRACKING_LIBRARIES`, the `TZ` value of the process, and the published version of the lake that it read
  (`catalog/publish.py`, `read_current`). A version that changes during the read is an error. Each output file gets
  the file mode of the owner only. That mode exists on macOS and Linux. On Windows the tool sets none, and no file of
  a real lake is written there (§5.1).
- `static-part --out <file>` writes `static_part` of the code-module list of each registered compute step. It also
  writes the name and the value of each `SILLY_KICKS_*` variable of its process, because §5.3 compares them.
- `state --out <file>` records what §5.2 compares, in six named parts. Part 1: `read_content_hash` of each declared
  read of each match. Part 2: the stored key of each match and step. Part 3: for each match and each bronze table of a
  parser that has rows of it, a hash of those rows without `_ingested_at` and `_run_id`. Part 4: for each match and
  each output table of a compute step, a hash of its rows without those two columns and without `_source_hash`. A
  compute step stores its skip key in that column (`compute/spadl_actions.py:1234`, `compute/tracking_steps.py:286`),
  and part 2 holds the key. Each other column of those rows is compared, so part 4 shows that the step gives the same
  values. Part 5: for each dbt relation, its content hash by the method of `read_content_hash`, and its row count.
  Part 6: each row of the review queue, of the link tables and of the pointers. The parts leave out the columns that
  depend on the run. The plan lists them; `run_id` and the time columns of those tables are among them, and the two
  run views `fct_workflow_matches` and `fct_workflow_runs` are left out whole. The file also holds the number of data
  files of each dbt relation, as information for the check of step 2 of §5.2. `diff` does not compare that number,
  because it depends on the writer, and steps 4 and 7 change the writer.
- `run-check --run <run id> --log <file>` gives the checks of one run (§5.2). It reads the `ops_card_matches` rows and
  the `ops_errors` rows of that run from the lake, and the `lakehouse.dbt.model` lines from the output that the run
  printed, which the rehearsal keeps in a file (R7). It prints each visited match with its step and its outcome, each
  model with its state, and each error.
- `paths --root <folder>` reads the stored `data_path`, the paths of the schema records and of the table records, and
  each stored path of `ducklake_data_file`, `ducklake_delete_file` and `ducklake_files_scheduled_for_deletion` (the
  tables of `catalog/relocate.py:42`). It resolves a relative path as the cleanup does (`catalog/cleanup.py`). It
  fails on a path outside the folder.
- `candidates --out <file>` computes the candidates of each entity type with the installed libraries, from the records
  that `load_records` gives, in their stored order: `team_candidates`, `competition_candidates`, `player_candidates`,
  and `match_candidates` with the team clusters. It builds those clusters with `resolve_clusters` from the stored team
  links of the version that it reads (R7), so both environments get the same clusters. It writes each candidate with
  the ids of its records, its score, its layer, its method and its runner-up value at full precision. It writes no
  name, no birth date and no other field of a record. It also writes the row counts of `ops_resolution_bands`, of the
  link tables and of the review queue, and the number of stored hand decisions, because they say what a difference
  could change (R7).
- `backlog --out <file>` records the backlog of D9 step 7: each pair of a match and a card with its kind, and the
  start time of the newest visit that it read. For kind 2 it reads each run of `ops_runs`, also a run with no visit
  record. It leaves out a run with the status `skipped`, and it counts a run that has visit records and no row. It
  prints the number of pairs of each kind, the number of all pairs, and the number of pairs of kind 2 that no step
  would visit now. It refuses, and writes no file, while a failure record of a run waits.
- `computed --run <run id> --backlog <file>` lists each visit of that run whose outcome is not `done`, with each
  reason of D9 step 7 that the records of the lake show for it, or with the text "no reason found". It ties a moved
  pointer of a team, a player or a competition to a match through the stored entity records (`ops_entity_records`) and
  the key columns of the bronze tables, and not through the actions alone. So a tracking match of a player with no
  action still finds its reason. It marks each match that passes only by a backlog kind 2, 3 or 4. It refuses a
  backlog that is newer than the run.
- *The two match keys.* A SPADL card visits the provider's own `match_key` (`compute/input_key.py:116-120`), and a
  tracking card visits `canonical_match_key` (`compute/input_key.py:83-89`). Both are in the one column
  `ops_card_matches.match_key`, and they differ for a linked match. `backlog` (kind 4) and `computed` (each reason of
  a tracking card) join the two with `match_record_keys` (`compute/input_key.py:213`), which gives the provider record
  keys of a canonical match. A SPADL card reads the pointers of its own provider record only
  (`compute/spadl_actions.py:1046-1055`), so its reasons come from that record alone. The IDSSE SPADL card is the one
  exception: its step also reads `fct_match_params` by the canonical match key (`compute/spadl_actions.py:1335-1343`).
  So its reasons come from each record of its canonical match, as for a tracking card. The fixtures of the unit tests
  hold one linked match, one later run with no visit record, and one later run with the status `skipped`, so that each
  case has a test.
- `diff <a> <b>` compares two files of one kind. For two `state` files it gives the result of each of the six parts by
  its number, so a step of §5.2 can require some parts only. It prints the counts and the record ids of each
  difference, and no name. It refuses two `candidates` files that read different published versions of a lake, and two
  `static-part` files of different Python minor versions. For two `static-part` files, a difference of the
  `SILLY_KICKS_*` variables counts as a difference. Two `state` files are of different versions by design, because
  each run publishes a version (R7).
- The pass rule of the name matching is no difference between the candidates of two locks. The clustering that follows
  the candidates does not use the bumped libraries (R7), so equal candidates give equal links and equal pointers.
- A later bump of rapidfuzz, scikit-learn, sparse-dot-topn or unidecode comes with the weekly group. T2 is its
  automated gate in CI. The tool is the check on real names before the deploy; `v2/docs/ops/deploy.md` names it (D10).
  No automated step forces that check (P12).

**D12. The job image can collect its tests (O7).** The live HF tiers of §5.1 run pytest in the job image with the
mark of the tier. Pytest first imports each test file below `tests/`, and only then leaves out the tests without the
mark. So one test file that cannot be imported in the image stops the tier before a test runs.

- The fault. `v2/tests/support/helperkit.py` reads the root helper of the release, `deploy/macos/lakehouse-launchd`,
  when the module is imported (its constant `HELPER_BYTES`). Five unit test files import that module:
  `test_doctor.py`, `test_root_helper.py`, `test_schedule_render.py`, `test_service_render.py` and
  `test_settings_system_mode.py`. The stage of the job image holds `pyproject.toml`, `uv.lock`, `src`, `dbt`, `tests`
  and `scripts`, and no `deploy/` (`v2/src/lakehouse/deploy/hf.py`, the stage paths). So the five imports fail in the
  image with `FileNotFoundError`. The helper module came with commit `89a13b47` (pull request #696, 2026-12-20). The
  last green live tier that the runbook records is of 2026-11-30. The fault is in `main` at `170d0e61`; the bumps of
  this cycle did not cause it.
- Why no check saw it. The full tier on the Mac Mini and v2 CI run in a tree that holds `deploy/`. The tests of the
  stage (`v2/tests/unit/test_deploy_hf.py`) use a made-up tree of a few files. No check makes the stage of the real
  tree and imports its tests. The same kind of fault stopped the tiers one time before: the stage got `scripts/`
  because the unit suite loads `scripts/pip_audit.py` at collection (the comment in `v2/deploy/job/Dockerfile`).
  That fix added no check.
- The fix. The helper module reads the file when a test builds a `HelperWorld`, and no more at import. The value that
  a test gets does not change, and no assertion of the five test files changes.
- The guard. A unit test makes the work folder of the job image from the real `v2` tree, in a temporary folder, in
  two steps. Two lists decide what that folder holds, and the guard reads both. First it makes the job stage: each
  file of the tree that the path rule of the deploy keeps for the stage `job` (the rule that `_stage` applies), so
  the test and the deploy cannot differ on the rule. Then it copies from the stage what the `COPY` lines of the
  staged Dockerfile take (`v2/deploy/job/Dockerfile`). A `COPY` line in a form that the guard does not know fails the
  guard. Then it starts pytest in a new process in that folder, with the mark `hf` and with collection only, and it
  requires exit 0. Collection imports each test file, as the tier does, and it runs no test. The guard must fail on
  the tree before the fix, with the five errors, and it must fail with the fix when the Dockerfile has no line
  `COPY scripts ./scripts` (the earlier fault); the plan watches both failures. It runs in the default tier: on the
  AI-PC, on the Mac Mini and in v2 CI.
- What the guard does not prove. It runs no live test. It uses the Python environment of the test run, and not the
  image: it imports `lakehouse` from that environment, so it does not check the staged `src`, and it does not see a
  package that only the image lacks. It reads the `COPY` lines only: it does not see a `RUN` line that removes or
  moves a file, and it does not read `.dockerignore` (the stage has none). It runs on the system of the test run, and
  the image is Linux; v2 CI runs it on Linux too. So the live HF tiers stay a proof of §5.1.
- What does not change. The stage of the job image gets no `deploy/`: the image is a Linux image, and a macOS root
  helper has no use in it. The command of the runbook stays as it is (`v2/docs/ops/deploy.md`, "Live HF test tiers").
  That section gets one bullet that names the rule and its guard, and the "Last updated" line of `TODO.md` (D10)
  names the fix.
- The rule that follows. A file below `v2/tests/` depends at import on no file outside the work folder of the job
  image. The guard is the check of that rule.

**D13. The tool reads a discovery query with the caps of a run (O8).** D9 step 7 records the backlog of the live lake
before the deploy, with `compare_locks.py backlog` (D11). On 2026-12-28 that read failed on the live lake of the Mac
Mini (published version 701): `Out of Memory Error: failed to allocate data of size 16.0 MiB (2.7 GiB/2.7 GiB used)`,
exit 1, and no file.

- The fault. The tool opens each lake with one DuckDB thread and the default memory limit of 3GB (`_CAPS`,
  `(PA:one-thread)` of the plan). `backlog` runs the discovery query of each compute step as it is, to find the
  matches that a step would visit. The discovery query of the tracking steps is
  `SELECT DISTINCT canonical_match_key, provider FROM lake.main.fct_tracking_frames` (`compute/input_key.py:83`). It
  has no filter. The view reads `tracking_cross_provider`, the union of the tracking frames of three providers, and
  the Gradient Sports part has a window over each frame (`stg_gradientsports__tracking_players.sql:36`). A run
  executes the same query on its working catalog (`compute/tracking_steps.py:156`) with the caps of the saved config
  (`runs/run.py:1407`, `catalog/working.py:187`): 4 threads and 3GB on the Mac Mini (`config/defaults.yaml:44`).
- The evidence. A read-only probe ran that query in the session of the tool on the live lake (2026-12-28; 169
  tracking matches; the Mac Mini has 24 GiB). It changed the settings of the open session with `SET`.

  | Session | Result |
  |---|---|
  | one thread, 3GB (the tool) | the error above, after 22.5 s |
  | one thread, 3GB, `preserve_insertion_order=false` | the same error, after 22.8 s |
  | 4 threads, 3GB (the caps of the saved config) | 169 rows in 42.7 s |
  | one thread, 8GB | 169 rows in 89.4 s |

  The peak memory of the probe process was 6018 MiB up to the end of the third read, and 8466 MiB up to the end of
  the fourth. The discovery query of `line_breaking` passed with the settings of the tool (169 rows in 0.1 s). Then
  the tool ran with `ResourceCaps(threads=4)` in place of `_CAPS`, through a scratch wrapper (O8): `backlog` gave
  exit 0, 771 pairs, and 0 in the backlog.
- What is not found. Why DuckDB needs more than 3GB for this query with one thread, and less with four, is not
  found. The fix does not depend on it: it gives the query the caps with which the product runs it each night.
- Why no check saw it. The fixture lake of the unit tests and the rehearsal lake of §5.2 (5 matches) are small.
  The read-only proofs of §5.3 ran `static-part` and `candidates` on the live lake, and not `backlog`: D9 step 7
  puts the backlog read after the merge. So the first run of `backlog` on a lake of the live size was the run that
  failed. The reads of `computed` passed on the live lake with the settings of the tool on 2026-12-28 (the reasons
  of one visit of each card, and the bronze read of a moved pointer for one record of each provider).
- The rule. A discovery query of a compute step runs in the tool with the DuckDB thread count and the memory limit
  of a run of that lake. Each other read of the tool keeps one thread and the limit of the tool.
- The fix. The caps of a run are those of the saved config of the lake (`ConfigStore(storage).load()`, the field
  `caps`). A lake with no saved config (a fixture lake of a test) gets the default caps of the model,
  `ResourceCaps()`, which a reader of the product also uses when it gets none (`catalog/reader.py:95`). The tool sets
  the two values in its open session before a discovery query, and it sets its own values again after the query,
  also when the query fails. The third and the fourth read of the probe used this method. Both places that run a
  discovery query follow the rule: `backlog` (the matches that a step would visit) and `state` (part 1, the matches
  whose reads it hashes).
- Why no result changes. The result of a discovery query is a set of rows: `backlog` makes a set of it, and `state`
  sorts it. Each content read of `state` still runs with one thread, so two `state` files of one published version
  stay equal (`(PA:one-thread)`).
- The tests, in `v2/tests/unit/test_compare_locks.py`, in the default tier. The two command tests put a session
  that records the thread count and the memory limit at each statement in place of the session of the tool. They
  run on the fixture lake. Its saved config has the default caps (4 threads, 3GB), and those are also the caps
  that the tool takes for a lake with no saved config. So a fixture saves a config with 3 threads and 2GB for the
  test, and it saves the first config again after the test. A command that takes the default caps in place of
  the saved caps then fails its test, and so does a command with one thread.
  - `backlog`: each discovery query that runs sees 3 threads and 2GB, and the tracking query is one of them. Each
    other statement sees one thread. The last statement of the command sees the caps of the tool.
  - `state`: the same for the discovery queries of part 1, and each content read sees one thread.
  - The read of one discovery query, with caps of 3 threads and 4GB on a plain DuckDB connection: the query sees
    both values, and after it the connection has the caps of the tool, one thread and 3GB. So the limit goes
    down after the query. The same holds after a query that fails.
  - The caps of a run: a lake with a saved config of 3 threads and 2GB gives those, and a lake with no saved config
    gives the default caps.

  The two command tests must fail on the tree of `f649010f`, because each discovery query sees one thread there. The
  plan watches both failures. The two other tests fail there because the tool has neither function.
- The proof at the size of the live lake, on the Mac Mini, read-only, in the folder `dep2` (the Mac gate of §6). On
  one published version of the live lake:
  - the tool of `f649010f` fails with the error above;
  - the tool of the new tree gives exit 0 and the six lines of D9 step 7;
  - the wrapper of O8 gives a second file, and `diff` finds no difference between the two files;
  - a scratch reader asks the new tool for the matches that each step would visit now, with the caps of a run,
    and it reads the pairs that have a visit. It prints both counts for each card.

  The first three show that the read ends at the live size. They do not show its result. The backlog of
  2026-12-28 has no pair, so the two files hold no record. The number of all pairs counts the pairs with a visit
  too, so a discovery result of nothing gives the same six lines (reviewer A showed it on a fixture lake). The
  counts of the reader depend on the discovery result. With a backlog of no pair, each match that a step would
  visit has a visit. So this part passes when, for each card, the matches that the step would visit are the
  matches of its pairs with a visit, and the sum is the number of all pairs (771 on 2026-12-28). A difference
  stops the task. The live config has the default caps, so the proof on the live lake does not show that the tool
  reads the saved config: the two command tests show that. The Python environment is the one of the branch tree
  in `dep2`: the second commit changes no file below `v2/src`, and its lock differs from that environment in the
  version of `lakehouse` alone (P14 holds the check).
- What the fix does not prove. `state` did not run on a lake of the live size: its content reads keep one thread,
  and the runbook runs `state` on the rehearsal lake only. The tests cover the two commands that run a discovery
  query today. A later subcommand that runs one must use the same helper, and no test forces that. A saved limit
  above 3GB: the tool lowers the limit to 3GB after the query. A unit test does that after a small query. No
  proof does it after a query that used more than 3GB, because the live config has 3GB. If DuckDB refuses the
  lower limit there, the command ends with that error and writes no file, as on 2026-12-28. The run itself
  executes the tracking query each night, in 42.7 s and with about 6 GiB of process memory at 169 matches in this
  probe. When a larger lake brings a run to the same limit, the run fails and records it (§7).
- What does not change. `_CAPS` stays one thread, with its reason. No file below `v2/src` changes, and no query of
  the product changes. `computed`, `candidates`, `run-check`, `paths`, `static-part` and `diff` do not change.
- The version. The second commit raises `version` in `v2/pyproject.toml` from 0.4.2 to 0.4.3 (`v2/AGENTS.md`: each
  v2 cycle commit raises it). `uvx uv@0.13.7 lock` writes the new version of `lakehouse` into `v2/uv.lock`. The lock
  must differ from the lock of `f649010f` in that version alone.
- The documents. `v2/docs/ops/deploy.md`, "The proofs before a deploy ...": one sentence in "The call" names the
  rule, and the text of step 3 of "Before the deploy" stays. The "Last updated" line of `TODO.md` names the fix.
- The second commit and the Mac Mini. P14 decides which proofs run on the tree of the second commit. P15 decides
  whether the Mac Mini gets 0.4.3 after the merge. The folder `dep2` stays until the proof at the size of the live
  lake is done, and until the two reads after a deploy of 0.4.3 are done (the install, then its next nightly),
  because the checks before a Mac step are functions of that folder. Then it is listed and removed on the owner's
  yes (D9 step 7, "The end").

## 5. Verification

### 5.1 Checks on the AI-PC and in CI

- A new guard is watched failing before it is trusted:
  - Guard 1, each time with one planted edit in a scratch copy of the policy file: one `ignore` item removed; a
    `versions` key on a held item; a second item for a held name with no `update-types`; a second item that spells the
    name as `Silly_Kicks`; a wildcard item that covers a held name; an item for `pandas`; one update type missing; a
    second `uv` entry for `/v2`; a `pip` entry whose `directories` hold `/v2/`;
  - Guard 2 with one version changed in a scratch copy of the lock, and with a second version of one library added;
  - D8 with a wrong sha256, with a passed expiry date, with a skipped dependency, with an `UNKNOWN` outcome of the
    held target, and with a finding outside the baseline (it must be marked, and the job must stay green);
  - the cap probe of D3 with a record whose capped version resolves (it must fail), with a record whose pin line is
    not found (`UNKNOWN`), and with an absent and an empty record file; the test of the major-only items with one item
    removed;
  - the script of D2 item 8 with a library that is more than 180 days behind, with a locked version that the release
    list does not hold, with a capped version of rapidfuzz that is not a release, and with no answer from PyPI (each
    must fail); and with a capped release that is older than 180 days (it must pass); the workflow test with the step
    condition removed (it must fail);
  - T7 with authlib 1.10 in a scratch copy of the lock;
  - the policy tests of D4 and D7 with each value changed.
- v2, on the AI-PC (light only): the static checks of `v2-ci.yml` (ruff check, ruff format check, lint-imports,
  pyright strict, `v2/scripts/pip_audit.py`), and the unit test files that the cycle changes or adds.
- The tests T1 to T7 of D3. T1 and T2 record their expected values on the lock of `main` and must pass unchanged on
  the new lock. Before a pin moves, both files run with the lock of `main` on three systems. Windows: the AI-PC.
  Linux: the WSL distribution `Ubuntu` of the AI-PC, with an export of the `v2` tree of `main` and its environment in
  a scratch folder on drive D, which is removed after the read (§8). macOS: the tree of `main` in the folder `dep2` of
  the Mac Mini, with the variables of §5.2. The two test files and their helpers lie in a second folder of `dep2`
  there, so that the tree of `main` stays equal to its git blobs. T5 fails on the code of today. The guard of P4 fails
  while psutil is not declared.
- The key part that the branch must not change: `compare_locks.py static-part` (D11) gives the same value for each
  code-module list in the tree of `main` with its lock and in the branch tree with the new lock. §5.3 repeats this on
  the Mac, where the result decides.
- Pyright strict with all targets of the new lock together. The check of R8 ran it with a part of them only.
- `lint-imports` with one planted forbidden import for each of the four forbidden contracts, without `--verbose`
  (D3).
- huggingface-hub 2.8.0 registers a pytest plugin in each pytest run (R8). `v2/tests/unit/test_suite_secret_seal.py`
  must pass with it.
- v2, heavy: the full default tier on the Mac Mini, on the branch tree, in a folder of its own under the tier folder
  (§6); and v2 CI on 3 systems on the pull request. The tier tree holds `.github/` too, so that the policy tests run
  there; without those files they skip outside CI (D2 item 3).
- v2, the live HF tiers `hf_job` and `hf_space` on the test image, with the branch tree, by the procedure of
  `v2/docs/ops/deploy.md` ("Live HF test tiers"). The upload of the test image builds the job image from the new lock.
  The tiers prove the new huggingface-hub, hf-xet and boto3 against the real Hub and the real S3 gateway, and the
  changed ledger read. The schedule test of `hf_space` proves the namespace `me`. On the tree of this cycle `hf_job`
  selects 24 tests and `hf_space` selects 6; each must pass. The count of 2026-11-30 was 23 and 6, and the 24th test
  came with pull request #676. The first run of 2026-12-27 ran no test (D12), so the tiers run on the tree with the
  fix of D12.
- v2, the guard of D12, in the default tier. It must fail on the tree before the fix of D12 with the five collection
  errors, and pass with the fix. With the fix and a Dockerfile without the line `COPY scripts ./scripts` (planted,
  then restored) it must fail again. A planted `COPY` line with an option must fail it too.
- v1, on the AI-PC: ruff check, ruff format check, lint-imports, `bump_wheel.py --check`, `pip_audit_ignores.py
  --check`, pyright on the full CI target, and the test files that the cycle changes or that guard its changes
  (`test_audit_resolutions.py`, `test_pip_audit_ignores.py`, `test_terraform_env_dep_parity.py`,
  `test_precommit_ruff_pin_parity.py`, `test_check_cve_blockers.py`). The full v1 pytest runs in the CI of the pull
  request.
- v1 audits on the branch: `scripts/audit_resolutions.py` gives `CLEAN` for `base`, `taipy-app`, `dbt`, `sdk` and
  `space-staging`, lists `space-production` as HELD with each reported finding, and exits 0; the CI audit command with
  its ignore flags is clean.
- The `BLOCKED` result for each of the 27 filelock entries. `scripts/check_cve_blockers.py` refuses to run while
  `uv.lock` or `pyproject.toml` has a change that git reports (its lines 361 to 375), and the one commit of the cycle
  needs the owner's yes. So the result is read two times. Before the commit it comes from a throwaway copy of the
  branch tree in the scratch folder, with its own `git init` and one commit there; that commit has its own line in §6,
  and the working copy and its branch get no commit for this. After the merge it comes from the weekly job (D9 step
  5). The job `check-blockers` has a limit of 45 minutes and probes 115 entries after D6; the scratch run measures the
  time.
- The `uv.lock` diffs: the root diff holds mlflow-skinny, python-multipart, pyyaml (P1) and ruff (P3) only; the v2
  diff holds the 23 packages of R6 only, with authlib at 1.9.12, botocore at 1.45.5 and types-boto3 at 1.45.5, and the
  changed requirement lines of psutil (P4) and of types-boto3-s3, whose versions do not change.
- `.github/dependabot.yml` validates against the published JSON schema of the file. This is a one-time check in the
  scratch folder; the repository has no schema tool.
- The Terraform plan of the pull request shows one change: the dependency list of the `analytics` environment.

### 5.2 The rehearsal lake on the Mac Mini (before the pull request is ready)

A copy of the Mac lake cannot be used (R7). The rehearsal builds its own lake with the product's commands in its own
folder. The record of 2026-11-28 used that folder method on a plain lake. An encrypted rehearsal lake is new: it uses
one root and the native writer (`bronze/writers.py`, `select_writer`), as the Mac lake does.

- **The folder.** `/Volumes/Development/lakehouse/dep2/` on the Mac Mini, made for this cycle. It holds the lake root,
  the restricted root, the config folder, a cache folder, a temp folder, an extension folder, a cache folder and a
  Python folder for uv, an output folder, and two code trees with one environment each (`uv sync --locked` in each,
  with the Python minor version of the live release). One is the `v2` tree of `main` at `170d0e61` with the lock of
  `main`. The other is the branch tree with the new lock: the staged tree of the working copy (`git write-tree`), so
  each proof names a git tree id (D9 step 7). Each file of a tree is checked on the Mac against its blob hash.
- **The variables.** Each command of the rehearsal, each `uv sync` included, sets `LAKEHOUSE_LAKE_ROOT`,
  `LAKEHOUSE_RESTRICTED_ROOT`, `LAKEHOUSE_CONFIG_DIR`, `LAKEHOUSE_CACHE_DIR`, `LAKEHOUSE_DUCKDB_EXTENSION_DIR`,
  `TMPDIR`, `UV_CACHE_DIR` and `UV_PYTHON_INSTALL_DIR` to folders under `dep2` (R7). The local-install plan sets the
  two uv variables for its releases too (`v2/docs/plans/2026-12-01-v2-local-install-plan.md:135`). Each command also
  sets one `TZ` value, the zone of the Mac (America/New_York), because the time zone enters a read hash (R7). No
  command sets a `SILLY_KICKS_*` variable, as the live tasks set none. `LAKEHOUSE_CREDENTIALS_FILE` names the owner's
  file by the path that the installed tasks use (R7); a path is not a secret.
- **No write outside the folder.** No command of the rehearsal writes to the live lake, the live restricted root, the
  live config folder, the live release, the lakehouse cache folder of the live install, a uv folder outside `dep2`, a
  schedule or a service. Four reads touch the live install, and each is named: the task definitions (for the path of
  the credentials file, the cache folder and the two tools), the listing of steps 1 and 8, `lakehouse status` of the
  live install for the time rule, and the proofs of §5.3.
- **The paths.** The first `lakehouse run` creates the catalog, and its `data_path` comes from the resolved lake root
  (R7), so each registered file is under the folder from the first write. After each run, `compare_locks.py paths`
  (D11) checks it.
- **The key.** The rehearsal lake is encrypted with the key of the Mac lake, which each `lakehouse` command loads from
  the credentials file itself (R7). No command of the rehearsal names the key, and the session does not read that
  file. `lakehouse init` must report `encrypted: true`; that shows that the key reached the process. If it does not,
  the rehearsal stops, and the question goes to the owner. After the first run, `catalog/CURRENT` of the rehearsal
  lake must hold `encrypted: true`; that shows that the lake is encrypted.
- **The settings.** `lakehouse init --lake <lake root> --restricted <restricted root> --profile staging`, with a
  `--tool` option for `uv` and for `git`; init needs the option `--lake` (R7). That profile keeps the raw archive,
  which each reparse needs, and the live install has the same values (R7). Then `lakehouse config set` writes one
  match filter for each of the three modules, and it sets `modules.wyscout_public.active` to false, because that
  module takes a whole competition by default. So the SPADL steps of Wyscout and of Gradient Sports store no key here;
  each SPADL step has the same `static_part`, so no proof is lost.
- **The data.** Public matches only: the four matches of the record of 2026-11-28 (StatsBomb 3869685 and 3857254,
  IDSSE J03WPY, SkillCorner 1899585), and one more public match with tracking data, which step 6 adds. The rows of the
  dimension tables come from the StatsBomb listings, not from the four matches. Step 2 checks that each dimension
  table has more than 10 rows and data files, so that the rebuild of dbt writes files (T3). The restricted root stays
  empty.
- **The time.** Steps 1 to 8 run in one window in which no run of the live install is live. No step starts between
  07:30Z and the end of the nightly, which starts at 08:00Z. `lakehouse status` of the live install must show the same
  last run before step 1 and after step 8.
- **The checks of a run.** `compare_locks.py run-check` gives them (D11). "No compute" means: each `ops_card_matches`
  row of that run has the outcome `done`, or `empty` where the same match and card was `empty` in the run before (R7).
  "Each model is built" means: each of the 21 models has a `lakehouse.dbt.model` line with the state ok in the output
  of the run, and the run has no `dbt_failed` error. "Each relation reads" means: `compare_locks.py state` reads each
  row of each relation. `lakehouse verify` alone does not show that, because it opens no data file (R7).
- **The two reads of the first nightly.** `compare_locks.py backlog` records the backlog of the rehearsal lake before
  step 6, and `compare_locks.py computed` reads the run of step 6 (D11). Pass: no line reads "no reason found"; each
  listed visit of the fifth match has the reason that it is new in that run; and each other listed visit is an `empty`
  visit of a match and card that was `empty` in the run before, which "no compute" allows and which the backlog names
  (kind 1). So the read of D9 step 7 is not the first use of the two subcommands on an encrypted lake.

The steps:

1. Read the state of the live install: the bytes of `CURRENT`, and the list of every file under the live lake root,
   the live restricted root, the live config folder and the lakehouse cache folder of the live install, with its size
   and its time. The installed tasks set no `LAKEHOUSE_CACHE_DIR`, so that cache folder is
   `~/Library/Caches/lakehouse` (R7). No other part of `~/Library/Caches` is listed, because other programs write
   there. Apart from `CURRENT`, no file content is read.
2. Tree of `main`: `lakehouse init`, the settings, one `lakehouse run`, `lakehouse verify`, the path check, and the
   checks of the key and of the dimension tables. The result is a lake that the old lock built: raw objects by
   cryptography 50.0.2 and zstandard 0.25.0, a review queue by the old name-matching libraries, tables by dbt-duckdb
   1.11.1, and a stored key for each match and step that applies.
3. Record state 1 with `compare_locks.py state` (D11). On a new lake the link tables are empty and each pointer is its
   own record (R7). So of the name-matching output only the review queue tests the bumped libraries here. The proof on
   real names is §5.3.
4. Branch tree, same lake: one `lakehouse run`, `lakehouse verify`, the path check, then state 2. Pass: each model is
   built; no compute; state 2 equals state 1 in each of the six parts (D11); each relation reads.
5. The reparse, judged on its own. Branch tree: `lakehouse reparse --match` for each of the four matches, then state
   3. A reparse writes new audit values, and the SPADL key hashes them (R7). So the SPADL key of each match is new by
   design, and this step compares parts 3 and 4 only. Pass: each reparse reads its raw object, which the old lock
   wrote; the bronze rows of each match equal those of state 2 in each column except `_ingested_at` and `_run_id`
   (part 3); the SPADL rows of each match equal those of state 2 in each column except those two and `_source_hash`,
   which holds the new key (part 4); for each match, the SPADL step of its provider computes it one time, and no other
   step computes a match.
6. Branch tree: the filter gets the fifth match; one `lakehouse run`, `lakehouse verify`, the path check, then state
   4. Pass: each step that applies to the provider and the data of the fifth match computes it; no step computes
   another match, because no pointer can move on a lake with no bands and no decisions (R7); each model is built again
   over the tables that dbt-duckdb 1.12.0 built in step 4; each relation reads.
7. The direction of a rollback. Tree of `main`, same lake: one `lakehouse run`, `lakehouse verify`, the path check,
   then state 5. Pass: each model is built by dbt-duckdb 1.11.1 over the tables that 1.12.0 built; no compute; state 5
   equals state 4 in each of the six parts; each relation reads. Then `lakehouse reparse --match` for the fifth match,
   whose raw object the new lock wrote, and state 6. Pass: the reparse reads the object; its bronze rows equal those
   of state 5 except in the two audit columns (part 3); its SPADL rows equal those of state 5 except in those two
   columns and `_source_hash` (part 4); the SPADL step of its provider computes it one time.
8. Read the state of the live install again. Pass: it equals step 1 in each byte of `CURRENT` and in each line of the
   listing. A difference is a finding, and its lines go to the owner before any other step.

A step that does not pass stops the rehearsal. The result goes to the owner before any fix. The folder `dep2` stays
for §5.3 and for a repeat (D9 step 7). It is removed at the end of D9 step 7.

### 5.3 Read-only proofs on the live Mac lake (before the pull request is ready)

These commands read the live lake and the live release. They write nothing to either. Each runs the file
`compare_locks.py` of the branch tree under a named interpreter with `-B` (D11), and no command uses `uv run` in the
live release. A command that opens the live lake keeps the root variables and the credentials variable of the live
tasks. It sets `TMPDIR` and `LAKEHOUSE_DUCKDB_EXTENSION_DIR` to the folders of `dep2`: the reader makes its private
temp folder under `TMPDIR`, and DuckDB takes its extensions from that extension folder, which the rehearsal filled.
The output files go to the output folder of `dep2`.

- **The code part and the library part of the key.** `static-part`, one time under the interpreter of the live release
  (0.4.1) and one time under the interpreter of the branch tree in `dep2`. Pass: both use the same Python minor
  version (3.12 today, R7) and the same `SILLY_KICKS_*` variables (none, as the live tasks), and each value is the
  same. Then no stored key of the live lake can change because of the code or of a library.
- **The name matching on every real name.** `candidates` against the live lake, one time under the interpreter of each
  of the two environments of `dep2`, then one `diff`. Both must read the same published version of the lake. Pass: no
  difference in any pair, score, layer, method or runner-up value. The two files hold record ids and numbers, of
  private matches too. They hold no name and no birth date (D11). They stay in `dep2` with the file mode of the owner
  only, and they are removed with the folder. The session reads counts and record ids only.
- **What a difference could change.** The same run gives the row counts of the bands, the links, the review queue and
  the decisions of the live lake (D11). If the lake has no bands and no links, a library can change the review queue
  only, and no pointer.
- A difference in either proof stops the cycle before the deploy. It goes to the owner with the numbers.

### 5.4 What stays unproven until the deploy

- dbt-duckdb 1.12.0 on the full Mac lake: its size (7.3 GB), its private matches and its own table history. The first
  build there is the first nightly after the deploy. T3 and §5.2 prove the rebuild on small lakes, in both directions.
  A failed dbt layer is recorded and is not silent. `lakehouse deploy --rollback` returns to 0.4.1. §5.2 step 7 proves
  that the old lock runs on a lake that the new lock wrote and reads it. It does not run the rollback command or its
  floor check (`deploy/switch.py:201`, `deploy/local.py:246`).
- The input content of the private matches after a run with the new lock. The proofs before the deploy are: equal
  content on the rehearsal lake (§5.2), and equal name matching on every real name (§5.3). The proof after the deploy
  is the rule of D9 step 7 for the first nightly.
- mlflow-skinny 3.18.2 on the serverless runtime: its install, its import, the registry access and each model
  load (`MlflowClient` with `download_artifacts`, and `mlflow.pyfunc.load_model`). D9 step 6 does not run (O9),
  so nothing of P11 is proven on Databricks. The unit tests and the seven checks of the root passed with the
  new lock (§5.1). A later run of `compute_xg_shot_scores`, `preflight_spadl_vaep`, `compute_spadl_vaep` and
  `compute_defcon_lite` shows this, and no more:
  - *The install, by the result of a task.* Inferred, as in D5: a task whose environment cannot install the
    exact pin fails. 25 tasks of the job use the `analytics` environment, not these four alone
    (`terraform/modules/workflows/main.tf`), so the first run of any of them shows the install.
  - *No model load, by a green result.* The xG loader and the DEFCON loader catch a failed import and a failed
    load, and the task goes on with no model of the registry (`xg_shot_scorer.py:493-519`,
    `defcon_lite_common.py:49-80`). xG then takes its weights from the UC Volume. DEFCON then trains for each
    match, so it writes other scores. The VAEP loader and the DEFCON loader run only when their task finds new
    work (R7). A VAEP preflight with no model fails its task (§7).
  - *A model load, by the log of the task only.* The success lines are "Loaded xg_model_v3 @Champion from
    MLflow", "Loaded VAEP @Champion models from MLflow" and "Loaded DEFCON @Champion from MLflow". A line "not
    found in MLflow registry" or "mlflow not available" in a green task is a failed load.

  So a green run alone is no proof of the pin. The proof is the success line of each of the three loaders.
- authlib, boto3 and huggingface-hub in the deployed HF Space (§7).

### 5.5 After the merge

D9 steps 2 to 8, each with its stated result. Step 6 does not run (O9).

### 5.6 The proofs of the second commit (D13)

By the recommendation of P14. The tree is the tree of the branch of D13.

- The scope check. `git diff --name-only f649010f` names no file below `v2/src`, `v2/dbt` or `v2/deploy`, and the
  lock differs from the lock of `f649010f` in the version of `lakehouse` alone. When this check fails, the owner
  hears it first, and each proof of §5.1 to §5.3 that reads the changed part runs again.
- On the AI-PC: `ruff check`, `ruff format --check` and pyright for v2; the test file of the tool with the tests of
  D13, each command test seen red on the tree of `f649010f` first; the guard of the skip-key hold; each unit
  test that reads `v2/pyproject.toml` or `v2/uv.lock`; and the guard of the job image (D12,
  `tests/unit/test_job_image_collects.py`), because the commit changes a test file and the script that it loads,
  and the image holds both.
- On the Mac Mini: the proof at the size of the live lake (D13).
- In the pull request: v2 CI on its three systems. The changed files start no other workflow: the path lists of
  Python CI and of Terraform Apply name none of them.
- Reviewers A and B review this amendment with the plan, and then the implementation.
- Not again: the full tier on the Mac Mini, the rehearsal lake (§5.2), the proofs of §5.3 and the live HF tiers.
  They prove the libraries of the lock and the code of the product, and the second commit changes neither. The
  live HF tiers also need a test tree that the job image can collect (O7, D12), and the second commit changes
  that tree. The guard of D12 is the check of that collection: it runs on the AI-PC before the commit and in v2
  CI. So no HF tier runs again.

## 6. Owner gates

Each of these needs the owner's yes:

- the approval of this spec, then of the plan;
- the commit, the push, the pull request and the merge, each on its own; and each amend and each push with
  `--force-with-lease` that a red check of the pull request needs (D9 step 1);
- the merge also as a merge with three automatic actions on live systems (R7): Terraform Apply applies the new
  environment pin to the live Databricks job; Python CI uploads the wheel 0.5.125 again and deploys it to Databricks
  (D5); Lakebase Maintenance then applies ownership, grants, workspace permissions and indexes to the live Lakebase
  again, and it can create a synced table again whose checkpoint is broken;
- the merge also as a change of `.github/dependabot.yml`: Dependabot starts its jobs within minutes, opens the pull
  requests of D9 step 3, and can close pull requests by itself;
- the writes on the Mac Mini for the verification, as one gate before the first of them: a folder of its own under the
  tier folder (`/Volumes/Development/lakehouse/tier/dep2-tier/`) for the full tier run of the branch tree, and the
  folder `dep2` for the rehearsal lake (§5.2) and for the output of the read-only proofs (§5.3). The first write is
  the run of T1 and T2 with the lock of `main` in `dep2` (§5.1), before a pin moves, so the gate is asked there. The
  approval of 2026-12-01 for the Mac's scratch folder belongs to the local-install plan (its line 47) and does not
  cover this cycle. The gate names: the two folders; the run of T1 and T2 with the lock of `main`; that the rehearsal
  lake holds public matches only and is encrypted with the key of the Mac lake; that each `lakehouse` command loads
  the owner's credentials file itself and the session reads no secret; that the read-only proofs and the backlog read
  of D9 step 7 read the whole live lake, private matches included, and store record ids, match keys, card states and
  scores in `dep2`, with no name; that they run one script under the interpreter of the live release, which writes
  nothing there; and that `tier/dep2-tier/` is removed after the tier run and `dep2` at the end of D9 step 7, each
  after a listing. No other part of `tier/` is touched: it holds the content of earlier cycles and two files of the
  last nightly (R7);
- one commit in a throwaway repository on the AI-PC: a copy of the branch tree under
  `D:\Temp\claude-skunk\scratch\dep2\`, with its own `git init` and no remote. `scripts/check_cve_blockers.py` needs
  it (§5.1). It is never pushed, and the folder is removed after the read;
- the upload of the test image to the HF test Space and the two live-tier jobs (§5.1), each at that time, and each
  again for a repeat. On 2026-12-27 the owner gave the three for the repeat after D12, each one time; they run only
  after both reviewers approve the tree;
- each close of a Dependabot pull request with its comment (D9 step 3), as one batch for each group;
- the dismissal of the 28 alerts (D9 step 4);
- the `workflow_dispatch` run of `cve-blocker-review.yml` (D9 step 5);
- the run of the four Databricks tasks, and the read of the registry from the AI-PC for the load probe (D9 step 6);
  this gate is not asked, by the owner's decision O9;
- the deploy to the Mac Mini (D9 step 7); the gate names the number of backlog pairs of each kind, and the state of
  the newest run;
- for D13 (O8): the commit, the push, the pull request and the squash merge of the second commit, each on its own.
  The proof at the size of the live lake is a read of the live lake under the Mac gate above, with its files in
  `dep2`. The removal of `dep2` comes after that proof, after the first nightly is judged, and after the two
  reads that follow a deploy of 0.4.3 (the install, then its next nightly), on the owner's yes.
  By P15, the deploy of 0.4.3 to the Mac Mini after that merge is a gate of its own at that time. It comes after
  the owner has judged the first nightly of 0.4.2 (D9 step 7): after a deploy of 0.4.3, `--rollback` goes to
  0.4.2 and no longer to 0.4.1. The merge of the second commit starts v2 CI on `main` and no other workflow: no
  wheel upload, no Terraform Apply and no Lakebase Maintenance.

### 6.1 The decisions P1 to P15

The owner took the recommendation for each of P1 to P13 on 2026-12-25, with the approval of revision 9. Each item
keeps its text as the record of the choice and of its alternative. Revision 13 added P14 and P15 for D13. The
owner took the recommendation for each of the two on 2026-12-28, with the approval of revision 15. The text of
D13, of §5.6 and of the gate bullet of §6 follows the recommendation of each, so the answer changes no other text.

- **P1. pyyaml in the root lock.** O2 closes #680 (pyyaml 6.0.4). The root lock then stays at 6.0.3, which
  CVE-2026-142207 affects (R7). Recommendation: take 6.0.5 in the root relock of D5. The cost is one more package in
  the root lock diff; no lockstep site pins pyyaml. The alternative: leave 6.0.3; a Dependabot alert and a security
  update arrive when GitHub reviews the advisory.
- **P2. authlib 1.9.12 or 1.10.0.** Recommendation: 1.9.12 (D3). It is the newest release that is 7 days old, and its
  client code is the same as today (R8). It stays inside the range of GHSA-7wgf-r6fq-5h3c. That flaw needs a private
  key from an attacker, and the v2 sign-in reads only the public keys of Hugging Face. The advisory is a repository
  advisory today (R7). When the audit feed carries it, `v2/scripts/pip_audit.py` reports it, and v2 CI is then red on
  each pull request and on `main` until v2 takes 1.10 or gets an entry. T7 makes the bump to 1.10 a deliberate step
  with its check. That check needs the owner: the characters of the live client secret and the live Space variable. So
  the weekly group leaves authlib out (D4), and Dependabot opens a pull request for authlib 1.10.0 alone, from
  2026-12-28. It stays open and red until the check is done, at the next HF deploy. Without the exclusion, T7 would
  hold back each weekly group. The alternative: 1.10.0 now, as a security exception to the 7-day wait. It has the fix,
  an issuer check and an audience check. It also changes how a client secret with special characters is sent, and
  nobody has read the live secret or the live Space variable. A sign-in that is in progress during the upgrade fails
  one time.
- **P3. ruff in the root lock.** The pre-commit hook takes its ruff version from the root lock. Recommendation: the
  root lock takes ruff 0.17.8 with D5, so that the hook, root CI and v2 CI use one version. A trial moved ruff only,
  and both versions give the same findings on the root paths (R8). The merge already runs the root Python CI for D5,
  so this adds no deploy. The alternative: v2 only; the hook then checks v2 files with 0.17.6 and v2 CI with 0.17.8,
  with no measured difference today.
- **P4. Two defects of today's code that the check found, outside the bumps.**
  (a) The authlib client sends its three HTTP requests (discovery, token, keys) without a timeout (`auth_hf.py:57`);
  `v2/AGENTS.md:17` requires the timeouts `(10, 30)`. Recommendation: set them in this cycle, with a test for each of
  the three requests in T4. The test asserts the timeout at the transport, because the `timeout` key of
  `client_kwargs` has no effect; the session parameter of authlib is `default_timeout`.
  (b) `v2/src/lakehouse` imports six packages that `[project] dependencies` does not declare (a scan of each `import`
  statement and of the literal name of each `import_module` call; 30 import names in all). psutil is in the dev group
  only, and the production installs get it only because sparse-dot-topn requires it. botocore, gevent, jinja2, pandas
  and scipy arrive through a declared package that needs them (boto3, taipy-gui, dbt-core, silly-kicks, scikit-learn);
  `web/main.py:140` loads gevent with `import_module`. Recommendation: psutil becomes a production pin at its locked
  version. A guard test then requires that each third-party import of `v2/src/lakehouse` is a declared dependency, or
  an entry of a short table that names the declared package which requires it; the test proves each of the five
  entries of the table from `v2/uv.lock`. The guard fails on the code of today, for psutil. Alternative 1: declare all
  six. pandas and scipy are skip-key libraries, so the hold of O4 then has eight names, not six; botocore needs a
  floor pin, not an exact pin (R7). Alternative 2: declare psutil and add no guard.
- **P5. The major of rapidfuzz.** rapidfuzz 4.0.1 does not resolve: metricflow, which dbt-core requires, needs
  `rapidfuzz<4.0` (R6). O6 sends a major that the check cannot clear back to the owner. Recommendation: hold the major
  with an `ignore` item and a record, and let the weekly probe re-test the cap; the probe fails the weekly job in the
  first week in which the major resolves with the pins of that week (D3). The alternative: no `ignore` item.
  Dependabot then tries the major each week, and that job fails each week while the cap binds.
- **P6. A notice for the skip-key hold.** O4 holds six libraries with no end date, and Guard 2 freezes all ten
  libraries of the key. Security updates are the one automated signal. Nothing reports that a held library falls
  behind, or that a release with a fix that v2 needs exists. Recommendation: the weekly table and a bound of 180 days
  (D2 item 8). The bound makes the weekly review red when a library is that far behind. The answer is then a re-key
  cycle, which costs about 13.5 h of compute (R4), or a new bound. Two facts of today (R7). The largest number is 45
  days (xxhash), so the first red scheduled run is that of Monday 2027-05-10, if no re-key cycle runs before (D2 item
  8). pandas is 337 days behind pandas 3, which taipy blocks; no re-key cycle can take it. So a release that a
  recorded cap blocks does not count, and the weekly probe tests that cap (D3). Without that rule the bound would be
  red from its first run. Alternative 1: the table with no bound. Alternative 2: no notice; the hold then ends only
  when a person remembers it.
- **P7. plotly in the root lock.** O2 closes #687 (plotly 7.2.0). After that decision the triage found that plotly
  7.3.0 (2026-12-23) fixes an XSS through `javascript:` URLs in the MathJax `\href` macro. The alert list has no alert
  for it (R2), and 7.3.0 is inside the 7-day wait until 2026-12-30. Nobody checked whether a figure of the app renders
  text that a user controls. The lock and the Spaces are separate: a Space installs compiled requirements, not the
  lock, and a compile keeps the plotly pin of its last output (7.2.0 on this machine, R7). The production Space is
  held on its requirements of 2026-09-01. So the fix reaches a Space only by a compile that upgrades plotly.
  Recommendation: leave the root lock at 7.1.0 and change no Space, because v1 retires within weeks (O2). The notice
  is automated: when an advisory exists, the weekly audit reports plotly for the lock and for `space-staging`, which
  is not held, and a security update arrives for the root lock. Alternative 1: take 7.3.0 in the root relock of D5, as
  a security exception to the wait; no lockstep site pins plotly, and no Space changes. Alternative 2: also compile
  the staging requirements with an upgrade of plotly and deploy the staging Space; that is a deploy of v1, which this
  cycle does not plan.
- **P8. The expiry of the hold of the production Space.** D8 needs a date. O3 gives none, and O2 says that v1 retires
  within weeks. Recommendation: 2027-03-25, 90 days after 2026-12-25. From that day the hold is void (D8). The first
  scheduled weekly review after it, on Monday 2027-03-29, is red again and asks for a decision. The alternative:
  another date.
- **P9. A new advisory in the held Space.** The held requirements are from 2026-09-01, and the weekly audit gives 69
  findings for them (R3). New advisories will arrive. Recommendation: the weekly run marks each finding that the
  baseline of the record does not hold as "NEW", counts them in its final line, and stays green (O3). The alternative:
  a new finding fails the job; the weekly review is then red in most weeks until the Space is deployed again.
- **P10. One exception to the exact-pin rule of v2.** `opentelemetry-sdk` keeps the pin `>=1.45.1`; `v2/AGENTS.md:7`
  asks for exact pins. Recommendation: keep it, and record the exception. opentelemetry-sdk requires opentelemetry-api
  of its own version; the api does not require the sdk. Dependabot updates one package at a time. With two exact pins,
  an update of the api alone conflicts with the sdk pin, and an update of the sdk alone conflicts with the api pin, so
  neither could move (R7). #650 shows that the floor pin lets the update of the api move both. The lock still fixes
  the installed version. The alternative: two exact pins, an `ignore` item for both, and a manual bump of the pair.
- **P11. The proof of mlflow-skinny on Databricks.** The last cycle proved an environment pin with one run of
  `compute_xg_shot_scores`. That task does not call `mlflow.pyfunc.load_model`; the VAEP and DEFCON loaders call it,
  and this bump spans two minor versions (3.16.1 to 3.18.2). Both loaders run only when their task finds new work
  (R7), so a run on a dev job that is up to date can be green with neither load. No unit test loads a real model.
  Recommendation: the owner-gated run has four tasks (D5): `compute_xg_shot_scores`, `preflight_spadl_vaep`,
  `compute_spadl_vaep` and `compute_defcon_lite`. A success line of VAEP or DEFCON counts when its task had new work.
  For a task with no new work, the check calls its loader from the AI-PC with the new lock and read access to the
  registry. That proves the library and the registry, not the serverless runtime; the first run with new work proves
  the rest, and a failed VAEP load fails its task then, while a failed DEFCON load does not (§7). The plan reads the
  task graph and the last run times, and it brings both to the owner at the gate. Alternative 1: the four tasks with
  no load probe. Alternative 2: a one-off run on serverless that calls the two loaders, by the pattern of
  `scripts/submit_psxg_oneshot.py`. It needs a new entry point in the wheel, so a wheel bump, which D5 avoids
  (`TODO.md` D67). By the owner's decision O9 of 2026-12-28, the run and the probe do not happen (§5.4).
- **P12. The proof tool as a file of the repository.** The rehearsal and the read-only proofs need a tool (D11).
  Recommendation: commit it as `v2/scripts/compare_locks.py` with a unit test, and name it in `v2/docs/ops/deploy.md`
  as the check before a deploy that bumps a name-matching library, dbt-duckdb, cryptography or zstandard. Then no
  later cycle writes it again. No automated step forces the check on a later bump: T2 guards synthetic names in CI,
  and the tool covers the real names at a deploy. Alternative 1: a scratch script that is not committed. Alternative
  2: commit it, and add a guard like T7 for the four name-matching libraries; each such bump then waits for a person,
  and the weekly group waits with it.
- **P13. The limit of open version pull requests for `/v2`.** O6 names the limit of 5 as the cause of the blocked
  queue. One group, each open major and the authlib pull request share that limit. Recommendation: 10 (D4). The
  alternative: keep 5; five open pull requests then stop the weekly group again.
- **P14. The proofs of the second commit (D13).** The tree rule of the plan repeats the proofs of a tree when a file
  of `v2` changes before the commit. The second commit changes the proof tool, its tests, one sentence of the
  runbook, the version, and the version of `lakehouse` in the lock. Recommendation: §5.6. The proofs that read what
  changed run, and the scope check shows that the rest of the tree is the proven tree of `f649010f`. Alternative:
  each proof of §5.1 to §5.3 again on the new tree, with the full tier on the Mac Mini, the rehearsal lake and the
  live HF tiers. That needs about one more day and the three HF gates again, and it shows nothing that the scope
  check does not show. The owner took the recommendation on 2026-12-28.
- **P15. The Mac Mini after the merge of the second commit.** The install then runs 0.4.2, and `main` holds 0.4.3.
  The two differ in the proof tool, its tests, the runbook sentence and the version. Recommendation: deploy 0.4.3 to
  the Mac Mini after that merge and after the owner has judged the first nightly of 0.4.2, on the owner's yes at
  that time, by "Deploy a release" of the runbook. The order keeps `--rollback` on 0.4.1 until that nightly is
  judged. No named library moves, so the proofs before a deploy of D11 and the backlog read do not apply. The
  install then runs the tree of `main`, and the next cycle starts from that state. Alternative: the Mac Mini
  stays on 0.4.2 until the next cycle deploys. The install does not run the tool, so nothing fails; the build line
  of `lakehouse status` then names a tree that is not the tree of `main`. The owner took the recommendation on
  2026-12-28.

## 7. Out of scope (the owner can change each)

Each item is a fact that the triage, the groundwork or a review found. The cycle does not change it, for the reason
given.

- **The Terraform plan collision.** Two pull request plans that run at the same time collide on the state lock
  (`terraform-plan.yml` sets no `-lock-timeout`). With D7 no Dependabot pull request starts a plan any more.
- **`scripts/submit_ac1_oneshot.py`.** Its hand-kept mirror of the environment pins is stale (R7). A correct fix syncs
  every pin and adds a guard. v1 retires within weeks (O2).
- **The model loaders that return no model without an error** (R7). The xG task and the DEFCON task continue without
  the model; the VAEP preflight fails its task. The check of D5 would read the success line of each loader that
  ran (P11). By O9 that check does not run, so no check of this cycle reads those lines, and a green task can
  hide a failed load (§5.4). The cycle does not change the loaders.
- **The order of the steps in `python-ci.yml`** (deploy before audit, R3). After D5 and D6 the audit on `main` is
  green.
- **The HF deploy.** The cycle deploys to the Mac Mini only. authlib, boto3 and huggingface-hub run only in HF mode.
  Their new versions reach the HF Space and the HF job image at the next HF deploy, which is Task 20 Steps 8 and 9 of
  the local-install plan. The live tiers of §5.1 prove boto3 and huggingface-hub before the merge. The live sign-in
  check of the new authlib and the first build of the Space image (`uv export --no-dev`) belong to that deploy; no CI
  job builds the v2 images.
- **authlib 1.10.0** (P2). It arrives as a pull request of its own, from 2026-12-28 (D4). T7 keeps that pull request
  red until the check of `v2/docs/ops/deploy.md` is done (D10). The check belongs to the next HF deploy.
- **A Dependabot group for `opentelemetry-*`.** Minor and patch updates of both packages are in the one group of D4,
  and the floor pin of the sdk lets the update of the api move both.
- **`ducklake_max_retry_count`.** v2 does not set it. The commit failures of R8 appeared at 8 threads without a pause,
  which no v2 run does.
- **The test image of the Space.** No test Space exists for the image of the operator app.
- **Releases inside the 7-day wait** (R5): sparse-dot-topn 1.3.0, boto3 1.45.6 and newer, and the newer pyarrow-stubs.
  plotly 7.3.0 for the root is P7.
- **An old open Dependabot pull request.** Nothing automated reports a Dependabot pull request that stays open without
  a decision. D9 steps 3 and 8 are reads by this cycle. The authlib pull request stays open by the decision of P2.
- **The root policy test.** `test_dependabot_only_dev_deps_grouped` does not run for a change of the policy file alone
  (R7). A new path in `python-ci.yml` would also deploy the wheel for each such change. The new policy tests are in v2
  (D7).
- **Four facts about the code of today that the groundwork and the author's check found.** `RawArchive.read` reports a
  changed byte of a keyed object with the error class of the cryptography library (`InvalidTag`); T1 pins that.
  `resolve/teams.py` stores the score of the winner rounded to 4 decimals and the score of the second-best target
  unrounded, so a tie can show a runner-up a little below or above the score; T2 pins that. A reparse computes the
  SPADL of its match again, because the audit columns are inside the hashed rows (R7). The same hash depends on the
  time zone of the session (R7); each run on the Mac uses one time zone.
- **A signal for a release of a Terraform provider.** Dependabot has no security updates for Terraform (R7), and D7
  switches off its version updates (O5). After the cycle no automated signal reports a provider release, with or
  without a security fix. The end condition of D7 brings the version updates back.
- **The position group of a midfielder.** `_position_group` (`resolve/players.py:92-99`) tests each key of
  `_POSITION_GROUP` as a part of the position text, in the order of the table. The key `DF` is a part of the word
  "midfield", and it comes before the keys `MF`, `Midfielder` and `Midfield`. So a position text that holds "midfield"
  gets the group Defender. A pair of such a text and the code `MF` then gets 25 for the position part of the player
  score (weight 0.15) in place of 100, and a pair of such a text and a defender gets 100 in place of 25. v1 has the
  same code (`src/analytics/entity_resolution.py:159-182`). How many links of the live lake this changes is not
  measured. The plan draft found it. T2 does not pin it (D3), and no step of this cycle changes it: a fix changes
  candidates and can change links.
- **A wheel bump** (D5).
- **A re-key cycle** for duckdb 2.0.1, numpy 2.5.5, pyarrow 27.0.0, silly-kicks and xxhash 4.1.0.
- **The cost of the tracking discovery query in a run.** Each nightly runs that query over the whole view
  `fct_tracking_frames` (D13: 42.7 s and about 6 GiB of process memory at 169 matches, in the probe). A cheaper
  query is a change of a control query of the product. D13 does not change it.
- **`state` on a lake of the live size.** The runbook runs `state` on the rehearsal lake only. Its content reads
  with one thread are not proven at the live size (D13).
- The DuckDB leak check is the next cycle, with its own spec. Task 20 Steps 8 and 9 and Task 27 of the local-install
  plan stay open.

## 8. Not verified yet (the plan's first steps)

- That v2 CI accepts the relocked file (D3). No CI job builds a v2 image (§7): the upload of the test image builds
  the job image from the new lock (§5.1), and the Space image is first built at the next HF deploy.
- How uv 0.13.7 runs for the relock on this machine, which has uv 0.9.28 (D3). The plan's first step tries it.
- Whether a planted dbt model fails when dbt creates the relation and not at the contract check (T3 (b)). The
  first step of T3 probes it.
- The text of each of the 28 advisories, for the justification of its entry (D6).
- A run of dbt-duckdb 1.12.0 itself. R8 has SQL probes and a source reading only. T3 and §5.2 are its first runs.
- How Dependabot treats the pair `opentelemetry-api` (exact) and `opentelemetry-sdk` (floor) inside a group, and
  whether it rewrites the floor pin. #650 shows the individual update (R7). D9 step 3 reads the first grouped pull
  request and the result of its job.
- Whether Dependabot closes by itself a pull request whose dependency is now ignored, whose version `main` already
  passed, or whose ecosystem entry has `open-pull-requests-limit: 0`. D9 step 3 reads it.
- Whether a grouped pull request counts as one toward the limit (D4), and whether the change of the policy file or of
  a lock starts the security job of the root (D9 step 3).
- Whether the dismissal of the 28 alerts stops the failing Dependabot security job (inferred from the last cycle).
- The Mac Mini was read on 2026-12-25 with no write (R7). Still unknown: whether the live lake holds bands, links or
  decisions, whether it has a backlog, and whether its web service writes a file under a listed folder while no run is
  live. In the 180 minutes before the read it wrote none (R7); §5.2 step 8 treats each difference as a finding. §5.2,
  §5.3 and D9 step 7 read each.
- No `lakehouse` command ran for the rehearsal design. Derived from the code and from a hash probe: that a reparse
  computes SPADL again, that the variables of §5.2 keep each write inside `dep2`, and that the tree of `main` runs on
  a lake that the branch tree wrote. §5.2 is the first run of each.
- The fifth public match (a candidate is SkillCorner 1925299; the listing was not read); the columns of the dbt
  relations that depend on the run; whether the reader can read the path tables of the catalog (D11, `paths`); and the
  record that shows a change of visibility of a match in a run (D9 step 7).
- Whether the VAEP loader and the DEFCON loader run outside Databricks with the sign-in of the session (P11). No code
  under `src/ingestion` sets the registry address, so the probe may need the variable `MLFLOW_REGISTRY_URI`. If a
  loader cannot run, that task stays unproven until its first run with new work, and the owner is told. By O9
  the probe does not run, so this point was not read.
- The task graph of the four tasks, whether a run of selected tasks is possible on the dev job, and the run times
  (P11). By O9 the job was not read, so this point stays open.
- The time of `check-blockers` with 115 entries against its limit of 45 minutes (§5.1).
- Whether a figure of the v1 app renders text that a user controls (P7). The facts of R7 about the compile come from a
  reading of `scripts/manage_space.py`; no compile ran.
- Whether a v2 document lists the network hosts of an HF upload. hf-xet 1.8 can upload directly to
  `s3.us-east-1.amazonaws.com` and `s3.eu-west-3.amazonaws.com`, and it falls back to the old path.
- Whether the WSL distribution `Ubuntu` of the AI-PC can build the v2 environment of `main` in a folder under `/mnt/d`
  and can reach PyPI (§5.1, D8). It has uv and Python 3.12.3 (read on 2026-12-25), and its own disk is on drive C. The
  plan's step tries the folder on drive D. If that fails, the step stops, and the owner decides where the Linux run
  takes place.
- The four backlog kinds, the two cases of a later run, the state `interrupted` of a killed run, and the tie between a
  moved pointer and a match (D9 step 7, D11) come from a reading of the code. The fixture test of D11 and the
  rehearsal (§5.2) are their first runs.
- A listing that changed is recorded for the whole listing, and its record names no match. So `computed` can give "no
  reason found" for a match whose only change is in a listing, and the owner then judges that match by hand. It is not
  known how often the live lake has this case.

Verified since revision 1: the pull request list and the alert list after the weekly run of 2026-12-25 (R1, R2); the
ids that the audits report (27 for filelock, 1 for pillow, 1 for mlflow-skinny; the run log is in
`D:\Temp\claude-skunk\scratch\dep2\ids\`); the sha256 of the production requirements (D8); the uv version that writes
lock revision 5 (R6); that `compute_xg_shot_scores` runs in the `analytics` environment (`main.tf:838-858`); that no
test holds a size budget for `v2/AGENTS.md`; that no test pins the v2 version number; that the key of the Mac lake
reaches a command through the credentials file (R7); that `lakehouse config set` writes a match filter
(`config/model.py`, `MatchClause`); the stub target 1.45.5 (R6); and the age of each skip-key library (R7).

## 9. Review dispositions

### Round 1 (2026-12-25)

Both reviewers asked for changes. Reviewer A had 1 blocking finding, 8 "should fix" and 8 "consider". Reviewer B had 0
blocking, 6 "should fix" and 8 "consider". Both number their findings DEP2-SPEC-NN; the letter here names the
reviewer. No finding of one reviewer contradicts a finding of the other. Each finding is accepted.

Reviewer A:

- A-01 (blocking; the rehearsal cannot run on a copy of the Mac lake, and a way around the checks can write into the
  live lake): accepted. The copy is gone. §5.2 builds a rehearsal lake with the product's commands in its own folder;
  it states the paths, the key and the check of the live lake. §5.3 adds read-only proofs on the live lake. §5.4 says
  what stays unproven. R7 holds the facts.
- A-02 (the gate for the Mac writes cites a rule that does not cover this cycle): accepted. §6 has one gate of its own
  for the Mac writes of the verification, and it names what they read and store.
- A-03 (D8 can hide a new finding in the held Space): accepted. D8 lists each reported package, version and advisory
  id, uncut, with a test, and it gives the number of vulnerabilities that the ignore list suppressed. P9 gives the
  owner the choice about new findings.
- A-04 (the rapidfuzz major gets a hold without the owner and without a notice; the skip-key hold has no notice):
  accepted. P5 and P6, each with a recommendation. D3 gives the cap an automated weekly re-test, and D2 item 8 gives
  the skip-key hold a weekly table and a bound.
- A-05 (the Databricks proof does not run `mlflow.pyfunc.load_model`): accepted. P11; D5 is written for four tasks and
  a load probe, because both loaders run only with new work (R7).
- A-06 (the plotly XSS fix is a fact for the owner): accepted. P7.
- A-07 (Dependabot runs minutes after the merge): accepted. §1, R7, D9 steps 3 and 8, and a line in §6.
- A-08 (no comparison of the name matching on real names; weak pass rules): accepted. D11 and §5.3 compare on every
  real name of the live lake. §5.2 compares content, stored keys and the review queue, not row counts; it says that a
  new lake has no links and no moved pointers (R7). D9 step 7 is worded for matches that have no reason in the records
  of the run.
- A-09 (Guard 1 can pass while security updates are stopped): accepted. D2 item 3 and the planted cases of §5.1.
- A-10 (nothing carries the check of authlib 1.10 to its pull request): accepted. T7 and D10. D4 keeps authlib out of
  the weekly group, so that T7 holds back one pull request (P2).
- A-11 (the 90 days are the author's number): accepted. P8.
- A-12 (#650 already moved the opentelemetry pair): accepted. R7, P10, §8.
- A-13 (`ab75df65` is not lock-only): accepted. D5.
- A-14 (17 pin lines move): accepted. D3.
- A-15 (no test of a rollback to dbt-duckdb 1.11.1): accepted. §5.2 step 7. A unit test cannot hold it, because the CI
  of one lock installs one version (T3).
- A-16 (the pytest plugin of huggingface-hub and the secret seal): accepted. §5.1.
- A-17 (no test guards the values of D4 and D7): accepted. D4 and D7.
- "Could not verify": GHSA-7wgf-r6fq-5h3c is a repository advisory of `authlib/authlib`, and the global database does
  not hold it yet (R7). The Mac and its encryption: §5.2 (the key) and the gate of §6. The probe on an encrypted
  catalog: §5.2 is its first run (§8). The rule for the tier folder: §6. The runs that the reviewer did not repeat,
  and the first grouped job: §8 and D9 step 3. The uv version that writes revision 5: R6.

Reviewer B:

- B-01 (the rehearsal compares row counts, and the key hashes row content; the resolver is not run; D9 step 7 finds a
  re-key too late): accepted. §5.2 compares `read_content_hash`, the stored keys, the relation content and the review
  queue before and after, for each match of the rehearsal lake. That covers the method, not the real matches. On the
  live lake the code part, the library part and the name matching on every real name are proven before the deploy
  (§5.3); the input content of the private matches is judged at the first nightly (§5.4). §1 says so. D9 step 7 says
  which records give a compute its reason.
- B-02 (Guard 1 passes while the hold blocks security updates): accepted. D2 item 3; §5.1 lists the cases that must
  fail.
- B-03 (the merge starts Lakebase Maintenance): accepted. R7, D5, D9 step 2, §6.
- B-04 (the HELD block lists package names only): accepted. D8, with the baseline and the mark for new findings. The
  block holds each finding that the audit reports for the target; the shared ignore list suppresses the others, and
  the block gives their number. Whether a new finding fails the job is P9.
- B-05 (two holds have no automated notice): accepted. P5 with the weekly re-test of the cap (D3); P6 with the weekly
  table and the bound (D2 item 8).
- B-06 (the rehearsal copies the live lake under a rule that the spec does not cite): accepted. No copy is made any
  more. §6 has the gate, and §5.2 states the restricted root, the key and the removal.
- B-07 (pyyaml has no verdict in `queue.json`): accepted. R8.
- B-08 (§1 and D9 step 8 omit major updates and Actions pull requests): accepted. §1, D9 steps 3 and 8.
- B-09 (open majors can block the group at the limit of 5): accepted. D4 sets the limit to 10 and says why; the number
  is the owner's (P13). §7 records that nothing automated reports an old open pull request.
- B-10 (the triage has 127 claims): accepted. §3; a parser counted them.
- B-11 (pyarrow-stubs is a major too): accepted. R5.
- B-12 (T1 lacks the direction from new to old): accepted. §5.2 step 7; T1 says why a unit test cannot hold it.
- B-13 (the exact-pin exception and the 90 days belong in §6.1): accepted. P10 and P8.
- B-14 (T1 to T6 need file names, and T2 its thresholds): accepted. D3.
- The note on P2: accepted. P2 says that v2 CI turns red when the audit feed carries the advisory.

Additions of this revision that no finding asked for; each comes from the read-only groundwork of the plan: T1 covers
both stored forms; T3 (b) and (c) name the conditions that make them real tests; T4 uses a token without `azp`; T6
names the real error; P4 (a) says where the timeout is asserted, and P4 (b) covers `import_module`; the probe of the
27 entries needs a clean tree (§5.1); the sha256 of D8 is defined on bytes; D10 lists the second `v2/AGENTS.md` rule
and v2 ADR-001:178.

### The author's check of revision 2 (2026-12-25, before round 2)

Before the request for round 2, a workflow of six read-only checkers tested the new claims of this revision against
the repository (`precheck.json` in the scratch folder). No reviewer saw the text before these corrections. Of 163
claims, 116 were confirmed, 35 were partly right, 8 were wrong and 4 could not be verified. The checkers also named 60
design risks, 3 of them blocking. Each wrong or partly right claim is corrected, and each risk has an answer in the
text. The changes that matter most:

- The rehearsal could not pass as written: a reparse writes new audit values, and the SPADL key hashes them. §5.2 now
  records each state before a reparse and judges the reparse on its own (step 5). It also sets three more variables,
  checks the encryption in `CURRENT`, uses a profile with a raw archive, and switches Wyscout off.
- A new lake makes no link and moves no pointer, so those comparisons of §5.2 were empty. The text says so, and §5.3
  is the proof on real names.
- The name-matching proof stored real names and birth dates of private matches in a plain file. D11 has no dump any
  more: each environment reads the lake itself and writes ids and numbers only.
- The proof on Databricks could be green with no model load: VAEP loads in its preflight task, and VAEP and DEFCON
  load only with new work. D5 and P11 are rewritten.
- The bound of 180 days was red on its first run, because taipy blocks pandas 3. A recorded cap now excludes such a
  release, and the weekly probe tests the cap (D2 item 8, D3, P6).
- T7 would have held back each weekly group. D4 keeps authlib out of the group (P2).
- P7 rested on a wrong fact: a compile keeps the plotly pin. P7 is rewritten.
- types-boto3 goes to 1.45.5, which the two separate pins allow (R6).
- Guard 1 compares names as Dependabot does, covers the four transitive libraries, and counts each Python entry for
  `/v2`. The cap probe fails on a pin that it cannot replace and on an absent record file.
- The policy tests of D7 moved to v2, because no other workflow runs for a change of the policy file.
- The rule of D9 step 7 names the backlog and a change of visibility as reasons for a compute.
- The ledger text of D3 named the wrong exit code; P4 (b) has six packages, not five; P10 stated a requirement that
  does not exist; §5.1 needs a commit in a throwaway repository, which §6 now lists.
- P12 and P13 give the owner two calls that the author had made: the proof tool as a file of the repository, and the
  limit of 10.

### Round 2 (2026-12-25)

Both reviewers approved revision 2 (sha256 `4d82dc3a...`). Each found every finding of its round 1 resolved, with no
blocking finding and no "should fix" finding. They gave five notes of the class "consider". Each is accepted, and
revision 3 answers each in the text. Revision 3 changes nothing else. The two reviewers do not disagree.

- A-18 and B-15 (the listing of "the user's cache folder" has no path and is too wide; `uv sync` writes outside
  `dep2`): accepted. §5.2 lists the lakehouse cache folder of the live install only (step 1). Each command sets
  `UV_CACHE_DIR` and `UV_PYTHON_INSTALL_DIR` under `dep2`, and the sentence about writes names uv (R7).
- A-19 and B-16 (b) (a failed probe step skips the table step): accepted. D2 item 8: each of the two steps runs
  whatever the result of the other, and a test of the workflow file asserts it (§5.1).
- B-16 (a) (the script does not read the release list of a capped package outside the ten, so a mistyped cap of
  rapidfuzz stays `BLOCKED`): accepted. D2 item 8 reads each package of the caps file.
- A-20 (the source of the number of suppressed ids): accepted. D8 names the summary sentence of pip-audit on stderr,
  says that it counts vulnerabilities, and says what the block prints without it.
- B, a correction of its own round-1 finding 02: `ignore_condition.rb` does not stop security updates for an item with
  no `versions` and no `update-types`. R7 says so, and Guard 1 still refuses that item. No change.
- Three sentences of the same paragraphs are more exact now, with no change of the design: §5.2 counts four reads of
  the live install, not three (the task definitions are the fourth); step 1 says that `CURRENT` is the one file whose
  content is read; §8 lists one more unknown (a write of the live web service under a listed folder).
- B agrees with each recommendation of P1 to P13. A leaves each to the owner.

### Round 3 (2026-12-25)

Both reviewers approved revision 3 (sha256 `3976d287...`) with no new finding. Each made its own diff of revision 2
and revision 3, and each found only the changes that the request named.

### The groundwork for the plan (2026-12-25, after round 3)

Before the plan, eight read-only readers compared each design item with the tree and listed 79 open points
(`planfacts.json` in the scratch folder). The author checked each point that asks for a change of this text against
the tree. Most points are details for the plan. The points below are defects of revision 3 that both review rounds and
the author's check had missed. Revision 4 corrects them. No reviewer saw revision 4 before round 4.

- D11 said that `diff` refuses two files of different published versions. Each run publishes a version, so the state
  comparisons of §5.2 could not run. The rule now holds for `candidates` files only.
- The state record held no bronze rows, and steps 5 and 7 of §5.2 compare them. `state` now records them without the
  two audit columns, and the row count and the data files of each relation for the check of step 2.
- No command gave "the checks of a run". D11 has the subcommand `run-check`, and R7 names the records that it reads.
- §6 said that the tier folder is removed after the tier run. That folder holds 19 GB of earlier cycles and two files
  of the last nightly (R7). The cycle now uses and removes a folder of its own under it.
- `lakehouse init` needs the option `--lake` (§5.2). §5.3 now names the variables of a command that opens the live
  lake. The team clusters come from the stored team links, and the hand decisions are not a table (D11).
- The cap of pandas comes from taipy-gui; the v2 lock holds no taipy-core (R7, D3).
- The probe of today gives `COLLATERAL` when a package leaves the lock. For a cap that is `UNKNOWN` now (D3).
- T3 (b): a view model can fail only when dbt creates the view, and a dimension model must pass its contract check
  first. T5: the lease tests need the real ledger class. The read of a lake object from a bucket was checked in 2.4.0
  and in 2.8.0 of the hub library, and it needs no change (D3).
- import-linter: "each search direction" had no meaning for the v2 contracts, which all use one direction. The plan
  plants one import for each forbidden contract, and R8 gives the new option names.
- D8: the two forms of the summary sentence, the day on which the hold ends, a held target with no finding, and the
  `--strict` option. P8 names the first red run.
- D2 item 8: the order of post releases, a yanked locked version, and a table of the caps.
- D10: the amendment of ADR-017 extends item 4; the rule for a text with a hub version; both places in `TODO.md`. §2,
  §5.1 and §8 named a static gate of `v2/AGENTS.md` and Docker builds in CI; neither exists.
- The Mac Mini was read with no write (R7), so §8 lists fewer unknowns.

### Round 4 (2026-12-25)

Both reviewers asked for changes of the text of revision 4 (sha256 `e3cd5d00...`), and for no change of the design.
They do not disagree. Revision 5 answers each finding.

- A, DEP2-SPEC-21 (blocking). D3 required that each ignored-import expression matches at least one import. Six of the
  13 match none, and the contracts allow that, so the step could not pass. The sentence was in each revision since the
  first. The new rule compares the number of ignored imports of each contract before and after the bump (D3, R8).
- A, DEP2-SPEC-22, and B, DEP2-SPEC-18. v2 has four forbidden contracts, not three. The fourth has two source modules
  and its own branch of the new search. R8 describes all four, and D3 and §5.1 plant an import for each.
- A, DEP2-SPEC-23. D8 and its test name the singular form of the summary sentence.
- B, DEP2-SPEC-17. (a) A compute step stores its skip key in `_source_hash`, and a reparse changes the key, so step 5
  of §5.2 could not pass. `state` has a part for the output rows that leaves that column out, and steps 5 and 7 name
  the parts that they compare. (b) The number of data files depends on the writer. It is information for step 2, and
  `diff` does not compare it.
- The author's own additions. The planted run has no `--verbose` option, because the verbose mode of 2.18 skips the
  new search (R8). The reparse of step 7 records a state 6, which its comparison needs. R7 names the live release as
  the tree of `main`; reviewer A found that.

### Round 5 (2026-12-25)

Both reviewers approved revision 5 (sha256 `64cfcd4b...`). Each confirmed that it resolves the findings of round 4,
and neither had a new finding.

### The plan draft (2026-12-25, after round 5)

The author drafted the plan in a scratch folder. The draft compared each requirement with the tree again and found
these points. Revision 6 answers each. No owner decision and no pin changes.

- §1 said that Terraform gets security updates only. Dependabot has no security updates for Terraform (R7). §1 and D7
  now say that the Terraform entry gives no update after D7, and §7 names the signal that is then absent. The text of
  O5 does not change: it switches off the version updates.
- D2 item 8 and P6 named 2027-05-08 for the first red run. That day is a Saturday, the step fails for more than 180
  days, and the scheduled review runs on Mondays. The first red scheduled run is that of Monday 2027-05-10.
- D3 called a disagreement of the three systems on the lock of `main` a finding before any bump, and no step ran T1
  and T2 on Linux or macOS before the bump. §5.1 has that run now, and §6 asks the one Mac gate before it.
- T2 could have pinned a defect of today's code: `_position_group` gives a position text with "midfield" the group
  Defender. T2 uses no such text, and §7 records the defect for the owner.
- D8 counted the expiry from the day of the record, which can be later than 2026-12-25. The expiry is the fixed date
  of P8. The baseline is read on Linux.
- D9 step 7 defined the backlog by the newest outcome only. A match that a run did not reach has no visit record (R7),
  so the first nightly would have reported it as a finding. The backlog has four kinds now, and the report lists apart
  each match that passes only by a kind that this revision adds.
- D9 step 7 needs two reads that no command gave. D11 has the subcommands `backlog` and `computed`, and §5.2 runs both
  on the rehearsal lake first.
- D11: `static-part` had no output file, although §5.1 and §5.3 compare two. It has `--out` now, and it records the
  `SILLY_KICKS_*` variables that §5.3 compares. Each output file names the `TZ` value.
- D9 step 1 and §6 had no rule for a red check after the commit. The fix is folded into the one commit, with a yes for
  the amend and a yes for the forced push.
- D10 adds line 92 of `SECURITY.md`, which D7 would make false.
- The Linux runs of §5.1 and D8 use the WSL distribution of the AI-PC, with their folders on drive D (§8).

### Round 6 (2026-12-25)

Reviewer A approved revision 6 (sha256 `c2156f45...`) with two points to consider. Reviewer B asked for one change and
gave one point to consider. They do not disagree: the first point of A is the second point of B. Revision 7 answers
each.

- B, DEP2-SPEC-19. Kind 2 of the backlog compared with the newest run that visited any match. A run that visits no
  match can still commit new source data or a moved pointer, and the rule then looked at an older run. Kind 2 now
  counts each later run. The gate of the deploy names the size of each kind, and the fixture lake has the case (D9
  step 7, D11, §6).
- A, DEP2-SPEC-24, and B, DEP2-SPEC-20. The pass rule of the two reads in §5.2 had no place for an `empty` visit,
  which each run repeats. The rule names that visit now.
- A, DEP2-SPEC-25. A SPADL card visits the match key of the provider, and a tracking card visits the canonical match
  key. D11 names the join of the two, and the fixture lake holds one linked match.

### Round 7 (2026-12-25)

Reviewers A and B approved revision 7 (sha256 `6011bc8f...`). Each gave the same point to consider. The last pass of
the plan draft found five more points in the same rule. Revision 8 answers the six. They change D9 step 7, D11, §6
and §8 only.

- A and B, DEP2-SPEC-26. A run that failed before its history row is not in `ops_runs` until the next run records it,
  and a killed run leaves no record of its failure. Each can have published source data. `backlog` now refuses while a
  failure record waits, and the step stops when the newest run has no end (D9 step 7, "The newest run"; D11; §6).
- The plan draft: a skipped run. A run that did not get the lease has a row in `ops_runs` with the status `skipped`.
  Under revision 7 it counted as a later run. In one order of events its row is later than the start of the run that
  records it (D9 step 7), and each pair that this run visits then went into kind 2. It changed no table, so it does
  not count now.
- The plan draft: a killed run with visit records. It has no row in `ops_runs`, and it did start later. It counts as a
  later run now.
- The plan draft: pairs that no run can clear. A match that got a new canonical key leaves its old pairs in kind 2.
  `backlog` and the gate now name their number, so that the owner can judge the choice to wait.
- The plan draft: the records of a SPADL card. D11 said that each reason joins the two match keys. A SPADL card reads
  one provider record, so the join is for a tracking card only. The sentence on the fixtures now names the fixtures
  and not the one fixture lake, and it adds the skipped run.
- The plan draft: a changed listing. The tool cannot tie it to one match. §8 names the case.

### Round 8 (2026-12-25)

Reviewers A and B approved revision 8 (sha256 `fd479ae8...`). Each gave one point to consider, and the two points
differ. Each reviewer gave its point the number 27. Revision 9 answers both. They change D9 step 7, D11 and the text
of "Round 7" only.

- A, DEP2-SPEC-27. The rule for a skipped run is right, and its stated effect was too general. The row of a skipped
  run comes from the next run that reads the skip records. So it is later than the start of a run only when the
  refusal falls between that start and that read. D9 step 7 and "Round 7" now name that order of events. A also gave
  the exact lines of the SPADL pointer read, and D11 cites them now.
- B, DEP2-SPEC-27. The IDSSE SPADL step also reads `fct_match_params` by the canonical match key. So a change of
  another record of a linked IDSSE match can change the key of that card, and revision 8 gave it no reason. D11 now
  gives that card the records of its canonical match.

### The owner's approval (2026-12-25)

Reviewers A and B approved revision 9 (sha256 `87960253...`) in round 9, with no new finding. The owner then approved
revision 9, with the recommendation for each of P1 to P13. The header of this spec holds the question and the answer.
Revision 10 records the approval. It changes the status, the header paragraph for P1 to P13, and the title and the
first paragraph of §6.1, and it adds this section. It changes no decision, no pin and no step.

- The approval covers the spec only. Each other gate of §6 stays open, and each needs its own yes.
- Two points of §7 were reported to the owner before the approval, each with the statement that the spec leaves it as
  it is: O5 after the fact that Dependabot has no security updates for Terraform, and the position group of a
  midfielder. The owner's answer changed neither.

### The stop of the live HF tiers (2026-12-27)

The implementation was complete, and reviewers A and B had approved the tree `931f8936...` in round 4 of the
implementation review. The first run of the live HF tiers on the test image of that tree then ran no test: both jobs
ended with `Interrupted: 5 errors during collection` (D12 has the cause). Each other proof of §5.1, §5.2 and §5.3 had
passed on that tree, with one exception: the v1 audits of §5.1 ran on the earlier tree `ae8abb71...`, and they read
no file that changed after it. The author got the same five errors on the AI-PC in a copy of the uploaded stage, with
the same file name.

- The owner chose O7: the fix is part of this cycle. Revision 11 adds O7 and D12, the counts and the guard bullet of
  §5.1, and the gate text of §6. It changes no pin and no other decision.
- The fix changes the `v2` tree. So each proof of §5.1, §5.2 and §5.3 that names the tree runs again on the new tree,
  and reviewers A and B review the amendment and the fix.
- Not in this cycle: another change of the job image, and a change of the tier command.

### The amendment review (2026-12-27)

Reviewers A and B approved revision 11 (round 10), with no blocking finding. Each built the guard and the fix in a
scratch copy: the guard failed before the fix with the five errors and passed after it, and the five test files gave
the same counts before and after.

- B had no finding on the spec.
- A, DEP2-SPEC-28 (should fix): the guard read the stage paths only, and the image holds what the `COPY` lines of the
  job Dockerfile take from the stage. A removed `COPY scripts ./scripts` in a scratch copy: the guard and the deploy
  tests stayed green, and the content of that image gave the five errors again. The stage also holds `README.md` and
  `Dockerfile` at its top, and the image holds neither. Answer: the guard now makes the work folder of the image with
  both lists (D12, "The guard"), and the plan watches it fail on that planted case. The limit that stays is in "What
  the guard does not prove". The author took the first of A's two conditions; the second (to accept the limit) would
  need the owner.
- A, not a finding: the sentence "Each other proof ... had passed on that tree" was not exact. It now names the
  exception.

### The first Dependabot jobs after the merge (2026-12-28)

D9 steps 3 to 5. The merge `f649010f` started ten Dependabot jobs, and each ended green.

- Dependabot closed eight of the thirteen old pull requests by itself (#701, #684, #682, #677, #681, #679, #680 and
  #683). The author closed the other five on the owner's yes, each with the comment of its group (#687, #686, #685,
  #700 and #692).
- The wait counts 7 times 24 hours from the upload of a release. boto3 1.45.6, types-boto3 1.45.6 and authlib 1.10.0
  were inside it at the time of the jobs. No job opened a pull request for a held library.
- One difference from the expectation of D4. The update of pyarrow-stubs from 26.0.1.20261216 to 26.0.1.20261221
  came as a single pull request (#703), and not in the group `v2-minor-patch`. The job log says
  `Nothing to update for Dependency Group: 'v2-minor-patch'` in the group phase, and then
  `Submitting pyarrow-stubs pull request for creation`. The cause is inferred and not verified: a change in the
  fourth part of a version alone is no `minor` and no `patch` update for the `update-types` of the group. The owner's
  answer (the label is verbatim): "Accept single PRs (Recommended)". The policy does not change. Such an update
  comes as a single pull request, and it counts toward the limit of 10.
- The 28 alerts are dismissed, each with the comment of its entry. Alert 205 is `fixed`, and no alert is open (D9
  step 4). The run of the weekly review on `main` was green in its three jobs (D9 step 5).

### The stop of the backlog read (2026-12-28)

D9 step 7. The newest run had an end, and no failure record waited. Then `backlog` failed on the live lake with the
error of D13, and it wrote no file. The task stopped there, and the author made no fix. A read-only probe gave the
evidence of D13.

- The owner chose O8. The author ran the tool one time through a scratch wrapper in `dep2` that puts
  `ResourceCaps(threads=4)` in place of `_CAPS`. The result: 0 of 771 pairs are in the backlog. The deploy gate of D9
  step 7 named those numbers, and the owner approved the deploy of `f649010f`. The deploy ran on 2026-12-28 at
  15:52Z, after v2 CI of `main` ended green. The Mac Mini runs release `89780a94` (0.4.2), `doctor` passes each
  check, and no task or service definition is stale.
- Revision 16 records the owner's approval of revision 15 and the answers to P14 and P15, of 2026-12-28 (the
  header block of that day, and §6.1). The owner also decided that pull request #703 stays open until the
  second commit is merged. Revision 16 changes no decision, no pin and no step.
- Revision 15, after round 13 (A: `APPROVE`, B: `APPROVE`, no finding in the spec). It makes one sentence exact in
  D13 and in §6: the removal of `dep2` waits for both reads after a deploy of 0.4.3, the install and its next
  nightly (plan round 8, A DEP2-PLAN-16).
- Revision 14 answers review round 12 (A: `APPROVE`, B: `APPROVE`). A DEP2-SPEC-29 and B DEP2-SPEC-29: the command
  tests run with a saved config of 3 threads and 2GB. A DEP2-SPEC-30: D13 says what the live comparison shows, and
  a reader records counts that depend on the discovery result. A DEP2-SPEC-31: §5.6 names the guard of the job
  image. B DEP2-SPEC-30: §6.1 says that P14 and P15 are open. From the plan round: the second commit starts v2 CI
  alone, and the deploy of 0.4.3 waits for the judged first nightly of 0.4.2 (§6, P15). D13 also names the limit
  of a saved memory limit above 3GB.
- Revision 13 adds O8, D13, §5.6, P14, P15, one gate bullet of §6 and two items of §7. It changes no pin and no
  other decision.
- A fault of the author's process. D11 gave `backlog` to the runbook for the live lake, and no step of §5.3 ran it
  there before the merge. The repository asks for a check at the size of production (`AGENTS.md`, "Benchmark with
  production-scale data"). D13 has that proof for the fix.
- Not in this cycle: a change of the discovery query of the product (§7).

### The proof on Databricks (2026-12-28)

- The owner's decision O9, word for word: "databricks auth is not happening, I am remote, and there is no need to
  waste compute resources on it either way".
- Before it: the sign-in of the session to Databricks was not valid (the refresh token), and only the owner can
  sign in. The session asked the owner for it on 2026-12-28. No read of the job and no run happened.
- What the cycle did on Databricks: the Terraform Apply of `f649010f` put `mlflow-skinny==3.18.2` into the
  `analytics` environment of the job, and Python CI deployed the wheel 0.5.125 again. Both runs ended green.
- What stays unproven: §5.4. The dev schedule is paused, so no run uses the pin until a person starts one.
- This is the owner's change of scope. D5, D9 step 6, P11 and the gate list of §6 keep their text as the record
  of the design, each with a line on O9. Revision 17 changes no pin and no other decision.
- The review of this record (round 2 of the implementation review of D13; A: `APPROVE`, B: `APPROVE`, no code
  finding). A DEP2-SPEC-32 and B DEP2-IMPL-05: the record called the first run of one of the four tasks "the
  first proof". That was false for a model load: the xG loader and the DEFCON loader go on without the model,
  and the task stays green. Revision 18 says in §5.4 what a run proves, which failed load stays green, and which
  log line shows a real load; D5, §7 and `TODO.md` agree with it. The install is not a matter of the four tasks
  alone: 25 tasks use the environment (A). A DEP2-SPEC-33 and B DEP2-IMPL-06: D5 marks "no run has used it" as
  inferred. A DEP2-PLAN-17 and B DEP2-IMPL-06: the plan's paragraph "Architecture", §5.5 and §8 name O9.
