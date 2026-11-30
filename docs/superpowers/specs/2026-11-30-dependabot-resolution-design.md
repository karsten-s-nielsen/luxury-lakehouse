# Dependabot resolution, 2026-11-30 — design

**Status:** revision 4.4. It adds the owner's decision O8, taken after the implementation review of Phase A (reviews
`...-impl-{A,B}.md`: A-13, A-C21, B11): D3, D4, D5, D10, §5 and §6 change; both reviewers confirm it in the
implementation re-review. Revision 4.3 was APPROVED by the owner on 2026-11-30 together with the plan's revision 3
(question dialog, verbatim: "Approve, start Phase A (Recommended)"). Revision 4.1 was APPROVED by the owner on 2026-11-30 (question dialog, verbatim: "Approve
amendment (Recommended)"; that approval confirms the probe-scope reading of D10 (b)). Revision 4.2 adds the owner's
decision O7 (ADR-020, D1) and names the env tasks of D4 (plan review A-8); both reviewers confirmed it in plan review
round 2. Revision 4.3 makes the owner-gated run of one task of each env the path of D4, because Terraform pauses the
dev schedule (plan review round 2: A-12, B10); both reviewers confirm it in plan review round 3. It is an amendment
after approval. The
owner approved revision 3.2 on 2026-11-30 (question
dialog, verbatim: "Approve spec (Recommended)"). Planning then found three facts (R6 to R8), and the owner decided O3
to O6 on them; revision 4 holds those decisions (new: R6 to R8, D11, D12; changed: §1, §2, D1, D2, D4, D5, D10, §5
to §8). Both reviewers approved revision 4 in round 5 (A: APPROVE; B: APPROVE WITH CHANGES); revision 4.1 applies
their round-5 notes (§9), which both reviewers confirm in the plan review. It answers every finding of rounds 1 to 5
(reports in `D:\Development\_reviews\`: `2026-11-30-dependabot-resolution-spec-{A,B}.md` and
`...-spec-r{2,3,4,5}-{A,B}.md`; the tables in §9). Branch `chore/dependabot-resolution` (from `main` at
`6e6862b5`).

**The owner's request (verbatim):** "I want to resolve any outstanding dependabot PRs properly next".

**The owner's decisions (2026-11-30, by the question dialog, verbatim):**

- the process: "Spec + plan + A/B first (Recommended)";
- PR #648 (huggingface-hub 1.28 to 2.4 in v1): "Include, with full v1 checks (Recommended)";
- O1, the root alerts: "Triage all in this cycle (Recommended)";
- O2, the 15 v2 alerts: "Dismiss + weekly v2 re-test (Recommended)". The text of that option: dismiss the 15 v2
  alerts with their entry reasons, and extend the weekly CVE review so it also re-tests the v2 entries' blockers
  against `v2/uv.lock` (the ADR-075 rule: re-check by execution where possible).
- O3, the advisories that the weekly audit reports in the `taipy-app` resolution (R6): "Add ADR-075 entries
  (Recommended)". The text of that option: amend the spec; an advisory that any of the repo's audits reports gets an
  entry with the six fields and a blocker proven by the weekly probe (production scope), and the alert is dismissed
  citing it.
- O4, the deployed v1 Spaces (R6): "Redeploy both in this cycle (Recommended)". The text of that option: after the
  cycle PR merges, redeploy staging and verify it, then production, each deploy with the owner's yes.
- O5, the dbt-core hold (R7): "Keep hold, update its note (Recommended)". The text of that option: no security need,
  and v1 retires around 2026-12; record in the hold's comment that the condition is met and why the hold stays.
- O6, the lockstep of `.github/dependabot.yml` for the new pymongo and dnspython entries: "Add both ignores
  (Recommended)". The text of that option: add `ignore` entries for pymongo and dnspython to the root block, each with
  its cap as the comment.
- O7, a v2 decision record for the weekly re-test (plan review A-C14): "Include ADR-020 (Recommended)". The text of
  that option: v2 records each security gate as an ADR; one short Nygard-format file in `v2/docs/adrs/`.
- O8, dbt-databricks 1.13.1 (implementation review A-13, A-C21, B11): "Take 1.13.1 and fix them (Recommended)". The
  text of that option: bump dbt-databricks to 1.13.1 with its ADR-046 lockstep, floor virtualenv and oauthlib at their
  fixed versions (CVE comments), retire the 13 virtualenv and 2 oauthlib entries and their 2 Dependabot ignores, then
  re-run the gate and both reviews. The facts behind it: virtualenv 21.14.9 and later need `packaging>=26.3`;
  dbt-databricks 1.13.0 caps `packaging<26.0` and `databricks-sql-connector<4.4.1`; 1.13.1 caps `packaging<27.0` and
  `databricks-sql-connector<4.9.1`. So the real blocker of the virtualenv and oauthlib fixes was dbt-databricks 1.13.0,
  not Python 3.11.

## 1. Goal

Resolve every open Dependabot pull request and every open Dependabot alert the proper way of this repository,
so that:

- no Dependabot PR stays open without a decision of the owner;
- each dependency change keeps its locksteps (ADR-046 exact pins, the CI dbt pins, the pre-commit `ruff` rev, the
  v2 exact pins);
- the CI of v1 and of v2 on `main` is green after the merges;
- each open alert has one recorded resolution: a fix, a justified ignore entry (ADR-075), or a dismissal that cites
  its reason or its evidence;
- each ignore entry, of v1 and of v2, is re-tested weekly by execution;
- the weekly CVE review (`cve-blocker-review.yml`) is green: each finding of `scripts/audit_resolutions.py`, in each
  resolution of `uv.lock` and in each deployed v1 Space, has an entry or is fixed;
- the two deployed v1 Spaces run requirements that were compiled and audited in this cycle.

## 2. Governing documents

- ADR-046 (`docs/superpowers/adrs/`): the serverless environments pin exact versions, and the deployed copy is
  verified (ADR-046 line 170: "verify the *deployed* copy, not the source"). `scripts/sync_tf_env_pins.py` writes
  the pins of `uv.lock` into `terraform/modules/workflows/main.tf`, the CI dbt pins and the pre-commit `ruff` rev.
  `src/tests/test_terraform_env_dep_parity.py`, `src/tests/test_ci_dbt_pin_parity.py` and
  `src/tests/test_precommit_ruff_pin_parity.py` hold them equal.
- ADR-075 and `.pip-audit-ignores.yml` (v1). Each entry has the six fields of `REQUIRED_FIELDS`
  (`scripts/pip_audit_ignores.py:29`: `id`, `package`, `fix_in`, `blocked_by`, `justification`, `review_trigger`);
  the expiry of ADR-075 is the `review_trigger`. The file adds an entry only for an advisory that an audit of the
  repo reports (its lines 63 to 72). Since the ADR-075 amendment of 2026-08-11 those audits are the per-PR CI audit
  and the weekly `audit_resolutions.py` (below). `src/tests/test_pip_audit_ignores.py` checks the schema on each PR.
- The weekly audit of resolutions (the ADR-075 amendment, "Audit RESOLUTIONS, not the environment that happens to be
  installed"): the job `audit-resolutions` of `cve-blocker-review.yml` runs `scripts/audit_resolutions.py`. It
  audits each resolution of `uv.lock` (`base`, `taipy-app`, `dbt`, `sdk`) and the `requirements.txt` of each
  deployed v1 Space (`space-production`, `space-staging`), with the flags of `.pip-audit-ignores.yml`. An unignored
  advisory gives `FINDINGS`, and the job fails.
- ADR-076 and `scripts/manage_space.py`: the v1 Space deploy compiles `hf_taipy_app/requirements.txt` (gitignored)
  from `pyproject.toml`, not from `uv.lock` (`_compile_requirements`: `uv pip compile pyproject.toml --extra
  taipy-app --python-version 3.10 --python-platform linux`). `uv pip compile -o` reads an existing output file as
  preferences, so its old pins carry over wherever they still resolve.
  Production refuses to deploy without `--no-compile --expect-sha256 <digest>` (`_prepare_requirements`), so both
  Spaces can get the same file.
- The weekly probe of v1: the job `check-blockers` of `.github/workflows/cve-blocker-review.yml` runs
  `scripts/check_cve_blockers.py` (tests: `src/tests/test_check_cve_blockers.py`) each Monday. It floors each
  entry's package at `fix_in`, resolves with `uv lock`, and gives one of four outcomes (`classify`, lines 323 to
  345). `BLOCKED` (uv reports no solution) and `COLLATERAL` (it resolves only by changing other packages, or by
  dropping the target) keep the entry. `MOVED` (it resolves with no other change) and `UNKNOWN` (any other failure)
  fail the job. An entry with `fix_in = "NONE"` (`NO_FIX`, line 151: no patched release exists) is not probed, and
  `src/tests/test_pip_audit_ignores.py` pins the probed ids and the unfixable ids as two explicit sets.
- `v2/pip-audit-ignores.toml` (v2): each entry has the same six fields (`v2/scripts/pip_audit.py:21`); a duplicate
  id fails (`v2/scripts/pip_audit.py:60`); a reported advisory with no entry fails, and so does a stale entry. One
  entry has no patched release: `PYSEC-2026-4304` (line 77, `fix_in = "none listed"`). No job re-tests a v2 blocker
  on a schedule: O2 closes that gap.
- `.github/dependabot.yml`: the `uv` ecosystem, the dev-tooling groups, the env-pin excludes
  (`test_dependabot_only_dev_deps_grouped`), the 20 `ignore` entries of `/` (the dbt-core and numpy-major holds
  among them), and its rule "KEEP THE TWO IN LOCKSTEP" (line 86) with the pip-audit ignores.
- `AGENTS.md` (the seven local checks; the wheel bump with `scripts/bump_wheel.py`) and `v2/AGENTS.md` (Python 3.12
  exact pins; each v2 cycle commit raises the v2 `version`).

## 3. Inventory (2026-11-30, `main` at `6e6862b5`)

| PR | Area | Change | Files | CI | Blocker |
|---|---|---|---|---|---|
| #668 | v2 | boto3 1.43.120 to 1.44.7 | `v2/pyproject.toml`, `v2/uv.lock` | green | review required; stale after #669 (R3) |
| #667 | v2 | pydantic 2.14.1 to 2.14.4 | same | green | same |
| #666 | v2 | huggingface-hub 2.3.0 to 2.4.0 | same | green | same |
| #663 | v2 | dev-tooling group: import-linter 2.17, ruff 0.17.5, types-boto3[s3] 1.44.5 | same | green | same |
| #652 | v2 | types-requests 2.33.0.20261030 | same | green | same |
| #661 | v1 | dev-tooling group (7): psycopg2-binary 2.9.13, ruff 0.17.6, pyright 1.1.414, pytest 9.2.0, pytest-benchmark 5.3.1, sqlfluff 4.5.0, pip 26.3 | `pyproject.toml` (the exact pin `psycopg2-binary==2.9.12`, lines 112 and 137), `uv.lock` | red | R5 |
| #656 | v1 | anyio 4.14.2 to 4.16.0 | `uv.lock` | red | R1 |
| #655 | v1 | sqlparse 0.6.0 to 0.6.1 | `uv.lock` | red | R1 |
| #651 | v1 | dbt-databricks 1.12.5 to 1.13.0 | `uv.lock` | red | R2 |
| #648 | v1 | huggingface-hub 1.28.0 to 2.4.0; it also adds httpx2 2.14.0, httpcore2 2.14.0 and truststore 0.10.5 | `uv.lock` | red | R2 |
| #665 | v1 TF | hashicorp/aws 6.71.0 to 6.74.0 | `terraform/environments/dev/.terraform.lock.hcl` | `plan` pass, no changes | review required |
| #664 | v1 TF | databricks/databricks 1.141.0 to 1.145.0 | same | `plan` pass: 1 to change | review required |

The `plan` of #664: "Plan: 0 to add, 1 to change, 0 to destroy". It updates
`module.lakebase.databricks_postgres_project.soccer_analytics` in place on the live dev Lakebase: it adds
`spec.default_endpoint_settings` (`autoscaling_limit_min_cu` 0.5, `autoscaling_limit_max_cu` 4,
`suspend_timeout_duration` "300s") and `spec.display_name` "Soccer Analytics Lakebase (dev)". These values equal
the current `status` values of the live project (0.5, 4, "5m0s", the same name).

**R1.** The CI audit (`python-ci.yml`, the step "Audit dependencies") fails on pillow 12.3.0: PYSEC-2026-4363
(alias CVE-2026-112902, alert #172), CVE-2026-128066 (alert #174) and CVE-2026-128067 (alert #173), each fixed in
pillow 13.0.0. Pillow 13 needs Python 3.11 or later; v1 is locked to Python 3.10 (the Databricks serverless
runtime; `pyproject.toml` lines 53 to 57). The three ids are not in `.pip-audit-ignores.yml`. Evidence: the job log
of #655 (2026-11-13), "Found 3 known vulnerabilities, ignored 76 in 1 package", lists exactly these three. The
Python CI of `main` last ran on 2026-11-04 (`a260eecd`), so the cycle PR is the first run on the way to `main` that
meets them.

**R2.** dbt-databricks and huggingface_hub are ADR-046 exact pins in `terraform/modules/workflows/main.tf`
(`dbt-databricks==1.12.5`, line 1997; `huggingface_hub==1.28.0`, lines 2026 (env `embeddings`) and 2044 (env
`hf`)). Dependabot moves only `uv.lock`, so `test_tf_exact_pins_match_uv_lock` fails on #651 and #648, and
`test_ci_dbt_pin_parity` on #651. Their runs of 2026-11-06 predate the pillow advisories; a new run meets R1 too.

**R3.** The five v2 PRs predate PR #669, which changed `v2/uv.lock` and `v2/pyproject.toml`; they are stale.

**R4.** 122 Dependabot alerts are open. Method: `gh api .../dependabot/alerts?state=open` on 2026-11-30; each alert
is matched to an entry by its GHSA or CVE id, or by the OSV aliases of an entry's PYSEC id.

- 107 alerts on the root `uv.lock`: Pillow 43, filelock 17, virtualenv 12, Twisted 9, pymongo 5, oauthlib 4,
  flask-cors 3, dnspython 2, deepdiff 2, setuptools 2, and one each of fsspec, datasets, torch, taipy, pyarrow,
  python-dotenv, Markdown and marshmallow.
- 82 of them match an entry of `.pip-audit-ignores.yml`. The file has 82 entries, and each matches one open alert.
- 25 root alerts match no entry: Twisted 8, pymongo 5, Pillow 4 (#172, #173 and #174 are the R1 ids; #77 is
  CVE-2026-112898), virtualenv 4, dnspython 2, oauthlib 2. The CI audit runs on the env of
  `uv sync --frozen --extra analytics --extra embeddings --extra mlflow --extra jax`, and on 2026-11-13 it reported
  only the R1 ids. So it does not report the other 22; the weekly audit of R6 reports some of them.
- 15 alerts on `v2/uv.lock`: each matches an entry of `v2/pip-audit-ignores.toml` (9 Twisted, 1 Markdown,
  2 deepdiff, 3 flask-cors). The file's header (line 7) and the `blocked_by` texts name taipy-gui 4.1.1. The lock
  holds taipy-gui 4.1.2, and its caps are the same (`Requires-Dist`: flask-cors `<5.1,>=5.0.0`, markdown
  `<=3.6,>=3.4.4`, twisted `<24.8.0,>=24.7.0`); taipy-common is still 4.1.1 (deepdiff `<=7.0.1,>=6.7.0`).
- Each Dependabot security-update run for `/` since 2026-11-04 failed (the last successes, on 2026-11-03, were of
  the GitPython group), and each run for `/v2` since 2026-11-03 failed (`gh api .../actions/runs?event=dynamic`, the
  300 newest runs). The newest run for `/` (2026-11-30) names at least Pillow, Twisted, deepdiff, dnspython and
  filelock (GitHub cuts the title at 512 characters).
  Four of them are in the `ignore` list of `.github/dependabot.yml`, so a Dependabot `ignore` does not stop a
  grouped security-update job. The dismissal of the alert is the lever.

**R5.** #661 fails `test_precommit_ruff_pin_parity` ("`.pre-commit-config.yaml` pins ruff ['0.16.8']", against
0.17.6 in the lock): 2 failed, 4430 passed. The audit step is not reached.

**R6.** The weekly CVE review failed on each scheduled run since 2026-09-21 (10 runs, to 2026-11-23; the last
success was on 2026-09-14; `gh run list --workflow cve-blocker-review.yml`). On 2026-11-23 (run 45230285874)
`check-blockers` passed, and `audit-resolutions` failed (job 137887658567) with these `FINDINGS`, each a package with
an unignored advisory:

- `base`, `dbt` and `sdk`: pillow 12.3.0 (the R1 ids);
- `taipy-app`: dnspython 2.8.0, pillow 12.3.0, pymongo 4.7.2 and twisted 24.7.0;
- `space-production` and `space-staging`: 14 packages each, among them aiohttp 3.14.3, anyio 4.13.0,
  certifi 2026.4.22, dnspython 2.8.0 and filelock 3.29.0 (production: "Found 60 known vulnerabilities, ignored 70 in
  14 packages").

So the per-PR CI audit is not the only audit of the repo. The caps: taipy-core 4.1.1 requires
`pymongo[srv]<=4.7.2,>=4.2.0`; the fixed dnspython releases (2.9.0, 2.9.2) require Python >=3.11 (2.8.0, the locked
one, requires >=3.10); taipy-gui requires `twisted>=24.7.0,<24.8.0`. Each deployed Space runs the pins of its last
deploy, and Dependabot does not read them.

**R7.** dbt-databricks 1.13.0 requires `dbt-core<1.12.7,>=1.11.2` (1.12.5: `<1.12.4`). The comment of the dbt-core
hold in `.github/dependabot.yml` (line 101) says "Unpin when a stable dbt-databricks lifts dbt-core<1.12.1". So its
unpin condition is met, and it was met already by dbt-databricks 1.12.5, the locked version: its cap admits
dbt-core 1.12.3, which the same comment says restored `sqlparse<0.7.0`. The comment's "no dbt-core 1.12.x resolves"
is stale. v1 runs dbt-core 1.11.14, and no advisory is open against it.

**R8.** huggingface_hub 2.0 replaced its HTTP stack (`httpx` to `httpx2`) and removed the APIs deprecated in 1.x,
the `huggingface-cli` command among them (the 2.0 release notes and `docs/source/en/concepts/migration_v2.md` of the
huggingface_hub repo). A check of v1 against 2.4.0 found no break: each of the 15 imported names, each of the 25
called `HfApi` methods and functions, and each keyword name that v1 passes exists in 2.4.0 (57 files; scratch
scripts `D:\Temp\claude-skunk\scratch\hf_symbols.py` and `hf_calls.py`). v1 imports no `httpx` or `httpcore`, and it
configures no logger of theirs. Five live texts tell a person to run `huggingface-cli login`, which 2.x replaces with
`hf auth login`: `scripts/deploy_wheel.py:66`, `scripts/manage_space.py:15` and `:458`, `src/ingestion/utils.py:812`
and `docs/huggingface-setup.md:259`.

## 4. Design

**D1. One cycle, one commit.** Branch `chore/dependabot-resolution`, one commit, one PR, by the owner's rule of one
commit for a cycle and the precedent of the consolidated lock bump #501. The commit holds:

- the R1 entries (D2);
- every Python bump of the ten Python PRs, v1 and v2, as one change of each lock, with its locksteps (D3 to D6);
- the corrected v2 entries and the weekly v2 re-test (D8);
- the floored pins and the new entries that the alert triage finds before the commit (D10), with the `ignore`
  entries of `.github/dependabot.yml` for pymongo and dnspython (O6);
- the text fixes of R8 (D4) and the note of the dbt-core hold (D12);
- the version bumps, and the documents: this spec, its plan, `v2/docs/adrs/ADR-020` (O7), and the `TODO.md`
  "Last updated" line.

The two Terraform PRs merge as filed (D7). The rejected alternative: finish each Dependabot branch and merge ten PRs
one by one. That is ten squash commits, ten rebases on a moving `uv.lock` and ten new scans.

**D2. R1, the three pillow advisories.** The CI audit reports them, so each gets an entry in `.pip-audit-ignores.yml`
with the six fields of `REQUIRED_FIELDS`:

- `id`, `package` (pillow 12.3.0) and `fix_in` (13.0.0);
- `blocked_by`: pillow 13 requires Python 3.11, and v1 is locked to 3.10 by the Databricks serverless runtime;
- `justification`: how v1 uses pillow, against each advisory's affected code path (read each advisory first);
- `review_trigger`: the text of the existing pillow entries, "v1 moving to Python >=3.11 (which lets the fix
  resolve), or the v1 decommission (~2026-12)".

Each new entry, here and in D10, also goes into `_EXPECTED_CHECKABLE_IDS` of `src/tests/test_pip_audit_ignores.py`
(line 33), or into `_EXPECTED_UNFIXABLE_IDS` (line 128) for an entry with `fix_in = "NONE"`. The test pins both sets;
otherwise it fails with "drift: only-file=…".
`.github/dependabot.yml` ignores pillow already (line 106), so its lockstep rule holds with no edit. The advisories
of R6 that an audit of the repo reports with no entry get entries too (O3, D10).

**D3. v1 bumps and locksteps.** Set the exact pin of psycopg2-binary to 2.9.13 at both places of `pyproject.toml`
(#661). Raise each target in `uv.lock` with `uv lock --upgrade-package <name>`. Then run
`scripts/sync_tf_env_pins.py`: it writes the `main.tf` env pins of dbt-databricks and huggingface_hub, the CI dbt
pins and the pre-commit `ruff` rev of R5. The parity tests must pass with no other edit. Check that the `uv.lock`
diff moves only the named packages and the new dependencies that they declare (a bump has moved other packages
through the resolution fork before: #476). Raise the v1 wheel version with `scripts/bump_wheel.py` (`--check` must
pass).

**D4. huggingface-hub 2.4 in v1 (#648, "Include, with full v1 checks").** Before the bump is final:

- List every `huggingface_hub` symbol that v1 imports or calls (57 files under `src/`, `hf_taipy_app/`, `scripts/`).
  Check the private module `huggingface_hub._jobs_api` by name: `src/evolve/backends/hf_jobs.py:216`,
  `scripts/benchmark_hf_jobs.py:22`, `src/tests/test_hf_jobs_backend.py:12` and
  `src/tests/test_sk3_mig_b_orchestrator_apis.py:35,44`. Release notes skip private modules, pyright reports a
  missing import as a warning only (`pyproject.toml:319`), and `scripts/` is outside the pyright target.
- Read the release notes of huggingface_hub 2.0 to 2.4 for removed or changed APIs, and check each used symbol.
  Done for 2.4.0 (R8). The plan repeats the check on the final lock, and for the version that the Space compile
  pins (D11).
- Fix the five texts of R8: `huggingface-cli login` becomes `hf auth login`. The plans and specs under
  `docs/superpowers/` are records, so they keep their text.
- Run pyright on the full CI target with 2.4 installed (`src/`, `hf_taipy_app/src/`, the two pin scripts).
- Run the full v1 pytest in CI (the owner's rule keeps heavy jobs off the AI-PC).
- Name the new dependencies httpx2 2.14.0, httpcore2 2.14.0 and truststore 0.10.5 in the plan. The serverless envs
  `embeddings` and `hf` install them without an exact pin. So after the Terraform Apply, one task of each env runs
  once on the deployed copy, on the owner's yes (§6), and its result and environment log are read to verify it
  (ADR-046 line 170): `compute_embeddings_v2` (`embeddings`; it computes and writes the player embeddings) and
  `import_psxg_predictions` (`hf`; it imports results from the HF Hub into tables), each through the Jobs API
  `run-now` with `only`. By O8 the env `dbt` moves too (dbt-databricks 1.13.1 with an unpinned
  databricks-sql-connector and databricks-sdk), so `dbt_build_input_marts` (`dbt`; it rebuilds the input marts, a
  table write that a re-run repeats) runs once in the same way. One task of each env is enough, because the env is
  under test. The other env tasks
  (`compute_embeddings_360`; `hf_sync`, `import_obso_results`, `publish_spadl_vaep`) publish to the HF Hub, depend
  on the first, or repeat it. The job `soccer-analytics-ingestion-dev` has a daily schedule (`0 0 6 * * ?`), but
  Terraform pauses it in dev (`main.tf:142`: `pause_status = var.environment == "dev" ? "PAUSED" : "UNPAUSED"`), and
  the cycle's apply keeps it paused, so no scheduled run checks the envs.

The PEP 723 scripts declare `huggingface-hub>=1.5.0` and resolve the newest version at their run: no change.
`.github/workflows/cve-blocker-review.yml` installs `huggingface-hub==1.6.0` for a CI tool, and its comment at line
110 calls that "the LOCK's version", which is stale (the lock holds 1.28.0). The job `audit-resolutions` uses it to
fetch the `requirements.txt` of the deployed Spaces (`audit_resolutions.py`, `fetch_space_requirements`; the R8 check
covers that file). The plan reads why, and it aligns the pin and the comment or keeps them with the reason.

**D5. dbt-databricks 1.13.1 (#651, O8).** #651 targets 1.13.0; by O8 the cycle takes the patch 1.13.1, which lifts
the caps that held the virtualenv and oauthlib fixes. dbt-core stays 1.11.14 (1.13.1 caps it `<1.12.8`); by O5 the
dbt-core hold stays, and D12 updates its note. In `[tool.uv] constraint-dependencies` (where the repo floors
transitive CVEs), `virtualenv>=21.14.10` and `oauthlib>=4.0.0` replace the stale virtualenv comment, each with its
CVE comment. `dbt parse` must pass (the dbt CI workflow).

**D6. v2 bumps.** Set the exact pins of `v2/pyproject.toml` to the targets of #668, #667, #666, #663 and #652, and
`uv lock`. huggingface-hub 2.3 to 2.4 touches the HF storage of v2 (`storage/hf.py`) and the ops scripts: the v2
tests of the HF storage (mocked) and the whole v2 default tier must pass. Raise the v2 `version` from 0.2.0 to 0.2.1
(`v2/AGENTS.md`: each v2 cycle commit raises it).

**D7. Terraform providers (#665, #664).** Merge as filed: the lock hashes of Dependabot are authoritative. Record the
plan summaries of §3, and quote each plan in its merge request (#664 updates the live dev Lakebase in place). One
at a time:

1. merge one PR, and wait for its Terraform Apply to finish;
2. rebase the other PR, and read its `plan` again;
3. merge it, and wait for its apply.

`terraform-apply.yml` queues the applies (job concurrency group `terraform-apply`, `cancel-in-progress: false`,
line 33), but each next plan must read the applied state. The cycle PR also changes `main.tf` (D3), so it runs a
Terraform Apply too: the three Terraform-changing merges run one after another.

**D8. The v2 alerts (O2: "Dismiss + weekly v2 re-test (Recommended)").**

- No new entry: a duplicate id fails `v2/scripts/pip_audit.py`. Each of the 15 v2 alerts is dismissed with the
  reason of its existing entry, with the owner's yes (§6).
- Correct the taipy-gui version in the header (line 7) and in the `blocked_by` texts of `v2/pip-audit-ignores.toml`
  from 4.1.1 to 4.1.2 (its caps are the same, §3). taipy-common stays 4.1.1.
- The two files keep their own `fix_in` conventions for the same Twisted advisories: the v2 entries record the first
  fixed release that pip-audit and OSV report (26.10.0rc1); the v1 entries record the stable release (26.10.0), as v1's
  `PYSEC-2026-160` records 26.4.0 over its rc. The taipy-gui cap blocks both floors, so the probe verdicts agree.
- Add a weekly re-test of each v2 entry, by execution. A probe floors the entry's package at `fix_in` in a temporary
  copy of `v2/pyproject.toml` and `v2/uv.lock`, resolves it with `uv lock` (Python 3.12), and gives the four
  outcomes of the v1 probe with the same meaning (§2). A new, independent job of `cve-blocker-review.yml` (no
  `needs:`, so a failure of `check-blockers` or `audit-resolutions` never skips it), on the same Monday schedule,
  runs it and fails on `MOVED` and on `UNKNOWN`.
- An entry with no patched release is not probed, by the v1 rule (§2). Its `fix_in` is the v1 sentinel `NONE`, so
  the `fix_in` of `PYSEC-2026-4304` changes from "none listed" to `NONE`. A per-PR v2 test pins the probed ids and
  the unfixable ids as two explicit sets, so a new no-fix entry is a visible, reviewed change. The same test fails
  on a `fix_in` that is neither a version nor `NONE`.
- My call: the probe lives in `v2/scripts/`. The v1 tree is to be decommissioned (~2026-12, the `review_trigger` of
  the pillow entries), and the v2 re-test must outlive it. The probe works on a temporary copy, so it never changes
  the checked-out tree. The plan decides what it ports from `scripts/check_cve_blockers.py`, and why.
- TDD: the probe's tests come first, and each is seen to fail. One test for each outcome: uv's no-solution result
  gives `BLOCKED`; any other resolution failure gives `UNKNOWN`, never `BLOCKED`; a resolution that changes another
  package or drops the target gives `COLLATERAL`; a resolution with no other change gives `MOVED`. One more test
  proves that a `NONE` entry is not probed (a gate that cannot fail is unproven).

**D9. Convergence.** Dependabot scans again after each merge, so new PRs can appear. The cycle ends when
`gh pr list --author app/dependabot --state open` is empty, or when each remaining PR has an owner decision.

**D10. The root alerts (O1: "Triage all in this cycle (Recommended)").** The triage has two steps:

1. Before the cycle commit: each alert that is open on `main` gets one class against the branch's final lock, with
   its evidence, in a list of the plan, and each class (b) and (c) alert gets its free-fix check. The audits of the
   repo on that lock decide between (b) and (c): the per-PR CI audit, and `audit_resolutions.py` for the four lock
   resolutions (the findings of the deployed Spaces are D11's). An advisory published after 2026-11-23 can add to
   what they report. The floored pins and the new entries land in the cycle commit (D1).
2. After the merge, once Dependabot has scanned `main` again: each alert that is still open is dismissed with the
   reason of its class, in batches with the owner's yes. A bump can close some alerts. The R1 alerts are class (a)
   by then, because their entries are in the commit (D2).

An alert that first appears after the cycle commit goes to the owner: a fix in a new PR, or a dismissal. The cycle
adds no second commit without the owner. The classes:

- (a) An entry covers it: 82 root alerts today. Dismiss it with the reason of its entry. The weekly v1 probe
  re-tests the entry's blocker and fails when it moves, so the dismissal loses no signal.
- (b) An audit of the repo reports it, and no entry covers it (O3): the three R1 alerts, and the reported advisories
  of pymongo, dnspython and Twisted (R6) today. Use a floored pin with its CVE comment in the group of its parent if
  the fix is free (the transitive-CVE pattern: the `idna` and `pyjwt` precedents). Otherwise add an entry with the
  six fields (D2); the dismissal of step 2 cites it. Before the commit, `scripts/check_cve_blockers.py` proves the
  entry's `blocked_by` (`BLOCKED` or `COLLATERAL`) with the probe scope under which its cap holds: `lock` (the
  default; `uv lock` resolves every fork, `taipy-app` too) or `production` (the rule of the file's header). O3's
  option text says "(production scope)". This spec reads it as "the probe scope that proves the cap": the caps of
  pymongo, dnspython and Twisted bind in the lock's `taipy-app` fork too, and the existing Twisted and flask-cors
  entries use the default `lock` scope. The owner confirms this reading with the approval of revision 4.1.
- (c) No audit of the repo reports it, and no entry covers it: Pillow #77, virtualenv 4 and oauthlib 2 today, and
  each alert of pymongo, dnspython and Twisted whose advisory no audit reports. Add no entry (the rule of the file).
  Use a floored pin if the fix is free; otherwise the dismissal of step 2 cites the evidence: the advisory's range
  against the locked version, and the cap that holds the version (a parent's cap, or the `requires-python` of the
  fixed release).

By O8, the virtualenv and oauthlib advisories are fixed by floors (D5): their 15 entries (13 virtualenv, 2 oauthlib)
and their 2 `ignore` entries in `.github/dependabot.yml` are retired, and their 16 alerts close as fixed after the
merge, with no dismissal.

A class (c) dismissal has no probe of its own. So for each one, the plan names the entry that has the same blocker,
whose weekly probe keeps the signal: the pillow entries (Python 3.10) today, and the entries of pymongo, dnspython
and Twisted for their own packages. A class (c) alert with no
such entry goes to the owner before the commit. The new pymongo and dnspython entries get `ignore` entries in the root
block of `.github/dependabot.yml`, each with its cap as the comment (O6, the file's lockstep rule); Twisted has one
(line 92). The goal of D10 is that the security-update jobs of `/` and `/v2` stop failing; if a job still fails
after the triage, its log goes to the owner with the cause.

**D11. The two deployed v1 Spaces (O4: "Redeploy both in this cycle (Recommended)").** After the cycle PR merges
and the CI of `main` is green, from a checkout of `main` at the merge commit:

1. Delete `hf_taipy_app/requirements.txt`, so that the old pins (R6) do not carry over as preferences of the
   compile.
2. Run the app locally and check its pages with Puppeteer (the owner's rule before any staging deploy).
3. Run `manage_space.py deploy staging --dry-run`: it compiles the file and uploads nothing.
4. Validate the file: the D4 check for the huggingface_hub version that it pins, and a pip-audit of it with the
   ignore flags, which must report no unignored advisory. Record the sha256 from this validation.
5. Deploy staging with `--no-compile --expect-sha256 <digest>`, and wait for `RUNNING` (rebuild if it stays at
   `APP_STARTING`). Verify the staging app.
6. Deploy production with the same digest, wait for `RUNNING`, and verify it through its server-side query paths
   (the app is OAuth-gated).
7. Run `audit_resolutions.py`: each resolution and both Spaces give `CLEAN`.

Each deploy needs the owner's yes. Run `manage_space.py` with `.venv/Scripts/python.exe`, never with `uv run` (a
nested `uv build` deadlocks). A finding of step 4 that no entry covers stops D11, and it goes to the owner.

**D12. The dbt-core hold (O5: "Keep hold, update its note (Recommended)").** The hold stays. Its comment in
`.github/dependabot.yml` (line 101) records that its unpin condition is met (R7: dbt-databricks 1.12.5 caps
dbt-core<1.12.4 and admits 1.12.3; 1.13.0 caps it <1.12.7; 1.13.1, the locked version by O8, caps it <1.12.8), drops the stale "no dbt-core 1.12.x resolves", and
records that the hold stays by the owner's decision of 2026-11-30: no advisory is open against dbt-core 1.11.14, and
v1 retires around 2026-12.

## 5. Verification

- On the AI-PC (light only):
  - `ruff check`, `ruff format --check`, `lint-imports`, pyright on the full CI target, `bump_wheel.py --check`,
    `pip_audit_ignores.py --check`;
  - the CI audit command with its ignore flags (`uv run pip-audit $(uv run python scripts/pip_audit_ignores.py)`);
  - `PYTHONPATH=. .venv/Scripts/python.exe scripts/audit_resolutions.py` on the branch: each lock resolution
    (`base`, `taipy-app`, `dbt`, `sdk`) gives `CLEAN`; the findings of the deployed Spaces stay until D11;
  - `scripts/check_cve_blockers.py` for each new entry (D10): `BLOCKED` or `COLLATERAL`;
  - the parity tests (`test_terraform_env_dep_parity.py`, `test_ci_dbt_pin_parity.py`,
    `test_precommit_ruff_pin_parity.py`, `test_pip_audit_ignores.py`, `test_dependabot_only_dev_deps_grouped`);
  - the check of the `uv.lock` diff (D3);
  - for v2, the static gate of `v2/AGENTS.md` with `v2/scripts/pip_audit.py`, the tests of the v2 probe, and the
    per-PR test of the probed and the unfixable ids (D8).
- Heavy: the full v1 pytest in the PR's CI; the v2 default tier on the Mac and in the v2 CI.
- After each merge: the CI of `main` (Python CI, v2 CI, dbt CI, Terraform Plan and Apply) is green. A cancelled run
  is normal when merges land fast; the latest run on the final `main` decides.
- After D11: `audit_resolutions.py` gives `CLEAN` for each target. Then one `workflow_dispatch` run of
  `cve-blocker-review.yml`: each of its jobs is green, the v1 probe re-tests the new entries, and the v2 job runs for
  real (an owner gate, §6).
- After the Terraform Apply of the cycle PR: one owner-gated run of `compute_embeddings_v2` (`embeddings`), of
  `import_psxg_predictions` (`hf`) and of `dbt_build_input_marts` (`dbt`, O8), with the versions of huggingface_hub,
  httpx2, httpcore2, truststore, databricks-sql-connector and databricks-sdk that each env installed (D4).

## 6. Owner gates

Each of these needs the owner's yes:

- the approval of this spec, then of the plan;
- the commit, the push, the PR and each merge (an admin merge needs the owner's words each time);
- each Terraform-changing merge (it applies to real infrastructure; #664 changes the live dev Lakebase);
- the `@dependabot rebase` comment (D7), and the close of a superseded Dependabot PR with its comment (D1). They
  come after the cycle PR merges. The plan first checks which PRs Dependabot closes itself once `main` holds their
  versions, and closes only the rest;
- each batch of alert dismissals (D8, D10);
- each Space deploy of D11: staging, then production;
- the `workflow_dispatch` run of `cve-blocker-review.yml`, and the three env task runs of D4.

## 7. Out of scope (the owner can change each)

dbt-core 1.12 (the hold stays by O5; D12 only updates its note), numpy 2 (the hold), a move of v1 to Python 3.11,
and other changes of the Dependabot policy in `.github/dependabot.yml` than the two `ignore` entries of O6 and the
note of D12.

## 8. Not verified yet (the plan's first steps)

The text of each advisory (pillow, the new entries of D10, and the class (c) alerts); which advisories of pymongo,
dnspython and Twisted the audits report (the exact ids, from `audit_resolutions.py` on the branch); the probe scope
of each new entry; the 14 packages of the deployed Spaces after the D11 compile; whether Dependabot closes a
superseded PR itself.

## 9. Review dispositions

Revision 4 is an amendment after the owner's approval, not an answer to a finding: it holds the facts R6 to R8 and
the owner's decisions O3 to O6. Round 5 reviewed it.

### Round 5 (A: APPROVE; B: APPROVE WITH CHANGES)

| Finding | Severity | Disposition |
|---|---|---|
| B07 / A-C12: D10 (b) proves with `lock` or `production`, while O3's text says "(production scope)" | SHOULD FIX (B), CONSIDER (A) | Fixed: D10 (b) states the reading and its reason; the owner confirms it with the approval of revision 4.1 |
| C13: the unpin condition was met already at dbt-databricks 1.12.5 | CONSIDER | Applied: R7, D12 |
| C14: the weekly runs fail since before 2026-11-02 | CONSIDER | Applied: R6 (each scheduled run since 2026-09-21; the last success on 2026-09-14) |
| C15: `audit-resolutions` uses the `huggingface-hub==1.6.0` pin to fetch the Space requirements | CONSIDER | Applied: D4 |
| A-C13: `uv pip compile -o` reads the old file as preferences, not as constraints | CONSIDER | Applied: §2, D11 step 1 |

### Round 4 (delta of revision 3.1; both APPROVE)

| Finding | Severity | Disposition |
|---|---|---|
| A-C11: a D10 entry with `fix_in = "NONE"` belongs in `_EXPECTED_UNFIXABLE_IDS` | CONSIDER | Applied: D2 (revision 3.2; round 5 confirms it) |

### Round 3 (both APPROVE)

| Finding | Severity | Disposition |
|---|---|---|
| A-C10: "after `check-blockers` and `audit-resolutions`" can read as `needs:`, so a v1 failure would skip the v2 re-test | CONSIDER | Applied: D8 ("a new, independent job ... no `needs:`") |
| C12: each new v1 entry must also go into `_EXPECTED_CHECKABLE_IDS` | CONSIDER | Applied: D2 (it covers the entries of D10 too) |

### Round 2

| Finding | Severity | Disposition |
|---|---|---|
| A-06: the probe meets `fix_in = "none listed"` (UNKNOWN each Monday); the test text "a failed resolution gives UNKNOWN, never BLOCKED" contradicts the v1 outcomes | BLOCKING | Fixed: §2 (the four outcomes as `classify` gives them; `NO_FIX`), D8 (the `NONE` sentinel for `PYSEC-2026-4304`, the per-PR test of the two id sets and of the `fix_in` form, one test for each outcome), §5 |
| A-07: floored pins found after the merge need a commit that D1 does not have | SHOULD FIX | Fixed: D10 (classes and free-fix checks before the commit; only dismissals after the merge; a later alert goes to the owner), D1 |
| A-C8: `v2/AGENTS.md` has no self-containment rule | CONSIDER | Applied: D8 (the v1-decommission reason only) |
| A-C9: Pillow #77 and virtualenv are capped by `requires-python`, not a parent | CONSIDER | Applied: D10 (c) ("the cap that holds the version") |
| C10: after the merge the R1 alerts are class (a) | CONSIDER | Applied: D10 step 2 |
| C11: `cve-blocker-review.yml` has two jobs already | CONSIDER | Applied: D8 ("a new job ... after `check-blockers` and `audit-resolutions`") |

### Round 1

| Finding | Severity | Disposition |
|---|---|---|
| A-01 / B01: the v2 alerts are in `v2/pip-audit-ignores.toml` already; D8 would duplicate | BLOCKING (A), SHOULD FIX (B) | Fixed: R4 (all 15 matched by id or alias), D8 (dismiss with the existing reasons; correct 4.1.1 to 4.1.2 after the cap check). The owner's O2 adds the weekly v2 re-test |
| A-02 / B02: most root alerts match an existing entry; no entry for an unreported advisory | SHOULD FIX | Fixed: R4 (exact: 82 matched, 25 not; the CI audit reports 3 of the 25), D10 classes (a), (b), (c) |
| B03: the lockstep with `.github/dependabot.yml`; an `ignore` does not stop the security job | SHOULD FIX | Fixed: R4, D2, D10, §7 (the choice to the owner) |
| B04 / A-C3 / A-C4: the six fields; the existing pillow `review_trigger` | SHOULD FIX | Fixed: §2, D2 |
| B05 / A-C2: #661 fails the ruff pin parity | SHOULD FIX | Fixed: §3 (R5), D3, §5 |
| B06 / A-05: the PR closes and the rebase comment are not gated | SHOULD FIX | Fixed: §6 |
| A-03: the plan of #664 changes the live dev Lakebase | SHOULD FIX | Fixed: §3 (with the attributes, equal to the live `status`), D7 |
| A-04: #648 adds httpx2, httpcore2, truststore; the envs install them unpinned | SHOULD FIX | Fixed: §3, D4, §5, §6 |
| A-C1: R1 first seen on #655 and #656 | CONSIDER | Applied: R1, R2 |
| A-C5: the private module `huggingface_hub._jobs_api` | CONSIDER | Applied: D4 (with the three test files that import it) |
| A-C6 / C1: Pillow 43 of 107; the date the jobs began to fail | CONSIDER | Applied: R4 (`/`: each run since 2026-11-04 failed; `/v2`: each run since 2026-11-03) |
| A-C7: re-check the taipy-gui caps before citing them | CONSIDER | Applied: R4 (the `Requires-Dist` of 4.1.2 read), D8 |
| C2: 20 `ignore` entries for `/` | CONSIDER | Applied: §2 |
| C3: the v2 toml has six fields | CONSIDER | Applied: §2 |
| C4: httpx2, httpcore2, truststore | CONSIDER | Applied: §3, D4 |
| C5: the `uv.lock` diff moves only the named packages | CONSIDER | Applied: D3, §5 |
| C6: `terraform-apply.yml` queues the applies | CONSIDER | Applied: D7 |
| C7: name the documents | CONSIDER | Applied: D1 |
| C8: the stale comment of `cve-blocker-review.yml:110` | CONSIDER | Applied: D4 |
| C9: the Python CI of `main` last ran on 2026-11-04 | CONSIDER | Applied: R1 |
