# Dependabot Resolution (2026-12-25) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:executing-plans to implement this plan task by task,
> inline in one session. The owner bans subagents for the execution, so superpowers:subagent-driven-development is
> not an option. Steps have the checkbox form (`- [ ]`), but tick no box in this file: the plan is in the
> one commit, so a ticked box changes the staged tree. The ledger records each done step. The first commit of
> the cycle is Task VF-11. Phase C has ONE commit of its own (Task FX-7). No other task commits.

**Revision 13.** The owner approved revision 4 on 2026-12-26. Revision 6 adds Task VT-13 for spec D12 (the owner's
decision O7 of 2026-12-27), gives `(PA:one-thread)` its right reason (the owner's word of 2026-12-27), and gives
VF-6 Step 8 the pass counts of this tree. Revision 7 answers the review of revision 6 (plan round 5, spec round 10):
the guard of VT-13 makes the work folder of the image with the `COPY` lines of the job Dockerfile too, its code
passes ruff, VT-13 has its own static step and a planted case, and two texts are exact. Revision 8 adds Phase C
for spec D13 (the owner's decision O8 of 2026-12-28), after the merge of the first commit as `f649010f`: the
tasks FX-1 to FX-8 and the second commit. It moves the removal of `dep2` (VF-19 Step 7) behind FX-5. It changes
no step of Phase A and no other step of Phase B. Reviewers A and B read revision 8 in round 7 (A: `APPROVE`,
B: `REQUEST CHANGES`). Revision 9 answers each finding. The two command tests run with a saved config that is
not the default one (DEP2-SPEC-29). FX-5 records counts that depend on the discovery result (A DEP2-SPEC-30).
FX-4 runs the guard of the job image (DEP2-SPEC-31). FX-4, FX-7 and FX-8 name v2 CI as the only workflow that
the eight files start (DEP2-PLAN-10). The deploy of 0.4.3 waits for the judged first nightly of 0.4.2, and FX-8
runs no `backlog` (B DEP2-PLAN-11). FX-3 records the owner's approval and answers (B DEP2-PLAN-12). FX-6 makes
the tree id before the review request (A DEP2-PLAN-11, B DEP2-PLAN-13). Phase C has a rule for a moved `main`
(A DEP2-PLAN-12, B DEP2-PLAN-14). FX-2 Step 6 names the right ledger entry (A DEP2-PLAN-13). A and B approved
revision 9 in round 8, with three points to consider. Revision 10 answers them. The check of FX-3 Step 6 agrees
with the record of spec §9 (A DEP2-PLAN-14). The rule for a moved `main` also works with a staged tree (A and B
DEP2-PLAN-15). The removal of `dep2` waits for FX-8 Step 5 (A DEP2-PLAN-16). The owner approved revision 10 on
2026-12-28, with the recommendation for P14 and for P15 of the spec. The owner also decided that pull request
#703 stays open until the second commit is merged. The spec header has each question and answer word for word.
Revision 11 records that approval (FX-3 Step 6). It changes no step. Revision 12 records the owner's decision O9
of 2026-12-28 (spec header): VF-17 does not run. Revision 13 answers the review of that record (B DEP2-IMPL-05
and DEP2-IMPL-06; A DEP2-SPEC-32, DEP2-SPEC-33 and DEP2-PLAN-17): the paragraph "Architecture" names O9,
and the note of VF-17 agrees with spec §5.4.

**Goal:** Resolve each open Dependabot pull request and alert as the owner decided (O1 to O6), bring the v2 queue to
the targets of spec R5, and leave guards and a weekly report that keep that state, with one cycle commit and
owner-gated outward steps.

**Architecture:** Phase A works on the branch, before the commit. It pins today's behaviour with the tests T1 to T7
on the lock of `main` (on three systems), builds the proof tool `v2/scripts/compare_locks.py`, writes the Dependabot
policy with its guards, extends the weekly review (the cap probe and the table of the held libraries), relocks
`v2/uv.lock` with uv 0.13.7, makes the v1 fix (mlflow-skinny with the ADR-046 lockstep, 28 ignore entries, the
registry of owner holds), writes the documents, and then proves the result: the checks on the AI-PC, the full tier and
the rehearsal lake on the Mac Mini, the read-only proofs on the live Mac lake, and the live HF tiers. Phase B runs
after the commit, and the owner says yes to each step: the commit, the push, the pull request, the squash merge, the
closes of the old pull requests, the dismissal of 28 alerts, the weekly review run, the Databricks tasks (not run,
by the owner's decision O9), the deploy to the Mac Mini with the read of the first nightly, and the read after the
first Friday Dependabot run.

**Tech Stack:** uv (0.9.28 on the AI-PC, 0.13.7 for the v2 relock), Python 3.12 (v2) and 3.10 (v1), pytest, pyright,
ruff, import-linter, pip-audit, dbt-duckdb on DuckLake, GitHub Actions and Dependabot, the gh CLI, Terraform,
Databricks Jobs (OAuth), HF Spaces and HF Jobs, the WSL distribution `Ubuntu` of the AI-PC, and the Mac Mini over
SSH.

**Spec:** `docs/superpowers/specs/2026-12-25-dependabot-resolution-design.md`, revision 18 (sha256
`7d6843d409b5d55981f497e6eaf2977210cf6b1f28a5e0262e8669603bcbb022`). The owner approved the spec on 2026-12-25
(its status line), chose O7 on 2026-12-27, which revision 11 adds with D12, and chose O8 on 2026-12-28, which
revision 13 adds with D13. The spec is the authority. The D,
R, O, P and T numbers below are its items, and "§" names its sections.

**Preconditions.**

1. The owner approved the spec and this plan (spec §6, first gate). No task starts before that. The line
   "Revision" above then states the approval of the plan, and VF-3 Step 3 checks that before the tree is recorded.
2. The owner took the recommendation for each of P1 to P13 of spec §6.1 on 2026-12-25, and the plan implements
   each. A task that depends on one names it in its title. When the owner changes one of them later, the tasks
   with that mark change before they start.
3. The relock of `v2/uv.lock` (Task VP-4) does not start before 2026-12-25T23:46Z (D3: each target is then 7 days
   old).
4. No step on the Mac Mini starts while a run of the live install is live, or between 07:30Z and the end of the
   nightly (§5.2).

## Global Constraints

- One commit for the cycle, on `chore/dependabot-resolution-2026-12` (from `main` at `170d0e61`). No commit, amend,
  push, forced push, pull request, merge, deploy, alert dismissal, pull request close, workflow dispatch, HF upload,
  HF job, Databricks run or write on the Mac Mini without the owner's explicit yes for that action at that time
  (spec §6). Each merge to `main` is a squash merge. Phase C has one commit, on `fix/v2-compare-locks-run-caps`
  (from `main` at `f649010f`), with the same gates.
- No subagents in the execution. No worktree and no other parallel checkout. No `git stash`, and no
  `git checkout --` of a file that this cycle changed.
- Nothing is deferred, dropped, simplified or put on a list without the owner. A step that cannot pass stops the
  task, and the finding goes to the owner before a fix.
- The targets are those of spec R5 and R6, exact. The six direct pins of the skip key (defusedxml, duckdb, numpy,
  pyarrow, silly-kicks, xxhash) and the four transitive skip-key libraries do not move (O1, O4).
- On the AI-PC each uv command has the prefix
  `UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk`. Each v2 command is
  `uv run --frozen ...` from `v2/`: the local uv 0.9.28 would rewrite the lock (revision 5) with a plain `uv run`,
  `uv sync` or `uv lock`. Each v1 command is `uv run --no-sync ...` from the repository root.
- Each pytest command names explicit test file paths. A foreground command has a limit of 30 seconds; a longer one
  runs in the background, and the ledger gets its progress. pyright and pytest never run at the same time on the
  AI-PC.
- Heavy runs stay off the AI-PC: the full v1 pytest runs in the CI of the pull request; the full v2 tier runs on the
  Mac Mini (`karsten@192.168.68.59`). Windows is never restarted.
- Scratch files are on drive D: `D:\Temp\claude-skunk\scratch\dep2\` (from WSL:
  `/mnt/d/Temp/claude-skunk/scratch/dep2/`).
  On the Mac Mini the cycle writes only under `/Volumes/Development/lakehouse/dep2/` and
  `/Volumes/Development/lakehouse/tier/dep2-tier/`, after the one Mac gate. It never touches
  `/Volumes/Development/sk-w0`.
- Secrets: the session never reads, prints or types a secret value. Each `lakehouse` command on the Mac loads the
  owner's credentials file itself. `HF_TOKEN` comes from the environment. Databricks uses OAuth
  (`DATABRICKS_CONFIG_PROFILE=OAUTH`, `scripts/mint_databricks_oauth.py`).
- A request to an outside service carries public package names only. Fixtures stay synthetic.
- TDD: each new test and each new guard is seen to fail first, with the expected text, before the change that makes
  it pass.
- Prose in documents, comments, commit text and pull request text is ASD-STE100 Simplified Technical English, with
  no em dash.
- Records outside the repository: the ledger
  `.superpowers/sdd/2026-12-25-dependabot-resolution-plan/progress.md` (git-ignored), the evidence in
  `D:\Temp\claude-skunk\scratch\dep2\`, and the review reports in `D:\Development\_reviews\`.

## The order of the tasks

The task ids keep the prefix of their area: VP (the v2 pins), VT (the v2 tests), CT (the compare tool), PG (the
policy and its guards), WS (the weekly scripts), V1 (the v1 side), DC (the documents), VF (the verification and
Phase B), FX (the fix of spec D13, Phase C). A text can also name an area by its part name: `v2-pins` (VP),
`v2-tests` (VT), `compare-tool` (CT), `policy-guards` (PG), `weekly-scripts` (WS), `v1-side` (V1), `docs` (DC)
and `verification` (VF). Execute the tasks in this order.

1. VP-1: Try uv 0.13.7 and record the state of `main`
2. VT-1: Two stored raw objects of the old libraries
3. VT-2: The name matching, pinned near each threshold
4. VT-3: The encrypted-lake helper and two builds in sequence
5. VT-4: A failed rebuild keeps the old view and the old table
6. VT-5: A build and a cleanup over dimension tables of the old pattern
7. VT-6: The real token exchange against a synthetic provider
8. VT-7: The HTTP timeouts of the authlib client
9. VT-8: A network failure is not an absent file
10. VT-9: A held lock gives a conflict after the timeout
11. VT-10: The authlib line of the lock
12. VT-11: The static checks and the record of the lock of `main`
13. VT-12: T1 and T2 on three systems with the lock of `main`
14. VT-13: The work folder of the job image collects its tests
15. CT-1: The document, its header and the owner-only writer
16. CT-2: The comparison `diff`
17. CT-3: The subcommand `static-part`
18. CT-4: The one way to open a lake, and the subcommand `paths`
19. CT-5: The subcommand `state`
20. CT-6: The subcommand `run-check`
21. CT-7: The subcommand `candidates`
22. CT-9: The subcommands `backlog` and `computed`
23. CT-8: The rules of all lake subcommands, and the gates
24. PG-1: Guard 1 and the skip-key hold
25. PG-2: v2 CI runs when the policy file changes
26. PG-3: Guard 2 and the record file `v2/skip-key-hold.toml`
27. PG-4: The Dependabot policy for v2
28. PG-5: The Dependabot policy for the root, Terraform and the Actions
29. WS-1: The caps record and its reader
30. WS-2: The weekly probe re-tests each cap
31. WS-3: The age of the skip-key hold and its bound
32. WS-4: The step of the weekly review and its condition
33. PG-6: The hold of the rapidfuzz major, tied to the caps record
34. VP-2: The import guard and psutil as a production pin
35. VP-3: The pins and the version
36. VP-4: The relock of `v2/uv.lock` with uv 0.13.7
37. VP-5: The tests of the cycle on the new lock
38. VP-6: The rename of the two import-linter options, with its two proofs
39. VP-7: The stale ignore comments and the version texts in the code
40. VP-8: The static gate of v2 on the new lock
41. WS-5: Both scripts against the real PyPI, and the static checks
42. PG-7: The check of the whole policy file
43. V1-1: The root relock and its lockstep
44. V1-2: The audit gives findings, skipped dependencies and the suppressed count as data
45. V1-3: The hold record, its void rules, the baseline match and the HELD block
46. V1-4: The weekly audit applies a hold
47. V1-5: The 27 filelock entries, the pillow entry and the header note
48. V1-6: The hold record of `space-production`
49. DC-1: The amendment of v2 ADR-017
50. DC-2: The amendment of v2 ADR-020
51. DC-3: Four procedures in deploy.md
52. DC-4: Two rules in v2/AGENTS.md
53. DC-5: The document texts that name a huggingface-hub version
54. DC-6: The gates over the v2 documents
55. DC-7: The check of the policy file's comments
56. DC-8: The ADR-075 amendment, and line 92 of SECURITY.md
57. DC-10: TODO.md, the last document edit
58. VF-1: The light gates, and the record of each red run
59. VF-2: The lock diffs and the key part
60. VF-3: The final review, and the staged tree that the proofs name
61. VF-4: The v1 audits, and BLOCKED for the 27 filelock entries
62. VF-5: The full default tier on the Mac Mini
63. VF-6: The live HF tiers on the test image
64. VF-7: The rehearsal folder on the Mac: its trees and its scripts
65. VF-8: The rehearsal, steps 1 to 8
66. VF-9: The read-only proofs on the live Mac lake
67. VF-10: The A/B implementation review

Phase B starts here.

68. VF-11: The one commit
69. VF-12: Push, pull request, checks and squash merge
70. VF-13: The checks of `main`
71. VF-14: The Dependabot jobs, and the old pull requests
72. VF-15: The dismissal of the 28 alerts
73. VF-16: The weekly review, one real run
74. VF-17: mlflow-skinny on Databricks: four tasks and the load probe (not run: the owner's decision O9)
75. VF-18: The deploy to the Mac Mini
76. VF-19: The first nightly, and the removal of `dep2`
77. VF-20: The first Friday run, and the end of the cycle

Phase C starts when the owner has approved revision 10. FX-1 to FX-7 run beside VF-19 and VF-20, which wait for
dates. VF-17 does not run (O9). FX-8 Step 2, the deploy of 0.4.3, waits for VF-19 Step 4.

78. FX-1: The tests of D13, seen red
79. FX-2: The fix in the tool
80. FX-3: The version, the lock and the documents
81. FX-4: The checks of the tree on the AI-PC
82. FX-5: The proof at the size of the live lake
83. FX-6: The staged tree and the reviews of the implementation
84. FX-7: The second commit, its pull request and its squash merge
85. FX-8: After the second merge

## Plan decisions

The spec leaves these points open, and the plan decides them. Each has the mark `(PA:<slug>)` at its step. A reviewer
checks each one as a decision of the plan.

| Mark | Tasks | Spec item | The plan decides | Reason |
| --- | --- | --- | --- | --- |
| `(PA:absent-relation)` | CT-5 | D11 (`state`, part 5) | An absent dbt relation is an error, and the message names each absent relation. | Two states with the same gap would compare equal. |
| `(PA:all-pairs)` | CT-9 | D11 (`backlog` prints the number of all pairs), D9 step 7 | All pairs is each pair that has a visit record, that a step would visit, or that is of kind 4. | A kind 4 pair can have no visit and no discovery yet, because its SPADL rows do not exist. Without the last part, the sum of the kinds could be larger than the whole. |
| `(PA:authlib-check)` | DC-3 | T7 and D10, second procedure | The runbook gives the owner a command that prints True or False for the client secret, and then the value of OPENID_PROVIDER_URL. It says that Hugging Face sets the secret in the Space only and that the runbook knows no terminal there. On False, another issuer or a value that cannot be read, there is no deploy and the owner decides. | The spec names the two values to check, but no way to read them, no place for the read and no result rule. |
| `(PA:cap-comment-tests)` | WS-1, PG-6 | D3 (the caps file) | The comment of each record in v2/dependency-caps.toml names the tests of test_dependabot_policy.py that name the capped package. PG-6 lists the names, and the comment of the rapidfuzz ignore item points to that comment. | The message of the probe names only the record and the ignore item. The person who ends a cap must also find the tests. |
| `(PA:caps-module)` | WS-1, PG-6 | D3 (the loader of the caps file) | PG-6 reads the caps with `load_caps` of v2/scripts/dependency_caps.py and plans them with `plan_caps` of v2/scripts/cve_blockers.py. | weekly-scripts owns the module and this amendment; PG-6 only uses the names. |
| `(PA:close-683)` | VF-14 | D9 step 3, D5 | Pull request #683 is closed with group a, the superseded ones. | The root relock of D5 takes this update or a newer one, and the list of D9 step 3 does not name #683 in a group. |
| `(PA:collect-mark)` | VT-13 | D12 (the guard collects "with the mark `hf`") | The guard collects one time, with `-m hf`. It does not collect one time for each tier mark. | Pytest imports each test file before it applies a mark, so each mark gives the same imports. Exit 0 shows that no import failed, and that the folder holds one test or more with the mark `hf`. It does not show each tier: VF-6 Step 8 checks both counts. A second collection adds 25 s to 40 s to the default tier on each system. |
| `(PA:copy-lines)` | VT-13 | D12 (the guard copies what the `COPY` lines take) | The guard reads the `COPY` lines of the staged Dockerfile with a small reader of its own: the source words, then a target that starts with `./`. A `COPY` line with an option, or with another target, fails the guard. It reads no other instruction. | The job Dockerfile has six `COPY` lines, all of this one form. A Dockerfile parser is a new dependency. An unknown form must not pass in silence. |
| `(PA:commit-scan)` | VP-7, DC-3, VF-1, VF-3 | D1 (the one commit) and section 5.1; the spec names no scan of the changed files | VF-1 Step 1 runs every hook of .pre-commit-config.yaml on each changed and new file of the cycle before the gates, and VF-3 Step 3 runs them again on the staged tree before the tree is recorded. A reported line that holds no secret gets the allowlist comment, also a line of main in a file that the cycle changes (VT-11 Step 2, VP-7 Step 8, DC-3 Step 10). | This clone has no pre-commit hook, and the CI secret scan ends with exit 0 on a reported line. Without the steps, no check reads the changed files before the push to a public repository, and a clone with the hook would refuse the commit after the proofs. The early run keeps a change that a hook asks for before the gates, so the tree rule does not repeat them for it. |
| `(PA:definition-install)` | VF-18 | D9 step 7, section 6 | When `doctor` names `schedule.task` or `service.web` as stale after the deploy, the plan installs that definition again. Each of the two installs has its own gate step and its own action step. | The spec does not name this action. It changes an OS task or service of the live install, so it needs its own yes, and `doctor` stays red without it. |
| `(PA:delete-file-path)` | CT-4 | D11 (`paths` resolves a relative path as the cleanup does) | A relative path of ducklake_delete_file gets the rule of a data file. | catalog/cleanup.py does not read ducklake_delete_file, so it gives no rule for it. |
| `(PA:docs-extra)` | DC-8 | D10, the list of documents | DC-8 Step 8 reads docs/c4/architecture.dsl:34 and :98 and changes neither. If V1-4 made HELD a member of Outcome, line 34 is corrected and docs/c4/architecture.html is rendered again. | The two lines describe the audit that D8 changes, and D10 does not list them. Both stay true while HELD is outside Outcome. |
| `(PA:entry-probe)` | V1-5 | D6, section 5.1 | V1-5 Step 6 probes the 27 entries with the scratch harness on a copy of the lock, and each entry gets a 'VERIFIED <day>' sentence. It does not replace the two BLOCKED reads in VF-4 and VF-16. | The entries of the file carry that sentence, and the previous cycle proved entries the same way. |
| `(PA:exit-codes)` | CT-2 | D11 (the spec names no exit code of the tool) | The tool exits 0 for no difference, 1 for a difference or a path outside the folder, and 2 for an error that `main` catches. An error that `main` does not catch ends with a traceback and exit 1, and a caller that accepts exit 1 reads the result lines too. | The script imports `duckdb` for types only (D11: the package and the standard library), so `main` cannot name `duckdb.Error`. A traceback is loud and holds no result line, so no pass rule takes it for a result. |
| `(PA:final-review)` | VF-3 | 5.1, D9 step 1 | The skill `mad-scientist-skills:final-review` runs inline before the tree is staged for the proofs on the Mac. | It is the owner's standing gate before a commit. A fix after the proofs on the Mac repeats them, so the review comes first. |
| `(PA:helper-read)` | VT-13 | D12 (the fix: the read at the build of a `HelperWorld`) | helperkit gets the function release_helper(), which reads the file at each call, and HelperWorld calls it. The constant HELPER_BYTES is removed; no other file uses it. | One place reads the file. A cache would add state for a file of a few kilobytes. |
| `(PA:hold-final-line)` | V1-4 | D8, the final line names each held target | A failed run prints the held note as its last line, after the explanation paragraphs of today. | A failed run of today has no single final line, so the spec leaves the place open. |
| `(PA:hold-record-keys)` | PG-3 | D2 item 4 (the content of v2/skip-key-hold.toml) | The file has two top-level keys: `recorded` (a TOML date) and the table `[versions]` (normalized library name to version text). | The spec fixes the content but not the keys. held_versions.py (WS-3) reads the same keys. |
| `(PA:hub-pin-check)` | V1-1 | D5, R7 | V1-1 Step 4 checks that huggingface-hub==2.4.0 of cve-blocker-review.yml still equals the root lock. No edit. | A comment in that workflow asks for the check at each move of uv.lock. The spec does not name it. |
| `(PA:import-scan-shared)` | VP-2 | P4 (b), the guard of the imports | third_party_imports moves from v2/tests/unit/test_cve_blockers.py to v2/tests/support/sourcekit.py. It also reads the literal name of an import_module call; a relative name does not count. | The spec does not name this small refactor. Without it the tree would have two import scans that can differ. |
| `(PA:limit-end-condition)` | PG-4 | D4 and P13 (the limit of 10 has no end condition) | The comment of the limit says that it ends when the owner sets another limit. | The limit is a standing value. DC-7 checks an end condition for each change. |
| `(PA:local-uv-check)` | VP-4 | Section 8, first item; D3, the relock with uv 0.13.7 | The local uv 0.9.28 runs the read-only uv lock --check one time. A failure goes to the owner. | uv sync --frozen does not compare the lock with pyproject.toml. Both HF Dockerfiles pin uv 0.9.28, and deploy/local.py installs with uv sync --locked, which makes that comparison. |
| `(PA:nameless-item)` | PG-1 | D2 item 3 (the name match of an ignore item) | An ignore item with no `dependency-name` counts as a match for each package, so it turns Guard 1 red. One planted case covers it. | The spec does not say what such an item does. The strict reading protects the security updates. |
| `(PA:one-kind)` | CT-9 | D9 step 7 (the four kinds) | A pair has one record, with the first kind that fits, in the order 1 to 4. | Kind 4 can overlap the others. With one kind for each pair, the four counts add up to the backlog. |
| `(PA:one-thread)` | CT-4 | D11 (`state`, part 5) | The tool opens each lake with one DuckDB thread. | fct_tracking_metrics holds an avg over doubles and an arg_max, which can depend on the order in which the rows reach them. One thread makes two reads of one published version equal. It does not make part 5 independent of the stored row order: where equal rows are stored in another order, the last digits of mean_controlled_fraction can differ, and modal_position can differ where two labels of a player tie for the highest count (revision 6). |
| `(PA:one-version-group)` | PG-4 | D4 ('one version group'; its test list names only the keys of that group) | The policy test also fails when the /v2 entry has a second version-update group. | This is the direct reading of 'one version group'. A second group would split the weekly pull request with no red test. |
| `(PA:partial-ignores)` | VP-7 | R8 and D3, the ignore comments of arrow.py | If pyright reports only reportUnknownVariableType as unnecessary at sort_by, write_table or read_table, the task records it and changes nothing. | D3 names two stale comments only. The other four comments are still needed for reportUnknownMemberType. |
| `(PA:planted-in-memory)` | conventions | 5.1, planted edits 'in a scratch copy' of the policy file and of the lock | Each planted case is a permanent test that edits a fresh parse of the policy file, or the text of the lock, in memory. There is no scratch copy on disk. | The cases run again in each v2 CI run, and no planted text reaches the working tree. All nine Guard 1 cases and both Guard 2 cases of the spec are covered. |
| `(PA:reached-lock-class)` | V1-5 | D6, the justification of an entry | The five entries whose lock class the v1 dependencies use (CVE-2026-144405, 144384, 144389, 144339, 144334) say so, name what the attack or fault needs, and mark the sentence about the accounts of the v1 processes as 'Inferred, not verified'. | The repository does not prove under which accounts the v1 processes run. An entry must not state an inference as a fact. |
| `(PA:record-day)` | PG-3 | D2 item 4 (the date of the record) | `recorded` is the real day on which the file is written, and later the day of the last change of the record. | The spec gives no day for this file. (The mark hold-record-day, now in the spec, is about the record of D8.) |
| `(PA:registry-pin)` | V1-6 | D8, tests | One more test pins the real registry: the one key space-production, the form of the sha256, the reference, the expiry 2027-03-25 and a baseline that is not empty. It reads no clock. | It is the failing test for the record, and it makes each change of a hold visible in a diff (ADR-075). |
| `(PA:run-check-verdicts)` | CT-6 | D11 (`run-check`), 5.2 (the checks of a run) | run-check exits 0 when the run could be read, and prints three verdict lines. A run with no visit prints `no compute: no (the run recorded no visit)`. | The steps of 5.2 need different lines, and one step expects a compute. A check must not pass on nothing. |
| `(PA:schema-tool)` | PG-7 | 5.1 (the policy file validates against the published JSON schema; no tool and no URL named) | PG-7 runs check-jsonschema through `uvx --exclude-newer 2026-12-18T00:00:00Z` with https://json.schemastore.org/dependabot-2.0.json, and a copy with the limit "ten" must fail. | The repository has no schema tool. The date keeps the 7-day wait for the tool too. Neither the tool nor the URL was tried, so the step stops and reports when one does not answer. |
| `(PA:secret-pragma)` | V1-6 | D8, the recorded sha256 | The sha256 line carries '# pragma: allowlist secret', and V1-6 Step 10 runs detect-secrets 1.5.0 on the changed files of the part. | detect-secrets reports a quoted 64-digit hex text. A clone with the pre-commit hook refuses such a commit; this clone has no hook, so the step and VF-3 Step 3 find it. |
| `(PA:stage-walk)` | VT-13 | D12 (the guard makes the job stage of the real tree) | The guard walks the files of the `v2` tree in which the test runs, and it keeps each file for which `_stage_path("job", ...)` gives a target. It does not call `_stage`. It leaves out each top entry whose name starts with a dot. | `_stage` reads a git archive, and the tier copy on the Mac Mini is no git checkout. The entries with a dot are the environment and the tool caches, which the path rule leaves out too. A walk can copy an untracked file below a staged folder; the fresh checkout of v2 CI has none. |
| `(PA:state-columns)` | CT-5 | D11 (the plan lists the columns that depend on the run) | Link tables leave out run_id, linked_at and batch_id. The review queue leaves out run_id and queued_at. The pointers leave out run_id and updated_at. | These columns change with each run. An automatic batch id holds the run id. |
| `(PA:stub-texts)` | VP-7 | D3, 'the two texts about the stubs' in v2/src/lakehouse/bronze/arrow.py | The two texts are the module docstring and the reason at pq.write_table ('use_dictionary typed as bool'). Both are corrected. | The spec does not say which texts it means. These two are the ones that the stubs 26.0.1.20261216 make false. |
| `(PA:t1-secrets-hook)` | VT-11 | Section 5.1, checks on the AI-PC | VT-11 Step 2 runs detect-secrets-hook 1.5.0 on each changed and new file below v2/tests, with the file list from git, and VP-4 Step 1 repeats it before the hashes of the test files are recorded. A reported synthetic value gets the comment pragma: allowlist secret. | detect-secrets reports base64 and hex texts such as these fixtures, and lines of main in four test files that the part changes. This clone has no pre-commit hook, and the CI step ends with exit 0 on a reported line, so only a step of the plan finds such a line early. A list from git cannot leave out a file, and a comment that comes after the hash record would make the proof of VP-5 Step 1 false. |
| `(PA:t3b-run-sql)` | VT-4 | D3 T3 (b): the test asserts first that each failure is reported when dbt creates the relation and not at the contract check | The test removes target/run before the second build. It asserts that dbt wrote the SQL file of each failed model there, together with the error class (Binder Error, Conversion Error). | dbt writes that file after the contract check and just before it sends the SQL. The spec gives no method. This was read in the source and not run; VT-4 Step 3 is the probe. |
| `(PA:t5-red-text)` | VT-8 | D3 T5 and R8, the false fresh ledger | The expected red result of the acquisition test on the code of today is LeaseLostError (names lease generation None), not a missing error. | With a failure that persists, Lease.acquire commits generation 1 and stops at its own re-read of the ledger. The design of the fix does not change. |
| `(PA:test-kits)` | VT-6, VT-8 | D3, tests that the cycle adds | Two helper modules that the spec does not name: v2/tests/support/oidckit.py and v2/tests/support/ledgerkit.py. | They follow the pattern of the present kits. Two test files need the fake hub client, and a test file must not import from another test file. |
| `(PA:three-proofs)` | DC-3 | D10, D11, P12 | The runbook asks for all three proofs (static-part, candidates, the rehearsal lake) for a bump of any of the named libraries. | The spec does not say which library needs which proof. This is the strict reading of D10 and P12. |
| `(PA:tier-no-os-tests)` | VF-5 | 5.1 | The full tier on the Mac Mini runs without `LAKEHOUSE_OS_TESTS`. | Those tests install a real OS task on the live machine, and v2 CI runs them. |
| `(PA:transitive-hold)` | VP-4 | D3, the relock command; 5.1, the lock diff of the 23 packages | If another transitive package of R6 has a newer release at the relock, the relock starts again from the lock of main with one more --upgrade-package <name>==<version of R6>. | The spec holds botocore only, but it asks for the exact diff of R6 and for no release inside the 7-day wait. |
| `(PA:uv-trial)` | VP-1 | Section 8, second item (how uv 0.13.7 runs on this machine) | The scratch copy gets the project version 0.4.2 before the trial relock, and exactly one line of the lock may change. | uv can leave the lock of an unchanged project as it is, so equal files would prove nothing about the format that it writes. |
| `(PA:weekly-details)` | WS-1, WS-2, WS-3 | D2 item 8 and D3 (details that the spec leaves open) | --only probes no cap and does not read the caps file. An absent, unparsable or empty caps file ends main with exit 1 before any resolve. The ended-cap message of a transitive cap names the record only. The locked version comes from v2/skip-key-hold.toml, and a recorded version that is not a final release is an error. Versions compare with the zeros at the end dropped, and a version with no post number has the key -1. A yanked capped version is still a release, and its age still counts. The re-key note prints one time after the list of failures. | The spec does not state these cases. A recorded version that is not a final release has no place in the order of releases, so its days behind cannot be computed. |

## Review Focus

**The v2 tests (VT)**

- T2 pins Latin names of normal length: no name without a trigram or in a non-Latin script, and no midfielder text.
- T5 plants the final error in a fake: no test runs the real `hf_hub_download` on HTTP 403, 429 or 5xx.
- T3 covers a failed model, not a failed DuckLake commit ("Exceeded the maximum retry count of 10").
- A test file that needs a missing file at import on one system only: the guard of VT-13 runs on the system of the
  test run, and the job image is Linux. v2 CI runs it on three systems.
- An untracked file below `tests/` that an import needs: the guard of VT-13 is green on that machine, and red in CI.
- A package that only the job image lacks: the guard of VT-13 uses the environment of the test run. VF-6 shows it.
- A `RUN` line of the job Dockerfile that removes or moves a file: the guard of VT-13 reads the `COPY` lines only.

**The v2 pins (VP)**

- An import that the scan does not see: `import_module` with a non-literal name, `__import__`, an import in `v2/dbt`.
- A table entry that stays after its last import has gone, or after its package got a pin: the guard stays green.
- A uv newer than 0.13.7: `v2-ci.yml` pins no uv version, so the first CI run is its first read of the new lock.

**The policy and its guards (PG)**

- A new Dependabot key (for example `multi-ecosystem-groups`) that changes which entry opens pull requests for `/v2`.
- An install that does not take its versions from `v2/uv.lock`: it can re-key with a green Guard 2.
- The path match of `entries_for` against Dependabot's own: `fnmatch` lets `*` match `/`, and no test compares them.

**The weekly scripts (WS)**

- uv prints "No solution found" for an unrelated conflict (a yanked exact pin), so an ended cap reads as `BLOCKED`.
- The cap of a skip-key library ends (pandas 3): only `ends_when` says that the bump itself needs a re-key cycle.
- PyPI answers with a redirect (no test checks the scheme of its target) or an old copy, which gives too few days.

**The v1 side (V1)**

- An audit that reports a held package under another normalised name marks each of its findings as "NEW".
- mlflow-skinny 3.18.2 adds python-multipart to `analytics` on serverless; D9 step 6 is the first install proof.
- The five entries of a "reached" lock class rest on an inferred sentence about the accounts of the v1 processes.
- A pin with a marker gives another finding list on Windows; only V1-6 Step 4 records it, and no test covers it.

**The compare tool (CT)**

- A run-end merge of small files can change the row order, so part 5 of `fct_tracking_metrics`, with no lock fault.
- A changed live StatsBomb listing between two runs changes part 3 (`statsbomb_matches`) with no fault of a library.
- An encrypted lake with real compute output: `state`, `backlog` and `computed` read one first in the rehearsal.
- A provider that stores a player under a column that does not end with `_key`: `computed` gives a false finding.

**The documents (DC)**

- A later rename of a `deploy.md` heading: no test reads the pointers in `v2/scripts`, `v2/tests` and `.github`.
- A runbook command that the tool or the CLI refuses: `test_docs_install.py` parses only `troubleshooting.md`.
- A document edit under `v2/` after VF-3: it changes the `v2` tree id, and the proofs then no longer hold.

**The verification and Phase B (VF)**

- The Run button starts a live run between two rehearsal steps: `guard` checks only at the start of a step.
- `main` moves under `v2/` before the merge: v2 CI is green, and only VF-18 Step 1 stops the deploy.
- The tool prints a line in a new form: the pass rules of `rehearsal.sh` read text lines, and no test joins the two.
- A nightly that fails before its first visit: `computed` has nothing to judge, and only VF-19 Step 2 shows it.

## Conventions of the areas

### The v2 tests (VT)

- Each command runs in Git Bash from `v2/`, if the step names no other folder. Set the variables again in each call:
  `E='env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk'`,
  `S=D:/Temp/claude-skunk/scratch/dep2` and `V2="$E uv run --frozen"`.
- `v2/pyproject.toml` and `v2/uv.lock` stay those of `main` at `170d0e61` for this whole part, and `v2/.venv` holds
  the versions of that lock (VP-1). No pin moves before VT-12 is done. VP-5 then runs the same tests with no edit.
- Each pytest command of VT-3, VT-4, VT-5 and VT-11 runs in the background, polled every 15 to 30 seconds.
- T1, T2, T3, T4, T6 and T7 pin behaviour that is right today, so each task plants a failing case, reads the failure
  and removes the plant. T5 and P4 (a) are red on the code of today. Copy each failure text into the ledger for VF-1.

### The v2 pins (VP)

Each command runs in Git Bash from `v2/`, unless the step names another folder. The shell keeps no variable between
two calls, so write each text out in each call. "In the background" means: poll it every 15 to 30 seconds.
| Short form | Text |
| --- | --- |
| `$E` | `env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk` |
| `$V2` | `$E uv run --frozen` |
| `$R` | `D:/Temp/claude-skunk/scratch/dep2/relock` |

- **The rule for uv.** The local uv is 0.9.28, and it writes lock revision 3. So only `uvx uv@0.13.7 lock` writes
  `v2/uv.lock`, and no step has a plain `uv run`, `uv sync` or `uv lock`. The one exception is the read-only
  `uv lock --check` of VP-4 Step 6.
- From VP-2 Step 5 to VP-4 Step 3, `pyproject.toml` and `uv.lock` do not agree. `--frozen` does not compare them. Find
  each place in a file by its quoted text: earlier tasks move lines. No step needs an owner gate.

### The policy and its guards (PG)

- Set these variables in each shell call. `$V2` runs from `v2/`, `$ROOT` and each `git`, `grep` or `uvx` command from
  the repository root.
  ```bash
  E="env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk"
  V2="$E uv run --frozen"; ROOT="$E uv run --no-sync"
  ```
- This part owns each edit of `.github/dependabot.yml`, the comments included. After PG-7 no task edits it; DC-7 only
  checks it. Keep the order of the entries: `test_dependabot_only_dev_deps_grouped` reads the first `uv` entry.
- Find each place in the two `.github` files by the quoted text. A code block below a step is indented by two columns
  for the list; without them it has the columns of the file. DC-3 writes the two `deploy.md` headings that the texts
  below name, in the same cycle.
- O1 to O6 and P1 to P13 have the date 2026-12-25: the owner answered P1 to P13 with the approval of the spec.
- Each planted case of spec 5.1 is a permanent test `(PA:planted-in-memory)`. It edits a fresh parse of the policy
  file, or the text of the lock, in memory. No planted text reaches the working tree, and v2 CI runs each case again.
- A check is a function that gives a list of texts, one for each broken rule. It starts as `return []`, so that its
  planted cases are seen red. "The stub proof" is: put `return []` as its first line, run the command, remove the
  line, and run the command again. Copy the failure text of each red run into the ledger, because VF-1 reads it.

### The weekly scripts (WS)

- Run each command from `v2/` in Git Bash. A new shell sets these variables first. `$WEEKLY` is the command of the
  weekly job: `--no-project` keeps uv away from `v2/uv.lock`, so it needs no `--frozen`.
  ```bash
  S=D:/Temp/claude-skunk/scratch/dep2
  E="env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk"
  V2="$E uv run --frozen"
  WEEKLY="$E PYTHONUTF8=1 uv run --isolated --no-project --python 3.12 python"
  ```
- WS-1 to WS-4 run on the lock of `main`, with synthetic packages in their tests. WS-5 needs the new lock (VP-8). No
  task of this part has an owner gate. "Expected: written" on a test step means that the file holds each named test.
- Find each place of `test_cve_blockers.py` and `cve-blocker-review.yml` by the quoted text; the line numbers are
  those of `170d0e61`. "Import guard" is `test_the_probe_imports_only_the_standard_library` of `test_cve_blockers.py`.
  VP-2 later moves `third_party_imports` out of that file; the tuple of script names of the guard stays there.

### The v1 side (V1)

Each command runs from the repository root in Git Bash. The shell keeps no variable, so set both in each call:

```bash
E="env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk"
S=D:/Temp/claude-skunk/scratch/dep2
```

- Use `$E uv run --no-sync`: a plain `uv run` removes the CI extras. The one sync is V1-1 Step 5. `AUDIT_TESTS` means
  `$E uv run --no-sync pytest src/tests/test_audit_resolutions.py -q`.
- "(background)": the command can take more than 30 seconds. Poll it every 15 to 30 seconds.
- D5: `pyproject.toml`, the wheel version 0.5.125 and each file under `src/ingestion`, `src/analytics`, `src/shared`,
  `src/workflows` and `src/evolve` do not change. This part owns each edit of `.pip-audit-ignores.yml`.

### The compare tool (CT)

- Each command runs in Git Bash from `v2/`. The shell keeps no variable between two calls, so set these in each call:
  ```bash
  E="env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk"
  T="$E uv run --frozen pytest tests/unit/test_compare_locks.py -q"
  ```
- "Run `$T`" runs the whole test file. A step names the value of `-k` that it adds. From Task CT-4 on, the file builds
  one fixture lake with a real run: run `$T` in the background, and read its output every 15 to 30 seconds.
- The order of the tasks is CT-1 to CT-7, CT-9, CT-8. CT-8 tests the subcommands `backlog` and `computed` of CT-9.
- Script = `v2/scripts/compare_locks.py`. Test file = `v2/tests/unit/test_compare_locks.py`. In the tests, `SCRIPT` is
  `load_script("compare_locks")`.
- ruff and strict pyright check the script. It holds no `assert` (S101). A SQL text with a name in it carries `# noqa:
  S608 - <reason>`. The tool writes to its stream `out`, never with `print`.
- No step reads or prints a secret value. Each fixture stays synthetic or public. The names of persons are invented.

### The documents (DC)

- Each call that runs uv sets
  `E="env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk"` and runs
  from `v2/`. Other commands run from the repository root.
- The tasks change prose only, so no task has a red run or an owner gate. DC-6 runs the two v2 gates.
- Find each place by the quoted text; a line number is that of `170d0e61`. `<file>` is the file of the task. A table
  of points gives what a text must state, with the facts of the cited spec item. Each amendment cites the spec.
- 2026-12-25 is the date of O1 to O6. For a P decision write the day of the owner's answer (the ledger has it). When
  the owner chose an alternative of a P decision, change each sentence that states it.
- **The prose check** of `F` reads the added lines only. Expected: no line, then `0` (no em dash). `v2/AGENTS.md`,
  `SECURITY.md` and `TODO.md` hold one line for each entry, so only the second command applies to them. A line is
  measured without the comment `<!-- pragma: allowlist secret -->` at its end (DC-3).
  ```bash
  git diff HEAD -U0 -- "$F" | grep '^+' | grep -v '^+++' | sed 's/ *<!-- pragma: allowlist secret -->$//' | awk 'length($0) > 119'
  git diff HEAD -U0 -- "$F" | grep '^+' | grep -c "$(printf '\342\200\224')"
  ```

### The verification and Phase B (VF)

**Phases.** Phase A is VF-1 to VF-10: the proofs of one staged tree. Phase B (D9) starts with VF-11, the commit gate.
```bash
REPO=/d/Development/karstenskyt__luxury-lakehouse-skunk; S=/d/Temp/claude-skunk/scratch/dep2; MACDIR=$S/mac
PFX="env UV_CACHE_DIR=D:/Temp/claude-skunk/uv-cache TMP=D:/Temp/claude-skunk TEMP=D:/Temp/claude-skunk"
V2="$PFX uv run --frozen"; ROOT="$PFX uv run --no-sync"   # $V2 runs from v2/, $ROOT from the repository root
H=karsten@192.168.68.59; MAC="ssh $H"; I=/Volumes/Development/lakehouse; D=$I/dep2; T=$I/tier/dep2-tier
GH=repos/karsten-s-nielsen/luxury-lakehouse
```
- Set these in each shell. `TREE` is the git tree id of the staged working copy, and `V2TREE` is
  `git rev-parse "$TREE:v2"` (VF-3). The ledger is
  `.superpowers/sdd/2026-12-25-dependabot-resolution-plan/progress.md`. It records each done step: no box of this
  plan is ticked, because the plan is in `TREE`. No script goes into the repository.
- `I` is the live install. A block "on the Mac" goes to `$MAC '/bin/bash -s'` by a quoted here-doc.
- **The tree rule** is the one repeat rule. After a change of a file, stage again (VF-3 Step 3). A change of the `v2`
  tree before the commit, or before an amend, repeats VF-1, VF-2 and VF-5 to VF-9, also when the change is small. A
  merge commit with another `v2` tree repeats VF-7 to VF-9 only (D9 step 7). A change of no file under `v2/` repeats
  only the checks that read the changed files:
  | Changed files | Repeat |
  | --- | --- |
  | the root `uv.lock` or `pyproject.toml` | VF-1 Step 6, VF-2 Step 1, VF-4 |
  | `src/`, `scripts/`, `hf_taipy_app/`, `terraform/`, `.pip-audit-ignores.yml`, `.pre-commit-config.yaml` | VF-1 Step 6, VF-4 |
  | `.github/` | VF-1 Steps 5 and 6, VF-5; for `dependabot.yml` also the schema check of PG-7 |
  | a document only (`docs/`, `TODO.md`, `SECURITY.md`) | the check steps of its DC task |
  | the plan or the spec of this cycle | no check of a task reads them: VF-3 Step 3 only, which scans them again |
- **The repeat rule on the Mac.** A repeat inside `dep2` and `tier/dep2-tier/` needs no new gate. Before a repeat of
  VF-7 to VF-9: list `dep2`; rename `out` to `out-<first 8 digits of the old V2TREE>` (then `-2`); remove only
  `branch`, `lake`, `lake-restricted`, `config`, `tmp` and each `__pycache__` under `main/v2/src`. Before a
  repeat of VF-5 after a red tier: `tier/dep2-tier` is still there, so do VF-5 Step 7 first (save the log, list
  the folder, remove it).
- **The check before a Mac write.** Each step that writes or removes on the Mac Mini first runs the check of
  VF-5 Step 3 (no process line, and not from 07:30Z to the end of the nightly), or `guard` when `env.sh` is on
  the Mac. Hours can lie between two steps, so the check of an earlier step does not count.
- Each "OWNER GATE" needs its own yes, dated in the ledger; a repeat of an upload, a job, an amend or a push needs a
  new one. One message can hold more than one numbered gate question. A gate with "only" in its title is asked only
  when its condition holds; else the ledger says "not needed", and its action step is left out.
- A result that is not the "Expected:" text stops the task and goes to the owner before any fix. "(bg)" marks a
  command that runs in the background, because it can take more than 30 seconds.

---

## Phase A: on the branch, before the commit

### Task VP-1: Try uv 0.13.7 and record the state of `main` (D3, R8, section 8)
**Files:** none of the repository. Create in `$R/`: `v2-uv.lock.base`, `trial/pyproject.toml`, `trial/uv.lock`,
`il217.txt`.
**Interfaces:** Consumes: `v2/pyproject.toml` and `v2/uv.lock` at `170d0e61` (revision 5, 167 packages). Produces:
`$R/v2-uv.lock.base` (VP-3, VP-4); `$R/il217.txt` (VP-6); a `v2/.venv` with the lock of `main`; the proof that uv
0.13.7 writes the lock format of `main` here. This probe is the first task of the plan (section 8). No failing test.
- [ ] **Step 1: Copy the two files of `main`.** From the repository root: `git show 170d0e61:v2/uv.lock` to
  `$R/v2-uv.lock.base` and `$R/trial/uv.lock`; `git show 170d0e61:v2/pyproject.toml` to `$R/trial/pyproject.toml`.
  Expected: `sed -n 2p "$R/v2-uv.lock.base"` prints `revision = 5`.
- [ ] **Step 2: Start uv 0.13.7,** in the background: `$E uvx uv@0.13.7 --version` (it downloads uv from PyPI).
  Expected: the line starts with `uv 0.13.7`. If it fails, stop and tell the owner: no other uv was tried.
- [ ] **Step 3: Relock the trial copy with one changed line** `(PA:uv-trial)`, in the background, because uv can leave
  the lock of an unchanged project as it is. In `$R/trial`: change the version `0.4.1` to `0.4.2` in `pyproject.toml`,
  run `$E uvx uv@0.13.7 lock`, then `diff ../v2-uv.lock.base uv.lock`. Expected: the lock command exits 0, and one
  line differs, the version of `lakehouse`. Any other difference stops the task and goes to the owner.
- [ ] **Step 4: Sync the environment to the lock of `main`,** in the background: `$E uv sync --frozen`. Expected: exit
  0, and `git status --short uv.lock` prints nothing.
- [ ] **Step 5: Record import-linter 2.17 with the old option names.** `$V2 lint-imports --no-cache > "$R/il217.txt"`.
  Expected (R8): `Contracts: 6 kept, 0 broken.`, and `KEPT (14 ignored imports)` for the Taipy and Flask contract,
  `KEPT (1 ignored import)` for boto3, `KEPT (5 ignored imports)` for huggingface_hub.

### Task VT-1: Two stored raw objects of the old libraries (D3 T1, R8)
**Files:** Modify (Test) `v2/tests/unit/test_raw_encryption.py` (after `_MARKER`, line 17, and at the end).
**Interfaces:** Consumes: `RawArchive.read` and `.store`, `raw_key`, `decrypt_raw(blob, key)`; `_storage` and `_KEY`
of the file. Produces: `_GOLDEN_PAYLOAD`, `_GOLDEN_KEYED`, `_GOLDEN_PLAIN`, and three test functions (four cases).
- [ ] **Step 1: Confirm the start state.** `git diff --stat 170d0e61 -- pyproject.toml uv.lock`, then print
  `importlib.metadata.version` of the packages below with `$V2 python -c`. Expected: no diff, and cryptography 50.0.2,
  zstandard 0.25.0, rapidfuzz 3.14.6, scikit-learn 1.9.1, sparse-dot-topn 1.2.0, dbt-duckdb 1.11.1, authlib 1.9.1,
  filelock 4.3.3, huggingface-hub 2.4.0. Another version stops the part.
- [ ] **Step 2: Write the tests with empty objects and watch them fail.** The two objects start as `""`.
  `_GOLDEN_PAYLOAD` is 60 lines `{"frame": <n>, "x": <n*37%10007>, "y": <n*91%6803>}`, `n` from 0 to 59, joined with
  `\n` and encoded. A comment names the two libraries and their versions, says that the text is base64 because
  `.gitattributes` normalises line ends, and forbids a new record with newer libraries. The helper
  `_golden_lake(tmp_path, blob) -> tuple[LocalStorage, str]` puts `blob` at `raw_key(<sha256 of the payload>)` in the
  lake and returns that sha256.

  | Test | Asserts |
  | --- | --- |
  | `test_a_stored_object_of_the_old_libraries_reads[keyed, plain]` | `RawArchive.read` returns the payload, with `_KEY` for the keyed object and no key for the plain one |
  | `test_a_changed_byte_of_a_keyed_object_is_refused` | byte 12 (the first after the nonce) XOR 1 gives `InvalidTag` |
  | `test_decrypt_raw_gives_the_zstd_frame_of_the_old_libraries` | the frame decompresses to the payload |

  Run `$V2 pytest tests/unit/test_raw_encryption.py -q`. Expected: 4 failed (on the empty objects), 5 passed.
- [ ] **Step 3: Write the two objects with the libraries of `main`.** A `$V2 python -` heredoc builds one
  `Delivery.received` (skillcorner, pining, `m1`, tracking, the payload, public, no change signal, 2026-01-01 UTC),
  stores it with the product's `RawArchive.store`, with `_KEY` and then with no key, and prints each stored blob in
  base64 pieces of 72 characters. Put the two constants in the file. Expected: each line of them has the comment `#
  pragma: allowlist secret`, and the command of Step 2 gives 9 passed.
- [ ] **Step 4: Plant a failure:** one changed character in the middle of `_GOLDEN_KEYED`. Expected: the `keyed` case
  and the `decrypt_raw` test fail with `InvalidTag`. With the plant removed: 9 passed.

### Task VT-2: The name matching, pinned near each threshold (D3 T2, R8)
**Files:** Create (Test) `v2/tests/unit/test_resolve_golden.py`.
**Interfaces:** Consumes, from `lakehouse.resolve`: `top_pairs`, `score_candidate`, `match_names`,
`player_candidates`, `team_candidates`, `competition_candidates`, `match_candidates(records, team_clusters)`,
`EntityRecord`, `RecordRef`, `Candidate`. Produces: the file with 20 cases. It imports no helper of
`v2/tests/support`, so VT-12 can put it on the tree of `main`. Its docstring says: never record the values again to
make a bump green; a difference goes to the owner.
- [ ] **Step 1: Write the score tests and run them.** `_BASE = "marek testovianov"` has 17 characters, so the score
  for `k` added characters is `100 * 34 / (34 + k)`, to 4 decimals. `_record(provider, native, name, **fields)` makes
  an `EntityRecord` with the key 1. The two `_RUNNER_UP_*` constants start as 0.0 and are compared at full precision.

  | Test | Asserts |
  | --- | --- |
  | `test_score_candidate_near_each_layer_threshold` (8 cases) | `_BASE` against `_BASE + "x" * k`: 3: 91.8919, 4: 89.4737, 8: 80.9524, 9: 79.0698, 11: 75.5556, 12: 73.913, 14: 70.8333, 15: 69.3878 |
  | `test_match_names_keeps_a_pair_above_70_and_drops_one_below` | `x * 15` alone gives an empty list; `x * 14` (id `b`) and `x * 15` (id `c`) give only `b`, 70.8333, `_RUNNER_UP_BELOW` |
  | `test_a_tie_stores_the_winner_rounded_and_the_rival_unrounded` | `x * 14` (`b`) and `y * 14` (`c`) give `b`, 70.8333, `_RUNNER_UP_TIE`, and the runner-up is larger than the score |
  | `test_the_team_cutoff_of_a_match` | same day, `_BASE` against `Harbour City`, no clusters: `x * 14` gives 82.5 in layer 2, and 82.5 in layer 3 with home and away swapped; `x * 15` gives no candidate in either order |

  Run `$V2 pytest tests/unit/test_resolve_golden.py -q`. Expected: 9 passed, 2 failed (the two `match_names` tests, on
  the runner-up). Another result for a computed value is a finding: stop.
- [ ] **Step 2: Write the pair search tests** with an empty record `_PAIRS` for each of 0.4, 0.3 and 0.25.
  `_pairs(threshold, *, top_n=5) -> dict[tuple[int, int], float]` calls `top_pairs(_LEFT, _RIGHT, ...)` with
  `ngram_size=3`. `_LEFT` is the stems, and `_RIGHT` is `stem[:kept] + mark * (len(stem) - kept)` for each kept value:
  ```python
  _STEMS: Final = ("anton beispielmann", "bogdan musterovics", "carlos ejemplarezz", "dmitri primerenkov")
  _KEPT: Final = ((17, 16, 15, 14, 13, 11), (15, 14, 13, 12), (15, 13, 11), (14, 12, 10))  # one row for each stem
  _MARKS: Final = "qwxzjkvyh0123456"  # one letter for each of the 16 variants, in order
  ```

  | Test | Asserts |
  | --- | --- |
  | `test_the_name_lists_reach_each_threshold_and_hold_no_large_tie` | the pairs at 0.4 are a true subset of those at 0.3, and these of those at 0.25; at 0.01 with `top_n=16` each stem has values, and no value (6 decimals) comes more than 5 times |
  | `test_top_pairs_finds_the_recorded_pairs[0.4, 0.3, 0.25]` | the set of index pairs equals the record, and each similarity is equal within `abs=1e-6, rel=0` |

  Run the command of Step 1 with `-k "name_lists"`, before any value is recorded. Expected: 1 passed. On the lock of
  `main` these lists give 9, 12 and 13 pairs (tried in memory on 2026-12-25; the lists of the plan draft gave 9, 12
  and 12, so 0.25 decided no pair). If a threshold decides no pair, change only numbers of `_KEPT`, each to a value
  from 9 to 17 that its row does not hold.
- [ ] **Step 3: Write the tests of the four candidate functions** on this record set, in this order. The position
  texts are only those whose group is right today: no text with "midfield" and no code `MF` (D3 T2, section 7).

  | Records | Provider | Rows (id: fields) |
  | --- | --- | --- |
  | teams | statsbomb | t1: Northfield Rovers; t2: Eastbrook United; t3: Harbour City; t4: Lakeview Athletic; t5: `_BASE` |
  | teams | wyscout | w1: Northfield Rovers FC; w2: United Eastbrook; w3: Harbour City II; w4: Harbour Town; w5: `_BASE + "x" * 14`; w6: `_BASE + "y" * 14` |
  | teams | skillcorner | s1: Northfield; s2: Eastbrook Utd; s3: Harbour City; s4: Lakeside Athletic |
  | competitions (name, area) | statsbomb | c1: Testland Premier League, Testland; c2: Sampleland Cup, Sampleland |
  | competitions (name, area) | wyscout | c3: Premier League Testland, Testland; c4: Cup of Sampleland, Otherland |
  | players (name, birth date, team, jersey, position) | statsbomb | p1: Anton Beispielmann, 1990-03-05, Harbour City, 9, Striker; p2: Bogdan Musterovic, 1991-04-06, Lakeview Athletic, 4, Right Back; p3: Carlos Ejemplarez, 1992-05-07, Lakeview Athletic, 8, Striker; p4: Dmitri Primerenko (short name D. Primerenko), 1993-06-08, Harbour City, 1, Goalkeeper |
  | players (the same) | wyscout | q1: Anton Beispielmann, 1990-03-05, Harbour City, 9, FW; q2: Bogdan Musterovic, 1991-06-04, Eastbrook United, 14, DF; q3: Carlos Ejemplares, 1999-11-30, Eastbrook United, 18, FW; q4: Dmitry Primerenko (short name D. Primerenko), 1993-06-09, Harbour City, 1, GK; q5: Dimitri Primerenkov, 1996-01-02, Harbour City, 22, GK |
  | matches (date, home, away; the name is the id) | statsbomb | m1: 2026-01-10, Alpha, Beta, team refs t1 and t2; m2: 2026-02-10, Harbour City, Lakeview Athletic; m3: 2026-03-10, Harbour City, Lakeview Athletic |
  | matches (the same) | wyscout | n1: 2026-01-10, Gamma, Delta, team refs w1 and w2; n2: 2026-02-11, Harbour Town, Lakeside Athletic; n3: 2026-02-10, Harbour City II, Lakeview Athletic; n4: 2026-03-10, Lakeview Athletic, Harbour City |

  The clusters of the match test are a constant: t1 and w1 point to t1; t2 and w2 point to t2. `_candidates(entity) ->
  list[Row]` gives, in the order of the function and not rounded, `("<provider>:<native id>" of a, the same of b,
  score, layer, method, runner_up)`. `test_the_record_set_reaches_each_layer`: players and matches give the layers 1,
  2 and 3; competitions give 1 and 2; a team has a runner-up.
  `test_the_candidate_functions_give_the_recorded_lists[team, competition, player, match]`: each list equals
  `_CANDIDATES[entity]`, which starts empty. Run the command of Step 1. Expected: 11 passed, 9 failed (2 runner-ups, 3
  thresholds, 4 lists); `grep -inE '"mf"|midfield'` prints nothing for the file. If a layer is missing, change the
  records.
- [ ] **Step 4: Record the values with the libraries of `main`.** A `$V2 python -` heredoc imports the test module and
  prints the two runner-ups, `_pairs` of each threshold and `_candidates` of each entity at full precision. Put them
  in the constants, and run `$V2 ruff format tests/unit/test_resolve_golden.py`. Expected: `_RUNNER_UP_BELOW` is
  69.387755 (100 * 34 / 49) and `_RUNNER_UP_TIE` is 70.833333 (100 * 34 / 48), to 6 decimals; no constant is empty or
  0.0; the command of Step 1 gives 20 passed.
- [ ] **Step 5: Plant three failures, one at a time.** Add 0.00001 to one similarity; add 0.0001 to one score of
  `_CANDIDATES`; round `_RUNNER_UP_TIE` to 4 decimals. Expected: each time only the test of that constant fails. With
  the plants removed: 20 passed.

### Task VT-3: The encrypted-lake helper and two builds in sequence (D3 T3 (a), R8)
**Files:** Create `v2/tests/support/encryptedkit.py`. Modify (Test) `v2/tests/unit/test_dbt_visibility_carry.py`.
**Interfaces:** Consumes: `StubLease`, `lake_roots`; `WorkingCatalog.open`; `run_dbt`; `create_card_tables`; `create`
and `insert` (`resolve/tables.py`); `run_cleanup`; `canonical_key`; `ENCRYPTION_KEY_ENV`. Produces, for VT-4 and VT-5
(and for compare-tool, if it wants a fixture lake): `LAKE_KEY` (the value of `_KEY` of the visibility test, with the
allowlist pragma); `LAKE_ENV` (`{ENCRYPTION_KEY_ENV: LAKE_KEY}`); `DIMENSIONS`, each dimension table with the entity
of its rows: `dim_competitions` competition, `dim_matches` match, `dim_players` player, `dim_seasons` match,
`dim_teams` team; the dataclass `EncryptedLake` with `base`, `storage`, `settings`, `lease`, `cat`, `run_sql` (the
folder `w/dbt/target/run` under `base`) and the methods `build(*, project: Path | None = None) -> DbtResult`,
`rows(relation: str) -> list[str]` (the sorted `repr` of each row), `files(table: str) -> set[CanonicalKey]` (the
current data files), `scheduled() -> set[CanonicalKey]` (the files that are scheduled for deletion) and `cleanup(*,
now: datetime) -> CleanupReport`; the context manager `encrypted_lake(base, monkeypatch, *, run_id="r")`, which gives
an `EncryptedLake`; `entity_record(entity: Entity, n: int) -> dict[str, Any]`; `seed_entity_records(lake,
per_entity=12)`.
- [ ] **Step 1: Write `test_two_builds_on_an_encrypted_lake_give_the_same_relations` and watch it fail.** Seed, build,
  build again: both succeed; each table of `DIMENSIONS` has 12 rows; `rows` of each model is the same after the
  second. Run `$V2 pytest tests/unit/test_dbt_visibility_carry.py -q`. Expected: `No module named 'encryptedkit'`.
- [ ] **Step 2: Write `encryptedkit.py`.** Expected: the module holds each name of "Produces". Fixed points:
  - `encrypted_lake` sets the key with `monkeypatch.setenv`, because the dbt profile reads `os.environ`. It opens the
    catalog with `work_dir=base / "w"` and `env=LAKE_ENV`, calls `create_card_tables`, and closes it in a `finally`.
  - `entity_record` fills the 22 columns of `TABLES["ops_entity_records"]`: provider `statsbomb`, native id
    `<entity>-<nn>`, name `Synthetic <entity> <nn>`, a `record_key` that no other entity uses, run id `r`, a fixed
    `updated_at` (UTC); a match also has `season_key`, `native_season_id`, `competition_key` and `match_date`.
  - `seed_entity_records` creates `ops_canonical_pointers` empty and inserts the rows of each entity with ONE `insert`
    call. 12 is more than 10, the default below which the attach of dbt keeps rows inline.
  - `files` reads `ducklake_list_files`, as `build_manifest` does. `scheduled` puts the stored `data_path` before a
    relative path, as `_scheduled_for_deletion` does. `cleanup` passes `allow_large_sweep=False`.
- [ ] **Step 3: Move `test_operator_sees_a_private_tracking_row_and_anon_does_not` onto the helper,** with `LAKE_KEY`
  for `_KEY`, and run the command of Step 1. Expected: 3 passed; no `assert` changed, except the key name.
- [ ] **Step 4: Plant a failure:** `entity_record("team", 13)` between the two builds. Expected: the last assertion
  fails, because `dim_teams` has 13 rows. With the plant removed: 3 passed.

### Task VT-4: A failed rebuild keeps the old view and the old table (D3 T3 (b), R8, section 8)
**Files:** Modify (Test) `v2/tests/unit/test_dbt_materialisation.py`.
**Interfaces:** Consumes: `encrypted_lake`, `seed_entity_records`, `entity_record` (VT-3); `project_dir()`,
`DbtResult.failed()`; the models `staging/compute/stg__spadl_actions.sql` and `gold/dim_teams.sql` of
`v2/dbt/models/`. Produces: `test_a_failed_rebuild_keeps_the_old_view_and_the_old_table`.
- [ ] **Step 1: Write the helpers.** Expected: the file holds `_BROKEN` and both helpers.
  - `_BROKEN` gives the old and the new text of each planted model. A staging model has no contract, so the bind error
    of the view comes at the create. The contract check of `dim_teams` runs no row, so it passes. The text
    `canonical_match_key,` alone is in the view file two times (the `{% else %}` branch holds `cast(null as bigint) as
    canonical_match_key,`), so the old text of the view starts at `select` and keeps the four spaces of the indent:
    ```python
    _BROKEN: Final = {
        "staging/compute/stg__spadl_actions.sql": (
            "select\n    canonical_match_key,",
            "select\n    no_such_column as canonical_match_key,",
        ),
        "gold/dim_teams.sql": ("r.name as team_name,", "cast(cast(r.name as bigint) as varchar) as team_name,"),
    }
    ```
  - `_broken_project(folder) -> Path` copies `project_dir()` without `target` and `logs`, asserts that each old text
    is in its file exactly one time, and replaces it. `_seed_spadl_actions(conn) -> None` creates
    `lake.main.spadl_actions` with three synthetic actions and the 15 columns that the view reads.
- [ ] **Step 2: Write the test** `(PA:t3b-run-sql)`. dbt writes the SQL of a model to `target/run/` after the contract
  check and just before it sends it. So the test seeds, builds, adds `entity_record("team", 13)`, removes
  `lake.run_sql`, builds the broken project, and asserts the points below. Expected: no present test changed.
  - `stg__spadl_actions` has the status `error` with "Binder Error"; `dim_teams` has `error` with "Conversion Error".
    For each, `<run_sql>/lakehouse/models/<its folder>/<model>.sql` exists and holds `create `; the message is "failed
    at its contract check, not when dbt created the relation".
  - `success` is false, `failed()` gives exactly these two, and `fct_actions` and the 5 data tests of `dim_teams` are
    `skipped`. Both old relations give their old rows (3 and 12).
- [ ] **Step 3: Probe the two planted models (section 8).** `$V2 pytest tests/unit/test_dbt_materialisation.py -q -k
  "failed_rebuild"`. Expected: 1 passed. A failure "at its contract check", or another error class, stops the task:
  the premise of T3 (b) is wrong and goes to the owner.
- [ ] **Step 4: Plant two failures, one at a time,** then run the whole file. (1) `_BROKEN` without `dim_teams`.
  Expected: the test fails, because that model has the status `success`. (2) `DROP VIEW lake.main.stg__spadl_actions`
  before the last two assertions. Expected: a `CatalogException` that names it. With the plants removed: all pass.

### Task VT-5: A build and a cleanup over dimension tables of the old pattern (D3 T3 (c), R8)
**Files:** Modify (Test) `v2/tests/unit/test_dbt_materialisation.py`.
**Interfaces:** Consumes: the names of VT-3; the defaults `snapshot_days: 8` and `version_days: 7`
(`config/defaults.yaml:43`). Produces: `test_a_build_and_a_cleanup_over_tables_of_the_old_pattern`.
- [ ] **Step 1: Write the fixture and the test.** `_old_pattern(lake) -> None` makes each table of `DIMENSIONS` as
  dbt-duckdb 1.11.1 left it: `CREATE TABLE lake.main.<table>__dbt_tmp AS SELECT * FROM lake.main.ops_entity_records
  WHERE entity = '<entity>'`, then `ALTER TABLE ... RENAME TO <table>`. Expected: the test asserts, in this order:
  - each old table has 12 rows and files, each path with `/<table>__dbt_tmp/`; then `commit("run_end")`;
  - the build succeeds; then `commit("run_end")`. Each dimension has files (not inline rows), and none is an old one;
  - `cleanup(now=<now + 10 days>)`, past `snapshot_days`, then `commit("run_end")`: `expired_snapshots` is more than
    0, `pruned_versions` is not empty, and each replaced file is deleted or scheduled for deletion;
  - the current files of each dimension are the same and exist, and each model gives the rows of before the cleanup.
- [ ] **Step 2: Run it.** `$V2 pytest tests/unit/test_dbt_materialisation.py -q -k "old_pattern"`. Expected: 1 passed.
  A failure of the path assertion means a wrong fixture. A failure after the cleanup is a finding about today's code:
  stop, and report it before any bump.
- [ ] **Step 3: Plant two failures, one at a time.** (1) `cleanup(now=<now>)`. Expected: no snapshot expires, and the
  test fails; with that assertion removed too, the replaced files are kept. (2) Delete one current file of `dim_teams`
  with `lake.storage.delete` after the cleanup. Expected: the assertion for `dim_teams` fails. Remove each plant.
- [ ] **Step 4: Run both dbt files:** `$V2 pytest tests/unit/test_dbt_{materialisation,visibility_carry}.py -q`.
  Expected: all tests pass.

### Task VT-6: The real token exchange against a synthetic provider (D3 T4, R8)
**Files:** Create `v2/tests/support/oidckit.py` `(PA:test-kits)`. Modify (Test) `v2/tests/unit/test_web_auth.py`.
**Interfaces:** Consumes: `HF_ENV`, `_hf_app()` with no `hf_login`, `_client(app)`; `joserfc` 1.7.7, a dependency of
authlib. Produces, for VT-7: `ISSUER = "https://huggingface.co"`; `DISCOVERY = "/.well-known/openid-configuration"`,
`AUTHORIZE = "/oauth/authorize"`, `TOKEN = "/oauth/token"`, `JWKS = "/oauth/jwks"`; `FakeProvider(*, client_id)` with
`nonce: str | None`, `claims: dict[str, Any]` (they replace default claims of the next ID token), `requests:
list[tuple[str, object]]` (path and the timeout that reached the transport) and `send(request, **kwargs)`.
- [ ] **Step 1: Write the fixture, the helpers and the tests, and watch them fail.** The fixture
  `provider(monkeypatch) -> FakeProvider` replaces `requests.adapters.HTTPAdapter.send` by `fake.send`.
  `_start_sign_in(client)` gets `/auth/login`, asserts 302 to `ISSUER` + `AUTHORIZE`, and returns the query.
  `_callback(client, state)` sends `code=fake-code`. `_assert_signed_out(client)` asserts no `user` in the session and
  302 for `/ops/ping`. The base URL is `https://localhost`.

  | Test | Asserts |
  | --- | --- |
  | `test_the_real_token_exchange_signs_the_operator_in` | the client id, `response_type=code`, the scope `openid profile`; the callback gives 302 to `/`; `/ops/ping` gives `pong`; the requests are `DISCOVERY`, `TOKEN`, `JWKS` in order |
  | `test_a_bad_nonce_is_refused` | `InvalidClaimError` (joserfc) with "nonce"; signed out |
  | `test_a_bad_state_is_refused_before_the_token_request` | `MismatchingStateError` (authlib); signed out; the one request is `DISCOVERY` |
  | `test_a_foreign_audience_is_refused` | `aud` = `another-client` with no `azp` gives `MissingClaimError` with "azp"; signed out; the docstring says that authlib 1.9 accepts a foreign `aud` when `azp` is the client id |

  Run `$V2 pytest tests/unit/test_web_auth.py -q`. Expected: `No module named 'oidckit'`.
- [ ] **Step 2: Write `oidckit.py`** and run the command of Step 1. Expected: all tests pass, on authlib 1.9.1.
  - Each test process makes one RSA key of 2048 bits. No key is in the repository.
  - `send` records the request and returns a real `requests.Response` with the status 200. For an address outside
    `ISSUER` or for an unknown path it raises `AssertionError("a request left the synthetic provider: <url>")`.
  - `DISCOVERY` gives the issuer, the three endpoints and `id_token_signing_alg_values_supported: ["RS256"]`. `JWKS`
    gives the public key set. `TOKEN` accepts a `POST` only and gives `access_token` `fake-access-token`, `token_type`
    `Bearer`, `expires_in` 3600 and an RS256 `id_token` with its `kid`. Its claims: `iss` = `ISSUER`, `sub` =
    `synthetic-user`, `aud` = the client id, `iat` = now, `exp` = now + 3600, `nonce`, `preferred_username` = `alice`,
    and no `azp`.
- [ ] **Step 3: Show that the two present tests use the network.** In `test_no_secret_in_rendered_pages` and
  `test_hf_login_redirect_uri_is_https_behind_proxy`, plant an `HTTPAdapter.send` that calls `pytest.fail("a real
  request")`, and run the file with `-k "no_secret_in or redirect_uri"`. Expected: 2 failed with that text.
- [ ] **Step 4: Move the two tests onto the fixture `provider`.** Remove the plant. Each gets a last assertion that
  the requested paths are `[DISCOVERY]`. The module docstring says: the allow-list tests inject `hf_login`; the
  exchange runs against `oidckit`. Run the command of Step 1. Expected: all pass; no other assertion changed.
- [ ] **Step 5: Plant three failures, one at a time:** the correct nonce, the correct state, and no changed `aud`.
  Expected: each time `DID NOT RAISE` with the error class of that test. With the plants removed: all tests pass.

### Task VT-7: The HTTP timeouts of the authlib client (P4 (a); depends on P4)
**Files:** Modify `v2/src/lakehouse/web/auth_hf.py` (`:25`, `:57`). Test `v2/tests/unit/test_web_auth.py`.
**Interfaces:** Consumes: `FakeProvider.requests`, `DISCOVERY`, `TOKEN`, `JWKS` (VT-6); `default_timeout` of authlib's
session. Produces: `_HTTP_TIMEOUTS: Final = (10, 30)` in `lakehouse.web.auth_hf`.
- [ ] **Step 1: Write `test_each_request_of_the_sign_in_has_the_timeouts[discovery, token, keys]` and watch it fail.**
  A full sign-in gives 302, and the timeouts that reached the transport for that path are `[(10, 30)]`. Run the test
  file with `-k "timeouts"`. Expected: 3 failed, each with `assert [None] == [(10, 30)]`.
- [ ] **Step 2: Add `"default_timeout": _HTTP_TIMEOUTS` to `client_kwargs`,** and run the whole file. The comment of
  the constant says that authlib reads `default_timeout` and that `timeout` has no effect. Do not import `TIMEOUTS` of
  `lakehouse.net.http`: an import contract forbids it for `lakehouse.web`. Expected: all tests pass.

### Task VT-8: A network failure is not an absent file (D3 T5, R8)
**Files:** Create `v2/tests/support/ledgerkit.py` `(PA:test-kits)`. Modify `v2/src/lakehouse/storage/ledger.py`
(`:21`, `:127`), `v2/src/lakehouse/deploy/hf.py` (`:32`, `:159`), `v2/tests/support/spacekit.py`. Test, in
`v2/tests/unit/`: `test_ledger.py`, `test_lease_ledger.py`, `test_deploy_hf.py`, `test_doctor_hf.py`.
**Interfaces:** Consumes: `HubLedger.head()`, `Lease.acquire`, `Lease.assert_held`, `LedgerStorage`, `space_stamp`.
Produces: `ledgerkit.FakeApi` with the new field `download_error: BaseException | None = None`, `ledgerkit.REPO`,
`ledgerkit.T`, `ledgerkit.http_error(cls, status)`; `FakeSpaceApi(..., download_error=None)`; `HubLedger._read` and
`space_stamp` catch `RemoteEntryNotFoundError` only. VP-7 changes another line of `storage/ledger.py`, by its text.
- [ ] **Step 1: Move the fake hub client.** `REPO`, `T`, `_http_error` (as `http_error`), `_Info`, `_Commit` and
  `FakeApi` go from `test_ledger.py` to `ledgerkit.py`. Both fakes get `download_error`: `hf_hub_download` raises it,
  when it is set, after it recorded the call. Run `$V2 pytest tests/unit/test_ledger.py -q` before and after.
  Expected: all tests pass, with the same number.
- [ ] **Step 2: Write the six tests and watch them fail** `(PA:t5-red-text)`. Each failure is
  `LocalEntryNotFoundError("planted: the Hub did not answer")`. The lease tests use `HubLedger` over `FakeApi`.

  | Test | Asserts | Red on the code of today |
  | --- | --- | --- |
  | `test_a_network_failure_is_not_a_fresh_ledger` | `head()` raises the planted error | `DID NOT RAISE` |
  | `test_a_network_failure_of_the_ledger_read_stops_the_acquisition` | `LeaseLedgerError` that names `LocalEntryNotFoundError`; no lease object and no skip record | `LeaseLostError`, "names lease generation None": today it commits generation 1 and stops at its re-read |
  | `test_a_network_failure_of_the_ledger_read_stops_a_held_lease` | a new head with the same entry keeps the lease; one more new head with the planted error gives `LeaseLostError`, "unreadable: LocalEntryNotFoundError" | "Regex pattern did not match" (the text "names lease generation None") |
  | `test_a_network_failure_of_the_stamp_is_not_a_first_deploy` | `space_stamp` and a deploy of the ops Space raise the planted error; no upload | `DID NOT RAISE` |
  | `test_a_space_without_a_stamp_has_none` | the Hub answered that the file is absent: `None` | green today |
  | `test_doctor_hf_names_a_network_failure_and_no_missing_file` | `hf.space` is `fail`; its detail holds the class and the text of the planted error, not "has no BUILD.json" | `assert 'warn' == 'fail'` |

  Run `$V2 pytest tests/unit/test_{ledger,lease_ledger,deploy_hf,doctor_hf}.py -q`. Expected: exactly 5 failed.
- [ ] **Step 3: Fix both reads and run the command of Step 2.** Each clause becomes `except
  RemoteEntryNotFoundError:`, and the import of `EntryNotFoundError` goes. A comment at `return None` says that the
  Hub answered and the file is absent, and that `LocalEntryNotFoundError` is a network failure and must raise.
  `storage/hf.py` stays (D3). Expected: all tests pass, those of a fresh ledger and of a first deploy too;
  `EntryNotFoundError` is in no `except` of the two files; `git diff --stat -- src` names `deploy/hf.py`,
  `storage/ledger.py` and `web/auth_hf.py` only.

### Task VT-9: A held lock gives a conflict after the timeout (D3 T6, R8)
**Files:** Test `v2/tests/unit/test_config_store.py` and `v2/tests/unit/test_storage_local.py`.
**Interfaces:** Consumes: `_LOCK_TIMEOUT_S` of `lakehouse.config.store` (read when the lock is built) and of
`lakehouse.storage.local` (read at each call); `ConflictError`; `filelock.FileLock`. Produces: the two tests of the
timeout path. The CLI reports `ConflictError` as exit 3 (`cli.py:1412-1413`).
- [ ] **Step 1: Write the two tests and run both files.** Each sets the timeout to 0.05, holds a raw `FileLock` (it
  stands for another process), expects `ConflictError`, and shows that the write succeeds after the release.

  | Test | Lock | Message | Value under the lock, then after it |
  | --- | --- | --- | --- |
  | `test_a_held_config_lock_gives_a_conflict` (timeout set before the store is built) | `lake/.locks/config.lock` | "another process holds the config lock" | version 1, then 2 |
  | `test_a_held_object_lock_gives_a_conflict` (`replace_if_match`) | `lake/.locks/catalog/CURRENT.lock` | "could not lock lake:catalog/CURRENT" | `b"one"`, then `b"two"` |

  Run `$V2 pytest tests/unit/test_{config_store,storage_local}.py -q --durations=5`. Expected: all pass, and each new
  test takes at most 2 seconds.
- [ ] **Step 2: Plant a failure in each:** `contextlib.nullcontext()` in place of the `FileLock`. Expected: each new
  test fails with `DID NOT RAISE` and `ConflictError`. With the plants removed: all tests pass.

### Task VT-10: The authlib line of the lock (D3 T7; depends on P2)
**Files:** Test `v2/tests/unit/test_web_auth.py`.
**Interfaces:** Consumes: `V2_ROOT` of `sourcekit`; `v2/uv.lock`; the procedure that DC-3 writes in
`v2/docs/ops/deploy.md`. Produces: `_authlib_line_problem(lock_text: str) -> str | None`: `None` when the lock holds
at least one authlib package and each of its versions starts with `1.9.`; otherwise this text:
  ```text
  v2/uv.lock holds authlib <versions, or "in no version">, not 1.9. authlib 1.10 sends the client secret in another
  form and checks the issuer. Before a deploy to HF, do the check of v2/docs/ops/deploy.md: the characters of the
  client secret, and the value of the Space variable OPENID_PROVIDER_URL. Then change this test in the same commit.
  ```
- [ ] **Step 1: Write the check and its two tests.** `test_the_lock_holds_the_authlib_line_that_was_checked`: the real
  lock gives `None`. `test_authlib_1_10_in_the_lock_names_the_check`: a copy of the lock in `tmp_path` with 1.10.0
  (exactly one replacement) gives a text with `1.10.0`, `v2/docs/ops/deploy.md`, `client secret` and
  `OPENID_PROVIDER_URL`. Expected: the file holds all three.
- [ ] **Step 2: Watch the guard fail.** Write the planted lock to `$S/uv.lock.authlib110`, point the first test at it,
  and run `$V2 pytest tests/unit/test_web_auth.py -q -k "authlib"`. Expected: 1 failed, 1 passed, and the failure
  names `v2/docs/ops/deploy.md`. Point the test at the real lock again, delete the copy, and run the whole file.
  Expected: all tests pass, with 1.9.1 today and with 1.9.12 after the relock.

### Task VT-11: The static checks and the record of the lock of `main` (D3, 5.1)
**Files:** none in the repository. Create the record `$S/v2-tests-main-lock.txt`. No code changes, so no new test.
**Interfaces:** Consumes: the results of VT-1 to VT-10. Produces, for VT-12, VP-4 and VF-1: the record file.
- [ ] **Step 1: Run the static checks.** `$V2 ruff check .`, `$V2 ruff format --check .`, `$V2 lint-imports`, then
  `$V2 pyright` in the background, with no pytest at the same time. Expected: `All checks passed!`; no file to
  reformat; `Contracts: 6 kept, 0 broken.`; `0 errors`.
- [ ] **Step 2: Run the secret scan on each changed and new file below `v2/tests`** `(PA:t1-secrets-hook)`, because
  detect-secrets reports base64 and hex texts such as these fixtures. This clone has no pre-commit hook, and the CI
  step "Scan for secrets" ends with exit 0 on a reported line, so this scan is the early check of this part. Git
  gives the file list, so no file of the part is left out. From the repository root:
  ```bash
  { git diff --name-only -z --diff-filter=ACMR 170d0e61 -- v2/tests; git ls-files -z --others --exclude-standard -- v2/tests; } \
    | $E xargs -0 uvx --from detect-secrets==1.5.0 detect-secrets-hook --baseline .secrets.baseline; echo "scan exit $?"
  ```
  Expected at the first run: `scan exit 123`, because `xargs` gives 123 when the scan ends with exit 1. At
  `170d0e61` the scan names these lines, each with a synthetic value, when the part changed their file:
  `test_raw_encryption.py` 15 and 16; `test_dbt_visibility_carry.py` 27; `test_ledger.py` 163; `test_web_auth.py`
  22, 23, 30 and 77. It names a value one time for each file, so line 39 of `test_web_auth.py` shows after line 30
  has its comment. It can also name a line that the part added.
  - **The mark.** Add `  # pragma: allowlist secret` to the end of the named line, after a `# noqa` comment if the
    line has one. A line that then has more than 120 characters gets another form. For a statement on one line
    (line 39): put `# pragma: allowlist nextline secret` on its own line above it. For a line inside brackets (line
    77): give each argument its own line, with a comma after the last one, and mark the line of the named argument.
    A value that is not synthetic stops the cycle and goes to the owner.
  - Mark each named line and run the scan again, until it gives `scan exit 0`. Expected then:
    `git status --porcelain -- .secrets.baseline` prints nothing, and the two ruff commands of Step 1 give the
    results of Step 1 again. A trial on scratch copies of the four files of `main` on 2026-12-26 gave these results
    with the nine marks above.
  - VP-4 Step 1 repeats this scan before it records the hashes of these files. VF-1 Step 1 runs every hook of
    `.pre-commit-config.yaml` on each changed file of the cycle.
- [ ] **Step 3: Run each test file of this part on the lock of `main`,** after pyright has ended:
  ```bash
  $V2 pytest tests/unit/test_{raw_encryption,resolve_golden,dbt_materialisation,dbt_visibility_carry,web_auth}.py \
    tests/unit/test_{ledger,lease_ledger,hfkit_reset,deploy_hf,doctor_hf,config_store,storage_local}.py -q
  ```
  Expected: all tests pass, and `git diff --stat 170d0e61 -- pyproject.toml uv.lock` prints nothing: no pin moved.
- [ ] **Step 4: Write the record:** the `sha256sum` output of `tests/unit/test_raw_encryption.py` and
  `tests/unit/test_resolve_golden.py`, the versions of VT-1 Step 1, and the last line of Step 3 with the word
  `Windows`. Expected: two sha256 lines. A hash that changes after the relock means an edited recorded value.

### Task VT-12: T1 and T2 on three systems with the lock of `main` (D3 T2, 5.1, 5.2, 6)
**Files:** none in the repository. Create in `$S`: `old-lock/` (`main-v2.tar`, `files.sha256`, `linux.sh`,
`linux.log`, and `linux/`, which Step 3 removes), `mac/send_tree.sh`, `mac/old-lock.sh`. Create on the Mac Mini:
`/Volumes/Development/lakehouse/dep2/` with the folders of Step 8, `main/v2/` and `old-lock.sh`.
**Interfaces:** Consumes: the record of VT-11; `git archive 170d0e61 v2`. Produces: the result on Linux and macOS in
the record (VP-2 starts only after it); the owner's one yes for the Mac writes of the verification, for VF-5, VF-7,
VF-8, VF-9 and each later Mac task inside its text; `send_tree.sh [--check] <git tree or commit> <Mac folder>
<path>...`; the verified tree of `main` in `dep2/main` and its environment `dep2/main/v2/.venv`, which VF-7 does not
make again. This task runs finished tests, so it has no new test. A failure on one system is a finding for the owner:
stop before VP-2. `tests/conftest.py` and its helper modules come from the tree of `main`.
- [ ] **Step 1: Export.** From the repository root: `git archive --format=tar -o $S/old-lock/main-v2.tar 170d0e61 v2`.
  Copy the two test files into `$S/old-lock/`, and write their `sha256sum` output to `files.sha256` there. Expected:
  the two values of the record of VT-11.
- [ ] **Step 2: Write `old-lock/linux.sh run|clean`** for WSL, with LF line ends and `set -euo pipefail`. Each folder
  is under `W=/mnt/d/Temp/claude-skunk/scratch/dep2/old-lock/linux`, because the disk of the distribution is on drive
  C (5.1, section 8). Expected: `bash -n` exits 0, and no write goes to the WSL home.
  - `run` refuses (exit 2) when `$W` exists. It unpacks the tar in `$W`, copies the two test files into
    `v2/tests/unit/`, and checks them with `sha256sum -c`. `clean` lists `$W`, removes it, and prints `REMOVED`.
  - Each uv and Python command runs in `$W/v2` with `env -i` and `HOME=$W/home`, `PATH=/usr/bin:/bin`,
    `TMPDIR=$W/tmp`, `UV_PROJECT_ENVIRONMENT=$W/venv`, `UV_CACHE_DIR=$W/uv-cache`,
    `UV_PYTHON_INSTALL_DIR=$W/uv-python`, `UV_LINK_MODE=copy`, `UV_PYTHON_DOWNLOADS=never`.
  - `/home/karsten/.local/bin/uv sync --frozen --python 3.12`; then `$W/venv/bin/python -B` prints the system, the
    Python version and the versions of cryptography, zstandard, rapidfuzz, scikit-learn and sparse-dot-topn; then `-B
    -m pytest tests/unit/test_raw_encryption.py tests/unit/test_resolve_golden.py -p no:cacheprovider`.
- [ ] **Step 3: Run it on Linux**, in the background, read the log, then run the same `wsl.exe` command with `clean`:
  ```bash
  MSYS_NO_PATHCONV=1 wsl.exe -d Ubuntu -- /bin/bash /mnt/d/Temp/claude-skunk/scratch/dep2/old-lock/linux.sh run \
    > "$S/old-lock/linux.log" 2>&1; echo "LINUX_EXIT=$?" >> "$S/old-lock/linux.log"
  ```
  Expected: two `OK` lines; `Linux 3.12.3` with the versions of VT-1 Step 1; `29 passed`; `LINUX_EXIT=0`; after
  `clean`, a listing and `REMOVED`. If the environment cannot be built there, stop: the owner decides where it runs.
- [ ] **Step 4: Write `mac/send_tree.sh`** for the AI-PC, with `set -euo pipefail`. Expected: `bash -n` exits 0, and
  the folder `/Volumes/Development/lakehouse/tier/full-tier` gives `REFUSED` and opens no connection.
  - It accepts `tier/dep2-tier/tree`, `dep2/main` and `dep2/branch` under `/Volumes/Development/lakehouse/` only.
    Another folder gives `REFUSED` and exit 2.
  - Each call uses `ssh -o BatchMode=yes -o ConnectTimeout=8 -o ServerAliveInterval=30 karsten@192.168.68.59`.
  - It works from the repository root. Without `--check` it makes the folder, which must not exist, and pipes `git
    archive --format=tar <rev> <path>...` into `tar -x -C <folder>`. With `--check` it compares only.
  - It compares `git ls-tree -r <rev> -- <path>...` with `/usr/bin/git hash-object --no-filters` of each file on the
    Mac, without `.venv`. The lists stay in `$S/mac/` as `<folder name>.want`, `.got` and `.diff`. A changed, absent
    or added file gives a non-zero exit. Equal lists print `VERIFIED <n> files of <rev> in <folder>`.
- [ ] **Step 5: Write `mac/old-lock.sh`** for the Mac, with `umask 077` and `D=/Volumes/Development/lakehouse/dep2`.
  Expected: `bash -n` exits 0, and each path of a write is under `dep2`.
  - Each command runs with `env -i` and the variables of spec 5.2: `PATH=/usr/bin:/bin:/usr/sbin:/sbin`, `HOME`,
    `USER`, `LOGNAME`, `TZ=America/New_York`; `LAKEHOUSE_LAKE_ROOT`, `LAKEHOUSE_RESTRICTED_ROOT`,
    `LAKEHOUSE_CONFIG_DIR`, `LAKEHOUSE_CACHE_DIR`, `LAKEHOUSE_DUCKDB_EXTENSION_DIR`, `TMPDIR`, `UV_CACHE_DIR` and
    `UV_PYTHON_INSTALL_DIR` = `$D/` with `lake`, `lake-restricted`, `config`, `cache`, `duckdb-extensions`, `tmp`,
    `uv-cache` and `uv-python`; and `LAKEHOUSE_CREDENTIALS_FILE=/Users/karsten/Library/Application
    Support/lakehouse/credentials.env`. The secret seal of the suite puts an empty file in its place.
  - `/Volumes/Development/lakehouse/bin/uv sync --locked --managed-python --python 3.12 --directory $D/main/v2`: log
    `out/old-lock-sync.log`, and `SYNC_EXIT=<code>` in `out/old-lock.status`.
  - In `$D/old-lock-tests`, with `$D/main/v2/.venv/bin/python -B`: the version line of Step 2 with the path of
    `lakehouse`, then `-m pytest -c pyproject.toml` with the two test files and `-p no:cacheprovider`: log
    `out/old-lock.log`, and `TESTS_EXIT=<code>` in the status file.
- [ ] **Step 6: Check that nothing is live on the Mac** (a read): `date -u`, then over ssh `pgrep -fl
  "pytest|lakehouse.cli run|lakehouse run|lakehouse reparse" | cut -c1-140; test ! -e
  /Volumes/Development/lakehouse/dep2 && echo NO_DEP2`. Expected: `NO_DEP2` and no process line. Wait for a live run
  or pytest to end. Do not start between 07:30Z and the end of the nightly, which starts at 08:00Z.
- [ ] **Step 7: OWNER GATE: the writes on the Mac Mini for the verification** (target `karsten@192.168.68.59`), the
  one Mac gate of spec section 6, before the first write. Name each point, and wait for the owner's yes:
  - the two folders: `/Volumes/Development/lakehouse/tier/dep2-tier/` for the full tier run of the branch tree, and
    `/Volumes/Development/lakehouse/dep2/` for the rehearsal lake (5.2) and the output of the read-only proofs (5.3);
  - the first write, now: the run of T1 and T2 with the lock of `main` in `dep2`, before a pin moves;
  - the rehearsal lake holds public matches only and is encrypted with the key of the Mac lake;
  - each `lakehouse` command loads the owner's credentials file itself, and the session reads no secret;
  - the read-only proofs and the backlog read of D9 step 7 read the whole live lake, private matches included, and
    store record ids, match keys, card states and scores in `dep2`, with no name;
  - they run one script under the interpreter of the live release, which writes nothing there;
  - `tier/dep2-tier/` is removed after the tier run, and `dep2` at the end of D9 step 7, each after a listing;
  - no other part of `tier/` is touched: it holds the content of earlier cycles and two files of the last nightly;
  - the approval of 2026-12-01 for the Mac's scratch folder does not cover this cycle.

  Expected: the owner's yes. Write the day of the answer and its text in the ledger. With no yes, VP-2 does not start.
- [ ] **Step 8: Make the folder and send the tree of `main`**, in the background, after the check of Step 6 again:
  the owner's answer can come hours later. Over ssh, with `umask 077`, `mkdir`
  `dep2` and in it `config cache tmp duckdb-extensions uv-cache uv-python out old-lock-tests`. Then `bash
  "$S/mac/send_tree.sh" 170d0e61 /Volumes/Development/lakehouse/dep2/main v2`. Expected: `VERIFIED <n> files` with the
  line count of `git ls-tree -r 170d0e61 -- v2`. VF-8 makes `lake/` and `lake-restricted/`.
- [ ] **Step 9: Fill the second folder,** because `dep2/main` must stay equal to its git blobs, after the process
  check and the time rule of Step 6 again. Over ssh, copy
  `tests/` and `pyproject.toml` of `dep2/main/v2` into `old-lock-tests/`. With `scp`, send the two test files and
  `files.sha256` to `old-lock-tests/tests/unit/`, and `old-lock.sh` to `dep2/`. Run `shasum -a 256 -c files.sha256` in
  the first folder. Expected: two `OK` lines.
- [ ] **Step 10: Run it on the Mac**, detached, after the process check and the time rule of Step 6 again: `ssh
  karsten@192.168.68.59 'cd /Volumes/Development/lakehouse/dep2 && nohup /bin/bash old-lock.sh > out/old-lock.nohup
  2>&1 < /dev/null & echo started'`. Poll `out/old-lock.status`, then read `out/old-lock.log`. Expected:
  `SYNC_EXIT=0`, `TESTS_EXIT=0`, `Darwin 3.12.<n>`, `lakehouse` under `dep2/main/v2/src/`, the versions of VT-1 Step
  1, `29 passed`, and a header with the rootdir `dep2/old-lock-tests` and `configfile: pyproject.toml`. If the header
  names another folder, or the run ends with `No module named 'lakekit'`, add `--rootdir=. -o
  pythonpath=tests/support` to the pytest line, send the script again, and repeat this step: nobody ran this config
  before, so that is no finding about a library.
- [ ] **Step 11: Check that the tree of `main` is unchanged**, in the background: the `send_tree.sh` command of Step 8
  with `--check` first. Expected: the same `VERIFIED` line. Another result stops the task.
- [ ] **Step 12: Add the version line and the last pytest line of Linux and of macOS to the record of VT-11.**
  Expected: a passed run for each of Windows, Linux and macOS. VP-2 can start. `dep2` stays on the Mac for VF-7.

### Task VT-13: The work folder of the job image collects its tests (D12, O7)
Revision 6 adds this task. In the execution of 2026-12-27 it runs after the stop of VF-6 Step 8, so Step 8 repeats
the proofs. In a new execution it runs here, before a pin moves: the fault is in `main`.
**Files:** Create, Test: `v2/tests/unit/test_job_image_collects.py`. Modify: `v2/tests/support/helperkit.py`,
`v2/docs/ops/deploy.md` ("Live HF test tiers"), and `TODO.md` (`:5`, in the execution of 2026-12-27 only). Test
(existing): `v2/tests/unit/test_doctor.py`, `test_root_helper.py`, `test_schedule_render.py`,
`test_service_render.py` and `test_settings_system_mode.py`. Plant, then restore: `v2/deploy/job/Dockerfile` (Step 5).
**Interfaces:** Consumes: `lakehouse.deploy.hf._stage_path(kind: str, path: str) -> str | None`, which gives the
place of a `v2` file in the stage, or None when the stage leaves the file out; the `COPY` lines of
`v2/deploy/job/Dockerfile`; `helperkit.HelperWorld`. Produces: `helperkit.release_helper() -> bytes`; the new test
file for VF-1 Step 5; a job image whose tests collect, for VF-6.
- [ ] **Step 1: Write the failing guard** as `v2/tests/unit/test_job_image_collects.py` `(PA:stage-walk)`
  `(PA:copy-lines)` `(PA:collect-mark)`. The docstring of the module names the break that it catches: a test file,
  or a helper that it imports, that needs at import a file which the image does not hold (D12, 2026-12-27).
  ```python
  V2: Final = Path(__file__).resolve().parents[2]
  COLLECT_LIMIT_S: Final = 600.0


  def _job_stage_of_this_tree(stage: Path) -> None:
      """Copy each file of this `v2` tree that the stage of the job image keeps to `stage`."""
      for top in sorted(V2.iterdir()):
          if top.name.startswith("."):  # the environment and the caches of the tools
              continue
          for path in [top] if top.is_file() else sorted(top.rglob("*")):
              if not path.is_file():
                  continue
              target = _stage_path("job", path.relative_to(V2).as_posix())
              if target is None:
                  continue
              destination = stage / target
              destination.parent.mkdir(parents=True, exist_ok=True)
              shutil.copyfile(path, destination)


  def _work_folder_of_the_image(stage: Path, app: Path) -> None:
      """Copy to `app` what the `COPY` lines of the staged Dockerfile take from the stage."""
      for line in (stage / "Dockerfile").read_text(encoding="utf-8").splitlines():
          words = line.split()
          if not words or words[0] != "COPY":
              continue
          *sources, target = words[1:]
          known = bool(sources) and target.startswith("./") and not any(word.startswith("--") for word in words)
          assert known, f"a COPY line in a form that this guard does not know: {line}"
          for source in sources:
              origin = stage / source
              if origin.is_dir():
                  shutil.copytree(origin, app / target, dirs_exist_ok=True)
              else:
                  place = app / target / origin.name if target.endswith("/") else app / target
                  place.parent.mkdir(parents=True, exist_ok=True)
                  shutil.copyfile(origin, place)


  def test_the_job_image_of_this_tree_collects_its_tests(tmp_path: Path) -> None:
      stage, app = tmp_path / "stage", tmp_path / "app"
      _job_stage_of_this_tree(stage)
      _work_folder_of_the_image(stage, app)
      # The inner run takes no option and no state of the outer run.
      env = {name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")}
      result = subprocess.run(
          [sys.executable, "-m", "pytest", "--collect-only", "-q", "-m", "hf", "-p", "no:cacheprovider"],
          cwd=app,
          env=env,
          capture_output=True,
          text=True,
          timeout=COLLECT_LIMIT_S,
          check=False,
      )
      assert result.returncode == 0, f"{result.stdout[-4000:]}\n{result.stderr[-2000:]}"
  ```
  The import of `_stage_path` has the comment `# pyright: ignore[reportPrivateUsage]`, as
  `tests/unit/test_run_observability_pins.py:24` has. The call of `subprocess.run` has no `noqa` comment: ruff 0.17.8
  reports no S603 for it, and an unused comment is RUF100. Pytest gives exit 2 for a collection error and exit 5 for
  no collected test, so exit 0 means: no import failed, and the folder holds one test or more with the mark `hf`.
  The stage has `README.md` and `Dockerfile` of `deploy/job` at its top, as the deploy puts them, and the work folder
  holds neither, as in the image. A source that the stage does not hold makes the copy fail, as the build of the
  image fails. On the AI-PC the whole guard took 30 s to 44 s in the author's trial, and 31 s to 80 s in the runs of
  the reviewers (2026-12-27); it adds that time to the default tier.
- [ ] **Step 2: Run the guard and the five test files, before the fix** (bg), one command after the other, from `v2/`.
  ```bash
  $V2 pytest tests/unit/test_job_image_collects.py -q -p no:cacheprovider > "$S/vt13-red.log" 2>&1
  $V2 pytest tests/unit/test_{doctor,root_helper,schedule_render,service_render,settings_system_mode}.py \
    -q -p no:cacheprovider > "$S/vt13-five-before.log" 2>&1
  ```
  Expected: the guard FAILS with `1 failed`. Its text holds `Interrupted: 5 errors during collection`, one `ERROR`
  line for each of the five test files, and `lakehouse-launchd` in a `FileNotFoundError`. The five files pass, and
  the ledger gets their last line. Another failure text of the guard stops the task: it is another fault.
- [ ] **Step 3: Move the read** in `v2/tests/support/helperkit.py` `(PA:helper-read)`. Remove the constant
  `HELPER_BYTES`. Add `release_helper() -> bytes`, which returns the bytes of `V2 / HELPER_RELPATH`.
  `HelperWorld.__init__` sets `self.helper_bytes = release_helper()`. Expected: `git grep -n HELPER_BYTES -- v2`
  prints nothing.
- [ ] **Step 4: Run both commands of Step 2 again** (bg), with the logs `vt13-green.log` and `vt13-five-after.log`.
  Expected: the guard passes with `1 passed`. The five files give the counts of Step 2 again.
- [ ] **Step 5: Watch the guard fail on two planted Dockerfiles** (bg; spec 5.1), one after the other. Record the
  sha256 of `v2/deploy/job/Dockerfile` first, and put each line back by hand before the next run.
  (a) Remove the line `COPY scripts ./scripts`, and run the guard command of Step 2 with the log
  `vt13-plant-copy.log`. Expected: `1 failed`; the text holds `errors during collection` and a `FileNotFoundError`
  for a file below `scripts`.
  (b) Write the line `COPY src ./src` as `COPY --chown=app:app src ./src`, and run the guard with the log
  `vt13-plant-option.log`. Expected: `1 failed` in a few seconds, with
  `a COPY line in a form that this guard does not know: COPY --chown=app:app src ./src`.
  After the second restore, the sha256 is the recorded one, and `git status --short v2/deploy` prints nothing.
- [ ] **Step 6: Run the static checks of the two files** (bg), from `v2/`, pyright after each test run has ended.
  ```bash
  $V2 ruff check tests/unit/test_job_image_collects.py tests/support/helperkit.py
  $V2 ruff format --check tests/unit/test_job_image_collects.py tests/support/helperkit.py
  $V2 pyright tests/unit/test_job_image_collects.py tests/support/helperkit.py
  ```
  Expected: `All checks passed!`; `2 files already formatted`; `0 errors`. A trial of Steps 1 to 6 in a scratch
  export of tree `931f8936...` gave each of these results on 2026-12-27 (`$S/vt13-trial-*.log`).
- [ ] **Step 7: Add the rule to the runbook**: in `v2/docs/ops/deploy.md`, "Live HF test tiers", one bullet after
  "Upload the test image". Then run the document gates of DC-6 Step 1 (bg). In the execution of 2026-12-27 only:
  in `TODO.md:5`, add one sentence after the sentence about psutil, with the statement of the DC-10 table, and give
  the line the day of this step. In a new execution DC-10 writes that statement with the whole line, and this step
  leaves `TODO.md` as it is. Expected: the gates pass; no new line of `deploy.md` is longer than 120 characters;
  `TODO.md` has one "**Last updated**:" line.
  ```markdown
  - **What the image holds:** the work folder of the job image has `src`, `dbt`, `tests`, `scripts`, `pyproject.toml`
    and `uv.lock`: what the stage of the deploy keeps and the `COPY` lines of `deploy/job/Dockerfile` take. It has no
    `deploy/` and no `docs/`. Pytest imports each test file of the image before it selects by mark. So a test file,
    or a helper that it imports, that needs another file of the tree at import stops both tiers before a test runs
    (2026-12-27: `Interrupted: 5 errors during collection`). `tests/unit/test_job_image_collects.py` makes that
    folder from the tree and collects it.
  ```
- [ ] **Step 8: Apply the tree rule of the Conventions.** Expected: VF-3 Step 3 gives new ids, and VF-1, VF-2 and
  VF-5 to VF-9 each give their "Expected:" text on the new tree. The upload and the two jobs of VF-6 run on the
  owner's yes of 2026-12-27 for this repeat, each one time, after both reviewers approve the tree.

### Task CT-1: The document, its header and the owner-only writer (D11; depends on P12)
**Files:** Create: `v2/scripts/compare_locks.py`. Create, Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: `load_script(name: str) -> ModuleType` (`tests/support/sourcekit.py:20`); `TRACKING_LIBRARIES` and
  `library_versions(dists) -> str` (`compute/input_key.py`), which gives `name==version` or `name==absent`.
- Produces, in the script:
  ```python
  Document = dict[str, Any]  # the keys: "kind", "header", "sections", "info"
  KINDS: Final = ("static-part", "state", "candidates", "backlog")
  BUMPED_PACKAGES: Final = (  # the 23 packages of R6; `R6_PACKAGES` in the test file is its own copy
      "authlib", "boto3", "cryptography", "dbt-core", "dbt-duckdb", "filelock", "huggingface-hub",
      "opentelemetry-api", "opentelemetry-sdk", "pyyaml", "rapidfuzz", "scikit-learn", "sparse-dot-topn", "zstandard",
      "import-linter", "pyarrow-stubs", "ruff", "types-boto3",
      "botocore", "dbt-core-experimental-parser", "grimp", "hf-xet", "opentelemetry-semantic-conventions")
  class CompareError(Exception): ...  # a refusal, or a read that is not one published version
  @dataclass(frozen=True)
  class LakeVersion: ...  # seq: int; sha256: str
  def installed_versions(names: Sequence[str]) -> dict[str, str]
  def header(version: LakeVersion | None) -> dict[str, Any]
  def document(kind: str, sections: Mapping[str, Mapping[str, Any]], *, info: Mapping[str, Any],
               version: LakeVersion | None) -> Document
  def add(section: dict[str, Any], record: str, value: Any) -> None  # CompareError when `record` is there already
  def write_document(path: Path, content: Document) -> None  # the owner-only writer
  def read_document(path: Path) -> Document  # CompareError when a key is missing or the kind is not in KINDS
  ```

- [ ] **Step 1: Write the eight failing tests.** The module docstring says that the script is loaded by path and that
  the file covers D11 of the spec of 2026-12-25. Expected: the test file holds these tests.

  | Test | What it asserts |
  | --- | --- |
  | `test_the_header_names_python_the_libraries_and_the_lake_version` | `BUMPED_PACKAGES == R6_PACKAGES`, 23 names. `header(LakeVersion(7, "ab"))` has `python` = `platform.python_version()`; the names of `libraries` are `R6_PACKAGES` and `TRACKING_LIBRARIES`; `duckdb` has the version of `importlib.metadata`; `lake_version` is `{"seq": 7, "sha256": "ab"}`, and `None` for `header(None)`. `tz` is `America/New_York` when `TZ` has that value, and `None` when `TZ` is not set. |
  | `test_a_library_that_is_not_installed_is_absent` | `{"no-such-distribution": "absent"}`. |
  | `test_a_document_goes_to_disk_and_back` | A `state` document with one record, `info` and a version reads equal. |
  | `test_a_number_keeps_its_full_precision_and_a_nan_is_refused` | The score `0.1 + 0.2` reads equal. A NaN raises `ValueError`, and no file is left. |
  | `test_a_record_id_is_used_once` | The second `add` of one id raises `CompareError` that names the id. |
  | `test_a_file_that_is_no_document_is_refused` | `{}`, and a document of the kind `other`, raise `CompareError`. |
  | `test_an_output_file_has_the_mode_of_the_owner_only` | Skipped on Windows. With `os.umask(0)`, a new file and a file that had the mode `0o644` both have the mode `0o600` after the write. |
  | `test_the_script_imports_the_package_and_the_standard_library_only` | From the AST, without the names under `if TYPE_CHECKING:`, the first parts of the imported names minus `sys.stdlib_module_names` are `{"lakehouse"}`. |

- [ ] **Step 2: See them fail.** Run `$T`. Expected: a collection error, `FileNotFoundError` that names
  `scripts\compare_locks.py`.
- [ ] **Step 3: Create the script** with the interface above. `main` does not exist yet. Expected: these rules hold.
  - The module docstring gives the command `<environment>/bin/python -B <branch tree>/v2/scripts/compare_locks.py
    <subcommand>`. It says that the tool writes to no lake, that each output file has the mode of the owner only, and
    that the tool uses only interfaces that exist at `170d0e61`, because an older release runs it too.
  - An import of `duckdb` for a type stands under `if TYPE_CHECKING:`.
  - `header` gives `python`, `libraries`, `lake_version` and `tz` (the `TZ` of the process, or `None`; the time zone
    enters a read hash, R7). A release environment has no `dev` group, so ruff and the others read `absent` there.
  - `write_document` makes the whole text first: `json.dumps(content, sort_keys=True, indent=1, ensure_ascii=False,
    allow_nan=False)`. Then `os.open(path, O_WRONLY | O_CREAT | O_TRUNC, 0o600)`. When `sys.platform != "win32"`, it
    calls `os.fchmod(fd, 0o600)` before the first byte. On Windows it sets no mode (D11).
- [ ] **Step 4: See them pass.** Run `$T`. Expected: PASS, with one skip on Windows (the file mode). v2 CI on macOS
  and Linux and the default tier on the Mac Mini run that test.

### Task CT-2: The comparison `diff` (D11, 5.2, 5.3; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: Task CT-1.
- Produces:
  ```python
  PART_NAMES: Final[Mapping[str, str]] = {
      "part 1": "read hashes", "part 2": "stored keys", "part 3": "bronze rows", "part 4": "output rows",
      "part 5": "dbt relations", "part 6": "queue, links and pointers"}
  @dataclass(frozen=True)
  class SectionResult: ...  # label: str; records_a, records_b: int; changed, only_a, only_b: tuple[str, ...]; property equal: bool
  def compare(a: Document, b: Document) -> list[SectionResult]  # raises CompareError for a refusal
  def result_lines(results: Sequence[SectionResult]) -> list[str]
  def main(argv: Sequence[str] | None = None, *, env: MutableMapping[str, str] | None = None,
           out: TextIO | None = None) -> int
  ```
  The command line is `diff <a> <b>`. The output:
  ```text
  a = <path> (python <version>, TZ <value or none>, lake version <seq or none>)
  b = <the same>
  part 3 (bronze rows): equal (40 records)
  team: DIFFERENT (2 records in a, 2 in b; 0 changed, 1 only in a, 1 only in b)
    changed: <id>
    only in a: <id>
    only in b: <id>
  ```
  Exit codes of the tool: 0 for no difference; 1 for a difference, and for a path outside the folder (Task CT-4); 2
  for a refusal, which is each error that `main` catches (Step 3). An error that `main` does not catch, for example a
  `duckdb.Error` of a read or a file that is no JSON, ends with a traceback, and Python gives it exit 1. So a caller
  that accepts exit 1 reads the result lines too: a traceback has none `(PA:exit-codes)`.

- [ ] **Step 1: Write the two helpers and the seven failing tests.** Expected: the test file holds them.

  | Helper or test | What it gives or asserts |
  | --- | --- |
  | `_doc(kind, sections, *, seq=1, python="3.12.16")` | A document with the lake version `(seq, "sha-<seq>")`. |
  | `_pair(**changes)` | `{"score": 91.25, "layer": 1, "method": "tfidf", "runner_up": 80.5}` with the changes. |
  | `test_a_changed_value_of_a_candidate_is_a_difference` | `score` 91.25000000000001, `runner_up` None, `layer` 2 or `method` `exact`, in one of two pairs, gives that pair in `changed` and nothing else. |
  | `test_a_missing_and_an_extra_record_are_differences` | `p1, p2` against `p2, p3` gives exactly the `team:` line of the output above, then `  only in a: p1` and `  only in b: p3`. |
  | `test_two_states_give_the_result_of_each_part_by_its_number` | Two states of different versions, with a change in part 1 only, give `part 1 (read hashes): DIFFERENT (1 records in a, 1 in b; 1 changed, 0 only in a, 0 only in b)`, `  changed: r`, then the `equal (1 records)` lines of parts 2 to 6 with their names. |
  | `test_the_number_of_data_files_is_information_and_not_compared` | `info["data_files"]` 1 against 9 is equal. |
  | `test_two_files_that_cannot_be_compared_are_refused` | `CompareError` with the text `kind` (state, candidates); `published version` (candidates of `seq` 1 and 2); `Python` (static-part of 3.12.16 and 3.13.1); `sections` (states with different part labels). |
  | `test_the_accepted_pairs_of_files` | States of `seq` 1 and 2; static-part of 3.12.16 and 3.12.1; candidates of one version. |
  | `test_diff_prints_no_value_and_gives_the_exit_code` | Two files with a different `method` (an invented name in each) give exit 1 and `  changed: p1`, and neither name is in the output. Equal files give 0. Candidates of another version give 2, and the output starts with `refused: `. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "difference or part_by_its_number or information or refused or
  accepted or prints_no_value"`. Expected: FAIL with `AttributeError: module 'v2_compare_locks' has no attribute
  'compare'` (and `'main'`). `test_a_file_that_is_no_document_is_refused` matches the filter too, and it passes.
- [ ] **Step 3: Implement.** Compare the values of `sections` with `==`, and sort the record ids. The checks in this
  order: the kind; for `candidates` the whole `lake_version` (`seq` and `sha256`, so that two lakes with one number
  are refused too); for `static-part` the first two numbers of `python`; the set of labels. A different `TZ` is shown
  and not refused. `main` catches `CompareError`, `lakehouse.errors.LakehouseError` and `OSError`, prints `refused:
  <class name>: <message>` and returns 2. Every other exception propagates. Expected: the script has the subcommand
  `diff`, and `$T` gives PASS.

### Task CT-3: The subcommand `static-part` (D11, 5.1, 5.3; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: `static_part(code_modules: Sequence[str]) -> str` (`compute/input_key.py:286`); `REGISTERED_COMPUTE_STEPS`
  (`compute/registry.py`), each with `code_modules: Mapping[str, tuple[str, ...]]`.
- Produces: `static_sections(env: Mapping[str, str]) -> dict[str, dict[str, Any]]` with the sections `static part`
  (step name to value) and `silly_kicks variables` (each name of `env` that starts with `SILLY_KICKS_`, to its value).
  The command line is `static-part [--out <file>]`.

- [ ] **Step 1: Write the constant and the three failing tests.** Expected: the test file holds them.

  | Constant or test | What it holds or asserts |
  | --- | --- |
  | `STEP_NAMES` | `spadl_actions:statsbomb`, `spadl_actions:wyscout`, `spadl_actions:idsse`, `spadl_actions:skillcorner`, `spadl_actions:gradientsports`, `pitch_control`, `shape_graphs`, `line_breaking`. |
  | `test_static_part_holds_the_key_part_of_each_registered_step` | The names are `STEP_NAMES`, and each value is `static_part` of the module list of that step. Of the environment `SILLY_KICKS_PITCH_CONTROL_FORCE_NUMPY=1` and `OTHER=x`, only the first is in `silly_kicks variables`. |
  | `test_static_part_opens_no_lake_and_prints_what_it_writes` | With `start_process`, `open_lake` and `CatalogReader` of the script replaced by functions that raise (`monkeypatch.setattr(SCRIPT, <name>, <function>, raising=False)`, because the script gets these three names in CT-4), `static-part --out sp.json` gives exit 0. The printed JSON equals the file. The kind is `static-part`, `lake_version` is `None`, and the mode is `0o600` when not on Windows. |
  | `test_a_changed_library_version_is_a_difference_of_each_step` | With `lakehouse.compute.input_key.library_versions` replaced by `duckdb==9.9.9`, `compare` gives all of `STEP_NAMES` as changed in `static part`, and nothing in `silly_kicks variables`. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "static_part or library_version_is"`. Expected: FAIL with
  `AttributeError: ... has no attribute 'static_sections'`, and `SystemExit: 2` for the unknown subcommand.
- [ ] **Step 3: Implement.** Iterate `REGISTERED_COMPUTE_STEPS`, so that a new step comes in by itself. The subcommand
  always prints the document. With `--out` it also writes it through `write_document`. Expected: the script has the
  subcommand `static-part [--out <file>]`, and `$T` gives PASS.

### Task CT-4: The one way to open a lake, and the subcommand `paths` (D11, 5.2, section 8; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: `start_process(env) -> StartResult` (`startup.py:51`); `open_lake(env) -> tuple[Storage, ResolvedRoots]`
  (`wiring.py:137`); `CatalogReader(storage, *, env=None, caps=None)` (`catalog/reader.py:90`); `read_current(storage)
  -> CurrentPointer` (`catalog/publish.py:176`); `normalise_root(value) -> str` (`storage/roots.py:234`);
  `ResourceCaps` (`config/model.py:147`). For the tests: `LakeKit`, `StubLease`, the fixture `kit`, and
  `lake_with_one_run(tmp_path_factory, modules)` (`tests/support/computekit.py:159`).
- Produces:
  ```python
  @contextmanager
  def opened_lake(env: MutableMapping[str, str]) -> Generator[tuple[duckdb.DuckDBPyConnection, Storage, LakeVersion], None, None]
  def stored_paths(conn: duckdb.DuckDBPyConnection) -> list[tuple[str, str]]  # (what it is, the resolved path)
  def outside(root: str, paths: Iterable[tuple[str, str]]) -> list[tuple[str, str]]
  ```
  The command line is `paths --root <folder>`. It prints `<what>: <count>` for each of the six kinds of Step 1, also
  for a count of 0, then `outside: <what> <path>` for each path outside. Exit 0, or 1 when a path is outside.

- [ ] **Step 1: Write the helpers and the six failing tests.** Expected: the test file holds them.

  | Helper or test | What it gives or asserts |
  | --- | --- |
  | the fixture `lake` (module scope) | `lake_with_one_run` of `statsbomb_public`, `idsse_public`, `skillcorner_public`, `wyscout_public` and `gradientsports_public`, with the real dbt build. |
  | an autouse fixture | Calls `remove_secret_masking()` after each test, because `start_process` installs the masking for the process. |
  | `_env(kit)`, `TEST_KEY` | `LAKEHOUSE_LAKE_ROOT`, `LAKEHOUSE_RESTRICTED_ROOT` and the credentials file of the secret seal. The made-up key is `"ab" * 32`. |
  | `_path_catalog(root, **plant)` | An in-memory DuckDB with `ATTACH ':memory:' AS __ducklake_metadata_lake` and one row in each table: data path `<root>/lake/data/`, schema `main/`, table `events/`, files `a.parquet`, `d.parquet` (delete) and `s.parquet` (scheduled), all relative. `plant` replaces a path or a relative flag. |
  | `test_a_relative_path_resolves_under_its_table_its_schema_and_the_data_path` | With `<data>` = `<tmp>/lake/data/`, the list is `data_path` `<data>`; `schema` `<data>main/`; `table` `<data>main/events/`; `ducklake_data_file` `<data>main/events/a.parquet`; `ducklake_delete_file` `<data>main/events/d.parquet`; `ducklake_files_scheduled_for_deletion` `<data>s.parquet`. Nothing is outside. |
  | `test_a_path_outside_the_folder_is_found` | Nine cases with the root `<base>/dep2`. Only that kind is outside for: one file of each of the three file tables, absolute at `<base>/elsewhere/x.parquet` (three cases); a data file at `<base>/dep2x/x.parquet` (the name only starts with the name of the root); a data file at `../../../../../x.parquet`, relative; a data file at `hf://buckets/n/b/x.parquet`, absolute. A table at `<base>/elsewhere/t/`: the table, the data file and the delete file. A schema at `<base>/elsewhere/s/`: the same three and the schema. The data path `<base>/elsewhere/data/`: all six kinds. |
  | `test_paths_reads_the_published_version_of_a_lake` | Exit 0 and no `outside` for the folder of the fixture lake. For another folder exit 1, with `outside: data_path ` and `outside: ducklake_data_file `. |
  | `test_paths_reads_an_encrypted_lake` | A lake with `TEST_KEY` and a table `dim_teams` of 5 rows gives exit 0 and at least one `ducklake_data_file`. |
  | `test_a_folder_that_does_not_exist_and_an_empty_lake_are_refused` | Exit 2 for a `--root` that does not exist, and exit 2 for a lake with no published version. |
  | `test_a_version_that_changes_during_the_read_is_an_error` | `read_current` of the script gives `seq`, then `seq + 1`. Exit 2, the text `changed during the read`, and both answers are used. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "path or folder or during_the_read"`. Expected: FAIL with
  `AttributeError: ... has no attribute 'stored_paths'` and with `SystemExit: 2`. The build of `lake` succeeds.
- [ ] **Step 3: Implement `opened_lake`.** The fixed order: `start_process(env)`; `open_lake(env)`;
  `read_current(storage)`; `CatalogReader(storage, env=env, caps=_CAPS)`; one `session()`; `close()`;
  `read_current(storage)` again. A different `seq` or `sha256` is a `CompareError`: "the published version changed
  during the read: <a> to <b>". `test_each_composition_names_the_environment_of_its_catalog_reader`
  (`tests/unit/test_services_catalog.py:307`) needs the `env=`. `_CAPS` is `ResourceCaps(threads=1)` with the reason
  as its comment: `fct_tracking_metrics` holds an `avg` over doubles and an `arg_max`, which can depend on the order
  in which the rows reach them. One thread makes two reads of one published version equal, and it does not make part
  5 independent of the stored row order `(PA:one-thread)`. Expected: a lake subcommand opens the lake with one call.
- [ ] **Step 4: Implement `stored_paths` and `outside`.** Expected: the script has `paths --root <folder>`.
  - Read the tables through `__ducklake_metadata_lake`, as `catalog/cleanup.py:248-285` does, in the order of the six
    kinds. The `data_path` row has `key = 'data_path' AND scope IS NULL`; its absence is a `CompareError`.
  - List each row of the schema and table records. As a parent, take the row of the id with the highest
    `begin_snapshot`, as the cleanup does. A null path of a schema or a table is an empty text.
  - A relative path stands under its table, its schema and `data_path`; a scheduled file under `data_path`. The
    cleanup reads no `ducklake_delete_file`, so a delete file gets the rule of a data file `(PA:delete-file-path)`.
  - `outside` compares the values of `normalise_root`: equal, or a start with the root and `/`. A `--root` that is no
    folder is a `CompareError`.
- [ ] **Step 5: See them pass.** Run `$T`. Expected: PASS. This answers the point of section 8 on the path tables of
  the catalog. If the reader cannot read one of them, stop, and take the error text to the owner.

### Task CT-5: The subcommand `state` (D11, 5.2; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: Tasks CT-1 to CT-4. From `compute/input_key.py`: `read_content_hash`, `read_sums`, `sums_sql`,
  `match_record_keys`, `spadl_discovery_sql`, `TRACKING_DISCOVERY_SQL`, `LINE_BREAKING_DISCOVERY_SQL`,
  `HOME_TEAM_READ`, `ACTIONS_INPUT_READ`, and `combine_key` for a test. `FRAME_INPUT_READS` (`compute/frames.py:64`);
  `SpadlStep` with `name`, `events_table`, `reads` (`compute/spadl_actions.py:1170`); `STEP_OUTPUTS`
  (`compute/registry.py`); `InputRead(name, sql, with_provider, with_record_keys=False)` (`compute/reads.py`);
  `table_exists(conn, *tables)` (`catalog/tables.py`); `read_rows(conn, table)` (`resolve/tables.py`); `project_dir()`
  (`runs/dbt.py:132`); `PROVIDERS` (`ids/native.py:19`).
- Produces:
  ```python
  AUDIT_COLUMNS: Final = ("_ingested_at", "_run_id")
  KEY_COLUMN: Final = "_source_hash"
  RUN_VIEWS: Final = ("fct_workflow_matches", "fct_workflow_runs")
  RUN_COLUMNS: Final[Mapping[str, frozenset[str]]]  # below the table
  TRACKING_READS: Final[Mapping[str, tuple[InputRead, ...]]]
  def dbt_relations() -> tuple[str, ...]
  def step_reads() -> dict[str, tuple[InputRead, ...]]
  def state_sections(conn: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]
  def data_file_counts(conn: duckdb.DuckDBPyConnection, relations: Sequence[str]) -> dict[str, int | None]
  ```
  The command line is `state --out <file>`. The six parts:

  | Part | Record id | Value | How it is read |
  | --- | --- | --- | --- |
  | `part 1`, SPADL | `<step>\|<provider>\|<match key>\|<read name>` | the read hash; `absent` for a read with an absent `optional_table`, as in `compute/spadl_actions.py:1214-1221` | The matches of `spadl_discovery_sql(step.events_table)`; an absent event table gives none. The provider is the text after `:` in the step name. |
  | `part 1`, tracking | the same | the read hash | `pitch_control` and `shape_graphs` take `TRACKING_DISCOVERY_SQL`, `line_breaking` takes `LINE_BREAKING_DISCOVERY_SQL`. The record keys come from `match_record_keys`. The three steps share the frame reads: hash each pair of match and read one time. |
  | `part 2` | `<step>\|<match key>` | the sorted list of the distinct values of `_source_hash` | Each table of `STEP_OUTPUTS` that exists. For `spadl_actions` the step is `spadl_actions:<provider>`, with the provider of the match in `ops_matches`. A match with no row there is a `CompareError`. |
  | `part 3` | `<bronze table>\|<match key>` | `{"rows": n, "hash": h}` without `_ingested_at` and `_run_id` | For each match of `ops_matches`, each table of `lake.main` (`duckdb_columns()`) with a column `match_key` and a name that starts with `<provider of the match>_`. A table with no row of the match gives no record. |
  | `part 4` | `<output table>\|<match key>` | the same, also without `_source_hash` | Each output table of `STEP_OUTPUTS` one time, with its distinct `match_key` values. |
  | `part 5` | `<relation>` | `{"rows": n, "hash": h}` of all columns: no dbt model except the two run views names `run_id`, `_run_id`, `_ingested_at`, `updated_at` or a clock | `sums_sql(InputRead(name, 'SELECT * FROM lake.main."<name>"', with_provider=False))`, so the tool reads each row of each relation. |
  | `part 6` | `<table>\|<entity>\|<provider>:<id>\|<provider>:<id>`; a pointer has one record | the columns that are not in `RUN_COLUMNS` | `read_rows` of the six tables. A link table has no column `entity`: take it from the name of the table. |

  `RUN_COLUMNS`, the columns that depend on the run `(PA:state-columns)`: `run_id`, `linked_at` and `batch_id` (an
  automatic batch holds the run id) of the four tables `gold_<entity>_links`; `run_id` and `queued_at` of
  `ops_review_queue`; `run_id` and `updated_at` of `ops_canonical_pointers`.

- [ ] **Step 1: Write the helpers and the 12 failing tests.** Expected: the test file holds them.

  | Helper or test | What it gives or asserts |
  | --- | --- |
  | the fixture `working` | A `WorkingCatalog` of `lake` that is never published. |
  | the fixture `linked` | `working` after `resolve_all` (`resolve/links.py:249`) as the run `run-later`, then `write_run` of `run-later`, one hour after the start of the run of `lake`. The decisions hold one `MustLink` of the matches idsse `J03WPY` and statsbomb `9100001`; `bands` is `dict.fromkeys(ENTITIES)`; `settings` is `load_defaults("laptop")`. So the canonical key of the IDSSE match is the StatsBomb key (`PROVIDER_RANK`), and a later run has a pointer move and no visit record. It is a working catalog that is never published, so the stored-key tests of this task keep their values. The tests of Task CT-9 use it. |
  | `_differences(a, b)`, `_one(conn, sql)` | The section label to the ids that differ. One value that is not null. |
  | `RELATIONS` | The 19 names `dim_competitions`, `dim_matches`, `dim_players`, `dim_seasons`, `dim_teams`, `fct_actions`, `fct_match_params`, `fct_roster_gk`, `fct_tracking_ball`, `fct_tracking_frames`, `fct_tracking_metrics`, `tracking_cross_provider`, `stg__spadl_actions`, `stg__pitch_control_values`, `stg__shape_graph_labels`, `stg__line_breaking_results`, `stg_idsse__tracking_players`, `stg_skillcorner__tracking_players`, `stg_gradientsports__tracking_players`. |
  | `test_the_relations_are_the_dbt_models_without_the_two_run_views` | `dbt_relations()` is `RELATIONS`. |
  | `test_each_part_has_records_and_a_second_read_is_equal` | `part 1` to `part 6` in this order, none empty; a second read has no difference; part 5 has `RELATIONS`. |
  | `test_the_read_hashes_and_the_static_part_give_each_stored_key` | For each record of part 2, the list is one key: `combine_key` of the part 1 hashes in the order of `step_reads()`, and `static_part` of the step. The names of `step_reads()` are `STEP_NAMES`. The SPADL steps with a stored key are those of wyscout, idsse, skillcorner and gradientsports (the statsbomb fixture holds only `Starting XI` events), and `pitch_control` has one too. |
  | `test_the_columns_of_a_run_change_no_content_part` | Change `_run_id`, `_ingested_at` and `_source_hash` of `spadl_actions`, `_run_id` and `_ingested_at` of `idsse_events`, and the run columns of the pointers and of the queue. Only part 1 (`spadl_actions:idsse` only) and part 2 (those four SPADL steps) differ. |
  | `test_a_changed_output_value_is_a_difference_of_part_4` | `start_x + 1` for one wyscout match gives `spadl_actions\|<match>` in part 4 and `stg__spadl_actions` and `fct_actions` in part 5. Parts 2 and 3 are equal. |
  | `test_a_changed_bronze_value_is_a_difference_of_part_3` | `event_sec + 1` of one wyscout event gives `wyscout_events\|<match>` in part 3. Parts 4 and 5 are equal. |
  | `test_a_lost_dimension_row_is_a_difference_of_part_5` | One row less in `dim_teams` gives only `dim_teams`, with `rows` lower by 1. |
  | `test_a_changed_score_is_a_difference_of_part_6` | +0.25 on `score` or `runner_up` of a row of `ops_review_queue`, or on `confidence` of a row of `gold_team_links`, gives only `<table>\|team\|statsbomb:t-1\|wyscout:t-2`. The value holds none of `run_id`, `queued_at`, `linked_at`, `batch_id`. Insert the rows with `lakehouse.resolve.tables.insert`. |
  | `test_a_lake_without_a_dbt_relation_is_refused` | `CompareError` that names `dim_teams`. |
  | `test_two_state_files_of_one_lake_are_equal` | Two `state` calls and a `diff` give exit 0 and six `: equal (`. The header has the `seq` and `sha256` of `CURRENT`. `info["data_files"]` has `RELATIONS`, and only the five `dim_` relations have a number: a view has no data file. |
  | `test_the_data_files_of_a_table_are_counted` | On a lake with `TEST_KEY`, a `CREATE TABLE ... AS` and one `INSERT` into `dim_teams` and a view `fct_actions` give `{"dim_teams": 2, "fct_actions": None}`. |
  | `test_a_state_of_two_versions_leaves_no_file` | `seq`, then `seq + 1`, gives exit 2 and no file. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "relations or part_ or stored_key or of_a_run or state or
  data_files or dbt_relation"`. Expected: FAIL with `AttributeError` for `dbt_relations`, `state_sections` and
  `data_file_counts`, and `SystemExit: 2` for `state`. The tests of Task CT-2 that match the filter pass.
- [ ] **Step 3: Implement the relations and the reads.** `dbt_relations` gives the sorted stems of `(project_dir() /
  "models").rglob("*.sql")` without `RUN_VIEWS`. `step_reads` takes `step.reads` of each registered `SpadlStep`, and
  `TRACKING_READS` for the others: `pitch_control` `(*FRAME_INPUT_READS, HOME_TEAM_READ)`, `shape_graphs`
  `FRAME_INPUT_READS`, `line_breaking` `(*FRAME_INPUT_READS, ACTIONS_INPUT_READ)`. The steps of
  `compute/tracking_steps.py` expose no public reads, so a comment says that the test of the stored keys holds this
  copy equal to them. A registered name with no reads is a `CompareError`. Expected: `step_reads()` has `STEP_NAMES`.
- [ ] **Step 4: Implement the six parts** by the table above. Expected: `state_sections` gives them in their order.
  - The hash of parts 3 to 5 is the SHA-256 of `"{count}:{upper}:{lower}"`, the formula of `read_content_hash`
    (`compute/input_key.py:237`). Parts 3 and 4 use `read_sums` with an `InputRead` on `SELECT * EXCLUDE (<columns>)
    FROM lake.main."<table>" WHERE match_key = ?`. `EXCLUDE` names only the columns that the table has, because the
    tracking tables have no audit column.
  - Before part 1, check that each relation exists, through `duckdb_columns()`: `table_exists` sees no view. A
    `CompareError` names each absent one, because two states with the same gap would compare equal
    `(PA:absent-relation)`.
- [ ] **Step 5: Implement the number of data files.** Count the rows of `ducklake_data_file` with `end_snapshot IS
  NULL` for the `table_id` of the current row of `ducklake_table` with that name; no such row means a view and `None`.
  Print `<relation>: <rows> rows, <files> data files` for each table; step 2 of 5.2 reads the lines of the five
  dimension tables. Write the file only after `opened_lake` has ended with no error. Expected: the script has the
  subcommand `state --out <file>`, and `$T` gives PASS.

### Task CT-6: The subcommand `run-check` (D11, 5.2; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: `read_table(conn, table)` (`runs/history.py:362`) for `ops_runs`, `ops_card_matches` and `ops_errors`; the
  JSON line of a dbt model with `msg` = `lakehouse.dbt.model`, `model` and `state` (`runs/dbt.py:294`,
  `telemetry.py:374`); the last line of `lakehouse run` and `lakehouse reparse`, a JSON line with `run_id`
  (`cli.py:288`). For the tests: `visit`, `seed` and `T0` (`tests/support/workflowkit.py`); `RunRow`, `write_run`,
  `ErrorRow`, `write_errors` (`runs/history.py`).
- Produces: `run_check(conn: duckdb.DuckDBPyConnection, run_id: str, log: Iterable[str]) -> list[str]` and
  `newest_run(conn: duckdb.DuckDBPyConnection, *, before: datetime) -> str | None`. The command line is
  `run-check --run <run id> --log <file>`. The lines, in this order:
  ```text
  run <run id>; the run before: <run id, or none>
  visit <match key> <card> <outcome>
  visit <match key> <card> <outcome> (against "no compute")
  model <name> <state>[, <state> ...]
  error <severity> <kind>: <message>
  no compute: yes (0 of <n> visits against it)
  models built: yes (21 of 21)
  dbt failed: no
  ```
  The last three lines are always there, with `yes` or `no`. A run with no visit prints `no compute: no (the run
  recorded no visit)`, so the check cannot pass on nothing. The exit code is 0 when the tool could read the run, for
  each verdict: a step of 5.2 reads the lines that it needs `(PA:run-check-verdicts)`.

- [ ] **Step 1: Write the two helpers and the seven failing tests.** Expected: the test file holds them.

  | Helper or test | What it gives or asserts |
  | --- | --- |
  | `_log(run, states=None)` | A line that is no JSON; one model line with the state `ok` for each of the 21 models, or one line for each state that `states` gives; the last line with the `run_id`. |
  | `_runs(cat, visits, errors=())` | `ops_runs` rows for `run-a` (T0) and `run-b` (T0 + 1 h), the visits, and the errors of `run-b`. |
  | `test_run_check_gives_the_visits_the_models_and_the_errors` | `pitch_control` is `done` and `shape_graphs` is `empty` as in `run-a`. The output starts with `run run-b; the run before: run-a`, `visit 1 pitch_control done`, `visit 1 shape_graphs empty`. It has `model fct_actions ok, ok` for two `ok` lines, and `error warning compute_deferred: 1 match`. It ends with `no compute: yes (0 of 2 visits against it)`, `models built: yes (21 of 21)`, `dbt failed: no`. |
  | `test_a_visit_that_is_not_settled_is_against_no_compute` | After a `written` in `run-a`, each of `written`, `failed`, `abandoned` and `empty` has the mark, and the verdict is `no compute: no (1 of 1 visits against it)`. |
  | `test_a_run_with_no_visit_does_not_show_no_compute` | `no compute: no (the run recorded no visit)`. |
  | `test_a_model_is_built_when_each_of_its_lines_is_ok` | The states `ok, failed`; `skipped`; and no line (printed as `model dim_teams no line`) each give `models built: no (20 of 21)`. |
  | `test_a_failed_dbt_build_is_shown` | `error error dbt_failed: dbt build failed: x` and `dbt failed: yes`. |
  | `test_a_run_that_the_lake_lacks_and_the_log_of_another_run_are_refused` | `CompareError` with `run-z`, and with `log`. |
  | `test_run_check_reads_the_published_version` | On a committed lake, exit 0 and `no compute: yes (0 of 1 visits against it)`. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "run_check or no_compute or is_built or dbt_build or
  the_lake_lacks"`. Expected: FAIL with `AttributeError: ... has no attribute 'run_check'`, and `SystemExit: 2` in the
  last test.
- [ ] **Step 3: Implement.** Expected: the script has `run-check` with these rules, and `$T` gives PASS.
  - Print the column `card`, not `step` (the name of a group, `pitch_control+shape_graphs`). Sort by match key, card.
  - The run before is the newest earlier run with rows in `ops_card_matches`. The start of a run is its first
    `started_at` there, as in `services/workflows.py`; with no visit, it is its `started_at` in `ops_runs`. A killed
    run with visits counts, although it has no row in `ops_runs`.
  - A visit is not against "no compute" when it is `done`, or `empty` and the same match and card was `empty` in the
    run before.
  - A log line that is no JSON object is passed over. A log with no JSON line whose `run_id` is the run is a
    `CompareError`: the file is the output of another run.
  - A model is built when it has one line or more and each line is `ok`. The names are all 21 of `(project_dir() /
    "models").rglob("*.sql")`.

### Task CT-7: The subcommand `candidates` (D11, 5.3; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: `load_records(conn, entity)` (`resolve/records.py:409`); `team_candidates(records)`,
  `competition_candidates(records)`, `player_candidates(records, config=None)`, `match_candidates(records,
  team_clusters)`; `resolve_clusters(records, links)` (`resolve/nway.py:79`); `Candidate.of(x, y, *, score, layer,
  method, runner_up=None)`; `read_rows` and `link_table(entity)` (`resolve/tables.py`);
  `DecisionStore(storage).load()` (`resolve/decisions.py`), which takes no lock. For the tests: `lake` (as
  `memory_lake`), `statsbomb_teams`, `wyscout_teams` and `team` of `tests/support/resolvekit.py`.
- Produces:
  ```python
  def stored_team_clusters(conn, records: Mapping[Provider, Sequence[EntityRecord]]) -> dict[RecordRef, RecordRef]
  def candidate_sections(conn: duckdb.DuckDBPyConnection) -> dict[str, dict[str, Any]]
  def decision_counts(conn: duckdb.DuckDBPyConnection, storage: Storage) -> dict[str, int]
  ```
  The command line is `candidates --out <file>`. The sections are the four entities. A record id is `<provider
  a>:<native id a>|<provider b>:<native id b>`, and a value is `{"score": ..., "layer": ..., "method": ...,
  "runner_up": ...}`. `info["counts"]` holds the counts.

- [ ] **Step 1: Write the two helpers and the five failing tests.** Expected: the test file holds them.

  | Helper or test | What it gives or asserts |
  | --- | --- |
  | `_teams()` | An in-memory lake with Germany and Mexico in statsbomb (1, 2) and wyscout (10, 20). |
  | `_link(conn)` | One stored team link, statsbomb 1 to wyscout 10. |
  | `test_a_candidate_is_written_with_its_ids_and_its_numbers` | The four sections exist, and `team` equals the result of `team_candidates(load_records(conn, "team"))` with its four values, `statsbomb:1\|wyscout:10` among them. |
  | `test_the_match_candidates_get_the_clusters_of_the_stored_team_links` | `match_candidates` gets the two Germany records in one cluster. The two Mexico records stay apart: they have a candidate and no stored link. |
  | `test_the_counts_say_what_a_difference_could_change` | With no table, 0 for each of `ops_resolution_bands`, `gold_competition_links`, `gold_team_links`, `gold_player_links`, `gold_match_links`, `ops_review_queue` and `hand_decisions`. With one band row, one team link, one `MustLink` and one `CannotLink`: 1, 1 and `hand_decisions` 2; the others stay 0. |
  | `test_the_candidates_file_holds_no_name` | Two invented team names in both providers give two pairs, and neither name is in the file or in the output. |
  | `test_two_candidates_files_of_one_lake_are_equal_and_hold_four_values_for_a_pair` | `diff` gives 0, the sections are `ENTITIES`, and each value has exactly the four keys. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "candidate or counts_say"`. Expected: FAIL with `AttributeError`
  for `candidate_sections` and `decision_counts`, and `SystemExit: 2` for `candidates`. The CT-2 matches pass.
- [ ] **Step 3: Implement.** Expected: the script has `candidates --out <file>` with these rules, and `$T` gives PASS.
  - Go through `ENTITIES`. Give the result of `load_records` to the function as it is, with no sort and no filter.
  - `stored_team_clusters` gives `resolve_clusters` the refs of all team records and one `Candidate.of` for each row
    of `gold_team_links`, with `confidence` as the score, as `resolve/links.py:362` does. A link that names an absent
    record raises. Do not catch it: the version is then not consistent.
  - `score` and `runner_up` go through `float`, with no rounding.
  - The count of an absent table is 0. `hand_decisions` is `len(must_links) + len(cannot_links)`.
  - Print `<entity>: <n> candidates` for each entity and `<name>: <n>` for each count. Print no record.

### Task CT-9: The subcommands `backlog` and `computed` (D9 step 7, D11, 5.2; depends on P12)
**Files:** Modify: `v2/scripts/compare_locks.py`. Test: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: Tasks CT-1, CT-2, CT-3 (`STEP_NAMES`), CT-4, CT-5 (`working`, `linked`, `_one`) and CT-6 (`_runs`).
  From `runs/history.py`: `read_table`, `MatchStep`, `write_steps`, `VisibilityChange`, `record_visibility_change`,
  `replace_listing`, `write_run`, `RunRow`. From `compute/input_key.py`: `spadl_discovery_sql`,
  `TRACKING_DISCOVERY_SQL`,
  `LINE_BREAKING_DISCOVERY_SQL`, `match_record_keys(conn, match_key) -> tuple[int, ...]` (line 213). From
  `runs/failures.py`: `list_failure_records(storage)`; for a test `FailureRecord` and `write_failure_record(storage,
  record)`. `read_rows` (`resolve/tables.py`) for `ops_pointer_moves` and `ops_entity_records`. `table_exists`.
- Produces:
  ```python
  KIND_NAMES: Final[Mapping[int, str]] = {1: "not settled", 2: "not reached", 3: "no visit", 4: "follows SPADL"}
  @dataclass(frozen=True)
  class Backlog: ...  # records: dict[str, str], "<card>|<match key>" -> the state; all_pairs: int; stale: int
  def kind_of(state: str) -> int  # 1 to 4, by the table of the kinds
  def read_backlog(conn: duckdb.DuckDBPyConnection) -> Backlog
  def backlog_lines(backlog: Backlog) -> list[str]
  def refuse_waiting_failures(storage: Storage) -> None  # CompareError
  def record_keys(conn: duckdb.DuckDBPyConnection, card: str, match_key: int) -> tuple[int, ...]
  def reasons(conn: duckdb.DuckDBPyConnection, run_id: str, card: str, match_key: int) -> list[str]
  def computed_lines(conn: duckdb.DuckDBPyConnection, run_id: str, backlog: Document) -> list[str]
  ```
  `backlog --out <file>` writes a document of the kind `backlog` with one section, `backlog`: the records.
  `info["newest_visit"]` is the ISO text of the newest `started_at` of `ops_card_matches`, or `None`. It prints the
  four kind lines, the line of all pairs and the line of the stale pairs, each also for a count of 0, then one line
  for each card and state:
  ```text
  kind 1 (not settled): <n>
  kind 2 (not reached): <n>
  kind 3 (no visit): <n>
  kind 4 (follows SPADL): <n>
  all pairs: <m> (<n> in the backlog)
  kind 2 that no step would visit now: <n>
  <card> <state>: <n>
  ```
  "All pairs" is each pair of a match and a card that has a visit record, that a step would visit, or that is of
  kind 4. The last part keeps the sum of the kinds inside the whole `(PA:all-pairs)`. A stale pair is a pair of kind 2
  that no discovery query of kind 3 gives. A match that got a new canonical key leaves such pairs, and no run can
  clear them (D9 step 7). The kinds of D9 step 7:

  | Kind | State | The pair of match and card |
  | --- | --- | --- |
  | 1 | `empty`, `failed`, `abandoned` | the outcome of its newest visit, which is not `done` or `written` |
  | 2 | `not reached` | its newest visit is `done` or `written`, and a run that started after the run of that visit did not visit it. Each later run of `ops_runs` counts, also a run that visited no match, but not a run with the status `skipped`. A run with visits and no row in `ops_runs` counts too |
  | 3 | `no visit` | the step would visit it, and no run did. The pairs come from the discovery query of the step itself: `spadl_discovery_sql(step.events_table)` for a SPADL step, `TRACKING_DISCOVERY_SQL` for `pitch_control` and `shape_graphs`, `LINE_BREAKING_DISCOVERY_SQL` for `line_breaking`. A query with an absent relation gives no pair |
  | 4 | `follows <SPADL card>` | `line_breaking` of a tracking match (a canonical key of `TRACKING_DISCOVERY_SQL`), when a key of `match_record_keys(conn, <canonical key>)` has a SPADL card in the backlog that is not `empty`. With two such cards, the state names the first in sorted order |

  A pair has one record, with the first kind that fits, so the four counts add up to the backlog `(PA:one-kind)`.

  When a failure record waits, `backlog` reads nothing and writes no file (D9 step 7, "The newest run"). Exit 2,
  and:
  ```text
  refused: CompareError: a failed run waits for the next run to record it in ops_runs: <run id>[, <run id> ...]
  ```

  `computed --run <run id> --backlog <file>` prints these lines, with one `computed` line for each visit whose outcome
  is not `done`, sorted by match key and card:
  ```text
  run <run id>; the backlog holds visits up to <newest_visit, or none>
  computed <match key> <card> <outcome>: <reason>[, <reason> ...]
  computed <match key> <card> <outcome>: backlog (<state>) (only by backlog kind <2, 3 or 4>)
  computed <match key> <card> <outcome>: no reason found
  only by backlog kind 2, 3 or 4: <n>
  each computed match has a reason: yes (0 of <n> have none)
  ```
  The last two lines are always there. The last one can also be `no (<m> of <n> have none)` or `no (the run recorded
  no visit)`. The mark is there when `backlog (<state>)` of kind 2, 3 or 4 is the only reason. The exit code is 0 when
  the tool could read the run, as for `run-check`.

  "Its records" are `record_keys(conn, card, match_key)` (D11, "The two match keys"). For a tracking card they are
  `match_record_keys(conn, match_key)`: the canonical match key and the key of each provider record that points to
  it. For a card `spadl_actions:<provider>` they are the match key alone, because that card visits one provider
  record, and its pointer read names no other record of the match (`compute/spadl_actions.py:1046-1055`). The card
  `spadl_actions:idsse` is the one exception: its step also reads `fct_match_params` by the canonical match key
  (`compute/spadl_actions.py:1335-1343`). Its records are `match_record_keys(conn, <its canonical key>)`, where the
  canonical key is the match pointer of the match key, or the match key itself. The reasons, in this order:

  | Reason | D9 step 7 | It holds when |
  | --- | --- | --- |
  | `new match` | new in that run | `ops_match_steps` of the run has the outcome `added` for one of its records |
  | `changed source data` | its source data changed | the same with the outcome `changed` |
  | `changed visibility` | its visibility changed | the same with `moved`, or `ops_visibility_changes` of the run names one of its records |
  | `moved match pointer` | a moved pointer: its match | a match move of the run has one of its records as `record_key`. For a tracking card and for the card `spadl_actions:idsse`, the move can also have the canonical key of the card as its old or its new canonical key, because a record that left the match is in no list of its records. The rule takes each record of the canonical match, as D11 does for a record that stays; so it also takes a StatsBomb or Wyscout record, whose move changes no row of `fct_match_params` |
  | `moved team pointer`, `moved player pointer`, `moved competition pointer` | a moved pointer: a team, a player, its competition | a move of that entity in the run names a key that one of its records holds |
  | `backlog (<state>)` | the recorded backlog names it for that card | the backlog file has the record `<card>\|<match key>` |

  The keys that a record holds: `home_team_key`, `away_team_key` and `competition_key` of its row in
  `ops_entity_records`; and, in each bronze table of its provider with a column `match_key`, each column whose name
  holds `player`, `team` or `competition` and ends with `_key`. So a tracked player with no action is found.

- [ ] **Step 1: Write the helpers, the nine failing tests of `backlog` and the eleven of `computed`.** In the tests of
  `computed`, a visit is of `run-b`, and `written` when no outcome is named. In the tests on `linked`, I is the match
  key of the IDSSE match, C is its canonical key (the StatsBomb match), and `run-0` is the run of the fixture lake,
  before `run-later`. Expected: the test file holds them.

  | Helper or test | What it gives or asserts |
  | --- | --- |
  | `first(...)`, `second(...)` | A `visit` of `run-a` at T0, and a `visit` of `run-b` one hour later. |
  | `_backlog(records=None)` | A backlog document with `newest_visit` = T0. |
  | `_computed(conn, *visits, records=None)` | Writes the `ops_runs` row of `run-b` and the visits, and gives the lines without the first one. |
  | `_step(conn, match_key, outcome, run="run-b")` | Writes one `ops_match_steps` row. |
  | `_move(conn, entity, record_key, run="run-b", old=None)` | Writes one `ops_pointer_moves` row to the canonical key 1. Its old canonical key is `old`, or the record key when `old` is `None`. |
  | `_idsse(conn)` | The match key of the IDSSE match. |
  | `test_the_backlog_holds_each_pair_that_is_not_settled` | An empty lake gives no record and `all_pairs` 0. Then the visits (`run-a`, `run-b`) of `pitch_control`: match 1 `written`, `done`; match 2 `failed`, `written`; match 3 `written`, `failed`. And of `shape_graphs`: match 1 none, `empty`; match 2 `written`, none; match 3 none, `abandoned`. The records are exactly `pitch_control\|3` `failed`, `shape_graphs\|1` `empty`, `shape_graphs\|2` `not reached`, `shape_graphs\|3` `abandoned`, and `all_pairs` is 6. |
  | `test_a_later_run_with_no_visit_puts_a_settled_pair_in_the_backlog` | On `linked`, `run-later` is in `ops_runs` and has no visit. A `done` visit and a `written` visit of `run-0` (`pitch_control\|C`, `shape_graphs\|C`) are both `not reached`. After a `done` visit of `pitch_control\|C` in `run-later`, that record is absent and `shape_graphs\|C` stays. After a visit of another match by `run-killed`, one hour later and with no row in `ops_runs`, `pitch_control\|C` is `not reached` again. |
  | `test_a_skipped_later_run_does_not_put_a_settled_pair_in_the_backlog` | On `linked`, after a `done` visit of `pitch_control\|C` in `run-later`: a row of `ops_runs` for `run-skip`, one hour later and with the status `skipped` (`write_run` with a `RunRow`), leaves that record absent. A row for `run-d` with the status `ok`, one hour after `run-skip`, makes it `not reached`. |
  | `test_the_backlog_counts_the_kind_2_pairs_that_no_step_would_visit` | On `linked`: `run-0` has a `done` visit of `pitch_control\|C`, and of `pitch_control` for an invented match key that no discovery query gives. Both are `not reached`, and the sixth line is exactly `kind 2 that no step would visit now: 1`. |
  | `test_the_backlog_holds_a_match_that_no_run_visited` | On `working`: the run of the fixture lake got no card-row buffer, so the lake has no visit rows. Each card of `STEP_NAMES` has a record, and each state is `no visit`. With a copy of the `idsse_match_information` row under an invented match key (so a row of `fct_match_params` with no tracking row), the records are the same. |
  | `test_the_backlog_names_the_line_breaking_that_follows_a_pending_spadl` | On `working`, with the `spadl_actions` rows of the IDSSE match deleted, `line_breaking\|<match>` is `follows spadl_actions:idsse`. After an `empty` visit of that SPADL card, the record is absent. |
  | `test_the_backlog_joins_the_two_match_keys_of_a_linked_match` | On `linked`: I and C differ, `ops_pointer_moves` has one match move of `run-later` (`record_key` I, new canonical key C), and `match_record_keys(conn, C)` is I and C, sorted. After an `empty` visit of `spadl_actions:statsbomb\|C`, `spadl_actions:idsse\|I` is `no visit`, `line_breaking\|C` is `follows spadl_actions:idsse`, and no record is `line_breaking\|I`. After an `empty` visit of `spadl_actions:idsse\|I` too, `line_breaking\|C` is absent. |
  | `test_the_backlog_counts_each_kind_and_all_pairs` | On `linked`: `run-0` visits `spadl_actions:statsbomb\|C` `empty` and `pitch_control\|C` `done`; `run-c`, one hour after `run-later` and in `ops_runs`, visits `shape_graphs\|C` `done`. The first five lines are exactly `kind 1 (not settled): 1`, `kind 2 (not reached): 1`, `kind 3 (no visit): 10`, `kind 4 (follows SPADL): 1`, `all pairs: 14 (13 in the backlog)`. The sixth line is `kind 2 that no step would visit now: 0`. The ten: four SPADL cards, and `pitch_control`, `shape_graphs` and `line_breaking` of the SkillCorner and the Gradient Sports match. |
  | `test_backlog_refuses_while_a_failure_record_waits` | On a committed lake (`kit`) with the records of `run-x` and `run-y`, written with `write_failure_record`, `backlog` gives exit 2 and the refusal line above with `run-x, run-y`, and no file. After `kit.storage.delete` of both records it gives exit 0. |
  | `test_a_computed_match_gets_the_reason_of_its_ingest_step` | `added` gives `new match`, `changed` gives `changed source data`, `moved` gives `changed visibility`. `unchanged`, `failed` and `quarantined` give `no reason found` and `each computed match has a reason: no (1 of 1 have none)`. A `done` visit of `shape_graphs` prints no line. |
  | `test_a_computed_match_gets_no_reason_from_another_run_or_match` | A `changed` step and a match move of `run-a`, a `changed` step of a wyscout match and a move of a skillcorner player give `no reason found`. A StatsBomb match with only a changed listing `matches/43/106` of `run-b` (`replace_listing`) gets `no reason found` too. |
  | `test_a_computed_match_gets_the_reason_of_the_visibility_ledger` | A `VisibilityChange` to `private` in `run-b` gives `changed visibility`. |
  | `test_a_computed_match_gets_the_reason_of_a_moved_pointer` | `moved <entity> pointer` for the match key, for a team of `idsse_teams`, for the competition key of the match in `ops_entity_records`, and for a player of `idsse_tracking_players` that has no row in `idsse_events` (so with no action). |
  | `test_a_computed_tracking_match_has_the_reasons_of_each_of_its_records` | On `linked`, with a `changed` step of I and visits of three pairs: `pitch_control\|C` and `spadl_actions:idsse\|I` get `changed source data`; `spadl_actions:statsbomb\|C` gets `no reason found`; the last line is `no (1 of 3 have none)`. With a `changed` step of C in place of that of I, each of the three gets `changed source data`, because the IDSSE SPADL card has the records of its canonical match; the last line is then `yes (0 of 3 have none)`. |
  | `test_a_computed_card_gets_the_reason_of_a_record_that_left_its_linked_match` | On `linked`, a match move of `run-b` with an invented `record_key`, the old canonical key C and the new key 1 (`_move` with `old=C`), so that `match_record_keys(conn, C)` does not hold that record. With visits of three pairs: `pitch_control\|C` and `spadl_actions:idsse\|I` get `moved match pointer`; `spadl_actions:statsbomb\|C` gets `no reason found`, because that card reads its own record only; the last line is `no (1 of 3 have none)`. |
  | `test_a_computed_match_gets_the_reason_backlog_for_its_card_only` | With the record `shape_graphs\|<match>` = `empty`, an `empty` visit of `shape_graphs` gets `backlog (empty)` with no mark, `pitch_control` gets `no reason found`, and the last two lines are `only by backlog kind 2, 3 or 4: 0` and `no (1 of 2 have none)`. |
  | `test_a_match_that_passes_only_by_backlog_kind_2_3_or_4_is_marked_and_counted` | `pitch_control` with `not reached` has the mark 2, `shape_graphs` with `no visit` the mark 3, `line_breaking` with `follows spadl_actions:idsse` the mark 4. The count line gives 3, and the last line `yes (0 of 3 have none)`. After a `changed` step of the match, each line has both reasons and no mark, and the count is 0. |
  | `test_a_run_with_no_computed_match_and_a_run_with_no_visit` | `no (the run recorded no visit)` with no visit, and `yes (0 of 0 have none)` with one `done` visit. The count line gives 0 in both. |
  | `test_a_backlog_that_cannot_judge_the_run_is_refused_for_computed` | `CompareError` with `run-z` (the lake does not have the run), `newer` (`newest_visit` is T0 + 2 h, after the visit of the run) and `backlog` (a `state` file). |
  | `test_backlog_and_computed_read_the_published_version` | On a committed lake with `pitch_control` 1 `written` and 2 `failed`, `backlog` gives exit 0, the kind lines 1, 0, 0, 0, `all pairs: 2 (1 in the backlog)`, `pitch_control failed: 1` and the section `{"pitch_control\|2": "failed"}`. After a second commit with 1 `done` and 2 `written` in `run-b`, `computed` gives exit 0, `computed 2 pitch_control written: backlog (failed)` and `yes (0 of 1 have none)`. |

- [ ] **Step 2: See them fail.** Run `$T` with `-k "backlog or computed"`. Expected: FAIL with `AttributeError` for
  `read_backlog` and `computed_lines`, and `SystemExit: 2` for the subcommand `backlog`.
- [ ] **Step 3: Implement `backlog`** by the table of the kinds. Expected: `backlog --out <file>` writes through
  `write_document`, and these rules hold.
  - Call `refuse_waiting_failures(storage)` first in the opened lake. A run that failed before its history row can
    have published source data (`runs/match_writer.py:344`), and it is not in `ops_runs` until the next run folds its
    record. Without the refusal, kind 2 would miss that run.
  - The newest visit of a pair has the highest `started_at`, then the highest `run_id`, as in
    `services/workflows.py:325`.
  - Kind 2 reads `ops_runs` with `read_table`. The start of a run is its `started_at` there. A run with the status
    `skipped` is not a later run. A run with visits and no row there (a killed run) counts too, with its first
    `started_at` in `ops_card_matches` (D9 step 7). "After" is strictly later.
  - A stale pair is a pair of kind 2 that is in no result of the discovery queries of kind 3.
  - The discovery queries run as they are, one time each. `TRACKING_DISCOVERY_SQL` reads two columns of each tracking
    row, as each run does. Look for its relation through `duckdb_columns()`, because `table_exists` sees no view.
- [ ] **Step 4: Implement `computed`.** Expected: `computed --run <run id> --backlog <file>` exists.
  - `record_keys` gives the match key alone when `table_exists(conn, "ops_canonical_pointers")` is false.
  - Read `ops_pointer_moves` of the run first. With no move of an entity, read no bronze table for it. The column
    names come from `duckdb_columns()`, and the provider of a record from `ops_matches`.
  - The checks in this order: the kind of the backlog file; the run is in `ops_runs` or has a visit; no visit of the
    run is as old as `newest_visit` or older. Each failed check is a `CompareError`.
  - Print keys, cards, outcomes and reasons only, and no name.
  - A changed listing gives no reason. An example is a new home team of a StatsBomb match in `statsbomb_matches`. It
    is changed source data, but `ops_listings` records the change for the whole listing and names no match. A reason
    for each match of the listing would hide a real finding, so such a match gets `no reason found`, and the owner
    judges it (section 8 of the spec).
- [ ] **Step 5: See them pass.** Run the command of Step 2. Expected: PASS. If
  `test_the_backlog_holds_a_match_that_no_run_visited` finds another set of cards, or the test of the counts finds
  other numbers, stop: a step of the fixture lake then discovers another set of matches, and the cause comes first.

### Task CT-8: The rules of all lake subcommands, and the gates (D11, 5.1; depends on P12)
**Files:** Test: `v2/tests/unit/test_compare_locks.py`. Modify, only for a fault: `v2/scripts/compare_locks.py`.
**Interfaces:**
- Consumes: Tasks CT-1 to CT-7 and CT-9.
- Produces: the finished tool with its eight subcommands (the command line of each is in its task), and its test file,
  green on the lock of `main`. This part leaves no file outside the repository.

- [ ] **Step 1: Write the two tests of the rules**, each for `state`, `candidates`, `paths`, `run-check`, `backlog`
  and `computed`. Expected: the test file holds 12 cases and the helper `_arguments(command, lake, folder)`, a command
  line that ends with exit 0 on the fixture lake (its `--run` is the one run id of `ops_runs`).

  | Test | What it asserts |
  | --- | --- |
  | `test_a_subcommand_starts_the_process_before_it_opens_the_lake` | The calls are `["start_process", "open_lake"]`, and both get the same `env` object, because the start puts the encryption key into it. |
  | `test_a_subcommand_writes_nothing_to_the_lake` | Path, size, `mtime_ns` and SHA-256 of each file under both roots are the same before and after the call, and the list is not empty. |

- [ ] **Step 2: See the first one red.** Swap `start_process(env)` and `open_lake(env)` in `opened_lake`. Run `$T`
  with `-k "starts_the_process"`. Expected: 6 FAILED with `['open_lake', 'start_process']`. Restore the order.
- [ ] **Step 3: See the second one red.** Add `storage.put("lake", "planted", b"x")` to `opened_lake`. Run `$T` with
  `-k "writes_nothing"`. Expected: 6 FAILED at the comparison of the lists. Only the temporary fixture lake gets the
  key. Remove the line. `grep -n planted scripts/compare_locks.py` then gives no output.
- [ ] **Step 4: See each verdict and each refusal red against wrong behaviour.** The red runs of CT-1 to CT-7 and CT-9
  were red for a missing function only, so a tool that always gives the good answer could pass unseen. Record
  `sha256sum scripts/compare_locks.py`. Then take the 30 rows one at a time: make the change in the script, run `$T`
  with the `-k` text of the row (in the background when the test uses the fixture `lake`), read the failure, and
  restore the script. Each row plants one wrong behaviour, and a row of a refusal removes one check only. Expected:
  each row gives FAILED in each test function that its `-k` text selects, at the case of the row, and the failure
  text shows the planted behaviour, with no `AttributeError` and no `ImportError`.
  - A row of a refusal fails at the text in bold, which the test expects in the `CompareError`. So each refusal has
    a red run of its own, also when one test function checks its refusals in sequence.
  - Two rows have cases that pass with the planted change, and that is right. For `models built`, the state
    `ok, failed` fails; `skipped` and no line still give `no (20 of 21)`. For the last line of `computed`, the
    states `unchanged`, `failed` and `quarantined` fail; `added`, `changed` and `moved` have a reason.
  - The ledger gets one line for each row, with the case that failed. After the last row the sha256 is the recorded
    value. A row with no FAILED at its case is a finding about the test: make the test fail on the planted change
    first, then repeat the row.
  - `static-part` gives a document and no verdict: `diff` judges it, and
    `test_a_changed_library_version_is_a_difference_of_each_step` changes one value and expects that difference.

  | The rule | The planted change in the script | `-k` |
  | --- | --- | --- |
  | `diff`: a difference | `compare` gives each section with no changed record and no record on one side only | `changed_value_of_a_candidate` |
  | `diff`: the refusal **`kind`** | `compare` does not compare the kinds of the two files | `cannot_be_compared` |
  | `diff`: the refusal **`published version`** | `compare` does not compare the published versions | `cannot_be_compared` |
  | `diff`: the refusal **`Python`** | `compare` does not compare the Python versions | `cannot_be_compared` |
  | `diff`: the refusal **`sections`** | `compare` does not compare the section labels | `cannot_be_compared` |
  | `diff`: no value in the output | the line `changed:` also prints the two values | `prints_no_value` |
  | `read_document`: a file that is no document | it gives the content with no check | `no_document_is_refused` |
  | `add`: one record id two times | the second `add` replaces the value | `record_id_is_used_once` |
  | `write_document`: a NaN | `allow_nan=True` | `nan_is_refused` |
  | `opened_lake`: a version that changes | no second `read_current` | `during_the_read` |
  | `paths`: a path outside | `outside` gives an empty list | `path_outside` |
  | `paths`: a folder that does not exist | no check of `--root` | `folder_that_does_not_exist` |
  | `state`: an absent relation | no check of the relations before part 1 | `without_a_dbt_relation` |
  | `state`: the hash of a part | the hash of parts 3 to 5 is one fixed text | `difference_of_part_3 or difference_of_part_4` |
  | `candidates`: no name | the value of a pair also holds the two names | `holds_no_name` |
  | `run-check`: `no compute` | no visit counts against it | `not_settled_is_against` |
  | `run-check`: a run with no visit | the verdict of a run with no visit is `yes` | `no_visit_does_not_show` |
  | `run-check`: `models built` | a model is built when one of its lines is `ok` | `model_is_built` |
  | `run-check`: `dbt failed` | the verdict is always `no` | `failed_dbt_build` |
  | `run-check`: the refusal **`run-z`** | no check that the lake has the run | `the_lake_lacks` |
  | `run-check`: the refusal **`log`** | no check that the log is the log of the run | `the_lake_lacks` |
  | `backlog`: kind 2 | no later run counts | `later_run_with_no_visit` |
  | `backlog`: the stale pairs | the sixth line always gives 0 | `no_step_would_visit` |
  | `backlog`: its refusal | `refuse_waiting_failures` returns at once | `refuses_while_a_failure_record` |
  | `computed`: the last line | it is always `yes (0 of <n> have none)` | `reason_of_its_ingest_step` |
  | `computed`: a reason | `reasons` gives `new match` for each visit | `no_reason_from_another_run` |
  | `computed`: the mark and its count | no line gets the mark, and the count is 0 | `only_by_backlog_kind` |
  | `computed`: the refusal **`run-z`** | no check that the lake has the run | `cannot_judge_the_run` |
  | `computed`: the refusal **`newer`** | no check of `newest_visit` against the visit of the run | `cannot_judge_the_run` |
  | `computed`: the refusal **`backlog`** | no check of the kind of the backlog file | `cannot_judge_the_run` |

- [ ] **Step 5: Run the whole file.** Run `$T`. Expected: PASS, with one skip on Windows. Record the time of the run
  in the ledger.
- [ ] **Step 6: Run the guards that read the scripts**, in the background. Expected: PASS. The first file checks the
  `env=` of the `CatalogReader`.
  ```bash
  $E uv run --frozen pytest tests/unit/test_services_catalog.py tests/unit/test_secret_registry_guard.py tests/unit/test_docs_install.py -q
  ```
- [ ] **Step 7: Format the two files** after pytest has ended. Expected: exit 0. The command: `$E uv run --frozen ruff
  format scripts/compare_locks.py tests/unit/test_compare_locks.py`.
- [ ] **Step 8: Run the static checks**, one after the other: `$E uv run --frozen ruff check .`; `$E uv run --frozen
  ruff format --check .`; `$E uv run --frozen lint-imports`; then `$E uv run --frozen pyright` in the background.
  Expected: `All checks passed!`; no file to format; each contract KEPT; `0 errors`.

### Task PG-1: Guard 1 and the skip-key hold (D2 items 1 to 3, O1, O4, R7; depends on P4, P6)
**Files:** Create: `v2/tests/support/policykit.py`, `v2/tests/unit/test_skip_key_hold.py`. Modify:
`.github/dependabot.yml` (the comment above the `/v2` entry, and its `ignore` list).
**Interfaces:** Consumes: `TRACKING_LIBRARIES` (`v2/src/lakehouse/compute/input_key.py:184`); `V2_ROOT` (`sourcekit`).
Produces, in `policykit` (PG-2 to PG-6 use it): `type Policy = dict[str, Any]`; `UPDATE_TYPES: Final[tuple[str, ...]]`
(`version-update:semver-major`, `version-update:semver-minor`, `version-update:semver-patch`);
`repository_yaml(relative: str) -> dict[Any, Any]`; `load_policy() -> Policy`;
`entries_for(policy: Policy, ecosystems: Collection[str], directory: str) -> list[dict[str, Any]]`;
`normalize_name(name: str) -> str`; `item_matches(item: Mapping[str, Any], package: str) -> bool`;
`direct_dependencies(pyproject_text: str) -> frozenset[str]`.
- [ ] **Step 1: Write the tests of the helper in `test_skip_key_hold.py`, and run the file.** Its docstring names D2,
  ADR-017 and the CI rule for a file outside `v2/`. `$V2 pytest tests/unit/test_skip_key_hold.py -q`. Expected: a
  collection error, `ModuleNotFoundError: No module named 'policykit'`. The four functions have 14 cases.
  - `test_names_are_compared_as_dependabot_does`: `Silly_Kicks[parse-dfl]` gives `silly-kicks`, `a-_.b` gives `a-b`,
    `silly_*` gives `silly-*`.
  - `test_each_form_of_the_path_covers_v2`: `/v2`, `/v2/`, `v2`, `./v2`, `/*`, `**/*` and `/v2/**` each give one entry
    for `("uv", "pip")` at `/v2`, as `directory` and as the second element of `directories`, in a `pip` entry.
  - `test_another_path_does_not_cover_v2`: `/`, `/v2x` and `/other/v2` each give `[]`.
  - `test_a_missing_file_fails_in_ci_and_skips_in_a_copy_of_v2`: for `.github/no-such-file.yml`, `CI=true` gives
    `pytest.fail.Exception` with "is missing in CI"; no `CI` gives `pytest.skip.Exception` with "a copy of v2/ alone".
- [ ] **Step 2: Write `policykit.py`, and run the command of Step 1.** Its docstring says "a helper module, not a
  test". Expected: `14 passed`. The rules that the tests do not show:
  - `repository_yaml` reads `V2_ROOT.parent / relative` as UTF-8 with `yaml.safe_load`. A missing file follows
    `_workflow` in `v2/tests/unit/test_cve_blockers_workflow.py:23-30`, which does not change. `load_policy` is
    `repository_yaml(".github/dependabot.yml")`, and each call parses the file anew.
  - `entries_for` brings each path to the form `posixpath.normpath("/" + path.strip("/"))`. A path covers the folder
    when `fnmatch.fnmatchcase(directory, form)` is true for that form, for that form with each `**/` removed, or for
    that form with a final `/**` removed.
  - `normalize_name` keeps `*`, so that a wildcard stays a pattern. `item_matches` is
    `fnmatch.fnmatchcase(package, normalize_name(item.get("dependency-name", "*")))`: an item with no name matches
    each package `(PA:nameless-item)`.
  - `direct_dependencies` gives the normalized name (the match of `^[A-Za-z0-9._-]+`) of each requirement of
    `[project] dependencies` and of each list of `[dependency-groups]`.
- [ ] **Step 3: Write Guard 1 with its empty check, and run the command of Step 1.** The signature is
  `_hold_problems(policy: Policy, direct: Collection[str], libraries: Collection[str]) -> list[str]`. A helper asserts
  that exactly one item has the name that an edit changes. Expected: `15 failed, 15 passed`. The 13 planted cases and
  the two library tests fail, with `the policy file holds 0 items with the name ...` or on the empty list `[]`.
  - `test_the_hold_list_equals_the_direct_skip_key_libraries`: the real file, the direct dependencies of the real
    `v2/pyproject.toml` and `TRACKING_LIBRARIES` give `[]`.
  - `test_guard_1_fails_on_a_planted_edit`: 13 cases, one for each edit (1, 5, 3, 1, 1 and 2 in the rows below). One
    text of the result holds the expected text. FULL is all three update types.

    | The edits of the parsed policy | Expected text |
    | --- | --- |
    | remove the item duckdb | `duckdb: 0 ignore items match it, not 1` |
    | add an item with a name only: `pyarrow`; `Silly_Kicks`; `Silly_Kicks[parse-dfl]`; add the wildcard `xx*` with FULL; add an item with FULL and no name | `<name>: 2 ignore items match it, not 1` for pyarrow; silly-kicks; silly-kicks; xxhash; duckdb |
    | numpy gets `versions: [">=3"]`; defusedxml keeps two types; the item xxhash is renamed to `xxhas*` | `<name>: its item is not the plain hold` for numpy; defusedxml; xxhash |
    | add an item `pandas` with a name only | `pandas: transitive, but 1 ignore item(s) match it` |
    | add an item `requests` with FULL | `requests: all three update types, but it is not a direct skip-key library` |
    | add a `uv` entry with `directory: /v2`; a `pip` entry with `directories: ["/v2/"]` | `2 uv or pip entries cover /v2, not 1` |
  - `test_a_library_that_joins_the_key_needs_a_hold`: `scikit-learn` added to the libraries gives exactly
    `["scikit-learn: 0 ignore items match it, not 1"]`.
  - `test_a_hold_does_not_stay_for_a_library_that_left_the_key`: the libraries without `xxhash` give exactly
    `["xxhash: all three update types, but it is not a direct skip-key library"]`.
- [ ] **Step 4: Write the body of `_hold_problems`, and run the command of Step 1.** Expected:
  `test_the_hold_list_equals_the_direct_skip_key_libraries` fails on the file of today: each of the six direct
  libraries (silly-kicks, numpy, pyarrow, duckdb, xxhash, defusedxml) has `0 ignore items match it, not 1`. The rules,
  in this order:
  1. Not exactly one `uv` or `pip` entry covers `/v2`: `{n} uv or pip entries cover /v2, not 1`, and return at once.
  2. For each direct library, the number of matching items is not 1: `{name}: {n} ignore items match it, not 1`. With
     one item: its keys are exactly `dependency-name` and `update-types`, its name is the plain name, and its types
     are exactly `UPDATE_TYPES` in any order. Else: `{name}: its item is not the plain hold: {item}`.
  3. For each library that is not direct, `n` is not 0: `{name}: transitive, but {n} ignore item(s) match it`.
  4. For each item that holds all three types and whose normalized name is not a direct library:
     `{written}: all three update types, but it is not a direct skip-key library` (`written` is `*` with no name).
- [ ] **Step 5: Add the hold to `.github/dependabot.yml`.** Put it after the `twisted` item of the `/v2` entry (its
  comment ends with `(same cap as the "/" entry)`). The block shows the first item. Write the same two lines for
  duckdb, numpy, pyarrow, silly-kicks and xxhash after it, in that order. The last sentence of the comment depends on
  P6: if the owner's answer differs, write what WS-3 then does. Expected: the `/v2` `ignore` list holds 7 items.
  ```yaml
        # The skip-key hold (owner decisions O1 and O4, 2026-12-25). The version of each of these six is in the skip key
        # of every compute step, so a bump computes every match again (about 13.5 h on the Mac lake). They move only in a
        # re-key cycle: v2/docs/ops/deploy.md, "The re-key cycle of the skip-key libraries". The update-types keep the
        # security updates; a `versions` key or an item without update-types would stop them. An item ends when its
        # library leaves TRACKING_LIBRARIES. Guarded by v2/tests/unit/test_skip_key_hold.py; the weekly review reports
        # the age of each library and fails past 180 days.
        - dependency-name: "defusedxml"
          update-types: ["version-update:semver-major", "version-update:semver-minor", "version-update:semver-patch"]
  ```
- [ ] **Step 6: Correct the comment that the hold makes false.** Above the `/v2` entry, replace the line
  `# only structurally-capped twisted is ignored, same as the "/" entry.` by these two lines:
  `# the whole-dependency ignore is for structurally-capped twisted only, same as the "/" entry. Each other`
  `# ignore item below names its update types, so it stops version updates and keeps security updates.` This changes a
  comment only, with no failing test. Expected: the old line is gone.
- [ ] **Step 7: Run the command of Step 1, then do the stub proof of `_hold_problems`.** Expected: `30 passed`; with
  the stub line `15 failed` (the 13 planted cases and the two library tests); without it `30 passed`.

### Task PG-2: v2 CI runs when the policy file changes (D2 item 5)
**Files:** Modify: `.github/workflows/v2-ci.yml` (the `paths` of `push` and of `pull_request`). Test:
`v2/tests/unit/test_skip_key_hold.py`.
**Interfaces:** Consumes: `repository_yaml` (PG-1). Produces: v2 CI runs each policy test of this cycle.
- [ ] **Step 1: Write `test_v2_ci_runs_when_the_policy_file_changes`, and run the command of PG-1 Step 1.** For `push`
  and for `pull_request`, `.github/dependabot.yml` is in the `paths` of `v2-ci.yml`. PyYAML reads the key `on` as
  `True`. Expected: `2 failed, 30 passed`, each with `assert '.github/dependabot.yml' in ['v2/**', ...]`.
- [ ] **Step 2: Add the path.** The anchor `- ".github/workflows/cve-blocker-review.yml"` occurs two times. Add the
  three lines below after the first one (`push`), and only the path line after the second one (`pull_request`).
  Expected: `grep -c '".github/dependabot.yml"' .github/workflows/v2-ci.yml` prints `2`.
  ```yaml
        # The Dependabot policy; v2/tests/unit/test_skip_key_hold.py and test_dependabot_policy.py guard it. No other
        # workflow runs a test for a change of that file alone.
        - ".github/dependabot.yml"
  ```
- [ ] **Step 3: Run the guard and the other tests that read the workflow file, in the background**, because
  `test_suite_secret_seal.py` starts pytest sessions of its own. Expected: no failure; the guard file has 32 passes.
  ```bash
  $V2 pytest tests/unit/test_skip_key_hold.py tests/unit/test_cve_blockers_workflow.py \
    tests/unit/test_docs_install.py tests/unit/test_suite_secret_seal.py -q
  ```

### Task PG-3: Guard 2 and the record file `v2/skip-key-hold.toml` (D2 items 2 and 4, R4; depends on P4, P6)
**Files:** Create: `v2/skip-key-hold.toml`. Test: `v2/tests/unit/test_skip_key_hold.py`.
**Interfaces:** Consumes: `lock_versions(lock_text: str) -> dict[str, tuple[str, ...]]`
(`v2/scripts/cve_blockers.py:108`) through `load_script("cve_blockers")` (`sourcekit`). It gives each version of a
name, so a resolution fork is visible. Produces: `v2/skip-key-hold.toml` with two top-level keys
`(PA:hold-record-keys)`: `recorded` (a TOML date) and the table `[versions]` (normalized library name to version
text). `held_versions.py` (WS-3) reads it; DC-3 names it.
- [ ] **Step 1: Write Guard 2 with its empty check, and run the command of PG-1 Step 1.** The signature is
  `_record_problems(record: Mapping[str, Any], lock_text: str, libraries: Collection[str]) -> list[str]`. The tests
  read the real record and the real `uv.lock`. Expected: `5 failed, 32 passed`, each with `FileNotFoundError`.
  - `test_the_lock_holds_exactly_the_recorded_versions`: the result is `[]`.
  - `test_guard_2_fails_when_the_lock_moves_one_library`: the one duckdb version line of the lock text becomes `99.0`.
    One problem: it holds `duckdb: the record holds {version}, uv.lock holds 99.0`, `about 13.5 h` and
    `v2/docs/ops/deploy.md, "The re-key cycle of the skip-key libraries"`.
  - `test_guard_2_fails_on_a_second_version_of_one_library`: a second `[[package]]` block numba 99.0 at the end of the
    lock text. One problem: it holds `numba: the record holds {version}, uv.lock holds {version}, 99.0`.
  - `test_guard_2_fails_when_the_recorded_names_differ_from_the_key`: scipy removed and requests added give
    `the record does not name: scipy` and `the record names a library that is not in the skip key: requests`.
  - `test_guard_2_fails_without_the_date_of_the_record`: no `recorded` gives ``the record has no date `recorded` ``.
- [ ] **Step 2: Write `v2/skip-key-hold.toml`, and run the command of PG-1 Step 1.** The text is below; then
  `[versions]` has one line `<name> = "<version>"` for each library, the versions of `v2/uv.lock` at `170d0e61`:
  silly-kicks 4.145.0, numba 0.68.1, llvmlite 0.50.0, numpy 2.5.4, scipy 1.18.1, pandas 2.3.3, pyarrow 26.0.1, duckdb
  2.0.0, xxhash 4.0.2, defusedxml 0.7.1. `<day>` is the day on which you write this file, as YYYY-MM-DD with no quotes
  `(PA:record-day)`. The last comment line depends on P6. Expected: `4 failed, 33 passed`: the four
  `test_guard_2_fails_...` tests fail on the empty check.
  ```toml
  # The record of the skip-key hold (v2 ADR-017; owner decisions O1 and O4 of 2026-12-25). The installed versions of
  # these ten libraries are in the compute skip key (TRACKING_LIBRARIES in src/lakehouse/compute/input_key.py). A change
  # of one version computes every tracking match again: about 13.5 h on the Mac lake. tests/unit/test_skip_key_hold.py
  # fails when uv.lock and this record differ. Change this file only in a re-key cycle, in the commit that changes the
  # lock: docs/ops/deploy.md, "The re-key cycle of the skip-key libraries". `recorded` is the day of the last change.
  # The weekly review reads this file too (scripts/held_versions.py).
  recorded = <day>
  ```
- [ ] **Step 3: Write the body of `_record_problems`, and run the command of PG-1 Step 1.** The texts are those of
  Step 1. The date rule fails when the type of `recorded` is not `datetime.date`. The version rule fails when the
  versions of the lock are not exactly the one recorded version (`no version` when the lock has none), and its text
  ends with: "This change computes every tracking match again: about 13.5 h on the Mac lake, about 4 nightlies. Do it
  only as a re-key cycle: v2/docs/ops/deploy.md, "The re-key cycle of the skip-key libraries". Then change
  v2/skip-key-hold.toml in the same commit." Expected: `37 passed`.

### Task PG-4: The Dependabot policy for v2 (D4, O6; depends on P2, P13)
**Files:** Create: `v2/tests/unit/test_dependabot_policy.py`. Modify: `.github/dependabot.yml` (the `/v2` entry: the
limit, and the group `v2-dev-tooling`).
**Interfaces:** Consumes: `Policy`, `load_policy`, `entries_for` (PG-1). Produces: the group `v2-minor-patch` with
authlib outside it (T7 of VT-10 and DC-3 rely on it), and `_v2(policy: Policy) -> dict[str, Any]`, the one entry of
`/v2` (PG-6 uses it).
- [ ] **Step 1: Write the tests, with `_v2_problems(policy: Policy) -> list[str]` as an empty check, and run them.**
  `$V2 pytest tests/unit/test_dependabot_policy.py -q`. Expected: `10 failed, 1 passed`, with
  `KeyError: 'v2-minor-patch'`, `KeyError: 'open-pull-requests-limit'` or `AssertionError: []`.
  - `test_the_v2_policy_has_the_decided_values`: the real file gives `[]`.
  - `test_the_v2_check_fails_on_a_changed_value`: 10 cases. Each edit gives exactly one problem, `/v2 <word>: ...`.
    Word `group`: `applies-to` is `security-updates`; `patterns` is `["d*"]`; no `exclude-patterns`; `major` added to
    `update-types`; `dependency-type: development` added; a second group `other` with `patterns: ["x*"]`. Word
    `limit`: 5; no limit. Word `cooldown`: `default-days` is 3. Word `allow`: `[{"dependency-type": "all"}]`.
- [ ] **Step 2: Write the body of `_v2_problems`, and run the command of Step 1.** Each text ends with the value that
  it read. Expected: `test_the_v2_policy_has_the_decided_values` fails on the file of today and names `/v2 group:` (it
  reads `v2-dev-tooling`) and `/v2 limit: None`. The decided values: the groups whose `applies-to` is
  `version-updates` or absent are exactly `v2-minor-patch` with the four keys of Step 4. So a second version group
  fails too `(PA:one-version-group)`; `v2-python-security` does not count. The limit is 10, `cooldown` is
  `{"default-days": 7}`, and `allow` is `[{"dependency-type": "direct"}]`.
- [ ] **Step 3: Add the limit (depends on P13).** Put it between the `schedule` block of the `/v2` entry and its
  `cooldown:`. The comment gives the end condition `(PA:limit-end-condition)`. Expected: the comment holds the date.
  ```yaml
      # 10, not the default of 5 (owner decision P13, 2026-12-25): the group, each open major and the authlib pull
      # request share it, and 5 blocked the v2 queue in 2026-12. Ends when the owner sets another limit.
      open-pull-requests-limit: 10
  ```
- [ ] **Step 4: Replace the five lines of the group `v2-dev-tooling` (the exclusion depends on P2).** Do not change
  `v2-python-security`, `cooldown` and `allow`. Expected: `v2-dev-tooling` is gone, and the comment holds the date.
  ```yaml
        # One pull request each week for every minor and patch update (owner decision O6, 2026-12-25; guarded by
        # v2/tests/unit/test_dependabot_policy.py). No dependency-type: Dependabot's development and production classes
        # are unreliable for uv (see the "/" entry). A major stays an individual pull request. authlib is left out (owner
        # decision P2, 2026-12-25): 1.10 needs the check of v2/docs/ops/deploy.md, "Before a deploy that brings authlib
        # 1.10 or newer". The exclusion ends with the authlib line test of v2/tests/unit/test_web_auth.py, in one commit.
        v2-minor-patch:
          applies-to: version-updates
          patterns: ["*"]
          exclude-patterns: ["authlib"]
          update-types: ["minor", "patch"]
  ```
- [ ] **Step 5: Run the command of Step 1, then do the stub proof of `_v2_problems`.** Expected: `11 passed`; with the
  stub line the 10 planted cases fail with `AssertionError: []`; without it `11 passed`. Then run the command of PG-1
  Step 1. Expected: `37 passed`.

### Task PG-5: The Dependabot policy for the root, Terraform and the Actions (D7, R7, O2, O5)
**Files:** Modify: `.github/dependabot.yml` (the root entry, the `github-actions` entry, the `terraform` entry). Test:
`v2/tests/unit/test_dependabot_policy.py`; existing: `src/tests/test_terraform_env_dep_parity.py`
(`test_dependabot_only_dev_deps_grouped`).
**Interfaces:** Consumes: `Policy`, `load_policy`, `entries_for`, `UPDATE_TYPES` (PG-1). Produces: after the merge, no
version pull request for the root and for the AWS credentials action, and no update of any kind for Terraform. VF-14
(D9 step 3) reads that.
- [ ] **Step 1: Write the tests, with `_v1_problems(policy: Policy) -> list[str]` as an empty check, and run the
  command of PG-4 Step 1.** The entries are `("uv", "pip")` at `/`, `("terraform",)` at `/terraform/environments/dev`
  and `("github-actions",)` at `/`. Expected: `9 failed, 12 passed`, with `KeyError: 'open-pull-requests-limit'`,
  `KeyError: 'ignore'` or `AssertionError: []`.
  - `test_the_v1_and_infrastructure_policy_has_the_decided_values`: the real file gives `[]`.
  - `test_the_v1_check_fails_on_a_changed_value`: 9 cases. Each edit gives exactly one problem, and it starts with
    `<words>:`. `root limit`: 5; no limit. `terraform limit`: 5; no limit. `actions ignore`: no `ignore`; one update
    type removed; the item names `actions/checkout`. `actions group`: `patterns` is `["actions/*"]`; no `groups`.
- [ ] **Step 2: Write the body of `_v1_problems`, and run the command of PG-4 Step 1.** Each text ends with the value
  that it read. The decided values: both limits are 0, and an absent key is not 0. The items with the name
  `aws-actions/configure-aws-credentials` are exactly one, with its name and `list(UPDATE_TYPES)` and no other key.
  The Actions `groups` are `{"github-actions": {"patterns": ["*"]}}`. Expected:
  `test_the_v1_and_infrastructure_policy_has_the_decided_values` fails on the file of today with `root limit: None`,
  `terraform limit: None` and `actions ignore: []`.
- [ ] **Step 3: Set the root limit.** Put it between the `schedule` block of the root entry and its `allow:`. The
  groups and the `ignore` list of that entry do not change. Expected: the root entry holds the limit of 0.
  ```yaml
      # No version update for v1 (owner decision O2, 2026-12-25). A limit of 0 stops version updates only; security
      # updates still arrive. The groups and the ignore list below stay: they shape the security updates, and
      # test_dependabot_only_dev_deps_grouped reads them. Ends with the v1 retirement: remove this whole entry then.
      open-pull-requests-limit: 0
  ```
- [ ] **Step 4: Hold the AWS action.** Put this after the group of the Actions entry (`github-actions:` with
  `patterns: ["*"]`), at the end of that entry. Expected: the entry holds one `ignore` item, and its group is the
  same.
  ```yaml
      ignore:
        # Only terraform-plan.yml and terraform-apply.yml use this action, and they serve the v1 infrastructure (owner
        # decision O5, 2026-12-25). Ends with the v1 retirement, or with the first Terraform change that the owner wants.
        - dependency-name: "aws-actions/configure-aws-credentials"
          update-types: ["version-update:semver-major", "version-update:semver-minor", "version-update:semver-patch"]
  ```
- [ ] **Step 5: Set the Terraform limit.** Put this after the `schedule` block of the entry
  `directory: "/terraform/environments/dev"`, the last entry of the file. Expected: the entry holds the limit of 0,
  and its comment does not say that security updates arrive.
  ```yaml
      # No version update of a provider: they serve the v1 infrastructure only (owner decision O5, 2026-12-25). This
      # entry then gives no update of any kind, because Dependabot has no security updates for Terraform. Ends with the
      # v1 retirement, or with the first Terraform change that the owner wants.
      open-pull-requests-limit: 0
  ```
- [ ] **Step 6: Run the command of PG-4 Step 1, then do the stub proof of `_v1_problems`.** Expected: `21 passed`;
  with the stub line the 9 planted cases fail with `AssertionError: []`; without it `21 passed`.
- [ ] **Step 7: Check the users of the action.** `grep -rn "aws-actions/configure-aws-credentials" .github/workflows`.
  Expected: only `terraform-apply.yml:45` and `terraform-plan.yml:49`.
- [ ] **Step 8: Run the root policy test.** Expected: `1 passed`.
  `$ROOT pytest src/tests/test_terraform_env_dep_parity.py -k test_dependabot_only_dev_deps_grouped -q`

### Task WS-1: The caps record and its reader (D3, D2 item 8; depends on P5, P6)

**Files:**
- Create: `v2/dependency-caps.toml`, `v2/scripts/dependency_caps.py`, `v2/tests/unit/test_dependency_caps.py`
- Modify: `v2/tests/unit/test_cve_blockers.py:245` (the import guard)

**Interfaces:**
- Consumes: `load_script` and `V2_ROOT` of `v2/tests/support/sourcekit.py`; the names of three tests of PG-6.
- Produces: `v2/dependency-caps.toml`, an array `[[cap]]` with the fields of `Cap` as string keys; and a shared module
  `v2/scripts/dependency_caps.py` `(PA:caps-module)`, the one reader and the one order of releases of both weekly
  scripts. Each loads it by its path, because `scripts/` is not a package:
  ```python
  CAPS_NAME: Final = "dependency-caps.toml"
  type ReleaseKey = tuple[tuple[int, ...], int]
  @dataclass(frozen=True) class Cap: package: str; first_capped: str; requirement: str; ends_when: str
  def normalize(name: str) -> str  # the PEP 503 name
  def release_key(version: str) -> ReleaseKey | None  # None for a version that is not a final release
  def load_caps(path: Path) -> list[Cap]  # OSError for an absent file, ValueError for each other defect
  ```

- [ ] **Step 1: Write the 10 failing tests.** The base record is alpha 4.0.0. Expected: written.
  - `test_the_record_of_the_repository_holds_the_two_caps`: the real file gives exactly (rapidfuzz, 4.0.0) and
    (pandas, 3.0.0), in this order; the requirements hold `rapidfuzz<4.0,>=3.0` and `pandas<3`.
  - `test_an_absent_file_is_an_error`: `FileNotFoundError`. `test_a_file_that_is_not_toml_is_an_error`: `[[cap]`,
    `ValueError` with `line 1`. `test_a_file_with_no_record_is_an_error`: `""`, `cap = []`, only a comment:
    `ValueError` with `has no record`.
  - `test_an_empty_field_is_an_error`: `" "` in each of the four fields gives a `ValueError` that names the field.
    `test_a_capped_version_that_is_not_a_final_release_is_an_error`: a `ValueError` with `4.0.0rc1`.
    `test_a_second_record_for_one_package_is_an_error`: `alpha-x` and `Alpha_X` give a `ValueError` with `alpha-x`.
  - `test_a_version_that_is_not_a_final_release_has_no_key`: None for `1.0rc1`, `1.0a1`, `1.0b2`, `1.0.dev3`,
    `1.0.post1.dev0`, `1!1.0`, `1.0+local` and `""`.
    `test_releases_are_ordered_by_their_integers_and_then_by_the_post_number`: `0.9`, `1.0`, `1.0.post0`, `1.0.post1`,
    `1.0.post10`, `1.0.1`, `1.0.1.post1`, `1.2`, `1.10`, `2` rise, all different.
    `test_versions_that_differ_in_final_zeros_only_are_equal`: `4`, `4.0`, `4.0.0`; also `4.0.post1`, `4.0.0.post1`
    `(PA:weekly-details)`.
- [ ] **Step 2: Add `"dependency_caps"` to the tuple `("cve_blockers", "pip_audit")` of the import guard, and watch
  the tests fail.** `$V2 pytest tests/unit/test_dependency_caps.py tests/unit/test_cve_blockers.py -q`. Expected: each
  new test and the import guard fail with `FileNotFoundError` for `scripts/dependency_caps.py`. The others pass.
- [ ] **Step 3: Write `v2/scripts/dependency_caps.py`,** standard library only. A final release matches the whole
  pattern `[0-9]+(?:\.[0-9]+)*(?:\.post[0-9]+)?` (compiled at module level). The key is the tuple of the integers with
  no zeros at its end, then the post number, or -1 without one `(PA:weekly-details)`. `load_caps` follows
  `load_ignores` (`v2/scripts/pip_audit.py:50-64`); a second record is one with an equal `normalize(package)`, which
  the error names. Expected: the command of Step 2 gives one failure, `FileNotFoundError` for `dependency-caps.toml`.
- [ ] **Step 4: Write `v2/dependency-caps.toml`** (rapidfuzz depends on P5, pandas on P6). The comment of a record
  names the PG-6 tests that name its package `(PA:cap-comment-tests)`. Expected: the command of Step 2 gives PASS.
  ```toml
  # The version caps of v2: a package whose newer versions another dependency refuses (Dependabot spec of 2026-12-25).
  # The weekly job check-v2-blockers reads this file. scripts/cve_blockers.py fails when a capped version resolves:
  # then remove its record here, and the major-only `ignore` item in .github/dependabot.yml of a direct dependency.
  # scripts/held_versions.py does not count a capped release as days behind while its record stands (D2 item 8).
  # The probe fails when this file is absent or has no record. The commit that ends the last cap changes that rule.
  # The commit that ends a cap also changes test_dependency_caps.py and the tests that the comment of its record names.

  # tests/unit/test_dependabot_policy.py names rapidfuzz in test_the_major_only_items_equal_the_direct_caps, in
  # test_a_cap_without_its_item_is_found and in test_the_probe_plans_each_recorded_cap_on_the_real_project.
  [[cap]]
  package = "rapidfuzz"
  first_capped = "4.0.0"
  requirement = "metricflow requires rapidfuzz<4.0,>=3.0, and dbt-core requires metricflow"
  ends_when = "v2 takes a dbt-core whose metricflow allows rapidfuzz 4"

  # tests/unit/test_dependabot_policy.py names pandas in test_the_probe_plans_each_recorded_cap_on_the_real_project.
  [[cap]]
  package = "pandas"
  first_capped = "3.0.0"
  requirement = "taipy-gui requires pandas<3"
  ends_when = "v2 takes a taipy-gui that allows pandas 3; pandas is a skip-key library, so it moves in a re-key cycle"
  ```

### Task WS-2: The weekly probe re-tests each cap (D3, R7; depends on P5, P6)

**Files:**
- Modify: `v2/scripts/cve_blockers.py`: docstring, `probe` (`:166`), `_load_pip_audit` (`:196`), `main` (`:208`)
- Modify: `v2/tests/unit/test_cve_blockers.py`: `_project` (`:51`), the tests at `:185`, `:205`, `:212`, and new tests

**Interfaces:**
- Consumes: `Cap`, `CAPS_NAME`, `load_caps`, `normalize`, `release_key` (WS-1). `Outcome`, `Result`, `LockRunner`,
  `run_uv_lock`, `lock_versions`, `graph_changes`, `inject_constraint`, `classify`, `probe`, `main`, `PASSING` stay.
- Produces, in `cve_blockers.py` (PG-6 runs `plan_caps` on the real files), and the line of a cap that holds:
  `cap rapidfuzz: rapidfuzz>=4.0.0: BLOCKED: uv reports no solution: the cap still binds`.
  ```python
  class CapRecord(Protocol)  # the read-only str properties package, first_capped, requirement, ends_when
  class CapPlan: package: str; first_capped: str; floor: str; direct: bool; pyproject: str | None; reason: str = ""
      # frozen dataclass; pyproject is None when the cap cannot be tested, and reason says why
  def plan_caps(caps: Sequence[CapRecord], *, pyproject_text: str, locked: Mapping[str, tuple[str, ...]]) \
      -> list[CapPlan]  # one plan for each record, in file order; it runs no process
  def probe_cap(plan: CapPlan, *, project: Path, run_lock: LockRunner = run_uv_lock,
      timeout_s: int = DEFAULT_TIMEOUT_S) -> Result  # Result.id is "cap <package>"
  class Attempt: returncode: int; output: str; after: dict[str, tuple[str, ...]] | None  # frozen dataclass
  def attempt(project: Path, pyproject_text: str, *, run_lock: LockRunner, timeout_s: int) -> Attempt | None
  def _load_sibling(name: str) -> ModuleType  # in place of _load_pip_audit; the module name stays v2_<name>
  ```

- [ ] **Step 1: Give the test project a caps file.** `_project` gets the keywords `caps: str | None = _BETA_CAP` (None
  writes no `dependency-caps.toml`) and `pyproject: str = _PYPROJECT`. `_BETA_CAP` caps beta at 3.0; beta is
  transitive in `_BASE_LOCK`, and alpha is the direct pin. Expected: only these three present tests change.
  - `test_a_no_fix_entry_is_not_probed`: 2 calls, X-1 and the cap on beta.
    `test_main_returns_1_on_moved_or_unknown_and_0_on_blocked_or_collateral`: its runner gives no solution for a copy
    that does not hold `alpha>=1.5` (the cap).
  - `test_only_probes_one_entry_and_an_unknown_id_is_an_error`: `caps=None`, the same assertions. So `--only` probes
    no cap and does not read the caps file `(PA:weekly-details)`.
- [ ] **Step 2: Write the 5 failing tests of the planning step.** Expected: written.
  - `test_a_cap_on_a_direct_dependency_replaces_its_exact_pin`: alpha 4.0. `alpha==1.0` becomes `alpha>=4.0`, and
    `Alpha[x]==1.0` becomes `Alpha[x]>=4.0`; `direct` is True, `floor` is `alpha>=4.0`, no `constraint-dependencies`.
  - `test_a_cap_on_a_dev_dependency_replaces_its_exact_pin`: the pin is in the group `dev`, with a comment after it.
    `direct` is True, and the group becomes `["alpha>=4.0"]`. `test_a_cap_on_a_transitive_package_adds_the_floor`:
    beta 3.0. `direct` is False, the dependencies do not change, `constraint-dependencies` is `["beta>=3.0"]`.
  - `test_a_direct_cap_without_exactly_one_pin_line_gives_unknown_without_a_resolve`: `main` with `alpha>=1.0` (no
    pin), and with `alpha==1.0` in both lists. Exit 1, `cap alpha: alpha>=4.0: UNKNOWN: ` in the output, no resolve.
    `test_a_cap_on_a_package_that_is_not_in_the_lock_gives_unknown_without_a_resolve`: the same for a cap gamma 4.0,
    with `cap gamma: gamma>=4.0: UNKNOWN: `.
- [ ] **Step 3: Write the 4 failing tests of the outcomes and of the record file,** through `main`. Expected: written.
  - `test_only_a_cap_that_still_binds_passes`: beta 3.0, no advisory. The output holds
    `cap beta: beta>=3.0: <outcome>: `, and `the cap ended` for `MOVED` and `COLLATERAL` only. It never names
    `.github/dependabot.yml`: a transitive cap has no item `(PA:weekly-details)`. No solution gives `BLOCKED` and exit
    code 0. Each other case gives exit 1: a new lock with alpha 1.0, beta 3.0 is `MOVED`; alpha 1.1, beta 3.1 is
    `COLLATERAL`; alpha 1.0 with no beta, or with beta 2.9, is `UNKNOWN`; exit 2 of uv with a network error is
    `UNKNOWN`. `test_a_timeout_of_a_cap_gives_unknown`: `TimeoutExpired` gives exit 1 and
    `cap beta: beta>=3.0: UNKNOWN: `.
  - `test_the_end_of_a_direct_cap_names_the_record_and_the_ignore_item`: alpha 4.0, and a new lock with alpha 4.0.1.
    Exit 1; the output holds `the cap ended`, `dependency-caps.toml` and `.github/dependabot.yml`; the bytes of the
    project's `pyproject.toml`, `uv.lock` and `dependency-caps.toml` do not change.
  - `test_a_caps_file_that_is_absent_broken_or_empty_fails_the_run`: no file, an empty one, `[[cap]`, a record with
    `package` only. Exit 1, stderr names `dependency-caps.toml`, no resolve of any kind `(PA:weekly-details)`.
- [ ] **Step 4: Watch the tests fail.** `$V2 pytest tests/unit/test_cve_blockers.py -q`. Expected: the tests that call
  `plan_caps` FAIL with `AttributeError: module 'v2_cve_blockers' has no attribute 'plan_caps'`; the new tests through
  `main` FAIL (`assert 0 == 1`, or no `cap beta`); `test_a_no_fix_entry_is_not_probed` FAILS with `assert 1 == 2`. The
  `probe` tests pass.
- [ ] **Step 5: Extract `attempt` from `probe`** (today `:175-188`): the temporary copy, the write of
  `pyproject_text`, the call of `run_lock`. `after` is None for an exit code other than 0; the result is None after a
  timeout. The texts of `probe` stay. Run
  `$V2 pytest tests/unit/test_cve_blockers.py -q -k "(gives or resolve_sees or never_changes) and not cap"`. Expected:
  9 tests pass, and `probe` has no `TemporaryDirectory` of its own.
- [ ] **Step 6: Add the caps.** Expected: the command of Step 4 gives PASS, and the script holds no `_load_pip_audit`.
  - `plan_caps`: a package is direct when its normalized name is a requirement of `[project] dependencies` or of the
    group `dev`. The requirement must read `<name>[<extras>]==<version>` with no marker, and its quoted text must
    occur one time in the file; `==<version>` becomes `>=<first_capped>`. With no such pin or more than one,
    `pyproject` is None and the reason gives the number of exact pin lines. Another package uses `inject_constraint`.
    A package that `locked` does not hold gives None and `<package> is not in uv.lock`.
  - `probe_cap`: no `pyproject` gives `UNKNOWN` with the reason. A failed resolve goes through `classify`. After exit
    0 the result is `UNKNOWN` when the package left the lock, or when a version of it has no `release_key` or is below
    that of `first_capped`; else `COLLATERAL` with other changes, `MOVED` without. The detail of these two is `the cap
    ended: <package> <first_capped> or newer resolves now; remove its record from dependency-caps.toml`, and for a
    direct package also ` and its ignore item from .github/dependabot.yml`.
  - `main` without `--only` loads the caps before the first resolve; a defect gives `dependency-caps.toml: <error>` on
    stderr and exit 1. After the advisories it probes each plan and prints it in the line format of today, with its
    changes. Only `BLOCKED` passes. A failed cap also prints its `requirement: ` and `ends_when: ` lines.
  - The help of `--only` says that it probes no cap. The module docstring says: the probe reads both files; what each
    outcome means for a cap; only `BLOCKED` passes; each other direct pin stays exact, so a cap that only a newer
    dbt-core lifts shows in the first week after v2 takes that dbt-core.

### Task WS-3: The age of the skip-key hold and its bound (D2 item 8; depends on P6)

**Files:**
- Create: `v2/scripts/held_versions.py`, `v2/tests/unit/test_held_versions.py`
- Modify: `v2/tests/unit/test_cve_blockers.py` (the import guard)

**Interfaces:**
- Consumes: the names of WS-1; `v2/skip-key-hold.toml` with the TOML date `recorded` and the table `[versions]`, ten
  entries (PG-3); `TRACKING_LIBRARIES` of `v2/src/lakehouse/compute/input_key.py:184` (in a test only); the heading
  "The re-key cycle of the skip-key libraries" of `v2/docs/ops/deploy.md` (DC-3).
- Produces, in `held_versions.py` (the three row and report classes are frozen dataclasses):
  ```python
  HOLD_NAME = "skip-key-hold.toml"; BOUND_DAYS = 180; TIMEOUT_S = 30; BACKOFF_S = (2.0, 4.0)  # Final; waits of 3 tries
  class PypiError(Exception); type Fetch = Callable[[str], Mapping[str, Any]]; class CapRecord(Protocol)  # as in WS-2
  class LibraryRow: library: str; locked: str; newest: str; days_behind: int | None; capped: str
  class CapRow: package: str; first_capped: str; age_days: int | None; requirement: str
  class Report: libraries: tuple[LibraryRow, ...]; caps: tuple[CapRow, ...]; failures: tuple[str, ...]
  def load_hold(path: Path) -> dict[str, str]  # OSError; ValueError for no [versions] entry or for no release_key
  def fetch_project(name: str, *, sleep: Callable[[float], None] = time.sleep) -> Mapping[str, Any]
  def evaluate(hold: Mapping[str, str], caps: Sequence[CapRecord], fetch: Fetch, *, now: datetime) -> Report
  def render(report: Report) -> str  # Markdown
  def main(*, project: Path = V2_ROOT, fetch: Fetch = fetch_project, now: datetime | None = None,
      environ: Mapping[str, str] = os.environ) -> int
  ```

The locked versions come from `v2/skip-key-hold.toml`, not from `v2/uv.lock` `(PA:weekly-details)`; Guard 2 keeps the
two equal. xxhash 4.1.0 is from 2026-11-09T13:46Z, so the first red scheduled run is Monday 2027-05-10 (D2 item 8).

- [ ] **Step 1: Write the 5 failing tests of the numbers.** `NOW` is 2026-12-25T12:00Z. The hold: alpha 1.0, beta 2.0.
  The cap: gamma 4.0.0, `omega requires gamma<4.0.0`. The answers have the form of the PyPI JSON (`releases`,
  `upload_time_iso_8601`, `yanked`, `yanked_reason`): beta 2.0@9; gamma 3.0@400, 4.0.0@300; alpha for each test
  (`1.1@40` is a release 1.1 of 40 days ago). Expected: written.
  - `test_the_days_behind_run_from_the_upload_of_the_oldest_newer_release`: 0.9@400, 1.0@300, 1.1@40, 1.2@45, 2.0@5
    give newest 2.0 and 45 days. `test_a_current_library_is_zero_days_behind`: 0.9@400, 1.0@300 give 1.0 and 0.
    `test_a_post_release_counts`: 1.0@300, 1.0.post1@20 give 1.0.post1 and 20.
  - `test_a_prerelease_a_dev_release_a_yanked_and_an_empty_release_do_not_count`: 1.0@300, then 1.1rc1, 1.1.dev0 and a
    yanked 1.1 (each @250), and a 1.2 with no file give newest 1.0 and 0.
  - `test_the_bound_is_180_days`: 1.0@300, 1.1@180.9 gives exit 0. 1.1@181 gives exit 1, and stderr holds
    `alpha 1.0 is 181 days behind`, `re-key cycle`, `docs/ops/deploy.md` and `13.5 h`.
- [ ] **Step 2: Write the 7 failing tests of the caps and of each failure.** Expected: written.
  - `test_a_capped_release_does_not_count_and_has_a_column_of_its_own`: a cap `Alpha` 2.0.0, and 1.0@400, 2.0@337,
    2.1@300, 1.1@10. Exit 0; the rows are `| alpha | 1.0 | 1.1 | 10 | 2.0.0 (337 days) |` and
    `| Alpha | 2.0.0 | 337 | omega requires Alpha<2.0.0 |`.
  - `test_a_capped_package_that_is_no_skip_key_library_is_in_the_second_table_only`: gamma has one row,
    `| gamma | 4.0.0 | 300 | omega requires gamma<4.0.0 |`.
  - `test_each_defect_of_a_release_list_fails`: exit 1, and stderr holds
    `alpha 1.0 is not in the release list of PyPI` (only 0.9, 1.1); `alpha 1.0 is yanked: wrong wheel` (a line break
    in the reason); `gamma 4.0.0 is not a release` (only 3.0, 4.0.1); `alpha: PyPI cannot be read`
    (`{"message": "Not Found"}`).
  - `test_no_answer_from_pypi_fails_and_the_tables_are_still_written`: each request raises `PypiError`. Exit 1; stdout
    holds `| alpha | 1.0 | not read | not read | |`; stderr holds `<name>: PyPI cannot be read` for alpha, beta and
    gamma, and `13.5 h` exactly one time `(PA:weekly-details)`.
  - `test_an_absent_or_empty_record_file_fails`: each of the two record files, empty and then absent, gives exit 1,
    and stderr names the file. `test_a_recorded_version_that_is_not_a_final_release_is_an_error`: `load_hold` gives a
    `ValueError` with `1.0rc1` `(PA:weekly-details)`. `test_a_yanked_capped_version_is_still_a_release`: gamma 4.0.0
    is yanked. Exit 0, and a row starts with `| gamma | 4.0.0 | 300 |` `(PA:weekly-details)`.
- [ ] **Step 3: Write the 5 failing tests of the request, of the summary and of the real record.** A stand-in for
  `urllib.request.urlopen` records each call, and raises `URLError("no route")` for the first n. Expected: written.
  - `test_a_request_uses_https_the_default_certificate_check_and_a_timeout_of_30_s`: one failure, then an answer. Both
    calls are `https://pypi.org/pypi/silly-kicks/json` with `timeout=30` and no other option; the waits are `[2.0]`.
    `test_a_request_stops_after_three_tries`: `PypiError` with `no route`, 3 calls, the waits `[2.0, 4.0]`.
  - `test_the_tables_and_the_failures_go_to_the_step_summary`: 1.1@10 gives exit 0, 1.1@200 gives exit 1. The file of
    `GITHUB_STEP_SUMMARY` keeps its text `before`, and gets the alpha row (`| alpha | 1.0 | 1.1 | <age> | |`), the
    gamma row, and only at 200 days `days behind, and the limit is 180`. stdout holds the alpha row too.
  - `test_the_script_asks_pypi_for_each_library_and_for_each_capped_package_one_time`: `main` on the real `V2_ROOT`
    with each request refused. Exit 1; the names asked are `TRACKING_LIBRARIES` and `rapidfuzz`, each one time.
    `test_the_real_record_gives_a_row_for_each_skip_key_library`: the names of `load_hold` equal `TRACKING_LIBRARIES`.
- [ ] **Step 4: Add `"held_versions"` to the tuple of the import guard, and watch the tests fail.**
  `$V2 pytest tests/unit/test_held_versions.py tests/unit/test_cve_blockers.py -q`. Expected: each new test gives an
  error with `FileNotFoundError` for `scripts/held_versions.py`, and the import guard FAILS with the same error.
- [ ] **Step 5: Write the script with `failures=()` always,** so that each failure case is seen red. Expected: the
  command of Step 4 gives 8 failures, each with `assert 0 == 1`: the bound, the four defects of a release list, no
  answer, the names asked, the summary at 200 days. The other tests pass.
  - Read each project (the normalized names of hold and caps) one time. A release has at least one file. It is yanked
    when each file is yanked. Its upload time is the earliest one of its files that are not yanked, or of all for a
    yanked release. It counts when it has a `release_key`, is not yanked and is below the cap of its package. `newest`
    is the highest that counts, or `none`. `days_behind` is `(now - uploaded).days` of the earliest upload among those
    above the locked version, or 0.
  - The column of the cap is `<first_capped> (<age> days)`, or empty. The age runs from the upload of the first capped
    version, also a yanked one `(PA:weekly-details)`. After a `PypiError`, or for an answer with no usable `releases`,
    `newest` and the numbers print as `not read`, and the cap column as `<first_capped> (not read)`.
  - `fetch_project` catches `OSError`, `http.client.HTTPException` and `ValueError`; after 3 tries the last one
    becomes the `PypiError`. Write the address as an f-string inside the call, so that ruff sees `https://`. If WS-5
    Step 1 still reports S310, add `# noqa: S310 - a constant https address`.
  - `main` prints the tables, and appends them (UTF-8) to the file of `GITHUB_STEP_SUMMARY` when `environ` has it. An
    `OSError` or a `ValueError` of a record file gives `<file name>: <error>` on stderr and exit 1.
  - The docstring states what counts, the bound, the two record files and the command of the weekly job. `render`
    gives two Markdown tables; an empty last cell prints as `| |`.
  - Heading `## Age of the skip-key libraries`; text `"Days behind" counts from the upload of the oldest newer
    release. 0 is current. Above 180 the job fails.`; columns Library, Locked version, Newest release, Days behind,
    Capped release (its age).
  - Heading `## Version caps`; text `A capped version does not install, because of the requirement in its row. The
    weekly probe tests each cap.`; columns Package, First capped version, Age in days, Requirement.
- [ ] **Step 6: Add the failures** to `evaluate`: `<library> <locked> is <n> days behind, and the limit is 180` (n
  above 180); `<library> <locked> is not in the release list of PyPI`; `<library> <locked> is yanked: <reason>` (on
  one line, or `no reason given`); `<package> <first_capped> is not a release of the package on PyPI`;
  `<name>: PyPI cannot be read: <error>`. With failures, `main` returns 1; it writes each one and then this note, one
  time, to stderr and to the step summary. Expected: the command of Step 4 gives PASS, with no skip.
  ```text
  A skip-key library moves only in a re-key cycle (v2/docs/ops/deploy.md, "The re-key cycle of the skip-key
  libraries"): bump every outdated skip-key library together, and change v2/skip-key-hold.toml in the same commit.
  A re-key computes every match of a lake again: about 13.5 h on the Mac Mini, which is about 4 nightlies.
  ```

### Task WS-4: The step of the weekly review and its condition (D2 item 8; depends on P6)

**Files:**
- Modify: `.github/workflows/cve-blocker-review.yml`: the comment `# The v2 re-test ...`, and a new last step
- Modify: `v2/tests/unit/test_cve_blockers_workflow.py`

**Interfaces:**
- Consumes: `v2/scripts/held_versions.py` (WS-3). Produces: the step "Report the age of the skip-key libraries and of
  the version caps" (VF-16).

- [ ] **Step 1: Write the failing test** `test_the_probe_and_the_age_table_each_run_whatever_the_other_gave`: in
  `check-v2-blockers`, `_PROBE_RUN` and the new constant `_TABLE_RUN` (the `run` text of Step 2) are each the `run` of
  exactly one step; the later one has the `if` value `${{ !cancelled() }}`; neither the job nor a step has
  `continue-on-error`. The docstring names the table. Expected:
  `$V2 pytest tests/unit/test_cve_blockers_workflow.py -q` FAILS at the count of `_TABLE_RUN` (`assert 0 == 1`); the
  others pass.
- [ ] **Step 2: Add the step with no condition,** which plants the failing case of §5.1. Expected: the command of Step
  1 FAILS at the condition (`assert None == '${{ !cancelled() }}'`).
  ```yaml
      # GitHub skips a step after a failed one by default. With the condition, the probe and the table each run
      # whatever the other gave, and the job fails when one of them fails.
      - name: Report the age of the skip-key libraries and of the version caps
        run: uv run --isolated --no-project --python 3.12 python scripts/held_versions.py
  ```
- [ ] **Step 3: Add `if: ${{ !cancelled() }}`** between `name` and `run`. Expected: the command of Step 1: 3 passed.
- [ ] **Step 4: Correct the comment of the job** (no test). It also says: the probe re-tests each cap of
  `v2/dependency-caps.toml`, and there only `BLOCKED` passes; the second script reports how far the skip-key libraries
  are behind, with a limit of 180 days; `test_cve_blockers.py` keeps both scripts on the standard library. Expected:
  the comment holds the three facts, and the command of Step 1 gives PASS.

### Task PG-6: The hold of the rapidfuzz major, tied to the caps record (D3, D4; depends on P5, P6)
**Files:** Modify: `.github/dependabot.yml` (the end of the `/v2` `ignore` list). Test:
`v2/tests/unit/test_dependabot_policy.py`.
**Interfaces:** Consumes, from WS-1: `v2/dependency-caps.toml` with its two records (rapidfuzz 4.0.0; pandas 3.0.0,
which depends on P6), and `CAPS_NAME`, `load_caps(path: Path) -> list[Cap]`, `Cap.package` and `Cap.first_capped` of
`v2/scripts/dependency_caps.py` `(PA:caps-module)`. Consumes, from WS-2, in `v2/scripts/cve_blockers.py`:
`lock_versions` and `plan_caps(caps, *, pyproject_text, locked) -> list[CapPlan]` in the order of the file; fields
`package`, `floor`, `direct`, `pyproject` (`None` when the cap cannot be tested) and `reason`. Consumes:
`load_policy`, `normalize_name`, `direct_dependencies` (PG-1); `_v2` (PG-4); `V2_ROOT`, `load_script`. Produces: the
`ignore` item that the message of an ended cap (WS-2) names, and the test names that WS-1 writes into the comment of
each cap record `(PA:cap-comment-tests)`. rapidfuzz: the three tests of Step 1. pandas:
`test_the_probe_plans_each_recorded_cap_on_the_real_project` only.
- [ ] **Step 1: Write three tests on the real files.** Major-only items are the `/v2` `ignore` items whose
  `update-types` are exactly `["version-update:semver-major"]`; direct caps are the recorded packages that are direct
  dependencies. Both compare normalized names. Expected: 24 cases in the file.
  - `test_the_major_only_items_equal_the_direct_caps`: the direct caps are `{"rapidfuzz"}`, and the major-only items
    equal them. A comment says that the commit that ends the cap changes the first line.
  - `test_a_cap_without_its_item_is_found`: with the item `rapidfuzz` removed, the two sets differ.
  - `test_the_probe_plans_each_recorded_cap_on_the_real_project`: `plan_caps` on the real `pyproject.toml`, `uv.lock`
    and caps file gives, in this order of assertions: (1) no plan has `pyproject=None` (the list of the reasons is
    `[]`); (2) the plans are exactly the records, each floor is `<package>>=<first_capped>`, and `(floor, direct)` is
    `("rapidfuzz>=4.0.0", True)`, then `("pandas>=3.0.0", False)`; (3) for rapidfuzz, `[project] dependencies` gain
    only `rapidfuzz>=4.0.0` and lose only the one `rapidfuzz==` pin, and `[tool.uv]` does not change; (4) for pandas,
    `[project]` does not change, and `constraint-dependencies` of `[tool.uv]` is `["pandas>=3.0.0"]`.
- [ ] **Step 2: Run the command of PG-4 Step 1, and see it fail.** Expected: `2 failed, 22 passed`: the first test
  with `assert set() == {'rapidfuzz'}`, the second with `ValueError: list.remove(x): x not in list`. The third passes.
- [ ] **Step 3: See the third test fail one time.** In the test, for one run of that command, add
  `text = text.replace("rapidfuzz==", "rapidfuzz~=")` after the read of `pyproject.toml`. Then remove the line.
  Expected with the line: it fails at assertion 1, and the reason of rapidfuzz names the number of exact pin lines.
- [ ] **Step 4: Add the item (depends on P5).** Put it after the item `xxhash` of the `/v2` `ignore` list. Expected:
  the list holds 8 items, and the comment holds the date.
  ```yaml
        # The major of rapidfuzz does not resolve: metricflow, which dbt-core requires, needs rapidfuzz<4.0 (owner
        # decision P5, 2026-12-25). Ends when the weekly probe reports that the cap in v2/dependency-caps.toml ended:
        # remove this item and that record in one commit. The comment of the record names the tests that change too.
        - dependency-name: "rapidfuzz"
          update-types: ["version-update:semver-major"]
  ```
- [ ] **Step 5: Run the two policy test files.**
  `$V2 pytest tests/unit/test_skip_key_hold.py tests/unit/test_dependabot_policy.py -q`. Expected: `61 passed`. Guard
  1 accepts the item: it does not hold all three types.

### Task VP-2: The import guard and psutil as a production pin (5.1, P4 (b); depends on P4)
**Files:** Create (Test): `v2/tests/unit/test_declared_dependencies.py`. Modify: `v2/tests/support/sourcekit.py`,
`v2/tests/unit/test_cve_blockers.py` (Test), `v2/pyproject.toml`.
**Interfaces:** Consumes: the tests of v2-tests green on the lock of `main` (VT-11), and T1 and T2 passed on three
systems with it (VT-12): no pin moves before both. `test_cve_blockers.py` after WS-1 to WS-3; `sourcekit.V2_ROOT`.
Produces: `sourcekit.third_party_imports(source: str) -> set[str]`, one import scan for its two users
`(PA:import-scan-shared)`; the pin `psutil==7.2.2`; the import guard.
- [ ] **Step 1: Write the table and the signatures** in the new test file. Its docstring gives the reason (P4 (b)):
  only sparse-dot-topn brought psutil into a production install. Expected: five entries, four functions.
  ```python
  #: An import with no pin of its own: the import name, and the declared package whose requirement brings it.
  TRANSITIVE_IMPORTS: Final[Mapping[str, str]] = {
      "botocore": "boto3",
      "gevent": "taipy-gui",
      "jinja2": "dbt-core",
      "pandas": "silly-kicks",
      "scipy": "scikit-learn",
  }


  def declared_dependencies(pyproject_text: str) -> set[str]: ...  # normalised names, no version, no extra
  def lock_requirements(lock_text: str) -> dict[str, set[str]]: ...  # each package with its `dependencies`
  def undeclared_imports(
      imports: set[str], declared: set[str], distributions: Mapping[str, Sequence[str]]
  ) -> set[str]: ...
  def unproven_entries(
      table: Mapping[str, str], declared: set[str], requirements: Mapping[str, set[str]]
  ) -> list[str]: ...
  ```
  A name is normalised as Dependabot does it: lower case, and each run of `-`, `_`, `.` is one `-` (a pattern compiled
  at module level). `undeclared_imports` gives each import of which no distribution is declared: one declared
  distribution is enough (`dbt` has three), and an unknown name is its own distribution. `unproven_entries` gives one
  text for each entry whose parent is not declared or does not require it.
- [ ] **Step 2: Write the seven tests in the same file.** The first two read the real `pyproject.toml`, `uv.lock`,
  `importlib.metadata.packages_distributions()` and each `*.py` of `v2/src/lakehouse` (without the name `lakehouse`).
  Expected: the file holds these seven tests.
  | Test | Asserts |
  | --- | --- |
  | `test_each_third_party_import_is_declared_or_a_table_entry` | the scan holds psutil, gevent, yaml and sklearn (it reads the real tree); `undeclared - set(TRANSITIVE_IMPORTS) == set()` |
  | `test_the_lock_proves_each_table_entry` | `unproven_entries` of the real table gives `[]` |
  | `test_a_declared_name_has_no_version_and_no_extra` | `Silly_Kicks[parse-dfl]==4.0`, `sdk>=1.45.1`, `plain` give `{"silly-kicks", "sdk", "plain"}` |
  | `test_the_scan_reads_import_statements_and_literal_import_module_calls` | `import os`, `from yaml import safe_load`, `import importlib`, `from importlib import import_module`, and in a function `import psutil`, `import_module('gevent')`, `importlib.import_module('a.b')`, `import_module('.sibling', 'lakehouse.ui')`, `import_module(f'lakehouse.ui.pages.{name}')` give `{"yaml", "psutil", "gevent", "a"}` |
  | `test_an_undeclared_import_is_reported` | imports yaml, dbt, stray; declared pyyaml, dbt-core; distributions yaml: PyYAML, dbt: dbt-adapters and dbt-core; the result is `{"stray"}` |
  | `test_a_table_entry_that_its_parent_does_not_require_is_reported` | table botocore: boto3, scipy: flask; both parents declared; boto3 requires botocore, flask requires werkzeug; one text, which names scipy and flask |
  | `test_a_table_entry_with_an_undeclared_parent_is_reported` | table botocore: boto3; only flask declared; boto3 requires botocore; one text, which names botocore and boto3 |
- [ ] **Step 3: Move the scan and watch the guard fail.** Move `third_party_imports` from `test_cve_blockers.py` to
  `sourcekit.py`, after `load_script`, and add it to `__all__`. New rule (`web/main.py:140` loads gevent so): a call
  of the name or attribute `import_module` with a string constant as first argument counts; a relative name (it starts
  with `.`) does not. `test_cve_blockers.py` imports it from `sourcekit` and loses `import ast` and `import sys` when
  `grep -nE "\b(ast|sys)\." tests/unit/test_cve_blockers.py` finds no use. Then, in the background:
  `$V2 pytest tests/unit/test_declared_dependencies.py tests/unit/test_cve_blockers.py -q`. Expected: exactly one
  FAIL, `test_each_third_party_import_is_declared_or_a_table_entry`, with `Extra items in the left set:` and
  `'psutil'`. Another name in that set is a finding for the owner.
- [ ] **Step 4: Watch the table fail.** Plant two edits of `TRANSITIVE_IMPORTS`, one at a time; run the command of
  Step 3 after each, then remove the edit. Expected: with the gevent entry deleted, the first test names `'gevent'`
  beside `'psutil'`; with `"scipy": "flask"`, `test_the_lock_proves_each_table_entry` fails too and names both.
- [ ] **Step 5: Move the pin and watch the guard pass.** `"psutil==7.2.2",` (the locked version) goes from the group
  `dev` to `[project] dependencies`, between opentelemetry-sdk and pyarrow. Run the command of Step 3. Expected: all
  tests pass; `grep -n "psutil" pyproject.toml` prints one line, above `[dependency-groups]`;
  `git diff --stat -- uv.lock` prints nothing.

### Task VP-3: The pins and the version (D3, R5, R6; depends on P2, P4, P5, P10)
**Files:** Create (outside the repository): `$R/v2_lock_diff.py`. Modify: `v2/pyproject.toml`.
**Interfaces:** Consumes: the psutil line of VP-2; `$R/v2-uv.lock.base` of VP-1. Produces: the pins that VP-4 locks;
version `0.4.2`; `v2_lock_diff.py BASE NEW`, exit 0 only for the lock diff of the spec.

The 23 packages that change (R5, R6). P: production pin. D: dev pin. L: lock only. F: the floor pin stays.
| Package | Old | New | | Package | Old | New | | Package | Old | New | |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| authlib (P2) | 1.9.1 | 1.9.12 | P | grimp | 3.20 | 3.21 | L | pyyaml | 6.0.3 | 6.0.5 | P |
| boto3 | 1.44.10 | 1.45.5 | P | hf-xet | 1.7.0 | 1.8.2 | L | rapidfuzz (P5) | 3.14.6 | 3.14.7 | P |
| botocore | 1.44.15 | 1.45.5 | L | huggingface-hub | 2.4.0 | 2.8.0 | P | ruff | 0.17.6 | 0.17.8 | D |
| cryptography | 50.0.2 | 51.0.1 | P | import-linter | 2.17 | 2.18 | D | scikit-learn | 1.9.1 | 1.10.0 | P |
| dbt-core | 1.12.6 | 1.12.8 | P | opentelemetry-api | 1.45.2 | 1.46.2 | P | sparse-dot-topn | 1.2.0 | 1.2.1 | P |
| dbt-core-experimental-parser | 2.0.8 | 2.0.15 | L | opentelemetry-sdk | 1.45.2 | 1.46.2 | F | types-boto3 (Step 4) | 1.44.10 | 1.45.5 | D |
| dbt-duckdb | 1.11.1 | 1.12.0 | P | opentelemetry-semantic-conventions | 0.66b2 | 0.67b2 | L | zstandard | 0.25.0 | 0.26.0 | P |
| filelock | 4.3.3 | 4.7.0 | P | pyarrow-stubs | 20.0.0.20260819 | 26.0.1.20261216 | D | | | | |

- [ ] **Step 1: Write the lock check** `v2_lock_diff.py`: one-time, standard library only (`tomllib`), with the table
  as its constant `CHANGED`. It prints one line `<what>: found <x>, wanted <y>` for each failed check and exits 1.
  With none it prints `lock diff as in the spec; 23 packages; newest upload <time>` and exits 0. Expected: the file
  holds the 23 packages and these eight checks: (1) the revision of NEW is 5; (2) the package names of both locks are
  equal; (3) the packages with a changed version, without `lakehouse`, are exactly `CHANGED`, with both versions, and
  a missing change gives `version of <name>: found None, wanted (...)`; (4) the `[[package]]` blocks that differ in
  any field are exactly those of `CHANGED` and `lakehouse`; (5) `lakehouse` has version 0.4.2; (6) its `requires-dist`
  holds psutil `==7.2.2` and opentelemetry-sdk `>=1.45.1`; (7) its `requires-dev` group `dev` holds no psutil,
  types-boto3 `==1.45.5` with no extra, and types-boto3-s3 `==1.44.6` (one line for each name); (8) the newest
  `upload-time` of the files of the `CHANGED` packages in NEW is at least 7 days old at the run.
- [ ] **Step 2: Watch the check fail.** `$V2 --no-sync python "$R/v2_lock_diff.py" "$R/v2-uv.lock.base" uv.lock`
  (`--no-sync` keeps the environment while a lock is under test). Expected: exit 1 with 29 lines: 23 of check 3
  (`found None`), one of check 4 (no block differs), one of check 5 (0.4.1), one of check 6 (psutil is absent), three
  of check 7 (psutil is there, types-boto3 is `==1.44.10` with the extra s3, types-boto3-s3 is absent). Checks 1, 2
  and 8 pass, because NEW is still the lock of `main`.
- [ ] **Step 3: Set the 13 production pins** (P) to `==<New>`; the comment of cryptography stays. Expected: 13 changed
  lines. The six held pins are as before: `defusedxml==0.7.1`, `duckdb==2.0.0`, `numpy==2.5.4`, `pyarrow==26.0.1`,
  `silly-kicks[parse-dfl]==4.145.0`, `xxhash==4.0.2`.
- [ ] **Step 4: Set the 4 dev pins** (D) to `==<New>`. `types-boto3[s3]==1.44.10` becomes two lines,
  `types-boto3==1.45.5` and `types-boto3-s3==1.44.6`. Expected: five new lines, and
  `grep -n "types-boto3\[" pyproject.toml` prints nothing.
- [ ] **Step 5: Write the reason of the floor pin (depends on P10).** Expected: it is above the unchanged pin.
  ```toml
      # The one pin that is not exact (v2/AGENTS.md): the sdk requires the api of its own version, and Dependabot
      # moves one package at a time, so two exact pins could never move. The lock fixes the installed version.
  ```
- [ ] **Step 6: Correct the comment of the override.** `dbt-core 1.12.6 needs python-dotenv>=1.2` names 1.12.8, whose
  metadata has `Requires-Dist: python-dotenv>=1.2`. Expected: no text `1.12.6` in the file.
- [ ] **Step 7: Raise the version** from `0.4.1` to `0.4.2`. No test pins it; check 5 reads it. Expected:
  `git grep -n "0\.4\.1" -- . ':!uv.lock'` prints two records of the release 0.4.1, which stay: one in
  `docs/ops/deploy.md`, one in `docs/plans/2026-12-01-v2-local-install-plan.md`.
- [ ] **Step 8: Read the diff.** `git diff -- pyproject.toml`. Expected: the version line, 13 production lines, 4 dev
  lines of which one is now two, the moved psutil line, the comments of Steps 5 and 6, and no other line.

### Task VP-4: The relock of `v2/uv.lock` with uv 0.13.7 (D3, R6, 5.1, section 8; depends on P2, P4, P5, P10)
**Files:** Modify: `v2/uv.lock` (by `uvx uv@0.13.7 lock` only).
**Interfaces:** Consumes: the pins and `$R/v2_lock_diff.py` of VP-3; the record
`D:/Temp/claude-skunk/scratch/dep2/v2-tests-main-lock.txt` of VT-11 with the results of VT-12. Produces: the final
`v2/uv.lock` (revision 5), the synced `v2/.venv`, and `$R/v2-tests.sha256`.
- [ ] **Step 1: Record the test files of v2-tests and each helper that v2-tests creates or changes,** which must pass
  unchanged on the new lock. First run the scan of VT-11 Step 2 again, from the repository root. Expected:
  `scan exit 0`, so no file below `v2/tests` needs an allowlist comment after its hash is recorded. If the scan names
  a line, mark it by the rule of that step before the record. If its file is one of the two of the record of VT-11,
  stop: VT-12 ran that file with the recorded hash. Then record the hashes. Expected: 15 lines, and the first two
  values equal those of the record of VT-11. Else stop: a file is missing, or somebody edited a recorded value.
  ```bash
  (cd tests && sha256sum unit/test_raw_encryption.py unit/test_resolve_golden.py unit/test_dbt_materialisation.py \
    unit/test_dbt_visibility_carry.py unit/test_web_auth.py unit/test_ledger.py unit/test_lease_ledger.py unit/test_deploy_hf.py \
    unit/test_doctor_hf.py unit/test_config_store.py unit/test_storage_local.py support/{encryptedkit,oidckit,ledgerkit,spacekit}.py) > "$R/v2-tests.sha256"
  ```
- [ ] **Step 2: Check the time.** `date -u`. Expected: later than 2026-12-25 23:46:06 UTC. Else wait until then:
  filelock 4.7.0 is inside the 7-day wait.
- [ ] **Step 3: Relock,** in the background: `$E uvx uv@0.13.7 lock --upgrade-package "botocore==1.45.5"`. Expected:
  exit 0, and the output has `Updated botocore v1.44.15 -> v1.45.5`.
- [ ] **Step 4: Check the lock diff** before any install, with the command of VP-3 Step 2. Expected: exit 0 and
  `lock diff as in the spec; 23 packages; newest upload 2026-12-18 23:46:05.467000+00:00`. So no other package moved,
  and none of the ten skip-key libraries. If another package of class L is newer than in the table, copy
  `$R/v2-uv.lock.base` over `uv.lock` and repeat Step 3 with one more `--upgrade-package "<name>==<New>"`
  `(PA:transitive-hold)`. Any other difference: stop, and bring it to the owner.
- [ ] **Step 5: Check that the lock is complete for its uv version,** in the background:
  `$E uvx uv@0.13.7 lock --check`. Expected: exit 0.
- [ ] **Step 6: Check that the local uv accepts the lock** `(PA:local-uv-check)`, in the background:
  `$E uv lock --check`. Both HF Dockerfiles pin this uv (0.9.28), and `src/lakehouse/deploy/local.py` installs with
  `uv sync --locked`, which makes the same comparison. Expected: exit 0. A failure is a finding for the owner: a
  deploy with this uv would refuse the lock.
- [ ] **Step 7: Update the environment,** in the background: `$E uv sync --frozen`. Expected: exit 0;
  `sed -n 2p uv.lock` prints `revision = 5`; the command of Step 4 gives the same line again.

### Task VP-5: The tests of the cycle on the new lock (D3, 5.1; depends on P2, P4, P5)
**Files:** none change. The task runs existing tests, so it has no new test.
**Interfaces:** Consumes: the `v2/.venv` and `$R/v2-tests.sha256` of VP-4; the test files of v2-tests;
`test_skip_key_hold.py` (PG-3); `test_dependabot_policy.py` (PG-6). Produces: the result that the expected values of
`main` hold on the new lock. A failure is a finding for the owner: do not change an expected value or a test.
- [ ] **Step 1: Prove that no file changed.** `(cd tests && sha256sum -c "$R/v2-tests.sha256")`. Expected: 15 lines,
  all `OK`.
- [ ] **Step 2: Run the four groups,** one after the other, in the background. Expected: all tests pass in each. Group
  2 runs with the pytest plugin of huggingface-hub 2.8.0 (R8), and group 3 is the first run of dbt-duckdb 1.12.0.
  Group 4 shows that no skip-key library moved, and that the cap test finds `rapidfuzz==3.14.7`.
  ```bash
  # 1: T1, T2, T4, T6, T7, the import guard.  2: T5, the hub tests, the secret seal.  3: T3.  4: Guard 2, the policy tests.
  $V2 pytest tests/unit/test_raw_encryption.py tests/unit/test_resolve_golden.py tests/unit/test_web_auth.py tests/unit/test_config_store.py \
    tests/unit/test_storage_local.py tests/unit/test_declared_dependencies.py tests/unit/test_cve_blockers.py tests/unit/test_input_key.py -q
  $V2 pytest tests/unit/test_ledger.py tests/unit/test_lease_ledger.py tests/unit/test_hfkit_reset.py tests/unit/test_deploy_hf.py \
    tests/unit/test_doctor_hf.py tests/unit/test_storage_hf_mocked.py tests/unit/test_no_hf_dependency.py tests/unit/test_suite_secret_seal.py -q
  $V2 pytest tests/unit/test_dbt_materialisation.py tests/unit/test_dbt_visibility_carry.py -q
  $V2 pytest tests/unit/test_skip_key_hold.py tests/unit/test_dependabot_policy.py -q
  ```

### Task VP-6: The rename of the two import-linter options, with its two proofs (D3, R8, 5.1)
**Files:** Modify: `v2/pyproject.toml` (the three contracts that have the options). Temporary, removed in the same
step: one import in `v2/src/lakehouse/web/csrf.py` or `v2/src/lakehouse/formats.py`.
**Interfaces:** Consumes: import-linter 2.18 and grimp 3.21 (VP-4; 2.17 does not know the new names); `$R/il217.txt`
(VP-1). Produces: six contracts with no deprecated option; the four failure texts in the ledger (VF-1).
- [ ] **Step 1: See the deprecation warnings.** `$V2 lint-imports --no-cache`. Expected: exit 0,
  `Contracts: 6 kept, 0 broken.`, and in three contracts warnings for `ignore_imports` and
  `unmatched_ignore_imports_alerting`.
- [ ] **Step 2: Rename, and see no warning.** The keys become `ignored_imports` and
  `unmatched_ignored_imports_alerting`; the values stay. Run the command of Step 1. Expected: exit 0,
  `Contracts: 6 kept, 0 broken.`, no text `deprecated`; `grep -n "ignore_imports" pyproject.toml` prints nothing, and
  `grep -cE "^(unmatched_)?ignored_imports" pyproject.toml` prints `6`.
- [ ] **Step 3: First proof, no match is lost.** `$V2 lint-imports --no-cache --verbose`. For each of the three
  contracts, add the numbers "(n matching imports)" below its line "Ignored imports:". Expected: 6 contracts kept, and
  the sums of `$R/il217.txt`: 14 (Taipy and Flask), 1 (boto3), 5 (huggingface_hub). In the first,
  `lakehouse.ui.** -> taipy` and `lakehouse.web.** -> flask` have 7 each, the other six have 0, which is allowed.
- [ ] **Step 4: Second proof, each forbidden contract still catches an import.** One row at a time: copy the file to
  `$R/planted.bak`, add the import as its last line, run the command of Step 1 (no `--verbose`, because that mode
  skips the new search, R8), and copy the backup back. Expected for each row: exit 1, the named contract `BROKEN`, the
  module of the planted import in the report, and `Contracts: 5 kept, 1 broken.` Record the four texts in the ledger.
  | File in `src/lakehouse/` | Planted line | Contract that must be `BROKEN` |
  | --- | --- | --- |
  | `web/csrf.py` | `import lakehouse.raw.encryption` | UI and web reach the lake only through the services layer |
  | `formats.py` | `import flask` | Only the UI and web packages import Taipy and Flask |
  | `formats.py` | `import boto3` | Only the storage package imports boto3 |
  | `formats.py` | `import huggingface_hub` | Only storage and the HF Jobs scheduler import huggingface_hub |
- [ ] **Step 5: Prove that no planted import stays.**
  `git diff --stat -- src/lakehouse/web/csrf.py src/lakehouse/formats.py`, then the command of Step 1. Expected: no
  output, then `Contracts: 6 kept, 0 broken.`

### Task VP-7: The stale ignore comments and the version texts in the code (D3, R8)
**Files:** Modify, below `v2/src/lakehouse/`: `bronze/arrow.py`, `runs/dbt.py`, `storage/hf.py`, `storage/ledger.py`;
below `v2/tests/`: `unit/test_storage_hf_mocked.py`, `hf/test_space_hf_live.py`.
**Interfaces:** Consumes: pyarrow-stubs 26.0.1.20261216 and huggingface-hub 2.8.0 in `v2/.venv` (VP-4);
`storage/ledger.py` after VT-8. Produces: no interface (DC-5 changes the document texts of the same kind). No unit
test can fail for a comment: a pyright rule gives the red and the green run, and searches check the rest. No file here
is in a code-module list of the skip key (R7).
- [ ] **Step 1: See the two stale comments.** Add the temporary first line
  `# pyright: reportUnnecessaryTypeIgnoreComment=true` to `arrow.py`; in the background,
  `$V2 pyright src/lakehouse/bronze/arrow.py`. Expected: the rule reports `reportUnknownMemberType` and
  `reportUnknownVariableType` at the two calls of `schema.field`, and not `reportUnknownMemberType` at `sort_by`,
  `write_table` and `read_table`. If it reports only `reportUnknownVariableType` there, record that in the ledger and
  change nothing `(PA:partial-ignores)`.
- [ ] **Step 2: Correct the comments of `arrow.py`** `(PA:stub-texts)`, and no code. Remove the
  `# pyright: ignore[...]` comment at the two calls of `schema.field(name)`. At `writer: Any = pq.write_table` the
  reason becomes `stubs: write_table partially unknown`, because the new stubs type `use_dictionary` as
  `bool | list[str]`. The module docstring names pyarrow-stubs 26, and as partially unknown `Table.sort_by`,
  `parquet.write_table` and `parquet.read_table`; the `Schema` fields and the type `bool` go; its last two sentences
  stay. Expected: `grep -c "pyright: ignore" src/lakehouse/bronze/arrow.py` prints `4` (before: 6), and no text
  `pyarrow-stubs 20` stays.
- [ ] **Step 3: See the clean run.** Run the command of Step 1 with the temporary line, then remove the line and run
  it again. Expected: no report at a call of `schema.field`, then `0 errors`.
- [ ] **Step 4: Correct the comment at `manager._ENV` in `runs/dbt.py`.** It becomes
  `# dbt-duckdb has no public close; close_all skips it while a handle is open` (1.11.1 only dropped the environment;
  1.12.0 closes it when no handle is open). The explicit close stays: it must not depend on the open handles.
  Expected: no text `close_all drops it only`, and no other change.
- [ ] **Step 5: Correct the texts that name the hub version** (D3, D10). Four name the pinned version and get `2.8.0`:
  the docstrings of `BucketApi` (`storage/hf.py`) and `LedgerApi` (`storage/ledger.py`),
  `huggingface_hub 2.3.0 signatures` (`test_storage_hf_mocked.py`) and `# HfApi 2.3.0` (`test_space_hf_live.py`). One
  is observed behaviour: `# as in huggingface_hub 2.3.0:` (`test_storage_hf_mocked.py`) becomes
  `# as observed with huggingface_hub 2.3.0:`, wrapped at 120 characters. Expected:
  `git grep --untracked -n "2\.3\.0" -- src tests/hf tests/unit/test_storage_hf_mocked.py` prints only that text.
- [ ] **Step 6: Prove the four pinned texts.** `$V2 python -c` prints `huggingface_hub.__version__` and, for each
  `HfApi` method below, the used parameters that its `inspect.signature` lacks. Expected: `2.8.0` and 8 empty lists.
  ```text
  batch_bucket_files: bucket_id, add, delete   list_bucket_tree: bucket_id, prefix, recursive   get_bucket_paths_info: bucket_id, paths
  download_bucket_files: bucket_id, files, raise_on_missing_files   repo_info: repo_id, repo_type   cancel_job: job_id
  hf_hub_download: repo_id, filename, repo_type, revision   create_commit: repo_id, operations, commit_message, parent_commit, repo_type
  ```
- [ ] **Step 7: Search for a text that the bump made false.** `--untracked` reads the new files of the cycle too.
  Expected: the pin `types-boto3-s3==1.44.6`; the observed text of Step 5; and the texts of v2-tests that name the
  versions that wrote a recorded value or an old file pattern (`test_raw_encryption.py`, `test_resolve_golden.py`,
  `test_dbt_materialisation.py`), which are records. Class any other line by the rule of Step 5.
  ```bash
  git grep --untracked -nE -e "\b(1\.9\.1|1\.44\.[0-9]+|50\.0\.2|1\.12\.6|1\.11\.1|4\.3\.3|2\.[34]\.0|1\.45\.2)\b" \
    -e "\b(6\.0\.3|3\.14\.6|1\.2\.0|0\.25\.0|2\.17|0\.17\.6)\b" -e "stubs 20" -- pyproject.toml src scripts dbt deploy tests ':!tests/fixtures'
  ```
- [ ] **Step 8: Mark the one line of `test_storage_hf_mocked.py` that detect-secrets names** `(PA:commit-scan)`. From
  the repository root: `$E uvx --from detect-secrets==1.5.0 detect-secrets-hook --baseline .secrets.baseline
  v2/tests/unit/test_storage_hf_mocked.py v2/tests/hf/test_space_hf_live.py`. Expected: exit 1, and one named line:
  the constant of the fake gateway key in `test_storage_hf_mocked.py` (line 25 at `170d0e61`). Its value is
  synthetic. Add `  # pragma: allowlist secret` to the end of that line, after its `# noqa` comment, as
  `v2/src/lakehouse/sources/pining.py:55` has it. Run the scan again. Expected: exit 0, and
  `git status --porcelain -- .secrets.baseline` prints nothing. The file is not in the hash list of VP-4 Step 1, and
  VP-8 runs the static checks after this step.
- [ ] **Step 9: Run the tests of the changed files,** in the background. Expected: all tests pass.
  `$V2 pytest tests/unit/test_storage_hf_mocked.py tests/unit/test_ledger.py tests/unit/test_tracking_layout.py -q`

### Task VP-8: The static gate of v2 on the new lock (5.1; depends on P2)
**Files:** none change. This task runs gates that exist, so it has no new test.
**Interfaces:** Consumes: the results of VP-2 to VP-7. Produces: a v2 tree that passes the static steps of
`.github/workflows/v2-ci.yml` (lines 48 to 55, and the audit at lines 78 to 79). VF-1 repeats the gate later.
- [ ] **Step 1: Ruff and import-linter.** `$V2 ruff check .`, `$V2 ruff format --check .`, `$V2 lint-imports`.
  Expected: `All checks passed!`; no file that would be reformatted; `Contracts: 6 kept, 0 broken.` no `deprecated`.
- [ ] **Step 2: Pyright strict, with all targets together,** in the background, with no pytest at the same time:
  `$V2 pyright`. Expected: `0 errors`. R8 checked a part of the targets only, so an error here is new information. Fix
  a real type error, and do not clear it with a new `ignore` comment.
- [ ] **Step 3: The audit (depends on P2),** in the background: `$V2 python scripts/pip_audit.py`. Expected: exit 0
  and `pip-audit: clean apart from 15 justified ignores`. A new advisory stops the task and goes to the owner; one for
  authlib (GHSA-7wgf-r6fq-5h3c) is the case that P2 describes.
- [ ] **Step 4: Read the change of this part.** `git status --short` with the 11 paths of the Files lines of VP-2,
  VP-3, VP-4 and VP-7. Expected: 10 lines with ` M`, and the new test file with `??`. Nothing is staged or committed;
  the one commit of the cycle belongs to VF-11.

### Task WS-5: Both scripts against the real PyPI, and the static checks (5.1; depends on P5, P6)

**Files:**
- Create, outside the repository only: `$S/planted_cap.py`, `$S/probe-branch.log`, `$S/held-branch.log`

**Interfaces:**
- Consumes: the relocked `v2/uv.lock` and `v2/pyproject.toml`, and the environment synced to them (VP-8);
  `v2/skip-key-hold.toml` (PG-3); WS-1 to WS-4. Produces: the two logs for VF-16 (D9 step 5).

- [ ] **Step 1: Run the static checks,** one after the other, pyright in the background and never with pytest.
  Expected: `All checks passed!`; no file that ruff would format; `0 errors`.
  ```bash
  $V2 ruff check scripts tests/unit
  $V2 ruff format --check scripts tests/unit
  $V2 pyright scripts/{dependency_caps,cve_blockers,held_versions}.py \
    tests/unit/test_{dependency_caps,cve_blockers,held_versions,cve_blockers_workflow}.py
  ```
- [ ] **Step 2: Record the hashes, then run the probe** in the background: `sha256sum pyproject.toml uv.lock`, then
  `$WEEKLY scripts/cve_blockers.py > "$S/probe-branch.log" 2>&1; echo "exit $?"`. Expected: two hash lines, kept for
  Step 4; `exit 0`; the 14 advisory entries with a fixed release are `BLOCKED` or `COLLATERAL`; `PYSEC-2026-4304` is
  not probed; the log holds `cap rapidfuzz: rapidfuzz>=4.0.0: BLOCKED: uv reports no solution: the cap still binds`,
  and the same line for `cap pandas: pandas>=3.0.0`. Another outcome of a cap is a finding for the owner, because P5
  and P6 rest on it. So is a `MOVED` of an advisory: the new lock then frees its fix.
- [ ] **Step 3: Prove with the real uv that an ended cap fails.** `planted_cap.py` copies `v2/pyproject.toml` and
  `v2/uv.lock` into a new temporary folder, and writes there `pip-audit-ignores.toml` with `ignore = []` and a caps
  file with one record (rapidfuzz, `3.14.0`, both texts `planted`). It loads `v2/scripts/cve_blockers.py` by its path,
  registers it in `sys.modules`, and exits with `main([], project=<that folder>)`. Run `$WEEKLY "$S/planted_cap.py"`
  in the background. Expected: exit 1, and a line `cap rapidfuzz: rapidfuzz>=3.14.0: MOVED: the cap ended: ...` that
  names `dependency-caps.toml` and `.github/dependabot.yml`.
- [ ] **Step 4: Run the table** in the background:
  `$WEEKLY scripts/held_versions.py > "$S/held-branch.log" 2>&1; echo "exit $?"`. Then run
  `sha256sum pyproject.toml uv.lock` again. Expected: the two hash lines of Step 2, so no run changed a project file;
  `exit 0`, and ten rows in the first table. xxhash 4.0.2 has the largest number, the whole days since
  2026-11-09T13:46Z. pandas 2.3.3 has 0 days and `3.0.0 (<n> days)` in the column of the cap; n is the whole days
  since 2026-01-21T15:50Z. rapidfuzz 4.0.0 and pandas 3.0.0 are in the second table.
- [ ] **Step 5: Run the test files of this part,** in the background, after pyright. Expected: PASS, with no skip.
  ```bash
  $V2 pytest tests/unit/test_{dependency_caps,cve_blockers,held_versions,cve_blockers_workflow}.py \
    tests/unit/test_{pip_audit_ignores,secret_registry_guard}.py -q
  ```

### Task PG-7: The check of the whole policy file (D2, D4, D7, 5.1; depends on P2, P4, P5, P6, P13)
**Files:** No repository file changes, and there is no new test: the task checks PG-1 to PG-6. Scratch:
`D:/Temp/claude-skunk/scratch/dep2/schema/`.
**Interfaces:** Consumes: the final `.github/dependabot.yml`, `.github/workflows/v2-ci.yml`, `policykit.py` and the
two test files; the relocked `v2/uv.lock` and the synced `v2/.venv` (VP-4). Produces: a checked policy file for DC-7,
and the one schema check of the cycle. VF-2 does not repeat it.
- [ ] **Step 1: Read the policy diff.** `git diff HEAD -- .github/dependabot.yml .github/workflows/v2-ci.yml`.
  Expected: (1) the only removed lines are the last line of the comment above the `/v2` entry and lines of
  `v2-dev-tooling`; (2) the `/v2` `ignore` list has 8 items: twisted, the six of the hold, and rapidfuzz, and no item
  names numba, llvmlite, scipy, pandas or authlib; (3) the limits are 0 (root), 10 (`/v2`) and 0 (Terraform), and the
  groups and the `ignore` list of the root are the same; (4) `v2-ci.yml` has four new lines and no removed line.
- [ ] **Step 2: Check that each answer date is there.** `grep -c "decision P[0-9]*, 2026-12-25"
  .github/dependabot.yml`. Expected: `3` (P13, P2 and P5).
- [ ] **Step 3: Validate the file against the published schema, in the background** `(PA:schema-tool)`. Expected:
  `ok -- validation done`, exit 0. If it names a key that `main` holds too, or if the tool or the URL does not answer,
  stop and report it. Do not change the policy file for it.
  ```bash
  $E uvx --exclude-newer 2026-12-18T00:00:00Z check-jsonschema \
    --schemafile https://json.schemastore.org/dependabot-2.0.json .github/dependabot.yml
  ```
- [ ] **Step 4: See the schema check fail.** Write a copy of the policy file to `dependabot.yml` in the scratch
  folder, with `open-pull-requests-limit: "ten"` in place of `open-pull-requests-limit: 10`. Run the command of Step 3
  on that copy. Expected: exit 1, and the output names `ten`. If it exits 0, stop and report it.
- [ ] **Step 5: Run the static checks.** `$V2 ruff check <files>` and `$V2 ruff format --check <files>`, with
  `tests/support/policykit.py`, `tests/unit/test_skip_key_hold.py` and `tests/unit/test_dependabot_policy.py`. Then
  `$V2 pyright`, in the background, with no pytest at the same time. Expected: `All checks passed!`,
  `3 files already formatted`, `0 errors`.
- [ ] **Step 6: Run the command of PG-6 Step 5 on the new lock.** Expected: `61 passed`, and `v2/skip-key-hold.toml`
  still holds the ten versions of PG-3 Step 2. A failure of `test_the_lock_holds_exactly_the_recorded_versions` means
  that the relock moved a skip-key library: correct the relock, not the record. The pin is now `rapidfuzz==3.14.7`.

### Task V1-1: The root relock and its lockstep (D5, R2, R3, R6; depends on P1, P3, P7)

**Files:**
- Modify: `uv.lock` (by `uv lock`); and, by `scripts/sync_tf_env_pins.py` only,
  `terraform/modules/workflows/main.tf:1976`, `.pre-commit-config.yaml:8`
- Test (no change; the pin parity tests are the failing tests of this task):
  `src/tests/test_terraform_env_dep_parity.py`, `src/tests/test_precommit_ruff_pin_parity.py`

**Interfaces:**
- Consumes: nothing. Produces: the final root `uv.lock` (mlflow-skinny 3.18.2, python-multipart 0.0.32, pyyaml 6.0.5,
  ruff 0.17.8; plotly stays at 7.1.0, P7); `"mlflow-skinny==3.18.2"` in the `analytics` environment of `main.tf`;
  `rev: v0.17.8`; the root `.venv` synced with the CI extras; the base lock `$S/root-uv.lock.base`.

- [ ] **Step 1: Keep the base lock.** `git status --porcelain -- uv.lock pyproject.toml`, then `cp uv.lock
  $S/root-uv.lock.base`. Expected: no output.
- [ ] **Step 2: Lock the three targets (background).** `$E uv lock --upgrade-package "mlflow-skinny==3.18.2"
  --upgrade-package "pyyaml==6.0.5" --upgrade-package "ruff==0.17.8"`. Expected: exit 0; four packages change.
- [ ] **Step 3: Check the lock diff.** `$E PYTHONPATH=. uv run --no-sync python
  D:/Temp/claude-skunk/scratch/lock_diff.py $S/root-uv.lock.base uv.lock`, `sed -n 2p uv.lock`, and `git status
  --porcelain -- pyproject.toml`. Expected: mlflow-skinny 3.16.1 to 3.18.2, python-multipart ABSENT to 0.0.32, pyyaml
  6.0.3 to 6.0.5, ruff 0.17.6 to 0.17.8, `moved: 4`; then `revision = 3`; then nothing. Another: stop, ask the owner.
- [ ] **Step 4: Check that the hub pin of the weekly job equals the lock** `(PA:hub-pin-check)`. A comment in the
  workflow asks for it. `grep -A1 '^name = "huggingface-hub"' uv.lock` and `grep -n "huggingface-hub=="
  .github/workflows/cve-blocker-review.yml`. Expected: 2.4.0 in both. No edit.
- [ ] **Step 5: Sync the CI environment (background).** `$E uv sync --frozen --extra analytics --extra embeddings
  --extra mlflow --extra jax` (`python-ci.yml:81`). Expected: exit 0. If the build fails on
  `dbt_project/dbt_packages`, run `python-ci.yml:75-78` with its placeholder variables, then sync again.
- [ ] **Step 6: Watch 3 tests fail.** `$E uv run --no-sync pytest src/tests/test_terraform_env_dep_parity.py
  src/tests/test_precommit_ruff_pin_parity.py -q`. Expected: `test_tf_exact_pins_match_uv_lock`: `[analytics]
  mlflow-skinny: TF pins 3.16.1 but resolved 3.18.2`. `test_the_precommit_hook_pins_the_locked_ruff`: `pins ruff
  ['0.17.6'], uv.lock has 0.17.8`. `test_the_fixer_agrees_the_file_is_already_in_sync`: `fixer reports drift the
  checker did not`.
- [ ] **Step 7: Write the lockstep, never by hand.** `$E uv run --no-sync python scripts/sync_tf_env_pins.py`, the
  same with `--check`, `git diff -U0 -- terraform .pre-commit-config.yaml`, then the tests of Step 6. Expected: `2
  pin(s) updated.`; `All TF env pins, CI dbt pins and the pre-commit ruff pin are in sync with uv.lock.`; two files
  with one changed line each, `"mlflow-skinny==3.18.2",` and `rev: v0.17.8`; all tests pass.
- [ ] **Step 8: Import the new client (background).** `$E MLFLOW_DISABLE_AGENT_HINT=1 uv run --no-sync python -c
  "import mlflow, mlflow.pyfunc, yaml; print(mlflow.__version__, yaml.__version__)"`. Expected: `3.18.2 6.0.5`.
- [ ] **Step 9: Run the new ruff on the CI paths.** `$E uv run --no-sync ruff --version`, `$E uv run --no-sync ruff
  check src/ scripts/`, `$E uv run --no-sync ruff format --check src/ scripts/`. Expected: `ruff 0.17.8`; clean.

### Task V1-2: The audit gives findings, skipped dependencies and the suppressed count as data (D8)

**Files:**
- Modify: `scripts/audit_resolutions.py` (`AuditResult`, `classify_audit`, the docstring section "THREE OUTCOMES")
- Test: `src/tests/test_audit_resolutions.py` (new class `TestFindingsAsData`;
  `test_stderr_never_changes_the_verdict`)

**Interfaces:**
- Consumes: the JSON report of pip-audit 2.10.1: a resolved dependency has `name`, `version` and `vulns` (each with
  `id` and `aliases`); a skipped one has `name` and `skip_reason`.
- Produces: the frozen dataclass `Finding(package: str, version: str, advisory_id: str, aliases: tuple[str, ...] =
  ())`; `parse_suppressed_count(stderr: str) -> int | None`; three fields of `AuditResult`, filled for each parseable
  report: `findings: tuple[Finding, ...] = ()` (each advisory of each package, uncut, in report order), `skipped:
  tuple[str, ...] = ()` (each name with a `skip_reason`) and `suppressed: int | None = None`. `outcome`, `detail` and
  `_MAX_NAMED_PACKAGES` keep their behaviour.

- [ ] **Step 1: Write the failing tests.** `TestFindingsAsData` gets the four tests of the table. To pin that the
  number is information only, `test_stderr_never_changes_the_verdict` loops over three noise texts: the one of today
  and the first and the third sentence with 88. Its assertion stays. Expected: four new tests.

  | Test | Input | Assertions |
  | --- | --- | --- |
  | `test_each_advisory_of_each_package_is_carried` | exit 1; `pkg0` to `pkg11`, version `1.0`, each with `CVE-2026-<i>` and the alias `GHSA-<i>`; `pkg0` also has `PYSEC-2026-99` with no `aliases` key | `outcome is FINDINGS`; `len(findings) == 13`; `findings[0] == Finding("pkg0", "1.0", "CVE-2026-0", ("GHSA-0",))`; `findings[1] == Finding("pkg0", "1.0", "PYSEC-2026-99", ())`; `findings[-1].package == "pkg11"`; `"and 7 more" in detail` |
  | `test_a_clean_report_has_no_finding` | `classify_audit(0, _CLEAN_REPORT)` | `findings == ()` |
  | `test_a_skipped_dependency_is_carried` | exit 0; one dependency `{"name": "torch", "skip_reason": "not on PyPI"}` | `skipped == ("torch",)` |
  | `test_the_summary_sentence_gives_the_suppressed_count` | parametrized, each after the line `WARNING:pip_audit._cli:--no-deps is supported`. **88:** `Found 69 known vulnerabilities, ignored 88 in 10 packages`; `Found 1 known vulnerability, ignored 88 in 1 package`; `No known vulnerabilities found, 88 ignored`. **0:** `Found 69 known vulnerabilities in 10 packages`; `Found 1 known vulnerability in 1 package`; `No known vulnerabilities found`. **None:** `ERROR: everything is on fire`; the empty text | `parse_suppressed_count(stderr) == count`; `classify_audit(0, _CLEAN_REPORT, stderr).suppressed == count` |

- [ ] **Step 2: Watch the tests fail** with `AUDIT_TESTS`. Expected: the collection error `ImportError: cannot import
  name 'Finding' from 'scripts.audit_resolutions'`.
- [ ] **Step 3: Write the code.** Two regular expressions at module level, with `re.MULTILINE` and anchored at the
  line start, read the two forms. A sentence with no ignored part gives 0; no sentence gives `None`. The docstring
  says: the suppressed count is the one number that is read from stderr, because the JSON report does not hold it; it
  is information only, and no outcome depends on it. Then use `AUDIT_TESTS`. Expected: all pass.
- [ ] **Step 4: Watch the verdict test fail once.** For a moment return `Outcome.UNKNOWN` when
  `parse_suppressed_count(stderr)` is `None`, and use `AUDIT_TESTS`. Expected: `test_stderr_never_changes_the_verdict`
  fails. Undo the change and run again. Expected: all pass.

### Task V1-3: The hold record, its void rules, the baseline match and the HELD block (D8, O3; depends on P8, P9)

**Files:**
- Modify: `scripts/audit_resolutions.py` (types and registry after `SPACE_REPOS`; functions before `main`)
- Test: `src/tests/test_audit_resolutions.py` (new class `TestOwnerHold`)

**Interfaces:**
- Consumes: `Finding`, `AuditResult.findings`, `.skipped`, `.suppressed` (V1-2); `SPACE_REPOS`.
- Produces (standard library only, because the weekly job uses `uv run --no-project`): the frozen dataclasses
  `OwnerHold(sha256: str, reason: str, reference: str, recorded: date, expires: date, baseline: tuple[Finding, ...])`
  and `HeldTarget(name: str, hold: OwnerHold, result: AuditResult)`; `OWNER_HOLDS: Mapping[str, OwnerHold] = {}`
  (target name to hold; V1-6 fills it); and the seven functions below. `recorded` is the day of the audit that gave
  the baseline. `expires` is the first day on which the hold is void.

| Function | Rule |
| --- | --- |
| `requirements_sha256(text: str) -> str` | the hex digest of the UTF-8 bytes of the text that `fetch_space_requirements` returns, before `strip_local_versions` |
| `unknown_hold_targets(holds: Mapping[str, OwnerHold]) -> list[str]` | sorted, each key that is not a target name of `SPACE_REPOS` |
| `hold_void_reasons(hold: OwnerHold, *, requirements: str, today: date) -> tuple[str, ...]` | `()` while the sha256 is equal and `today < hold.expires`; else one text for each broken condition: `the deployed requirements.txt changed (sha256 <now>, the hold records <recorded>)`, then `the hold expired on <ISO date>` |
| `new_findings(findings: Sequence[Finding], baseline: Sequence[Finding]) -> tuple[Finding, ...]` | each finding for which no baseline finding of the same package and version shares an id; the ids are `advisory_id` and `aliases`, on both sides |
| `require_complete_report(result: AuditResult) -> AuditResult` | unchanged when `skipped` is empty; else `UNKNOWN` with `the report skipped <n> dependency(ies): <each name>`, the diagnostics kept |
| `held_block(held: HeldTarget) -> str` | the lines below, in this order; no list is cut |
| - its first line (2 spaces) | `  HELD space-production: 1 new finding(s); 13 finding(s) in 12 package(s)` |
| - then (4 spaces) | `reason: <reason>`; `reference: TODO.md D67`; `recorded: 2026-12-25; the hold ends on 2027-03-25`; `suppressed: 88`, or `suppressed: not reported` for `None` |
| - then each finding (8 spaces) | `pkg0 1.0 CVE-2026-0 (aliases: GHSA-0)`, with no bracket for no alias; a new one has 4 spaces and `NEW ` in front: `    NEW pkg0 1.0 PYSEC-2026-99` |
| `held_note(held: Sequence[HeldTarget]) -> str` | `""` for no held target; else `HELD, not counted as clean: <name> (<n> finding(s), <m> new)`, with `; ` between two targets |

- [ ] **Step 1: Write the fixtures and the failing tests** in `TestOwnerHold`. Expected: the file holds 12 new tests.

  | Fixture or test | Input | Assertion |
  | --- | --- | --- |
  | the constants, with types | `_REQUIREMENTS = "flask==3.1.1\n"`; `_RECORDED = date(2026, 12, 25)`; `_EXPIRES = date(2027, 3, 25)`; `_DAY_BEFORE = date(2027, 3, 24)` | |
  | `_TWELVE`; `_report(rows) -> str` | 13 rows `(package, version, id, aliases)`: one for each of the 12 packages of V1-2 Step 1, then `("pkg0", "1.0", "PYSEC-2026-99", [])`; a pip-audit JSON report of such rows | |
  | `_hold(baseline=None, *, sha256=None) -> OwnerHold` | for `None`: `_TWELVE` and the sha256 of `_REQUIREMENTS`. The reason is `the owner holds this Space`, the reference is `TODO.md D67`, and the dates are `_RECORDED` and `_EXPIRES` | |
  | `test_the_sha256_is_over_the_utf8_bytes_of_the_text` | `requirements_sha256("é\n")` | `== hashlib.sha256(b"\xc3\xa9\n").hexdigest()` |
  | `test_the_day_before_the_expiry_date_holds` | `_hold()`, `_REQUIREMENTS`, `_DAY_BEFORE` | `hold_void_reasons(...) == ()` |
  | `test_the_expiry_date_and_each_later_day_are_void` | the same, `today` in `_EXPIRES` and `date(2027, 3, 29)` | `== ("the hold expired on 2027-03-25",)` |
  | `test_other_requirements_are_void` | `requirements="flask==3.1.3\n"`, `today=_RECORDED` | one reason; it starts with `the deployed requirements.txt changed (sha256 ` |
  | `test_a_finding_outside_the_baseline_is_new` | the baseline and `extra = Finding("pkg3", "1.0", "CVE-2026-500", ("GHSA-500",))` | `new_findings(...) == (extra,)` |
  | `test_an_alias_in_the_baseline_is_not_new` | `Finding("pkg3", "1.0", "PYSEC-2026-7", ("CVE-2026-3", "GHSA-3"))` | `new_findings(...) == ()` |
  | `test_the_same_id_on_another_version_is_new` | `moved = Finding("pkg3", "1.1", "CVE-2026-3", ("GHSA-3",))` | `new_findings(...) == (moved,)` |
  | `test_a_skipped_dependency_makes_the_report_incomplete` | `AuditResult(Outcome.FINDINGS, "x", "evidence", skipped=("torch",))` | `outcome is UNKNOWN`; `"torch" in detail`; `diagnostics == "evidence"` |
  | `test_a_lock_resolution_cannot_be_held` | `{"space-production": _hold()}`, then `{name: _hold()}` for each `label(r)` of `RESOLUTIONS` | `unknown_hold_targets` gives `[]`, then `[name]` for each |
  | `test_each_key_of_the_real_registry_is_a_space_target` | `OWNER_HOLDS` | `unknown_hold_targets(OWNER_HOLDS) == []` |
  | `test_the_block_lists_each_package_version_and_id` | `HeldTarget("space-production", _hold(_TWELVE[:-1]), classify_audit(1, _report(_TWELVE), "Found 13 known vulnerabilities, ignored 88 in 12 packages"))` | the first line is that of the table above, its two leading spaces included; `"<package> <version> <id>"` of each of the 13 rows; `block.count("NEW ") == 1`; `NEW pkg0 1.0 PYSEC-2026-99`, `the owner holds this Space`, `TODO.md D67`, `2026-12-25`, `2027-03-25` and `suppressed: 88` are in the block |
  | `test_the_note_names_each_held_target_with_its_counts` | the same held target; an empty list | `HELD, not counted as clean: space-production (13 finding(s), 1 new)`; `""` |

- [ ] **Step 2: Watch the tests fail** with `AUDIT_TESTS`. Expected: an `ImportError` for a new name.
- [ ] **Step 3: Write the types, the empty registry and the seven functions.** The comment above `OWNER_HOLDS` says: a
  hold covers a deployed Space target only, never a lock resolution and never `UNKNOWN`; it ends when the requirements
  change or on its expiry date (ADR-075). Then use `AUDIT_TESTS`. Expected: all pass.
- [ ] **Step 4: Watch the registry guard fail.** Put `"base"` with `OwnerHold("", "", "", date(2026, 12, 25),
  date(2027, 3, 25), ())` into `OWNER_HOLDS`. Use `AUDIT_TESTS`. Expected:
  `test_each_key_of_the_real_registry_is_a_space_target` fails with `['base'] == []`. Remove it. Expected: all pass.

### Task V1-4: The weekly audit applies a hold (D8, O3; depends on P8, P9)

**Files:**
- Modify: `scripts/audit_resolutions.py` (`main`; the module docstring)
- Test: `src/tests/test_audit_resolutions.py` (new class `TestHeldTargetInMain`)

**Interfaces:**
- Consumes: each name of V1-3; `audit`, `audit_resolution`, `fetch_space_requirements`, `report_diagnostics`.
- Produces: `main(argv: list[str] | None = None, *, holds: Mapping[str, OwnerHold] | None = None, today: date | None =
  None) -> int` (`None` means `OWNER_HOLDS` and the UTC date of now); `write_step_summary(blocks: Sequence[str],
  final: str) -> None`. The verification part reads `  HELD space-production: `, the final line that starts with `OK:
  ` or `FAIL: `, and `HELD, not counted as clean: `.

| Case | Behaviour of `main` |
| --- | --- |
| a key of `holds` is not a Space target | before each audit: `ERROR: an owner hold can cover a deployed Space only: <names>`, exit 1 |
| a target without a hold; a held target | the path of today; the void reasons come from the fetched text; the audit result passes `require_complete_report` |
| it is `UNKNOWN` (the audit, a skipped dependency or the fetch) | the target fails the job as today; no HELD block |
| it has a void reason (sha256 or expiry) | the target fails the job, whatever the audit found; no HELD block. The failure list has a row `  VOID     <name>: <reason>` for each reason, and a `FINDINGS` or `UNKNOWN` result keeps its own row. After the list: `VOID: the owner hold no longer applies. Remove its record from OWNER_HOLDS in scripts/audit_resolutions.py, or ask the owner for a new one.` |
| the hold applies, and it is `CLEAN` or `FINDINGS` | print `<outcome>: <detail>` and the diagnostics as today, then `held_block`. The target is not a failure and not a clean target |
| the final text of a green run | the `OK: ` line of today; its numbers leave out each held target. With a held target, one space and `held_note` follow on the same line |
| the final text of a failed run | `FAIL: <n> target(s) not clean:` counts each target one time, also with two rows. With a held target, `held_note` is the last line, after the explanations of today `(PA:hold-final-line)` |
| `write_step_summary`, called one time at the end | nothing without `GITHUB_STEP_SUMMARY`; else it appends, in UTF-8, one fenced text block with each HELD block and the final text, uncut. For a failed run that text is the `FAIL` line, its rows and the note |

- [ ] **Step 1: Write the failing tests** in `TestHeldTargetInMain`. Its docstring says: each test passes its own
  registry and its own date, and none compares the real hold with the real clock. An autouse fixture removes
  `GITHUB_STEP_SUMMARY`. "13 findings" means `stdout=_report(_TWELVE)`. NOTE means `HELD, not counted as clean:
  space-production (13 finding(s), 0 new)`. Expected: the file holds 13 tests.

  | Test | Input | Assertions |
  | --- | --- | --- |
  | the helper `_run(monkeypatch, capsys, *, stdout, stderr="", returncode=1, hold=None, today=_RECORDED) -> tuple[int, str]` | it replaces in the module `fetch_space_requirements` (returns `_REQUIREMENTS`) and `audit` (returns `classify_audit(returncode, stdout, stderr)`), and calls `main(["--only", "space-production"], holds={"space-production": hold or _hold()}, today=today)` | it gives the exit code and the captured stderr |
  | `test_a_held_target_lists_each_finding_and_stays_green` | 13 findings | exit 0; `"<package> <version> <id>"` of each of the 13 rows; `HELD space-production: 0 new finding(s); 13 finding(s) in 12 package(s)`; the last line equals `OK: 0 target(s) clean against the shared ignore list (0 lock resolution(s), 0 deployed Space(s)). ` and NOTE |
  | `test_a_held_target_with_no_finding_is_listed` | `_CLEAN_REPORT`, `returncode=0` | exit 0; `HELD space-production: 0 new finding(s); 0 finding(s) in 0 package(s)`; `OK: 0 target(s) clean` |
  | `test_a_new_finding_is_marked_and_stays_green` | 13 findings, `hold=_hold(_TWELVE[:-1])` | exit 0; `NEW pkg0 1.0 PYSEC-2026-99`; the output ends with `space-production (13 finding(s), 1 new)` |
  | `test_the_suppressed_number_never_changes_the_exit` | 13 findings; `stderr` in: `Found 13 known vulnerabilities, ignored 88 in 12 packages`; `Found 1 known vulnerability, ignored 88 in 1 package`; `No known vulnerabilities found, 88 ignored`; `Found 13 known vulnerabilities in 12 packages`; the empty text | exit 0 for each; `suppressed: 88` for the first three, then `suppressed: 0`, then `suppressed: not reported` |
  | `test_the_hold_ends_on_its_expiry_date` | 13 findings; `today` is `_DAY_BEFORE`, then `_EXPIRES` | exit 0, then 1; `VOID     space-production: the hold expired on 2027-03-25` for the second only |
  | `test_a_void_hold_with_a_clean_audit_fails_too` | `_CLEAN_REPORT`, `returncode=0`, `today=_EXPIRES` | exit 1; the same VOID row; `Remove its record from OWNER_HOLDS` |
  | `test_changed_requirements_fail_whatever_the_audit_found` | `hold=_hold(sha256="0" * 64)`; 13 findings with `returncode=1`, then `_CLEAN_REPORT` with 0 | exit 1; `VOID     space-production: the deployed requirements.txt changed`; `Remove its record from OWNER_HOLDS`; `FAIL: 1 target(s) not clean:`; no `HELD space-production` |
  | `test_a_skipped_dependency_fails_the_job` | `_report(_TWELVE[:1])` with `returncode=1`, then `_CLEAN_REPORT` with 0; each with one more dependency `{"name": "torch", "skip_reason": "not on PyPI"}` | exit 1; `UNKNOWN  space-production: the report skipped 1 dependency(ies): torch`; no `HELD space-production` |
  | `test_an_unknown_outcome_fails_the_job` | `stdout="not json"` | exit 1; `UNKNOWN  space-production:` |
  | `test_a_failed_fetch_fails_the_job` | the fetch raises `OSError("no network")` | exit 1; `UNKNOWN  space-production: could not fetch requirements.txt` |
  | `test_a_hold_on_a_lock_resolution_is_refused` | `main(["--only", "base"], holds={"base": _hold()}, today=_RECORDED)`; `audit_resolution` is replaced and records its calls | exit 1; no recorded call; `an owner hold can cover a deployed Space only: base` |
  | `test_a_finding_elsewhere_still_fails_the_job` | `main([], ...)` with all six targets: four clean resolutions, 13 findings for the path with `space-production` in its name, and `space-staging` with `_CLEAN_REPORT`, then with `_VULNERABLE_REPORT` | first: exit 0, and the last line is `OK: 5 target(s) clean against the shared ignore list (4 lock resolution(s), 1 deployed Space(s)). ` and NOTE; second: exit 1, and the last line is NOTE |
  | `test_the_step_summary_holds_the_uncut_block_and_the_final_line` | 13 findings; `GITHUB_STEP_SUMMARY` is a file in `tmp_path` | exit 0; the file has each of the 13 rows, `OK: 0 target(s) clean` and NOTE |

- [ ] **Step 2: Watch the tests fail** with `AUDIT_TESTS`. Expected: each new test fails with `TypeError: main() got
  an unexpected keyword argument 'holds'`; each older test passes.
- [ ] **Step 3: Write `main`, `write_step_summary` and the docstring section "OWNER HOLDS"** after that of the three
  outcomes. It says: a held Space target lists each finding in the HELD block and does not fail the job; the hold is
  void when the requirements change or on its expiry date, and then the job fails; it never covers `UNKNOWN` or a lock
  resolution; `HELD` is not an `Outcome`. Then use `AUDIT_TESTS` and `grep -c "^OWNER HOLDS"
  scripts/audit_resolutions.py`. Expected: all pass, and `1`.
- [ ] **Step 4: Watch each fail-closed rule fail**, because Step 2 was red for the missing parameter only. Break the
  code, one case at a time, and use `AUDIT_TESTS`: (a) a held `UNKNOWN` result takes the HELD path; (b) a failed fetch
  of a held target counts as held; (c) no call of `require_complete_report`; (d) the void reasons are ignored; (e) no
  refusal of a hold on a lock resolution before the audits. Expected: (a) at least the `UNKNOWN` test and the
  skipped-dependency test fail, because a skipped dependency is `UNKNOWN` after `require_complete_report`; (b) the
  fetch test fails; (c) the skipped-dependency test fails; (d) the sha256 test, the case `_EXPIRES` and the
  clean-audit void test fail; (e) `test_a_hold_on_a_lock_resolution_is_refused` fails. Undo each. Expected: all pass
  again.
- [ ] **Step 5: Run the static checks** on `scripts/audit_resolutions.py src/tests/test_audit_resolutions.py`: `$E uv
  run --no-sync ruff check`, `$E uv run --no-sync ruff format --check`, and `$E uv run --no-sync pyright`
  (background). Expected: clean, clean and `0 errors`.

### Task V1-5: The 27 filelock entries, the pillow entry and the header note (D6, D10, O2, R2, R3)

**Files:**
- Modify: `.pip-audit-ignores.yml` (28 entries after the last one, `GHSA-vpp8-g58w-m8mp`; 90 entries today; then a
  dated note at the end of the header comment)
- Modify: `src/tests/test_pip_audit_ignores.py` (`_EXPECTED_CHECKABLE_IDS`, `_EXPECTED_UNFIXABLE_IDS` and its comment)
- Create in the scratch folder only: `$S/audit_ids_branch.py`, `$S/ids-branch/`

**Interfaces:**
- Consumes: the lock of V1-1; the name `OWNER_HOLDS` (V1-3); the scratch harness
  `D:/Temp/claude-skunk/scratch/probe_entries.py`, which calls `check_entry` of `scripts/check_cve_blockers.py`.
- Produces: 118 entries (115 checkable, 3 unfixable); the 28 ids and aliases for VF-4, VF-15, VF-16; the note.

The facts come from the audit of 2026-12-25 (`$S/ids/`). "Reached" means that a package of the root environment
constructs that class. cachecontrol, datasets, huggingface-hub, python-discovery, torch and virtualenv require
filelock, and jax can import it. They use `FileLock` or `SoftFileLock` only.

| Lock class | Each advisory: id (alias), system, fault |
| --- | --- |
| `ReadWriteLock` | `CVE-2026-144352` (GHSA-v72p-9mx4-gh3c): two writers hold the lock when the database advertises a read-only write format. `CVE-2026-144336` (GHSA-qg3h-xpfc-449f): a crafted SQLite lock database uses CPU beyond the timeout. `CVE-2026-144385` (GHSA-vggp-mrgc-7g8j): a change to WAL during the wait lets two writers in. `CVE-2026-144395` (GHSA-22wc-j8c9-7gxg), POSIX: a rename in a shared directory redirects the database to another file. `CVE-2026-144353` (GHSA-hjx8-83j4-9x3q): an untrusted SQLite journal can delete another file. `CVE-2026-144338` (GHSA-5qxg-3g64-7g62), POSIX: a crowded parent directory delays the acquisition |
| `StrictSoftFileLock` | `CVE-2026-144404` (GHSA-qhq2-c99f-cqjv), Windows: a reader of the claims makes the release fail. `CVE-2026-144391` (GHSA-q5j8-xrw5-8mhf), POSIX: a new sentinel inherits group write permission, so a soft lock enters too. `CVE-2026-144333` (GHSA-f65c-c2qh-wf3m): a crowded claims directory delays the acquisition. `CVE-2026-144342` (GHSA-jcqr-c9r9-vgjh), Windows: an old private record delays the acquisition. `CVE-2026-144403` (GHSA-6w8w-m5rc-xhvp), POSIX: a sentinel of another account lets a soft lock enter too. `CVE-2026-144392` (GHSA-f37p-fqrx-f498), Windows: an oplock on the sentinel delays the acquisition. `CVE-2026-144381` (GHSA-gqj6-5294-r46r): another directory is taken as the claims directory and its permissions change. `CVE-2026-144388` (GHSA-8f2v-28m2-26xx), Unix: a disabled safeguard gives read access to another file |
| `SoftReadWriteLock` | `CVE-2026-144393` (GHSA-jw9g-h6rh-jp8v), POSIX: an unsafe protocol directory is accepted, so two writers hold the lock. `CVE-2026-144386` (GHSA-x3f4-g3q6-f985): a heartbeat can overwrite the start of another file. `CVE-2026-144382` (GHSA-7mx6-8qvh-pvc4), Linux: an overflow UID is accepted as a trusted owner. `CVE-2026-144394` (GHSA-fff3-xpx8-wvvv), Linux: a replaced protocol directory lets two writers in. `CVE-2026-144387` (GHSA-j77v-qg7h-37qr): a crowded generation directory uses CPU beyond the timeout |
| the async locks | `CVE-2026-144335` (GHSA-cx2x-xp53-fq3w), `AsyncReadWriteLock`, POSIX: a failed constructor stops the lock reset in a forked child. `CVE-2026-144340` (GHSA-c7vg-7rqj-fjhq), `AsyncSoftReadWriteLock`: many waits fill the executor and delay a release. `CVE-2026-144383` (GHSA-8gxc-gmm5-cjc4), each async lock: a failed executor submission releases a later hold |
| `FileLock`, reached | `CVE-2026-144405` (GHSA-386w-3w6q-9c53), Unix, fixed in 4.2.12: another account owns the lock file in a sticky directory and removes it. `CVE-2026-144339` (GHSA-57mc-wxv7-332q), Windows: a reader of the lock file delays a nonblocking acquisition |
| the soft locks, reached | `CVE-2026-144384` (GHSA-h4mc-mqxc-5vrm), the soft locks, Linux: a `/proc` of another PID namespace makes a live holder look stale. `CVE-2026-144389` (GHSA-6hxh-7x44-pwfg), `SoftFileLock`, Windows: a reader of a stale marker delays the recovery. `CVE-2026-144334` (GHSA-fmp2-7mgr-gp5h), `SoftFileLock`, Windows: a drive-root directory changes the recorded owner of a marker |
| pillow, no lock | `CVE-2026-137940` (GHSA-rr9w-vmjp-9cg9), no fixed release: the divide and modulo operators of `ImageMath` crash on INT32_MIN and -1 |

- [ ] **Step 1: Read the ids on the branch (background).** Copy `$S/audit_ids.py` to `$S/audit_ids_branch.py`, set its
  `OUT` to `D:/Temp/claude-skunk/scratch/dep2/ids-branch`, create that folder, and run `$E uv run --no-sync python
  $S/audit_ids_branch.py`. Expected: `base` and `ci` each report filelock 4.1.0 with the 27 ids and pillow 12.3.0 with
  `CVE-2026-137940`, and no mlflow-skinny. Another id or package stops the task, and it goes to the owner.
- [ ] **Step 2: Read all 28 advisory texts** (`description` of each `vulns` item in `$S/ids-branch/base.audit.json`),
  and compare each with the table. Expected: each fault, lock class and fixed release agrees. Else correct the table.
- [ ] **Step 3: Check the use of the lock classes and of `ImageMath`.** `git grep -nE "(from|import) filelock" --
  '*.py' ':!v2'` and `git grep -n "ImageMath" -- '*.py'`. Then, in `.venv/Lib/site-packages`, `grep -rnE
  "(from|import) filelock|SoftFileLock|ReadWriteLock|AsyncFileLock" huggingface_hub datasets torch/utils jax/_src
  virtualenv cachecontrol python_discovery --include=*.py`. Expected: nothing from `git grep`; then `BaseFileLock`,
  `FileLock`, `SoftFileLock` and `UnixFileLock` (the class behind `FileLock` on Unix) only. A strict, read-write or
  async class changes the justification of its entries.
- [ ] **Step 4: Write the failing id sets.** `_EXPECTED_CHECKABLE_IDS` gets the comment `# 2026-12-25 (spec
  2026-12-25-dependabot-resolution, R2 and D6): reported by the base resolution and the CI audit.` and the 27 ids,
  each with `# filelock: 4.3.0 needs Python >=3.11` (4.2.12 for `CVE-2026-144405`). `_EXPECTED_UNFIXABLE_IDS` gets
  `CVE-2026-137940` as its third id, and its comment says that no fixed release exists (range <= 13.0.0). Then `$E uv
  run --no-sync pytest src/tests/test_pip_audit_ignores.py -q`. Expected:
  `test_every_ignore_is_either_checkable_or_declared_unfixable` fails with `drift: only-file=[]
  only-expected=['CVE-2026-144333', ...` (27 ids).
- [ ] **Step 5: Append the 28 entries**, under one comment line that names this spec, R2 and D6. No entry has a
  `scope:` key, because the lock holds the blocker. `<V>` is 4.3.0, and 4.2.12 for `CVE-2026-144405`.

  | Field | Each filelock entry | The pillow entry |
  | --- | --- | --- |
  | `package` | `filelock (4.1.0 in the resolution)` | `pillow (12.3.0 in the resolution)` |
  | `fix_in` | `"<V>"` | `"NONE"` |
  | `blocked_by` | `filelock <V> requires Python>=3.11; this project pins requires-python ==3.10.* (Databricks serverless)` | `no patched release exists; the advisory range is <= 13.0.0` |
  | `justification` | `<GHSA alias>: <the fault, with its lock class and system>. No package of the root environment uses <class>; filelock enters only transitively, and its users construct FileLock or SoftFileLock. v1 retires within weeks of 2026-12-25 (owner decision O2).` | `GHSA-rr9w-vmjp-9cg9: the integer divide and modulo operators of ImageMath do not guard INT32_MIN divided by -1, so a crafted mode I image can crash the process. No *.py file of this repository uses ImageMath. pillow renders first-party match visualisations (matplotlib/mplsoccer). v1 retires within weeks of 2026-12-25 (owner decision O2).` |
  | the second sentence of a "reached" entry `(PA:reached-lock-class)` | `huggingface-hub uses this lock class. The attack needs another local account that can reach the lock path. Inferred, not verified: each v1 process runs under one account, in its own container or on the owner's workstation.` For `CVE-2026-144384` the middle sentence is `The fault needs processes that share a lock and see the /proc of another PID namespace.` | none |
  | `review_trigger` | `v1 moving to Python >=3.11 (which lets the fix resolve), or the v1 retirement` | `a pillow release above 13.0.0 that fixes GHSA-rr9w-vmjp-9cg9, or the v1 retirement` |

  Then the command of Step 4 and `$E uv run --no-sync python scripts/pip_audit_ignores.py --check`. Expected: all
  pass; `OK: 118 ignore entries, all fields present, no duplicates`; `grep -c 'fix_in: "NONE"' .pip-audit-ignores.yml`
  gives `3`; the file ends with one newline.
- [ ] **Step 6: Prove each blocker on a copy (background), and write the result** `(PA:entry-probe)`. The real script
  refuses a changed `uv.lock` (`check_cve_blockers.py:361-375`); the harness copies the lock to a temporary folder.
  `$E PYTHONPATH=. uv run --no-sync python D:/Temp/claude-skunk/scratch/probe_entries.py <the 27 filelock ids>`.
  Expected: exit 0 and 27 lines with `BLOCKED`. Another outcome stops the task for a diagnosis. The two reads of §5.1
  stay in VF-4 and VF-16. Then write into each of the 27 justifications, before its last sentence: `VERIFIED <the day
  of this step> by the check of scripts/check_cve_blockers.py on a copy of the lock: BLOCKED.` Expected: `grep -c "on
  a copy of the lock: BLOCKED" .pip-audit-ignores.yml` gives `27` (keep that part on one line).
- [ ] **Step 7: Audit as CI does (background).** `$E uv run --no-sync pip-audit $($E uv run --no-sync python
  scripts/pip_audit_ignores.py)` (`python-ci.yml:182`). Expected: `No known vulnerabilities found, <n> ignored`.
- [ ] **Step 8: Check two limits of D6.** `grep -cE '^    package: mlflow' .pip-audit-ignores.yml` counts entries
  only, because the note of Step 9 names mlflow-skinny. Then `git diff -- .github/dependabot.yml | grep -E
  '^-.*dependency-name: "(pillow|filelock)"'`. Expected: `0`; no output (both `ignore` items stay).
- [ ] **Step 9: Write the dated header note**, the last edit of the file: at the end of the header comment, after one
  `#` line. No older note changes. It starts with `AUDITED <day of Step 1> (Dependabot resolution cycle): 90 -> 118
  entries.` It says: 115 entries name a fixed release, and the weekly job probes each; 3 have fix_in NONE. Added: 27
  filelock advisories, 26 fixed in 4.3.0 and 1 in 4.2.12; both releases need Python 3.11 or newer, and this lock has
  requires-python ==3.10.*; probed on a copy of the lock on the day of Step 6: 27 BLOCKED. Added: 1 pillow advisory
  (CVE-2026-137940), because no fixed release exists; the repository does not call ImageMath, where the fault is. No
  entry for mlflow-skinny (CVE-2026-150441): the lock takes the fix, 3.18.2. The findings of a deployed Space that the
  owner holds do not go into this list; `scripts/audit_resolutions.py` has the registry of those holds (OWNER_HOLDS,
  ADR-075). Expected: `grep -B2 "^ignores:" .pip-audit-ignores.yml` shows the end of the note, the empty line and
  `ignores:`. The two commands of Step 5 pass again. No added line of `git diff HEAD -U0 -- .pip-audit-ignores.yml` is
  longer than 119 characters with its `+`, and none has an em dash.

### Task V1-6: The hold record of `space-production` (D8, O3; depends on P8, P9)

**Files:**
- Modify: `scripts/audit_resolutions.py` (`OWNER_HOLDS`)
- Test: `src/tests/test_audit_resolutions.py` (class `TestOwnerHold`)
- Create in the scratch folder only: `$S/hold_record.py`, `$S/hold_linux.sh`, `$S/hold_record_linux.txt`,
  `$S/hold_record_windows.txt`; and, until Step 8, `$S/hold-tree.tar` and `$S/hold-linux/`

**Interfaces:**
- Consumes: V1-4 and V1-5 (the baseline leaves out each id of the 118 entries); the weekly job `audit-resolutions`.
- Produces: `OWNER_HOLDS["space-production"]`. For DC-8 and DC-10: the day in `recorded`, the expiry 2027-03-25, and
  the first scheduled red run, Monday 2027-03-29. For VF-4 and VF-16: `$S/hold_record_linux.txt` with the number of
  findings, and the difference between the Linux and the Windows read in the ledger.

- [ ] **Step 1: Write `hold_record.py`.** It imports from `scripts.audit_resolutions` only, fetches the requirements
  (public, no token), audits them after `strip_local_versions`, and prints: the sha256, the bytes and the lines; each
  requirement line with an environment marker; the outcome, `<n> findings in <p> packages` and the suppressed number;
  the skipped names; one Python line `Finding("<package>", "<version>", "<id>", (<aliases>)),` for each finding, in
  report order. Expected: the file exists.
- [ ] **Step 2: Write `hold_linux.sh`**, with LF line ends. `HOME` is on drive D too: pip-audit has a cache there.

  ```bash
  set -eu; H=/mnt/d/Temp/claude-skunk/scratch/dep2/hold-linux
  rm -rf "$H/tree"; mkdir -p "$H/tree" "$H/tmp" "$H/home"
  export HOME="$H/home" TMPDIR="$H/tmp" HF_HOME="$H/hf" UV_CACHE_DIR="$H/cache" UV_LINK_MODE=copy
  export UV_PYTHON_INSTALL_DIR="$H/python" UV_PYTHON_BIN_DIR="$H/bin" UV_PROJECT_ENVIRONMENT="$H/env"
  export PATH=/home/karsten/.local/bin:/usr/bin:/bin PYTHONPATH=. UV_PYTHON=3.10
  tar -xf "$H/../hold-tree.tar" -C "$H/tree"; cd "$H/tree"; uv python install 3.10 >&2
  uv run --no-project --with pyyaml --with huggingface-hub==2.4.0 python "$@"
  ```

  Expected: `bash -n` exits 0. The last line is the command of the job `audit-resolutions`.
- [ ] **Step 3: Read the facts on Linux (background).** Make the tar of each tracked and each new file of the working
  copy, so that it has the 28 entries and the hold code: `git ls-files -z -c -o --exclude-standard | tar --null -T -
  -cf /d/Temp/claude-skunk/scratch/dep2/hold-tree.tar`. Then `MSYS_NO_PATHCONV=1 wsl.exe -d Ubuntu -- bash
  /mnt/d/Temp/claude-skunk/scratch/dep2/hold_linux.sh /mnt/d/Temp/claude-skunk/scratch/dep2/hold_record.py >
  $S/hold_record_linux.txt`. Expected: exit 0; sha256
  `46868cdf9d4d770f07c5dc4d1a02574b6c6d0f7082aee43f34877ba484b566b5`, 8455 bytes, 434 lines; `FINDINGS`; no skipped
  name; fewer findings than the 69 (in 10 packages) of 2026-12-21, because the 28 entries cover some. Another sha256:
  the Space changed, so stop and tell the owner. If the environment cannot be built on drive D, stop: the owner
  decides where the Linux run takes place (§8). No folder goes into the WSL home.
- [ ] **Step 4: Compare with a read on Windows (background).** `$E PYTHONPATH=. uv run --no-sync python
  $S/hold_record.py > $S/hold_record_windows.txt`, then `diff --strip-trailing-cr $S/hold_record_linux.txt
  $S/hold_record_windows.txt`. Expected: no difference, or lines of a package with an environment marker. Write each
  difference, or "none", in the ledger. The Linux read is the baseline, and VF-4 allows only these differences. A
  difference with no marker stops the task for a diagnosis.
- [ ] **Step 5: Write the failing test** `test_the_real_registry_holds_the_production_space_only` in `TestOwnerHold`
  `(PA:registry-pin)`. No clock is read. It asserts: the one key `space-production`; the sha256 has the full form
  `[0-9a-f]{64}`; `reference == "TODO.md D67"`; a reason; `hold.recorded < hold.expires == date(2027, 3, 25)`; a
  baseline that is not empty. `AUDIT_TESTS`. Expected: `assert set() == {'space-production'}` fails.
- [ ] **Step 6: Write the record**, then `$E uv run --no-sync ruff format scripts/audit_resolutions.py` and
  `AUDIT_TESTS`. Expected: all pass, and the record has as many `Finding(` rows as `$S/hold_record_linux.txt`.

  | Field | Value |
  | --- | --- |
  | `sha256` | the value of Step 3, with `# pragma: allowlist secret` on its line, because detect-secrets reports a quoted 64-digit hex text `(PA:secret-pragma)` |
  | `reason`; `reference` | `"The owner holds the production Space on its 2026-09-01 code and requirements until the dev data layer of its next deploy exists."`; `"TODO.md D67"` |
  | `recorded` | the real day of the run of Step 3 (D8). Write it in the ledger; DC-8 uses it |
  | `expires` | `date(2027, 3, 25)`, whatever the day of the record is (P8) |
  | `baseline` | each `Finding(...)` line of `$S/hold_record_linux.txt`, in its order, uncut |

- [ ] **Step 7: Run the real audit of the held Space on Linux (background).** Make the tar again (Step 3), because the
  tree now has the record. Then the `wsl.exe` command of Step 3 with the arguments `scripts/audit_resolutions.py
  --only space-production`, no redirect, and `; echo "exit $?"`. Expected: `HELD space-production: 0 new finding(s);
  <n> finding(s) in <p> package(s)` with the numbers of Step 3, each finding on its own line, `suppressed: <number>`,
  a final line with `HELD, not counted as clean: space-production (<n> finding(s), 0 new)`, and `exit 0`. An advisory
  that is newer than Step 3 shows as "NEW": then repeat Steps 3, 4, 6 and 7 on that day.
- [ ] **Step 8: Remove the Linux folder and the tar.** `MSYS_NO_PATHCONV=1 wsl.exe -d Ubuntu -- rm -rf
  /mnt/d/Temp/claude-skunk/scratch/dep2/hold-linux`, `rm $S/hold-tree.tar`, then `ls -d $S/hold-linux
  $S/hold-tree.tar`. Expected: `No such file or directory` for both.
- [ ] **Step 9: Watch the real hold end (background).** `$E PYTHONPATH=. uv run --no-sync python -c "from datetime
  import date; from scripts.audit_resolutions import main; raise SystemExit(main(['--only', 'space-production'],
  today=date(2027, 3, 25)))"; echo "exit $?"`. Expected: `VOID     space-production: the hold expired on 2027-03-25`,
  a `FINDINGS` row, the request to remove the record, and `exit 1`.
- [ ] **Step 10: Run detect-secrets on the files of this part** `(PA:secret-pragma)`. `$E uvx --from
  detect-secrets==1.5.0 detect-secrets-hook --baseline .secrets.baseline scripts/audit_resolutions.py
  src/tests/test_audit_resolutions.py .pip-audit-ignores.yml src/tests/test_pip_audit_ignores.py`, then `git status
  --porcelain -- .secrets.baseline`. Expected: exit 0 and no output from both. This clone has no pre-commit hook, so
  nothing runs this scan at the commit; VF-3 Step 3 runs every hook on each changed file of the cycle.
- [ ] **Step 11: Run the test files of this part (background), and check the limits of D5.** `$E uv run --no-sync
  pytest src/tests/test_audit_resolutions.py src/tests/test_pip_audit_ignores.py
  src/tests/test_terraform_env_dep_parity.py src/tests/test_precommit_ruff_pin_parity.py
  src/tests/test_check_cve_blockers.py -q`; the two ruff checks of V1-1 Step 9; `$E uv run --no-sync python
  scripts/bump_wheel.py --check`; `git status --porcelain -- pyproject.toml src/ingestion src/analytics src/shared
  src/workflows src/evolve`. Expected: all pass; clean; version 0.5.125 in sync; no output.

### Task DC-1: The amendment of v2 ADR-017 (D2, D10; depends on P4, P6)
**Files:** Modify: `v2/docs/adrs/ADR-017-tracking-compute-scale.md` (the end of the Status, line 10, and of the file).
**Interfaces:** Consumes: `v2/tests/unit/test_skip_key_hold.py`, `v2/skip-key-hold.toml` (PG);
`v2/scripts/held_versions.py`, `v2/dependency-caps.toml` (WS); `TRACKING_LIBRARIES`
(`v2/src/lakehouse/compute/input_key.py:184`). Produces: the heading
`## Amendment (2026-12-25, Dependabot resolution cycle)` of ADR-017 (DC-2 and DC-4 name it).
- [ ] **Step 1: Confirm the names.** `ls` the four files of PG and WS. Expected: four paths, exit 0.
- [ ] **Step 2: Extend the Status text**: "Amended 2026-12-25 (see the second amendment at the end): a skip-key
  library moves only in a re-key cycle, and the weekly review reports its age." Expected:
  `grep -c "Amended 2026-12-25" <file>` prints `1`.
- [ ] **Step 3: Append the amendment; run the prose check.** Expected: `grep -c "^## Amendment" <file>` is `2`; `0`.

  | Point | The amendment states |
  | --- | --- |
  | Scope | it extends item 4 (O1, O4): the library versions of the key now have a rule for their change |
  | Why (R4) | the pyarrow patch bump re-keyed the 169 tracking matches of the Mac and cost nine long nightlies; a re-key costs about 13.5 h on the Mac (4 nightlies at the layer budget of 12,300 s) and about 21.3 h for the 91 matches of the HF lake, both inferred (44 matches in 3 h 31 min; the calibration of this ADR); a rollback re-keys back |
  | The hold (D2 items 1, 2) | the six direct pins by name, each with an `ignore` item of the three version update types; security updates still arrive; the four transitive ones by name, which only a relock can move |
  | The guards (D2 items 3, 4) | both tests; a security update on one of the ten turns v2 CI red too, until a commit changes the record |
  | The re-key cycle (D2 item 6) | the only way a skip-key library moves: all outdated ones together, the record in the same commit; the four conditions; the pointer to `docs/ops/deploy.md` |
  | The weekly table (D2 item 8) | the job `check-v2-blockers` (ADR-020); how the days behind are counted and which releases count; a capped release does not count while its record stands and has a column of its own |
  | The bound (P6) | red for more than 180 days; the largest number on 2026-12-25 is 45 before 13:46Z and 46 after it (xxhash 4.0.2 against 4.1.0 of 2026-11-09T13:46Z); the first red scheduled run is that of Monday 2027-05-10, if no re-key cycle runs before; pandas 3 is capped by taipy-gui |
  | Rejected | duckdb 2.0.1 and xxhash 4.1.0 in this cycle (O1; each re-keys every match); a hold with no notice |

### Task DC-2: The amendment of v2 ADR-020 (D2 item 8, D3, D10; depends on P5, P6)
**Files:** Modify: `v2/docs/adrs/ADR-020-weekly-retest-of-ignores.md` (ends of the Status, line 6, and the file).
**Interfaces:** Consumes: `v2/dependency-caps.toml`, `load_caps` of `v2/scripts/dependency_caps.py`,
`v2/scripts/cve_blockers.py`, `v2/scripts/held_versions.py`, the step condition of `check-v2-blockers` (WS-1 to WS-4);
`v2/tests/unit/test_dependabot_policy.py` (PG-6). Produces: the heading
`## Amendment (2026-12-25, Dependabot resolution cycle)` of ADR-020 (DC-1 names it).
- [ ] **Step 1: Read the finished code.** `grep -n "cancelled()" .github/workflows/cve-blocker-review.yml`, then
  `grep -n "dependency_caps\|COLLATERAL\|UNKNOWN" v2/scripts/cve_blockers.py`. Expected: `!cancelled()` is on a step
  of `check-v2-blockers`, and the probe loads the reader of the caps file.
- [ ] **Step 2: Extend the Status text**: "Amended 2026-12-25 (see the end): the probe also re-tests a version cap,
  and the weekly job reports the age of the skip-key libraries." Expected: `grep -c "Amended 2026" <file>`: `1`.
- [ ] **Step 3: Append the amendment.** Expected: `grep -c "^## Amendment" <file>` prints `1`.

  | Point | The amendment states |
  | --- | --- |
  | Scope | it extends items 1, 2, 4 and 5; a version cap is a hold too: no advisory names a capped release, so no ignore entry exists and nothing would report the end of the cap |
  | The caps file (D3) | the four facts for each cap, and the two records with their requirements; rapidfuzz 4.0.0 has an `ignore` item for its major; pandas 3.0.0 is transitive and has none, and its record serves the age table |
  | The probe reads it | through `scripts/dependency_caps.py`, as `held_versions.py` does; it fails when the file is absent, cannot be parsed or has no record; the commit that ends the last cap changes that rule |
  | The floor | direct: it replaces exactly one exact pin line in the temporary copy, and none or more than one is `UNKNOWN`; transitive: it is added; each other direct pin stays exact, so a cap that only a newer dbt-core lifts shows in the first week after v2 takes that dbt-core |
  | The outcomes | `BLOCKED`: the cap binds; `MOVED` and `COLLATERAL`: the job fails, because the cap ended (remove the record and, for a direct dependency, its `ignore` item); a package that left the lock: `UNKNOWN`, which fails |
  | The guard | the two assertions of `tests/unit/test_dependabot_policy.py` on the caps (D3) |
  | The age (D2 item 8) | `scripts/held_versions.py`: a step of its own, two tables in the step summary, its four failures; the standard library only, which the import test of item 4 covers |
  | The two steps | the later one has `!cancelled()`, so each runs whatever the result of the other, and the job fails when one fails; `tests/unit/test_cve_blockers_workflow.py` asserts it |
  | Rejected | no `ignore` item for the rapidfuzz major: its Dependabot job then fails each week while the cap binds |
- [ ] **Step 4: Compare each sentence with the two scripts and the caps file**, and run the prose check. Expected:
  each is true; no line, `0`. A difference is a finding against D2 or D3: report it, and do not bend the text.

### Task DC-3: Four procedures in deploy.md (D2, D9, D10, D11, T7, 5.2, 5.3; depends on P2, P6, P12)
**Files:** Modify: `v2/docs/ops/deploy.md`: a new section directly before "## Live HF test tiers (`tests/hf`)" (line
845), and a pointer directly before "### The budget and the job's own limit (2026-11-25)" (line 557). Step 10 adds a
comment to three lines of `main`.
**Interfaces:** Consumes: `v2/scripts/compare_locks.py` with `static-part --out <file>`, `state --out <file>`,
`run-check --run <run id> --log <file>`, `paths --root <folder>`, `candidates --out <file>`, `diff <a> <b>`,
`backlog --out <file>` and `computed --run <run id> --backlog <file>` (CT); T7 in `v2/tests/unit/test_web_auth.py`
(VT); the group `v2-minor-patch` and `v2/tests/unit/test_dependabot_policy.py` (PG). Produces: the five exact headings
of Step 2 (PG-3, WS-3, VT-10, `.github/dependabot.yml` and VF-7 to VF-9 name them).
- [ ] **Step 1: Read the real options.** `$E uv run --frozen python scripts/compare_locks.py --help`, then the same
  with `static-part --help`. Expected: exit 0, eight subcommands, and `--out`. Use a name that differs; record it.
- [ ] **Step 2: Write the five headings, the introduction and the first procedure.** The introduction says that each
  write on an install, each deploy and each upload needs the owner's yes. The first procedure starts with the reason
  (ADR-017) and the four conditions (D2 item 6; the bound is 180 days, `scripts/held_versions.py`). Expected:
  `grep -cFx` prints `1` for each heading, and the next `##` heading is "## Live HF test tiers (`tests/hf`)".

  | Place | Heading, or what the numbered step of the first procedure states |
  | --- | --- |
  | Section | `## Dependency bumps: the re-key cycle and the proofs before a deploy` |
  | Procedure 1 | `### The re-key cycle of the skip-key libraries` |
  | Procedure 2 | `### Before a deploy that brings authlib 1.10 or newer` |
  | Procedure 3 | `### The proofs before a deploy that bumps a name-matching library, dbt-duckdb, cryptography or zstandard` |
  | Procedure 4 | `### The rehearsal lake` |
  | Step 1 | State the cost from the newest nightly that wrote tracking matches (matches times the time of one), and get the owner's yes for the cycle; the rate and the numbers of DC-1, Mac and HF |
  | Step 2 | Bump every outdated skip-key library together, the transitive ones by the relock; leave a version that `dependency-caps.toml` caps; two cycles cost twice |
  | Step 3 | Change `skip-key-hold.toml` in the same commit: each version that moved, and the date; `tests/unit/test_skip_key_hold.py` is red until then |
  | Step 4 | Deploy when the nightlies have room; no other deploy that re-keys behind it; a rollback re-keys back, at the same cost |
  | Step 5 | Read `lakehouse status` after each nightly: `outdated` of each step falls to 0; the next run continues with a deferred match |
- [ ] **Step 3: Write procedure 2.** The spec names the two values and no way to read them, so the command and the
  stop rule are the plan's `(PA:authlib-check)`. The owner runs it, not the session. Expected: five points, and the
  line of the read ends with `<!-- pragma: allowlist secret -->`, because detect-secrets reports the name of the
  variable on it (seen on 2026-12-26).

  | Point | The procedure states |
  | --- | --- |
  | Why | HF mode only; authlib 1.10 percent-encodes the client id and secret for `client_secret_basic`, and it checks the issuer of the discovery document; T7 keeps the pull request for 1.10 red until this check is done |
  | The read (owner) | Hugging Face sets `OAUTH_CLIENT_SECRET` in the Space only, and the owner does not hold its value. This runbook knows no terminal in the Space. Where the owner has one, the command is `python -c "import os, re; print(bool(re.fullmatch('[A-Za-z0-9._~-]+', os.environ['OAUTH_CLIENT_SECRET'])), os.environ['OPENID_PROVIDER_URL'])"`. It prints no secret: `True` when encoding changes no character of the secret, and then the second variable. Where the owner has none, the value cannot be read, and the rule below applies | <!-- pragma: allowlist secret -->
  | The rule | the variable must be the `issuer` of `<OPENID_PROVIDER_URL>/.well-known/openid-configuration` (Hugging Face publishes `https://huggingface.co`); on `False`, another issuer or a value that cannot be read: stop, no deploy, the owner decides |
  | One commit | the authlib pin, the authlib line test, the end of `exclude-patterns: ["authlib"]` in `v2-minor-patch`, and the value of that group in `tests/unit/test_dependabot_policy.py` |
  | After the HF deploy | the owner signs in one time; a sign-in in progress during the upgrade fails one time, so start it again |
- [ ] **Step 4: Write procedure 3.** The spec does not say which bump needs which proof, so the text asks for all
  three for each named library `(PA:three-proofs)`. Expected: the points are there.

  | Point | The procedure states |
  | --- | --- |
  | Why | the output of rapidfuzz, scikit-learn, sparse-dot-topn and unidecode is stored, and a moved pointer computes the SPADL of its matches again; dbt-duckdb builds every view and dimension table; cryptography and zstandard read every raw object; CI pins synthetic values only (T1 to T3, by file name); no automated step forces the proofs |
  | The trees | a proof folder on the host, outside each root of the install, with `<old>` (the live release) and `<new>` (the tree to deploy); each file checked against its blob hash; `uv sync --locked` in each, with the Python minor version of the live release |
  | The call | `<old or new>/.venv/bin/python -B <new>/scripts/compare_locks.py <subcommand>`; never `uv run` in the live release; the tool writes nothing to a lake |
  | The live lake | keep the root variables and `LAKEHOUSE_CREDENTIALS_FILE` of the installed tasks; set `TMPDIR` and `LAKEHOUSE_DUCKDB_EXTENSION_DIR` to folders of the proof folder; no `SILLY_KICKS_*` variable |
  | Proof 1 | `static-part --out <file>` under the live release and under `<new>`, then `diff`. Pass: the same Python minor version, no `SILLY_KICKS_*` variable in either file, each value the same |
  | Proof 2 | `candidates --out <file>` on the live lake under `<old>` and `<new>`, on one published version, then `diff`. Pass: no difference in any pair, score, layer, method or runner-up value. It also gives the counts of the bands, links, review queue and hand decisions; with no band and no link, a library can change the review queue only |
  | Proof 3 | "The rehearsal lake". Pass: each step passes |
  | The files and their validity | record ids and numbers, of private matches too, and no name; they stay in the proof folder, which goes when the first nightly is judged; a proof holds for one git tree id of `v2`; for another tree, repeat the proofs; a difference stops the deploy and goes to the owner with the numbers |
  | Before the deploy (D9 step 7) | read `lakehouse status` first. When the newest run that is not `skipped` is `running` or `interrupted`, it has no end: stop, and the owner decides whether the deploy waits for the next run. Then record the completeness that `lakehouse status` shows, and run `backlog --out <file>` on the live lake. It records each pair of a match and a card of four kinds. Kind 1, `not settled`: the outcome of its newest visit is not `done` or `written`. Kind 2, `not reached`: its newest visit is `done` or `written`, and a run that started after the run of that visit did not visit the pair; each later run of `ops_runs` counts, also a run that visited no match, but not a run with the status `skipped`; a run with visit records and no row in `ops_runs` counts too. Kind 3, `no visit`: a step would visit it, and no run did. Kind 4, `follows SPADL`: `line_breaking` of a tracking match whose SPADL card is in the backlog and is not `empty`. It prints `kind 1 (not settled): <n>`, `kind 2 (not reached): <n>`, `kind 3 (no visit): <n>`, `kind 4 (follows SPADL): <n>`, `all pairs: <m> (<n> in the backlog)`, `kind 2 that no step would visit now: <n>`, and then one line `<card> <state>: <n>` for each card and state. The deploy gate names the number of pairs of each kind, the number of all pairs, the number of kind 2 pairs that no step would visit now (no run can clear those), and the state of the newest run. A large kind 2 makes the rule of the first nightly weak, and the owner decides whether the deploy waits for a run that visits each match. While a failure record of a run waits, `backlog` refuses with exit 2 and writes no file: `refused: CompareError: a failed run waits for the next run to record it in ops_runs: <run id>[, <run id> ...]`. Let the next run record it, then repeat the command |
  | After the first nightly | `computed --run <run id> --backlog <file>` prints one line for each visit that is not `done`: `computed <match key> <card> <outcome>: <reason>[, <reason> ...]`. The reasons: `new match`, `changed source data`, `changed visibility`, `moved match pointer`, `moved team pointer`, `moved player pointer`, `moved competition pointer`, `backlog (<state>)`. A SPADL card has the match key of the provider, and a tracking card has the canonical match key. The reasons of a tracking card come from each record of its canonical match. The reasons of a SPADL card come from its own provider record alone; the IDSSE SPADL card is the one exception, with each record of its canonical match. `no reason found` is a finding for the owner, because the static part was equal before the deploy. One known cause is a changed listing: it names no match, so the tool gives no reason for it, and the owner judges it. A match that passes only by a kind 2, 3 or 4 has the mark `(only by backlog kind <2, 3 or 4>)`, and the line `only by backlog kind 2, 3 or 4: <n>` gives their count, for the owner to judge. The last line must be `each computed match has a reason: yes (0 of <n> have none)`; `no (<m> of <n> have none)` and `no (the run recorded no visit)` go to the owner. Read the lines, not the exit code. The command refuses a backlog that is newer than the run |
- [ ] **Step 5: Write procedure 4** (the points and the step table). `<proof>` is the proof folder. Expected: both.

  | Point | The procedure states |
  | --- | --- |
  | Why | a copy of an encrypted lake does not open at another path, and `lakehouse relocate` refuses it, so the product's commands build a small lake; the first one used `/Volumes/Development/lakehouse/dep2` (2026-12) |
  | The variables, in a table; every command sets all, each `uv sync` too | under `<proof>/`: `LAKEHOUSE_LAKE_ROOT` `lake`, `LAKEHOUSE_RESTRICTED_ROOT` `lake-restricted` (it stays empty), `LAKEHOUSE_CONFIG_DIR` `config`, `LAKEHOUSE_CACHE_DIR` `cache` (else a run writes the listing cache of the live install), `LAKEHOUSE_DUCKDB_EXTENSION_DIR` `duckdb-extensions`, `TMPDIR` `tmp`, `UV_CACHE_DIR` `uv-cache`, `UV_PYTHON_INSTALL_DIR` `uv-python`; `TZ`: one value, the zone of the host (the Mac: `America/New_York`), because it enters a read hash, and each output file names it; `LAKEHOUSE_CREDENTIALS_FILE`: the path that the installed tasks name, a file that no session reads; no `SILLY_KICKS_*` variable |
  | No write outside | public matches only; no write to the live lake, restricted root, config folder, release or cache folder, to a uv folder outside `<proof>`, to a schedule or to a service |
  | The time | one window with no live run; on the Mac no step starts between 07:30Z and the end of the nightly of 08:00Z; `lakehouse status` of the live install shows the same last run before the first step and after the last one |
  | The key | `lakehouse init` must report `encrypted: true` (the key reached the process); if not, stop and ask the owner; after the first run `<proof>/lake/catalog/CURRENT` must hold `encrypted: true` (the lake is encrypted) |
  | The settings, with the `lakehouse` command of `<old>` | `lakehouse init --lake <proof>/lake --restricted <proof>/lake-restricted --profile staging --tool uv=<path of uv> --tool git=<path of git>` (`staging` keeps the raw archive for a reparse); then `lakehouse config set modules.<module>.filter '[{"kind": "match", "match_ids": [<ids>]}]'` for `statsbomb_public` (`"3869685", "3857254"`), `idsse_public` (`"J03WPY"`) and `skillcorner_public` (`"1899585"`); then `lakehouse config set modules.wyscout_public.active false` |
  | The checks of a run, from its kept output | `lakehouse verify`, `paths --root <proof>`, `run-check`, `state`; "no compute", "each model is built" and "each relation reads" as 5.2 defines them; `run-check` exits 0 when it could read the run, so read its lines `no compute:`, `models built:` and `dbt failed:`, not the exit code |
  | The limits | a reparse writes new audit values, and the SPADL key hashes them, so after it only the parts 3 and 4 are compared; step 7 proves the direction of a rollback; a new lake has no link and no band, so the proof on real names is `candidates` on the live lake |
  | The end | a step that does not pass stops the rehearsal, and the result goes to the owner before any fix; `<proof>` is removed when the first nightly is judged, after a listing and with the owner's yes |

  | Step | Tree | Action | Pass |
  |---|---|---|---|
  | 1 | none | Record the bytes of the live `catalog/CURRENT`; list each file (size, time) of the live lake root, restricted root, config folder and lakehouse cache folder | the record exists |
  | 2 | old | `init`, the settings, one `lakehouse run`, the checks | `encrypted: true` in `CURRENT`; each dimension table has more than 10 rows and has data files |
  | 3 | old | state 1 | the file exists |
  | 4 | new | one `lakehouse run`, the checks, state 2 | each model is built; no compute; state 2 equals state 1 in the parts 1 to 6; each relation reads |
  | 5 | new | `lakehouse reparse --match <provider>:<id>` for each of the four matches, state 3 | each reparse reads its raw object, which the old lock wrote; parts 3 and 4 equal those of state 2; the SPADL step of the provider computes each match one time; no other step computes |
  | 6 | new | add a fifth public match with tracking data to its filter; `backlog --out <file>`; one `lakehouse run`, the checks, state 4; `computed` on that run | each step that applies computes the fifth match; no step computes another match; each model is built; each relation reads; in the output of `computed`, no line reads `no reason found`; each listed visit of the fifth match has the reason `new match`; each other listed visit is an `empty` visit of a match and card that was `empty` in the run before, which the backlog names (kind 1, `backlog (empty)`) |
  | 7 | old | one `lakehouse run`, the checks, state 5; then a reparse of the fifth match, state 6 | each model is built; no compute; state 5 equals state 4 in the parts 1 to 6; each relation reads; the reparse reads the raw object that the new lock wrote; parts 3 and 4 of state 6 equal those of state 5; the SPADL step computes the match one time |
  | 8 | none | repeat step 1 | each byte of `CURRENT` and each line of the list is equal |
- [ ] **Step 6: Add the pointer** as a paragraph (line 557): "A bump of a skip-key library computes every match again.
  "The re-key cycle of the skip-key libraries" below gives the cost and the order of the steps." Expected:
  `grep -c "A bump of a skip-key library computes" <file>` prints `1`.
- [ ] **Step 7: Check the commands against the CLI.** `$E uv run --frozen lakehouse init --help`, also for `reparse`
  and `config set`; `grep -nE "(statsbomb|idsse|skillcorner|wyscout)_public" src/lakehouse/config/model.py`. Expected:
  `init` has `--lake`, `--restricted`, `--profile` with `staging` and `--tool NAME=PATH`; `reparse` has `--match` with
  `<provider>:<native match id>`; `config set` takes a key and a value; the four module ids exist. No command opens a
  lake. `rehearsal.sh` of VF-7 has the same filters, `active` setting, folder names and options.
- [ ] **Step 8: Compare the section with 5.2, 5.3, D2, D9, D11, T7.** Expected: each variable, step and rule is there.
- [ ] **Step 9: Run the prose check and the two line rules of the gates.** `grep -c "^Scheduled job:" <file>`, then
  `grep -c "192\.168\." <file>`. Expected: the only long lines are table rows and the `python -c` command; `0`; then
  `1` (`test_compute_control.py` reads that line) and `0` (`test_docs_install.py` refuses a LAN address).
- [ ] **Step 10: Mark the lines of `main` that detect-secrets reports** `(PA:commit-scan)`. Run the scan first, from
  the repository root: `$E uvx --from detect-secrets==1.5.0 detect-secrets-hook --baseline .secrets.baseline
  v2/docs/ops/deploy.md`. Expected: exit 1, and `Secret Keyword` at three lines, which are the lines 430, 875 and 878
  of `170d0e61`. Each holds names of secret variables and no value: the list of the secrets of the scheduled job, and
  two texts of the live HF tiers. The line of the read of Step 3 is not named, because it has the comment. Add ` <!--
  pragma: allowlist secret -->` to the end of each of the three lines, as `docs/huggingface-setup.md:259` does. Run
  the scan again, then `git status --porcelain -- .secrets.baseline`. Expected: exit 0, and no output from the second
  command. Another named line stops the step: read it, and a real secret goes to the owner.

### Task DC-4: Two rules in v2/AGENTS.md (D3, D10; depends on P4, P10)
**Files:** Modify: `v2/AGENTS.md`. Test (existing): `test_the_agent_rules_send_a_session_to_the_commands` in
`v2/tests/unit/test_docs_install.py` (DC-6).
**Interfaces:** Consumes: DC-1, the headings of DC-3, `v2/tests/unit/test_skip_key_hold.py` (PG), the
`opentelemetry-sdk` pin of `v2/pyproject.toml` with its comment (VP).
- [ ] **Step 1: Add two bullets of one line each**, after "**Python 3.12 only**" (line 7) and after "**Tracking
  computes skip on the exact input key**" (line 21). Expected: `git diff HEAD --stat -- v2/AGENTS.md` shows
  `2 insertions(+)` and no deletion; the second command of the prose check prints `0`.
  ```markdown
  - **One dependency pin of `pyproject.toml` is not exact**: `opentelemetry-sdk>=1.45.1`. The sdk requires the `opentelemetry-api` of its own version, and Dependabot updates one package at a time, so two exact pins could never move. The lock still fixes the installed version. Every other pin of `dependencies` and of the `dev` group is exact. → `docs/superpowers/specs/2026-12-25-dependabot-resolution-design.md` (repository root) D3
  - **A skip-key library moves only in a re-key cycle**: a new version of one of the ten `TRACKING_LIBRARIES` computes every match again, so `skip-key-hold.toml` records their versions and `tests/unit/test_skip_key_hold.py` turns a relock that moves one red; never change the record only to make the test green. → ADR-017 amendment 2026-12-25; `docs/ops/deploy.md`, "The re-key cycle of the skip-key libraries"
  ```
- [ ] **Step 2: Confirm the pins.**
  `sed -n '/^dependencies = \[/,/^\]/p;/^dev = \[/,/^\]/p' v2/pyproject.toml | grep '^ *"' | grep -v "=="`. Expected:
  `opentelemetry-sdk` only.

### Task DC-5: The document texts that name a huggingface-hub version (D3, D10)
**Files:** Modify: `v2/docs/ops/deploy.md` (`:331`, `:455`), `v2/docs/adrs/ADR-001-storage-engine.md` (`:177-178`).
**Interfaces:** Consumes: `v2/uv.lock` with huggingface-hub 2.8.0 (VP-4). VP-7 owns the code and test comments of the
list. Dated plans and specs are history. The v1 texts that name 2.4.0 stay true, because the root lock keeps it.
- [ ] **Step 1: Change the pinned version.** `grep -A1 '^name = "huggingface-hub"' v2/uv.lock`; then
  "`huggingface_hub` 2.3.0 is in the venv." (`:331`) gets 2.8.0. Expected: `version = "2.8.0"`, and
  `grep -c "2.8.0 is in the venv" v2/docs/ops/deploy.md` prints `1`.
- [ ] **Step 2: Mark the two observed behaviours.** At `:455` the text up to "have `--dry-run`:" becomes "Run the `hf`
  CLI of the v2 environment (`uv run hf …`). Its behaviour here was observed with huggingface_hub 2.3.0: `hf jobs run`
  and `hf jobs scheduled run` have `--dry-run`:". In ADR-001 "(huggingface_hub 2.3.0)" becomes "(observed with
  huggingface_hub 2.3.0)"; wrap that paragraph again. Expected: no other word changes.
- [ ] **Step 3: Look for a missed text, of any bumped package.** Expected of the first grep: only the two texts of
  Step 2. Of the second: `v2/docs/adrs/ADR-008-taipy-ops-ui.md:44` ("dbt-core 1.12.6 needs `>=1.2`"), which is dated.
  ```bash
  P="v2/docs/ops v2/docs/adrs v2/README.md v2/AGENTS.md"; git grep -nE "2\.[34]\.0" -- $P
  git grep -nE "1\.9\.1\b|1\.44\.10|50\.0\.2|1\.12\.6|1\.11\.1|4\.3\.3|1\.45\.2|6\.0\.3|3\.14\.6|0\.25\.0" -- $P
  ```
- [ ] **Step 4: Run the prose check** for both files. Expected: no long line except those of DC-3 Step 9; `0`.

### Task DC-6: The gates over the v2 documents (D10)
**Files:** Test (existing): `v2/tests/unit/test_docs_install.py`, `v2/tests/unit/test_compute_control.py`.
**Interfaces:** Consumes: DC-1 to DC-5. Produces: the ledger line "v2 documents final (DC-1 to DC-6)" (VF-3).
- [ ] **Step 1: Run both** (background):
  `$E uv run --frozen pytest tests/unit/test_docs_install.py tests/unit/test_compute_control.py -q`. Expected: pass.
- [ ] **Step 2: Check each pointer to the new headings**, because no test reads those of `v2/scripts`, `v2/tests` and
  `.github`. Expected: each text that names a section of `deploy.md` has the exact words of a heading of DC-3. The
  task that owns a file with another text corrects it and runs its tests again.
  ```bash
  git grep --untracked -nE "re-key cycle of the skip-key|brings authlib 1\.10|proofs before a deploy|The rehearsal lake" -- v2 .github
  git grep --untracked -n "docs/ops/deploy.md" -- v2/scripts v2/tests .github/dependabot.yml
  ```
- [ ] **Step 3: Write the ledger line** in `.superpowers/sdd/2026-12-25-dependabot-resolution-plan/progress.md`.
  Expected: `grep -c "v2 documents final"` on it prints `1`. A later change under `v2/` changes the tree id of VF-3.

### Task DC-7: The check of the policy file's comments (D2, D3, D4, D7, D10; depends on P2, P4, P5, P6, P13)
**Files:** Read only: `.github/dependabot.yml`. The policy-guards part owns each edit, the comments included.
**Interfaces:** Consumes: the finished file (PG-1, PG-4 to PG-7), the ledger dates of P2, P5 and P13. No edit.
- [ ] **Step 1: Compare `git diff HEAD -- .github/dependabot.yml` with this table.** Expected: each added value is in
  one row, and its comment holds the decision, the date and the end condition. A comment that lacks one goes back to
  its PG task; then PG-7 runs again.

  | Change | Decision and date | The condition that ends it |
  | --- | --- | --- |
  | root `uv`: `open-pull-requests-limit: 0` | O2, 2026-12-25 | the v1 retirement |
  | `/v2`: `open-pull-requests-limit: 10` | P13, 2026-12-25 | another limit that the owner sets |
  | `/v2`: the group `v2-minor-patch`; the comment names "Before a deploy that brings authlib 1.10 or newer" | O6, 2026-12-25 | none; it is the policy of D4 |
  | `/v2`: `exclude-patterns: ["authlib"]` | P2, 2026-12-25 | the end of the authlib line test (T7), in the same commit |
  | `/v2`: the six skip-key items; the comment names "The re-key cycle of the skip-key libraries" and the bound of 180 days (P6) | O1 and O4, 2026-12-25 | the library leaves `TRACKING_LIBRARIES` |
  | `/v2`: the major of rapidfuzz | P5, 2026-12-25 | the weekly probe reports that the cap ended |
  | Actions: `aws-actions/configure-aws-credentials` | O5, 2026-12-25 | the v1 retirement, or the first Terraform change that the owner wants |
  | Terraform: `open-pull-requests-limit: 0`; the comment says that the entry then gives no update of any kind, because Dependabot has no security updates for Terraform | O5, 2026-12-25 | the same as the row above |
- [ ] **Step 2: Check the P dates and the old sentence.** `grep -c "decision P[0-9]*, 2026-12-25"
  .github/dependabot.yml`, then
  `grep -c "only structurally-capped twisted is ignored, same as" .github/dependabot.yml`. Expected: `3` (P13, P2 and
  P5) and `0` (the hold makes the old sentence false).

### Task DC-8: The ADR-075 amendment, and line 92 of SECURITY.md (D2, D4, D7, D8, D10; depends on P2, P4, P5, P8, P9)
**Files:** Modify: `docs/superpowers/adrs/ADR-075-expiring-exceptions-and-single-construction-sites.md` (the "Date"
line `:4`; a new section before `## Related` `:315`, and its lists), `SECURITY.md` (`:92`). Read only:
`docs/c4/architecture.dsl` (`:34`, `:98`). No test.
**Interfaces:** Consumes: `OWNER_HOLDS` of `scripts/audit_resolutions.py` with its record `space-production`
(`recorded`, `expires`), the `VOID` row, `src/tests/test_audit_resolutions.py` (V1-3, V1-4, V1-6). Produces: the
ADR-075 heading of Step 3, which row D67 of `TODO.md` names by its date (DC-10).
- [ ] **Step 1: Read the registry.** `grep -n "OWNER_HOLDS\|recorded=\|expires=\|VOID" scripts/audit_resolutions.py`.
  Expected: one record, `space-production`, with `expires=date(2027, 3, 25)`. Step 3 uses its `recorded` day (D8).
- [ ] **Step 2: Extend the Date line.** Before its closing bracket add
  `; amended 2026-12-25: an owner hold of a deployed Space target`. Expected:
  `grep -c "^\*\*Date:\*\* 2026-08-10 .*amended 2026-12-25" <file>` prints `1`.
- [ ] **Step 3: Insert the amendment** before `## Related`. Expected: `grep -c "^## Amendment" <file>` prints `3`.

  | Point | The amendment states |
  | --- | --- |
  | The heading | `## Amendment (2026-12-25): an owner hold of a deployed target expires, and the weekly run checks it` |
  | Why (O3, `TODO.md` D67) | the audit gave 69 findings for the held Space `luxury-lakehouse/soccer-analytics-app` on each run, so the weekly review was always red and could not show a new finding elsewhere; ignore entries would be wrong, because the targets share one list and the entries would hide the same ids in a lock resolution |
  | What it records | each field of D8, the sha256 and the baseline included; a hold is an exception of this ADR; a lock resolution cannot be held |
  | When it applies | the deployed text has the recorded sha256, and the day is before the expiry date; the findings of that target then do not fail the job |
  | What it shows | the HELD block, uncut; a finding outside the baseline is NEW and counted, and does not fail the job (P9); the suppressed number is information only; the final line and the step summary; a held target is not counted as clean |
  | When it ends | on a changed sha256, or on the expiry date and after it, the hold is void: the job fails whatever the audit found, with a VOID row that asks for the removal of the record; the weekly run checks both itself |
  | What it never covers | `UNKNOWN`, and a report with a skipped dependency, which is `UNKNOWN` too |
  | The one hold | `space-production`, recorded on the day of Step 1, expiry 2027-03-25; the baseline was read on Linux, the system of the weekly job, because an environment marker can give another finding on another system; no test compares the registry with the real clock, so Python CI stays green on the expiry date; the first red weekly run is that of Monday 2027-03-29 |
  | Rejected | a new finding in the held Space fails the job: the review is then red in most weeks until a new deploy |
- [ ] **Step 4: Extend `## Related`**, each with "(amendment 3)" on a line of its own: the spec in "Specs",
  `docs/superpowers/plans/2026-12-25-dependabot-resolution-plan.md` in "Plans", `src/tests/test_audit_resolutions.py`
  in "Enforced by". Expected: `grep -c "(amendment 3)" <file>` prints `3`.
- [ ] **Step 5: Compare each point with the code and its tests.** Expected: each is true; else a finding against D8.
- [ ] **Step 6: Replace line 92 of `SECURITY.md`** (D10). Compare each clause with D2, D3, D4 and D7 and
  with the finished `.github/dependabot.yml`. Expected: each clause is true; 1 insertion, 1 deletion.
  ```markdown
  - Dependabot (`.github/dependabot.yml`): v2 gets one grouped pull request each week for minor and patch updates (authlib gets its own), one pull request for each major update (the rapidfuzz major is held), and security updates; its six direct skip-key pins get security updates only; GitHub Actions get grouped version updates and security updates (`aws-actions/configure-aws-credentials` gets security updates only); the root gets security updates only; Terraform gets no update, because its version updates are off and Dependabot has no security updates for Terraform; a dependency with a whole-dependency `ignore` item gets no update
  ```
- [ ] **Step 7: Run the prose check** for both files. Expected for the ADR: only the "Date" line can be long, and the
  second command prints `1`, for the em dash that this line held before. Expected for `SECURITY.md`: `0`.
- [ ] **Step 8: Read the two C4 lines** `(PA:docs-extra)`: `sed -n '34p;98p' docs/c4/architecture.dsl` and
  `grep -n -A20 "^class Outcome" scripts/audit_resolutions.py`. Expected: both stay true: `Outcome` has only `CLEAN`,
  `FINDINGS` and `UNKNOWN`, and the held Space is still audited. If V1-4 made `HELD` a member, correct line 34 and
  render `docs/c4/architecture.html` (skill `mad-scientist-skills:c4`).

### Task DC-10: TODO.md, the last document edit (D8, D10; depends on P1, P2, P3, P4, P5, P6, P7, P8, P11, P12)
**Files:** Modify: `TODO.md` (the line "**Last updated**: 2026-12-23", `:5`; the row "| D67 |", `:64`). No test.
**Interfaces:** Consumes: the finished VP, VT, CT, PG, WS and V1 tasks, DC-1 to DC-8, and `expires` of the hold
(V1-6); no result of VF-4 to VF-10. Produces: `TODO.md` for the staged tree of VF-3.
- [ ] **Step 1: Confirm the open items of the old line** in `TODO.md:5` and
  `.superpowers/sdd/2026-12-01-v2-local-install-plan/progress.md`. Expected: Task 29 Steps 5 to 7 are closed (0.4.1
  and `schedule install` on 2026-12-24, the nightly of 2026-12-25 in 8.2 min), and "Then" and "Open" of Step 2 are
  open (else drop it).
- [ ] **Step 2: Replace the line** with one line, "**Last updated**: <the day of this step>: ...". It claims no merge,
  close or dismissal, because Phase B does that. Expected: `grep -c "^\*\*Last updated\*\*:" TODO.md` prints `1`;
  "**Last updated 2026-04-28:**" is unchanged.

  | Point | The line states |
  | --- | --- |
  | Lead, in bold | a dependency bump cannot re-key the compute by accident, and v2 takes its blocked Dependabot queue (the branch, v2 0.4.2, `docs/superpowers/{specs,plans}/2026-12-25-dependabot-resolution-*`) |
  | v2 | it takes every outdated direct dependency that is not held, capped or inside the 7-day wait (dbt-duckdb 1.12.0, cryptography 51.0.1, huggingface-hub 2.8.0 among them), with tests for what a green CI did not prove; a network failure of the Hub no longer reads as an absent lease ledger; the sign-in client has HTTP timeouts; psutil is a declared production dependency; the job image of the live HF tiers collects its tests again, and a guard collects the work folder of that image, made from the tree (D12; in the execution of 2026-12-27 VT-13 Step 7 adds it) |
  | The hold | the six libraries by name, the re-key cycle (`v2/docs/ops/deploy.md`) and its reason (one pyarrow patch bump cost nine long nightlies); the weekly age report, the bound of 180 days, the first red run (Monday 2027-05-10, xxhash, if no re-key cycle runs before); the re-test of the caps of rapidfuzz 4 and pandas 3 |
  | The tool | `v2/scripts/compare_locks.py` proves a bump on a rehearsal lake and on the real names before a deploy |
  | The policy file | one grouped pull request each week for v2; security updates only for the root; no update of any kind for Terraform (O5; Dependabot has no security updates for it) until v1 retires or the owner wants a Terraform change |
  | v1 | mlflow-skinny 3.18.2, pyyaml 6.0.5, ruff 0.17.8; entries for 27 filelock advisories and 1 pillow advisory; the weekly audit reports the held production Space apart (D67) |
  | Next, each on the owner's yes | the merge, the closes of the old Dependabot pull requests, the dismissal of the 28 alerts, the weekly review run, the four Databricks tasks, `lakehouse deploy mac-mini`; authlib 1.10 waits for the check of `v2/docs/ops/deploy.md` at the next HF deploy, and its pull request stays red until then |
  | Then | the DuckDB leak-check cycle; with the words of the old line: the Run-button run and the reboot (local-install plan Task 20 Steps 8 and 9), its Task 27 (the `doctor` check), the v2 CI duration-sharding cycle |
  | Open (owner), with the words of the old line | `LAKEHOUSE_SESSION_SECRET` in the Mac's credentials file; the approval to remove the Mac's old `v2/` folder (local-install spec §14.1 step 4); a `GITHUB_TOKEN` for the HF nightly |
- [ ] **Step 3: Add this sentence to row D67**, after "until this layer serves the four pages." and one space.
  Expected: `grep -c "^| D67 .*2027-03-25" TODO.md` prints `1`, and the row still ends with a space and `|`.
  ```markdown
  The weekly audit reports this Space apart under an owner hold (`scripts/audit_resolutions.py`, ADR-075 amendment of 2026-12-25); the hold ends on 2027-03-25, or when the deployed `requirements.txt` changes. The weekly job is then red: it asks for the removal of the record, and the findings of the Space count again.
  ```
- [ ] **Step 4: Compare Step 2 with the tree and the answers**: `version` in `v2/pyproject.toml`, each named version
  in both locks, and P1 (pyyaml), P2 (authlib), P3 (ruff), P4 (timeouts, psutil), P5 (the cap), P6 (180 days), P7 (no
  plotly in the v1 row), P8 (the expiry), P11 (the four Databricks tasks), P12 (the tool). Expected: each statement is
  true today, before the merge.
- [ ] **Step 5: Read the diff.** `git diff HEAD --stat -- TODO.md`, then the second command of the prose check.
  Expected: 2 insertions and 2 deletions; then the number that
  `git show HEAD:TODO.md | sed -n 64p | grep -c "$(printf '\342\200\224')"` gives for the old row (no new em dash).
- [ ] **Step 6: Check the list of D10** with `git status --porcelain`. Expected, each changed or new: the spec, its
  plan, v2 ADR-001, ADR-017 and ADR-020, `v2/docs/ops/deploy.md`, `v2/AGENTS.md`, ADR-075, `SECURITY.md`,
  `.pip-audit-ignores.yml` (V1-5), `.github/dependabot.yml` (PG) and `TODO.md`.

### Task VF-1: The light gates, and the record of each red run (5.1; depends on P2, P4, P5, P6, P8, P9, P12, P13)
**Files:** none change. Read `.github/workflows/v2-ci.yml:48-55`, `:78-79`, `python-ci.yml:83-95`. **Interfaces:**
Consumes: each test file of the other parts; `v2/uv.lock` (VP-4); the root `uv.lock` and the synced root `.venv`
(V1-1); `$S/v2-tests-main-lock.txt` (VT-11, VT-12). Produces: clean hooks on each changed file, the red-run table,
and clean light gates.
- [ ] **Step 1: Run the hooks on each changed and new file, before any gate** `(PA:commit-scan)` (bg). So a change
  that a hook asks for comes before the gates of VF-1 and VF-2, and not after them. Git gives the file list. On
  the working copy, pre-commit does not report a change of a new file, so the sha256 list proves that no hook
  changed a file.
  ```bash
  cd "$REPO" && { git diff --name-only -z --diff-filter=ACMR 170d0e61; git ls-files -z --others --exclude-standard; } > "$S/hook-files.z"
  xargs -0 sha256sum < "$S/hook-files.z" > "$S/hook-files.sha256"; wc -l < "$S/hook-files.sha256"
  env PRE_COMMIT_HOME=D:/Temp/claude-skunk/pre-commit-cache xargs -0 $ROOT pre-commit run --files < "$S/hook-files.z"; echo "hooks exit $?"
  sha256sum -c --quiet "$S/hook-files.sha256"; echo "unchanged $?"; git status --porcelain -- .secrets.baseline
  ```
  Expected: the count is the number of the changed and new files; each of the nine hooks ends with `Passed` or
  `Skipped`; `hooks exit 0`; `unchanged 0` with no line before it; the baseline command prints nothing. Each line
  of `main` that detect-secrets names in a file of the cycle has its comment by then (VT-11 Step 2, VP-7 Step 8,
  DC-3 Step 10), and `.pip-audit-ignores.yml` ends with one newline (V1-5 Step 5). On a failed hook or a changed
  file: find the cause, correct it by the rules of VF-3 Step 3, and do this step again before Step 2. A trial in a
  scratch folder on 2026-12-26 ran this command with a changed `.pre-commit-config.yaml` that was not staged; a
  planted space at a line end gave `hooks exit 123` and `unchanged 1`, with the name of the new file too.
- [ ] **Step 2: Fill the red-run table in the ledger.** For each case, copy the failing text that the owning task saw,
  with its date. A case with no text has no proof: plant it now, see the failure, restore the file, and record it.
  | Guard | Planted cases that each must have failed (spec 5.1) | Task |
  | --- | --- | --- |
  | Guard 1 | one `ignore` item removed; a `versions` key on a held item; a second item for a held name with no `update-types`; a second item spelled `Silly_Kicks`; a wildcard item that covers a held name; an item for `pandas`; one update type missing; a second `uv` entry for `/v2`; a `pip` entry whose `directories` hold `/v2/` | PG-1 |
  | Guard 2 | one version changed in a copy of the lock; a second version of one library added | PG-3 |
  | D8 | a wrong sha256; a passed expiry date; a skipped dependency; `UNKNOWN` of the held target. Green: a finding outside the baseline is marked "NEW", and the job stays green | V1-3, V1-4 |
  | Cap probe | a cap whose version resolves; a pin line that is not found (`UNKNOWN`); an absent record file; an empty record file | WS-1, WS-2 |
  | Held versions | a library 181 days behind; a locked version that is not in the release list; a capped rapidfuzz version that is no release; no answer from PyPI. Green: a capped release older than 180 days passes | WS-3 |
  | Workflow test; major-only items | the step condition removed; one item removed | WS-4; PG-6 |
  | T7; T5 | authlib 1.10 in a copy of the lock; the tests failed on the code of `170d0e61` | VT-10; VT-8 |
  | Policy tests of D4 and D7; schema of the policy file | each guarded value changed, one at a time; one wrong value in a copy | PG-4, PG-5; PG-7 |
  | Import guard of P4 (b); import-linter | psutil not declared; one planted import for each of the 4 forbidden contracts, no `--verbose` | VP-2; VP-6 |
  Expected: each case has its text, each green case its passing line. T1 and T2 passed on the lock of `main` on
  Windows, Linux and macOS, and on the new lock; both sha256 values of `$S/v2-tests-main-lock.txt` match the files.
- [ ] **Step 3: Run the static checks of v2** (bg). The second command compares the lock with `pyproject.toml`.
  ```bash
  $PFX uv sync --frozen; $PFX uvx uv@0.13.7 lock --check
  $V2 ruff check .; $V2 ruff format --check .; $V2 lint-imports; $V2 pyright; $V2 python scripts/pip_audit.py
  ```
  Expected: each exits 0. `Contracts: 6 kept, 0 broken.` and no text `deprecated`; pyright (strict, all targets of the
  new lock together) prints `0 errors`; the audit prints `pip-audit: clean apart from 15 justified ignores`.
- [ ] **Step 4: List the changed and new v2 unit test files**, from `v2/`.
  ```bash
  { git diff --name-only 170d0e61 -- tests; git ls-files -o --exclude-standard --full-name tests; } \
    | sed 's#^v2/##' | grep -E '^tests/unit/test_.*\.py$' | sort -u
  ```
  Expected: each printed file is in the command of Step 5. Add one that is not.
- [ ] **Step 5: Run them, with the seal test** (bg), after pyright has ended.
  ```bash
  $V2 pytest tests/unit/test_{compare_locks,compute_control,config_store,cve_blockers,cve_blockers_workflow}.py \
    tests/unit/test_{dbt_materialisation,dbt_visibility_carry,declared_dependencies,dependabot_policy}.py \
    tests/unit/test_{dependency_caps,deploy_hf,docs_install,doctor_hf,held_versions,hfkit_reset,lease_ledger}.py \
    tests/unit/test_{ledger,raw_encryption,resolve_golden,secret_registry_guard,services_catalog,skip_key_hold}.py \
    tests/unit/test_{storage_hf_mocked,storage_local,suite_secret_seal,web_auth}.py \
    tests/unit/test_{doctor,job_image_collects,root_helper,schedule_render,service_render,settings_system_mode}.py \
    -q -p no:cacheprovider -ra > "$S/v2-unit.log" 2>&1
  ```
  Expected: `passed`, no `failed`, no `error`. The seal test passes with huggingface-hub 2.8.0. Only POSIX tests skip.
  The last line of the command holds the guard of VT-13 and the five test files that use the changed helper module.
- [ ] **Step 6: Run the seven v1 checks** (bg), pytest after pyright has ended.
  ```bash
  $ROOT ruff check src/ scripts/; $ROOT ruff format --check src/ scripts/; $ROOT lint-imports
  $ROOT python scripts/bump_wheel.py --check; $ROOT python scripts/pip_audit_ignores.py --check
  $ROOT pyright src/ hf_taipy_app/src/ scripts/_tf_env_pins.py scripts/sync_tf_env_pins.py
  $ROOT pytest src/tests/test_{audit_resolutions,pip_audit_ignores,terraform_env_dep_parity}.py \
    src/tests/test_{precommit_ruff_pin_parity,check_cve_blockers}.py -q
  ```
  Expected: each exits 0; `OK: 118 ignore entries, all fields present, no duplicates`; pyright `0 errors`. The ledger
  gets the last line of each of the 15 commands of Steps 3, 5 and 6. The full v1 pytest runs in CI (VF-12).

### Task VF-2: The lock diffs and the key part (5.1, D3, D5, D11; depends on P1, P2, P3, P4, P5, P7, P10, P12)
**Files:** create in scratch `$S/main-tree/`, `$S/sp-main-pc.json`, `$S/sp-branch-pc.json`. **Interfaces:** Consumes:
`v2/scripts/compare_locks.py` with `static-part --out <file>` and `diff <a> <b>` (CT-2, CT-3);
`$S/relock/v2_lock_diff.py BASE NEW` with the table of the 23 packages (VP-3); `lock_diff.py BASE NEW` in
`D:/Temp/claude-skunk/scratch/`, which prints `moved: <n>`. Produces: clean lock diffs and an equal key part.
- [ ] **Step 1: Compare the root lock with `main`** (P1, P3), from the root.
  ```bash
  git show 170d0e61:uv.lock > "$S/root.base.lock"; grep -m1 '^revision' uv.lock
  $PFX PYTHONPATH=. uv run --no-sync python D:/Temp/claude-skunk/scratch/lock_diff.py \
    D:/Temp/claude-skunk/scratch/dep2/root.base.lock uv.lock
  ```
  Expected: revision 3 and `moved: 4`: mlflow-skinny 3.18.2, python-multipart 0.0.32 (new), pyyaml 6.0.5, ruff 0.17.8.
- [ ] **Step 2: Compare the v2 lock with `main`** (P2, P4), from `v2/`.
  ```bash
  git show 170d0e61:v2/uv.lock > "$S/v2.base.lock"
  $V2 python D:/Temp/claude-skunk/scratch/dep2/relock/v2_lock_diff.py \
    D:/Temp/claude-skunk/scratch/dep2/v2.base.lock uv.lock
  ```
  Expected: exit 0 and `lock diff as in the spec; 23 packages; ...`. So the revision is 5, and exactly the 23 packages
  of VP-3 moved to its versions (authlib 1.9.12, botocore 1.45.5), `lakehouse` to 0.4.2. No skip-key library moves.
- [ ] **Step 3: Build the tree of `main` with its lock in scratch** (bg). Expected: exit 0.
  ```bash
  mkdir "$S/main-tree" && git -C "$REPO" archive --format=tar 170d0e61 v2 | tar -x -C "$S/main-tree"
  cd "$S/main-tree/v2" && $PFX uv sync --frozen
  ```
- [ ] **Step 4: Compare the key part of each compute step** (P12), then remove the tree of `main`. VF-9 decides.
  ```bash
  cd "$S"; env | grep -c '^SILLY_KICKS_'; PY=.venv/Scripts/python.exe
  C=D:/Development/karstenskyt__luxury-lakehouse-skunk/v2/scripts/compare_locks.py
  "$S/main-tree/v2/$PY" -B "$C" static-part --out sp-main-pc.json > /dev/null
  "$REPO/v2/$PY" -B "$C" static-part --out sp-branch-pc.json > /dev/null
  "$REPO/v2/$PY" -B "$C" diff sp-main-pc.json sp-branch-pc.json; echo "diff $?"; rm -rf "$S/main-tree"
  ```
  Expected: 0 variables; `static part: equal (8 records)`; `silly_kicks variables: equal (0 records)`; `diff 0`.

### Task VF-3: The final review, and the staged tree that the proofs name (5.1, 5.2, D9 step 7)
**Files:** modify only what the review finds. **Interfaces:** Consumes: VF-1 and VF-2; the ledger line "v2 documents
final (DC-1 to DC-6)"; `TODO.md` in its final form (DC-10). Produces: `TREE` and `V2TREE`.
- [ ] **Step 1: Run the skill `mad-scientist-skills:final-review`** `(PA:final-review)` inline, with spec and plan as
  its scope. It is the owner's standing gate; a fix after the Mac proofs repeats them. Its C4 phase checks
  `docs/c4/architecture.dsl` as DC read it. Expected: rated findings; a scope question goes to the owner.
- [ ] **Step 2: Fix each finding inside the scope**, test first, and apply the tree rule of the Conventions. It is the
  one repeat rule, also for a fix after a red check: this step has no shorter list. Expected: each repeated check
  gives its "Expected:" text again.
- [ ] **Step 3: Stage the final tree, run the hooks on each changed file, and record the ids** `(PA:commit-scan)`.
  Staging is not a commit. This clone has no pre-commit hook, and the CI step "Scan for secrets" ends with exit 0 on a
  reported line. So this step is the check of the staged tree, with every changed and new file, before the push to a
  public repository. VF-1 Step 1 ran the same hooks on the same files before the gates, so the first run here is
  expected green: a red hook here shows a change after that step.
  The second command runs in the background (bg).
  ```bash
  cd "$REPO" && git add -A && git status --short; git ls-files --others --exclude-standard
  git diff --cached --name-only --diff-filter=ACMR -z 170d0e61 | env PRE_COMMIT_HOME=D:/Temp/claude-skunk/pre-commit-cache \
    xargs -0 $ROOT pre-commit run --files; echo "hooks exit $?"
  git diff --stat; git status --porcelain -- .secrets.baseline
  grep -c '^\*\*Revision [0-9]*\.\*\* The owner approved' docs/superpowers/plans/2026-12-25-dependabot-resolution-plan.md
  TREE=$(git write-tree); V2TREE=$(git rev-parse "$TREE:v2"); echo "$TREE $V2TREE"
  ```
  Expected: each listed file belongs to a task of this plan; no `.env`, no credentials file, no file of
  `.superpowers/`; `git ls-files` prints nothing. Each of the nine hooks of `.pre-commit-config.yaml` ends with
  `Passed` or `Skipped`, and the line is `hooks exit 0`. `git diff --stat` and the baseline command print nothing, so
  no hook changed a file. `1` for the status line of the plan (precondition 1). The ledger holds both ids. On a failed
  hook or a changed file: find the cause, apply the tree rule, and do this step again. A line that detect-secrets
  names and that holds no secret gets the allowlist comment, as in DC-3 Step 10; a real secret stops the cycle and
  goes to the owner. A trial on scratch copies on 2026-12-26 ran all nine hooks on the AI-PC. It also showed that
  `ruff format` formats each Python block of a changed Markdown file, this plan too.

### Task VF-4: The v1 audits, and BLOCKED for the 27 filelock entries (5.1, D6, D8; depends on P8, P9)
**Files:** create in `$S/`: `blocker-probe/`, `audit-resolutions.log`, `ci-audit.log`, `blockers.log`,
`blockers.time`. **Interfaces:** Consumes: `TREE`; the 28 entries (V1-5); the HELD block (V1-4); the hold record with
its Linux baseline, and the ledger's record of each difference between Windows and Linux (V1-6). Produces: the first
of the two `BLOCKED` reads of 5.1, the probe time for VF-16, and the audit evidence.
- [ ] **Step 1: Audit every resolution** on Windows (bg), from the root: `$PFX PYTHONPATH=. uv run --no-sync python
  scripts/audit_resolutions.py > "$S/audit-resolutions.log" 2>&1`. Expected: exit 0. `base`, `taipy-app`, `dbt`, `sdk`
  and `space-staging` are `CLEAN`. The block that starts with `  HELD space-production: ` lists each reported finding
  (package, version, id), the reason, the dates and the suppressed number. No row says `VOID`. The final line starts
  with `OK: ` and has the note `HELD, not counted as clean: ` for `space-production`. The baseline is a Linux read:
  each difference that V1-6 recorded is allowed. Any other "NEW" mark goes to the owner.
- [ ] **Step 2: Run the CI audit command** (bg): `$ROOT pip-audit $($ROOT python scripts/pip_audit_ignores.py) >
  "$S/ci-audit.log" 2>&1`. Expected: exit 0 and `No known vulnerabilities found, <n> ignored`.
- [ ] **Step 3: OWNER GATE: one commit in a throwaway repository on the AI-PC**, in
  `D:\Temp\claude-skunk\scratch\dep2\blocker-probe\`. Say: a copy of the branch tree, own `git init`, no remote; never
  pushed; no commit on the branch; removed after the read. Wait for the owner's yes. Expected: the yes.
- [ ] **Step 4: Make the copy.** Expected: the last two commands print nothing.
  ```bash
  mkdir "$S/blocker-probe" && git -C "$REPO" archive --format=tar "$TREE" | tar -x -C "$S/blocker-probe"
  cd "$S/blocker-probe" && git init -q && git add -A -f
  git -c user.name=probe -c user.email=probe@example.invalid commit -q -m "probe copy"
  git remote; git status --porcelain -- pyproject.toml uv.lock
  ```
- [ ] **Step 5: Run the probe as the weekly job runs it** (bg), in the same folder, and take its time.
  ```bash
  date -u +%FT%TZ > "$S/blockers.time"
  $PFX PYTHONPATH=. uv run --no-project --python 3.10 --with pyyaml python scripts/check_cve_blockers.py \
    > "$S/blockers.log" 2>&1; echo "exit $?" >> "$S/blockers.time"; date -u +%FT%TZ >> "$S/blockers.time"
  grep -E '^ +BLOCKED .*filelock' "$S/blockers.log"
  ```
  Expected: exit 0 and `OK: all 115 blocker(s) still block`. Each of the 27 new filelock ids of V1-5 has a `BLOCKED`
  line. Compare the ids, because older filelock entries print too. The time is in the ledger and less than 45 minutes,
  the limit of the job `check-blockers`; a longer time goes to the owner before the commit.
- [ ] **Step 6: Remove the throwaway repository**: `cd "$REPO"`, `ls -la "$S/blocker-probe"`,
  `rm -rf "$S/blocker-probe"`. Expected: the folder is gone, and `git write-tree` still gives `TREE`.

### Task VF-5: The full default tier on the Mac Mini (5.1, section 6)
**Files:** create `$MACDIR/tier.sh`; on the Mac create, then remove, `$T`. Produces: the tier result. **Interfaces:**
Consumes: `TREE`; VT-12: the Mac gate, `$MACDIR/send_tree.sh [--check] <git tree or commit> <Mac folder> <path>...`.
- [ ] **Step 1: Write `$MACDIR/tier.sh`** (it runs on the Mac, in `$T/tree/v2`). Each command runs under `env -i` with
  `PATH=/usr/bin:/bin:/usr/sbin:/sbin`, `HOME`, `USER`, `LOGNAME`, and with `TMPDIR`, `UV_CACHE_DIR` and
  `UV_PYTHON_INSTALL_DIR` as `$T/tmp`, `$T/uv-cache` and `$T/uv-python`. `UV` is `$I/bin/uv`. In `$T`, the outputs go
  to `sync.log` and `pytest.log`; `SYNC_EXIT=<n>` and `PYTEST_EXIT=<n>` go to `status`.
  ```bash
  "$UV" sync --locked --managed-python --python 3.12
  "$UV" run --no-sync pytest tests -m "not live and not hf and not bench and not install" -q -p no:cacheprovider -ra
  ```
  Expected: `bash -n` exits 0. No `LAKEHOUSE_OS_TESTS` `(PA:tier-no-os-tests)`: they install a real task, and v2 CI
  runs them.
- [ ] **Step 2: Read the Mac gate in the ledger.** VT-12 asked it before the first Mac write. Expected: a dated yes
  whose text names `tier/dep2-tier/`, `dep2/` and each named point of spec section 6. No yes: stop, and go to VT-12.
- [ ] **Step 3: Check that nothing is live on the Mac**: `$MAC 'pgrep -fl "pytest|lakehouse.cli run|lakehouse
  run|lakehouse reparse" | cut -c1-140'`. Expected: no line; else wait. Never from 07:30Z to the nightly's end.
- [ ] **Step 4: Send the tree and start the tier**, detached. Expected: `VERIFIED <n> files`, then `started`.
  ```bash
  bash "$MACDIR/send_tree.sh" "$TREE" $T/tree v2 .github; scp "$MACDIR/tier.sh" $H:$T/
  $MAC "cd $T && nohup /bin/bash tier.sh > nohup.log 2>&1 < /dev/null & echo started"
  ```
- [ ] **Step 5: Poll until `status` holds both lines**: `$MAC "cd $T && cat status; tail -n 3 pytest.log"`. Expected:
  `SYNC_EXIT=0`, `PYTEST_EXIT=0`, `passed` and no `failed`. Baseline (`89a13b47`): 3142 passed, 66 skipped.
- [ ] **Step 6: Check the skips**: `$MAC "grep '^SKIPPED' $T/pytest.log"`. Expected: no line names
  `test_skip_key_hold.py`, `test_dependabot_policy.py`, `test_cve_blockers_workflow.py`, `test_raw_encryption.py`,
  `test_resolve_golden.py`, `test_dbt_materialisation.py` or `test_compare_locks.py`.
- [ ] **Step 7: Save the log, list the folder, and remove it** (gate: VT-12), after the check of Step 3 again.
  Expected: `dep2-tier` is gone, no more.
  ```bash
  scp $H:$T/pytest.log "$S/mac-tier-pytest.log"; $MAC "cd $I/tier && ls -la dep2-tier && du -sh dep2-tier && ls"
  $MAC "rm -rf $T && ls $I/tier"
  ```

### Task VF-6: The live HF tiers on the test image (5.1, section 6)
**Files:** create `$S/upload_test_image.py` and `$S/launch_tiers.py`, copies of `t19_upload_test_image.py` and
`t19_launch_tier.py` in `D:/Temp/claude-skunk/scratch/`; for Step 10 only, `$S/test_lake_reset.py`, a copy of
`t41_test_lake_reset.py` there. Read `v2/docs/ops/deploy.md`, "Live HF test tiers".
**Interfaces:** Consumes: `TREE`; the ledger read of T5 (VT-8); `lakehouse.deploy.archive.archive_v2(rev, repo=...)`;
`lakehouse.deploy.hf._stage(archived, kind, folder)`. Produces: both pass counts, on a job image of the new lock.
- [ ] **Step 1: Make the two scripts.** In the first, the commit message is `test image: v2 tree {archived.tree}
  (dependabot cycle 2026-12-25)`. In the second, the log names are `dep2/{tier}.log` in place of `t19_{tier}.log`.
  Read both in full. Expected: no secret is printed or leaves its process; both roots end in `-test`.
- [ ] **Step 2: Read which hosts the documents name for an HF upload** (section 8): `git grep -nE
  "amazonaws|xethub|cas-(server|bridge)" "$TREE" -- v2/docs v2/deploy`. Expected: a result in the ledger. A document
  that lists upload hosts without `s3.us-east-1.amazonaws.com` and `s3.eu-west-3.amazonaws.com` goes to the owner.
- [ ] **Step 3: OWNER GATE: the upload of the test image** of `TREE` to the HF test Space `karstenskyt/jobs-test`,
  with the owner's HF login. Wait for the owner's yes. Expected: the yes for this upload.
- [ ] **Step 4: Upload and poll** (bg): `$V2 python D:/Temp/claude-skunk/scratch/dep2/upload_test_image.py "$TREE"`.
  Expected: `v2 tree <V2TREE>`, then `READY: the image is built`.
- [ ] **Step 5: Check the test token**, read-only. Expected: exit 0.
  ```bash
  $V2 python scripts/check_hf_token.py space --read-only --token-env HF_LAKE_TEST --lake luxury-lakehouse/lake-test \
    --restricted luxury-lakehouse/restricted-test --control luxury-lakehouse/lake-test-control
  ```
- [ ] **Step 6: OWNER GATE: the live-tier job `hf_job`** on `karstenskyt/jobs-test`, flavor `cpu-basic`. It writes to
  `lake-test`, `restricted-test` and `lake-test-control` only. Wait for the owner's yes. Expected: the yes.
- [ ] **Step 7: OWNER GATE: the live-tier job `hf_space`** on `karstenskyt/jobs-test`, flavor `cpu-basic`. It reads
  the test buckets with the Space token, and it starts, cancels and suspends the throwaway scheduled job of the
  runbook. Wait for the owner's yes. Expected: the yes. Step 8 runs only with both.
- [ ] **Step 8: Start both jobs together and wait** (bg): `$V2 python
  D:/Temp/claude-skunk/scratch/dep2/launch_tiers.py`. Expected: exit 0; both jobs end as `COMPLETED`; `hf_job.log`
  ends with 24 passed and `hf_space.log` with 6 passed (2026-11-30: 23 and 6; the 24th test came with pull request
  #676, and this cycle adds none), with no `failed` and no `SKIPPED`. The schedule test of `hf_space` proves the
  namespace `me`. The ledger holds the job ids and the counts. Then leave out Steps 9 and 10.
- [ ] **Step 9: OWNER GATE: the reset of the HF test lake, only when the run test fails on an old bronze shape** (the
  symptom of the runbook, "Rebuild the test lake": a dbt Binder Error). It deletes every file of the buckets
  `luxury-lakehouse/lake-test` and `luxury-lakehouse/restricted-test`; `lake-test-control` stays. Show the counts of
  `$V2 python D:/Temp/claude-skunk/scratch/dep2/test_lake_reset.py dry`. Wait for the owner's yes. Expected: the yes.
- [ ] **Step 10: Reset the test lake** (bg), only after the yes: the same command with `run` in place of `dry`.
  Expected: `left 0` for each of the two buckets, then `TEST_LAKE_RESET_DONE`. Then repeat Steps 6 to 8, each job on
  its new yes. Another cause of a red tier goes to the owner.

### Task VF-7: The rehearsal folder on the Mac: its trees and its scripts (5.2, section 6; depends on P12)
**Files:** create `$MACDIR/env.sh`, `rehearsal.sh` and `state_facts.py`. On the Mac, in `$D`: `branch/v2/` and the
three scripts. **Interfaces:** Consumes: `TREE`, `V2TREE`; from VT-12: the yes, `send_tree.sh`, `$D/main/v2` with its
`.venv` and the other folders; each subcommand of `v2/scripts/compare_locks.py` (CT-2 to CT-7, CT-9); the procedure
"The rehearsal lake" (DC-3). Produces, for VF-8, VF-9, VF-18 and VF-19: `env.sh`, and `$D/branch/v2/.venv`.
- [ ] **Step 1: Read the task definitions again** (a definition holds no secret, ADR-021).
  ```bash
  $MAC "/usr/bin/plutil -extract EnvironmentVariables json -o - /Library/LaunchDaemons/lakehouse-v2-ingestion.plist; \
    echo; cd $I; ls -l bin/uv /usr/bin/git; readlink current; readlink /etc/localtime"
  ```
  Expected: the roots, config folder and credentials path of LIVE in Step 2; no `TZ`, no `SILLY_KICKS_*`, no
  `LAKEHOUSE_CACHE_DIR`; the release `98947e65d6befadc2d33940a20a70b4c43d1c826`; America/New_York. Else edit `env.sh`.
- [ ] **Step 2: Write `$MACDIR/env.sh`** (sourced on the Mac, bash, `umask 077`). It sets `I`, `D`, `O=${O:-$D/out}`,
  `LIVE_RELEASE=$I/releases/98947e65d6befadc2d33940a20a70b4c43d1c826` and
  `TOOL=$D/branch/v2/scripts/compare_locks.py`. Each command runs under `env -i` with one of these bash arrays.
  | Array | Each variable |
  | --- | --- |
  | BASE | `PATH=/usr/bin:/bin:/usr/sbin:/sbin`, `HOME`, `USER`, `LOGNAME=$USER` |
  | COMMON | BASE; `TZ=America/New_York`; `LAKEHOUSE_CREDENTIALS_FILE=/Users/karsten/Library/Application Support/lakehouse/credentials.env`; under `$D`: `LAKEHOUSE_CACHE_DIR` (`cache`), `LAKEHOUSE_DUCKDB_EXTENSION_DIR` (`duckdb-extensions`), `TMPDIR` (`tmp`), `UV_CACHE_DIR` (`uv-cache`), `UV_PYTHON_INSTALL_DIR` (`uv-python`) |
  | REHEARSAL | COMMON; `LAKEHOUSE_LAKE_ROOT=$D/lake`, `LAKEHOUSE_RESTRICTED_ROOT=$D/lake-restricted`, `LAKEHOUSE_CONFIG_DIR=$D/config` |
  | LIVE | COMMON; `LAKEHOUSE_LAKE_ROOT=$I/lake`, `LAKEHOUSE_RESTRICTED_ROOT=$I/lake-restricted`, `LAKEHOUSE_CONFIG_DIR=$I/config-home` |
  | INSTALLED | BASE; `LAKEHOUSE_CONFIG_DIR=$I/config-home`, `TMPDIR=$I/tmp`, `UV_CACHE_DIR=$I/cache/uv`, `UV_PYTHON_INSTALL_DIR=$I/cache/python`, `HF_HOME=$I/cache/hf`, `LAKEHOUSE_DUCKDB_EXTENSION_DIR=$I/cache/duckdb-ext` |
  | Function | What it does |
  | --- | --- |
  | `main <cmd> ...`, `branch <cmd> ...` | REHEARSAL, with `$D/main/v2/.venv/bin/<cmd>` or `$D/branch/v2/.venv/bin/<cmd>` |
  | `live <absolute interpreter> ...` | LIVE |
  | `installed ...` | INSTALLED, with `$I/current/.venv/bin/python -P -m lakehouse.cli ...`; for `doctor` and the install of a definition only |
  | `stop <text>` | writes `STOPPED: <text>` to the output and to `$O/progress`, then `exit 1` |
  | `guard [<UTC time as 20261226T0905>]` | prints `REFUSED: <reason>` and `exit 3` when the `pgrep` pattern of VF-5 Step 3 finds a process; when `lakehouse status --json` of the live install shows a `running` run or a live lease; or when the clock is at or after 07:30Z and no run `<day>T08...` with the trigger `schedule` has ended (the reason is then `the time rule (spec 5.2)`). Else it prints `last live run <id> <status>` |
  | `snapshot <n>` | copies the bytes of `$I/lake/catalog/CURRENT` to `$O/live-CURRENT.<n>`; writes path, size and time (`stat -f` with `%N`, `%z`, `%Fm`), sorted, of each file under `$I/lake`, `$I/lake-restricted`, `$I/config-home` and `~/Library/Caches/lakehouse` to `$O/live-list.<n>` |
  | `check_run <main or branch> <label>` | takes the run id and the status from the last JSON result line of `$O/<label>.log`; runs `lakehouse verify` (`<label>.verify`), `python -B "$TOOL" paths --root "$D"` (`<label>.paths`) and `python -B "$TOOL" run-check --run <id> --log "$O/<label>.log"` (`<label>.check`); `stop` unless the status is `ok`, each command exits 0, and the check file has `models built: yes`, `dbt failed: no` and no visit `failed` or `abandoned` |
  | `require_equal <diff file> <part numbers>` | `stop` unless each named part has the line `part <n> (...): equal (` |
  | `doctor` | `installed doctor --json` to `$O/doctor.json`, then `doctor exit <n>` and one line for each check |
  | `run <main or branch> <label>`, `reparse <main or branch> <label> <provider>:<id>` | `lakehouse run`, or `lakehouse reparse --match <provider>:<id>`, with its output in `$O/<label>.log`; then `check_run` |
  | `state <main or branch> <n>`, `differ <main or branch> <a> <b>` | the subcommand `state` to `$O/state-<n>.json`, which reads each row of each relation; the subcommand `diff` of two state files to `$O/diff-<a>-<b>.txt`. Exit 0 and exit 1 of `diff` are both a result, because 1 means a difference; `differ` calls `stop` for each other exit |
  Expected: `bash -n env.sh` exits 0, and no line names a secret variable.
- [ ] **Step 3: Write `$MACDIR/rehearsal.sh <step> [<fifth match id>]` and `$MACDIR/state_facts.py <state file>`.**
  Each call of `rehearsal.sh` first runs `guard`. It exits 3 with `REFUSED: a STOPPED line in progress` when
  `$O/progress` holds a `STOPPED` line, and with `REFUSED: no DONE line of <step>` when it holds no `DONE` line of the
  step before. It calls `stop` at the first command that exits non-zero and at the first pass rule that fails, so no
  pass rule depends on the session. The one exception is `differ`: the exit 1 of `diff` is a difference, and the pass
  rule of the step names the parts that must be equal (`require_equal` reads them in the diff file, and a file with no
  result line fails it). It ends with `<step> DONE`. A visit "computes" when it is `written`, or `empty` where the
  same pair was not `empty` in the run before.
  | Step | Commands | `stop` unless |
  | --- | --- | --- |
  | `step1` | live `status --json` to `status.1`; `snapshot 1` | each exits 0 |
  | `step2` | `main`: `lakehouse init --lake $D/lake --restricted $D/lake-restricted --profile staging --tool uv=$I/bin/uv --tool git=/usr/bin/git`; `lakehouse config set modules.<module>.filter '[{"kind":"match","match_ids":[...]}]'` for `statsbomb_public` (3869685, 3857254), `idsse_public` (J03WPY) and `skillcorner_public` (1899585); `lakehouse config set modules.wyscout_public.active false`; `run` (run1) | init says `"encrypted": true`, before any other command; after the run `$D/lake/catalog/CURRENT` holds `"encrypted": true` |
  | `step3` | `main`: state 1; `state_facts.py state-1.json` | each of the 5 dimension tables has more than 10 rows and at least 1 data file; 0 links; 4 match keys (2 statsbomb, 1 idsse, 1 skillcorner); in run1 each key has a `written` SPADL visit, and the idsse and skillcorner keys also a `written` visit of `pitch_control`, `shape_graphs` and `line_breaking` |
  | `step4` | `branch`: `run` (run2); state 2; diff 1 2 | `no compute: yes`; parts 1 to 6 equal |
  | `step5` | `branch`: `reparse` of the 4 matches; state 3; diff 2 3 | each reparse exits 0; in each, exactly one visit computes: the SPADL card of its provider, with another key for each match; parts 3 and 4 equal |
  | `step6 <id>` | `branch`: first `backlog --out $O/backlog-rehearsal.json`, because `computed` refuses a newer backlog; then the `skillcorner_public` filter gets the fifth match; `run` (run3); state 4; `state_facts.py state-4.json`; `computed --run <id of run3> --backlog $O/backlog-rehearsal.json` to `run3.computed` | `backlog` and `computed` exit 0; one new match key, of skillcorner; each card that was `written` for 1899585 in run1 is `written` for it; no visit of another key computes. In `run3.computed`: no line has `no reason found`; each `computed` line of the new key has the reason `new match`; each other `computed` line has the outcome `empty` and the one reason `backlog (empty)`, and its visit in `run3.check` has no mark `(against "no compute")`; the lines `only by backlog kind 2, 3 or 4: 0` and `each computed match has a reason: yes (0 of <n> have none)` are there |
  | `step7 <id>` | `main`: `run` (run4); state 5; diff 4 5; `reparse` of the fifth match; state 6; diff 5 6 | `no compute: yes` for run4; parts 1 to 6 equal in diff 4 5, before the reparse starts; the reparse exits 0; exactly one visit computes, the SPADL card of skillcorner; parts 3 and 4 equal in diff 5 6 |
  | `step8` | `snapshot 2`; live `status --json` to `status.8` | `CURRENT` equal in each byte; the two listings equal in each line; `runs[0].run_id` equal in `status.1` and `status.8` |
  In diffs 2 3 and 5 6, parts 1 and 2 differ by design: the SPADL key hashes the new audit values. `state_facts.py`
  (`/usr/bin/python3`) prints rows and data files of `dim_competitions`, `dim_matches`, `dim_players`, `dim_seasons`
  and `dim_teams` (`sections["part 5"][name]["rows"]`, `info["data_files"][name]`), the count of `gold_*` records of
  part 6 as `links`, and the provider and match key pairs of the part 1 ids
  `<step>|<provider>|<match key>|<read name>`. Expected: `bash -n` and `py_compile` exit 0; no write outside `$D`, no
  secret name.
- [ ] **Step 4: Check the folder of VT-12, send the branch tree, and copy the scripts** (the gate of VT-12), after
  the check of VF-5 Step 3.
  ```bash
  $MAC "umask 077; cd $D && ls -la . main/v2 && test -x main/v2/.venv/bin/python \
    && mkdir -p config cache tmp duckdb-extensions uv-cache uv-python out"
  bash "$MACDIR/send_tree.sh" --check 170d0e61 $D/main v2; bash "$MACDIR/send_tree.sh" "$TREE" $D/branch v2
  scp "$MACDIR"/{env.sh,rehearsal.sh,state_facts.py} $H:$D/
  ```
  Expected: no `lake`, `lake-restricted` or `branch` at the start (`lakehouse init` makes the two roots;
  `old-lock-tests` of VT-12 can stay); two lines `VERIFIED <n> files`. A differing file of `main` stops the task.
- [ ] **Step 5: Build the environment of the branch tree** (bg), on the Mac after `source env.sh` and `guard`, with
  REHEARSAL: `"$I/bin/uv" sync --locked --managed-python --python 3.12 --directory "$D/branch/v2"`. The environment of
  `main` is that of VT-12 Step 5, and this step does not make it again. Then print the Python version of
  `$LIVE_RELEASE/.venv/bin/python -B` and of both trees, and their dbt-duckdb and lakehouse versions. Expected: `last
  live run <id> <status>`; the exit of the sync is 0; three times Python 3.12; `main` has 1.11.1 and 0.4.1, `branch`
  1.12.0 and 0.4.2.
- [ ] **Step 6: Watch each refusal**, on the Mac, each in a new shell and with a new folder of its own for `O`
  (`$D/out/planted-a` to `planted-d`), for a clean `out/progress`: (a) `guard 20991231T0745`; (b) two planted state
  files `state-91.json` and `state-92.json` in `$O`, each a whole document of CT-1 of the kind `state`, with the parts
  3 and 4 and one record in each part, where only the value of the part 3 record differs; then `differ branch 91 92`,
  then `require_equal "$O/diff-91-92.txt" 3 4`; (c) `rehearsal.sh step4`; (d) `guard`. Run (b), (c) and (d) outside
  the closed hours. Expected: (a) `REFUSED: the time rule (spec 5.2)`, exit 3; (b) `differ` returns with no `STOPPED`
  line, although `diff` gave exit 1, and the diff file holds `part 3 (bronze rows): DIFFERENT (1 records in a, 1 in b;
  1 changed, 0 only in a, 0 only in b)` and `part 4 (output rows): equal (1 records)`; then `require_equal` gives
  `STOPPED`, exit 1; (c) `REFUSED: no DONE line of step3`, exit 3, and its `$O/progress` holds no `STOPPED` line; (d)
  `last live run <id> ok`.

### Task VF-8: The rehearsal, steps 1 to 8 (5.2; depends on P12)
**Files:** create on the Mac `$D/lake/`, `$D/lake-restricted/` and the files under `$D/out/`. **Interfaces:**
Consumes: VF-7; the lines `part <n> (<name>): equal (<n> records)`, `visit <match key> <card> <outcome>`,
`no compute:`, `models built:` and `dbt failed:` of the tool, and those of `computed` (CT-9). Produces: the proof for
`V2TREE` (VF-18); the DuckDB extension folder of VF-9; the first `backlog` and `computed` on an encrypted lake.
**How to run a step.** `$MAC "cd $D && nohup /bin/bash rehearsal.sh <step> > out/<step>.out 2>&1 < /dev/null &"`. Poll
`out/progress` and `out/<step>.out` until `<step> DONE`, `STOPPED` or `REFUSED`. `STOPPED` ends the rehearsal: the
result goes to the owner before any fix; then the repeat rule. After `REFUSED` nothing ran: remove the cause, repeat.
- [ ] **Step 1: Choose the window.** Start after the nightly (about 08:10Z); `step8` must end before the next 07:30Z.
  Ask the owner that nobody presses Run in the web app. Expected: start and last live run in the ledger.
- [ ] **Step 2: Run `step1` to `step5`**, one after the other. Expected: `<step> DONE` for each, and these results:
  | Step | What it proves | What its output shows |
  | --- | --- | --- |
  | `step1` | the state of the live install; `CURRENT` is the one file whose content is read | `live-list.1` holds about 4,780 lines (the state of 2026-12-25) |
  | `step2` | the lake that the old lock builds, encrypted with the key of the Mac lake. When init reports no key, the question goes to the owner | `run1.check` has `models built: yes (21 of 21)`; `run1.paths` names no path outside `dep2` |
  | `step3` | state 1. A dimension table of 10 rows or fewer would prove no rebuild of dbt | `links 0`, so each pointer is its own record (R7) |
  | `step4` | the new lock on the same lake | `models built: yes (21 of 21)`; `equal` for each of the six parts; each relation reads |
  | `step5` | the new lock reads the raw objects that the old lock wrote | the parts 3 and 4 say `equal` |
- [ ] **Step 3: Check that the fifth match is in the public listing** that `step2` cached: `$MAC "grep -rl 1925299
  $D/cache | head -n 2"`. Expected: at least one file. No file: take another SkillCorner id of that listing
  (candidates: 1886347, 1874553), use it in Steps 4 and 5, and record it.
- [ ] **Step 4: Run `step6 1925299`**, the fifth match, public, with tracking data. Expected: `step6 DONE`;
  `models built: yes (21 of 21)`, over the tables that dbt-duckdb 1.12.0 built in `step4`; each relation reads. The
  pass rule of the two reads (5.2) is in the exit rule of `step6`: no line of `run3.computed` has `no reason found`;
  each listed visit of the fifth match has the reason `new match`; each other listed visit is an `empty` visit of a
  pair that was `empty` in the run before, with the reason `backlog (empty)`, which is kind 1. Its last lines are
  `only by backlog kind 2, 3 or 4: 0` and `each computed match has a reason: yes (0 of <n> have none)`.
- [ ] **Step 5: Run `step7 1925299`**, the direction of a rollback, and then `step8`, the state of the live install
  again. Expected: `step7 DONE` and `step8 DONE`; dbt-duckdb 1.11.1 built 21 of 21 models over the tables of 1.12.0;
  each relation reads; the reparse read the raw object that the new lock wrote. A difference of `step8` goes to the
  owner before any other step. The ledger has one line for each step, with `TREE`, `V2TREE`, run ids and counts.

### Task VF-9: The read-only proofs on the live Mac lake (5.3; depends on P12)
**Files:** create `$MACDIR/candidates.sh`; in `$D/out/`: `sp-live.json`, `sp-branch.json`, `cand-main.json`,
`cand-branch.json`, `cand-diff.txt`. **Interfaces:** Consumes: `env.sh`; the extension folder that the rehearsal
filled; `static-part`, `candidates` and `diff` (CT-2, CT-3, CT-7); the gate of VT-12. Produces: the equal code part
and library part (VF-19), and the row counts of the live lake. The live release sees no uv, only `python -B`.
- [ ] **Step 1: Compare the code part and the library part of the key**, on the Mac after `source env.sh; guard`.
  ```bash
  live "$LIVE_RELEASE/.venv/bin/python" -B "$TOOL" static-part --out "$O/sp-live.json" > /dev/null; echo "live $?"
  live "$D/branch/v2/.venv/bin/python" -B "$TOOL" static-part --out "$O/sp-branch.json" > /dev/null; echo "branch $?"
  branch python -B "$TOOL" diff "$O/sp-live.json" "$O/sp-branch.json"; echo "diff $?"
  ls -l "$O"/sp-*.json; printf "%s\n" "${LIVE[@]}" | grep -c SILLY_KICKS
  ```
  Expected: `live 0`, `branch 0`, `static part: equal (8 records)`, `silly_kicks variables: equal (0 records)`,
  `diff 0`; both headers name Python 3.12; the mode is `-rw-------`; the last number is 0.
- [ ] **Step 2: Compute the candidates on every real name with both locks.** Write `$MACDIR/candidates.sh`, copy it to
  `$D`, start it as in VF-8. After `source env.sh; guard` it runs these and prints each exit code and the diff.
  ```bash
  live "$D/main/v2/.venv/bin/python" -B "$TOOL" candidates --out "$O/cand-main.json"
  live "$D/branch/v2/.venv/bin/python" -B "$TOOL" candidates --out "$O/cand-branch.json"
  branch python -B "$TOOL" diff "$O/cand-main.json" "$O/cand-branch.json" > "$O/cand-diff.txt"
  ```
  Expected: three times 0, and `equal` for `competition`, `team`, `player` and `match`: no pair, score, layer, method
  or runner-up value differs. Both files read the same published version; otherwise `diff` refuses them.
- [ ] **Step 3: Read what a difference could change, and check that the files hold no name.** Read `info.counts` of
  `cand-branch.json`: the bands of `ops_resolution_bands`, each link table, the review queue, the hand decisions. Then
  print the sorted set of the field names of the values in all `sections`, and no value. Read counts and record ids
  only. Expected: the counts in the ledger (with no bands and no links, a library can change the review queue only,
  and no pointer), and `['layer', 'method', 'runner_up', 'score']`. The files stay in `$D` until VF-19.
- [ ] **Step 4: Judge the two proofs.** A difference in Step 1 or 2 stops the cycle and goes to the owner with the
  numbers, before the commit. Expected: no difference, and a ledger line that names `V2TREE`.

### Task VF-10: The A/B implementation review (owner's review rule, D1)
**Files:** the reviewers create `2026-12-25-dependabot-resolution-impl-A.md` and `...-impl-B.md` in
`D:\Development\_reviews\`. **Interfaces:** Consumes: `TREE`, and the ledger. Produces: two approvals of one tree id.
- [ ] **Step 1: Send `/review-impl` to both reviewers** with SendMessage: `(Ragna): Reviewer A` and
  `(D32): Reviewer B` (ListAgents). Each request names the spec, the plan, `TREE`, the base `170d0e61`, the evidence
  in the ledger, and only that reviewer's own report path, and no finding of the other. Expected: both are delivered.
- [ ] **Step 2: Wait for both reports**, then fix or answer each. Disagreement goes to the owner. Expected: all done.
- [ ] **Step 3: Apply the tree rule after a fix**, and send the changed parts to both as the next round, with the new
  tree id. Expected: both reports approve the tree id that `git write-tree` prints now.

## Phase B: after the commit, each outward step on the owner's yes

### Task VF-11: The one commit (D1, D9 step 1; depends on P1, P2, P3, P4, P6, P8, P12)
**Files:** commit the staged tree `TREE`, nothing else. **Interfaces:** Consumes: both approvals of `TREE`. Produces:
`HEAD` on `chore/dependabot-resolution-2026-12` with the tree `TREE`.
- [ ] **Step 1: Check the state before the request**: `git branch --show-current`, `git write-tree`, `git diff
  --stat`, `git diff --cached --stat`, `git config --get core.hooksPath`, `ls .git/hooks | grep -v '\.sample$'`, `git
  fetch origin main`, `git log --oneline 170d0e61..origin/main`. Expected: the branch is
  `chore/dependabot-resolution-2026-12`; the tree is `TREE`; no unstaged change; no hook path and no hook file (as on
  2026-12-26), so the commit runs no hook. When a hook is there, it runs the hooks that VF-3 Step 3 ran on the same
  files. When `origin/main` moved, tell the owner what came in; after a change of `v2/` there, VF-18 Step 1 applies
  the tree rule.
- [ ] **Step 2: OWNER GATE: the one commit of the cycle**, on the local branch `chore/dependabot-resolution-2026-12`.
  Show `git diff --cached --stat` with every file, and this message, with an empty line after line 1 and before
  `Spec:` and the trailer. Wait for the owner's yes.
  ```text
  chore(deps): resolve the Dependabot queue and alerts of 2026-12, hold the skip-key libraries, v2 0.4.2
  - v2: 17 pins move to their newest release that is 7 days old; the new tests pin the raw archive, the name matching,
    the dbt rebuild, the sign-in, the ledger read and the lock timeout.
  - v2: Dependabot holds the six direct skip-key libraries; two guards and a bound of 180 days watch it.
  - v1: mlflow-skinny 3.18.2 with its environment pin, pyyaml 6.0.5, ruff 0.17.8; 28 justified ignore entries.
  - The weekly audit reports the held production Space apart, with an expiry on 2027-03-25.
  - Dependabot: one weekly group for v2; security updates only for the root; no update for Terraform.
  - v2/scripts/compare_locks.py proves a bump on a lake before a deploy.
  - v2: the job image of the live HF tiers collects its tests again; a guard collects the work folder of that image.
  Spec: docs/superpowers/specs/2026-12-25-dependabot-resolution-design.md
  Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>
  ```
  Expected: the owner's yes for this commit. The message names each alternative of a P decision that the owner chose.
- [ ] **Step 3: Commit** with the message in a file: `git commit -F "$S/commit-message.txt"`. Expected: `HEAD^{tree}`
  is `TREE`, and `git rev-list --count 170d0e61..HEAD` prints 1. The commit runs no hook in this clone (Step 1). When
  a hook is there and it refuses the commit or changes a file, no commit exists: apply the tree rule.

### Task VF-12: Push, pull request, checks and squash merge (D9 step 1, section 6)
**Files:** create `$S/pr-body.md`. **Interfaces:** Consumes: `HEAD` of `B`. Produces: `PR`, `MERGE` and its time.
- [ ] **Step 1: OWNER GATE: push** `B=chore/dependabot-resolution-2026-12` to `origin`. Wait for the owner's yes.
  Expected: the yes.
- [ ] **Step 2: Push**: `git push -u origin $B`. Expected: `git rev-parse HEAD` equals `git rev-parse origin/$B`.
- [ ] **Step 3: OWNER GATE: open the pull request** to `main`. Show the title and the body. It lists the spec and the
  plan, the 13 pull requests of R1 with the answer for each, the 29 alerts, the proofs with `V2TREE`, and the gates of
  Phase B. It has no bare login with an at sign. It ends with `🤖 Generated with [Claude
  Code](https://claude.com/claude-code)`. Wait for the owner's yes. Expected: the yes for this pull request.
- [ ] **Step 4: Open it**: `gh pr create --base main --title "<the first line of the commit message>" --body-file
  "$S/pr-body.md"`. Expected: a pull request number.
- [ ] **Step 5: Watch the checks** (bg): `gh pr checks <PR>`. Expected: each is green: v2 CI on Windows, macOS and
  Linux; Python CI with the full v1 pytest and the audit; Terraform Plan; all others. Then skip Steps 7 to 11.
- [ ] **Step 6: Read the Terraform plan**: `gh run list --workflow terraform-plan.yml --branch $B --limit 1 --json
  databaseId`, then `gh run view <id> --log | grep -E "Plan:|will be|mlflow"`. Expected:
  `Plan: 0 to add, 1 to change, 0 to destroy`. The change: `mlflow-skinny` 3.16.1 to 3.18.2 in `analytics`.
- [ ] **Step 7: Diagnose a red check, tell the owner, and make the fix** in the working copy, test first. Apply the
  tree rule and VF-10 Step 3. Expected: a cause with its log line, and both approvals of the new tree id.
- [ ] **Step 8: OWNER GATE: amend the one commit of the cycle, only after a red check**, with the fix, on the local
  branch (D9 step 1). Show the diff to the pushed commit. Wait for the owner's yes. Expected: the yes.
- [ ] **Step 9: Amend**, only after the yes: `git commit --amend --no-edit`. Expected: `HEAD^{tree}` is the new
  `TREE`.
- [ ] **Step 10: OWNER GATE: push the amended commit with `--force-with-lease`, only after an amend**, to
  `origin/chore/dependabot-resolution-2026-12`. Wait for the owner's yes. Expected: the yes for this forced push.
- [ ] **Step 11: Push it**, only after the yes: `git push --force-with-lease=$B:<pushed sha> origin $B`; then Step 5.
  Expected: exit 0.
- [ ] **Step 12: OWNER GATE: the squash merge with admin rights** of `<PR>` into `main`. Name what the merge starts by
  itself: (1) Terraform Apply applies the new environment pin to the live Databricks job; (2) Python CI uploads the
  wheel 0.5.125 to the HF Hub again and deploys it to Databricks; (3) Lakebase Maintenance then applies ownership,
  grants, workspace permissions and indexes to the live Lakebase again, and it can create a synced table again whose
  checkpoint is broken; (4) Dependabot starts its jobs within minutes, opens the pull requests of VF-14, and can close
  pull requests. Wait for the owner's yes. Expected: the yes for the merge of `<PR>` with these four effects.
- [ ] **Step 13: Merge**: `gh pr merge <PR> --squash --admin --match-head-commit "$(git rev-parse HEAD)"`. Expected:
  `gh pr view <PR> --json state,mergeCommit,mergedAt` says `MERGED`. The ledger holds `MERGE` and the time.

### Task VF-13: The checks of `main` (D9 step 2, D5)
**Files:** none. **Interfaces:** Consumes: `MERGE`. Produces: a green Python CI and a green Terraform Apply (VF-17).
- [ ] **Step 1: List the runs of the merge commit, and wait for each** (bg): `gh run list --commit <MERGE> --json
  workflowName,databaseId,status,conclusion`, and `gh run list --workflow lakebase-grants.yml --limit 3 --json
  databaseId,event,conclusion,createdAt`. Expected: v2 CI, Python CI, Terraform Apply (0 added, 1 changed, 0
  destroyed), and one Lakebase Maintenance run that a workflow started after Terraform Apply; each is `success`. When
  `main` moves again, the latest run on the final `main` decides.
- [ ] **Step 2: Read the steps of Python CI**: `gh run view <id> --json jobs --jq '.jobs[].steps[] | [.name,
  .conclusion] | @tsv'`, the log of the audit step, and `gh api $GH/actions/runs/<id>/artifacts --jq
  '.artifacts[].name'`. Expected: `success` for "Upload wheel to HF Hub", "Deploy wheel to Databricks", "Audit
  dependencies", "Generate SBOM (CycloneDX)" and "Upload SBOM artifact". The log says
  `No known vulnerabilities found`; the artifacts hold `sbom`.
- [ ] **Step 3: Read the log of Lakebase Maintenance** for a synced table that it deleted and created again. Expected:
  none, or their names in the ledger and in the report to the owner.

### Task VF-14: The Dependabot jobs, and the old pull requests (D9 step 3, D7, R7; depends on P1, P2, P5, P10, P13)
**Files:** create `$S/expected_prs.md`. **Interfaces:** Consumes: `MERGE` and its time; the policy file on `main`
(PG-1, PG-4 to PG-6). Produces: the expectation rule (VF-20). Steps 4 to 8 use these groups.
| Group | Pull requests that are still open | Comment |
| --- | --- | --- |
| a | superseded: #701, #681, #679 (D3), #683 (D5) `(PA:close-683)` | `Superseded by #<PR>, which takes this update or a newer one, with its lock.` |
| b | the skip-key hold: #684, #682 | `Held: this library is in the compute skip key of v2, so a bump computes every match again. It moves only in a re-key cycle (v2/docs/ops/deploy.md, v2 ADR-017; #<PR>).` |
| c | the root, O2: #687, #686, #685, #680 | `Not taken: v1 retires within weeks, so the root gets security updates only (#<PR>).` For #680 add: `The root lock takes pyyaml 6.0.5 in that pull request.` (P1) |
| d | O5: #700, #692, #677 | `Not taken: this serves only the v1 infrastructure, and v1 retires within weeks. Version updates of it are off (#<PR>).` |
- [ ] **Step 1: List the Dependabot jobs after the merge**, polled until none is in progress. `%3E%3D` is `>=`.
  ```bash
  gh api "$GH/actions/runs?created=%3E%3D<merge time>&per_page=100" \
    --jq '.workflow_runs[] | select(.path | contains("dependabot")) | [.id, .name, .status, .conclusion] | @tsv'
  ```
  Expected: at least one job within minutes of the merge. The path form is inferred: with no result, drop the filter.
- [ ] **Step 2: Compute the expectation of that day** in `$S/expected_prs.md`, before the read of the list. The cutoff
  is the day of the jobs minus 7 days. Read the upload times of the direct pins of `v2/pyproject.toml` from
  `https://pypi.org/pypi/<name>/json`. Expected: a dated list with release and upload time:
  - one grouped pull request when a member of the group of PG-4 has a minor or patch release before the cutoff that is
    newer than its pin; the six held libraries and authlib are no members;
  - at most one pull request for each major update; none for rapidfuzz 4 (P5);
  - one pull request for authlib 1.10.0 from 2026-12-28, red by T7 (P2);
  - the grouped Actions pull request when an action is outdated, without `aws-actions/configure-aws-credentials`;
  - no version pull request for `/`, and no pull request of any kind for Terraform (D7).
- [ ] **Step 3: Read the result of each job and the pull requests**: `gh run view <id> --log` for each job that is not
  `success`, and `gh pr list --author app/dependabot --state all --limit 40 --json
  number,title,state,createdAt,closedAt`. Expected: no job fails, except the grouped security job of the root
  (`all_versions_ignored`), which fails until VF-15. The new pull requests equal the expectation. The ledger holds:
  which old pull requests Dependabot closed by itself; whether the group moved both opentelemetry packages and left
  the floor pin; whether the group counts as one toward the limit; whether the policy change started the security job
  of the root (section 8). Another failed job or pull request goes to the owner.
- [ ] **Step 4: OWNER GATE: close group a, only when one of it is open**, with its comment. Wait for the owner's
  yes. Expected: the yes for group a.
- [ ] **Step 5: OWNER GATE: close group b, only when one of it is open**, with its comment. Wait for the owner's
  yes. Expected: the yes for group b.
- [ ] **Step 6: OWNER GATE: close group c, only when one of it is open**, with its comment. Wait for the owner's
  yes. Expected: the yes for group c.
- [ ] **Step 7: OWNER GATE: close group d, only when one of it is open**, with its comment. Wait for the owner's
  yes. Expected: the yes for group d.
- [ ] **Step 8: Close each open pull request of a group**, only after the yes for that group: `gh pr close <n>
  --comment "<the comment of its group>"`, then `gh pr view <n> --json state`. Expected: `CLOSED` for each. No old
  pull request of R1 is open.

### Task VF-15: The dismissal of the 28 alerts (D9 step 4, D6, R2)
**Files:** create `$S/dismissals.tsv` (alert number, package, GHSA id, entry id, comment). **Interfaces:** Consumes:
the 28 entries on `main` with their ids and GHSA aliases (V1-5). Produces: no open filelock or pillow alert.
- [ ] **Step 1: Match each open alert with its entry**, by the GHSA id, the CVE id or an alias in the list of V1-5.
  ```bash
  gh api --paginate "$GH/dependabot/alerts?state=open&per_page=100" \
    --jq '.[] | [.number, .dependency.package.name, .security_advisory.ghsa_id, .security_advisory.cve_id] | @tsv'
  ```
  The comment has 280 characters or fewer. For filelock: `Ignored with a reason in .pip-audit-ignores.yml, entry
  <entry id>: the fix <fix_in> needs a newer Python, and v1 is locked to 3.10. The weekly review re-tests it.` For
  pillow: `Ignored with a reason in .pip-audit-ignores.yml, entry <entry id>. The entry gives the exposure and the
  review rule.` Expected: 28 rows with 28 different entry ids: the filelock alerts 178 to 204 and the pillow alert
  206. Alert 205 is not there. An alert with no entry goes to the owner.
- [ ] **Step 2: OWNER GATE: dismiss these 28 alerts** of `karsten-s-nielsen/luxury-lakehouse` as tolerable risk. Show
  `dismissals.tsv`. Wait for the owner's yes. Expected: the yes for the 28 numbers of the file.
- [ ] **Step 3: Dismiss them.** Expected: the answer for each row is `dismissed`.
  ```bash
  gh api -X PATCH "$GH/dependabot/alerts/<n>" -f state=dismissed -f dismissed_reason=tolerable_risk \
    -f dismissed_comment="<comment>" --jq .state
  ```
- [ ] **Step 4: Read alert 205 and the open list**: `gh api $GH/dependabot/alerts/205 --jq '[.state, .fixed_at]'`,
  then the command of Step 1. Expected: `fixed` with a time, and no open alert. A new alert goes to the owner.
- [ ] **Step 5: Read the next security job of the root** with the command of VF-14 Step 1. Expected: no run after the
  dismissal fails. When no such job ran yet, say so, and read it in VF-20.

### Task VF-16: The weekly review, one real run (D9 step 5, D2 item 8, D3, D8; depends on P5, P6, P8, P9)
**Files:** none. **Interfaces:** Consumes: `cve-blocker-review.yml` on `main` with the jobs `check-blockers`,
`audit-resolutions` and `check-v2-blockers` (WS-4, V1-4); `$S/probe-branch.log` and `$S/held-branch.log` (WS-5).
Produces: the second `BLOCKED` read of the 27 entries (5.1), and the time of `check-blockers` on the runner.
- [ ] **Step 1: OWNER GATE: one run of `cve-blocker-review.yml`** on `main`. Wait for the owner's yes. Expected: the
  yes.
- [ ] **Step 2: Start it, and wait for the three jobs** (bg): `gh workflow run cve-blocker-review.yml --ref main`; `gh
  run list --workflow cve-blocker-review.yml --event workflow_dispatch --limit 1 --json databaseId,createdAt`;
  `gh run view <id> --json jobs`. Expected: a run that is newer than the command; each job is `success`;
  `check-blockers` ends in less than 45 minutes, and the ledger holds its minutes.
- [ ] **Step 3: Read the log of each job** with `gh run view <id> --log`, and the step summary on its page. Expected:
  `check-blockers` prints `OK: all 115 blocker(s) still block`, with `BLOCKED` for each of the 27 filelock entries.
  `audit-resolutions` lists `space-production` in the HELD block with each reported finding and does not count it as
  clean; a "NEW" mark can only be an advisory that is newer than the Linux baseline of V1-6. `check-v2-blockers`
  reports rapidfuzz and pandas as `BLOCKED`, as `probe-branch.log` does. Its tables equal `held-branch.log`, apart
  from the ages and newer releases.

### Task VF-17: mlflow-skinny on Databricks: four tasks and the load probe (D9 step 6, D5; depends on P11)
**Not run, by the owner's decision O9 of 2026-12-28** (spec header, word for word): no sign-in to Databricks,
no read of the job, no run of the four tasks and no load probe. The steps below stay as the record of the
design. What stays unproven is in spec §5.4, and the end report of VF-20 names it: a later green run proves the
install only, and a model load shows only by the success line of its loader.
**Files:** create in `$S/`: `runnow.json`, `load_probe.py`, `job.json`, `last-runs.json`. Read
`terraform/modules/workflows/main.tf:330`, `:746`, `:838`, `:1515`. **Interfaces:** Consumes: VF-13; the root `.venv`;
`ingestion.spadl_vaep._try_load_champion_vaep` and `ingestion.defcon_lite_common._try_load_champion_defcon`, each
`(logger, catalog, schema)`. Produces: the proof of the pin, or its gaps.
- [ ] **Step 1: Read the job, the pin and the last runs**, read-only.
  ```bash
  export DATABRICKS_CONFIG_PROFILE=OAUTH; J=302697362345215
  databricks jobs list --name soccer-analytics-ingestion-dev -o json; databricks jobs get $J -o json > "$S/job.json"
  databricks jobs list-runs --job-id $J --active-only -o json
  databricks jobs list-runs --job-id $J --limit 5 --expand-tasks -o json > "$S/last-runs.json"
  ```
  Expected: one job with that id, `PAUSED`; its environment `analytics` lists `mlflow-skinny==3.18.2`; no active run.
- [ ] **Step 2: OWNER GATE: one run of these four tasks of the live dev job 302697362345215.** Bring the last start,
  duration and result of each. Say that each other task is left out, that the tasks write their bronze tables again,
  and that a re-run repeats that. Wait for the owner's yes. Expected: the yes for this one run.
  | Task | Limit | The line that Step 4 expects |
  | --- | --- | --- |
  | `compute_xg_shot_scores` | 900 s | `Loaded xg_model_v3 @Champion from MLflow` |
  | `preflight_spadl_vaep` | 600 s | `VAEP preflight: <n> matches across <m> chunks`; when n is above 0 also `Loaded VAEP @Champion models from MLflow` (D5: only the preflight loads the model) |
  | `compute_spadl_vaep`, a for-each over the chunks of the preflight | 1800 s for each iteration | no line: each iteration is `SUCCESS` in Step 3. An iteration reads the cached model bytes from the UC Volume and does not call mlflow (R7) |
  | `compute_defcon_lite`, after `compute_spadl_vaep` | 1500 s | `No new work`, or `Loaded DEFCON @Champion from MLflow` |
- [ ] **Step 3: Start the run** (bg). `runnow.json` holds `"job_id": 302697362345215` and `"only"` with the four
  names. Run `databricks jobs run-now --json @D:/Temp/claude-skunk/scratch/dep2/runnow.json --no-wait`, and poll
  `databricks jobs get-run <run id> -o json`. Expected: exactly the four tasks and the iterations of the for-each,
  each `SUCCESS`. An API error about `only` with the for-each task goes to the owner.
- [ ] **Step 4: Read the log of each task**: `databricks jobs get-run-output <task run id> -o json` (the field `logs`;
  when it is empty, the page of the task run). Expected: the lines of the table. A fallback line in place of a load
  line is a failure. The ledger says "loaded" or "no new work" for VAEP and for DEFCON.
- [ ] **Step 5: OWNER GATE: the read of the MLflow registry from the AI-PC, only for a task with no new work**: the
  load probe of VAEP, of DEFCON or of both. It downloads the @Champion model of that task and writes nothing. It can
  go in the message of Step 2. Wait for the owner's yes. Expected: the yes, or no gate and no probe because both tasks
  had new work.
- [ ] **Step 6: Call the loader of each task that had no new work**, only after the yes, from the root.
  `$S/load_probe.py <vaep or defcon>` calls the loader of the Interfaces with the catalog `soccer_analytics` and
  `shared.constants.DEFAULT_GOLD_SCHEMA`, prints `mlflow-skinny <version> loaded` or
  `mlflow-skinny <version> NO MODEL`, and exits 0 only for a model. Expected: `mlflow-skinny 3.18.2 loaded`, exit 0.
  ```bash
  $PFX DATABRICKS_CONFIG_PROFILE=OAUTH MLFLOW_TRACKING_URI=databricks MLFLOW_REGISTRY_URI=databricks-uc \
    uv run --no-sync python D:/Temp/claude-skunk/scratch/dep2/load_probe.py <vaep or defcon>
  ```
- [ ] **Step 7: Tell the owner what stays unproven.** The probe does not prove the serverless runtime (5.4). A loader
  that cannot run on the AI-PC stays unproven until its first run with new work: a failed VAEP load fails its task
  then, and a failed DEFCON load does not (section 7). Expected: one sentence for each task.

### Task VF-18: The deploy to the Mac Mini (D9 step 7; depends on P12)
**Files:** create on the Mac, in `$D/out/`: `backlog.json`, `status.before-gate` and `status.before-deploy`. Read
`v2/docs/ops/deploy.md`, "Deploy a release". **Interfaces:** Consumes: `MERGE`, `V2TREE`; `env.sh`; `backlog --out
<file>` (CT-9), used first in VF-8 Step 4. Its four kinds are those of D9 step 7: 1 is `empty`, `failed` or
`abandoned`; 2 is `not reached`, where each later run counts apart from a `skipped` run; 3 is `no visit`; 4 is
`follows <SPADL card>`, for `line_breaking`. Produces: `backlog.json` (VF-19), and release `V2TREE` on the Mac.
- [ ] **Step 1: Compare the tree of the merge commit with the proven tree**: `git fetch origin main && git rev-parse
  <MERGE>:v2`. Expected: `V2TREE`. Another id: repeat VF-7 to VF-9 on `<MERGE>` first.
- [ ] **Step 2: Check that the newest run has an end, and that no failure record waits** (D9 step 7, "The newest
  run"), on the Mac, after `source env.sh; guard`.
  ```bash
  live "$LIVE_RELEASE/.venv/bin/python" -B -P -m lakehouse.cli status --json > "$O/status.before-gate"; echo "exit $?"
  /usr/bin/python3 -c 'import json, sys; s = json.load(open(sys.argv[1])); print(s["totals"]); \
    print(*[(r["run_id"], r["trigger"], r["status"]) for r in s["runs"]], sep="\n")' "$O/status.before-gate"; date -u
  ```
  Expected: `exit 0`; `failure_records` is 0; the newest run that is not `skipped` is `ok` or `failed`. When that run
  is `running` or `interrupted`, it has no end: stop, and the owner decides whether the deploy waits for the next run.
  A failure record that waits means that `backlog` refuses with `refused: CompareError: a failed run waits for the
  next run to record it in ops_runs: <run id>` (exit 2, no file): wait for the next nightly, and repeat this step.
- [ ] **Step 3: Record the backlog of the live lake**, before the gate, on the Mac: `source env.sh; guard`. The yes
  for this read is in the gate of VT-12.
  ```bash
  live "$D/branch/v2/.venv/bin/python" -B "$TOOL" backlog --out "$O/backlog.json"; echo "exit $?"
  live "$LIVE_RELEASE/.venv/bin/python" -B -P -m lakehouse.cli status | tee "$O/status.before-deploy"
  ```
  Expected: `exit 0`, and these six lines, then one line `<card> <state>: <n>` for each card and state. The ledger
  gets all of them, the completeness table of `lakehouse status` and the newest run id.
  ```text
  kind 1 (not settled): <n>
  kind 2 (not reached): <n>
  kind 3 (no visit): <n>
  kind 4 (follows SPADL): <n>
  all pairs: <m> (<n> in the backlog)
  kind 2 that no step would visit now: <n>
  ```
- [ ] **Step 4: OWNER GATE: the deploy of `<MERGE>` to the live install of the Mac Mini** with
  `lakehouse deploy mac-mini`. Wait for the owner's yes. Name:
  - the number of pairs of each of the four kinds and the number of all pairs, from Step 3;
  - the number of kind 2 pairs that no step would visit now, which no run can clear, from Step 3;
  - the state of the newest run, from Step 2;
  - the choice: a large kind 2 makes the rule of the first nightly weak, because a match of kind 2 passes with no
    other reason. The owner chooses: deploy now, or wait for a run that visits each match (D9 step 7, section 6);
  - the version (0.4.1 to 0.4.2), and the first build of dbt-duckdb 1.12.0 on the full lake in the first nightly;
  - the read of that nightly after the deploy (keys, cards, outcomes and reasons, no name);
  - the way back, `lakehouse deploy mac-mini --rollback`, on its own yes (VF-19 Step 5).

  Expected: the yes for the deploy now. When the owner chooses to wait, do not deploy: after the next nightly, repeat
  Steps 2 to 4 with the new numbers.
- [ ] **Step 5: Deploy** (bg), only after the yes, outside 07:30Z to the end of the nightly. First run `guard` on the
  Mac: when it names another last live run than Step 2, repeat Steps 2 to 4, because the numbers of the gate are old.
  Then `$V2 lakehouse deploy mac-mini --commit <MERGE>`. Expected: `mac-mini runs release <V2TREE>` and
  `doctor: every check passes`, or a doctor failure that names only `schedule.task` or `service.web` as stale. Another
  failure goes to the owner.
- [ ] **Step 6: OWNER GATE: `lakehouse schedule install` on the Mac Mini, only when `doctor` names `schedule.task`**
  as stale `(PA:definition-install)`. It installs the definition of the nightly task again. Wait for the owner's yes.
  Expected: the yes for this install.
- [ ] **Step 7: Install the schedule definition**, only after the yes, with no run live, on the Mac after `source
  env.sh; guard`: `installed schedule install`. Expected: `"root": "applied"` or `"current"`, and no step for the
  owner.
- [ ] **Step 8: OWNER GATE: `lakehouse service install` on the Mac Mini, only when `doctor` names `service.web`** as
  stale `(PA:definition-install)`. It installs the definition of the web service again. Wait for the owner's yes.
  Expected: the yes for this install.
- [ ] **Step 9: Install the service definition**, only after the yes, with no run live, on the Mac after `source
  env.sh; guard`: `installed service install`. Expected: `"root": "applied"` or `"current"`, and no step for the
  owner.
- [ ] **Step 10: Read the schedule and `doctor` again**, on the Mac: `source env.sh; guard; installed schedule status;
  doctor`. Expected: the task is current, next run 08:00Z; `doctor exit 0`, no check with `fail`, and `install.code`
  names the new release. No file of `tier/` changes.

### Task VF-19: The first nightly, and the removal of `dep2` (D9 step 7, 5.4, section 6; depends on P12)
**Files:** create `$D/out/nightly.txt`; then remove `$D`. **Interfaces:** Consumes: `$D/out/backlog.json` (VF-18);
`computed --run <run id> --backlog <file>` (CT-9); the proof of VF-9. Produces: the judgement of the nightly.
- [ ] **Step 1: Wait for the end of the first nightly** after the deploy. It starts at 08:00Z. Poll every 2 minutes:
  `$MAC '/bin/launchctl print system/lakehouse-v2-ingestion | grep -E "state =|last exit code"'`. Expected:
  `state = not running` and `last exit code = 0`. Tell the owner after 15 minutes (2026-12-25: about 8).
- [ ] **Step 2: Read the run**, on the Mac after `source env.sh`: `live "$I/current/.venv/bin/python" -B -P -m
  lakehouse.cli status --json`. Expected: `runs[0]` has the trigger `schedule`, the status `ok` and no reason; its id
  starts with the day and `T08`. So dbt-duckdb 1.12.0 built the full lake (5.4).
- [ ] **Step 3: Judge each match that the run computed**, on the Mac after `source env.sh` and `guard`, with the run
  id of Step 2.
  ```bash
  live "$D/branch/v2/.venv/bin/python" -B "$TOOL" computed --run <run id> --backlog "$O/backlog.json" > "$O/nightly.txt"
  echo "exit $?"; grep -c '^computed ' "$O/nightly.txt"; grep 'no reason found' "$O/nightly.txt"
  grep -E '^computed [0-9-]+ [^ ]+ (failed|abandoned):' "$O/nightly.txt"; grep -v '^computed ' "$O/nightly.txt"
  ```
  Expected: `exit 0`, no line with `no reason found`, the line `only by backlog kind 2, 3 or 4: <n>`, and the line
  `each computed match has a reason: yes (0 of <n> have none)`. A match passes when it is new in that run, when that
  run moved a pointer of one of its own records (its match, a team, a player or its competition), when its source data
  or its visibility changed in that run, or when the backlog names it for that card. Each other computed match is a
  finding for the owner, also one whose input a changed listing moved. The code and library parts cannot be its cause
  (VF-9). A `failed` or `abandoned` visit and `no (the run recorded no visit)` also go to the owner.
- [ ] **Step 4: Report to the owner** the number of computed matches for each card and each reason, the run time, and
  each finding. Give the count line `only by backlog kind 2, 3 or 4: <n>`, and list apart each match with the mark
  `(only by backlog kind <2, 3 or 4>)`, so that the owner can judge those. After a failed dbt layer or a finding, the
  owner chooses a diagnosis or the rollback of Step 5. Expected: the owner accepts the nightly; until then `dep2`
  stays, and Step 7 waits.
- [ ] **Step 5: OWNER GATE: the rollback of the live install of the Mac Mini, only when the owner chooses it** after a
  failed dbt layer or a finding: `lakehouse deploy mac-mini --rollback`, from release `V2TREE` (0.4.2) to
  `98947e65d6befadc2d33940a20a70b4c43d1c826` (0.4.1). Say that 5.2 step 7 proved the old lock on a lake of the new
  lock, and that no proof of this cycle ran the rollback command or its floor check (5.4). Wait for the owner's yes.
  Expected: the yes.
- [ ] **Step 6: Roll back** (bg), only after the yes, with no run live and outside 07:30Z to the end of the nightly:
  `$V2 lakehouse deploy mac-mini --rollback`. Expected: `mac-mini runs release
  98947e65d6befadc2d33940a20a70b4c43d1c826` and `doctor: every check passes`. A definition that `doctor` then names as
  stale goes through its gate in VF-18 Steps 6 to 9. The result goes to the owner, who decides how the cycle goes on.
- [ ] **Step 7: List `dep2`, then remove it** (the gate of VT-12), after the owner judged the nightly, after
  FX-5 and FX-8 Step 5 (the proof of spec D13 and the two reads after the deploy of 0.4.3 need the folder), and
  after `guard` on the Mac (`source env.sh` first; `env.sh` goes with the folder).
  ```bash
  $MAC "cd $I && ls -la dep2 dep2/out && du -sh dep2"; $MAC "rm -rf $D && cd $I && ls . tier"
  ```
  Expected: the ledger holds the counts and the run ids before the removal. The last listing still holds `lake`,
  `lake-restricted`, `config-home`, `releases`, `current` and `tier`, no `dep2`, and in `tier` no `dep2-tier`.

### Task VF-20: The first Friday run, and the end of the cycle (D9 step 8, section 1; depends on P2, P5, P11, P12)
**Files:** none. **Interfaces:** Consumes: the expectation rule of VF-14 Step 2. Produces: the end state of the cycle.
- [ ] **Step 1: Wait for the first weekly Dependabot run after the merge** (a Friday; 2027-01-01 when the merge is
  before it). List its jobs with the command of VF-14 Step 1 from that day on. Expected: each has ended.
- [ ] **Step 2: Compute the expectation for that day** with the rule of VF-14 Step 2. sparse-dot-topn 1.3.0 is free
  from 2027-01-01. Expected: a dated list, written before the read of the pull requests.
- [ ] **Step 3: Read the pull requests and each job result**: `gh pr list --author app/dependabot --state open --json
  number,title,createdAt`, and `gh run view <id> --log` for a job that failed. Expected: the pull requests equal the
  expectation. The authlib pull request is open and red by T7, until the check of `v2/docs/ops/deploy.md` is done at
  the next HF deploy. No job fails, the security job of the root included. A difference is a finding for the owner.
- [ ] **Step 4: Read the alerts and the checks of `main` one more time**: the command of VF-15 Step 1, and `gh run
  list --branch main --limit 20 --json workflowName,conclusion,createdAt`. Expected: 0 open alerts, and the newest run
  of each workflow is green. Each other result goes to the owner.
- [ ] **Step 5: Report the end state to the owner**: the pull requests, the alerts, the two proofs of the skip key,
  the Databricks loads that stay unproven, and what waits for the next HF deploy. Expected: each open item is in spec
  section 5.4 or section 7. An item in neither is a question for the owner.

## Phase C: the second commit (spec D13; the owner's decision O8)

Phase C makes `backlog` work at the size of the live lake. It has ONE commit, on the branch
`fix/v2-compare-locks-run-caps` (from `main` at `f649010f`), and a second pull request. The owner approved revision
10 on 2026-12-28 and took the recommendation for P14 and for P15 (spec §6.1). The tasks are written for those
answers. The Global Constraints hold, with that branch in place of the first one. The conventions of the compare tool
hold ("Conventions of the areas"): Script, Test file, `SCRIPT` and the test command `T`.

**The values of Phase C.** `BASE2=f649010f204d1751ad79357e80734c3f6592dc22`, the commit of `main` that the branch
starts from. `B2=fix/v2-compare-locks-run-caps`. On the Mac: `N=$D/d13` is the folder of the new tool file; `$TOOL`
is the tool of `f649010f`, because the tree of `dep2/branch` is the tree of that commit; `W=$D/backlog_live.py` is
the wrapper of O8 (sha256 `60404188c9a832fda63a8e11b732588428f0bbe272a12e9a7ae4cba965e75c07`). Since the deploy of
0.4.2, `env.sh` of `dep2` names the old release for the status reader of `guard`. So each Mac step sets
`LIVE_RELEASE=$I/current` after `source env.sh` (the ledger ruling of VF-18 Step 10).

**The repeat rule of Phase C.** A change of `v2/scripts/compare_locks.py` after FX-5 repeats FX-4 and FX-5. A change
of another file after FX-4 repeats the step of FX-4 that reads it. After each change, stage again (FX-6 Step 2): the
tree gets a new id, and the next review round names it.

**The rule for a moved `main`.** `main` moves only by a merge of the owner. Pull request #703 is open, and it
changes `v2/pyproject.toml` and `v2/uv.lock`, two files of Phase C. Before FX-1 Step 1, before FX-6 Step 2 and before
each gate of FX-7, run `git fetch origin main` and compare `git rev-parse origin/main` with `BASE2`. When they
differ, stop and tell the owner what moved. Each git action below that changes the branch needs the owner's yes.

- No commit of Phase C exists: `git merge --ff-only origin/main`. Git refuses when a new commit changes a file that
  the working copy or the index changed. So, when the tree is staged (after FX-6 Step 2), first run `git reset
  -q`: the index is then the tree of `BASE2`, and the working copy keeps each change. For the two version files,
  then set `version` back to `0.4.2` and run `uvx uv@0.13.7 lock`, until `git diff --quiet $BASE2 --
  v2/pyproject.toml v2/uv.lock` and `git diff --cached --quiet` both pass. For another file, the owner decides.
- The commit exists: `git rebase origin/main`. A conflict stops the task, and the owner decides.
- Then `BASE2` is the new commit of `main`, in each command of Phase C. Do FX-3 Steps 1 to 3 again: the lock must
  differ from the lock of the new `BASE2` in the version of `lakehouse` alone. Then do FX-4 again. Do FX-5 again
  when the new commits change `v2/scripts/compare_locks.py`, a file below `v2/src`, or the version of duckdb,
  pyarrow or pydantic in the lock. A new version of `pyarrow-stubs` alone, as #703 has it, changes none of them.
- Stage again (FX-6 Step 2). The new tree id goes to both reviewers as the next round (FX-6 Steps 3 and 4). After
  a rebase, the changed commit needs its own yes, and so does its push with `--force-with-lease` (VF-12 Steps 8 to
  11, with `B2`).

### Task FX-1: The tests of D13, seen red (D13, "The tests")
**Files:** Modify: `v2/tests/unit/test_compare_locks.py`.
**Interfaces:**
- Consumes: `lake`, `kit`, `_env`, `_run` and `SCRIPT` (CT-1, CT-4). `CatalogReader.session()`
  (`catalog/reader.py:101`). `ResourceCaps` (`config/model.py:147`; its defaults are 4 threads and `3GB`).
  `ConfigStore(storage)`: `load() -> tuple[Settings, int]`, and `save(draft, *, expected_version, operator) -> int`
  (`config/store.py:230`). `load_defaults("laptop")`. `TRACKING_DISCOVERY_SQL` and `spadl_discovery_sql`
  (`compute/input_key.py`). `SpadlStep` and `REGISTERED_COMPUTE_STEPS`. The saved config of the fixture lake has
  the default caps: `lake_with_one_run` calls `save_settings` (`tests/support/computekit.py:159`,
  `tests/support/runkit.py:201`), and `config/defaults.yaml:44` gives 4 threads and `3GB`. By name, the two
  functions of FX-2: `SCRIPT.discovered` and `SCRIPT.run_caps`.
- Produces, in the test file:
  ```python
  Seen = list[tuple[str, int, str]]  # a statement, and the thread count and the memory limit before it
  class _Recorder:  # a session that records before each `execute`; each other attribute is the connection's
      def __init__(self, conn: duckdb.DuckDBPyConnection, seen: Seen) -> None
      def execute(self, sql: str, *args: Any, **kwargs: Any) -> Any
      def __getattr__(self, name: str) -> Any
  def _settings(conn: duckdb.DuckDBPyConnection) -> tuple[int, str]  # `current_setting` of the two settings
  def _limit(text: str) -> str  # what DuckDB gives for a limit: `_settings` of a new connection with that limit
  def _discovery_queries() -> frozenset[str]
  def _recorded(monkeypatch: pytest.MonkeyPatch, *argv: str, env: dict[str, str]) -> tuple[int, str, Seen]
  @pytest.fixture
  def saved_caps(lake: LakeKit) -> Iterator[ResourceCaps]
  ```
  `_discovery_queries()` is `spadl_discovery_sql(step.events_table)` of each `SpadlStep` of the registry, each
  value of `SCRIPT._DISCOVERY`, and `TRACKING_DISCOVERY_SQL`. `_recorded` puts a subclass of `CatalogReader` in
  place of `SCRIPT.CatalogReader`. Its `session()` gives a `_Recorder` of the session of the reader. After the
  block it runs `SELECT 'end of the session'` through the recorder, so the last record holds the settings at the
  end. Then `_recorded` calls `_run`, and it gives the exit code, the text and the records.
  `saved_caps` loads the saved config of the fixture lake with its version, and it saves a copy with
  `ResourceCaps(threads=3, memory_limit="2GB")`. It yields those caps. After the test, also after a failure, it
  saves the first config again (`expected_version` is the first version plus 1). So each other test of the module
  reads the default caps. The fixture lake has the module scope, and no other test of the file reads its config.
- [ ] **Step 1: Write the helpers and the fixture.** Expected: `$V2 ruff check tests/unit/test_compare_locks.py`
  passes.
- [ ] **Step 2: Write the test of the two commands.** The caps of the saved config are not the default caps, so
  a command that takes `ResourceCaps()` in place of the saved caps fails (spec DEP2-SPEC-29).
  ```python
  @pytest.mark.parametrize("command", ["backlog", "state"])
  def test_a_command_runs_each_discovery_query_with_the_caps_of_the_saved_config(
      command: str, lake: LakeKit, saved_caps: ResourceCaps, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
  ) -> None:
      code, text, seen = _recorded(monkeypatch, command, "--out", str(tmp_path / "out.json"), env=_env(lake))
      assert code == 0, text
      queries = _discovery_queries()
      assert TRACKING_DISCOVERY_SQL in {sql for sql, _, _ in seen}  # the test cannot pass on nothing
      expected = (saved_caps.threads, _limit(saved_caps.memory_limit))
      assert {(threads, limit) for sql, threads, limit in seen if sql in queries} == {expected}
      others = {threads for sql, threads, _ in seen if sql not in queries and not sql.startswith("SET ")}
      assert others == {1}  # each content read, and each other read
      assert seen[-1] == ("SELECT 'end of the session'", 1, _limit("3GB"))
  ```
- [ ] **Step 3: Write the test of one read.** The caps have a limit above the limit of the tool, so the return to
  the caps of the tool lowers the limit.
  ```python
  def test_one_discovery_read_has_the_given_caps_and_leaves_the_caps_of_the_tool() -> None:
      conn = duckdb.connect(config={"threads": 1, "memory_limit": "3GB"})
      seen: Seen = []
      caps = ResourceCaps(threads=3, memory_limit="4GB")
      assert SCRIPT.discovered(_Recorder(conn, seen), "SELECT 42", caps) == [(42,)]
      assert [(threads, limit) for sql, threads, limit in seen if sql == "SELECT 42"] == [(3, _limit("4GB"))]
      assert _settings(conn) == (1, _limit("3GB"))
      with pytest.raises(duckdb.Error):
          SCRIPT.discovered(conn, "SELECT * FROM no_such_table", caps)
      assert _settings(conn) == (1, _limit("3GB"))  # also after a query that fails
      conn.execute("SET threads = 2")
      assert SCRIPT.discovered(conn, "SELECT 42", None) == [(42,)]
      assert _settings(conn)[0] == 2  # `None` leaves a session that is not the tool's as it is
  ```
- [ ] **Step 4: Write the test of the caps of a run.**
  ```python
  def test_the_caps_of_a_run_are_those_of_the_saved_config(kit: LakeKit) -> None:
      assert SCRIPT.run_caps(kit.storage) == ResourceCaps()  # no saved config: the default caps
      caps = ResourceCaps(threads=3, memory_limit="2GB")
      draft = load_defaults("laptop").model_copy(update={"caps": caps})
      ConfigStore(kit.storage).save(draft, expected_version=0, operator="test")
      assert SCRIPT.run_caps(kit.storage) == caps
  ```
- [ ] **Step 5: Run the four, and see each fail** (bg): `$T -k "saved_config or one_discovery_read"`. Expected:
  `4 failed`. Each of the two command tests fails at the assertion of the discovery queries, with the text
  `{(1, '2.7 GiB')} == {(3, '1.8 GiB')}`: one thread on the left. The test of one read fails with an
  `AttributeError` that names `discovered`, and the test of the caps of a run with one that names `run_caps`. With
  another failure text, stop and correct the test before FX-2. The ledger gets the four texts. A trial in a scratch
  copy of `f649010f` on 2026-12-28 gave these four texts, and after the two command tests the fixture lake had the
  default caps again.

### Task FX-2: The fix in the tool (D13, "The rule" and "The fix")
**Files:** Modify: `v2/scripts/compare_locks.py`.
**Interfaces:**
- Consumes: `_CAPS` (line 288). `opened_lake`, which gives `conn`, `storage` and `version`. `ConfigStore`
  (`lakehouse.config.store`): `load() -> tuple[Settings, int]`, and `FileNotFoundError` before the first save.
  `Settings.caps`. Each of them exists at `170d0e61`, as D11 requires (`git show 170d0e61:v2/src/lakehouse/config/
  store.py`, line 183; `.../config/model.py`, lines 147 and 216).
- Produces:
  ```python
  def run_caps(storage: Storage) -> ResourceCaps
  def discovered(conn: duckdb.DuckDBPyConnection, sql: str, caps: ResourceCaps | None) -> list[tuple[Any, ...]]
  def read_backlog(conn: duckdb.DuckDBPyConnection, *, discovery: ResourceCaps | None = None) -> Backlog
  def state_sections(
      conn: duckdb.DuckDBPyConnection, *, discovery: ResourceCaps | None = None
  ) -> dict[str, dict[str, Any]]
  ```
- [ ] **Step 1: Implement `run_caps`.** The caps of the saved config. On `FileNotFoundError`: `ResourceCaps()`. It
  catches no other error.
- [ ] **Step 2: Implement `discovered`.** With `caps=None`: `conn.execute(sql).fetchall()`. Else: `SET threads` and
  `SET memory_limit` to the values of `caps`, the read, and in a `finally` block the two values of `_CAPS`. The
  model checks both values (`config/model.py:148-157`), so a `SET` text holds no free text. An error of DuckDB
  stays the error of the command, also when DuckDB refuses the return to the limit of the tool. The docstring
  states the rule of D13 and its reason.
- [ ] **Step 3: Send each discovery query through `discovered`.** The places are lines 638 and 645 (`_read_hashes`)
  and the function `matches` of `_visitable` (line 1046). `_read_hashes` and `_visitable` get the caps from
  `state_sections` and `read_backlog`. `_state` and `_backlog` give `run_caps(storage)`; `_backlog` calls it after
  `refuse_waiting_failures`. Expected: `grep -n "DISCOVERY\|discovery_sql" scripts/compare_locks.py` shows no
  `conn.execute(` with a discovery query outside `discovered`.
- [ ] **Step 4: Add the exception to the comment of `_CAPS`:** "A discovery query of a compute step is the one
  exception: `discovered` gives it the caps of a run (spec D13)."
- [ ] **Step 5: Run the four tests** (bg), with the command of FX-1 Step 5. Expected: `4 passed`.
- [ ] **Step 6: Run the test file** (bg): `$T`. Expected: `107 passed, 1 skipped`. The file has `103 passed, 1
  skipped` on `f649010f` (the ledger entry "Task CT-8: complete"), and FX-1 adds four tests.

### Task FX-3: The version, the lock and the documents (D13, "The version" and "The documents"; D10)
**Files:** Modify: `v2/pyproject.toml`, `v2/uv.lock` (by `uvx uv@0.13.7 lock` only), `v2/docs/ops/deploy.md`,
`TODO.md`, the spec and this plan. **Interfaces:** Consumes: FX-2; the owner's approval of revision 10 with the
answers to P14 and P15, word for word, from the ledger. Produces: the tree that FX-4 checks.
- [ ] **Step 1: Raise the version** from `0.4.2` to `0.4.3` in `v2/pyproject.toml`. Expected: `git diff --numstat
  -- v2/pyproject.toml` prints `1 1`.
- [ ] **Step 2: Relock** (bg), from `v2/`: `$PFX uvx uv@0.13.7 lock`. Expected: exit 0. `git diff --numstat $BASE2
  -- uv.lock` prints `1 1`, and the changed line is `version = "0.4.3"` of the package `lakehouse`. Another changed
  line: stop, because the lock must differ in that version alone (spec §5.6).
- [ ] **Step 3: Sync** (bg): `$PFX uv sync --frozen`, then `$V2 python -c "from importlib.metadata import version;
  print(version('lakehouse'))"`. Expected: `0.4.3`.
- [ ] **Step 4: Add the rule to the runbook**, at the end of the paragraph "**The call.**" of
  `v2/docs/ops/deploy.md`: "A discovery query of a compute step runs with the thread count and the memory limit of
  the saved config of the lake, as in a run. Each other read has one thread." Expected: `git diff --numstat --
  v2/docs/ops/deploy.md` shows that paragraph only, and no line is longer than 120 characters.
- [ ] **Step 5: Replace the "Last updated" line of `TODO.md`** with one line that is true at this step. It keeps the
  points of DC-10 Step 2 with these changes. The day is the day of this step. The lead names `v2 0.4.3` and both
  branches. The point "The tool" adds: "its `backlog` reads a discovery query with the caps of a run, so it works
  at the size of the live lake (spec D13)". The point "Next" drops each action that is done by then (the ledger
  says which) and names the second commit with its gates. Expected: `grep -c "^\*\*Last updated\*\*:" TODO.md`
  prints `1`; `git diff --numstat -- TODO.md` prints `1 1`; each statement of the line is true (compare it with
  the ledger and with `version` in `v2/pyproject.toml`).
- [ ] **Step 6: Record the owner's approval and answers in the two documents**, so that the commit puts no open
  decision into `main`. In the spec: the status paragraph, a header block with the question and the owner's answer
  to P14 and P15 word for word, the first paragraph of §6.1, and the items P14 and P15. In this plan: the
  paragraph "Revision", and the first paragraph of Phase C. Then put the new sha256 of the spec into the line
  "Spec" of this plan. The record of revision 14 in spec §9 stays as it is: it says what §6.1 said then.
  Expected: `grep -n "P14 and P15 are open" <the spec>` prints one line, that record of §9; the sha256 in the line
  "Spec" is the output of `sha256sum` for the spec; `grep -c '^\*\*Revision [0-9]*\.\*\* The owner approved' <this
  plan>` prints `1`.
- [ ] **Step 7: Run the prose check** of the Conventions on the added lines of each changed document. Expected: no
  em dash, and no line longer than 120 characters outside a table.

### Task FX-4: The checks of the tree on the AI-PC (spec §5.6; depends on P14)
**Files:** none change. **Interfaces:** Consumes: FX-1 to FX-3. Produces: a checked working copy.
- [ ] **Step 1: The scope check.** `git status --short; git diff --name-only $BASE2`. Expected: exactly these eight
  files: the spec, this plan, `TODO.md`, `v2/pyproject.toml`, `v2/uv.lock`, `v2/docs/ops/deploy.md`,
  `v2/scripts/compare_locks.py` and `v2/tests/unit/test_compare_locks.py`. No name is below `v2/src`, `v2/dbt`
  or `v2/deploy`. Another name: stop, and tell the owner (spec §5.6).
- [ ] **Step 2: Run the hooks on each changed file** (bg), with the command of VF-1 Step 1 and `$BASE2` in place of
  `170d0e61`. Expected: as in VF-1 Step 1, with a count of 8.
- [ ] **Step 3: Run the static checks of v2** (bg), with the two commands of VF-1 Step 3. Expected: as in VF-1 Step
  3.
- [ ] **Step 4: Run the unit tests that read what changed** (bg), after pyright has ended, from `v2/`:
  ```bash
  F=$( { grep -l 'uv\.lock\|pyproject\.toml\|deploy\.md' tests/unit/*.py; printf '%s\n' \
    tests/unit/test_{compare_locks,dependency_caps,held_versions,job_image_collects,suite_secret_seal}.py; } | sort -u)
  echo "$F" | wc -l; $V2 pytest $F -q
  ```
  Expected: 22 files on 2026-12-28, and each test passes. The list holds the test file of the tool, the guards
  of the lock and of the pins, the seal test, and each unit test file that names `uv.lock`, `pyproject.toml` or
  `deploy.md`. It also holds the guard of the job image (D12): the commit changes a test file and the script that
  it loads, and the image holds both (spec DEP2-SPEC-31). A file that only names one of the three files in a
  fixture runs too; that costs time and proves no less.
- [ ] **Step 5: Confirm that the root has no check to run.** The three changed root files are documents:
  `TODO.md`, the spec and this plan. From the root:
  ```bash
  grep -rl --include="*.py" --include="*.yml" "TODO\.md\|2026-12-25-dependabot-resolution" \
    src/tests .github/workflows
  ```
  Expected: three test files, and none of them reads one of the three documents. Each holds the name in a
  literal or in a comment (`test_ai_governance_md.py:175`, `test_audit_resolutions.py:490`,
  `test_pip_audit_ignores.py:129`). So the hooks of Step 2 and the prose check of FX-3 Step 7 are the checks of
  these files. No workflow of the root starts for the eight files: the path lists of `python-ci.yml`,
  `dbt-ci.yml`, `data-quality-ci.yml`, `semgrep.yml` and `terraform-apply.yml` name none of them. The pull
  request runs v2 CI alone.

### Task FX-5: The proof at the size of the live lake (D13; the Mac gate of spec §6)
**Files:** create in scratch `$S/mac/d13_visitable.py`; create on the Mac `$N/compare_locks.py` and
`$N/d13_visitable.py`, and in `$O`: `d13-new.json`, `d13-wrapper.json` and `d13-visitable.txt`.
**Interfaces:** Consumes: the tool file of FX-2 in its final form; `env.sh` (`guard`, `live`); `$TOOL`; `W`.
Produces: the proof that the fixed tool reads the backlog of the live lake, and that its discovery result is the
set of the matches with a visit. The file `$O/backlog.json` of VF-18 does not change: VF-19 needs it.
- [ ] **Step 1: Write the reader `d13_visitable.py`** in scratch. It is no file of the repository. Its one argument
  is the path of a tool file, which it loads as a module. It opens the lake as the tool does (`opened_lake`), and
  it takes `run_caps(storage)`. It asks `_visitable(conn, discovery=<those caps>)` for the matches that each step
  would visit now, and it reads the pairs with a visit with `_NEWEST_VISITS_SQL`. It prints:
  - `published version <n>; caps threads=<t>, memory_limit=<text>`;
  - for each card, sorted: `<card>: would visit <a>, with a visit <b>, would visit and no visit <c>, a visit and
    would not visit <d>`;
  - `tracking matches: <n>`, then `sum: would visit <A>, with a visit <B>`.

  It ends with exit 1 when a `<c>` or a `<d>` is not 0, and with exit 0 otherwise. Expected: `$ROOT ruff check` of
  the file passes.
- [ ] **Step 2: Check the time and the state** (the check before a Mac write of the Conventions): not between
  07:30Z and the end of the nightly; `guard` on the Mac. Expected: `guard` names a last live run with an end.
- [ ] **Step 3: Send the tool file and the reader**: `scp` to `$N/`, then `shasum -a 256` on the Mac and
  `sha256sum` on the AI-PC. Expected: equal for each file. The ledger gets both values.
- [ ] **Step 4: See the tool of `f649010f` fail**, on the Mac after `source env.sh; guard`:
  `live "$D/branch/v2/.venv/bin/python" -B "$TOOL" backlog --out "$O/d13-old.json"; echo "exit $?"`. Expected:
  `exit 1`, the text `Out of Memory Error`, and no file `d13-old.json`. When the old tool passes, stop: the fault
  is not shown on this version of the lake, and the owner hears it.
- [ ] **Step 5: Run the new tool, the wrapper and the reader**, in one block on the Mac, so that each reads one
  published version:
  ```bash
  P="$D/branch/v2/.venv/bin/python"
  live "$P" -B "$N/compare_locks.py" backlog --out "$O/d13-new.json"; echo "exit $?"
  live "$P" -B "$W" backlog --out "$O/d13-wrapper.json"; echo "exit $?"
  "$P" -B "$N/compare_locks.py" diff "$O/d13-new.json" "$O/d13-wrapper.json"; echo "exit $?"
  live "$P" -B "$N/d13_visitable.py" "$N/compare_locks.py" > "$O/d13-visitable.txt"; echo "exit $?"
  ```
  Expected: four times `exit 0`. Each of the first two prints the six lines of VF-18 Step 3, with equal numbers.
  The `diff` reports no difference. The reader and both files name one published version; with two versions (a
  run published between the reads), repeat the step. In `d13-visitable.txt`: each `<c>` and each `<d>` is 0, the
  tracking matches are 169 or more, and both sums are the number of `all pairs` of the six lines. The caps line
  names the caps of the saved config of the live lake (4 threads, `3GB`).
  What each part shows (spec D13): the first three commands show that the read ends at the live size, and that the
  fix and the wrapper give one record. That record is empty while the backlog has no pair, and the number of all
  pairs counts the pairs with a visit too. So the counts of the reader are the part that depends on the discovery
  result. A count that is not as expected stops the task.
- [ ] **Step 6: Record the result** in the ledger: the six lines, the lines of the reader, the published version,
  the run time of each read, and the sha256 of each file. The files stay in `dep2` until FX-8.

### Task FX-6: The staged tree and the reviews of the implementation (the owner's review rule; spec §5.6)
**Files:** the reviewers create `2026-12-25-dependabot-resolution-impl-d13-A.md` and `...-impl-d13-B.md` in
`D:\Development\_reviews\`, and `...-impl-d13-r<N>-A.md` and `-B.md` for a later round. **Interfaces:** Consumes:
FX-4 and FX-5. Produces: `TREE2`, with two approvals of that id.
- [ ] **Step 1: Run the skill `mad-scientist-skills:final-review`** inline on the diff from `BASE2`, with the spec
  (D13) and this phase as the bar. The C4 diagram does not change: the fix adds no element. Expected: each finding
  inside the scope is fixed, test first, with the repeat rule of Phase C.
- [ ] **Step 2: Stage the tree and record its id**, after the check of the rule for a moved `main`: `git add -A;
  git status --short`, the hook command of VF-3 Step 3 with `$BASE2`, then `TREE2=$(git write-tree)` and
  `git show :v2/scripts/compare_locks.py | sha256sum`. Staging is not a commit. Expected: the eight files of FX-4
  Step 1 and no other; each hook passes; the sha256 of the staged tool is the value of FX-5 Step 3. The ledger
  gets `TREE2`.
- [ ] **Step 3: Send `/review-impl` to both reviewers** with SendMessage, as VF-10 Step 1. The request names
  `TREE2`, `BASE2`, the spec (D13, §5.6) and this phase, the ledger lines of FX-1 to FX-5, and the report names
  above.
- [ ] **Step 4: Wait for both reports**, then fix or answer each finding. A disagreement of A and B goes to the
  owner. After a fix: the repeat rule of Phase C, then Step 2 again, and the next round names the new `TREE2`.
  Expected at the end: both reviewers approved one id, and `git write-tree` prints that id.

### Task FX-7: The second commit, its pull request and its squash merge (spec §6, the gate bullet of D13)
**Files:** create `$S/commit-message-d13.txt` and `$S/pr-body-d13.md`. **Interfaces:** Consumes: `TREE2`. Produces:
`PR2`, `MERGE2`. Before each gate: the check of the rule for a moved `main`.
- [ ] **Step 1: OWNER GATE: the one commit of Phase C**, on the local branch `B2`. `git write-tree` prints
  `TREE2`. Show the file list, the diff stat and the message. The first line: `fix(v2): the proof tool reads a
  discovery query with the caps of a run, v2 0.4.3 (spec D13)`. Wait for the owner's yes. Then `git commit -F
  "$S/commit-message-d13.txt"`. Expected: `HEAD^{tree}` is `TREE2`, and `git rev-list --count $BASE2..HEAD`
  prints `1`.
- [ ] **Step 2: OWNER GATE: push `B2`** to `origin`. Wait for the yes. Then `git push -u origin $B2`. Expected:
  `git rev-parse HEAD` equals `git rev-parse origin/$B2`.
- [ ] **Step 3: OWNER GATE: open the pull request** to `main`, with the title and the body shown. Wait for the yes.
  Then `gh pr create --base main --head $B2 --title "<the first line>" --body-file "$S/pr-body-d13.md"`.
- [ ] **Step 4: Watch the checks** (bg): `gh pr checks <PR2>`. Expected: `v2 checks` on ubuntu-latest,
  windows-latest and macos-latest pass, and `close-fork-pr` is skipped. No other check starts: the eight files
  match no path of another workflow (FX-4 Step 5). A red check: VF-12 Steps 7 to 11 apply, with `B2`, and each
  amend and each forced push on its own yes.
- [ ] **Step 5: OWNER GATE: the squash merge with admin rights** of `<PR2>` into `main`. Name what the merge
  starts: one run of v2 CI on `main`, and no other workflow. So there is no Python CI run, no wheel upload, no
  deploy to Databricks, no Terraform Apply and no Lakebase Maintenance. The policy file does not change. Dependabot
  can rebase or open again its pull request #703, because `v2/pyproject.toml` and `v2/uv.lock` change; that is a
  Dependabot job and no merge. Wait for the yes. Then `gh pr merge <PR2> --squash --admin --match-head-commit
  "$(git rev-parse HEAD)"`. Expected: `MERGED`, and `MERGE2^{tree}` is `TREE2`.

### Task FX-8: After the second merge (spec §6; depends on P15)
**Files:** none in the repository. **Interfaces:** Consumes: `MERGE2`; the owner's judgement of the first nightly
of 0.4.2 (VF-19 Step 4). Produces: the end state of Phase C. No step of this task runs `backlog`: no library
moves, so the backlog rule of D9 step 7 does not apply (P15).
- [ ] **Step 1: Wait for the runs of `MERGE2` on `main`** (bg): `gh run list --commit <MERGE2> --json
  databaseId,workflowName,event,status,conclusion`. Expected: the `push` run of v2 CI ends `success`. Python CI,
  Terraform Apply and Lakebase Maintenance have no run for this commit. A run of another workflow: read what it
  did, and tell the owner when it changed a live system.
- [ ] **Step 2: OWNER GATE: the deploy of `MERGE2` (0.4.3) to the Mac Mini** with `lakehouse deploy mac-mini`
  (P15). Ask only after the owner has judged the first nightly of 0.4.2 and keeps 0.4.2 (VF-19 Step 4, and no
  rollback of VF-19 Step 5). Until then `--rollback` goes to 0.4.1, the release before the new libraries. Name:
  the version (0.4.2 to 0.4.3); that no library and no file below `v2/src` changes; the state of the newest run;
  and that `--rollback` then goes to 0.4.2 and no longer to 0.4.1. Wait for the yes.
- [ ] **Step 3: Deploy** (bg), only after the yes, outside 07:30Z to the end of the nightly, after `guard` on the
  Mac: `$V2 lakehouse deploy mac-mini --commit <MERGE2>`, from a working copy whose `git rev-parse HEAD:v2` is
  `git rev-parse <MERGE2>:v2`. Expected: `mac-mini runs release <the v2 tree of MERGE2>` and `doctor: every check
  passes`. This release changes no task and no service definition. So each doctor failure goes to the owner, also
  one that names `schedule.task` or `service.web`.
- [ ] **Step 4: Read the schedule and `doctor` again**, on the Mac: `source env.sh; guard; installed schedule
  status; doctor`. Expected: the task is current, next run 08:00Z; `doctor exit 0`, no check with `fail`, and
  `install.code` names the new release.
- [ ] **Step 5: Read the next nightly** with `lakehouse status`, as VF-19 Steps 1 and 2. Expected: `schedule`,
  `ok`, and no reason.
- [ ] **Step 6: List `dep2`, then remove it**, on the owner's yes: VF-19 Step 7. It waits for FX-5, for the
  judgement of the first nightly (VF-19 Step 4), and for Step 5 of this task, because `guard`, `doctor` and `live`
  are functions of `dep2/env.sh`. With the other answer to P15 there is no deploy, and it waits for the first two.
