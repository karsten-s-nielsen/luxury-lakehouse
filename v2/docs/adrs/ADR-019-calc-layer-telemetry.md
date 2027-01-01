# ADR-019: Calc-layer telemetry — the card as the unit, three lake tables, and the Workflows page contract

## Status

Accepted (2026-11-25). Spec `docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md` and plan
`docs/plans/2026-11-25-v2-sk-upgrade-calc-telemetry-plan.md`, both A/B-reviewed and owner-approved. Uncommitted,
pending the owner's commit approval.
Amended 2026-12-30 (see the amendment at the end): four ops tables record a compute delegation, a served visit
has the item counts of its units, and the pages mark a job-computed match and name the job spend.

## Context

- The calc layer (the five SPADL steps, pitch_control, shape_graphs, line_breaking) reported its work in log lines
  only. The calibration of 2026-11-24 read the seconds for a match, the publish counts and the backend out of job
  logs with scripts.
- v1 had an AI/ML Workflows page: totals for each workflow, collected after the fact from the platform. The owner
  wants that page design in v2, fed from v2's own runs: "we now have complete control".
- The OpenTelemetry seam exists (ADR-009), and a run writes a per-run object (ADR-012). The page needs many runs at
  once: the last run of each card, a cost over 30 days, a freshness age. Reading 30 per-run objects over the network
  does not fit the page budget (3 s for the first load, 500 ms for a repeat).
- The code digest of a compute step is a part of each match's skip key (ADR-017). Telemetry code inside a digested
  module would compute every match again each time a name or a log field changes.
- Owner additions (2026-11-24): use what OpenTelemetry gives over v1 (a timeline, distributions, trace to log
  lines, "what changed", failures by error type, a limit check); name the place of a run in generic terms
  (platform, instance type); record the processor.

## Decision

1. **Three signals, each for one purpose.** A span is a unit of work with a start, a duration and a state: one step
   run, one match visit, one dbt model build. A span event is a fact inside a unit of work: the result of one card
   for one match, a count of items with a reason, the totals of one card for one step run. One counter holds the
   same item counts for a later Collector. ADR-009 (amendment of the same date) lists every name.
2. **The workflow card is the unit of every stored fact.** A card (`cards/slice.py`) is one node of the calc graph.
   A step group visits a match once for two cards, so one span cannot carry two results; two events can. An event
   also keeps the match of its span, so the page can show in which match a card rejected items.
3. **Only infrastructure modules call the seam.** The driver (`compute/base.py`) gives each step a visit recorder
   (`compute/recorder.py`). A digested module calls two recorder methods only: `phase` (a timing context) and
   `count` (an item count). The driver reads the times and the counts back and makes the events, the counter
   additions and the log lines. A guard test reads the digested module lists and fails when one of them imports
   `lakehouse.telemetry`. With telemetry off, the recorder still times and counts for the log lines.
4. **The time of a visit has four parts:** `check_ms` (the skip-key check), `build_ms` (the input build),
   `score_ms` (the scorer) and `write_ms` (the bronze write). Their sum is the card's process time for the match. A
   build that the cards of a step group share is split equally between the cards that used it, so the process times
   of the cards of one visit do not overlap.
5. **An item count has one of four kinds:** `input` (what the card read), `excluded` (input that the method leaves
   out by design), `rejected` (input that the card could not use) and `warning` (a library warning, by its class
   name; never its message). Each card declares its closed list of reasons. A share is over the card's input.
6. **The store is three append-only tables in the catalog:** `ops_card_matches`, `ops_card_counts` and
   `ops_card_runs`. The span exporter gives each finished card span to a buffer (`card_rows.py`), and the run drains
   the buffer before each catalog publish and after the last build (ADR-012, amendment of the same date). A row
   holds keys, a visibility, counts, names and times, and no data value. The three card span kinds go to these
   tables only: the per-run steps object does not hold them, so its schema and the run's one spend figure do not
   change.
7. **The read model is two gold views with enforced contracts.** `fct_workflow_matches` is the match rows with the
   process time. `fct_workflow_runs` has one row for a run and a card: the matches by outcome, the sums of the four
   time parts, the time of the first written match with the median and the 90th percentile, the item sums, the run
   context, the cost and the flags of what changed since the card's previous finished run. Its `state` is `ok`,
   `partial` (deferred matches), `failed` (a failed match or a failed build) or `open` (match rows and no run row).
   The views need no build after the compute.
8. **The lease says whether an `open` card run is running or interrupted.** The view cannot tell the step of a live
   run from the last step of a killed job. The services read the run's lease: `running` while the run holds a live
   lease, `interrupted` after it. The run history uses the same rule, so the Runs page no longer shows a killed run
   as running for ever. Only a missing lease object (`FileNotFoundError`, the storage contract) reads as "no lease
   names the run". Another error of a read is not a run state: on the Space a timeout or an HTTP error is an
   `OSError` too, so it propagates, and the page says that it could not load.
9. **The card cost is a share of the run's estimate, for a compute card only.** It is the dated hourly rate times
   the card's process time in the run: 0 on the `local` platform, and null with a stated reason for an unknown
   instance type or an unfinished step. A view, the mart and a source are not priced. The run's own spend stays one
   figure on the Monitoring page.
10. **Each compute card declares limits, and the run checks them at its end** (`cards/model.py` `CardLimits`,
    `runs/limits.py`): the rejected share by reason, the median check time of a current match, the median process
    time of a written match, and a freshness age for the page. A breach is one `ops_errors` warning of kind
    `quality_limit`, and it never fails the run. A timing limit is a factor over a baseline: the median over the
    card's comparable earlier runs (the same platform, instance type, backend, library versions and code digest;
    on `local` also the same processor). The baseline takes at most the last 7 comparable runs, needs at least 3,
    and counts a run only with 5 matches of that kind or more. With no baseline or no value, the run makes no check
    and the page says so. The note of a measure with no value gives its reason (no input item, or fewer than 5
    matches of the kind): the page can show the median of a few matches beside the note. Each limit value comes
    from a measurement that the card names. The check asks at most four queries, whatever the number of cards: one
    for each card table, for all cards of the run together.
11. **The page reads one typed service and holds no query.** `WorkflowService` (`services/workflows.py`) gives one
    record for each card, the stats of the stats bar, the detail of one card and the timeline of the last run.
    A page refresh is one catalog session. The contract of the service:
    - a sum or a count is computed in SQL over the whole window (30 days, on the start time of a run, inclusive at
      its edge, in UTC), never over a capped list;
    - a list has a cap (30 runs of a card, 500 visits of a run), and a list that the cap cut says so;
    - a card that dbt builds shows the newest run of the lake; when that run left no timing for it, the record says
      "no telemetry for this run", and no older run is shown in its place;
    - an event-source card reads the run history of its provider's modules;
    - the freshness of a card is the age of its newest run with no failure, also when a later run failed. An
      event-source card reads that run from the runs of its provider's modules. `never run` means that no run of
      the card has ended with no failure yet; for such a card that has a run, the page says "never run without a
      failure", because its state cell shows the failed run;
    - a match is named by its label from the match dimension, and no key leaves the service as display text;
    - the timeline has each step that the per-run object of the last run holds, and the run itself is its axis, not
      a step. The service knows a step by its own name. A row of the per-run object has no parent name when the
      parent ended after it, and the run ends after each of its steps, so no row of a real run names the run as its
      parent (seen on the Mac on 2026-11-26: a filter on the parent name gave a timeline with no step);
    - the limit verdict of a finished card run cannot change, so the service keeps it for the card and the run;
    - the catalog read of a page refresh is one catalog session on the attachment of the one kept reader of the
      process (the amendment below, O15), and the service keeps no result of a read. The first form of this
      decision kept the read of a version in the service, because each read then attached the version again:
      measured on Windows on 2026-11-26 (30 runs, 500 matches, 8 compute cards), a new catalog session and its
      queries took 0.6 to 0.9 s for a repeat render, against the budget of 0.5 s, and the limit checks of a first
      render took 1.1 s with five queries for a card. The lease of an open run, the steps object of the timeline's
      run and the saved settings can change with no new version, so they are read at every call.
12. **The page shows a value so that a reader needs no other source** (`ui/pages/_workflows_data.py`): each column
    and each stat has a help text with its unit and its good direction; a missing value says why ("not run",
    "planned", "not priced", "running", "interrupted", "no telemetry for this run"); no cell is empty and no zero
    stands alone. A text from the lake is made inert before it goes into a Markdown value. The graph, the timeline,
    the distribution and the trend are static SVG with no script (ADR-016). Four rules hold for what the page draws
    itself (each came from a look at the page in a browser on 2026-11-26, and each has a test):
    - a word or a line on the dark paper of the app has a light colour of `ui/palette.py` (a contrast ratio of 4.5
      or more for a word and 3 or more for a line); a word inside a card of the graph is dark on the light fill;
    - a content frame is as high as its content plus what the frame takes itself, 20 px
      (`template.CONTENT_FRAME_CHROME`); if not, the frame cuts the last line of the content;
    - the timeline has one row for each step and for each card, and a bar for each time the step ran. A real run
      has a step row for each listing and for each match, so a row for each bar does not hold. Bars of one row and
      one state that touch are drawn as one; the row gives the sum of the times, the number of times, and each state
      that is not `ok` in words. The size of the chart does not grow with the matches;
    - an edge of the graph is a straight line, or a path round the cards between its ends when the straight line
      would pass behind one of them. A line behind a card reads as an edge to that card.
13. **The page stays operator-only.** The detail view names matches, and a match can be private.
14. **The release version is a part of the run context.** A run records the version of the installed `lakehouse`
    package as the resource attribute `service.version`, and each `ops_card_runs` row keeps it. The view compares
    it with the version of the card's previous finished run (`changed_service_version`), beside the card's code
    digest (`changed_code_digest`). The digest covers only the code that shapes the card's values. A change of the
    code is told only between two digests: a run row with no digest (a step that failed before its digest was
    made) tells none, and the next run compares with the last run that has one. The version is
    the only sign of a change in other code: the driver, the run engine, a dbt model. So each cycle commit raises
    `version` in `v2/pyproject.toml` (a rule of `v2/AGENTS.md`). No test can check a later commit, so the rule is a
    review item.

## Consequences

- The calibration, the regression watch and the page read the lake. No script reads a job log for them.
- A run's telemetry never fails the run and is never silent: a failed drain, a failed write, or a card span that
  gave no card row is one `telemetry_failed` warning (ADR-012).
- A change to telemetry code in an infrastructure module computes no match again. A change to the recorder calls
  inside a digested module does, once.
- `ops_card_matches` grows by about one row for each card of each visited match of each run: about M + 3T rows a
  night for M matches of which T have tracking. No row is pruned in this cycle.
- A registered name is a public interface (ADR-009). The card tables, the two views and the service records depend
  on the names of this cycle.
- An older release ignores the three tables and the two views, and reads the per-run objects as before: its web
  app renders its pages on a lake that this release wrote. Its run code does not: the library upgrade of this cycle
  adds the column `cross_native` to `spadl_actions`, and the table writer refuses a write without a column of the
  table. So a rollback of this release restores the catalog version from before the upgrade (`lakehouse restore`),
  and a redeploy alone is not a rollback (`docs/ops/deploy.md`, "Rollback of this release"; rehearsed on the Mac on
  2026-11-26).
- Not in this cycle: a Collector and its metric reader, alerts, a public view of the page, and the per-item write
  pattern of the ingest match loop (owner, 2026-11-25: "Backfill cycle").

## Amendment (2026-11-28, telemetry spec §20, Amendment 1)

- **"Comparable" and "what changed" are two rules on purpose (O5).** "What changed" (the view `fct_workflow_runs`)
  compares the platform, the instance type, the processor, the service version, the library versions, the backend
  and the code digest of a run with the card's previous finished run; a run with no code digest is not a change of
  the code (the view takes the last digest that is not null). "Comparable" (the limit check of Decision 10) asks for
  the same platform, instance type, backend, library versions and code digest, and on a platform with no instance
  type also the same processor. They differ in two points. (1) The service version is in the first rule and not in
  the second: a release that changes no digested module does not change a timing. (2) A run with no code digest is
  comparable only with runs with no code digest: a baseline needs code that is known to be equal, and a flag needs
  proof of a change. `test_a_change_of_the_service_version_is_a_change_and_the_run_is_still_comparable` and
  `test_a_run_with_no_code_digest_is_comparable_only_with_runs_with_no_digest` (`tests/unit/test_run_limits.py`)
  pin each difference.
- **The visibility of a visit is a copy (O16).** `ops_card_matches.visibility` is the visibility of the match at the
  time of the visit. No code updates it when the match changes its visibility (S1 changes `ops_matches`). A reader
  that decides who may see a row takes the visibility from `ops_matches`, never from the copy. The column texts of
  the table and of `fct_workflow_matches` say so, and `test_no_reader_decides_access_from_the_visibility_copy`
  (`tests/unit/test_one_definition.py`) holds that no query of the package reads the copy. Nothing is exposed
  today: the page is operator-only.
- **The read of the page service (O15).** Decision 11 is amended: a page refresh is one catalog session on the one
  catalog reader of the process (`services/catalog.py` `CatalogReads`), which keeps one attachment for each
  version. The entry point builds that reader and the composition root gives it to every page service; before this
  amendment each read built a reader, attached and closed it. The kept read of the Workflows service (`_Kept`, the
  window check and the version check of its read) is removed in the tree that the measurement of spec O15 checks:
  each page read is one catalog session on the kept attachment, and the service keeps no result of a read. The
  kept verdict of a finished card run stays (Decision 11). The result of that measurement (plan Task 40,
  2026-11-30): the removal stays, because its three conditions hold on the tree with no kept read. (1) The latency
  test passed five times of five on the Mac (the code of the tree `d8a54036`). (2) The measure of one year on the
  Mac (365 runs, 132 860 visit rows): the page took 0.232 s for its first render and 0.086 to 0.095 s for each warm
  render, and the detail 0.111 s and 0.101 to 0.108 s. (3) Job 2 in HF (the tree `9a847834`, the production lake
  with no run live): each warm render of the page took 0.15 to 0.19 s, and of the detail 0.15 to 0.18 s. A render
  while a run is live (reviewer B, SKTI-AM1I-r4-B01) checks the limits of each card whose last run is open at each
  read; the kept read did that once for a version. On the Mac, with the last run of every card open (an upper
  bound), a warm render of the page took 0.084 to 0.092 s and of the detail 0.099 to 0.106 s, the same as with no
  run live; on Windows the reviewer saw about 40 % more. In HF that case is not measured: a job of the measurement
  runs when no run is live. ADR-001 has every number.

## Alternatives rejected

- **Only the per-run object.** The page would read 30 objects over the network for one refresh.
- **The counts as span attributes.** A visit of a step group has two cards, and one span has one set of attributes.
- **The counter as the store.** A counter has no match and no run, so it cannot give a visit's rows.
- **Seam calls inside the scorers.** Each change of a name would change the skip key of every match.
- **A timer thread for the log object.** The lease heartbeat thread can log, and two writers of one object would need
  a second lock; the loop's own ticks give the same bound with one writer.
- **A graph that opens a card on a click.** That needs script inside the content frame, which the content security
  policy does not allow; the card selector opens the detail view.

## Amendment (2026-12-30, compute delegation cycle)

Spec `docs/specs/2026-12-29-v2-compute-delegation-design.md` (D17, D23, R34, R39; owner decisions P11 and P12 of
2026-12-29) and ADR-023.

- **Four append-only ops tables**, filled through the span buffer of this ADR and made with the card tables, so
  they exist on a lake that never delegated. `ops_delegate_fanouts` has one row for each opening of a fan-out.
  `ops_delegate_matches` has one row for each stale card of each match that the loop reaches while a fan-out is
  open: `served`, `compared` or `local`, and for `local` the reason. A `served` row has the unit seconds and the CPU
  model of its card: DuckDB plans each join of a view at each read, also when a table has no row, and the Workflows
  page has a budget of 0.5 s for a repeat. `ops_delegate_units` has one row for each unit
  result that a run reads. `ops_delegate_jobs` has a row `launched` and a row `ended` for a job. No existing table
  got a column.
- **A served visit.** Its outcome is `written` or `empty`, as for a local visit. Its `build` and `score` times are
  0, because the process of the run did not build or score. Its item counts are the sums over its units: for
  `input`, `excluded` and `rejected` the sum equals the count of a local visit, so the rejected-share limits judge
  a delegated run as they judge a local run. The timing limits leave out the visits that have a `served` row (owner,
  P12).
- **The cost of a run.** The spend of a job is its rate multiplied by its run time, and it counts for the run that
  launched the job. A job with no recorded end counts with its time limit: the most that it can cost. The views
  give the job spend of a card run with a column that says whether it is final.
- **The page rule (item 12).** A page shows a value so that a reader needs no other source. So `fct_workflow_matches`
  has `computed_in` (`run` or `job`) with the unit seconds and the CPU model of a served card, and
  `fct_workflow_runs` has the job spend of the card, whether it is final, and the number of served matches. The
  Workflows page shows "in a job" with the unit seconds in place of a zero for Build and Score. The median and the
  90th percentile of a run count the visits that the run computed. The distribution chart and the list of the slowest
  visits leave out a served visit. The cost of a card is its process cost plus its job spend, and the text names
  both. The spend line of a run (Monitoring, Runs and the public page) names the job spend beside the process cost.
  A spend that is not final reads "at most". A cell with no record from a release before this amendment reads
  `not recorded`.
