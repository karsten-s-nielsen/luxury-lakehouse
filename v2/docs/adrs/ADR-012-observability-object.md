# ADR-012: The run-written observability object, its exporter and the dbt-DAG read

## Status

Accepted (2026-10-28). Owner decisions: the lake-object OTel backend, the spend model, and dependency option (b)
(spec `docs/specs/2026-10-28-v2-observability-ops-design.md` §7). Written in plan Tasks 2-5, 9, 10.

## Context

- Cycle 1 ships the OpenTelemetry API seam in no-op mode (ADR-009): the run opens a span per step, no SDK is
  installed, every call is a no-op.
- Cycle 2 must observe spend per run and the dependencies between layers, and show collected logs, with the backend
  swappable so the full OTel Collector drops in later with no change to the run's logic (spec §12).
- The object must be run-written and single-writer. The web app (the Space) never runs ingestion (spec §17.1), so
  it must have no path to write the object (Reviewer B OBS-B32). A run writes it whether local or an HF Job; both
  use `hf://` roots, so the signal is the process role (the run), never the storage root (OBS-B23).

## Decision

**One per-run object per concern, outside the DuckLake catalog.** `observability.py` writes the task rows at
`runs/observability/{run_id}.json` and the collected logs at `runs/logs/{run_id}.json`; `runs/dbt.py` retains dbt's
`manifest.json` at `runs/dbt/{run_id}/manifest.json`. Each is read back through the `_Store` seam (the real
`Storage.get`/`put`). A missing object reads back as empty, never a crash.

**The exporter is a plug-in behind the SDK's interface.** `telemetry.py` `install_providers(mode, *, exporter)`
installs the providers without the one-shot global `set_tracer_provider`, so a test or a later Collector swaps the
mode freely. The run entrypoint installs `export` with `LakeSpanExporter(ObservabilityWriter(...))`; a test installs
`memory`; cycle 1 and the Space install `off`. `LakeSpanExporter` turns each finished span into a `TaskRow` and
pushes the batch to a `SpanSink`; `ObservabilityWriter` is the sink that persists it. A second sink (the Collector)
is one swap with no change to the run's instrumentation (spec test 15).

**Spend is a run-level dated estimate** (spec §7.3). `execution_context` (`local`/`hf_job`) and the HF-Job
`flavour` are read from the run environment onto the `lakehouse.run` span. The exporter prices only the span that
carries the context (the run span), so cost is attributed once per run, never summed over steps. A local run is
free; an HF Job costs `flavour_rate × process-duration-hours` from the dated rate table (`cpu-basic` $0.01/h,
`cpu-upgrade` $0.03/h, dated 2026-10-26). A missing or unknown context or flavour records `cost_usd = null` with a
visible `cost_error`, never a silent 0 and never a failed run.

**The dependency view** (spec §7.4) shows the run-step layer edges (`bronze → resolution → dbt`, containment) and
expands the dbt step into the silver→gold model edges read from the retained `manifest.json`.

**Visibility** (spec §7.2, §6.4) is `public`, `private` or `null` per row. The exporter takes an explicit
`lakehouse.visibility` span attribute when the run sets one (a match's own visibility), else derives it from the
module id: a `*_pining` module-level step is `private`, a public direct module is `public`, a run-level step is
`null`. A `null` or `private` row is never shown to an anonymous caller.

**Only the run writes the object.** `observe_run` (in `cli.py`) is called from the CLI `run`/`reparse` entrypoints
only; the HF-Job run is the same CLI `run` command (`schedule/base.py`), launched with the Job env keys the owner
sets (`LAKEHOUSE_EXECUTION_CONTEXT`, `LAKEHOUSE_HF_FLAVOUR`). The web app never calls it: the **Space installs the
`off` / read path only** (it never runs ingestion), so it never exports and has no path to write the object. A test
guards that the web package imports no writer path.

## Consequences

- The observability object is read directly by `RunService` (`task_rows`, `dependency`, `logs`), not modelled as a
  DuckLake table, so no dbt staging/mart model is added (spec §10 "if the object is modelled" is not triggered).
- Run history (`ops_runs`, …) stays the primary Ops data source (ADR-009); this object adds the OTel cost and
  dependency view, it does not replace run history.
- The new span attributes `lakehouse.layer`, `lakehouse.state`, `lakehouse.execution_context`, `lakehouse.flavour`
  and `lakehouse.visibility` are additive to ADR-009; see that ADR's amendment.

## Verification (2026-10-28, cycle 2)

Measured on the full v2 tree (Mac Mini): ruff, ruff format, lint-imports (5 contracts kept), pyright (0 errors) and
pip-audit all green; `pytest -m "not live and not hf and not bench and not integration"` 1035 passed, 3 OS-gated
skips; `pytest -m integration` 5 passed (socket auth, origin lock, the run observability e2e). Every spec §11 item
has a named passing test.

## Amendment (2026-11-25, silly-kicks upgrade and calc-layer telemetry cycle)

Spec `docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md` §5 (B7 to B13). ADR-019 gives the model. The
two per-run objects keep their schema and their content: an older reader still reads a new object.

**Three card tables in the catalog.** The calc-layer telemetry that the Workflows page reads is stored in the lake,
in three append-only tables. `card_rows.py` makes the rows from the finished card spans (`lakehouse.compute.step`,
`lakehouse.compute.match`, `lakehouse.dbt.model`) and their events. The facts of these spans go to the card tables
and to no other place of the lake: the steps object does not hold them.

| Table | One row for |
|-------|-------------|
| `ops_card_matches` | each card of each match that a run visited: outcome, rows, the four time parts, the error type, the trace id and the span id |
| `ops_card_counts` | each item count of a visit: card, kind, reason and items |
| `ops_card_runs` | each finished card unit of a run: a card's part of a step run, or one dbt model build; with the run context (platform, instance type, processor, service version, rate) |

A row holds keys, a visibility, counts, names and times, and no data value. A resource attribute that the
registries of `lakehouse.telemetry` do not hold is never stored.

**The drain rule.** The run holds the card rows in a buffer and writes them to the tables at two points:

1. Before each catalog publish. So a published version holds, for each visit that it shows, its results and its
   rows. A checkpoint is never taken inside a visit, so both members of a step group are in the same version.
2. After the last dbt build and before the run-end maintenance. The maintenance then merges the small files of the
   card tables with the others. A stopped run skips this point with its other phases; the run-end publish stores
   its rows.

A run that is killed after a publish leaves match rows and no `ops_card_runs` row. The view `fct_workflow_runs`
shows such a card run as `open`. The services read the run's lease to say `running` or `interrupted`.

**The write rule of the log object inside the compute match loop.** Outside the loop nothing changes: a log line is
in the log object when it arrives. Inside the loop (`run_per_match_group`) the collector holds the lines, because
one write of the whole object for each line made the number of writes grow with the number of matches:

- the loop calls `tick()` after each visit, and a scorer's stop check calls it between its chunks; a tick writes the
  held lines when the oldest one is older than `LOG_FLUSH_INTERVAL_SECONDS` (30 s);
- a catalog publish writes the held lines first, so each visit that a published version shows has its lines;
- leaving the loop writes the held lines, also after an error.

The number of writes of the log object in a loop is then at most the loop's time over the interval, plus the
publishes in the loop, plus one. It does not grow with the number of matches. No timer thread exists: the lease
heartbeat thread can log, so the handler's lock serializes the writes.

**The failure rule of both objects and of the drain.** Telemetry never fails a run, and it is never silent:

- a write of the log object or of the steps object that fails keeps its rows, and the next write tries again;
- a drain that fails keeps the card rows in the buffer for the next drain;
- a card span that cannot give its rows (an event without a needed attribute, a resource without the run context)
  gives no row at all. The buffer keeps the refusal with its cause, and the run records it at its next drain, one
  warning for the spans since the drain before. The error never goes to the span processor of the SDK: that
  catches every error of an exporter and writes it to its own logger, where the run does not see it;
- each failure is one `ops_errors` warning of kind `telemetry_failed` with the name of the object and the cause,
  and one `"telemetry failed"` log line. The run's own thread records it, once for an object and a run, so no
  other thread writes to the catalog;
- a write that fails after the run's last catalog publish gives the log line only. The run makes no catalog write
  for it.

**The spend estimate: one for the run, and a share for each compute card.** The run-level estimate of this ADR
stays as it is (the Monitoring page). The card tables add a share for each compute card: the dated hourly rate
times the card's process time in the run (check, build, score and write of its visits). A build that the cards of
a step group share is split between them, so the process times of one visit do not overlap. The sum of the card
costs is at most the run's spend. A view, the mart and a source are not priced: their time is a part of the run's
dbt or ingestion step. A cost that is not known is null with its reason (`cost_note`), never a silent zero.

**The platform resolver (the rule OBS-B24 is amended).** A run names where it executes in generic terms:
`platform` (`local`, `hf_jobs`) and `instance_type` (an HF Jobs flavour). One resolver, `platform_info.resolve_platform`,
reads them from the run's environment, in this order:

1. the markers that the platform itself sets: a process with `HF_JOB_ID` runs on `hf_jobs`, and `HF_JOB_FLAVOR` is
   its instance type. The markers win, so a wrong key cannot hide where a run executes;
2. the two keys that an operator sets, `LAKEHOUSE_EXECUTION_CONTEXT` and `LAKEHOUSE_HF_FLAVOUR`;
3. with neither: `local`, as a default.

The resolver also says which of the three it used (`platform_source`: `detected`, `key` or `default`), and the page
marks a default. Before this cycle the run read the two keys only, with `local` as a silent default. The scheduled
HF job set neither key, so each HF run was recorded as `local` and priced at 0 USD (a defect found on 2026-11-24).
The rule OBS-B24 said that a missing context never defaults to `local`. The owner's ruling (2026-11-24) amends it:
"Local default is fine". A run with no marker and no key is `local`, and the default is visible. The run span keeps
its attribute values (`execution_context`: `local` or `hf_job`; `flavour`), so an old steps object still reads.

The run also records the processor: architecture, model name, operating system type and the number of CPUs that the
process may use. They are resource attributes of the run's tracer provider (ADR-009, amendment of the same date).

**The key of the rate table.** `RATES_USD_PER_HOUR` is keyed by (platform, instance type) and dated by
`RATE_TABLE_DATE`. A card row holds the rate and the date that priced it, so a later change of the table does not
change an old estimate.

## Amendment (2026-12-01, local-install cycle)

**The error of a step.** A step that raises keeps its attributes on its span, and the span, its log line and its
`TaskRow` carry `error_type` (the class name) and `error` (the message, masked and cut at 4,000 characters). Before
this amendment a failed step showed only that it failed; the Runs page and `lakehouse status` now show why.

**The failure record.** A run that fails before its history row is written (a missing key, a catalog that does not
open, a crash before the run's commit) leaves no `ops_runs` row, so it was invisible. It now writes
`runs/failed/<run id>.json` (`runs/failures.py`): the run id, the trigger, the start and end times, the last step
that ended ok, and the error type and masked message. The next run folds each record into `ops_runs` (status
`failed`) and `ops_errors` (kind `run_failed`) and removes it. Until then the Runs page, `lakehouse status` and
`doctor` (`runs.last`, `runs.failures`) read the record itself, so a failed run is never silent (local-install spec
§6).
