# ADR-009: The OpenTelemetry API seam and its stable names

## Status

Accepted (2026-10-27). Owner decision: option (b), the OpenTelemetry API in no-op mode (spec §21, §29 guesses
35–38). Written in plan Task 21.

## Context

- Cycle 1 builds ingestion only. Observability (the OpenTelemetry SDK, the Collector, exporters and dashboards) is
  the next cycle (spec §2, §21).
- The observability cycle must not have to edit every step of the run to add traces. So cycle 1 code must already
  open a span for each step, with the attributes that the dashboards will group by.
- A span or attribute name that changes breaks every dashboard, alert and saved query that reads it. So each name
  is a public interface from the day it ships (Hyrum's law).
- Run history (`ops_runs`, `ops_module_runs`, `ops_match_steps`, `ops_errors`) stays the data source of the Ops
  page. OpenTelemetry adds an export later. It does not replace run history (spec §21, guess 37).
- Logs are JSON lines on stdout, with the source, the row counts and the time of each step (spec §21).

## Decision

**One module holds the seam.** `lakehouse.telemetry` imports only `opentelemetry-api`. Without an SDK every call
is a no-op. The module holds:

- `SpanName` and `AttributeName`, two `Literal` types that list every name. `SPAN_NAMES` and `ATTRIBUTE_NAMES` are
  the same names as frozen sets. Pyright rejects a name that is not in a list, at the call site.
- `step_span(name, attributes, *, log)`, the only way to open a span. It opens the span with the given attributes.
  It yields a `Step`, and the step sets what it learns while it runs (`step.set("lakehouse.rows", n)`). When the
  step ends, `step_span` sets those attributes on the span and writes one JSON log line.
- `tracer` and `meter` (`lakehouse`). Cycle 1 records no metrics. The observability cycle adds the instruments
  with names under `lakehouse.`, in this module and in this ADR.

**Span names** (one per step of the run, spec §17.2):

| Span | Step |
|------|------|
| `lakehouse.run` | the whole run, after the lease |
| `lakehouse.run.lease` | take the lease |
| `lakehouse.run.config` | read the saved config once |
| `lakehouse.run.visibility_check` | the full listing of a pining module, for the visibility flags |
| `lakehouse.run.list` | list a module, or fetch one source-level listing |
| `lakehouse.run.fetch` | fetch the artifacts of one match |
| `lakehouse.run.archive` | archive the deliveries of one match |
| `lakehouse.run.parse` | parse one match |
| `lakehouse.run.write` | write the bronze files of one match or one listing |
| `lakehouse.run.move` | move the files of one match to the root of its new visibility |
| `lakehouse.run.move_batch` | move up to B matches from private to public with one publish (T3 spec D3) |
| `lakehouse.run.commit` | register a match or listing write and publish it when the checkpoint policy publishes (T3 spec D1), or the run end |
| `lakehouse.run.resolve` | entity resolution (Task 22) |
| `lakehouse.run.dbt` | the dbt hand-off (Task 23) |
| `lakehouse.run.merge` | the run-end maintenance: rewrite and merge the small non-bronze data files (T12 spec D3) |
| `lakehouse.run.cleanup` | the guarded cleanup (Task 12) |
| `lakehouse.restore` | a catalog restore (spec §10.8) |
| `lakehouse.relocate` | a lake relocation (spec §10.5.1) |

**Attribute names:**

| Attribute | Value |
|-----------|-------|
| `lakehouse.run_id` | the run id (a restore or relocate has its own run id) |
| `lakehouse.trigger` | `schedule`, `button` or `cli` |
| `lakehouse.module_id` | the source module, for example `idsse_public` |
| `lakehouse.provider` | the provider, for example `idsse` |
| `lakehouse.channel` | `public` or `pining` |
| `lakehouse.match_key` | the Kimball match key |
| `lakehouse.rows` | the rows that the step listed, parsed or wrote |
| `lakehouse.bytes` | the bytes that the step fetched or archived |
| `lakehouse.catalog_seq` | the catalog version that the step published |
| `lakehouse.lease_generation` | the lease generation that the run holds |

**The log line of a step** has `msg` (the span name), `source` (the module id, else the provider, else
`lakehouse`), each attribute under its name without the `lakehouse.` prefix (`rows`, `bytes`, `catalog_seq`, ...),
`elapsed_ms` and `status`. The status is `ok`, or `error` when the step raised. The exception then propagates.

**Rules:**

- Add a name to `lakehouse.telemetry` and to this ADR before any code uses it. Never rename or remove a name. A
  replacement is a new name, and the old name stays until no consumer reads it.
- Open every span with `step_span` and a literal name. Never call `tracer.start_as_current_span` outside
  `lakehouse.telemetry`.
- Never put a value of a private match into an attribute or a log field. The attributes are keys, counts and names
  of sources, never data values (spec §9).
- Guards (`tests/unit/test_skeleton.py`): every `step_span` call has a literal name in `SPAN_NAMES`; no module
  other than `lakehouse.telemetry` opens a span itself; every name in both lists is used; `step_span` refuses an
  unregistered span or attribute name at run time too. `tests/unit/test_run_steps.py` checks the log lines of a
  real run: source, rows, bytes, catalog sequence, lease generation, time and status.

## Consequences

- The observability cycle installs the SDK and the Collector, and configures exporters. It changes no step of the
  run, and every dashboard can rely on the names above.
- Each step costs one no-op span and one log line. The run writes one log line per step and per match, so a run of
  1,000 matches writes some thousands of lines. That is the price of the per-step timing of spec §21.
- A new step needs a new span name here first. The guards fail until the name is in both places.
- Run history and the logs hold the same counts. The Ops page keeps reading run history.

## Amendment (2026-10-28, observability-and-ops cycle)

Cycle 2 adds five attribute names to `AttributeName`, additively (no name is renamed or removed, so ADR-009's
Hyrum's-law invariant holds):

- `lakehouse.layer` — the medallion layer of a step (`bronze`, `resolution`, `dbt`). The run sets it on every data
  step; the dependency view and the monitoring page group by it.
- `lakehouse.state` — `ok`, `failed` or `skipped`. `step_span` sets it when the step ends; `record_skipped` carries
  the `skipped` state for a step that does not run.
- `lakehouse.execution_context` — `local` or `hf_job`, set on the `lakehouse.run` span from the run environment.
- `lakehouse.flavour` — the HF-Job flavour, set on the `lakehouse.run` span when present.
- `lakehouse.visibility` — `public` or `private`, set by the run on a match-level step so the exporter does not have
  to infer it; absent, the exporter derives visibility from the module id.

The SDK installs through `install_providers` (a holder, not the one-shot global `set_tracer_provider`), and the lake
exporter persists finished spans to the run-written observability object. See ADR-012.

## Amendment (2026-11-25, silly-kicks upgrade and calc-layer telemetry cycle)

The cycle adds names. It renames and removes none, so the rule of this ADR holds. The spec is
`docs/specs/2026-11-24-v2-sk-upgrade-calc-telemetry-design.md` (§5, B1 to B6 and B12). ADR-019 gives the telemetry
model that uses these names.

**Three span names**, one for each unit of work of the calc layer:

| Span | Unit of work |
|------|--------------|
| `lakehouse.compute.step` | one step, or one step group, of a compute layer |
| `lakehouse.compute.match` | one match that a step visits |
| `lakehouse.dbt.model` | one model build of a dbt invocation |

Two span names of earlier cycles are in `SpanName` and were not in the table above: `lakehouse.run.compute` (one
compute layer of the run) and `lakehouse.sweep` (the orphan sweep command).

**A registry of span events** (`EventName`, `EVENT_NAMES`). A span event is a fact inside a unit of work. It keeps
the match of its span.

| Event | Fact |
|-------|------|
| `lakehouse.compute.result` | the result of one card for one match: outcome, rows and the four time parts |
| `lakehouse.compute.count` | a number of items of one card for one match, with a kind and a reason |
| `lakehouse.compute.summary` | the totals of one card for one step run, and the digest of the card's code |

**A registry of metrics** (`MetricName`, `METRIC_NAMES`). It holds one counter, `lakehouse.compute.items`, by card,
kind and reason. No production code reads it: it is for the later Collector path. A counter has no match, so the
card tables are built from the span events, never from the counter.

**A registry of resource attributes** (`ResourceAttributeName`, `RESOURCE_ATTRIBUTE_NAMES`). A resource attribute
describes the process that makes the telemetry: `service.name`, `service.version`, `lakehouse.platform`,
`lakehouse.platform_source`, `lakehouse.instance_type`, `lakehouse.cpu_count`, and the standard OpenTelemetry names
`host.arch`, `host.cpu.model.name` and `os.type`.

**Twenty attribute names:**

| Attribute | Value |
|-----------|-------|
| `lakehouse.card` | the id of the workflow card |
| `lakehouse.step` | the step, or the step group (`a+b`) |
| `lakehouse.model` | the dbt model |
| `lakehouse.outcome` | `written`, `done`, `empty`, `failed` or `abandoned` |
| `lakehouse.kind` | the kind of an item count: `input`, `excluded`, `rejected` or `warning` |
| `lakehouse.reason` | the reason of an item count, or the class name of a warning |
| `lakehouse.items` | the number of items |
| `lakehouse.matches`, `lakehouse.empty_matches`, `lakehouse.failed_matches`, `lakehouse.deferred_matches` | the totals of one card for one step run |
| `lakehouse.check_ms`, `lakehouse.build_ms`, `lakehouse.score_ms`, `lakehouse.write_ms` | the four time parts of a match visit, in milliseconds |
| `lakehouse.backend` | the compute backend (`numba` or `numpy`) |
| `lakehouse.library_versions` | the versions of the libraries on the compute path |
| `lakehouse.error_type` | the class name of the error of a failed unit; never its message |
| `lakehouse.code_digest` | the digest of the code that the card's skip key uses |
| `lakehouse.platform_source` | how the platform was found: `detected`, `key` or `default` |

**New seam functions.** They are the only way to use the new names.

- `unit_span(name, attributes)` opens the span of a unit of work that has its own log line already (a match visit).
  It is the span of `step_span` with no log line.
- `record_span(name, attributes, start=, end=, log=)` records a unit of work that another tool timed (a dbt model
  build, read from `run_results.json`). It makes a finished span and one log line.
- `Step.event(name, attributes)` adds a span event. `Step.fail(error_type)` marks a unit whose code caught its own
  error: the span ends with the error status, and the unit goes on.
- `count_items(card, kind, reason, items)` adds to the counter.
- `set_log_holder`, `held_log_lines`, `tick` and `write_held_log_lines` hold and write the lines of the run's log
  object inside the compute match loop (ADR-012, amendment of the same date).

**Rules that this cycle adds:**

- Only infrastructure modules call the seam. A module on a digested list of a compute step must not import
  `lakehouse.telemetry`: a change to a name would then change the skip key and compute every match again. A step
  counts its items and times its parts on the visit recorder (`compute/recorder.py`), and the driver
  (`compute/base.py`) calls the seam.
- An event name, a metric name and an attribute name are literal at the call site and registered, as a span name is.
- Guards: every name of the five registries is used, and each call site has a literal registered name
  (`tests/unit/test_skeleton.py`); no digested module imports the seam (`tests/unit/test_input_key.py`); each seam
  function refuses an unregistered name at run time (`tests/unit/test_telemetry.py`).
