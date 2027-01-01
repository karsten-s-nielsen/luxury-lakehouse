# v2 silly-kicks 4.145.0 Upgrade, Calc-Layer Telemetry and the AI/ML Workflows Page — Design

**Status:** APPROVED by the owner on 2026-11-25. Reviewers A and B approved round 6 (sha256
`575911c0bd67238c6cccf2484f4e85b9ab5b9ffd47438f60b013036a790e17f5`). After that approval the text changed only to
record the owner's decisions: this status line, the header list, the non-goals and §10. A/B rounds 1 to 5 are
answered in §13 (reports
`D:\Development\_reviews\2026-11-24-v2-sk-upgrade-calc-telemetry-spec[-r2|-r3|-r4|-r5|-r6]-{A,B}.md`). Rounds 3 and 4
also hold owner requirements of 2026-11-24 (§5 B11 to B13). No code until a plan is written, reviewed and approved.

**Spec owner:** Karsten. **Author session:** calc-layer (`lakehouse (Skunk): Works`).
**Branch:** `feat/v2-sk-upgrade-calc-telemetry`, cut from `feat/v2-calc-tracking-metrics` at `d91cabec` (pull request
#662, owner 2026-11-24).

**Amends:**
- the calc-layer slice (`2026-11-04-v2-calc-layer-tracking-metrics-design.md`): it closes D10 item 6 and replaces D4;
- the performance design (`2026-11-05-v2-tracking-compute-performance-design.md`, §7.5 calibration);
- the observability design (`2026-10-28-v2-observability-ops-design.md`): §7.2 (the store) and §7.3 (it adds a
  per-card share of the spend estimate, and it amends the rule OBS-B24 on a run with no platform setting; the
  run-level spend rule stays);
- ADR-009, ADR-012 (the store, the write pattern, the per-card share) and ADR-017.

**Amended 2026-12-30 (§21, Amendment 2; ADR-023):** four ops tables record a compute delegation, a served visit
has the item counts of its units, and the pages mark a job-computed match and name the job spend.

**Owner decisions (2026-11-24 and 2026-11-25):**
- "Go ahead with the silly-kicks upgrade."
- "I also want to make sure that the calculation layer is done properly, so we utilize open telemetry to log relevant
  information, so we can start populating the ai/ml workflows page."
- "We already have specs from V1, difference is that while it was difficult to collect information from Databricks,
  we now have complete control."
- The owner accepted this outline ("Looks good to start"): one cycle for both parts; spans with stable names; the
  whole v1 page design, fed from v2's own runs; v1 "Runtime" becomes local or HF job; "the three cost tiers become
  v2's one dated estimate per run, shared per card by time"; new quality counts per card; v2 only (the v1 pin
  `>=4.133.0,<5` does not change). The quoted words are the author's outline in the session of 2026-11-24; no file
  holds them. So the owner's approval of this document must cover the per-card share explicitly (§10).
- The owner approved the push of the last cycle's branch and its pull request (#662), and this cycle's branch.
- "I do want to make sure that we leverage any benefits of introducing open telemetry, which we did not have for
  v1."
- "Also log in slightly more generic terms, like platforms or similar (happen to be local or HF right now)."
- The owner accepted the list that is now §5 B11 and the terms of B12 ("otel requirements look good").
- The owner approved one read-only probe job on HF (job `6b065ceed0582cfbbefd9327`, §3).
- On a run that has no platform setting and cannot detect its platform: "Local default is fine, make sure to log
  processor if possible, since will differ between macOS, etc". This amends the observability rule OBS-B24 ("a
  missing context never defaults to local").
- 2026-11-25: the owner approved this document ("Approve"). The approval confirms the three items of §10 O2.
- 2026-11-25, on the ingest match loop (§10 O3): "Backfill cycle". The ingest steps keep their write pattern in this
  cycle. The HF cold-backfill cycle measures the cost and changes it.

Tags in this document: **[owner]** the owner decided it; **[call]** the author's call, open to review; **[open]** the
owner must decide (§10).

---

## 1. Intent

The last cycle shipped the calc layer with three known gaps (calc-layer spec D10): pitch_control and shape_graphs are
out of the default run, idsse SPADL keeps 18 to 27 actions per match, and Gradient Sports actions are timed about 1 s
early. silly-kicks 4.145.0 (released 2026-11-24) has the fixes. This cycle adopts it.

The calc layer also reports its work badly. Ingestion opens one OpenTelemetry span per step and per match. The calc
layer opens one span per compute layer and writes everything else as plain log lines. So no page can show what a
compute step did, and the last calibration read the numbers out of job logs by hand. This cycle makes the calc layer
report through the OpenTelemetry seam, stores the result in the lake, and uses it to fill the AI/ML Workflows page
with the v1 page design.

Both parts are one cycle because the upgrade recomputes every match on both lakes. The telemetry must be in place for
that run, so the page shows real data from the first day and the re-calibration reads the lake, not the logs.

## 2. Goals, non-goals, anti-goals

**Goals**

- G1. v2 runs on silly-kicks 4.145.0 with no private silly-kicks import in the calc layer.
- G2. The seven cards that D10 marked go back to `active`: `pitch_control`, `shape_graphs`, `spadl_actions:idsse`,
  `spadl_actions:gradientsports`, `fct_actions`, `line_breaking`, `fct_tracking_metrics`.
- G3. Every compute step reports each match it visits, with its outcome, row count and time split, through the
  telemetry seam, with registered names.
- G4. The run stores that telemetry in the lake, published together with the results it describes (the exact rule
  is in §5 B7).
- G5. The AI/ML Workflows page shows the v1 design (stats bar, filters, table, detail view) from that data.
- G6. The `compute.*` settings are re-calibrated on HF `cpu-basic` from the stored telemetry.
- G7. The page shows what OpenTelemetry makes possible and v1 could not show (§5 B11).
- G8. Telemetry names the place of a run in generic terms: a platform and an instance type (§5 B12).

**Non-goals**

- The v1 tree (`src/`, `hf_taipy_app/`): no change. The v1 pin and the v1 vendored shape-graph copy stay.
- silly-kicks itself: never edited from this session.
- The OpenTelemetry Collector and external exporters (observability spec §3): still later. This cycle keeps the
  lake as the backend.
- The publish sink (calc-layer spec D5): still planned, not built.
- New metrics in `fct_tracking_metrics`: none. The mart keeps its columns.
- The Monitoring and Runs pages: they show the same steps as today, and the per-run observability object keeps its
  schema and its content. Two things change there, both corrections: a killed run reads `interrupted` (§5 B10), and
  the spend line is right for an HF run (§5 B12).
- The write pattern of the ingest steps (five spans and five log lines for each newly ingested match): no change in
  this cycle **[owner 2026-11-25, §10 O3]**. It belongs to the HF cold-backfill cycle.

**Anti-goals** (a result that fails even if it works)

- A count or a timing that only a log line holds. Every number the page or the calibration needs is in the lake.
- A silent partial result. A step that cannot use part of its input counts it and reports it (calc-layer spec D6).
- Telemetry that changes a computed value, or a telemetry edit that forces a recompute of every match.
- A telemetry failure that fails an ingestion or a compute.
- A value of a private match in a span, an event, a metric or a log field (ADR-009 rule).
- A second figure for the run's spend. The run's spend stays one figure, priced once (observability spec §7.3).

## 3. Current state, with evidence

All claims were read on 2026-11-24 at `d91cabec` and in silly-kicks at tag `v4.145.0` (`2ab4d474`). Line numbers
drift; the symbols do not.

**The pin.** `v2/pyproject.toml`: `silly-kicks[parse-dfl,numba]==4.139.1`. Eight releases follow it, up to 4.145.0.
Three of them change what v2 calls (silly-kicks `CHANGELOG.md`; the plan reads the other five again for any change
that reaches a v2 call):

| Release | Change that reaches v2 |
|---|---|
| 4.140.0 | numba is a core dependency; `[numba]` is an empty alias. The private flag `_spearman._HAS_NUMBA` is removed. |
| 4.144.0 (ADR-133) | One open-play `cross` rule for every converter, so `cross` and `pass` counts change for every provider. New SPADL column `cross_native`. `validate_spadl` raises on SPADL without it. Gradient Sports `time_seconds` is `event_time` minus the period kickoff `start_time`; `startGameClock` is not read; the kickoff game events are required. SkillCorner rows move from the reception to the kick: `time_end`, `x_end`, `y_end` are required. Gradient Sports and SkillCorner `action_id` values renumber. |
| 4.145.0 (ADR-137) | `silly_kicks.backends`; `compute_pitch_control_batch` and the index seams; `compute_shape_graphs` with team-relative labels (R14); the DFL event contract (`complete_dfl_event_bronze`); linker pointers gain `action_row` and `action_fingerprint`. |

**What v2 does today.**

- `compute/backend.py` `numba_active()` reads the removed private flag. v2 cannot import on any release after 4.139.1.
- `compute/shape_graphs.py` imports the private `silly_kicks.tracking._shape_graph` and passes
  `_ATTACKING_DIRECTION = 1.0` for every team. This mislabels each team that attacks right to left (handback item 6).
- `compute/line_breaking.py` imports the private `silly_kicks.tracking._line_breaking`.
- `compute/pitch_control.py` calls `compute_pitch_control` once per frame.
- `compute/spadl_actions.py`:
  - idsse: `_idsse_spadl_input` places an event by `calculated_frame`, which only shots carry, and gives the
    converter nine columns and no qualifier column. It does not use the silly-kicks stage that resolves the team and
    the player of set-piece and foul events (`shape_events_to_native`).
  - Gradient Sports: `_gs_period_relative` re-bases `startGameClock`, which the 4.144.0 converter no longer reads.
  - SkillCorner: the adapter supplies `time_start` and the start coordinates, not `time_end`.
  - Every converter returns a `ConversionReport` (events in, actions out, mapped, excluded and unrecognized
    counts). v2 discards it (`actions, _report = ...`).
  - `SPADL_ACTIONS_SCHEMA` has 14 columns and no `cross_native`.
- The input key (`input_key.static_part`) holds the installed library versions. So the upgrade re-keys every match
  of every step, and every step recomputes with no extra code.
- The skip keys digest these module lists: `SPADL_CODE_MODULES` (`input_key.py`) and `PITCH_CODE_MODULES`,
  `SHAPE_CODE_MODULES`, `LINE_BREAKING_CODE_MODULES` (`tracking_steps.py`). `compute/control.py` and
  `compute/tracking_steps.py` are in the tracking lists.

**Telemetry today.**

- The seam (`telemetry.py`, ADR-009) registers 20 span names and 15 attribute names. `step_span` opens a span and
  writes one JSON log line; `record_skipped` opens a zero-duration span. No other module opens a span. v2 creates no
  metric instrument, and `install_providers` builds a `MeterProvider` with no reader.
- `LakeSpanExporter` (`telemetry_export.py`) turns each finished span into a `TaskRow`, and prices every span that
  carries `lakehouse.execution_context`. Today only `lakehouse.run` carries it. `ObservabilityWriter` writes the
  rows to `runs/observability/{run_id}.json` and **rewrites the whole object on every span** (ADR-012).
- `_LogCollector` (`observability.py`) **rewrites the whole log object** `runs/logs/{run_id}.json` on every log
  record.
- A failed write of the log object goes to the handler's `handleError`. A failed write of the steps object is
  caught by the OpenTelemetry span processor. Neither is recorded in the lake.
- The log handler can run on a second thread: the lease heartbeat logs a warning when a renewal fails
  (`storage/lease.py` `_beat`). The handler's own lock serializes the writes.
- The ingest steps open five step spans, each with one log line, for each newly ingested match:
  `lakehouse.run.fetch`, `lakehouse.run.archive`, `lakehouse.run.parse` (`runs/run.py` `_match`),
  `lakehouse.run.write` and `lakehouse.run.commit` (`runs/match_writer.py`).
- **Counted in the HF job logs.** The cold rebuild of 91 matches (2026-11-24) wrote 812 log lines: 462 of them are
  those ingest lines (91, 91, 91, 94 and 95) and 182 are `"compute match"` lines. The nightly run of 2026-11-25
  ingested no new match and wrote 232 lines: 182 of them are `"compute match"` lines.
- The calc layer opens one span per compute layer: `lakehouse.run.compute` (`runs/run.py` `_compute_layer`). The
  modules under `compute/` open no span.
- The per-step and per-match facts are log lines only: `"compute step"` (step, matches, rows, empty, failed,
  deferred) and `"compute match"` (step, match_key, seconds, rows, outcome) in `compute/base.py`, and
  `"compute backend"` in `runs/run.py`.
- An in-run checkpoint publish can fire inside a match visit: the driver calls `control.on_written()` right after a
  member's bronze write (`compute/base.py` `run_per_match_group`), and that calls `checkpoints.maybe("compute")`.
- Run history (`runs/history.py`: `ops_runs`, `ops_module_runs`, `ops_match_steps`, `ops_errors`, `ops_matches` and
  others) has no row for a compute step, except an error or a warning in `ops_errors`. `write_run` writes the run
  row at the run end.
- The 2026-11-24 calibration read per-match seconds, publish counts and the backend out of job logs with scripts.
- The run's tracer provider has no resource of its own (`TracerProvider()` in `install_providers`).
- Log records carry `trace_id` and `span_id` when the SDK is on (`telemetry.current_trace_ids`; observability spec
  §7.1).
- **Defect found 2026-11-24.** The run takes its spend context from two environment keys,
  `LAKEHOUSE_EXECUTION_CONTEXT` (default `local`) and `LAKEHOUSE_HF_FLAVOUR` (`runs/run.py` `_run_attrs`).
  `docs/ops/deploy.md` does not list them, and the scheduled HF job does not set them. The three HF runs of
  2026-11-24 and 2026-11-25 logged `execution_context: local`. So the Monitoring page prices an HF run at $0, as a
  local run.
- **Measured 2026-11-24 (probe job `6b065ceed0582cfbbefd9327`; names of environment variables only).** HF Jobs gives
  a job these variables, among others: `HF_JOB_ID`, `HF_JOB_FLAVOR`, `HF_JOB_TIMEOUT`, `CPU_CORES`, `MEMORY`. So a
  run can detect that it is an HF Job. On that job Python's `platform.processor()` is empty, `/proc/cpuinfo` gives
  the processor's model name, the architecture is `x86_64`, and `os.cpu_count()` is 16 (lines `ARCH`, `CPUS` and
  `CPUMODEL` of the probe's log,
  `D:\Development\_handoffs\v2-sk-upgrade-calc-telemetry\2026-11-24-hf-probe-env.log`). The flavour has 2 vCPU
  (ADR-017), so the system's count is the host's, not the job's. The probe read the value of no variable.
- `run_cost` accepts the execution contexts `local` and `hf_job` only, and its rate table
  (`FLAVOUR_RATES_USD_PER_HOUR`) is keyed by the flavour (`observability.py`).
- `RunService.history()` shows a run as `running` when its progress object says so and no history row exists
  (`services/runs.py`). A killed job never changes that object.
- The driver already reads each match's visibility for the bronze write (`compute/base.py` `_match_visibility`): the
  most restrictive of the match's records, and `private` when no row is found.

**The page today.** `ui/pages/workflows.py` shows a static SVG graph of the 18 cards (`cards/slice.py`) and one
table with five columns: Step, Type, Status, Note, Depends on. It reads no run data. It is operator-only:
`ANON_VIEWABLE_ROUTES` holds `monitoring` only (`ui/shell.py`).

**The v1 page** (`docs/superpowers/plans/2026-03-23-taipy-workflows-page.md`, `hf_taipy_app/src/state/workflows*.py`):
a stats bar, filters, the dependency graph, a table with 13 columns (`WF_TABLE_COLS`: Name, Type, Runtime, Trigger,
Status, Last Run, Cold Start, Guard Duration, Workflow Duration, Entities, Cost (30d), Avg/Run, Freshness) and a
detail view with eight sections (Overview, Data Flow, Execution, Monitoring, Cost Transparency, Academic Provenance,
Dependencies, Idempotency & Source Code). v1 collected the numbers from the Databricks Jobs API, a hook-written
Delta table, billing tables and per-run cost files on HF. v2 owns the run, so the run itself supplies them.

---

## 4. Part A — the silly-kicks upgrade

**A1. The pin [call].** `silly-kicks[parse-dfl]==4.145.0`. The `numba` extra goes (numba is a core dependency since
4.140.0). `uv.lock` is rebuilt at revision 5, as in the last cycle. The plan checks that the resolved numba supports
the pinned numpy, and records every package that changes in the lock.

**A2. The backend guard.** `compute/backend.py` uses `silly_kicks.backends`. `numba_active()` keeps its meaning and
its callers: it is true when `active_backend("PITCH_CONTROL")` returns `"numba"`. A missing numba raises
`NumbaUnavailableError`; v2 lets it propagate (fail loud). The `"compute backend"` log line carries the whole
`backend_report()`. The step span's `backend` attribute (§5 B2) is the string that `active_backend("PITCH_CONTROL")`
returns.

**A3. Public imports only.** `from silly_kicks.tracking import compute_shape_graphs, detect_line_breaking`. A test
fails on any import of a silly-kicks name that starts with an underscore in `lakehouse.compute`. One documented
exception stays outside the calc layer: `parsers/sportec.py` reads `parse._SECTION_TO_PERIOD` for a parity test
(handback item 9; silly-kicks guards that name).

**A4. SPADL, every provider.** All five converters run again, because the `cross`/`pass` rule changed for all of
them.

- **The column `cross_native` [call].** `spadl_actions` bronze, `stg__spadl_actions` and `fct_actions` gain
  `cross_native` (nullable boolean), the provider's own "crossed" label. Reason: silly-kicks consumers of stored
  SPADL need it (`validate_spadl` and `compute_bravery` raise without it), and dropping a converter output column
  would make stored SPADL incomplete. The bronze change is additive; every match is rewritten in this cycle anyway.
- **Gradient Sports.** The adapter supplies `event_time` and `start_time` and keeps the kickoff game events in the
  input. `_gs_period_relative`, `_gs_nominal_start` and `_GS_NOMINAL_PERIOD_START_SECONDS` are deleted. A match
  without the kickoff event of a period that has converted rows fails loud (the converter raises); v2 records it as
  `compute_failed`.
- **SkillCorner.** The adapter adds `time_end` (formatted from `time_end_ms`, as `time_start`) and keeps `x_end` and
  `y_end`. Rows move to the kick, and synthetic carries appear.
- **idsse.** v2 follows the silly-kicks parser's own path into the converter. The chain, in order:
  1. Read the match's `idsse_events` in document order (`event_index`).
  2. Rename every DFL attribute column from the v2 name to the contract name, through the public naming rule
     `dfl_event_column(event_type, attribute, nested=...)`. So the later stages also receive the qualifier columns
     (pass result, height, keeper action, the set-piece and foul team and player columns, and the others). The
     contract's KickOff columns come from v2 bronze: `kickoff_game_section` from `kick_off_game_section`,
     `kickoff_play_present` from `has_kick_off_play`, and the first nested Play's player.
  3. Pass `event_time` as a timezone-aware UTC `datetime64` series. v2 stores the UTC instant in milliseconds, and
     the contract accepts a `datetime64` series.
  4. `complete_dfl_event_bronze(events, match_info)` adds `period`, `timestamp_seconds`, `player_id`, `team` and the
     team ids. `match_info` (`MatchInfo`) is built from `idsse_match_information`, `idsse_teams` and
     `idsse_persons`.
  5. Drop the rows without a period, as the silly-kicks parser does, and count them (§5 B4).
  6. `shape_events_to_native(...)` resolves the team and the player of set-piece and foul events from the qualifier
     columns.
  7. `convert_to_actions(...)`. Its `home_team_id` is in the id space of the `team` column that the chain produces.
     v2 does not start to pass `goalkeeper_ids` in this cycle (v1 does not pass it either); that would change keeper
     actions beyond the upgrade.
  8. Map the player ids and the team side to the canonical keys.

  Deleted: `_IDSSE_PLAYER_COLS`, `_IDSSE_TEAM_COLS`, `_coalesce_first`, the `calculated_frame` locator and the
  `idsse_period_bounds` read. The idsse SPADL step no longer reads tracking frames or `frame_rate`. Its orientation
  still comes from `fct_match_params`, which derives it from the KickOff events.

  **Acceptance (§8 item 4):** for each public idsse match, v2's SPADL equals the SPADL that silly-kicks produces from
  the same raw DFL files through its own path (`parse_dfl_events`, `shape_events_to_native`, `convert_to_actions`),
  action for action: type, result, body part, period, time, coordinates, player and team. The raw files come from
  the lake's raw archive. A match whose raw files are not in the archive is named in the plan's record, not skipped
  in silence.

  **Plan measurements, STOP gates.** The plan stops and reports, and a parser change then needs its own owner
  decision, if:
  - a KickOff in the lake has more than one nested Play and v2 bronze does not hold the first one; or
  - the stored `event_time` cannot reproduce the parser's `timestamp_seconds` (for example a source time finer than
    a millisecond); or
  - the parity check shows a difference that the plan cannot explain by a named rule.
- **StatsBomb and Wyscout.** No adapter change. Their output changes by the `cross` rule and the new column.
- **`ConversionReport` is kept** (§5 B4): unrecognized events are counted and never silent.

**A5. line_breaking.** The public import. The pointers join to actions on `action_row`; `check_action_keys` moves
to that join. v2 keeps its own coverage-aware `check_link_rate` and keeps `on_low_coverage="ignore"` [call]: v2
calls the linker with one match, and its own check is stricter than the library default. The link counts go to
telemetry.

**A6. pitch_control.** One `build_pitch_control_index(frames)` per match, then
`compute_pitch_control_batch_from_index(index, requests, max_frames_per_chunk=...)` in waves of requests.
`should_stop` runs between waves. The silly-kicks docstring gives a measured peak of 7.1 GB for one whole Gradient
Sports match in one call, so the wave size and `max_frames_per_chunk` are set from a measurement on the Mac and on
`cpu-basic` (16 GB). Values are bit-identical to the per-frame call; the S oracle (perf plan Task 9) proves it on
real matches.

**A7. shape_graphs.** `compute_shape_graphs(frames)` per chunk of whole frames, with the deadline check between
chunks. v2 keeps the players of team-frames whose `shape_graph_source` is `"ok"`. The direction comes from the
frames' `team_attacking_direction` label. `_ATTACKING_DIRECTION` is deleted.

- **Labels change for both kinds of team.** A team that attacks right to left was mislabelled by v2's fixed
  direction. A team that attacks left to right changes by the silly-kicks rule R14 (team-relative labels: "L" is the
  left of a player who faces the goal that the team attacks). `modal_position` in the mart changes with them. These
  are corrections, not regressions.
- Team-frames with another source are counted by reason (§5 B4).
- **Plan measurement, STOP gate:** the plan measures the source distribution per provider on the Mac lake. A
  team-frame with `direction_unresolved` means the frame builder lost the direction label. The expected count is 0.
  If it is not 0, the plan stops and reports.

**A8. Re-entry.** `EXCLUDED_COMPUTE_STEPS` becomes empty, so `TRACKING_FRAME_METRICS` is back in
`DEFAULT_COMPUTE_STEPS`. The seven cards of G2 lose their `incomplete` or `excluded` status and their notes. The
edge-rule test and the card-to-registry test of D10 item 3 stay and must pass.

**A9. Value changes are named.** Every changed test value or golden file cites the silly-kicks change that causes
it (ADR-133 or an ADR-137 rule). No blanket re-baseline. The time spot checks of the no-duration plan (bronze time
against SPADL `time_seconds`) are run again for all five providers, because Gradient Sports and SkillCorner times
move by design.

**A10. Gates that moved with the two scorers (D10 item 6).** On real matches, on the new code: the S oracle, the
pitch_control backend bench and the line_breaking chunk gate (perf plan Task 9 Step 6). The benchmark budget file
(`tests/bench/budget.json`) is recorded again on the Mac for the new scorers, and the plan states each old and new
value. A new scorer that is slower per frame than the code it replaces is a STOP gate: the plan stops and reports.

## 5. Part B — calc-layer telemetry

**B1. Principle.** A compute step reports through the seam.

| Signal | Carries | Stored in the lake |
|---|---|---|
| Spans | A unit of work with a start, a duration and a state: one step run, one match visit, one dbt model build. | yes |
| Span events | Facts inside a unit of work: the result of one card for one match, a count of items with a reason, the totals of one card for one step run. | yes |
| A metric (one counter) | The same item counts, by card, kind and reason. | no, not in this cycle |

- **Why events for the counts [call].** A step group visits a match once for two cards, so one span cannot carry two
  cards' results; two events can. An event also keeps the match, so the detail view can show in which match items
  were rejected. Events travel on the span path, so the lake store needs one mechanism only.
- **Why a counter as well [call].** A counter is what a Collector turns into a metric ("instrument once, observe
  anywhere", observability spec §7). The same recorder call emits the event and adds to the counter, so the two
  cannot drift. In this cycle no metric reader is installed in a run, so the counter costs nothing and stores
  nothing; a test with an in-memory reader proves its totals equal the event sums. The Collector cycle attaches a
  reader with no change to the run.

Log lines stay. The three calc-layer log lines keep their names and fields (other tools read them); they gain
fields only.

**B2. Spans.**

| Span (new) | One per | Key attributes | Opened with |
|---|---|---|---|
| `lakehouse.compute.step` | step or step group, per compute layer of a run | `step`, `layer`, `backend`, `library_versions` | `step_span` (one log line) |
| `lakehouse.compute.match` | visit of one match by one step or group | `step`, `match_key`, `visibility` | `unit_span` (new; no log line) |
| `lakehouse.dbt.model` | dbt model, per dbt build | `model`, `card` (when the model has a card), `state` | `record_span` (new; explicit times) |

- `lakehouse.run.compute` (one per layer) stays and is the parent of the step spans.
- None of the new spans carries `execution_context` or `flavour`. Only `lakehouse.run` carries them, as today, so
  only the run is priced (anti-goal 6).
- A visit span writes no log line, because the `"compute match"` line of each member already records the visit.
- The driver writes the `"compute match"` lines of a visit before it ends the visit span, so those lines carry the
  visit's span id (B11).
- A failed visit sets the status of its span to error.
- `visibility` is the match's visibility when the step runs. It comes from the driver's existing lookup
  (`_match_visibility`, §3): a canonical match that has a private record is `private`, and a match with no row is
  `private` (fail closed).
- `lakehouse.dbt.model` spans are made after each dbt build from dbt's `run_results.json`, with the start and end
  times that dbt recorded. `lakehouse.run.dbt` stays and is their parent.
- A match that a step did not reach (`deferred`) has no span. The step totals carry the count (B3).

**B3. Span events.**

| Event (new) | On span | One per | Attributes |
|---|---|---|---|
| `lakehouse.compute.result` | `lakehouse.compute.match` | card, for this match | `card`, `outcome`, `rows`, `check_ms`, `build_ms`, `score_ms`, `write_ms`, and `error_type` for a failed visit |
| `lakehouse.compute.count` | `lakehouse.compute.match` | card, kind and reason, for this match | `card`, `kind`, `reason`, `items` |
| `lakehouse.compute.summary` | `lakehouse.compute.step` | card, for this step run | `card`, `matches`, `rows`, `empty_matches`, `failed_matches`, `deferred_matches`, `code_digest` |

- `outcome` is one of `written`, `done` (the skip key matched), `empty`, `failed`, `abandoned` (the hard deadline or
  a stop ended the scorer; the match counts as deferred).
- **The time split.** `check_ms` is the card's skip-key check; `build_ms` is the input build (frames or converter
  input); `score_ms` is the scorer; `write_ms` is the bronze write.
- **A shared build is split.** In a step group one frame build serves several cards. The driver splits its time
  equally among the member cards that used it in that visit. So the four times of a card add up to that card's own
  **process time** for the visit, and the sum over the cards of a group equals the group's real work.
- The `result` and `summary` events hold exactly what the `"compute match"` and `"compute step"` log lines hold
  today, plus the time split.
- `error_type` is the class name of the exception. The message stays in `ops_errors`, where it is already scrubbed
  for a private match.
- `code_digest` is the digest of the code that the card's skip key uses. Together with the library versions it shows
  why a night recomputes everything.

**B4. Item counts.** `kind` is one of four values:

| Kind | Meaning | Reasons (a closed list per card, documented on the card) |
|---|---|---|
| `input` | What the card read: events (SPADL), actions (line_breaking), frames (pitch_control), team-frames (shape_graphs). | none |
| `excluded` | Input that the method leaves out by design. It is not a defect. | SPADL: `excluded_event`; idsse also `pre_kickoff`. line_breaking: `outside_frame_coverage`. |
| `rejected` | Input that the card could not use. A limit on the page watches this share (§6 C4). | SPADL: `unrecognized_event`; idsse also `unparseable_time`, `incomparable_time`. line_breaking: `unlinked_action`. shape_graphs: `too_few_players`, `degenerate`, `direction_unresolved`. |
| `warning` | Library warnings raised during the card's work. | the warning's class name |

- The counter is `lakehouse.compute.items`, with the attributes `card`, `kind` and `reason`.
- The driver catches library warnings around each match visit and counts them by class. Inside the visit the
  warning filter is `always`, because Python's default filter shows a warning only once per code location, and a
  count needs every one. The driver writes one log line per class per step with the count. Telemetry holds the class
  name and the count, never the message text. The existing filter for the one expected `validate_spadl` warning
  stays.

**B5. Where the code lives.** Only infra modules emit telemetry: `telemetry.py`, `compute/base.py` (the per-match
driver) and one new infra module for the visit recorder, listed in `INFRA_MODULES` with its reason. The driver gives
each step a recorder for the current visit. A digested module calls only two stable recorder methods: a timing
context (`phase`) and a count (`count`).

- Reason: the code digest is part of every match's skip key, so telemetry logic inside a digested module would
  force a full recompute whenever it changes.
- A test reads the module lists that the skip keys digest (§3) and fails if a listed module imports
  `lakehouse.telemetry`. It reads the lists themselves, so it cannot go stale.
- `compute/tracking_steps.py` is digested, and this cycle changes it (the recorder calls). That re-keys every
  tracking match once, which this cycle does anyway. The checkpoint call of B7 is in `compute/base.py`, which is
  infra, so moving it re-keys nothing.
- With telemetry off, the recorder still times and counts for the log lines, and emits nothing.

**B6. Registered names and seam functions (ADR-009 amendment).** Never renamed after this cycle.

- Spans: `lakehouse.compute.step`, `lakehouse.compute.match`, `lakehouse.dbt.model`.
- Events (a new registry, `EventName`): `lakehouse.compute.result`, `lakehouse.compute.count`,
  `lakehouse.compute.summary`.
- Metric (a new registry, `MetricName`): `lakehouse.compute.items`.
- Attributes: `lakehouse.card`, `lakehouse.step`, `lakehouse.model`, `lakehouse.outcome`, `lakehouse.kind`,
  `lakehouse.reason`, `lakehouse.items`, `lakehouse.matches`, `lakehouse.empty_matches`, `lakehouse.failed_matches`,
  `lakehouse.deferred_matches`, `lakehouse.check_ms`, `lakehouse.build_ms`, `lakehouse.score_ms`,
  `lakehouse.write_ms`, `lakehouse.backend`, `lakehouse.library_versions`, `lakehouse.error_type`,
  `lakehouse.code_digest`. Every value is a string or an integer.
- Resource attributes (a new registry): `service.name`, `service.version`, `lakehouse.platform`,
  `lakehouse.platform_source`, `lakehouse.instance_type`, `lakehouse.cpu_count`, and the standard names `host.arch`,
  `host.cpu.model.name` and `os.type` (B12).
- Seam functions. Existing: `step_span` (a span and one log line), `record_skipped`. New: `unit_span` (a span and no
  log line), `record_span` (a finished span with an explicit start and end, and one log line), an `event` method on
  the object that `step_span` and `unit_span` yield, and `count_items` for the counter.
- The guards of ADR-009 extend to all of them: a literal registered name at every call site; no span, event or
  instrument made outside `lakehouse.telemetry`; every registered name used.

**B7. The store: three lake tables [call].** The run writes the calc-layer telemetry into the catalog:

| Table | One row per | From |
|---|---|---|
| `ops_card_matches` | run × card × match | `lakehouse.compute.result` events with their visit span |
| `ops_card_counts` | run × card × match × kind × reason | `lakehouse.compute.count` events |
| `ops_card_runs` | finished card unit: a card's part of one step run, or one dbt model build | `lakehouse.compute.summary` events with their step span; `lakehouse.dbt.model` spans |

- **Why tables, not only the per-run object.** The page needs each card's last run, a 30-day cost and a freshness
  age, so it reads many runs. One query on a small table gives that. Reading 30 per-run objects over the network
  does not fit the page budget (3 s first load, 500 ms cached). The tables are append-only, and the run-end
  maintenance merges their files like those of the other non-bronze tables.
- **Size.** One result row per card per visited match per run. For M matches of which T have tracking, a night
  adds about M + 3T rows to `ops_card_matches`: 364 on the present HF lake, about 4,000 on a lake of 1,000 tracking
  matches (about 1.5 million a year). No row is pruned in this cycle.
- **How the rows get there.** The exporter gains a second sink. It buffers one row for each `result`, `count` and
  `summary` event and each `lakehouse.dbt.model` span. The three new span kinds go to this sink only (B8).
- **The drain rule.** The run drains the buffer into the three tables before every catalog publish of the run (each
  in-run checkpoint and the run end).
- **The checkpoint moves to the end of the visit.** Today a checkpoint can publish inside a visit, between the two
  members of a group. In this cycle the driver asks for a checkpoint only after the visit span has ended: once for
  each member that the visit wrote, so the count of pending units is the same as today. So a publish never splits a
  visit, and the buffer then holds the rows of every finished visit.
- **What a published version holds.** For every match visit that ended before the publish: its results and its
  `ops_card_matches` and `ops_card_counts` rows, together. For a step that is still running: no `ops_card_runs` row
  yet, because that row is written when the step ends.
- **A killed job.** It loses the unpublished rows together with the unpublished results, which the next run redoes.
  Its published visits keep their rows. Its last step has match rows and no `ops_card_runs` row; the read model shows
  that card's run as `interrupted` once the run's lease has ended (B10). Nothing is silent, and the per-match times
  that the calibration needs are kept.
- **Run context.** `ops_card_runs` rows hold the `platform` and its source, the `instance_type`, the processor
  (model name, architecture, operating system, CPU count), the `service_version`, the code digest, the dated hourly
  rate and the rate-table date. All but the code digest and the rate come from the run's resource (B12), not from a
  span attribute.
- **Trace context.** `ops_card_matches` rows hold the `trace_id` and the `span_id` of their visit span, and the
  `error_type` of a failed visit.
- The tables are in the run-history table list, so they exist (empty) before the first dbt build.
- **Privacy.** The rows hold match keys, a visibility, counts, names and times: no data value. The three tables and
  the page are operator-only in this cycle (§6 C7).

**B8. The per-run objects.**

- **No schema change and no new content.** The three new span kinds do not go to `runs/observability/{run_id}.json`.
  `TaskRow` does not change. So the Monitoring and Runs pages show the same steps, the spend line still reads the one
  priced row of `lakehouse.run`, and an older Space can read an object that this cycle's Job wrote.
- **The steps object keeps its write pattern.** `ObservabilityWriter` writes the object on every span, as today.
  No span of the compute match loop reaches it, so that loop adds nothing to it.
- **The log object holds lines inside the compute match loop only (ADR-012 amendment).** Today `_LogCollector`
  rewrites the whole object on every line, so the bytes grow with the square of the line count. The lines of the
  match visits are the part that grows with the lake (§3), and this cycle adds steps. The rule:
  - Outside the loop a line is written when it arrives, as today. So during ingest, dbt, maintenance and the commit
    the object is never behind, however long a step is.
  - Inside the loop (`run_per_match_group`) the collector holds every line. The loop ticks after each match visit
    and at each in-match stop check. A tick writes the object when the oldest held line is older than the interval,
    and writes nothing otherwise.
  - A catalog publish inside the loop (B7) writes the held lines first. So each visit that a published version shows
    has its lines in the log object (B11).
  - Leaving the loop writes the held lines, also when the loop ends with an error.
- **The bound.** The interval is one constant; the plan sets it from a measurement. A line of the loop is written at
  most one interval plus the time between two ticks after it arrives, and that time is at most one match visit. A
  killed job's log object misses at most those lines. Every other line, and every step on the Runs page, is written
  when it arrives.
- **Threads.** There is no timer thread. Each write holds the whole object and runs under the log handler's lock, as
  today. So two writes cannot overlap, and a later write never loses a line. The run's thread makes every write but
  one kind that exists today: the lease heartbeat's warning (§3). Outside the loop that line is written from the
  heartbeat thread.
- **No digested module changes for the ticks.** The in-match tick comes through the stop check that the run gives to
  the compute control. With no collector installed (telemetry off), a tick does nothing.

**B9. Failure rule.** Telemetry never fails a run and is never silent. A failed drain, or a failed write of a
per-run object, is recorded as one `ops_errors` warning of kind `telemetry_failed` and one log line, and the run goes
on. Results are never withheld because their telemetry could not be written.

- A failed write of a per-run object only marks its writer. The next write retries it, because every write holds the
  whole object. The run end retries once more.
- The run's thread records the warning at its next drain (B7) or at the run end, once per object and run. So no
  other thread writes to the catalog, and the log handler never logs from inside itself.
- Both objects are also written after the run's last catalog publish (for example the line `"lease released"` and
  the row of `lakehouse.run`). The run does not write to the catalog after that publish. So a write that fails then
  has no `ops_errors` row: its warning is one log line on stdout only.

**B10. The read model.** Two gold views with enforced contracts and documented columns (observability spec §10).
They are views, so they need no build after the compute.

- `fct_workflow_matches` (run × card × match): the `ops_card_matches` rows with the card's process time.
- `fct_workflow_runs` (run × card):
  - from `ops_card_matches`: the matches by outcome, the rows, the sums of the four times, the process time, and the
    seconds of the first `written` match with the median and the 90th percentile of the `written` matches;
  - from `ops_card_counts`: the item sums by kind and reason;
  - from `ops_card_runs`: the deferred count, the backend, the library versions, the start time, the run context.
    A dbt card with more than one model build in the run gets one row: the sum of the build times, the first start
    time, the number of builds, and the state `failed` if any build failed.
  - `state` is one of `ok`, `partial` (deferred matches), `failed` (a failed match or a failed build) or `open`
    (match rows and no `ops_card_runs` row).
  - it compares each run of a card with the card's previous run: library versions, backend, platform, instance
    type, processor, service version and code digest, with a flag for each that changed.
- **Running or interrupted.** An `open` card run is one of two things, and the view cannot tell them apart: the step
  of a live run that has published a checkpoint (the normal case every night), or the last step of a killed job. The
  progress object cannot tell either, because a killed job leaves it at `running` (§3). The service reads the lease.
  The card run is `running` while its run holds a live lease, and `interrupted` when that lease is released or
  expired. So a killed job reads `running` for at most the lease time (10 minutes plus the 2-minute grace) and then
  `interrupted`. `RunService.history()` uses the same rule, so the Runs page no longer shows a killed run as
  `running` for ever [call].
- **The card cost [owner: "shared per card by time"].** For a compute card: the dated hourly rate × the card's process
  time in the run. It is `0` on the `local` platform, and `null` with a stated reason for an unknown instance type, a
  running step or an interrupted step. Process times of compute cards do not overlap (the driver works on one match at
  a time, and a shared build is split), so the sum over the compute cards is at most the run's spend. View, mart and
  source cards are not priced: their time is a part of the run's dbt or ingestion step, and the page says so.
- This adds a per-card share to observability spec §7.3. The run's spend is unchanged: one figure, from the
  `lakehouse.run` span, on the Monitoring page.

**B11. What OpenTelemetry adds over v1 [owner 2026-11-24].** v1 had totals per workflow, collected after the fact.
A trace model gives more. This cycle uses it as follows:

| What OpenTelemetry gives | What this cycle does with it | Left for the Collector cycle |
|---|---|---|
| One trace per run, with a start and a duration for every unit of work | A run timeline on the page: every step of the run and every card on one time axis (§6 C3). | Trace viewers. |
| A span per match visit, with a time split | Distributions per card and run (median, 90th percentile, slowest matches) and their trend over runs (§6 C4). v1 had one total per run. | — |
| Trace context in every log record | Each stored visit keeps its `trace_id` and `span_id`, so the page shows the log lines of one slow or failed match (§6 C4). | Log search across runs. |
| A resource and attributes that describe the producer | "What changed": the platform, instance type, processor, service version, library versions, backend and code digest of each card run, compared with the previous run (B10, §6 C4). It explains a night that recomputes everything, and a run that is slower on another machine. | — |
| A span status and a typed error | Failures by error type per card (§6 C4). | Alert routing. |
| Facts stored per match and per run | A regression watch: each compute card has limits on its skip-check time, its compute time per match and its rejected share. The run checks them at its end and records a breach as a warning (B13). | Alerts from the counter. |
| Standard names and one model for all signals | The resource uses the standard attribute names where one exists (B12). The same signals go to a Collector later with no change to the run. | The Collector, dashboards, context across processes. |

**B12. Platform, instance type and processor [owner 2026-11-24].** Telemetry names the place of a run in generic
terms.

- `platform` is where the run executes. The values today are `local` and `hf_jobs`. `instance_type` is the machine
  class on that platform: today an HF Jobs flavour such as `cpu-basic`, and empty on `local`. A new platform is a new
  value, not a schema change.
- **One resolver** gives them, in this order:
  1. The platform's own markers. A process with `HF_JOB_ID` runs on `hf_jobs`, and `HF_JOB_FLAVOR` is its instance
     type (§3). The markers win, so a wrong key cannot hide where a run executes. The probe read variable names
     only; R7 states the assumed form of the value and how the plan checks it.
  2. The two present keys (§3), when there is no marker: `LAKEHOUSE_EXECUTION_CONTEXT` (`local`, or `hf_job` for
     `hf_jobs`) and `LAKEHOUSE_HF_FLAVOUR` (the instance type). ADR-012 names them; this cycle adds no new key.
  3. No marker and no key: `local` [owner: "Local default is fine"].
- **A default is visible.** The resolver also gives the source: `detected`, `key` or `default`. The `lakehouse.run`
  log line holds it, and the page shows a default as a default.
- **Processor [owner: "log processor if possible"].** Local machines differ, so the run records what it runs on, as
  far as the operating system tells it: the architecture, the processor's model name (from the operating system; it
  is absent where the system gives none), the operating system type, and the number of CPUs the process may use. That
  number is the platform's allowance where it gives one (HF Jobs: `CPU_CORES`, R7), else the count the system
  reports. §3 shows why the system's count is not enough on HF Jobs.
- **Where they live.** They are resource attributes of the run's tracer provider (B6), with `service.name`
  (`lakehouse`) and `service.version` (the installed version). So every span of the run carries them once, in the
  standard place.
- **Only registered resource attributes are stored.** An operator can add resource attributes with the standard
  `OTEL_RESOURCE_ATTRIBUTES` variable. Those go to a Collector later. The run never stores them in the lake and no
  page shows them, so they cannot pass the registry or the privacy rule of ADR-009.
- **The defect of §3 is fixed here.** The resolver feeds the `execution_context` and the `flavour` of the
  `lakehouse.run` span. Their names and values do not change (ADR-009): `local` for the platform `local`, `hf_job`
  for the platform `hf_jobs`, and the instance type as the flavour. So the per-run object reads as before, an old
  object still loads, and the Monitoring spend line is right for an HF run. The scheduled job needs no new key.
- **One rate table.** The present table becomes one dated table keyed by platform and instance type. `run_cost` keeps
  its signature and its result for every input it accepts today, and reads that table through the mapping above. The
  run's spend and the card cost read the same row.
- The card tables and the page use `platform`, `instance_type` and the processor only.

**B13. The limit check at the run end [call].** After the last compute layer the run compares each compute card's
run with the limits that the card declares (§6 C5): the rejected share by reason, the median skip-check time of the
`done` matches and the median process time of the `written` matches. A breach is one `ops_errors` warning of kind
`quality_limit` with the card, the measure, the value and the limit. It never fails the run (B9). The page shows the
same breach from the stored rows.

- **A timing limit is a factor over a baseline.** The baseline is the median of the same measure over the card's
  **comparable** earlier runs: the same platform, instance type, backend, library versions and code digest, and on a
  platform with no instance type (`local`) also the same processor. It uses at most the last 7 comparable runs, and
  only runs with at least 5 matches of that kind.
- **Why the processor counts on `local` only.** Where a platform has an instance type, that is the machine class, and
  the host's processor model can change between nights with no change of ours. If the model were part of the rule
  there, a card could stay at "no baseline yet". On `local` the processor is the only sign of the machine. The
  processor is in "what changed" on every platform (B10), so a slower night on another host model is explained.
- **No baseline, no check.** With fewer than 3 comparable runs the run makes no timing check for that card, and the
  page shows "no baseline yet" with the count. So the first runs of a card, and the first runs after a change of
  code, library, backend, platform or instance type (on `local`: of the machine), raise no false breach.
- **No value, no check.** A run with fewer than 5 matches of a kind has no value for that measure (for example a
  night that recomputes everything has no `done` match). The page shows "no value this run".
- The rejected-share limits need no baseline. They are checked in every run that read input.

## 6. Part C — the AI/ML Workflows page

The page is built through the UI template, and the template design is the bar for its look and its layout
(`docs/specs/2026-10-29-v2-ops-ui-template-design.md`, with its amendment of 2026-11-28; Amendment 1 of this document,
§20).

**C1. Service.** A new typed `WorkflowService` in the services layer reads the two views and the run history, and
returns one typed record per card. The page holds no query. Sums and counts (the 30-day cost, the mean per run, the
stats bar) are computed in SQL over the whole window, never over a capped row list. Lists are capped (the last runs
of a card: 30; the matches of one run of a card: 500), and a list that the cap cut says so.

**C2. Which card gets which facts.**

| Card type | Cards | Run facts from |
|---|---|---|
| compute | the five SPADL cards, `pitch_control`, `shape_graphs`, `line_breaking` | `fct_workflow_runs`, `fct_workflow_matches` |
| view and mart | `fct_actions`, `fct_tracking_metrics` | `fct_workflow_runs` (the dbt model spans) |
| source, built by dbt | `fct_tracking_frames`, `fct_tracking_ball` | `fct_workflow_runs` (the dbt model spans) |
| source, event bronze | `gradientsports_events`, `idsse_events`, `skillcorner_dynamic_events`, `statsbomb_events`, `wyscout_events` | run history `ops_module_runs` of the provider's modules |
| sink | `publish` | none: it is planned. The page says "planned", never an empty value. |

**C3. The dashboard, from v1.**

- **Stats bar:** total workflows with the count per type; freshness (fresh, stale, never run); the compute cost over
  30 days as a dated estimate; the last full run (the newest run in which every active compute card ended with no
  failed and no deferred match); the median first-match time; the number of limits breached in the last run.
- **Filters:** type, lifecycle status, freshness.
- **Graph:** the present SVG, with each node marked by its last-run state and freshness. It stays a static SVG with
  no script [call]: the content security policy blocks external hosts (`ui/pages/_workflows_dag.py`), and a click
  would need script inside the content frame. This differs from v1, whose graph opened the detail on a click; in v2
  the card selector opens it (C4).
- **Run timeline [owner, B11]:** a static SVG of the last run: one bar for each step of the run (from the per-run
  object) and for each card (from `ops_card_runs`), on one time axis, coloured by state.
- **Table columns:**

| v1 column | v2 value |
|---|---|
| Name | the card name, with its lifecycle status when it is not `active` |
| Type | source, compute, view, mart, sink |
| Runtime | "Platform": the platform, the instance type and the processor of the card's last run; a platform that is a default is marked |
| Trigger | `schedule`, `button` or `cli` of that run |
| Status | the last run's state for the card: ok, partial, failed, running, interrupted, not run |
| Last Run | the start time of the card's last run |
| Cold Start **[call]** | "First match": the seconds of the first match the card wrote in that run |
| Guard Duration | the sum of `check_ms`: time spent on skip checks |
| Workflow Duration | the sum of build, score and write time |
| Entities | matches by outcome: written, done, empty, failed, deferred |
| Cost (30d) | the sum of the card's cost estimates over 30 days; "not priced" for a card that is not a compute card |
| Avg/Run | the mean cost estimate per run |
| Freshness | the age of the last run with no failed match, against the card's limit |

  The table keeps a Note column, so D10 item 3 still holds for any card that is marked later. The help text of
  "First match" says what it includes: the numba compile for the first card of the process that uses numba, and warm
  caches for a card that runs later.

**C4. The detail view, from v1.** A card selector opens it (the pattern of the Runs page). Eight sections:

1. **Overview** — the card's name, type, lifecycle status, note and description.
2. **Data Flow** — its input and output tables and views.
3. **Execution** — layer, backend, library versions, platform and instance type of the last run, the `compute.*`
   budget in force, and the last runs (start, duration, matches by outcome, state) with the first, median and
   90th-percentile match time. One static SVG shows the distribution of the match times of the last run, and one
   shows the trend of the medians over the last runs. Each run shows what changed since the card's previous run.
4. **Monitoring** — each measure the card declares, with its latest value and its limits: the rejected share by
   reason, the excluded share, warnings by class, the two timing limits and the freshness limit, and each breach. It
   lists the failed visits by error type, the slowest visits, and the matches that had rejected items. A visit
   selector shows the log lines of one visit, read from the run's log object by span id.
5. **Cost Transparency** — the cost estimate per run, the 30-day sum, the mean, the rate and the rate-table date.
   The page states that the figure is the card's process time at a dated rate, not billed cost, and that the run's
   whole spend is on the Monitoring page.
6. **Academic Provenance** — the card's references.
7. **Dependencies** — the cards it reads and the cards that read it.
8. **Idempotency & Source Code** — the skip-key rule of the card, its module path and its test path, as text.

**C5. The card model grows.** `WorkflowCard` gains typed optional fields for what the detail view shows:
`description`, `references` (citation and role), `monitoring` (the quality measures and the two timing measures with
their limits, and the freshness limit in hours), `idempotency` and `source` (module and test paths). A test fails a
`compute` card that lacks a description, an idempotency text or a source path. References are copied from the v1 card
of the same method or from the silly-kicks ADR, and checked against that source; a card with no recorded reference
says so.

**C6. Limits come from measurements.** A quality limit or a freshness limit in a card is set from a number
measured on the two lakes in this cycle, and the card names the measurement. No limit is a guess.

**C7. Access [call].** No change: the page stays operator-only, as it is today. *Corrected by Amendment 1 (O16):*
`ops_card_matches.visibility` is the visibility of the match at the time of the visit, a copy that no code updates.
A later public view that decides who may see a row takes the visibility from `ops_matches` (S1), never from that
copy. A public view is a change of the owner-approved access map (observability spec §6.3) and is not part of this
cycle.

**C8. UI rules.** Every value is readable without outside knowledge: each column and each stat has help text with its
unit and its good direction. A missing value shows why it is missing ("not run", "planned", "not priced", "running",
"interrupted", "no telemetry for this run"), never a blank or a zero. No raw key reaches the page: the match list of a
card shows the match label from `dim_matches`.

## 7. Recompute, backfill and calibration

**R1. Order on each lake.** Deploy, then run. The library version in the skip key makes every step recompute every
match. No lake is emptied: bronze does not change, and each compute table is replaced match by match.

**R2. The Mac lake first.** It has all five providers and 169 tracking matches (the 2026-11-23 recompute). Its run
is the real-scale test of this cycle and gives the measurements for A4, A6, A7, C6 and A10. `lakehouse run` repeats
until no card reports a deferred match.

**R3. The HF lake.** 91 matches. Before the first run with the two scorers, a one-off read-only profile job on
`cpu-basic` measures pitch_control and shape_graphs on the largest match per provider. From it the plan computes
the number of nights of backfill at the present window and reports it to the owner **[open O1]**. The nightly runs
then resume across nights, as designed (ADR-017 item 6).

**R4. Re-calibration.** With the two scorers back, ADR-017 item 5 requires the pre-check segment in
`finish_reserve`, and `worst_match_seconds` must cover the slowest match of any card. The plan sets the `compute.*`
values with a margin of 25 % or more, **from `fct_workflow_matches` and `fct_workflow_runs`**, sets them on the HF
config, and updates the defaults, `deploy.md` and ADR-017. Reading the lake and not the job log is the acceptance
test of goal G6.

**The budget and the job's own limit [call].** `budget_seconds` plus `startup_allowance_seconds` must stay within the
job's timeout (ADR-017). Today only a unit test compares the defaults with the timeout that `deploy.md` names. HF
Jobs gives a job its limit (`HF_JOB_TIMEOUT`, §3). So at its start a run compares the two:

- no limit is given (a `local` run): no check, and nothing is recorded;
- the budget fits: no change;
- the budget does not fit: the run uses the limit less the startup allowance as its budget, and records one
  `ops_errors` warning of kind `compute_budget` with both values. So the run still stops at its own deadline and is
  not killed, which is the reason for that deadline (`compute/control.py`). The deadlines of each layer follow the
  smaller budget. When no time is left, the compute starts no match and reports the matches as deferred, as it does
  at a deadline today;
- the value has another form than R7 states: one warning of the same kind, and the run keeps its configured budget.

A run that reads a limit writes one log line with the limit, the configured budget and the budget in force.

**R5. Rollback.** The rollback is a redeploy of the Job image and the Space code from `d91cabec`. The lake then
holds results keyed by 4.145.0, a `spadl_actions` table with one more column, and three more tables. The per-run
objects have the old schema (B8). The plan rehearses the rollback on the Mac before the HF deploy: the old run code
must end `ok` on a lake that the new code wrote, and the old web app must render the Monitoring, Runs and Workflows
pages on it. If either fails, the plan states the real rollback steps before any HF deploy. After a rollback
the old code prices an HF run as local again, as it does today (§3); the rollback steps say so.

**R6. Who runs the HF steps.** The author session runs the HF steps of this cycle itself, once the owner has approved
the plan that names them (owner ruling 2026-11-24 for the last cycle: "Do not make me do this for you, you have full
context on how to. Proceed"). That covers the read-only one-off jobs (the value job of R7 and the profile job of R3)
and the deploy. A step that changes the lake's configuration or the schedule is named in the plan for the owner's go.

**R7. The values of the platform's variables.** The probe read variable names only (§3). This document assumes these
forms:

- `HF_JOB_FLAVOR` is the flavour name that the deploy passes and the rate table uses (`cpu-basic`);
- `HF_JOB_TIMEOUT` is whole seconds, as the deploy passes it (`--timeout 21600`);
- `CPU_CORES` is a whole number of CPUs.

The plan's first HF step reads the three values with one read-only job (R6). If a value has another form, the plan
stops there, and this document is amended before any code reads that value. At run time a value of another form is
not guessed: an instance type that the rate table does not hold gives a cost error, as today; R4 covers the limit;
and the CPU count is then the count that the system reports.

## 8. Verification

Each item is a named test or a recorded measurement in the plan. Each new guard is seen failing first.

1. No private silly-kicks import in `lakehouse.compute` (A3).
2. `numba_active()` on the public API; a missing numba raises (A2).
3. Each adapter change: a unit test on the adapter input (required columns present, old columns gone) and the real
   converter run on the repository fixtures (A4).
4. idsse parity, action for action, with the silly-kicks parser path on every public idsse match: type, result, body
   part, period, time, coordinates, player and team. The 18 to 27 figure is gone (A4, G2).
5. Gradient Sports on the Mac lake: the action clock gap of the last cycle (median 0.8 s) is gone, measured the
   same way (A4, G2).
6. SkillCorner and Gradient Sports time spot checks against bronze (A9).
7. pitch_control batch against the per-frame call, bit-identical, on real matches; `should_stop` between waves
   abandons with no partial write (A6).
8. shape_graphs: the `ok` share and the reason counts per provider; `direction_unresolved` is 0 (A7).
9. The D10 edge rule and the card-to-registry test pass with every card `active` (A8).
10. The budget file of A10, with each old and new value.
11. Seam guards: every new span, event, metric and attribute name is registered, literal at its call site and
    used; no module on a digested list imports the seam (B5, B6).
12. One result event per card per visited match, and one summary event per card per step run, equal to the log
    lines of the same run (B3).
13. Item counts: over a run with two or more in-run publishes, a card's `ops_card_counts` sums equal the
    `ConversionReport`, the `DflPeriodReport`, the link report and the shape-graph source counts of the same
    matches. The counter totals, read with an in-memory reader, equal the same sums. A library warning that is
    raised twice from one code location in one visit counts twice (B4).
14. The drain rule (B7), for a single step and for a step group:
    - a checkpoint is never taken inside a visit, so both members of a group are in the same version;
    - a version published during a step holds, for each finished visit, its results and its rows;
    - a run killed after such a publish leaves match rows and no `ops_card_runs` row, and `fct_workflow_runs` shows
      the card's run as `open`;
    - a page read during a live run, after such a publish, shows the card's run as `running`; when the lease has
      ended with no end row, it shows `interrupted`. The Runs page shows the same. The test reads through the
      Space's storage (the HF token only), which must be able to read the lease state.
15. A failing drain records `telemetry_failed` and the run ends `ok` with its results (B9).
16. The two per-run objects, for a calc run on the `local` platform (item 23 covers an HF run):
    - the steps object: its schema, its priced-row count (one), its number of writes and the Monitoring spend line
      are the same as before this cycle;
    - a log line that arrives outside the compute match loop is in the log object at once, with no tick, also when a
      long quiet step follows it (for example a dbt build);
    - inside the loop: after one line, and then ticks over a period longer than the interval, the object holds that
      line; a tick with nothing held writes nothing; a catalog publish writes the held lines first; leaving the loop
      writes them, also after an error;
    - the number of writes of the log object in a match loop of N matches is at most the loop's time over the
      interval, plus the catalog publishes in the loop, plus one. It does not grow with N;
    - a failed write is retried by the next write, and the run's thread records its warning once; a write that fails
      after the run's last catalog publish gives the log line only, and the run makes no catalog write for it
      (B8, B9).
17. `fct_workflow_runs` and `fct_workflow_matches`: contract tests; their sums equal the source tables; a dbt card
    with two model builds in one run gets one row with the sum (B10).
18. The card cost: on a run with a step group, the sum of the compute cards' process times is at most the wall
    time of the compute spans, and the sum of their costs is at most the run's spend (B10).
19. The page: every column of C3 and every section of C4 renders from a seeded lake; a missing value shows its
    reason; a 30-day sum over more rows than a list cap is exact; the page render stays inside the budget (3 s first
    load, 500 ms cached) on the HF Space (C1, C8).
20. The rollback rehearsal of R5.
21. The real-scale runs of R2 and R3 end `ok` with no `compute_failed`; the page on the ops Space shows them.
22. The static gate, the full test tier on the Mac, and the live HF tier where the owner launches it.
23. Platform (B12): the resolver's result and source for an HF Job's markers (also when a key says otherwise),
    for the present keys with no marker, and for neither (`local`, source `default`); the registered resource
    attributes on an exported span, and no unregistered one in a stored row. On the HF lake, a scheduled run's card
    rows show `hf_jobs`, the flavour as the instance type and a processor; the run's spend on the Monitoring page is
    the rate × the run's hours with no cost error; and the card cost uses the same rate row. `run_cost` returns the
    same result as today for every input it accepts today.
24. Trace to logs (B11): the `trace_id` and the `span_id` of a stored visit equal those of the `"compute match"`
    log lines of that visit, and the page shows those lines for a selected visit.
25. A failed visit has the span status error and an `error_type`, and the page lists it (B3).
26. What changed (B10): a run after a library, code or platform change carries the right flags; a run with no
    change carries none.
27. The limit check (B13): a seeded breach records one `quality_limit` warning and the run ends `ok`; a run inside
    its limits records none; a slower run after a change of instance type, or on `local` after a change of
    processor, records none and shows "no baseline yet"; on a platform with an instance type, a change of the
    processor model alone keeps the baseline and is flagged in "what changed"; a run with no `done` match makes no
    skip-check comparison.
28. The timeline, distribution and trend SVG builders are pure functions with unit tests; their output has no
    script and no external asset (C3, C4).
29. The budget rule of R4, with an injected limit: no limit gives no check and no record; a budget that fits is not
    changed; a budget that does not fit becomes the limit less the startup allowance, with one `compute_budget`
    warning that names both values, and the layer deadlines follow it; with no time left the compute starts no match
    and reports the matches as deferred; a value of another form gives one warning and the configured budget. On the
    HF lake, the log line of a scheduled run shows the limit that the run read and the budget in force.
30. The plan's first HF step (R7) reads the three values, and each has the form that R7 assumes.

## 9. Documents

- ADR-009 amendment: the new span, event, metric, attribute and resource-attribute names, the new registries and the
  new seam functions.
- ADR-012 amendment: the three tables, the drain rule, the write rule of the log object inside the compute match loop,
  the failure rule of both objects, the per-card share of the spend estimate (with observability spec §7.3), the
  platform resolver with the amended OBS-B24 rule, and the key of the rate table.
- ADR-017 amendment: the two scorers back in the default run; the new calibration and where it reads from; the
  budget rule against the job's own limit (R4).
- A new ADR for the calc-layer telemetry model (signals, the card as the unit, the store) and the page's data
  contract.
- The calc-layer spec: D10 closed with the date; D4 replaced by §6 of this document.
- `docs/ops/deploy.md`: the tables, how a run finds its platform, the new calibration values, the rollback steps.
- `v2/AGENTS.md`: one rule for the calc-layer telemetry seam.
- `architecture.dsl` and `architecture.html`: the telemetry path from the run to the page.

## 10. Owner decisions

**Decided** — see the header.

**Open**

- **O1. The HF backfill of the two scorers (a gate inside the plan).** After the `cpu-basic` measurement of R3 the
  plan reports the number of nights. You then choose: let the nightly runs catch up, or run the backfill on a larger
  flavour.

**Decided on 2026-11-25** (the text is as the owner saw it; each answer follows its item)

- **O2. What your approval of this document confirms.** Three things rest on words from the session and not on a
  file, so your approval must cover them:
  - the cost estimate per compute card (B10), which adds to the owner-decided spend model (observability spec §7.3)
    on the strength of "shared per card by time" in the outline you accepted;
  - the additions B11 to B13 as written here, on the strength of "otel requirements look good";
  - the amended OBS-B24 rule (B12): a run with no marker and no key is `local`, shown as a default.

  **Answer (2026-11-25):** the owner approved the document, so the three items are confirmed.
- **O3. The ingest match loop (a scope choice).** The ingest steps write in the same way: five spans and five log
  lines for each newly ingested match, and each of them rewrites a whole object (§3). A nightly run ingests few
  matches, so the cost is in a cold backfill: about 10 writes for each match. Rounds 2 to 4 of this document put
  every item of both objects on one interval. That rule had no bound outside the compute loop (round-4 finding), so
  the rule is now for the compute match loop only (B8). You choose:
  - (a) the ingest match loop keeps its write pattern in this cycle, and the backfill cycle measures and changes it.
    The author recommends this: this cycle does not change ingest, and no cost at backfill scale is measured yet;
  - (b) the ingest match loop gets the same rule in this cycle. The steps object then also holds spans inside that
    loop, and the Runs page of a live ingest is up to one interval plus one match behind.

  **Answer (2026-11-25):** (a), in the owner's words "Backfill cycle".

## 11. Author's calls that the review should test

1. Events on the span path for everything the lake stores, and one counter for the Collector path (B1).
2. Lake tables for the card telemetry (B7), written by the run before each publish, in addition to the per-run
   objects; the checkpoint at the end of a visit.
3. Result events on a visit span, and not one span per card per match (B3).
4. `cross_native` stored in `spadl_actions` (A4).
5. `on_low_coverage="ignore"` kept, with v2's own check (A5).
6. The five event-source cards read run history, not spans (C2).
7. The card cost: the rate × the card's own process time, for compute cards only, with a shared build split (B10).
8. v1 "Cold Start" becomes "First match" (C3). v1 measured the Databricks cold start of a job; v2 has none.
9. The page stays operator-only (C7).
10. The per-run objects keep their schema and content; the new spans go to the tables only (B8).
11. Running or interrupted comes from the lease, and the Runs page uses the same rule (B10).
12. The run checks the card limits at its end and records a breach as a warning (B13).
13. The timeline, the distribution and the trend are static SVG, with no script (C3, C4).
14. The platform values `local` and `hf_jobs`; the present run-span names and values stay, and the resolver feeds
    them (B12).
15. Only the log object changes its write pattern, and only inside the compute match loop: it holds lines there
    and the loop ticks. Everything else is written when it arrives, as today. There is no timer thread (B8).
16. The platform's own markers win over a key, and this cycle adds no new environment key (B12).
17. The baseline of a timing limit: the last 7 comparable runs, at least 3 of them, at least 5 matches each. The
    processor is part of "comparable" on `local` only (B13).
18. The run reduces its compute budget to fit the job's own time limit, and records a warning (R4).
19. A catalog publish inside the compute match loop writes the held log lines first (B8).
20. The forms of the platform's variables are assumed, and the plan's first HF step checks them (R7).

## 12. Definition of done

- G1 to G8 hold, each shown by its item in §8.
- Both lakes are recomputed on 4.145.0, and the page on the ops Space shows the runs.
- The documents of §9 are updated in the cycle commit.
- A/B implementation review approves; the owner approves the commit.

## 13. Dispositions (round 1)

Reviewer A: REQUEST CHANGES, 1 BLOCKING, 7 SHOULD FIX, 8 CONSIDER. Reviewer B: REQUEST CHANGES, 3 SHOULD FIX,
6 CONSIDER. The two reports agree in substance; no finding needed an owner ruling.

| Finding | Severity | Disposition |
|---|---|---|
| CALT-A-01 step spans would be priced as the run | BLOCKING | Fixed. No new span carries `execution_context` or `flavour` (B2); the run context of a card row comes from the drain (B7); the new spans do not go to the object (B8). §8 item 16 checks the priced-row count and the spend line. |
| CALT-A-02 / SKT-B-03 `ops_card_runs` grain, the group split, the multi-build rule, the spend model | SHOULD FIX | Fixed. A shared build is split among the members that used it (B3). `ops_card_runs` holds one row per finished unit, and `fct_workflow_runs` combines them, with the dbt rule stated (B10). The cost is for compute cards only, with a bound and a test (B10, §8 item 18). The header and §9 name observability §7.3 and ADR-012 as amended; the owner's acceptance of "shared per card by time" is quoted in the header. |
| CALT-A-03 / SKT-B-01 the drain cannot hold mid-step | SHOULD FIX | Fixed. The checkpoint moves to the end of the visit; B7 states what a published version holds and what a killed job leaves; the read model has the state `interrupted` (B10). §8 item 14 covers a single step and a group. |
| CALT-A-04 / SKT-B-02 counters have no collection path | SHOULD FIX | Fixed by a change of carrier. The lake store reads count events on the span path, which keep the match (B1, B3, B4). One counter stays for the Collector path; no reader runs in production in this cycle, and a test with an in-memory reader proves the totals (§8 item 13, which runs over two or more publishes). |
| CALT-A-05 the log object has the same quadratic rewrite | SHOULD FIX | Fixed. Both writers flush on an interval (B8). The visit span writes no log line (B2). §8 item 16 bounds both writers. Since round 5 the rule is narrower: the log object holds lines inside the compute match loop only, and the steps object keeps its write pattern, because no span of that loop reaches it (B8). |
| CALT-A-06 the rollback does not cover the Space | SHOULD FIX | Fixed. `TaskRow` and the object do not change (B8), so an old Space reads a new object. R5 and §8 item 20 rehearse the old web app on a lake that the new code wrote. |
| CALT-A-07 the idsse chain skips `shape_events_to_native`; a count range is not a check | SHOULD FIX | Fixed. A4 states the whole chain with the `event_time` form. The acceptance is per-action parity with the silly-kicks parser path, with STOP gates (§8 item 4). |
| CALT-A-08 / SKT-B-06 a row cap can cut the 30-day sums | SHOULD FIX / CONSIDER | Fixed. Sums run in SQL over the window; only lists are capped, and a cut list says so (C1, §8 item 19). |
| CALT-A-C1 the reason given for counters | CONSIDER | Applied. B1 gives the Collector path as the reason for the counter. |
| CALT-A-C2 what "First match" includes; "computed" | CONSIDER | Applied. It is the first `written` match (B10, C3); the help text says what it includes; the detail view shows the median and the 90th percentile (C4). |
| CALT-A-C3 no visibility on `ops_card_matches` | CONSIDER | Applied. The visit span carries `visibility`, and the table stores it (B2, B7, C7). |
| CALT-A-C4 the dbt span has no model name | CONSIDER | Applied. `lakehouse.model` (B2, B6). |
| CALT-A-C5 / SKT-B-05 `excluded_event` counted as rejected | CONSIDER | Applied. `excluded` is its own kind (B4). |
| CALT-A-C6 `backend_report()` is a dict | CONSIDER | Applied. The attribute is the PITCH_CONTROL backend string; the log line carries the whole report (A2). |
| CALT-A-C7 where `"compute backend"` is logged | CONSIDER | Applied (§3). |
| CALT-A-C8 / SKT-B-09 seam functions; `record_skipped` | CONSIDER | Applied. §3 names both openers; B6 adds `unit_span` and `record_span` under the ADR-009 guards. |
| SKT-B-04 labels change for both kinds of team | CONSIDER | Applied (A7). |
| SKT-B-07 the digested lists | CONSIDER | Applied. §3 names the four lists; the B5 test reads them. |
| SKT-B-08 what a killed job's object shows | CONSIDER | Applied (B8). |
| A appendix 23: run history has more tables | imprecise | Applied (§3). |
| B appendix 38: the SkillCorner card id | imprecise | Applied. C2 names the five ids. |
| B on call 6: `fct_tracking_frames` and `fct_tracking_ball` | note | Applied. C2 has a row for the sources that dbt builds. |

**Round 2.** Reviewer A: REQUEST CHANGES, 2 SHOULD FIX, 3 CONSIDER; its eight round-1 findings resolved. Reviewer B:
REQUEST CHANGES, 1 SHOULD FIX; its nine round-1 findings resolved. The two reports agree.

| Finding | Severity | Disposition |
|---|---|---|
| A r2 9 / SKT-B-10 `interrupted` also matches the step in progress of a live run | SHOULD FIX | Fixed. The view's state is `open`; the service tells `running` from `interrupted` by the lease, and says why the progress object cannot (B10). §8 item 14 reads a mid-step version of a live run. |
| A r2 10 the interval flush is a rate limit, not a bound | SHOULD FIX | Fixed. B8 states what starts a flush (since round 4: a tick from the compute driver, not a timer; since round 5: lines are held inside the compute match loop only, where the loop ticks). §8 item 16 tests the lag. |
| A r2 C9 the visibility of a match with no row | CONSIDER | Applied. B2 names the existing fail-closed lookup (§3). |
| A r2 C10 the checkpoint count per visit or per member | CONSIDER | Applied. Once per written member, after the visit (B7). |
| A r2 C11 where the checkpoint call is | CONSIDER | Applied (B5). |
| A r2, outside the round: warnings are shown once per location | note | Applied. The `always` filter inside a visit (B4), and §8 item 13 checks a repeated warning. |
| A r2, could not verify: the words "shared per card by time" | note | Applied. The header says where the words come from, and §10 O2 asks for the owner's explicit confirmation. |
| A r2, could not verify: the raw DFL files | note | Applied. A4 names the raw archive and the rule for a missing file. |

**Owner additions (2026-11-24, after round 1).**

| Requirement | Where |
|---|---|
| "leverage any benefits of introducing open telemetry, which we did not have for v1" | B11 (the list the owner accepted), with B2, B3, B7, B10, B13, C3, C4 and §8 items 24 to 28. |
| "log in slightly more generic terms, like platforms" | B12, with B7, B10, C3 and §8 item 23. It also fixes the defect of §3 (an HF run priced as local). |

**Round 3.** Reviewer A: REQUEST CHANGES, 3 SHOULD FIX, 2 CONSIDER; its round-2 findings resolved. Reviewer B:
REQUEST CHANGES, 1 SHOULD FIX, 2 CONSIDER; its round-2 finding resolved. The two reports agree. Two points went to
the owner (the probe job and the no-key rule); the answers are in the header.

| Finding | Severity | Disposition |
|---|---|---|
| A r3 11 the timer has no ordering or thread rule | SHOULD FIX | Fixed by removing the timer. Every flush runs on the run's own thread, started by an arriving item or by a tick of the compute driver; the run-end flush is the last write (B8). A failed flush is retried when next due and warned once (B9). §8 item 16 checks the lag, an idle tick and the single thread. Round 5 corrects one statement: the lease heartbeat thread can also write a log line, as today, under the handler's lock (B8, B9). |
| A r3 12 / SKT-B-11 the no-key result, the `execution_context` value per platform, the rate table | SHOULD FIX | Fixed. B12 states the resolver's order (markers, keys, default), the source of the result, the value per platform (`hf_job` for `hf_jobs`) and one rate table that `run_cost` reads through that mapping. The owner decided the no-key result ("Local default is fine"), which amends OBS-B24 (header, §10 O2). §8 item 23 asserts each. |
| A r3 13 / SKT-B-12 the baseline is undefined | SHOULD FIX / CONSIDER | Fixed. B13 defines comparable runs, the window (7), the minimum (3 runs, 5 matches), and the two cases with no check. §8 item 27 tests a change of instance type. |
| A r3 C12 `OTEL_RESOURCE_ATTRIBUTES` passes the registry | CONSIDER | Applied. Only registered resource attributes are stored or shown (B12, §8 item 23). |
| A r3 C13 a rollback brings back the $0 price | CONSIDER | Applied. The job needs no new key (the run detects HF Jobs), and R5 states what the old code shows after a rollback. |
| SKT-B-13 who launches the HF jobs | CONSIDER | Applied. R6. The owner approved and the author ran the probe job; its result is in §3. |
| B r3, could not verify: the Space can read the lease | note | Applied. §8 item 14 reads through the Space's storage. |
| A and B r3, could not verify: the owner's acceptance of B11 and B12 | note | Applied. §10 O2 asks for the owner's explicit confirmation. |

**Owner additions (2026-11-24, round 4).**

| Requirement | Where |
|---|---|
| "Local default is fine" | B12 (the no-key result and its visible source), §10 O2. |
| "make sure to log processor if possible, since will differ between macOS, etc" | B12 (processor attributes), B6, B7, B10 ("what changed"), B13 (comparable runs), C3. |

**Round 4.** Reviewer A: APPROVE, 3 CONSIDER; its round-3 findings resolved. Reviewer B: REQUEST CHANGES, 1 SHOULD
FIX, 1 CONSIDER; its round-3 findings resolved. The two reports agree: A's C14 is B's SKT-B-14 at another severity.

| Finding | Severity | Disposition |
|---|---|---|
| SKT-B-14 / A r4 C14 without the timer, the flush bound holds only in the compute layer | SHOULD FIX / CONSIDER | Fixed by a narrower rule. Lines are held only inside the compute match loop, where the loop ticks. Every other line and every step is written when it arrives, as today (B8). §8 item 16 tests a line before a long quiet step. Rounds 2 to 4 had also changed the ingest items, with no bound; the ingest loop is now an owner choice (§10 O3). |
| SKT-B-15 / A r4 C16 the budget check: the form of the value, an absent value, and a warning that does not avoid the kill | CONSIDER | Applied. The run reduces its budget to fit the limit, so it stops at its own deadline (R4). R4 states the cases with no limit and with a value of another form. R7 states the assumed forms and the plan's first HF step, which reads the values. §8 items 29 and 30. |
| A r4 C15 the processor model in "comparable" can keep an HF card at "no baseline yet" | CONSIDER | Applied. The processor is part of "comparable" only on a platform with no instance type. It is flagged in "what changed" on every platform (B13, §8 item 27). |
| A r4, could not verify: "DuckDB chooses 2 threads" | note | Removed. No saved log holds it. §3 now cites the 2 vCPU of the flavour (ADR-017) and the lines of the probe log. |
| A and B r4, could not verify: the values of the platform's variables | note | Applied. R7 and §8 item 30. |
| Author's finding: the lease heartbeat thread can write a log line (`storage/lease.py`) | — | Round 4 said that every flush runs on the run's thread. B8 now states the real rule (the handler's lock, as today). B9 keeps every catalog write on the run's thread. |
| Author's finding: log lines could lag behind a published catalog version | — | A catalog publish inside the loop writes the held lines first (B8, §8 item 16). |

**Round 5.** Reviewer A: APPROVE, 1 CONSIDER; its round-4 notes applied. Reviewer B: APPROVE, no finding; its round-4
findings resolved. Both reviewers confirmed the author's two findings of round 4.

| Finding | Severity | Disposition |
|---|---|---|
| A r5 C17 a write that fails after the last catalog publish cannot reach `ops_errors` | CONSIDER | Applied. B9 states the case: no catalog write after the last publish, and the log line on stdout is the record. §8 item 16 tests it. |
| B r5, outside the round: `v2/pyproject.toml` and `v2/uv.lock` were staged in the tree during the review | note | Not this cycle's code. It was the owner-approved CI fix of pull request #662: Dependabot #650 (`opentelemetry-api` 1.45.2, CVE-2026-126360) merged into `main`, and `main` merged into that branch. |

## 20. Amendment 1 (2026-11-28) — the repair after the owner's look

Status: rev 9 (2026-11-28). Both reviewers approved rev 3 in round 3. Rev 4 added the two decisions that the owner
made on 2026-11-28: C9.6 (reviewer B's form) and O15 (the repair of the read path of the page services, in this
cycle). Rev 5 to rev 8 answered rounds 4 to 7 and the author's finding on the growth of the history. Round 8 on
rev 8: both reviewers approved it, and reviewer A gave two points to consider. Rev 9 applies them: one sentence in
"O15, the tree of the rule", and §20.8. Both reviewers approved rev 9 in round 9. No design point waits for a
decision of the owner. It adds requirements. It removes none.

### 20.1 Why

On 2026-11-28 the owner looked at the Workflows page on the ops Space and rejected it: "something is clearly off,
looks like missing styling, no stats bar or help/context, just dumped as plain text on the page". Then: "we have
existing templates for the UI that must be used". Then: "You need to review everything you did this cycle, not just
the UI. What else did you blatantly fail to do properly, reuse and extend as possible instead of just adding
needlessly duplicated code?"

The cause is in this document. §6 names the content of the v1 page and not the template that builds it. It does not
cite the v2 template design (`2026-10-29-v2-ops-ui-template-design.md`). So the page was built with its layout as
Markdown text in page code. A self-audit and two reviews with one lens (reuse, repeated code, governing designs)
then found more faults of the same kind. The self-audit is
`D:\Development\_handoffs\v2-sk-upgrade-calc-telemetry\2026-11-28-cycle-self-audit.md`. The two reports are
`2026-11-28-v2-sk-upgrade-calc-telemetry-reuse-impl-A.md` and `-B.md` in the reviews folder.

**The owner's decisions (2026-11-28).** "do all of these as recommended in this cycle":

1. `StatCard` and the `stats` field come back into the v2 template, and the help text is required. This is the
   owner decision that Build path 1 of the template design asks for.
2. The v1 table cell classes come back, for Type, Status and Freshness.
3. The detail view is built from the existing v2 `Section` element, one for each section, with no new element.
4. The column help is one new template element, a panel that opens.
5. Every fault of the self-audit is fixed in this cycle before the commit. The fixes of the duration format, the
   UTC time, the money format and the Markdown escape also change the Runs and Monitoring pages.

Two more decisions of the owner (2026-11-28), on the two points that revision 3 left open:

6. C9.6, the owner's words: "1:B". A label with a list under it is a nested `Section` (reviewer B's form).
7. O15, the owner's word: "A". Option A, as the author put it to the owner: "repair the shared read path in this
   cycle. One kept reader serves all page services, as the ingestion design says. I then measure in HF. If Workflows
   holds 500 ms without my extra cache, I delete that cache."

### 20.2 The governing designs of this cycle

Task 29 of the plan reads every design of this table before any code and records what it found. A design that the
code no longer follows is corrected in the cycle commit (§20.6).

| Design | What this cycle touches | The rule that binds |
|---|---|---|
| `2026-10-29-v2-ops-ui-template-design.md` | the Workflows page; the template | A page is a `PageConfig`. The template holds all structure and all CSS classes. A page that does not match the v1 layout fails. §20.3 amends it. |
| `2026-10-28-v2-page-state-binding-design.md` | the bound variables of the page | A page module owns its bound state. The sidebar binds the default scope only. |
| ADR-008, ADR-013, ADR-015, ADR-016 | the page, its controls, its content frames | One shared change callback, found by name in the default module. A content frame holds no match identity on a page that is open to the public. |
| ADR-009 | the span, event, metric and attribute names | A name is in the register and is a string literal at its call site. `tests/unit/test_skeleton.py` holds both. |
| ADR-012, `2026-10-28-v2-observability-ops-design.md` §7.3 | the three card tables; the run spend and the card cost | The drain rule. The cost rule and its text. §20.6 amends the text. |
| ADR-017 | the compute settings; the code digest | A change in a digested module makes every match compute again. |
| ADR-019 | the telemetry model of the calc layer | The card is the unit. §20.6 adds the two rules of O5. |
| ADR-001 | `storage/hf.py` (the read of an object); the reader of a remote version | The read cache keeps bytes by content hash. A remote version is attached from a local copy. §20.6 adds the times with one kept reader. |
| `2026-10-26-v2-ingestion-design.md` §10.4, §19.1, §19.5, §20, §26 item 3, §29.18, §29.19 | `services/catalog.py`; every page service; the Workflows page; the page budgets | §10.4: the services layer keeps one attachment per version and attaches again only for a new version (O15 repairs the seam). §19.1: v2 copies the v1 shell patterns (the page template, the styles). §19.5: no raw id; a value that needs no outside knowledge; no silent substitution; a LIMIT on a query of user-facing rows; 3 s for a first load and 500 ms for a cached one. §20: the services layer reads no bronze table of a private match from the Space. §29.19: the Review page has a local budget of 1.0 s (an owner's decision). |
| `2026-10-30-v2-m1-run-engine-extraction-design.md` | `runs/run.py`, `runs/budget.py`, `runs/limits.py` | The layers of `lakehouse.runs` (the import contract). |
| `2026-10-31-v2-t3-catalog-checkpoint-design.md` | the write of the card rows at each publish; the reader of a page (D4) | No new commit site. The integrity guard runs before each commit. A reader whose version is gone reads the new `CURRENT` once, then gets `StaleCatalogError`. A delete that a Windows reader blocks is postponed. |
| `2026-10-31-v2-t6-hf-single-writer-design.md`, ADR-007 | `storage/lease.py`; the reader | The write path of the lease does not change. A reader keeps one attachment per version. |
| `2026-11-01-v2-t12-file-counts-and-open-files-design.md` | three new tables written in each run; the kept reader | The run-end merge covers each table with no bronze mark. The files of a version that a reader may still read are not deleted. |
| `2026-10-30-v2-s1-encryption-at-rest-design.md` | three new tables, two new views; the private folder of an attachment | They are in the one catalog. `ops_matches.visibility` is the one authoritative flag of a match (O16). An encrypted read spills into the private folder of its attachment, and the spill is encrypted. |

### 20.3 The page through the template (C9)

This section amends the template design too. Its own text goes into that document (§20.6).

**C9.1 The stats bar.** The template gets `StatCard(label, var, help_text, detail_var="")` and the field
`PageConfig.stats`. `help_text` has no default, and a blank help text is refused. `build_page` renders the stats
after the header and before the body, with the v1 classes `ll-stats-bar`, `ll-stat-card`, `ll-stat-label` and
`ll-stat-detail` and the v1 help icon (`ll-help`, a tooltip). The CSS rules come from `hf_taipy_app/src/style_v2.css`
(its section 9). v1's `detail_html` is not carried: no page needs it.

The Workflows page declares six cards. The figures and the help texts are those of C3 and of the page of today.
The split into a value and a detail is new (§20.4, "What a page shows differently").

| Label | Value | Detail |
|---|---|---|
| Workflows | the number of cards | the number of each type |
| Freshness | "N of M fresh"; M is the number of cards that are fresh or stale | stale, never run, with no limit |
| Compute cost (30 days) | the sum in USD | "estimate at the rates of DATE" |
| Last full run | the start time in UTC | none |
| Median first match | the duration, or why there is none | "in the last run" |
| Limits breached | the number, or "none" | "in the last run" |

**C9.2 Titles and sections.** Each title of the page is the title of a `Section`: "Graph", "Timeline of the last
run", "Cards". The detail view is one `Section` with the name of the card as its title. It holds one `Section` for
each of the eight sections of C4, in the v1 order. The run table and the two charts are inside "Execution". The visit
table, the visit selector and its log table are inside "Monitoring". No page code writes a heading.

**C9.3 The column help.** The template gets `Expandable(title, items, expanded=False)`: a panel that opens. The
help of the 14 columns is inside one panel, "What the columns show", closed when the page loads.

**C9.4 Cell marks.** `Table` gets `cell_kinds`: for a column, one of the kinds `type`, `state` and `freshness`. The
template owns the three callbacks and the classes. A page names the kind of a column and no class. Each class gives a
mark before the text, and the mark has the colour of O10 (WCAG 1.4.1: the word and the mark carry the meaning, the
colour helps). The prefixes are the v1 ones. The suffixes are the words of v2:

| Kind | Class | For the word | Colour of the mark |
|---|---|---|---|
| type | `ll-cell-type-source`, `-compute`, `-view`, `-mart`, `-sink` | the type of the card | the fill of that type in the graph |
| state | `ll-cell-status-ok` | `ok` | good |
| state | `ll-cell-status-partial`, `-running` | `partial`, `running` | watch |
| state | `ll-cell-status-failed`, `-interrupted` | `failed`, `interrupted` | bad |
| state | `ll-cell-status-skipped`, `-none` | `skipped`; `not run`, `planned` and each other word | muted |
| freshness | `ll-cell-fresh-fresh` | a cell that starts with `fresh` | good |
| freshness | `ll-cell-fresh-stale` | a cell that starts with `stale` | watch |
| freshness | `ll-cell-fresh-never`, `-none` | `never run`; a cell with no limit | muted |

The words of a state and of a freshness have one home: the typed sets of the services layer. The callbacks read
those sets, and a test ties each word that a page can write to its class. The cards table marks Type, Status and
Freshness. The run table of the detail view marks Status.

**C9.5 Content frames.** `Content` gets `height_var` for a height that changes (the v1 name). A page writes no
binding syntax. One template helper gives the height of a frame from the height of its content; it replaces
`chart_frame_height` and `dag_frame_height`. The SVG modules stay the only producers of markup (ADR-016).

**C9.6 What a page module may write.** A page module and its data modules give text content and values. In a `Text`
value Markdown may mark up running text: a paragraph, a list, emphasis of words inside a sentence, a code span, and
a block quote of one paragraph for a note (the form that the Runs, Monitoring, Data sources and filter texts use
today). A page module writes no heading, no thematic break, no Markdown table, no HTML, no CSS class, no Taipy
markup and no binding syntax. Three more limits hold, and each has a guard: a paragraph is never emphasis only (a
label made with bold text), no text names the place of another element ("the table below", "the first chart"), and
no label paragraph stands directly before a list. A label paragraph is a paragraph of one line that ends with a
colon.

A label with a list under it ("Limits breached:" and its items) is a nested `Section`: the label is the title of
the `Section`, and the list is its body. There are six such groups in Monitoring, two in Data Flow and two in
Dependencies. The reviewers disagreed on this point. Reviewer A accepted the group as text. Reviewer B did not: it
is a heading in another form, and a nested `Section` is the existing element for it. The owner decided for reviewer
B's form on 2026-11-28 (the owner's words: "1:B"). The owner's decision 3 allows it: it uses the existing element.

**C9.7 One pattern for all pages.** The guards of §20.5 read every module under `ui/pages`. So the eight headings
that the Runs, Monitoring and Settings pages write as Markdown become `Section` titles too. The Status column of the
Runs table and the State column of the step tables (Runs, Monitoring) get the `state` marks.

### 20.4 One definition for each thing

| # | Thing | The one home | Who reads it |
|---|---|---|---|
| O1 | The state of a card in a run | the view `fct_workflow_runs` | the table, the graph and the timeline |
| O2 | `running` or `interrupted` from a lease | one function beside `run_lease_statuses` | the run service and the page service |
| O3 | The process time of a visit | `process_ms` of `fct_workflow_matches` | the service, the page, the charts |
| O4 | The two timing medians | the view; the SQL of the limit check stays (the check runs before dbt builds the views), and a test compares the two on a seeded lake | the page; the limit check |
| O5 | "Comparable run" (B13) and "what changed" (B10) | two rules on purpose, stated below; ADR-019 holds them; a test pins each difference | the limit check; the detail view |
| O6 | The rate of a platform and instance type | `platform_rate`; `run_cost` calls it and gives the results that it gives today | the run spend; the card rows |
| O7 | The names `local`, `hf_jobs`, `hf_job` | `platform_info.py` | `observability.py` |
| O8 | A name that a span reader looks for | the register of `telemetry.py`: the reader holds the name with the Literal type of the register | `card_rows.py`, `services/workflows.py` |
| O9 | The text of a duration, a UTC time and a cost | `lakehouse/formats.py` (no Taipy, no lake package) | every page, every selector label, the public page |
| O10 | The colour of a state | `ui/palette.py` | the graph, the charts, the cell marks |
| O11 | Text from data in Markdown | `plain` and `code`, in `ui/text.py` | every page that puts data text into a `Text` value |
| O12 | "Now" in UTC; "does the table exist"; the hex text of a trace id; a span time | one helper each | every module that has a copy today, except a digested module |
| O13 | What both run entry points share | one function | `run_ingestion`, `reparse_matches` |
| O14 | The provider of a module or of a table | one function: the text before the first underscore of the name | the page service; its SQL takes the names as a parameter and repeats no rule |
| O15 | The reader of the published catalog for a page | one kept `CatalogReader` behind the one seam of `services/catalog.py` (ingestion design §10.4) | every page service, the public page, the CLI |
| O16 | The visibility of a match | `ops_matches.visibility` (S1) | every reader that decides who may see a row |

**O5, the two rules.** "What changed" (the view) compares the platform, the instance type, the processor, the
service version, the library versions, the backend and the code digest of a run with the card's previous finished
run. A run with no code digest is not a change of the code: the view takes the last digest that is not null.
"Comparable" (the limit check) asks for the same platform, instance type, backend, library versions and code digest,
and on a platform with no instance type also the same processor. The two differ in two points. (1) The service
version is in the first rule and not in the second: a release that changes no digested module does not change a
timing. (2) A run with no code digest is comparable only with runs with no code digest: a baseline needs code that is
known to be equal, and a flag needs proof of a change.

**O8.** A producer keeps the string literal at its call site. That is the rule of ADR-009 and of `v2/AGENTS.md`, and
`tests/unit/test_skeleton.py` holds it. The self-audit named those literals as copies; that was wrong. The fault is
at the two readers only: they hold the names as untyped text, and no test holds that each name is in the register.

**O9, the formats.** A duration: `8.0 ms`, `429 ms`, `24.0 s`, `9.6 min`, `3.8 h` (the function of this cycle, not
changed). A time: `YYYY-MM-DD HH:MM UTC`, converted to UTC. A cost: USD with the unit after the number, four
decimals, and six decimals below 0.0001 (`0.0035 USD`, `0.000011 USD`). A cost above zero and below 0.000001 shows
as `below 0.000001 USD`. So a cost that is not zero never shows as zero.
The Monitoring line becomes `Spend: est. 0.0035 USD at DATE rates (process time)`. This changes the text that
observability spec §7.3 gives. O9 covers every time, duration and cost that a page, a selector label or the public
page shows. It does not cover the played date of a match in a match label (a calendar date), and the time stamp of a
log line (the text of the log object).

**O10.** The palette gets a colour for good, and one function gives the colour of a state. The charts, the graph
and the cell marks take it from there. If the stylekit carries a colour of the palette into a CSS variable, the
stylesheet holds no state colour. If it does not, the stylesheet holds a copy, and a test fails when the two differ;
the plan records which.

**O12.** A copy inside a digested module stays in this cycle (`_table_present` in `compute/spadl_actions.py`): a
change there makes every SPADL match compute again.

**O15, the read path of the page services (the owner's decision 7).** The ingestion design §10.4 says that the
services layer keeps one attachment per version and attaches again only when `CURRENT` names a new version. Its
reason: an attach for each request breaks the 500 ms budget of §19.5. `CatalogReader` does that. The seam of the
services does not: `read_catalog` builds a new reader in each call and closes it (`services/catalog.py`, from the
first v2 commit). So each page read makes a new DuckDB instance and a new attachment, and it loses what the instance
held open. This cycle measured that cause on 2026-11-26. Then it put a kept result into the Workflows service
(`_Kept`) in place of the repair. Revision 3 named that kept result as the mechanism. That was wrong.

In HF on 2026-11-26 a warm render took 0.59 to 0.71 s (Monitoring), 0.70 to 0.72 s (Runs), 0.75 to 0.85 s (Review),
0.56 to 0.61 s (Data sources) and 0.07 to 0.10 s (Workflows, with its kept result). The live HF tier asserts 500 ms
for each of the five (`tests/hf/test_space_hf_live.py`).

The rules:

1. **One kept reader.** A process has one `CatalogReader` for its page services. The entry point builds it, and the
   composition root (`build_services`) gives it to each page service. No page service builds a reader. The seam of
   `services/catalog.py` is the only user of a reader in the services layer.
2. **A read gives what it gives today.** Each read reads `CURRENT` first and uses one version. The retry on a version
   that is gone, the two cases of `StaleCatalogError`, and the empty result before the first run stay as they are
   (T3 spec D4). The tests of `tests/unit/test_services_catalog.py` keep their assertions.
3. **A failed attachment is not kept.** When a session raises a DuckDB error, the reader releases the attachment of
   that session, and the next read attaches again. So a damaged attachment (a fatal error made the instance invalid;
   a file of the version is gone) cannot fail every page until the next publish.
4. **A read leaves nothing behind.** A session can make a temporary table (`workflow_runs`). The table belongs to
   the session, and it is gone when the session ends. Two sessions at the same time do not see each other's table.
   No session changes a setting of the instance.
5. **One reader for all callers.** The web process serves its requests as greenlets on one OS thread: that is the
   default mode of Taipy (`gevent`), and this code sets no other. A read blocks the other requests for its time,
   and an attach of a new version blocks them for the time of the attach. That is so before and after this change.
   The change takes the attach out of every read but the first of a version. *Corrected 2026-11-28 (the author's
   finding in plan Task 34A, verified by a probe):* revision 9 said here that two reads of the web process never
   run at the same time. That is not so for a read that sleeps. In this mode Taipy makes `time.sleep` cooperative
   and leaves `threading` as it is, and the code sleeps in a retry (the read of a torn `CURRENT`, the HF client on a
   transient error). So a second request can start while a read sleeps inside the lock of the reader. A blocking
   wait for that lock stops the one thread, and the process hangs. So the reader waits for its lock with a try and a
   short sleep, never with a blocking wait. The reader is safe for threads all the same, because the CLI, the tests
   and a later server mode can share it: reads at the same time each get their rows from one attachment; while the
   reader attaches a new version, the other reads wait, and they then use that attachment. The reader does not go
   back to an older version: a session whose pointer is not that of the active attachment reads `CURRENT` again
   inside the reader and uses what it then names. The checks of the roots and of the encryption run on the pointer
   that the session uses.
6. **Lifetime.** Each builder of a reader closes it: the web entry point when the server stops or when the build of
   the app fails, the CLI when its command ends, a test at its end. The entry point makes SIGTERM a normal stop. The
   Space runs the server as process 1 with no handler today, and launchd stops a service with SIGTERM, so without
   this a stop never closes the reader. *Added 2026-11-28 (plan Task 34A, Step 6):* the handler raises nothing in
   the greenlet that runs it, and hands the stop to the main greenlet through the loop. CPython runs a signal
   handler in the greenlet that runs at that moment, and engineio catches an exception of a socket event handler
   with a bare `except:`, so a stop raised there was lost (the stop test on the Mac: one stop in six did not end).
   The web process opens no browser at its start (`run_browser=False`; Taipy's default opened one). After a close
   the private folder of the attachment is gone. A process that
   is killed with no signal that it can handle (SIGKILL, a loss of power, the end of a Windows console) leaves that
   folder. Before this change only a read that was killed in its second left one; now each such kill of a web
   process with an attachment leaves one. The folder holds the spill of an encrypted lake (the spill is encrypted),
   and in HF the local copy of the version. No code removes the folder of another process: a name does not prove
   that its process is dead.
7. **Writers.** A kept reader holds no `CURRENT` object. On a local lake it holds the version file open: on macOS
   and Linux a prune deletes the file, and on Windows the delete is postponed (T3 spec D4). In HF the attachment is
   on a local copy of the version. A run that publishes and prunes while a reader is kept is not blocked, and the
   next read gives the new version.
8. **Memory.** The kept instance has the caps of a reader of today (4 threads, 3 GB), and a test holds them. During
   a change of the version two instances can live at the same time, each with its cap of 3 GB. The measurement
   records the peak resident memory of the process.

**O15, the measurement.** It is the proof, and it is new evidence for ADR-001. Its words:

- A render is a call of `render_for(route, services, "operator")`. That is the path of the live Space test and of
  the times of 2026-11-26.
- The detail of a compute card is a call of `on_pick_card(state, services, card_id)` of the Workflows page, for the
  first active compute card. That is the path of the latency test.
- A warm render is a render on the version of the render before it: the count of attachments did not change.
- The script measures the code of its tree. It has no option that changes what a service does.
- A job in HF runs when no run is live, and the script records `current_seq` at its start and at its end. The times
  of 2026-11-26 were taken with a run live; ADR-001 says so beside the new times.
- A job is a measurement only when the script ends with its last line and each page has its five warm renders. A
  change of `current_seq` during the job is recorded; it does not make the job invalid by itself. A job that
  failed, that timed out, or that is not a measurement counts in the cap of the owner's go.

The measures:

- (a) On the Mac: the latency test five times; the script on the Mac lake (read-only).
- (b) On the Mac, the measure of one year (see "the growth of the history" below).
- (c) In HF, job 1, on the tree that the A/B implementation review approved and that the owner looked at: the first
  render and five warm renders of each of the five lake pages and of the detail of a compute card; the peak resident
  memory.

The script of the measurement is in the repository. Each upload of the test image and each job needs the owner's
go. The go request tells the owner which token the job holds.

**O15, a page above a budget.** A lake page or the detail of a compute card that is above 500 ms warm in a job, or
above 3 s in its first render, goes to the owner with its numbers, as an open point. The Workflows page is one of
those pages. This amendment installs the designed mechanism and measures it. It adds no kept result to the Runs,
Monitoring, Review or Data sources page. The local budget of 1.0 s of the Review page (ingestion design §29.19, an
owner's decision) does not change; the owner gets the new time of that page.

**O15, the growth of the history (the author's finding).** `ops_card_matches` grows by about M + 3T rows a night,
and no row is pruned (ADR-019). On the HF lake of 2026-11-28 (`current_seq` 139) that is 364 rows a night, which is
about 133 000 rows in a year: the visits of the newest full run were 64, 7 and 20 for the SPADL cards of Gradient
Sports, IDSSE and SkillCorner, 0 for the SPADL cards of StatsBomb and Wyscout (no match visited), and 91 for each of
the three tracking cards. The number is of that lake: more matches give more rows a night. Each catalog session of
the Workflows page computes the view `fct_workflow_runs` over all rows of the history (`_SNAPSHOT_SQL`; neither view
has a bound of time or of count).
The page budgets are checked at 30 runs only (item 41). So a measurement on the lake of today cannot show what a
year of nightly runs does. This amendment adds the measure of one year: on the Mac, a seeded lake of 365 runs with
those visit counts. With the code as built (the kept result is in, so the first render is the part that grows) the
first render must hold 3 s and each warm render 500 ms, for the Workflows page and for the detail of a compute card.
If one does not hold, the task stops and the owner gets the numbers. A bound of the history, or an aggregate at
write time, is a design point of the card model. This amendment does not decide it.

**O15, the kept result of the Workflows service.** The rule is the owner's decision 7, made exact. The owner's words
had one condition, the one in HF. Conditions 1 and 2 are the author's additions: they can keep the kept result
although the page holds 500 ms in HF today, and the approval request says so. The kept result is `_Kept`,
`_window_holds`, the version check of `_read`, their tests and their text in ADR-019. The removal is made first,
test-first, and each condition is measured on that tree with no kept result. The removal stays when all three hold:

1. on the Mac, the latency test passes five times in five (the size of item 41);
2. on the Mac, on the seeded lake of one year, each warm render of the Workflows page and of the detail of a compute
   card is at or under 500 ms, and each first render is at or under 3 s;
3. in HF, in job 2 on that tree, after a delta review of the removal, each warm render of the Workflows page and of
   the detail of a compute card is at or under 500 ms.

The conditions are checked in this order, and job 2 runs only when conditions 1 and 2 hold. If one condition does
not hold, the kept result stays: the whole tree of the removal (the removal and the fixes of its review) goes back
to the tree of before it, and ADR-019 records the condition and its numbers. No helper is made from the kept result:
the helper of revision 3 is withdrawn. The kept verdict of a finished card run (`_verdicts`) is not a part of this
point.

**O15, the tree of the rule.** The numbers are of a tree. The reference tree is the tree of job 1 when the kept
result stays, and the tree of job 2 when it is removed. The measurement comes after the A/B implementation review
and after the owner's look. The audit and the live HF tier come after the measurement, and each can ask for a fix.
So the compare is the last step before the commit request, and it runs again after any later change of the staged
tree. It compares the tree of the commit request with the reference tree: every file under `v2/src/lakehouse`,
every file under `v2/dbt`, `v2/uv.lock` and `v2/pyproject.toml`. If a file differs, the numbers are not of the tree
that ships. For a tree with no kept result, conditions 1 and 2 are checked again on the Mac first; if one of them
does not hold, the task stops there, before a go is asked for, and the owner decides. The owner is
then asked for a new go that names one upload of that tree to the test image and one job, and the job measures that
tree; condition 3 is checked in it. With no go, the commit request waits. The rule of "a page above a budget" holds
for that job. If a condition or a budget does not hold on that tree, the task stops and the owner decides. No rule
puts the kept result back after the audit: a restore to the tree of before the removal would also take away the
fixes that came after it.

**O16.** `ops_card_matches.visibility` is the value at the time of the visit. No code updates it when a match
changes its visibility. So C7 is corrected: a reader that decides who may see a row takes the visibility from
`ops_matches`, and never from the copy. The column text of the table and of the view says so. Nothing is exposed
today: the page is operator-only.

**What a page shows differently after this amendment** (every other value and word stays):

1. The three formats of O9 on the Runs, Monitoring, Settings and Review pages, the schedule text and the public page.
2. The state of a card in the timeline (O1).
3. The stats of the Workflows page: six cards with a value and a detail; "N of M fresh".
4. Titles as section titles, and labelled groups as nested sections (C9.6): the words stay.
5. Marks before the words of a type, a state and a freshness in the tables. As in v1, the word has the colour of
   its mark, the cell keeps both on one line, and the word is smaller and bolder (the look of plan Task 37).
6. Texts that name the place of another element lose those words.
7. The spend line of the Runs and Monitoring pages is plain text, not a paragraph in bold.

Added after the approval, by the look of plan Task 37 and the A/B review of Task 38 (2026-11-29); each is in the
ledger with its test:

8. The cost note of a run on the platform `local` says "no charge for a local run". It said "no charge on the
   platform `local`" and showed both backticks, because a page escapes the text of a service (O11).
9. The Settings page shows its schedule table and its draft (the cron, on or off). It never did: a binding defect
   older than the cycle, which the owner decided to fix in this cycle. "Last result" gives words: ok, failed or
   skipped with the exit code of the start, running, no run yet, or not kept by cron (the owner's decision); the
   Schedule section says what each exit code means. It gave the raw code of the backend.
10. The cards table of Workflows has rows of one line, and a row scrolls sideways in its box (the owner's decision).
11. The label "dbt models (silver feeds gold):" before the dbt table of the Runs and Monitoring pages is the title
    of a nested section (the owner's 1:B, for a label before a table).
12. A duration chooses its unit from the value as it is shown (0.9996 s shows `1.0 s`, not `1000 ms`; 7199 s shows
    `2.0 h`, not `120.0 min`), and a duration above zero and below 0.05 ms shows as `below 0.1 ms`, not `0.0 ms`, as
    a cost that is not zero never shows as zero (the A/B review). This changes the duration function of O9.

O15 changes the time of a page read. It changes no value and no word on a page.

### 20.5 Verification (added to §8)

31. The template: a `StatCard` with a blank help text is refused; `build_page` renders the stats bar with the four
    classes and the help icon; `Expandable` renders a closed panel; `Table.cell_kinds` gives the callbacks; a
    `Content` with `height_var` binds the height.
32. Every class that the template can emit has a rule in `ui/styles.css` (the test of the template design, extended).
33. Taipy finds each cell callback by name, and the class reaches the cell (a test that drives Taipy's own lookup).
34. Two guards. The source guard: no module under `ui/pages` writes a Markdown heading, a thematic break, a Markdown
    table row, HTML (the two SVG modules are exempt by name), `<|`, `class_name=` or a binding. The text guard: no
    `Text` value that a page fills on a seeded lake holds a form that C9.6 forbids. Each check of each guard has a
    case that fails and a case that passes, and the source guard is seen to fail on the tree `628b002c`.
35. The Workflows page: six stat cards with a help text each; each title is a `Section` title; the detail view has
    one `Section` for each of the eight sections; the column help is in the panel.
36. O1: a card with a failed match, and a card with a deferred match, have the same state in the table, the graph
    and the timeline.
37. O3, O4, O5: the page reads `process_ms`; the medians of the limit check equal those of the view on a seeded
    lake; each of the two differences of O5 has a test.
38. O6, O7, O8: `run_cost` gives its results of today for every input that it accepts today; the platform names have
    one definition; each name that a reader looks for is in the register; `tests/unit/test_skeleton.py` passes
    unchanged.
39. O9, O11: no module of `ui`, `web` or `services` makes a duration, a time or a cost text by hand (a scan, with
    the two named exemptions); a cost of 0.0000106 USD shows as `0.000011 USD`, a cost of 0.0000004 USD shows as
    `below 0.000001 USD`, and no cost above zero shows as zero; data text with Markdown marks shows as it is written
    on the Runs and Monitoring pages.
40. O10: each state has one colour in the graph, the timeline and the cell marks; each has a contrast of 4.5 or more.
41. The page budgets hold: 3 s first load and 500 ms cached, on a seeded lake of 30 runs and 500 matches a card.
42. Visual acceptance, as the template design asks: screenshots of the Workflows, Runs, Monitoring and Settings pages
    and of the public page from a local run, stored under `v2/docs/evidence/`, and the Workflows stats bar and table
    compared with a render of the v1 page config through the v1 template and stylesheet.
43. The static gate and the full test tier on the Mac, on the final tree.
44. The owner's look at the ops Space after a redeploy (the owner's go).
45. O16: no reader takes a decision on access from `ops_card_matches.visibility` or from the view's copy (a scan of
    the readers); the column texts say what the copy is.
46. O15, one reader. On one version, ten reads through the seam attach one time, and a new version attaches one more
    time. `build_services` gives each page service the same reader. A scan of `src/lakehouse`: the text
    `CatalogReader(` is in `services/catalog.py` and `catalog/restore.py` only, and the text `CatalogReads(` is in
    `web/main.py` and `cli.py` only. With every attach of the process counted, the two renders of each lake page and
    the picks of a compute card make one attach (the latency test). So a service that builds a reader of its own
    for a read fails two checks.
47. O15, the same results: the tests of `tests/unit/test_services_catalog.py` keep their assertions at the new seam,
    and the page tests give the values of today.
48. O15, a failed attachment: after a session that raised a DuckDB error, the next read attaches again and gives its
    rows.
49. O15, nothing left behind: after two renders of each page through one reader, a new session finds no table and no
    view outside `lake` that the instance did not have after the attach, and each row of `duckdb_settings()` has its
    value of after the attach; two sessions at the same time each make and read their own `workflow_runs`.
50. O15, the safety for threads: eight threads read at the same time through one reader; each gets its rows; there
    is one attachment. A session with an older pointer, after another session attached a newer version, makes no
    attach. A pointer that the reader read again is checked before its use: one with other storage roots, or with
    another encryption state than the key gives, is refused. The async mode of the server is `gevent` (a test reads
    it from the built Gui), as rule 5 says.
51. O15, lifetime and writers: the web entry point closes the reader when the server stops, and when the build of
    the app fails; a SIGTERM to the web process ends it with exit code 0, the reader closed and the private folder
    gone (a test with a child process, on macOS and Linux); the CLI closes its reader; after a close the private
    folder of an encrypted attachment is gone; a run that publishes and prunes while a reader is kept ends `ok`, and
    the next read gives the new version.
52. O15, the measurement: the numbers of the Mac and of HF are in ADR-001, each with the tree of the code, the size
    of the lake, `current_seq` at the start and at the end, the state of the lake (no run live) and the peak resident
    memory. Each job that the numbers come from is a measurement by the words of O15.
53. O15, the kept result: the three conditions are applied in their order on the tree with no kept result, and
    ADR-019 records the result (removed, or kept with the condition and its numbers). If it is removed, no test and
    no document names it, and item 41 holds with no kept result.
54. O15, the caps: a kept session has the thread count and the memory limit of `ResourceCaps()`.
55. O15, the growth: the measure of one year with the code as built is recorded (the first render and five warm
    renders of the page and of the detail, with the seeded sizes), and it holds 3 s and 500 ms. If it does not, the
    task stops, and the owner has the numbers.
56. O15, the tree of the rule: the compare is the last step before the commit request, and it ran after the last
    change of the staged tree. It takes every file under `v2/src/lakehouse` and under `v2/dbt`, `v2/uv.lock` and
    `v2/pyproject.toml`. It finds no difference with the reference tree; or the tree of the commit request was
    measured after a new go, and each budget held, and for a tree with no kept result each of the three conditions;
    or the owner decided what follows a condition or a budget that did not hold.
57. O15, a page above a budget: each lake page and the detail that a job measured above 500 ms warm, or above 3 s in
    a first render, is in the ledger with its numbers, and the owner has them.

### 20.6 Documents (added to §9)

- The template design: the elements of C9.1 to C9.5, the rule of C9.6, the guards, and the owner's decisions of
  2026-11-28. Its element list gets `Content` (ADR-016).
- ADR-016: the height of a frame is the content height plus the frame's own 20 px; a height can come from a variable.
- ADR-013: the page list of today.
- Observability spec §7.3: the platform words and the amended OBS-B24 rule (as ADR-012 has them), the card cost, and
  the cost text of O9. The docstring of `run_cost` follows.
- ADR-019: the two rules of O5, and O16. Its text on the read of the page service: the kept reader, and the kept
  result as the rule of O15 leaves it.
- ADR-001: the times with one kept reader (the Mac and HF), the measure of one year, and its sentence on the catalog
  session of a warm render.
- `docs/ops/deploy.md`: the web process keeps one attachment of the current version: the caps, and the worst case
  of two instances of 3 GB each during a change of the version; the private folder; what each way to stop the
  process does (a normal stop closes the reader; a kill leaves the folder); and the serving model of rule 5 (one OS
  thread; a read blocks the other requests for its time).
- The cite of the page-load bound: it is ingestion design §19.5, not §19.4 (§19.4 is the preview mock). The wrong
  cite is corrected in ingestion design §29.18 and §29.19, in `tests/e2e/test_page_latency.py` and in
  `tests/hf/test_space_hf_live.py`.
- C7 of this document, and the column texts of `ops_card_matches` and `fct_workflow_matches` (O16).
- `v2/AGENTS.md`: the UI rules (a page through the template; read the template design first; one format module),
  and the rule of the one reader of the page services.
- §6 of this document cites the template design.
- `architecture.dsl` and `architecture.html`, if a component of the model changed (the format module, the helpers).

### 20.7 Author's calls that the review should test

1. C9.6. Decided by the owner on 2026-11-28: a label paragraph with a list under it is a nested `Section` (reviewer
   B's form; reviewer A accepted the group as text). The limits on emphasis and on place words hold too.
2. C9.7: the eight headings of the older pages move to `Section`, and the state marks go to the Runs and Monitoring
   tables. The other way is a list of exempt pages in the guard.
3. The Freshness card shows "N of M fresh".
4. O9: the cost text of observability spec §7.3 changes; the two exemptions.
5. O5: the two differences are kept, with their reasons.
6. O12: the copies that were there before this cycle move to the one helper too, except in a digested module.
7. O15. Decided by the owner on 2026-11-28: the repair in this cycle. The author's calls inside it: (a) each builder
   passes the reader, and no service has a reader of its own by default; (b) every DuckDB error of a session
   releases its attachment, and the rule is in the reader itself; (c) the three conditions of the rule for the kept
   result, each measured on the tree with no kept result: conditions 1 and 2 are the author's additions to the
   owner's one condition; (d) the measurement script is in the repository and has no option that changes a service;
   (e) no kept result for the four older pages, and the local budget of the Review page stays; (f) SIGTERM is a
   normal stop of the web process, and no code removes a folder that another process left; (g) the reader does not
   go back to an older version; (h) the measurement in HF comes after the A/B implementation review and after the
   owner's look, so an uploaded tree is a reviewed tree; (i) the measure of one year stops the task when a budget
   does not hold, and the bound of the history stays the owner's decision; (j) the compare for the tree of the rule
   is the last step before the commit request, and it takes every file of the package and of the dbt project, the
   lock file and the project file, and not a list that a person keeps.
8. The stat cards have no mark for good or bad. v1 has none.
9. C9.6 allows a block quote of one paragraph for a note.
10. The format module is `lakehouse/formats.py`, not under `ui`: a service makes a selector label too
    (`services/review.py`), and a service does not import the UI.

### 20.8 Dispositions of the findings

| Finding | Answer |
|---|---|
| Self-audit A1; CALT-IMPL-A-08; SKTI-R-B01 | §20.3 |
| Self-audit A2 | §20.2, §20.6 |
| Self-audit A3, A4, A5; CALT-IMPL-A-11; SKTI-R-B04 | O9 |
| Self-audit A6; CALT-IMPL-A-C11; SKTI-R-B03 | O10 |
| Self-audit A7; SKTI-R-B10 | O11 |
| Self-audit A8 | O13 |
| Self-audit A9; CALT-IMPL-A-12, A-13; SKTI-R-B06 | O3, O4, O5 |
| Self-audit A10; CALT-IMPL-A-C9, C10; SKTI-R-B07, B08 | O6, O7, O8, O12, C9.5. The row of A10 on the span names is withdrawn for the call sites (O8). |
| Self-audit A11; CALT-IMPL-A-C15; SKTI-R-B09 | the plan's test task: each repeated helper has one home; the fixture holds `amd64` |
| Self-audit A12; CALT-IMPL-A-09 | item 34, item 42 |
| Self-audit A13; CALT-IMPL-A-10 | §20.6 |
| Self-audit A14 | O16, item 45 |
| SKTI-R-B02 | O1, item 36 |
| SKTI-R-B05; CALT-IMPL-A-C13 | O2 |
| CALT-IMPL-A-C12 | O15 |
| CALT-IMPL-A-C14 | O14 |

**Round 1 of the amendment (2026-11-28).** Both reviewers: REQUEST CHANGES.

| Finding | Severity | Disposition |
|---|---|---|
| AM1-A-01 / SKTI-AM-B01 O8 reverses the literal-name rule of ADR-009 | BLOCKING | Fixed. O8 keeps the literal at the call site and types the two readers. The plan's scan is gone. §20.2 lists ADR-009. The author's error: the self-audit named a rule of ADR-009 as a fault. |
| AM1-A-02 / SKTI-AM-B07 the lists of designs differ and leave designs out | SHOULD FIX | Fixed. §20.2 has ADR-001, 009, 012, 017 and 019. Task 29 reads every row of §20.2. |
| AM1-A-03 O12 reaches a digested module | SHOULD FIX | Fixed. O12 leaves a copy in a digested module. The plan checks every file of Task 34 against the list. |
| AM1-A-04 / SKTI-AM-B03 the limits of C9.6 have no guard; five checks are never seen to fail | SHOULD FIX | Fixed. Item 34: two guards, and a failing and a passing case for each check. C9.6 names the block quote. |
| AM1-A-05 / SKTI-AM-B04 four decimals show a small cost as zero | SHOULD FIX | Fixed. O9 keeps six decimals below 0.0001; item 39 pins the smallest case. |
| AM1-A-06 O5 does not state the differences | SHOULD FIX | Fixed. O5 states both rules and the two differences; §20.7 call 5. |
| AM1-A-07 / SKTI-AM-C02 "the v1 names" do not cover the v2 words; O14 names no rule | SHOULD FIX / CONSIDER | Fixed. C9.4 lists each class and its word. O14 states the rule. |
| SKTI-AM-B02 C9.6 does not meet SKTI-R-B01 (labelled groups; texts that name a place) | SHOULD FIX | Fixed by the owner's decision of 2026-11-28 (reviewer B's form; reviewer A accepted the group as text): a labelled group is a nested `Section`, and the text guard refuses a label paragraph directly before a list. |
| SKTI-AM-B05 / AM1-A-C5 O9 leaves format call sites out | SHOULD FIX / CONSIDER | Fixed. O9 names its reach and its two exemptions; item 39 is a scan; the plan lists each call site. |
| SKTI-AM-B06 / AM1-A-C6 the duplicate scan is not in the repository | SHOULD FIX / CONSIDER | Fixed. The plan moves it to `v2/scripts/dup_audit.py` with a test, and gives the command and the expected output. |
| AM1-A-C1 `8 ms` | CONSIDER | Fixed. The examples of O9 are those of the function. |
| AM1-A-C2 / SKTI-AM-C01 the stats text is a change | CONSIDER | Applied. "What a page shows differently" lists each change. |
| AM1-A-C3 the state colour in two places | CONSIDER | Applied. O10: no copy if the stylekit carries the colour; else a copy with a test, recorded. |
| AM1-A-C4 O15 is a question for the owner | CONSIDER | Applied. The owner decided on 2026-11-28: the repair in this cycle (O15 of revision 4). |
| AM1-A-C7 a test pins `est. $0.02` | CONSIDER | Applied. The plan names the test. |
| AM1-A-C8 the two frame helpers | CONSIDER | Applied. C9.5. |
| SKTI-AM-C03 the words of a state in two homes | CONSIDER | Applied. C9.4: one home, and a test ties each word to its class. |
| SKTI-AM-C04 the place of the lookup test | CONSIDER | Applied. The plan names `tests/integration/test_page_binding.py`. |
| SKTI-AM-C05 the guard reads `ui/pages` only | CONSIDER | Applied. The text guard reads the values that reach a page, whatever module made them. |
| Task 36 Step 4 had no requirement | note | Applied. §20.6 names the two architecture files. |

**Round 2 of the amendment (2026-11-28).** Reviewer B: APPROVE. Reviewer A: REQUEST CHANGES, the blocking finding
resolved.

| Finding | Severity | Disposition |
|---|---|---|
| AM1-A-04 PARTIAL: the plan gave reviewer A's reading wrongly; the spend line is a paragraph of emphasis only; "a list of one kind" has no guard | SHOULD FIX | Fixed. C9.6 has the two limits that hold in every form, each with a guard; "of one kind" is dropped; Task 30 Step 4 states both forms; Task 33 names the spend line. |
| AM1-A-05 PARTIAL / AM2-C02 six decimals show 0.0000004 USD as zero | SHOULD FIX / CONSIDER | Fixed. O9: a cost above zero and below 0.000001 shows as `below 0.000001 USD`; item 39 and Task 31 test it. |
| Reviewer A r2 C9 / AM2-C01 the place words are a rule in both forms; the pattern matches plain text | CONSIDER | Applied. The limit is in the rule itself; the guard asks for an element word with the place word. |

**Round 3 of the amendment (2026-11-28).** Both reviewers: APPROVE (revision 3, tree `af9dc792`).

**Revision 4 (2026-11-28).** The author's own finding, made while the author explained O15 to the owner (the ledger,
FINDING 23). §20.2 did not list the ingestion design, which governs the read path of every page (§10.4: one
attachment per version in the services layer). O15 named the kept result of one service as the mechanism, and its
sentence on a live run had no evidence. The seam builds a reader for each call, against §10.4. The owner then
decided the two open points (decisions 6 and 7 of §20.1).

| Point | Disposition |
|---|---|
| C9.6, the label with a list under it (SKTI-AM-B02) | The owner's decision 6: a nested `Section`. The rule has three limits, each with a guard. |
| O15 named the wrong mechanism (the author's finding) | Fixed. O15 is the repair of the seam, with eight rules, the measurement and the rule for the kept result. The helper of revision 3 is withdrawn. |
| §20.2 did not list the governing design of the read path (the author's finding) | Fixed. The table has the ingestion design; the rows of ADR-001, T3, T6 with ADR-007, T12 and S1 name what binds the reader. |
| The verification of O15 | Items 46 to 53. |
| The documents of O15 | §20.6: ADR-001, ADR-019, `docs/ops/deploy.md`, `v2/AGENTS.md`. |

**Round 4 of the amendment (2026-11-28), on revision 4.** Reviewer B: APPROVE, four points to consider. Reviewer A:
REQUEST CHANGES, three findings, five points to consider. The two reports do not disagree. Revision 5 answers each.

| Finding | Severity | Disposition |
|---|---|---|
| CALT-AM1-A-08 no check fails if a page service builds a reader of its own for each read | SHOULD FIX | Fixed. Item 46: the scan takes both names (`CatalogReader(`, `CatalogReads(`) over `src/lakehouse`, and the latency test counts every attach of the process (one attach for all renders). |
| CALT-AM1-A-09 the measurement that decides the removal is not defined | SHOULD FIX | Fixed. The script has no option that changes a service. The removal is made first, and each condition is measured on the tree with no kept result. "O15, the measurement" defines a render, the detail, a warm render, and the state of the lake. |
| CALT-AM1-A-10 the confirming run has no consequence | SHOULD FIX | Fixed. The job on the tree with no kept result is condition 3 itself. "O15, the tree of the rule" names the read path, the compare before the commit request, and what a later change needs. A result above 500 ms brings the kept result back. |
| CALT-AM1-A-C11 / SKTI-AM4-C01 the close does not run on a stop of the Space; an error between the build of the reader and the server call leaks it; the text understates the change | CONSIDER | Applied. Rule 6: SIGTERM is a normal stop; a failed build closes the reader; the text says what each kill leaves and why no code removes a folder of another process. Item 51 has the test with a child process. |
| CALT-AM1-A-C12 the costs of the shared instance are not stated | CONSIDER | Applied. Rule 5: reads wait during an attach; the reader does not go back to an older version (item 50). Rule 8: two instances during a change of the version. Revision 5 added a pass with four threads to the measurement; revision 6 removes it (SKTI-AM5-C01). |
| CALT-AM1-A-C13 / SKTI-AM4-C03 item 49 does not compare a setting | CONSIDER | Applied. Item 49 compares `duckdb_settings()`. Rule 4 says that no session changes a setting. |
| CALT-AM1-A-C14 the cite of ingestion §19.4 is wrong | CONSIDER | Applied. §20.2 cites §19.5. §20.6 corrects the older wrong cites. |
| CALT-AM1-A-C15 the go request must say that the tree has no implementation review and which token the job holds | CONSIDER | Applied. The measurement in HF comes after the A/B implementation review, and the removal has a delta review before its upload. The go request names the token; the owner chooses it. |
| SKTI-AM4-C02 rule 8 has no check | CONSIDER | Applied. Item 54 holds the caps. Rule 8 and `docs/ops/deploy.md` state the worst case of two instances. |
| SKTI-AM4-C04 "label paragraph" has no predicate | CONSIDER | Applied. C9.6: a paragraph of one line that ends with a colon, directly before a list. |
| The author's FINDING 24: the rule decides on the lake of today, and the history grows with no bound | the author's | Applied. "O15, the growth of the history": the measure of one year, as condition 2 and as a stop rule (item 55). The bound of the history stays the owner's decision. |
| The author's read of the ingestion design: §19.1, §19.5 and §20 bind the page and the service | the author's | Applied. The row of §20.2 names them; Task 29 records the conformance. |

**Round 5 of the amendment (2026-11-28), on revision 5.** Reviewer B: APPROVE, three points to consider. Reviewer A:
REQUEST CHANGES: A-08 and A-09 resolved, A-10 in part, C11 to C15 applied, three points to consider. The two reports
do not disagree. Revision 6 answers each.

| Finding | Severity | Disposition |
|---|---|---|
| CALT-AM1-A-10, in part: the list of the read path misses files; the compare runs before the owner's look; the branch of a failed condition 3 compares with the wrong tree and undoes one file only | SHOULD FIX | Fixed. "O15, the tree of the rule": the set is every `.py` file under `v2/src/lakehouse` and every file under `v2/dbt/models`; the reference tree is that of job 1 (kept) or of job 2 (removed); the compare is a step of the commit request (item 56). The measurement now comes after the owner's look. When a condition does not hold, the whole tree of the removal goes back. |
| SKTI-AM5-C03 the list of the read path is not the import closure of the render | CONSIDER | Applied with A-10: the set is all of the package and of the models. |
| SKTI-AM5-C01 the Space serves greenlets on one OS thread; the pass with four threads models nothing | CONSIDER | Applied. Rule 5 states the serving model; item 50 pins the async mode; the pass with threads is removed; `docs/ops/deploy.md` gets the same text. |
| SKTI-AM5-C02 no result for the Workflows page above a budget with the kept result, or for a first render above 3 s in HF; item 55 | CONSIDER | Applied. "O15, a page above a budget" covers each lake page and the detail, warm and first (item 57). Item 55 names the code as built. |
| CALT-AM1-A-C16 conditions 1 and 2 can keep the cache while HF holds 500 ms | CONSIDER | Applied. The text of the kept result says so, and the approval request tells the owner. |
| CALT-AM1-A-C17 the handler must be set when `run` is true, whatever the runner | CONSIDER | Applied. The plan says so. |
| CALT-AM1-A-C18 no result for a job that is not a measurement | CONSIDER | Applied. "O15, the measurement" says what a measurement is; such a job counts in the cap; the go has one repeat. |
| Reviewer A's note: the bench with the kept result tests the growth in its first render only | note | Applied. The text of the growth says so. It also gives the visit counts of the HF lake of 2026-11-28 (364 rows a night). |

**Round 6 of the amendment (2026-11-28), on revision 6.** Each reviewer: REQUEST CHANGES. The two reports do not
disagree. Revision 7 answers each.

| Finding | Severity | Disposition |
|---|---|---|
| CALT-AM1-A-10, part 2: the compare runs before the audit and the live HF tier; a failure of either has no stated result | SHOULD FIX | Fixed. The compare is the last step before the commit request and runs again after any later change of the staged tree (item 56; plan Task 41 Steps 4 and 5). A failed audit item and a failed test of the live tier each have a path (plan Task 41 Steps 2 and 3). |
| CALT-AM1-A-C19 "no fix is expected after it" | CONSIDER | Applied. The sentence is gone; the text says that the audit and the live tier can ask for a fix. |
| CALT-AM1-A-C20 the compare leaves out the lock file, the project file and `config/defaults.yaml` | CONSIDER | Applied. The compare takes every file under `v2/src/lakehouse` and under `v2/dbt`, `v2/uv.lock` and `v2/pyproject.toml`. |
| CALT-AM1-A-C21 / SKTI-AM6-B01 `git checkout <tree> -- paths` removes no added file | CONSIDER / SHOULD FIX | Fixed. Plan Task 40 Step 8 uses `git restore --source=<tree> --staged --worktree`, and it checks that no file differs and that no file is untracked. |
| CALT-AM1-A-C22 the re-measure checks condition 3 only, and its go does not name the upload | CONSIDER | Applied. The three conditions are checked again for a tree with no kept result, and the new go names each upload and job. |
| SKTI-AM6-B02 revision 6 lost the sentence on the checks of the pointer that a session uses | SHOULD FIX | Fixed. The author's error: Task 34A was built again from a file that did not hold the sentence. The rule is now in the spec too (rule 5, item 50), and the plan has the sentence and a test. |
| Reviewer A, outside the round: the bench names three SPADL cards | note | Applied. The text of the growth and the bench name the SPADL cards of StatsBomb and Wyscout with 0 visits, and say that the number is of the lake of that day. |

**Round 7 of the amendment (2026-11-28), on revision 7.** Reviewer A: APPROVE, no open finding. Reviewer B: REQUEST
CHANGES, one finding and one point to consider. Revision 8 answers both.

| Finding | Severity | Disposition |
|---|---|---|
| SKTI-AM7-B01 after a re-measure, the path "do Step 8 of Task 40" restores the tree of before the removal and so wipes the reviewed fixes of the audit and of the live tier; the audit does not run again | SHOULD FIX | Fixed. No rule puts the kept result back after the audit. A condition or a budget that does not hold on a re-measured tree stops the task, and the owner decides ("O15, the tree of the rule"; item 56; plan Task 41 Step 4). After any change of the staged tree that follows the audit, the gate, the audit and the compare run again (plan Task 41 Step 5). |
| SKTI-AM7-C01 no result for the case of no go; the order of the Mac conditions and the job | CONSIDER | Applied. With no go, the commit request waits. Conditions 1 and 2 run on the Mac before the job is asked for. |

**Round 8 of the amendment (2026-11-28), on revision 8.** Both reviewers: APPROVE. Reviewer B has no open point.
Reviewer A gave two points to consider. Revision 9 applies both.

| Finding | Severity | Disposition |
|---|---|---|
| CALT-AM1-A-C23 a failure of condition 1 or 2 on the Mac must stop the step before the go request | CONSIDER | Applied. "O15, the tree of the rule" and plan Task 41 Step 4 say so. |
| CALT-AM1-A-C24 the last step does not run the live tier again | CONSIDER | Applied. The commit request names the tree that the live tier ran on, and says so if the staged tree differs from it (plan Task 41 Step 5). |

## 21. Amendment 2 (2026-12-30): a run that delegates computes to HF Jobs

The compute delegation cycle (spec `docs/specs/2026-12-29-v2-compute-delegation-design.md`, D17 and D23; ADR-023;
the amendment of ADR-019 of the same date) adds to this design. Every other value and word of the pages stays.

- **The store.** Four append-only ops tables, filled through the span buffer of this design and made with the card
  tables: `ops_delegate_fanouts`, `ops_delegate_matches`, `ops_delegate_units` and `ops_delegate_jobs`. No table of
  this design got a column.
- **A served visit.** A match whose rows came from jobs has a visit with the outcome `written` or `empty`. Its
  `build` and `score` times are 0. Its item counts are the sums over its units, so the rejected-share limits (§6 C5)
  judge a delegated run as they judge a local run. The timing limits leave out a served visit.
- **The views.** `fct_workflow_matches` has `computed_in` (`run` or `job`), the unit seconds and the CPU model of a
  served card. `fct_workflow_runs` has the job spend of the card in the run, whether that spend is final, and the
  number of served matches.
- **The pages** (through the template, C9). The Workflows page shows "in a job" with the unit seconds in place of a
  zero for Build and Score of a served visit. The median and the 90th percentile of a run count the visits that the
  run computed, and the row says how many matches came from jobs. The distribution chart and the list of the slowest
  visits leave out a served visit, and the text of each says so. The cost of a card is its process cost plus its job
  spend, and the text names both. The spend line of a run (Monitoring, Runs and the public page) names the job spend
  beside the process cost. A job spend that is not final reads "at most". A cell with no record, on a lake whose
  newest run is of an older release, reads `not recorded`.
- **Never a silent zero** (the rule of the view `fct_workflow_runs` for a cost). A local run that paid for jobs is
  not shown as free, and a job-computed match is not shown as a fast local compute.
