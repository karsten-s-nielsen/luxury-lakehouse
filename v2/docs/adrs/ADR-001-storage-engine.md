# ADR-001: Storage engine — DuckLake 1.1 with our own Parquet files

## Status

Accepted (2026-10-26). Owner decision: approach 1, after a measured spike (spec §10.1, §25).

## Context

v2 is an open-source lakehouse that runs on a laptop, on a Mac Mini staging host and on Hugging Face (a Space and a
scheduled Job). It needs one storage engine for all three. The engine must:

- keep tracking data small, because one tracking match holds about 1 to 3.2 million player rows;
- let each file live in the root that its match visibility selects (the lake root or the restricted root, spec §9);
- give readers a consistent catalog while a run writes;
- run with no server process.

The storage spike of 2026-10-26 measured six engines on the same sorted, integer-centimetre SkillCorner players table
(spec §25.2). The owner later moved the coordinate unit to integer millimetres (spec §29.15, 2026-10-27); the Task 30
benchmark re-measures the bytes with the final schema:

| Engine | MB per match | 2 matches after replace and maintenance | Frame-window read |
|---|---:|---:|---:|
| pyarrow tuned Parquet, own manifest | 1.29 | 2.71 | 4.3 ms |
| DuckLake + our tuned files | 1.29 | 2.72 | 14.1 ms |
| DuckLake native writer (unpartitioned / partitioned) | 4.54 / 3.45 | 8.21 / 7.55 | 34 / 42 ms |
| Delta (delta-rs, zstd) | 4.59 | 9.97 | 17.4 ms |
| Iceberg (pyiceberg + SQLite catalog, zstd) | 4.63 | 14.66 | 18.2 ms |
| DuckDB native file | 5.51 | 16.51 | 1.4 ms |
| Lance | 8.32 | 17.98 | 13.8 ms |

DuckDB's Parquet writer picks dictionary encoding for these integers, and DuckLake exposes no
`dictionary_size_limit` option. So the DuckLake native writer cannot reach the size of our tuned files.

## Decision

- Use a **DuckLake 1.1** catalog in a single DuckDB file, on **DuckDB 2.0.x** LTS.
- v2 writes **every bronze file itself** with pyarrow, in the tuned layout of spec §10.2: one file per match per table.
  It then registers each file with `ducklake_add_data_files`. A file goes to the root that its match visibility
  selects.
- Tables that hold our own files have `auto_compact = false`, because DuckLake compaction rewrites them with the larger
  dictionary-encoded writer.
- Small tables (dimensions, links, ops tables) may use the DuckLake native writer through dbt. They always go to the
  lake root, through its `data_path`.
- Every DuckDB connection comes from `lakehouse.catalog.duck.connect_duckdb`, which applies the resource caps and the
  optional `LAKEHOUSE_DUCKDB_EXTENSION_DIR`.

## Parse-memory budget (Task 30, measured 2026-10-27; spec §10.9, §25.1, §26 item 13)

Measured on the Mac Mini staging host (M4 Pro, 24 GB, macOS 26.2, Python 3.12.16, DuckDB 2.0.0), integer-millimetre
coordinates (spec §29.15), one match per provider, peak RSS sampled in the parse child process. `tests/bench/budget.json`
holds these; `uv run pytest -m bench` fails above them. The budget is the measured peak plus 25 % headroom
(author's call).

| Provider | Peak RSS (measured → budget) | Parse time | Bronze MB/match | Rows |
| --- | --- | --- | --- | --- |
| IDSSE | 8488.9 MB → 10611.1 MB | 30.1 s → 37.6 s | 19.0 → 23.8 | 146,211 frames · 3,216,642 player rows |
| SkillCorner | 485.4 MB → 606.8 MB | 1.8 s → 2.2 s | 2.53 → 3.16 | 60,530 frames · 894,982 player rows |

One IDSSE match parse peaks near 8.5 GB of RSS. That fits the Mac Mini and an HF `cpu-upgrade` Job (32 GB), but it
leaves little room on `cpu-basic` (16 GB) and forbids parsing two IDSSE matches in one process; the HF Job flavour
and concurrency (Task 33) must respect this.

## Live end-to-end (Task 31, Mac Mini, 2026-10-27; spec §17, §G2)

`tests/live/test_e2e_public_small.py` ran the full pipeline on the real public sources, two matches per active module
(StatsBomb, Wyscout, IDSSE, SkillCorner — 8 matches, 4 providers), laptop defaults, one process, §10.9 caps. Result:
every active module wrote bronze, the dbt dimensions built, the review queue held items or links, **0 matches failed**,
and a second run added and re-parsed nothing (§G2). Wall time 394.9 s for both runs together (the first with all
downloads and the full parse, the second a no-op). The two IDSSE matches with referee tracking (J03WMX, J03WN1) now
ingest after the referee-FrameSet fix (below).

## Catalog at scale (Task 32, Mac Mini, 2026-10-28; spec §26 item 4)

A scale harness replayed each of the 253 public matches from the raw archive and wrote three re-keyed replicas per
match through the normal write and commit path, so the catalog took 1,012 bronze match writes (759 replicas plus 253
originals). Measured at that peak: 763 retained version snapshots; catalog 16 GB (snapshot size min 18.1 MB, median
22.0 MB, max 27.3 MB; total 17.0 GB); native Parquet (the DuckLake-written files) 1.3 GB; the `CURRENT` snapshot
25.7 MB. Attach plus first query stayed flat at 0.067 s, about 45 times under the §19.5 3 s budget, because a reader
attaches only `CURRENT`, never the version history. Version retention (§10.8) kept 763 of the 1,038 sequences.

Caveat on the measurement: the replicas are content-identical to their originals (only `match_key` and
`native_match_id` differ), so the resolver collapses them as duplicate matches; `dim_matches` resolves to 274 and the
gold marts dedupe. The catalog, bronze and attach storage scale is therefore measured at about 1,000 matches, but the
resolved dimension is not. The native 1.3 GB is the public match mix, not the all-IDSSE projection of §25.2
(SkillCorner about 1.9 GB, IDSSE about 9.1 GB for 1,000 matches of that provider). The staging lake was restored to
the clean 253 matches after the measurement.

## Consequences

- Bronze tracking data costs about 2.5 MB per SkillCorner match and 19.0 MB per IDSSE match in integer millimetres
  (Task 30 measurement, spec §25.1, §29.15; the earlier 1.9 / 9.1 MB figures were the integer-centimetre spike).
- The IDSSE parser ingests referee and official FrameSets (Task 31): silly-kicks drops them, so v2 reconciles only the
  match-team frames with silly-kicks and writes the referee rows from its own scan, keyed by the referee's person with
  a null team in the roster. A FrameSet of an object the metadata does not name is still refused (spec §12).
- DuckLake stores registered files by absolute path, so a moved lake root needs `lakehouse relocate` (spec §10.5.1).
  DuckLake-written files are stored relative to `data_path` and re-root through `override_data_path` (spec §10.4).
- A DuckDB catalog file allows one attacher. So the writer works on a private working copy and publishes immutable
  versions (ADR-007). dbt gets the working copy only after the run detaches it.
- `CHECKPOINT` on a DuckLake attach runs DuckLake maintenance (a probe on duckdb 2.0.0 merged 3 data files into 1).
  That maintenance could delete files outside the guarded cleanup of spec §10.3 step 7. So no v2 code runs
  `CHECKPOINT` on the `lake` attach. `DETACH` flushes the catalog file, and the commit fails loudly if a WAL file
  remains (ADR-007).
- A DuckDB or DuckLake upgrade must re-run the relocation test and the snapshot-equality test (spec §26 item 6).

## Amendment (2026-11-01, T12, owner-approved; spec §10.3 step 6, §10.2, §10.8)

`CHECKPOINT` stays forbidden on the `lake` attach, but the non-bronze DuckLake-managed tables (the ops tables and any
native dimension or link) still need their small files merged, because every insert writes one data file and v2 never
runs DuckLake's auto-compaction. So the run end runs DuckLake's **targeted** maintenance on those tables only, under
v2's own control: `ducklake_rewrite_data_files` (delete threshold 0.0) for files with delete files, then
`ducklake_merge_adjacent_files` in bounded creation-time windows. Neither call deletes a file — the replaced files
leave through the guarded cleanup of spec §10.3 step 7 once their snapshots expire — so the step stays inside the
cleanup's file-safety invariant. A fail-closed guard keeps `auto_compact = false` on every bronze table before any
merge: DuckLake's rewrite still makes those files 2.7–3.5× larger (above), and they are one file per match by design.

Also (D1/D2): the process raises its open-file soft limit at every entry point before it opens a catalog, because one
DuckLake scan of a large table opens hundreds of file descriptors (300 files → 369–478; 10,000 → 834). The catalog
commands stop with a clear error below a minimum soft limit; the scheduled-task definitions carry the raised limit
(`docs/ops/deploy.md`).

## Amendment (2026-11-24): the reader attaches a local copy of a remote version (owner ruling 2026-11-24)

DuckDB 2.0.0 stops making progress on a DuckLake scan of many data files when the catalog itself is attached over
`hf://`. Measured from the AI-PC against the HF lake on 2026-11-24. The table was `spadl_actions`, with one data file per
match, so the scans selected N match keys with `list_contains`. Each case ran in a fresh process with a 90 s to 300 s cap.
A "hang" is a scan that had not returned at the cap, with idle CPU:

| Catalog attached from | `async_threads` | Match keys that completed | Match keys that hung |
|---|---|---|---|
| `hf://` (the old reader) | 16 | 15, 16 | 20, 40, 70 |
| `hf://` | 64 (the AI-PC default) | 60, 62, 63 | 64, 65, 70, 91 |
| `hf://` | 128 | 91 (5.1 s) | — |
| `hf://` | 1 | — | 91 |
| `hf://` | 0 (no async I/O) | 91 (10.0 s) | — |
| a local copy of the same version | 64 | 91 (0.6 s) | — |

In every case the data files themselves were read over `hf://`. Bronze files are registered under absolute `hf://` URIs
(`bronze/writer.py`, `reader_uri`), so the writer and dbt read bronze over `hf://` too. They attach a local working copy
of the catalog, and the nightly HF run (dbt builds and tests included) did not hang. `read_parquet` over the same 91
files completed. `http_client_pool_capacity`, `threads = 1`, the external file cache and Parquet prefetching did not
change the result. During one hang the process held 64 open connections to one HF host (async_threads 64). HF
`cpu-basic` defaults `async_threads` to 8 (one-off job, 2026-11-24). A line_breaking profile job, which reads through the
reader, printed nothing for more than 40 minutes on `cpu-basic` and was cancelled. A hang of the Ops Space pages was not
observed directly.

Decision: `CatalogReader` attaches a remote version from a local copy. It downloads the version file (versions are
create-only, so the copy is exact), checks its size and sha256 against `CURRENT`, writes it into the attachment's
private folder and removes it with the attachment. Async I/O stays at DuckDB's default everywhere. The cost is one
download of the version file per new `CURRENT` (about 10 MB on the HF lake). Tests: `tests/unit/test_reader.py` (local
copy, checksum refusal, removal) and `tests/hf/test_reader_many_files_hf_live.py` (registered `hf://` files, more than
the host's default `async_threads`, read by the Space's storage in a child process that is killed at a time limit).
Revisit when a DuckDB release fixes the remote-catalog case.

## Amendment (2026-11-26): the storage keeps the bytes of a content hash on the `HfApi` channel

The Ops Space reads the lake with its HF token only. On that channel a read of an object is a metadata request and a
download (`HfStorage.get_versioned`), and nothing kept a result. Measured on 2026-11-26 against the HF lake (91
matches, a run live):

| Where | What | Time |
|---|---|---|
| the Ops Space | anonymous `GET /` (the public Monitoring page), to the first byte | 3.3 to 4.1 s |
| the Ops Space | `GET /ops/ping` (no lake read) | 0.10 to 0.13 s |
| an HF Job on `cpu-basic` | one read of `config/settings.json` (the span `lakehouse.run.config`, two runs) | 0.21 and 0.33 s |
| the AI-PC | one read of a small object (the settings: 2.7 kB) | 0.53 to 0.59 s: the metadata request 0.05 s, the download 0.42 s |

A page render reads the same objects again: the version pointer, the settings, the progress object of each run, the
steps object and the lease generation of an open run. A warm render of the Workflows page made 4 such reads and one
listing. The Monitoring page made 12 reads, three listings and one `stat`; the Runs page 14 reads, three listings and
one `stat`. So no lake page held the page budget of 3 s and 500 ms (ingestion spec §19.5) on this lake.

Decision: `HfStorage` keeps the bytes of each content hash that it downloaded on the `HfApi` channel (`_ReadCache`).

- The key is the Xet hash of the object with its size. A Xet hash names the content, so the bytes of a hash never
  change. Every read still makes the metadata request and so sees the object's present hash: a kept entry is never
  stale, and a change of the object is read at the next read.
- The download gets the `BucketFile` of that metadata reply, not the key. `download_bucket_files` (observed with
  huggingface_hub 2.3.0) then skips its paths-info request and fetches that content hash. It still makes one HEAD
  request for the object's download route. So a read that downloads makes the metadata request, that HEAD, and the
  requests of the transfer itself. The bytes and the version tag of `get_versioned` are of one version, also when a
  writer replaces the object in between. This assumes that the bucket still serves the content of the earlier hash
  at that moment.
  That is not verified; if it does not, the read fails with the library's error, and the next read gets the new hash.
- A download whose size is not the object's size raises `IntegrityError` and is not kept. An object that a writer
  deleted in between reads as `FileNotFoundError`, as before: the HEAD request fails with `RemoteEntryNotFoundError`
  (seen on the real bucket, 2026-11-26). An object of zero bytes needs no request, so such an object reads as empty
  when a writer deleted it in between.
- The cache keeps at most 64 MiB (`_READ_CACHE_BYTES`). The entry that was read longest ago leaves first, and an
  object above the bound is not kept. The largest object of a render is the catalog file of a version (12.6 MB).
- A read through the S3 gateway (the Job: the lease, `CURRENT`, the catalog versions, the data files) is one request.
  It is not changed and keeps nothing.

Measured from the AI-PC on the same lake, before and after (the first render and the warm renders of each page, as the
live Space test renders them):

| Page | First render | Warm render | Storage calls of a warm render |
|---|---|---|---|
| Workflows | 6.22 s to 1.58 s | 2.31-2.42 s to 0.22-0.24 s | 5 calls, 2.30 s to 0.22 s |
| Monitoring (the first route: it pays the cold downloads) | 8.78 s to 6.03 s | 8.03-8.09 s to 1.23-1.39 s | 16 calls, 7.16 s to 0.72 s |
| Runs | 9.16 s to 1.91 s | 9.17-10.31 s to 1.39-1.86 s | 18 calls, 8.64 s to 0.83 s |
| Review | 3.98 s to 2.02 s | 3.36-4.20 s to 1.72-2.02 s | not listed |
| Data sources | 3.61 s to 1.27 s | 3.36-3.64 s to 1.14-1.31 s | not listed |

The pages ran in this order in one process: Monitoring, Runs, Review, Data sources, Workflows. With the amendment the
first render of a later page finds the objects that an earlier page read, so only the Monitoring row is a cold first
render. A cold first render of the Workflows page, in a process of its own, took 4.2 to 4.5 s with the amendment: 2.5 s
in 10 storage calls (one download each of the version pointer, the catalog file, the lease generation and the steps
object), and the rest in the catalog session and the queries. So from the AI-PC a cold first render stays above the
3 s of a first load. A new catalog version costs a part of it again: the pointer and the catalog file change.

A kept read costs the metadata request: 0.03 to 0.06 s from the AI-PC. The amendment does not change the number of
requests of a render. A warm Monitoring render still makes 13 metadata requests and three listings, and a warm Runs
render 15 and three; both opened a catalog session again, which is the other half of their 1.4 s (in the code of
2026-11-26 each catalog read attached the version; since the amendment of 2026-11-30 a warm render attaches nothing).
So from the AI-PC the four pages of earlier cycles stayed above 500 ms.

Measured inside HF on 2026-11-26, in a `cpu-basic` Job on the test image against the same lake, with a run live. The
Job rendered the pages with the cache and, in a fresh process each, with the cache switched off. "Cache off"
downloads at every read. It makes one request a read fewer than the code before the amendment, so it shows a little
less than the cost of that code.

| What | Cache off | With the cache |
|---|---|---|
| one read of `config/settings.json`, after the first | 0.16 to 0.19 s | 0.013 to 0.030 s |
| Workflows, a cold first render in a process of its own | 2.22 and 2.47 s | 1.53, 1.63 and 1.74 s |
| Workflows, warm | 0.64 to 0.74 s | 0.07 to 0.10 s |
| Monitoring, warm | 2.40 to 2.59 s | 0.59 to 0.71 s |
| Runs, warm | 2.80 to 2.94 s | 0.70 to 0.72 s |
| Review, warm | 1.21 to 1.60 s | 0.75 to 0.85 s |
| Data sources, warm | 1.10 to 1.28 s | 0.56 to 0.61 s |

On the Ops Space itself, the anonymous `GET /` took 2.9 to 4.1 s to the first byte before the amendment (nine
requests) and 0.69 to 0.75 s with it (eight requests, after the first request of the new process, which took 3.2 s).

So in HF the Workflows page held 3 s and 500 ms with the amendment, and it did not hold 500 ms without it. The four
pages of earlier cycles were 1.4 to 4.4 times faster (Review the least, Monitoring the most) and stayed above 500 ms
warm: a warm Monitoring render spent 0.2 s in 16 storage calls and about 0.45 s in the catalog session and the
queries, because each catalog read attached the version. The amendment of 2026-11-30 takes that attachment out of a
warm render.

Tests: `tests/unit/test_storage_hf_mocked.py` (one download for a repeated read; the new bytes after a change, also at
the same size; the bytes of the version tag; the bound and the order in which entries leave; the size check; the
deleted object; no kept gateway read). The fake bucket API of that file names content by its hash, as a Xet bucket
does.

## Amendment (2026-11-30): one kept reader for the page services (telemetry spec O15)

Before this amendment each catalog read of a page service attached the current version again, so a warm render
opened a catalog session for each read. Telemetry spec O15 gives a process one `CatalogReads` for its page services.
Its reader keeps one attachment for a version, and a read attaches only when `CURRENT` names a new version. A warm
render on one version reads `CURRENT` and the objects of its page, and attaches nothing.

The measurement is `scripts/page_render_times.py --renders 5`: the first render and five warm renders of each lake
page (`render_for(route, services, "operator")`, the path of the live Space test) and of the detail of a compute card
(`on_pick_card` for the first active compute card, the path of the latency test). The pages render in one process
in the order of the tables below. So only the first row is a cold first render: it pays the first attachment of the
catalog and the first downloads of the storage.

Inside HF, job 1 of the measurement (2026-11-30, job `6b0d6bb16c5d61fff1914f2d`, `cpu-basic` with 2 CPUs, on the
test image): the code of the tree `be8a0df2`; the production lake with no run live, `current_seq` 141 at the start
and at the end; 10 runs with a match visit and 2 960 visit rows; one attachment for the whole job; peak resident
memory 406.2 MB after the first page and 538.4 MB at the end. Beside it are the warm times of 2026-11-26 in HF: with
the read cache, with a run live, and with an attachment for each catalog read.

| Page | First render | Warm render | Warm render, 2026-11-26 |
|---|---|---|---|
| Monitoring (the first route: the cold start of the process) | 5.35 s | 0.32 to 0.34 s | 0.59 to 0.71 s |
| Data sources | 0.20 s | 0.08 to 0.09 s | 0.56 to 0.61 s |
| Runs | 0.67 s | 0.34 to 0.35 s | 0.70 to 0.72 s |
| Review | 1.00 s | 0.23 to 0.24 s | 0.75 to 0.85 s |
| Workflows | 0.59 s | 0.04 s | 0.07 to 0.10 s |
| The detail of a compute card | 0.52 s | 0.03 to 0.06 s | not measured |

In job 1 (the tree `be8a0df2`, with the kept result of the Workflows service) each warm render held 500 ms. The
first render of Monitoring was above the 3 s of a first load. It is the cold start of the process, and the job does
not split it into the first attachment, the first downloads and the page. It goes to the owner as an open point
(telemetry spec O15, "a page above a budget").

On the Mac (2026-11-29; the code of the tree `f7e635bf`; the Mac lake with no run live, `current_seq` 505 at the
start and at the end; 9 runs with a match visit and 6 413 visit rows; one attachment for the whole run; peak
resident memory 298.2 MB after the first page and 383.6 MB at the end):

| Page | First render | Warm render |
|---|---|---|
| Monitoring | 0.155 s | 0.019 to 0.023 s |
| Data sources | 0.024 s | 0.019 to 0.022 s |
| Runs | 0.023 s | 0.021 to 0.024 s |
| Review | 0.049 s | 0.040 to 0.045 s |
| Workflows | 0.055 s | 0.001 s |
| The detail of a compute card | 0.059 s | 0.0003 to 0.0004 s |

The measure of one year (the Mac, the same tree, `tests/bench/test_workflows_page_history.py`: a seeded lake of 365
runs and 132 860 visit rows): the Workflows page took 0.238 s for its first render and 0.001 s for each warm render;
the detail of `pitch_control` took 0.100 s and 0.001 s; one attachment. Both held 3 s and 500 ms with the kept
result of the Workflows service.

Telemetry spec O15 measures the tree without that kept result, and ADR-019 records the result. On the Mac
(2026-11-30; the code of the tree `d8a54036`, with no kept result): the latency test passed five times of five; the
measure of one year took 0.232 s for the first render of the page and 0.086 to 0.095 s for each warm render, and
0.111 s and 0.101 to 0.108 s for the detail, with one attachment. The script on the Mac lake (no run live,
`current_seq` 505 at the start and at the end; 9 runs with a match visit and 6 413 visit rows; one attachment for
the whole run; peak resident memory 293.7 MB after the first page and 407.1 MB at the end):

| Page | First render | Warm render |
|---|---|---|
| Monitoring | 0.126 s | 0.017 to 0.019 s |
| Data sources | 0.020 s | 0.016 to 0.017 s |
| Runs | 0.020 s | 0.018 s |
| Review | 0.044 s | 0.040 to 0.068 s |
| Workflows | 0.055 s | 0.031 to 0.032 s |
| The detail of a compute card | 0.072 s | 0.045 to 0.049 s |

Inside HF, job 2 of the measurement (2026-11-30, job `6b0d75ea6c5d61fff19158b7`, `cpu-basic` with 2 CPUs, on the
test image): the code of the tree `9a847834`, with no kept result of the Workflows service; the lake of job 1 (no run
live, `current_seq` 141 at the start and at the end, 10 runs with a match visit and 2 960 visit rows); one
attachment for the whole job; peak resident memory 432.3 MB after the first page and 603.5 MB at the end.

| Page | First render | Warm render | Warm render, job 1 |
|---|---|---|---|
| Monitoring (the first route: the cold start of the process) | 4.78 s | 0.32 to 0.35 s | 0.32 to 0.34 s |
| Data sources | 0.20 s | 0.08 to 0.14 s | 0.08 to 0.09 s |
| Runs | 0.65 s | 0.33 to 0.43 s | 0.34 to 0.35 s |
| Review | 0.85 s | 0.21 to 0.25 s | 0.23 to 0.24 s |
| Workflows | 0.57 s | 0.15 to 0.19 s | 0.04 s |
| The detail of a compute card | 0.52 s | 0.15 to 0.18 s | 0.03 to 0.06 s |

With no kept result, a warm render of the Workflows page or of the detail reads the catalog in one session, and each
warm render in HF holds 500 ms. The first render of Monitoring is again above 3 s (4.78 s): the open point above.

A render while a run is live (reviewer B, SKTI-AM1I-r4-B01). A card whose last run is open gets a limit check at
each read; the kept result made that check once for a version. A probe measured this case on the Mac (2026-11-30; a
one-off script, not in the repository): the lake of one year of the bench, as it is and after one more run in which
every compute card visited 20 matches and no step ended. Then the last run of every card is open (an upper bound).

| Tree | Case | Page, first | Page, warm | Detail, first | Detail, warm |
|---|---|---|---|---|---|
| `2f78adca`, with the kept result | no run live | 0.291 s | 0.001 s | 0.095 s | 0.001 s |
| `2f78adca`, with the kept result | every card open | 0.158 s | 0.001 s | 0.098 s | 0.001 s |
| `9a847834`, no kept result | no run live | 0.228 s | 0.084 to 0.119 s | 0.112 s | 0.096 to 0.108 s |
| `9a847834`, no kept result | every card open | 0.168 s | 0.084 to 0.092 s | 0.107 s | 0.099 to 0.106 s |

On the Mac the checks of the open cards add no time that the probe can see. On Windows, reviewer B measured about
0.2 s more with every card open. In HF this case is not measured: a job of the measurement runs when no run is live.

Tests: `tests/unit/test_services_catalog.py` (the reads of one version attach one time; a new version attaches one
more time; a failed attachment is not kept; each construction of a reader in the package and the scripts names its
environment), `tests/unit/test_page_render_times.py` (the lines of the script, and a run that is not a measurement),
`tests/e2e/test_page_latency.py` and `tests/bench/test_workflows_page_history.py`.
