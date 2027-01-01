# Job records of HF Jobs (compute delegation, test T11)

Each file is one record of a job that has ended. `tests/unit/test_delegate_hf.py` reads the files, and it holds
the end class that `lakehouse.delegate.hf.end_class` gives for each record (delegation spec D11).

A file holds five fields of the record: `stage`, `message`, `created_at`, `started_at` and `finished_at`.

## Source

Seven files are real records. They come from a public file of the project silly-kicks:
`tests/scripts/hf_jobs/fixtures/real_jobinfo.json` of `karsten-s-nielsen/silly-kicks`, commit `a1a3b52f`. That file
names each record by the field `_class`. The files were made on 2026-12-30.

| File | Record (`_class`) | Change |
|---|---|---|
| `completed.json` | `completed_study` | none |
| `canceled.json` | `canceled` | none |
| `exit_1.json` | `exit_1` | none |
| `job_timeout.json` | `job_timeout` | none |
| `oom_137.json` | `oom_137` | none |
| `mount_401_auth.json` | `mount_401_auth` | the message is shortened (see below) |
| `mount_403_storage.json` | `storage_403_started_set` | the message is shortened (see below) |

A mount message names no bucket and no namespace here. Three parts of the text were replaced: the id of the volume
driver (`csi-<id>`), each bucket name (`<namespace>/<bucket>`) and the namespace of the storage limit
(`<namespace>`). No other text was changed.

## The record that is not real

`not_scheduled.json` is NOT a real record: no record of a job that passed its scheduling timeout exists. Its
field `note` says how it was made. The stage and the field names are those of the pinned client
(`huggingface_hub` 2.8.0). The message text is an assumption. Replace the file when a run shows a real record.
