"""The limits of the compute delegation that are constants, and the evidence of every limit (delegation spec G11,
D14; test T22).

A limit that an install can change is a setting of `config.model.DelegateConfig`. A limit that follows from a
measurement of the platform is a constant here. `EVIDENCE` names the record behind each of both kinds and behind the
rule between CPU models: the entry starts with the id of the record in the spec (`R<n>`, `P<n>`, `spec D<n>`)
and holds the value. `tests/unit/test_delegate_constants.py` holds that every limit has its entry, so a changed value
with an old evidence text fails there.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

__all__ = [
    "API_REPEATS",
    "CLEAN_UP_SECONDS",
    "EVIDENCE",
    "JOB_CORES",
    "JOB_TARGET_SECONDS",
    "JOB_TIMEOUT_FLOOR_SECONDS",
    "KEY_CHECK_SHARE",
    "MEMORY_RESERVE_BYTES",
    "MOUNT_READS",
    "MOUNT_READ_SECONDS",
    "POLL_SECONDS",
    "POLL_SECONDS_MAX",
    "STAGED_BYTES_PER_PLAYER_ROW",
    "STAGE_TIME_SHARE",
    "STORAGE_HEADROOM_BYTES",
    "UNIT_TIME_FACTOR",
    "UNIT_TIME_MARGIN_SECONDS",
    "UPLOAD_BATCH_BYTES",
    "WRITE_CHECK_ROUNDS",
    "WRITE_CHECK_WAIT_SECONDS",
]

#: The interval of the polls of a fan-out, and its upper limit after rate-limit answers.
POLL_SECONDS: Final = 30
POLL_SECONDS_MAX: Final = 300
#: The most reads of the mount at one time in a job, and the time limit of one read.
MOUNT_READS: Final = 4
MOUNT_READ_SECONDS: Final = 300
#: The storage that a fan-out leaves free under the storage limit of the account.
STORAGE_HEADROOM_BYTES: Final = 20 * 10**9
#: The planned upload of a match for the storage check of an opening: this many bytes for each of its player rows.
STAGED_BYTES_PER_PLAYER_ROW: Final = 24
#: The files of a part go up in batches: a batch is sent as soon as it holds this many bytes.
UPLOAD_BATCH_BYTES: Final = 32 * 2**20
#: The memory of a job that the admission of the worker leaves free.
MEMORY_RESERVE_BYTES: Final = 4 * 2**30
#: The size of one job for the planner: this much predicted work on each of its cores.
JOB_TARGET_SECONDS: Final = 900
JOB_CORES: Final = 8
#: The shortest `timeout` of a job.
JOB_TIMEOUT_FLOOR_SECONDS: Final = 1200
#: The share of the time above `JOB_TIMEOUT_FLOOR_SECONDS` after which a staging starts no further match.
STAGE_TIME_SHARE: Final = 0.5
#: The predicted seconds and peak of the key check of a match, as a share of those of a whole-match unit.
KEY_CHECK_SHARE: Final = 0.5
#: The time limit of a unit in its job: this many times its predicted seconds, plus the margin.
UNIT_TIME_FACTOR: Final = 2
UNIT_TIME_MARGIN_SECONDS: Final = 300
#: The write check of a job: the wait before it, and the most rounds.
WRITE_CHECK_WAIT_SECONDS: Final = 30
WRITE_CHECK_ROUNDS: Final = 3
#: The most repeats of one API call.
API_REPEATS: Final = 3
#: The time after which the clean-up of a fan-out starts no further cancel, and no further state read.
CLEAN_UP_SECONDS: Final = 120

EVIDENCE: Final[Mapping[str, str]] = MappingProxyType(
    {
        "POLL_SECONDS": (
            "spec D15: the fan-out polls every 30 s, with one listing of the results of the run and one state read "
            "for each active job."
        ),
        "POLL_SECONDS_MAX": "spec D14: a rate-limit answer (429) doubles the poll interval, up to 300 s.",
        "MOUNT_READS": (
            "R26: on a dataset mount 1, 2 and 4 readers at one time are clean, 6 stall and 8 fail, so a job makes at "
            "most 4 reads of the mount at one time (spec D14)."
        ),
        "MOUNT_READ_SECONDS": (
            "R26: readers of a mount can stall, so one read of the mount has a time limit of 300 s (spec D14)."
        ),
        "STORAGE_HEADROOM_BYTES": (
            "R26: above the storage limit a large file can be lost with no error, so a fan-out leaves "
            "20,000,000,000 bytes (20 GB) free under the limit (spec D14)."
        ),
        "STAGED_BYTES_PER_PLAYER_ROW": (
            "ADR-023: in run 3 the stored parts of the 169 matches have 7.3 bytes (SkillCorner) and about 19.5 bytes "
            "(the others) for each player row, and at most about 21.5, so the storage check of an opening plans 24 "
            "bytes for each player row of a match that it stages (spec D14)."
        ),
        "UPLOAD_BATCH_BYTES": (
            "ADR-023: in run 2 one upload call took about 0.9 s for a small file, and a match has 19 to 23 files, so "
            "the files of a part go up together. A batch is sent when it holds 33,554,432 bytes (32 MiB): the "
            "coordinator does not hold a large match whole, and a time limit can end an upload between two batches."
        ),
        "MEMORY_RESERVE_BYTES": (
            "R15: a cpu-upgrade job has 32 GB and memory is its limit, so the worker leaves 4,294,967,296 bytes "
            "(4 GiB) free of the predicted peaks (spec D14)."
        ),
        "JOB_TARGET_SECONDS": (
            "R15: a whole match takes 368 to 1,533 s on one core of a cpu-upgrade job, so the planner sizes a job at "
            "900 s of predicted work on each core (15 minutes, spec D14)."
        ),
        "JOB_CORES": (
            "R15: a cpu-upgrade job has 8 CPUs by its cgroup quota (`os.cpu_count()` says 64), and all of them are "
            "usable."
        ),
        "JOB_TIMEOUT_FLOOR_SECONDS": (
            "spec D5: the shortest `timeout` of a job is 1,200 s (20 minutes, spec D14); a fan-out with less budget "
            "starts no job."
        ),
        "STAGE_TIME_SHARE": (
            "ADR-023: a staging starts no further match after 0.5 of the time that the budget has above 1,200 s, so "
            "the staged matches get their jobs (spec D7). In run 3 the upload of 163 matches took 798 s and their "
            "longest job 2,039 s, so the jobs need the larger part of the time."
        ),
        "KEY_CHECK_SHARE": (
            "ADR-023: in run 3 the first eight key checks of a job held 0.41 to 0.45 of the predicted peaks of eight "
            "whole-match units, in each of 20 jobs, and took a much smaller part of the seconds, so a key check has "
            "0.5 of both (spec D14). In run 4 one key check held at most 0.44 of the predicted peak."
        ),
        "UNIT_TIME_FACTOR": (
            "ADR-023: in run 3 no unit took more than 1.32 times its predicted seconds, so the limit of a unit in its "
            "job is 2 times its predicted seconds plus a margin (spec D14). A larger factor would end after the "
            "`timeout` of the job, and a stuck unit would never meet its limit."
        ),
        "UNIT_TIME_MARGIN_SECONDS": (
            "spec D14: the time limit of a unit has a margin of 300 s above the multiple of its predicted seconds, "
            "for the start of its process and its reads of the mount (plan Task 8); in run 3 the last key check of a "
            "job ended at most 146 s after the start of its worker."
        ),
        "WRITE_CHECK_WAIT_SECONDS": (
            "R26: a write on the mount can be lost under load, so a job waits 30 s after its last unit and then "
            "compares its output folder with the manifests (spec D8)."
        ),
        "WRITE_CHECK_ROUNDS": (
            "R26: a write on the mount can be lost under load, so a job writes a missing or short file again, in at "
            "most 3 rounds (spec D8)."
        ),
        "API_REPEATS": "spec D11: every API call has explicit timeouts and at most 3 repeats with a growing pause.",
        "CLEAN_UP_SECONDS": (
            "spec D15: the close of a fan-out and its cancels have one limit for any number of jobs; a call that the "
            "API answers takes about a second, so 120 s are enough for the jobs of a fan-out."
        ),
        "CPU_MODEL_TOLERANCE": (
            "P6: the owner chose 1e-06 for `control_fraction` between CPU models; in run 3 the largest difference of "
            "166 of the 169 matches is 9.3e-7 (ADR-023)."
        ),
        "CPU_MODEL_CELL_TOLERANCE": (
            "P22: the owner accepts a few rows that differ by at most 0.000625, one of the 1,600 grid cells of a "
            "frame; in run 3 three matches had one such frame each, with at most 4.3e-5 (ADR-023)."
        ),
        "CPU_MODEL_CELL_ROWS": (
            "P22: the owner accepts such a row once in 10,000 rows of a match; in run 3 a match with such a frame had "
            "2 of about 90,000 rows (ADR-023)."
        ),
        "delegate.min_matches": (
            "spec D5: a fan-out launches jobs only when at least 4 matches need a job; fewer is the normal state of a "
            "quiet night."
        ),
        "delegate.hf.max_jobs": (
            "P8: the owner chose 12 jobs for one fan-out to start; 25 is the value to test later (spec D14)."
        ),
        "delegate.hf.account_jobs_cap": (
            "P8: the owner chose 40 active jobs of the account to start; the job records show 49 at one time and no "
            "refusal (R26)."
        ),
        "delegate.hf.job_timeout_seconds": (
            "spec D14: a job has a `timeout` of twice its predicted time plus 10 minutes, and at most 7,200 s."
        ),
        "delegate.hf.scheduling_timeout_seconds": (
            "R26: of 12,916 jobs the median wait for a start is 5 s and 10 waited longer, so a job that does not "
            "start in 600 s is not waited for (spec D14)."
        ),
        "delegate.hf.stage_seconds": (
            "ADR-023: in run 3 the upload of 163 matches, 5.9 GB, took 798 s from the Mac Mini, so the staging of a "
            "fan-out has 1,800 s (spec D14)."
        ),
        "delegate.hf.api_outage_seconds": (
            "spec D14: a job API or a store that gives no answer for 600 s ends the fan-out (spec D15)."
        ),
        "delegate.hf.storage_limit_bytes": (
            "R26: a `403` with `storage limit reached` stops everything, and the account has 1,000 GB, which is "
            "1,000,000,000,000 bytes (spec D14)."
        ),
        "delegate.hf.layer_time_share": (
            "spec D15: the budget of a fan-out is the time to the soft deadline of its layer multiplied by 0.5, and "
            "the local loop keeps the other share. That was 5,821 s in run 4, and a full recompute of 169 matches "
            "needs about 3,700 s for its longest fan-out (ADR-023)."
        ),
        "delegate.hf.fanout_seconds": (
            "spec D15: the budget of a fan-out is at most 7,200 s, and it is that value with no soft deadline: about "
            "two times the 3,700 s that run 3 and run 4 give for a full recompute of 169 matches (ADR-023)."
        ),
    }
)
