"""The job-control token is confined to the two modules that start and manage HF Jobs (two-token design, §29.9).

A scheduled job under a personal namespace can only be managed by a classic `read`/`write`-role token, because HF's
fine-grained Jobs permission is organisation-only and HF OAuth has no jobs scope. Such a token also reads every repo
the owner can read, including the restricted bucket, so it must NEVER reach the lake data path. The Space therefore
holds it as a SEPARATE secret `LAKEHOUSE_HF_JOBS_TOKEN`, read in exactly two places. `HfJobsSchedule.from_env` reads
it to manage the scheduled job. `delegate.hf.open_ports` reads it as the launch token of the compute delegation
(delegation spec D12): it gives the token to the Hub client of the executor, which starts, reads and cancels jobs. It
gives the token to no job and to no storage read; `test_delegate_hf.py` holds that. Every storage and page read uses
the lake-only `HF_TOKEN`. This test fails if any other module reads the jobs-token env, so a future change cannot
quietly wire the broad token into a bucket read."""

from __future__ import annotations

from pathlib import Path
from typing import Final

from credkit import token_readers

from lakehouse.schedule.hf_jobs import JOBS_TOKEN_ENV

SRC: Final = Path(__file__).resolve().parents[2] / "src" / "lakehouse"
#: The modules allowed to read the jobs token: the schedule seam, and the HF ports of the compute delegation.
_SEAMS: Final = frozenset({"schedule/hf_jobs.py", "delegate/hf.py"})


def test_the_seams_are_the_readers_of_the_jobs_token() -> None:
    """No other module reads the token. And each seam reads it: a seam that no longer does is no seam, and its entry
    would let a later change of that module read the token with no review of this list."""
    assert JOBS_TOKEN_ENV == "LAKEHOUSE_HF_JOBS_TOKEN"  # noqa: S105 - the literal the scan looks for, not a secret
    assert token_readers("JOBS_TOKEN_ENV", JOBS_TOKEN_ENV) == _SEAMS, "the token must not reach the lake path"


def test_storage_path_reads_the_lake_token_not_the_jobs_token() -> None:
    """The HF storage builder reads `HF_TOKEN` (the lake-only token), never the jobs token. Guards the other half of
    the separation: the data path's credential is the confined one, so a page render can never use the broad token."""
    roots = (SRC / "storage" / "roots.py").read_text(encoding="utf-8")
    assert "env.get(HF_TOKEN_ENV)" in roots  # the HF lake reads HF_TOKEN
    assert JOBS_TOKEN_ENV not in roots  # and never the jobs token
