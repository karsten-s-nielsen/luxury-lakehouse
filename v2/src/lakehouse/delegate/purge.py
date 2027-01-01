"""`lakehouse delegate purge` (delegation spec D19): delete each staged object of the bucket of the lake, or only its
blocks, after a typed confirmation.

It cancels the jobs of the lake first and waits for their ends (`delegate.command`). The CLI imports this module at the
call of the command: a command that does not delegate loads no code of the fan-out.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

from lakehouse.delegate import kinds
from lakehouse.delegate.command import held, line, not_ended, outage_text, telling_patience
from lakehouse.delegate.identity import read_lake_id, read_owner, wrong_owner
from lakehouse.delegate.jobs import LAKE_LABEL
from lakehouse.delegate.layout import BLOCK_ROOT, OWNER_MARK
from lakehouse.delegate.open import Ports, hf_ports
from lakehouse.delegate.patience import patient_ports
from lakehouse.delegate.ports import PortUnavailable

if TYPE_CHECKING:
    from lakehouse.config.model import Settings
    from lakehouse.storage.base import Storage

__all__ = ["purge"]


def purge(
    storage: Storage,
    settings: Settings,
    *,
    blocks_only: bool,
    confirm: Callable[[str], str],
    env: Mapping[str, str],
    out: Callable[[str], None],
    ports: Ports | None = None,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """`lakehouse delegate purge`: delete each object of the staging bucket of the lake, with the blocks and the owner
    mark, or with `blocks_only` only the blocks. `confirm` gets the question and gives the typed answer: the name of
    the bucket goes on, and any other answer deletes nothing. A bucket whose owner mark names another lake stops the
    command with `delegate_wrong_lake`, and nothing is deleted (spec D13, D19). The jobs of the lake are cancelled
    first, and the delete comes after their ends. 0 when the objects are gone and no job can write a new one. A saved
    config that names no bucket is a `ValueError`, and a run that holds the lease a `ConflictError`: both before any
    call of a port."""
    hf = settings.delegate.hf
    bucket = hf.bucket_id
    if bucket is None:
        raise ValueError(
            "the saved config names no staging bucket: set delegate.hf.namespace and delegate.hf.bucket with "
            "`lakehouse config set`"
        )
    root = BLOCK_ROOT if blocks_only else ""
    patience = telling_patience(out, hf.api_outage_seconds, clock=clock, sleep=sleep)
    with held(storage, "purge"):
        try:
            executor, store = patient_ports(*(ports if ports is not None else hf_ports(hf, env))(), patience)
            lake = read_lake_id(storage)
            wrong = wrong_owner(read_owner(store), lake, bucket)
            if wrong is not None:
                line(out, "stopped", kind=kinds.WRONG_LAKE, message=f"{wrong}: nothing is deleted")
                return 1
            paths = [item.path for item in store.list(root)]
            if not paths:
                line(out, "purged", bucket=bucket, blocks_only=blocks_only, deleted=0, cancelled_jobs=0)
                return 0
            question = (
                f"This deletes {'the blocks' if blocks_only else 'every object'} of the staging bucket {bucket}: "
                f"{len(paths)} object{'' if len(paths) == 1 else 's'}. Type the name of the bucket ({hf.bucket}) to "
                "go on: "
            )
            if confirm(question).strip() != hf.bucket:
                line(out, "not_confirmed", bucket=bucket, blocks_only=blocks_only, deleted=0)
                return 1
            cancelled: list[str] = []
            if not blocks_only and lake is not None:
                # A job of this lake that still runs would write into the bucket after the delete.
                for state in executor.active():
                    if state.labels.get(LAKE_LABEL) == lake:
                        executor.cancel(state.job_id)
                        cancelled.append(state.job_id)
            jobs = not_ended(executor, cancelled, patience=patience, clock=clock, sleep=sleep)
            if cancelled:
                paths = [item.path for item in store.list(root)]  # with what the jobs wrote before their ends
            # The owner mark goes last: a purge that stops in its middle leaves a bucket that is still this lake's.
            store.delete(sorted(paths, key=lambda path: path == OWNER_MARK))
            left = [item.path for item in store.list(root)]
            if left or jobs:
                line(out, "left", bucket=bucket, what=left[:20], objects=len(left), jobs=jobs)
                return 1
            facts = {"deleted": len(paths), "cancelled_jobs": len(cancelled)}
            line(out, "purged", bucket=bucket, blocks_only=blocks_only, **facts)
            return 0
        except PortUnavailable as exc:
            line(out, "stopped", kind=kinds.UNAVAILABLE, message=outage_text(exc, patience))
            return 1
