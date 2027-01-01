"""The health of one staging bucket, for `lakehouse doctor --hf` (delegation spec D19, check `hf.staging`).

The check proves five facts, in this order:

1. The bucket exists and is private. A bucket that is not private gets no further call (spec D13).
2. Its owner mark names this lake, or the bucket has none. A bucket of another lake gets no further call.
3. No step is blocked for the code of this release.
4. The staging token writes, lists and deletes one probe object.
5. The launch token reads the job list of the namespace.

The check writes one object, under `PROBE_ROOT`, and deletes it. That folder is outside `in/` and `out/`, so no job
mounts it and no fan-out reads it. The check writes no owner mark and gives the lake no id: the first fan-out does
both. A probe object that an earlier run could not delete is deleted with the present one.

This module knows the two ports and not the Hub. A text names a token by the name of its variable; no text holds a
value.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any, Final, Literal, cast

from lakehouse.delegate.identity import read_owner, wrong_owner
from lakehouse.delegate.layout import BLOCK_ROOT, block_prefix
from lakehouse.delegate.ports import TOKEN, Executor, NotPrivate, PortUnavailable, StagingStore, private_ports

__all__ = [
    "LAUNCH_TOKEN_NAME",
    "PROBE_ROOT",
    "STAGING_TOKEN_NAME",
    "Bucket",
    "Finding",
    "bucket_findings",
]

#: The names of the variables of the two tokens (spec D12), for a text. `delegate.hf` reads the values, and a test
#: holds these names equal to the names that it reads.
LAUNCH_TOKEN_NAME: Final = "LAKEHOUSE_HF_JOBS_TOKEN"  # noqa: S105 - the name of a variable, not a secret
STAGING_TOKEN_NAME: Final = "LAKEHOUSE_HF_STAGING_TOKEN"  # noqa: S105 - the name of a variable, not a secret
#: The folder of the probe objects of the check.
PROBE_ROOT: Final = "doctor/"

_PROBE_BODY: Final = b"lakehouse doctor --hf: a probe object. The check that wrote it deletes it.\n"
_AGAIN: Final = "lakehouse doctor --hf again"
_OWN_BUCKET: Final = "lakehouse config set delegate.hf.bucket <bucket> names another bucket"

#: A finding of the check: `warn` or `fail`, what was found, and the fix.
Finding = tuple[Literal["warn", "fail"], str, str | None]


@dataclass(frozen=True)
class Bucket:
    """What the check knows of a staging bucket before it calls a port."""

    namespace: str
    id: str  # on the Hub: `<namespace>/<bucket>`
    lake: str | None  # the id of the lake; None: the lake has no id yet (it gets one at its first fan-out)
    code_id: str  # of the code of this release: a block is for one code id
    same_tokens: bool  # the two tokens have one value (spec D12, the interim)


def _why(exc: PortUnavailable, token: str) -> str:
    """Why a call of a port failed, in words."""
    return f"the Hub refuses {token}" if exc.cause == TOKEN else exc.cause


def _usable(store: StagingStore, bucket: Bucket, findings: list[Finding], notes: list[str]) -> bool:
    """Facts 1 and 2. False: the bucket gets no further call."""
    try:
        private = store.private()
    except PortUnavailable as exc:
        if exc.cause == TOKEN:
            detail = f"the staging bucket {bucket.id} does not exist, or {STAGING_TOKEN_NAME} cannot read it"
            fix = f"make the private bucket {bucket.id}, or give the token the right to it; then {_AGAIN}"
        else:
            detail = f"the staging bucket {bucket.id} gave no reading of its privacy ({exc.cause})"
            fix = _AGAIN
        findings.append(("fail", detail, fix))
        return False
    if not private:
        fix = f"make {bucket.id} private in its settings on the Hub, or {_OWN_BUCKET}"
        findings.append(("fail", f"the staging bucket {bucket.id} is not private: no object goes into it", fix))
        return False
    owner = read_owner(store)
    if owner is None:
        notes.append("it has no owner mark yet (the first fan-out writes it)")
        return True
    wrong = wrong_owner(owner, bucket.lake, bucket.id)
    if wrong is not None:
        findings.append(("fail", f"{wrong}: a copy of a lake needs its own bucket", _OWN_BUCKET))
        return False
    notes.append("its owner mark names this lake")
    return True


def _step(store: StagingStore, path: str) -> str:
    """The step of a block object, from its body. A body that does not give it: the last part of the path."""
    slug = path.rsplit("/", 1)[-1]
    try:
        body: Any = json.loads(store.read(path))
    except (FileNotFoundError, ValueError):
        return slug
    step: Any = cast("dict[str, Any]", body).get("step") if isinstance(body, dict) else None
    return step if isinstance(step, str) and step else slug


def _blocks(store: StagingStore, bucket: Bucket, findings: list[Finding], notes: list[str]) -> None:
    """Fact 3. A block of another code id stops no fan-out of this release, so it is a note."""
    paths = [item.path for item in store.list(BLOCK_ROOT)]
    mine = [path for path in paths if path.startswith(block_prefix(bucket.code_id))]
    if mine:
        steps = ", ".join(sorted(_step(store, path) for path in mine))
        fix = (
            "a release with other code ends the block. For a cause on this machine (a full disk, a lost volume): "
            f"lakehouse delegate purge --blocks, then {_AGAIN}"
        )
        findings.append(("fail", f"blocked for this release, so the step starts no job: {steps}", fix))
    others = len(paths) - len(mine)
    if others:
        notes.append(f"{others} block{'' if others == 1 else 's'} of another release")


def _probe(store: StagingStore, executor: Executor, bucket: Bucket, findings: list[Finding]) -> None:
    """Fact 4. The write goes through the private form of the store, which reads the privacy again before it."""
    path = f"{PROBE_ROOT}probe-{uuid.uuid4().hex}"
    _, guarded = private_ports(executor, store)
    try:
        guarded.put(path, _PROBE_BODY)
    except NotPrivate:
        findings.append(("fail", f"the staging bucket {bucket.id} is not private: no object goes into it", _AGAIN))
        return
    except PortUnavailable as exc:
        detail = f"{STAGING_TOKEN_NAME} cannot write to the staging bucket {bucket.id}"
        fix = f"give the token the right to write to {bucket.id}; then {_AGAIN}"
        findings.append(("fail", f"{detail} ({_why(exc, STAGING_TOKEN_NAME)})", fix))
        return
    left = {path}
    try:
        listed = [item.path for item in store.list(PROBE_ROOT)]
    except PortUnavailable as exc:
        detail = f"{STAGING_TOKEN_NAME} cannot list the staging bucket {bucket.id}"
        findings.append(("fail", f"{detail} ({_why(exc, STAGING_TOKEN_NAME)})", _AGAIN))
    else:
        left.update(listed)  # with each probe object that an earlier run left
        if path not in listed:
            detail = f"the listing of the staging bucket {bucket.id} does not hold the probe object {path}"
            findings.append(("fail", f"{detail}, which the check wrote: a fan-out would lose its results", _AGAIN))
    try:
        store.delete(sorted(left))
        still = [item.path for item in store.list(PROBE_ROOT)]
    except PortUnavailable as exc:
        detail = f"{STAGING_TOKEN_NAME} cannot delete the probe object {path} of the staging bucket {bucket.id}"
        fix = f"give the token the right to delete in {bucket.id}; {_AGAIN} deletes the probe objects that are left"
        findings.append(("fail", f"{detail} ({_why(exc, STAGING_TOKEN_NAME)})", fix))
        return
    if still:
        detail = f"the staging bucket {bucket.id} still lists {', '.join(still)} after the delete of the check"
        findings.append(("fail", detail, f"{_AGAIN} deletes the probe objects that are left"))


def _jobs(executor: Executor, bucket: Bucket, findings: list[Finding], notes: list[str]) -> None:
    """Fact 5."""
    try:
        active = executor.active()
    except PortUnavailable as exc:
        detail = f"{LAUNCH_TOKEN_NAME} cannot read the jobs of {bucket.namespace}"
        fix = f"give the token the right to the jobs of {bucket.namespace}; then {_AGAIN}"
        findings.append(("fail", f"{detail} ({_why(exc, LAUNCH_TOKEN_NAME)})", fix))
        return
    notes.append(f"{len(active)} active job{'' if len(active) == 1 else 's'} of {bucket.namespace}")


def bucket_findings(store: StagingStore, executor: Executor, bucket: Bucket) -> tuple[list[Finding], list[str]]:
    """The findings of the staging bucket, and the notes of a bucket with no finding. No finding: the bucket is
    private, its owner mark is right, no step is blocked, the staging token writes, lists and deletes, and the launch
    token reads the jobs."""
    findings: list[Finding] = []
    notes: list[str] = []
    if _usable(store, bucket, findings, notes):
        _blocks(store, bucket, findings, notes)
        _probe(store, executor, bucket, findings)
        _jobs(executor, bucket, findings, notes)
    if bucket.same_tokens:
        detail = (
            f"{LAUNCH_TOKEN_NAME} and {STAGING_TOKEN_NAME} have the same value: the token that starts jobs also "
            "writes the staging bucket"
        )
        fix = (
            f"make a fine-grained token with the right to write to {bucket.id} only, and put it under "
            f"{STAGING_TOKEN_NAME} in the credentials file (one classic token under both names is the interim)"
        )
        findings.append(("warn", detail, fix))
    return findings, notes
