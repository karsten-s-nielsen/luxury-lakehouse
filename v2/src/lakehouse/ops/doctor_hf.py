"""`lakehouse doctor --hf`: the HF install, read-only from a workstation (local-install spec §10.3).

Six checks, each with the token it uses, from the workstation's credentials file: `LAKEHOUSE_HF_DEPLOY_TOKEN` for the
Space repos (through the deploy module, its only reader), `LAKEHOUSE_HF_JOBS_TOKEN` through the jobs seam for the
scheduled job, and `HF_TOKEN` for the lake. A check whose token is missing is `skip` and names the token. The checks
write nothing, and every text passes the masker. The Space contract's names are kept here and in the Space README;
a test keeps the two equal.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Final, NamedTuple, Protocol

from huggingface_hub.errors import HfHubHTTPError

from lakehouse.catalog.publish import read_current
from lakehouse.config.store import ConfigStore
from lakehouse.deploy.hf import SpaceApi, deploy_token, deploy_token_set, space_stamp
from lakehouse.deploy.hosts import HfTarget
from lakehouse.errors import LakehouseError
from lakehouse.mask import Masker, secret_values
from lakehouse.ops.doctor import CheckResult, CheckState
from lakehouse.runs.failures import newest_failure_records
from lakehouse.schedule.base import ScheduleStatus
from lakehouse.schedule.hf_jobs import SCHEDULED_JOB_ID_ENV, jobs_token_set
from lakehouse.storage.base import Storage
from lakehouse.storage.roots import HF_TOKEN_ENV

__all__ = ["HF_CHECK_IDS", "SPACE_SECRETS", "SPACE_VARIABLES", "HfDoctorContext", "JobsView", "run_hf_checks"]

#: The Space variables of the contract (deploy/space/README.md); HF sets the OAuth ones itself.
SPACE_VARIABLES: Final = ("LAKEHOUSE_LAKE_ROOT", "LAKEHOUSE_RESTRICTED_ROOT", "OPS_ALLOWED_USERS", SCHEDULED_JOB_ID_ENV)
#: The Space secrets of the contract that an owner sets; the HF API lists no secret names, so they are a manual step.
SPACE_SECRETS: Final = ("HF_TOKEN", "LAKEHOUSE_HF_JOBS_TOKEN", "LAKEHOUSE_SESSION_SECRET")
_DEPLOY_TOKEN: Final = "LAKEHOUSE_HF_DEPLOY_TOKEN"  # noqa: S105 - the name in a skip reason; deploy.hf reads it
_JOBS_TOKEN: Final = "LAKEHOUSE_HF_JOBS_TOKEN"  # noqa: S105 - the name in a skip reason; the jobs seam reads it
_JOB_DONE: Final = frozenset({"COMPLETED", "RUNNING", "SCHEDULED"})


class JobsView(Protocol):
    def status(self) -> ScheduleStatus: ...

    def spec(self) -> Any: ...  # cron, flavor, timeout, suspended (`schedule.hf_jobs.ScheduledJobSpec`)


@dataclass(frozen=True)
class HfDoctorContext:
    env: Mapping[str, str]  # the workstation's environment, with its credentials file loaded
    target: HfTarget
    api: SpaceApi
    jobs: Callable[[], JobsView]
    open_lake: Callable[[], Storage]
    main_tree: Callable[[], str | None]  # the workstation's `main:v2` tree


class _Skip(Exception):  # noqa: N818 - a check's outcome, not an error
    """The check does not run; the message names the missing token."""


Finding = tuple[CheckState, str, str | None]


def _token(present: bool, name: str) -> None:
    if not present:
        raise _Skip(f"{name} is not set: add it to the workstation's credentials file (deploy.md: HF credentials)")


def _space(ctx: HfDoctorContext) -> Finding:
    _token(deploy_token_set(ctx.env), _DEPLOY_TOKEN)
    token = deploy_token(ctx.env).get_secret_value()
    target = ctx.target
    runtime = ctx.api.get_space_runtime(target.ops_space, token=token)
    raw_stage = getattr(runtime, "stage", None)
    stage = str(getattr(raw_stage, "value", raw_stage))
    if stage != "RUNNING":
        fix = f"see the Space's logs; then lakehouse deploy hf-space --confirm {target.ops_space}"
        return "fail", f"the ops Space {target.ops_space} is {stage}", fix
    builds = {space: space_stamp(ctx.api, space, token) for space in (target.ops_space, target.job_space)}
    findings: list[str] = []
    for space, stamp in builds.items():
        if stamp is None:
            findings.append(f"{space} has no BUILD.json (deployed before lakehouse deploy hf-*)")
    trees = {space: stamp.tree for space, stamp in builds.items() if stamp is not None}
    if len(set(trees.values())) > 1:
        findings.append(
            f"the ops Space runs the tree {trees[target.ops_space][:12]}, the job image {trees[target.job_space][:12]}"
        )
    main = ctx.main_tree()
    if main is not None and trees and any(tree != main for tree in trees.values()):
        findings.append(f"main's v2 tree is {main[:12]}")
    if findings:
        fix = (
            f"lakehouse deploy hf-space --confirm {target.ops_space} and lakehouse deploy hf-job --confirm "
            f"{target.job_space} (each with the owner's go)"
        )
        return "warn", "; ".join(findings), fix
    tree = next(iter(trees.values()))
    return "ok", f"the ops Space runs; both Spaces run the tree {tree[:12]}, as main does", None


def _schedule(ctx: HfDoctorContext) -> Finding:
    _token(jobs_token_set(ctx.env), _JOBS_TOKEN)
    target = ctx.target
    try:
        spec = ctx.jobs().spec()
    except (LakehouseError, HfHubHTTPError) as exc:
        fix = f"check scheduled_job_id in the hosts file and {_JOBS_TOKEN}"
        return "fail", f"the scheduled job {target.scheduled_job_id} cannot be read: {exc}", fix
    detail = f"cron {spec.cron}, {spec.flavor}, timeout {spec.timeout} s, {'suspended' if spec.suspended else 'active'}"
    if deploy_token_set(ctx.env):
        token = deploy_token(ctx.env).get_secret_value()
        variables = ctx.api.get_space_variables(target.ops_space, token=token)
        named = variables.get(SCHEDULED_JOB_ID_ENV)
        value = None if named is None else str(getattr(named, "value", named))
        if value != target.scheduled_job_id:
            fix = f"set the Space variable {SCHEDULED_JOB_ID_ENV} to the scheduled job's id (deploy.md: Space config)"
            return (
                "fail",
                f"{SCHEDULED_JOB_ID_ENV} of the ops Space names {value}, the hosts file {target.scheduled_job_id}",
                fix,
            )
    else:
        detail += f"; the Space variable is not compared without {_DEPLOY_TOKEN}"
    if spec.suspended:
        fix = "resume it once its image builds: HfApi().resume_scheduled_job (deploy.md: Job image and scheduled job)"
        return "warn", f"the scheduled job is suspended ({detail})", fix
    return "ok", detail, None


def _last_job(ctx: HfDoctorContext) -> Finding:
    _token(jobs_token_set(ctx.env), _JOBS_TOKEN)
    status = ctx.jobs().status()
    stage = status.last_result
    if stage is None:
        raise _Skip("the scheduled job has not run yet")
    if stage in _JOB_DONE:
        return "ok", f"the last scheduled job: {stage}", None
    reason = ""
    if ctx.env.get(HF_TOKEN_ENV):
        records, _total = newest_failure_records(ctx.open_lake(), limit=1)
        if records:
            reason = f"; the last failed run: {records[0].reason}"
    fix = "read the job's log: hf jobs logs <namespace>/<job id> (deploy.md: Job image and scheduled job)"
    return "fail", f"the last scheduled job: {stage}{reason}", fix


def _variables(ctx: HfDoctorContext) -> Finding:
    _token(deploy_token_set(ctx.env), _DEPLOY_TOKEN)
    token = deploy_token(ctx.env).get_secret_value()
    variables = ctx.api.get_space_variables(ctx.target.ops_space, token=token)
    missing = [name for name in SPACE_VARIABLES if name not in variables]
    if missing:
        return "fail", f"missing Space variables: {', '.join(missing)}", "set them in the Space settings (deploy.md)"
    raise _Skip(
        f"the Space variables are set; the HF API lists no secret names: check {', '.join(SPACE_SECRETS)} in the "
        "Space settings (deploy.md: Space configuration)"
    )


def _bucket(ctx: HfDoctorContext) -> Finding:
    _token(bool(ctx.env.get(HF_TOKEN_ENV)), HF_TOKEN_ENV)
    try:
        current = read_current(ctx.open_lake())
    except FileNotFoundError:
        return "warn", f"the lake bucket {ctx.target.lake_bucket} has no catalog yet", "the first HF Job run writes it"
    except (LakehouseError, OSError, ValueError) as exc:
        return (
            "fail",
            f"the lake bucket {ctx.target.lake_bucket} does not answer a read: {exc}",
            f"check {HF_TOKEN_ENV}",
        )
    return "ok", f"the lake bucket answers: catalog version {current.seq}", None


def _retired_keys(ctx: HfDoctorContext) -> Finding:
    _token(bool(ctx.env.get(HF_TOKEN_ENV)), HF_TOKEN_ENV)
    try:
        found = ConfigStore(ctx.open_lake()).retired_keys()
    except FileNotFoundError:
        raise _Skip("the HF lake has no saved config") from None
    if found:
        # the roots are options of the CLI itself, before the command; an HF lake needs both (Task 21)
        roots = f"--lake hf://buckets/{ctx.target.lake_bucket} --restricted hf://buckets/{ctx.target.restricted_bucket}"
        fix = f"lakehouse {roots} config prune (the owner's go)"
        return "warn", f"retired keys: {', '.join(found)}", fix
    return "ok", "no retired key", None


class _HfCheck(NamedTuple):
    id: str
    proves: str
    run: Callable[[HfDoctorContext], Finding]


HF_CHECKS: Final[tuple[_HfCheck, ...]] = (
    _HfCheck("hf.space", "the ops Space runs, and both Spaces run main's build", _space),
    _HfCheck("hf.schedule", "the scheduled job exists, the Space names it, and it is not suspended", _schedule),
    _HfCheck("hf.last_job", "the last scheduled job did not fail", _last_job),
    _HfCheck("hf.variables", "the Space holds the variables of its contract", _variables),
    _HfCheck("hf.bucket", "the lake bucket answers a read", _bucket),
    _HfCheck("hf.retired_keys", "the saved config of the HF lake holds no retired key", _retired_keys),
)
HF_CHECK_IDS: Final = tuple(check.id for check in HF_CHECKS)


def _one(check: _HfCheck, ctx: HfDoctorContext, masker: Masker) -> CheckResult:
    try:
        state, detail, fix = check.run(ctx)
    except _Skip as skip:
        state, detail, fix = "skip", str(skip), None
    except Exception as exc:  # noqa: BLE001 - a broken check is reported as failed and never hides the others
        state, detail, fix = "fail", f"{type(exc).__name__}: {exc}", "fix what it names, then lakehouse doctor --hf"
    return CheckResult(
        check.id, check.proves, state, masker.mask_text(detail), None if fix is None else masker.mask_text(fix)
    )


def run_hf_checks(ctx: HfDoctorContext) -> list[CheckResult]:
    """The six HF checks of spec §10.3, in order."""
    masker = Masker(secret_values(ctx.env))
    return [_one(check, ctx, masker) for check in HF_CHECKS]
