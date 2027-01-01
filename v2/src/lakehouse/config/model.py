"""The config model (spec §8): modules with an active switch and a filter, the schedule, retention and resource caps.

Every model is frozen. The config is versioned outside the catalog by `lakehouse.config.store`. Clause ids go only into
parameterised SQL and JSON values; they never form a storage key, a file path or SQL text.
"""

from __future__ import annotations

import re
from importlib import resources
from typing import Annotated, Any, Final, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

ModuleId = Literal[
    "statsbomb_public",
    "wyscout_public",
    "idsse_public",
    "skillcorner_public",
    "gradientsports_public",
    "idsse_pining",
    "statsbomb_pining",
    "skillcorner_pining",
    "gradientsports_pining",
]
MODULE_IDS: Final[tuple[ModuleId, ...]] = (
    "statsbomb_public",
    "wyscout_public",
    "idsse_public",
    "skillcorner_public",
    "gradientsports_public",
    "idsse_pining",
    "statsbomb_pining",
    "skillcorner_pining",
    "gradientsports_pining",
)
STATSBOMB_MODULES: Final[frozenset[str]] = frozenset({"statsbomb_public", "statsbomb_pining"})
InstallKind = Literal["laptop", "hf", "staging"]

# spec §20: clause ids are validated before use
_CLAUSE_ID: Final = re.compile(r"^[A-Za-z0-9_:\-/.]+$")
_MEMORY_LIMIT: Final = re.compile(r"^[0-9]+(?:\.[0-9]+)?(?:KB|MB|GB|TB)$")
_CRON_FIELD: Final = re.compile(r"^[0-9*/,\-]+$")
#: A namespace or a bucket name of HF: the form of a part of an HF root (`storage/roots.py`).
_HF_NAME: Final = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
_CRON_MACROS: Final = frozenset({"@hourly", "@daily", "@weekly", "@monthly", "@yearly", "@annually"})


def _check_clause_id(value: str) -> str:
    if not _CLAUSE_ID.match(value):
        raise ValueError(f"invalid id {value!r}: allowed characters are letters, digits and _ : - / .")
    if ".." in value.split("/") or value == "..":
        raise ValueError(f"invalid id {value!r}: a '..' part is not allowed")
    return value


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class CompetitionClause(_Frozen):
    """One competition with a list of seasons, or "all" seasons (live: a later season is included automatically)."""

    kind: Literal["competition"] = "competition"
    competition_id: str
    seasons: list[str] | Literal["all"]

    @field_validator("competition_id")
    @classmethod
    def _competition(cls, value: str) -> str:
        return _check_clause_id(value)

    @field_validator("seasons")
    @classmethod
    def _seasons(cls, value: list[str] | Literal["all"]) -> list[str] | Literal["all"]:
        if value == "all":
            return value
        if not value:
            raise ValueError("a season list must not be empty; use 'all' for every season")
        return [_check_clause_id(season) for season in value]


class MatchClause(_Frozen):
    """Single matches, by the provider's own match ids."""

    kind: Literal["match"] = "match"
    match_ids: list[str]

    @field_validator("match_ids")
    @classmethod
    def _matches(cls, value: list[str]) -> list[str]:
        if not value:
            raise ValueError("a match clause needs at least one match id")
        return [_check_clause_id(match_id) for match_id in value]


class AllClause(_Frozen):
    """Every match of the module's source (the "active, all" defaults of spec §8.2)."""

    kind: Literal["all"] = "all"


Clause = Annotated[CompetitionClause | MatchClause | AllClause, Field(discriminator="kind")]


class ModuleConfig(_Frozen):
    module_id: ModuleId
    active: bool
    filter: list[Clause]
    statsbomb_360_only: bool = False

    @model_validator(mode="after")
    def _three_sixty(self) -> ModuleConfig:
        if self.statsbomb_360_only and self.module_id not in STATSBOMB_MODULES:
            raise ValueError(f"{self.module_id}: the 360 option exists only for the StatsBomb modules (spec §29.13)")
        return self


class ScheduleConfig(_Frozen):
    enabled: bool = False
    cron: str | None = None

    @model_validator(mode="after")
    def _cron(self) -> ScheduleConfig:
        if self.cron is not None:
            fields = self.cron.split()
            macro = len(fields) == 1 and fields[0] in _CRON_MACROS
            if not macro and (len(fields) != 5 or not all(_CRON_FIELD.match(field) for field in fields)):
                raise ValueError(f"invalid cron expression {self.cron!r}: five fields or a macro such as @daily")
        if self.enabled and self.cron is None:
            raise ValueError("an enabled schedule needs a cron expression")
        return self


class RetentionConfig(_Frozen):
    snapshot_days: int = Field(default=8, ge=1)
    version_days: int = Field(default=7, ge=1)

    @model_validator(mode="after")
    def _longer(self) -> RetentionConfig:
        # spec §10.7: snapshot retention must stay longer than version retention, or cleanup may delete a file that
        # a kept catalog version names
        if self.snapshot_days <= self.version_days:
            raise ValueError("snapshot_days must be greater than version_days (spec §10.7)")
        return self


class ResourceCaps(_Frozen):
    threads: int = Field(default=4, ge=1)
    memory_limit: str = "3GB"
    arrow_cpus: int = Field(default=4, ge=1)

    @field_validator("memory_limit")
    @classmethod
    def _memory(cls, value: str) -> str:
        if not _MEMORY_LIMIT.match(value):
            raise ValueError(f"invalid memory_limit {value!r}: for example '3GB'")
        return value


class CheckpointConfig(_Frozen):
    """The catalog publish cadence and version grace (T3 spec D1, D3, D4, D8; decision 21).

    `minutes` (T) and `matches` (M) bound a run's deferrable publishes; `grace_minutes` (G) keeps a superseded version
    readable; `move_batch` (B) caps a private-to-public move batch; the two `warn_*` thresholds raise the
    `catalog_growth` ops warning."""

    minutes: int = Field(default=5, ge=1)
    matches: int = Field(default=50, ge=1)
    grace_minutes: int = Field(default=2, ge=1)
    move_batch: int = Field(default=50, ge=1)
    warn_versions: int = Field(default=200, ge=1)
    warn_catalog_mb: int = Field(default=1024, ge=1)  # at most half the HF single-part limit (T6 spec D2)


class MaintenanceConfig(_Frozen):
    """Run-end maintenance of the small DuckLake data files (T12 spec D3): at most `merge_budget_seconds` of rewriting
    and merging per run; the rest waits for the next run (`lakehouse sweep --allow-large` has no budget)."""

    merge_budget_seconds: int = Field(default=300, ge=0)


class ComputeConfig(_Frozen):
    """The compute phase's time budget (perf spec §7.5, lever R; ADR-017).

    `budget_seconds` counts from the run's start; with `startup_allowance_seconds` (job start -> run start) it must
    stay within the scheduled job's `--timeout` (21,600 s, `docs/ops/deploy.md`). The compute stops at its own
    deadline: a layer's hard deadline is `budget - finish_reserve` (layer 1 also leaves `layer2_reserve` for layer 2);
    its soft deadline, after which no new match starts, is the hard deadline minus `worst_match_seconds`.
    A scorer checks for a stop before each wave or chunk (`compute/tuning.py`). The defaults
    are the HF `cpu-basic` calibration, each with a margin of 25 % or more: perf plan Task 11 Step 3 (2026-11-24),
    and telemetry plan Task 27 Step 8 (2026-11-28) for `finish_reserve_seconds` and `worst_match_seconds`, which
    cover the tracking group since then. See `docs/ops/deploy.md`."""

    budget_seconds: int = Field(default=21300, ge=60)
    startup_allowance_seconds: int = Field(default=300, ge=0)
    finish_reserve_seconds: int = Field(default=500, ge=0)
    layer2_reserve_seconds: int = Field(default=7200, ge=0)
    worst_match_seconds: int = Field(default=1950, ge=0)

    @model_validator(mode="after")
    def _room(self) -> ComputeConfig:
        needed = self.finish_reserve_seconds + self.layer2_reserve_seconds + self.worst_match_seconds
        if self.budget_seconds <= needed:
            raise ValueError(
                f"budget_seconds ({self.budget_seconds}) must exceed finish_reserve + layer2_reserve + worst_match "
                f"({needed}): no time would be left for the compute"
            )
        return self


class DelegateHfConfig(_Frozen):
    """The HF side of the compute delegation (delegation spec D13, D14, D18): the staging bucket of the lake and the
    limits of a fan-out. `lakehouse config set delegate.hf.<key> <value>` changes each one, so no limit needs a code
    change (owner, P8: 12 jobs for a fan-out and 40 for the account to start; 25 and 49 are the values to test
    later). `delegate/limits.py` names the evidence of each default (`EVIDENCE`).

    `namespace` runs the jobs and owns the bucket; `bucket` is the one private staging bucket of this lake.
    `max_jobs` is the most jobs of one fan-out, and `account_jobs_cap` the most active jobs of the account, with the
    jobs of others. A job has a timeout of at most `job_timeout_seconds`, and it must start within
    `scheduling_timeout_seconds`. `stage_seconds` is the upload budget of an opening. `api_outage_seconds` is the
    longest time with no answer of the job API or the store before the fan-out ends. `storage_limit_bytes` is the
    storage of the account. A fan-out has `layer_time_share` of the time that its layer has left, and at most
    `fanout_seconds`."""

    namespace: str | None = None
    bucket: str | None = None
    flavor: Literal["cpu-basic", "cpu-upgrade"] = "cpu-upgrade"
    max_jobs: int = Field(default=12, ge=1)
    account_jobs_cap: int = Field(default=40, ge=1)
    job_timeout_seconds: int = Field(default=7200, ge=1200)
    scheduling_timeout_seconds: int = Field(default=600, ge=60)
    stage_seconds: int = Field(default=1800, ge=0)
    api_outage_seconds: int = Field(default=600, ge=30)
    storage_limit_bytes: int = Field(default=1_000_000_000_000, ge=0)
    layer_time_share: float = Field(default=0.5, gt=0, le=1)
    fanout_seconds: int = Field(default=7200, ge=0)

    @field_validator("namespace", "bucket")
    @classmethod
    def _name(cls, value: str | None) -> str | None:
        if value is not None and not _HF_NAME.fullmatch(value):
            raise ValueError(
                f"invalid name {value!r}: a letter or a digit, then letters, digits, '.', '_' and '-' (no '/')"
            )
        return value

    @property
    def bucket_id(self) -> str | None:
        """The id of the staging bucket on the Hub, or None when the namespace or the bucket has no value."""
        return None if self.namespace is None or self.bucket is None else f"{self.namespace}/{self.bucket}"


class DelegateConfig(_Frozen):
    """The compute delegation (delegation spec D18). `mode` is `off` for every install kind: a run then computes each
    match itself. With `hf`, a run gives its stale tracking matches to HF Jobs when at least `min_matches` matches
    need a job (spec D5), and it still computes locally whatever the jobs do not give."""

    mode: Literal["off", "hf"] = "off"
    min_matches: int = Field(default=4, ge=1)
    hf: DelegateHfConfig = Field(default_factory=DelegateHfConfig)

    @model_validator(mode="after")
    def _target(self) -> DelegateConfig:
        if self.mode == "hf":
            missing = [f"delegate.hf.{key}" for key in ("namespace", "bucket") if getattr(self.hf, key) is None]
            if missing:
                raise ValueError(
                    f"delegate.mode 'hf' needs {' and '.join(missing)}: set them first with `lakehouse config set`"
                )
        return self


class Settings(_Frozen):
    schema_version: Literal[1]
    modules: list[ModuleConfig]
    schedule: ScheduleConfig
    retention: RetentionConfig
    caps: ResourceCaps
    checkpoint: CheckpointConfig = Field(default_factory=CheckpointConfig)  # a pre-T3 saved config has no block
    maintenance: MaintenanceConfig = Field(default_factory=MaintenanceConfig)  # nor has a pre-T12 one
    compute: ComputeConfig = Field(default_factory=ComputeConfig)  # nor a pre-perf-plan one (safe defaults)
    delegate: DelegateConfig = Field(default_factory=DelegateConfig)  # nor one of before the delegation (off)
    raw_archive: bool
    auto_accept_recommended: bool
    sweep_max_fraction: float = Field(default=0.10, gt=0, le=1)
    pining_base_url: str
    truthset_owner: str | None = None

    @model_validator(mode="after")
    def _shape(self) -> Settings:
        seen = [module.module_id for module in self.modules]
        if sorted(seen) != sorted(MODULE_IDS):
            raise ValueError(f"every module must appear exactly once; got {seen}")
        if not self.pining_base_url.startswith("https://"):
            raise ValueError("pining_base_url must use https (spec §20)")
        return self

    def module(self, module_id: ModuleId) -> ModuleConfig:
        return next(module for module in self.modules if module.module_id == module_id)


def load_defaults(install_kind: InstallKind) -> Settings:
    """The defaults of one install kind (spec §8.2, §13.2, §15.6, §18), from the packaged `defaults.yaml`."""
    text = resources.files("lakehouse.config").joinpath("defaults.yaml").read_text(encoding="utf-8")
    data: dict[str, Any] = yaml.safe_load(text)
    overrides: dict[str, Any] = data.pop("install_kinds")[install_kind]
    return Settings.model_validate({**data, **overrides})
