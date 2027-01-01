"""Config model and install defaults (spec §8, §10.7, §10.9, §29.13)."""

from __future__ import annotations

from typing import Any

import pytest
from pydantic import ValidationError

from lakehouse.config.model import (
    MODULE_IDS,
    AllClause,
    CheckpointConfig,
    CompetitionClause,
    ComputeConfig,
    DelegateConfig,
    DelegateHfConfig,
    MaintenanceConfig,
    MatchClause,
    ModuleConfig,
    ResourceCaps,
    RetentionConfig,
    ScheduleConfig,
    Settings,
    load_defaults,
)
from lakehouse.formats import refused_fields


def _module(settings: Settings, module_id: str) -> ModuleConfig:
    return next(m for m in settings.modules if m.module_id == module_id)


def test_defaults_laptop() -> None:
    s = load_defaults("laptop")
    sb = _module(s, "statsbomb_public")
    assert sb.active
    assert sb.statsbomb_360_only is False
    assert sb.filter == [
        CompetitionClause(competition_id="9", seasons=["281"]),
        CompetitionClause(competition_id="43", seasons=["3"]),
        CompetitionClause(competition_id="43", seasons=["106"]),
    ]
    ws = _module(s, "wyscout_public")
    assert ws.active
    assert ws.filter == [CompetitionClause(competition_id="28", seasons="all")]
    for module_id in ("idsse_public", "skillcorner_public"):
        module = _module(s, module_id)
        assert module.active
        assert module.filter == [AllClause()]
    assert not _module(s, "gradientsports_public").active
    for module_id in MODULE_IDS:
        if module_id.endswith("_pining"):
            assert not _module(s, module_id).active
    assert s.auto_accept_recommended is True
    assert s.raw_archive is False
    assert s.schedule == ScheduleConfig(enabled=False, cron=None)
    assert s.retention == RetentionConfig(snapshot_days=8, version_days=7)
    assert s.caps == ResourceCaps(threads=4, memory_limit="3GB", arrow_cpus=4)
    assert s.sweep_max_fraction == 0.10
    assert s.pining_base_url == "https://ozqgk9a3ji.execute-api.us-east-1.amazonaws.com/v1"


def test_defaults_hf_and_staging() -> None:
    for kind in ("hf", "staging"):
        s = load_defaults(kind)
        assert s.raw_archive is True
        assert s.auto_accept_recommended is False
        assert s.schedule.enabled is False
        assert {m.module_id for m in s.modules} == set(MODULE_IDS)


def test_checkpoint_defaults() -> None:
    """T3 spec D1/D4/D8 and decision 21: T = 5 minutes, M = 50 units, G = 2 minutes, B = 50, and the growth warnings."""
    expected = CheckpointConfig(
        minutes=5, matches=50, grace_minutes=2, move_batch=50, warn_versions=200, warn_catalog_mb=1024
    )
    assert CheckpointConfig() == expected
    for kind in ("laptop", "hf", "staging"):
        assert load_defaults(kind).checkpoint == expected


@pytest.mark.parametrize(
    "field", ["minutes", "matches", "grace_minutes", "move_batch", "warn_versions", "warn_catalog_mb"]
)
def test_checkpoint_rejects_zero(field: str) -> None:
    with pytest.raises(ValidationError, match=field):
        CheckpointConfig.model_validate({field: 0})


def test_saved_config_without_checkpoint_loads_defaults() -> None:
    """A config saved before T3 has no `checkpoint` block; it loads with the defaults."""
    data: dict[str, Any] = load_defaults("staging").model_dump(mode="json")
    del data["checkpoint"]
    assert Settings.model_validate(data).checkpoint == CheckpointConfig()


def test_maintenance_defaults() -> None:
    """T12 spec D3: run-end maintenance spends at most 300 seconds per run (rewrite and merge together)."""
    assert MaintenanceConfig() == MaintenanceConfig(merge_budget_seconds=300)
    for kind in ("laptop", "hf", "staging"):
        assert load_defaults(kind).maintenance == MaintenanceConfig()


def test_maintenance_budget_rejects_negative() -> None:
    with pytest.raises(ValidationError, match="merge_budget_seconds"):
        MaintenanceConfig.model_validate({"merge_budget_seconds": -1})
    assert MaintenanceConfig.model_validate({"merge_budget_seconds": 0}).merge_budget_seconds == 0


def test_saved_config_without_maintenance_loads_defaults() -> None:
    """A config saved before T12 has no `maintenance` block; it loads with the default."""
    data: dict[str, Any] = load_defaults("staging").model_dump(mode="json")
    del data["maintenance"]
    assert Settings.model_validate(data).maintenance == MaintenanceConfig()


def test_retention_rule() -> None:
    with pytest.raises(ValidationError, match="snapshot"):
        RetentionConfig(snapshot_days=7, version_days=7)
    RetentionConfig(snapshot_days=9, version_days=7)


def test_unknown_schema_version_rejected() -> None:
    data: dict[str, Any] = load_defaults("laptop").model_dump()
    data["schema_version"] = 2
    with pytest.raises(ValidationError):
        Settings.model_validate(data)


def test_clause_ids_validated() -> None:
    for bad in ("9'; drop table x", "a/../b", "..", "", "9 281"):
        with pytest.raises(ValidationError):
            CompetitionClause(competition_id=bad, seasons="all")
        with pytest.raises(ValidationError):
            MatchClause(match_ids=[bad])
    CompetitionClause(competition_id="DFL-COM-000002", seasons=["DFL-SEA-0001K6"])
    MatchClause(match_ids=["J03WMX", "3788741"])


def test_statsbomb_360_option_only_for_statsbomb() -> None:
    for module_id in ("statsbomb_public", "statsbomb_pining"):
        ModuleConfig(module_id=module_id, active=True, filter=[], statsbomb_360_only=True)
    for module_id in MODULE_IDS:
        if not module_id.startswith("statsbomb_"):
            with pytest.raises(ValidationError, match="StatsBomb"):
                ModuleConfig(module_id=module_id, active=True, filter=[], statsbomb_360_only=True)


def test_every_module_exactly_once() -> None:
    data: dict[str, Any] = load_defaults("laptop").model_dump()
    data["modules"] = data["modules"][:-1]
    with pytest.raises(ValidationError, match="module"):
        Settings.model_validate(data)
    data = load_defaults("laptop").model_dump()
    data["modules"].append(data["modules"][0])
    with pytest.raises(ValidationError, match="module"):
        Settings.model_validate(data)


def test_schedule_needs_a_cron_when_enabled() -> None:
    with pytest.raises(ValidationError, match="cron"):
        ScheduleConfig(enabled=True, cron=None)
    with pytest.raises(ValidationError, match="cron"):
        ScheduleConfig(enabled=True, cron="every day")
    ScheduleConfig(enabled=True, cron="0 3 * * *")
    ScheduleConfig(enabled=True, cron="@daily")


def test_caps_and_base_url_validated() -> None:
    with pytest.raises(ValidationError):
        ResourceCaps(threads=0, memory_limit="3GB", arrow_cpus=4)
    with pytest.raises(ValidationError):
        ResourceCaps(threads=4, memory_limit="lots", arrow_cpus=4)
    data: dict[str, Any] = load_defaults("laptop").model_dump()
    data["pining_base_url"] = "http://example.com/v1"
    with pytest.raises(ValidationError, match="https"):
        Settings.model_validate(data)


def test_settings_are_frozen() -> None:
    s = load_defaults("laptop")
    with pytest.raises(ValidationError):
        s.raw_archive = True  # type: ignore[misc]


def test_json_round_trip() -> None:
    s = load_defaults("staging")
    assert Settings.model_validate_json(s.model_dump_json()) == s


def test_saved_config_without_compute_block_gets_safe_defaults() -> None:
    """perf plan Task 4 / Review Focus 1: a saved config that predates `compute` (as the HF lake config did before
    2026-11-24) loads with the calibrated defaults (a 21,300 s budget), never fails and never runs unbounded."""
    data: dict[str, Any] = load_defaults("hf").model_dump(mode="json")
    del data["compute"]
    settings = Settings.model_validate(data)
    assert settings.compute == ComputeConfig()
    assert settings.compute.budget_seconds == 21300


def test_compute_config_rejects_a_budget_without_room() -> None:
    with pytest.raises(ValidationError, match="budget_seconds"):
        ComputeConfig(budget_seconds=3000, finish_reserve_seconds=2700, layer2_reserve_seconds=1800)


def test_compute_defaults_are_the_cpu_basic_calibration() -> None:
    """The defaults are the HF cpu-basic measurements with a margin of 25 % or more. Perf plan Task 11 Step 3
    (2026-11-24): startup 14-17 s measured (300: a cold image pull is not measured); budget = the 21,600 s job timeout
    minus the startup allowance; layer 2 keeps 2 h. Telemetry plan Task 27 Step 8 (2026-11-28, the HF lake, 91 tracking
    matches): worst match = the slowest visit of the tracking group (the frame build, pitch_control, shape_graphs and
    their writes) 1,539.7 s, x1.25, rounded up to 50; finish reserve = (post-compute tail 34 s + merge budget 300 s +
    one publish 6.3 s + the largest key check and frame build of a tracking visit 43.1 s), x1.3, rounded up to 50."""
    assert ComputeConfig() == ComputeConfig(
        budget_seconds=21300,
        startup_allowance_seconds=300,
        finish_reserve_seconds=500,
        layer2_reserve_seconds=7200,
        worst_match_seconds=1950,
    )


# --- the compute delegation (delegation spec D18) --------------------------------------------------------------------


def test_delegate_defaults() -> None:
    """T36: delegation is off for each install kind, and each limit has the default of delegation spec D14 and D18.
    The two job limits are the owner's choice P8: 12 jobs for a fan-out, 40 for the account."""
    expected = DelegateConfig(
        mode="off",
        min_matches=4,
        hf=DelegateHfConfig(
            namespace=None,
            bucket=None,
            flavor="cpu-upgrade",
            max_jobs=12,
            account_jobs_cap=40,
            job_timeout_seconds=7200,
            scheduling_timeout_seconds=600,
            stage_seconds=1800,
            api_outage_seconds=600,
            storage_limit_bytes=10**12,
            layer_time_share=0.5,
            fanout_seconds=7200,
        ),
    )
    assert DelegateConfig() == expected
    for kind in ("laptop", "hf", "staging"):
        assert load_defaults(kind).delegate == expected


def test_mode_hf_needs_namespace_and_bucket() -> None:
    """T36: `mode: hf` with no namespace, and with no bucket, is refused, and the message names the missing key."""
    with pytest.raises(ValidationError, match=r"delegate\.hf\.namespace"):
        DelegateConfig.model_validate({"mode": "hf", "hf": {"bucket": "lake-staging"}})
    with pytest.raises(ValidationError, match=r"delegate\.hf\.bucket"):
        DelegateConfig.model_validate({"mode": "hf", "hf": {"namespace": "someone"}})
    whole = DelegateConfig.model_validate({"mode": "hf", "hf": {"namespace": "someone", "bucket": "lake-staging"}})
    assert (whole.mode, whole.hf.namespace, whole.hf.bucket) == ("hf", "someone", "lake-staging")
    assert whole.hf.bucket_id == "someone/lake-staging"
    for part in ("namespace", "bucket"):
        assert whole.hf.model_copy(update={part: None}).bucket_id is None  # no id with a part that is not set
    assert DelegateConfig.model_validate({"mode": "off"}).hf.bucket is None  # `off` needs neither


def test_refused_fields_names_each_field_and_its_reason() -> None:
    """The text of a refused setting of `delegate prove`, and of a document of the delegation that is not valid."""
    with pytest.raises(ValidationError) as raised:
        DelegateConfig.model_validate({"mode": "on", "hf": {"max_jobs": 0}})
    first, second = refused_fields(raised.value, "delegate").split("; ")
    assert first.startswith("delegate.mode: ") and second.startswith("delegate.hf.max_jobs: ")
    assert refused_fields(raised.value).startswith("mode: ")
    with pytest.raises(ValidationError) as whole:
        DelegateConfig.model_validate("text")
    assert refused_fields(whole.value).startswith("document: ")
    assert refused_fields(whole.value, "delegate").startswith("delegate: ")


@pytest.mark.parametrize("key", ["namespace", "bucket"])
@pytest.mark.parametrize("value", ["", "a/b", "a b", "-a", "../a", "a\n"])
def test_delegate_namespace_and_bucket_are_names(key: str, value: str) -> None:
    """The two names go into the id of a bucket and into job calls, so each has the form of a part of an HF root
    (`storage/roots.py`): a letter or a digit, then letters, digits, `.`, `_` and `-`."""
    with pytest.raises(ValidationError, match=key):
        DelegateHfConfig.model_validate({key: value})
    assert getattr(DelegateHfConfig.model_validate({key: "Lake_v2.staging-1"}), key) == "Lake_v2.staging-1"


def test_config_saved_before_this_release_loads() -> None:
    """T36: a config that was saved before this release has no `delegate` block. It loads, with the defaults."""
    data: dict[str, Any] = load_defaults("laptop").model_dump(mode="json")
    del data["delegate"]
    assert Settings.model_validate(data).delegate == DelegateConfig()


def test_unknown_delegate_key_is_refused() -> None:
    data: dict[str, Any] = load_defaults("laptop").model_dump(mode="json")
    data["delegate"] = {"hf": {"jobs": 1}}
    with pytest.raises(ValidationError, match="jobs"):
        Settings.model_validate(data)
    with pytest.raises(ValidationError, match="jobs"):
        DelegateConfig.model_validate({"jobs": 1})


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_jobs", 0),
        ("account_jobs_cap", 0),
        ("job_timeout_seconds", 1199),
        ("scheduling_timeout_seconds", 59),
        ("stage_seconds", -1),
        ("api_outage_seconds", 29),
        ("storage_limit_bytes", -1),
        ("layer_time_share", 0),
        ("layer_time_share", 1.01),
        ("fanout_seconds", -1),
        ("flavor", "a10g-small"),
    ],
)
def test_delegate_limit_bounds(field: str, value: float | str) -> None:
    """Each limit has a floor (and the share a ceiling), and the flavor is one of the two CPU flavors."""
    with pytest.raises(ValidationError, match=field):
        DelegateHfConfig.model_validate({field: value})
    with pytest.raises(ValidationError, match="min_matches"):
        DelegateConfig.model_validate({"min_matches": 0})
