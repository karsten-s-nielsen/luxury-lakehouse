-- One row for each run and card (telemetry spec B10): what the run did for the card, what that cost, and what
-- changed since the card's previous finished run. It reads the card tables and stores no data.
--
-- A card of a run has match rows (a compute card that visited matches), run rows (a finished step, or the builds of
-- a dbt model), or both. Match rows with no run row are an `open` run: the step is still running, or its job was
-- killed. The view cannot tell the two apart; the service reads the run's lease.
with matches as (
    select
        run_id,
        card,
        count(*) filter (where outcome = 'written') as matches_written,
        count(*) filter (where outcome = 'done') as matches_done,
        count(*) filter (where outcome = 'empty') as matches_empty,
        count(*) filter (where outcome = 'failed') as matches_failed,
        sum(rows)::bigint as rows,
        sum(check_ms)::bigint as check_ms,
        sum(build_ms)::bigint as build_ms,
        sum(score_ms)::bigint as score_ms,
        sum(write_ms)::bigint as write_ms,
        sum(process_ms)::bigint as process_ms,
        min(started_at) as first_visit_at,
        (arg_min(process_ms, started_at) filter (where outcome = 'written')) / 1000.0 as first_written_seconds,
        quantile_cont(process_ms / 1000.0, 0.5) filter (where outcome = 'written') as median_written_seconds,
        quantile_cont(process_ms / 1000.0, 0.9) filter (where outcome = 'written') as p90_written_seconds,
        quantile_cont(check_ms / 1000.0, 0.5) filter (where outcome = 'done') as median_done_check_seconds
    from {{ ref('fct_workflow_matches') }}
    group by run_id, card
),

items as (
    select
        run_id,
        card,
        coalesce(sum(items) filter (where kind = 'input'), 0)::bigint as items_input,
        coalesce(sum(items) filter (where kind = 'excluded'), 0)::bigint as items_excluded,
        coalesce(sum(items) filter (where kind = 'rejected'), 0)::bigint as items_rejected,
        coalesce(sum(items) filter (where kind = 'warning'), 0)::bigint as items_warning
    from {{ source('ops', 'ops_card_counts') }}
    group by run_id, card
),

-- A compute card has one run row for a run: its part of the step. A dbt model card has one run row for each build of
-- the model in the run; they become one row here, with the sum of the build times and the first start time. The run
-- context is the same in every row of a run, so `max` reads it.
finished as (
    select
        run_id,
        card,
        count(*) as builds,
        min(started_at) as started_at,
        sum(duration_ms)::bigint as duration_ms,
        max(layer) as layer,
        bool_or(unit = 'dbt_model') as is_model,
        -- a build that was skipped did not build the model: the card is not `ok`
        bool_or(state <> 'ok') as any_not_ok,
        sum(deferred_matches)::bigint as matches_deferred,
        max(backend) as backend,
        max(library_versions) as library_versions,
        max(code_digest) as code_digest,
        max(platform) as platform,
        max(platform_source) as platform_source,
        max(instance_type) as instance_type,
        max(cpu_model) as cpu_model,
        max(cpu_arch) as cpu_arch,
        max(os_type) as os_type,
        max(cpu_count) as cpu_count,
        max(service_version) as service_version,
        max(rate_usd_per_hour) as rate_usd_per_hour,
        max(rate_table_date) as rate_table_date
    from {{ source('ops', 'ops_card_runs') }}
    group by run_id, card
),

-- The previous run of a card is its newest earlier run that has a run row. An `open` run is never a baseline.
compared as (
    select
        *,
        row_number() over previous as finished_position,
        lag(library_versions) over previous as previous_library_versions,
        lag(backend) over previous as previous_backend,
        lag(platform) over previous as previous_platform,
        lag(instance_type) over previous as previous_instance_type,
        lag(cpu_model) over previous as previous_cpu_model,
        lag(cpu_arch) over previous as previous_cpu_arch,
        lag(os_type) over previous as previous_os_type,
        lag(cpu_count) over previous as previous_cpu_count,
        lag(service_version) over previous as previous_service_version,
        -- the digest of the newest earlier finished run that has one: a step that failed before its digest was
        -- made has none, and it must not read as a change of the code, in its own run or in the next one
        lag(code_digest ignore nulls) over previous as previous_code_digest
    from finished
    window previous as (partition by card order by started_at, run_id)
),

joined as (
    select
        coalesce(r.run_id, m.run_id) as run_id,
        coalesce(r.card, m.card) as card,
        r.run_id is not null as is_finished,
        m.run_id is not null as has_matches,
        coalesce(r.is_model, false) as is_model,
        r.finished_position = 1 as is_first_finished,
        m.* exclude (run_id, card),
        r.* exclude (run_id, card, is_model, finished_position, started_at),
        coalesce(r.started_at, m.first_visit_at) as started_at
    from matches as m
    full outer join compared as r on m.run_id = r.run_id and m.card = r.card
)

select
    j.run_id,
    j.card,
    case
        when not j.is_finished then 'open'
        when coalesce(j.matches_failed, 0) > 0 or j.any_not_ok then 'failed'
        when coalesce(j.matches_deferred, 0) > 0 then 'partial'
        else 'ok'
    end as state,
    j.started_at,
    j.duration_ms,
    coalesce(j.builds, 0) as builds,
    j.layer,
    -- a dbt model card visits no match: its match columns are null, not zero
    case when j.is_model then null else coalesce(j.matches_written, 0) end as matches_written,
    case when j.is_model then null else coalesce(j.matches_done, 0) end as matches_done,
    case when j.is_model then null else coalesce(j.matches_empty, 0) end as matches_empty,
    case when j.is_model then null else coalesce(j.matches_failed, 0) end as matches_failed,
    j.matches_deferred,
    case when j.is_model then null else coalesce(j.rows, 0) end as rows,
    case when j.is_model then null else coalesce(j.check_ms, 0) end as check_ms,
    case when j.is_model then null else coalesce(j.build_ms, 0) end as build_ms,
    case when j.is_model then null else coalesce(j.score_ms, 0) end as score_ms,
    case when j.is_model then null else coalesce(j.write_ms, 0) end as write_ms,
    case when j.is_model then null else coalesce(j.process_ms, 0) end as process_ms,
    j.first_written_seconds,
    j.median_written_seconds,
    j.p90_written_seconds,
    j.median_done_check_seconds,
    case when j.is_model then null else coalesce(i.items_input, 0) end as items_input,
    case when j.is_model then null else coalesce(i.items_excluded, 0) end as items_excluded,
    case when j.is_model then null else coalesce(i.items_rejected, 0) end as items_rejected,
    case when j.is_model then null else coalesce(i.items_warning, 0) end as items_warning,
    j.backend,
    j.library_versions,
    j.code_digest,
    j.platform,
    j.platform_source,
    j.instance_type,
    j.cpu_model,
    j.cpu_arch,
    j.os_type,
    j.cpu_count,
    j.service_version,
    j.rate_usd_per_hour,
    j.rate_table_date,
    -- The card cost: the dated hourly rate times the card's process time in the run. A cost that is not known is
    -- null with its reason in `cost_note`, never a silent zero.
    case
        when not j.is_finished or j.is_model then null
        when not j.has_matches or j.platform = 'local' then 0.0
        when j.rate_usd_per_hour is null then null
        else round(j.rate_usd_per_hour * j.process_ms / 3600000.0, 6)
    end as cost_usd,
    case
        when not j.is_finished then 'run not finished'
        when j.is_model then 'not priced'
        when not j.has_matches then 'no match visited'
        when j.platform = 'local' then null
        when j.rate_usd_per_hour is null then 'unknown instance type'
    end as cost_note,
    -- What changed since the card's previous finished run. The first finished run of a card has nothing to compare
    -- with, and an `open` run has no run context yet: both have null flags.
    case when j.is_finished and not j.is_first_finished
        then j.library_versions is distinct from j.previous_library_versions
    end as changed_library_versions,
    case when j.is_finished and not j.is_first_finished
        then j.backend is distinct from j.previous_backend
    end as changed_backend,
    case when j.is_finished and not j.is_first_finished
        then j.platform is distinct from j.previous_platform
    end as changed_platform,
    case when j.is_finished and not j.is_first_finished
        then j.instance_type is distinct from j.previous_instance_type
    end as changed_instance_type,
    case when j.is_finished and not j.is_first_finished
        then
            j.cpu_model is distinct from j.previous_cpu_model
            or j.cpu_arch is distinct from j.previous_cpu_arch
            or j.os_type is distinct from j.previous_os_type
            or j.cpu_count is distinct from j.previous_cpu_count
    end as changed_processor,
    case when j.is_finished and not j.is_first_finished
        then j.service_version is distinct from j.previous_service_version
    end as changed_service_version,
    -- A change of the code is known only from two digests. A run with no digest (a dbt model, or a step that
    -- failed before its digest was made) tells none, and the next run compares with the last run that has one.
    case when j.is_finished and not j.is_first_finished
        then
            j.code_digest is not null
            and j.previous_code_digest is not null
            and j.code_digest <> j.previous_code_digest
    end as changed_code_digest
from joined as j
left join items as i on j.run_id = i.run_id and j.card = i.card
