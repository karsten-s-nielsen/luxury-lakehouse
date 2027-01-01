-- One row for each card of each match that a run visited (telemetry spec B10): the stored result of the visit, with
-- the card's process time. The process time is the sum of the card's four phase times in the visit; a build that two
-- cards share is split between them, so the process times of the cards of one visit do not overlap. It stores no data.
--
-- `computed_in` says where the rows of the visit were computed (delegation spec D23). It is `job` only for a visit
-- that has a `served` row: the run wrote rows that units of HF Jobs computed, so its build time and its score time
-- are 0. A compared match and a match of the local loop are `run`. A served visit has the seconds and the CPU model
-- of its units; a visit of the run has neither.
with served as (
    select
        run_id,
        card,
        match_key,
        any_value(unit_seconds) as unit_seconds,
        any_value(cpu_model) as cpu_model
    from {{ source('ops', 'ops_delegate_matches') }}
    where source = 'served'
    group by run_id, card, match_key
)

select
    m.run_id,
    m.card,
    m.step,
    m.match_key,
    m.visibility,
    m.outcome,
    m.rows,
    m.check_ms,
    m.build_ms,
    m.score_ms,
    m.write_ms,
    m.check_ms + m.build_ms + m.score_ms + m.write_ms as process_ms,
    m.error_type,
    m.started_at,
    m.trace_id,
    m.span_id,
    case when s.match_key is null then 'run' else 'job' end as computed_in,
    s.unit_seconds,
    s.cpu_model
from {{ source('ops', 'ops_card_matches') }} as m
left join served as s on m.run_id = s.run_id and m.card = s.card and m.match_key = s.match_key
