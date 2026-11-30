-- One row for each card of each match that a run visited (telemetry spec B10): the stored result of the visit, with
-- the card's process time. The process time is the sum of the card's four phase times in the visit; a build that two
-- cards share is split between them, so the process times of the cards of one visit do not overlap. It stores no data.
select
    run_id,
    card,
    step,
    match_key,
    visibility,
    outcome,
    rows,
    check_ms,
    build_ms,
    score_ms,
    write_ms,
    check_ms + build_ms + score_ms + write_ms as process_ms,
    error_type,
    started_at,
    trace_id,
    span_id
from {{ source('ops', 'ops_card_matches') }}
