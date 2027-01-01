"""The limit check at the run end (telemetry spec B13).

After its last compute layer a run compares each compute card's run with the limits that the card declares:

- the **rejected share** by reason: the rejected items of the reason over the input items of the run. It needs no
  baseline, and it is checked in every run that read input;
- two **timing** measures, each a factor over a baseline: the median check time of the matches that were current
  (`done`), and the median process time of the matches that were written.

The baseline of a timing measure is the median of the same measure over the card's **comparable** earlier runs: the
same platform, instance type, backend, library versions and code digest. On a platform with no instance type
(`local`) the processor must be the same too, because it is the only sign of the machine there. Where a platform has
an instance type, the host's processor model can change between nights with no change of ours. An earlier run counts
only when it finished with no failure, and when it has at least `BASELINE_MIN_MATCHES` matches of the kind. The check
reads at most the last `BASELINE_RUNS` such runs, and it needs `BASELINE_MIN_RUNS` of them. So the first runs of a
card, and the first runs after a change, raise no false breach: they have a note in place of a check.

The check reads the three card tables with SQL, not the two views: dbt builds the views, and the check is a part of
the run. It decides only; the run records each breach as a warning.

The check asks a fixed number of queries (at most four), whatever the number of cards: one for each card table, for
all cards together. A query opens the data files of its table again, and on Windows and on a bucket that is not free
(measured on 2026-11-26: the page's checks of eight cards took 1.1 s with five queries for a card).

The timing measures leave out each visit whose rows a job of the compute delegation computed (delegation spec D17):
the run wrote those rows and did not compute them. The source rows of the delegation say which visits these are. A
lake that the release before the delegation wrote has no such table. There every visit counts, and the check asks
the catalog one question more, which opens no data file.
"""

from __future__ import annotations

import statistics
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Final

import duckdb

from lakehouse.cards.model import CardLimits
from lakehouse.catalog.tables import table_exists
from lakehouse.runs.history import CARD_TABLES

__all__ = [
    "BASELINE_MIN_MATCHES",
    "BASELINE_MIN_RUNS",
    "BASELINE_RUNS",
    "NO_INPUT",
    "TOO_FEW_MATCHES",
    "LimitBreach",
    "LimitReport",
    "breach_message",
    "check_limits",
]

#: A baseline reads at most this many comparable earlier runs, the newest ones.
BASELINE_RUNS: Final = 7
#: With fewer comparable earlier runs there is no baseline, and no timing check.
BASELINE_MIN_RUNS: Final = 3
#: A run has a value for a timing measure only with this many matches of the kind.
BASELINE_MIN_MATCHES: Final = 5
#: The notes of a measure that the run has no value for (spec B13: no value, no check), each with its reason. The
#: page can show the median of a few matches beside the second note; the reason says why that is not a value here.
NO_INPUT: Final = "no value this run (the card read no input item)"
TOO_FEW_MATCHES: Final = f"no value this run (fewer than {BASELINE_MIN_MATCHES} matches of the kind)"

_REJECTED_SHARE: Final = "rejected_share:"


@dataclass(frozen=True)
class LimitBreach:
    card: str
    measure: str  # "rejected_share:<reason>", "done_check_seconds" or "written_process_seconds"
    value: float  # a share of the input items (0 to 1), or seconds
    limit: float  # in the unit of `value`; for a timing measure, the factor times the baseline


@dataclass(frozen=True)
class LimitReport:
    breaches: tuple[LimitBreach, ...]
    #: Why a measure had no check: (card, measure) -> "no baseline yet (2 of 3 runs)", `NO_INPUT` or
    #: `TOO_FEW_MATCHES`.
    notes: Mapping[tuple[str, str], str]


@dataclass(frozen=True)
class _Timing:
    """One timing measure: its name, and what the value is, for the message of a breach. The timing query gives its
    two columns: the matches of its outcome, and the median time of one such match."""

    measure: str
    text: str


#: Over the matches that were current (`done`): the check time of a match.
_DONE_CHECK: Final = _Timing("done_check_seconds", "the median check time of a match that was current")
#: Over the matches that were written: the four phase times of a match together.
_WRITTEN_PROCESS: Final = _Timing("written_process_seconds", "the median process time of a written match")
_TIMINGS: Final = {timing.measure: timing for timing in (_DONE_CHECK, _WRITTEN_PROCESS)}

#: The value of one timing measure in this run (None with too few matches of the kind), and its values in the
#: comparable earlier runs, the newest first.
_Measured = tuple[float | None, list[float]]

# For each asked card: its run of every run that finished its step, the two timing values of each, and whether the
# run is this run or a comparable earlier one. For a card the newest run comes first. An earlier run is a baseline
# run of a measure only with `BASELINE_MIN_MATCHES` matches of the measure's kind; `_timings` applies that part.
#
# The text has two marks, which `_timing_sql` fills. `/*computed*/` is in the filter of each count and each median of
# a timing measure, and `/*served*/` is after the table of the visits. The count of the failed visits has no mark:
# a failed visit keeps its run out of the baselines, also when a job computed its rows.
_TIMING_TEMPLATE: Final = """
WITH unit AS (
    SELECT
        card,
        run_id,
        min(started_at) AS started_at,
        bool_or(state <> 'ok') AS not_ok,
        max(platform) AS platform,
        max(instance_type) AS instance_type,
        max(backend) AS backend,
        max(library_versions) AS library_versions,
        max(code_digest) AS code_digest,
        max(cpu_model) AS cpu_model,
        max(cpu_arch) AS cpu_arch,
        max(os_type) AS os_type,
        max(cpu_count) AS cpu_count
    FROM lake.main.ops_card_runs
    WHERE list_contains($cards, card) AND unit = 'step'
    GROUP BY card, run_id
),
visits AS (
    SELECT
        m.card,
        m.run_id,
        count(*) FILTER (WHERE outcome = 'done'/*computed*/) AS done_matches,
        quantile_cont(check_ms / 1000.0, 0.5) FILTER (WHERE outcome = 'done'/*computed*/) AS done_seconds,
        count(*) FILTER (WHERE outcome = 'written'/*computed*/) AS written_matches,
        quantile_cont((check_ms + build_ms + score_ms + write_ms) / 1000.0, 0.5)
            FILTER (WHERE outcome = 'written'/*computed*/) AS written_seconds,
        count(*) FILTER (WHERE outcome = 'failed') AS failed
    FROM lake.main.ops_card_matches AS m/*served*/
    WHERE list_contains($cards, m.card)
    GROUP BY m.card, m.run_id
)
SELECT
    u.card,
    u.run_id = t.run_id AS is_this_run,
    coalesce(v.done_matches, 0) AS done_matches,
    v.done_seconds,
    coalesce(v.written_matches, 0) AS written_matches,
    v.written_seconds
FROM unit AS u
JOIN unit AS t ON t.card = u.card AND t.run_id = $run_id
LEFT JOIN visits AS v ON v.card = u.card AND v.run_id = u.run_id
WHERE u.run_id = t.run_id
    OR (
        (u.started_at < t.started_at OR (u.started_at = t.started_at AND u.run_id < t.run_id))
        AND NOT u.not_ok
        AND coalesce(v.failed, 0) = 0
        AND u.platform IS NOT DISTINCT FROM t.platform
        AND u.instance_type IS NOT DISTINCT FROM t.instance_type
        AND u.backend IS NOT DISTINCT FROM t.backend
        AND u.library_versions IS NOT DISTINCT FROM t.library_versions
        AND u.code_digest IS NOT DISTINCT FROM t.code_digest
        AND (
            t.instance_type IS NOT NULL
            OR (
                u.cpu_model IS NOT DISTINCT FROM t.cpu_model
                AND u.cpu_arch IS NOT DISTINCT FROM t.cpu_arch
                AND u.os_type IS NOT DISTINCT FROM t.os_type
                AND u.cpu_count IS NOT DISTINCT FROM t.cpu_count
            )
        )
    )
ORDER BY u.card, u.started_at DESC, u.run_id DESC
"""
# The visits whose rows a job computed (delegation spec D17): one row for a run, a card and a match.
_SERVED_JOIN: Final = """
    LEFT JOIN (
        SELECT DISTINCT run_id, card, match_key
        FROM lake.main.ops_delegate_matches
        WHERE source = 'served'
    ) AS s ON s.run_id = m.run_id AND s.card = m.card AND s.match_key = m.match_key"""
_COMPUTED: Final = " AND s.match_key IS NULL"
#: The table that says which visits were served. A lake that an older release wrote does not have it.
_SOURCE_TABLE: Final = "ops_delegate_matches"


def _timing_sql(*, with_sources: bool) -> str:
    """The timing query. With the source rows of the delegation in the lake, the timing measures leave out each
    visit that has a `served` row: the run wrote its rows, and a job computed them (delegation spec D17). Without
    that table every visit counts, as before the delegation (delegation plan decision 30)."""
    served, computed = (_SERVED_JOIN, _COMPUTED) if with_sources else ("", "")
    return _TIMING_TEMPLATE.replace("/*served*/", served).replace("/*computed*/", computed)


_COUNTS_SQL: Final = """
SELECT card, kind, reason, sum(items)
FROM lake.main.ops_card_counts
WHERE run_id = ? AND list_contains(?, card)
GROUP BY card, kind, reason
"""
_FINISHED_SQL: Final = """
SELECT DISTINCT card
FROM lake.main.ops_card_runs
WHERE run_id = ? AND unit = 'step' AND list_contains(?, card)
"""


def check_limits(conn: duckdb.DuckDBPyConnection, *, run_id: str, limits: Mapping[str, CardLimits]) -> LimitReport:
    """The breaches of `limits` (card id -> its limits) in the run `run_id`, and a note for each measure that had no
    check. A card whose step the run did not finish is not checked, and neither is a measure with no limit set. The
    breaches come in the order of the card ids, and of the measures within a card. A lake with no card table gives
    an empty report. The result for a card does not depend on the other cards that are asked for."""
    breaches: list[LimitBreach] = []
    notes: dict[tuple[str, str], str] = {}
    # A lake of this release answers the first question with yes, so it gets one question to the catalog.
    with_sources = bool(limits) and table_exists(conn, *CARD_TABLES, _SOURCE_TABLE)
    if limits and (with_sources or table_exists(conn, *CARD_TABLES)):
        cards = _finished(conn, run_id, sorted(limits))
        with_shares = [card for card in cards if limits[card].rejected_share]
        with_timings = [card for card in cards if _factors(limits[card])]
        shares = _rejected_shares(conn, run_id, with_shares) if with_shares else {}
        timings = _timings(conn, run_id, with_timings, with_sources=with_sources) if with_timings else {}
        for card in cards:
            _check_shares(card, limits[card], shares.get(card), breaches, notes)
            _check_timings(card, limits[card], timings.get(card, {}), breaches, notes)
    return LimitReport(tuple(breaches), notes)


def _factors(limit: CardLimits) -> tuple[tuple[_Timing, float], ...]:
    """The timing measures that have a limit, each with its factor."""
    pairs = ((_DONE_CHECK, limit.done_check_factor), (_WRITTEN_PROCESS, limit.written_process_factor))
    return tuple((timing, factor) for timing, factor in pairs if factor is not None)


def _check_shares(
    card: str,
    limit: CardLimits,
    shares: Mapping[str, float] | None,
    breaches: list[LimitBreach],
    notes: dict[tuple[str, str], str],
) -> None:
    """The rejected share of each reason that has a limit. A share at its limit is inside it. `shares` is None when
    the run read no input item for the card."""
    for reason in sorted(limit.rejected_share):
        measure = f"{_REJECTED_SHARE}{reason}"
        accepted = limit.rejected_share[reason]
        if shares is None:
            notes[(card, measure)] = NO_INPUT
        elif shares.get(reason, 0.0) > accepted:
            breaches.append(LimitBreach(card, measure, shares.get(reason, 0.0), accepted))


def _check_timings(
    card: str,
    limit: CardLimits,
    measured: Mapping[str, _Measured],
    breaches: list[LimitBreach],
    notes: dict[tuple[str, str], str],
) -> None:
    """The two timing measures, each against the factor times its baseline. No value, or no baseline: a note."""
    for timing, factor in _factors(limit):
        value, baseline = measured.get(timing.measure, (None, []))
        if value is None:
            notes[(card, timing.measure)] = TOO_FEW_MATCHES
        elif len(baseline) < BASELINE_MIN_RUNS:
            notes[(card, timing.measure)] = f"no baseline yet ({len(baseline)} of {BASELINE_MIN_RUNS} runs)"
        else:
            accepted = factor * statistics.median(baseline)
            if value > accepted:
                breaches.append(LimitBreach(card, timing.measure, value, accepted))


def breach_message(breach: LimitBreach) -> str:
    """The text of a breach for the run's warning: the card, the measure, the value and the limit, with units."""
    if breach.measure.startswith(_REJECTED_SHARE):
        reason = breach.measure.removeprefix(_REJECTED_SHARE)
        return (
            f"{breach.card}: the rejected share for {reason!r} is {breach.value * 100:.2f} % of the input items; "
            f"the limit is {breach.limit * 100:.2f} %"
        )
    text = _TIMINGS[breach.measure].text
    return f"{breach.card}: {text} is {breach.value:.3f} s; the limit is {breach.limit:.3f} s"


def _finished(conn: duckdb.DuckDBPyConnection, run_id: str, cards: Sequence[str]) -> list[str]:
    """Those of `cards` whose step the run finished, in the order of `cards`."""
    found = {str(card) for (card,) in conn.execute(_FINISHED_SQL, [run_id, list(cards)]).fetchall()}
    return [card for card in cards if card in found]


def _rejected_shares(
    conn: duckdb.DuckDBPyConnection, run_id: str, cards: Sequence[str]
) -> dict[str, dict[str, float] | None]:
    """For each of `cards`: the rejected share of the run's input items by reason, or None when the run read no
    input item for the card."""
    input_items = dict.fromkeys(cards, 0)
    rejected: dict[str, dict[str, int]] = {card: {} for card in cards}
    for card, kind, reason, items in conn.execute(_COUNTS_SQL, [run_id, list(cards)]).fetchall():
        if kind == "input":
            input_items[card] += int(items)
        elif kind == "rejected":
            rejected[card][str(reason)] = rejected[card].get(str(reason), 0) + int(items)
    return {
        card: {reason: items / input_items[card] for reason, items in rejected[card].items()}
        if input_items[card]
        else None
        for card in cards
    }


def _timings(
    conn: duckdb.DuckDBPyConnection, run_id: str, cards: Sequence[str], *, with_sources: bool
) -> dict[str, dict[str, _Measured]]:
    """For each of `cards` and each timing measure: the run's value (None with too few matches of the kind), and the
    values of its comparable earlier runs, the newest `BASELINE_RUNS` of them. `with_sources` says that the lake has
    the source rows of the delegation: a served visit is then in no value."""
    measured: dict[str, dict[str, _Measured]] = {
        card: {timing.measure: (None, []) for timing in _TIMINGS.values()} for card in cards
    }
    sql = _timing_sql(with_sources=with_sources)
    rows = conn.execute(sql, {"cards": list(cards), "run_id": run_id}).fetchall()
    for card, is_this_run, done_matches, done_seconds, written_matches, written_seconds in rows:
        for timing, matches, seconds in (
            (_DONE_CHECK, done_matches, done_seconds),
            (_WRITTEN_PROCESS, written_matches, written_seconds),
        ):
            if matches < BASELINE_MIN_MATCHES:
                continue  # no value of this measure in that run: not this run's value, and not a baseline run
            baseline = measured[card][timing.measure][1]
            if is_this_run:
                measured[card][timing.measure] = (float(seconds), baseline)
            elif len(baseline) < BASELINE_RUNS:
                baseline.append(float(seconds))
    return measured
