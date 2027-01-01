"""The predicted seconds and peak memory of a unit, and the packing of the units into jobs (delegation spec D14).

The seconds and the peak of a unit are linear in its player rows, with one pair of constants for each provider. The
planner sizes the jobs from the seconds, and the worker admits a unit by the peak. A prediction is never the reason
that a match is not planned: a provider with no constants gets the largest ones.

The constants come from run 3 of the plan (ADR-023): 346 units of the frame step and 344 units of `line_breaking`, for
the 169 matches of the Mac lake, on cpu-upgrade jobs with eight units at one time.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import TYPE_CHECKING, Final

from lakehouse.delegate.limits import JOB_CORES, JOB_TARGET_SECONDS, JOB_TIMEOUT_FLOOR_SECONDS, KEY_CHECK_SHARE

if TYPE_CHECKING:
    from lakehouse.delegate.plan import Unit

__all__ = ["PEAK_BYTES", "SECONDS", "job_timeout_seconds", "pack", "unit_peak_bytes", "unit_seconds"]

#: Provider -> (base, seconds for one player row), from the units of the frame step. The measured seconds of a unit
#: are 0.76 to 1.32 of the prediction. A unit of `line_breaking` takes 0.02 to 0.07 of it: the jobs of that step are
#: more and shorter, which is what its key checks need, and they are most of its work.
SECONDS: Final[Mapping[str, tuple[float, float]]] = MappingProxyType(
    {
        "gradientsports": (0.0, 348e-6),
        "idsse": (0.0, 361e-6),
        "skillcorner": (0.0, 302e-6),
    }
)

#: Provider -> (base, bytes for one player row), an upper bound: no unit of the two steps had a higher peak.
PEAK_BYTES: Final[Mapping[str, tuple[float, float]]] = MappingProxyType(
    {
        "gradientsports": (1.48e9, 1100.0),
        "idsse": (1.18e9, 955.0),
        "skillcorner": (1.27e9, 1065.0),
    }
)

#: The seconds of predicted work in one job: `JOB_TARGET_SECONDS` on each of its cores.
_JOB_SECONDS: Final = JOB_TARGET_SECONDS * JOB_CORES
#: The time that a job has beside its predicted work, in its `timeout` (spec D14: "plus 10 minutes").
_TIMEOUT_MARGIN_SECONDS: Final = 600


def _constants(table: Mapping[str, tuple[float, float]], provider: str) -> tuple[float, float]:
    """The pair of a provider, or the largest base and the largest slope for a provider that the table lacks."""
    found = table.get(provider)
    if found is not None:
        return found
    return max(base for base, _slope in table.values()), max(slope for _base, slope in table.values())


def _share(unit: Unit) -> float:
    """A unit with no card is the key check of its match: it reads the match and computes no card."""
    return 1.0 if unit.cards else KEY_CHECK_SHARE


def unit_seconds(unit: Unit) -> float:
    """The predicted seconds of a unit, or of a key check, on one core."""
    base, for_one_row = _constants(SECONDS, unit.provider)
    return _share(unit) * (base + for_one_row * unit.player_rows)


def unit_peak_bytes(unit: Unit) -> int:
    """The predicted peak memory of the process of a unit, or of a key check. It follows the player rows of the unit
    itself: the two halves and the two parts of the extra time of one match have different peaks."""
    base, for_one_row = _constants(PEAK_BYTES, unit.provider)
    return math.ceil(_share(unit) * (base + for_one_row * unit.player_rows))


def pack(units: Sequence[Unit], *, max_jobs: int) -> list[list[Unit]]:
    """The units in jobs. The number of jobs is the predicted seconds divided by the work of one job
    (`JOB_TARGET_SECONDS` on `JOB_CORES` cores), rounded up, at most `max_jobs` and at most one for each unit.

    Each unit is in one job; the units of one match can be in two jobs. The longest unit goes first, each to the job
    with the least work so far, so the jobs have about the same work and a job starts its long units first. The
    result does not depend on the order of `units`."""
    if max_jobs < 1:
        raise ValueError(f"max_jobs must be at least 1, not {max_jobs}")
    if not units:
        return []
    seconds = {unit: unit_seconds(unit) for unit in units}
    count = max(1, min(max_jobs, len(units), math.ceil(sum(seconds[unit] for unit in units) / _JOB_SECONDS)))
    jobs: list[list[Unit]] = [[] for _ in range(count)]
    work = [0.0] * count
    in_order = sorted(
        units, key=lambda unit: (-seconds[unit], unit.match_key, -1 if unit.period is None else unit.period)
    )
    for unit in in_order:
        least = min(range(count), key=lambda index: (work[index], index))
        jobs[least].append(unit)
        work[least] += seconds[unit]
    return jobs


def job_timeout_seconds(units: Sequence[Unit], *, ceiling: int, workers: int = JOB_CORES) -> int:
    """The `timeout` of a job with these units: twice its predicted time plus 10 minutes, at least
    `JOB_TIMEOUT_FLOOR_SECONDS` and at most `ceiling` (spec D14). The predicted time is the work divided by the
    number of units that run at one time, and not less than the longest unit."""
    seconds = [unit_seconds(unit) for unit in units]
    predicted = max(max(seconds, default=0.0), sum(seconds) / workers)
    return min(ceiling, max(JOB_TIMEOUT_FLOOR_SECONDS, math.ceil(2 * predicted + _TIMEOUT_MARGIN_SECONDS)))
