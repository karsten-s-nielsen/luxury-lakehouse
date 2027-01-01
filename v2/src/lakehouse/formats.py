"""The one text form of a duration, of a time and of a cost (telemetry spec §20.4, O9).

Every page, every selector label and the public page take their text of these three kinds from here, so a reader
sees one form. The module imports no Taipy and no lake package: a service makes a selector label too, and the public
page must import no Taipy.

One more text is here, for an error and not for a page: the fields that a model refused.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from pydantic import ValidationError

__all__ = ["duration_text", "refused_fields", "spend_text", "usd_text", "utc_text"]

#: The smallest cost that six decimals show. A cost above zero and below it is shown as "below" this value.
_SMALLEST_SHOWN_USD: Final = 0.000001


def duration_text(seconds: float) -> str:
    """A duration for a reader, with the unit that fits its size: milliseconds below one second, then seconds,
    minutes from two minutes on, and hours from two hours on. A skip check of 8 ms is then not `0.0 s`. The unit
    follows the value as it is shown: 0.9996 s is `1.0 s`, not `1000 ms`, and 119.96 s is `2.0 min`, not `120.0 s`."""
    if seconds == 0:
        return "0 s"
    milliseconds = seconds * 1000
    if round(milliseconds, 1) == 0:
        return "below 0.1 ms"  # a duration that is not zero never shows as zero (as a cost, `usd_text`)
    if round(milliseconds, 1) < 10:
        return f"{milliseconds:.1f} ms"
    if round(milliseconds) < 1000:
        return f"{milliseconds:.0f} ms"
    if round(seconds, 1) < 120:
        return f"{seconds:.1f} s"
    if round(seconds / 60, 1) < 120:
        return f"{seconds / 60:.1f} min"
    return f"{seconds / 3600:.1f} h"


def utc_text(moment: datetime) -> str:
    """A moment for a reader, in UTC with the zone named: `2026-11-26 21:05 UTC`. The lake gives a time with its
    zone, and DuckDB gives it in the zone of the session, which is the machine's. A text made from the value as it
    comes would show another hour under the label UTC. A time with no zone is refused: its hour is not known."""
    if moment.tzinfo is None:
        raise ValueError(f"a page shows a time in UTC, and the time {moment.isoformat()} has no zone")
    return f"{moment.astimezone(UTC):%Y-%m-%d %H:%M} UTC"


def usd_text(value: float) -> str:
    """A cost in USD, with the unit after the number: four decimals, and six decimals below 0.0001. A cost above
    zero that six decimals cannot show says that it is below the smallest value shown. So a cost that is not zero
    never shows as zero. A cost below zero is refused: no estimate gives one."""
    if value < 0:
        raise ValueError(f"a cost is not below zero: {value!r}")
    if value == 0:
        return "0 USD"
    if value < _SMALLEST_SHOWN_USD:
        return f"below {_SMALLEST_SHOWN_USD:.6f} USD"
    if value < 0.0001:
        return f"{value:.6f} USD"
    return f"{value:.4f} USD"


def spend_text(usd: float, *, final: bool | None) -> str:
    """The spend of HF Jobs in USD. One that is not final, because a job has no recorded end yet, is the most that the
    jobs can cost: `at most 0.1100 USD`."""
    return usd_text(usd) if final else f"at most {usd_text(usd)}"


def refused_fields(exc: ValidationError, root: str = "") -> str:
    """Each field that a model refused with its reason, for the text of an error: `<root>.<field>: <reason>`. It holds
    no input value that the reason does not name. A reason that is of no one field has `root`, or `document`."""
    return "; ".join(
        f"{'.'.join(str(part) for part in (root, *error['loc']) if part != '') or 'document'}: {error['msg']}"
        for error in exc.errors(include_url=False, include_input=False)
    )
