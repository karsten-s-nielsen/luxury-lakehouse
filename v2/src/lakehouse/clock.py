"""The time of now in UTC (telemetry spec O12): the one clock of the package.

Where a test gives the time of now, a function or a class takes a clock as a parameter, and `utc_now` is the default
of that parameter. Twelve modules each had a copy of this default. Other modules call `datetime.now(UTC)` where they
need the time of now and no test gives it: the CLI, the config store and account, the catalog moves and restore, the
bronze writer and the parsers.
"""

from __future__ import annotations

from datetime import UTC, datetime

__all__ = ["utc_now"]


def utc_now() -> datetime:
    """The time of now, with the zone UTC."""
    return datetime.now(UTC)
