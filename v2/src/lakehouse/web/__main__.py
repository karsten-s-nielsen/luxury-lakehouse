"""`python -m lakehouse.web`: serve the Ops app (plan Task 29)."""

from __future__ import annotations

from lakehouse.limits import require_open_file_minimum
from lakehouse.startup import start_process
from lakehouse.web.main import serve


def main() -> None:
    """The start function first (the credentials file and masking, local-install spec §4.4), then serve."""
    started = start_process()
    require_open_file_minimum(started.limit)  # the app reads the catalog (T12 spec D1)
    serve()


if __name__ == "__main__":
    main()
