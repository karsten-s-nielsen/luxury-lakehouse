"""The pitch-control compute backend (perf spec §7.1, lever N).

silly-kicks runs its kernels compiled with numba. A consumer can force a kernel family to the numpy path with
`SILLY_KICKS_<FAMILY>_FORCE_NUMPY=1`; a missing numba raises `NumbaUnavailableError`, and never falls back in
silence. The lakehouse reads the backend through the public `silly_kicks.backends` (silly-kicks 4.145.0): a test fails
when numba is not active in the run environment, and the run logs the whole backend report once per compute phase.

The numpy and numba paths use a different floating-point operation order, so they are not bit-identical: switching
backend is a *backend change* (spec §4), gated by `BACKEND_TOLERANCE` on `control_fraction`.
"""

from __future__ import annotations

from typing import Final

from silly_kicks.backends import (  # pyright: ignore[reportMissingTypeStubs]
    NumbaUnavailableError,
    active_backend,
    backend_report,
)

__all__ = [
    "BACKEND_TOLERANCE",
    "CPU_MODEL_CELL_ROWS",
    "CPU_MODEL_CELL_TOLERANCE",
    "CPU_MODEL_TOLERANCE",
    "NumbaUnavailableError",
    "backend_report",
    "numba_active",
    "pitch_control_backend",
]

#: The largest accepted absolute difference of `control_fraction` between the numba and numpy backends (spec §7.1).
BACKEND_TOLERANCE: Final[float] = 1e-9
#: The largest accepted absolute difference of `control_fraction` between two CPU models, with one backend
#: (delegation spec P6). A few rows can differ by more: one row in `CPU_MODEL_CELL_ROWS`, up to
#: `CPU_MODEL_CELL_TOLERANCE` (spec P22). A player that reaches a grid cell at the time of the ball has all or no
#: influence on it, so a last bit can switch the cell, and one of the 1,600 cells moves the grid mean by its share.
CPU_MODEL_TOLERANCE: Final[float] = 1e-6
CPU_MODEL_CELL_TOLERANCE: Final[float] = 1 / 1600
CPU_MODEL_CELL_ROWS: Final[int] = 10_000

#: The silly-kicks kernel family of the pitch-control scorer.
_FAMILY: Final = "PITCH_CONTROL"


def pitch_control_backend() -> str:
    """The backend of the pitch-control kernels: `"numba"`, or `"numpy"` when it is forced. A missing numba raises
    `NumbaUnavailableError`; the lakehouse lets it propagate (fail loud)."""
    return str(active_backend(_FAMILY))


def numba_active() -> bool:
    """True when silly-kicks runs its pitch-control kernels compiled with numba (not the forced numpy path)."""
    return pitch_control_backend() == "numba"
