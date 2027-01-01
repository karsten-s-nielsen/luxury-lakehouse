"""The compute backend: numba must be active, and numba must match numpy within the tolerance (perf spec §7.1)."""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

from typing import Any

import pytest
from silly_kicks.backends import NumbaUnavailableError  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.tracking.pitch_control import SpearmanParams  # pyright: ignore[reportMissingTypeStubs]
from trackingkit import AWAY, HOME, canonical_frame

from lakehouse.compute import backend, tuning
from lakehouse.compute.backend import BACKEND_TOLERANCE
from lakehouse.compute.pitch_control import pitch_control_values

_KEYS = ["canonical_match_key", "period", "frame", "canonical_team_key"]


def test_numba_active_asks_the_public_api_for_the_pitch_control_family(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def numba(family: str) -> str:
        seen.append(family)
        return "numba"

    monkeypatch.setattr(backend, "active_backend", numba)
    assert backend.numba_active() is True
    assert seen == ["PITCH_CONTROL"]


def test_numba_active_is_false_on_the_forced_numpy_backend(monkeypatch: pytest.MonkeyPatch) -> None:
    def numpy(family: str) -> str:
        return "numpy"

    monkeypatch.setattr(backend, "active_backend", numpy)
    assert backend.numba_active() is False
    assert backend.pitch_control_backend() == "numpy"


def test_a_missing_numba_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(family: str) -> str:
        raise NumbaUnavailableError("numba cannot be imported")

    monkeypatch.setattr(backend, "active_backend", missing)
    with pytest.raises(NumbaUnavailableError):
        backend.numba_active()


def test_the_run_environment_uses_numba() -> None:  # the environment guard of the last cycle, on the public API
    assert backend.pitch_control_backend() == "numba"
    assert backend.numba_active() is True


def test_numba_matches_numpy_within_tolerance(monkeypatch: pytest.MonkeyPatch) -> None:
    frame = canonical_frame()
    sizes: dict[str, Any] = {"wave_frames": tuning.WAVE_FRAMES, "max_frames_per_chunk": tuning.MAX_FRAMES_PER_CHUNK}
    compiled: Any = pitch_control_values(frame, home_team_id=HOME, away_team_id=AWAY, **sizes).to_pandas()
    # the public switch of silly-kicks 4.145.0 (`silly_kicks.backends`), read at each call
    monkeypatch.setenv("SILLY_KICKS_PITCH_CONTROL_FORCE_NUMPY", "1")
    assert backend.pitch_control_backend() == "numpy"
    fallback: Any = pitch_control_values(frame, home_team_id=HOME, away_team_id=AWAY, **sizes).to_pandas()

    compiled = compiled.sort_values(_KEYS).reset_index(drop=True)
    fallback = fallback.sort_values(_KEYS).reset_index(drop=True)
    assert compiled[_KEYS].equals(fallback[_KEYS])
    assert float((compiled["control_fraction"] - fallback["control_fraction"]).abs().max()) <= BACKEND_TOLERANCE


def test_cpu_model_tolerance() -> None:
    """The tolerance between two CPU models (delegation spec P6) is wider than the one between two backends."""
    assert backend.CPU_MODEL_TOLERANCE == 1e-6
    assert BACKEND_TOLERANCE == 1e-9


def test_the_cell_tolerance_is_one_cell_of_the_grid() -> None:
    """P22: a player that reaches a cell at the time of the ball has all or no influence on it, so the cell moves the
    grid mean of its frame by at most its share. The scorer uses the grid of the library. The break: a release with
    another grid, for which the tolerance is too small or too large."""
    grid = SpearmanParams()
    assert backend.CPU_MODEL_CELL_TOLERANCE == 1 / (grid.grid_cells_x * grid.grid_cells_y)
