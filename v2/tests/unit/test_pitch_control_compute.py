"""pitch_control compute — the pure frame -> pitch_control_values core (spec D3/D8; telemetry spec A6).

Builds a canonical frame the real way (v2-view rows -> shape_long_input -> resolve GK -> convert_to_frames) and scores
it with `pitch_control_values`, asserting the bronze shape + that each frame's two team fractions are in [0, 1] and
complementary. The scorer builds the frame index once and scores in waves of requests: the values are those of one
`compute_pitch_control` call per frame, bit for bit, at every wave size and chunk size. The match-iterating
ComputeStep (catalog read + bronze write) is covered by the seeded e2e; the proof on real matches is the S oracle.
"""

# pandas/silly_kicks are stub-less; relax the strict "unknown"-family rules (see src/lakehouse/compute/frames.py).
# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd  # pyright: ignore[reportMissingTypeStubs]
import pytest
from silly_kicks.tracking.pitch_control import compute_pitch_control  # pyright: ignore[reportMissingTypeStubs]
from silly_kicks.tracking.preprocess import (  # pyright: ignore[reportMissingTypeStubs]
    PreprocessConfig,
    derive_velocities,
    smooth_frames,
)
from trackingkit import AWAY, HOME, canonical_frame

from lakehouse.compute import pitch_control
from lakehouse.compute.control import ComputeAbandoned
from lakehouse.compute.pitch_control import PITCH_CONTROL_SCHEMA, pitch_control_values
from lakehouse.compute.recorder import ItemCount, Visit

CARD = "pitch_control"
N_FRAMES = 10
CHUNK: dict[str, Any] = {"max_frames_per_chunk": 512}
SIZES: dict[str, Any] = {"wave_frames": 2048, "max_frames_per_chunk": 512}


@pytest.fixture
def pitch_frame() -> pd.DataFrame:
    return canonical_frame(N_FRAMES)


def _per_frame_reference(frame: pd.DataFrame, home: int, away: int) -> list[float]:
    """The control fractions as the code before silly-kicks 4.145.0 made them: one `compute_pitch_control` call per
    frame in sorted frame order, and two rows per frame (the home team, then the away team)."""
    assert home != away
    cfg = PreprocessConfig.default()
    velocity: Any = derive_velocities(smooth_frames(frame, config=cfg), config=cfg)
    fractions: list[float] = []
    for _key, group in velocity.groupby(["period_id", "frame_id"], sort=True):
        home_fraction = float(np.mean(compute_pitch_control(group, attacking_team_id=home).surface))
        fractions += [home_fraction, 1.0 - home_fraction]
    return fractions


def test_pitch_control_values_shape_and_range(pitch_frame: pd.DataFrame) -> None:
    table = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, **SIZES)
    assert table.schema.equals(PITCH_CONTROL_SCHEMA)
    assert table.num_rows == N_FRAMES * 2  # two teams per frame
    df = table.to_pandas()
    assert set(df["canonical_team_key"].unique()) == {HOME, AWAY}
    assert df["control_fraction"].between(0.0, 1.0).all()
    assert (df["canonical_match_key"] == 7).all()


def test_team_fractions_are_complementary(pitch_frame: pd.DataFrame) -> None:
    df = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, **SIZES).to_pandas()
    per_frame = df.groupby(["period", "frame"])["control_fraction"].sum()
    assert per_frame.between(0.999, 1.001).all()  # home + away control sums to 1 each frame


def test_the_batch_values_equal_the_per_frame_call(pitch_frame: pd.DataFrame) -> None:
    batch = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=7, **CHUNK)
    expected = _per_frame_reference(pitch_frame, HOME, AWAY)  # compute_pitch_control per frame, as the old code did
    # A request that names no frame gets the uniform surface (0.5) from the library, in silence. So the reference
    # must hold other values, or this comparison proves nothing about the request keys.
    assert all(abs(value - 0.5) > 1e-6 for value in expected)
    assert batch.column("control_fraction").to_pylist() == expected  # bit-identical, no tolerance


def test_the_rows_keep_the_order_of_the_per_frame_code(pitch_frame: pd.DataFrame) -> None:
    table = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, **CHUNK)
    assert table.column("period").to_pylist() == [1] * (N_FRAMES * 2)
    assert table.column("frame").to_pylist() == [frame for frame in range(N_FRAMES) for _team in (HOME, AWAY)]
    assert table.column("canonical_team_key").to_pylist() == [HOME, AWAY] * N_FRAMES


def test_the_wave_size_does_not_change_the_values(pitch_frame: pd.DataFrame) -> None:
    one = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=1, **CHUNK)
    many = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=10_000, **CHUNK)
    small = pitch_control_values(
        pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=10_000, max_frames_per_chunk=1
    )
    assert one.equals(many) and one.equals(small)


def test_a_stop_between_waves_abandons_with_no_rows(pitch_frame: pd.DataFrame) -> None:
    calls = iter([False, True])
    with pytest.raises(ComputeAbandoned):
        pitch_control_values(
            pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, should_stop=lambda: next(calls), **CHUNK
        )


def test_the_stop_check_runs_once_before_each_wave(pitch_frame: pd.DataFrame) -> None:
    checks: list[int] = []

    def never() -> bool:
        checks.append(1)
        return False

    plain = pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, **CHUNK)
    checked = pitch_control_values(
        pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, should_stop=never, **CHUNK
    )
    assert len(checks) == 4  # 10 frames in waves of 3
    assert plain.equals(checked)  # a check that stays false never changes the output


def test_the_index_is_built_once(pitch_frame: pd.DataFrame, monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[int] = []
    real = pitch_control.build_pitch_control_index

    def counting(frames: pd.DataFrame) -> Any:
        built.append(len(frames))
        return real(frames)

    monkeypatch.setattr(pitch_control, "build_pitch_control_index", counting)
    pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=3, **CHUNK)
    assert len(built) == 1


def test_the_distinct_frames_are_the_input_count(pitch_frame: pd.DataFrame) -> None:
    visit = Visit((CARD,))
    pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, visit=visit, **SIZES)
    assert visit.counts() == (ItemCount(CARD, "input", "", N_FRAMES),)


@pytest.mark.parametrize("wave_frames", [0, -1])
def test_a_wave_size_below_one_is_refused(pitch_frame: pd.DataFrame, wave_frames: int) -> None:
    # A negative size gives no wave: the scorer would return no rows for a match that has frames, in silence.
    with pytest.raises(ValueError, match="wave_frames must be 1 or more"):
        pitch_control_values(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=wave_frames, **CHUNK)


def test_a_frame_of_two_matches_is_refused(pitch_frame: pd.DataFrame) -> None:
    # A request names its frame by (game, period, frame), and the library answers a request that names no frame with
    # the uniform surface, in silence. So the scorer takes one match only, and says so.
    other = pitch_frame.assign(game_id=8)
    with pytest.raises(ValueError, match="2 game ids"):
        pitch_control_values(
            pd.concat([pitch_frame, other], ignore_index=True), home_team_id=HOME, away_team_id=AWAY, **SIZES
        )


def test_the_sizes_have_no_default(pitch_frame: pd.DataFrame) -> None:
    # The caller names both sizes: they come from `compute/tuning.py`, set from measurements.
    scorer: Any = pitch_control_values
    with pytest.raises(TypeError, match="wave_frames"):
        scorer(pitch_frame, home_team_id=HOME, away_team_id=AWAY, max_frames_per_chunk=512)
    with pytest.raises(TypeError, match="max_frames_per_chunk"):
        scorer(pitch_frame, home_team_id=HOME, away_team_id=AWAY, wave_frames=2048)
