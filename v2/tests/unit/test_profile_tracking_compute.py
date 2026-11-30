"""The tracking-compute profiler's phase summary (perf plan Task 1; spec §6 step 1)."""

from __future__ import annotations

import cProfile
import pstats
import time
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from pathlib import Path

import pytest
from sourcekit import load_script


def b() -> None:
    # Spin, never `time.sleep`: Taipy's server (taipy/gui/server.py:283) runs `gevent.monkey.patch_time()` in the
    # pytest process during the integration tests, and a patched sleep is a greenlet switch that cProfile books to
    # the caller, so a sleep-based `b` reads ~0 s in a full run.
    started = time.perf_counter()
    while time.perf_counter() - started < 0.01:
        pass


def a() -> None:
    b()


def test_summarise_profile_sums_named_functions() -> None:
    profiler = cProfile.Profile()
    profiler.enable()
    a()
    profiler.disable()
    stats = pstats.Stats(profiler)

    result = load_script("profile_tracking_compute").summarise_profile(stats, {"x": ("b",)})

    assert set(result) == {"x"}
    assert result["x"] >= 0.01


def test_summarise_profile_subtracts_a_child_called_from_its_parent() -> None:
    """`-child<parent` removes only the child's time spent under that parent ("combine net of its influence")."""
    profiler = cProfile.Profile()
    profiler.enable()
    a()
    profiler.disable()
    stats = pstats.Stats(profiler)

    result = load_script("profile_tracking_compute").summarise_profile(stats, {"gross": ("a",), "net": ("a", "-b<a")})

    assert result["gross"] >= 0.01
    assert 0.0 <= result["net"] < 0.005


def test_shape_phase_counts_nested_shape_graphs_once() -> None:
    """`infer_positions` calls `compute_shape_graph` again (via `_decompose_middle`), so summing both cumulative times
    counts the nested calls twice: the Mac GS profile reported a `shape` phase of 6207 s inside a 4858 s step. The
    phase must never exceed the time of the work that contains it."""
    import numpy as np
    from silly_kicks.tracking._shape_graph import (  # pyright: ignore[reportMissingTypeStubs]
        compute_shape_graph,
        infer_positions,
    )

    rng = np.random.default_rng(0)
    frames = [rng.uniform(0, 100, size=(10, 2)) for _ in range(200)]

    def work() -> None:
        for positions in frames:
            graph = compute_shape_graph(positions)
            list(infer_positions(graph, positions, 1.0))

    profiler = cProfile.Profile()
    profiler.enable()
    work()
    profiler.disable()
    stats = pstats.Stats(profiler)
    module = load_script("profile_tracking_compute")
    whole = module.summarise_profile(stats, {"work": ("work",)})["work"]

    shape = module.summarise_profile(stats, module.PHASES)["shape"]

    assert 0.0 < shape <= whole * 1.01, (shape, whole)


@pytest.mark.parametrize(("active", "expected"), [(True, "numba"), (False, "numpy")])
def test_profile_reports_the_backend_from_the_one_backend_reader(
    monkeypatch: pytest.MonkeyPatch, active: bool, expected: str
) -> None:
    # `lakehouse.compute.backend.numba_active` is the one reader of the silly-kicks backend (backend.py).
    def no_work(*_args: object) -> Callable[[], int]:
        return lambda: 0

    module = load_script("profile_tracking_compute")
    monkeypatch.setattr(module, "_work", no_work)
    monkeypatch.setattr(module, "numba_active", lambda: active, raising=False)

    result = module.profile_step("pitch_control", object(), 1, "idsse")

    assert result["backend"] == expected


@pytest.mark.parametrize("step_fails", [False, True], ids=["a-normal-end", "a-failed-step"])
def test_the_script_closes_its_catalog_reader(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, step_fails: bool
) -> None:
    """Each builder of a reader closes it (spec O15). The script built a `CatalogReader` and never closed it (reviewer
    B, outside the round of plan Task 38): with a normal end, and with a step that fails."""
    script = load_script("profile_tracking_compute")
    closed: list[str] = []

    class Reader:
        """A catalog reader of the script that records its close; its session gives no real connection."""

        def __init__(self, storage: object, *, env: Mapping[str, str] | None = None) -> None:
            self.storage = storage
            self.env = env

        @contextmanager
        def session(self) -> Generator[object, None, None]:
            yield object()

        def close(self) -> None:
            closed.append("closed")

    def profile(step: str, cat: object, match_key: int, provider: str) -> dict[str, float]:
        if step_fails:
            raise RuntimeError("the step failed")
        return {"total_s": 1.0}

    def roots(**_given: object) -> object:
        return object()

    def bootstrap_file(_env: object) -> None:
        return None

    def storage(_resolved: object, _env: object) -> object:
        return object()

    monkeypatch.setattr(script, "CatalogReader", Reader)
    monkeypatch.setattr(script, "resolve_roots", roots)
    monkeypatch.setattr(script, "default_bootstrap_file", bootstrap_file)
    monkeypatch.setattr(script, "open_storage", storage)
    monkeypatch.setattr(script, "profile_step", profile)
    argv = ["--provider", "idsse", "--match-key", "1", "--step", "pitch_control", "--out", str(tmp_path)]
    if step_fails:
        with pytest.raises(RuntimeError, match="the step failed"):
            script.main(argv)
    else:
        assert script.main(argv) == 0
    assert closed == ["closed"]
