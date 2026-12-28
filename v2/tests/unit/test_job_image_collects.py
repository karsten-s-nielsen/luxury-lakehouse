"""The job image can collect its tests (dependabot spec D12).

The live HF tiers run pytest in the job image, and pytest imports each test file before it selects by mark. This guard
makes the work folder of that image from this tree, with the path rule of the deploy and the `COPY` lines of the job
Dockerfile, and it collects that folder. It catches a test file, or a helper that it imports, that needs at import a
file which the image does not hold (2026-12-27: `Interrupted: 5 errors during collection`).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Final

from lakehouse.deploy.hf import _stage_path  # pyright: ignore[reportPrivateUsage]

V2: Final = Path(__file__).resolve().parents[2]
COLLECT_LIMIT_S: Final = 600.0


def _job_stage_of_this_tree(stage: Path) -> None:
    """Copy each file of this `v2` tree that the stage of the job image keeps to `stage`."""
    for top in sorted(V2.iterdir()):
        if top.name.startswith("."):  # the environment and the caches of the tools
            continue
        for path in [top] if top.is_file() else sorted(top.rglob("*")):
            if not path.is_file():
                continue
            target = _stage_path("job", path.relative_to(V2).as_posix())
            if target is None:
                continue
            destination = stage / target
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(path, destination)


def _work_folder_of_the_image(stage: Path, app: Path) -> None:
    """Copy to `app` what the `COPY` lines of the staged Dockerfile take from the stage."""
    for line in (stage / "Dockerfile").read_text(encoding="utf-8").splitlines():
        words = line.split()
        if not words or words[0] != "COPY":
            continue
        *sources, target = words[1:]
        known = bool(sources) and target.startswith("./") and not any(word.startswith("--") for word in words)
        assert known, f"a COPY line in a form that this guard does not know: {line}"
        for source in sources:
            origin = stage / source
            if origin.is_dir():
                shutil.copytree(origin, app / target, dirs_exist_ok=True)
            else:
                place = app / target / origin.name if target.endswith("/") else app / target
                place.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(origin, place)


def test_the_job_image_of_this_tree_collects_its_tests(tmp_path: Path) -> None:
    stage, app = tmp_path / "stage", tmp_path / "app"
    _job_stage_of_this_tree(stage)
    _work_folder_of_the_image(stage, app)
    # The inner run takes no option and no state of the outer run.
    env = {name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")}
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-m", "hf", "-p", "no:cacheprovider"],
        cwd=app,
        env=env,
        capture_output=True,
        text=True,
        timeout=COLLECT_LIMIT_S,
        check=False,
    )
    assert result.returncode == 0, f"{result.stdout[-4000:]}\n{result.stderr[-2000:]}"
