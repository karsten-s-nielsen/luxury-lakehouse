"""The weekly age table of the skip-key hold (spec D2 item 8 of the Dependabot resolution cycle).

`scripts/held_versions.py` reads `skip-key-hold.toml` and `dependency-caps.toml`, asks PyPI for the release list of
each library and of each capped package, and reports how far each held library is behind. The job fails above 180
days, and for each case in which a number cannot be trusted. No test here reaches PyPI: each one gives the answers.
"""

from __future__ import annotations

import io
import json
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any, NamedTuple

import pytest
from sourcekit import V2_ROOT, load_script

from lakehouse.compute.input_key import TRACKING_LIBRARIES

NOW = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
HOLD = {"alpha": "1.0", "beta": "2.0"}
HOLD_TEXT = 'recorded = 2026-12-25\n\n[versions]\nalpha = "1.0"\nbeta = "2.0"\n'

type Answer = Mapping[str, Any]
type Releases = Mapping[str, float | Sequence[Mapping[str, Any]]]


class _Record(NamedTuple):
    """A cap record with the four fields that the script reads."""

    package: str
    first_capped: str
    ends_when: str = "v2 takes a newer omega"

    @property
    def requirement(self) -> str:
        return f"omega requires {self.package}<{self.first_capped}"


GAMMA_CAP = _Record("gamma", "4.0.0")


def _caps_text(*records: _Record) -> str:
    return "".join(
        f'[[cap]]\npackage = "{record.package}"\nfirst_capped = "{record.first_capped}"\n'
        f'requirement = "{record.requirement}"\nends_when = "{record.ends_when}"\n\n'
        for record in records
    )


@pytest.fixture(scope="module")
def held() -> ModuleType:
    return load_script("held_versions")


def _file(days: float, *, yanked: bool = False, reason: str | None = None) -> dict[str, Any]:
    """One file of a release, uploaded `days` before NOW, in the form of the PyPI JSON."""
    uploaded = (NOW - timedelta(days=days)).isoformat().replace("+00:00", "Z")
    return {"upload_time_iso_8601": uploaded, "yanked": yanked, "yanked_reason": reason}


def _answer(releases: Releases) -> Answer:
    """The PyPI JSON of a project. A number is a release with one file of that age in days; a list gives the files."""
    listed = {
        version: [_file(files)] if isinstance(files, int | float) else list(files)
        for version, files in releases.items()
    }
    return {"info": {"name": "a project"}, "releases": listed}


BETA = _answer({"2.0": 9})
GAMMA = _answer({"3.0": 400, "4.0.0": 300})


def _fetch(
    held: ModuleType, alpha: Answer | None, asked: list[str] | None = None, **others: Answer
) -> Callable[[str], Answer]:
    """A stand-in for PyPI with the standard answers of beta and gamma. `alpha=None` refuses each request."""
    answers: dict[str, Answer] = {"beta": BETA, "gamma": GAMMA, **others}
    if alpha is not None:
        answers["alpha"] = alpha

    def fetch(name: str) -> Answer:
        if asked is not None:
            asked.append(name)
        if alpha is None:
            raise held.PypiError("no route")
        return answers[name]

    return fetch


def _no_wait(seconds: float) -> None:
    """A `sleep` for `fetch_project` that does not wait."""


def _alpha_row(held: ModuleType, releases: Releases, *caps: _Record) -> Any:
    report = held.evaluate(HOLD, caps or (GAMMA_CAP,), _fetch(held, _answer(releases)), now=NOW)
    assert report.failures == ()
    return report.libraries[0]


def _project(tmp_path: Path, *caps: _Record) -> Path:
    project = tmp_path / "project"
    project.mkdir()
    (project / "skip-key-hold.toml").write_text(HOLD_TEXT, encoding="utf-8")
    (project / "dependency-caps.toml").write_text(_caps_text(*(caps or (GAMMA_CAP,))), encoding="utf-8")
    return project


def _main(
    held: ModuleType,
    project: Path,
    capsys: pytest.CaptureFixture[str],
    alpha: Answer | None,
    environ: Mapping[str, str] | None = None,
    **others: Answer,
) -> tuple[int, str, str]:
    """Exit code, stdout and stderr of `main`. `alpha` is the answer for alpha, or None for no answer at all."""
    code = held.main(project=project, fetch=_fetch(held, alpha, None, **others), now=NOW, environ=environ or {})
    captured = capsys.readouterr()
    return code, captured.out, captured.err


# --- the numbers ----------------------------------------------------------------------------------------------------


def test_the_days_behind_run_from_the_upload_of_the_oldest_newer_release(held: ModuleType) -> None:
    row = _alpha_row(held, {"0.9": 400, "1.0": 300, "1.1": 40, "1.2": 45, "2.0": 5})
    assert row == held.LibraryRow("alpha", "1.0", "2.0", 45, "")


def test_a_current_library_is_zero_days_behind(held: ModuleType) -> None:
    assert _alpha_row(held, {"0.9": 400, "1.0": 300}) == held.LibraryRow("alpha", "1.0", "1.0", 0, "")


def test_a_post_release_counts(held: ModuleType) -> None:
    assert _alpha_row(held, {"1.0": 300, "1.0.post1": 20}) == held.LibraryRow("alpha", "1.0", "1.0.post1", 20, "")


def test_a_prerelease_a_dev_release_a_yanked_and_an_empty_release_do_not_count(held: ModuleType) -> None:
    releases: Releases = {
        "1.0": 300,
        "1.1rc1": 250,
        "1.1.dev0": 250,
        "1.1": [_file(250, yanked=True, reason="a broken wheel")],
        "1.2": [],
    }
    assert _alpha_row(held, releases) == held.LibraryRow("alpha", "1.0", "1.0", 0, "")


def test_a_release_is_yanked_only_when_each_file_is_yanked(held: ModuleType) -> None:
    """Its upload is that of its earliest file that is not yanked."""
    releases: Releases = {"1.0": 300, "1.1": [_file(100, yanked=True, reason="a broken wheel"), _file(50)]}
    assert _alpha_row(held, releases) == held.LibraryRow("alpha", "1.0", "1.1", 50, "")


def test_the_bound_is_180_days(tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str]) -> None:
    project = _project(tmp_path)
    code, out, err = _main(held, project, capsys, _answer({"1.0": 300, "1.1": 180.9}))
    assert (code, err) == (0, "")  # a part of a day does not count
    assert "| alpha | 1.0 | 1.1 | 180 | |" in out
    code, _, err = _main(held, project, capsys, _answer({"1.0": 300, "1.1": 181}))
    assert code == 1
    for text in ("alpha 1.0 is 181 days behind, and the limit is 180", "re-key cycle", "docs/ops/deploy.md", "13.5 h"):
        assert text in err, text


# --- the caps, and each failure -------------------------------------------------------------------------------------


def test_a_capped_release_does_not_count_and_has_a_column_of_its_own(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, _Record("Alpha", "2.0.0"))
    code, out, err = _main(held, project, capsys, _answer({"1.0": 400, "2.0": 337, "2.1": 300, "1.1": 10}))
    assert (code, err) == (0, "")
    assert "| alpha | 1.0 | 1.1 | 10 | 2.0.0 (337 days) |\n" in out
    assert "| Alpha | 2.0.0 | 337 | omega requires Alpha<2.0.0 |\n" in out


def test_a_capped_package_that_is_no_skip_key_library_is_in_the_second_table_only(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    code, out, _ = _main(held, _project(tmp_path), capsys, _answer({"1.0": 300}))
    assert code == 0
    assert [line for line in out.splitlines() if "gamma" in line] == [
        "| gamma | 4.0.0 | 300 | omega requires gamma<4.0.0 |"
    ]


@pytest.mark.parametrize(
    ("alpha", "gamma", "failure"),
    [
        (_answer({"0.9": 400, "1.1": 10}), GAMMA, "alpha 1.0 is not in the release list of PyPI\n"),
        (
            _answer({"1.0": [_file(300, yanked=True, reason="wrong\nwheel")]}),
            GAMMA,
            "alpha 1.0 is yanked: wrong wheel\n",
        ),
        (
            _answer({"1.0": 300}),
            _answer({"3.0": 400, "4.0.1": 290}),
            "gamma 4.0.0 is not a release of the package on PyPI\n",
        ),
        ({"message": "Not Found"}, GAMMA, "alpha: PyPI cannot be read: "),
    ],
    ids=["the locked version is not listed", "the locked version is yanked", "the capped version", "no release list"],
)
def test_each_defect_of_a_release_list_fails(
    tmp_path: Path,
    held: ModuleType,
    capsys: pytest.CaptureFixture[str],
    alpha: Answer,
    gamma: Answer,
    failure: str,
) -> None:
    code, out, err = _main(held, _project(tmp_path), capsys, alpha, gamma=gamma)
    assert code == 1
    assert failure in err
    assert "| beta | 2.0 | 2.0 | 0 | |" in out  # the other rows are still right


def test_no_answer_from_pypi_fails_and_the_tables_are_still_written(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    project = _project(tmp_path, GAMMA_CAP, _Record("beta", "3.0"))
    code, out, err = _main(held, project, capsys, None)
    assert code == 1
    assert "| alpha | 1.0 | not read | not read | |\n" in out
    assert "| beta | 2.0 | not read | not read | 3.0 (not read) |\n" in out
    assert "| gamma | 4.0.0 | not read | omega requires gamma<4.0.0 |\n" in out
    for name in ("alpha", "beta", "gamma"):
        assert f"{name}: PyPI cannot be read: no route\n" in err
    assert err.count("13.5 h") == 1


@pytest.mark.parametrize("name", ["skip-key-hold.toml", "dependency-caps.toml"])
def test_an_absent_or_empty_record_file_fails(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str], name: str
) -> None:
    project = _project(tmp_path)
    asked: list[str] = []
    fetch = _fetch(held, _answer({"1.0": 300}), asked)
    (project / name).write_text("", encoding="utf-8")
    assert held.main(project=project, fetch=fetch, now=NOW, environ={}) == 1
    assert f"{name}: " in capsys.readouterr().err
    (project / name).unlink()
    assert held.main(project=project, fetch=fetch, now=NOW, environ={}) == 1
    assert f"{name}: " in capsys.readouterr().err
    assert asked == []  # the script asks PyPI for nothing before both records are read


def test_a_recorded_version_that_is_not_a_final_release_is_an_error(tmp_path: Path, held: ModuleType) -> None:
    path = tmp_path / "skip-key-hold.toml"
    path.write_text(HOLD_TEXT.replace('"2.0"', '"1.0rc1"'), encoding="utf-8")
    with pytest.raises(ValueError, match=r"1\.0rc1"):
        held.load_hold(path)
    path.write_text(HOLD_TEXT, encoding="utf-8")
    assert held.load_hold(path) == HOLD


def test_a_library_with_no_release_that_counts_has_the_newest_none(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    alpha = _answer({"1.0": [_file(300, yanked=True)]})
    code, out, err = _main(held, _project(tmp_path), capsys, alpha)
    assert code == 1
    assert "alpha 1.0 is yanked: no reason given\n" in err
    assert "| alpha | 1.0 | none | 0 | |\n" in out


def test_a_yanked_capped_version_is_still_a_release(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    gamma = _answer({"3.0": 400, "4.0.0": [_file(300, yanked=True, reason="a broken wheel")]})
    code, out, err = _main(held, _project(tmp_path), capsys, _answer({"1.0": 300}), gamma=gamma)
    assert (code, err) == (0, "")
    assert "| gamma | 4.0.0 | 300 |" in out


# --- the request, the step summary and the real record --------------------------------------------------------------


class _Pypi:
    """A stand-in for `urllib.request.urlopen`: it records each call, and has no route for the first `failures`."""

    def __init__(self, failures: int, answer: object) -> None:
        self.failures = failures
        self.answer = answer
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def __call__(self, *args: Any, **options: Any) -> io.BytesIO:
        self.calls.append((args, options))
        if len(self.calls) <= self.failures:
            raise urllib.error.URLError("no route")
        return io.BytesIO(json.dumps(self.answer).encode())


def test_a_request_uses_https_the_default_certificate_check_and_a_timeout_of_30_s(
    held: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    pypi = _Pypi(1, BETA)
    monkeypatch.setattr(urllib.request, "urlopen", pypi)
    waits: list[float] = []
    assert held.fetch_project("silly-kicks", sleep=waits.append) == BETA
    assert pypi.calls == [(("https://pypi.org/pypi/silly-kicks/json",), {"timeout": 30})] * 2
    assert waits == [2.0]


def test_a_name_cannot_change_the_path_of_a_request(held: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    pypi = _Pypi(0, BETA)
    monkeypatch.setattr(urllib.request, "urlopen", pypi)
    held.fetch_project("alpha/../beta?x", sleep=_no_wait)
    assert pypi.calls == [(("https://pypi.org/pypi/alpha%2F..%2Fbeta%3Fx/json",), {"timeout": 30})]


def test_a_request_stops_after_three_tries(held: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    pypi = _Pypi(3, BETA)
    monkeypatch.setattr(urllib.request, "urlopen", pypi)
    waits: list[float] = []
    with pytest.raises(held.PypiError, match="no route"):
        held.fetch_project("silly-kicks", sleep=waits.append)
    assert (len(pypi.calls), waits) == (3, [2.0, 4.0])


def test_an_answer_that_is_no_json_object_is_refused(held: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    pypi = _Pypi(0, ["no", "object"])
    monkeypatch.setattr(urllib.request, "urlopen", pypi)
    with pytest.raises(held.PypiError, match="no JSON object"):
        held.fetch_project("silly-kicks", sleep=_no_wait)
    assert len(pypi.calls) == 3


@pytest.mark.parametrize(("days", "expected"), [(10, 0), (200, 1)])
def test_the_tables_and_the_failures_go_to_the_step_summary(
    tmp_path: Path, held: ModuleType, capsys: pytest.CaptureFixture[str], days: int, expected: int
) -> None:
    summary = tmp_path / "summary.md"
    summary.write_text("before\n", encoding="utf-8")
    environ = {"GITHUB_STEP_SUMMARY": str(summary)}
    code, out, _ = _main(held, _project(tmp_path), capsys, _answer({"1.0": 300, "1.1": days}), environ)
    assert code == expected
    written = summary.read_text(encoding="utf-8")
    assert written.startswith("before\n")
    for row in (f"| alpha | 1.0 | 1.1 | {days} | |\n", "| gamma | 4.0.0 | 300 | omega requires gamma<4.0.0 |\n"):
        assert row in written, row
    assert f"| alpha | 1.0 | 1.1 | {days} | |\n" in out
    assert ("days behind, and the limit is 180" in written, written.count("13.5 h")) == (expected == 1, expected)


def test_the_script_asks_pypi_for_each_library_and_for_each_capped_package_one_time(
    held: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    asked: list[str] = []
    assert held.main(project=V2_ROOT, fetch=_fetch(held, None, asked), now=NOW, environ={}) == 1
    capsys.readouterr()
    assert sorted(asked) == sorted({*TRACKING_LIBRARIES, "rapidfuzz"})  # pandas has a cap too: one request


def test_the_real_record_gives_a_row_for_each_skip_key_library(held: ModuleType) -> None:
    assert sorted(held.load_hold(V2_ROOT / held.HOLD_NAME)) == sorted(TRACKING_LIBRARIES)
