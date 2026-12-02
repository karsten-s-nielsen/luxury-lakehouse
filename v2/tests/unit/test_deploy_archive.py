"""The deploy's archive of the `v2` tree and the rollback's revision (local-install spec §12.3; plan Task 12, PA-2).

The breaks these catch: the subtree form `<rev>:v2`, which skips the root `.gitattributes` and, with this clone's
`core.autocrlf=true`, sends CRLF; an archive that takes files outside `v2/`; a deploy that cannot take a tree (the
acceptance deploys a staged tree before the cycle commit); and a rollback that names a tree that nothing reaches any
more without saying so.
"""

from __future__ import annotations

import io
import tarfile
from pathlib import Path

import pytest
from gitkit import commit_v2, git, make_repo

from lakehouse.deploy.archive import archive_v2, resolve_build_rev
from lakehouse.errors import DeployError
from lakehouse.install.manifest import BuildRef


def _members(data: bytes) -> dict[str, bytes]:
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        return {
            member.name: tar.extractfile(member).read()  # type: ignore[union-attr]
            for member in tar.getmembers()
            if member.isfile()
        }


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return make_repo(tmp_path / "repo")


def test_archive_uses_the_pathspec_form_and_gives_lf_bytes(repo: Path) -> None:
    archived = archive_v2("HEAD", repo=repo)
    members = _members(archived.data)
    assert set(members) == {"v2/pyproject.toml", "v2/src/lakehouse_stub.py"}  # nothing outside v2/
    assert members["v2/src/lakehouse_stub.py"] == b"print('one')\nprint('two')\n"  # LF, as the repo stores it
    # the subtree form skips the root .gitattributes, so this clone's core.autocrlf=true gives CRLF: the reason
    subtree = _members(git_archive_subtree(repo))
    assert subtree["src/lakehouse_stub.py"] == b"print('one')\r\nprint('two')\r\n"
    assert archived.commit == git(repo, "rev-parse", "HEAD")
    assert archived.tree == git(repo, "rev-parse", "HEAD:v2")
    assert archived.root_tree == git(repo, "rev-parse", "HEAD^{tree}")
    assert archived.blobs == {
        "pyproject.toml": git(repo, "rev-parse", "HEAD:v2/pyproject.toml"),
        "src/lakehouse_stub.py": git(repo, "rev-parse", "HEAD:v2/src/lakehouse_stub.py"),
    }


def git_archive_subtree(repo: Path) -> bytes:
    import subprocess

    done = subprocess.run(  # noqa: S603 - git with an argument list
        ["git", "-C", str(repo), "archive", "--format=tar", "HEAD:v2"],  # noqa: S607 - the test machine's git
        check=True,
        capture_output=True,
    )
    return done.stdout


def test_archive_accepts_a_tree(repo: Path) -> None:
    root_tree = git(repo, "rev-parse", "HEAD^{tree}")
    archived = archive_v2(root_tree, repo=repo)
    assert archived.commit is None and archived.root_tree == root_tree
    assert archived.tree == git(repo, "rev-parse", "HEAD:v2")
    assert set(_members(archived.data)) == {"v2/pyproject.toml", "v2/src/lakehouse_stub.py"}


def test_a_revision_that_reads_as_an_option_is_refused(repo: Path) -> None:
    with pytest.raises(DeployError, match="revision"):
        archive_v2("--output=/tmp/x", repo=repo)


def test_rollback_finds_a_tree_recorded_build_by_its_commit(repo: Path) -> None:
    first = git(repo, "rev-parse", "HEAD")
    first_tree = git(repo, "rev-parse", "HEAD:v2")
    commit_v2(repo, {"src/lakehouse_stub.py": b"print('three')\n"}, "second")
    # a build deployed from a staged tree: no commit, and a root tree that no ref reaches
    recorded = BuildRef(commit=None, tree=first_tree, root_tree="f" * 40, version="0.3.0")
    assert resolve_build_rev(recorded, repo=repo) == first


def test_rollback_falls_back_to_the_recorded_root_tree(repo: Path) -> None:
    (repo / "v2" / "src" / "staged.py").write_bytes(b"print('staged')\n")
    git(repo, "add", "-A")
    staged_root = git(repo, "write-tree")  # the acceptance's staged tree: an object that no ref reaches
    staged_v2 = git(repo, "rev-parse", f"{staged_root}:v2")
    recorded = BuildRef(commit=None, tree=staged_v2, root_tree=staged_root, version="0.3.0")
    assert resolve_build_rev(recorded, repo=repo) == staged_root


def test_rollback_uses_the_recorded_commit_first(repo: Path) -> None:
    head = git(repo, "rev-parse", "HEAD")
    recorded = BuildRef(commit=head, tree=git(repo, "rev-parse", "HEAD:v2"), root_tree=None, version="0.3.0")
    assert resolve_build_rev(recorded, repo=repo) == head


def test_rollback_stops_when_no_ref_or_object_reaches_the_recorded_tree(repo: Path) -> None:
    recorded = BuildRef(commit=None, tree="a" * 40, root_tree="b" * 40, version="0.3.0")
    with pytest.raises(DeployError, match="a" * 40) as stopped:
        resolve_build_rev(recorded, repo=repo)
    assert "no ref" in str(stopped.value)
