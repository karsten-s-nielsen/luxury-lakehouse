"""The deploy's copy of the `v2` tree, made on the workstation (local-install spec §12.3 step 1; plan amendment PA-2).

`git archive <rev> -- v2`, the pathspec form: the repo root's `.gitattributes` (`* text=auto eol=lf`) applies, so the
files arrive with LF. The subtree form `<rev>:v2` skips that file and, with this clone's `core.autocrlf=true`, sends
CRLF. `<rev>` is any tree-ish: a commit, or the staged root tree of the acceptance (`git write-tree`). The blob hash of
each file comes with the copy, so the install checks every file against the repository.

`resolve_build_rev` turns a recorded build back into a revision, for a rollback: the recorded commit; else a commit on
any local ref whose `v2` tree is the recorded one; else the recorded root tree while its object exists. Every git call
is an argument list, and a revision that git would read as an option is refused.
"""

from __future__ import annotations

import re
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from lakehouse.errors import DeployError
from lakehouse.install.manifest import BuildRef

__all__ = ["ArchivedTree", "archive_v2", "commit_file", "repo_root", "resolve_build_rev", "v2_tree"]

V2: Final = "v2"
# a revision: no leading dash (git would read an option) and no white space
_REVISION: Final = re.compile(r"^[^-\s]\S*$")
_FILE_MODES: Final = frozenset({"100644", "100755"})
_BATCH: Final = 500


@dataclass(frozen=True)
class ArchivedTree:
    data: bytes  # a tar archive whose paths start with `v2/`
    tree: str  # the hash of the `v2` tree: the release's name
    commit: str | None  # None when the revision is a tree
    root_tree: str
    blobs: Mapping[str, str]  # each file's path in the `v2` tree -> its blob hash


def _git(repo: Path, *args: str, stdin: bytes | None = None, git: str = "git") -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(  # noqa: S603 - git with an argument list
        [git, "-C", str(repo), *args], input=stdin, capture_output=True, check=False
    )


def _object(repo: Path, name: str, *, git: str = "git") -> str | None:
    """The object that `name` names (a `rev^{type}` or a `rev:path`), or None."""
    done = _git(repo, "rev-parse", "--verify", "--quiet", name, git=git)
    return done.stdout.decode().strip() if done.returncode == 0 else None


def _checked(revision: str) -> str:
    if not _REVISION.match(revision):
        raise DeployError(f"{revision!r} is not a revision: name a commit or a tree")
    return revision


def _blobs(repo: Path, tree: str, *, git: str) -> dict[str, str]:
    done = _git(repo, "ls-tree", "-r", "-z", tree, git=git)
    if done.returncode != 0:
        raise DeployError(f"git ls-tree {tree} failed: {done.stderr.decode(errors='replace').strip()}")
    blobs: dict[str, str] = {}
    for entry in done.stdout.decode("utf-8").split("\0"):
        if not entry:
            continue
        meta, path = entry.split("\t", 1)
        mode, kind, digest = meta.split()
        if kind != "blob" or mode not in _FILE_MODES:
            raise DeployError(f"v2/{path} is a {kind} of mode {mode}: a release holds regular files only")
        blobs[path] = digest
    return blobs


def archive_v2(rev: str, *, repo: Path, git: str = "git") -> ArchivedTree:
    """The `v2` tree of `rev` as a tar archive, with its hashes."""
    revision = _checked(rev)
    root_tree = _object(repo, f"{revision}^{{tree}}", git=git)
    if root_tree is None:
        raise DeployError(f"no commit or tree {revision} in {repo}")
    tree = _object(repo, f"{revision}:{V2}", git=git)
    if tree is None:
        raise DeployError(f"{revision} has no {V2} folder")
    done = _git(repo, "archive", "--format=tar", revision, "--", V2, git=git)
    if done.returncode != 0:
        raise DeployError(f"git archive {revision} -- {V2} failed: {done.stderr.decode(errors='replace').strip()}")
    commit = _object(repo, f"{revision}^{{commit}}", git=git)
    return ArchivedTree(
        data=done.stdout, tree=tree, commit=commit, root_tree=root_tree, blobs=_blobs(repo, tree, git=git)
    )


def _commit_with_tree(repo: Path, tree: str, *, git: str) -> str | None:
    """A commit on any local ref whose `v2` tree is `tree`. A tree first appears in a commit that changed `v2`, so the
    commits that touched `v2` are enough."""
    done = _git(repo, "log", "--all", "--format=%H", "--", V2, git=git)
    commits: Sequence[str] = done.stdout.decode().split() if done.returncode == 0 else []
    for start in range(0, len(commits), _BATCH):
        chunk = commits[start : start + _BATCH]
        request = "".join(f"{commit}:{V2}\n" for commit in chunk).encode()
        answer = _git(repo, "cat-file", "--batch-check=%(objectname)", stdin=request, git=git)
        for commit, line in zip(chunk, answer.stdout.decode().splitlines(), strict=False):
            if line.strip() == tree:
                return commit
    return None


def resolve_build_rev(ref: BuildRef, *, repo: Path, git: str = "git") -> str:
    """The revision of a recorded build (PA-2), or a `DeployError` that names the tree that nothing reaches."""
    if ref.commit is not None and _object(repo, f"{_checked(ref.commit)}^{{commit}}", git=git) is not None:
        return ref.commit
    found = _commit_with_tree(repo, _checked(ref.tree), git=git)
    if found is not None:
        return found
    if ref.root_tree is not None and _object(repo, f"{_checked(ref.root_tree)}^{{tree}}", git=git) is not None:
        return ref.root_tree
    raise DeployError(
        f"no ref reaches the v2 tree {ref.tree} of the recorded build (commit {ref.commit or 'none'}, root tree "
        f"{ref.root_tree or 'none'}): fetch the commit that holds it, or deploy a commit with --commit"
    )


def commit_file(rev: str, path: str, *, repo: Path, git: str = "git") -> tuple[str, bytes]:
    """The commit that `rev` names and the bytes of `path` (from the repository root) in it, as git stores them: the
    root setup of macOS checks the host's copy against them (local-install spec §7, owner decision O19)."""
    revision = _checked(rev)
    commit = _object(repo, f"{revision}^{{commit}}", git=git)
    if commit is None:
        raise DeployError(f"no commit {revision} in {repo}: fetch it, or name another commit with --commit")
    done = _git(repo, "cat-file", "blob", f"{commit}:{path}", git=git)
    if done.returncode != 0:
        raise DeployError(f"commit {commit} has no {path}: name a commit that has it with --commit")
    return commit, done.stdout


def v2_tree(rev: str, *, repo: Path, git: str = "git") -> str:
    """The hash of the `v2` tree of `rev` (`doctor --hf` compares the Spaces' builds with `main`)."""
    tree = _object(repo, f"{_checked(rev)}:{V2}", git=git)
    if tree is None:
        raise DeployError(f"{rev} has no {V2} folder in {repo}")
    return tree


def repo_root(start: Path, *, git: str = "git") -> Path:
    """The top folder of the git repository that holds `start`: the deploy archives from there."""
    done = _git(start, "rev-parse", "--show-toplevel", git=git)
    if done.returncode != 0:
        raise DeployError(f"{start} is not in a git repository: run lakehouse deploy from a clone of the repo")
    return Path(done.stdout.decode().strip())
