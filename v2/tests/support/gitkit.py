"""A small git repository with a `v2/` tree, for the deploy tests (plan Task 12).

The repository has this clone's settings that matter to the deploy: `core.autocrlf=true` and a root `.gitattributes`
of `* text=auto eol=lf` (local-install spec §12.3). Every git call is an argument list.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

__all__ = ["SPACE_TREE", "VERSION", "commit_v2", "git", "make_repo", "make_space_repo"]

#: The `v2` files that the two Space stages draw on (deploy.md "Hugging Face Space", "Job image and scheduled job").
SPACE_TREE: dict[str, bytes] = {
    "deploy/space/README.md": b"---\ntitle: ops\nsdk: docker\n---\nthe ops Space\n",
    "deploy/space/Dockerfile": b"FROM python:3.12-slim\n",
    "deploy/job/README.md": b"---\ntitle: jobs\nsdk: docker\n---\nthe job image\n",
    "deploy/job/Dockerfile": b'FROM python:3.12-slim\nCMD ["lakehouse", "run"]\n',
    "uv.lock": b"version = 1\n",
    "dbt/dbt_project.yml": b"name: lakehouse\n",
    "tests/test_x.py": b"def test_x() -> None: ...\n",
    "scripts/check.py": b"print('check')\n",
    "docs/notes.md": b"not in any stage\n",
}

VERSION = "0.3.0"


def git(repo: Path, *args: str, stdin: bytes | None = None) -> str:
    done = subprocess.run(  # noqa: S603 - git with an argument list
        ["git", "-C", str(repo), *args],  # noqa: S607 - the test machine's git
        check=True,
        capture_output=True,
        input=stdin,
    )
    return done.stdout.decode("utf-8").strip()


def commit_v2(repo: Path, files: dict[str, bytes], message: str) -> str:
    """Write `files` under `v2/` and commit them; the commit id."""
    for relative, data in files.items():
        path = repo / "v2" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "HEAD")


def make_repo(root: Path) -> Path:
    """A repository with one commit: `v2/pyproject.toml`, `v2/src/lakehouse_stub.py` and a file outside `v2/`."""
    root.mkdir(parents=True)
    git(root, "init", "-q", "-b", "main")
    git(root, "config", "core.autocrlf", "true")
    git(root, "config", "user.name", "Deploy Test")
    git(root, "config", "user.email", "deploy-test@example.invalid")
    git(root, "config", "commit.gpgsign", "false")
    (root / ".gitattributes").write_bytes(b"* text=auto eol=lf\n")
    (root / "outside.txt").write_bytes(b"not part of v2\n")
    files = {
        "pyproject.toml": f"[project]\nname = 'lakehouse'\nversion = '{VERSION}'\n".encode(),
        "src/lakehouse_stub.py": b"print('one')\nprint('two')\n",
    }
    commit_v2(root, files, "first")
    return root


def make_space_repo(root: Path) -> Path:
    """`make_repo`, with the files that the two Space stages draw on, in a second commit."""
    make_repo(root)
    commit_v2(root, SPACE_TREE, "the Space files")
    return root
