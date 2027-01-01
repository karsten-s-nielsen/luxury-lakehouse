"""The paths of the staging store (delegation spec D13).

Each function gives a path with `/` between its parts and no leading `/`. A path that ends with `/` is the prefix of
a folder. `in/` is the half that a job mounts read-only, and `out/` the half that it writes (spec D11).

Each part of a path is one name. The cleaning of a fan-out deletes by prefix, so a part with a separator, a dot name
or no text would name another folder. Every function refuses such a part with a `ValueError`.
"""

from __future__ import annotations

import re
from typing import Final, NamedTuple

__all__ = [
    "BLOCK_ROOT",
    "BUNDLE_ROOT",
    "CODE_ROOT",
    "FANOUT_ROOT",
    "FOLDERS",
    "JOB_FILE",
    "OWNER_MARK",
    "RESULT_ROOT",
    "RESULT_ROOTS",
    "ResultPath",
    "block_path",
    "block_prefix",
    "bundle_prefix",
    "card_prefix",
    "code_path",
    "fanout_prefix",
    "proof_prefix",
    "result_path",
    "result_prefix",
    "result_under",
    "results_prefix",
    "step_slug",
    "unit_prefix",
]

#: The owner mark of the bucket, at its root: the id of the lake that uses it (`identity.check_owner`).
OWNER_MARK: Final = "owner.json"

#: The folder of the code archives (`code_path`), of the stored parts (`bundle_prefix`), and of the run parts
#: (`fanout_prefix`).
CODE_ROOT: Final = "in/code/"
BUNDLE_ROOT: Final = "in/bundles/"
FANOUT_ROOT: Final = "in/fanouts/"

#: The folder of the results of the fan-outs. The job of a proof writes under `proof_prefix` (`result_under`).
RESULT_ROOT: Final = "out/results/"

#: The folder of the block objects (`block_path`).
BLOCK_ROOT: Final = "out/blocked/"

_NAME: Final = r"[A-Za-z0-9_-]{1,200}"
#: The pattern of one folder or more below `in/` or `out/`, and of the path of a job file below `in/`.
FOLDERS: Final = rf"(?:{_NAME}/)+"
JOB_FILE: Final = rf"(?:{_NAME}/)*{_NAME}\.json"
#: The pattern of a result root: `RESULT_ROOT`, or the folder of a proof.
RESULT_ROOTS: Final = f"out/{FOLDERS}"

_PART: Final = re.compile(_NAME)
#: What a job label takes (spec R26): these characters, and 100 at most.
_LABEL: Final = re.compile(r"[a-zA-Z0-9_-]{1,100}")


def _part(value: str | int, name: str) -> str:
    text = str(value)
    if not _PART.fullmatch(text):
        raise ValueError(f"invalid path part for {name}: {text!r} (letters, digits, '_' and '-', 200 at most)")
    return text


def step_slug(step: str) -> str:
    """The name of a step as a part of a path and as a job label: `+` becomes `-`."""
    slug = step.replace("+", "-")
    if not _LABEL.fullmatch(slug):
        raise ValueError(f"invalid step name {step!r}: letters, digits, '_', '-' and '+', 100 at most")
    return slug


def code_path(code_id: str) -> str:
    """The code archive of a code id."""
    return f"{CODE_ROOT}{_part(code_id, 'the code id')}"


def bundle_prefix(match_key: int, address: str) -> str:
    """The stored part of a match with that address."""
    return f"{BUNDLE_ROOT}{_part(match_key, 'the match key')}/{_part(address, 'the address')}/"


def fanout_prefix(run_id: str, step: str) -> str:
    """The run part of one fan-out: its job files."""
    return f"{FANOUT_ROOT}{_part(run_id, 'the run id')}/{step_slug(step)}/"


def results_prefix(code_id: str) -> str:
    """The folder of each result under a code id."""
    return f"{RESULT_ROOT}{_part(code_id, 'the code id')}/"


def card_prefix(code_id: str, card: str) -> str:
    """The folder of each result of one card under a code id."""
    return f"{results_prefix(code_id)}{_part(card, 'the card')}/"


def unit_prefix(code_id: str, card: str, match_key: int, key: str, unit: str) -> str:
    """The folder of the attempts of one unit, for one card under the key of that card."""
    parts = (_part(match_key, "the match key"), _part(key, "the key"), _part(unit, "the unit"))
    return card_prefix(code_id, card) + "/".join(parts) + "/"


def result_prefix(code_id: str, card: str, match_key: int, key: str, unit: str, attempt: int) -> str:
    """The folder of one attempt of one unit, for one card under the key of that card."""
    if attempt < 1:
        raise ValueError(f"invalid attempt {attempt}: the first attempt of a unit is 1")
    return f"{unit_prefix(code_id, card, match_key, key, unit)}{_part(attempt, 'the attempt')}/"


class ResultPath(NamedTuple):
    """The parts of the path of one object of a result, as the path gives them: `result_prefix` and a name."""

    code_id: str
    card: str
    match_key: str
    key: str
    unit: str
    attempt: str
    name: str


def result_path(path: str) -> ResultPath | None:
    """The parts of a path under `RESULT_ROOT`, or None for another path and for one that does not have each part."""
    if not path.startswith(RESULT_ROOT):
        return None
    parts = path[len(RESULT_ROOT) :].split("/", len(ResultPath._fields) - 1)
    return ResultPath(*parts) if len(parts) == len(ResultPath._fields) else None


def result_under(root: str, path: str) -> str:
    """The path of a result under another result root, with the same names below it. `root` is `RESULT_ROOT` or the
    folder of a proof (`proof_prefix`), and `path` is a path under `result_prefix`."""
    if not re.fullmatch(RESULT_ROOTS, root):
        raise ValueError(f"{root!r} is not a result root")
    if not path.startswith(RESULT_ROOT):
        raise ValueError(f"{path!r} is not the path of a result")
    return root + path[len(RESULT_ROOT) :]


def block_prefix(code_id: str) -> str:
    """The folder of the block objects under a code id."""
    return f"{BLOCK_ROOT}{_part(code_id, 'the code id')}/"


def block_path(code_id: str, step: str) -> str:
    """The block object of a step under a code id."""
    return f"{block_prefix(code_id)}{step_slug(step)}"


def proof_prefix(proof_id: str) -> str:
    """The folder of one `lakehouse delegate prove`. The cleaning never touches it."""
    return f"out/proofs/{_part(proof_id, 'the proof id')}/"
