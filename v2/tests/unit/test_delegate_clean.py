"""The cleaning of the staging store and the block of a step (delegation spec D13, T13, T44; plan Task 9).

Each opening of a fan-out lists the bucket once and deletes what no run can use any more. The rules read no port:
they get the listing and the plan of the step.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any, cast

import pytest
from delegatekit import FolderStore

from lakehouse.compute.base import GroupMember
from lakehouse.delegate.clean import block, blocked, to_delete
from lakehouse.delegate.layout import (
    OWNER_MARK,
    block_path,
    bundle_prefix,
    code_path,
    fanout_prefix,
    proof_prefix,
    result_prefix,
)
from lakehouse.delegate.plan import MatchPlan
from lakehouse.delegate.ports import StoredObject
from lakehouse.delegate.results import MANIFEST_NAME, ROWS_NAME
from lakehouse.delegate.steps import StepEntry

CODE = "c" * 64
OTHER_CODE = "d" * 64
RUN = "20261230T080000Z-run2"
EARLIER_RUN = "20261229T080000Z-run1"
STEP = "pitch_control+shape_graphs"
OTHER_STEP = "line_breaking"
PITCH, SHAPE = "pitch_control", "shape_graphs"


def _entry(step: str = STEP, cards: Sequence[str] = (PITCH, SHAPE)) -> StepEntry:
    return StepEntry(
        step=step,
        cards=tuple(GroupMember(card, f"{card}_table", cast("Any", None)) for card in cards),
        discovery_sql="",
        reads=(),
        kept_reads=(),
        registered=cast("Any", None),
        card_keys=dict,
    )


def _plan(match_key: int, *stale: str) -> MatchPlan:
    """The plan of a match whose present key of a card is `<card>-<match key>`."""
    return MatchPlan(
        row=(match_key,),
        match_key=match_key,
        provider="idsse",
        record_keys=(match_key,),
        hashes={},
        keys={PITCH: f"{PITCH}-{match_key}", SHAPE: f"{SHAPE}-{match_key}"},
        stale=stale,
        check_seconds=0.0,
    )


def _result(code_id: str, card: str, match_key: int, key: str, unit: str = "p1", attempt: int = 1) -> str:
    return result_prefix(code_id, card, match_key, key, unit, attempt) + MANIFEST_NAME


def _listing(paths: Sequence[str]) -> list[StoredObject]:
    return [StoredObject(path, 1) for path in paths]


#: Match 1 has two stale cards. Match 2 has one stale card, and the lake holds the key of the other. Match 3 has no
#: plan. Match 4 is in no plan: the lake no longer has it.
PLANS = (_plan(1, PITCH, SHAPE), _plan(2, PITCH))
NO_PLAN = (3,)
ADDRESSES = {1: "address-1", 2: "address-2"}

KEPT = [
    OWNER_MARK,
    code_path(CODE),
    # a stored part with the present address of its match
    bundle_prefix(1, "address-1") + "manifest.json",
    bundle_prefix(1, "address-1") + "tables/frames/p1.parquet",
    bundle_prefix(2, "address-2") + "manifest.json",
    # the run parts of this run, of both steps
    fanout_prefix(RUN, STEP) + "manifest.json",
    fanout_prefix(RUN, STEP) + "jobs/1.json",
    fanout_prefix(RUN, OTHER_STEP) + "manifest.json",
    # a block is not a result: `lakehouse delegate purge` ends it
    block_path(OTHER_CODE, STEP),
    block_path(CODE, OTHER_STEP),
    # a proof, whatever its code id is
    proof_prefix("proof-1") + f"{OTHER_CODE}/{PITCH}/1/{PITCH}-1/p1/1/{MANIFEST_NAME}",
    proof_prefix("proof-1") + f"{CODE}/{PITCH}/1/old/p1/1/{MANIFEST_NAME}",
    # a result of a stale card under its present key
    _result(CODE, PITCH, 1, f"{PITCH}-1"),
    result_prefix(CODE, PITCH, 1, f"{PITCH}-1", "p1", 1) + ROWS_NAME,
    _result(CODE, PITCH, 1, f"{PITCH}-1", "p2", 3),
    _result(CODE, SHAPE, 1, f"{SHAPE}-1", "match"),
    _result(CODE, PITCH, 2, f"{PITCH}-2"),
    # a result of a card of another step: the opening of that step judges it
    _result(CODE, OTHER_STEP, 1, "a-key"),
    _result(CODE, OTHER_STEP, 4, "a-key"),
    # a path of a form that the layout does not have
    "in/other/file",
    "out/other/file",
    f"out/results/{CODE}/{PITCH}/not-a-number/key/p1/1/{MANIFEST_NAME}",
    f"out/results/{CODE}/{PITCH}/1",
    "in/bundles/not-a-number/address/manifest.json",
    "in/bundles/1",
]
DELETED = [
    # a code archive and a result of another code id, of a card of any step
    code_path(OTHER_CODE),
    _result(OTHER_CODE, PITCH, 1, f"{PITCH}-1"),
    result_prefix(OTHER_CODE, PITCH, 1, f"{PITCH}-1", "p1", 1) + ROWS_NAME,
    _result(OTHER_CODE, OTHER_STEP, 1, "a-key"),
    f"out/results/{OTHER_CODE}/a-file",
    # a result whose key is not the present key of its card and match
    _result(CODE, PITCH, 1, "an-older-key"),
    _result(CODE, SHAPE, 1, f"{PITCH}-1"),
    # a result whose key the lake holds: the card is current
    _result(CODE, SHAPE, 2, f"{SHAPE}-2"),
    result_prefix(CODE, SHAPE, 2, f"{SHAPE}-2", "p1", 1) + ROWS_NAME,
    # a result of a match that the step no longer has
    _result(CODE, PITCH, 4, f"{PITCH}-4"),
    # a run part of an earlier run, of each step
    fanout_prefix(EARLIER_RUN, STEP) + "manifest.json",
    fanout_prefix(EARLIER_RUN, STEP) + "jobs/1.json",
    fanout_prefix(EARLIER_RUN, OTHER_STEP) + "manifest.json",
    # a stored part of another address than the present address of its match
    bundle_prefix(1, "an-older-address") + "manifest.json",
    bundle_prefix(2, "address-1") + "tables/frames/p1.parquet",
    # a stored part of a match that left the lake
    bundle_prefix(4, "address-4") + "manifest.json",
]


def _mixed() -> list[str]:
    """The kept and the deleted paths in one order, each second path a deleted one while both lists last."""
    mixed: list[str] = []
    for index in range(max(len(KEPT), len(DELETED))):
        mixed.extend(paths[index] for paths in (KEPT, DELETED) if index < len(paths))
    return mixed


def _clean(paths: Sequence[str], **changes: Any) -> list[str]:
    options: dict[str, Any] = {
        "code_id": CODE,
        "entry": _entry(),
        "plans": PLANS,
        "no_plan": NO_PLAN,
        "lake_matches": ADDRESSES,
        "run_id": RUN,
        **changes,
    }
    return to_delete(_listing(paths), **options)


def test_clean_rules() -> None:
    """T13: one case for each rule of spec D13. A path that no rule names stays, and so does each proof."""
    assert len(set(KEPT) | set(DELETED)) == len(KEPT) + len(DELETED)
    assert _clean(KEPT) == []
    assert _clean(DELETED) == DELETED  # in the order of the listing
    mixed = _mixed()
    assert _clean(mixed) == [path for path in mixed if path in DELETED]
    assert _clean([]) == []
    # each proof stays, also one whose name looks like a result of another code id
    assert not [path for path in _clean(mixed) if path.startswith("out/proofs/")]


def test_clean_leaves_the_stored_parts_to_the_frame_group() -> None:
    """The opening of a step that does not plan each tracking match gets no address, and it leaves each stored
    part. Each other rule holds for it."""
    entry = _entry(OTHER_STEP, (OTHER_STEP,))
    plans = (
        MatchPlan(
            row=(1,),
            match_key=1,
            provider="idsse",
            record_keys=(1,),
            hashes={},
            keys={OTHER_STEP: "a-key"},
            stale=(OTHER_STEP,),
            check_seconds=0.0,
        ),
    )
    found = _clean(_mixed(), entry=entry, plans=plans, no_plan=(), lake_matches=None)
    assert not [path for path in found if path.startswith("in/bundles/")]
    # a result of the frame group under the present code id stays: its own opening judges it
    assert not [path for path in found if path.startswith(f"out/results/{CODE}/{PITCH}/")]
    assert not [path for path in found if path.startswith(f"out/results/{CODE}/{SHAPE}/")]
    assert _result(CODE, OTHER_STEP, 4, "a-key") in found  # the step has no match 4
    assert _result(CODE, OTHER_STEP, 1, "a-key") not in found
    assert code_path(OTHER_CODE) in found and fanout_prefix(EARLIER_RUN, STEP) + "manifest.json" in found


def test_clean_keeps_a_match_without_a_plan() -> None:
    """T44: the stored part and the results of a match in `no_plan` are not in the list, because their present
    address and keys are not known. The same paths of a match that left the lake are in it."""
    paths = [
        bundle_prefix(3, "an-address") + "manifest.json",
        bundle_prefix(3, "another-address") + "tables/frames/p1.parquet",
        _result(CODE, PITCH, 3, "a-key"),
        _result(CODE, SHAPE, 3, "another-key", "match", 2),
        result_prefix(CODE, SHAPE, 3, "another-key", "match", 2) + ROWS_NAME,
    ]
    assert _clean(paths) == []
    assert _clean(paths, no_plan=()) == paths  # the control: the lake has no match 3
    # a result of another code id goes for such a match too
    other = _result(OTHER_CODE, PITCH, 3, "a-key")
    assert _clean([*paths, other]) == [other]


def test_blocked() -> None:
    listing = _listing([block_path(CODE, STEP), _result(CODE, PITCH, 1, f"{PITCH}-1")])
    assert blocked(listing, CODE, STEP)
    assert not blocked(listing, OTHER_CODE, STEP)
    assert not blocked(listing, CODE, OTHER_STEP)
    assert not blocked([], CODE, STEP)
    # a longer path that starts with the path of the block is no block
    assert not blocked(_listing([block_path(CODE, STEP) + "-more", block_path(CODE, STEP) + "/x"]), CODE, STEP)


def test_block_writes_the_block_first(tmp_path: Path) -> None:
    """Spec D13: the block object of the step and the code id is written before the results of the step under that
    code id are deleted. The results of another step and of another code id stay."""
    store = FolderStore(tmp_path)
    deleted = [
        _result(CODE, PITCH, 1, f"{PITCH}-1"),
        result_prefix(CODE, PITCH, 1, f"{PITCH}-1", "p1", 1) + ROWS_NAME,
        _result(CODE, PITCH, 4, "an-older-key", "match", 7),
        _result(CODE, SHAPE, 2, f"{SHAPE}-2"),
    ]
    kept = [
        _result(CODE, OTHER_STEP, 1, "a-key"),
        _result(OTHER_CODE, PITCH, 1, f"{PITCH}-1"),
        f"out/results/{CODE}/{PITCH}-more/1/key/p1/1/{MANIFEST_NAME}",  # a card whose name starts with the name
        proof_prefix("proof-1") + f"{CODE}/{PITCH}/1/key/p1/1/{MANIFEST_NAME}",
        bundle_prefix(1, "address-1") + "manifest.json",
        code_path(CODE),
    ]
    for path in (*deleted, *kept):
        store.put(path, b"x")
    store.calls.clear()
    assert not blocked(store.list("out/"), CODE, STEP)
    store.calls.clear()
    block(store, CODE, STEP, (PITCH, SHAPE))
    assert store.calls[0] == ("put", block_path(CODE, STEP))
    assert sorted(path for name, path in store.calls if name == "delete") == sorted(deleted)
    assert [name for name, _path in store.calls].count("put") == 1
    assert [item.path for item in store.list("")] == sorted([*kept, block_path(CODE, STEP)])
    assert blocked(store.list("out/"), CODE, STEP)
    assert json.loads(store.read(block_path(CODE, STEP))) == {"code_id": CODE, "step": STEP, "cards": [PITCH, SHAPE]}
    block(store, CODE, STEP, (PITCH, SHAPE))  # a second block of the same step deletes nothing and raises nothing


def test_block_that_is_not_written_deletes_nothing(tmp_path: Path) -> None:
    """A block whose write fails leaves each result: a step that is not blocked keeps its results."""

    class _NoPut(FolderStore):
        refuse = False

        def put(self, path: str, data: bytes) -> None:
            if self.refuse:
                raise OSError("the store takes no write")
            super().put(path, data)

    store = _NoPut(tmp_path)
    result = _result(CODE, PITCH, 1, f"{PITCH}-1")
    store.put(result, b"x")
    store.refuse = True
    store.calls.clear()
    with pytest.raises(OSError, match="takes no write"):
        block(store, CODE, STEP, (PITCH,))
    assert store.calls == []
    assert [item.path for item in store.list("")] == [result]
