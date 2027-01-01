"""The step entries of the compute delegation (delegation spec D4; plan Task 5).

An entry holds what the coordinator needs of one registered step: its cards, its discovery query, its reads and the
function that gives the key of each card. The coordinator computes a key with the functions of the step itself. So a
result of a job is current exactly when a local compute of the same input would be skipped.

This is the ONE module of the delegation that uses private names of `compute/tracking_steps.py`. That module is in
the code digest of the three cards, so a public name that is added there for the delegation would make every stored
row stale. Test T5 (`tests/unit/test_delegate_plan.py`) pins each private name that this module uses and the
signature of each function: a change of one of them in the step module fails that test before it breaks a fan-out.
Each use has its own `reportPrivateUsage` mark, so a private name of another module stays an error here.

The step module loads pandas and the silly-kicks tracking parsers. Import this module only where a run computes.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field

import duckdb

from lakehouse.compute import input_key as ik
from lakehouse.compute import tracking_steps as ts
from lakehouse.compute.base import ComputeStep, ComputeStepGroup, GroupMember
from lakehouse.compute.line_breaking import LINE_BREAKING_SCHEMA
from lakehouse.compute.reads import InputRead

__all__ = ["StepEntry", "current", "entry_for", "read_hashes"]


@dataclass(frozen=True)
class StepEntry:
    """One registered step for the coordinator."""

    step: str  # the name of the step on its spans: "pitch_control+shape_graphs" or "line_breaking"
    cards: tuple[GroupMember, ...]
    discovery_sql: str
    reads: tuple[InputRead, ...]  # every read that a key of the step uses
    kept_reads: tuple[InputRead, ...]  # those of `reads` whose hashes a fan-out keeps until its close (spec D16)
    registered: ComputeStep | ComputeStepGroup
    #: The key of each card from the read hashes of a match, with the key functions of the step.
    card_keys: Callable[[Mapping[str, str]], dict[str, str]] = field(repr=False, compare=False)

    def keys(self, hashes: Mapping[str, str]) -> dict[str, str]:
        """Card -> input key. `hashes` holds the hash of each read of `reads` (a missing one is a `KeyError`)."""
        return self.card_keys(hashes)


def entry_for(step: ComputeStep | ComputeStepGroup) -> StepEntry | None:
    """The entry of a step that the delegation can serve, or None. The static part of each key (code digest,
    libraries, backend) is computed here, once for the entry, as a step computes it once for a run."""
    if isinstance(step, ts.TrackingFrameMetrics):
        pitch_static = ik.static_part(ts.PITCH_CODE_MODULES)
        shape_static = ik.static_part(ts.SHAPE_CODE_MODULES)

        def frame_keys(hashes: Mapping[str, str]) -> dict[str, str]:
            return ts._frame_metric_keys(hashes, pitch_static, shape_static)  # pyright: ignore[reportPrivateUsage]

        return StepEntry(
            step="+".join(step.names),
            cards=(ts._PITCH, ts._SHAPE),  # pyright: ignore[reportPrivateUsage]
            discovery_sql=ik.TRACKING_DISCOVERY_SQL,
            reads=tuple(ts._PITCH_READS),  # pyright: ignore[reportPrivateUsage]
            kept_reads=(ik.HOME_TEAM_READ,),
            registered=step,
            card_keys=frame_keys,
        )
    if isinstance(step, ts.LineBreaking):
        static = ik.static_part(ts.LINE_BREAKING_CODE_MODULES)
        name = step.name

        def line_keys(hashes: Mapping[str, str]) -> dict[str, str]:
            return {name: ts._key(hashes, ts._LINE_BREAKING_READS, static)}  # pyright: ignore[reportPrivateUsage]

        return StepEntry(
            step=name,
            cards=(GroupMember(name, step.output_table, LINE_BREAKING_SCHEMA),),
            discovery_sql=ik.LINE_BREAKING_DISCOVERY_SQL,
            reads=tuple(ts._LINE_BREAKING_READS),  # pyright: ignore[reportPrivateUsage]
            kept_reads=(ik.ACTIONS_INPUT_READ,),
            registered=step,
            card_keys=line_keys,
        )
    return None


def read_hashes(
    conn: duckdb.DuckDBPyConnection, entry: StepEntry, match_key: int, provider: str, record_keys: tuple[int, ...]
) -> dict[str, str]:
    """The content hash of each read of the entry for one match, by read name (each read is hashed once)."""
    return ts._read_hashes(conn, entry.reads, match_key, provider, record_keys)  # pyright: ignore[reportPrivateUsage]


def current(conn: duckdb.DuckDBPyConnection, table: str, match_key: int, key: str) -> bool:
    """Whether the lake holds rows of `table` for the match that were written from this exact input key: the skip
    lookup of the step."""
    return ts._already_computed(conn, table, match_key, key)  # pyright: ignore[reportPrivateUsage]
