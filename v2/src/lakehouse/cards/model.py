"""The typed workflow-card model (spec D9; plan Task 8).

A `WorkflowCard` is one node of the calc-layer DAG the AI/ML Workflows page renders (Task 9): a layer-0 source, a
layer-1/2 compute, a gold view, the mart, or the (planned) publish sink. `CardIO` lists a card's input/output tables
and views and deliberately has **no** HuggingFace field — nothing in v2 depends on a published HF artifact (spec D5).
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

__all__ = [
    "NOTE_REQUIRED",
    "REASON_KINDS",
    "CardIO",
    "CardLimits",
    "CardReference",
    "CardSource",
    "CardStatus",
    "CardType",
    "WorkflowCard",
]

#: A card's kind, used by the page to colour the node.
CardType = Literal["source", "compute", "view", "mart", "sink"]
#: The state of the card's unit (calc-layer spec D10):
#: - `active`: it runs in the default calc run and its output is complete;
#: - `incomplete`: it runs, and its output is known to be partial (the `note` says what is missing);
#: - `excluded`: it is built and registered, but it is not in the default calc run (the `note` says why). This is
#:   not a deferred match (`ComputeOutcome.deferred_matches`), which is a match a run did not reach;
#: - `planned`: it is defined but not built (for example the publish sink).
CardStatus = Literal["active", "incomplete", "excluded", "planned"]

#: The statuses whose card must explain itself in `note` (a partial or missing output is never silent; spec D6/D10).
NOTE_REQUIRED: frozenset[CardStatus] = frozenset({"incomplete", "excluded"})


class CardIO(BaseModel):
    """The tables and views a card reads or writes. No HF field by construction (spec D5)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    tables: tuple[str, ...] = ()
    views: tuple[str, ...] = ()


#: The item kinds that have a closed list of reasons on a card (telemetry spec B4). `input` has no reason, and the
#: reason of a `warning` is the class name of the warning.
REASON_KINDS: frozenset[str] = frozenset({"excluded", "rejected"})


class CardReference(BaseModel):
    """A work that a card's method comes from. It is copied from a source of record and never written from memory:
    the v1 card of the same method in this repository (a test compares the text), or the silly-kicks ADR or NOTICE
    (compared by hand, with the file and the line in the implementation record)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    citation: str = Field(min_length=1)
    #: What the card takes from the work (for example `methodology`).
    role: str = Field(min_length=1)
    #: Where the citation was copied from: a path in this repository, `silly-kicks ADR-<number>` or
    #: `silly-kicks NOTICE`.
    source: str = Field(min_length=1)


class CardSource(BaseModel):
    """Where the card's code and its test are, as paths under `v2/`."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    module: str = Field(min_length=1)  # for example "src/lakehouse/compute/pitch_control.py"
    test: str = Field(min_length=1)


class CardLimits(BaseModel):
    """The limits that a card declares for a run of it (telemetry spec B13). A field that is not set, and a reason
    that is not named, has no limit. The run checks the first three at its end and records a breach as a warning;
    the page shows the same breach and the freshness.

    A timing limit is a factor over the card's own baseline, not a number of seconds: the baseline is the median of
    the measure over the card's comparable earlier runs (`runs/limits.py`). So a limit holds on every machine."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    #: Reason -> the largest accepted share of the run's input items that the card rejects for it (0 to 1).
    rejected_share: Mapping[str, float] = Field(default_factory=dict[str, float])
    #: The largest accepted ratio of the median check time of a current (`done`) match to its baseline.
    done_check_factor: float | None = Field(default=None, gt=0)
    #: The largest accepted ratio of the median process time of a written match to its baseline.
    written_process_factor: float | None = Field(default=None, gt=0)
    #: The largest accepted age in hours of the card's last finished run.
    freshness_hours: float | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _shares_are_shares(self) -> CardLimits:
        for reason, share in self.rejected_share.items():
            if not 0 <= share <= 1:
                raise ValueError(f"the rejected share limit for {reason!r} is {share}: a share is 0 to 1")
        return self


class WorkflowCard(BaseModel):
    """One node of the calc-layer DAG: `depends_on` holds the ids of the cards it consumes (the DAG edges)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    id: str
    name: str
    type: CardType
    status: CardStatus = "active"
    #: Why the card is not plainly `active` and what is missing; shown on the AI/ML Workflows page.
    note: str = ""
    depends_on: tuple[str, ...] = ()
    inputs: CardIO = CardIO()
    outputs: CardIO = CardIO()
    #: What the card is and does, in a few sentences, for a reader who does not know the method.
    description: str = ""
    #: The works that the method comes from. A compute card with none says why in `no_reference_note`.
    references: tuple[CardReference, ...] = ()
    no_reference_note: str = ""
    #: Item kind (`excluded`, `rejected`) -> the closed list of its reasons on this card (telemetry spec B4).
    reasons: Mapping[str, tuple[str, ...]] = Field(default_factory=dict[str, tuple[str, ...]])
    #: The limits of a run of the card; with none set, the card has no limit check.
    monitoring: CardLimits = CardLimits()
    #: The measurement that the limits come from, with its date; a limit is never a guess (spec C6).
    measured: str = ""
    #: When the card does its work again for a match, and when it leaves the stored result as it is.
    idempotency: str = ""
    source: CardSource | None = None

    @model_validator(mode="after")
    def _explain_a_partial_or_missing_output(self) -> WorkflowCard:
        if self.status in NOTE_REQUIRED and not self.note.strip():
            raise ValueError(f"card {self.id!r} has status {self.status!r} and needs a note that says why")
        return self

    @model_validator(mode="after")
    def _reasons_are_of_a_kind_that_has_reasons(self) -> WorkflowCard:
        unknown = set(self.reasons) - REASON_KINDS
        if unknown:
            raise ValueError(f"card {self.id!r} lists reasons for {sorted(unknown)}: only {sorted(REASON_KINDS)} have")
        return self
