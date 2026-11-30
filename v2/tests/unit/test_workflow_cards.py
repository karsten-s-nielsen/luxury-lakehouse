"""The typed workflow-card model + slice cards (spec D9; plan Task 8).

The cards describe the calc-layer DAG for the AI/ML Workflows page (Task 9). The invariants: every compute step has a
card, the `depends_on` edges form a well-formed DAG that shows the two compute layers (line_breaking -> fct_actions ->
the SPADL steps), nothing declares a HuggingFace input (HF publishing is optional — spec D5), and each compute card's
outputs name the step's actual bronze/mart table.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path

import pytest
from pydantic import ValidationError

from lakehouse.cards import SLICE_CARDS, CardIO, CardLimits, CardReference, CardSource, WorkflowCard, card_limits
from lakehouse.cards import slice as slice_module
from lakehouse.compute.base import ComputeStep, ComputeStepGroup
from lakehouse.compute.frames import FRAME_INPUT_READS
from lakehouse.compute.registry import (
    DEFAULT_COMPUTE_STEPS,
    EXCLUDED_COMPUTE_STEPS,
    REGISTERED_COMPUTE_STEPS,
    STEP_OUTPUTS,
)

V2_ROOT = Path(__file__).resolve().parents[2]
REPO_ROOT = V2_ROOT.parent
#: The two places that a citation can be copied from outside this repository (silly-kicks, read by hand).
_SILLY_KICKS_SOURCES = ("silly-kicks ADR-", "silly-kicks NOTICE")

_SPADL_STEPS = {
    "spadl_actions:statsbomb",
    "spadl_actions:wyscout",
    "spadl_actions:idsse",
    "spadl_actions:skillcorner",
    "spadl_actions:gradientsports",
}


def _by_id() -> dict[str, WorkflowCard]:
    return {card.id: card for card in SLICE_CARDS}


def _names(steps: Iterable[ComputeStep | ComputeStepGroup]) -> set[str]:
    return {name for step in steps for name in (step.names if isinstance(step, ComputeStepGroup) else (step.name,))}


def test_cards_form_a_dag_matching_the_compute_registry() -> None:
    by_id = _by_id()
    for name, _table in STEP_OUTPUTS:  # every compute output (a group expanded) has a card keyed by its name
        assert name in by_id, name
    for card in SLICE_CARDS:  # every edge points at a real card (a well-formed DAG)
        for dep in card.depends_on:
            assert dep in by_id, (card.id, dep)
    # the two compute layers: line_breaking (layer 2) -> fct_actions -> the layer-1 SPADL steps
    assert "fct_actions" in by_id["line_breaking"].depends_on
    assert any(dep.startswith("spadl_actions:") for dep in by_id["fct_actions"].depends_on)


@pytest.mark.parametrize("step", ["pitch_control", "shape_graphs", "line_breaking"])
def test_a_tracking_card_names_every_frame_view_its_step_reads(step: str) -> None:
    # Each tracking step builds its frame from FRAME_INPUT_READS; every one of those views that has a card is an edge.
    by_id = _by_id()
    frame_views = {read.name for read in FRAME_INPUT_READS} & set(by_id)
    assert frame_views == {"fct_tracking_frames", "fct_tracking_ball"}
    assert frame_views <= set(by_id[step].depends_on), step
    assert frame_views <= set(by_id[step].inputs.views), step


def test_no_card_declares_an_hf_input() -> None:
    assert not hasattr(CardIO(), "hf")  # the IO model has no HF field — nothing depends on a published HF artifact
    for card in SLICE_CARDS:  # defence in depth: no card names an hf table/view
        names = [*card.inputs.tables, *card.inputs.views, *card.outputs.tables, *card.outputs.views]
        assert not any("hf" in name.lower() for name in names), card.id


def test_card_outputs_match_bronze_and_mart_names() -> None:
    by_id = _by_id()
    for name, table in STEP_OUTPUTS:  # each compute card outputs the step's bronze table
        assert table in by_id[name].outputs.tables, name
    assert "fct_tracking_metrics" in by_id["fct_tracking_metrics"].outputs.views  # the mart card outputs the mart view


def test_publish_sink_is_planned_not_active() -> None:
    # the HF publish sink is in the DAG but deferred (build in a later cycle; spec D5 / Task 10)
    assert _by_id()["publish"].status == "planned"


def test_the_default_run_holds_every_registered_step() -> None:
    # Telemetry spec A8: silly-kicks 4.145.0 replaced the two slow scorers, so pitch_control and shape_graphs are back
    # in the default run. The exclusion mechanism of calc-layer spec D10 stays; its list is empty.
    assert EXCLUDED_COMPUTE_STEPS == ()
    default = _names(DEFAULT_COMPUTE_STEPS)
    assert default == _SPADL_STEPS | {"pitch_control", "shape_graphs", "line_breaking"}
    assert _names(REGISTERED_COMPUTE_STEPS) == default
    assert {name for name, _table in STEP_OUTPUTS} == default  # cards + outcomes cover every registered step


def test_compute_card_is_excluded_exactly_when_its_step_is_not_in_the_default_run() -> None:
    by_id = _by_id()
    default = _names(DEFAULT_COMPUTE_STEPS)
    for name in _names(REGISTERED_COMPUTE_STEPS):
        assert (by_id[name].status == "excluded") == (name not in default), name


@pytest.mark.parametrize("status", ["excluded", "incomplete"])
@pytest.mark.parametrize("note", ["", "   "])
def test_excluded_or_incomplete_card_needs_a_note(status: str, note: str) -> None:
    with pytest.raises(ValidationError, match="note"):
        WorkflowCard(id="x", name="X", type="compute", status=status, note=note)  # pyright: ignore[reportArgumentType]


def test_every_excluded_or_incomplete_slice_card_says_why() -> None:
    for card in SLICE_CARDS:  # no slice card is marked today (telemetry spec A8); the rule stays for the next one
        if card.status in ("excluded", "incomplete"):
            assert card.note.strip(), card.id


def test_only_the_publish_sink_is_not_active() -> None:
    assert {card.id for card in SLICE_CARDS if card.status != "active"} == {"publish"}


#: The cards that calc-layer spec D10 marked `excluded` or `incomplete` (telemetry spec G2).
_REENTERED = (
    "spadl_actions:gradientsports",
    "spadl_actions:idsse",
    "pitch_control",
    "shape_graphs",
    "fct_actions",
    "line_breaking",
    "fct_tracking_metrics",
)


@pytest.mark.parametrize("card_id", _REENTERED)
def test_a_reentered_card_has_lost_its_note(card_id: str) -> None:
    # A note says why a card is not plainly active. The reasons are gone: the idsse chain, the Gradient Sports
    # action clock and the two scorers changed with silly-kicks 4.145.0 (telemetry spec A4, A6, A7, A8).
    card = _by_id()[card_id]
    assert card.status == "active"
    assert card.note == ""


def test_a_card_below_an_excluded_or_incomplete_card_is_not_active() -> None:
    # A partial or missing upstream output makes every output below it partial (spec D10 item 3, anti-goal D6). The
    # direct-edge check is enough: by induction it holds along every path, so the mart stays marked while any of its
    # inputs is excluded.
    by_id = _by_id()
    for card in SLICE_CARDS:
        marked = [dep for dep in card.depends_on if by_id[dep].status != "active"]
        if marked:
            assert card.status != "active", (card.id, marked)


# --- the limits that a card declares (telemetry spec B13) -------------------------------------------------------------


def test_a_card_declares_no_limit_unless_it_sets_one() -> None:
    card = WorkflowCard(id="x", name="X", type="compute")
    assert card.monitoring == CardLimits()
    assert (card.monitoring.rejected_share, card.monitoring.done_check_factor) == ({}, None)
    assert (card.monitoring.written_process_factor, card.monitoring.freshness_hours) == (None, None)


@pytest.mark.parametrize(
    "wrong",
    [
        {"rejected_share": {"no_ball": 1.5}},  # a share is 0 to 1
        {"rejected_share": {"no_ball": -0.1}},
        {"done_check_factor": 0},  # a factor is above zero
        {"written_process_factor": -2.0},
        {"freshness_hours": 0},
        {"rejected_percent": {"no_ball": 5}},  # an unknown field is refused, not ignored
    ],
)
def test_card_limits_refuse_a_value_that_cannot_be_a_limit(wrong: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        CardLimits(**wrong)  # type: ignore[arg-type]


def test_a_zero_share_and_a_full_share_are_limits() -> None:
    assert CardLimits(rejected_share={"a": 0.0, "b": 1.0}).rejected_share == {"a": 0.0, "b": 1.0}


def test_card_limits_gives_the_cards_that_declare_a_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    limited = CardLimits(rejected_share={"no_ball": 0.01}, written_process_factor=1.5)
    cards = (
        WorkflowCard(id="with", name="With", type="compute", monitoring=limited),
        WorkflowCard(id="without", name="Without", type="compute"),
    )
    monkeypatch.setattr(slice_module, "SLICE_CARDS", cards)
    assert card_limits() == {"with": limited}


def test_a_card_with_limits_is_still_a_value() -> None:
    # The page and the run compare cards: two cards with equal limits are equal, and a limit cannot change.
    limited = CardLimits(rejected_share={"no_ball": 0.01})
    one = WorkflowCard(id="x", name="X", type="compute", monitoring=limited)
    two = WorkflowCard(id="x", name="X", type="compute", monitoring=CardLimits(rejected_share={"no_ball": 0.01}))
    assert one == two
    with pytest.raises(ValidationError):
        one.monitoring.rejected_share = {}  # type: ignore[misc]  # frozen


# --- what a card says about itself (telemetry spec C5, B4) ------------------------------------------------------------


def _compute_cards() -> list[WorkflowCard]:
    return [card for card in SLICE_CARDS if card.type == "compute"]


def test_every_compute_card_explains_itself() -> None:
    for card in _compute_cards():
        assert card.description.strip(), card.id
        assert card.idempotency.strip(), card.id
        assert card.source is not None, card.id
        assert (V2_ROOT / card.source.module).is_file() and (V2_ROOT / card.source.test).is_file(), card.id


def test_every_card_has_a_description() -> None:
    # A source, a view, the mart and the sink say what they are too: the page shows no card without a text.
    for card in SLICE_CARDS:
        assert len(card.description.split()) >= 6, card.id
        assert card.description.strip().endswith("."), card.id


def test_a_card_has_references_or_says_that_it_has_none() -> None:
    for card in _compute_cards():
        assert bool(card.references) != bool(card.no_reference_note.strip()), card.id


def test_a_reference_names_its_work_its_role_and_where_it_was_copied_from() -> None:
    for card in SLICE_CARDS:
        for reference in card.references:
            assert reference.citation.strip() and reference.role.strip() and reference.source.strip(), card.id
            from_silly_kicks = reference.source.startswith(_SILLY_KICKS_SOURCES)
            assert from_silly_kicks or (reference.source.endswith(".yaml") and ".." not in reference.source), card.id


def test_a_reference_from_this_repository_is_in_its_source_file() -> None:
    if not (REPO_ROOT / "workflow-cards").is_dir():
        pytest.skip("this copy holds v2 only: the v1 workflow cards, which the citations are copied from, are absent")
    checked = 0
    for card in SLICE_CARDS:
        for reference in card.references:
            if not reference.source.startswith(_SILLY_KICKS_SOURCES):
                assert reference.citation in (REPO_ROOT / reference.source).read_text(encoding="utf-8"), card.id
                checked += 1
    assert checked >= 7  # the five SPADL cards, pitch control and the team shape each copy one from a v1 card


def test_the_reasons_of_a_card_are_the_closed_lists_of_the_spec() -> None:
    reasons = {card.id: card.reasons for card in SLICE_CARDS}
    assert reasons["spadl_actions:idsse"] == {
        "excluded": ("excluded_event", "pre_kickoff"),
        "rejected": ("unrecognized_event", "unparseable_time", "incomparable_time"),
    }
    assert reasons["spadl_actions:statsbomb"] == {
        "excluded": ("excluded_event",),
        "rejected": ("unrecognized_event",),
    }
    assert reasons["line_breaking"] == {"excluded": ("outside_frame_coverage",), "rejected": ("unlinked_action",)}
    assert reasons["shape_graphs"] == {"rejected": ("too_few_players", "degenerate", "direction_unresolved")}
    assert reasons["pitch_control"] == {}


def test_every_spadl_card_but_idsse_has_the_two_reasons_of_a_converter() -> None:
    reasons = {card.id: card.reasons for card in SLICE_CARDS}
    for card_id in _SPADL_STEPS - {"spadl_actions:idsse"}:
        assert reasons[card_id] == {"excluded": ("excluded_event",), "rejected": ("unrecognized_event",)}, card_id


def test_only_a_compute_card_has_reasons_and_only_for_the_two_kinds_with_reasons() -> None:
    for card in SLICE_CARDS:
        assert set(card.reasons) <= {"excluded", "rejected"}, card.id  # `input` has no reason; `warning` has a class
        if card.type != "compute":
            assert card.reasons == {}, card.id


def test_the_reasons_of_the_team_shape_card_are_the_reasons_that_its_step_counts() -> None:
    from lakehouse.compute.shape_graphs import REJECTED_SOURCES

    [card] = [card for card in SLICE_CARDS if card.id == "shape_graphs"]
    assert card.reasons["rejected"] == REJECTED_SOURCES


def test_a_limit_on_a_rejected_share_names_a_reason_of_its_card() -> None:
    # A limit for a reason that the card never counts would never breach.
    for card in SLICE_CARDS:
        assert set(card.monitoring.rejected_share) <= set(card.reasons.get("rejected", ())), card.id


def test_a_card_with_limits_says_what_they_were_measured_from() -> None:
    for card in SLICE_CARDS:
        if card.monitoring != CardLimits():
            assert card.measured.strip(), card.id


def test_every_limit_names_its_measurement() -> None:
    for card in _compute_cards():
        limits = card.monitoring
        has_limit = bool(limits.rejected_share) or any(
            value is not None
            for value in (limits.done_check_factor, limits.written_process_factor, limits.freshness_hours)
        )
        assert has_limit, card.id
        assert re.search(r"20\d\d-\d\d-\d\d", card.measured), card.id


def test_every_rejected_reason_of_a_compute_card_has_a_limit() -> None:
    # A reason with no limit is a rejected item that nothing watches. A card with no rejected reason has no share.
    for card in _compute_cards():
        assert set(card.monitoring.rejected_share) == set(card.reasons.get("rejected", ())), card.id


def test_every_compute_card_has_its_two_timing_factors_and_a_freshness_limit() -> None:
    for card in _compute_cards():
        limits = card.monitoring
        assert limits.done_check_factor is not None and limits.done_check_factor > 1, card.id
        assert limits.written_process_factor is not None and limits.written_process_factor > 1, card.id
        assert limits.freshness_hours is not None and limits.freshness_hours > 24, card.id  # above one run a day


def test_a_card_of_several_providers_has_wider_timing_factors_than_a_card_of_one() -> None:
    # A SPADL card has one provider, so a run of it is like its earlier runs. A tracking card visits the matches of
    # every provider, and a Gradient Sports match takes 2.4 to 4.1 times a SkillCorner match (Mac lake, 2026-11-26).
    # A factor below that spread would give a warning on a night of Gradient Sports matches with no change of code.
    by_id = {card.id: card.monitoring for card in SLICE_CARDS}
    spadl = [limits for card_id, limits in by_id.items() if card_id.startswith("spadl_actions:")]
    assert len(spadl) == 5
    one_provider = max(max(limits.done_check_factor or 0, limits.written_process_factor or 0) for limits in spadl)
    for card_id in ("pitch_control", "shape_graphs", "line_breaking"):
        assert (by_id[card_id].written_process_factor or 0) > one_provider, card_id
        assert (by_id[card_id].done_check_factor or 0) > one_provider, card_id


#: How a tracking card states one timing measure in its `measured` text: the median of each provider (Gradient Sports,
#: IDSSE, SkillCorner), the spread between the providers, then the factor.
_STATED_MEASURE = re.compile(
    r"(\d+(?:\.\d+)?)(?: s \(Gradient Sports\))?, (\d+(?:\.\d+)?)(?: s \(IDSSE\))? and (\d+(?:\.\d+)?) s"
    r"(?: \(SkillCorner\))?[:,] a spread of (\d+(?:\.\d+)?), so the factor is (\d+(?:\.\d+)?)"
)
#: The margin of a factor over its spread that each tracking card states ("a margin of 25 % and more").
_STATED_MARGIN = 1.25


@pytest.mark.parametrize("card_id", ["pitch_control", "shape_graphs", "line_breaking"])
def test_a_stated_timing_factor_is_the_declared_one_and_has_its_margin(card_id: str) -> None:
    # The text of a tracking card gives, for each timing measure, the median of each provider, the spread between
    # the providers, the factor, and the margin of the factor over the spread. A new measurement that changes a
    # median must change the spread and the factor with it (Mac lake, 2026-11-26: the spread of line_breaking went
    # from 2.24 to 2.40, and the factor 3 lost its margin). The margin is checked against the spread of the stated
    # medians, not against the stated spread: 2.40 is 2.4050 with two digits, and 3 is not 1.25 times 2.4050.
    card = _by_id()[card_id]
    assert "a margin of 25 % and more" in card.measured
    stated = [tuple(float(value) for value in found) for found in _STATED_MEASURE.findall(card.measured)]
    assert len(stated) == 2, stated  # the process time of a written match, then the check time of a current match
    declared = (card.monitoring.written_process_factor, card.monitoring.done_check_factor)
    assert tuple(measure[4] for measure in stated) == declared
    for *medians, spread, factor in stated:
        of_the_medians = max(medians) / min(medians)
        assert round(of_the_medians, 2) == spread, (medians, spread)  # the stated spread is that of the medians
        assert factor >= of_the_medians * _STATED_MARGIN, (medians, factor)


def test_the_card_texts_are_typed_values() -> None:
    reference = CardReference(citation="A (2020). B.", role="method", source="workflow-cards/x.yaml")
    source = CardSource(module="src/lakehouse/compute/pitch_control.py", test="tests/unit/test_x.py")
    card = WorkflowCard(id="x", name="X", type="compute", references=(reference,), source=source)
    assert (card.references[0].role, card.source) == ("method", source)
    with pytest.raises(ValidationError):
        CardReference(citation="A", role="method", source="x.yaml", page=3)  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        CardSource(module="a.py")  # type: ignore[call-arg]
    with pytest.raises(ValidationError):
        WorkflowCard(id="x", name="X", type="compute", reasons={"skipped": ("a",)})  # not a kind with reasons
