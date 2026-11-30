"""The calc-layer slice cards (spec D9; plan Task 8): the DAG the AI/ML Workflows page renders.

Four bands: the layer-0 sources (the tracking input views + the five event bronzes), the layer-1/2 computes (the
five per-provider SPADL steps, pitch_control, shape_graphs — then the `fct_actions` view — then line_breaking), the
mart, and the planned publish sink. `depends_on` holds card ids, so the page draws the two compute layers. The card
ids of the computes are exactly the `ComputeStep.name`s, so `test_workflow_cards` can check every step has a card.

Calc-layer spec D10: a card that is out of the default run is `excluded`, a card with a known gap is `incomplete`,
and so is every card below a marked card. Each such card says why in its `note`. No card is marked since the
silly-kicks 4.145.0 upgrade (telemetry spec A8); only the publish sink is `planned`.

Telemetry spec C5: every card says what it is (`description`). A compute card also names the works that its method
comes from, its reasons for an excluded or a rejected item (spec B4, a closed list for each card), the rule by which
it does a match again (`idempotency`), and its code and test (`source`). A reference is copied from the v1 card of the
same method (`workflow-cards/` at the root of this repository) or from silly-kicks, never written from memory;
`test_workflow_cards` compares each citation of this repository with its source file.
"""

from __future__ import annotations

from typing import Final

from lakehouse.cards.model import CardIO, CardLimits, CardReference, CardSource, WorkflowCard

__all__ = ["SLICE_CARDS", "card_limits"]

# --- The texts that several cards share -------------------------------------------------------------------------------

_SPADL_REFERENCE: Final = CardReference(
    citation="Decroos et al. (2019). Actions Speak Louder than Goals. KDD.",
    role="methodology",
    source="workflow-cards/wf-publish-spadl-vaep.yaml",
)
_SPADL_SOURCE: Final = CardSource(
    module="src/lakehouse/compute/spadl_actions.py", test="tests/unit/test_spadl_actions_compute.py"
)
#: The reasons of every SPADL converter (spec B4). The idsse card has three more.
_SPADL_REASONS: Final = {"excluded": ("excluded_event",), "rejected": ("unrecognized_event",)}
_SPADL_IDEMPOTENCY: Final = (
    "The step converts a match again only when its input key changes. The key holds the content of the rows that the "
    "step reads for the match, the digest of the step's code and the versions of the libraries on its path. With an "
    "equal key the stored actions stay as they are."
)
_FRAME_IDEMPOTENCY: Final = (
    "The step scores a match again only when its input key changes. The key holds the content of the frame rows of "
    "the match (players and ball), the digest of the code on the shaping and scoring path, the library versions and "
    "the compute backend. The check comes before the frame is built, so a night with no new data builds no frame."
)
#: The freshness limit of a compute card, in hours: the lake of record has one run a day (the HF schedule, cron
#: `0 3 * * *`), and half a day is the margin. The page shows an older card as stale.
_FRESHNESS_HOURS: Final = 36.0
_FRESHNESS_MEASURED: Final = (
    "The freshness limit is one run a day on the lake of record (the HF schedule) with half a day of margin."
)
#: The two timing factors of a card that serves ONE provider (a SPADL card). A run of such a card is like its earlier
#: runs: on the Mac lake (2026-11-26) the median check time and the median process time of a match changed by 11 %
#: at most between two runs. A factor of 2 is far above that noise and finds a step that takes twice its time.
_ONE_PROVIDER_FACTOR: Final = 2.0
#: Why a card that serves several providers (pitch control, team shape, line breaking) has wider timing factors.
_PROVIDER_MIX: Final = (
    "A timing limit compares a run with the earlier runs of the card, and a run can hold the matches of one provider "
    "only. A Gradient Sports match has about four times the frames of a SkillCorner match. So the factor must be "
    "above the spread between the providers, or a night of Gradient Sports matches gives a warning with no change "
    "of code."
)


def _spadl_description(provider: str, more: str = "") -> str:
    return (
        f"Converts the match events of {provider} into SPADL actions: one row for each action on the ball, with the "
        "same action types, result types and pitch coordinates for every provider. So the later steps read one "
        f"table, whatever the provider.{more}"
    )


def _events_description(provider: str) -> str:
    return f"The match events of {provider}, as the provider delivers them. The SPADL step of the provider reads them."


SLICE_CARDS: tuple[WorkflowCard, ...] = (
    # --- Layer 0: inputs (gold views + the per-provider event bronzes) ---
    WorkflowCard(
        id="fct_tracking_frames",
        name="Tracking frames",
        type="source",
        description=(
            "The position of each player in each tracking frame of a match, from every tracking provider, in one "
            "coordinate system. The tracking steps read it."
        ),
        outputs=CardIO(views=("fct_tracking_frames",)),
    ),
    WorkflowCard(
        id="fct_tracking_ball",
        name="Tracking ball + possession",
        type="source",
        description=(
            "The position of the ball and the team in possession in each tracking frame of a match. The tracking "
            "steps read it with the player frames."
        ),
        outputs=CardIO(views=("fct_tracking_ball",)),
    ),
    WorkflowCard(
        id="gradientsports_events",
        name="Gradient Sports events",
        type="source",
        description=_events_description("Gradient Sports"),
        outputs=CardIO(tables=("gradientsports_events",)),
    ),
    WorkflowCard(
        id="idsse_events",
        name="IDSSE (DFL) events",
        type="source",
        description=_events_description("the DFL open data set (IDSSE)"),
        outputs=CardIO(tables=("idsse_events",)),
    ),
    WorkflowCard(
        id="skillcorner_dynamic_events",
        name="SkillCorner dynamic events",
        type="source",
        description=(
            "The dynamic events of SkillCorner, which the provider derives from its broadcast tracking. The SPADL "
            "step of the provider reads them."
        ),
        outputs=CardIO(tables=("skillcorner_dynamic_events",)),
    ),
    WorkflowCard(
        id="statsbomb_events",
        name="StatsBomb events",
        type="source",
        description=_events_description("StatsBomb"),
        outputs=CardIO(tables=("statsbomb_events",)),
    ),
    WorkflowCard(
        id="wyscout_events",
        name="Wyscout events",
        type="source",
        description=_events_description("Wyscout"),
        outputs=CardIO(tables=("wyscout_events",)),
    ),
    # --- Layer 1: the per-provider SPADL computes + the two tracking computes ---
    WorkflowCard(
        id="spadl_actions:gradientsports",
        name="SPADL actions — Gradient Sports",
        type="compute",
        depends_on=("gradientsports_events",),
        inputs=CardIO(tables=("gradientsports_events",)),
        outputs=CardIO(tables=("spadl_actions",)),
        description=_spadl_description("Gradient Sports"),
        references=(_SPADL_REFERENCE,),
        reasons=_SPADL_REASONS,
        monitoring=CardLimits(
            rejected_share={"unrecognized_event": 0.0},
            done_check_factor=_ONE_PROVIDER_FACTOR,
            written_process_factor=_ONE_PROVIDER_FACTOR,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (64 matches, four runs): no event of 144 541 had an unrecognized type, so the "
            "limit is zero and one such event is a warning. The median check time of a current match was 0.179 "
            "and 0.194 s in two runs, and the median process time of a written match 0.273 and 0.277 s: a "
            "spread between runs of 1.08 and 1.01. " + _FRESHNESS_MEASURED
        ),
        idempotency=_SPADL_IDEMPOTENCY,
        source=_SPADL_SOURCE,
    ),
    WorkflowCard(
        id="spadl_actions:idsse",
        name="SPADL actions — IDSSE (DFL)",
        type="compute",
        depends_on=("idsse_events",),
        inputs=CardIO(tables=("idsse_events",)),
        outputs=CardIO(tables=("spadl_actions",)),
        description=_spadl_description(
            "the DFL open data set (IDSSE)",
            " An event before the kick-off of its period is left out. An event whose time cannot be read, or cannot "
            "be compared with the kick-off, is rejected.",
        ),
        references=(_SPADL_REFERENCE,),
        reasons={
            "excluded": ("excluded_event", "pre_kickoff"),
            "rejected": ("unrecognized_event", "unparseable_time", "incomparable_time"),
        },
        monitoring=CardLimits(
            rejected_share={"unrecognized_event": 0.065, "unparseable_time": 0.0, "incomparable_time": 0.0},
            done_check_factor=_ONE_PROVIDER_FACTOR,
            written_process_factor=_ONE_PROVIDER_FACTOR,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (the 7 public DFL matches, four runs): 3.03 % of the events of a run had an "
            "unrecognized type (318 of 10 498), and 4.97 % in the match with the most. A run can hold one match, "
            "so the limit of 6.5 % is that largest match share with a margin of 25 % and more. No event had a "
            "time that could not be read or compared, so those two limits are zero. The median check time of a "
            "current match was 0.106 and 0.112 s in two runs, and the median process time of a written match "
            "0.319 and 0.321 s: a spread between runs of 1.06 and 1.01. " + _FRESHNESS_MEASURED
        ),
        idempotency=_SPADL_IDEMPOTENCY,
        source=_SPADL_SOURCE,
    ),
    WorkflowCard(
        id="spadl_actions:skillcorner",
        name="SPADL actions — SkillCorner",
        type="compute",
        depends_on=("skillcorner_dynamic_events",),
        inputs=CardIO(tables=("skillcorner_dynamic_events",)),
        outputs=CardIO(tables=("spadl_actions",)),
        description=_spadl_description("SkillCorner"),
        references=(_SPADL_REFERENCE,),
        reasons=_SPADL_REASONS,
        monitoring=CardLimits(
            rejected_share={"unrecognized_event": 0.0},
            done_check_factor=_ONE_PROVIDER_FACTOR,
            written_process_factor=_ONE_PROVIDER_FACTOR,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (98 matches, four runs): no row of 530 690 had an unrecognized type (the "
            "converter names every event type), so the limit is zero. The median check time of a current match "
            "was 0.183 and 0.188 s in two runs, and the median process time of a written match 0.624 and "
            "0.621 s: a spread between runs of 1.03 and 1.01. " + _FRESHNESS_MEASURED
        ),
        idempotency=_SPADL_IDEMPOTENCY,
        source=_SPADL_SOURCE,
    ),
    WorkflowCard(
        id="spadl_actions:statsbomb",
        name="SPADL actions — StatsBomb",
        type="compute",
        depends_on=("statsbomb_events",),
        inputs=CardIO(tables=("statsbomb_events",)),
        outputs=CardIO(tables=("spadl_actions",)),
        description=_spadl_description("StatsBomb"),
        references=(_SPADL_REFERENCE,),
        reasons=_SPADL_REASONS,
        monitoring=CardLimits(
            rejected_share={"unrecognized_event": 0.04},
            done_check_factor=_ONE_PROVIDER_FACTOR,
            written_process_factor=_ONE_PROVIDER_FACTOR,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (95 matches, four runs): 1.82 % of the events of a run had an unrecognized "
            "type (6193 of 340 295), and 2.86 % in the match with the most. A run can hold one match, so the "
            "limit of 4 % is that largest match share with a margin of 25 % and more. The median check time of "
            "a current match was 0.071 and 0.079 s in two runs, and the median process time of a written match "
            "0.214 and 0.219 s: a spread between runs of 1.11 and 1.02. " + _FRESHNESS_MEASURED
        ),
        idempotency=_SPADL_IDEMPOTENCY,
        source=_SPADL_SOURCE,
    ),
    WorkflowCard(
        id="spadl_actions:wyscout",
        name="SPADL actions — Wyscout",
        type="compute",
        depends_on=("wyscout_events",),
        inputs=CardIO(tables=("wyscout_events",)),
        outputs=CardIO(tables=("spadl_actions",)),
        description=_spadl_description("Wyscout"),
        references=(_SPADL_REFERENCE,),
        reasons=_SPADL_REASONS,
        monitoring=CardLimits(
            rejected_share={"unrecognized_event": 0.0},
            done_check_factor=_ONE_PROVIDER_FACTOR,
            written_process_factor=_ONE_PROVIDER_FACTOR,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "The public World Cup 2018 set in a test lake on the Mac, 2026-11-26 (64 matches, two runs; the Mac "
            "lake of record has no Wyscout match): no event of 101 759 had an unrecognized type, so the limit "
            "is zero. The median process time of a written match was 0.099 s and the median check time of a "
            "current match 0.023 s, one run each, so the factor is the one of the other SPADL cards. "
            + _FRESHNESS_MEASURED
        ),
        idempotency=_SPADL_IDEMPOTENCY,
        source=_SPADL_SOURCE,
    ),
    WorkflowCard(
        id="pitch_control",
        name="Pitch control",
        type="compute",
        depends_on=("fct_tracking_frames", "fct_tracking_ball"),
        inputs=CardIO(views=("fct_tracking_frames", "fct_tracking_ball")),
        outputs=CardIO(tables=("pitch_control_values",)),
        description=(
            "For each tracking frame, the share of the pitch that each team controls: the area that its players can "
            "reach before an opponent, from their positions and velocities. The step stores one value for each team "
            "and frame. The mart gives each player the mean of the team's value over the frames of the player."
        ),
        references=(
            CardReference(
                citation=(
                    "Spearman (2017). Physics-Based Modeling of Pass Probabilities in Soccer. "
                    "MIT Sloan Sports Analytics Conference."
                ),
                role="methodology",
                source="workflow-cards/wf-pitch-control.yaml",
            ),
        ),
        monitoring=CardLimits(
            done_check_factor=4.0,
            written_process_factor=5.0,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (169 matches, four runs). The card rejects no item, so it has no share limit. "
            + _PROVIDER_MIX
            + " For this card the median process time of a written match was 90.28 s (Gradient Sports), 76.68 s "
            "(IDSSE) and 25.15 s (SkillCorner): a spread of 3.59, so the factor is 5. The median check time of a "
            "current match was 0.994, 0.846 and 0.316 s: a spread of 3.15, so the factor is 4. Each factor is "
            "the spread with a margin of 25 % and more. " + _FRESHNESS_MEASURED
        ),
        idempotency=_FRAME_IDEMPOTENCY,
        source=CardSource(
            module="src/lakehouse/compute/pitch_control.py", test="tests/unit/test_pitch_control_compute.py"
        ),
    ),
    WorkflowCard(
        id="shape_graphs",
        name="Team shape",
        type="compute",
        depends_on=("fct_tracking_frames", "fct_tracking_ball"),
        inputs=CardIO(views=("fct_tracking_frames", "fct_tracking_ball")),
        outputs=CardIO(tables=("shape_graph_labels",)),
        description=(
            "For each team in each tracking frame, a graph over its outfield players, and from that graph the "
            "tactical position of each player in a grid of 5 by 5 positions, relative to the goal that the team "
            "attacks. The mart gives each player the most frequent position of the player, and the share of the "
            "player's frames in it. A team-frame with too few players, or with no usable graph or direction, is "
            "rejected."
        ),
        references=(
            CardReference(
                citation=(
                    "Sotudeh, H. (2026). Identification of Team Tactical Formations and Player Positions in "
                    "Association Football. PhD thesis, ETH Zurich (DISS. ETH NO. 31732)."
                ),
                role="methodology",
                source="workflow-cards/wf-shape-graphs.yaml",
            ),
            CardReference(
                citation=(
                    "Sotudeh et al. (2025). Shape Graphs for Formation Detection. npj Complexity. "
                    "DOI: 10.1038/s44260-025-00047-x."
                ),
                role="algorithm",
                source="workflow-cards/wf-shape-graphs.yaml",
            ),
        ),
        reasons={"rejected": ("too_few_players", "degenerate", "direction_unresolved")},
        monitoring=CardLimits(
            rejected_share={"too_few_players": 0.0, "degenerate": 0.0, "direction_unresolved": 0.0},
            done_check_factor=4.0,
            written_process_factor=5.5,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (169 matches, four runs): every one of 34 434 404 team-frames had the source "
            "`ok`, so each of the three limits is zero and one rejected team-frame is a warning. "
            + _PROVIDER_MIX
            + " For this card the median process time of a written match was 234.5 s (Gradient Sports), 186.0 s "
            "(IDSSE) and 56.6 s (SkillCorner): a spread of 4.14, so the factor is 5.5. The check of a current "
            "match is shared with pitch control: 0.994, 0.846 and 0.316 s, a spread of 3.15, so the factor is "
            "4. Each factor is the spread with a margin of 25 % and more. " + _FRESHNESS_MEASURED
        ),
        idempotency=_FRAME_IDEMPOTENCY,
        source=CardSource(
            module="src/lakehouse/compute/shape_graphs.py", test="tests/unit/test_shape_graphs_compute.py"
        ),
    ),
    # --- Layer 1 view over the SPADL bronze; read by line_breaking ---
    WorkflowCard(
        id="fct_actions",
        name="SPADL actions (gold)",
        type="view",
        depends_on=(
            "spadl_actions:statsbomb",
            "spadl_actions:wyscout",
            "spadl_actions:idsse",
            "spadl_actions:skillcorner",
            "spadl_actions:gradientsports",
        ),
        inputs=CardIO(tables=("spadl_actions",)),
        outputs=CardIO(views=("fct_actions",)),
        description=(
            "The SPADL actions of every provider in one view, with the canonical keys of the match, the team and the "
            "player. The line-breaking step reads it."
        ),
    ),
    # --- Layer 2: line_breaking reads fct_actions + the frames ---
    WorkflowCard(
        id="line_breaking",
        name="Line breaking",
        type="compute",
        depends_on=("fct_actions", "fct_tracking_frames", "fct_tracking_ball"),
        inputs=CardIO(views=("fct_actions", "fct_tracking_frames", "fct_tracking_ball")),
        outputs=CardIO(tables=("line_breaking_results",)),
        description=(
            "For each pass and cross of a match, whether the ball went through a defensive line of the opponent. The "
            "lines come from a clustering of the opponents' positions in the tracking frame of the action. The mart "
            "counts the line-breaking passes of each player. An action outside the time that the frames cover is "
            "left out. An action inside that time that links to no frame is rejected."
        ),
        references=(
            CardReference(
                citation=(
                    'Karakus, O., & Arkadas, H. (2025). "Through the Gaps: Uncovering Tactical Line-Breaking Passes '
                    'with Clustering." arXiv:2506.06666. ECML/PKDD MLSA 2025.'
                ),
                role="methodology",
                source="silly-kicks NOTICE",
            ),
        ),
        reasons={"excluded": ("outside_frame_coverage",), "rejected": ("unlinked_action",)},
        monitoring=CardLimits(
            rejected_share={"unlinked_action": 0.0},
            done_check_factor=4.5,
            written_process_factor=3.5,
            freshness_hours=_FRESHNESS_HOURS,
        ),
        measured=(
            "Mac lake, 2026-11-26 (169 matches, four runs): of 258 802 actions, 27 701 (10.7 %) were outside the "
            "time of the frames, and the method leaves those out. None of the other 231 101 was without a frame, "
            "so the limit is zero and one unlinked action is a warning. "
            + _PROVIDER_MIX
            + " For this card the median process time of a written match was 8.860 s (Gradient Sports), 7.797 s "
            "(IDSSE) and 3.684 s (SkillCorner): a spread of 2.40, so the factor is 3.5. The median check time of a "
            "current match was 1.958, 1.660 and 0.602 s: a spread of 3.25, so the factor is 4.5. Each factor is "
            "the spread with a margin of 25 % and more. " + _FRESHNESS_MEASURED
        ),
        idempotency=(
            "The step scores a match again only when its input key changes. The key holds the content of the actions "
            "of the match (`fct_actions`) and of its frame rows, the digest of the code on the shaping and scoring "
            "path, the library versions and the compute backend. The check comes before the frame is built."
        ),
        source=CardSource(
            module="src/lakehouse/compute/line_breaking.py", test="tests/unit/test_line_breaking_compute.py"
        ),
    ),
    # --- The per-player tracking-metrics mart ---
    WorkflowCard(
        id="fct_tracking_metrics",
        name="Tracking metrics mart",
        type="mart",
        depends_on=("pitch_control", "shape_graphs", "line_breaking"),
        inputs=CardIO(tables=("pitch_control_values", "shape_graph_labels", "line_breaking_results")),
        outputs=CardIO(views=("fct_tracking_metrics",)),
        description=(
            "One row for each player of a match with the tracking metrics of the player: the mean pitch control of "
            "the team, the most frequent position with the share of the frames in it, and the number of "
            "line-breaking passes."
        ),
    ),
    # --- The deferred HF publish sink (defined, built in a later cycle; spec D5 / Task 10) ---
    WorkflowCard(
        id="publish",
        name="HF publish",
        type="sink",
        status="planned",
        depends_on=("fct_tracking_metrics",),
        inputs=CardIO(views=("fct_tracking_metrics",)),
        description=(
            "The publication of the mart to the Hugging Face Hub. It is planned and not built. No part of the lake "
            "reads a published file."
        ),
    ),
)


def card_limits() -> dict[str, CardLimits]:
    """The limits of the slice cards by card id, for the cards that declare one (telemetry spec B13)."""
    return {card.id: card.monitoring for card in SLICE_CARDS if card.monitoring != CardLimits()}
