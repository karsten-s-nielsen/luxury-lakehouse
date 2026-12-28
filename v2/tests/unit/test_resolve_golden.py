"""The name matching of entity resolution, pinned near each threshold (Dependabot resolution 2026-12, test T2).

The values below were recorded with rapidfuzz 3.14.6, scikit-learn 1.9.1 and sparse-dot-topn 1.2.0, the versions of
the lock of `main` at 170d0e61. They pin what the resolver decides for a name near a threshold, so that a bump of
one of the three libraries cannot change a link without a red test.

Never record the values again to make a bump green. A difference means that the new library decides a pair in
another way, and that difference goes to the owner. The file imports no helper of `tests/support`, so it also runs
on the tree of `main`.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Final

import pytest

from lakehouse.ids.native import Provider
from lakehouse.resolve.competitions import competition_candidates
from lakehouse.resolve.matches import match_candidates
from lakehouse.resolve.model import Candidate, Entity, EntityRecord, RecordRef
from lakehouse.resolve.players import player_candidates, score_candidate
from lakehouse.resolve.teams import match_names, team_candidates
from lakehouse.resolve.tfidf import top_pairs

_BASE: Final = "marek testovianov"  # 17 characters: `k` added characters give the score 100 * 34 / (34 + k)
_RUNNER_UP_BELOW: Final = 69.38775510204081  # 100 * 34 / 49, not rounded
_RUNNER_UP_TIE: Final = 70.83333333333333  # 100 * 34 / 48, not rounded

# The pair search of the player layers: each right name keeps the first `kept` characters of its stem, and one mark
# letter fills the rest. The three thresholds are the TF-IDF thresholds of the layers 1, 2 and 3.
_STEMS: Final = ("anton beispielmann", "bogdan musterovics", "carlos ejemplarezz", "dmitri primerenkov")
_KEPT: Final = ((17, 16, 15, 14, 13, 11), (15, 14, 13, 12), (15, 13, 11), (14, 12, 10))  # one row for each stem
_MARKS: Final = "qwxzjkvyh0123456"  # one letter for each of the 16 variants, in order
_LEFT: Final = list(_STEMS)
_RIGHT: Final = [
    stem[:kept] + mark * (len(stem) - kept)
    for (stem, kept), mark in zip(
        ((stem, kept) for stem, row in zip(_STEMS, _KEPT, strict=True) for kept in row), _MARKS, strict=True
    )
]
_PAIRS: Final[dict[float, dict[tuple[int, int], float]]] = {
    0.4: {
        (0, 0): 0.8554133176803589,
        (0, 1): 0.7317668199539185,
        (0, 2): 0.6262125968933105,
        (0, 3): 0.47968074679374695,
        (1, 6): 0.602875828742981,
        (1, 7): 0.5198447108268738,
        (2, 10): 0.7008103132247925,
        (2, 11): 0.4264127314090729,
        (3, 13): 0.5673344731330872,
    },
    0.3: {
        (0, 0): 0.8554133176803589,
        (0, 1): 0.7317668199539185,
        (0, 2): 0.6262125968933105,
        (0, 3): 0.47968074679374695,
        (0, 4): 0.3525438606739044,
        (1, 6): 0.602875828742981,
        (1, 7): 0.5198447108268738,
        (1, 8): 0.38790079951286316,
        (2, 10): 0.7008103132247925,
        (2, 11): 0.4264127314090729,
        (3, 13): 0.5673344731330872,
        (3, 14): 0.3191060423851013,
    },
    0.25: {
        (0, 0): 0.8554133176803589,
        (0, 1): 0.7317668199539185,
        (0, 2): 0.6262125968933105,
        (0, 3): 0.47968074679374695,
        (0, 4): 0.3525438606739044,
        (1, 6): 0.602875828742981,
        (1, 7): 0.5198447108268738,
        (1, 8): 0.38790079951286316,
        (1, 9): 0.2886212170124054,
        (2, 10): 0.7008103132247925,
        (2, 11): 0.4264127314090729,
        (3, 13): 0.5673344731330872,
        (3, 14): 0.3191060423851013,
    },
}

# One candidate: "<provider>:<native id>" of a and of b, the score, the layer, the method and the runner-up.
Row = tuple[str, str, float, int, str, float | None]
_CANDIDATES: Final[dict[Entity, list[Row]]] = {
    "team": [
        ("skillcorner:s1", "statsbomb:t1", 74.0741, 1, "team_name_rapidfuzz", 30.76923076923077),
        ("skillcorner:s2", "statsbomb:t2", 89.6552, 1, "team_name_rapidfuzz", 33.333333333333336),
        ("skillcorner:s2", "wyscout:w2", 89.6552, 1, "team_name_rapidfuzz", 31.999999999999996),
        ("skillcorner:s3", "statsbomb:t3", 100.0, 1, "team_name_rapidfuzz", 27.586206896551722),
        ("skillcorner:s3", "wyscout:w3", 88.8889, 1, "team_name_rapidfuzz", 58.33333333333333),
        ("skillcorner:s4", "statsbomb:t4", 88.2353, 1, "team_name_rapidfuzz", 35.29411764705882),
        ("statsbomb:t1", "wyscout:w1", 91.8919, 1, "team_name_rapidfuzz", 27.586206896551722),
        ("statsbomb:t2", "wyscout:w2", 100.0, 1, "team_name_rapidfuzz", 35.71428571428571),
        ("statsbomb:t3", "wyscout:w3", 88.8889, 1, "team_name_rapidfuzz", 58.33333333333333),
        ("statsbomb:t5", "wyscout:w5", 70.8333, 1, "team_name_rapidfuzz", 70.83333333333333),
    ],
    "competition": [
        ("statsbomb:c1", "wyscout:c3", 100.0, 1, "competition_name_rapidfuzz", 40.0),
        ("statsbomb:c2", "wyscout:c4", 90.3226, 2, "competition_name_rapidfuzz", 43.24324324324324),
    ],
    "player": [
        ("statsbomb:p1", "wyscout:q1", 100.0, 1, "layer1_tfidf_rapidfuzz_bidirectional", None),
        ("statsbomb:p2", "wyscout:q2", 95.0, 2, "layer2_tfidf_rapidfuzz_bidirectional", None),
        ("statsbomb:p3", "wyscout:q3", 95.2941, 3, "layer3_tfidf_rapidfuzz_bidirectional", None),
        ("statsbomb:p4", "wyscout:q4", 100.0, 1, "layer1_tfidf_rapidfuzz_bidirectional", 71.6667),
    ],
    "match": [
        ("statsbomb:m1", "wyscout:n1", 100.0, 1, "date_team_links", None),
        ("statsbomb:m2", "wyscout:n3", 93.3333, 2, "date_team_names", None),
        ("statsbomb:m3", "wyscout:n4", 100.0, 3, "date_team_names_swapped", None),
    ],
}


def _record(provider: Provider, native: str, name: str, **fields: Any) -> EntityRecord:
    return EntityRecord(ref=RecordRef(provider, native), key=1, name=name, **fields)


def _player(
    provider: Provider, native: str, name: str, born: str, team: str, jersey: str, position: str, short: str | None
) -> EntityRecord:
    return _record(
        provider, native, name, birth_date=born, team=team, jersey=jersey, position=position, short_name=short
    )


def _match(
    provider: Provider, native: str, day: date, home: str, away: str, refs: tuple[str, str] | None = None
) -> EntityRecord:
    home_team, away_team = (RecordRef(provider, ref) for ref in refs) if refs else (None, None)
    return _record(
        provider, native, native, match_date=day, home=home, away=away, home_team=home_team, away_team=away_team
    )


_TEAMS: Final[dict[Provider, list[EntityRecord]]] = {
    "statsbomb": [
        _record("statsbomb", "t1", "Northfield Rovers"),
        _record("statsbomb", "t2", "Eastbrook United"),
        _record("statsbomb", "t3", "Harbour City"),
        _record("statsbomb", "t4", "Lakeview Athletic"),
        _record("statsbomb", "t5", _BASE),
    ],
    "wyscout": [
        _record("wyscout", "w1", "Northfield Rovers FC"),
        _record("wyscout", "w2", "United Eastbrook"),
        _record("wyscout", "w3", "Harbour City II"),
        _record("wyscout", "w4", "Harbour Town"),
        _record("wyscout", "w5", _BASE + "x" * 14),
        _record("wyscout", "w6", _BASE + "y" * 14),
    ],
    "skillcorner": [
        _record("skillcorner", "s1", "Northfield"),
        _record("skillcorner", "s2", "Eastbrook Utd"),
        _record("skillcorner", "s3", "Harbour City"),
        _record("skillcorner", "s4", "Lakeside Athletic"),
    ],
}
_COMPETITIONS: Final[dict[Provider, list[EntityRecord]]] = {
    "statsbomb": [
        _record("statsbomb", "c1", "Testland Premier League", area="Testland"),
        _record("statsbomb", "c2", "Sampleland Cup", area="Sampleland"),
    ],
    "wyscout": [
        _record("wyscout", "c3", "Premier League Testland", area="Testland"),
        _record("wyscout", "c4", "Cup of Sampleland", area="Otherland"),
    ],
}
_PLAYERS: Final[dict[Provider, list[EntityRecord]]] = {
    "statsbomb": [
        _player("statsbomb", "p1", "Anton Beispielmann", "1990-03-05", "Harbour City", "9", "Striker", None),
        _player("statsbomb", "p2", "Bogdan Musterovic", "1991-04-06", "Lakeview Athletic", "4", "Right Back", None),
        _player("statsbomb", "p3", "Carlos Ejemplarez", "1992-05-07", "Lakeview Athletic", "8", "Striker", None),
        _player(
            "statsbomb", "p4", "Dmitri Primerenko", "1993-06-08", "Harbour City", "1", "Goalkeeper", "D. Primerenko"
        ),
    ],
    "wyscout": [
        _player("wyscout", "q1", "Anton Beispielmann", "1990-03-05", "Harbour City", "9", "FW", None),
        _player("wyscout", "q2", "Bogdan Musterovic", "1991-06-04", "Eastbrook United", "14", "DF", None),
        _player("wyscout", "q3", "Carlos Ejemplares", "1999-11-30", "Eastbrook United", "18", "FW", None),
        _player("wyscout", "q4", "Dmitry Primerenko", "1993-06-09", "Harbour City", "1", "GK", "D. Primerenko"),
        _player("wyscout", "q5", "Dimitri Primerenkov", "1996-01-02", "Harbour City", "22", "GK", None),
    ],
}
_MATCHES: Final[dict[Provider, list[EntityRecord]]] = {
    "statsbomb": [
        _match("statsbomb", "m1", date(2026, 1, 10), "Alpha", "Beta", ("t1", "t2")),
        _match("statsbomb", "m2", date(2026, 2, 10), "Harbour City", "Lakeview Athletic"),
        _match("statsbomb", "m3", date(2026, 3, 10), "Harbour City", "Lakeview Athletic"),
    ],
    "wyscout": [
        _match("wyscout", "n1", date(2026, 1, 10), "Gamma", "Delta", ("w1", "w2")),
        _match("wyscout", "n2", date(2026, 2, 11), "Harbour Town", "Lakeside Athletic"),
        _match("wyscout", "n3", date(2026, 2, 10), "Harbour City II", "Lakeview Athletic"),
        _match("wyscout", "n4", date(2026, 3, 10), "Lakeview Athletic", "Harbour City"),
    ],
}
# The team clusters that the match test gets: t1 and w1 are one team, t2 and w2 are one team.
_TEAM_CLUSTERS: Final[dict[RecordRef, RecordRef]] = {
    RecordRef("statsbomb", "t1"): RecordRef("statsbomb", "t1"),
    RecordRef("wyscout", "w1"): RecordRef("statsbomb", "t1"),
    RecordRef("statsbomb", "t2"): RecordRef("statsbomb", "t2"),
    RecordRef("wyscout", "w2"): RecordRef("statsbomb", "t2"),
}


def _found(entity: Entity) -> list[Candidate]:
    if entity == "team":
        return team_candidates(_TEAMS)
    if entity == "competition":
        return competition_candidates(_COMPETITIONS)
    if entity == "player":
        return player_candidates(_PLAYERS)
    return match_candidates(_MATCHES, _TEAM_CLUSTERS)


def _candidates(entity: Entity) -> list[Row]:
    """The candidates of one function, in its order and not rounded."""
    return [
        (f"{c.a.provider}:{c.a.native_id}", f"{c.b.provider}:{c.b.native_id}", c.score, c.layer, c.method, c.runner_up)
        for c in _found(entity)
    ]


@pytest.mark.parametrize(
    ("added", "score"),
    [(3, 91.8919), (4, 89.4737), (8, 80.9524), (9, 79.0698), (11, 75.5556), (12, 73.913), (14, 70.8333), (15, 69.3878)],
)
def test_score_candidate_near_each_layer_threshold(added: int, score: float) -> None:
    """The layer thresholds are 90, 80 and 75, and the final threshold is 70: one name on each side of each."""
    assert score_candidate(_BASE, _BASE + "x" * added) == score


def test_match_names_keeps_a_pair_above_70_and_drops_one_below() -> None:
    left = [_record("statsbomb", "a", _BASE)]
    above, below = _record("wyscout", "b", _BASE + "x" * 14), _record("wyscout", "c", _BASE + "x" * 15)
    assert match_names(left, [below]) == []
    assert match_names(left, [above, below]) == [(left[0], above, 70.8333, _RUNNER_UP_BELOW)]


def test_a_tie_stores_the_winner_rounded_and_the_rival_unrounded() -> None:
    left = [_record("statsbomb", "a", _BASE)]
    first, second = _record("wyscout", "b", _BASE + "x" * 14), _record("wyscout", "c", _BASE + "y" * 14)
    found = match_names(left, [first, second])
    assert found == [(left[0], first, 70.8333, _RUNNER_UP_TIE)]
    runner_up = found[0][3]
    assert runner_up is not None and runner_up > found[0][2], "the rival is not rounded, so it is the larger number"


def test_the_team_cutoff_of_a_match() -> None:
    """The weaker team name of a match pair must reach 70. The score is 40 % date and 60 % teams."""
    day = date(2026, 1, 10)

    def candidates(added: int, *, swapped: bool) -> list[tuple[float, int]]:
        near = _BASE + "x" * added
        home, away = ("Harbour City", near) if swapped else (near, "Harbour City")
        records: dict[Provider, list[EntityRecord]] = {
            "statsbomb": [_record("statsbomb", "a", "a", match_date=day, home=_BASE, away="Harbour City")],
            "wyscout": [_record("wyscout", "b", "b", match_date=day, home=home, away=away)],
        }
        return [(c.score, c.layer) for c in match_candidates(records, {})]

    assert candidates(14, swapped=False) == [(82.5, 2)]
    assert candidates(14, swapped=True) == [(82.5, 3)]
    assert candidates(15, swapped=False) == []
    assert candidates(15, swapped=True) == []


def _pairs(threshold: float, *, top_n: int = 5) -> dict[tuple[int, int], float]:
    found = top_pairs(_LEFT, _RIGHT, top_n=top_n, threshold=threshold, ngram_size=3)
    return {(left, right): similarity for left, right, similarity in found}


def test_the_name_lists_reach_each_threshold_and_hold_no_large_tie() -> None:
    """Each threshold decides a pair of these lists, and no stem has more equal values than the search keeps."""
    strict, standard, relaxed = (set(_pairs(threshold)) for threshold in (0.4, 0.3, 0.25))
    assert strict < standard < relaxed
    every = _pairs(0.01, top_n=16)
    for left in range(len(_LEFT)):
        values = [round(similarity, 6) for (index, _), similarity in every.items() if index == left]
        assert values, f"the stem {_LEFT[left]!r} has no value"
        assert max(values.count(value) for value in values) <= 5, f"the stem {_LEFT[left]!r} has a tie over 5 names"


@pytest.mark.parametrize("threshold", [0.4, 0.3, 0.25])
def test_top_pairs_finds_the_recorded_pairs(threshold: float) -> None:
    found, recorded = _pairs(threshold), _PAIRS[threshold]
    assert set(found) == set(recorded)
    for key, similarity in recorded.items():
        assert found[key] == pytest.approx(similarity, abs=1e-6, rel=0), key  # pyright: ignore[reportUnknownMemberType]


def test_the_record_set_reaches_each_layer() -> None:
    assert {row[3] for row in _candidates("player")} == {1, 2, 3}
    assert {row[3] for row in _candidates("match")} == {1, 2, 3}
    assert {row[3] for row in _candidates("competition")} == {1, 2}
    assert any(row[5] is not None for row in _candidates("team"))


@pytest.mark.parametrize("entity", ["team", "competition", "player", "match"])
def test_the_candidate_functions_give_the_recorded_lists(entity: Entity) -> None:
    assert _candidates(entity) == _CANDIDATES[entity]
