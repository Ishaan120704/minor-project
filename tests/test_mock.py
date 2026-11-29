import json

import pytest

from mock_match import make_match
from replay_cricsheet import parse_match_data

SEEDS = range(1, 31)


@pytest.mark.parametrize("seed", SEEDS)
def test_mock_match_is_valid_and_consistent(seed):
    match = make_match(seed)
    assert make_match(seed) == match  # deterministic
    events = list(parse_match_data(match, "m"))
    assert len({e["event_id"] for e in events}) == len(events)

    totals = {}
    for inn in (1, 2):
        evs = [e for e in events if e["innings_number"] == inn]
        legal = sum(1 for e in evs if not e["extras_wides"] and not e["extras_noballs"])
        wickets = sum(len(json.loads(e["wickets"])) for e in evs)
        assert legal <= 120 and wickets <= 10
        totals[inn] = (sum(e["total_runs"] for e in evs), wickets, legal)
        # runs add up per ball
        assert all(e["batter_runs"] + e["extra_runs"] == e["total_runs"] for e in evs)

    (s1, _, _), (s2, w2, b2) = totals[1], totals[2]
    out = match["info"]["outcome"]
    if s2 > s1:
        assert out["by"]["wickets"] == 10 - w2
    elif s1 > s2:
        assert out["by"]["runs"] == s1 - s2 and (w2 == 10 or b2 == 120)
    else:
        assert out == {"result": "tie"}


def test_mock_match_loads_into_views(db, load):
    match = make_match(7)
    load(match, match_id="mock_07")
    db.execute("SELECT innings_number, runs, wickets FROM innings_statistics ORDER BY 1")
    got = [(int(r), int(w)) for _, r, w in db.fetchall()]
    expected = []
    for inn in match["innings"]:
        ds = [d for o in inn["overs"] for d in o["deliveries"]]
        expected.append((sum(d["runs"]["total"] for d in ds), sum(len(d.get("wickets", [])) for d in ds)))
    assert got == expected
