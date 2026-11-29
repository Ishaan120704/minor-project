"""Generate fake T20 matches in Cricsheet JSON format (offline demo data).

    python3 producer/mock_match.py                    # data/mock_01.json .. mock_03.json
    python3 producer/mock_match.py --count 5 --out-dir data

Same seed gives the same match. Teams and players are fictional.
"""
import argparse
import json
import random
import string
from datetime import date, timedelta
from pathlib import Path

TEAMS = [
    "Mumbai Mavericks", "Delhi Dynamos", "Chennai Chargers",
    "Kolkata Knights", "Pune Panthers", "Jaipur Jaguars",
]
VENUES = ["Riverside Ground", "Harbour Oval", "Hilltop Stadium"]
SURNAMES = [
    "Sharma", "Verma", "Iyer", "Nair", "Reddy", "Gill", "Patel", "Singh", "Khan", "Das",
    "Mehta", "Joshi", "Rao", "Bose", "Menon", "Kapoor", "Chopra", "Malik", "Saini", "Yadav",
    "Thakur", "Pandey", "Bhatt", "Sethi", "Rana", "Arora", "Dutta", "Ghosh", "Kulkarni", "Naidu",
]
# (ball outcome, weight)
KINDS, WEIGHTS = zip(*[
    ("dot", 34), ("1", 30), ("2", 7), ("3", 1), ("4", 11), ("6", 5),
    ("wicket", 4.5), ("wide", 3), ("noball", 1), ("bye", 0.5), ("legbye", 1),
])
DISMISSALS = ["bowled", "caught", "lbw", "run out", "stumped"]
DISMISSAL_WEIGHTS = [30, 45, 12, 8, 5]


def play_innings(rng, batting, bowling, target=None):
    """Simulate one innings; returns (overs, runs, wickets)."""
    bowlers = bowling[-5:]  # 5 bowlers x 4 overs, never two overs in a row
    keeper = bowling[0]
    striker, non_striker, nxt = batting[0], batting[1], 2
    score = wickets = 0
    overs, finished = [], False

    for over_no in range(20):
        bowler = bowlers[over_no % 5]
        deliveries, legal = [], 0
        while legal < 6 and not finished:
            kind = rng.choices(KINDS, WEIGHTS)[0]
            runs = extras = 0
            extras_map = {}
            is_legal = True
            wicket = None

            if kind == "wide":
                extras, extras_map, is_legal = 1, {"wides": 1}, False
            elif kind == "noball":
                runs, extras, extras_map, is_legal = rng.choice([0, 0, 1, 4, 6]), 1, {"noballs": 1}, False
            elif kind in ("bye", "legbye"):
                extras = rng.randint(1, 2)
                extras_map = {kind + "s": extras}
            elif kind == "wicket":
                how = rng.choices(DISMISSALS, DISMISSAL_WEIGHTS)[0]
                out = non_striker if how == "run out" and rng.random() < 0.5 else striker
                fielders = {
                    "caught": [rng.choice([p for p in bowling if p != bowler])],
                    "stumped": [keeper],
                    "run out": [rng.choice(bowling)],
                }.get(how, [])
                wicket = {"player_out": out, "kind": how}
                if fielders:
                    wicket["fielders"] = [{"name": f} for f in fielders]
            else:
                runs = 0 if kind == "dot" else int(kind)

            delivery = {
                "batter": striker, "bowler": bowler, "non_striker": non_striker,
                "runs": {"batter": runs, "extras": extras, "total": runs + extras},
            }
            if extras_map:
                delivery["extras"] = extras_map
            if wicket:
                delivery["wickets"] = [wicket]
                wickets += 1
                replacement = batting[nxt] if nxt < 11 else None
                nxt += 1
                if wicket["player_out"] == striker:
                    striker = replacement
                else:
                    non_striker = replacement
            deliveries.append(delivery)
            score += runs + extras
            legal += is_legal

            if wickets == 10 or (target is not None and score > target):
                finished = True
            elif kind in ("bye", "legbye") and extras % 2 or runs % 2:
                striker, non_striker = non_striker, striker

        if deliveries:
            overs.append({"over": over_no, "deliveries": deliveries})
        if finished:
            break
        striker, non_striker = non_striker, striker  # end of over
    return overs, score, wickets


def make_match(seed):
    rng = random.Random(seed)
    team_a, team_b = rng.sample(TEAMS, 2)
    names = rng.sample(SURNAMES, 22)
    squads = {
        t: [f"{rng.choice(string.ascii_uppercase)} {n}" for n in names[i * 11:(i + 1) * 11]]
        for i, t in enumerate((team_a, team_b))
    }
    first, second = (team_a, team_b) if rng.random() < 0.5 else (team_b, team_a)

    overs1, s1, w1 = play_innings(rng, squads[first], squads[second])
    overs2, s2, w2 = play_innings(rng, squads[second], squads[first], target=s1)

    if s2 > s1:
        outcome = {"winner": second, "by": {"wickets": 10 - w2}}
    elif s1 > s2:
        outcome = {"winner": first, "by": {"runs": s1 - s2}}
    else:
        outcome = {"result": "tie"}

    return {
        "meta": {"data_version": "mock"},
        "info": {
            "balls_per_over": 6, "overs": 20, "match_type": "T20", "gender": "male",
            "teams": [team_a, team_b],
            "dates": [(date(2026, 1, 1) + timedelta(days=seed)).isoformat()],
            "venue": rng.choice(VENUES), "players": squads, "outcome": outcome,
        },
        "innings": [
            {"team": first, "overs": overs1},
            {"team": second, "overs": overs2},
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--first-seed", type=int, default=1)
    parser.add_argument("--out-dir", default="data")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    for i in range(args.count):
        seed = args.first_seed + i
        path = out_dir / f"mock_{seed:02d}.json"
        match = make_match(seed)
        path.write_text(json.dumps(match, indent=1), encoding="utf-8")
        print(f"wrote {path}: {match['info']['teams']} -> {match['info']['outcome']}")


if __name__ == "__main__":
    main()
