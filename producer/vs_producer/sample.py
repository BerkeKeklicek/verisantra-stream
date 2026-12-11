"""Synthetic sample archive, so the pipeline runs without any API or scraping.

    python -m vs_producer.sample --out data/sample

Fictional leagues and teams. Each match is listed 48 hours before kick-off and
priced every 10 minutes for 1X2 (MTID 1) and 2,5 goals over/under (MTID 12):
team strengths drift as a small random walk, a bookmaker margin is added, and
about one match in five gets a "news shock" (injury, line-up leak) that moves
the price sharply a few hours before kick-off. Only changed rows are written,
like the real archiver. Same seed -> same data.
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

from vs_producer.archive import EVENT_COLUMNS, ODDS_COLUMNS, write_snapshot

LEAGUES = {
    9001: ("Demo Süper Lig", "TR", ["Kuzey SK", "Güney FK", "Doğu Spor", "Batı Gücü", "Liman SK", "Dağ FK",
                                   "Ova Spor", "Nehir SK", "Ada FK", "Köprü Spor", "Yayla SK", "Körfez FK"]),
    9002: ("Demo Premier", "GB", ["Northfield", "Southport Town", "Eastbury", "Westham Rovers", "Kingsbridge",
                                 "Millbrook", "Ashford City", "Riverside", "Oakwood", "Stonegate"]),
    9003: ("Demo Liga", "ES", ["Real Montaña", "Atlético Costa", "Valle CF", "Sierra FC", "Puerto Unido",
                              "Río Verde", "Ciudad Alta", "Campo Real"]),
}
START = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
STEP = timedelta(minutes=10)
LISTED_BEFORE = timedelta(hours=48)
MARGIN_1X2 = 1.09
MARGIN_OU = 1.07
KICKOFF_SLOTS = [(15, 0), (17, 30), (20, 0)]


@dataclass
class Match:
    event_id: int
    league_id: int
    home: str
    away: str
    kickoff: datetime
    diff: float          # home strength minus away strength (goal-expectation units)
    total: float         # expected total goals
    shock_at: datetime | None
    shock_size: float


def poisson_1x2(diff: float, total: float) -> Tuple[float, float, float, float]:
    """Home/draw/away and P(over 2.5) from two independent Poisson goal counts."""
    lam_h = max(0.15, total / 2 + diff / 2)
    lam_a = max(0.15, total / 2 - diff / 2)
    ph = [math.exp(-lam_h) * lam_h**k / math.factorial(k) for k in range(11)]
    pa = [math.exp(-lam_a) * lam_a**k / math.factorial(k) for k in range(11)]
    home = sum(ph[i] * pa[j] for i in range(11) for j in range(11) if i > j)
    draw = sum(ph[i] * pa[i] for i in range(11))
    away = 1 - home - draw
    under = sum(ph[i] * pa[j] for i in range(11) for j in range(11) if i + j <= 2)
    return home, draw, away, 1 - under


def price(prob: float, margin: float) -> float:
    return round(max(1.01, 1 / (prob * margin)), 2)


def make_matches(rng: np.random.Generator, days: int) -> List[Match]:
    matches: List[Match] = []
    event_id = 3_000_000
    for day in range(2, 2 + days):
        for league_id, (_, _, teams) in LEAGUES.items():
            order = rng.permutation(len(teams))
            for k in range(len(teams) // 2):
                h, a = teams[order[2 * k]], teams[order[2 * k + 1]]
                hour, minute = KICKOFF_SLOTS[k % len(KICKOFF_SLOTS)]
                kickoff = START + timedelta(days=day, hours=hour, minutes=minute)
                shock = rng.random() < 0.2
                matches.append(
                    Match(
                        event_id=event_id,
                        league_id=league_id,
                        home=h,
                        away=a,
                        kickoff=kickoff,
                        diff=float(rng.normal(0.3, 0.7)),
                        total=float(rng.uniform(2.2, 3.2)),
                        shock_at=kickoff - timedelta(minutes=int(rng.integers(30, 360))) if shock else None,
                        shock_size=float(rng.choice([-1, 1]) * rng.uniform(0.45, 0.8)),
                    )
                )
                event_id += 1
    return matches


def generate(out: Path, days: int = 3, seed: int = 7) -> Dict[str, int]:
    rng = np.random.default_rng(seed)
    matches = make_matches(rng, days)
    end = max(m.kickoff for m in matches)
    last: Dict[Tuple[int, int, int], float] = {}
    listed: set[int] = set()
    n_odds = 0

    ts = min(m.kickoff for m in matches) - LISTED_BEFORE
    while ts <= end:
        odds_rows, event_rows = [], []
        for m in matches:
            if not (m.kickoff - LISTED_BEFORE <= ts < m.kickoff):
                continue
            if m.event_id not in listed:
                listed.add(m.event_id)
                name, country, _ = LEAGUES[m.league_id]
                event_rows.append([ts, m.event_id, m.kickoff, m.league_id, name, country, m.home, m.away])
            # slow drift; the bookmaker only re-prices now and then
            m.diff += float(rng.normal(0, 0.012))
            m.total += float(rng.normal(0, 0.006))
            if m.shock_at is not None and m.shock_at <= ts:
                m.diff += m.shock_size
                m.shock_at = None
            if rng.random() > 0.35:
                continue
            home, draw, away, over = poisson_1x2(m.diff, m.total)
            prices = {
                (1, 1): price(home, MARGIN_1X2), (1, 2): price(draw, MARGIN_1X2), (1, 3): price(away, MARGIN_1X2),
                (12, 1): price(1 - over, MARGIN_OU), (12, 2): price(over, MARGIN_OU),
            }
            for (mtid, outcome_no), odd in prices.items():
                market_id = m.event_id * 100 + mtid
                key = (m.event_id, market_id, outcome_no)
                if last.get(key) != odd:
                    last[key] = odd
                    odds_rows.append([ts, m.event_id, market_id, mtid, 2.5 if mtid == 12 else 0.0, outcome_no, odd])
        odds_df = pd.DataFrame(odds_rows, columns=ODDS_COLUMNS)
        events_df = pd.DataFrame(event_rows, columns=EVENT_COLUMNS)
        for df, cols in ((odds_df, ["snapshot_ts"]), (events_df, ["snapshot_ts", "kickoff"])):
            for c in cols:
                df[c] = pd.to_datetime(df[c], utc=True)
        write_snapshot(out, ts, odds_df, events_df)
        n_odds += len(odds_df)
        ts += STEP
    return {"matches": len(matches), "odds_rows": n_odds}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--force", action="store_true", help="regenerate even if the folder has data")
    args = parser.parse_args()
    if (args.out / "odds").exists() and not args.force:
        print(f"sample already at {args.out}, skipping (use --force to regenerate)")
        return
    stats = generate(args.out, args.days, args.seed)
    print(f"sample written to {args.out}: {stats['matches']} matches, {stats['odds_rows']} odds rows")


if __name__ == "__main__":
    main()
