"""Replay mode: publish a Parquet snapshot archive to Kafka as if it were live.

    python -m vs_producer.replay --src /data/sample --speed 600

Snapshots are sent in time order; the wait between two snapshots is the real gap
divided by --speed (capped by --max-sleep), so 10 minutes of history take one
second at speed 600. Event timestamps are kept as they are: Spark works in event
time, so windows and watermarks behave exactly as they did on the original day.
"""

from __future__ import annotations

import argparse
import logging
import time
from pathlib import Path

import pandas as pd

from vs_producer.archive import EVENT_COLUMNS, ODDS_COLUMNS, iter_snapshots, to_records
from vs_producer.config import TOPIC_EVENTS, TOPIC_ODDS, LeagueFilter, tracked_leagues, tracked_markets
from vs_producer.kafka_io import make_producer, send_all, wait_for_kafka
from vs_producer.nesine import odds_key

log = logging.getLogger("replay")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--src", type=Path, required=True)
    parser.add_argument("--speed", type=float, default=600.0)
    parser.add_argument("--max-sleep", type=float, default=5.0)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    markets = tracked_markets()
    leagues = LeagueFilter(tracked_leagues())
    if leagues.leagues:
        log.info("tracking %d leagues: %s", len(leagues.leagues), ", ".join(sorted(leagues.leagues)))
    wait_for_kafka()
    producer = make_producer()
    prev = None
    total = 0
    for snap, odds, events in iter_snapshots(args.src):
        now = pd.to_datetime(snap, format="%Y/%m/%d/%H%M")
        if prev is not None:
            gap = (now - prev).total_seconds() / max(args.speed, 1e-9)
            time.sleep(min(max(gap, 0.0), args.max_sleep))
        prev = now
        if not odds.empty:
            odds = odds[odds["mtid"].isin(markets)]
        event_recs = leagues.events(to_records(events, EVENT_COLUMNS))
        odds_recs = leagues.odds(to_records(odds, ODDS_COLUMNS))
        n_ev = send_all(producer, TOPIC_EVENTS, event_recs, key=lambda r: str(r["event_id"]))
        n_odds = send_all(producer, TOPIC_ODDS, odds_recs, key=odds_key)
        total += n_odds
        log.info("%s: %d events, %d odds rows (total %d)", snap, n_ev, n_odds, total)
    log.info("replay finished: %d odds rows", total)


if __name__ == "__main__":
    main()
