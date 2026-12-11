"""Live mode: poll the Nesine pre-match bulletin and publish changes to Kafka.

    python -m vs_producer.live            # loop forever, every POLL_SECONDS
    python -m vs_producer.live --once     # one poll (handy for testing)
"""

from __future__ import annotations

import argparse
import logging
import time
from datetime import datetime, timezone
from typing import Dict

from vs_producer.config import TOPIC_EVENTS, TOPIC_ODDS, LeagueFilter, env_int, tracked_leagues, tracked_markets
from vs_producer.kafka_io import make_producer, send_all, wait_for_kafka
from vs_producer.nesine import changed_only, fetch_bulletin, odds_key, parse_bulletin

log = logging.getLogger("live")
MIN_POLL_SECONDS = 60


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    interval = max(MIN_POLL_SECONDS, env_int("POLL_SECONDS", 120))
    markets = tracked_markets()
    leagues = LeagueFilter(tracked_leagues())
    wait_for_kafka()
    producer = make_producer()
    last_odds: Dict[str, float] = {}
    last_events: Dict[int, dict] = {}

    while True:
        started = time.monotonic()
        try:
            now = datetime.now(timezone.utc)
            events, odds = parse_bulletin(fetch_bulletin(), now, markets)
            events = leagues.events(events)
            odds = leagues.odds(odds)
            new_odds = changed_only(odds, last_odds)
            new_events = []
            for ev in events:
                tracked = {k: v for k, v in ev.items() if k != "snapshot_ts"}
                if last_events.get(ev["event_id"]) != tracked:
                    last_events[ev["event_id"]] = tracked
                    new_events.append(ev)
            send_all(producer, TOPIC_EVENTS, new_events, key=lambda r: str(r["event_id"]))
            send_all(producer, TOPIC_ODDS, new_odds, key=odds_key)
            log.info("poll: %d events, %d odds rows -> sent %d events, %d odds changes",
                     len(events), len(odds), len(new_events), len(new_odds))
        except Exception:  # noqa: BLE001 - keep polling through network hiccups
            log.exception("poll failed, retrying next round")
        if args.once:
            break
        time.sleep(max(0.0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
