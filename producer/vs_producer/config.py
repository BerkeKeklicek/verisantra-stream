"""Settings read from the environment (see .env.example)."""

from __future__ import annotations

import os
from typing import FrozenSet, Iterable, List, Optional, Set


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def tracked_markets() -> FrozenSet[int]:
    """Nesine market type ids (MTID) to publish. Default: 1X2 and 2,5 goals over/under."""
    raw = os.getenv("MARKETS", "1,12")
    return frozenset(int(x) for x in raw.split(",") if x.strip())


def tracked_leagues() -> Optional[FrozenSet[str]]:
    """League names to publish, separated by '|' (names may contain commas). None = all leagues."""
    raw = os.getenv("LEAGUES", "")
    names = frozenset(x.strip().casefold() for x in raw.split("|") if x.strip())
    return names or None


class LeagueFilter:
    """Keeps only events of the tracked leagues, and odds of those events.

    Events reach the producer before (or together with) their odds, so the filter
    remembers which event ids belong to a tracked league and lets their odds through.
    """

    def __init__(self, leagues: Optional[FrozenSet[str]]):
        self.leagues = leagues
        self.allowed: Set[int] = set()

    def events(self, records: Iterable[dict]) -> List[dict]:
        records = list(records)
        if self.leagues is None:
            return records
        out = [r for r in records if str(r.get("league_name", "")).strip().casefold() in self.leagues]
        self.allowed.update(int(r["event_id"]) for r in out)
        return out

    def odds(self, records: Iterable[dict]) -> List[dict]:
        records = list(records)
        if self.leagues is None:
            return records
        return [r for r in records if int(r["event_id"]) in self.allowed]


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC_ODDS = "odds.raw"
TOPIC_EVENTS = "events.raw"
