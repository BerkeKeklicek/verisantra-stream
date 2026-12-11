"""Settings read from the environment (see .env.example)."""

from __future__ import annotations

import os
from typing import FrozenSet


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


def tracked_markets() -> FrozenSet[int]:
    """Nesine market type ids (MTID) to publish. Default: 1X2 and 2,5 goals over/under."""
    raw = os.getenv("MARKETS", "1,12")
    return frozenset(int(x) for x in raw.split(",") if x.strip())


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC_ODDS = "odds.raw"
TOPIC_EVENTS = "events.raw"
