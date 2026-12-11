"""Nesine (İddaa) pre-match bulletin: download and flatten into Kafka-ready records.

The bulletin is one large JSON document (`sg.EA` = events, `sg.LA` = leagues).
Every football event becomes one `events.raw` record and every outcome of a
tracked market becomes one `odds.raw` record. The record layout matches the
Parquet archive format, so live data and replayed archives look the same
downstream.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, FrozenSet, Iterable, List, Optional, Tuple

import requests

BULLETIN_URL = "https://cdnbulten.nesine.com/api/bulten/getprebultenfull"
REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "tr-TR,tr;q=0.9",
    "Referer": "https://www.nesine.com/iddaa",
}
FOOTBALL_TYPE = 1

Record = Dict[str, Any]


def fetch_bulletin(timeout: int = 30) -> Dict[str, Any]:
    response = requests.get(BULLETIN_URL, headers=REQUEST_HEADERS, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    if "sg" not in payload or "EA" not in payload["sg"]:
        raise ValueError("Unexpected bulletin structure (missing sg.EA)")
    return payload


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_bulletin(
    payload: Dict[str, Any],
    snapshot_ts: datetime,
    markets: Optional[FrozenSet[int]] = None,
) -> Tuple[List[Record], List[Record]]:
    """Flatten football events into (event records, odds records).

    `markets` limits odds to these market type ids; None keeps every market.
    """
    sg = payload["sg"]
    leagues = {lg.get("LID"): lg for lg in sg.get("LA", [])}
    ts = iso(snapshot_ts)
    events: List[Record] = []
    odds: List[Record] = []

    for ev in sg.get("EA", []):
        if ev.get("TYPE") != FOOTBALL_TYPE or not ev.get("HN") or not ev.get("AN"):
            continue
        event_id = int(ev["C"])
        league = leagues.get(ev.get("LC"), {})
        kickoff = datetime.fromtimestamp(int(ev["ESD"]) / 1000, tz=timezone.utc)
        events.append(
            {
                "snapshot_ts": ts,
                "event_id": event_id,
                "kickoff": iso(kickoff),
                "league_id": int(ev.get("LC") or 0),
                "league_name": str(league.get("N", "")),
                "country": str(league.get("CC", "")),
                "home": str(ev["HN"]),
                "away": str(ev["AN"]),
            }
        )
        for market in ev.get("MA", []):
            if market.get("ID") is None:
                continue
            mtid = int(market.get("MTID") or 0)
            if markets is not None and mtid not in markets:
                continue
            for outcome in market.get("OCA", []):
                if outcome.get("O") is None:
                    continue
                odds.append(
                    {
                        "snapshot_ts": ts,
                        "event_id": event_id,
                        "market_id": int(market["ID"]),
                        "mtid": mtid,
                        "sov": float(market.get("SOV") or 0.0),
                        "outcome_no": int(outcome.get("N") or 0),
                        "odds": float(outcome["O"]),
                    }
                )
    return events, odds


def odds_key(rec: Record) -> str:
    """Kafka key: one outcome's history always goes to the same partition, in order."""
    return f"{rec['event_id']}:{rec['market_id']}:{rec['outcome_no']}"


def changed_only(records: Iterable[Record], last: Dict[str, float]) -> List[Record]:
    """Drop odds rows whose price did not change since the last poll (updates `last`).

    The live producer sends the full bulletin every few minutes; nearly all of it
    is unchanged. Filtering here keeps Kafka traffic small. Spark still does its own
    change detection, so a restart of the producer (empty `last`) is harmless.
    """
    out: List[Record] = []
    for rec in records:
        key = odds_key(rec)
        if last.get(key) != rec["odds"]:
            last[key] = rec["odds"]
            out.append(rec)
    return out
