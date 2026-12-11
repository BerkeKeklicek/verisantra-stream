"""Read/write the Parquet snapshot archive layout.

    <root>/odds/YYYY/MM/DD/HHMM.parquet     odds rows that changed in that snapshot
    <root>/events/YYYY/MM/DD/HHMM.parquet   event metadata that changed in that snapshot

This is the same layout the VeriSantra odds archiver writes, so an existing
archive can be replayed directly. The sample generator writes it too.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path
from typing import Dict, Iterator, List, Tuple

import pandas as pd

ODDS_COLUMNS = ["snapshot_ts", "event_id", "market_id", "mtid", "sov", "outcome_no", "odds"]
EVENT_COLUMNS = ["snapshot_ts", "event_id", "kickoff", "league_id", "league_name", "country", "home", "away"]


def snapshot_path(base: Path, ts: datetime) -> Path:
    return base / f"{ts:%Y}" / f"{ts:%m}" / f"{ts:%d}" / f"{ts:%H%M}.parquet"


def write_snapshot(root: Path, ts: datetime, odds: pd.DataFrame, events: pd.DataFrame) -> None:
    for name, df in (("odds", odds), ("events", events)):
        if df.empty:
            continue
        path = snapshot_path(root / name, ts)
        path.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(path, index=False, compression="zstd")


def _files(base: Path) -> Dict[str, Path]:
    """Snapshot files keyed by their 'YYYY/MM/DD/HHMM' id."""
    if not base.exists():
        return {}
    return {p.relative_to(base).with_suffix("").as_posix(): p for p in base.glob("*/*/*/*.parquet")}


def iter_snapshots(root: Path) -> Iterator[Tuple[str, pd.DataFrame, pd.DataFrame]]:
    """Yield (snapshot id, odds df, events df) in time order."""
    odds_files = _files(root / "odds")
    event_files = _files(root / "events")
    empty_odds = pd.DataFrame(columns=ODDS_COLUMNS)
    empty_events = pd.DataFrame(columns=EVENT_COLUMNS)
    for snap in sorted(set(odds_files) | set(event_files)):
        odds = pd.read_parquet(odds_files[snap]) if snap in odds_files else empty_odds
        events = pd.read_parquet(event_files[snap]) if snap in event_files else empty_events
        yield snap, odds, events


def to_records(df: pd.DataFrame, columns: List[str]) -> List[dict]:
    """DataFrame -> JSON-ready dicts (timestamps as ISO-8601 UTC strings)."""
    if df.empty:
        return []
    out = df[[c for c in columns if c in df.columns]].copy()
    for col in ("snapshot_ts", "kickoff"):
        if col in out.columns:
            ts = pd.to_datetime(out[col], utc=True)
            out[col] = ts.dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return out.to_dict(orient="records")
