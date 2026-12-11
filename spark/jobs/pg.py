"""PostgreSQL writes for the serving layer (called from foreachBatch on the driver).

All statements are idempotent so a re-run micro-batch never duplicates rows.
"""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


def _dsn() -> str:
    return (f"host={os.getenv('PG_HOST', 'localhost')} port={os.getenv('PG_PORT', '5432')} "
            f"dbname={os.getenv('POSTGRES_DB', 'verisantra')} user={os.getenv('POSTGRES_USER', 'verisantra')} "
            f"password={os.getenv('POSTGRES_PASSWORD', 'verisantra')}")


@contextmanager
def connect() -> Iterator[psycopg2.extensions.connection]:
    conn = psycopg2.connect(_dsn())
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def wait_for_db(attempts: int = 60) -> None:
    for _ in range(attempts):
        try:
            with connect():
                return
        except psycopg2.OperationalError:
            time.sleep(2)
    raise RuntimeError("PostgreSQL not reachable")


def _ts(v):
    """pandas Timestamp (naive = UTC, Spark session time zone) -> aware datetime."""
    if v is None or pd.isna(v):
        return None
    ts = pd.Timestamp(v)
    return (ts.tz_localize("UTC") if ts.tzinfo is None else ts).to_pydatetime()


def _num(v):
    return None if v is None or pd.isna(v) else float(v)


def upsert_events(pdf: pd.DataFrame) -> None:
    now = datetime.now(timezone.utc)
    rows = [(int(r.event_id), _ts(r.kickoff), int(r.league_id or 0), r.league_name, r.country, r.home, r.away, now)
            for r in pdf.itertuples(index=False)]
    with connect() as conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO events (event_id, kickoff, league_id, league_name, country, home, away, updated_at)
            VALUES %s
            ON CONFLICT (event_id) DO UPDATE SET
              kickoff = EXCLUDED.kickoff, league_id = EXCLUDED.league_id, league_name = EXCLUDED.league_name,
              country = EXCLUDED.country, home = EXCLUDED.home, away = EXCLUDED.away,
              updated_at = EXCLUDED.updated_at""", rows)


def write_changes(pdf: pd.DataFrame) -> None:
    """odds_latest (upsert, newest wins), odds_movements and alerts (insert once)."""
    latest = pdf.sort_values("snapshot_ts").drop_duplicates(["event_id", "market_id", "outcome_no"], keep="last")
    latest_rows = [(int(r.event_id), int(r.market_id), int(r.outcome_no), int(r.mtid), _num(r.sov),
                    float(r.open_odds), float(r.odds), float(r.pct_from_open), float(r.pp_from_open),
                    int(r.n_changes), _ts(r.snapshot_ts))
                   for r in latest.itertuples(index=False)]
    # every emitted row, the opening price included (prev_odds NULL), so charts start at the open
    move_rows = [(_ts(r.snapshot_ts), int(r.event_id), int(r.market_id), int(r.outcome_no), int(r.mtid),
                  _num(r.prev_odds), float(r.odds), _num(r.pct_change), float(r.pct_from_open),
                  _num(r.pp_change), float(r.pp_from_open))
                 for r in pdf.itertuples(index=False)]
    alerts = pdf[pdf["alert_kind"].notna()]
    alert_rows = [(_ts(r.snapshot_ts), int(r.event_id), int(r.market_id), int(r.outcome_no), int(r.mtid),
                   r.alert_kind, _num(r.prev_odds), float(r.odds), float(r.open_odds), _num(r.pct_change),
                   float(r.pct_from_open), _num(r.pp_change), float(r.pp_from_open))
                  for r in alerts.itertuples(index=False)]

    with connect() as conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO odds_latest (event_id, market_id, outcome_no, mtid, sov, open_odds, odds,
                                     pct_from_open, pp_from_open, n_changes, updated_at)
            VALUES %s
            ON CONFLICT (event_id, market_id, outcome_no) DO UPDATE SET
              odds = EXCLUDED.odds, pct_from_open = EXCLUDED.pct_from_open, pp_from_open = EXCLUDED.pp_from_open,
              n_changes = EXCLUDED.n_changes, updated_at = EXCLUDED.updated_at
            WHERE odds_latest.updated_at <= EXCLUDED.updated_at""", latest_rows)
        if move_rows:
            execute_values(cur, """
                INSERT INTO odds_movements (snapshot_ts, event_id, market_id, outcome_no, mtid,
                                            prev_odds, odds, pct_change, pct_from_open, pp_change, pp_from_open)
                VALUES %s ON CONFLICT DO NOTHING""", move_rows)
        if alert_rows:
            execute_values(cur, """
                INSERT INTO alerts (snapshot_ts, event_id, market_id, outcome_no, mtid, kind,
                                    prev_odds, odds, open_odds, pct_change, pct_from_open, pp_change, pp_from_open)
                VALUES %s ON CONFLICT DO NOTHING""", alert_rows)


def upsert_activity(pdf: pd.DataFrame) -> None:
    rows = [(_ts(r.window_start), _ts(r.window_end), int(r.mtid), int(r.n_changes), int(r.n_events),
             _num(r.avg_abs_change), int(r.n_shortening), int(r.n_drifting))
            for r in pdf.itertuples(index=False)]
    with connect() as conn, conn.cursor() as cur:
        execute_values(cur, """
            INSERT INTO market_activity (window_start, window_end, mtid, n_changes, n_events,
                                         avg_abs_change, n_shortening, n_drifting)
            VALUES %s
            ON CONFLICT (window_start, mtid) DO UPDATE SET
              n_changes = EXCLUDED.n_changes, n_events = EXCLUDED.n_events,
              avg_abs_change = EXCLUDED.avg_abs_change, n_shortening = EXCLUDED.n_shortening,
              n_drifting = EXCLUDED.n_drifting""", rows)
