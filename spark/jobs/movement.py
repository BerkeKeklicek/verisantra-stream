"""Odds movement detection for one outcome (pure pandas, no Spark needed).

Spark groups the stream by (event_id, market_id, outcome_no) and calls
`process_group` with the new rows of that outcome plus the state it kept from
earlier micro-batches. This module holds that logic so it can be unit-tested
without a cluster.

State per outcome (a plain tuple, as Spark stores it):
    (open_odds, last_odds, last_ts_ms, n_changes, drift_alerted)

For every row whose price differs from the last known price one output row is
emitted. The first row of an outcome is emitted as well (prev_odds = None), so
the serving table knows the opening price.

Alerts are measured in implied-probability points (100 / odds), not in percent
of the price. A long shot going from 15.00 to 17.00 is a 13 % price change but
less than one point of probability; a favourite going from 1.35 to 1.55 is a
15 % change and almost ten points. Points rank moves by how much the market's
opinion actually changed.
    step  : one change of at least `step_pp` points
    drift : at least `drift_pp` points away from the opening price
            (fires once per outcome, the first time it crosses)
"""

from __future__ import annotations

from typing import List, Optional, Tuple

import pandas as pd

State = Tuple[float, float, int, int, bool]

# Nesine shows 1.00 while a market is suspended (goal scored elsewhere, team news, limits).
# It is not a price: rows below this are skipped and leave the state untouched.
MIN_VALID_ODDS = 1.01

OUTPUT_COLUMNS = [
    "snapshot_ts", "event_id", "market_id", "mtid", "sov", "outcome_no",
    "prev_odds", "odds", "open_odds", "pct_change", "pct_from_open",
    "pp_change", "pp_from_open", "n_changes", "alert_kind",
]


def _ts_ms(ts) -> int:
    return int(pd.Timestamp(ts).value // 1_000_000)


def prob_points(odds: float) -> float:
    """Implied probability in percent points (bookmaker margin included)."""
    return 100.0 / odds


def process_group(
    rows: pd.DataFrame,
    state: Optional[State],
    step_pp: float = 5.0,
    drift_pp: float = 8.0,
) -> Tuple[pd.DataFrame, Optional[State]]:
    """Apply new rows of ONE outcome to its state. Returns (emitted rows, new state)."""
    if rows.empty:
        return pd.DataFrame(columns=OUTPUT_COLUMNS), state

    rows = rows.sort_values("snapshot_ts", kind="stable")
    if state is not None:
        open_odds, last_odds, last_ts, n_changes, drift_alerted = state
    else:
        open_odds, last_odds, last_ts, n_changes, drift_alerted = None, None, None, 0, False

    out: List[dict] = []
    for row in rows.itertuples(index=False):
        ts_ms = _ts_ms(row.snapshot_ts)
        if last_ts is not None and ts_ms < last_ts:
            continue  # older than what we already know: late duplicate, ignore
        odds = float(row.odds)
        if odds < MIN_VALID_ODDS:
            continue  # suspended market, not a price
        if last_odds is not None and odds == last_odds:
            last_ts = ts_ms
            continue

        prev = last_odds
        if open_odds is None:
            open_odds = odds
        else:
            n_changes += 1
        pct_change = None if prev is None else round((odds / prev - 1) * 100, 2)
        pct_from_open = round((odds / open_odds - 1) * 100, 2)
        # positive points = the market now thinks this outcome is MORE likely (price shortened)
        pp_change = None if prev is None else round(prob_points(odds) - prob_points(prev), 2)
        pp_from_open = round(prob_points(odds) - prob_points(open_odds), 2)

        kinds = []
        if pp_change is not None and abs(pp_change) >= step_pp:
            kinds.append("step")
        if not drift_alerted and abs(pp_from_open) >= drift_pp:
            kinds.append("drift")
            drift_alerted = True

        out.append(
            {
                "snapshot_ts": row.snapshot_ts,
                "event_id": int(row.event_id),
                "market_id": int(row.market_id),
                "mtid": int(row.mtid),
                "sov": float(row.sov),
                "outcome_no": int(row.outcome_no),
                "prev_odds": prev,
                "odds": odds,
                "open_odds": open_odds,
                "pct_change": pct_change,
                "pct_from_open": pct_from_open,
                "pp_change": pp_change,
                "pp_from_open": pp_from_open,
                "n_changes": n_changes,
                "alert_kind": ",".join(kinds) if kinds else None,
            }
        )
        last_odds, last_ts = odds, ts_ms

    new_state: Optional[State] = None
    if open_odds is not None:
        new_state = (float(open_odds), float(last_odds), int(last_ts), int(n_changes), bool(drift_alerted))
    return pd.DataFrame(out, columns=OUTPUT_COLUMNS), new_state
