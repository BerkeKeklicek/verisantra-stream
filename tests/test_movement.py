import pandas as pd

from movement import process_group


def rows(*points):
    """points: (minute, odds)"""
    base = pd.Timestamp("2026-12-01 10:00")
    return pd.DataFrame(
        [{"snapshot_ts": base + pd.Timedelta(minutes=m), "event_id": 1, "market_id": 10, "mtid": 1,
          "sov": 0.0, "outcome_no": 1, "odds": o} for m, o in points]
    )


def test_first_row_is_opening_price():
    out, state = process_group(rows((0, 2.00)), None)
    assert len(out) == 1
    assert pd.isna(out.iloc[0]["prev_odds"]) and out.iloc[0]["open_odds"] == 2.0
    assert state[0] == 2.0 and state[1] == 2.0 and state[3] == 0


def test_unchanged_prices_are_dropped_and_changes_counted():
    out, state = process_group(rows((0, 2.00), (10, 2.00), (20, 1.95), (30, 1.95)), None)
    assert list(out["odds"]) == [2.00, 1.95]
    assert out.iloc[1]["pct_change"] == -2.5
    assert state[3] == 1


def test_state_carries_across_batches():
    _, state = process_group(rows((0, 2.00)), None)
    out, state = process_group(rows((10, 2.00), (20, 1.80)), state)
    assert len(out) == 1
    r = out.iloc[0]
    assert r["prev_odds"] == 2.0 and r["open_odds"] == 2.0 and r["pct_from_open"] == -10.0


def test_step_alert_on_big_single_move():
    out, _ = process_group(rows((0, 2.00), (10, 1.80)), None, step_pct=8, drift_pct=50)
    assert out.iloc[1]["alert_kind"] == "step"


def test_drift_alert_fires_once():
    out, state = process_group(rows((0, 2.00), (10, 1.90), (20, 1.80), (30, 1.68), (40, 1.60)), None,
                               step_pct=50, drift_pct=15)
    assert list(out["alert_kind"].fillna("")) == ["", "", "", "drift", ""]
    assert state[4] is True
    out2, _ = process_group(rows((50, 1.50)), state, step_pct=50, drift_pct=15)
    assert out2.iloc[0]["alert_kind"] is None


def test_late_rows_are_ignored():
    _, state = process_group(rows((30, 2.00)), None)
    out, _ = process_group(rows((10, 1.50)), state)
    assert out.empty
