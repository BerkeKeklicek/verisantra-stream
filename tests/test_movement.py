import pandas as pd
import pytest

from movement import process_group, prob_points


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
    assert out.iloc[0]["pp_from_open"] == 0
    assert state[0] == 2.0 and state[1] == 2.0 and state[3] == 0


def test_unchanged_prices_are_dropped_and_changes_counted():
    out, state = process_group(rows((0, 2.00), (10, 2.00), (20, 1.95), (30, 1.95)), None)
    assert list(out["odds"]) == [2.00, 1.95]
    assert out.iloc[1]["pct_change"] == -2.5
    assert out.iloc[1]["pp_change"] == pytest.approx(1.28, abs=0.01)   # 51.28 - 50.00
    assert state[3] == 1


def test_state_carries_across_batches():
    _, state = process_group(rows((0, 2.00)), None)
    out, state = process_group(rows((10, 2.00), (20, 1.80)), state)
    assert len(out) == 1
    r = out.iloc[0]
    assert r["prev_odds"] == 2.0 and r["open_odds"] == 2.0 and r["pct_from_open"] == -10.0
    assert r["pp_from_open"] == pytest.approx(5.56, abs=0.01)


def test_step_alert_on_big_probability_move():
    out, _ = process_group(rows((0, 2.00), (10, 1.80)), None, step_pp=5, drift_pp=50)
    assert out.iloc[1]["alert_kind"] == "step"


def test_long_shot_price_jump_is_not_an_alert():
    # 15.00 -> 17.00 is +13 % in price but under one point of probability
    out, _ = process_group(rows((0, 15.0), (10, 17.0)), None, step_pp=5, drift_pp=8)
    assert out.iloc[1]["pct_change"] > 13
    assert abs(out.iloc[1]["pp_change"]) < 1
    assert out["alert_kind"].isna().all()


def test_favourite_move_is_an_alert():
    # 1.35 -> 1.55 (the Leipzig - Mainz case): about -9.6 points
    out, _ = process_group(rows((0, 1.35), (10, 1.55)), None, step_pp=5, drift_pp=8)
    assert out.iloc[1]["pp_change"] == pytest.approx(prob_points(1.55) - prob_points(1.35), abs=0.01)
    assert out.iloc[1]["alert_kind"] == "step,drift"


def test_drift_alert_fires_once():
    # 50.0 -> 52.6 -> 55.6 -> 58.8 -> 62.5 points: crosses 8 points at the 4th price
    out, state = process_group(rows((0, 2.00), (10, 1.90), (20, 1.80), (30, 1.70), (40, 1.60)), None,
                               step_pp=50, drift_pp=8)
    assert list(out["alert_kind"].fillna("")) == ["", "", "", "drift", ""]
    assert state[4] is True
    out2, _ = process_group(rows((50, 1.50)), state, step_pp=50, drift_pp=8)
    assert out2.iloc[0]["alert_kind"] is None


def test_suspended_market_is_not_a_price():
    # 1.09 -> 1.00 (suspended) -> 1.08: one real change of 1.09 -> 1.08, no alert
    out, state = process_group(rows((0, 1.09), (10, 1.00), (20, 1.08)), None, step_pp=5, drift_pp=8)
    assert list(out["odds"]) == [1.09, 1.08]
    assert out["alert_kind"].isna().all()
    _, state2 = process_group(rows((30, 1.00)), state)
    assert state2 == state


def test_late_rows_are_ignored():
    _, state = process_group(rows((30, 2.00)), None)
    out, _ = process_group(rows((10, 1.50)), state)
    assert out.empty
