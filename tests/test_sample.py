import pandas as pd

from movement import process_group
from vs_producer.archive import EVENT_COLUMNS, ODDS_COLUMNS, iter_snapshots, to_records
from vs_producer.sample import generate, poisson_1x2


def test_poisson_probabilities_sum_to_one():
    h, d, a, over = poisson_1x2(0.4, 2.6)
    assert abs(h + d + a - 1) < 1e-6
    assert h > a and 0 < over < 1


def test_sample_roundtrip_and_alerts(tmp_path):
    stats = generate(tmp_path, days=1, seed=1)
    assert stats["matches"] == 15 and stats["odds_rows"] > 0

    snaps = list(iter_snapshots(tmp_path))
    assert [s for s, _, _ in snaps] == sorted(s for s, _, _ in snaps)
    odds = pd.concat([o for _, o, _ in snaps if not o.empty], ignore_index=True)
    events = pd.concat([e for _, _, e in snaps if not e.empty], ignore_index=True)
    assert events["event_id"].is_unique and len(events) == 15
    assert set(odds["mtid"]) == {1, 12}

    rec = to_records(odds.head(1), ODDS_COLUMNS)[0]
    assert rec["snapshot_ts"].endswith("Z") and set(rec) == set(ODDS_COLUMNS)
    assert set(to_records(events.head(1), EVENT_COLUMNS)[0]) == set(EVENT_COLUMNS)

    # the planted news shocks must show up as alerts
    n_alerts = 0
    for _, grp in odds.groupby(["event_id", "market_id", "outcome_no"]):
        out, _ = process_group(grp, None)
        n_alerts += int(out["alert_kind"].notna().sum())
    assert n_alerts > 0
