from datetime import datetime, timezone

from vs_producer.nesine import changed_only, odds_key, parse_bulletin

TS = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def bulletin():
    return {
        "sg": {
            "LA": [{"LID": 5, "N": "Süper Lig", "CC": "TR"}],
            "EA": [
                {
                    "TYPE": 1, "C": "111", "HN": "Ev", "AN": "Deplasman", "LC": 5, "ESD": 1764600000000,
                    "MA": [
                        {"ID": 900, "MTID": 1, "SOV": 0, "OCA": [{"N": 1, "O": 2.1}, {"N": 2, "O": 3.2}, {"N": 3, "O": 3.4}]},
                        {"ID": 901, "MTID": 12, "SOV": 2.5, "OCA": [{"N": 1, "O": 1.9}, {"N": 2, "O": 1.8}]},
                        {"ID": 902, "MTID": 5, "OCA": [{"N": 1, "O": 4.0}]},
                        {"ID": 903, "MTID": 1, "OCA": [{"N": 1}]},  # no price -> skipped
                    ],
                },
                {"TYPE": 2, "C": "222", "HN": "Basket A", "AN": "Basket B", "MA": []},  # not football
                {"TYPE": 1, "C": "333", "HN": "", "AN": "X", "MA": []},                 # missing team
            ],
        }
    }


def test_parse_keeps_football_and_tracked_markets():
    events, odds = parse_bulletin(bulletin(), TS, frozenset({1, 12}))
    assert [e["event_id"] for e in events] == [111]
    assert events[0]["league_name"] == "Süper Lig"
    assert events[0]["kickoff"].endswith("Z")
    assert {(o["mtid"], o["outcome_no"]) for o in odds} == {(1, 1), (1, 2), (1, 3), (12, 1), (12, 2)}
    assert all(o["snapshot_ts"] == "2026-12-01T12:00:00Z" for o in odds)


def test_parse_without_filter_keeps_every_market():
    _, odds = parse_bulletin(bulletin(), TS, None)
    assert len(odds) == 6


def test_changed_only_filters_repeats():
    _, odds = parse_bulletin(bulletin(), TS, frozenset({1}))
    last = {}
    assert len(changed_only(odds, last)) == 3
    assert changed_only(odds, last) == []
    odds[0]["odds"] = 2.0
    out = changed_only(odds, last)
    assert len(out) == 1 and odds_key(out[0]) == "111:900:1"
