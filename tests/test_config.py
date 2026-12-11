from vs_producer.config import LeagueFilter, tracked_leagues


def test_tracked_leagues_parsing(monkeypatch):
    monkeypatch.setenv("LEAGUES", " Türkiye Süper Ligi | İngiltere Ulusal Lig, Kuzey |")
    assert tracked_leagues() == frozenset({"türkiye süper ligi", "i̇ngiltere ulusal lig, kuzey"})
    monkeypatch.setenv("LEAGUES", "")
    assert tracked_leagues() is None


def test_league_filter_keeps_odds_of_tracked_events():
    f = LeagueFilter(frozenset({"türkiye süper ligi"}))
    events = [{"event_id": 1, "league_name": "Türkiye Süper Ligi"},
              {"event_id": 2, "league_name": "İspanya 3. Federasyon"}]
    assert [e["event_id"] for e in f.events(events)] == [1]
    odds = [{"event_id": 1, "odds": 2.0}, {"event_id": 2, "odds": 3.0}, {"event_id": 3, "odds": 4.0}]
    assert f.odds(odds) == [{"event_id": 1, "odds": 2.0}]
    # later snapshot: odds only, the event was announced earlier
    assert f.odds([{"event_id": 1, "odds": 1.9}]) == [{"event_id": 1, "odds": 1.9}]


def test_no_filter_passes_everything():
    f = LeagueFilter(None)
    rows = [{"event_id": 5, "league_name": "x"}]
    assert f.events(rows) == rows and f.odds(rows) == rows
