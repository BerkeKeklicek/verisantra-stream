-- Serving layer. Spark writes here at the end of every micro-batch; the dashboard reads.
-- Every write is idempotent (upsert / ON CONFLICT DO NOTHING), because Spark may
-- re-run a micro-batch after a restart.

CREATE TABLE IF NOT EXISTS events (
    event_id     BIGINT PRIMARY KEY,
    kickoff      TIMESTAMPTZ NOT NULL,
    league_id    INTEGER,
    league_name  TEXT,
    country      TEXT,
    home         TEXT NOT NULL,
    away         TEXT NOT NULL,
    updated_at   TIMESTAMPTZ NOT NULL
);

-- Latest known price per outcome, with its opening price.
CREATE TABLE IF NOT EXISTS odds_latest (
    event_id       BIGINT NOT NULL,
    market_id      BIGINT NOT NULL,
    outcome_no     INTEGER NOT NULL,
    mtid           INTEGER NOT NULL,
    sov            DOUBLE PRECISION,
    open_odds      DOUBLE PRECISION NOT NULL,
    odds           DOUBLE PRECISION NOT NULL,
    pct_from_open  DOUBLE PRECISION NOT NULL,
    pp_from_open   DOUBLE PRECISION NOT NULL,   -- implied-probability points vs opening price
    n_changes      INTEGER NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (event_id, market_id, outcome_no)
);

-- Opening price (prev_odds NULL) and every later price change: history for charts.
CREATE TABLE IF NOT EXISTS odds_movements (
    snapshot_ts    TIMESTAMPTZ NOT NULL,
    event_id       BIGINT NOT NULL,
    market_id      BIGINT NOT NULL,
    outcome_no     INTEGER NOT NULL,
    mtid           INTEGER NOT NULL,
    prev_odds      DOUBLE PRECISION,
    odds           DOUBLE PRECISION NOT NULL,
    pct_change     DOUBLE PRECISION,
    pct_from_open  DOUBLE PRECISION NOT NULL,
    pp_change      DOUBLE PRECISION,
    pp_from_open   DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (event_id, market_id, outcome_no, snapshot_ts)
);
CREATE INDEX IF NOT EXISTS odds_movements_ts ON odds_movements (snapshot_ts);

CREATE TABLE IF NOT EXISTS alerts (
    snapshot_ts    TIMESTAMPTZ NOT NULL,
    event_id       BIGINT NOT NULL,
    market_id      BIGINT NOT NULL,
    outcome_no     INTEGER NOT NULL,
    mtid           INTEGER NOT NULL,
    kind           TEXT NOT NULL,
    prev_odds      DOUBLE PRECISION,
    odds           DOUBLE PRECISION NOT NULL,
    open_odds      DOUBLE PRECISION NOT NULL,
    pct_change     DOUBLE PRECISION,
    pct_from_open  DOUBLE PRECISION NOT NULL,
    pp_change      DOUBLE PRECISION,
    pp_from_open   DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (event_id, market_id, outcome_no, snapshot_ts)
);
CREATE INDEX IF NOT EXISTS alerts_ts ON alerts (snapshot_ts DESC);

-- 15-minute market activity windows (finalised by the watermark).
CREATE TABLE IF NOT EXISTS market_activity (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    mtid            INTEGER NOT NULL,
    n_changes       BIGINT NOT NULL,
    n_events        BIGINT NOT NULL,
    avg_abs_change  DOUBLE PRECISION,
    n_shortening    BIGINT NOT NULL,
    n_drifting      BIGINT NOT NULL,
    PRIMARY KEY (window_start, mtid)
);

-- Human-readable outcome names for the tracked markets.
CREATE TABLE IF NOT EXISTS outcome_labels (
    mtid        INTEGER NOT NULL,
    outcome_no  INTEGER NOT NULL,
    label       TEXT NOT NULL,
    PRIMARY KEY (mtid, outcome_no)
);
INSERT INTO outcome_labels VALUES
    (1, 1, 'MS 1'), (1, 2, 'MS X'), (1, 3, 'MS 2'),
    (12, 1, '2,5 Alt'), (12, 2, '2,5 Üst')
ON CONFLICT DO NOTHING;

CREATE OR REPLACE VIEW v_alerts AS
SELECT a.snapshot_ts,
       e.league_name,
       e.home || ' - ' || e.away AS match,
       e.kickoff,
       ROUND(EXTRACT(EPOCH FROM (e.kickoff - a.snapshot_ts)) / 60) AS minutes_to_kickoff,
       COALESCE(l.label, a.mtid || '/' || a.outcome_no) AS outcome,
       a.kind, a.open_odds, a.prev_odds, a.odds, a.pct_change, a.pct_from_open, a.pp_change, a.pp_from_open,
       a.event_id, a.market_id, a.outcome_no
FROM alerts a
LEFT JOIN events e USING (event_id)
LEFT JOIN outcome_labels l ON l.mtid = a.mtid AND l.outcome_no = a.outcome_no;

CREATE OR REPLACE VIEW v_movers AS
SELECT o.updated_at,
       e.league_name,
       e.home || ' - ' || e.away AS match,
       e.kickoff,
       COALESCE(l.label, o.mtid || '/' || o.outcome_no) AS outcome,
       o.open_odds, o.odds, o.pct_from_open, o.pp_from_open, o.n_changes,
       o.event_id, o.market_id, o.outcome_no
FROM odds_latest o
LEFT JOIN events e USING (event_id)
LEFT JOIN outcome_labels l ON l.mtid = o.mtid AND l.outcome_no = o.outcome_no;
