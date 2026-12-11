"""VeriSantra Stream dashboard: reads the PostgreSQL serving layer, refreshes itself."""

from __future__ import annotations

import os

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="VeriSantra Stream", page_icon="📈", layout="wide")

REFRESH = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "10"))


def dsn() -> str:
    return (f"host={os.getenv('PG_HOST', 'localhost')} port={os.getenv('PG_PORT', '5432')} "
            f"dbname={os.getenv('POSTGRES_DB', 'verisantra')} user={os.getenv('POSTGRES_USER', 'verisantra')} "
            f"password={os.getenv('POSTGRES_PASSWORD', 'verisantra')}")


def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    with psycopg2.connect(dsn()) as conn:
        return pd.read_sql_query(sql, conn, params=params)


st.title("📈 VeriSantra Stream")
st.caption("Kafka → Spark Structured Streaming → Parquet + PostgreSQL. "
           "Saat, verideki en son snapshot'a göredir (replay modunda geçmiş günler oynatılır).")


@st.fragment(run_every=REFRESH)
def live_panel() -> None:
    clock = query("SELECT MAX(updated_at) AS t FROM odds_latest")["t"].iloc[0]
    if clock is None or pd.isna(clock):
        st.info("Henüz veri yok. Producer'ın Kafka'ya veri basmasını bekliyorum…")
        return

    counts = query("""SELECT (SELECT COUNT(*) FROM events) AS events,
                             (SELECT COUNT(*) FROM odds_movements WHERE prev_odds IS NOT NULL) AS moves,
                             (SELECT COUNT(*) FROM alerts) AS alerts""").iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Veri saati (UTC)", pd.Timestamp(clock).strftime("%d.%m %H:%M"))
    c2.metric("Maç", int(counts.events))
    c3.metric("Oran değişimi", int(counts.moves))
    c4.metric("Uyarı", int(counts.alerts))

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Son uyarılar")
        alerts = query("""SELECT to_char(snapshot_ts, 'DD.MM HH24:MI') AS zaman, league_name AS lig, match AS mac,
                                 outcome AS secim, kind AS tur, open_odds AS acilis, prev_odds AS onceki,
                                 odds AS oran, pp_change AS puan_degisim, pp_from_open AS puan_acilistan,
                                 ROUND(minutes_to_kickoff / 60.0, 1) AS saat_kala
                          FROM v_alerts ORDER BY snapshot_ts DESC LIMIT 25""")
        st.dataframe(alerts, hide_index=True, use_container_width=True)
    with right:
        st.subheader("Açılıştan beri en çok oynayanlar")
        st.caption("puan = ima edilen olasılıktaki değişim (100 / oran). + ise piyasa bu sonuca daha çok inanıyor.")
        movers = query("""SELECT match AS mac, outcome AS secim, open_odds AS acilis, odds AS oran,
                                 pp_from_open AS puan
                          FROM v_movers WHERE kickoff > %s
                          ORDER BY ABS(pp_from_open) DESC LIMIT 15""", (clock,))
        st.dataframe(movers, hide_index=True, use_container_width=True)

    st.subheader("Piyasa hareketliliği (15 dk pencereler)")
    activity = query("""SELECT window_start, CASE mtid WHEN 1 THEN '1X2' WHEN 12 THEN '2,5 A/Ü' ELSE mtid::text END
                               AS market, n_changes
                        FROM market_activity ORDER BY window_start DESC LIMIT 400""")
    if not activity.empty:
        st.line_chart(activity.pivot_table(index="window_start", columns="market", values="n_changes").sort_index())


def match_panel() -> None:
    st.subheader("Maç oran geçmişi")
    matches = query("""SELECT e.event_id, e.home || ' - ' || e.away || ' (' || to_char(e.kickoff, 'DD.MM HH24:MI') || ')'
                              AS label
                       FROM events e JOIN (SELECT event_id, MAX(ABS(pp_from_open)) AS m FROM odds_latest
                                           GROUP BY event_id) o USING (event_id)
                       ORDER BY o.m DESC LIMIT 200""")
    if matches.empty:
        return
    label = st.selectbox("Maç (en çok oynayan üstte)", matches["label"])
    event_id = int(matches.loc[matches["label"] == label, "event_id"].iloc[0])
    hist = query("""SELECT m.snapshot_ts, COALESCE(l.label, m.mtid || '/' || m.outcome_no) AS outcome, m.odds
                    FROM odds_movements m
                    LEFT JOIN outcome_labels l ON l.mtid = m.mtid AND l.outcome_no = m.outcome_no
                    WHERE m.event_id = %s ORDER BY m.snapshot_ts""", (event_id,))
    if hist.empty:
        st.write("Bu maçta henüz oran değişimi yok.")
        return
    st.line_chart(hist.pivot_table(index="snapshot_ts", columns="outcome", values="odds").sort_index().ffill())


try:
    live_panel()
    match_panel()
except psycopg2.OperationalError:
    st.warning("PostgreSQL'e bağlanılamadı, birazdan tekrar denenecek.")
