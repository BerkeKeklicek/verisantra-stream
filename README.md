<div align="center">

# VeriSantra Stream

**Real-time betting-odds monitoring pipeline**
Kafka · PySpark Structured Streaming · Parquet data lake · PostgreSQL · Streamlit

![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5%20Structured%20Streaming-E25A1C?logo=apachespark&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-one%20command-2496ED?logo=docker&logoColor=white)
![Tests](https://img.shields.io/badge/tests-17%20passing-brightgreen)

[Overview](#overview) · [Architecture](#architecture) · [Quick start](#quick-start) · [How it works](#how-it-works) · [Results](#results-on-real-data) · [Türkçe mimari anlatımı](docs/MIMARI.md)

![Dashboard](docs/images/dashboard.png)

</div>

## Overview

When a pre-match price collapses from 2.10 to 1.75 forty minutes before kick-off, the market
usually knows something: a line-up leak, an injury, a late team-news update. Hourly snapshots miss
that moment. A stream does not.

VeriSantra Stream ingests the pre-match bulletin of a Turkish bookmaker (Nesine / İddaa), tracks
the opening price and every change of each betting outcome **with stateful stream processing**,
raises an alert when the market's opinion moves sharply, and serves the results through a Parquet
data lake, a PostgreSQL serving layer and a live dashboard.

**Highlights**

- **Stateful streaming**: per-outcome state with `applyInPandasWithState`, RocksDB state store and event-time timeouts
- **Two-stage pipeline joined by a Kafka topic**: change detection and windowed analytics scale and restart independently
- **Event-time windows with watermarks** for market-activity aggregates
- **Medallion data lake** (bronze / silver / gold) in Parquet, partitioned by day and market
- **Idempotent serving layer**: every PostgreSQL write is an upsert or `ON CONFLICT DO NOTHING`, so replayed micro-batches never duplicate rows
- **Signal over noise**: alerts measured in implied-probability points, league filter, suspended-market handling (see [design decisions](#design-decisions))
- **Runs anywhere in one command**: a deterministic synthetic data generator means no API keys, accounts or scraping are needed for the demo
- **Testable without a cluster**: the streaming logic is a pure pandas function covered by unit tests

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        L["Live poller<br/>bookmaker bulletin"]
        R["Replay<br/>Parquet snapshot archive"]
    end
    subgraph Kafka["Apache Kafka (KRaft)"]
        T1[("odds.raw")]
        T2[("events.raw<br/>compacted")]
        T3[("odds.changes")]
        T4[("odds.alerts")]
    end
    subgraph Spark["Spark Structured Streaming"]
        Q1["bronze<br/>raw sink"]
        Q2["movements<br/>stateful change detection"]
        Q3["activity<br/>15-min windows + watermark"]
        Q4["events<br/>upsert"]
    end
    subgraph Storage
        P[("Parquet lake<br/>bronze / silver / gold")]
        DB[("PostgreSQL<br/>serving layer")]
    end
    L --> T1 & T2
    R --> T1 & T2
    T1 --> Q1 --> P
    T1 --> Q2
    Q2 --> T3 & T4
    Q2 --> P & DB
    T3 --> Q3 --> P & DB
    T2 --> Q4 --> DB
    DB --> D["Streamlit dashboard"]
    T4 -.-> X["downstream consumers<br/>(notifier, content generator)"]
```

| Component | Role | Key concepts |
|---|---|---|
| **Producer** (Python, confluent-kafka) | Polls the bulletin (live) or replays a Parquet archive in time order; publishes only changed prices | idempotent producer, keyed messages, zstd compression |
| **Kafka** | 4 topics. Key `event:market:outcome` keeps one outcome's history in one partition, in order. `events.raw` is log-compacted | partitioning, ordering guarantees, compaction, retention |
| **Spark: movements** | Keeps `(open, last, n_changes, drift_alerted)` per outcome, emits a row per price change and flags alerts | `applyInPandasWithState`, RocksDB, `EventTimeTimeout`, checkpoints |
| **Spark: activity** | Reads `odds.changes` back and aggregates 15-minute windows per market | tumbling windows, watermark, append mode |
| **Parquet lake** | `bronze/odds` raw, `silver/odds_changes`, `gold/market_activity` | medallion architecture, partition pruning |
| **PostgreSQL** | `events`, `odds_latest`, `odds_movements`, `alerts`, `market_activity` + views | serving layer, upserts, idempotency |
| **Dashboard** (Streamlit) | Latest alerts, biggest movers, market activity, per-match price history; auto-refresh | |

## Quick start

Requires only [Docker Desktop](https://www.docker.com/products/docker-desktop/) (about 4 GB of free RAM).

```bash
git clone https://github.com/BerkeKeklicek/verisantra-stream.git
cd verisantra-stream
docker compose --profile replay up --build
```

The first build takes a few minutes (the Spark image downloads Java and the Kafka connector).

| Service | URL |
|---|---|
| Dashboard | http://localhost:8501 |
| Spark UI (Structured Streaming tab) | http://localhost:4040 |
| PostgreSQL | `localhost:5432` · user / password / db: `verisantra` |
| Kafka (from the host) | `localhost:29092` |

The `replay` profile generates a synthetic archive (3 fictional leagues, 45 matches, fixed seed)
and streams four days of price history into Kafka at 600× speed, about ten minutes end to end.
Roughly one match in five receives a simulated "news shock", so alerts show up as they would on a
real match day.

Stop with `docker compose --profile replay down` (add `-v` to wipe Kafka, PostgreSQL and checkpoints).

### Run modes

| Mode | Command | Source |
|---|---|---|
| Demo | `docker compose --profile replay up` | Synthetic archive, generated on start |
| Live | `docker compose --profile live up` | Real pre-match bulletin, polled every `POLL_SECONDS` (default 120 s, minimum 60 s) |
| Own archive | `docker compose --profile replay run --rm replay python -m vs_producer.replay --src /data/<folder> --speed 3600` | Any archive in the `odds/YYYY/MM/DD/HHMM.parquet` + `events/...` layout |

> On Windows **Git Bash**, prefix commands that contain container paths with `MSYS_NO_PATHCONV=1`,
> otherwise `/data/...` is rewritten to a Windows path. PowerShell and cmd are not affected.

## How it works

1. **Ingest.** The producer flattens the bulletin into one `events.raw` message per match and one
   `odds.raw` message per outcome of the tracked markets (1X2 and over/under 2.5 by default),
   sending only prices that changed since the previous poll.
2. **Bronze.** A Spark query writes every raw record to `lake/bronze/odds`, partitioned by day.
3. **Detect movements.** The stream is grouped by `(event_id, market_id, outcome_no)`. For each
   group Spark calls a Python function with the new rows and the state saved from earlier
   micro-batches. It emits one row per real price change (plus the opening price), and marks:
   - `step` – one change of at least **5 probability points**
   - `drift` – at least **8 points** away from the opening price (once per outcome)

   State that has not been updated for three days of event time is dropped by a timeout.
4. **Fan out.** Each micro-batch is written to `lake/silver/odds_changes`, upserted into
   PostgreSQL and published to `odds.changes` and `odds.alerts`.
5. **Aggregate.** A second query consumes `odds.changes`, builds 15-minute event-time windows per
   market (count of changes, events, average move, shortening vs drifting prices) and writes the
   finalised windows to `lake/gold/market_activity` and PostgreSQL.
6. **Serve.** The dashboard queries PostgreSQL views (`v_alerts`, `v_movers`) every few seconds.

![Price history of one match](docs/images/match-history.png)

*Synthetic demo: a simulated news shock two hours before kick-off flips the home and away
prices. Both outcomes raise `step` and `drift` alerts within the same micro-batch.*

## Design decisions

**Alerts in probability points, not price percent.** A long shot moving from 15.00 to 17.00 is a
13 % price change but less than one point of implied probability (100 / odds). A favourite moving
from 1.35 to 1.55 is 15 % and almost ten points. Points rank moves by how much the market's view
actually changed.

**Two stages connected by Kafka.** `movements` writes `odds.changes`; `activity` reads it.
Each stage has its own checkpoint, can be restarted or replaced on its own, and other consumers
can subscribe to the same topic.

**Idempotent sinks.** `foreachBatch` may re-run a micro-batch after a failure. Every PostgreSQL
statement is an upsert or `ON CONFLICT DO NOTHING`, and `odds_latest` only accepts newer rows.

**Pure logic, thin Spark wrapper.** `spark/jobs/movement.py` has no Spark dependency, so the core
behaviour is unit-tested in seconds without Java, Kafka or Docker.

**Suspended markets.** The bookmaker shows 1.00 while a market is suspended. That is not a price,
so those rows are skipped and leave the state untouched.

**Replay keeps event time.** Archived timestamps are not rewritten. Windows and watermarks behave
exactly as on the original day, only faster.

## Results on real data

The pipeline was run on one month (10 Nov – 11 Dec 2026) of real bulletin snapshots, with about
8,000 matches and 200,000 price rows in the tracked markets. The raw data is not part of this repository.

| Configuration | Matches | Price changes | Alerts |
|---|---:|---:|---:|
| All leagues, alerts in price percent (8 % / 15 %) | 7,987 | 160,328 | 18,072 |
| Six top leagues, probability points (5 / 8), suspended prices skipped | 240 | 14,224 | **71** |

The strongest alert of the month was a Bundesliga match 30 minutes before kick-off: the home
win price drifted from 1.35 to 1.55 (−9.6 points) while the goal market moved the same way, the
typical footprint of late team news.

## Configuration

Copy `.env.example` to `.env` to override the defaults. No secrets are required.

| Variable | Default | Description |
|---|---|---|
| `MARKETS` | `1,12` | Market type ids to track (1 = match result 1X2, 12 = over/under 2.5) |
| `LEAGUES` | empty (all) | League names to track, separated by `\|` |
| `ALERT_STEP_PP` | `5` | Single change, in implied-probability points, that raises a `step` alert |
| `ALERT_DRIFT_PP` | `8` | Distance from the opening price that raises a `drift` alert |
| `POLL_SECONDS` | `120` | Live mode polling interval (minimum 60) |
| `REPLAY_SPEED` | `600` | Replay speed relative to real time |

## Project structure

```
verisantra-stream/
├── docker-compose.yml      Kafka, PostgreSQL, Spark, dashboard, producers
├── kafka/                  topic creation script
├── producer/vs_producer/
│   ├── live.py             live poller
│   ├── replay.py           archive replay
│   ├── sample.py           deterministic synthetic archive
│   ├── nesine.py           bulletin parsing
│   ├── archive.py          Parquet snapshot layout
│   └── config.py           settings, league filter
├── spark/jobs/
│   ├── stream_odds.py      the four streaming queries
│   ├── movement.py         per-outcome state logic (pure pandas)
│   └── pg.py               idempotent PostgreSQL writes
├── db/init.sql             serving-layer schema and views
├── dashboard/app.py        Streamlit dashboard
├── tests/                  pytest suite
└── docs/                   architecture guide (Turkish) and images
```

## Testing

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements-dev.txt      # Linux/macOS: .venv/bin/pip
.venv/Scripts/python -m pytest -q
```

The suite covers bulletin parsing, change filtering, the league filter, the synthetic generator
and the state machine (opening price, step and drift alerts, long shots, suspended markets,
late rows, state carried across micro-batches).

## Roadmap

- [ ] Telegram notifier consuming `odds.alerts`
- [ ] Stream-stream join with sharp-market odds for real-time expected value
- [ ] Compaction job for the small-file problem in the bronze and silver layers
- [ ] Automatic social-media graphics from alerts

## Disclaimer

This is a data-engineering project. It analyses price movements and is not a betting-advice
service. Real bookmaker data is not redistributed: the repository ships only code and a
synthetic data generator.

---

Built for a Big Data Analytics course. A detailed walkthrough in Turkish is available in
[docs/MIMARI.md](docs/MIMARI.md).
