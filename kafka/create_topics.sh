#!/bin/bash
# Creates the pipeline topics once. Safe to run again (--if-not-exists).
set -euo pipefail
BS=kafka:9092
KT=/opt/kafka/bin/kafka-topics.sh

# Raw odds rows from the producer. Key = event:market:outcome, so one outcome's
# history always lands in the same partition and keeps its order.
$KT --bootstrap-server $BS --create --if-not-exists --topic odds.raw \
    --partitions 6 --replication-factor 1 --config retention.ms=259200000

# Event metadata (teams, league, kickoff). Compacted: Kafka keeps the latest per event.
$KT --bootstrap-server $BS --create --if-not-exists --topic events.raw \
    --partitions 3 --replication-factor 1 --config cleanup.policy=compact

# Odds changes produced by Spark (stage 1) and consumed again by Spark (stage 2).
$KT --bootstrap-server $BS --create --if-not-exists --topic odds.changes \
    --partitions 6 --replication-factor 1 --config retention.ms=604800000

# Alerts for downstream consumers (Telegram bot, content generator, ...).
$KT --bootstrap-server $BS --create --if-not-exists --topic odds.alerts \
    --partitions 1 --replication-factor 1 --config retention.ms=604800000

$KT --bootstrap-server $BS --list
