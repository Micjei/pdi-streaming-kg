#!/usr/bin/env bash
# Creates the Kafka topics used by the pipeline.
# retention.ms=-1 keeps messages forever, which is required for the replay/reprocessing experiment.
set -euo pipefail

PARTITIONS="${PARTITIONS:-12}"   # upper bound on parallel consumers per group

create() {
  local topic="$1" partitions="$2"
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config retention.ms=-1
}

create chunks      "$PARTITIONS"
create raw-facts   "$PARTITIONS"
create valid-facts "$PARTITIONS"
create dlq         1

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
