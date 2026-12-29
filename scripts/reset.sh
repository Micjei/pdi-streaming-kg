#!/usr/bin/env bash
# Resets the pipeline to an empty state: recreates the topics (drops all messages and
# consumer offsets) and empties the graph. The LLM cache in Redis is KEPT unless --with-cache.
#
#   bash scripts/reset.sh               # keep stored LLM outputs (fast re-runs)
#   bash scripts/reset.sh --with-cache  # also forget stored LLM outputs
set -euo pipefail
cd "$(dirname "$0")/.."

NEO4J_PASSWORD="${NEO4J_PASSWORD:-pdipassword}"
KT="docker compose exec -T kafka /opt/kafka/bin"

echo "Stopping pipeline services..."
docker compose stop extractor validator writer 2>/dev/null || true

echo "Deleting topics and consumer groups..."
for t in chunks raw-facts valid-facts dlq; do
  $KT/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$t" --if-exists
done
for g in extractor validator writer; do
  $KT/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --delete --group "$g" 2>/dev/null || true
done
sleep 3   # topic deletion is asynchronous
bash scripts/init_topics.sh

echo "Emptying the graph..."
docker compose exec -T neo4j cypher-shell -u neo4j -p "$NEO4J_PASSWORD" \
  "MATCH (n) CALL (n) { DETACH DELETE n } IN TRANSACTIONS OF 10000 ROWS;"

echo "Resetting metrics and rate limiter..."
docker compose exec -T redis redis-cli DEL metrics ratelimit:llm > /dev/null

if [[ "${1:-}" == "--with-cache" ]]; then
  echo "Flushing LLM cache..."
  docker compose exec -T redis redis-cli FLUSHDB
fi
echo "Reset done."
