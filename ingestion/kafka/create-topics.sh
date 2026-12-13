#!/usr/bin/env bash
# Creates the CartflixAI topics (does nothing if they already exist)
set -euo pipefail

TOPICS=(
  cartflix.video_events
  cartflix.engagement_events
  cartflix.user_events
  cartflix.ai_events
)

for t in "${TOPICS[@]}"; do
  docker exec cartflix-kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic "$t" \
    --partitions 3 \
    --replication-factor 1 \
    --config retention.ms=604800000
done

# Browser events (high volume, short retention: 3 days)
docker exec cartflix-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists \
  --topic cartflix.client_events \
  --partitions 3 \
  --replication-factor 1 \
  --config retention.ms=259200000

echo
echo "Topics:"
docker exec cartflix-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
