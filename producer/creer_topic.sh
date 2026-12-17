#!/usr/bin/env bash
# Crée le topic. Avec --recreer : le supprime d'abord (topic vide).
set -euo pipefail
TOPIC="${TOPIC:-transactions}"
kt() { docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }
if [[ "${1:-}" == "--recreer" ]]; then
  kt --delete --if-exists --topic "$TOPIC"
  sleep 3
fi
kt --create --if-not-exists --topic "$TOPIC" --partitions 3 --replication-factor 1
kt --describe --topic "$TOPIC"
