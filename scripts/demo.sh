#!/usr/bin/env bash
set -euo pipefail
project_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"
compose=(docker compose --project-name settlement-load-lab --file "$project_root/compose.yaml")
usage() {
  cat <<'HELP'
Usage: ./scripts/demo.sh [doctor|config|up|status|smoke|down|help]
  doctor  Check local prerequisites and Docker daemon access.
  config  Validate and print the local Compose configuration.
  up      Build/start the local stack and wait for health checks.
  status  Show containers belonging to this demo.
  smoke   Verify application HTTP health, database schema and Kafka topic.
  down    Stop this demo; retain its PostgreSQL and Kafka volumes.
HELP
}
case "${1:-help}" in
  help|--help|-h) usage ;;
  doctor)
    command -v docker >/dev/null || { echo 'Docker is required.' >&2; exit 1; }
    docker compose version
    docker info --format '{{.ServerVersion}}'
    printf 'Host ports: 18080 (HTTP), 19092 (Kafka), 15432 (PostgreSQL).
'
    printf 'First startup downloads dependencies and images.
'
    ;;
  config) "${compose[@]}" config ;;
  up) "${compose[@]}" up --build --detach --wait --wait-timeout 180 ;;
  status) "${compose[@]}" ps ;;
  smoke)
    "${compose[@]}" exec -T app java -cp /app/healthcheck HealthCheck
    "${compose[@]}" exec -T postgres psql -U lab -d settlement_lab -v ON_ERROR_STOP=1 -tAc "SELECT count(*) FROM received_event"
    topic_description="$("${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic synthetic-settlement-events)"
    printf '%s\n' "$topic_description"
    [[ "$topic_description" =~ PartitionCount:[[:space:]]+1([[:space:]]|$) ]] || { echo 'Expected exactly one Kafka partition.' >&2; exit 1; }
    printf 'HTTP health, database and Kafka checks passed.
'
    ;;
  down) "${compose[@]}" down ;;
  *) usage >&2; exit 2 ;;
esac
