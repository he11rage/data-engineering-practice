#!/bin/sh
set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
COURSE_ROOT=$(CDPATH= cd -- "$SCRIPT_DIR/.." && pwd)
COMPOSE_FILE="$COURSE_ROOT/infrastructure/compose.yaml"
ENV_FILE="$COURSE_ROOT/infrastructure/.env"

DAG_ID=${1:-all}
FRESHNESS_MINUTES=${2:-1500}
MAX_RUNTIME_MINUTES=${3:-60}
OUTPUT_DIRECTORY=${4:-"$COURSE_ROOT/reports"}
RECENT_RUN_LIMIT=${5:-5}

export COURSE_HOST_ROOT="$COURSE_ROOT"

CONTAINER_JSON=/tmp/airflow-monitor.json
CONTAINER_HTML=/tmp/airflow-monitor.html

docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" \
  exec airflow-scheduler \
  python /opt/airflow/dags/tools/airflow_monitor.py \
  --base-url http://airflow-apiserver:8080 \
  --dag-id "$DAG_ID" \
  --freshness-minutes "$FRESHNESS_MINUTES" \
  --max-runtime-minutes "$MAX_RUNTIME_MINUTES" \
  --recent-run-limit "$RECENT_RUN_LIMIT" \
  --json-output "$CONTAINER_JSON" \
  --html-output "$CONTAINER_HTML"

MONITOR_EXIT=$?
if [ "$MONITOR_EXIT" -eq 0 ] || [ "$MONITOR_EXIT" -eq 2 ]; then
  mkdir -p "$OUTPUT_DIRECTORY"
  docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" \
    cp "airflow-scheduler:$CONTAINER_JSON" "$OUTPUT_DIRECTORY/airflow-monitor.json" || exit 1
  docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" \
    cp "airflow-scheduler:$CONTAINER_HTML" "$OUTPUT_DIRECTORY/airflow-monitor.html" || exit 1
  SNAPSHOT_STAMP=$(date '+%Y%m%d-%H%M%S')
  HISTORY_DIRECTORY="$OUTPUT_DIRECTORY/history"
  mkdir -p "$HISTORY_DIRECTORY"
  cp "$OUTPUT_DIRECTORY/airflow-monitor.json" "$HISTORY_DIRECTORY/airflow-monitor-$SNAPSHOT_STAMP.json" || exit 1
  cp "$OUTPUT_DIRECTORY/airflow-monitor.html" "$HISTORY_DIRECTORY/airflow-monitor-$SNAPSHOT_STAMP.html" || exit 1
  printf 'JSON: %s\n' "$OUTPUT_DIRECTORY/airflow-monitor.json"
  printf 'HTML: %s\n' "$OUTPUT_DIRECTORY/airflow-monitor.html"
  printf 'Снимок: %s (%s)\n' "$HISTORY_DIRECTORY" "$SNAPSHOT_STAMP"
fi

exit "$MONITOR_EXIT"
