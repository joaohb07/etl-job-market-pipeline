#!/usr/bin/env bash
set -euo pipefail

RUN_MODE="${RUN_MODE:-once}"
INTERVAL="${SCHEDULE_INTERVAL_SECONDS:-21600}"

trap 'echo "[entrypoint] Shutdown signal received. Exiting..."; exit 0' SIGTERM SIGINT

if [ "$RUN_MODE" = "scheduled" ]; then
  echo "[entrypoint] Starting ETL scheduler (interval=${INTERVAL}s)"
  while true; do
    echo "[entrypoint] Triggering scheduled pipeline run at $(date -u +"%Y-%m-%dT%H:%M:%SZ")"
    python -m etl.pipeline || echo "[entrypoint] Pipeline run failed; waiting for next cycle."
    sleep "$INTERVAL" &
    wait $!
  done
else
  echo "[entrypoint] Running single ETL execution..."
  exec python -m etl.pipeline
fi