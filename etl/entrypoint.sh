#!/usr/bin/env bash
set -euo pipefail

CONFIG_FILE="${SCHEDULE_CONFIG_PATH:-/app/metrics/schedule_config.json}"
DEFAULT_MODE="${RUN_MODE:-scheduled}"
DEFAULT_INTERVAL="${SCHEDULE_INTERVAL_SECONDS:-21600}"

mkdir -p "$(dirname "$CONFIG_FILE")"
chmod 777 "$(dirname "$CONFIG_FILE")" 2>/dev/null || true
chmod 666 "$(dirname "$CONFIG_FILE")"/*.json 2>/dev/null || true

trap 'echo "[entrypoint] Shutdown signal received. Exiting..."; exit 0' SIGTERM SIGINT

read_schedule_config() {
  python -c "
import json, os
cfg_path = os.environ.get('SCHEDULE_CONFIG_PATH', '/app/metrics/schedule_config.json')
mode = os.environ.get('RUN_MODE', 'scheduled')
interval = int(os.environ.get('SCHEDULE_INTERVAL_SECONDS', '21600'))
if os.path.exists(cfg_path):
    try:
        with open(cfg_path, 'r', encoding='utf-8') as f:
            data = json.load(f)
        mode = data.get('mode', mode)
        interval = int(data.get('intervalSeconds', interval))
    except Exception:
        pass
print(f'{mode} {interval}')
"
}

if [ "$DEFAULT_MODE" = "once" ] && [ ! -f "$CONFIG_FILE" ]; then
  echo "[entrypoint] Running single ETL execution..."
  exec python -m etl.pipeline
fi

echo "[entrypoint] Starting dynamic ETL scheduler (config=${CONFIG_FILE})"

while true; do
  read -r CURRENT_MODE CURRENT_INTERVAL <<< "$(read_schedule_config)"

  if [ "$CURRENT_MODE" = "paused" ]; then
    echo "[entrypoint] Pipeline schedule is PAUSED. Checking again in 15s..."
    sleep 15 &
    wait $!
    continue
  fi

  echo "[entrypoint] Triggering scheduled pipeline run at $(date -u +"%Y-%m-%dT%H:%M:%SZ") (next interval=${CURRENT_INTERVAL}s)"
  python -m etl.pipeline || echo "[entrypoint] Pipeline run failed; waiting for next cycle."

  ELAPSED=0
  while true; do
    read -r NEW_MODE NEW_INTERVAL <<< "$(read_schedule_config)"
    if [ "$NEW_MODE" = "paused" ]; then
      break
    fi
    if [ "$ELAPSED" -ge "$NEW_INTERVAL" ]; then
      break
    fi
    STEP=10
    REMAINING=$((NEW_INTERVAL - ELAPSED))
    if [ "$REMAINING" -lt "$STEP" ]; then
      STEP=$REMAINING
    fi
    sleep "$STEP" &
    wait $!
    ELAPSED=$((ELAPSED + STEP))
  done
done