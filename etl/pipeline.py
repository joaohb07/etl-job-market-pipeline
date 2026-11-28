"""End-to-end ETL pipeline orchestrator for the Job Market Data Lake.

Coordinates sequential execution across the Medallion architecture stages:
1. Extract raw job listings and FX rates into the Bronze layer.
2. Transform, deduplicate, and aggregate datasets via PySpark into Silver and Gold.
3. Persist telemetry metrics and publish lifecycle events to the notification bus.
"""

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from etl.src.extract.extractor import run_extraction
from etl.src.observability.metrics import PipelineMetrics
from etl.src.observability.notifier import send_pipeline_alert
from etl.src.transform.transformer import run_transformation

logger = logging.getLogger(__name__)


def run_pipeline(
    run_timestamp: str | None = None,
    metrics_path: str | Path = "metrics/last_run.json",
) -> dict[str, Any]:
    """Executes a complete ETL pipeline run and dispatches observability alerts.

    Args:
        run_timestamp: Optional UTC partition identifier (e.g., ``2026-11-28T12-00-00Z``).
            Defaults to the ``RUN_TIMESTAMP`` environment variable or current UTC time.
        metrics_path: Filesystem destination for the JSON execution telemetry summary.

    Returns:
        A dictionary containing execution timestamps, stage durations, row counts,
        and final pipeline status (``SUCCESS`` or ``FAILED``).

    Raises:
        Exception: Re-raises any unhandled extraction or transformation error after
            persisting failure metrics and emitting a failure alert event.
    """
    ts = (
        run_timestamp
        or os.getenv("RUN_TIMESTAMP")
        or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%SZ")
    )
    started_at = datetime.now(timezone.utc)
    metrics_file = Path(metrics_path)
    tracker = PipelineMetrics()
    tracker.data["run_timestamp"] = ts

    try:
        logger.info("Starting ETL pipeline for run_timestamp=%s", ts)

        # Stage 1: Raw API ingestion into Bronze JSONL snapshots
        bronze_dir = run_extraction(run_timestamp=ts, metrics=tracker.data)
        tracker.finalize("RUNNING")
        tracker.save(str(metrics_file))

        # Stage 2: PySpark cleansing, FX normalization, and Silver/Gold Parquet writes
        run_transformation(
            bronze_dir=str(bronze_dir),
            run_timestamp=ts,
            metrics=tracker.data,
        )

        # Stage 3: Finalize telemetry and publish completion event
        total_ms = round((datetime.now(timezone.utc) - started_at).total_seconds() * 1000, 1)
        final_metrics = tracker.finalize("SUCCESS")
        final_metrics["total_pipeline_duration_ms"] = total_ms
        tracker.save(str(metrics_file))

        send_pipeline_alert(final_metrics)
        logger.info("Pipeline finished successfully in %.1f ms", total_ms)
        return final_metrics

    except Exception as exc:
        logger.exception("Pipeline failed for run_timestamp=%s: %s", ts, exc)
        failed_payload = tracker.finalize("FAILED", error=str(exc))
        tracker.save(str(metrics_file))
        send_pipeline_alert(failed_payload)
        raise


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    try:
        summary = run_pipeline()
        print(json.dumps(summary, indent=2))
    except Exception:
        sys.exit(1)