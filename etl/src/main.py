import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

from etl.src.extract.extractor import run_extraction
from etl.src.observability.notifier import send_pipeline_alert
from etl.src.transform.transformer import run_transformation

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


def write_metrics(metrics: Dict[str, Any], metrics_path: str = "metrics/last_run.json") -> None:
    path = Path(metrics_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)


def run_pipeline() -> int:
    run_timestamp = os.getenv("RUN_TIMESTAMP") or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%SZ")
    bronze_base_dir = os.getenv("BRONZE_DIR", "data/bronze")
    silver_dir = os.getenv("SILVER_DIR", "data/silver/jobs")
    gold_dir = os.getenv("GOLD_DIR", "data/gold")
    metrics_path = os.getenv("METRICS_PATH", "metrics/last_run.json")

    pipeline_start = time.perf_counter()
    started_at = datetime.now(timezone.utc).isoformat()

    metrics: Dict[str, Any] = {
        "pipeline": "job_market_etl",
        "run_timestamp": run_timestamp,
        "started_at": started_at,
        "finished_at": None,
        "status": "RUNNING",
        "sources": {},
        "silver": {},
        "error": None,
    }

    logger.info("Starting ETL pipeline for run_timestamp=%s", run_timestamp)

    try:
        extract_start = time.perf_counter()
        bronze_dir = run_extraction(
            bronze_base_dir=bronze_base_dir,
            run_timestamp=run_timestamp,
            metrics=metrics,
        )
        metrics["extract_duration_ms"] = round((time.perf_counter() - extract_start) * 1000, 2)

        transform_start = time.perf_counter()
        run_transformation(
            bronze_dir=str(bronze_dir),
            silver_dir=silver_dir,
            gold_dir=gold_dir,
            run_timestamp=run_timestamp,
            metrics=metrics,
        )
        metrics["transform_duration_ms"] = round((time.perf_counter() - transform_start) * 1000, 2)

        metrics["status"] = "SUCCESS"
        metrics["finished_at"] = datetime.now(timezone.utc).isoformat()
        metrics["total_pipeline_duration_ms"] = round((time.perf_counter() - pipeline_start) * 1000, 2)

        write_metrics(metrics, metrics_path)
        send_pipeline_alert(metrics)

        logger.info("Pipeline finished successfully in %.1f ms", metrics["total_pipeline_duration_ms"])
        print(json.dumps(metrics, indent=2))
        return 0

    except Exception as exc:
        logger.exception("ETL pipeline failed: %s", exc)
        metrics["status"] = "FAILED"
        metrics["error"] = str(exc)
        metrics["finished_at"] = datetime.now(timezone.utc).isoformat()
        metrics["total_pipeline_duration_ms"] = round((time.perf_counter() - pipeline_start) * 1000, 2)

        write_metrics(metrics, metrics_path)
        send_pipeline_alert(metrics)
        print(json.dumps(metrics, indent=2))
        return 1


if __name__ == "__main__":
    sys.exit(run_pipeline())
