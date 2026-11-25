import json
import logging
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
    run_date: str | None = None,
    metrics_path: str | Path = "metrics/last_run.json",
) -> dict[str, Any]:
    """Orquestra o fluxo completo: Extração (Bronze) -> Transformação PySpark (Silver/Gold) -> Alertas."""
    date_partition = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    started_at = datetime.now(timezone.utc)
    metrics_file = Path(metrics_path)
    tracker = PipelineMetrics()
    tracker.data["run_date"] = date_partition

    try:
        logger.info("Starting ETL pipeline for run_date=%s", date_partition)
        run_extraction(run_date=date_partition, metrics=tracker)
        tracker.finalize("RUNNING")
        tracker.save(str(metrics_file))

        final_metrics = run_transformation(run_date=date_partition, metrics_path=metrics_file)

        total_ms = round((datetime.now(timezone.utc) - started_at).total_seconds() * 1000, 1)
        final_metrics["total_pipeline_duration_ms"] = total_ms
        metrics_file.write_text(json.dumps(final_metrics, indent=2), encoding="utf-8")

        send_pipeline_alert(final_metrics)
        logger.info("Pipeline finished successfully in %.1f ms", total_ms)
        return final_metrics

    except Exception as exc:
        logger.exception("Pipeline failed for run_date=%s: %s", date_partition, exc)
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