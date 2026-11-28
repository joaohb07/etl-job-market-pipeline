"""Execution telemetry collector for ETL pipeline runs."""

import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional


class PipelineMetrics:
    """Collects stage-level telemetry and persists a JSON execution summary.

    Attributes:
        pipeline_name: Logical identifier of the ETL pipeline.
        data: Mutable telemetry dictionary serialized to ``metrics/last_run.json``.
    """

    def __init__(self, pipeline_name: str = "job_market_etl") -> None:
        """Initializes a telemetry tracker with start timestamp and monotonic timer.

        Args:
            pipeline_name: Logical pipeline identifier recorded in the summary.
        """
        self.pipeline_name = pipeline_name
        self._start_time = time.perf_counter()
        self.data: Dict[str, Any] = {
            "pipeline": pipeline_name,
            "run_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%SZ"),
            "started_at": datetime.now(timezone.utc).isoformat(),
            "finished_at": None,
            "duration_ms": 0,
            "status": "RUNNING",
            "sources": {},
            "silver": {
                "rows_valid": 0,
                "rows_dropped": 0,
            },
            "error": None,
        }

    def record_source(self, source_name: str, rows_extracted: int, output_path: str) -> None:
        """Records extraction row counts and output path for an upstream source.

        Args:
            source_name: Upstream source identifier (e.g., ``remotive``).
            rows_extracted: Number of raw records written to Bronze.
            output_path: Filesystem path to the generated Bronze file.
        """
        self.data["sources"][source_name] = {
            "rows_extracted": rows_extracted,
            "bronze_path": output_path,
        }

    def record_silver(self, rows_valid: int, rows_dropped: int) -> None:
        """Records Silver layer row validation totals.

        Args:
            rows_valid: Number of valid records persisted to Silver Parquet.
            rows_dropped: Number of records rejected during quality checks.
        """
        self.data["silver"]["rows_valid"] = rows_valid
        self.data["silver"]["rows_dropped"] = rows_dropped

    def finalize(self, status: str = "SUCCESS", error: Optional[str] = None) -> Dict[str, Any]:
        """Computes total elapsed duration and sets the terminal execution status.

        Args:
            status: Terminal run state (``RUNNING``, ``SUCCESS``, or ``FAILED``).
            error: Optional error message when ``status == "FAILED"``.

        Returns:
            The updated telemetry dictionary.
        """
        elapsed_ms = round((time.perf_counter() - self._start_time) * 1000, 2)
        self.data["finished_at"] = datetime.now(timezone.utc).isoformat()
        self.data["duration_ms"] = elapsed_ms
        self.data["status"] = status
        self.data["error"] = error
        return self.data

    def save(self, output_file: str = "metrics/last_run.json") -> Path:
        """Writes the telemetry dictionary to disk as formatted JSON.

        Args:
            output_file: Destination path for the metrics JSON file.

        Returns:
            Resolved ``Path`` object of the written file.
        """
        path = Path(output_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False)
        return path