import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional


class PipelineMetrics:
    """Collects execution telemetry across ETL stages and persists a JSON summary."""

    def __init__(self, pipeline_name: str = "job_market_etl") -> None:
        self.pipeline_name = pipeline_name
        self._start_time = time.perf_counter()
        self.data: Dict[str, Any] = {
            "pipeline": pipeline_name,
            "run_date": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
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
        self.data["sources"][source_name] = {
            "rows_extracted": rows_extracted,
            "bronze_path": output_path,
        }

    def record_silver(self, rows_valid: int, rows_dropped: int) -> None:
        self.data["silver"]["rows_valid"] = rows_valid
        self.data["silver"]["rows_dropped"] = rows_dropped

    def finalize(self, status: str = "SUCCESS", error: Optional[str] = None) -> Dict[str, Any]:
        elapsed_ms = round((time.perf_counter() - self._start_time) * 1000, 2)
        self.data["finished_at"] = datetime.now(timezone.utc).isoformat()
        self.data["duration_ms"] = elapsed_ms
        self.data["status"] = status
        self.data["error"] = error
        return self.data

    def save(self, output_file: str = "metrics/last_run.json") -> Path:
        path = Path(output_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False)
        return path