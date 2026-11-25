import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from etl.src.observability.metrics import PipelineMetrics

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("extractor")

REMOTIVE_URL = "https://remotive.com/api/remote-jobs"
ARBEITNOW_URL = "https://www.arbeitnow.com/api/job-board-api"
FRANKFURTER_URL = "https://api.frankfurter.app/latest?from=EUR&to=USD,GBP,CAD,CHF"


def _build_session() -> requests.Session:
    session = requests.Session()
    retries = Retry(
        total=3,
        backoff_factor=0.5,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    adapter = HTTPAdapter(max_retries=retries)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "etl-job-market-pipeline/1.0"})
    return session


def _write_jsonl(records: List[Dict[str, Any]], output_path: Path) -> None:
    """Writes records in JSON Lines format (1 JSON object per line) for native Spark ingestion."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")


def extract_remotive(session: requests.Session, max_records: int = 500) -> List[Dict[str, Any]]:
    logger.info("Fetching jobs from Remotive API...")
    response = session.get(REMOTIVE_URL, params={"limit": max_records}, timeout=15)
    response.raise_for_status()
    jobs = response.json().get("jobs", [])[:max_records]
    return jobs


def extract_arbeitnow(session: requests.Session, max_pages: int = 3) -> List[Dict[str, Any]]:
    logger.info("Fetching jobs from Arbeitnow API...")
    collected: List[Dict[str, Any]] = []
    for page in range(1, max_pages + 1):
        response = session.get(ARBEITNOW_URL, params={"page": page}, timeout=15)
        response.raise_for_status()
        batch = response.json().get("data", [])
        if not batch:
            break
        collected.extend(batch)
    return collected


def extract_fx_rates(session: requests.Session) -> List[Dict[str, Any]]:
    """Fetches EUR reference rates and flattens them into rows for Spark broadcast join."""
    logger.info("Fetching FX reference rates from Frankfurter API...")
    response = session.get(FRANKFURTER_URL, timeout=15)
    response.raise_for_status()
    payload = response.json()
    base = payload.get("base", "EUR")
    rate_date = payload.get("date", datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    rates = payload.get("rates", {})

    rows = [{"base": base, "date": rate_date, "currency": "EUR", "rate_to_eur": 1.0}]
    for currency, rate_from_eur in rates.items():
        if rate_from_eur and rate_from_eur > 0:
            rows.append(
                {
                    "base": base,
                    "date": rate_date,
                    "currency": currency,
                    "rate_to_eur": round(1.0 / float(rate_from_eur), 6),
                }
            )
    return rows


def run_extraction(
    bronze_base_dir: str = "data/bronze",
    run_date: Optional[str] = None,
    metrics: Optional[PipelineMetrics] = None,
) -> Path:
    target_date = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    partition_dir = Path(bronze_base_dir) / target_date
    session = _build_session()
    tracker = metrics or PipelineMetrics()

    remotive_jobs = extract_remotive(session)
    remotive_path = partition_dir / "remotive.jsonl"
    _write_jsonl(remotive_jobs, remotive_path)
    tracker.record_source("remotive", len(remotive_jobs), str(remotive_path))

    arbeitnow_jobs = extract_arbeitnow(session)
    arbeitnow_path = partition_dir / "arbeitnow.jsonl"
    _write_jsonl(arbeitnow_jobs, arbeitnow_path)
    tracker.record_source("arbeitnow", len(arbeitnow_jobs), str(arbeitnow_path))

    fx_rows = extract_fx_rates(session)
    fx_path = partition_dir / "fx_rates.jsonl"
    _write_jsonl(fx_rows, fx_path)
    tracker.record_source("fx_rates", len(fx_rows), str(fx_path))

    logger.info(
        "Extraction complete: remotive=%d, arbeitnow=%d, fx_rates=%d -> %s",
        len(remotive_jobs),
        len(arbeitnow_jobs),
        len(fx_rows),
        partition_dir,
    )
    return partition_dir


if __name__ == "__main__":
    m = PipelineMetrics()
    try:
        run_extraction(metrics=m)
        m.finalize("SUCCESS")
    except Exception as exc:
        m.finalize("FAILED", error=str(exc))
        raise
    finally:
        m.save()