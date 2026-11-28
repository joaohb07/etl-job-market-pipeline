import json
import logging
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger("extractor")

REMOTIVE_URL = "https://remotive.com/api/remote-jobs?limit=100"
ARBEITNOW_URL = "https://www.arbeitnow.com/api/job-board-api"
FRANKFURTER_URL = "https://api.frankfurter.app/latest?from=EUR&to=USD,GBP,CAD,AUD,CHF"


def _build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "job-market-etl/1.0"})
    return session


def fetch_remotive_jobs(session: requests.Session) -> List[Dict[str, Any]]:
    logger.info("Fetching jobs from Remotive API...")
    resp = session.get(REMOTIVE_URL, timeout=20)
    resp.raise_for_status()
    return resp.json().get("jobs", [])


def fetch_arbeitnow_jobs(session: requests.Session, max_pages: int = 3) -> List[Dict[str, Any]]:
    logger.info("Fetching jobs from Arbeitnow API...")
    all_jobs: List[Dict[str, Any]] = []
    next_url: Optional[str] = ARBEITNOW_URL
    pages = 0
    while next_url and pages < max_pages:
        resp = session.get(next_url, timeout=20)
        resp.raise_for_status()
        body = resp.json()
        all_jobs.extend(body.get("data", []))
        next_url = body.get("links", {}).get("next")
        pages += 1
    return all_jobs


def fetch_fx_rates(session: requests.Session) -> List[Dict[str, Any]]:
    logger.info("Fetching FX reference rates from Frankfurter API...")
    resp = session.get(FRANKFURTER_URL, timeout=15)
    resp.raise_for_status()
    data = resp.json()
    eur_rates = data.get("rates", {})
    records = [{"currency": "EUR", "to_eur_rate": 1.0, "date": data.get("date")}]
    for currency, rate_from_eur in eur_rates.items():
        if rate_from_eur and rate_from_eur > 0:
            records.append(
                {
                    "currency": currency,
                    "to_eur_rate": round(1.0 / float(rate_from_eur), 6),
                    "date": data.get("date"),
                }
            )
    return records


def _write_jsonl(path: Path, rows: List[Dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def cleanup_previous_snapshots(base_dir: Path, keep_name: str) -> None:
    """Removes older partition/snapshot directories so only the latest snapshot remains on disk."""
    if not base_dir.exists():
        return
    for child in base_dir.iterdir():
        if child.is_dir() and child.name != keep_name:
            shutil.rmtree(child, ignore_errors=True)


def run_extraction(
    bronze_base_dir: str = "data/bronze",
    run_timestamp: Optional[str] = None,
    metrics: Optional[Dict[str, Any]] = None,
) -> Path:
    ts = run_timestamp or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H-%M-%SZ")
    bronze_root = Path(bronze_base_dir)
    out_dir = bronze_root / ts

    session = _build_session()
    remotive_rows = fetch_remotive_jobs(session)
    arbeitnow_rows = fetch_arbeitnow_jobs(session)
    fx_rows = fetch_fx_rates(session)

    _write_jsonl(out_dir / "remotive.jsonl", remotive_rows)
    _write_jsonl(out_dir / "arbeitnow.jsonl", arbeitnow_rows)
    _write_jsonl(out_dir / "fx_rates.jsonl", fx_rows)

    # Purga snapshots Bronze anteriores para manter consumo de disco constante
    cleanup_previous_snapshots(bronze_root, keep_name=ts)

    logger.info(
        "Extraction complete: remotive=%d, arbeitnow=%d, fx_rates=%d -> %s",
        len(remotive_rows),
        len(arbeitnow_rows),
        len(fx_rows),
        out_dir,
    )

    if metrics is not None:
        metrics["sources"] = {
            "remotive": {
                "rows_extracted": len(remotive_rows),
                "bronze_path": str(out_dir / "remotive.jsonl"),
            },
            "arbeitnow": {
                "rows_extracted": len(arbeitnow_rows),
                "bronze_path": str(out_dir / "arbeitnow.jsonl"),
            },
            "fx_rates": {
                "rows_extracted": len(fx_rows),
                "bronze_path": str(out_dir / "fx_rates.jsonl"),
            },
        }

    return out_dir
