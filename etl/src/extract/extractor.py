"""Bronze-layer ingestion client for external job boards and FX rate APIs.

Fetches raw JSON payloads from Remotive, Arbeitnow, and Frankfurter using
resilient HTTP sessions with exponential backoff, writes newline-delimited JSON
(JSONL) files into timestamped Bronze partitions, and prunes stale snapshots to
maintain bounded disk usage.
"""

import json
import logging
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
    """Creates an HTTP session configured with automatic retry and backoff.

    Retries transient HTTP errors (429 and 5xx) up to three times to protect
    scheduled runs against temporary upstream rate limits or outages.

    Returns:
        A configured ``requests.Session`` instance.
    """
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
    """Fetches remote software and tech job listings from the Remotive public API.

    Args:
        session: Reusable HTTP session with retry policies attached.

    Returns:
        A list of raw job dictionaries from the ``jobs`` response field.

    Raises:
        requests.HTTPError: If the upstream API returns a non-2xx status code.
    """
    logger.info("Fetching jobs from Remotive API...")
    resp = session.get(REMOTIVE_URL, timeout=20)
    resp.raise_for_status()
    return resp.json().get("jobs", [])


def fetch_arbeitnow_jobs(session: requests.Session, max_pages: int = 3) -> List[Dict[str, Any]]:
    """Fetches paginated European and remote job postings from Arbeitnow.

    Follows cursor-based ``links.next`` pagination up to ``max_pages`` to bound
    ingestion latency and payload size per scheduled run.

    Args:
        session: Reusable HTTP session with retry policies attached.
        max_pages: Maximum number of API pages to traverse. Defaults to 3.

    Returns:
        Aggregated list of raw job dictionaries across fetched pages.

    Raises:
        requests.HTTPError: If any paginated request fails.
    """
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
    """Fetches daily foreign exchange reference rates and computes EUR multipliers.

    Frankfurter returns conversion rates *from* EUR (``1 EUR = X CUR``). This
    function inverts each rate (``1 / X``) so downstream Silver transformations
    can normalize foreign salaries directly into EUR via multiplication.

    Args:
        session: Reusable HTTP session with retry policies attached.

    Returns:
        A list of currency conversion records containing ``currency``,
        ``to_eur_rate``, and reference ``date``.

    Raises:
        requests.HTTPError: If the Frankfurter API request fails.
    """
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
    """Serializes a list of dictionaries into a UTF-8 JSON Lines (JSONL) file.

    JSONL is used instead of monolithic JSON arrays so PySpark can read records
    in parallel without loading the entire document into driver memory.

    Args:
        path: Target file path to write.
        rows: List of JSON-serializable records.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def cleanup_previous_snapshots(base_dir: Path, keep_name: str) -> None:
    """Prunes older snapshot directories to enforce single-snapshot retention.

    Args:
        base_dir: Root directory containing timestamped Bronze snapshots.
        keep_name: Directory name of the active snapshot to preserve.
    """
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
    """Executes all Bronze extractors and persists raw datasets for a pipeline run.

    Args:
        bronze_base_dir: Base path for the Bronze storage layer.
        run_timestamp: Optional UTC timestamp identifier for partitioning.
        metrics: Optional telemetry dictionary updated in-place with source counts.

    Returns:
        Path to the newly populated Bronze snapshot directory.
    """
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

    # Remove older Bronze snapshots only after new JSONL files are safely written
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