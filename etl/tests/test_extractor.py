import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

from etl.src.extract.extractor import extract_fx_rates, run_extraction
from etl.src.observability.metrics import PipelineMetrics


def _mock_response(payload: dict, status_code: int = 200) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.json.return_value = payload
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}")
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_extract_fx_rates_inverts_eur_base_rates():
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response(
        {
            "base": "EUR",
            "date": "2026-11-28T12-00-00Z",
            "rates": {"USD": 1.10, "GBP": 0.85},
        }
    )

    rows = extract_fx_rates(session)
    by_currency = {row["currency"]: row["rate_to_eur"] for row in rows}

    assert by_currency["EUR"] == 1.0
    assert by_currency["USD"] == round(1.0 / 1.10, 6)
    assert by_currency["GBP"] == round(1.0 / 0.85, 6)


def test_run_extraction_writes_jsonl_and_updates_metrics(tmp_path: Path):
    session = MagicMock(spec=requests.Session)

    def side_effect(url, params=None, timeout=15):
        if "remotive.com" in url:
            return _mock_response(
                {
                    "jobs": [
                        {"id": 101, "title": "Data Engineer", "company_name": "Acme", "tags": ["Python", "Spark"]}
                    ]
                }
            )
        if "arbeitnow.com" in url:
            page = (params or {}).get("page", 1)
            if page == 1:
                return _mock_response(
                    {
                        "data": [
                            {"slug": "backend-dev-1", "title": "Backend Dev", "company_name": "Beta"}
                        ]
                    }
                )
            return _mock_response({"data": []})
        if "frankfurter.app" in url:
            return _mock_response({"base": "EUR", "date": "2026-11-28T12-00-00Z", "rates": {"USD": 1.10}})
        raise AssertionError(f"Unexpected URL: {url}")

    session.get.side_effect = side_effect
    metrics = PipelineMetrics()

    with patch("etl.src.extract.extractor._build_session", return_value=session):
        out_dir = run_extraction(
            bronze_base_dir=str(tmp_path / "bronze"),
            run_timestamp="2026-11-28T12-00-00Z",
            metrics=metrics,
        )

    assert out_dir == tmp_path / "bronze" / "2026-11-28T12-00-00Z"
    remotive_lines = (out_dir / "remotive.jsonl").read_text(encoding="utf-8").strip().splitlines()
    assert len(remotive_lines) == 1
    assert json.loads(remotive_lines[0])["id"] == 101

    assert metrics.data["sources"]["remotive"]["rows_extracted"] == 1
    assert metrics.data["sources"]["arbeitnow"]["rows_extracted"] == 1
    assert metrics.data["sources"]["fx_rates"]["rows_extracted"] == 2


def test_run_extraction_raises_on_upstream_api_failure(tmp_path: Path):
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _mock_response({}, status_code=503)

    with patch("etl.src.extract.extractor._build_session", return_value=session):
        with pytest.raises(requests.HTTPError):
            run_extraction(bronze_base_dir=str(tmp_path / "bronze"), run_timestamp="2026-11-28T12-00-00Z")