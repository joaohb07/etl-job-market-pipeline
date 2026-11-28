"""Unit and integration tests for PySpark Silver cleansing and Gold aggregations."""

import json
from pathlib import Path

from pyspark.sql import SparkSession

from src.schemas.job_schemas import REMOTIVE_RAW_SCHEMA
from src.transform.quality import validate_and_clean_silver
from src.transform.transformer import (
    parse_salary_string,
    run_transformation,
    transform_remotive,
)


def test_transform_remotive_normalizes_skills_and_generates_deterministic_id(
    spark: SparkSession,
) -> None:
    """Verifies field trimming, skill deduplication, and 16-char SHA-256 surrogate key generation."""
    raw_data = [
        {
            "id": 555,
            "url": "https://example.com/job/555",
            "title": "  Senior Data Engineer  ",
            "company_name": "  DataCorp  ",
            "category": "Data",
            "tags": [" Python ", "SPARK", "python", "", "  "],
            "job_type": "full_time",
            "publication_date": "2026-11-28T10:00:00",
            "candidate_required_location": "Europe",
            "salary": "$90k - $120k",
        }
    ]
    df_raw = spark.createDataFrame(raw_data, schema=REMOTIVE_RAW_SCHEMA)
    result = transform_remotive(df_raw, "2026-11-28T12-00-00Z").collect()[0]

    assert result["title"] == "Senior Data Engineer"
    assert result["company"] == "DataCorp"
    assert result["is_remote"] is True
    assert result["skills"] == ["python", "spark", "data"]
    assert len(result["job_id"]) == 16


def test_parse_salary_string_extracts_currency_and_k_suffix() -> None:
    """Tests salary regex parser across USD shorthand, formatted EUR, and null values."""
    assert parse_salary_string("$80k - $120k") == ("USD", 80000.0, 120000.0)
    assert parse_salary_string("€60,000 - €75,000") == ("EUR", 60000.0, 75000.0)
    assert parse_salary_string(None) == (None, None, None)


def test_validate_and_clean_silver_enforces_quality_rules(spark: SparkSession) -> None:
    """Verifies mandatory field filtering, deduplication, and inverted salary sanitization."""
    rows = [
        ("id-1", "remotive", "Data Engineer", "Acme", 80000.0, 100000.0),
        ("id-1", "remotive", "Data Engineer Duplicate", "Acme", 80000.0, 100000.0),
        ("id-2", "arbeitnow", "", "MissingTitleCo", 50000.0, 60000.0),
        ("id-3", "remotive", "Inverted Salary Role", "BadRangeCo", 120000.0, 90000.0),
    ]
    df = spark.createDataFrame(
        rows,
        ["job_id", "source", "title", "company", "salary_min_eur", "salary_max_eur"],
    )

    clean_df, report = validate_and_clean_silver(df)
    cleaned_rows = {r["job_id"]: r for r in clean_df.collect()}

    assert report.passed is True
    assert report.total_input_rows == 4
    assert report.invalid_required_fields == 1
    assert report.duplicates_removed == 1
    assert report.invalid_salary_ranges_sanitized == 1
    assert report.rows_valid == 2
    assert cleaned_rows["id-3"]["salary_min_eur"] is None
    assert cleaned_rows["id-3"]["salary_max_eur"] is None


def test_run_transformation_end_to_end_writes_silver_and_gold(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Runs full Bronze -> Silver -> Gold Parquet materialization and verifies Gold aggregates."""
    run_timestamp = "2026-11-28T12-00-00Z"
    bronze_dir = tmp_path / "bronze" / run_timestamp
    bronze_dir.mkdir(parents=True)

    (bronze_dir / "remotive.jsonl").write_text(
        json.dumps(
            {
                "id": "1",
                "url": "https://example.com/1",
                "title": "PySpark Engineer",
                "company_name": "SparkLabs",
                "category": "Data",
                "tags": ["python", "pyspark"],
                "job_type": "full_time",
                "publication_date": "2026-11-28T08:00:00",
                "candidate_required_location": "Remote",
                "salary": "$100k - $120k",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (bronze_dir / "arbeitnow.jsonl").write_text(
        json.dumps(
            {
                "slug": "de-2",
                "company_name": "EuroTech",
                "title": "Data Platform Engineer",
                "remote": True,
                "url": "https://example.com/2",
                "tags": ["python", "docker"],
                "job_types": ["Full-time"],
                "location": "Berlin",
                "created_at": 1732350000,
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (bronze_dir / "fx_rates.jsonl").write_text(
        "\n".join(
            [
                json.dumps({"currency": "EUR", "to_eur_rate": 1.0, "date": "2026-11-28"}),
                json.dumps({"currency": "USD", "to_eur_rate": 0.9, "date": "2026-11-28"}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    metrics_dict: dict = {}
    silver_dir = tmp_path / "silver" / "jobs"
    gold_dir = tmp_path / "gold"

    report = run_transformation(
        bronze_dir=str(bronze_dir),
        silver_dir=str(silver_dir),
        gold_dir=str(gold_dir),
        run_timestamp=run_timestamp,
        metrics=metrics_dict,
        spark=spark,
    )

    assert report["passed"] is True
    assert report["rows_valid"] == 2
    assert metrics_dict["silver"]["rows_valid"] == 2

    top_skills = spark.read.parquet(str(gold_dir / "top_skills")).collect()
    skills_counts = {row["skill"]: row["job_count"] for row in top_skills}
    assert skills_counts["python"] == 2
    assert skills_counts["pyspark"] == 1
    assert skills_counts["docker"] == 1