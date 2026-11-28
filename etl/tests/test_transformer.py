import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from etl.src.transform.quality import validate_and_clean_silver
from etl.src.transform.transformer import (
    REMOTIVE_JSONL_SCHEMA,
    _parse_salary_columns,
    run_transformation,
    transform_remotive,
)


def test_transform_remotive_normalizes_skills_and_generates_deterministic_id(spark: SparkSession):
    raw_data = [
        {
            "id": "555",
            "url": "https://example.com/job/555",
            "title": "  Senior Data Engineer  ",
            "company_name": "  DataCorp  ",
            "category": "Data",
            "tags": [" Python ", "SPARK", "python", "", "  "],
            "job_type": "full_time",
            "publication_date": "2026-11-28T12-00-00ZT10:00:00",
            "candidate_required_location": "Europe",
            "salary": "$90k - $120k",
        }
    ]
    df_raw = spark.createDataFrame(raw_data, schema=REMOTIVE_JSONL_SCHEMA)
    result = transform_remotive(df_raw, F.current_timestamp()).collect()[0]

    assert result["title"] == "Senior Data Engineer"
    assert result["company"] == "DataCorp"
    assert result["is_remote"] is True
    assert result["skills"] == ["python", "spark"]
    assert len(result["job_id"]) == 64


def test_parse_salary_columns_extracts_currency_and_k_suffix(spark: SparkSession):
    df = spark.createDataFrame(
        [
            ("$80k - $120k",),
            ("€60,000 - €75,000",),
            (None,),
        ],
        ["salary_raw"],
    )
    rows = _parse_salary_columns(df).collect()

    assert rows[0]["salary_currency"] == "USD"
    assert rows[0]["salary_min_orig"] == 80000.0
    assert rows[0]["salary_max_orig"] == 120000.0

    assert rows[1]["salary_currency"] == "EUR"
    assert rows[1]["salary_min_orig"] == 60000.0
    assert rows[1]["salary_max_orig"] == 75000.0

    assert rows[2]["salary_min_orig"] is None
    assert rows[2]["salary_max_orig"] is None


def test_validate_and_clean_silver_enforces_quality_rules(spark: SparkSession):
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


def test_run_transformation_end_to_end_writes_silver_and_gold(spark: SparkSession, tmp_path: Path):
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
                "publication_date": "2026-11-28T12-00-00ZT08:00:00",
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
                "created_at": "1732350000",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    (bronze_dir / "fx_rates.jsonl").write_text(
        "\n".join(
            [
                json.dumps({"base": "EUR", "date": run_timestamp, "currency": "EUR", "rate_to_eur": 1.0}),
                json.dumps({"base": "EUR", "date": run_timestamp, "currency": "USD", "rate_to_eur": 0.9}),
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    metrics_file = tmp_path / "metrics" / "last_run.json"
    result = run_transformation(
        run_timestamp=run_timestamp,
        bronze_base_dir=tmp_path / "bronze",
        silver_base_dir=tmp_path / "silver",
        gold_base_dir=tmp_path / "gold",
        metrics_path=metrics_file,
        spark=spark,
    )

    assert result["status"] == "SUCCESS"
    assert result["silver"]["rows_valid"] == 2

    top_skills = spark.read.parquet(str(tmp_path / "gold" / "top_skills")).collect()
    skills_counts = {row["skill"]: row["job_count"] for row in top_skills}
    assert skills_counts["python"] == 2
    assert skills_counts["pyspark"] == 1
    assert skills_counts["docker"] == 1