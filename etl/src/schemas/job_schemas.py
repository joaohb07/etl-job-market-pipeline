"""Explicit PySpark StructType schema contracts for Bronze and Silver datasets.

Defining explicit schemas prevents expensive schema-inference passes on raw JSON
files and documents the structural contract between ingestion and transformation.
"""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Raw schema for Remotive API payloads (data/bronze/<run_timestamp>/remotive.jsonl)
REMOTIVE_RAW_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), nullable=False),
        StructField("url", StringType(), nullable=True),
        StructField("title", StringType(), nullable=True),
        StructField("company_name", StringType(), nullable=True),
        StructField("category", StringType(), nullable=True),
        StructField("tags", ArrayType(StringType()), nullable=True),
        StructField("job_type", StringType(), nullable=True),
        StructField("publication_date", StringType(), nullable=True),
        StructField("candidate_required_location", StringType(), nullable=True),
        StructField("salary", StringType(), nullable=True),
    ]
)

# Raw schema for Arbeitnow API payloads (data/bronze/<run_timestamp>/arbeitnow.jsonl)
ARBEITNOW_RAW_SCHEMA = StructType(
    [
        StructField("slug", StringType(), nullable=False),
        StructField("company_name", StringType(), nullable=True),
        StructField("title", StringType(), nullable=True),
        StructField("remote", BooleanType(), nullable=True),
        StructField("url", StringType(), nullable=True),
        StructField("tags", ArrayType(StringType()), nullable=True),
        StructField("job_types", ArrayType(StringType()), nullable=True),
        StructField("location", StringType(), nullable=True),
        StructField("created_at", IntegerType(), nullable=True),
    ]
)

# Raw schema for Frankfurter FX rates (data/bronze/<run_timestamp>/fx_rates.jsonl)
FX_RATES_SCHEMA = StructType(
    [
        StructField("base", StringType(), nullable=False),
        StructField("date", StringType(), nullable=False),
        StructField("currency", StringType(), nullable=False),
        StructField("rate_to_eur", DoubleType(), nullable=False),
    ]
)

# Canonical Silver schema after normalization, deduplication, and FX conversion
SILVER_JOB_SCHEMA = StructType(
    [
        StructField("job_id", StringType(), nullable=False),
        StructField("source", StringType(), nullable=False),
        StructField("title", StringType(), nullable=False),
        StructField("company", StringType(), nullable=False),
        StructField("location", StringType(), nullable=True),
        StructField("is_remote", BooleanType(), nullable=False),
        StructField("skills", ArrayType(StringType()), nullable=False),
        StructField("salary_min_eur", DoubleType(), nullable=True),
        StructField("salary_max_eur", DoubleType(), nullable=True),
        StructField("published_at", TimestampType(), nullable=True),
        StructField("ingested_at", TimestampType(), nullable=False),
    ]
)