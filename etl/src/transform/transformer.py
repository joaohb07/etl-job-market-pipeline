"""PySpark transformation engine for Silver cleansing and Gold aggregations.

Reads raw Bronze JSONL files, normalizes heterogeneous job board schemas into a
canonical Silver model, converts multi-currency salary bands into EUR, enforces
data quality constraints, and materializes Hive-partitioned Parquet tables for
downstream DuckDB analytical queries.
"""

import hashlib
import logging
import re
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, DoubleType, StringType

logger = logging.getLogger(__name__)


def get_spark_session(app_name: str = "JobMarketETL") -> SparkSession:
    """Initializes a local PySpark session tuned for containerized execution.

    Configures dynamic partition overwrite mode and bounds driver memory to 1 GB
    so Spark runs reliably inside resource-constrained Docker containers.

    Args:
        app_name: Identifier displayed in Spark execution logs.

    Returns:
        An active ``SparkSession`` instance.
    """
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def generate_job_id(source: str, external_id: str, title: str, company: str) -> str:
    """Computes a deterministic 16-character SHA-256 surrogate key for a job.

    Combining source identifier, upstream ID/slug, and normalized title/company
    ensures idempotent deduplication across repeated ingestions.

    Args:
        source: Upstream job board name (e.g., ``remotive``, ``arbeitnow``).
        external_id: Native identifier or slug from the source API.
        title: Job role title.
        company: Hiring organization name.

    Returns:
        A 16-character hexadecimal hash string.
    """
    raw = f"{source}|{external_id}|{title.strip().lower()}|{company.strip().lower()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


def normalize_skills_list(tags: Optional[List[str]], category: Optional[str] = None) -> List[str]:
    """Cleans, deduplicates, and lowercases skill tags for a job posting.

    Args:
        tags: Optional list of raw skill or keyword strings from the source API.
        category: Optional high-level job category appended as an additional tag.

    Returns:
        An ordered list of unique, lowercase skill tokens (max 40 chars each).
    """
    seen = set()
    cleaned: List[str] = []
    items = list(tags or [])
    if category:
        items.append(category)

    for item in items:
        if not item or not isinstance(item, str):
            continue
        token = re.sub(r"\s+", " ", item.strip().lower())
        if token and len(token) <= 40 and token not in seen:
            seen.add(token)
            cleaned.append(token)
    return cleaned


def parse_salary_string(salary_raw: Optional[str]) -> Tuple[Optional[str], Optional[float], Optional[float]]:
    """Extracts currency code and numeric min/max bounds from free-text salaries.

    Handles formats such as ``"$120k - $150k"``, ``"€80,000"``, or ``"£65k"``.
    Numbers below 1,000 without a ``k`` suffix are ignored to avoid misinterpreting
    hourly rates or non-salary numbers as annual figures.

    Args:
        salary_raw: Raw salary text string from the job listing.

    Returns:
        A tuple of ``(currency_code, min_salary, max_salary)``, or ``(None, None, None)``
        when no valid compensation figures can be parsed.
    """
    if not salary_raw or not isinstance(salary_raw, str):
        return None, None, None

    text = salary_raw.strip()
    if not text:
        return None, None, None

    currency = "USD"
    if "€" in text or "EUR" in text.upper():
        currency = "EUR"
    elif "£" in text or "GBP" in text.upper():
        currency = "GBP"
    elif "CAD" in text.upper() or "C$" in text:
        currency = "CAD"
    elif "AUD" in text.upper() or "A$" in text:
        currency = "AUD"
    elif "CHF" in text.upper():
        currency = "CHF"

    matches = re.findall(r"(\d+(?:[.,]\d+)?)\s*([kK]?)", text)
    values: List[float] = []
    for num_str, suffix in matches:
        num = float(num_str.replace(",", ""))
        if suffix.lower() == "k":
            num *= 1000.0
        if num >= 1000:
            values.append(num)

    if not values:
        return currency, None, None
    if len(values) == 1:
        return currency, values[0], values[0]
    return currency, min(values[0], values[1]), max(values[0], values[1])


def transform_remotive(df: DataFrame, run_timestamp: str) -> DataFrame:
    """Projects raw Remotive records onto the canonical Silver schema.

    Args:
        df: Raw Spark DataFrame loaded from ``remotive.jsonl``.
        run_timestamp: Active pipeline partition timestamp.

    Returns:
        Normalized Silver-compatible DataFrame for Remotive listings.
    """
    job_id_udf = F.udf(
        lambda ext_id, title, comp: generate_job_id("remotive", str(ext_id or ""), title or "", comp or ""),
        StringType(),
    )
    skills_udf = F.udf(normalize_skills_list, ArrayType(StringType()))
    salary_curr_udf = F.udf(lambda s: parse_salary_string(s)[0], StringType())
    salary_min_udf = F.udf(lambda s: parse_salary_string(s)[1], DoubleType())
    salary_max_udf = F.udf(lambda s: parse_salary_string(s)[2], DoubleType())

    return df.select(
        job_id_udf(F.col("id"), F.col("title"), F.col("company_name")).alias("job_id"),
        F.lit("remotive").alias("source"),
        F.trim(F.col("title")).alias("title"),
        F.trim(F.col("company_name")).alias("company"),
        F.coalesce(F.trim(F.col("candidate_required_location")), F.lit("Remote")).alias("location"),
        F.lit(True).alias("is_remote"),
        skills_udf(F.col("tags"), F.col("category")).alias("skills"),
        F.col("salary").cast(StringType()).alias("salary_raw"),
        salary_curr_udf(F.col("salary")).alias("salary_currency"),
        salary_min_udf(F.col("salary")).alias("salary_min"),
        salary_max_udf(F.col("salary")).alias("salary_max"),
        F.col("url").cast(StringType()).alias("url"),
        F.col("publication_date").cast(StringType()).alias("published_at"),
        F.lit(run_timestamp).alias("run_timestamp"),
    )


def transform_arbeitnow(df: DataFrame, run_timestamp: str) -> DataFrame:
    """Projects raw Arbeitnow records onto the canonical Silver schema.

    Args:
        df: Raw Spark DataFrame loaded from ``arbeitnow.jsonl``.
        run_timestamp: Active pipeline partition timestamp.

    Returns:
        Normalized Silver-compatible DataFrame for Arbeitnow listings.
    """
    job_id_udf = F.udf(
        lambda slug, title, comp: generate_job_id("arbeitnow", str(slug or ""), title or "", comp or ""),
        StringType(),
    )
    skills_udf = F.udf(lambda tags: normalize_skills_list(tags, None), ArrayType(StringType()))

    return df.select(
        job_id_udf(F.col("slug"), F.col("title"), F.col("company_name")).alias("job_id"),
        F.lit("arbeitnow").alias("source"),
        F.trim(F.col("title")).alias("title"),
        F.trim(F.col("company_name")).alias("company"),
        F.coalesce(F.trim(F.col("location")), F.lit("Unspecified")).alias("location"),
        F.coalesce(F.col("remote").cast("boolean"), F.lit(False)).alias("is_remote"),
        skills_udf(F.col("tags")).alias("skills"),
        F.lit(None).cast(StringType()).alias("salary_raw"),
        F.lit(None).cast(StringType()).alias("salary_currency"),
        F.lit(None).cast(DoubleType()).alias("salary_min"),
        F.lit(None).cast(DoubleType()).alias("salary_max"),
        F.col("url").cast(StringType()).alias("url"),
        F.from_unixtime(F.col("created_at")).alias("published_at"),
        F.lit(run_timestamp).alias("run_timestamp"),
    )


def apply_fx_normalization(jobs_df: DataFrame, fx_df: DataFrame) -> DataFrame:
    """Converts extracted salary bounds into EUR via a left join with FX rates.

    Args:
        jobs_df: Unified Silver DataFrame containing raw currency and salary columns.
        fx_df: Reference DataFrame mapping currency codes to ``to_eur_rate``.

    Returns:
        DataFrame enriched with rounded ``salary_min_eur`` and ``salary_max_eur`` columns.
    """
    joined = jobs_df.join(
        fx_df.select(F.col("currency").alias("fx_curr"), F.col("to_eur_rate")),
        jobs_df["salary_currency"] == F.col("fx_curr"),
        how="left",
    )
    rate = F.coalesce(F.col("to_eur_rate"), F.lit(1.0))
    return (
        joined.withColumn("salary_min_eur", F.round(F.col("salary_min") * rate, 2))
        .withColumn("salary_max_eur", F.round(F.col("salary_max") * rate, 2))
        .drop("fx_curr", "to_eur_rate")
    )


def validate_and_clean_silver(df: DataFrame) -> Tuple[DataFrame, Dict[str, Any]]:
    """Enforces Silver data quality rules and builds an audit report.

    Applies three sequential quality gates:
    1. Deduplicates postings by deterministic ``job_id``.
    2. Drops records missing mandatory ``job_id``, ``title``, or ``company`` values.
    3. Nullifies inverted salary bands where ``salary_min_eur > salary_max_eur``.

    Args:
        df: Enriched Silver DataFrame prior to quality filtering.

    Returns:
        A tuple containing the cleaned DataFrame and a quality metrics dictionary.
    """
    total_input = df.count()

    deduped = df.dropDuplicates(["job_id"])
    after_dedup = deduped.count()
    duplicates_removed = total_input - after_dedup

    valid_required = deduped.filter(
        F.col("job_id").isNotNull()
        & (F.length(F.trim(F.col("title"))) > 0)
        & (F.length(F.trim(F.col("company"))) > 0)
    )
    after_required = valid_required.count()
    invalid_required = after_dedup - after_required

    invalid_salary_count = valid_required.filter(
        F.col("salary_min_eur").isNotNull()
        & F.col("salary_max_eur").isNotNull()
        & (F.col("salary_min_eur") > F.col("salary_max_eur"))
    ).count()

    cleaned = valid_required.withColumn(
        "salary_min_eur",
        F.when(
            F.col("salary_min_eur") > F.col("salary_max_eur"),
            F.lit(None).cast(DoubleType()),
        ).otherwise(F.col("salary_min_eur")),
    ).withColumn(
        "salary_max_eur",
        F.when(
            F.col("salary_min_eur").isNull() & F.col("salary_max_eur").isNotNull(),
            F.lit(None).cast(DoubleType()),
        ).otherwise(F.col("salary_max_eur")),
    )

    rows_valid = cleaned.count()
    rows_dropped = total_input - rows_valid

    quality_report = {
        "total_input_rows": total_input,
        "duplicates_removed": duplicates_removed,
        "invalid_required_fields": invalid_required,
        "invalid_salary_ranges_sanitized": invalid_salary_count,
        "rows_valid": rows_valid,
        "rows_dropped": rows_dropped,
        "passed": rows_valid > 0,
    }
    return cleaned, quality_report


def cleanup_previous_parquet_partitions(table_dir: Path, keep_partition: str) -> None:
    """Removes stale Hive partitions and leftover ``.spark-staging`` directories.

    Args:
        table_dir: Root directory of a Parquet table (Silver or Gold).
        keep_partition: Partition folder name to retain (e.g., ``run_timestamp=...``).
    """
    if not table_dir.exists():
        return
    for child in table_dir.iterdir():
        if child.is_dir() and child.name != keep_partition:
            shutil.rmtree(child, ignore_errors=True)


def run_transformation(
    bronze_dir: str,
    silver_dir: str = "data/silver/jobs",
    gold_dir: str = "data/gold",
    run_timestamp: Optional[str] = None,
    metrics: Optional[Dict[str, Any]] = None,
    spark: Optional[SparkSession] = None,
) -> Dict[str, Any]:
    """Executes the PySpark Silver and Gold transformation pipeline.

    Args:
        bronze_dir: Directory containing raw Bronze JSONL files for the run.
        silver_dir: Output root directory for the Silver ``jobs`` Parquet dataset.
        gold_dir: Output root directory for Gold analytical Parquet tables.
        run_timestamp: Optional UTC partition identifier; inferred from ``bronze_dir`` if omitted.
        metrics: Optional telemetry dictionary populated with Silver quality stats and output paths.
        spark: Optional pre-existing ``SparkSession`` (used by unit tests to reuse a single JVM).

    Returns:
        The Silver data quality audit dictionary.

    Raises:
        ValueError: If zero valid rows remain after Silver quality validation.
    """
    bronze_path = Path(bronze_dir)
    ts = run_timestamp or bronze_path.name

    local_spark = spark or get_spark_session()
    try:
        remotive_raw = local_spark.read.json(str(bronze_path / "remotive.jsonl"))
        arbeitnow_raw = local_spark.read.json(str(bronze_path / "arbeitnow.jsonl"))
        fx_raw = local_spark.read.json(str(bronze_path / "fx_rates.jsonl"))

        remotive_norm = transform_remotive(remotive_raw, ts)
        arbeitnow_norm = transform_arbeitnow(arbeitnow_raw, ts)

        combined = remotive_norm.unionByName(arbeitnow_norm)
        enriched = apply_fx_normalization(combined, fx_raw)

        silver_df, quality_report = validate_and_clean_silver(enriched)

        if not quality_report["passed"]:
            raise ValueError("Data quality check failed: 0 valid rows after Silver validation.")

        # Materialize Silver Parquet partitioned by snapshot timestamp and source
        silver_out = Path(silver_dir)
        silver_df.write.mode("overwrite").partitionBy("run_timestamp", "source").parquet(str(silver_out))
        cleanup_previous_parquet_partitions(silver_out, keep_partition=f"run_timestamp={ts}")

        # Gold Table 1: Exploded skill demand rankings
        top_skills_df = (
            silver_df.withColumn("skill", F.explode(F.col("skills")))
            .groupBy("run_timestamp", "skill")
            .agg(F.count("*").alias("job_count"))
            .orderBy(F.desc("job_count"), F.asc("skill"))
        )
        top_skills_out = Path(gold_dir) / "top_skills"
        top_skills_df.write.mode("overwrite").partitionBy("run_timestamp").parquet(str(top_skills_out))
        cleanup_previous_parquet_partitions(top_skills_out, keep_partition=f"run_timestamp={ts}")

        # Gold Table 2: Source volume, remote ratio, and EUR salary benchmarks
        source_summary_df = (
            silver_df.groupBy("run_timestamp", "source")
            .agg(
                F.count("*").alias("total_jobs"),
                F.sum(F.when(F.col("is_remote"), 1).otherwise(0)).alias("remote_jobs"),
                F.round(F.avg("salary_min_eur"), 2).alias("avg_salary_min_eur"),
                F.round(F.avg("salary_max_eur"), 2).alias("avg_salary_max_eur"),
            )
            .withColumn("remote_share_pct", F.round((F.col("remote_jobs") / F.col("total_jobs")) * 100, 1))
        )
        source_summary_out = Path(gold_dir) / "source_summary"
        source_summary_df.write.mode("overwrite").partitionBy("run_timestamp").parquet(str(source_summary_out))
        cleanup_previous_parquet_partitions(source_summary_out, keep_partition=f"run_timestamp={ts}")

        logger.info(
            "Transformation complete: valid=%d, dropped=%d -> %s",
            quality_report["rows_valid"],
            quality_report["rows_dropped"],
            silver_dir,
        )

        if metrics is not None:
            metrics["silver"] = quality_report
            metrics["outputs"] = {
                "silver_jobs_path": str(silver_out),
                "gold_top_skills_path": str(top_skills_out),
                "gold_source_summary_path": str(source_summary_out),
            }

        return quality_report
    finally:
        if spark is None:
            local_spark.stop()