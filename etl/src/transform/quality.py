"""Data quality validation rules and structured audit reporting for the Silver layer."""

from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class DataQualityReport:
    """Structured audit summary produced during Silver dataset validation.

    Attributes:
        total_input_rows: Total records entering validation.
        duplicates_removed: Records dropped due to duplicate ``job_id`` hashes.
        invalid_required_fields: Records dropped due to missing ``job_id``, ``title``, or ``company``.
        invalid_salary_ranges_sanitized: Records whose salary bounds were nullified due to ``min > max`` or ``<= 0``.
        rows_valid: Total clean records passing all Silver quality gates.
        rows_dropped: Total records excluded across all quality checks.
        passed: ``True`` if at least one valid record remains; otherwise ``False``.
    """

    total_input_rows: int
    duplicates_removed: int
    invalid_required_fields: int
    invalid_salary_ranges_sanitized: int
    rows_valid: int
    rows_dropped: int
    passed: bool


def validate_and_clean_silver(df: DataFrame) -> tuple[DataFrame, DataQualityReport]:
    """Validates mandatory attributes, deduplicates records, and sanitizes salaries.

    Args:
        df: Candidate Silver Spark DataFrame.

    Returns:
        A tuple containing the validated DataFrame and its ``DataQualityReport``.
    """
    total_input = df.count()

    # Gate 1: Enforce non-null, non-blank mandatory attributes
    valid_required_cond = (
        F.col("job_id").isNotNull()
        & (F.trim(F.col("job_id")) != "")
        & F.col("title").isNotNull()
        & (F.trim(F.col("title")) != "")
        & F.col("company").isNotNull()
        & (F.trim(F.col("company")) != "")
    )
    df_non_null = df.filter(valid_required_cond)
    after_non_null = df_non_null.count()
    invalid_required = total_input - after_non_null

    # Gate 2: Deduplicate using deterministic SHA-256 job_id
    df_dedup = df_non_null.dropDuplicates(["job_id"])
    after_dedup = df_dedup.count()
    duplicates_removed = after_non_null - after_dedup

    # Gate 3: Nullify non-positive or inverted salary ranges (min > max)
    invalid_salary_cond = (
        (F.col("salary_min_eur").isNotNull() & (F.col("salary_min_eur") <= 0))
        | (F.col("salary_max_eur").isNotNull() & (F.col("salary_max_eur") <= 0))
        | (
            F.col("salary_min_eur").isNotNull()
            & F.col("salary_max_eur").isNotNull()
            & (F.col("salary_min_eur") > F.col("salary_max_eur"))
        )
    )
    invalid_salaries_count = df_dedup.filter(invalid_salary_cond).count()

    df_clean = (
        df_dedup.withColumn("_invalid_salary", invalid_salary_cond)
        .withColumn(
            "salary_min_eur",
            F.when(F.col("_invalid_salary"), F.lit(None).cast("double")).otherwise(
                F.col("salary_min_eur")
            ),
        )
        .withColumn(
            "salary_max_eur",
            F.when(F.col("_invalid_salary"), F.lit(None).cast("double")).otherwise(
                F.col("salary_max_eur")
            ),
        )
        .drop("_invalid_salary")
    )

    rows_valid = after_dedup
    rows_dropped = total_input - rows_valid
    passed = rows_valid > 0

    report = DataQualityReport(
        total_input_rows=total_input,
        duplicates_removed=duplicates_removed,
        invalid_required_fields=invalid_required,
        invalid_salary_ranges_sanitized=invalid_salaries_count,
        rows_valid=rows_valid,
        rows_dropped=rows_dropped,
        passed=passed,
    )
    return df_clean, report


def report_to_dict(report: DataQualityReport) -> dict:
    """Serializes a ``DataQualityReport`` dataclass into a plain dictionary.

    Args:
        report: Quality audit instance.

    Returns:
        Dictionary representation suitable for JSON telemetry persistence.
    """
    return asdict(report)