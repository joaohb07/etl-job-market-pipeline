from dataclasses import asdict, dataclass
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class DataQualityReport:
    total_input_rows: int
    duplicates_removed: int
    invalid_required_fields: int
    invalid_salary_ranges_sanitized: int
    rows_valid: int
    rows_dropped: int
    passed: bool


def validate_and_clean_silver(df: DataFrame) -> tuple[DataFrame, DataQualityReport]:
    """
    Executa verificações de qualidade de dados no DataFrame Silver:
    1. Garante campos obrigatórios (job_id, title, company) não nulos/vazios.
    2. Remove duplicados por job_id.
    3. Sanitiza intervalos salariais inconsistentes (min > max ou valores <= 0).
    """
    total_input = df.count()

    # 1. Validação de campos obrigatórios não vazios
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

    # 2. Deduplicação por chave determinística job_id
    df_dedup = df_non_null.dropDuplicates(["job_id"])
    after_dedup = df_dedup.count()
    duplicates_removed = after_non_null - after_dedup

    # 3. Sanitização de salários inválidos (<= 0 ou min > max)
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
    return asdict(report)