import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, BooleanType, DoubleType, StringType, StructField, StructType

from etl.src.transform.quality import report_to_dict, validate_and_clean_silver
from etl.src.transform.spark_session import get_spark_session

logger = logging.getLogger(__name__)

# Schemas de leitura alinhados aos ficheiros JSONL da camada Bronze
REMOTIVE_JSONL_SCHEMA = StructType(
    [
        StructField("id", StringType(), True),
        StructField("url", StringType(), True),
        StructField("title", StringType(), True),
        StructField("company_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("tags", ArrayType(StringType()), True),
        StructField("job_type", StringType(), True),
        StructField("publication_date", StringType(), True),
        StructField("candidate_required_location", StringType(), True),
        StructField("salary", StringType(), True),
    ]
)

ARBEITNOW_JSONL_SCHEMA = StructType(
    [
        StructField("slug", StringType(), True),
        StructField("company_name", StringType(), True),
        StructField("title", StringType(), True),
        StructField("remote", BooleanType(), True),
        StructField("url", StringType(), True),
        StructField("tags", ArrayType(StringType()), True),
        StructField("job_types", ArrayType(StringType()), True),
        StructField("location", StringType(), True),
        StructField("created_at", StringType(), True),
    ]
)

FX_RATES_JSONL_SCHEMA = StructType(
    [
        StructField("base", StringType(), True),
        StructField("date", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("rate_to_eur", DoubleType(), True),
    ]
)


def _normalize_skills_expr(col_name: str = "tags") -> F.Column:
    """Normaliza array de skills para lowercase sem espaços nem itens vazios."""
    cleaned = F.expr(
        f"filter(transform(coalesce({col_name}, array()), x -> lower(trim(x))), x -> x != '')"
    )
    return F.array_distinct(cleaned)


def _parse_salary_columns(df: DataFrame) -> DataFrame:
    """
    Extrai moeda e valores mínimo/máximo a partir de texto livre de salário
    (ex: '$80k - $120k', '€60,000 - €75,000', '£55k').
    """
    salary_clean = F.regexp_replace(F.coalesce(F.col("salary_raw"), F.lit("")), ",", "")

    detected_currency = (
        F.when(salary_clean.contains("€") | F.upper(salary_clean).contains("EUR"), F.lit("EUR"))
        .when(salary_clean.contains("£") | F.upper(salary_clean).contains("GBP"), F.lit("GBP"))
        .when(F.upper(salary_clean).contains("CAD"), F.lit("CAD"))
        .when(F.upper(salary_clean).contains("CHF"), F.lit("CHF"))
        .when(salary_clean.contains("$") | F.upper(salary_clean).contains("USD"), F.lit("USD"))
        .otherwise(F.lit("USD"))
    )

    min_num = F.regexp_extract(salary_clean, r"(\d+(?:\.\d+)?)\s*[kK]?", 1)
    min_has_k = F.regexp_extract(salary_clean, r"\d+(?:\.\d+)?\s*([kK])", 1) != ""

    max_num = F.regexp_extract(salary_clean, r"-\s*[$€£]?\s*(\d+(?:\.\d+)?)\s*[kK]?", 1)
    max_has_k = F.regexp_extract(salary_clean, r"-\s*[$€£]?\s*\d+(?:\.\d+)?\s*([kK])", 1) != ""

    min_val = F.when(min_num != "", min_num.cast("double") * F.when(min_has_k, 1000.0).otherwise(1.0))
    max_val = F.when(
        max_num != "", max_num.cast("double") * F.when(max_has_k, 1000.0).otherwise(1.0)
    ).otherwise(min_val)

    return (
        df.withColumn("salary_currency", detected_currency)
        .withColumn("salary_min_orig", min_val)
        .withColumn("salary_max_orig", max_val)
    )


def transform_remotive(df_raw: DataFrame, ingested_ts: F.Column) -> DataFrame:
    """Mapeia o DataFrame bruto da Remotive para o schema canónico Silver."""
    return df_raw.select(
        F.sha2(F.concat_ws("::", F.lit("remotive"), F.col("id").cast("string")), 256).alias("job_id"),
        F.lit("remotive").alias("source"),
        F.trim(F.col("title")).alias("title"),
        F.trim(F.col("company_name")).alias("company"),
        F.coalesce(F.trim(F.col("candidate_required_location")), F.lit("Worldwide")).alias("location"),
        F.lit(True).alias("is_remote"),
        _normalize_skills_expr("tags").alias("skills"),
        F.col("salary").alias("salary_raw"),
        F.col("url").alias("url"),
        F.to_timestamp(F.col("publication_date")).alias("published_at"),
        ingested_ts.alias("ingested_at"),
    )


def transform_arbeitnow(df_raw: DataFrame, ingested_ts: F.Column) -> DataFrame:
    """Mapeia o DataFrame bruto da Arbeitnow para o schema canónico Silver."""
    # created_at pode vir como epoch unix em segundos (string) ou timestamp ISO
    parsed_created_at = F.when(
        F.col("created_at").rlike(r"^\d+$"),
        F.to_timestamp(F.from_unixtime(F.col("created_at").cast("long"))),
    ).otherwise(F.to_timestamp(F.col("created_at")))

    return df_raw.select(
        F.sha2(F.concat_ws("::", F.lit("arbeitnow"), F.col("slug")), 256).alias("job_id"),
        F.lit("arbeitnow").alias("source"),
        F.trim(F.col("title")).alias("title"),
        F.trim(F.col("company_name")).alias("company"),
        F.coalesce(F.trim(F.col("location")), F.lit("Unspecified")).alias("location"),
        F.coalesce(F.col("remote"), F.lit(False)).alias("is_remote"),
        _normalize_skills_expr("tags").alias("skills"),
        F.lit(None).cast("string").alias("salary_raw"),
        F.col("url").alias("url"),
        parsed_created_at.alias("published_at"),
        ingested_ts.alias("ingested_at"),
    )


def build_gold_datasets(silver_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Gera tabelas analíticas Gold: ranking de skills e resumo por fonte."""
    top_skills_df = (
        silver_df.select("run_date", "source", F.explode("skills").alias("skill"))
        .groupBy("run_date", "skill")
        .agg(F.count("*").alias("job_count"))
        .orderBy(F.desc("job_count"), F.asc("skill"))
    )

    source_summary_df = (
        silver_df.groupBy("run_date", "source")
        .agg(
            F.count("*").alias("total_jobs"),
            F.sum(F.when(F.col("is_remote"), 1).otherwise(0)).alias("remote_jobs"),
            F.round(F.avg("salary_min_eur"), 2).alias("avg_salary_min_eur"),
            F.round(F.avg("salary_max_eur"), 2).alias("avg_salary_max_eur"),
        )
        .withColumn(
            "remote_share_pct",
            F.round((F.col("remote_jobs") / F.col("total_jobs")) * 100.0, 2),
        )
    )

    return top_skills_df, source_summary_df


def run_transformation(
    run_date: str | None = None,
    bronze_base_dir: str | Path = "data/bronze",
    silver_base_dir: str | Path = "data/silver",
    gold_base_dir: str | Path = "data/gold",
    metrics_path: str | Path = "metrics/last_run.json",
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Executa a transformação Bronze -> Silver -> Gold com Data Quality Checks."""
    date_partition = run_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    bronze_dir = Path(bronze_base_dir) / date_partition

    if not bronze_dir.exists():
        raise FileNotFoundError(f"Bronze partition not found: {bronze_dir}")

    spark_session = spark or get_spark_session()
    started_at = datetime.now(timezone.utc)
    ingested_ts = F.lit(started_at.isoformat()).cast("timestamp")

    # 1. Leitura com schema enforcement
    remotive_raw = spark_session.read.schema(REMOTIVE_JSONL_SCHEMA).json(
        str(bronze_dir / "remotive.jsonl")
    )
    arbeitnow_raw = spark_session.read.schema(ARBEITNOW_JSONL_SCHEMA).json(
        str(bronze_dir / "arbeitnow.jsonl")
    )
    fx_raw = spark_session.read.schema(FX_RATES_JSONL_SCHEMA).json(
        str(bronze_dir / "fx_rates.jsonl")
    )

    # 2. Normalização para schema canónico + Union
    remotive_norm = transform_remotive(remotive_raw, ingested_ts)
    arbeitnow_norm = transform_arbeitnow(arbeitnow_raw, ingested_ts)
    unified_df = remotive_norm.unionByName(arbeitnow_norm)

    # 3. Extração salarial + Broadcast Join com taxas de câmbio (EUR)
    parsed_salary_df = _parse_salary_columns(unified_df)
    fx_lookup = fx_raw.select(
        F.upper(F.col("currency")).alias("fx_currency"),
        F.col("rate_to_eur"),
    )

    enriched_df = (
        parsed_salary_df.join(
            F.broadcast(fx_lookup),
            parsed_salary_df["salary_currency"] == fx_lookup["fx_currency"],
            how="left",
        )
        .withColumn("rate", F.coalesce(F.col("rate_to_eur"), F.lit(1.0)))
        .withColumn("salary_min_eur", F.round(F.col("salary_min_orig") * F.col("rate"), 2))
        .withColumn("salary_max_eur", F.round(F.col("salary_max_orig") * F.col("rate"), 2))
        .withColumn("run_date", F.lit(date_partition))
        .select(
            "job_id",
            "source",
            "title",
            "company",
            "location",
            "is_remote",
            "skills",
            "salary_raw",
            "salary_min_eur",
            "salary_max_eur",
            "url",
            "published_at",
            "ingested_at",
            "run_date",
        )
    )

    # 4. Data Quality Checks
    silver_df, dq_report = validate_and_clean_silver(enriched_df)
    if not dq_report.passed:
        raise ValueError(f"Data quality check failed: {report_to_dict(dq_report)}")

    # 5. Escrita Parquet (Silver & Gold)
    silver_out = Path(silver_base_dir) / "jobs"
    silver_df.write.mode("overwrite").partitionBy("run_date", "source").parquet(str(silver_out))

    top_skills_df, source_summary_df = build_gold_datasets(silver_df)
    top_skills_df.write.mode("overwrite").partitionBy("run_date").parquet(
        str(Path(gold_base_dir) / "top_skills")
    )
    source_summary_df.write.mode("overwrite").partitionBy("run_date").parquet(
        str(Path(gold_base_dir) / "source_summary")
    )

    finished_at = datetime.now(timezone.utc)
    transform_duration_ms = round((finished_at - started_at).total_seconds() * 1000, 1)

    # 6. Atualiza telemetria em metrics/last_run.json
    metrics_file = Path(metrics_path)
    existing_metrics: dict[str, Any] = {}
    if metrics_file.exists():
        existing_metrics = json.loads(metrics_file.read_text(encoding="utf-8"))

    existing_metrics["status"] = "SUCCESS"
    existing_metrics["transform_duration_ms"] = transform_duration_ms
    existing_metrics["silver"] = report_to_dict(dq_report)
    existing_metrics["outputs"] = {
        "silver_jobs_path": str(silver_out),
        "gold_top_skills_path": str(Path(gold_base_dir) / "top_skills"),
        "gold_source_summary_path": str(Path(gold_base_dir) / "source_summary"),
    }

    metrics_file.parent.mkdir(parents=True, exist_ok=True)
    metrics_file.write_text(json.dumps(existing_metrics, indent=2), encoding="utf-8")

    logger.info(
        "Transformation complete: valid=%d, dropped=%d -> %s",
        dq_report.rows_valid,
        dq_report.rows_dropped,
        silver_out,
    )
    return existing_metrics


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    )
    result = run_transformation()
    print(json.dumps(result, indent=2))