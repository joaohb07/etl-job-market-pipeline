from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "job-market-etl") -> SparkSession:
    """Cria ou reutiliza uma SparkSession local configurada para o pipeline ETL."""
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark