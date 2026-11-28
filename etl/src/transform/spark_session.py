"""Factory helper for configuring local Apache Spark sessions."""

from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "job-market-etl") -> SparkSession:
    """Creates or retrieves a UTC-configured local SparkSession.

    Disables the Spark Web UI to conserve memory and avoid port collisions inside
    containerized batch environments.

    Args:
        app_name: Application name registered with the Spark context.

    Returns:
        A configured ``SparkSession`` instance.
    """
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