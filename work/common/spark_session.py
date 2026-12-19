"""Shared functions for starting and stopping Spark sessions."""

import os

from pyspark.sql import SparkSession


def build_spark_session(app_name, master=None):
    """Start Spark using the project's existing resource configuration."""

    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )

    if master:
        builder = builder.master(master)

    # Optional tuning overrides for controlled benchmarks.
    # When unset, retain the existing Spark configuration.
    optional_settings = {
        "KK_SHUFFLE_PARTITIONS":
            "spark.sql.shuffle.partitions",

        "KK_AQE_ENABLED":
            "spark.sql.adaptive.enabled",

        "KK_AQE_PARTITION_BYTES":
            "spark.sql.adaptive.advisoryPartitionSizeInBytes",

        "KK_MAX_FILE_PARTITION_BYTES":
            "spark.sql.files.maxPartitionBytes",

        "KK_AQE_PARALLELISM_FIRST":
            "spark.sql.adaptive.coalescePartitions.parallelismFirst",
    }

    for env_name, spark_key in optional_settings.items():
        value = os.getenv(env_name)

        if value is not None:
            builder = builder.config(spark_key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    return spark


def stop_spark_session(spark):
    """Stop the Spark session if one was created."""

    if spark is not None:
        spark.stop()