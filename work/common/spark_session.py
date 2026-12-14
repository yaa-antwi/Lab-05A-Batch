"""One way to start Spark, so every job uses the same settings."""
from pyspark.sql import SparkSession


def build_spark_session(app_name, master=None):
    builder = (SparkSession.builder.appName(app_name)
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.sql.session.timeZone", "UTC"))
    if master:
        builder = builder.master(master)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
