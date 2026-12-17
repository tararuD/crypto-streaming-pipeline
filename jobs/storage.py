"""Read and write Cassandra tables from Spark."""

from pyspark.sql import DataFrame, SparkSession, functions as F

CASSANDRA = "org.apache.spark.sql.cassandra"


def read_table(spark: SparkSession, keyspace: str, table: str) -> DataFrame:
    return spark.read.format(CASSANDRA).options(keyspace=keyspace, table=table).load()


def read_ticker(spark: SparkSession) -> DataFrame:
    """Raw Binance prices, with the time in milliseconds turned into a timestamp."""
    seconds = F.col("eventtime") / 1000
    return read_table(spark, "ks_raw", "ticker").withColumn(
        "eventtime", seconds.cast("timestamp")
    )


def write_table(rows: DataFrame, table: str) -> None:
    """Rows with a known key are updated, so a job can safely run twice."""
    (rows.write.format(CASSANDRA)
        .options(keyspace="ks_curated", table=table)
        .mode("append").save())
