"""10 minute moving average of the price, for each pair."""

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from storage import read_ticker, write_table


def moving_average(ticker: DataFrame) -> DataFrame:
    per_minute = (
        ticker.groupBy("symbol", F.window("eventtime", "1 minute").start.alias("eventtime"))
        .agg(F.avg("price").alias("avg_price"))
    )
    last_10 = Window.partitionBy("symbol").orderBy("eventtime").rowsBetween(-9, 0)
    return per_minute.select(
        "symbol", "eventtime", F.avg("avg_price").over(last_10).alias("ma10")
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("moving_average").getOrCreate()
    write_table(moving_average(read_ticker(spark)), "moving_avg")
    spark.stop()
