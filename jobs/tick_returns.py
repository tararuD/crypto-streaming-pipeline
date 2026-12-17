"""Price change from one minute to the next, for each pair."""

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from storage import read_ticker, write_table


def tick_returns(ticker: DataFrame) -> DataFrame:
    per_minute = (
        ticker.groupBy("symbol", F.window("eventtime", "1 minute").start.alias("eventtime"))
        .agg(
            F.avg("price").alias("avg_price"),
            F.max("highprice").alias("high_price"),
            F.min("lowprice").alias("low_price"),
        )
    )
    by_time = Window.partitionBy("symbol").orderBy("eventtime")
    change = F.col("avg_price") - F.col("prev_avg")
    return (
        per_minute
        .withColumn("prev_avg", F.lag("avg_price").over(by_time))
        .withColumn("return_pct", change / F.col("prev_avg"))
        .filter(F.col("prev_avg").isNotNull())
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("tick_returns").getOrCreate()
    write_table(tick_returns(read_ticker(spark)), "tick_returns")
    spark.stop()
