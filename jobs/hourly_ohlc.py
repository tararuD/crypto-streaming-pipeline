"""Open, high, low and close price for each pair and each hour."""

from pyspark.sql import DataFrame, SparkSession, functions as F

from storage import read_ticker, write_table


def hourly_ohlc(ticker: DataFrame) -> DataFrame:
    return (
        ticker.groupBy("symbol", F.window("eventtime", "1 hour").start.alias("ts_hour"))
        .agg(
            F.min_by("price", "eventtime").alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", "eventtime").alias("close"),
            # Binance already gives a 24 hour total, so we keep the latest one.
            F.max_by("volume", "eventtime").alias("volume_24h"),
        )
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("hourly_ohlc").getOrCreate()
    write_table(hourly_ohlc(read_ticker(spark)), "ticker_ohlc_hourly")
    spark.stop()
