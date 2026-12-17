"""Give each news article a score, from -1 (negative) to 1 (positive)."""

from pyspark.sql import DataFrame, SparkSession, functions as F
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from storage import read_table, write_table

ARTICLE = "feed string, title string, url string, summary string"
SCORES = "compound double, pos double, neg double, neu double"

analyzer = SentimentIntensityAnalyzer()


@F.udf(SCORES)
def score(text: str) -> dict:
    return analyzer.polarity_scores(text or "")


def news_sentiment(articles: DataFrame) -> DataFrame:
    """Read the title and summary of each article and score them together."""
    return (
        articles
        .withColumn("article", F.from_json("payload", ARTICLE))
        .withColumn("score", score(F.concat_ws(". ", "article.title", "article.summary")))
        .select(
            "key_str", "event_time",
            F.coalesce("feed", "article.feed").alias("feed"),
            "article.url", "article.title", "article.summary",
            F.col("score.compound").alias("sentiment_compound"),
            F.col("score.pos").alias("sentiment_pos"),
            F.col("score.neg").alias("sentiment_neg"),
            F.col("score.neu").alias("sentiment_neu"),
        )
    )


if __name__ == "__main__":
    spark = SparkSession.builder.appName("news_sentiment").getOrCreate()
    articles = read_table(spark, "ks_raw", "events_raw")
    already_scored = read_table(spark, "ks_curated", "news_sentiment").select("key_str")
    new_articles = articles.join(already_scored, on="key_str", how="left_anti")
    write_table(news_sentiment(new_articles), "news_sentiment")
    spark.stop()
