"""Trend Hunter: Kafka -> Spark Structured Streaming -> console or PostgreSQL."""
import os

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KAFKA = os.getenv("KAFKA_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "social-posts")
PG_URL = os.getenv("PG_URL", "")  # empty = console sink
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "earliest")
WINDOW_DURATION = os.getenv("WINDOW_DURATION", "1 minute")
WATERMARK_DELAY = os.getenv("WATERMARK_DELAY", "1 minute")

v = pyspark.__version__
scala = "2.13" if v.startswith("4") else "2.12"
packages = [f"org.apache.spark:spark-sql-kafka-0-10_{scala}:{v}"]
if PG_URL:
    packages.append("org.postgresql:postgresql:42.7.15")

spark = (
    SparkSession.builder
    .appName("TrendHunter")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.jars.packages", ",".join(packages))
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", TOPIC)
    .option("startingOffsets", STARTING_OFFSETS)
    .option("failOnDataLoss", "false")
    .load()
)

schema = (
    "platform STRING, text STRING, created_at TIMESTAMP, "
    "ingested_at TIMESTAMP, hashtags ARRAY<STRING>, engagement INT"
)
posts = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("p"))
    .select(
        F.col("p.platform").alias("source"),
        F.col("p.text").alias("text"),
        F.coalesce(F.col("p.ingested_at"), F.col("p.created_at")).alias("event_time"),
        F.col("p.engagement").alias("engagement"),
    )
    .where("source IS NOT NULL AND text IS NOT NULL AND event_time IS NOT NULL")
)

STOPWORDS = [
    "this", "that", "with", "from", "have", "your", "what", "about", "when",
    "they", "them", "been", "were", "will", "just", "like", "more", "some",
    "there", "their", "would", "could", "also", "into", "here", "only",
    "year", "people", "time", "good", "think", "really", "know", "because",
    "much", "even", "want",
    "https", "http", "pour", "dans", "avec", "cette", "sont", "plus",
    "nous", "vous", "tout", "faire", "elle", "mais",
]

words = (
    posts.withWatermark("event_time", WATERMARK_DELAY)
    .withColumn("text", F.regexp_replace(F.lower("text"), r"https?://\S+", " "))
    .select(
        "source",
        "event_time",
        F.explode(F.split("text", r"[^\p{L}\p{N}_#]+")).alias("word"),
    )
    .where(
        (F.length("word") >= 4)
        & ~F.col("word").isin(STOPWORDS)
        & ~F.col("word").rlike(r"^[0-9_]+$")
        & F.col("word").rlike(r"^[a-zà-öø-ÿ0-9_#]+$")
    )
)

counts = (
    words.groupBy(F.window("event_time", WINDOW_DURATION), "source", "word")
    .count()
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "source",
        "word",
        "count",
    )
)


def to_postgres(df, batch_id):
    if df.isEmpty():
        return
    (
        df.write.format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", "trends")
        .option("user", os.getenv("PG_USER", "postgres"))
        .option("password", os.getenv("PG_PASSWORD", ""))
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    )


writer = counts.writeStream.trigger(processingTime="10 seconds")
if PG_URL:
    # append writes each closed window once (after WINDOW_DURATION + WATERMARK_DELAY)
    writer = (
        writer.outputMode("append")
        .foreachBatch(to_postgres)
        .option("checkpointLocation", "checkpoints/postgres")
    )
else:
    writer = (
        writer.outputMode("update")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", "checkpoints/console")
    )

writer.start().awaitTermination()