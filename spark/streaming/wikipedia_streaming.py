import os
import json
import csv

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, from_unixtime,
    window, count, when, lower, coalesce, lit, max
)
from pyspark.sql.types import (
    StructType, StructField,
    StringType, BooleanType, LongType
)

# 1. START SPARK
spark = SparkSession.builder \
    .appName("WikipediaRealTimeAnalytics") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

os.makedirs("data/dashboard", exist_ok=True)


# 2. DEFINE WIKIPEDIA EVENT SCHEMA
schema = StructType([
    StructField("title", StringType(), True),
    StructField("wiki", StringType(), True),
    StructField("user", StringType(), True),
    StructField("bot", BooleanType(), True),
    StructField("type", StringType(), True),
    StructField("timestamp", LongType(), True)
])


# 3. READ EVENTS FROM KAFKA
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:29092") \
    .option("subscribe", "wikipedia-events") \
    .option("startingOffsets", "latest") \
    .load()

events = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("event")
).select("event.*")

events = events.withColumn(
    "event_time",
    from_unixtime(col("timestamp")).cast("timestamp")
).filter(
    col("title").isNotNull() & col("event_time").isNotNull()
)


# 4. SAVE RESULTS FOR DASHBOARD
def save_snapshot(batch_df, batch_id, filename, sort_column):
    if batch_df.isEmpty():
        return

    rows = batch_df.orderBy(
        col(sort_column).desc()
    ).limit(10).toJSON().collect()

    filepath = f"data/dashboard/{filename}"
    temp_path = filepath + ".tmp"

    with open(temp_path, "w", encoding="utf-8") as file:
        json.dump([json.loads(row) for row in rows], file)

    os.replace(temp_path, filepath)


# 5. TRENDING PAGES
trending = events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("title")
    ) \
    .agg(count("*").alias("edits"))


def show_trending(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Keep only one record per Wikipedia page
    unique_pages = batch_df.groupBy("title").agg(
        max("edits").alias("edits")
    )

    print(f"\n========== LIVE TRENDING PAGES | BATCH {batch_id} ==========")

    unique_pages.orderBy(
        col("edits").desc()
    ).limit(10).show(truncate=False)

    save_snapshot(
        unique_pages,
        batch_id,
        "trending.json",
        "edits"
    )

    # Save top 10 pages for Grafana
    rows = unique_pages.orderBy(
        col("edits").desc()
    ).limit(10).collect()

    filepath = "data/dashboard/trending_summary.csv"
    temp_path = filepath + ".tmp"

    with open(temp_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["page", "edits"])

        for row in rows:
            title = row["title"].removeprefix("Category:")

            if len(title) > 50:
                title = title[:47] + "..."

            writer.writerow([title, row["edits"]])

    os.replace(temp_path, filepath)


# 6. UNUSUAL EDITING ACTIVITY
anomalies = trending.filter(col("edits") >= 5)

def show_anomalies(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    print(f"\n========== UNUSUAL ACTIVITY ALERTS | BATCH {batch_id} ==========")

    batch_df.orderBy(
        col("edits").desc()
    ).show(10, truncate=False)

    save_snapshot(batch_df, batch_id, "anomalies.json", "edits")

    rows = batch_df.orderBy(
        col("edits").desc()
    ).limit(10).collect()

    filepath = "data/dashboard/anomalies_summary.csv"
    temp_path = filepath + ".tmp"

    with open(temp_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["page", "edits"])

        for row in rows:
            title = row["title"].removeprefix("Category:")

            if len(title) > 50:
                title = title[:47] + "..."

            writer.writerow([title, row["edits"]])

    os.replace(temp_path, filepath)

# 7. EMERGING TOPICS
title_lower = lower(col("title"))

topic_events = events.withColumn(
    "topic",
    when(
        title_lower.rlike("artificial intelligence|machine learning|chatgpt|robot"),
        "AI"
    ).when(
        title_lower.rlike("politic|election|government|president"),
        "Politics"
    ).when(
        title_lower.rlike("football|basketball|sport|olympic"),
        "Sports"
    ).when(
        title_lower.rlike("science|physics|biology|chemistry|space"),
        "Science"
    ).when(
        title_lower.rlike("technology|software|computer|internet"),
        "Technology"
    ).otherwise("Other")
)

topics = topic_events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("topic")
    ) \
    .agg(count("*").alias("count"))


def show_topics(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    print(f"\n========== EMERGING TOPICS | BATCH {batch_id} ==========")

    # Exclude the generic Other category
    filtered_df = batch_df.filter(
        col("topic") != "Other"
    )

    if filtered_df.isEmpty():
        return

    # Keep the existing JSON snapshot
    save_snapshot(filtered_df, batch_id, "topics.json", "count")

    # Find the newest window in this batch
    latest_window_end = filtered_df.orderBy(
        col("window.end").desc()
    ).first()["window"]["end"]

    # Keep only topics from that window
    latest_df = filtered_df.filter(
        col("window.end") == latest_window_end
    )

    latest_df.orderBy(
        col("count").desc()
    ).show(10, truncate=False)

    rows = latest_df.orderBy(
        col("count").desc()
    ).limit(10).collect()

    filepath = "data/dashboard/topics_summary.csv"
    temp_path = filepath + ".tmp"

    with open(temp_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["topic", "count", "window_start", "window_end"])

        for row in rows:
            writer.writerow([
                row["topic"],
                row["count"],
                row["window"]["start"].isoformat(),
                row["window"]["end"].isoformat()
            ])

    os.replace(temp_path, filepath)


# 8. BOT VS HUMAN AND WIKI ACTIVITY
activity_events = events.withColumn(
    "editor_type",
    when(
        coalesce(col("bot"), lit(False)),
        "Bot"
    ).otherwise("Human")
)

activity = activity_events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("wiki"),
        col("editor_type")
    ) \
    .agg(count("*").alias("count"))

bot_human = activity_events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        window(col("event_time"), "5 minutes", "1 minute"),
        col("editor_type")
    ) \
    .agg(count("*").alias("count"))

def show_activity(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    from collections import defaultdict
    from datetime import datetime, timedelta

    print(f"\n========== WIKI AND BOT/HUMAN ACTIVITY | BATCH {batch_id} ==========")

    batch_df.orderBy(
        col("count").desc()
    ).show(10, truncate=False)

    save_snapshot(batch_df, batch_id, "activity.json", "count")

    # Aggregate edits across all wikis and editor types per window
    totals = defaultdict(int)

    for row in batch_df.collect():
        window_start = row["window"]["start"].isoformat()
        window_end = row["window"]["end"].isoformat()
        totals[window_start] += row["count"]

    filepath = "data/dashboard/activity_summary.csv"
    history = {}

    if os.path.exists(filepath):
        with open(filepath, "r", newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                history[row["window_start"]] = row

    for window_start, total in totals.items():
        window_end = batch_df.first()["window"]["end"].isoformat()

        history[window_start] = {
            "window_start": window_start,
            "edits": total
        }

    # Keep the latest 6 hours
    if history:
        latest_time = sorted(
    datetime.fromisoformat(key)
    for key in history
)[-1]

        cutoff = latest_time - timedelta(hours=6)

        history = {
            key: row for key, row in history.items()
            if datetime.fromisoformat(key) >= cutoff
        }

    temp_path = filepath + ".tmp"

    with open(temp_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["window_start", "edits"]
        )
        writer.writeheader()
        writer.writerows(
            sorted(history.values(), key=lambda row: row["window_start"])
        )

    os.replace(temp_path, filepath)

def show_bot_human(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    # Find the newest window in this batch
    latest_window = batch_df.orderBy(
        col("window.end").desc()
    ).first()["window"]

    window_start = latest_window["start"].isoformat()
    window_end = latest_window["end"].isoformat()

    filepath = "data/dashboard/bot_human_summary.csv"
    temp_path = filepath + ".tmp"

    # Preserve previous counts for the same window
    counts = {"Bot": 0, "Human": 0}

    if os.path.exists(filepath):
        with open(filepath, "r", newline="", encoding="utf-8") as file:
            for row in csv.DictReader(file):
                if row["window_start"] == window_start:
                    counts[row["editor_type"]] = int(row["count"])

    # Update counts received in this batch
    for row in batch_df.collect():
        if row["window"]["end"].isoformat() == window_end:
            counts[row["editor_type"]] = row["count"]

    with open(temp_path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(["editor_type", "count", "window_start", "window_end"])

        for editor_type in ["Bot", "Human"]:
            writer.writerow([
                editor_type,
                counts[editor_type],
                window_start,
                window_end
            ])

    os.replace(temp_path, filepath)

# 9. START ALL FOUR STREAMING QUERIES
queries = []

queries.append(
    trending.writeStream
    .outputMode("update")
    .foreachBatch(show_trending)
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "/tmp/wiki-trending-checkpoint")
    .start()
)

queries.append(
    anomalies.writeStream
    .outputMode("update")
    .foreachBatch(show_anomalies)
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "/tmp/wiki-anomaly-checkpoint")
    .start()
)

queries.append(
    topics.writeStream
    .outputMode("update")
    .foreachBatch(show_topics)
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "/tmp/wiki-topics-checkpoint")
    .start()
)

queries.append(
    activity.writeStream
    .outputMode("update")
    .foreachBatch(show_activity)
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "/tmp/wiki-activity-checkpoint")
    .start()
)

queries.append(
    bot_human.writeStream
    .outputMode("update")
    .foreachBatch(show_bot_human)
    .trigger(processingTime="30 seconds")
    .option("checkpointLocation", "/tmp/wiki-bot-human-checkpoint")
    .start()
)

# 10. KEEP SPARK RUNNING
print("\n==============================================")
print(" WIKIPEDIA REAL-TIME ANALYTICS STARTED")
print(" Monitoring:")
print(" 1. Trending Pages")
print(" 2. Unusual Editing Activity")
print(" 3. Emerging Topics")
print(" 4. Bot/Human and Wiki Activity")
print("==============================================\n")

spark.streams.awaitAnyTermination()
