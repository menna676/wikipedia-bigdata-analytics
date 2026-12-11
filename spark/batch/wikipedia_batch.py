from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, desc, when

# Create Spark session
spark = SparkSession.builder \
    .appName("WikipediaBatchAnalytics") \
    .master("local[*]") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://localhost:9000") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

print("\n========== WIKIPEDIA BATCH ANALYTICS ==========\n")

# Read raw events from HDFS
df = spark.read.json(
    "hdfs://localhost:9000/wikipedia/raw/wikipedia_events.jsonl"
)

# Select useful fields
df = df.select(
    "wiki",
    "title",
    "user",
    "bot",
    "type",
    "timestamp"
).cache()

print("Total Wikipedia events:", df.count())

print("\n1. TOP 10 MOST EDITED PAGES")
df.groupBy("title") \
    .agg(count("*").alias("edits")) \
    .orderBy(desc("edits")) \
    .show(10, truncate=False)

print("\n2. TOP 10 MOST ACTIVE WIKIS")
df.groupBy("wiki") \
    .agg(count("*").alias("events")) \
    .orderBy(desc("events")) \
    .show(10)

print("\n3. BOT VS HUMAN ACTIVITY")
df.withColumn(
    "editor_type",
    when(col("bot") == True, "Bot").otherwise("Human")
).groupBy("editor_type") \
    .count() \
    .show()

print("\n4. EVENT TYPES")
df.groupBy("type") \
    .count() \
    .orderBy(desc("count")) \
    .show()

print("\n========== ANALYSIS COMPLETED ==========\n")

df.unpersist()
spark.stop()
