# Reads the air-quality events from Kafka, cleans them and detects pollution episodes.
# Three queries run on the same stream:
#   checked: every message with the reason it is rejected (empty if valid), to count each cleaning step
#   clean:   valid messages, without duplicates
#   windows: high hours per site and pollutant in sliding 6-hour windows, compared with Part 1
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, StringType, DoubleType

parser = argparse.ArgumentParser()
parser.add_argument("--bootstrap", default="kafka:29092")
parser.add_argument("--topic", default="air-quality")
parser.add_argument("--watermark", default="2 hours")
parser.add_argument("--window", default="6 hours")
parser.add_argument("--slide", default="1 hour")
parser.add_argument("--min-high-hours", type=int, default=4, help="high hours needed for an episode")
parser.add_argument("--output", default="output")
parser.add_argument("--once", action="store_true", help="process what is in Kafka, then stop")
parser.add_argument("--max-per-batch", type=int, default=0,
                    help="most Kafka messages per micro-batch (0 = no limit); about 250 = one hour of data")
args = parser.parse_args()

spark = SparkSession.builder \
    .appName("AirQualityStreaming") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

POLLUTANTS = ["no2", "pm10", "pm25"]
UNIT = "µg/m³"
CAPS = {"pm25": 500, "pm10": 900, "no2": 1000}  # same caps as cleaning.ipynb
CUTOFF = "2026-10-12 22:00:00"  # last timestamp of Part 1
DATETIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"
LOCAL_TZ = "Europe/Paris"

message_schema = StructType([
    StructField("location_id", LongType(), True),
    StructField("sensors_id", LongType(), True),
    StructField("parameter", StringType(), True),
    StructField("units", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("event_time", StringType(), True),
    StructField("arrival_time", StringType(), True),
])

# Part 1 link: location_id -> site_id and region, and what is high for a site, pollutant and local hour
stations = spark.read.parquet("baseline/stations").select("location_id", "site_id", "region")
p90 = spark.read.parquet("baseline/p90").select("site_id", "parameter", "hour", "p90")

# --- 1. Read Kafka and parse the JSON ---
raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", args.bootstrap) \
    .option("subscribe", args.topic) \
    .option("startingOffsets", "earliest")
if args.max_per_batch:
    raw = raw.option("maxOffsetsPerTrigger", args.max_per_batch)
raw = raw.load() \
    .select(F.col("value").cast("string").alias("payload"))

parsed = raw \
    .withColumn("is_json", F.get_json_object("payload", "$").isNotNull()) \
    .withColumn("data", F.from_json("payload", message_schema)) \
    .select("payload", "is_json", "data.*") \
    .withColumn("event_ts", F.to_timestamp("event_time", DATETIME_FORMAT)) \
    .withColumn("arrival_ts", F.to_timestamp("arrival_time", DATETIME_FORMAT)) \
    .withColumn("delay_hours", (F.unix_timestamp("arrival_ts") - F.unix_timestamp("event_ts")) / 3600) \
    .join(F.broadcast(stations), "location_id", "left")

# --- 2. Checks: the first rule that fails gives the reason ---
cap = F.coalesce(*[F.when(F.col("parameter") == p, F.lit(c)) for p, c in CAPS.items()])
missing = F.col("location_id").isNull() | F.col("sensors_id").isNull() | F.col("parameter").isNull() \
    | F.col("value").isNull() | F.col("event_time").isNull() | F.col("arrival_time").isNull()

checked = parsed.withColumn(
    "reject_reason",
    F.when(~F.col("is_json"), "unparseable message")
    .when(missing, "missing field")
    .when(F.col("event_ts").isNull() | F.col("arrival_ts").isNull(), "unreadable time")
    .when(F.col("site_id").isNull(), "unknown station")
    .when(~F.col("parameter").isin(POLLUTANTS), "other pollutant")
    .when(F.col("units") != UNIT, "wrong unit")
    .when((F.col("value") < 0) | (F.col("value") > cap), "impossible value")
    .when(F.col("event_ts") <= F.lit(CUTOFF).cast("timestamp"), "time before the stream period")
    .when(F.col("event_ts") > F.col("arrival_ts"), "time in the future")
)

# --- 3. Valid events, without duplicates ---
# OpenAQ times mark the END of the measured hour (as in Part 1), so the hour starts 1 hour before.
# The watermark limits the state: a sensor-hour is remembered only until the watermark passes it.
clean = checked.filter(F.col("reject_reason").isNull()) \
    .withColumn("hour_start", F.col("event_ts") - F.expr("INTERVAL 1 HOUR")) \
    .select("site_id", "region", "location_id", "sensors_id", "parameter", "value",
            "event_ts", "hour_start", "arrival_ts", "delay_hours") \
    .withWatermark("hour_start", args.watermark) \
    .dropDuplicates(["sensors_id", "hour_start"])

# --- 4. High hours and episodes ---
# A high hour is above the 90th percentile of the same site, pollutant and local hour in Part 1.
# Hours without a baseline are counted, but cannot be high.
hours = clean \
    .withColumn("hour", F.hour(F.from_utc_timestamp("hour_start", LOCAL_TZ))) \
    .join(F.broadcast(p90), ["site_id", "parameter", "hour"], "left") \
    .withColumn("is_high", F.col("value") > F.col("p90"))

windows = hours \
    .groupBy(F.window("hour_start", args.window, args.slide), "site_id", "region", "parameter") \
    .agg(
        F.count("*").alias("hours"),
        F.count("p90").alias("hours_with_baseline"),
        F.sum(F.col("is_high").cast("int")).alias("high_hours"),
        F.round(F.avg("value"), 1).alias("mean_value"),
        F.round(F.avg("p90"), 1).alias("mean_p90"),
    ) \
    .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
            "site_id", "region", "parameter", "hours", "hours_with_baseline", "high_hours",
            "mean_value", "mean_p90") \
    .withColumn("is_episode", F.col("high_hours") >= args.min_high_hours)

# --- 5. Write with checkpoints ---
# Append mode: a window is written once, when the watermark passes its end, and never changed after.
trigger = {"availableNow": True} if args.once else {"processingTime": "10 seconds"}


def start(df, name):
    return df.writeStream \
        .queryName(name) \
        .format("parquet") \
        .outputMode("append") \
        .option("path", f"{args.output}/{name}") \
        .option("checkpointLocation", f"{args.output}/checkpoints/{name}") \
        .trigger(**trigger) \
        .start()


queries = [
    start(checked.drop("data", "is_json"), "checked"),
    start(clean, "clean"),
    start(windows, "windows"),
]
print("Streaming started, watermark:", args.watermark, "window:", args.window, "every", args.slide, flush=True)
for query in queries:
    query.awaitTermination()
