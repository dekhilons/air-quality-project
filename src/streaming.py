import argparse
import json
import os
import signal
import time
from datetime import datetime, timezone

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

parser = argparse.ArgumentParser()
parser.add_argument("--run-minutes", type=float, default=40, help="duration of the run, then all the queries are stopped")
parser.add_argument("--watermark", default="26 hours")
parser.add_argument("--trigger", default="10 seconds")
parser.add_argument("--output", default="data/stream_output")
parser.add_argument("--starting-offsets", default="earliest", help="used only when the checkpoints are empty")
args = parser.parse_args()

TOPIC = "air_quality"
PROCESSED = "data/processed"
LOCAL_TZ = "Europe/Paris"
POLLUTANTS = ["pm25", "pm10", "no2", "o3"]
CAPS = {"pm25": 500, "pm10": 900, "no2": 1000, "o3": 400}
THRESHOLDS = {"pm10": 50, "pm25": 15, "no2": 25, "o3": 180}
MIN_WINDOW_HOURS = 18
PERIOD_START = "2026-10-12 00:00:00"

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
spark = SparkSession.builder \
    .appName("AirQualityStreaming") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.redaction.string.regex", "file:/\\S*/data") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.sql.streaming.numRecentProgressUpdates", "10000") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:" + pyspark.__version__) \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
print("Spark", spark.version, "| Kafka:", bootstrap_servers, "| topic:", TOPIC)
print("Watermark:", args.watermark, "| trigger:", args.trigger, "| run (min):", args.run_minutes,
      "| starting offsets:", args.starting_offsets)

stations = spark.read.parquet(PROCESSED + "/stations_clean").select("location_id", "site_id", "region").cache()
print("stations_clean: location_id =", stations.count(), "| site_id =", stations.select("site_id").distinct().count())

reference = spark.read.parquet(PROCESSED + "/analysis_daily") \
    .filter(F.col("parameter").isin(POLLUTANTS)) \
    .groupBy("site_id", "parameter", "month") \
    .agg(F.round(F.avg("value"), 2).alias("hist_mean"),
         F.round(F.percentile_approx("value", 0.9), 2).alias("hist_p90"),
         F.count("*").alias("hist_days")) \
    .cache()
print("Historical reference (site_id, parameter, month) from analysis_daily:", reference.count(), "rows")

message_schema = StructType([
    StructField("location_id", IntegerType(), True),
    StructField("sensors_id", IntegerType(), True),
    StructField("location", StringType(), True),
    StructField("datetime", StringType(), True),
    StructField("lat", DoubleType(), True),
    StructField("lon", DoubleType(), True),
    StructField("parameter", StringType(), True),
    StructField("units", StringType(), True),
    StructField("value", DoubleType(), True),
    StructField("source", StringType(), True),
    StructField("injected", StringType(), True)
])

raw = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", bootstrap_servers) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", args.starting_offsets) \
    .load() \
    .select(F.col("value").cast("string").alias("raw_value"), F.col("timestamp").alias("arrival_time"))

parsed = raw.withColumn("message", F.from_json("raw_value", message_schema)) \
    .select("raw_value", "arrival_time", "message.*") \
    .withColumn("event_time", F.to_timestamp("datetime"))

caps = F.create_map(*[F.lit(x) for item in CAPS.items() for x in item])
thresholds = F.create_map(*[F.lit(x) for item in THRESHOLDS.items() for x in item])

audit = parsed.join(F.broadcast(stations), "location_id", "left") \
    .withColumn("status",
                F.when(F.col("location_id").isNull() | F.col("sensors_id").isNull() | F.col("event_time").isNull()
                       | F.col("parameter").isNull() | F.col("value").isNull(), "malformed")
                .when(~F.col("parameter").isin(POLLUTANTS), "other_parameter")
                .when(F.col("site_id").isNull(), "unknown_station")
                .when(F.col("value") < 0, "negative")
                .when(F.col("value") > caps[F.col("parameter")], "above_cap")
                .when((F.col("event_time") < F.to_timestamp(F.lit(PERIOD_START)))
                      | (F.col("event_time") > F.col("arrival_time")), "out_of_period")
                .otherwise("ok")) \
    .withColumn("raw_value", F.when(F.col("status") == "malformed", F.col("raw_value"))) \
    .select("arrival_time", "event_time", "location_id", "site_id", "region", "sensors_id", "location", "lat", "lon",
            "parameter", "units", "value", "source", "injected", "status", "raw_value")

clean = audit.filter(F.col("status") == "ok") \
    .withWatermark("event_time", args.watermark) \
    .dropDuplicates(["location_id", "parameter", "event_time"]) \
    .select("site_id", "region", "location_id", "sensors_id", "location", "parameter", "units", "value",
            "event_time", "arrival_time", "source", "injected")

windows = clean \
    .groupBy(F.window("event_time", "24 hours", "1 hour"), "site_id", "region", "parameter") \
    .agg(F.round(F.avg("value"), 2).alias("mean_value"),
         F.max("value").alias("max_value"),
         F.count("*").alias("hours")) \
    .filter(F.col("hours") >= MIN_WINDOW_HOURS) \
    .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
            "site_id", "region", "parameter", "mean_value", "max_value", "hours") \
    .withColumn("threshold", thresholds[F.col("parameter")]) \
    .withColumn("above_threshold", F.when(F.col("parameter") == "o3", F.col("max_value") > F.col("threshold"))
                .otherwise(F.col("mean_value") > F.col("threshold"))) \
    .withColumn("month", F.month(F.from_utc_timestamp(F.col("window_end") - F.expr("INTERVAL 2 HOURS"), LOCAL_TZ))) \
    .join(F.broadcast(reference), ["site_id", "parameter", "month"], "left") \
    .withColumn("ratio_to_mean", F.round(F.col("mean_value") / F.col("hist_mean"), 2)) \
    .withColumn("above_p90", F.col("mean_value") > F.col("hist_p90"))

queries = []
for name, df in [("audit", audit), ("clean_hourly", clean), ("windows", windows)]:
    queries.append(df.writeStream
                   .queryName(name)
                   .format("parquet")
                   .outputMode("append")
                   .option("path", args.output + "/" + name)
                   .option("checkpointLocation", args.output + "/checkpoints/" + name)
                   .trigger(processingTime=args.trigger)
                   .start())
print("Queries started:", [query.name for query in queries])

stop_requested = []


def request_stop(signum, frame):
    print("Ctrl+C: the queries stop after their current micro-batch")
    stop_requested.append(signum)


def last_batch(folder):
    batches = [int(name) for name in os.listdir(folder) if name.isdigit()]
    return max(batches) if batches else None


signal.signal(signal.SIGINT, request_stop)
run_name = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
run_start = time.time()
stop_reason = "run-minutes"
while time.time() - run_start < args.run_minutes * 60:
    if stop_requested:
        stop_reason = "Ctrl+C"
        break
    if spark.streams.awaitAnyTermination(1):
        stop_reason = "query terminated"
        break
for query in queries:
    while query.isActive and query.status["isTriggerActive"]:
        time.sleep(0.2)
    query.stop()
run_seconds = round(time.time() - run_start, 1)

print("=" * 60)
metrics = {"run": run_name, "run_seconds": run_seconds, "stop": stop_reason, "watermark": args.watermark,
           "trigger": args.trigger, "starting_offsets": args.starting_offsets, "queries": {}}
for query in queries:
    progress = query.recentProgress
    batches = [p for p in progress if "addBatch" in p["durationMs"]]
    dropped = {}
    for p in progress:
        for operator in p["stateOperators"]:
            dropped[operator["operatorName"]] = dropped.get(operator["operatorName"], 0) + operator["numRowsDroppedByWatermark"]
    checkpoint = args.output + "/checkpoints/" + query.name
    metrics["queries"][query.name] = {
        "micro_batches": len(batches),
        "batch_ids": [p["batchId"] for p in batches],
        "kafka_start_offset": (batches[0]["sources"][0]["startOffset"] or args.starting_offsets) if batches else None,
        "kafka_end_offset": batches[-1]["sources"][0]["endOffset"] if batches else None,
        "input_rows": sum(p["numInputRows"] for p in progress),
        "rows_dropped_by_watermark": dropped,
        "last_watermark": progress[-1].get("eventTime", {}).get("watermark") if progress else None,
        "checkpoint_last_offsets": last_batch(checkpoint + "/offsets"),
        "checkpoint_last_commit": last_batch(checkpoint + "/commits")
    }
    print(query.name, metrics["queries"][query.name])
print("Run", run_name, "| duration (s):", run_seconds, "| stopped by:", stop_reason)

os.makedirs(args.output, exist_ok=True)
with open(args.output + "/run_metrics_" + run_name + ".json", "w", encoding="utf-8") as f:
    json.dump(metrics, f, indent=2)

audit_rows = spark.read.schema(audit.schema).parquet(args.output + "/audit")
clean_rows = spark.read.schema(clean.schema).parquet(args.output + "/clean_hourly")
window_rows = spark.read.schema(windows.schema).parquet(args.output + "/windows")
audit_rows.groupBy("status").count().orderBy(F.desc("count")).show()
audit_rows.groupBy("status", "injected").count().orderBy("status", "injected").show()
ok_count = audit_rows.filter(F.col("status") == "ok").count()
clean_count = clean_rows.count()
print("audit rows:", audit_rows.count(), "| ok:", ok_count, "| clean_hourly rows:", clean_count,
      "| ok - clean_hourly:", ok_count - clean_count)
print("windows rows:", window_rows.count(), "| above threshold:", window_rows.filter("above_threshold").count())

spark.stop()
