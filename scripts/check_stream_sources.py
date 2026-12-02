import json
import os
import time
import xml.etree.ElementTree as ET
from datetime import date, datetime, timezone

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, LongType, StringType, DoubleType, DateType

API_URL = "https://api.openaq.org/v3"
S3_URL = "https://openaq-data-archive.s3.amazonaws.com"
S3_NAMESPACE = "{http://s3.amazonaws.com/doc/2006-03-01/}"
STATIONS_CLEAN = "data/processed/stations_clean"
SAMPLE_DIR = "data/stream_sample"
POLLUTANTS = ["pm25", "pm10", "no2", "o3"]
ARCHIVE_START = date(2026, 10, 13)
DATETIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ssX"

api_key = os.getenv("OPENAQ_API_KEY")
if not api_key:
    raise SystemExit("Set the OPENAQ_API_KEY environment variable first")

spark = SparkSession.builder \
    .appName("CheckStreamSources") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

station_ids = [r["location_id"] for r in
               spark.read.parquet(STATIONS_CLEAN).select("location_id").orderBy("location_id").collect()]
print("Reference stations:", len(station_ids))

session = requests.Session()
session.headers.update({"X-API-Key": api_key})


def get(url, params=None):
    for attempt in range(5):
        try:
            response = session.get(url, params=params, timeout=60)
        except requests.RequestException:
            time.sleep(10)
            continue
        if response.status_code == 429:
            time.sleep(int(response.headers.get("X-Ratelimit-Reset", 60)) + 1)
            continue
        if response.status_code >= 500:
            time.sleep(10)
            continue
        if response.headers.get("X-Ratelimit-Remaining") == "0":
            time.sleep(int(response.headers.get("X-Ratelimit-Reset", 60)) + 1)
        return response
    return None


def now_utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


os.makedirs(SAMPLE_DIR, exist_ok=True)
run_stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%MZ")
latest_file = SAMPLE_DIR + "/latest_" + run_stamp + ".jsonl"
sensors_file = SAMPLE_DIR + "/sensors_" + run_stamp + ".jsonl"

http_errors = 0
empty_stations = 0
start_time = time.time()

with open(latest_file, "w") as latest_out, open(sensors_file, "w") as sensors_out:
    for i, location_id in enumerate(station_ids, 1):
        response = get(f"{API_URL}/locations/{location_id}/sensors")
        fetched_at = now_utc()
        if response is not None and response.status_code == 200:
            for sensor in response.json()["results"]:
                sensor["locationsId"] = location_id
                sensor["fetched_at"] = fetched_at
                sensors_out.write(json.dumps(sensor) + "\n")

        response = get(f"{API_URL}/locations/{location_id}/latest")
        fetched_at = now_utc()
        if response is None or response.status_code != 200:
            http_errors += 1
            print(f"[{i}/{len(station_ids)}] location {location_id}: HTTP",
                  None if response is None else response.status_code)
            continue
        results = response.json()["results"]
        if not results:
            empty_stations += 1
        for measurement in results:
            measurement["fetched_at"] = fetched_at
            latest_out.write(json.dumps(measurement) + "\n")

print("API requests time (s):", round(time.time() - start_time, 1))
print("Stations queried:", len(station_ids))
print("Stations with an HTTP error:", http_errors)
print("Stations answering without any measurement:", empty_stations)
print("Stations answering with at least one measurement:", len(station_ids) - http_errors - empty_stations)

latest_schema = StructType([
    StructField("datetime", StructType([
        StructField("utc", StringType(), True),
        StructField("local", StringType(), True)
    ]), True),
    StructField("value", DoubleType(), True),
    StructField("coordinates", StructType([
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True)
    ]), True),
    StructField("sensorsId", IntegerType(), True),
    StructField("locationsId", IntegerType(), True),
    StructField("fetched_at", StringType(), True)
])

sensors_schema = StructType([
    StructField("id", IntegerType(), True),
    StructField("parameter", StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("units", StringType(), True)
    ]), True),
    StructField("locationsId", IntegerType(), True)
])

latest = spark.read.schema(latest_schema).json(latest_file)
sensors = spark.read.schema(sensors_schema).json(sensors_file) \
    .select(F.col("id").alias("sensorsId"), F.col("parameter.name").alias("parameter"),
            F.col("parameter.units").alias("units"))

measurements = latest.join(sensors, "sensorsId", "left") \
    .withColumn("datetime_utc", F.to_timestamp(F.col("datetime.utc"), DATETIME_FORMAT)) \
    .withColumn("fetched_at_utc", F.to_timestamp(F.col("fetched_at"), DATETIME_FORMAT)) \
    .withColumn("delay_hours", (F.col("fetched_at_utc").cast("long") - F.col("datetime_utc").cast("long")) / 3600)

print("Latest measurements saved:", latest.count(), "in", latest_file)
print("Sensors saved:", sensors.count(), "in", sensors_file)
print("Measurements per parameter:")
measurements.groupBy("parameter", "units").count().orderBy(F.desc("count")).show(30, truncate=False)

targets = measurements.filter(F.col("parameter").isin(POLLUTANTS))
targets.createOrReplaceTempView("targets")
print("Stations with a pm25, pm10, no2 or o3 measurement:", targets.select("locationsId").distinct().count())
print("Stations with one less than 3 hours old:",
      targets.filter(F.col("delay_hours") < 3).select("locationsId").distinct().count())
print("Stations with one less than 24 hours old:",
      targets.filter(F.col("delay_hours") < 24).select("locationsId").distinct().count())

print("Delay fetched_at - datetime of the measurement (hours):")
spark.sql("""
    SELECT parameter,
           COUNT(*) AS sensors,
           COUNT(DISTINCT locationsId) AS stations,
           ROUND(MIN(delay_hours), 1) AS min_delay,
           ROUND(percentile(delay_hours, 0.5), 1) AS median_delay,
           ROUND(percentile(delay_hours, 0.9), 1) AS p90_delay,
           ROUND(MAX(delay_hours), 1) AS max_delay,
           MAX(datetime_utc) AS last_measurement
    FROM targets
    GROUP BY parameter
    ORDER BY parameter
""").show(truncate=False)

print("Number of target sensors by age of their latest measurement:")
targets.withColumn("age", F.when(F.col("delay_hours") < 3, "1. < 3 h")
                   .when(F.col("delay_hours") < 24, "2. 3-24 h")
                   .when(F.col("delay_hours") < 24 * 7, "3. 1-7 days")
                   .when(F.col("delay_hours") < 24 * 60, "4. 7-60 days")
                   .otherwise("5. > 60 days")) \
    .groupBy("age").pivot("parameter", POLLUTANTS).count().fillna(0).orderBy("age").show()

today = datetime.now(timezone.utc).date()
months = []
month = date(ARCHIVE_START.year, ARCHIVE_START.month, 1)
while month <= today:
    months.append(month)
    month = date(month.year + month.month // 12, month.month % 12 + 1, 1)

files = []
for location_id in station_ids:
    for month in months:
        prefix = f"records/csv.gz/locationid={location_id}/year={month.year}/month={month.month:02d}/"
        response = requests.get(S3_URL, params={"list-type": "2", "prefix": prefix}, timeout=60)
        response.raise_for_status()
        for content in ET.fromstring(response.content).findall(S3_NAMESPACE + "Contents"):
            key = content.find(S3_NAMESPACE + "Key").text
            file_date = datetime.strptime(key.split("-")[-1][:8], "%Y%m%d").date()
            if ARCHIVE_START <= file_date <= today:
                files.append((location_id, file_date, int(content.find(S3_NAMESPACE + "Size").text),
                              content.find(S3_NAMESPACE + "LastModified").text))

files_schema = StructType([
    StructField("location_id", IntegerType(), True),
    StructField("file_date", DateType(), True),
    StructField("size_bytes", LongType(), True),
    StructField("last_modified", StringType(), True)
])
archive = spark.createDataFrame(files, files_schema) \
    .withColumn("last_modified", F.to_timestamp("last_modified"))

print(f"S3 archive files between {ARCHIVE_START} and {today}:", archive.count())
print("Stations with at least one file:", archive.select("location_id").distinct().count())
print("Files and stations per week (weeks start on", ARCHIVE_START, "):")
archive.withColumn("week_start", F.date_add(F.lit(ARCHIVE_START),
                                            (F.floor(F.datediff("file_date", F.lit(ARCHIVE_START)) / 7) * 7).cast("int"))) \
    .groupBy("week_start").agg(
        F.count("*").alias("files"),
        F.countDistinct("location_id").alias("stations"),
        F.round(F.sum("size_bytes") / 1000, 1).alias("size_kb"),
        F.max("file_date").alias("last_file_date")
    ).orderBy("week_start").show(20)

spark.stop()
