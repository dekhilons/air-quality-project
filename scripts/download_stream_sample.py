import argparse
import csv
import os
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone

import requests
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, LongType, StringType, DateType

S3_URL = "https://openaq-data-archive.s3.amazonaws.com"
S3_NAMESPACE = "{http://s3.amazonaws.com/doc/2006-03-01/}"
STATIONS_CLEAN = "data/processed/stations_clean"
OPENAQ_CLEAN = "data/processed/openaq_clean"
REPLAY_DIR = "data/stream_sample/replay"
FILES_CSV = "data/stream_sample/replay_files.csv"
START_DATE = date(2026, 10, 13)

parser = argparse.ArgumentParser()
parser.add_argument("--end", default=datetime.now(timezone.utc).date().isoformat(),
                    help="last file date to download (YYYY-MM-DD), today by default")
args = parser.parse_args()
end_date = date.fromisoformat(args.end)
print("Period:", START_DATE, "to", end_date)

spark = SparkSession.builder \
    .appName("DownloadStreamSample") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

stations = spark.read.parquet(STATIONS_CLEAN).select("location_id", "site_id", "station", "region")
station_ids = [r["location_id"] for r in stations.select("location_id").orderBy("location_id").collect()]
print("Reference stations:", len(station_ids), "Sites:", stations.select("site_id").distinct().count())

months = []
month = date(START_DATE.year, START_DATE.month, 1)
while month <= end_date:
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
            if START_DATE <= file_date <= end_date:
                files.append((location_id, file_date.isoformat(), content.find(S3_NAMESPACE + "LastModified").text,
                              int(content.find(S3_NAMESPACE + "Size").text), key))
print("Files listed on S3:", len(files))


def download(file):
    location_id, file_date, last_modified, size_bytes, key = file
    folder = f"{REPLAY_DIR}/locationid={location_id}"
    path = folder + "/" + key.split("/")[-1]
    if os.path.exists(path) and os.path.getsize(path) == size_bytes:
        return "already present"
    os.makedirs(folder, exist_ok=True)
    response = requests.get(S3_URL + "/" + key, timeout=60)
    response.raise_for_status()
    with open(path, "wb") as f:
        f.write(response.content)
    return "downloaded"


with ThreadPoolExecutor(max_workers=10) as executor:
    results = list(executor.map(download, files))
print("Files downloaded:", results.count("downloaded"), "already present:", results.count("already present"))

with open(FILES_CSV, "w", newline="") as f:
    writer = csv.writer(f)
    writer.writerow(["location_id", "file_date", "last_modified", "size_bytes"])
    for location_id, file_date, last_modified, size_bytes, key in sorted(files):
        writer.writerow([location_id, file_date, last_modified, size_bytes])

files_schema = StructType([
    StructField("location_id", IntegerType(), True),
    StructField("file_date", DateType(), True),
    StructField("last_modified", StringType(), True),
    StructField("size_bytes", LongType(), True)
])
replay_files = spark.read.schema(files_schema).option("header", True).csv(FILES_CSV) \
    .withColumn("last_modified", F.to_timestamp("last_modified")) \
    .join(stations.select("location_id", "site_id"), "location_id")

replay_files.agg(
    F.count("*").alias("files"),
    F.countDistinct("location_id").alias("stations"),
    F.countDistinct("site_id").alias("sites"),
    F.round(F.sum("size_bytes") / 1e6, 2).alias("size_mb"),
    F.min("file_date").alias("first_file_date"),
    F.max("file_date").alias("last_file_date")
).show()

print("Files and stations per week (weeks start on", START_DATE, "):")
replay_files.withColumn("week_start", F.date_add(F.lit(START_DATE),
                                                 (F.floor(F.datediff("file_date", F.lit(START_DATE)) / 7) * 7).cast("int"))) \
    .groupBy("week_start").agg(
        F.count("*").alias("files"),
        F.countDistinct("location_id").alias("stations"),
        F.min("file_date").alias("first_file_date"),
        F.max("file_date").alias("last_file_date")
    ).orderBy("week_start").show(20)

last_part1 = spark.read.parquet(OPENAQ_CLEAN).groupBy("location_id") \
    .agg(F.max("datetime_utc").alias("last_part1_measurement"))
covered_sites = replay_files.select("site_id").distinct().withColumn("site_has_files", F.lit(True))
no_files = stations.join(replay_files.select("location_id").distinct(), "location_id", "left_anti") \
    .join(covered_sites, "site_id", "left").fillna(False, ["site_has_files"]) \
    .join(last_part1, "location_id", "left")
print("Reference stations without any file:", no_files.count())
print("Of which the site has files through another location_id:", no_files.filter(F.col("site_has_files")).count())
no_files.select("location_id", "site_id", "station", "region", "site_has_files", "last_part1_measurement") \
    .orderBy("site_has_files", "location_id").show(40, truncate=False)

replay_files.withColumn("publication_delay_hours",
                        (F.col("last_modified").cast("long")
                         - F.date_add("file_date", 1).cast("timestamp").cast("long")) / 3600) \
    .createOrReplaceTempView("replay_files")
print("Publication delay last_modified - (file_date + 1 day), in hours:")
spark.sql("""
    SELECT COUNT(*) AS files,
           ROUND(MIN(publication_delay_hours), 1) AS min,
           ROUND(percentile(publication_delay_hours, 0.5), 1) AS median,
           ROUND(percentile(publication_delay_hours, 0.9), 1) AS p90,
           ROUND(percentile(publication_delay_hours, 0.99), 1) AS p99,
           ROUND(MAX(publication_delay_hours), 1) AS max
    FROM replay_files
""").show()

spark.stop()
