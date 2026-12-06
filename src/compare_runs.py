import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirQualityCompareRuns") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

run_a, run_b = sys.argv[1], sys.argv[2]
KEYS = {
    "checked": ["payload"],
    "clean": ["sensors_id", "hour_start"],
    "windows": ["site_id", "parameter", "window_start"],
}

for table, keys in KEYS.items():
    a = spark.read.parquet(f"{run_a}/{table}")
    b = spark.read.parquet(f"{run_b}/{table}")
    print("=" * 60)
    print(table)
    print(f"  rows:           {run_a} = {a.count()}, {run_b} = {b.count()}")
    print(f"  duplicate keys: {run_a} = {a.count() - a.select(keys).distinct().count()}, "
          f"{run_b} = {b.count() - b.select(keys).distinct().count()}")
    print(f"  rows only in {run_a}: {a.subtract(b).count()}")
    print(f"  rows only in {run_b}: {b.subtract(a).count()}")

# Batches: how many micro-batches each run committed
for run in [run_a, run_b]:
    batches = spark.read.text(f"{run}/checkpoints/windows/commits/*").inputFiles()
    print(f"Committed batches of the windows query in {run}: {len(batches)}")
