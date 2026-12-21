# Copies the small part of the Part 1 and Part 2 results that the graph needs into graph_input/.
# graph_input/ is in the repository, so the graph can be built without running Parts 1 and 2 again.
#   stations:             one row per station identifier (Part 1)
#   hours:                hourly values of the past episode seasons, and of summer 2026 for O3 (Part 1)
#   measured_days:        days with data per identifier and pollutant, to find successive identifiers (Part 1)
#   episode_windows_2026: the episode windows found by the stream (Part 2)
#   stream_days:          days with data per site and pollutant in the stream (Part 2)
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirQualityGraphInput") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PROCESSED = "data/processed"
GRAPH_INPUT = "graph_input"
LOCAL_TZ = "Europe/Paris"
# NO2, PM10, PM2.5: same years and months as baseline.py
POLLUTANTS = ["no2", "pm10", "pm25"]
YEARS = [2018, 2019, 2021, 2022, 2023, 2024, 2025]
MONTHS = [10, 11]
# O3 forms in warm, sunny weather, so its season is the summer. The stream of Part 2 has no O3:
# summer 2026 comes from Part 1 and is only used to check the graph.
O3_YEARS = YEARS + [2026]
O3_MONTHS = [6, 7, 8]


def save(df, name):
    df.coalesce(1).write.mode("overwrite").parquet(f"{GRAPH_INPUT}/{name}")
    print(name, "rows:", spark.read.parquet(f"{GRAPH_INPUT}/{name}").count())


stations = spark.read.parquet(PROCESSED + "/stations_clean")
save(stations.select("location_id", "site_id", "station", "commune", "region", "latitude", "longitude"), "stations")

openaq = spark.read.parquet(PROCESSED + "/openaq_clean")
save(openaq.select("location_id", "parameter", F.to_date("datetime_utc").alias("day")).distinct(), "measured_days")

# OpenAQ times mark the end of the measured hour, so the hour starts 1 hour before (as in Parts 1 and 2)
local_start = F.from_utc_timestamp("hour_start", LOCAL_TZ)
autumn = F.col("parameter").isin(POLLUTANTS) & F.year(local_start).isin(YEARS) & F.month(local_start).isin(MONTHS)
summer_o3 = (F.col("parameter") == "o3") & F.year(local_start).isin(O3_YEARS) & F.month(local_start).isin(O3_MONTHS)
hours = openaq \
    .withColumn("hour_start", F.col("datetime_utc") - F.expr("INTERVAL 1 HOUR")) \
    .filter(autumn | summer_o3) \
    .select("location_id", "site_id", "parameter", F.year(local_start).alias("year"), "hour_start", "value") \
    .orderBy("location_id", "parameter", "hour_start")
save(hours, "hours")

windows = spark.read.parquet("output/windows")
save(windows.filter("is_episode").select("site_id", "parameter", "window_start", "window_end", "high_hours"),
     "episode_windows_2026")

stream_hours = spark.read.parquet("output/clean")
save(stream_hours.select("site_id", "parameter", F.to_date(local_start).alias("day")).distinct(), "stream_days")

spark.stop()
