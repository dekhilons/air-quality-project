# Builds the two small tables that the stream uses from Part 1:
# - stations: location_id -> site_id, station name and region
# - p90: what is high for a site, a pollutant and a local hour in October-November
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("AirQualityBaseline") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PROCESSED = "data/processed"
BASELINE = "baseline"
POLLUTANTS = ["no2", "pm10", "pm25"]
# Every autumn of Part 1 except 2020 (second lockdown from 30 October 2020).
# Using all years gives a baseline to sites created in 2024 and later, which have only one or two autumns.
YEARS = [2018, 2019, 2021, 2022, 2023, 2024, 2025]
MONTHS = [10, 11]           # same season as the stream
MIN_VALUES = 60        

stations = spark.read.parquet(PROCESSED + "/stations_clean") \
    .select("location_id", "site_id", "station", "region")
stations.coalesce(1).write.mode("overwrite").parquet(BASELINE + "/stations")

history = spark.read.parquet(PROCESSED + "/analysis_hourly") \
    .filter(F.col("parameter").isin(POLLUTANTS)) \
    .filter(F.col("year").isin(YEARS)) \
    .filter(F.col("month").isin(MONTHS))
print("Past hourly values used:", history.count())

# "hour" is already the local hour at the start of the measurement (see join.ipynb)
p90 = history.groupBy("site_id", "parameter", "hour").agg(
    F.expr("percentile(value, 0.9)").alias("p90"),
    F.avg("value").alias("mean_value"),
    F.count("*").alias("values")
)
kept = p90.filter(F.col("values") >= MIN_VALUES)
print("Site-pollutant-hours before:", p90.count(), "after the minimum:", kept.count())
kept.coalesce(1).write.mode("overwrite").parquet(BASELINE + "/p90")

result = spark.read.parquet(BASELINE + "/p90")
sites = stations.select("site_id", "region").distinct()
result.join(sites, "site_id").groupBy("parameter", "region") \
    .agg(F.countDistinct("site_id").alias("sites")) \
    .orderBy("parameter", "region").show(truncate=False)
result.groupBy("parameter").agg(
    F.round(F.min("p90"), 1).alias("min_p90"),
    F.round(F.avg("p90"), 1).alias("mean_p90"),
    F.round(F.max("p90"), 1).alias("max_p90"),
    F.min("values").alias("min_values")
).show()

spark.stop()
