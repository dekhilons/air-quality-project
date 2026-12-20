# Builds the vertices and the edges of the graph from graph_input/ and baseline/.
#   vertices: one per station identifier (105). Identifiers of the same place are merged later, in the notebook.
#   edges:    two kinds, always for the same pollutant, stored in the column "label":
#     leads:  an episode started at src, then 1 to 12 hours later at dst (directed)
#     shares: src and dst both had an episode starting on the same day (not directed, stored once with src < dst)
# Nothing is cleaned here: graph_cleaning.ipynb does it and counts each step.
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("AirQualityBuildGraph") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "8") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

GRAPH_INPUT = "graph_input"
GRAPH_OUTPUT = "graph_output"
LOCAL_TZ = "Europe/Paris"
MIN_HIGH_HOURS = 4   # same episode rule as streaming.py: 4 high hours in 6 hours
MIN_VALUES = 60      # same minimum as baseline.py
MAX_LAG_HOURS = 12   # the analysis uses 6 hours, 12 is kept for the sensitivity test


def episode_windows(hours):
    """6-hour windows with at least 4 hours above the 90th percentile of the site, pollutant and local hour."""
    return hours.join(F.broadcast(p90), ["site_id", "parameter", "hour"]) \
        .filter(F.col("value") > F.col("p90")) \
        .groupBy(F.window("hour_start", "6 hours", "1 hour"), "id", "parameter") \
        .agg(F.count("*").alias("high_hours")) \
        .filter(F.col("high_hours") >= MIN_HIGH_HOURS) \
        .select("id", "parameter", F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"))


def merge_windows(windows):
    """Consecutive episode windows of a station and pollutant are one episode (as in streaming_analysis.ipynb)."""
    order = Window.partitionBy("id", "parameter").orderBy("window_start")
    return windows \
        .withColumn("previous", F.lag("window_start").over(order)) \
        .withColumn("is_new", F.when(F.col("previous").isNull()
                                     | (F.col("window_start") - F.col("previous") > F.expr("INTERVAL 1 HOUR")), 1)
                    .otherwise(0)) \
        .withColumn("episode", F.sum("is_new").over(order)) \
        .groupBy("id", "parameter", "episode") \
        .agg(F.min("window_start").alias("start"), F.max("window_end").alias("end")) \
        .drop("episode")


def make_leads(episodes):
    """One edge per pair of episodes of the same pollutant that start 1 to MAX_LAG_HOURS hours apart."""
    first = episodes.select(F.col("id").alias("src"), "parameter", F.col("start").alias("src_start"))
    second = episodes.select(F.col("id").alias("dst"), "parameter", F.col("start").alias("dst_start"))
    lag = (F.unix_timestamp("dst_start") - F.unix_timestamp("src_start")) / 3600
    return first.join(second, "parameter") \
        .withColumn("lag_hours", lag.cast("int")) \
        .filter(F.col("lag_hours").between(1, MAX_LAG_HOURS)) \
        .select("src", "dst", F.lit("leads").alias("label"), "parameter", "src_start", "dst_start", "lag_hours")


def make_station_days(observed, episodes):
    """One row per station, pollutant and local day with data, and whether an episode started on that day."""
    started = episodes.select("id", "parameter", F.to_date(F.from_utc_timestamp("start", LOCAL_TZ)).alias("day")) \
        .distinct().withColumn("episode", F.lit(1))
    return observed.select("id", "parameter", "day").distinct() \
        .join(started, ["id", "parameter", "day"], "left").fillna(0, ["episode"])


def make_shares(station_days):
    """One edge per pair of stations and day when both had an episode starting, same pollutant."""
    starts = station_days.filter("episode = 1")
    return starts.withColumnRenamed("id", "src") \
        .join(starts.withColumnRenamed("id", "dst"), ["parameter", "day"]).filter("src < dst") \
        .select("src", "dst", F.lit("shares").alias("label"), "parameter", "day")


def save(df, name):
    df.coalesce(1).write.mode("overwrite").parquet(f"{GRAPH_OUTPUT}/{name}")
    saved = spark.read.parquet(f"{GRAPH_OUTPUT}/{name}")
    print(f"{name}: {saved.count()} rows", flush=True)
    return saved


# --- Vertices ---
vertices = save(spark.read.parquet(GRAPH_INPUT + "/stations").withColumnRenamed("location_id", "id"), "vertices")

# --- Past episodes: the rule of Part 2 on the history of Part 1 ---
hours = spark.read.parquet(GRAPH_INPUT + "/hours") \
    .withColumn("hour", F.hour(F.from_utc_timestamp("hour_start", LOCAL_TZ)))
history = hours.filter("year < 2026")

# baseline/ has no O3 (Part 2 does not use it), so its 90th percentiles are computed here, from the past summers
p90_o3 = history.filter("parameter = 'o3'").groupBy("site_id", "parameter", "hour") \
    .agg(F.expr("percentile(value, 0.9)").alias("p90"), F.count("*").alias("values")) \
    .filter(F.col("values") >= MIN_VALUES).drop("values")
p90 = spark.read.parquet("baseline/p90").select("site_id", "parameter", "hour", "p90").unionByName(p90_o3).cache()

episodes = save(merge_windows(episode_windows(history.withColumnRenamed("location_id", "id"))), "episodes")
leads = save(make_leads(episodes), "leads")
local_day = F.to_date(F.from_utc_timestamp("hour_start", LOCAL_TZ))
station_days = save(make_station_days(history.withColumnRenamed("location_id", "id").withColumn("day", local_day), episodes),
                    "station_days")
shares = save(make_shares(station_days), "shares")

# --- 2026: new data to check the graph. Autumn episodes from the stream (Part 2), summer O3 from Part 1 ---
stream_windows = spark.read.parquet(GRAPH_INPUT + "/episode_windows_2026").withColumnRenamed("site_id", "id")
o3_2026 = hours.filter("year = 2026").withColumn("id", F.col("site_id")).dropDuplicates(["id", "parameter", "hour_start"])
windows_2026 = stream_windows.select("id", "parameter", "window_start", "window_end") \
    .unionByName(episode_windows(o3_2026))
episodes_2026 = save(merge_windows(windows_2026), "episodes_2026")
episodes_2026.groupBy("parameter").count().orderBy("parameter").show()
save(make_leads(episodes_2026), "leads_2026")
observed_2026 = spark.read.parquet(GRAPH_INPUT + "/stream_days").withColumnRenamed("site_id", "id") \
    .unionByName(o3_2026.select("id", "parameter", local_day.alias("day")).distinct())
save(make_station_days(observed_2026, episodes_2026), "station_days_2026")

# --- Checks ---
print("Vertex identifiers are unique:", vertices.count() == vertices.select("id").distinct().count())
print("Stations with at least one past episode:", episodes.select("id").distinct().count())
episodes.groupBy("parameter").count().orderBy("parameter").show()
print("leads edges by delay between the two episodes:")
leads.groupBy("lag_hours").count().orderBy("lag_hours").show()

spark.stop()
