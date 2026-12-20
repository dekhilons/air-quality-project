import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from graphframes import GraphFrame

parser = argparse.ArgumentParser()
parser.add_argument("--lag", type=int, default=2)
parser.add_argument("--min-support", type=int, default=5)
parser.add_argument("--min-lift", type=float, default=2.0)
parser.add_argument("--output", default="data/graph")
args = parser.parse_args()

spark = SparkSession.builder \
    .appName("AirQualityGraphBuild") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "16") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PROCESSED = "data/processed"
BASELINE = "baseline"
POLLUTANTS = ["no2", "pm10", "pm25"]
YEARS = [2018, 2019, 2021, 2022, 2023, 2024, 2025]
MONTHS = [10, 11]
MAX_DISTANCE_M = 600
MAX_OVERLAP_DAYS = 60

print("Parameters: lag =", args.lag, "h, min_support =", args.min_support, ", min_lift =", args.min_lift,
      ", output =", args.output)


def region_of(department):
    return F.when(department == "75", "Paris") \
        .when(department.isin("92", "93", "94"), "Petite couronne") \
        .when(department.isin("77", "78", "91", "95"), "Grande couronne") \
        .otherwise("Hors Ile-de-France")


def haversine(lat1, lon1, lat2, lon2):
    h = F.pow(F.sin(F.radians(lat2 - lat1) / 2), 2) \
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2)
    return 2 * 6371000 * F.asin(F.sqrt(h))


def log_step(rule, before, removed, modified, after, reason):
    print("%s: before = %d, removed = %d, modified = %d, after = %d" % (rule, before, removed, modified, after))
    print("  reason:", reason)


print("\n=== 1. Vertices before repair")
stations = spark.read.parquet(PROCESSED + "/stations_clean")
periods = spark.read.parquet(PROCESSED + "/openaq_clean").groupBy("location_id") \
    .agg(F.min("datetime_utc").alias("first_ts"), F.max("datetime_utc").alias("last_ts"))

locations = stations.join(periods, "location_id", "left") \
    .select(F.col("location_id").cast("string").alias("id"),
            F.lit("location").alias("label"),
            "station", "commune", "department", "region", "latitude", "longitude",
            F.split("pollutants", ", ").alias("pollutants"),
            "first_ts", "last_ts")

departments = stations.select("department").distinct() \
    .select(F.concat(F.lit("dep_"), F.col("department")).alias("id"),
            F.lit("department").alias("label"),
            "department",
            region_of(F.col("department")).alias("region"))

in_edges = locations.select(F.col("id").alias("src"),
                            F.concat(F.lit("dep_"), F.col("department")).alias("dst"),
                            F.lit("in").alias("relationship"))

vertices = locations.unionByName(departments, allowMissingColumns=True)
print("Location vertices:", locations.count())
print("Department vertices:", departments.count())
print("Locations without a measured period:", locations.filter(F.col("first_ts").isNull()).count())
print("in edges:", in_edges.count())

print("\n=== 2. Rule 1: two locations of the same department closer than %d m with periods overlapping "
      "by at most %d days are the same station" % (MAX_DISTANCE_M, MAX_OVERLAP_DAYS))
g = GraphFrame(vertices, in_edges)
pairs = g.find("(a)-[e1]->(d); (b)-[e2]->(d)") \
    .filter((F.col("e1.relationship") == "in") & (F.col("e2.relationship") == "in")) \
    .filter((F.col("a.label") == "location") & (F.col("b.label") == "location")) \
    .filter(F.col("a.id") < F.col("b.id")) \
    .withColumn("distance_m", haversine(F.col("a.latitude"), F.col("a.longitude"),
                                        F.col("b.latitude"), F.col("b.longitude"))) \
    .withColumn("overlap_days", (F.least(F.col("a.last_ts"), F.col("b.last_ts")).cast("long")
                                 - F.greatest(F.col("a.first_ts"), F.col("b.first_ts")).cast("long")) / 86400) \
    .select(F.col("a.id").alias("id_a"), F.col("a.station").alias("station_a"),
            F.col("b.id").alias("id_b"), F.col("b.station").alias("station_b"),
            F.round("distance_m", 0).alias("distance_m"), F.round("overlap_days", 1).alias("overlap_days"),
            F.col("a.first_ts").alias("first_a"), F.col("a.last_ts").alias("last_a"),
            F.col("b.first_ts").alias("first_b"), F.col("b.last_ts").alias("last_b")).cache()

violations = pairs.filter((F.col("distance_m") < MAX_DISTANCE_M) & (F.col("overlap_days") <= MAX_OVERLAP_DAYS))
print("Pairs of locations in the same department:", pairs.count())
print("Pairs violating the rule:", violations.count())
violations.orderBy("distance_m").show(50, truncate=False)
print("Pairs closer than %d m that do not violate the rule (overlap > %d days):" % (MAX_DISTANCE_M, MAX_OVERLAP_DAYS))
pairs.filter((F.col("distance_m") < MAX_DISTANCE_M) & (F.col("overlap_days") > MAX_OVERLAP_DAYS)) \
    .orderBy("distance_m").show(50, truncate=False)

groups = GraphFrame(locations.select("id"),
                    violations.select(F.col("id_a").alias("src"), F.col("id_b").alias("dst"))) \
    .connectedComponents(algorithm="graphx")
w = Window.partitionBy("component").orderBy(F.col("id").cast("long"))
mapping = groups.join(locations, "id") \
    .withColumn("new_id", F.first("id").over(w)) \
    .select("id", "new_id").cache()

site_ids = stations.select(F.col("location_id").cast("string").alias("id"),
                           F.col("site_id").cast("string").alias("site_id"))
check = mapping.join(site_ids, "id")
print("Merged groups (kept id = smallest location_id) compared with site_id of stations_clean:")
check.groupBy("new_id").agg(F.array_sort(F.collect_list("id")).alias("locations"),
                            F.array_sort(F.collect_set("site_id")).alias("site_ids")) \
    .filter(F.size("locations") > 1) \
    .withColumn("same_as_site_id", (F.size("site_ids") == 1) & (F.col("site_ids")[0] == F.col("new_id"))) \
    .orderBy("new_id").show(50, truncate=False)
differences = check.filter(F.col("new_id") != F.col("site_id"))
print("Locations whose new id differs from site_id:", differences.count())
differences.join(locations.select("id", "station", "first_ts", "last_ts"), "id") \
    .orderBy("site_id", "id").show(50, truncate=False)

kept = locations.select(F.col("id").alias("new_id"), "station", "commune", "department", "region")
sites = locations.join(mapping, "id") \
    .groupBy("new_id").agg(
        F.avg("latitude").alias("latitude"),
        F.avg("longitude").alias("longitude"),
        F.array_sort(F.array_distinct(F.flatten(F.collect_list("pollutants")))).alias("pollutants"),
        F.min("first_ts").alias("first_ts"),
        F.max("last_ts").alias("last_ts"),
        F.array_sort(F.collect_list("id")).alias("location_ids")) \
    .join(kept, "new_id") \
    .withColumnRenamed("new_id", "id") \
    .withColumn("label", F.lit("site")) \
    .select("id", "label", "station", "commune", "department", "region", "latitude", "longitude",
            "pollutants", "first_ts", "last_ts", "location_ids").cache()

redirected = in_edges.join(mapping, in_edges.src == mapping.id) \
    .select(F.col("new_id").alias("src"), "dst", "relationship")
in_edges_repaired = redirected.distinct()

location_count = locations.count()
site_count = sites.count()
print("Vertices before (locations):", location_count)
print("Pairs violating the rule:", violations.count())
print("Merged vertices (locations absorbed into another one):", location_count - site_count)
print("Vertices after (sites):", site_count)
print("in edges: before =", in_edges.count(), ", redirected =", redirected.count(),
      ", after removing duplicates =", in_edges_repaired.count())

print("\n=== 3. follows edges")
p90 = spark.read.parquet(BASELINE + "/p90").select("site_id", "parameter", "hour", "p90")
history = spark.read.parquet(PROCESSED + "/analysis_hourly") \
    .filter(F.col("parameter").isin(POLLUTANTS)) \
    .filter(F.col("year").isin(YEARS)) \
    .filter(F.col("month").isin(MONTHS))
print("Hourly rows in October-November:", history.count())

hours = history.join(p90, ["site_id", "parameter", "hour"]) \
    .withColumn("high", F.col("value") > F.col("p90")) \
    .select(F.col("site_id").cast("string").alias("site"), "parameter", "datetime_utc", "high")
previous = hours.filter(F.col("high")) \
    .select("site", "parameter", (F.col("datetime_utc") + F.expr("INTERVAL 1 HOUR")).alias("datetime_utc")) \
    .withColumn("previous_high", F.lit(True))
hours = hours.join(previous, ["site", "parameter", "datetime_utc"], "left") \
    .withColumn("onset", F.col("high") & F.col("previous_high").isNull()) \
    .select("site", "parameter", "datetime_utc", "high", "onset").cache()
print("Hourly rows with a p90:", hours.count())
hours.groupBy("parameter").agg(
    F.countDistinct("site").alias("sites"),
    F.count("*").alias("hours"),
    F.sum(F.col("high").cast("int")).alias("high_hours"),
    F.sum(F.col("onset").cast("int")).alias("onsets")
).orderBy("parameter").show()

hours_a = hours.select(F.col("site").alias("site_a"), "parameter", "datetime_utc", F.col("onset").alias("onset_a"))
hours_b = hours.select(F.col("site").alias("site_b"), "parameter", "datetime_utc", F.col("onset").alias("onset_b"))
pair_counts = hours_a.join(hours_b, ["parameter", "datetime_utc"]) \
    .groupBy("site_a", "site_b", "parameter").agg(
        F.count("*").alias("common_hours"),
        F.sum(F.col("onset_a").cast("int")).alias("onsets_a"),
        F.sum(F.col("onset_b").cast("int")).alias("onsets_b"))

common_onsets = hours.filter(F.col("onset")).select(F.col("site").alias("x"), "parameter", "datetime_utc") \
    .join(hours.select(F.col("site").alias("y"), "parameter", "datetime_utc"), ["parameter", "datetime_utc"]) \
    .cache()
onsets_a = common_onsets.select(F.col("x").alias("site_a"), F.col("y").alias("site_b"), "parameter", "datetime_utc") \
    .withColumn("k", F.explode(F.sequence(F.lit(1), F.lit(args.lag)))) \
    .withColumn("datetime_utc", F.col("datetime_utc") + F.expr("make_interval(0, 0, 0, 0, k, 0, 0)"))
onsets_b = common_onsets.select(F.col("y").alias("site_a"), F.col("x").alias("site_b"), "parameter", "datetime_utc")
support = onsets_a.join(onsets_b, ["site_a", "site_b", "parameter", "datetime_utc"]) \
    .groupBy("site_a", "site_b", "parameter").agg(F.count("*").alias("support"))

follows = support.join(pair_counts, ["site_a", "site_b", "parameter"]) \
    .withColumn("expected", F.col("onsets_a") * F.col("onsets_b") * args.lag / F.col("common_hours")) \
    .withColumn("lift", F.col("support") / F.col("expected")) \
    .select(F.col("site_b").alias("src"), F.col("site_a").alias("dst"),
            F.lit("follows").alias("relationship"), F.col("parameter").alias("pollutant"),
            "support", "expected", "lift", "common_hours").cache()
print("Candidate follows edges (support >= 1, self-pairs included):", follows.count())
follows.groupBy("pollutant").count().orderBy("pollutant").show()

print("\n=== 4. Structural cleaning")
vertices = sites.unionByName(departments, allowMissingColumns=True).cache()
edges = in_edges_repaired.unionByName(follows, allowMissingColumns=True).cache()
ids = vertices.select("id")

before = edges.count()
endpoints = edges.select(F.col("src").alias("id"), "relationship") \
    .union(edges.select(F.col("dst").alias("id"), "relationship"))
endpoints.join(ids, "id", "left_anti").groupBy("id", "relationship").agg(F.count("*").alias("edge_ends")) \
    .orderBy("id").show(50, truncate=False)
edges = edges.join(ids.withColumnRenamed("id", "src"), "src", "left_semi") \
    .join(ids.withColumnRenamed("id", "dst"), "dst", "left_semi").cache()
after = edges.count()
log_step("dangling edges", before, before - after, 0, after,
         "an edge must start and end on a vertex; these ids are not vertices of the repaired graph")

before = after
edges.filter(F.col("src") == F.col("dst")).groupBy("relationship", "pollutant").count() \
    .orderBy("pollutant").show()
edges = edges.filter(F.col("src") != F.col("dst")).cache()
after = edges.count()
log_step("self-loops", before, before - after, 0, after,
         "a station cannot follow itself; a self-pair only counts onsets of the same site %d hours apart" % args.lag)

before = after
key = ["src", "dst", "relationship", "pollutant"]
duplicated = edges.groupBy(key).count().filter(F.col("count") > 1)
duplicated_keys = duplicated.count()
edges = edges.dropDuplicates(key).cache()
after = edges.count()
log_step("duplicate edges", before, before - after, duplicated_keys, after,
         "one row per (src, dst, relationship, pollutant); follows rows already come from one groupBy per pair")
parallel = edges.filter(F.col("relationship") == "follows").groupBy("src", "dst") \
    .agg(F.count("*").alias("pollutants")).filter(F.col("pollutants") > 1)
print("Parallel follows edges (same pair, different pollutants), kept in the property graph: pairs =",
      parallel.count(), ", edges =", parallel.agg(F.coalesce(F.sum("pollutants"), F.lit(0))).first()[0])

candidates = edges.filter(F.col("relationship") == "follows").cache()
print("Lift of the candidate follows edges:")
candidates.groupBy("pollutant").agg(
    F.count("*").alias("edges"),
    F.round(F.min("lift"), 2).alias("min"),
    F.round(F.expr("percentile(lift, 0.25)"), 2).alias("p25"),
    F.round(F.expr("percentile(lift, 0.5)"), 2).alias("median"),
    F.round(F.expr("percentile(lift, 0.75)"), 2).alias("p75"),
    F.round(F.expr("percentile(lift, 0.9)"), 2).alias("p90"),
    F.round(F.max("lift"), 2).alias("max")
).orderBy("pollutant").show()

site_pollutants = hours.filter(F.col("onset")).select(F.col("site").alias("id"), F.col("parameter").alias("pollutant")) \
    .distinct().join(ids, "id", "left_semi").cache()
n_sites = site_pollutants.groupBy("pollutant").agg(F.count("*").alias("n"))
grid = spark.createDataFrame([(s, l) for s in [3, 5, 10] for l in [1.0, 1.5, 2.0, 3.0]],
                             ["min_support", "min_lift"])
lift_labels = ["lift>=1.0", "lift>=1.5", "lift>=2.0", "lift>=3.0"]
effect = candidates.crossJoin(grid) \
    .filter((F.col("support") >= F.col("min_support")) & (F.col("lift") >= F.col("min_lift"))) \
    .groupBy("pollutant", "min_support", "min_lift").agg(F.count("*").alias("edges")) \
    .join(n_sites, "pollutant") \
    .withColumn("cell", F.format_string("%d (%.2f)", F.col("edges"), F.col("edges") / (F.col("n") * (F.col("n") - 1)))) \
    .withColumn("lift_label", F.concat(F.lit("lift>="), F.format_number("min_lift", 1)))
print("Effect of the thresholds: follows edges (density) per pollutant; n = sites with onsets")
n_sites.orderBy("pollutant").show()
effect.groupBy("pollutant", "min_support").pivot("lift_label", lift_labels).agg(F.first("cell")) \
    .orderBy("pollutant", "min_support").show(truncate=False)

before = after
edges = edges.filter((F.col("relationship") != "follows")
                     | ((F.col("support") >= args.min_support) & (F.col("lift") >= args.min_lift))).cache()
after = edges.count()
log_step("weak edges", before, before - after, 0, after,
         "keep follows edges with support >= %d (enough repeated onsets) and lift >= %.1f "
         "(at least that many times more often than chance)" % (args.min_support, args.min_lift))
edges.filter(F.col("relationship") == "follows").groupBy("pollutant").count().orderBy("pollutant").show()

follows_kept = edges.filter(F.col("relationship") == "follows")
components = GraphFrame(sites.select("id"), follows_kept.select("src", "dst")) \
    .connectedComponents(algorithm="graphx")
sizes = components.groupBy("component").agg(F.count("*").alias("component_size"))
components = components.join(sizes, "component")
print("Components of the follows subgraph by size:")
sizes.groupBy("component_size").agg(F.count("*").alias("components")).orderBy("component_size").show()

has_p90 = p90.select(F.col("site_id").cast("string").alias("id")).distinct().withColumn("has_p90", F.lit(True))
site_onsets = hours.groupBy(F.col("site").alias("id")).agg(F.sum(F.col("onset").cast("int")).alias("onsets"))
ends = candidates.select(F.col("src").alias("id"), "support", "lift") \
    .union(candidates.select(F.col("dst").alias("id"), "support", "lift"))
site_candidates = ends.groupBy("id").agg(F.count("*").alias("candidate_edges"),
                                         F.max("support").alias("best_support"),
                                         F.round(F.max("lift"), 2).alias("best_lift"))
small = components.filter(F.col("component_size") <= 2) \
    .join(sites.select("id", "station", "region", "pollutants"), "id") \
    .join(has_p90, "id", "left").join(site_onsets, "id", "left").join(site_candidates, "id", "left") \
    .fillna(False, ["has_p90"]).fillna(0, ["onsets", "candidate_edges"]) \
    .withColumn("reason",
                F.when(~F.col("has_p90") & ~F.arrays_overlap("pollutants", F.array([F.lit(p) for p in POLLUTANTS])),
                       "no p90: no no2, pm10 or pm25 sensor")
                .when(~F.col("has_p90"), "no p90: fewer than 60 October-November values per hour")
                .when(F.col("onsets") == 0, "no onset")
                .when(F.col("component_size") == 2, "only linked to one other site")
                .otherwise("too few onsets: no edge reaches min-support and min-lift"))
print("Isolated vertices and small components (size <= 2) in the follows subgraph:")
small.select("id", "station", "region", "pollutants", "component_size", "onsets", "candidate_edges",
             "best_support", "best_lift", "reason").orderBy("reason", "id").show(50, truncate=False)

flags = components.select("id", (F.col("component_size") > 2).alias("in_follows_graph"))
vertices = vertices.join(flags, "id", "left").fillna(False, ["in_follows_graph"]).cache()
before = vertices.count()
flagged = vertices.filter((F.col("label") == "site") & ~F.col("in_follows_graph")).count()
log_step("isolated vertices and small components", before, 0, flagged, before,
         "kept as vertices with in_follows_graph = false: they still belong to a department")

print("\n=== 5. Rule 2: properties that must agree with the edges")
g = GraphFrame(vertices, edges)


def region_violations(graph):
    return graph.find("(a)-[e]->(d)") \
        .filter(F.col("e.relationship") == "in") \
        .withColumn("expected_region", region_of(F.col("d.department"))) \
        .filter(F.col("a.region") != F.col("expected_region"))


def pollutant_violations(graph):
    return graph.find("(a)-[e]->(b)") \
        .filter(F.col("e.relationship") == "follows") \
        .withColumn("missing_a", ~F.expr("array_contains(a.pollutants, e.pollutant)")) \
        .withColumn("missing_b", ~F.expr("array_contains(b.pollutants, e.pollutant)")) \
        .filter(F.col("missing_a") | F.col("missing_b"))


print("Rule 2a: (a)-[in]->(d) => a.region = region of department d")
found = region_violations(g).cache()
found_a = found.count()
found.select(F.col("a.id").alias("id"), F.col("a.station").alias("station"), F.col("d.id").alias("department"),
             F.col("a.region").alias("region"), "expected_region").show(truncate=False)
fix = found.select(F.col("a.id").alias("id"), F.col("expected_region").alias("new_region")).distinct()
vertices = vertices.join(fix, "id", "left") \
    .withColumn("region", F.coalesce(F.col("new_region"), F.col("region"))).drop("new_region").cache()
g = GraphFrame(vertices, edges)
remaining_a = region_violations(g).count()
print("Rule 2a: violations found = %d, repaired = %d, remaining = %d, vertices modified = %d"
      % (found_a, found_a - remaining_a, remaining_a, fix.count()))

print("Rule 2b: (a)-[follows {pollutant: p}]->(b) => p in a.pollutants and p in b.pollutants")
found = pollutant_violations(g).cache()
found_b = found.count()
found.select(F.col("a.id").alias("src"), F.col("a.pollutants").alias("src_pollutants"),
             F.col("b.id").alias("dst"), F.col("b.pollutants").alias("dst_pollutants"),
             F.col("e.pollutant").alias("pollutant")).show(50, truncate=False)
missing = found.filter(F.col("missing_a")).select(F.col("a.id").alias("id"), F.col("e.pollutant").alias("pollutant")) \
    .union(found.filter(F.col("missing_b")).select(F.col("b.id").alias("id"), F.col("e.pollutant").alias("pollutant"))) \
    .groupBy("id").agg(F.collect_set("pollutant").alias("added"))
vertices = vertices.join(missing, "id", "left") \
    .withColumn("pollutants", F.when(F.col("added").isNotNull(),
                                     F.array_sort(F.array_union(F.col("pollutants"), F.col("added"))))
                .otherwise(F.col("pollutants"))) \
    .drop("added").cache()
g = GraphFrame(vertices, edges)
remaining_b = pollutant_violations(g).count()
print("Rule 2b: violations found = %d, repaired = %d, remaining = %d, vertices modified = %d"
      % (found_b, found_b - remaining_b, remaining_b, missing.count()))

print("\n=== 6. Output")
vertices = vertices.select("id", "label", "station", "commune", "department", "region", "latitude", "longitude",
                           "pollutants", "first_ts", "last_ts", "location_ids", "in_follows_graph")
edges = edges.select("src", "dst", "relationship", "pollutant", "support", "expected", "lift", "common_hours")
vertices.coalesce(1).write.mode("overwrite").parquet(args.output + "/vertices")
edges.coalesce(1).write.mode("overwrite").parquet(args.output + "/edges")
candidates.select("src", "dst", "relationship", "pollutant", "support", "expected", "lift", "common_hours") \
    .coalesce(1).write.mode("overwrite").parquet(args.output + "/candidates")

vertices = spark.read.parquet(args.output + "/vertices")
edges = spark.read.parquet(args.output + "/edges")
print("Candidate follows edges written (before the weak-edge threshold):",
      spark.read.parquet(args.output + "/candidates").count())
print("Vertices by label:")
vertices.groupBy("label", "in_follows_graph").count().orderBy("label", "in_follows_graph").show()
print("Edges by label and pollutant:")
edges.groupBy("relationship", "pollutant").count().orderBy("relationship", "pollutant").show()

follows_out = edges.filter(F.col("relationship") == "follows")
print("Density of the follows subgraph (edges / (n * (n - 1)), n = sites with onsets):")
follows_out.groupBy("pollutant").agg(F.count("*").alias("edges")).join(n_sites, "pollutant") \
    .withColumn("density", F.round(F.col("edges") / (F.col("n") * (F.col("n") - 1)), 3)) \
    .orderBy("pollutant").show()

out_degree = follows_out.groupBy(F.col("src").alias("id"), "pollutant").agg(F.count("*").alias("out_degree"))
in_degree = follows_out.groupBy(F.col("dst").alias("id"), "pollutant").agg(F.count("*").alias("in_degree"))
degrees = site_pollutants.join(out_degree, ["id", "pollutant"], "left").join(in_degree, ["id", "pollutant"], "left") \
    .fillna(0, ["out_degree", "in_degree"])
all_degrees = degrees.groupBy("id").agg(F.sum("in_degree").alias("in_degree"), F.sum("out_degree").alias("out_degree")) \
    .withColumn("pollutant", F.lit("all"))
print("In- and out-degrees of the follows edges (sites with onsets, zeros included):")
degrees.unionByName(all_degrees).groupBy("pollutant").agg(
    F.count("*").alias("sites"),
    F.min("in_degree").alias("in_min"),
    F.expr("percentile(in_degree, 0.5)").alias("in_median"),
    F.max("in_degree").alias("in_max"),
    F.min("out_degree").alias("out_min"),
    F.expr("percentile(out_degree, 0.5)").alias("out_median"),
    F.max("out_degree").alias("out_max")
).orderBy("pollutant").show()

spark.stop()
