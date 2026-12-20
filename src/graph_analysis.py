import argparse
import math
import os
import statistics

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch
from matplotlib.ticker import MaxNLocator
from scipy.stats import spearmanr
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM

parser = argparse.ArgumentParser()
parser.add_argument("--graph", default="data/graph")
parser.add_argument("--part2", default="output")
args = parser.parse_args()

spark = SparkSession.builder \
    .appName("AirQualityGraphAnalysis") \
    .master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config("spark.sql.shuffle.partitions", "16") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
spark.sparkContext.setCheckpointDir(args.graph + "/checkpoints")
plt.rcParams["font.size"] = 8

PROCESSED = "data/processed"
BASELINE = "baseline"
FIGURES = "figures"
RESULTS = args.graph + "/results"
POLLUTANTS = ["no2", "pm10", "pm25"]
KEYS = ["all"] + POLLUTANTS
YEARS = [2018, 2019, 2021, 2022, 2023, 2024, 2025]
MONTHS = [10, 11]
REGIONS = ["Paris", "Petite couronne", "Grande couronne", "Hors Ile-de-France"]
LOCAL_TZ = "Europe/Paris"
COLORS = {"no2": "#1baf7a", "pm10": "#eb6834", "pm25": "#2a78d6"}
REGION_COLORS = {"Paris": "#1f3b73", "Petite couronne": "#5b8bd0", "Grande couronne": "#9a6fb0",
                 "Hors Ile-de-France": "#8a8a8a"}
LAG_COLORS = {1: "#78aee8", 2: "#2a78d6", 3: "#0f3f80"}
LAG_MARKERS = {1: "o", 2: "s", 3: "^"}
LAG_SIZES = {1: 5, 2: 7, 3: 4}
MIN_SUPPORT = 5
MIN_LIFT = 2.0
MIN_LIFTS = [1.5, 2.0, 2.5, 3.0]
TOGETHER_LIFTS = [2.0, 3.0, 4.0]
LAG_GRAPHS = {1: "data/graph_lag1", 2: "data/graph", 3: "data/graph_lag3"}
DISTANCE_CLASSES = ["0-10", "10-25", "25-50", "50-100", "100-200", ">200"]
ZOOM = (2.15, 2.65, 48.70, 49.05)
OFFSETS = [(round(r * math.cos(math.radians(a))), round(r * math.sin(math.radians(a))))
           for r in [8, 18, 30, 45, 60, 75] for a in range(30, 390, 30)]
BOLD = {"fontweight": "bold"}
ITALIC = {"fontstyle": "italic", "color": "#555555"}
ASPECT = 1 / math.cos(math.radians(49))


def haversine_km(lat1, lon1, lat2, lon2):
    h = F.pow(F.sin(F.radians(lat2 - lat1) / 2), 2) \
        + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.pow(F.sin(F.radians(lon2 - lon1) / 2), 2)
    return 2 * 6371 * F.asin(F.sqrt(h))


def degrees(graph):
    return graph.vertices.select("id") \
        .join(graph.inDegrees, "id", "left") \
        .join(graph.outDegrees, "id", "left") \
        .fillna(0, ["inDegree", "outDegree"])


def reciprocal_edges(graph):
    return graph.find("(a)-[e1]->(b); (b)-[e2]->(a)") \
        .filter("e1.pollutant = e2.pollutant") \
        .select(F.col("e1.src").alias("src"), F.col("e1.dst").alias("dst"), F.col("e1.pollutant").alias("pollutant")) \
        .distinct()


def one_way(graph):
    edges = graph.edges.join(reciprocal_edges(graph), ["src", "dst", "pollutant"], "left_anti")
    return GraphFrame(graph.vertices, edges)


def together(graph_vertices, graph_candidates, min_lift):
    follows_edges = graph_candidates.filter((F.col("support") >= MIN_SUPPORT) & (F.col("lift") >= min_lift))
    pairs = reciprocal_edges(GraphFrame(graph_vertices, follows_edges)) \
        .filter(F.col("src") < F.col("dst")).select("src", "dst").distinct()
    return GraphFrame(graph_vertices.select("id"), pairs).dropIsolatedVertices()


def groups_of(graph):
    lpa = GraphFrame(graph.vertices.select("id"), graph.edges).labelPropagation(maxIter=10)
    sizes = lpa.groupBy("label").agg(F.count("*").alias("size"))
    names = sizes.withColumn("group", F.row_number().over(Window.orderBy(F.desc("size"), F.col("label"))))
    return lpa.join(names, "label").select("id", "group", "size")


def purity(groups):
    counts = groups.join(sites, "id").groupBy("group", "region").count()
    row = counts.groupBy("group").agg(F.max("count").alias("majority"), F.sum("count").alias("size")) \
        .agg(F.sum("majority"), F.sum("size")).first()
    return row[0] / row[1]


def show_groups(groups, title, table=True):
    sizes = [r["size"] for r in groups.select("group", "size").distinct().orderBy("group").collect()]
    print("%s: %d groups, sizes %s, region purity = %.1f %%" % (title, len(sizes), sizes, purity(groups) * 100))
    if table:
        located = groups.join(sites, "id")
        located.groupBy("group", "size").pivot("region", REGIONS).count().fillna(0) \
            .join(located.groupBy("group", "region").count().groupBy("group").agg(F.max("count").alias("majority")),
                  "group") \
            .withColumn("purity", F.round(F.col("majority") / F.col("size"), 2)) \
            .drop("majority").orderBy("group").show(20, truncate=False)


def group_distances(groups):
    located = groups.join(sites, "id")
    a = located.select(F.col("id").alias("id_a"), F.col("group").alias("group_a"),
                       F.col("latitude").alias("lat_a"), F.col("longitude").alias("lon_a"))
    b = located.select(F.col("id").alias("id_b"), F.col("group").alias("group_b"),
                       F.col("latitude").alias("lat_b"), F.col("longitude").alias("lon_b"))
    a.crossJoin(b).filter(F.col("id_a") < F.col("id_b")) \
        .withColumn("same_group", F.col("group_a") == F.col("group_b")) \
        .withColumn("distance_km", haversine_km(F.col("lat_a"), F.col("lon_a"), F.col("lat_b"), F.col("lon_b"))) \
        .groupBy("same_group").agg(F.count("*").alias("site_pairs"),
                                   F.round(F.avg("distance_km"), 1).alias("mean_distance_km")) \
        .orderBy("same_group").show()


def top10(graph):
    ranks = graph.pageRank(resetProbability=0.15, maxIter=20).vertices
    return [r["id"] for r in ranks.orderBy(F.desc("pagerank"), F.col("id")).limit(10).collect()]


def print_spearman(name, rows, x, y):
    pairs = [(r[x], r[y]) for r in rows if r[x] is not None and r[y] is not None]
    if len(pairs) < 3:
        print("  %-52s not enough sites (n = %d)" % (name, len(pairs)))
        return None
    rho, p = spearmanr([a for a, b in pairs], [b for a, b in pairs])
    print("  %-52s rho = %5.2f  p = %.3f  n = %d" % (name, rho, p, len(pairs)))
    return rho


def point_size(value, largest):
    return 8 + 110 * value / largest


def crosses(a, b, c, d):
    def side(p, q, r):
        return (q[0] - p[0]) * (r[1] - p[1]) - (q[1] - p[1]) * (r[0] - p[0])
    return side(a, b, c) * side(a, b, d) < 0 and side(c, d, a) * side(c, d, b) < 0


def place_labels(fig, labels, obstacles, blocked=()):
    renderer = fig.canvas.get_renderer()
    placed = [artist.get_window_extent(renderer).expanded(1.05, 1.15) for artist in blocked]
    leaders = []
    segments = []
    for target, text, x, y, style in labels:
        area = target.get_window_extent(renderer)
        center = target.transData.transform((x, y))
        points = []
        for t, px, py, size in obstacles:
            if t is target:
                point = target.transData.transform((px, py))
                if abs(point[0] - center[0]) + abs(point[1] - center[1]) > 1:
                    points.append((point, math.sqrt(size) / 2 * fig.dpi / 72))
        best = None
        for dx, dy in OFFSETS:
            options = dict(xytext=(dx, dy), textcoords="offset points", fontsize=7, color="#191919", zorder=6,
                           ha="left" if dx > 2 else "right" if dx < -2 else "center",
                           va="bottom" if dy > 2 else "top" if dy < -2 else "center",
                           bbox=dict(facecolor="white", edgecolor="none", alpha=0.85, pad=1))
            options.update(style)
            note = target.annotate(text, (x, y), **options)
            box = note.get_window_extent(renderer).expanded(1.08, 1.3)
            note.remove()
            middle = ((box.x0 + box.x1) / 2, (box.y0 + box.y1) / 2)
            line = [(center[0] + (middle[0] - center[0]) * k / 12, center[1] + (middle[1] - center[1]) * k / 12)
                    for k in range(1, 12)]
            line = [q for q in line if not box.contains(q[0], q[1])]
            score = 10 * len([b for b in placed if box.overlaps(b)])
            score += 10 * len([b for b in placed if len([q for q in line if b.contains(q[0], q[1])]) > 0])
            score += 10 * len([leader for leader in leaders
                               if len([q for q in leader if box.contains(q[0], q[1])]) > 0])
            score += 5 * len([seg for seg in segments if crosses(center, middle, seg[0], seg[1])])
            score += len([p for p, r in points
                          if box.x0 - r < p[0] < box.x1 + r and box.y0 - r < p[1] < box.y1 + r])
            if box.x0 < area.x0 or box.x1 > area.x1 or box.y0 < area.y0 or box.y1 > area.y1:
                score += 100
            if best is None or score < best[0]:
                best = (score, options, box, line, (center, middle))
            if score == 0:
                break
        target.annotate(text, (x, y), arrowprops=dict(arrowstyle="-", color="#555555", linewidth=0.7,
                                                      shrinkA=0, shrinkB=3), **best[1])
        placed.append(best[2])
        leaders.append(best[3])
        segments.append(best[4])


print("=== Graph read from", args.graph)
vertices = spark.read.parquet(args.graph + "/vertices").cache()
edges = spark.read.parquet(args.graph + "/edges").cache()
candidates = spark.read.parquet(args.graph + "/candidates").cache()
sites = vertices.filter(F.col("label") == "site") \
    .select("id", "station", "commune", "region", "department", "latitude", "longitude").cache()

g = GraphFrame(vertices, edges)
follows = g.filterEdges("relationship = 'follows'").dropIsolatedVertices()
graphs = {"all": follows}
for p in POLLUTANTS:
    graphs[p] = follows.filterEdges(F.col("pollutant") == p).dropIsolatedVertices()

print("\n=== 1. Exploration")
print("Graph: vertices =", vertices.count(), ", edges =", edges.count())
vertices.groupBy("label").count().orderBy("label").show()
edges.groupBy("relationship").count().orderBy("relationship").show()

print("follows subgraph (density = distinct ordered pairs / (n * (n - 1))):")
print("%-9s %9s %7s %14s %8s" % ("pollutant", "vertices", "edges", "ordered_pairs", "density"))
for key in KEYS:
    n = graphs[key].vertices.count()
    m = graphs[key].edges.count()
    pairs = graphs[key].edges.select("src", "dst").distinct().count()
    print("%-9s %9d %7d %14d %8.3f" % (key, n, m, pairs, pairs / (n * (n - 1))))

print("\nIn- and out-degrees of the follows subgraph (in = number of stations that follow this one):")
print("%-9s %6s %7s %10s %7s %8s %11s %8s" % ("pollutant", "sites", "in_min", "in_median", "in_max",
                                              "out_min", "out_median", "out_max"))
for key in KEYS:
    rows = degrees(graphs[key]).collect()
    ins = [r["inDegree"] for r in rows]
    outs = [r["outDegree"] for r in rows]
    print("%-9s %6d %7d %10.1f %7d %8d %11.1f %8d" % (key, len(rows), min(ins), statistics.median(ins), max(ins),
                                                      min(outs), statistics.median(outs), max(outs)))

print("\nConnected and strongly connected components:")
print("%-9s %11s %8s %14s %11s" % ("pollutant", "components", "largest", "strong_comps", "largest_scc"))
for key in KEYS:
    cc = graphs[key].connectedComponents().groupBy("component").count() \
        .agg(F.count("*").alias("components"), F.max("count").alias("largest")).first()
    scc = graphs[key].stronglyConnectedComponents(maxIter=10).groupBy("component").count() \
        .agg(F.count("*").alias("components"), F.max("count").alias("largest")).first()
    print("%-9s %11d %8d %14d %11d" % (key, cc["components"], cc["largest"], scc["components"], scc["largest"]))

print("\nScale: the graph has %d vertices and %d edges, so it fits easily in the memory of one machine "
      "(scale-up is enough for the graph algorithms). Building the edges is the heavy part: about 1 million "
      "hourly rows, an auto-join of the hours of every pair of sites and an auto-join of the onsets; this is "
      "where Spark (scale-out) is useful." % (vertices.count(), edges.count()))

print("\n=== 2. Motifs")
recip = reciprocal_edges(follows).cache()
totals = follows.edges.rollup("pollutant").agg(F.count("*").alias("edges")) \
    .withColumn("pollutant", F.coalesce(F.col("pollutant"), F.lit("all")))
recip_totals = recip.rollup("pollutant").agg(F.count("*").alias("reciprocal")) \
    .withColumn("pollutant", F.coalesce(F.col("pollutant"), F.lit("all")))
print("Reciprocal edges (a)-[e1]->(b); (b)-[e2]->(a) with the same pollutant: the two stations rise together;")
print("one-way edges: one station rises before the other.")
totals.join(recip_totals, "pollutant", "left").fillna(0, ["reciprocal"]) \
    .withColumn("one_way", F.col("edges") - F.col("reciprocal")) \
    .withColumn("reciprocal_pct", F.round(F.col("reciprocal") / F.col("edges") * 100, 1)) \
    .orderBy("pollutant").show()

chains = follows.find("(a)-[e1]->(b); (b)-[e2]->(c)") \
    .filter("e1.pollutant = e2.pollutant AND a.id != c.id") \
    .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
            F.col("e1.pollutant").alias("pollutant"))
closing = follows.edges.select(F.col("src").alias("a"), F.col("dst").alias("c"), "pollutant")
open_chains = chains.join(closing, ["a", "c", "pollutant"], "left_anti")
print("Chains (a)-[e1]->(b); (b)-[e2]->(c), a != c, same pollutant (c rises first, then b, then a);")
print("open chains have no edge a -> c: propagation chains.")
chains.rollup("pollutant").agg(F.count("*").alias("chains")) \
    .withColumn("pollutant", F.coalesce(F.col("pollutant"), F.lit("all"))) \
    .join(open_chains.rollup("pollutant").agg(F.count("*").alias("open_chains"))
          .withColumn("pollutant", F.coalesce(F.col("pollutant"), F.lit("all"))), "pollutant", "left") \
    .fillna(0, ["open_chains"]) \
    .withColumn("open_pct", F.round(F.col("open_chains") / F.col("chains") * 100, 1)) \
    .orderBy("pollutant").show()

src_info = sites.select(F.col("id").alias("src"), F.col("station").alias("src_station"),
                        F.col("region").alias("src_region"), F.col("latitude").alias("src_lat"),
                        F.col("longitude").alias("src_lon"))
dst_info = sites.select(F.col("id").alias("dst"), F.col("station").alias("dst_station"),
                        F.col("region").alias("dst_region"), F.col("latitude").alias("dst_lat"),
                        F.col("longitude").alias("dst_lon"))
one_way_top = follows.edges.join(recip, ["src", "dst", "pollutant"], "left_anti") \
    .join(src_info, "src").join(dst_info, "dst") \
    .withColumn("distance_km", F.round(haversine_km(F.col("src_lat"), F.col("src_lon"),
                                                    F.col("dst_lat"), F.col("dst_lon")), 1)) \
    .orderBy(F.desc("lift")).cache()
print("15 one-way edges with the largest lift (src follows dst: dst rises first):")
one_way_top.select("src", "src_station", "src_region", "dst", "dst_station", "dst_region", "pollutant",
                   F.round("lift", 2).alias("lift"), "support", "distance_km") \
    .show(15, truncate=False)

print("Lift and distance: candidate edges with support >= %d; reciprocal / one-way shares among the edges "
      "kept with lift >= %.1f" % (MIN_SUPPORT, MIN_LIFT))
distance = F.col("distance_km")
located = candidates.filter(F.col("support") >= MIN_SUPPORT) \
    .join(src_info, "src").join(dst_info, "dst") \
    .withColumn("distance_km", haversine_km(F.col("src_lat"), F.col("src_lon"), F.col("dst_lat"), F.col("dst_lon"))) \
    .withColumn("distance_class", F.when(distance < 10, "0-10").when(distance < 25, "10-25")
                .when(distance < 50, "25-50").when(distance < 100, "50-100")
                .when(distance < 200, "100-200").otherwise(">200")) \
    .join(recip.withColumn("reciprocal", F.lit(1)), ["src", "dst", "pollutant"], "left") \
    .fillna(0, ["reciprocal"]) \
    .withColumn("kept", (F.col("lift") >= MIN_LIFT).cast("int")) \
    .select("src", "dst", "pollutant", "lift", "distance_km", "distance_class", "kept", "reciprocal").cache()
class_order = F.create_map(*[x for i, c in enumerate(DISTANCE_CLASSES) for x in (F.lit(c), F.lit(i))])
distance_table = located.groupBy("pollutant", "distance_class").agg(
    F.count("*").alias("pairs"),
    F.round(F.expr("percentile(distance_km, 0.5)"), 1).alias("median_km"),
    F.round(F.expr("percentile(lift, 0.5)"), 2).alias("median_lift"),
    F.sum("kept").alias("kept"),
    F.sum(F.col("kept") * F.col("reciprocal")).alias("kept_reciprocal")
).withColumn("reciprocal_pct", F.round(F.col("kept_reciprocal") / F.col("kept") * 100, 1)) \
    .withColumn("one_way_pct", F.round(100 - F.col("kept_reciprocal") / F.col("kept") * 100, 1)) \
    .drop("kept_reciprocal") \
    .orderBy("pollutant", class_order[F.col("distance_class")]).cache()
distance_table.show(30, truncate=False)
located_rows = located.orderBy("pollutant", "src", "dst").collect()
print("Spearman correlation between lift and distance (candidate edges):")
for p in POLLUTANTS:
    print_spearman(p + ": lift vs distance", [r for r in located_rows if r["pollutant"] == p], "lift", "distance_km")

print("\n=== 3. PageRank: central stations (all follows edges) and sentinel stations (one-way edges)")
score_tables = []
for key in KEYS:
    sub = graphs[key]
    central = sub.pageRank(resetProbability=0.15, maxIter=20).vertices \
        .select("id", F.col("pagerank").alias("central_rank"))
    sentinel_graph = one_way(sub)
    sentinel = sentinel_graph.pageRank(resetProbability=0.15, maxIter=20).vertices \
        .select("id", F.col("pagerank").alias("sentinel_rank"))
    one_way_degrees = degrees(sentinel_graph) \
        .select("id", F.col("inDegree").alias("oneway_in"), F.col("outDegree").alias("oneway_out"))
    weighted = sub.aggregateMessages(F.sum(AM.msg).alias("weighted_in"), sendToDst=AM.edge["lift"])
    scores = degrees(sub).join(central, "id").join(sentinel, "id").join(one_way_degrees, "id") \
        .join(weighted, "id", "left").fillna(0.0, ["weighted_in"]) \
        .withColumn("net", F.col("inDegree") - F.col("outDegree")) \
        .withColumn("pollutant", F.lit(key))
    score_tables.append(scores)
site_scores = score_tables[0]
for table in score_tables[1:]:
    site_scores = site_scores.unionByName(table)
site_scores = site_scores.cache()
score_rows = site_scores.orderBy("pollutant", "id").collect()

print("Sites without an incoming one-way edge and smallest sentinel score:")
for key in KEYS:
    rows = [r for r in score_rows if r["pollutant"] == key]
    print("  %-5s %d of %d sites, smallest score %.3f" % (key, len([r for r in rows if r["oneway_in"] == 0]),
                                                         len(rows), min(r["sentinel_rank"] for r in rows)))

print("Spearman correlations (net score = in-degree - out-degree on all follows edges):")
for key in KEYS:
    rows = [r for r in score_rows if r["pollutant"] == key]
    print(key)
    print_spearman("central PageRank vs weighted in-degree (sum of lifts)", rows, "central_rank", "weighted_in")
    print_spearman("central PageRank vs net score", rows, "central_rank", "net")
    print_spearman("sentinel score vs net score", rows, "sentinel_rank", "net")
    print_spearman("sentinel score vs central PageRank", rows, "sentinel_rank", "central_rank")

for key in KEYS:
    print("Top 10 central stations -", key)
    site_scores.filter(F.col("pollutant") == key).join(sites, "id") \
        .orderBy(F.desc("central_rank")) \
        .select("id", "station", "commune", "region", "department",
                F.round("central_rank", 3).alias("central_rank"),
                "inDegree", "outDegree", F.round("weighted_in", 1).alias("weighted_in"), "net") \
        .show(10, truncate=False)
for key in KEYS:
    print("Top 10 sentinel stations -", key)
    site_scores.filter(F.col("pollutant") == key).join(sites, "id") \
        .orderBy(F.desc("sentinel_rank")) \
        .select("id", "station", "commune", "region", "department",
                F.round("sentinel_rank", 3).alias("sentinel_rank"),
                "oneway_in", "oneway_out", "net") \
        .show(10, truncate=False)

all_rows = [r for r in score_rows if r["pollutant"] == "all"]
names = {r["id"]: r for r in sites.orderBy("id").collect()}
stations = [r["station"] for r in names.values()]


def label_of(site):
    r = names[site]
    if stations.count(r["station"]) > 1:
        return r["station"] + " (" + site + ")"
    return r["station"]


top_sentinels = [r["id"] for r in sorted(all_rows, key=lambda r: -r["sentinel_rank"])[:5]]
top_central = [r["id"] for r in sorted(all_rows, key=lambda r: -r["central_rank"])[:5]]

fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.2))
ax = axes[0]
largest = max(max(r["inDegree"], r["outDegree"]) for r in all_rows) + 5
ax.plot([0, largest], [0, largest], color="#444444", linestyle="--", linewidth=0.8)
for region in REGIONS:
    members = [r for r in all_rows if names[r["id"]]["region"] == region]
    ax.scatter([r["outDegree"] for r in members], [r["inDegree"] for r in members], s=14,
               color=REGION_COLORS[region], edgecolor="white", linewidth=0.4, label=region, zorder=3)
note = ax.text(0.97, 0.03, "Above the dashed line: rises first more often",
               transform=ax.transAxes, ha="right", va="bottom", fontsize=7, color="#191919",
               bbox=dict(facecolor="white", edgecolor="#cccccc", pad=2))
ax.set_xlim(0, largest)
ax.set_ylim(0, largest)
ax.set_xlabel("Out-degree (stations it follows)")
ax.set_ylabel("In-degree (stations that follow it)")
ax.set_title("Degrees per site, all pollutants\nbold: top 5 sentinel, italic: top 3 central")
region_legend = ax.legend(title="Region", loc="upper left", fontsize=7, title_fontsize=7, borderpad=0.4,
                          labelspacing=0.3)
ax.grid(alpha=0.3)
ax.set_axisbelow(True)
ax = axes[1]
totals_by_pollutant = {p: [r["inDegree"] + r["outDegree"] for r in score_rows if r["pollutant"] == p]
                       for p in POLLUTANTS}
top_total = max(max(v) for v in totals_by_pollutant.values())
bins = list(range(0, top_total + 10, 5))
for p in POLLUTANTS:
    ax.hist(totals_by_pollutant[p], bins=bins, histtype="step", linewidth=1.3, color=COLORS[p],
            label="%s (%d sites)" % (p, len(totals_by_pollutant[p])))
ax.set_xlabel("Total degree (in + out)")
ax.set_ylabel("Number of sites")
ax.set_title("Total degree per site, by pollutant\n(bins of 5 edges)")
ax.legend(title="Pollutant", loc="upper left", fontsize=7, title_fontsize=7)
ax.grid(axis="y", alpha=0.3)
ax.set_axisbelow(True)
plt.tight_layout()
fig.canvas.draw()
degree_labels = [(axes[0], label_of(r["id"]), r["outDegree"], r["inDegree"], BOLD)
                 for site in top_sentinels for r in all_rows if r["id"] == site]
degree_labels += [(axes[0], label_of(r["id"]), r["outDegree"], r["inDegree"], ITALIC)
                  for site in top_central[:3] if site not in top_sentinels for r in all_rows if r["id"] == site]
place_labels(fig, degree_labels, [(axes[0], r["outDegree"], r["inDegree"], 14) for r in all_rows],
             [note.get_bbox_patch(), region_legend])
plt.savefig(FIGURES + "/part3_fig1_degrees.png", dpi=200, bbox_inches="tight")
plt.close()

print("\n=== 4. Label propagation")
print("On the follows graph (groups of stations whose onsets follow each other):")
follows_groups = {}
for key in KEYS:
    follows_groups[key] = groups_of(graphs[key]).cache()
    show_groups(follows_groups[key], key, table=(key == "all"))

print("On the 'rise together' subgraph: an edge a - b when a -> b and b -> a exist for the same pollutant "
      "(candidates, min-support %d):" % MIN_SUPPORT)
together_groups = {}
for min_lift in TOGETHER_LIFTS:
    together_graph = together(vertices, candidates, min_lift)
    print("min-lift %.1f: %d sites, %d edges" % (min_lift, together_graph.vertices.count(), together_graph.edges.count()))
    components = [r["count"] for r in together_graph.connectedComponents().groupBy("component").count()
                  .orderBy(F.desc("count")).collect()]
    print("connected components: %d, sizes %s" % (len(components), components))
    together_groups[min_lift] = groups_of(together_graph).cache()
    show_groups(together_groups[min_lift], "min-lift %.1f" % min_lift)
    group_distances(together_groups[min_lift])

site_scores.join(follows_groups["all"].select("id", "group"), "id", "left") \
    .join(together_groups[3.0].select("id", F.col("group").alias("group_together")), "id", "left") \
    .join(spark.read.parquet(PROCESSED + "/analysis_hourly")
          .filter(F.col("parameter").isin(POLLUTANTS)).filter(F.col("year").isin(YEARS))
          .filter(F.col("month").isin(MONTHS))
          .groupBy(F.col("site_id").cast("string").alias("id"), F.col("parameter").alias("pollutant"))
          .agg(F.avg("value").alias("mean_value")), ["id", "pollutant"], "left") \
    .join(sites, "id") \
    .coalesce(1).write.mode("overwrite").parquet(RESULTS + "/site_scores")
saved_scores = spark.read.parquet(RESULTS + "/site_scores").cache()

map_rows = sites.join(site_scores.filter(F.col("pollutant") == "all").select("id", "central_rank", "sentinel_rank"),
                      "id", "left").orderBy("id").collect()
east = max(r["longitude"] for r in map_rows)
lon_min = min(r["longitude"] for r in map_rows) - 0.25
lon_max = east + 2.55
lat_min = min(r["latitude"] for r in map_rows) - 0.15
lat_max = max(r["latitude"] for r in map_rows) + 0.15
arrows = one_way_top.limit(20).collect()


def in_zoom(lon, lat):
    return ZOOM[0] <= lon <= ZOOM[1] and ZOOM[2] <= lat <= ZOOM[3]


def draw_sites(ax, largest):
    for region in REGIONS:
        members = [r for r in map_rows if r["region"] == region and r["sentinel_rank"] is not None]
        ax.scatter([r["longitude"] for r in members], [r["latitude"] for r in members],
                   s=[point_size(r["sentinel_rank"], largest) for r in members], color=REGION_COLORS[region],
                   edgecolor="white", linewidth=0.5, alpha=0.9, zorder=3)
    outside = [r for r in map_rows if r["sentinel_rank"] is None]
    ax.scatter([r["longitude"] for r in outside], [r["latitude"] for r in outside],
               marker="x", s=12, color="#b0b0b0", linewidth=0.8, zorder=2)
    for r in map_rows:
        if r["id"] in top_central:
            ring = (math.sqrt(point_size(r["sentinel_rank"], largest)) + 5) ** 2
            ax.scatter([r["longitude"]], [r["latitude"]], s=ring, facecolor="none", edgecolor="#191919",
                       linewidth=1.0, zorder=4)


def draw_arrows(ax):
    for r in arrows:
        ax.add_patch(FancyArrowPatch((r["dst_lon"], r["dst_lat"]), (r["src_lon"], r["src_lat"]),
                                     arrowstyle="-|>", mutation_scale=7, color=COLORS[r["pollutant"]],
                                     linewidth=0.8, alpha=0.8, shrinkA=3, shrinkB=3, zorder=2))


fig, ax = plt.subplots(figsize=(7.2, 4.4))
largest = max(r["sentinel_rank"] for r in map_rows if r["sentinel_rank"] is not None)
smallest = min(r["sentinel_rank"] for r in map_rows if r["sentinel_rank"] is not None)
inset = ax.inset_axes([east + 0.45, lat_min + 0.1, 1.9, 1.3], transform=ax.transData)
labels = []
obstacles = []
for target in [ax, inset]:
    draw_arrows(target)
    draw_sites(target, largest)
for r in map_rows:
    size = point_size(r["sentinel_rank"], largest) if r["sentinel_rank"] is not None else 12
    if r["id"] in top_central:
        size = (math.sqrt(size) + 5) ** 2
    obstacles.append((ax, r["longitude"], r["latitude"], size))
    if in_zoom(r["longitude"], r["latitude"]):
        obstacles.append((inset, r["longitude"], r["latitude"], size))
for site_ids, style in [(top_sentinels, BOLD), (top_central, ITALIC)]:
    for site in site_ids:
        r = names[site]
        target = inset if in_zoom(r["longitude"], r["latitude"]) else ax
        labels.append((target, label_of(site), r["longitude"], r["latitude"], style))
note = ax.text(lon_max - 0.08, lat_max - 0.06, "bold: top 5 sentinel stations\nitalic + black ring: top 5 central stations",
               ha="right", va="top", fontsize=7, color="#191919",
               bbox=dict(facecolor="white", edgecolor="#cccccc", pad=2))
ax.set_xlim(lon_min, lon_max)
ax.set_ylim(lat_min, lat_max)
ax.set_aspect(ASPECT)
ax.set_xlabel("Longitude (°)")
ax.set_ylabel("Latitude (°)")
ax.set_title("Sentinel score (point size) and central stations (black ring)\n"
             "arrows: 20 one-way edges with the largest lift, from the station that rises first")
ax.grid(alpha=0.3)
ax.set_axisbelow(True)
inset.set_xlim(ZOOM[0], ZOOM[1])
inset.set_ylim(ZOOM[2], ZOOM[3])
inset.set_aspect(ASPECT)
inset.tick_params(labelsize=6)
inset.set_title("Paris and inner suburbs", fontsize=7)
ax.indicate_inset_zoom(inset, edgecolor="#555555")
region_handles = [plt.Line2D([], [], marker="o", color="none", markerfacecolor=REGION_COLORS[region],
                             markeredgecolor="white", markersize=6, label=region) for region in REGIONS]
region_handles.append(plt.Line2D([], [], marker="x", color="#b0b0b0", linestyle="none", markersize=5,
                                 label="not in the follows graph"))
size_handles = [plt.scatter([], [], s=point_size(value, largest), color="#cccccc", edgecolor="#888888",
                            label="%.2f" % value) for value in [largest, (largest + smallest) / 2, smallest]]
size_handles.append(plt.Line2D([], [], marker="o", color="none", markerfacecolor="none", markeredgecolor="#191919",
                               markersize=8, label="top 5 central"))
legends = [ax.legend(handles=region_handles, title="Region", loc="upper center", bbox_to_anchor=(0.5, -0.17),
                     ncol=5, fontsize=7, title_fontsize=7, frameon=False, columnspacing=1.2, handletextpad=0.3)]
ax.add_artist(legends[-1])
legends.append(ax.legend(handles=size_handles, title="Sentinel score (point size)", loc="upper left",
                         bbox_to_anchor=(0.02, -0.33), ncol=4, fontsize=7, title_fontsize=7, frameon=False,
                         columnspacing=1.2, handletextpad=0.3))
ax.add_artist(legends[-1])
legends.append(ax.legend(handles=[plt.Line2D([], [], color=COLORS[p], linewidth=1.2, label=p) for p in POLLUTANTS],
                         title="One-way edge (arrow colour)", loc="upper right", bbox_to_anchor=(0.98, -0.33),
                         ncol=3, fontsize=7, title_fontsize=7, frameon=False, columnspacing=1.2, handlelength=1.5))
plt.tight_layout()
fig.canvas.draw()
place_labels(fig, labels, obstacles, [note.get_bbox_patch()])
plt.savefig(FIGURES + "/part3_fig2_map.png", dpi=200, bbox_inches="tight", bbox_extra_artists=legends)
plt.close()

distance_rows = distance_table.collect()
fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.0))
ax = axes[0]
for p in POLLUTANTS:
    points = [r for r in located_rows if r["pollutant"] == p]
    ax.scatter([max(r["distance_km"], 0.3) for r in points], [r["lift"] for r in points], s=2, alpha=0.2,
               color=COLORS[p], linewidth=0)
for p in POLLUTANTS:
    medians = [r for r in distance_rows if r["pollutant"] == p]
    ax.plot([r["median_km"] for r in medians], [r["median_lift"] for r in medians], color=COLORS[p],
            linewidth=1.4, marker="o", markersize=4, markeredgecolor="white", markeredgewidth=0.5,
            label=p + " median by class")
ax.axhline(1, color="#444444", linestyle="--", linewidth=0.8)
ax.axhline(MIN_LIFT, color="#444444", linestyle=":", linewidth=1.0)
ax.text(0.32, 1.05, "chance (lift = 1)", fontsize=7, color="#444444", va="bottom",
        bbox=dict(facecolor="white", edgecolor="none", alpha=0.8, pad=0.5))
ax.text(0.32, MIN_LIFT + 0.05, "threshold kept (lift = 2)", fontsize=7, color="#444444", va="bottom",
        bbox=dict(facecolor="white", edgecolor="none", alpha=0.8, pad=0.5))
ax.scatter([], [], s=6, color="#999999", alpha=0.6, label="one candidate edge")
ax.set_xscale("log")
ax.set_xticks([1, 10, 25, 50, 100, 200])
ax.set_xticklabels(["1", "10", "25", "50", "100", "200"])
ax.set_xlabel("Distance between the two sites (km, log scale)")
ax.set_ylabel("Lift (observed / expected)")
ax.set_title("Lift of the candidate edges (support >= 5)")
ax.legend(loc="upper right", fontsize=7, borderpad=0.4, labelspacing=0.3, handlelength=1.5)
ax.grid(alpha=0.3)
ax.set_axisbelow(True)
ax = axes[1]
for p in POLLUTANTS:
    shares = {r["distance_class"]: r["one_way_pct"] for r in distance_rows if r["pollutant"] == p}
    xs = [i for i, c in enumerate(DISTANCE_CLASSES) if shares.get(c) is not None]
    ax.plot(xs, [shares[DISTANCE_CLASSES[i]] for i in xs], color=COLORS[p], linewidth=1.4, marker="o",
            markersize=4, markeredgecolor="white", markeredgewidth=0.5, label=p)
ax.set_xticks(range(len(DISTANCE_CLASSES)))
ax.set_xticklabels(DISTANCE_CLASSES)
ax.set_ylim(0, 100)
ax.set_xlabel("Distance class (km)")
ax.set_ylabel("One-way edges (% of the edges kept)")
ax.set_title("One-way edges by distance (lift >= 2)")
ax.legend(title="Pollutant", loc="upper left", fontsize=7, title_fontsize=7)
ax.grid(alpha=0.3)
ax.set_axisbelow(True)
plt.tight_layout()
plt.savefig(FIGURES + "/part3_fig3_distance.png", dpi=200, bbox_inches="tight")
plt.close()

print("\n=== 5. Link with Part 1: are the central and sentinel stations the most polluted?")
level_rows = saved_scores.filter(F.col("pollutant").isin(POLLUTANTS)).collect()
print("Spearman correlation with the mean October-November level:")
for p in POLLUTANTS:
    rows = [r for r in level_rows if r["pollutant"] == p]
    print_spearman(p + ": central PageRank vs mean value", rows, "central_rank", "mean_value")
    print_spearman(p + ": sentinel score vs mean value", rows, "sentinel_rank", "mean_value")

print("\n=== 6. Sensitivity (min-lift x lag, min-support %d)" % MIN_SUPPORT)
grid = []
for lag, folder in LAG_GRAPHS.items():
    if not os.path.exists(folder + "/candidates"):
        print("No graph in", folder, ": run src/graph_build.py --lag", lag, "--output", folder)
        continue
    lag_vertices = spark.read.parquet(folder + "/vertices").cache()
    lag_candidates = spark.read.parquet(folder + "/candidates").cache()
    for min_lift in MIN_LIFTS:
        kept = lag_candidates.filter((F.col("support") >= MIN_SUPPORT) & (F.col("lift") >= min_lift))
        sub = GraphFrame(lag_vertices, kept).dropIsolatedVertices()
        n = sub.vertices.count()
        m = sub.edges.count()
        pairs = sub.edges.select("src", "dst").distinct().count()
        grid.append({"lag": lag, "min_lift": min_lift, "sites": n, "edges": m,
                     "density": pairs / (n * (n - 1)),
                     "reciprocal_pct": reciprocal_edges(sub).count() / m * 100,
                     "central_top": top10(sub), "sentinel_top": top10(one_way(sub)),
                     "together_groups": groups_of(together(lag_vertices, lag_candidates, min_lift))
                     .select("group").distinct().count()})
reference = [x for x in grid if x["lag"] == 2 and x["min_lift"] == MIN_LIFT]
sensitivity = []
for x in grid:
    central_overlap = len(set(x["central_top"]) & set(reference[0]["central_top"])) if reference else None
    sentinel_overlap = len(set(x["sentinel_top"]) & set(reference[0]["sentinel_top"])) if reference else None
    x["central_overlap"] = central_overlap
    x["sentinel_overlap"] = sentinel_overlap
    sensitivity.append((x["lag"], x["min_lift"], x["sites"], x["edges"], round(x["density"], 3),
                        round(x["reciprocal_pct"], 1), central_overlap, sentinel_overlap, x["together_groups"]))
sensitivity_table = spark.createDataFrame(
    sensitivity, "lag int, min_lift double, sites int, edges int, density double, reciprocal_pct double, "
                 "central_top10_overlap int, sentinel_top10_overlap int, together_groups int")
print("Overlaps: sites in common with the top 10 of the reference graph (lag 2 h, min-lift 2.0);")
print("together_groups: label propagation groups on the 'rise together' subgraph with the same min-lift.")
sensitivity_table.orderBy("lag", "min_lift").show(20)
sensitivity_table.coalesce(1).write.mode("overwrite").parquet(RESULTS + "/sensitivity")

robust = []
for site in names:
    central_settings = len([x for x in grid if site in x["central_top"]])
    sentinel_settings = len([x for x in grid if site in x["sentinel_top"]])
    if central_settings + sentinel_settings > 0:
        r = names[site]
        robust.append((site, r["station"], r["commune"], r["region"], central_settings, sentinel_settings))
robust_table = spark.createDataFrame(robust, "id string, station string, commune string, region string, "
                                             "central_settings int, sentinel_settings int")
robust_table.coalesce(1).write.mode("overwrite").parquet(RESULTS + "/robust")
print("Robust core: number of the %d settings (min-lift x lag) in which a site is in the top 10" % len(grid))
for column, title in [("central_settings", "central"), ("sentinel_settings", "sentinel")]:
    print("Top 10 %s stations in at least 6 of the %d settings:" % (title, len(grid)))
    robust_table.filter(F.col(column) >= 6).orderBy(F.desc(column), "station", "id") \
        .select("id", "station", "commune", "region", column).show(20, truncate=False)

fig, axes = plt.subplots(2, 2, figsize=(7.2, 5.0))
panels = [("density", "Density", "Density of the follows graph", (0, 1)),
          ("reciprocal_pct", "Reciprocal edges (%)", "Reciprocal edges", (0, 100)),
          ("central_overlap", "Sites in common with the reference", "Top 10 central stations", (0, 10.5)),
          ("sentinel_overlap", "Sites in common with the reference", "Top 10 sentinel stations", (0, 10.5))]
for ax, (column, ylabel, title, limits) in zip(axes.flatten(), panels):
    for lag in [2, 1, 3]:
        rows = sorted([x for x in grid if x["lag"] == lag], key=lambda x: x["min_lift"])
        if not rows:
            continue
        ax.plot([x["min_lift"] for x in rows], [x[column] for x in rows], color=LAG_COLORS[lag], linewidth=1.4,
                marker=LAG_MARKERS[lag], markersize=LAG_SIZES[lag], markeredgecolor="white", markeredgewidth=0.5,
                label="lag %d h" % lag)
    if reference and reference[0][column] is not None:
        ax.plot([MIN_LIFT], [reference[0][column]], marker="o", markersize=11, color="#191919", markeredgewidth=0.8,
                fillstyle="none", linestyle="none", label="reference (lag 2 h, lift 2)")
    ax.set_ylim(limits)
    ax.set_xticks(MIN_LIFTS)
    ax.set_xlabel("min-lift (min-support 5)")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.grid(alpha=0.3)
    ax.set_axisbelow(True)
handles, names_lags = axes[0][0].get_legend_handles_labels()
order = [names_lags.index(x) for x in ["lag 1 h", "lag 2 h", "lag 3 h", "reference (lag 2 h, lift 2)"] if x in names_lags]
axes[0][0].legend([handles[i] for i in order], [names_lags[i] for i in order], loc="upper right", fontsize=7)
plt.tight_layout()
plt.savefig(FIGURES + "/part3_fig4_sensitivity.png", dpi=200, bbox_inches="tight")
plt.close()

print("\n=== 7. Link with Part 2: do the past sentinels enter episodes first in autumn 2026?")
if os.path.exists(args.part2 + "/windows") and os.path.exists(args.part2 + "/clean"):
    windows = spark.read.parquet(args.part2 + "/windows")
    clean = spark.read.parquet(args.part2 + "/clean")
    p90 = spark.read.parquet(BASELINE + "/p90").select("site_id", "parameter", "hour", "p90")
    stream_hours = clean.withColumn("hour", F.hour(F.from_utc_timestamp("hour_start", LOCAL_TZ))) \
        .join(p90, ["site_id", "parameter", "hour"])
    daily_sites = stream_hours.withColumn("date", F.to_date(F.from_utc_timestamp("hour_start", LOCAL_TZ))) \
        .groupBy("parameter", "date").agg(F.countDistinct("site_id").alias("sites_with_data"))
    episode_windows = windows.filter("is_episode") \
        .withColumn("date", F.to_date(F.from_utc_timestamp("window_start", LOCAL_TZ)))
    daily_episodes = episode_windows.groupBy("parameter", "date") \
        .agg(F.countDistinct("site_id").alias("sites_in_episode"))
    regional_days = daily_sites.join(daily_episodes, ["parameter", "date"], "left").fillna(0, ["sites_in_episode"]) \
        .withColumn("share", F.round(F.col("sites_in_episode") / F.col("sites_with_data") * 100, 1)) \
        .filter(F.col("share") >= 50).cache()
    print("Regional days (at least 50 % of the sites with an episode window):")
    regional_days.groupBy("parameter").agg(F.count("*").alias("regional_days"),
                                           F.min("date").alias("first"), F.max("date").alias("last")) \
        .orderBy("parameter").show()

    first_windows = episode_windows.join(regional_days.select("parameter", "date"), ["parameter", "date"]) \
        .groupBy("parameter", "date", "site_id").agg(F.min("window_start").alias("first_start"))
    ranked = first_windows \
        .withColumn("rank", F.rank().over(Window.partitionBy("parameter", "date").orderBy("first_start"))) \
        .withColumn("ties", F.count("*").over(Window.partitionBy("parameter", "date", "first_start"))) \
        .withColumn("rank", F.col("rank") + (F.col("ties") - 1) / 2)
    mean_rank = ranked.groupBy(F.col("site_id").cast("string").alias("id"), F.col("parameter").alias("pollutant")) \
        .agg(F.avg("rank").alias("mean_rank"), F.count("*").alias("ranked_days"))

    order = Window.partitionBy("site_id", "parameter").orderBy("window_start")
    episodes = windows.filter("is_episode") \
        .withColumn("previous_start", F.lag("window_start").over(order)) \
        .withColumn("new_episode", F.when(F.col("previous_start").isNull()
                                          | (F.col("window_start") - F.col("previous_start")
                                             > F.expr("INTERVAL 1 HOUR")), 1).otherwise(0)) \
        .groupBy("site_id", "parameter").agg(F.sum("new_episode").alias("episodes"))
    stream_sites = stream_hours.select("site_id", "parameter").distinct()
    episode_counts = stream_sites.join(episodes, ["site_id", "parameter"], "left").fillna(0, ["episodes"]) \
        .select(F.col("site_id").cast("string").alias("id"), F.col("parameter").alias("pollutant"), "episodes")

    link = site_scores.filter(F.col("pollutant").isin(POLLUTANTS)) \
        .select("id", "pollutant", "central_rank", "sentinel_rank") \
        .join(episode_counts, ["id", "pollutant"]) \
        .join(mean_rank, ["id", "pollutant"], "left").cache()
    link_rows = link.orderBy("pollutant", "id").collect()

    print("Ranked sites per pollutant: a site is ranked on a regional day only if it has an episode window that day;")
    print("stream_sites = sites of the stream with a Part 1 baseline, graph_sites = those also in the follows graph.")
    stream_sites.groupBy(F.col("parameter").alias("pollutant")).agg(F.count("*").alias("stream_sites")) \
        .join(regional_days.groupBy(F.col("parameter").alias("pollutant")).agg(F.count("*").alias("regional_days")),
              "pollutant", "left") \
        .join(ranked.groupBy("parameter", "date").count().groupBy(F.col("parameter").alias("pollutant"))
              .agg(F.round(F.avg("count"), 1).alias("ranked_per_day")), "pollutant", "left") \
        .join(mean_rank.groupBy("pollutant").agg(F.count("*").alias("ranked_sites"),
                                                 F.round(F.avg("mean_rank"), 1).alias("mean_rank"),
                                                 F.round(F.min("mean_rank"), 1).alias("best_mean_rank"),
                                                 F.round(F.max("mean_rank"), 1).alias("worst_mean_rank")),
              "pollutant", "left") \
        .join(link.groupBy("pollutant").agg(F.count("*").alias("graph_sites"),
                                            F.count("mean_rank").alias("graph_sites_ranked")), "pollutant", "left") \
        .fillna(0, ["regional_days", "ranked_sites", "graph_sites", "graph_sites_ranked"]) \
        .withColumn("never_ranked", F.col("stream_sites") - F.col("ranked_sites")) \
        .select("pollutant", "regional_days", "stream_sites", "ranked_sites", "never_ranked", "ranked_per_day",
                "mean_rank", "best_mean_rank", "worst_mean_rank", "graph_sites", "graph_sites_ranked") \
        .orderBy("pollutant").show()
    print("Spearman correlations (negative for the rank = past sentinels enter episodes earlier in 2026):")
    rhos = {}
    for p in POLLUTANTS:
        rows = [r for r in link_rows if r["pollutant"] == p]
        rhos[(p, "mean_rank")] = print_spearman(p + ": sentinel score vs mean rank on regional days", rows,
                                                "sentinel_rank", "mean_rank")
        rhos[(p, "episodes")] = print_spearman(p + ": central PageRank vs episodes per site", rows,
                                               "central_rank", "episodes")
        print_spearman(p + ": central PageRank vs mean rank (crossed)", rows, "central_rank", "mean_rank")
        print_spearman(p + ": sentinel score vs episodes (crossed)", rows, "sentinel_rank", "episodes")
    link.join(sites, "id").coalesce(1).write.mode("overwrite").parquet(RESULTS + "/part2_link")

    fig, axes = plt.subplots(2, 3, figsize=(7.2, 4.8))
    for j, p in enumerate(POLLUTANTS):
        rows = [r for r in link_rows if r["pollutant"] == p]
        panels = [("sentinel_rank", "mean_rank", "Sentinel score, 2018-2025", "Mean rank on regional\ndays (1 = first)"),
                  ("central_rank", "episodes", "Central PageRank, 2018-2025", "Episodes per site\nin autumn 2026")]
        for i, (x_column, y_column, xlabel, ylabel) in enumerate(panels):
            ax = axes[i][j]
            points = [(r[x_column], r[y_column]) for r in rows if r[y_column] is not None]
            ax.scatter([x for x, y in points], [y for x, y in points], s=14, color=COLORS[p],
                       edgecolor="white", linewidth=0.4)
            rho = rhos[(p, y_column)]
            ax.set_title("%s (Spearman rho = %s)" % (p, "%.2f" % rho if rho is not None and not math.isnan(rho)
                                                     else "n/a"))
            ax.set_xlabel(xlabel)
            if j == 0:
                ax.set_ylabel(ylabel)
            if y_column == "episodes":
                ax.yaxis.set_major_locator(MaxNLocator(integer=True))
            ax.grid(alpha=0.3)
            ax.set_axisbelow(True)
    plt.tight_layout()
    plt.savefig(FIGURES + "/part3_fig5_part2.png", dpi=200, bbox_inches="tight")
    plt.close()
else:
    print("Part 2 outputs not found (" + args.part2 + "/windows and " + args.part2 + "/clean).")
    print("Run Part 2 first as described in the README, then run this script again for this section.")

spark.stop()
