# Functions used by both graph notebooks.
from graphframes import GraphFrame
from pyspark.sql import functions as F


def count_pairs(records, max_lag):
    """One row per pair src -> dst: how many times src was first, and how many times dst was first (reverse)."""
    pairs = records.filter(F.col("lag_hours") <= max_lag).groupBy("src", "dst").agg(
        F.count("*").alias("weight"),
        F.sum((F.col("parameter") == "no2").cast("int")).alias("no2"),
        F.sum((F.col("parameter") == "pm10").cast("int")).alias("pm10"),
        F.sum((F.col("parameter") == "pm25").cast("int")).alias("pm25"),
        F.sum((F.col("parameter") == "o3").cast("int")).alias("o3"))
    reverse = pairs.select(F.col("src").alias("dst"), F.col("dst").alias("src"), F.col("weight").alias("reverse"))
    return pairs.join(reverse, ["src", "dst"], "left").fillna(0, ["reverse"]) \
        .withColumn("z", (F.col("weight") - F.col("reverse")) / F.sqrt(F.col("weight") + F.col("reverse")))


def strong_edges(pairs, min_weight=5, min_z=1.96):
    """Keeps src -> dst only if src leads often enough, and clearly more often than dst."""
    return pairs.filter((F.col("weight") >= min_weight) & (F.col("z") > min_z))


def overlap_pairs(station_days):
    """One row per pair of stations (src < dst) and pollutant, over the days when both have data for it:
    shared = days when both had an episode, either = days when at least one had, overlap = shared / either."""
    a = station_days.select(F.col("id").alias("src"), "parameter", "day", F.col("episode").alias("a"))
    b = station_days.select(F.col("id").alias("dst"), "parameter", "day", F.col("episode").alias("b"))
    return a.join(b, ["parameter", "day"]).filter("src < dst") \
        .groupBy("src", "dst", "parameter").agg(F.sum(F.col("a") * F.col("b")).alias("shared"),
                                                F.sum(F.greatest("a", "b")).alias("either")) \
        .filter("either > 0").withColumn("overlap", F.col("shared") / F.col("either"))


def both_ways(edges):
    """An undirected edge is stored once (src < dst). GraphFrames edges are directed, so add the other direction."""
    back = edges.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "overlap")
    return edges.select("src", "dst", "overlap").unionByName(back)


def find_groups(vertices, edges, max_iter=10):
    """Label propagation: each station takes the most common label of its neighbours.
    It ignores weights too, so an edge is repeated 10 x overlap times."""
    repeated = edges.withColumn("copy", F.explode(F.sequence(F.lit(1), F.round(F.col("overlap") * 10).cast("int"))))
    return GraphFrame(vertices.select("id"), repeated.select("src", "dst")).labelPropagation(maxIter=max_iter) \
        .withColumnRenamed("label", "group")


def rank_leaders(vertices, edges, weighted=True):
    """PageRank on the reversed edges: each follower gives its score to the stations that lead it.
    GraphFrames ignores edge weights, so an edge of weight 12 is repeated 12 times."""
    reversed_edges = edges.select(F.col("dst").alias("src"), F.col("src").alias("dst"), "weight")
    if weighted:
        reversed_edges = reversed_edges.withColumn("copy", F.explode(F.sequence(F.lit(1), F.col("weight").cast("int"))))
    graph = GraphFrame(vertices, reversed_edges.select("src", "dst"))
    return graph.pageRank(resetProbability=0.15, maxIter=20).vertices
