import argparse
import os
import time
import h3
from pyspark.sql import SparkSession, functions as F, types as T

DEFAULT_ACLED_URI = "s3a://dsan6000-data/acled_events.parquet"
BUCKET = "dsan-6000-jenimu-final-bucket"


def cells_within_km(lat: float, lon: float, res: int, max_km: float):
    """Return (cell, distance_km) for every H3 cell whose center lies within max_km of the point.

    Grows outward one ring at a time and stops once an entire ring lies beyond max_km, so the
    footprint is a true great-circle radius around the event's own coordinates rather than an
    approximation from a fixed number of rings (which overshoots because H3 cell size varies).
    """
    point = (lat, lon)
    origin = h3.latlng_to_cell(lat, lon, res)
    out = []
    k = 0
    while True:
        ring_min = float("inf")
        for cell in h3.grid_ring(origin, k):
            d = h3.great_circle_distance(point, h3.cell_to_latlng(cell), unit="km")
            ring_min = min(ring_min, d)
            if d <= max_km:
                out.append((cell, d))
        if k >= 1 and ring_min > max_km:
            return out
        k += 1


def get_spark(app_name: str, master: str | None = None, shuffle_partitions: int = 32):
    b = (
        SparkSession.builder.appName(app_name)
        # hadoop-aws must match the Hadoop bundled with Spark (3.4.2 for Spark 4.1.2);
        # it pulls in the AWS SDK v2 bundle it needs.
        .config("spark.jars.packages", os.environ.get("HADOOP_AWS_PACKAGE", "org.apache.hadoop:hadoop-aws:3.4.2"))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    # Only override the master when asked; otherwise spark-submit's --master applies
    # (local[*] when the script is run with plain python).
    if master:
        b = b.master(master)
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        provider = (
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
            if os.environ.get("AWS_SESSION_TOKEN")
            else "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        )
        b = b.config("spark.hadoop.fs.s3a.aws.credentials.provider", provider)
        for k, hk in [
            ("AWS_ACCESS_KEY_ID", "spark.hadoop.fs.s3a.access.key"),
            ("AWS_SECRET_ACCESS_KEY", "spark.hadoop.fs.s3a.secret.key"),
            ("AWS_SESSION_TOKEN", "spark.hadoop.fs.s3a.session.token"),
        ]:
            if os.environ.get(k):
                b = b.config(hk, os.environ[k]).config(f"spark.executorEnv.{k}", os.environ[k])
    else:
        b = b.config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.auth.IAMInstanceCredentialsProvider",
        )
    return b.getOrCreate()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--acled-uri", default=DEFAULT_ACLED_URI)
    p.add_argument("--source", choices=["worldpop", "ghs"], default="worldpop")
    p.add_argument("--country-name", default="Myanmar")
    p.add_argument("--iso3", default="MMR")
    p.add_argument("--years", nargs="+", type=int, default=[2020, 2021, 2022, 2023, 2024, 2025])
    p.add_argument("--radii", nargs="+", type=float, default=[1, 2, 5], help="Buffer radii in km")
    p.add_argument("--precisions", nargs="+", type=int, default=[2, 3], help="Max geo_precision thresholds to compare")
    p.add_argument("--min-fatalities", type=int, default=1, help="1 = fatal events only per proposal")
    p.add_argument("--res", type=int, default=9)
    p.add_argument("--master", default=None, help="Override spark-submit's --master (e.g. spark://host:7077)")
    p.add_argument("--shuffle-partitions", type=int, default=32)
    p.add_argument("--pause-ui", action="store_true")
    args = p.parse_args()

    for r in args.radii:
        if r <= 0:
            raise ValueError(f"Radius must be positive, got {r} km")

    t0 = time.time()
    spark = get_spark(f"Job3-Exposure-{args.source}", args.master, args.shuffle_partitions)
    master = spark.sparkContext.master
    res = args.res
    max_km = max(args.radii)
    max_prec = max(args.precisions)

    cell_dist_schema = T.ArrayType(
        T.StructType([
            T.StructField("cell", T.StringType(), False),
            T.StructField("dist_km", T.DoubleType(), False),
        ])
    )

    @F.udf(cell_dist_schema)
    def cover_dist_udf(lat, lon):
        if lat is None or lon is None:
            return []
        return cells_within_km(float(lat), float(lon), res, max_km)

    # 1. Filter fatal conflict events up to max_prec once, expand each to cells within the largest radius
    ev_cells = (
        spark.read.parquet(args.acled_uri)
        .filter(
            (F.col("country") == args.country_name)
            & (F.col("fatalities") >= args.min_fatalities)
            & (F.col("geo_precision") <= max_prec)
            & (F.col("year").isin(args.years))
        )
        .select("year", "geo_precision", F.explode(cover_dist_udf("latitude", "longitude")).alias("cd"))
        .groupBy("year", "geo_precision", F.col("cd.cell").alias("cell"))
        .agg(F.min("cd.dist_km").alias("dist_km"))
        .cache()
    )
    print(f"Materialized {ev_cells.count()} deduplicated conflict cells", flush=True)

    # 2. Load population H3 table (include year+1 if available for next-year trajectory)
    pop_years = sorted(set(args.years + [y + 1 for y in args.years]))
    pop_uri = f"s3a://{BUCKET}/derived/spark_runs/pop_h3_res{res}/source={args.source}/"
    pop = (
        spark.read.parquet(pop_uri)
        .filter((F.col("iso3") == args.iso3) & (F.col("year").isin(pop_years)))
        .select(F.col("year").alias("pop_year"), "cell", "pop")
        .cache()
    )

    pop_next = pop.select(
        (F.col("pop_year") - 1).alias("pop_year"),
        "cell",
        F.col("pop").alias("pop_t_plus_1"),
    )

    results = []
    for prec in args.precisions:
        for r_km in args.radii:
            distinct_cells = (
                ev_cells.filter((F.col("geo_precision") <= prec) & (F.col("dist_km") <= r_km))
                .select("year", "cell")
                .distinct()
            )

            # Map GHSL 5-year epochs cleanly if source == ghs
            if args.source == "ghs":
                distinct_cells = distinct_cells.withColumn(
                    "pop_year", F.when(F.col("year") <= 2022, F.lit(2020)).otherwise(F.lit(2025))
                )
            else:
                distinct_cells = distinct_cells.withColumn("pop_year", F.col("year"))

            joined = distinct_cells.join(pop, ["pop_year", "cell"], "inner")
            if args.source == "worldpop":
                joined = joined.join(pop_next, ["pop_year", "cell"], "left")
            else:
                joined = joined.withColumn("pop_t_plus_1", F.lit(None).cast("double"))

            exp_df = (
                joined.groupBy("year")
                .agg(
                    F.count("cell").alias("exposed_h3_cells"),
                    F.round(F.sum("pop"), 0).alias("exposed_pop_t"),
                    F.round(F.sum("pop_t_plus_1"), 0).alias("exposed_pop_t_plus_1"),
                )
                .withColumn(
                    "pop_pct_change_1yr",
                    F.round(((F.col("exposed_pop_t_plus_1") - F.col("exposed_pop_t")) / F.col("exposed_pop_t")) * 100, 2),
                )
                .withColumn("source", F.lit(args.source))
                .withColumn("iso3", F.lit(args.iso3))
                .withColumn("buffer_km", F.lit(float(r_km)))
                .withColumn("max_geo_precision", F.lit(prec))
            )
            results.append(exp_df)

    final_df = results[0]
    for df_next in results[1:]:
        final_df = final_df.unionByName(df_next)

    final_df = final_df.select(
        "source",
        "iso3",
        "year",
        "buffer_km",
        "max_geo_precision",
        "exposed_h3_cells",
        "exposed_pop_t",
        "exposed_pop_t_plus_1",
        "pop_pct_change_1yr",
    ).orderBy("max_geo_precision", "buffer_km", "year")

    out_uri = f"s3a://{BUCKET}/derived/spark_runs/job3_exposure/source={args.source}/"
    final_df.write.mode("overwrite").parquet(out_uri)

    elapsed = time.time() - t0
    print(
        f"[JOB 3] source={args.source} | master={master} | years={args.years} | radii={args.radii} | prec={args.precisions} | wall_time={elapsed:.2f}s",
        flush=True,
    )
    final_df.show(60, truncate=False)

    ev_cells.unpersist()
    pop.unpersist()
    if args.pause_ui:
        input("Spark UI active at http://localhost:4040 — press Enter to stop...")
    spark.stop()


if __name__ == "__main__":
    main()
