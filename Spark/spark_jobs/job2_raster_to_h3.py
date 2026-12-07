import argparse
import os
import pathlib
import threading
import time
import boto3
import h3
import numpy as np
import rasterio
from pyproj import Transformer
from pyspark.sql import SparkSession, functions as F
from rasterio.windows import Window

BUCKET = "dsan-6000-jenimu-final-bucket"
CACHE_DIR = pathlib.Path("/tmp/raster_cache")


def get_local_raster(s3_key: str) -> pathlib.Path:
    """Download S3 GeoTIFF once per executor/driver node and reuse across tiles."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    local_path = CACHE_DIR / s3_key.replace("/", "_")
    if not local_path.exists():
        tmp_path = CACHE_DIR / f"{local_path.name}.{os.getpid()}.{threading.get_ident()}.tmp"
        s3 = boto3.client("s3")
        s3.download_file(BUCKET, s3_key, str(tmp_path))
        os.replace(tmp_path, local_path)  # atomic move prevents partial reads
    return local_path


def build_s3_key(source: str, iso3: str, year: int) -> str:
    iso_lower = iso3.lower()
    if source == "worldpop":
        return f"worldpop/pop_counts/iso3={iso3}/year={year}/{iso_lower}_pop_{year}_CN_100m_R2025A_v1.tif"
    if source == "ghs":
        if year == 2030:
            return f"derived/ghs/{iso_lower}_ghs_2030.tif"
        return f"derived/ghs/{iso_lower}_ghs_e{year}_r2023a.tif"
    raise ValueError(f"Unsupported source: {source}")


def tile_to_h3_cells(args):
    s3_key, source, iso3, year, col_off, row_off, w, h, res = args
    from collections import defaultdict

    local_tif = get_local_raster(s3_key)
    out = defaultdict(float)
    with rasterio.open(local_tif) as src:
        arr = src.read(1, window=Window(col_off, row_off, w, h))
        nd = src.nodata
        valid = (arr > 0) & np.isfinite(arr) if nd is None else (arr > 0) & (arr != nd) & np.isfinite(arr)
        rows, cols = np.nonzero(valid)
        if rows.size == 0:
            return []

        xs, ys = src.xy(rows + row_off, cols + col_off)
        if src.crs and src.crs.to_epsg() != 4326:
            transformer = Transformer.from_crs(src.crs, "EPSG:4326", always_xy=True)
            lons, lats = transformer.transform(xs, ys)
        else:
            lons, lats = xs, ys

        for lat, lon, val in zip(lats, lons, arr[rows, cols]):
            if -90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0:
                out[h3.latlng_to_cell(float(lat), float(lon), res)] += float(val)

    return [(source, iso3, int(year), cell, pop) for cell, pop in out.items()]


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
    p.add_argument("--source", choices=["worldpop", "ghs"], default="worldpop")
    p.add_argument("--countries", nargs="+", default=["MMR"])
    p.add_argument("--years", nargs="+", type=int, default=None)
    p.add_argument("--res", type=int, default=9)
    p.add_argument("--tile-size", type=int, default=2048)
    p.add_argument("--master", default=None, help="Override spark-submit's --master (e.g. spark://host:7077)")
    p.add_argument("--shuffle-partitions", type=int, default=32)
    p.add_argument("--pause-ui", action="store_true")
    args = p.parse_args()

    years = args.years or ([2020, 2025] if args.source == "ghs" else [2020, 2021, 2022, 2023, 2024, 2025])

    t0 = time.time()
    spark = get_spark(f"Job2-{args.source}-to-H3", args.master, args.shuffle_partitions)
    master = spark.sparkContext.master

    tiles = []
    for iso3 in args.countries:
        for yr in years:
            key = build_s3_key(args.source, iso3, yr)
            local_tif = get_local_raster(key)
            with rasterio.open(local_tif) as src:
                w_tot, h_tot = src.width, src.height
            for r in range(0, h_tot, args.tile_size):
                for c in range(0, w_tot, args.tile_size):
                    tiles.append((key, args.source, iso3, yr, c, r, min(args.tile_size, w_tot - c), min(args.tile_size, h_tot - r), args.res))

    print(f"[JOB 2] source={args.source} | years={years} | tiles={len(tiles)} | master={master}", flush=True)
    df_h3 = (
        spark.sparkContext.parallelize(tiles, numSlices=len(tiles))
        .flatMap(tile_to_h3_cells)
        .toDF(["source", "iso3", "year", "cell", "pop"])
        .groupBy("source", "iso3", "year", "cell")
        .agg(F.sum("pop").alias("pop"))
    )

    out_uri = f"s3a://{BUCKET}/derived/spark_runs/pop_h3_res{args.res}/source={args.source}/"
    df_h3.write.mode("overwrite").partitionBy("iso3", "year").parquet(out_uri)

    elapsed = time.time() - t0
    print(f"[JOB 2] source={args.source} | master={master} | wall_time={elapsed:.2f}s -> {out_uri}", flush=True)

    spark.read.parquet(out_uri).groupBy("iso3", "year").agg(
        F.count("cell").alias("h3_cells"),
        F.round(F.sum("pop"), 0).alias("total_pop"),
    ).orderBy("iso3", "year").show()

    if args.pause_ui:
        input("Spark UI active at http://localhost:4040 — press Enter to stop...")
    spark.stop()


if __name__ == "__main__":
    main()