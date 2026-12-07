import argparse
import os
import time
from pyspark.sql import SparkSession, functions as F

DEFAULT_ACLED_URI = "s3a://dsan6000-data/acled_events.parquet"
OUT_BUCKET = "dsan-6000-jenimu-final-bucket"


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
    p.add_argument("--master", default=None, help="Override spark-submit's --master (e.g. spark://host:7077)")
    p.add_argument("--shuffle-partitions", type=int, default=32)
    p.add_argument("--country", default="", help="Leave blank for full global ACLED dataset, or e.g. 'Myanmar'")
    p.add_argument("--pause-ui", action="store_true")
    args = p.parse_args()

    t0 = time.time()
    spark = get_spark("Job1-ACLED-Profile", args.master, args.shuffle_partitions)
    master = spark.sparkContext.master

    df = spark.read.parquet(args.acled_uri)
    if args.country:
        df = df.filter(F.col("country") == args.country)

    total_rows = df.count()

    # Aggregation 1: Events & fatalities by year and event_type
    by_year_type = (
        df.groupBy("year", "event_type")
        .agg(F.count("*").alias("events"), F.sum("fatalities").alias("fatalities"))
        .orderBy("year", F.desc("events"))
    )

    # Aggregation 2: Geo-precision distribution (validates geo_precision <= 2 filter)
    by_precision = (
        df.groupBy("geo_precision")
        .agg(F.count("*").alias("events"))
        .orderBy("geo_precision")
    )

    tag = args.country.lower() if args.country else "global"
    out_base = f"s3a://{OUT_BUCKET}/derived/spark_runs/job1_profile/{tag}"
    by_year_type.write.mode("overwrite").parquet(f"{out_base}/by_year_type/")
    by_precision.write.mode("overwrite").parquet(f"{out_base}/by_precision/")

    elapsed = time.time() - t0
    print(f"[JOB 1] master={master} | scope={tag} | rows={total_rows:,} | wall_time={elapsed:.2f}s", flush=True)
    by_year_type.show(15, truncate=False)
    by_precision.show(10, truncate=False)

    if args.pause_ui:
        input("Spark UI active at http://localhost:4040 — press Enter to stop...")
    spark.stop()


if __name__ == "__main__":
    main()