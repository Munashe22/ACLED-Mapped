# Spark jobs

PySpark pipeline stages for profiling ACLED events, converting population
rasters to H3 cells, and estimating exposure. All jobs read and write S3 through
`hadoop-aws`. They take the master from `spark-submit --master` (`local[*]` when
run with plain `python`); each job's own `--master` flag overrides that if given.
`--shuffle-partitions` (default 32) sets `spark.sql.shuffle.partitions`.

Credentials come from an EC2 instance profile, or from `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN` environment variables.
Required packages: `pyspark`, `h3`, `boto3`, `rasterio`, `numpy`, `pyproj`.
Jobs 2 and 3 run `h3`, `rasterio`, `pyproj`, `numpy`, and `boto3` inside the
executors, so install them on every worker with the same Python version as the
driver.

## Job 1 - ACLED profile

`job1_acled_profile.py`

- Input: `--acled-uri`, default `s3a://dsan6000-data/acled_events.parquet`.
- Optional `--country` filters to one country; leaving it blank profiles the
  full global dataset.
- Aggregates events and fatalities by `year`/`event_type`, plus the distribution
  of `geo_precision`.
- Writes Parquet to
  `s3a://dsan-6000-jenimu-final-bucket/derived/spark_runs/job1_profile/{tag}/`,
  where `tag` is the lowercase country name or `global`.

## Job 2 - raster to H3

`job2_raster_to_h3.py`

- `--source worldpop|ghs`, `--countries MMR ...`, optional `--years`, `--res`
  (default 9), and `--tile-size` (default 2048).
- Downloads each GeoTIFF once into `/tmp/raster_cache` on the driver/executors,
  processes raster windows in parallel, maps populated cells to H3 indices, and
  sums population per cell.
- Handles WorldPop R2025A 100m counts and GHS-POP R2023A epochs; non-WGS84
  rasters are transformed to `EPSG:4326` before H3 indexing.
- Writes partitioned Parquet to
  `s3a://dsan-6000-jenimu-final-bucket/derived/spark_runs/pop_h3_res{res}/source={source}/`,
  partitioned by `iso3` and `year`.

Run this before Job 3 for each population source you want to compare.

## Job 3 - exposure

`job3_exposure.py`

- Reads the ACLED Parquet and the Job 2 H3 population table.
- Filters to `--country-name`, `fatalities >= --min-fatalities` (default 1),
  `geo_precision <= max(--precisions)` and years in `--years`.
- Expands each event to every H3 cell whose center lies within the largest
  radius of the event's coordinates (great-circle distance), keeping the minimum
  distance per cell. `--radii` takes any positive radii in km (default 1 2 5).
- Runs each combination of precision threshold and radius, joins exposed cells
  to population, and computes next-year population change for WorldPop. GHS
  maps years <= 2022 to the 2020 epoch and later years to 2025.
- Output columns: `source`, `iso3`, `year`, `buffer_km`, `max_geo_precision`,
  `exposed_h3_cells`, `exposed_pop_t`, `exposed_pop_t_plus_1`, and
  `pop_pct_change_1yr`.
- Writes Parquet to
  `s3a://dsan-6000-jenimu-final-bucket/derived/spark_runs/job3_exposure/source={source}/`.

## Running

Pass the master, packages, and driver memory on the `spark-submit` command
line. The driver JVM is already running when the script's own configuration is
read, so `--driver-memory` only works there, and the in-script
`spark.jars.packages` setting is only reliable when a job is launched with plain
`python`. The cluster runs Spark 4.1.2, which bundles Hadoop 3.4.2, so the jobs
use `hadoop-aws:3.4.2` (it pulls in the AWS SDK v2 bundle itself). On a
different Spark build, check `ls $SPARK_HOME/jars | grep hadoop-client` and set
`HADOOP_AWS_PACKAGE` (and `--packages`) to the matching version. Spark 4 needs
Java 17 or newer on every node.

```bash
SUBMIT="spark-submit --master spark://<master-ip>:7077 --driver-memory 4g \
  --packages org.apache.hadoop:hadoop-aws:3.4.2"

$SUBMIT Spark/spark_jobs/job1_acled_profile.py --country ""   # full global ACLED
$SUBMIT Spark/spark_jobs/job1_acled_profile.py --country Myanmar

$SUBMIT Spark/spark_jobs/job2_raster_to_h3.py \
  --source worldpop --countries MMR --years 2020 2021 2022 2023 2024 2025
$SUBMIT Spark/spark_jobs/job3_exposure.py \
  --source worldpop --country-name Myanmar --iso3 MMR

$SUBMIT Spark/spark_jobs/job2_raster_to_h3.py --source ghs --countries MMR
$SUBMIT Spark/spark_jobs/job3_exposure.py --source ghs --country-name Myanmar --iso3 MMR
```

For the scaling report, rerun a job with `--total-executor-cores` capped at one,
two, and four workers' worth of cores, and keep the `[JOB N] ... wall_time=`
line each job prints. Add `--conf spark.eventLog.enabled=true` to keep stage
details for the Spark history server.

Use `--pause-ui` to keep the Spark UI available on port 4040 of the driver after
a job finishes. Bucket names, source URIs, and default years are hardcoded;
adjust them for other study regions. A cell counts as exposed when its center
lies within the radius, so buffer edges are accurate to about half a cell
(roughly 0.2 km at resolution 9).
