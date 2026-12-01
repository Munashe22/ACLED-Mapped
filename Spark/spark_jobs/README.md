# Spark jobs

PySpark pipeline stages for profiling ACLED events, converting population
rasters to H3 cells, and estimating exposure. All jobs read and write S3 through
`hadoop-aws` (configured in each script) and default to `local[2]`; pass
`--master` to use a cluster.

Credentials come from an EC2 instance profile, or from `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, and optional `AWS_SESSION_TOKEN` environment variables.
Required packages: `pyspark`, `h3`, `boto3`, `rasterio`, `numpy`, `pyproj`.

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
- Explodes H3 rings around each event cell and keeps the minimum ring distance
  per cell. `--radii` 1/2/5 km map to ring steps 3/7/17 at resolution 9.
- Runs each combination of precision threshold and radius, joins exposed cells
  to population, and computes next-year population change for WorldPop. GHS
  maps years <= 2022 to the 2020 epoch and later years to 2025.
- Output columns: `source`, `iso3`, `year`, `buffer_km`, `max_geo_precision`,
  `exposed_h3_cells`, `exposed_pop_t`, `exposed_pop_t_plus_1`, and
  `pop_pct_change_1yr`.
- Writes Parquet to
  `s3a://dsan-6000-jenimu-final-bucket/derived/spark_runs/job3_exposure/source={source}/`.

## Running

```bash
spark-submit Spark/spark_jobs/job1_acled_profile.py --country Myanmar

spark-submit Spark/spark_jobs/job2_raster_to_h3.py \
  --source worldpop --countries MMR --years 2020 2021 2022 2023 2024 2025

spark-submit Spark/spark_jobs/job3_exposure.py \
  --source worldpop --country-name Myanmar --iso3 MMR

spark-submit Spark/spark_jobs/job2_raster_to_h3.py --source ghs --countries MMR
spark-submit Spark/spark_jobs/job3_exposure.py --source ghs --country-name Myanmar --iso3 MMR
```

Use `--pause-ui` to keep the Spark UI available at `http://localhost:4040`
after a job finishes. Bucket names, source URIs, driver memory, shuffle
partitions, and default years/radii are hardcoded; adjust them for other
clusters or study regions. H3 ring buffers are an approximation of kilometer
radii rather than true projected circle geometries.
