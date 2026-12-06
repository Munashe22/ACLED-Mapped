# ACLED-Mapped

## Updating Modern Conflict Exposure Estimates

ACLED-Mapped is a scalable spatial analysis of civilian exposure to fatal
armed conflict. The project reproduces and extends the methodology behind
ACLED's Conflict Exposure Calculator by joining geocoded conflict events to
high-resolution population grids.

The current implementation uses Myanmar (MMR), 2020-2025, as the first case
study. It estimates how many people live within a selected radius of fatal
conflict events each year and how those estimates change with event-location
precision, buffer radius, and population source. Expansion to the Sahel remains
planned.

> **Status:** WorldPop ingestion, demographic EDA, and three Spark jobs are
> implemented. Generated data and results live in S3 or local working
> directories and are intentionally not committed. The interactive map and
> final written comparison are still in progress.

## Research question

How much do updated and alternative population layers change estimates of
conflict exposure?

More specifically:

- How many people reside within a selected distance of fatal conflict events
  each year?
- How sensitive are those estimates to event-location precision and buffer
  size?
- How do estimates from WorldPop Global 2 compare with GHS-POP and current
  ACLED exposure figures?

## Data

The implemented analysis uses three primary inputs:

1. **ACLED events:** geocoded political violence records read from
   `s3a://dsan6000-data/acled_events.parquet`. Jobs filter to fatal events
   (`fatalities >= 1`) and compare `geo_precision <= 2` against a
   `geo_precision <= 3` sensitivity case.
2. **WorldPop Global 2 R2025A:** 100m constrained population counts, age/sex
   cohorts, and Degree of Urbanisation (DUG) L1/L2 grids. Files are discovered
   through the WorldPop API and streamed to
   `s3://dsan-6000-jenimu-final-bucket/worldpop/` by `Scripts/ingest_worldpop.py`.
3. **GHS-POP R2023A:** 2020 and 2025 epochs used as an alternative population
   layer in the H3 and exposure jobs.

Population and conflict data may be subject to access, licensing, or
redistribution restrictions. Raw datasets, credentials, virtual environments,
and generated outputs are not committed to this repository. The public project
contains code and will include aggregated results where permitted, along with
instructions for obtaining data directly from the original providers.

## Repository layout

- `Scripts/` - WorldPop discovery/ingestion and EDA scripts. See
  [`Scripts/README.md`](Scripts/README.md).
- `Spark/spark_jobs/` - PySpark pipeline stages. See
  [`Spark/spark_jobs/README.md`](Spark/spark_jobs/README.md).

## Pipeline

1. Discover WorldPop datasets and stream matching GeoTIFFs into S3
   (`Scripts/discover_worldpop.py`, `Scripts/ingest_worldpop.py`).
2. Audit annual population, vulnerable age cohorts, and DUG classes
   (`Scripts/eda_worldpop.py`, `Scripts/eda_worldpop_urban_rural.py`).
3. Measure spatial concentration and 2020-2025 pixel-level change
   (`Scripts/eda_worldpop_concentration.py`).
4. Build the HTML summary report and dashboard figure
   (`Scripts/generate_eda_report.py`).
5. Profile ACLED events and geographic precision with Spark
   (`Spark/spark_jobs/job1_acled_profile.py`).
6. Convert population rasters to H3 cell sums for WorldPop and GHS
   (`Spark/spark_jobs/job2_raster_to_h3.py`, default resolution 9).
7. Estimate exposure for 1/2/5 km buffers at precision thresholds 2 and 3
   (`Spark/spark_jobs/job3_exposure.py`). Each buffer covers the H3 cells whose
   centers lie within the radius of the event.
8. Compare WorldPop and GHS results and prepare the map/report deliverables
   (in progress).

The Spark jobs use PySpark with `hadoop-aws` for S3 access. They take the
master from `spark-submit --master`; see
[`Spark/spark_jobs/README.md`](Spark/spark_jobs/README.md) for cluster commands.

## Running the pipeline

Prerequisites: Python dependencies (`boto3`, `requests`, `rasterio`, `numpy`,
`pandas`, `matplotlib`, `h3`, `pyproj`, `pyspark`), AWS credentials from an EC2
instance profile or `AWS_*` environment variables, and access to the S3 inputs
above. Set `DRY_RUN = True` in `Scripts/ingest_worldpop.py` to preview files
before upload.

```bash
python Scripts/discover_worldpop.py
python Scripts/ingest_worldpop.py
python Scripts/eda_worldpop.py
python Scripts/eda_worldpop_urban_rural.py
python Scripts/eda_worldpop_concentration.py
python Scripts/generate_eda_report.py

spark-submit Spark/spark_jobs/job1_acled_profile.py --country Myanmar
spark-submit Spark/spark_jobs/job2_raster_to_h3.py --source worldpop --countries MMR
spark-submit Spark/spark_jobs/job3_exposure.py --source worldpop --country-name Myanmar --iso3 MMR
```

Bucket names, source URIs, country/year defaults, and radii are currently
hardcoded in the scripts; move them to CLI arguments or environment variables
before broader reuse.

## Outputs and deliverables

Currently produced:

- EDA CSVs, figures, and an HTML report, mostly under
  `s3://dsan-6000-jenimu-final-bucket/derived/worldpop_eda/`.
  `Scripts/eda_worldpop.py` writes two summary CSVs locally for
  `generate_eda_report.py` to read.
- ACLED profile Parquet under `derived/spark_runs/job1_profile/`.
- H3 population Parquet under `derived/spark_runs/pop_h3_res9/`, partitioned by
  `iso3` and `year`.
- Exposure estimates under `derived/spark_runs/job3_exposure/`, broken out by
  population source, year, buffer radius, and precision threshold.

Still planned:

- An interactive map that can be filtered by year and region.
- Tables comparing exposure estimates across population layers.
- A validation comparison with ACLED's published figures.
- A report on runtime, scaling behavior, raster and region sizes, and
  spatial-processing tradeoffs.

## Implementation notes

The DUG grids use `ESRI:54009` while the WorldPop grids use `EPSG:4326`;
`eda_worldpop_urban_rural.py` aligns them with nearest-neighbor reprojection.
A cell counts as exposed when its center lies within the buffer radius
(great-circle distance from the event), so buffer edges are accurate to about
half an H3 cell (roughly 0.2 km at resolution 9). The exposure
job also carries next-year population for WorldPop to estimate one-year change
within exposed cells; GHS uses 2020/2025 epochs instead.

## Project team

- Nikhil Patla
- Munashe Mhlanga
- Jeffrey Pinarchick

## Current status

- Complete: WorldPop ingestion/EDA scripts and three Spark jobs.
- In progress: WorldPop/GHS comparison, interactive map, validation, and
  scaling report.
