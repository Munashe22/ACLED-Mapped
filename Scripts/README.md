# Scripts

Plain-Python WorldPop discovery, ingestion, and EDA scripts for the Myanmar
(MMR) 2020-2025 case study. They use `boto3` and `rasterio` to read/write
`s3://dsan-6000-jenimu-final-bucket/` directly; no data files are stored in git.

## Scripts

| Script | Purpose | Outputs |
| --- | --- | --- |
| `discover_worldpop.py` | Lists WorldPop API projects and sub-datasets matching population, age/sex, urban, and degree-of-urbanisation keywords. | Stdout only. |
| `ingest_worldpop.py` | Streams matching GeoTIFFs from WorldPop API URLs into `worldpop/<category>/iso3=MMR/year=.../`. Skips keys already in S3. | S3 GeoTIFFs; set `DRY_RUN = True` to preview. |
| `eda_worldpop.py` | Reads population and age/sex rasters via `/vsis3/`; summarizes totals, under-5 and 65+ cohorts, and DUG L1 class counts. | Local `mmr_worldpop_eda_summary.csv` and `mmr_dug_eda_summary.csv`. |
| `eda_worldpop_urban_rural.py` | Aligns DUG L1/L2 grids to the 100m population grid and stratifies population and vulnerable cohorts by settlement class. | Local CSV/PNG plus uploads to `derived/worldpop_eda/`. |
| `eda_worldpop_concentration.py` | Computes Gini, Lorenz curves, top 1/5/10% cell shares, and 2020-2025 pixel-level population change. | Local CSV/PNG plus uploads to `derived/worldpop_eda/`. |
| `generate_eda_report.py` | Builds a three-panel dashboard figure and self-contained HTML report from the two summary CSVs from `eda_worldpop.py`. | Local PNG/HTML plus uploads to `derived/worldpop_eda/` when `UPLOAD_TO_S3 = True`. |
| `plot_exposure_sensitivity.py` | Plots annual percentage differences in exposure estimates across buffer radii and precision thresholds, relative to a configurable baseline. | Local heatmap PNG and percentage-difference CSV. |

## Run order

```bash
uv run python Scripts/discover_worldpop.py
uv run python Scripts/ingest_worldpop.py
uv run python Scripts/eda_worldpop.py
uv run python Scripts/eda_worldpop_urban_rural.py
uv run python Scripts/eda_worldpop_concentration.py
uv run python Scripts/generate_eda_report.py
```

Run `eda_worldpop.py` before `generate_eda_report.py`; the report reads the
summary CSVs it writes locally.

After running Spark Job 3, generate a small-multiples sensitivity heatmap from
its S3 Parquet output:

```bash
uv run python Scripts/plot_exposure_sensitivity.py
```

By default, this compares `exposed_pop_t` against each year's 1 km,
`max_geo_precision=2` estimate and reads the WorldPop output. `--input` accepts
a local or S3 CSV/Parquet path; use `--baseline-buffer`, `--baseline-precision`,
or `--metric` to change the comparison. Its PNG and CSV default to the `imgs/`
folder; `--output` can select another location. Missing or zero baselines are
reported as errors rather than producing misleading percentages.

## Configuration

Bucket names, ISO3 codes, years, age tags, output prefixes, and upload flags are
hardcoded near the top of each script. AWS credentials come from an EC2 instance
profile or `AWS_*` environment variables via `boto3`. Required packages:
`requests`, `boto3`, `rasterio`, `numpy`, `pandas`, `matplotlib`, and
`pyarrow` (for the exposure sensitivity report).

The DUG rasters are in `ESRI:54009` at 1km, while population rasters are in
`EPSG:4326` at 100m; `eda_worldpop_urban_rural.py` reprojects DUG to the
population grid with nearest-neighbor resampling before stratification.
