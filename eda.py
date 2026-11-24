# %% [markdown]
# # Myanmar EDA: ACLED conflict events, WorldPop, and GHS-POP
#
# Three sources:
#
# | Source | Location | Native grid |
# |---|---|---|
# | ACLED events (global) | `s3://dsan6000-data/acled_events.parquet` | points (lat/lon) |
# | WorldPop R2025A, MMR, 2020–2025 | `s3://dsan-6000-jenimu-final-bucket/worldpop/` | 100 m, EPSG:4326 |
# | WorldPop degree of urbanisation (DUG) L1/L2 | same bucket | **1 km, Mollweide (ESRI:54009)** |
# | GHS-POP E2030 R2023A (Myanmar clip) | `.../derived/ghs/mmr_ghs_2030.tif` | 100 m, Mollweide |
#
# **Common analysis grid.** Everything is aggregated onto the DUG 1 km Mollweide grid
# (1017 × 2290 cells). It is equal-area, already covers Myanmar, and a DUG value > 0
# doubles as a national mask. Population rasters are summed into it (`Resampling.sum`),
# and ACLED points are counted into it.
#
# Memory note: the instance has ~7.6 GB of RAM. Full 100 m rasters are never loaded;
# totals are computed block by block, and the 1 km grids are produced by GDAL warping
# straight from S3.

# %%
import os
import re
import time
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import rasterio
import s3fs
from matplotlib.colors import LogNorm, TwoSlopeNorm
from pyproj import Transformer
from rasterio.warp import Resampling, reproject

# Speed up GDAL reads from S3
os.environ.setdefault("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
os.environ.setdefault("CPL_VSIL_CURL_ALLOWED_EXTENSIONS", ".tif,.ovr")
os.environ.setdefault("GDAL_CACHEMAX", "512")

try:
    display  # defined inside Jupyter / VS Code interactive
except NameError:
    display = print

pd.set_option("display.max_columns", 50)
pd.set_option("display.width", 160)
plt.rcParams.update({"figure.dpi": 110, "axes.spines.top": False, "axes.spines.right": False})

BUCKET = "dsan-6000-jenimu-final-bucket"
S3 = f"s3://{BUCKET}"
ACLED_URI = "s3://dsan6000-data/acled_events.parquet"
GHS_PATH = f"{S3}/derived/ghs/mmr_ghs_2030.tif"
YEARS = list(range(2020, 2026))

OUT = Path("eda_outputs")
OUT.mkdir(exist_ok=True)

# Key dates for annotating time series
EVENTS_OF_NOTE = {
    "2021-02-01": "Military coup",
    "2023-10-27": "Operation 1027",
    "2025-03-28": "Sagaing earthquake",
}


def wp_pop(year):
    return f"{S3}/worldpop/pop_counts/iso3=MMR/year={year}/mmr_pop_{year}_CN_100m_R2025A_v1.tif"


def wp_agesex(year, sex, age):
    return f"{S3}/worldpop/age_sex/iso3=MMR/year={year}/mmr_{sex}_{age}_{year}_CN_100m_R2025A_v1.tif"


def wp_dug(year, level):
    return f"{S3}/worldpop/degree_urbanisation/iso3=MMR/year={year}/MMR_DUG_{year}_GRID_{level}_R2025A_v1.tif"


def savefig(name):
    plt.savefig(OUT / f"{name}.png", dpi=150, bbox_inches="tight")


def mark_dates(ax):
    for d, label in EVENTS_OF_NOTE.items():
        ax.axvline(pd.Timestamp(d), color="crimson", ls="--", lw=1, alpha=0.7)
        ax.text(pd.Timestamp(d), ax.get_ylim()[1] * 0.97, f" {label}", color="crimson",
                fontsize=8, va="top", rotation=90)


# %% [markdown]
# ---
# ## 1. ACLED: Myanmar conflict events
#
# ### 1.1 Load the Myanmar subset (cached locally after the first run)

# %%
con = duckdb.connect()
con.sql("INSTALL httpfs; LOAD httpfs; INSTALL aws; LOAD aws;")
con.sql("CREATE OR REPLACE SECRET s3_creds (TYPE S3, PROVIDER CREDENTIAL_CHAIN);")

ACLED_CACHE = OUT / "acled_mmr.parquet"
if not ACLED_CACHE.exists():
    t = time.time()
    con.sql(f"""
        COPY (SELECT * FROM read_parquet('{ACLED_URI}') WHERE country = 'Myanmar')
        TO '{ACLED_CACHE}' (FORMAT parquet)
    """)
    print(f"Cached Myanmar subset in {time.time() - t:.1f}s")

acled = pd.read_parquet(ACLED_CACHE)
acled["event_date"] = pd.to_datetime(acled["event_date"])
acled["month"] = acled["event_date"].dt.to_period("M").dt.to_timestamp()
print(f"{len(acled):,} Myanmar events × {acled.shape[1]} columns")
acled.head(3)

# %% [markdown]
# ### 1.2 Global context: where Myanmar ranks among countries

# %%
rank = con.sql(f"""
    SELECT country, COUNT(*) AS events, SUM(fatalities) AS fatalities
    FROM read_parquet('{ACLED_URI}')
    WHERE year >= 2021
    GROUP BY 1 ORDER BY events DESC
""").df()
rank["event_rank"] = np.arange(1, len(rank) + 1)
rank["fatality_rank"] = rank["fatalities"].rank(ascending=False, method="min").astype(int)
print("Myanmar among all countries, 2021 onward:")
display(rank[rank.country == "Myanmar"])
display(rank.head(10))

# %% [markdown]
# ### 1.3 Schema, missingness, duplicates, and coordinate sanity checks

# %%
schema = pd.DataFrame({
    "dtype": acled.dtypes.astype(str),
    "n_missing": acled.isna().sum(),
    "pct_missing": (acled.isna().mean() * 100).round(1),
    "n_unique": acled.nunique(),
})
display(schema)

print("Duplicate event_id_cnty:", acled["event_id_cnty"].duplicated().sum())
print("Fully duplicated rows:", acled.drop(columns=["month"]).duplicated().sum())
print("Date range:", acled.event_date.min().date(), "→", acled.event_date.max().date())

# Myanmar's extent is roughly lon 92.2–101.2, lat 9.6–28.6 (WorldPop raster bounds)
bad_xy = ~acled.longitude.between(92.0, 101.5) | ~acled.latitude.between(9.5, 28.7)
print("Events with coordinates outside the Myanmar bounding box:", bad_xy.sum())

# %% [markdown]
# ### 1.4 Precision fields
# `geo_precision` 1 = exact town, 2 = near a town / within a district, 3 = only the region is known.
# `time_precision` 1 = exact day, 2 = week, 3 = month.
# Cell-level (1 km) analysis later in the notebook uses only `geo_precision == 1`.

# %%
fig, axes = plt.subplots(1, 2, figsize=(13, 4))
for ax, col in zip(axes, ["geo_precision", "time_precision"]):
    ct = pd.crosstab(acled.year, acled[col], normalize="index") * 100
    ct.plot(kind="bar", stacked=True, ax=ax, width=0.85, colormap="viridis")
    ax.set(title=f"{col} by year (% of events)", ylabel="%", xlabel="")
    ax.legend(title=col, fontsize=8)
plt.tight_layout()
savefig("acled_precision")
plt.show()

# %% [markdown]
# ### 1.5 Over time: monthly events and fatalities

# %%
monthly = (acled.groupby(["month", "event_type"]).size().unstack(fill_value=0))
monthly_fat = acled.groupby("month")["fatalities"].sum()

fig, axes = plt.subplots(2, 1, figsize=(14, 8), sharex=True)
# plain matplotlib (not DataFrame.plot.area) so the x axis is real dates and axvline lines up
axes[0].stackplot(monthly.index, monthly.T.values, labels=monthly.columns,
                  colors=plt.cm.tab10.colors[:monthly.shape[1]], linewidth=0)
axes[0].set(title="ACLED Myanmar: monthly events by event type", ylabel="events")
axes[0].legend(fontsize=8, loc="upper left")
mark_dates(axes[0])
axes[1].bar(monthly_fat.index, monthly_fat.values, width=25, color="0.3")
axes[1].set(title="Monthly reported fatalities", ylabel="fatalities")
mark_dates(axes[1])
plt.tight_layout()
savefig("acled_monthly")
plt.show()

annual = acled.groupby("year").agg(
    events=("event_id_cnty", "size"),
    fatalities=("fatalities", "sum"),
    pct_civilian_targeting=("civilian_targeting",
                            lambda s: round(100 * (s.fillna("").astype(str).str.len() > 0).mean(), 1)),
)
annual["fatalities_per_event"] = (annual.fatalities / annual.events).round(2)
print(f"NOTE: the final year is partial; data end on {acled.event_date.max().date()}.")
annual

# %% [markdown]
# ### 1.6 What kinds of events: type, sub-type, and civilian targeting

# %%
display(pd.crosstab(acled.event_type, acled.year, margins=True))

sub = (acled.groupby(["event_type", "sub_event_type"])
       .agg(events=("event_id_cnty", "size"), fatalities=("fatalities", "sum"))
       .sort_values("events", ascending=False))
sub["pct_events"] = (100 * sub.events / sub.events.sum()).round(1)
display(sub.head(20))

fig, ax = plt.subplots(figsize=(10, 6))
sub.head(15)["events"][::-1].plot.barh(ax=ax, color="steelblue")
ax.set_yticklabels([s for _, s in sub.head(15).index[::-1]])
ax.set(title="Top 15 sub-event types (all years)", xlabel="events")
plt.tight_layout()
savefig("acled_sub_event_types")
plt.show()

# %% [markdown]
# ### 1.7 Fatalities: distribution and heavy tail

# %%
f = acled.fatalities
print(f"Events with 0 fatalities: {100 * (f == 0).mean():.1f}%")
display(f.describe(percentiles=[.5, .75, .9, .95, .99, .999]).to_frame("fatalities").T)

fig, axes = plt.subplots(1, 2, figsize=(13, 4))
bins = np.logspace(0, np.log10(max(f.max(), 2)), 40)
axes[0].hist(f[f > 0], bins=bins, color="0.3")
axes[0].set(xscale="log", yscale="log", title="Fatalities per event (events with >0)",
            xlabel="fatalities", ylabel="events")
acled[acled.fatalities > 0].boxplot(column="fatalities", by="event_type", ax=axes[1],
                                     vert=False, showfliers=False)
axes[1].set(title="Fatalities per event by type (>0 only, outliers hidden)", xlabel="fatalities")
plt.suptitle("")
plt.tight_layout()
savefig("acled_fatalities")
plt.show()

# Share of all fatalities that come from the deadliest 1% of events
top1 = f.sort_values(ascending=False).head(max(1, len(f) // 100)).sum() / f.sum()
print(f"Deadliest 1% of events account for {100 * top1:.1f}% of fatalities")
acled.nlargest(10, "fatalities")[["event_date", "event_type", "sub_event_type", "admin1",
                                  "location", "actor1", "actor2", "fatalities"]]

# %% [markdown]
# ### 1.8 Geography: states/regions (admin1) and point map

# %%
adm1 = (acled.groupby("admin1")
        .agg(events=("event_id_cnty", "size"), fatalities=("fatalities", "sum"),
             battles=("event_type", lambda s: (s == "Battles").sum()),
             protests=("event_type", lambda s: (s == "Protests").sum()))
        .sort_values("events", ascending=False))
adm1["pct_events"] = (100 * adm1.events / adm1.events.sum()).round(1)
display(adm1)

adm1_year = pd.crosstab(acled.admin1, acled.year)
fig, ax = plt.subplots(figsize=(12, 7))
im = ax.imshow(adm1_year.loc[adm1.index], aspect="auto", cmap="magma_r")
ax.set_yticks(range(len(adm1)), adm1.index)
ax.set_xticks(range(adm1_year.shape[1]), adm1_year.columns, rotation=90)
ax.set_title("Events by state/region × year")
plt.colorbar(im, ax=ax, label="events")
plt.tight_layout()
savefig("acled_admin1_year")
plt.show()

# %%
fig, axes = plt.subplots(1, 2, figsize=(14, 11))
for ax, (label, d) in zip(axes, [("2010–2020", acled[acled.year <= 2020]),
                                 ("2021 onward (post-coup)", acled[acled.year >= 2021])]):
    for et, g in d.groupby("event_type"):
        ax.scatter(g.longitude, g.latitude, s=2, alpha=0.35, label=et)
    ax.set(title=f"ACLED events, {label} (n={len(d):,})", xlim=(92, 101.5), ylim=(9.5, 28.7))
    ax.set_aspect("equal")
axes[1].legend(markerscale=6, fontsize=8, loc="lower left")
plt.tight_layout()
savefig("acled_points_map")
plt.show()

# %% [markdown]
# ### 1.9 Actors and interactions

# %%
for col in ["actor1", "actor2"]:
    print(f"\nTop {col}:")
    display(acled[col].value_counts().head(15).to_frame("events"))

if "interaction" in acled:
    display(acled["interaction"].value_counts().head(15).to_frame("events"))

# %% [markdown]
# ---
# ## 2. WorldPop R2025A (Myanmar, 2020–2025)
#
# ### 2.1 What is in the bucket

# %%
fs = s3fs.S3FileSystem()
wp_files = [p for p in fs.find(f"{BUCKET}/worldpop") if p.endswith(".tif")]
inv = pd.DataFrame({"path": wp_files})
inv["product"] = inv.path.str.extract(r"worldpop/([^/]+)/")
inv["year"] = inv.path.str.extract(r"year=(\d{4})").astype(int)
display(inv.groupby(["product", "year"]).size().unstack(fill_value=0))

agesex = inv[inv["product"] == "age_sex"].copy()
agesex[["sex", "age"]] = agesex.path.str.extract(r"mmr_([fmt])_(\d{2})_")
print("Age bands available:", sorted(agesex.age.unique()),
      "| sexes:", sorted(agesex.sex.unique()))
print("NOTE: only 00 (<1), 01 (1–4), and the 65+ bands are in the bucket, not the full pyramid.")

# %% [markdown]
# ### 2.2 Raster metadata

# %%
def raster_meta(path):
    with rasterio.open(path) as s:
        return {"file": path.split("/")[-1], "crs": s.crs.to_string(), "width": s.width,
                "height": s.height, "res": tuple(round(r, 6) for r in s.res),
                "dtype": s.dtypes[0], "nodata": s.nodata, "block": s.block_shapes[0],
                "compress": s.compression.value if s.compression else None}


meta = pd.DataFrame([raster_meta(p) for p in
                     [wp_pop(2020), wp_pop(2025), wp_agesex(2020, "t", "00"),
                      wp_dug(2020, "L1"), wp_dug(2020, "L2"), GHS_PATH]])
meta

# %% [markdown]
# ### 2.3 Exact national totals (block-wise, full 100 m resolution)

# %%
def raster_stats(path):
    """Exact sum, populated-cell count, and max, reading one block at a time."""
    total, n_valid, n_pos, vmax = 0.0, 0, 0, -np.inf
    with rasterio.open(path) as s:
        for _, w in s.block_windows(1):
            a = s.read(1, window=w, masked=True)
            if a.count() == 0:
                continue
            v = a.compressed().astype("float64")
            total += v.sum()
            n_valid += v.size
            n_pos += int((v > 0).sum())
            vmax = max(vmax, v.max())
    return {"total": total, "valid_cells": n_valid, "populated_cells": n_pos, "max_cell": vmax}


TOTALS_CSV = OUT / "worldpop_national_totals.csv"
if TOTALS_CSV.exists():
    wp_tot = pd.read_csv(TOTALS_CSV, index_col="year")
else:
    rows = []
    for y in YEARS:
        t = time.time()
        rows.append({"year": y, **raster_stats(wp_pop(y))})
        print(y, f"{time.time() - t:.0f}s")
    wp_tot = pd.DataFrame(rows).set_index("year")
    wp_tot.to_csv(TOTALS_CSV)

wp_tot["yoy_growth_pct"] = (wp_tot.total.pct_change() * 100).round(2)
display(wp_tot.style.format({"total": "{:,.0f}", "max_cell": "{:,.1f}"}))

# %% [markdown]
# ### 2.4 Aggregate onto the common 1 km Mollweide grid
# GDAL warps each 100 m raster straight from S3 into the DUG grid, summing population
# per 1 km cell. The comparison with the exact totals checks how much is lost in the warp.

# %%
with rasterio.open(wp_dug(2020, "L1")) as s:
    GRID = {"crs": s.crs, "transform": s.transform, "shape": (s.height, s.width)}
H, W = GRID["shape"]

dug_l1, dug_l2 = {}, {}
for y in YEARS:
    with rasterio.open(wp_dug(y, "L1")) as s:
        dug_l1[y] = s.read(1)
    with rasterio.open(wp_dug(y, "L2")) as s:
        dug_l2[y] = s.read(1)
MASK = dug_l1[2020] > 0  # Myanmar land footprint on the 1 km grid
print(f"Grid {H}×{W}, Myanmar cells: {MASK.sum():,} (≈ km²)")


def to_grid(path, cache_name):
    """Sum a raster into the 1 km grid, caching the result as .npy."""
    cache = OUT / f"grid_{cache_name}.npy"
    if cache.exists():
        return np.load(cache)
    dst = np.zeros(GRID["shape"], dtype="float64")
    with rasterio.open(path) as s:
        reproject(rasterio.band(s, 1), dst, src_nodata=s.nodata, dst_nodata=np.nan,
                  dst_transform=GRID["transform"], dst_crs=GRID["crs"],
                  resampling=Resampling.sum, num_threads=2)
    dst = np.where(np.isnan(dst), 0, dst)
    np.save(cache, dst)
    return dst


pop1k = {}
for y in YEARS:
    t = time.time()
    pop1k[y] = to_grid(wp_pop(y), f"wp_pop_{y}")
    print(y, f"{time.time() - t:.0f}s")

check = pd.DataFrame({
    "exact_total": wp_tot.total,
    "grid_total": [pop1k[y].sum() for y in YEARS],
    "grid_total_inside_mask": [pop1k[y][MASK].sum() for y in YEARS],
}, index=YEARS)
check["grid_vs_exact_pct"] = (100 * (check.grid_total / check.exact_total - 1)).round(3)
check.style.format("{:,.0f}", subset=["exact_total", "grid_total", "grid_total_inside_mask"])

# %% [markdown]
# ### 2.5 Maps: 2025 density and 2020→2025 change

# %%
extent = None
with rasterio.open(wp_dug(2020, "L1")) as s:
    b = s.bounds
    extent = (b.left, b.right, b.bottom, b.top)


def show_grid(ax, arr, title, **kw):
    a = np.where(MASK, arr, np.nan)
    im = ax.imshow(a, extent=extent, **kw)
    ax.set_title(title)
    ax.set_xticks([])
    ax.set_yticks([])
    return im


change = pop1k[2025] - pop1k[2020]
lim = np.nanpercentile(np.abs(change[MASK]), 99)
fig, axes = plt.subplots(1, 2, figsize=(13, 11))
im = show_grid(axes[0], np.where(pop1k[2025] > 0, pop1k[2025], np.nan),
               "WorldPop 2025: people per km²", norm=LogNorm(1, pop1k[2025].max()), cmap="viridis")
plt.colorbar(im, ax=axes[0], shrink=0.5)
im = show_grid(axes[1], change, "Change 2020→2025 (people per km²)",
               norm=TwoSlopeNorm(0, -lim, lim), cmap="RdBu_r")
plt.colorbar(im, ax=axes[1], shrink=0.5, extend="both")
plt.tight_layout()
savefig("worldpop_maps")
plt.show()

# %% [markdown]
# ### 2.6 How concentrated the population is

# %%
v = np.sort(pop1k[2025][MASK])[::-1]
cum = np.cumsum(v) / v.sum()
conc = pd.DataFrame({
    "top_pct_of_cells": [0.1, 1, 5, 10, 25, 50],
    "share_of_population_pct": [round(100 * cum[int(len(v) * p / 100) - 1], 1)
                                for p in [0.1, 1, 5, 10, 25, 50]],
})
# WorldPop R2025A is a *constrained* model: people are placed only in cells with mapped
# built-up area, so most of the (forested, mountainous) land area has exactly zero population.
print(f"Empty 1 km cells: {100 * (v == 0).mean():.1f}% | median people/km²: {np.median(v):.1f} "
      f"| median of populated cells: {np.median(v[v > 0]):.1f}")
display(conc)

fig, axes = plt.subplots(1, 2, figsize=(13, 4))
axes[0].hist(v[v > 0], bins=np.logspace(-2, np.log10(v.max()), 60), color="seagreen")
axes[0].set(xscale="log", title="People per 1 km cell, 2025 (cells > 0)", xlabel="people", ylabel="cells")
axes[1].plot(np.linspace(0, 100, len(cum)), 100 * cum, color="seagreen")
axes[1].plot([0, 100], [0, 100], ls=":", color="0.5")
axes[1].set(title="Cumulative population share, densest cells first",
            xlabel="% of cells", ylabel="% of population")
plt.tight_layout()
savefig("worldpop_concentration")
plt.show()

# %% [markdown]
# ### 2.7 Degree of urbanisation (DUG): land area and population by class
# L1: 1 rural, 2 urban cluster, 3 urban centre.
# L2: 10 water, 11 very-low-density rural, 12 low-density rural, 13 rural cluster,
# 21 suburban/peri-urban, 22 semi-dense urban cluster, 23 dense urban cluster, 30 urban centre.
#
# Interpretation: DEGURBA classifies 1 km cells by density and cluster size (urban centre:
# ≥1,500/km² in a cluster of ≥50k people; urban cluster: ≥300/km² and ≥5k people). It
# usually gives a much higher "urban" share than national definitions. Myanmar's census
# counts ~30% urban, while DEGURBA puts roughly two thirds in urban centres or clusters.
# Check the density column below against those thresholds.

# %%
L1_NAMES = {1: "Rural", 2: "Urban cluster", 3: "Urban centre"}
L2_NAMES = {10: "Water", 11: "Very low density rural", 12: "Low density rural", 13: "Rural cluster",
            21: "Suburban / peri-urban", 22: "Semi-dense urban cluster",
            23: "Dense urban cluster", 30: "Urban centre"}


def by_class(dug, names):
    rows = []
    for y in YEARS:
        for code, name in names.items():
            m = dug[y] == code
            rows.append({"year": y, "class": name, "cells_km2": int(m.sum()),
                         "population": pop1k[y][m].sum()})
    df = pd.DataFrame(rows)
    df["pop_share_pct"] = 100 * df.population / df.groupby("year").population.transform("sum")
    return df


l1 = by_class(dug_l1, L1_NAMES)
l2 = by_class(dug_l2, L2_NAMES)
display(l1.pivot(index="class", columns="year", values="pop_share_pct").round(2))
display(l2.pivot(index="class", columns="year", values="pop_share_pct").round(2))
display(l1[l1.year == 2025].assign(density=lambda d: d.population / d.cells_km2)
        .style.format({"population": "{:,.0f}", "density": "{:,.0f}", "pop_share_pct": "{:.1f}"}))

fig, ax = plt.subplots(figsize=(9, 4))
l1.pivot(index="year", columns="class", values="population").div(1e6).plot.bar(stacked=True, ax=ax)
ax.set(title="Population by DUG L1 class (millions)", ylabel="millions", xlabel="")
plt.tight_layout()
savefig("worldpop_dug_l1")
plt.show()

# %% [markdown]
# ### 2.8 Age and sex layers (under-5 and 65+ only)
# Exact block-wise totals for 2020 and 2025 (36 files). Add years to `AGE_YEARS` for the full
# series; each file takes roughly 10–20 s to read from S3.

# %%
AGE_YEARS = [2020, 2025]
AGE_CSV = OUT / "worldpop_agesex_totals.csv"
if AGE_CSV.exists():
    ages = pd.read_csv(AGE_CSV, dtype={"age": str})
else:
    rows = []
    for y in AGE_YEARS:
        for sex in ["f", "m", "t"]:
            for age in ["00", "01", "65", "70", "75", "80"]:
                rows.append({"year": y, "sex": sex, "age": age,
                             "population": raster_stats(wp_agesex(y, sex, age))["total"]})
        print("done", y)
    ages = pd.DataFrame(rows)
    ages.to_csv(AGE_CSV, index=False)

age_tab = ages.pivot_table(index=["year", "age"], columns="sex", values="population")
age_tab["f+m minus t (%)"] = (100 * (age_tab.f + age_tab.m - age_tab.t) / age_tab.t).round(3)
age_tab["sex_ratio_m_per_100f"] = (100 * age_tab.m / age_tab.f).round(1)
display(age_tab.style.format("{:,.0f}", subset=["f", "m", "t"]))

grp = ages[ages.sex == "t"].assign(group=lambda d: np.where(d.age.isin(["00", "01"]), "under_5", "65_plus"))
shares = grp.groupby(["year", "group"]).population.sum().unstack()
shares = shares.join(wp_tot.total)
shares["under5_pct"] = (100 * shares.under_5 / shares.total).round(2)
shares["65plus_pct"] = (100 * shares["65_plus"] / shares.total).round(2)
shares

# %% [markdown]
# ---
# ## 3. GHS-POP E2030 (Myanmar clip)
#
# ### 3.1 What the clip contains
# `mmr_ghs_2030.tif` is a rectangular Mollweide clip, so it also covers parts of the
# neighbouring countries. The DUG mask keeps only Myanmar. GHS E2030 is a **projection for
# 2030** (epoch 2030 of GHS-POP R2023A), so differences from WorldPop 2025 mix model
# differences with five years of projected growth.

# %%
ghs_stats = raster_stats(GHS_PATH)
print({k: f"{v:,.0f}" for k, v in ghs_stats.items()})

# Sample 100 m pixel values (every 32nd block) for distribution stats without loading the full raster
n_valid = n_zero = n_neg = 0
pos_samples = []
with rasterio.open(GHS_PATH) as s:
    for i, (_, w) in enumerate(s.block_windows(1)):
        if i % 32 == 0:
            a = s.read(1, window=w, masked=True).compressed()
            n_valid += a.size
            n_zero += int((a == 0).sum())
            n_neg += int((a < 0).sum())
            pos_samples.append(a[a > 0].astype("float32"))
ghs_pos = np.concatenate(pos_samples)
print(f"Sampled {n_valid:,} valid 100 m pixels; zeros: {100 * n_zero / n_valid:.1f}%; negatives: {n_neg}")
pd.Series(ghs_pos).describe(percentiles=[.5, .9, .99, .999])

# %% [markdown]
# GHS and DUG are both on the Mollweide grid (100 m vs 1 km) and their origins differ by whole
# 100 m pixels, so each 1 km cell is exactly a 10×10 block of GHS pixels. An exact block sum,
# reading strips of 10 grid rows, avoids GDAL warping the whole 3 GB float64 raster in memory
# (that approach got the process OOM-killed on this instance).

# %%
def ghs_to_grid(path, cache_name="ghs_2030", factor=10, strip_rows=20):
    cache = OUT / f"grid_{cache_name}.npy"
    if cache.exists():
        return np.load(cache)
    T = GRID["transform"]
    out = np.zeros(GRID["shape"], dtype="float64")
    with rasterio.open(path) as s:
        assert abs(s.res[0] * factor - T.a) < 1e-6, "resolution mismatch"
        col_off = (T.c - s.transform.c) / s.res[0]
        row_off = (s.transform.f - T.f) / s.res[1]
        assert col_off.is_integer() and row_off.is_integer(), "grids are not aligned"
        col_off, row_off = int(col_off), int(row_off)
        for r0 in range(0, H, strip_rows):
            nr = min(strip_rows, H - r0)
            win = rasterio.windows.Window(col_off, row_off + r0 * factor, W * factor, nr * factor)
            a = s.read(1, window=win, masked=True, boundless=True).filled(0)
            out[r0:r0 + nr] = a.reshape(nr, factor, W, factor).sum(axis=(1, 3))
    np.save(cache, out)
    return out


t = time.time()
ghs1k = ghs_to_grid(GHS_PATH)
print(f"aggregated in {time.time() - t:.0f}s")
ghs_in, ghs_out = ghs1k[MASK].sum(), ghs1k[~MASK].sum()
print(f"GHS 2030 inside Myanmar mask: {ghs_in:,.0f} | outside (neighbours in the bbox): {ghs_out:,.0f}")
print(f"WorldPop 2025 inside mask:    {pop1k[2025][MASK].sum():,.0f}")
print(f"GHS 2030 / WorldPop 2025: {ghs_in / pop1k[2025][MASK].sum():.3f}")

# %% [markdown]
# ### 3.2 Comparing GHS 2030 with WorldPop 2025, cell by cell

# %%
g, w = ghs1k[MASK], pop1k[2025][MASK]
both = (g > 0) & (w > 0)
print(f"Cells populated in GHS only: {((g > 0) & (w == 0)).sum():,} | WorldPop only: {((g == 0) & (w > 0)).sum():,} "
      f"| both: {both.sum():,}")
print(f"Pearson r (log1p): {np.corrcoef(np.log1p(g), np.log1p(w))[0, 1]:.3f} | "
      f"Spearman ρ: {pd.Series(g).corr(pd.Series(w), method='spearman'):.3f}")

fig, axes = plt.subplots(1, 3, figsize=(18, 9), gridspec_kw={"width_ratios": [1.2, 1, 1]})
axes[0].hexbin(w[both], g[both], xscale="log", yscale="log", gridsize=80, bins="log", cmap="viridis")
lo, hi = 1e-1, max(g.max(), w.max())
axes[0].plot([lo, hi], [lo, hi], color="crimson", lw=1)
axes[0].set(xlabel="WorldPop 2025 (people/km²)", ylabel="GHS 2030 (people/km²)",
            title="Per-cell agreement (log-log)")
axes[0].set_aspect("equal")
im = show_grid(axes[1], np.where(ghs1k > 0, ghs1k, np.nan), "GHS 2030: people per km²",
               norm=LogNorm(1, ghs1k.max()), cmap="viridis")
plt.colorbar(im, ax=axes[1], shrink=0.5)
diff = ghs1k - pop1k[2025]
lim = np.nanpercentile(np.abs(diff[MASK]), 99)
im = show_grid(axes[2], diff, "GHS 2030 − WorldPop 2025", norm=TwoSlopeNorm(0, -lim, lim), cmap="PuOr_r")
plt.colorbar(im, ax=axes[2], shrink=0.5, extend="both")
plt.tight_layout()
savefig("ghs_vs_worldpop")
plt.show()

cmp = pd.DataFrame([{"class": n, "worldpop_2025": pop1k[2025][dug_l1[2025] == c].sum(),
                     "ghs_2030": ghs1k[dug_l1[2025] == c].sum()} for c, n in L1_NAMES.items()])
cmp["ratio_ghs_wp"] = (cmp.ghs_2030 / cmp.worldpop_2025).round(3)
cmp.style.format("{:,.0f}", subset=["worldpop_2025", "ghs_2030"])

# %% [markdown]
# ---
# ## 4. Combining the sources: conflict exposure
#
# ACLED events with `geo_precision == 1` are projected to Mollweide and counted per 1 km
# cell, then compared with population and urbanisation class.
#
# Caveat: ACLED geocodes to a named place's centroid, not to the exact event location,
# so 1 km counts pile up at town centroids. Treat cell-level results as "events
# attributed to places in this cell".

# %%
to_moll = Transformer.from_crs("EPSG:4326", "ESRI:54009", always_xy=True)
ev = acled[(acled.geo_precision == 1) & acled.year.isin(YEARS)].copy()
ev["x"], ev["y"] = to_moll.transform(ev.longitude.values, ev.latitude.values)
T = GRID["transform"]
ev["col"] = np.floor((ev.x - T.c) / T.a).astype(int)
ev["row"] = np.floor((ev.y - T.f) / T.e).astype(int)
inside = ev.row.between(0, H - 1) & ev.col.between(0, W - 1)
ev = ev[inside]
ev = ev[MASK[ev.row, ev.col]]
print(f"{len(ev):,} precise events 2020–2025 placed on the grid; dropped outside grid/mask: {(~inside).sum()}")

ev["pop_cell"] = [pop1k[y][r, c] for y, r, c in zip(ev.year, ev.row, ev.col)]
ev["dug_l1"] = [L1_NAMES.get(dug_l1[y][r, c], "none") for y, r, c in zip(ev.year, ev.row, ev.col)]

# %% [markdown]
# ### 4.1 Events per 100k people by urbanisation class and year

# %%
evc = ev.groupby(["year", "dug_l1"]).agg(events=("event_id_cnty", "size"),
                                          fatalities=("fatalities", "sum")).reset_index()
exp = l1.rename(columns={"class": "dug_l1"})[["year", "dug_l1", "population", "pop_share_pct"]]
rate = exp.merge(evc, on=["year", "dug_l1"], how="left").fillna({"events": 0, "fatalities": 0})
rate["event_share_pct"] = 100 * rate.events / rate.groupby("year").events.transform("sum")
rate["events_per_100k"] = 1e5 * rate.events / rate.population
rate["fatalities_per_100k"] = 1e5 * rate.fatalities / rate.population
display(rate.pivot(index="dug_l1", columns="year", values="events_per_100k").round(1))
display(rate[rate.year == 2024][["dug_l1", "pop_share_pct", "event_share_pct"]].round(1))

fig, ax = plt.subplots(figsize=(9, 4))
rate.pivot(index="year", columns="dug_l1", values="events_per_100k").plot(marker="o", ax=ax)
ax.set(title="ACLED events per 100k residents, by DUG class", ylabel="events / 100k")
plt.tight_layout()
savefig("exposure_by_dug")
plt.show()

# %% [markdown]
# ### 4.2 How many people live near conflict
# Share of the population living in cells with at least one event in the year, and within
# a 3×3 km neighbourhood of one.

# %%
from scipy.ndimage import maximum_filter

rows = []
for y in YEARS:
    cnt = np.zeros(GRID["shape"], dtype=np.int32)
    d = ev[ev.year == y]
    np.add.at(cnt, (d.row.values, d.col.values), 1)
    hit = cnt > 0
    near = maximum_filter(hit, size=3)
    p = pop1k[y]
    rows.append({"year": y, "cells_with_event": int(hit.sum()),
                 "pop_in_event_cells_pct": 100 * p[hit].sum() / p[MASK].sum(),
                 "pop_within_1km_pct": 100 * p[near & MASK].sum() / p[MASK].sum()})
expo = pd.DataFrame(rows).set_index("year").round(2)
expo

# %% [markdown]
# ### 4.3 Event rate by population-density decile

# %%
ev24 = ev[ev.year == 2024]
cnt = np.zeros(GRID["shape"], dtype=np.int32)
np.add.at(cnt, (ev24.row.values, ev24.col.values), 1)
p = pop1k[2024][MASK]
c = cnt[MASK]
pos = p > 0
dec = pd.qcut(p[pos], 10, labels=[f"D{i}" for i in range(1, 11)])
dd = pd.DataFrame({"decile": dec, "pop": p[pos], "events": c[pos]}).groupby("decile", observed=True).agg(
    cells=("pop", "size"), median_density=("pop", "median"), pop=("pop", "sum"), events=("events", "sum"))
dd["events_per_100k"] = (1e5 * dd.events / dd["pop"]).round(1)
dd["pct_cells_with_event"] = (100 * pd.Series(c[pos] > 0).groupby(dec.codes).mean().values).round(2)
print("2024, populated cells split into density deciles (D10 = densest):")
dd

# %% [markdown]
# ### 4.4 Overlay map: 2024 events on population density

# %%
fig, ax = plt.subplots(figsize=(8, 12))
show_grid(ax, np.where(pop1k[2024] > 0, pop1k[2024], np.nan),
          "2024 ACLED events (geo_precision 1) over WorldPop 2024",
          norm=LogNorm(1, pop1k[2024].max()), cmap="Greys")
ev24_agg = ev24.groupby(["x", "y"]).size().reset_index(name="n")
sc = ax.scatter(ev24_agg.x, ev24_agg.y, s=np.sqrt(ev24_agg.n) * 4, c="crimson", alpha=0.45, lw=0)
for n in [1, 25, 100]:
    ax.scatter([], [], s=np.sqrt(n) * 4, c="crimson", alpha=0.45, label=f"{n} events")
ax.legend(loc="lower left", title="events at location")
plt.tight_layout()
savefig("overlay_2024")
plt.show()

# %% [markdown]
# ### 4.5 Save summary tables

# %%
tables = {"acled_annual": annual, "acled_admin1": adm1, "acled_sub_event": sub,
          "worldpop_totals": wp_tot, "worldpop_concentration": conc,
          "worldpop_dug_l1": l1, "worldpop_dug_l2": l2, "ghs_vs_worldpop_by_dug": cmp,
          "exposure_rate_by_dug": rate, "exposure_pop_near_events": expo,
          "exposure_by_density_decile": dd}
for name, df in tables.items():
    df.to_csv(OUT / f"{name}.csv")
print("Saved to", OUT.resolve())
print(sorted(p.name for p in OUT.iterdir()))
