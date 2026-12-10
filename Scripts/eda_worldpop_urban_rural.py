import io
import os
import boto3
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import rasterio
from rasterio.io import MemoryFile
from rasterio.warp import Resampling, reproject

BUCKET = "dsan-6000-jenimu-final-bucket"
S3_OUT_PREFIX = "derived/worldpop_eda"
YEARS = [2020, 2021, 2022, 2023, 2024, 2025]
s3 = boto3.client("s3")

L1_LABELS = {
    1: "Rural (Class 1)",
    2: "Urban Cluster / Town (Class 2)",
    3: "Urban Centre / City (Class 3)",
}

L2_LABELS = {
    11: "Very Low Density Rural (11)",
    12: "Low Density Rural (12)",
    13: "Rural Cluster (13)",
    21: "Suburban / Peri-Urban (21)",
    22: "Semi-Dense Urban Cluster (22)",
    23: "Dense Urban Cluster (23)",
    30: "Urban Centre (30)",
}


def load_s3_raster(s3_key: str):
    """Downloads a GeoTIFF into memory and returns (array, transform, crs, nodata)."""
    buf = io.BytesIO()
    s3.download_fileobj(BUCKET, s3_key, buf)
    buf.seek(0)
    with MemoryFile(buf) as mem:
        with mem.open() as src:
            return src.read(1), src.transform, src.crs, src.nodata


def align_dug_to_pop(dug_arr, dug_transform, dug_crs, pop_shape, pop_transform, pop_crs):
    """Reprojects 1km ESRI:54009 DUG grid onto the 100m EPSG:4326 population grid."""
    aligned = np.zeros(pop_shape, dtype=np.int16)
    reproject(
        source=dug_arr,
        destination=aligned,
        src_transform=dug_transform,
        src_crs=dug_crs,
        dst_transform=pop_transform,
        dst_crs=pop_crs,
        resampling=Resampling.nearest,
    )
    return aligned


def upload_to_s3(local_path: str, content_type: str):
    key = f"{S3_OUT_PREFIX}/{os.path.basename(local_path)}"
    s3.upload_file(local_path, BUCKET, key, ExtraArgs={"ContentType": content_type})
    print(f"  [S3] Uploaded -> s3://{BUCKET}/{key}", flush=True)


def main():
    l1_rows = []
    l2_rows = []

    print("=== Extension 2: Urban/Rural Population & Demographic Stratification ===", flush=True)
    for yr in YEARS:
        print(f"  Processing {yr}...", flush=True)
        pop_key = f"worldpop/pop_counts/iso3=MMR/year={yr}/mmr_pop_{yr}_CN_100m_R2025A_v1.tif"
        pop_arr, pop_tf, pop_crs, pop_nd = load_s3_raster(pop_key)
        valid = np.isfinite(pop_arr) if pop_nd is None else (pop_arr != pop_nd) & np.isfinite(pop_arr)

        # Load Under-5 (00 + 01) and Age 65+ (65 + 70 + 75 + 80) arrays on valid mask
        pop_v = pop_arr[valid].astype(np.float64)
        u5_v = np.zeros_like(pop_v)
        for tag in ["00", "01"]:
            arr, _, _, _ = load_s3_raster(f"worldpop/age_sex/iso3=MMR/year={yr}/mmr_t_{tag}_{yr}_CN_100m_R2025A_v1.tif")
            u5_v += np.maximum(arr[valid], 0)

        o65_v = np.zeros_like(pop_v)
        for tag in ["65", "70", "75", "80"]:
            arr, _, _, _ = load_s3_raster(f"worldpop/age_sex/iso3=MMR/year={yr}/mmr_t_{tag}_{yr}_CN_100m_R2025A_v1.tif")
            o65_v += np.maximum(arr[valid], 0)

        del pop_arr  # Free 300MB before reprojection

        # Align DUG L1
        dug1_arr, dug1_tf, dug1_crs, _ = load_s3_raster(
            f"worldpop/degree_urbanisation/iso3=MMR/year={yr}/MMR_DUG_{yr}_GRID_L1_R2025A_v1.tif"
        )
        dug1_aligned = align_dug_to_pop(dug1_arr, dug1_tf, dug1_crs, valid.shape, pop_tf, pop_crs)[valid]

        tot_pop = pop_v.sum()
        for code, label in L1_LABELS.items():
            m = dug1_aligned == code
            c_pop = pop_v[m].sum()
            l1_rows.append({
                "year": yr,
                "dug_l1_code": code,
                "settlement_tier": label,
                "populated_100m_cells": int(m.sum()),
                "population": round(c_pop),
                "pop_share_pct": round(100.0 * c_pop / tot_pop, 2),
                "under_5_pct": round(100.0 * u5_v[m].sum() / c_pop, 2) if c_pop > 0 else 0.0,
                "over_65_pct": round(100.0 * o65_v[m].sum() / c_pop, 2) if c_pop > 0 else 0.0,
            })

        # Align DUG L2
        dug2_arr, dug2_tf, dug2_crs, _ = load_s3_raster(
            f"worldpop/degree_urbanisation/iso3=MMR/year={yr}/MMR_DUG_{yr}_GRID_L2_R2025A_v1.tif"
        )
        dug2_aligned = align_dug_to_pop(dug2_arr, dug2_tf, dug2_crs, valid.shape, pop_tf, pop_crs)[valid]

        for code, label in L2_LABELS.items():
            m = dug2_aligned == code
            c_pop = pop_v[m].sum()
            l2_rows.append({
                "year": yr,
                "dug_l2_code": code,
                "settlement_subtier": label,
                "populated_100m_cells": int(m.sum()),
                "population": round(c_pop),
                "pop_share_pct": round(100.0 * c_pop / tot_pop, 2),
                "under_5_pct": round(100.0 * u5_v[m].sum() / c_pop, 2) if c_pop > 0 else 0.0,
                "over_65_pct": round(100.0 * o65_v[m].sum() / c_pop, 2) if c_pop > 0 else 0.0,
            })

    df_l1 = pd.DataFrame(l1_rows)
    df_l2 = pd.DataFrame(l2_rows)

    print("\n--- DUG L1 Population Summary ---", flush=True)
    print(df_l1.to_string(index=False), flush=True)

    l1_csv = "mmr_urban_rural_pop_l1.csv"
    l2_csv = "mmr_urban_rural_pop_l2.csv"
    df_l1.to_csv(l1_csv, index=False)
    df_l2.to_csv(l2_csv, index=False)

    # Build 2-panel visualization
    plt.style.use("seaborn-v0_8-whitegrid")
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.2), dpi=200)

    # Panel A: Stacked Population Share by DUG L1 Tier (2020-2025)
    piv_share = df_l1.pivot(index="year", columns="settlement_tier", values="pop_share_pct")[
        list(L1_LABELS.values())
    ]
    piv_share.plot(kind="bar", stacked=True, ax=ax1, color=["#52796f", "#e9c46a", "#e76f51"], width=0.65)
    ax1.set_title("A. Myanmar Population Share by Settlement Tier (2020–2025)", fontsize=11, fontweight="bold")
    ax1.set_ylabel("Share of Total Population (%)", fontsize=10)
    ax1.set_xlabel("Year", fontsize=10)
    ax1.set_ylim(0, 108)
    ax1.tick_params(axis="x", rotation=0)
    ax1.legend(loc="upper right", fontsize=8.5, frameon=True)
    for container in ax1.containers:
        ax1.bar_label(container, fmt="%.1f%%", label_type="center", fontsize=8, color="white", fontweight="bold")

    # Panel B: 2025 Vulnerable Age Share Across DUG L2 Sub-Tiers
    df_2025_l2 = df_l2[df_l2["year"] == 2025].copy()
    x = np.arange(len(df_2025_l2))
    w = 0.36
    ax2.bar(x - w / 2, df_2025_l2["under_5_pct"], width=w, label="Under 5 (%)", color="#e07a5f")
    ax2.bar(x + w / 2, df_2025_l2["over_65_pct"], width=w, label="Age 65+ (%)", color="#2a9d8f")
    ax2.set_title("B. Vulnerable Cohort Concentration by DUG L2 Sub-Tier (2025)", fontsize=11, fontweight="bold")
    ax2.set_ylabel("Cohort Share Within Tier (%)", fontsize=10)
    ax2.set_xticks(x)
    ax2.set_xticklabels([s.split(" (")[0] for s in df_2025_l2["settlement_subtier"]], rotation=28, ha="right", fontsize=8.5)
    ax2.legend(fontsize=9, frameon=True)

    plt.tight_layout()
    os.makedirs("imgs", exist_ok=True)
    png_path = "imgs/mmr_urban_rural_stratification.png"
    fig.savefig(png_path, bbox_inches="tight")
    plt.close(fig)

    upload_to_s3(l1_csv, "text/csv")
    upload_to_s3(l2_csv, "text/csv")
    upload_to_s3(png_path, "image/png")


if __name__ == "__main__":
    main()