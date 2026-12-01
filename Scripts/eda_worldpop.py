import numpy as np
import pandas as pd
import rasterio

BUCKET = "dsan-6000-jenimu-final-bucket"
YEARS = [2020, 2021, 2022, 2023, 2024, 2025]


def read_s3_raster_stats(s3_key: str):
    """Reads a GeoTIFF directly from S3 via /vsis3/ and computes basic summary stats."""
    vsi_path = f"/vsis3/{BUCKET}/{s3_key}"
    with rasterio.open(vsi_path) as src:
        arr = src.read(1, masked=True)  # Automatically masks NoData values
        meta = {
            "crs": str(src.crs),
            "resolution": src.res,
            "shape": src.shape,
            "nodata": src.nodata,
            "valid_pixels": int(arr.count()),
            "sum": float(arr.sum()),
            "max_pixel": float(arr.max()),
        }
    return meta, arr


def main():
    summary_rows = []

    print("=== 1. Population Counts & Vulnerable Demographics (Myanmar 2020–2025) ===")
    for yr in YEARS:
        pop_key = f"worldpop/pop_counts/iso3=MMR/year={yr}/mmr_pop_{yr}_CN_100m_R2025A_v1.tif"
        pop_meta, _ = read_s3_raster_stats(pop_key)

        # Sum under-5 total (ages 0 and 1–4 combined: _t_00_ and _t_01_)
        u5_total = 0.0
        for tag in ["00", "01"]:
            k = f"worldpop/age_sex/iso3=MMR/year={yr}/mmr_t_{tag}_{yr}_CN_100m_R2025A_v1.tif"
            m, _ = read_s3_raster_stats(k)
            u5_total += m["sum"]

        # Sum 65+ total (_t_65_, _t_70_, _t_75_, _t_80_)
        o65_total = 0.0
        for tag in ["65", "70", "75", "80"]:
            k = f"worldpop/age_sex/iso3=MMR/year={yr}/mmr_t_{tag}_{yr}_CN_100m_R2025A_v1.tif"
            m, _ = read_s3_raster_stats(k)
            o65_total += m["sum"]

        summary_rows.append({
            "year": yr,
            "crs": pop_meta["crs"],
            "shape": f"{pop_meta['shape'][0]}x{pop_meta['shape'][1]}",
            "populated_100m_cells": pop_meta["valid_pixels"],
            "total_pop": round(pop_meta["sum"]),
            "under_5_pop": round(u5_total),
            "under_5_pct": round(100 * u5_total / pop_meta["sum"], 2),
            "over_65_pop": round(o65_total),
            "over_65_pct": round(100 * o65_total / pop_meta["sum"], 2),
            "max_100m_cell_pop": round(pop_meta["max_pixel"], 1),
        })

    df_summary = pd.DataFrame(summary_rows)
    print(df_summary.to_string(index=False))

    print("\n=== 2. Degree of Urbanisation (L1 Grid Class Counts & Resolution Check) ===")
    dug_rows = []
    for yr in YEARS:
        dug_key = f"worldpop/degree_urbanisation/iso3=MMR/year={yr}/MMR_DUG_{yr}_GRID_L1_R2025A_v1.tif"
        dug_meta, dug_arr = read_s3_raster_stats(dug_key)
        vals, counts = np.unique(dug_arr.compressed(), return_counts=True)
        class_counts = {f"class_{int(v)}": int(c) for v, c in zip(vals, counts)}
        dug_rows.append({
            "year": yr,
            "crs": dug_meta["crs"],
            "res": dug_meta["resolution"],
            "shape": f"{dug_meta['shape'][0]}x{dug_meta['shape'][1]}",
            **class_counts,
        })

    df_dug = pd.DataFrame(dug_rows)
    print(df_dug.to_string(index=False))

    # Save clean EDA summary CSVs locally (and optionally upload to S3)
    df_summary.to_csv("mmr_worldpop_eda_summary.csv", index=False)
    df_dug.to_csv("mmr_dug_eda_summary.csv", index=False)
    print("\nSaved mmr_worldpop_eda_summary.csv and mmr_dug_eda_summary.csv")


if __name__ == "__main__":
    main()