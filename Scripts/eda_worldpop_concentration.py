import io
import os
import boto3
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from rasterio.io import MemoryFile

BUCKET = "dsan-6000-jenimu-final-bucket"
S3_OUT_PREFIX = "derived/worldpop_eda"
YEARS = [2020, 2021, 2022, 2023, 2024, 2025]
s3 = boto3.client("s3")


def load_pop_grid(yr: int):
    """Loads full 100m raster and valid boolean mask."""
    key = f"worldpop/pop_counts/iso3=MMR/year={yr}/mmr_pop_{yr}_CN_100m_R2025A_v1.tif"
    buf = io.BytesIO()
    s3.download_fileobj(BUCKET, key, buf)
    buf.seek(0)
    with MemoryFile(buf) as mem:
        with mem.open() as src:
            arr = src.read(1)
            nd = src.nodata
            valid = np.isfinite(arr) if nd is None else (arr != nd) & np.isfinite(arr)
            return arr, valid


def compute_gini_and_quantiles(valid_vals: np.ndarray):
    """Computes exact Gini coefficient and top-X% concentration on sorted 1D values."""
    sorted_v = np.sort(valid_vals.astype(np.float64))
    n = sorted_v.size
    tot = sorted_v.sum()

    # Exact Gini formula using sorted indices
    idx = np.arange(1, n + 1, dtype=np.float64)
    gini = (2.0 * np.sum(idx * sorted_v) / (n * tot)) - ((n + 1.0) / n)

    top1 = 100.0 * sorted_v[-int(0.01 * n):].sum() / tot
    top5 = 100.0 * sorted_v[-int(0.05 * n):].sum() / tot
    top10 = 100.0 * sorted_v[-int(0.10 * n):].sum() / tot
    p50, p90, p99 = np.percentile(sorted_v, [50, 90, 99])

    # 101-point Lorenz curve coordinates for clean plotting
    q_idx = np.linspace(0, n - 1, 101, dtype=int)
    cum_pop = np.concatenate([[0.0], np.cumsum(sorted_v)]) / tot
    lorenz_x = np.linspace(0, 100, 101)
    lorenz_y = 100.0 * cum_pop[q_idx]

    return {
        "gini": round(float(gini), 4),
        "top_1pct_pop_share": round(float(top1), 2),
        "top_5pct_pop_share": round(float(top5), 2),
        "top_10pct_pop_share": round(float(top10), 2),
        "median_cell_pop": round(float(p50), 2),
        "p90_cell_pop": round(float(p90), 2),
        "p99_cell_pop": round(float(p99), 2),
    }, (lorenz_x, lorenz_y)


def upload_to_s3(local_path: str, content_type: str):
    key = f"{S3_OUT_PREFIX}/{os.path.basename(local_path)}"
    s3.upload_file(local_path, BUCKET, key, ExtraArgs={"ContentType": content_type})
    print(f"  [S3] Uploaded -> s3://{BUCKET}/{key}", flush=True)


def main():
    conc_rows = []
    lorenz_curves = {}
    pop_2020 = None
    pop_2025 = None

    print("=== Extension 3: Spatial Concentration & 2020–2025 Pixel Change Audit ===", flush=True)
    for yr in YEARS:
        print(f"  Analyzing {yr}...", flush=True)
        arr, valid = load_pop_grid(yr)
        stats, curve = compute_gini_and_quantiles(arr[valid])
        conc_rows.append({"year": yr, "inhabited_100m_cells": int(valid.sum()), **stats})

        if yr in (2020, 2025):
            lorenz_curves[yr] = curve
        if yr == 2020:
            pop_2020 = np.where(valid, arr, 0.0)
        elif yr == 2025:
            pop_2025 = np.where(valid, arr, 0.0)
        del arr

    df_conc = pd.DataFrame(conc_rows)
    print("\n--- Spatial Concentration & Gini Summary ---", flush=True)
    print(df_conc.to_string(index=False), flush=True)

    # Pixel-by-pixel 2020 -> 2025 change audit
    diff = pop_2025 - pop_2020
    both_populated = (pop_2020 > 0) & (pop_2025 > 0)
    newly_populated = (pop_2020 == 0) & (pop_2025 > 0)
    depopulated = (pop_2020 > 0) & (pop_2025 == 0)
    pct_change = 100.0 * (pop_2025[both_populated] - pop_2020[both_populated]) / pop_2020[both_populated]

    change_summary = pd.DataFrame([{
        "period": "2020_to_2025",
        "persistent_populated_cells": int(both_populated.sum()),
        "newly_populated_cells": int(newly_populated.sum()),
        "newly_populated_pop_2025": round(float(pop_2025[newly_populated].sum())),
        "depopulated_cells": int(depopulated.sum()),
        "lost_pop_from_depop_cells": round(float(pop_2020[depopulated].sum())),
        "net_pop_change": round(float(diff.sum())),
        "median_cell_pct_change": round(float(np.median(pct_change)), 2),
        "p10_cell_pct_change": round(float(np.percentile(pct_change, 10)), 2),
        "p90_cell_pct_change": round(float(np.percentile(pct_change, 90)), 2),
        "cells_with_pop_decline": int((diff[both_populated] < -0.01).sum()),
        "cells_with_pop_growth": int((diff[both_populated] > 0.01).sum()),
    }])

    print("\n--- 2020 vs. 2025 Pixel-Level Change Audit ---", flush=True)
    print(change_summary.to_string(index=False), flush=True)

    conc_csv = "mmr_spatial_concentration_summary.csv"
    chg_csv = "mmr_pixel_change_2020_2025.csv"
    df_conc.to_csv(conc_csv, index=False)
    change_summary.to_csv(chg_csv, index=False)

    # Build 2-panel visualization
    plt.style.use("seaborn-v0_8-whitegrid")
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.2), dpi=200)

    # Panel A: Spatial Lorenz Curve (2020 vs 2025)
    lx20, ly20 = lorenz_curves[2020]
    lx25, ly25 = lorenz_curves[2025]
    g20 = df_conc.loc[df_conc["year"] == 2020, "gini"].values[0]
    g25 = df_conc.loc[df_conc["year"] == 2025, "gini"].values[0]

    ax1.plot([0, 100], [0, 100], linestyle="--", color="#6b7280", label="Uniform Distribution (Gini = 0)")
    ax1.plot(lx20, ly20, linewidth=2.2, color="#3b6998", label=f"2020 Inhabited Cells (Gini = {g20:.3f})")
    ax1.plot(lx25, ly25, linewidth=2.2, linestyle=":", color="#e07a5f", label=f"2025 Inhabited Cells (Gini = {g25:.3f})")
    ax1.set_title("A. Spatial Population Concentration (Lorenz Curve)\nAcross ~4.95M Inhabited 100m Grid Cells", fontsize=11, fontweight="bold")
    ax1.set_xlabel("Cumulative % of Inhabited 100m Cells (Least to Most Dense)", fontsize=9.5)
    ax1.set_ylabel("Cumulative % of Myanmar Population", fontsize=9.5)
    ax1.legend(loc="upper left", fontsize=8.5, frameon=True)

    # Panel B: Distribution of Cell-Level % Population Change (2020 -> 2025)
    clipped_pct = np.clip(pct_change, -25, 50)
    ax2.hist(clipped_pct, bins=75, color="#2a9d8f", edgecolor="white", alpha=0.88)
    ax2.axvline(0, color="#111827", linestyle="--", linewidth=1.2, label="0% Change")
    ax2.axvline(np.median(pct_change), color="#e76f51", linestyle="-", linewidth=1.8,
                label=f"Median Cell Growth ({np.median(pct_change):.2f}%)")
    ax2.set_title("B. Cell-Level Population Growth Distribution (2020–2025)\nPersistent Populated 100m Cells (Clipped at -25% / +50%)", fontsize=11, fontweight="bold")
    ax2.set_xlabel("5-Year Cell Population Change (%)", fontsize=9.5)
    ax2.set_ylabel("Number of 100m Grid Cells", fontsize=9.5)
    ax2.set_yscale("log")
    ax2.legend(loc="upper right", fontsize=8.5, frameon=True)

    plt.tight_layout()
    os.makedirs("imgs", exist_ok=True)
    png_path = "imgs/mmr_concentration_and_change.png"
    fig.savefig(png_path, bbox_inches="tight")
    plt.close(fig)

    upload_to_s3(conc_csv, "text/csv")
    upload_to_s3(chg_csv, "text/csv")
    upload_to_s3(png_path, "image/png")


if __name__ == "__main__":
    main()