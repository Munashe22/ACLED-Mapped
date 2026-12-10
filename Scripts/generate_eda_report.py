import base64
from io import BytesIO
import os
import boto3
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import rasterio

BUCKET = "dsan-6000-jenimu-final-bucket"
S3_REPORT_PREFIX = "derived/worldpop_eda"
UPLOAD_TO_S3 = True  # Automatically shares report & figure in your group S3 bucket


def get_2025_maps():
    """Fetches downsampled 2025 population and DUG L1 grids for visual verification."""
    pop_vsi = f"/vsis3/{BUCKET}/worldpop/pop_counts/iso3=MMR/year=2025/mmr_pop_2025_CN_100m_R2025A_v1.tif"
    dug_vsi = f"/vsis3/{BUCKET}/worldpop/degree_urbanisation/iso3=MMR/year=2025/MMR_DUG_2025_GRID_L1_R2025A_v1.tif"

    # Downsample 100m population raster by 10x (~1km) for fast, crisp plotting
    with rasterio.open(pop_vsi) as src:
        out_h, out_w = src.height // 10, src.width // 10
        pop_arr = src.read(1, out_shape=(out_h, out_w), masked=True)
        pop_bounds = src.bounds

    with rasterio.open(dug_vsi) as src:
        dug_arr = src.read(1, masked=True)
        dug_bounds = src.bounds

    return pop_arr, pop_bounds, dug_arr, dug_bounds


def build_figure(df_pop: pd.DataFrame, df_dug: pd.DataFrame) -> str:
    """Builds a 3-panel publication-grade EDA figure and saves PNG + returns base64."""
    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axes = plt.subplots(1, 3, figsize=(18, 5.8), dpi=200)

    # Panel A: Total Population & Vulnerable Cohorts (2020-2025)
    ax1 = axes[0]
    years = df_pop["year"].astype(str)
    tot_m = df_pop["total_pop"] / 1e6
    u5_m = df_pop["under_5_pop"] / 1e6
    o65_m = df_pop["over_65_pop"] / 1e6

    bars = ax1.bar(years, tot_m, color="#3b6998", alpha=0.85, label="Total Population")
    ax1.set_title("A. Myanmar Population & Vulnerable Cohorts\n(WorldPop R2025A 100m Constrained)", fontsize=11, fontweight="bold")
    ax1.set_ylabel("Population (Millions)", fontsize=10)
    ax1.set_ylim(0, tot_m.max() * 1.18)
    for bar, val in zip(bars, tot_m):
        ax1.text(bar.get_x() + bar.get_width() / 2, val + 0.8, f"{val:.1f}M", ha="center", va="bottom", fontsize=8.5)

    ax1_sub = ax1.twinx()
    ax1_sub.plot(years, u5_m, marker="o", color="#e07a5f", linewidth=2.2, label="Under 5 (M)")
    ax1_sub.plot(years, o65_m, marker="s", color="#2a9d8f", linewidth=2.2, label="Age 65+ (M)")
    ax1_sub.set_ylabel("Vulnerable Cohort (Millions)", fontsize=10, color="#333333")
    ax1_sub.set_ylim(0, max(u5_m.max(), o65_m.max()) * 1.35)
    ax1_sub.grid(False)

    # Combined legend
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax1_sub.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc="upper left", fontsize=8.5, frameon=True)

    # Panel B: Degree of Urbanisation (L1 Grid Cell Counts)
    ax2 = axes[1]
    class_cols = [c for c in df_dug.columns if c.startswith("class_")]
    dug_labels = {
        "class_1": "Rural (Class 1)",
        "class_2": "Urban Cluster / Town (Class 2)",
        "class_3": "Urban Centre / City (Class 3)",
        "class_11": "Very Low Density Rural",
        "class_12": "Low Density Rural",
        "class_13": "Rural Cluster",
        "class_21": "Suburban / Peri-Urban",
        "class_22": "Semi-Dense Urban Cluster",
        "class_23": "Dense Urban Cluster",
        "class_30": "Urban Centre",
    }
    for col in sorted(class_cols):
        lbl = dug_labels.get(col, col)
        ax2.plot(years, df_dug[col] / 1000.0, marker="o", linewidth=2, label=lbl)

    ax2.set_title("B. Degree of Urbanisation (L1 1km Grid)\nCell Distribution Across 2020–2025", fontsize=11, fontweight="bold")
    ax2.set_ylabel("Grid Cells (Thousands)", fontsize=10)
    ax2.set_yscale("log")
    ax2.legend(loc="best", fontsize=8, frameon=True)

    # Panel C: Spatial Distribution of 2025 Population Counts
    ax3 = axes[2]
    pop_arr, pop_bounds, _, _ = get_2025_maps()
    # Log-scale visualization so both rural settlements and Yangon/Mandalay stand out
    pop_plot = np.ma.log10(np.ma.masked_less_equal(pop_arr, 0))
    im = ax3.imshow(
        pop_plot,
        cmap="magma_r",
        extent=[pop_bounds.left, pop_bounds.right, pop_bounds.bottom, pop_bounds.top],
        aspect="auto",
    )
    ax3.set_title("C. Spatial Settlement Footprint (2025)\nLog10 Populated Grid Cells (EPSG:4326)", fontsize=11, fontweight="bold")
    ax3.set_xlabel("Longitude", fontsize=9.5)
    ax3.set_ylabel("Latitude", fontsize=9.5)
    cbar = plt.colorbar(im, ax=ax3, fraction=0.046, pad=0.04)
    cbar.set_label("Log10(People per cell)", fontsize=8.5)

    plt.tight_layout()
    os.makedirs("imgs", exist_ok=True)
    png_path = "imgs/mmr_worldpop_eda_dashboard.png"
    fig.savefig(png_path, bbox_inches="tight")

    buf = BytesIO()
    fig.savefig(buf, format="png", bbox_inches="tight")
    plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode("utf-8"), png_path


def build_html_report(df_pop: pd.DataFrame, df_dug: pd.DataFrame, img_b64: str) -> str:
    html_path = "mmr_worldpop_eda_report.html"
    html_content = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Myanmar (2020–2025) WorldPop Spatial EDA Report</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 40px auto; max-width: 1100px; color: #1f2937; line-height: 1.5; }}
  h1 {{ border-bottom: 2px solid #2563eb; padding-bottom: 8px; color: #111827; }}
  h2 {{ color: #1e3a8a; margin-top: 32px; }}
  .meta-box {{ background: #f3f4f6; border-left: 4px solid #2563eb; padding: 14px 18px; border-radius: 4px; margin-bottom: 24px; }}
  table {{ border-collapse: collapse; width: 100%; margin: 16px 0; font-size: 0.92rem; }}
  th, td {{ border: 1px solid #d1d5db; padding: 8px 12px; text-align: right; }}
  th {{ background-color: #1e3a8a; color: white; text-align: right; }}
  td:first-child, th:first-child, td:nth-child(2), th:nth-child(2), td:nth-child(3), th:nth-child(3) {{ text-align: left; }}
  tr:nth-child(even) {{ background-color: #f9fafb; }}
  img {{ max-width: 100%; border: 1px solid #e5e7eb; border-radius: 6px; margin-top: 12px; }}
</style>
</head>
<body>
  <h1>Exploratory Data Analysis: WorldPop R2025A Rasters (Myanmar, 2020–2025)</h1>
  <div class="meta-box">
    <strong>S3 Source Bucket:</strong> <code>s3://{BUCKET}/worldpop/</code> (126 GeoTIFFs, 3.8 GiB)<br>
    <strong>CRS &amp; Projection Audit:</strong> Population &amp; Age/Sex rasters are in <code>EPSG:4326</code> (WGS 84 Geographic, <code>100m</code> / 3 arc-sec); Degree of Urbanisation (DUG L1/L2) rasters are in <code>ESRI:54009</code> (World Mollweide Equal-Area, <code>1000m x 1000m</code>).<br>
    <strong>Pipeline Implication:</strong> ACLED event coordinates (<code>EPSG:4326</code>) must be transformed to <code>ESRI:54009</code> when sampling DUG classes, and projected to an equal-area/metric CRS (e.g., <code>ESRI:54009</code> or UTM 46N/47N) before drawing <em>X</em> km exposure buffers over the 100m population grids.
  </div>

  <h2>1. Visual Summary &amp; Spatial Footprint</h2>
  <img src="data:image/png;base64,{img_b64}" alt="Myanmar WorldPop EDA Dashboard">

  <h2>2. Annual Population Counts &amp; Vulnerable Demographic Breakdown (100m Constrained)</h2>
  {df_pop.to_html(index=False)}

  <h2>3. Degree of Urbanisation Grid Audit (DUG L1, 1km Resolution)</h2>
  {df_dug.to_html(index=False)}
</body>
</html>
"""
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(html_content)
    return html_path


def main():
    df_pop = pd.read_csv("mmr_worldpop_eda_summary.csv")
    df_dug = pd.read_csv("mmr_dug_eda_summary.csv")

    img_b64, png_path = build_figure(df_pop, df_dug)
    html_path = build_html_report(df_pop, df_dug, img_b64)
    print(f"Generated {png_path} and {html_path}")

    if UPLOAD_TO_S3:
        s3 = boto3.client("s3")
        for local_file, ctype in [(png_path, "image/png"), (html_path, "text/html")]:
            key = f"{S3_REPORT_PREFIX}/{os.path.basename(local_file)}"
            s3.upload_file(local_file, BUCKET, key, ExtraArgs={"ContentType": ctype})
            print(f"Uploaded -> https://{BUCKET}.s3.amazonaws.com/{key}")


if __name__ == "__main__":
    main()