import argparse
from pathlib import Path
from urllib.parse import urlsplit

import matplotlib.pyplot as plt
from matplotlib.colors import TwoSlopeNorm
import numpy as np
import pandas as pd
import pyarrow.fs as pafs

DEFAULT_INPUT = (
    "s3://dsan-6000-jenimu-final-bucket/derived/spark_runs/"
    "job3_exposure/source=worldpop/"
)
REQUIRED_COLUMNS = {"year", "buffer_km", "max_geo_precision"}


def read_input(path: str) -> pd.DataFrame:
    """Read CSV or Parquet from local storage or S3 using the AWS credential chain."""
    is_csv = path.lower().endswith(".csv")
    if not path.startswith("s3://"):
        return pd.read_csv(path) if is_csv else pd.read_parquet(path)

    parsed = urlsplit(path)
    if not parsed.netloc:
        raise ValueError(f"Invalid S3 input path: {path}")
    filesystem = pafs.S3FileSystem()
    object_path = f"{parsed.netloc}{parsed.path}"
    if is_csv:
        with filesystem.open_input_file(object_path) as source:
            return pd.read_csv(source)
    return pd.read_parquet(object_path, filesystem=filesystem)


def calculate_sensitivity(
    df: pd.DataFrame,
    baseline_buffer: float = 1.0,
    baseline_precision: int = 2,
    metric: str = "exposed_pop_t",
) -> pd.DataFrame:
    """Calculate within-year percentage changes from the baseline estimate."""
    required = REQUIRED_COLUMNS | {metric}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Input is missing required columns: {', '.join(sorted(missing))}")

    data = df[["year", "buffer_km", "max_geo_precision", metric]].copy()
    for column in data.columns:
        data[column] = pd.to_numeric(data[column], errors="raise")
    if data.empty:
        raise ValueError("Input contains no exposure estimates")
    if data.isna().any().any():
        raise ValueError("Input contains null values in sensitivity columns")
    if not np.isfinite(data.to_numpy(dtype=float)).all():
        raise ValueError("Sensitivity columns must contain finite numeric values")
    if data.duplicated(["year", "buffer_km", "max_geo_precision"]).any():
        raise ValueError("Input has duplicate year/buffer/precision combinations")
    if (data[metric] < 0).any():
        raise ValueError(f"{metric} must be non-negative")

    baseline = data.loc[
        (data["buffer_km"] == baseline_buffer)
        & (data["max_geo_precision"] == baseline_precision),
        ["year", metric],
    ].rename(columns={metric: "baseline_estimate"})
    years = data["year"].drop_duplicates()
    if set(baseline["year"]) != set(years):
        absent = sorted(set(years) - set(baseline["year"]))
        raise ValueError(
            "Baseline combination "
            f"(buffer={baseline_buffer:g} km, precision<={baseline_precision}) "
            f"is missing for year(s): {absent}"
        )
    if (baseline["baseline_estimate"] == 0).any():
        zero_years = baseline.loc[baseline["baseline_estimate"] == 0, "year"].tolist()
        raise ValueError(f"Cannot calculate percentage differences for zero baseline in year(s): {zero_years}")

    data = data.merge(baseline, on="year", validate="many_to_one")
    data["pct_difference"] = (
        (data[metric] - data["baseline_estimate"]) / data["baseline_estimate"] * 100
    )
    return data


def plot_sensitivity(
    data: pd.DataFrame,
    output_path: Path,
    baseline_buffer: float,
    baseline_precision: int,
    metric: str,
) -> None:
    years = sorted(data["year"].unique())
    buffers = sorted(data["buffer_km"].unique())
    precisions = sorted(data["max_geo_precision"].unique())
    ncols = min(3, len(years))
    nrows = int(np.ceil(len(years) / ncols))
    fig, axes = plt.subplots(
        nrows,
        ncols,
        figsize=(4.8 * ncols, 3.8 * nrows),
        squeeze=False,
        constrained_layout=True,
    )

    largest_change = float(data["pct_difference"].abs().max())
    color_limit = max(largest_change, 1.0)
    norm = TwoSlopeNorm(vmin=-color_limit, vcenter=0, vmax=color_limit)
    image = None

    for ax, year in zip(axes.flat, years):
        year_data = data[data["year"] == year]
        grid = (
            year_data.pivot(
                index="max_geo_precision",
                columns="buffer_km",
                values="pct_difference",
            )
            .reindex(index=precisions, columns=buffers)
        )
        image = ax.imshow(grid.to_numpy(), cmap="RdBu_r", norm=norm, aspect="auto")
        ax.set_xticks(range(len(buffers)), [f"{value:g}" for value in buffers])
        ax.set_yticks(range(len(precisions)), [f"≤{value}" for value in precisions])
        ax.set_xlabel("Buffer radius (km)")
        ax.set_ylabel("Maximum geo precision")
        ax.set_title(f"{year}")

        for row_idx, precision in enumerate(precisions):
            for col_idx, buffer in enumerate(buffers):
                value = grid.loc[precision, buffer]
                label = "n/a" if pd.isna(value) else f"{value:+.1f}%"
                ax.text(col_idx, row_idx, label, ha="center", va="center", fontsize=9)

    for ax in axes.flat[len(years):]:
        ax.set_visible(False)

    fig.suptitle(
        f"Exposure sensitivity: {metric} vs. "
        f"{baseline_buffer:g} km, precision ≤{baseline_precision}",
        fontsize=14,
    )
    fig.colorbar(image, ax=axes.flat[:len(years)].tolist(), label="% difference from baseline")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output_path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Plot annual exposure-estimate sensitivity to buffer and location precision."
    )
    parser.add_argument("--input", default=DEFAULT_INPUT, help="Local or S3 CSV/Parquet input")
    parser.add_argument("--output", type=Path, default=Path("imgs/exposure_sensitivity.png"))
    parser.add_argument("--baseline-buffer", type=float, default=1.0, help="Reference buffer in km")
    parser.add_argument("--baseline-precision", type=int, default=2, help="Reference maximum geo precision")
    parser.add_argument("--metric", default="exposed_pop_t", help="Population estimate column to compare")
    args = parser.parse_args()

    df = read_input(args.input)
    sensitivity = calculate_sensitivity(
        df,
        baseline_buffer=args.baseline_buffer,
        baseline_precision=args.baseline_precision,
        metric=args.metric,
    )

    csv_path = args.output.with_suffix(".csv")
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    sensitivity.to_csv(csv_path, index=False)
    plot_sensitivity(
        sensitivity,
        args.output,
        args.baseline_buffer,
        args.baseline_precision,
        args.metric,
    )
    print(f"Saved sensitivity chart: {args.output}")
    print(f"Saved percentage differences: {csv_path}")


if __name__ == "__main__":
    main()
