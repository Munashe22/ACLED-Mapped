import argparse
import os
from pathlib import Path

import matplotlib.pyplot as plt
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.fs as pafs

from exposure import cells_in_event_buffers, summarize_population_trend


BUCKET = "dsan-6000-jenimu-final-bucket"
ACLED_PATH = "dsan6000-data/acled_events.parquet"
POPULATION_PATH = f"{BUCKET}/derived/spark_runs/pop_h3_res9/source=worldpop/"
YEARS = tuple(range(2020, 2026))
BUFFER_KM = 5
DEFAULT_AREA_YEAR = 2020
DEFAULT_MAX_GEO_PRECISION = 2


def get_s3_filesystem() -> pafs.S3FileSystem:
    region = os.environ.get("AWS_DEFAULT_REGION")
    if region:
        return pafs.S3FileSystem(region=region)
    return pafs.S3FileSystem()


def load_events(
    filesystem: pafs.S3FileSystem,
    area_year: int,
    max_geo_precision: int,
) -> pd.DataFrame:
    dataset = ds.dataset(ACLED_PATH, filesystem=filesystem, format="parquet")
    filters = (
        (ds.field("country") == "Myanmar")
        & (ds.field("fatalities") >= 1)
        & (ds.field("year") == area_year)
        & (ds.field("geo_precision") <= max_geo_precision)
    )
    events = dataset.to_table(
        columns=["latitude", "longitude"],
        filter=filters,
    ).to_pandas()
    events = events.dropna(subset=["latitude", "longitude"])
    valid_coordinates = (
        events["latitude"].between(-90, 90)
        & events["longitude"].between(-180, 180)
    )
    return events.loc[valid_coordinates].reset_index(drop=True)


def load_fixed_area_totals(
    filesystem: pafs.S3FileSystem,
    cells: list[str],
) -> dict[int, float]:
    dataset = ds.dataset(
        POPULATION_PATH,
        filesystem=filesystem,
        format="parquet",
        partitioning="hive",
    )
    filters = (
        (ds.field("iso3") == "MMR")
        & ds.field("year").isin(YEARS)
        & ds.field("cell").isin(cells)
    )
    population = dataset.to_table(
        columns=["year", "cell", "pop"],
        filter=filters,
    ).to_pandas()
    return population.groupby("year")["pop"].sum().to_dict()


def plot_waterfall(
    trend: pd.DataFrame,
    output_path: Path,
    area_year: int,
    max_geo_precision: int,
) -> None:
    populations = trend["population"].tolist()
    years = trend["year"].tolist()
    figure, axis = plt.subplots(figsize=(11, 5))

    axis.bar(0, populations[0], color="#2b6db2")
    axis.text(
        0,
        populations[0],
        f"{populations[0]:,.0f}",
        ha="center",
        va="bottom",
        fontsize=9,
    )
    for index in range(1, len(years)):
        previous = populations[index - 1]
        current = populations[index]
        change = current - previous
        axis.bar(
            index,
            abs(change),
            bottom=min(previous, current),
            color="#2e8b57" if change >= 0 else "#cd5c5c",
        )
        axis.plot(
            [index - 1 + 0.4, index - 0.4],
            [previous, previous],
            color="gray",
            linewidth=0.8,
        )
        axis.text(
            index,
            max(previous, current),
            f"{change:+,.0f}\n"
            f"({trend.loc[index, 'pct_change_from_previous']:+.1f}%)",
            ha="center",
            va="bottom",
            fontsize=9,
        )

    axis.set_xticks(range(len(years)), [str(year) for year in years])
    axis.set_ylabel("Population")
    axis.set_title(
        f"Population change in fixed {area_year} conflict areas\n"
        f"5 km from fatal events (location precision ≤{max_geo_precision})"
    )
    axis.set_ylim(0, max(populations) * 1.18)
    axis.spines[["top", "right"]].set_visible(False)
    figure.tight_layout()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    figure.savefig(output_path, dpi=180, bbox_inches="tight")
    plt.close(figure)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Plot population change from 2020 to 2025 in the fixed union of "
            "5 km buffers around fatal Myanmar events for a selected area year."
        )
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("imgs/fixed_area_population_change.png"),
        help="Output PNG path; a CSV summary is written beside it.",
    )
    parser.add_argument(
        "--area-year",
        type=int,
        choices=YEARS,
        default=DEFAULT_AREA_YEAR,
        help="Year of fatal-event locations used to define the fixed areas.",
    )
    parser.add_argument(
        "--max-geo-precision",
        type=int,
        choices=(1, 2, 3),
        default=DEFAULT_MAX_GEO_PRECISION,
        help="Include events with geo_precision at or below this threshold.",
    )
    args = parser.parse_args()

    filesystem = get_s3_filesystem()
    events = load_events(filesystem, args.area_year, args.max_geo_precision)
    cells = sorted(cells_in_event_buffers(events, BUFFER_KM))
    if not cells:
        raise ValueError(
            f"No valid {args.area_year} fatal-event buffers are available."
        )

    totals = load_fixed_area_totals(filesystem, cells)
    trend = summarize_population_trend(
        {int(year): float(total) for year, total in totals.items()},
        YEARS,
    )
    trend = trend.assign(
        area_year=args.area_year,
        max_geo_precision=args.max_geo_precision,
        buffer_km=BUFFER_KM,
    )
    csv_path = args.output.with_suffix(".csv")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    trend.to_csv(csv_path, index=False)
    plot_waterfall(
        trend,
        args.output,
        args.area_year,
        args.max_geo_precision,
    )
    population_2025 = trend.loc[trend["year"] == 2025, "population"].iloc[0]
    print(
        f"Area definition: {len(events):,} fatal events, "
        f"{len(cells):,} unique H3 cells, {BUFFER_KM} km, "
        f"location precision<={args.max_geo_precision}"
    )
    print(f"2025 population in these areas: {population_2025:,.0f}")
    print(f"Saved waterfall chart: {args.output}")
    print(f"Saved population summary: {csv_path}")


if __name__ == "__main__":
    main()
