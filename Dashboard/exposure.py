import math
from collections.abc import Iterable

import h3
import pandas as pd


def cells_within_km(
    latitude: float,
    longitude: float,
    max_km: float,
    resolution: int = 9,
) -> list[tuple[str, float]]:
    if not math.isfinite(max_km) or max_km <= 0:
        raise ValueError(f"Buffer radius must be positive and finite, got {max_km}")

    point = (latitude, longitude)
    origin = h3.latlng_to_cell(latitude, longitude, resolution)
    cells = []
    ring = 0

    while True:
        ring_min = float("inf")
        for cell in h3.grid_ring(origin, ring):
            distance = h3.great_circle_distance(
                point,
                h3.cell_to_latlng(cell),
                unit="km",
            )
            ring_min = min(ring_min, distance)
            if distance <= max_km:
                cells.append((cell, distance))
        if ring >= 1 and ring_min > max_km:
            return cells
        ring += 1


def estimate_event_populations(
    events: pd.DataFrame,
    population_by_cell: dict[str, float],
    buffer_km: float,
) -> pd.Series:
    by_coordinate = {}
    estimates = []

    for row in events.itertuples(index=False):
        coordinate = (float(row.latitude), float(row.longitude))
        if coordinate not in by_coordinate:
            by_coordinate[coordinate] = sum(
                population_by_cell.get(cell, 0.0)
                for cell, _ in cells_within_km(*coordinate, buffer_km)
            )
        estimates.append(by_coordinate[coordinate])

    return pd.Series(estimates, index=events.index, dtype="float64")


def cells_in_event_buffers(
    events: pd.DataFrame,
    buffer_km: float,
) -> set[str]:
    cells = set()
    for row in events.itertuples(index=False):
        coordinate = (float(row.latitude), float(row.longitude))
        cells.update(
            cell for cell, _ in cells_within_km(*coordinate, buffer_km)
        )
    return cells


def summarize_population_trend(
    population_by_year: dict[int, float],
    years: Iterable[int],
) -> pd.DataFrame:
    ordered_years = list(years)
    missing_years = set(ordered_years) - set(population_by_year)
    if missing_years:
        raise ValueError(f"Missing population totals for year(s): {sorted(missing_years)}")
    if not ordered_years:
        raise ValueError("At least one year is required")

    trend = pd.DataFrame(
        {
            "year": ordered_years,
            "population": [population_by_year[year] for year in ordered_years],
        }
    )
    baseline = float(trend.loc[0, "population"])
    if baseline <= 0:
        raise ValueError("Baseline population must be positive")

    previous = trend["population"].shift(1)
    if previous.iloc[1:].le(0).any():
        raise ValueError("Population must be positive to calculate percentage change")
    trend["change_from_previous"] = trend["population"].diff()
    trend["pct_change_from_previous"] = trend["population"].pct_change() * 100
    trend["pct_change_from_baseline"] = (trend["population"] / baseline - 1) * 100
    trend.loc[0, ["change_from_previous", "pct_change_from_previous"]] = 0.0
    return trend
