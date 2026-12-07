import math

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
