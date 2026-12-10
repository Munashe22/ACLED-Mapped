import unittest

import h3
import pandas as pd

from Dashboard.exposure import (
    cells_in_event_buffers,
    estimate_event_populations,
    summarize_population_trend,
)


class EventPopulationTests(unittest.TestCase):
    def test_population_uses_cells_within_each_event_buffer(self):
        center_cell = h3.latlng_to_cell(19.75, 96.1, 9)
        latitude, longitude = h3.cell_to_latlng(center_cell)
        events = pd.DataFrame(
            {
                "latitude": [latitude, latitude],
                "longitude": [longitude, longitude],
            }
        )

        estimates = estimate_event_populations(
            events,
            {center_cell: 123.0},
            buffer_km=0.001,
        )

        self.assertEqual(estimates.tolist(), [123.0, 123.0])

    def test_fixed_area_cells_are_deduplicated_across_events(self):
        center_cell = h3.latlng_to_cell(19.75, 96.1, 9)
        latitude, longitude = h3.cell_to_latlng(center_cell)
        events = pd.DataFrame(
            {
                "latitude": [latitude, latitude],
                "longitude": [longitude, longitude],
            }
        )

        cells = cells_in_event_buffers(events, buffer_km=0.001)

        self.assertEqual(cells, {center_cell})

    def test_population_trend_calculates_annual_and_baseline_changes(self):
        trend = summarize_population_trend(
            {2020: 100.0, 2021: 110.0, 2022: 99.0},
            [2020, 2021, 2022],
        )

        self.assertEqual(trend["change_from_previous"].tolist(), [0.0, 10.0, -11.0])
        for actual, expected in zip(
            trend["pct_change_from_previous"],
            [0.0, 10.0, -10.0],
        ):
            self.assertAlmostEqual(actual, expected)
        for actual, expected in zip(
            trend["pct_change_from_baseline"],
            [0.0, 10.0, -1.0],
        ):
            self.assertAlmostEqual(actual, expected)

    def test_population_trend_reports_missing_year(self):
        with self.assertRaisesRegex(ValueError, "Missing population totals"):
            summarize_population_trend({2020: 100.0}, [2020, 2021])


if __name__ == "__main__":
    unittest.main()
