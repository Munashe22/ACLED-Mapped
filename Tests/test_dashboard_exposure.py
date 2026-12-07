import unittest

import h3
import pandas as pd

from Dashboard.exposure import estimate_event_populations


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


if __name__ == "__main__":
    unittest.main()
