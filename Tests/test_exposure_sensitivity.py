import unittest

import pandas as pd

from Scripts.plot_exposure_sensitivity import calculate_sensitivity


class CalculateSensitivityTests(unittest.TestCase):
    def setUp(self):
        self.data = pd.DataFrame(
            [
                (2020, 1.0, 2, 100),
                (2020, 2.0, 2, 150),
                (2020, 1.0, 3, 120),
                (2020, 2.0, 3, 180),
            ],
            columns=["year", "buffer_km", "max_geo_precision", "exposed_pop_t"],
        )

    def test_percentages_use_per_year_baseline(self):
        result = calculate_sensitivity(self.data)
        differences = result.set_index(["buffer_km", "max_geo_precision"])["pct_difference"]
        self.assertEqual(differences.loc[(1.0, 2)], 0)
        self.assertEqual(differences.loc[(2.0, 2)], 50)
        self.assertEqual(differences.loc[(1.0, 3)], 20)
        self.assertEqual(differences.loc[(2.0, 3)], 80)

    def test_missing_baseline_is_reported(self):
        with self.assertRaisesRegex(ValueError, "missing for year"):
            calculate_sensitivity(self.data[self.data["buffer_km"] != 1.0])

    def test_zero_baseline_is_reported(self):
        data = self.data.copy()
        data.loc[(data["buffer_km"] == 1.0) & (data["max_geo_precision"] == 2), "exposed_pop_t"] = 0
        with self.assertRaisesRegex(ValueError, "zero baseline"):
            calculate_sensitivity(data)


if __name__ == "__main__":
    unittest.main()
