import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Class_Airflow", "dags"))

from slickdeals_config import raw_key, shift_hour, warehouse_key


class PartitionTests(unittest.TestCase):
    def test_previous_hour_same_day(self):
        self.assertEqual(shift_hour("2026-02-14", 10, -1), ("2026-02-14", 9))

    def test_previous_hour_crosses_midnight(self):
        self.assertEqual(shift_hour("2026-02-14", 0, -1), ("2026-02-13", 23))

    def test_raw_and_warehouse_keys(self):
        self.assertEqual(raw_key("raw", "2026-02-14", 9), "raw/date=2026-02-14/hour=9/deals.json")
        self.assertEqual(
            warehouse_key("data_warehouse", "deal_f", "2026-02-14", 9),
            "data_warehouse/deal_f/date=2026-02-14/hour=9/",
        )


if __name__ == "__main__":
    unittest.main()
