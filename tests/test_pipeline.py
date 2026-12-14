import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from medallion_pipeline import build_gold, build_silver, ingest_bronze

SAMPLE = Path(__file__).resolve().parents[1] / "data" / "orders_sample.csv"


class MedallionPipelineTest(unittest.TestCase):
    def setUp(self):
        self.silver, self.quarantine = build_silver(ingest_bronze(SAMPLE))

    def test_latest_record_wins_on_duplicate_order(self):
        ord_1001 = next(o for o in self.silver if o.order_id == "ORD-1001")
        self.assertEqual(ord_1001.quantity, 3)  # 11:30 update beats 08:00 original

    def test_bad_rows_are_quarantined_with_reasons(self):
        reasons = {q.payload["order_id"]: q.reason for q in self.quarantine}
        self.assertEqual(reasons["ORD-1003"], "quantity must be positive")
        self.assertEqual(reasons["ORD-1004"], "missing customer_id")
        self.assertEqual(reasons["ORD-1006"], "unparseable quantity/unit_price")
        self.assertEqual(len(self.silver), 4)

    def test_gold_revenue_by_region(self):
        gold = {(g.order_date, g.region): g for g in build_gold(self.silver)}
        self.assertEqual(gold[("2026-12-01", "US-EAST")].revenue, 149.97)
        self.assertEqual(gold[("2026-12-01", "US-WEST")].revenue, 129.00)
        self.assertEqual(gold[("2026-12-02", "US-WEST")].revenue, 301.00)
        self.assertEqual(gold[("2026-12-02", "US-CENTRAL")].revenue, 199.99)

    def test_rerun_is_idempotent(self):
        silver_again, _ = build_silver(ingest_bronze(SAMPLE))
        self.assertEqual(
            [(o.order_id, o.line_total) for o in self.silver],
            [(o.order_id, o.line_total) for o in silver_again],
        )


if __name__ == "__main__":
    unittest.main()
