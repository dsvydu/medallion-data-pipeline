"""Synthetic medallion layer checks (stdlib)."""
bronze = [{"order_id": 1, "amount": 100.0}, {"order_id": 2, "amount": 25.0}, {"order_id": 2, "amount": 25.0}]
silver = [{"order_id": 1, "amount": 100.0}, {"order_id": 2, "amount": 25.0}]
gold_revenue = 125.0
print("bronze_rows", len(bronze), "silver_rows", len(silver))
print("silver_total", sum(r["amount"] for r in silver), "gold_revenue", gold_revenue)
assert len({r["order_id"] for r in silver}) == len(silver), "duplicate silver keys"
assert abs(sum(r["amount"] for r in silver) - gold_revenue) <= 0.01, "reconciliation diff"
print("gate: PASS")
