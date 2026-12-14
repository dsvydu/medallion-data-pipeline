"""
Medallion pipeline code sample: bronze -> silver -> gold.

Pure-Python core so it runs anywhere with no dependencies. The same three
stages run in production on Microsoft Fabric (OneLake / Lakehouse) or
Databricks (Delta Lake + Unity Catalog); `run_with_pyspark` at the bottom
shows that variant.

Patterns demonstrated:
  * bronze: append-only raw landing with ingestion lineage
  * silver: typing, latest-record-wins deduplication, data-quality
    quarantine (bad rows are kept with a reason, never silently dropped)
  * gold:   consumer-ready aggregates carrying RLS keys for semantic models
  * idempotency: re-running a batch produces the same silver/gold state
"""

from __future__ import annotations

import csv
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path


# --------------------------------------------------------------------------
# Bronze: land raw rows exactly as received, stamped with lineage.
# --------------------------------------------------------------------------

@dataclass
class BronzeRow:
    payload: dict
    source_file: str
    ingested_at: str


def ingest_bronze(csv_path: str | Path) -> list[BronzeRow]:
    now = datetime.now(timezone.utc).isoformat()
    with open(csv_path, newline="", encoding="utf-8") as fh:
        return [
            BronzeRow(payload=row, source_file=Path(csv_path).name, ingested_at=now)
            for row in csv.DictReader(fh)
        ]


# --------------------------------------------------------------------------
# Silver: type, validate, deduplicate. Failures go to quarantine.
# --------------------------------------------------------------------------

@dataclass
class SilverOrder:
    order_id: str
    customer_id: str
    region: str
    order_date: str
    quantity: int
    unit_price: float
    updated_at: str
    source_file: str

    @property
    def line_total(self) -> float:
        return round(self.quantity * self.unit_price, 2)


@dataclass
class QuarantinedRow:
    payload: dict
    reason: str
    source_file: str


def _validate(row: BronzeRow) -> SilverOrder | QuarantinedRow:
    p = row.payload
    if not p.get("order_id"):
        return QuarantinedRow(p, "missing order_id", row.source_file)
    if not p.get("customer_id"):
        return QuarantinedRow(p, "missing customer_id", row.source_file)
    try:
        quantity = int(p["quantity"])
        unit_price = float(p["unit_price"])
    except (KeyError, TypeError, ValueError):
        return QuarantinedRow(p, "unparseable quantity/unit_price", row.source_file)
    if quantity <= 0:
        return QuarantinedRow(p, "quantity must be positive", row.source_file)
    if unit_price < 0:
        return QuarantinedRow(p, "unit_price must be non-negative", row.source_file)
    return SilverOrder(
        order_id=p["order_id"].strip(),
        customer_id=p["customer_id"].strip(),
        region=(p.get("region") or "UNKNOWN").strip(),
        order_date=p["order_date"].strip(),
        quantity=quantity,
        unit_price=unit_price,
        updated_at=p["updated_at"].strip(),
        source_file=row.source_file,
    )


def build_silver(bronze: list[BronzeRow]) -> tuple[list[SilverOrder], list[QuarantinedRow]]:
    """Latest record wins per order_id (upsert semantics -> idempotent)."""
    latest: dict[str, SilverOrder] = {}
    quarantine: list[QuarantinedRow] = []
    for row in bronze:
        result = _validate(row)
        if isinstance(result, QuarantinedRow):
            quarantine.append(result)
            continue
        existing = latest.get(result.order_id)
        if existing is None or result.updated_at > existing.updated_at:
            latest[result.order_id] = result
    return sorted(latest.values(), key=lambda o: o.order_id), quarantine


# --------------------------------------------------------------------------
# Gold: daily revenue by region, keyed for row-level security in Power BI.
# --------------------------------------------------------------------------

@dataclass
class GoldDailyRevenue:
    order_date: str
    region: str          # doubles as the RLS key in the semantic model
    order_count: int = 0
    units_sold: int = 0
    revenue: float = field(default=0.0)


def build_gold(silver: list[SilverOrder]) -> list[GoldDailyRevenue]:
    buckets: dict[tuple[str, str], GoldDailyRevenue] = defaultdict(
        lambda: GoldDailyRevenue(order_date="", region="")
    )
    for order in silver:
        key = (order.order_date, order.region)
        bucket = buckets[key]
        bucket.order_date, bucket.region = key
        bucket.order_count += 1
        bucket.units_sold += order.quantity
        bucket.revenue = round(bucket.revenue + order.line_total, 2)
    return [buckets[k] for k in sorted(buckets)]


# --------------------------------------------------------------------------
# Production variant (Databricks / Fabric Spark). Not run by the sample CLI.
# --------------------------------------------------------------------------

def run_with_pyspark(spark, bronze_path: str, silver_table: str, gold_table: str) -> None:  # pragma: no cover
    """Same medallion logic at scale: Delta merge for silver, aggregate for gold."""
    from delta.tables import DeltaTable
    from pyspark.sql import functions as F

    bronze = (
        spark.read.option("header", True).csv(bronze_path)
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.input_file_name())
    )
    valid = bronze.filter(
        F.col("order_id").isNotNull()
        & F.col("customer_id").isNotNull()
        & (F.col("quantity").cast("int") > 0)
    )
    # Latest record wins, then merge (upsert) so re-runs are idempotent.
    from pyspark.sql.window import Window

    deduped = (
        valid.withColumn(
            "rn", F.row_number().over(
                Window.partitionBy("order_id").orderBy(F.col("updated_at").desc())
            )
        )
        .filter(F.col("rn") == 1)
        .drop("rn")
    )
    (
        DeltaTable.forName(spark, silver_table).alias("t")
        .merge(deduped.alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    gold = (
        spark.table(silver_table)
        .groupBy("order_date", "region")
        .agg(
            F.count("*").alias("order_count"),
            F.sum("quantity").alias("units_sold"),
            F.round(F.sum(F.col("quantity") * F.col("unit_price")), 2).alias("revenue"),
        )
    )
    gold.write.format("delta").mode("overwrite").saveAsTable(gold_table)


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: python3 medallion_pipeline.py <orders.csv>")
        return 2
    bronze = ingest_bronze(argv[1])
    silver, quarantine = build_silver(bronze)
    gold = build_gold(silver)

    print(f"bronze rows landed : {len(bronze)}")
    print(f"silver orders      : {len(silver)} (deduplicated, typed)")
    print(f"quarantined rows   : {len(quarantine)}")
    for q in quarantine:
        print(f"  - {q.payload.get('order_id') or '(no id)'}: {q.reason}")
    print("\ngold: daily revenue by region")
    for g in gold:
        print(f"  {g.order_date}  {g.region:<10} orders={g.order_count} "
              f"units={g.units_sold} revenue=${g.revenue:,.2f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
