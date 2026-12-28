# Medallion Best Practices

Synthetic examples only; complements existing src/, sql/, tests/.

## Bronze
- Raw and immutable; add ingest timestamp, source, batch ID, file hash; partition by ingest date.
- No business logic; schema-on-read with contract checks and quarantine on drift.

## Silver
- Clean, cast, trim, conform codes; dedupe on business key keeping latest; handle late/deleted records.
- SCD Type 1/2 documented per dimension; DECIMAL money; UTC timestamps.
- Quality gates: unique/not-null keys, accepted values, referential integrity, freshness.

## Gold
- Star schema / aggregates at declared grain; metrics defined once; reconcile totals back to Silver.
- Optimize for BI: partition/cluster/sort, compaction, semantic model, RLS.

## Cross-cutting
- Idempotent, replayable, parameterized; lineage and control totals per run; alerts on SLA/quality failure.
- Secrets via managed identity/Key Vault; least privilege; PII masking; retention and DR tested.
- Backfill by partition without duplicating; never hand-edit Gold.
