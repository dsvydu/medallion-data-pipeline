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

## Architecture data flow

```mermaid
flowchart LR
  S[Sources] --> I[Ingest] --> B[(Bronze)] --> SV[(Silver)] --> G[(Gold)] --> BI[Power BI]
  Q{DQ/recon gates} -.-> SV
  Q -.-> G
```

**Components:** Bronze raw, Silver conformed, Gold aggregates for BI, with DQ/reconciliation gates. See README for detailed diagram.

## Artifacts

| Artifact | Description | Location | Owner | Lifecycle |
|---|---|---|---|---|
| Code/SQL/tests/data | Pipeline sample | src/, sql/, tests/, data/ | Data Engineering | CI, synthetic only |
| Scripts/checks | Validation | scripts/, checks/ | Data Engineering | Scheduled gates |
| Semantic model/reports | BI | Power BI | BI team | Certified |
