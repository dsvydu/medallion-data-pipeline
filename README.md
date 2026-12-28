# Medallion Data Pipeline — Code Sample

**S. Vydyanadham Draksharam** · Data Architect (Microsoft Fabric / Azure / Databricks / Snowflake)

A small, self-contained sample of how I structure production data platforms:
a **bronze → silver → gold medallion pipeline** with data-quality gates,
idempotent upserts, and a governed gold layer ready for a Power BI semantic model.

> This is an original sample written for portfolio purposes on synthetic data.
> It reflects the patterns I use in production (Fabric OneLake / Databricks
> Delta Lake / Snowflake), not code from any employer or client system.

## Architecture

```
Source extracts (CSV / API / Event Hub)
        │
        ▼
┌──────────────┐   raw, append-only, schema-on-read,
│    BRONZE    │   ingestion timestamp + source file lineage
└──────┬───────┘
       ▼
┌──────────────┐   typed, deduplicated (latest record wins),
│    SILVER    │   data-quality rules enforced, bad rows quarantined
└──────┬───────┘
       ▼
┌──────────────┐   business-ready aggregates, conformed dimensions,
│     GOLD     │   row-level-security keys for Power BI / semantic models
└──────────────┘
```

## What's in here

| File | What it shows |
|---|---|
| `src/medallion_pipeline.py` | Bronze ingestion with lineage, silver cleansing + DQ quarantine, gold aggregation. Pure-Python core (runs anywhere) plus the equivalent PySpark/Delta implementation used on Databricks/Fabric. |
| `sql/gold_daily_revenue.sql` | The gold layer as a dbt-style SQL model (Snowflake/Fabric warehouse dialect), with incremental merge logic. |
| `tests/test_pipeline.py` | Unit tests: deduplication, DQ quarantine, gold totals, idempotent re-runs. |
| `data/orders_sample.csv` | Synthetic source extract, including deliberate duplicates and bad rows. |

## Design decisions worth noting

1. **Idempotency first.** Every layer can be re-run for the same business date
   without duplicating data — silver upserts on the natural key, gold rebuilds
   its partition. Re-runs are how pipelines survive real operations.
2. **Quarantine, don't drop.** Rows that fail data-quality rules land in a
   quarantine table with the failure reason, so issues are visible and
   replayable instead of silently lost.
3. **Lineage on every row.** Bronze stamps `ingested_at` and `source_file`;
   silver carries them forward. When a number is questioned, you can trace it.
4. **Gold is modelled for consumers.** Aggregates carry the keys a semantic
   model needs for RLS/OLS, so governance is designed in, not bolted on.

## Run it

```bash
python3 src/medallion_pipeline.py data/orders_sample.csv
python3 -m unittest discover -s tests -v
```

No dependencies for the core sample. The PySpark variant in the same file is
what runs on Databricks / Fabric Spark at production scale.

## Background

17 years across healthcare, education, retail, telecom, banking, and supply
chain. Current: Data Architect at Nemours Children's Health (Microsoft Fabric,
OneLake, medallion architecture, Power BI semantic models with RLS/OLS).
Previously: Utah State Board of Education (Fabric, Databricks/Unity Catalog,
Event Hub, Stream Analytics, Purview, Azure OpenAI), CONA/Coca-Cola, GAP,
T-Mobile, Groupe PSA, Daimler, KBC Bank.

Core stack: Microsoft Fabric · Azure Synapse · Databricks · Snowflake ·
Azure Data Factory · PySpark · dbt · Power BI.

## Best practices, scripts, and checks (added)

- `best-practices.md` - medallion design, idempotency, quarantine, lineage, reconciliation, cost/performance.
- `scripts/medallion_checks.sql` - Bronze/Silver/Gold control totals and duplicate/orphan checks (synthetic).
- `scripts/run_checks.py` - synthetic layer checks (stdlib).
- `checks/validation-rules.md` - promotion gates between layers.

Promotion rule: a layer is published only when key, domain, freshness, and reconciliation checks pass or failures are quarantined with reason codes and alerted. See also data-engineering, data-architect, and data-reconciliation repos.

## Architecture data flow (Mermaid)

```mermaid
flowchart LR
  S[Source extracts CSV/API/Event Hub] --> I[Ingest with lineage]
  I --> B[(Bronze raw append-only)]
  B --> Q{DQ gates}
  Q -->|pass| SV[(Silver typed deduped)]
  Q -->|fail| X[Quarantine]
  SV --> G[(Gold aggregates + RLS keys)]
  G --> SM[Power BI semantic model]
  SM --> BI[Reports]
```

**Components:** Ingestion stamps lineage into Bronze; DQ gates promote deduped rows to Silver or quarantine; Gold aggregates carry RLS keys for the semantic model/BI. Idempotent upserts make re-runs safe.

## Artifacts

| Artifact | Description | Location | Owner | Lifecycle |
|---|---|---|---|---|
| Pipeline code | Bronze/Silver/Gold logic | src/medallion_pipeline.py | Data Engineering | Tests, versioned |
| Gold SQL model | dbt-style Gold | sql/gold_daily_revenue.sql | Analytics Engineering | Reviewed |
| Tests | Dedupe/DQ/idempotency | tests/test_pipeline.py | Data Engineering | CI |
| Synthetic data | Sample extract | data/orders_sample.csv | Data Engineering | Synthetic only |
| Checks/scripts | Validation | checks/, scripts/ | Data Engineering | Scheduled gates |
| Semantic model/reports | BI consumption | Power BI workspace | BI team | Certified |
