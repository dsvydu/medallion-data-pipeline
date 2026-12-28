# Validation Rules - Medallion Promotion Gates

| Transition | Gate |
|---|---|
| Source -> Bronze | Schema/volume/freshness within tolerance; hash/batch recorded |
| Bronze -> Silver | Keys not null/unique after dedupe; domains valid; quarantine rate below threshold |
| Silver -> Gold | Referential integrity; totals reconcile within 0.01; grain verified |
| Gold -> BI | Freshness SLA met; RLS tested; metric definitions signed off |

On failure: stop promotion, quarantine with reason codes, alert owner, replay after fix. Retain run ID, control totals, and check results as evidence.
