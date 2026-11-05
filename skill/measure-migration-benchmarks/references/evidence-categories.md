# Evidence categories

Every metric carries one category so a reviewer can trust a cross-platform
number instead of taking it on faith.

| Category | Meaning | Examples |
|---|---|---|
| Platform-derived | Read directly from a platform control-plane API or governed billing/telemetry table. | B1 start time, B6 end-to-end, I6 platform units, C1 from a measured node timeline. |
| Event-log-derived | Computed from the Spark event log, Spark UI, or query profile — identical format on every platform. | B4 compute, C3/C4, all of D. |
| Cross-source-derived | Combines two or more mechanisms and must be reconciled. | B2 (orchestrator + platform), B3/B5 (event log + control plane), C1/C2 proxy (config + wall clock). |
| External evidence | Authoritative value maintained outside runtime telemetry. | Contract rates, cloud billing export, evidence bundle/manifest, parity output. |
| Derived | Calculated from other benchmark metrics by a declared formula. | I8, I11, I12, I13, C12. |
| Experiment-defined | Fixed in the run register before execution. | Workload label, leg, run number, aggregation class. |

## Reconciliation rules

- A cross-source metric must list its `cross_sources`. If any input is missing,
  emit `unavailable` with a `limitation`, not a partial number.
- Contract-rate cost is external evidence. List-price cost is a labeled
  substitute, never a silent one.
- Prefer measured evidence over proxies; a proxy must say so in `source`/`limitation`.
- Do not infer cache hits from runtime. Cold/warm state needs explicit
  query-profile or query-history cache telemetry plus proof of a fresh cluster.
