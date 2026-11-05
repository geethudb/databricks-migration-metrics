# Canonical metric schema (platform-neutral)

Every metric is emitted with the same envelope regardless of platform:

```json
{
  "metric_id": "B4", "metric": "Compute (s)", "value": 330.0,
  "evidence_category": "Event-log-derived", "availability": "available",
  "source": "first task to last task", "inputs": null,
  "cross_sources": null, "limitation": null
}
```

`availability` is `available` | `unavailable` | `not_applicable`. Use `null`
(never `0`) for an absent value. The implemented groups below are the ones the
collectors compute today; A, G, H, and J are defined here as the schema any
adapter/collector can extend to.

## A. Identity and audit (traceability, not performance)
Workload, leg, run number, run ID, Spark application IDs, cluster ID,
evidence link, aggregation class, input format, input snapshot/date. Emitted in
the canonical row's `identity` block. Keep IDs as strings; timestamps UTC.

## B. Time
- B1 submit/start — external orchestrator submit if known, else platform start-time proxy.
- B2 scheduler delay — platform start minus orchestrator trigger; needs both timestamps.
- B3 startup — first Spark task launch minus submit; else platform setup-duration proxy.
- B4 compute — last task finish minus first task launch; else execution-duration proxy.
- B5 commit tail — platform end minus last Spark task.
- B6 end-to-end — platform end minus submit/start.
- B7 attempts; B8 result state + failure reason.

## C. Efficiency
- C1/C2 allocated vCPU-hours / memory-GiB-hours — measured node timeline preferred, else configuration upper-bound proxy.
- C3 task-time core-hours (Σ executor run time); C4 task CPU-hours (Σ executor CPU time).
- C5 CPU/runtime ratio; C7 GC time %.
- C8 task slots (executor cores × peak concurrent executors).
- C9 memory per slot ((executor memory + off-heap) / executor cores).
- C10 peak concurrent executors; C12 idle capacity (C1 − C3).

## D. Work done (all event-log-derived)
- D1/D2 input records/bytes; D4/D5 shuffle write/read bytes; D6 shuffle fetch wait.
- D7/D8 disk/memory spill bytes; D9 peak task execution memory.
- D12 stage count; D13 failed/speculative attempts; D14 output records/bytes.
- D15–D18 (committed output-file accounting) and D19 (cache state) extend here
  when an output manifest and query-profile cache telemetry are supplied.

## F. Engine acceleration
- F1 accelerated-engine time share. STANDARD = exactly 0. An accelerated engine
  (Databricks Photon, or a native vectorized engine on any platform) requires
  operator/query-profile timing to prove its share.

## I. Cost (migration-aware via `leg`)
- I1/I2 VM / disk cost (cloud billing). I3 source service fee, I4 metastore —
  `not_applicable` on the target leg.
- I6 platform units (DBUs/credits); I8 unit cost (I6 × contract rate).
- I9 units outside the job; I10 storage + network.
- I11 total per run (leg-selected components); I12 cost per TB (I11 / D2 TB);
  I13 monthly (I11 × runs/day × operating-days).

## Lower-is-better metrics (scored by compare_runs.py)
B3, B4, B5, B6, C1, C2, C12, D6, D7, D8, I1, I2, I8, I11, I12, I13. For these,
`improvement_factor = source_value / target_value` (a speedup/savings multiple).
