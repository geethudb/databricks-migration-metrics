---
name: measure-migration-benchmarks
description: Collect, calculate, and compare Spark job benchmark metrics across a platform migration — e.g. Dataproc, EMR, HDInsight, or on-prem Spark as the source and Databricks as the target. Produces one platform-neutral canonical row per run (identity, time, efficiency, work-done, engine acceleration, cost) and a source-vs-target comparison with speedup/savings verdicts. Use for migration benchmarking, apples-to-apples performance and cost comparison, Spark event-log parsing, and evidence-tracked run manifests.
---

# Measure Migration Benchmarks

Measure a workload the *same way* on the platform you are leaving and the
platform you are moving to, then compare. The trick that makes this honest:
every Spark engine (Dataproc, EMR, HDInsight, Databricks, on-prem) emits the
**same Spark event-log format**, so all the event-log-derived numbers are
computed by one engine. Only the *control plane* differs per platform, and that
is isolated behind a small **adapter**.

## Architecture

```
native control-plane JSON ──> adapter ──> canonical RunDescriptor ┐
                                                                  ├─> collectors ─> canonical row
Spark event log ──────────> spark_event_metrics (shared) ─────────┘                      │
                                                                           source row + target row
                                                                                    │
                                                                            compare_runs.py ─> verdict
```

- `scripts/spark_event_metrics.py` — platform-agnostic Spark event engine. Never edit per platform.
- `scripts/canonical.py` — the `RunDescriptor` contract and uniform metric envelope.
- `scripts/adapters/` — the ONLY platform-specific code. `databricks.py` (target) and `dataproc.py` (source example) ship here.
- `scripts/metrics.py`, `scripts/cost.py` — one definition per metric, run on every platform.
- `scripts/collect_run.py` — driver: one canonical row for one run.
- `scripts/compare_runs.py` — source row vs target row → deltas, ratios, verdicts.

## Procedure

1. Read `references/metric-schema.md` (what each A–J metric means, platform-neutral),
   `references/evidence-categories.md` (provenance rules), and
   `references/platform-adapters.md` (how to add or map a platform).
2. Freeze the workload, inputs, and run register BEFORE execution. Warm-up run `0`
   is evidence but is excluded from timed summaries. Interleave timed legs; keep
   ≥3 valid timed runs and report median plus min/max.
3. For each run, fetch native control-plane JSON and copy the Spark event log to
   local storage (see adapter docstrings for the exact `databricks fs cp` /
   `gsutil cp` / `gcloud dataproc jobs describe` commands).
4. Run `scripts/collect_run.py` once per run → one canonical row.
5. Run `scripts/compare_runs.py --source ... --target ...` → the migration verdict.
6. Accept a row only when identity is complete and the result state is terminal
   success. Exclude runs with retries, repairs, preemption, lost work, or
   warm/unknown cache state from timed medians, but keep them in the register.

Try it offline first: `bash examples/run_example.sh` runs a synthetic
Dataproc→Databricks comparison end to end with no cloud access.

## Rules that keep the comparison honest

- Prefer measured evidence over proxies. Emit `null`, never `0`, when evidence is absent.
- For C1/C2 prefer a measured node timeline; fall back to the configuration
  upper-bound proxy and label it. For runs under 600 s, warn that short-lived
  nodes may be omitted. Never read zero timeline rows as zero consumption.
- Keep IDs as strings, timestamps in UTC. Never log credentials.
- A-identity fields are traceability dimensions, not performance formulas.
- Cost: `--leg source|target` decides which fees apply. Source-only fees (service
  fee, external metastore) are `not_applicable` on the target leg and vice-versa,
  so the two per-run totals (I11) are comparable. Contract rates are external
  evidence; label list-price-based cost as such and never substitute silently.
- Engine acceleration (F1): a STANDARD engine is exactly 0%. An accelerated
  engine (Photon or a native vectorized engine) needs operator/query-profile
  timing to prove its time share — an engine label alone does not.

## Adding a platform

Drop a module in `scripts/adapters/` exposing
`to_canonical(raw, **overrides) -> RunDescriptor`, register it in
`adapters/__init__.py`, and map that platform's terminal states in
`canonical.normalize_result_state`. Everything downstream is unchanged. See
`references/platform-adapters.md` for the field-by-field mapping tables.
