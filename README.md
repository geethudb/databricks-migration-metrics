# databricks-migration-metrics

A Spark job benchmark toolkit for **migration comparisons** —
measure a workload the same way on the platform you are leaving (Dataproc, EMR,
HDInsight, on-prem Spark) and the platform you are moving to (Databricks), then
compare apples to apples.

It ships as a self-contained skill under
[`skill/measure-migration-benchmarks/`](skill/measure-migration-benchmarks/).



## Quick start (no cloud access needed)

```bash
cd skill/measure-migration-benchmarks
bash examples/run_example.sh            # synthetic Dataproc -> Databricks compare
python3 -m json.tool /tmp/migration-benchmark-example/comparison.json
```

## Real runs

```bash
cd skill/measure-migration-benchmarks

# Source (Dataproc)
python3 scripts/collect_run.py --platform dataproc \
  --run-json job.json --cluster-json cluster.json \
  --machine-types-json machine-types.json --event-log ./eventlog-dataproc \
  --leg source --output source-row.json

# Target (Databricks)
python3 scripts/collect_run.py --platform databricks \
  --run-json run.json --event-log ./eventlog-databricks \
  --capacity-json capacity.json --leg target --output target-row.json

# Verdict
python3 scripts/compare_runs.py --source source-row.json --target target-row.json
```

See the skill's [`SKILL.md`](skill/measure-migration-benchmarks/SKILL.md) and
`references/` for the metric schema, evidence categories, and the adapter
mapping tables.

## Tests

```bash
cd skill/measure-migration-benchmarks
python3 tests/run_tests.py      # no pytest dependency; also compatible with: pytest tests/
```
