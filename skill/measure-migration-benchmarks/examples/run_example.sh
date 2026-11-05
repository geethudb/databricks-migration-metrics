#!/usr/bin/env bash
# End-to-end migration benchmark on synthetic fixtures:
#   Dataproc (source)  ->  Databricks (target)  ->  comparison verdict.
# No cloud access required; everything runs on the JSON/event-log fixtures here.
set -euo pipefail
cd "$(dirname "$0")/.."
OUT="${1:-/tmp/migration-benchmark-example}"
mkdir -p "$OUT"

python3 -I scripts/collect_run.py \
  --platform dataproc \
  --run-json examples/dataproc-job.json \
  --cluster-json examples/dataproc-cluster.json \
  --machine-types-json examples/machine-types.json \
  --event-log examples/eventlog-dataproc \
  --leg source \
  --output "$OUT/source-row.json"

python3 -I scripts/collect_run.py \
  --platform databricks \
  --run-json examples/databricks-run.json \
  --event-log examples/eventlog-databricks \
  --capacity-json examples/databricks-capacity.json \
  --leg target \
  --output "$OUT/target-row.json"

python3 -I scripts/compare_runs.py \
  --source "$OUT/source-row.json" \
  --target "$OUT/target-row.json" \
  --output "$OUT/comparison.json"

echo "Wrote: $OUT/source-row.json $OUT/target-row.json $OUT/comparison.json"
