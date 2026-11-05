#!/usr/bin/env python3
"""Collect one canonical benchmark row for a single run on any platform.

    python3 collect_run.py \
        --platform databricks \
        --run-json run.json \
        --event-log ./eventlog \
        --capacity-json capacity.json \
        --leg target \
        [--billing-usage usage.json --cloud-billing cloud.json --rates rates.json] \
        > target-row.json

The same command works for a Dataproc source run with `--platform dataproc`,
`--run-json job.json`, and `--cluster-json cluster.json`. The output row has an
identical schema regardless of platform, so `compare_runs.py` can diff them.
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adapters  # noqa: E402
import cost as cost_module  # noqa: E402
import metrics as metric_module  # noqa: E402
from canonical import Capacity  # noqa: E402
from spark_event_metrics import read_events, summarize_events  # noqa: E402


def _load(path, default=None):
    return json.loads(Path(path).read_text(encoding="utf-8")) if path else default


def parse_args():
    p = argparse.ArgumentParser(description="Collect one canonical benchmark row for any platform")
    p.add_argument("--platform", required=True, help="databricks | dataproc | ...")
    p.add_argument("--run-json", required=True, type=Path, help="Native control-plane run JSON")
    p.add_argument("--cluster-json", type=Path, help="Dataproc cluster describe JSON (source adapters)")
    p.add_argument("--machine-types-json", type=Path, help="Map machineType -> {vcpus, memory_gib}")
    p.add_argument("--capacity-json", type=Path, help="Explicit capacity override (canonical Capacity fields)")
    p.add_argument("--event-log", type=Path, help="Locally materialized Spark event log file/dir")
    p.add_argument("--node-timeline-json", type=Path)
    p.add_argument("--evidence-link")
    p.add_argument("--leg", default="target", help="source | target (controls cost applicability)")
    # Cost inputs (all optional).
    p.add_argument("--billing-usage", type=Path)
    p.add_argument("--cloud-billing", type=Path)
    p.add_argument("--rates", type=Path)
    p.add_argument("--list-prices", type=Path)
    p.add_argument("--input-bytes", type=float)
    p.add_argument("--runs-per-day", type=float)
    p.add_argument("--operating-days-per-month", type=float)
    p.add_argument("--output", type=Path)
    return p.parse_args()


def main():
    args = parse_args()
    adapter = adapters.get(args.platform)

    overrides = {
        "event_log_uris": [],
        "node_timeline": _load(args.node_timeline_json),
        "evidence_link": args.evidence_link,
    }
    if args.capacity_json:
        overrides["capacity"] = Capacity(**_load(args.capacity_json))
    if args.platform == "dataproc":
        overrides["cluster"] = _load(args.cluster_json)
        overrides["machine_types"] = _load(args.machine_types_json, {})

    run = adapter.to_canonical(_load(args.run_json), **overrides)
    events = summarize_events(read_events(args.event_log)) if args.event_log else {}

    row = {
        "platform": run.platform,
        "leg": args.leg,
        "identity": {
            "run_id": run.run_id, "job_id": run.job_id, "cluster_id": run.cluster_id,
            "workspace_or_project": run.workspace_or_project,
            "application_ids": run.application_ids, "evidence_link": run.evidence_link,
            "runtime_engine": run.runtime_engine, "result_state": run.result_state,
        },
        "B_time": metric_module.time_metrics(run, events),
        "C_efficiency": metric_module.efficiency_metrics(run, events),
        "D_work": metric_module.work_metrics(events),
        "F_engine": metric_module.engine_metrics(run),
    }

    if args.billing_usage:
        input_bytes = args.input_bytes
        if input_bytes is None and events:
            input_bytes = events.get("input_bytes")
        row["I_cost"] = cost_module.cost_metrics(
            _load(args.billing_usage, []), _load(args.cloud_billing, []),
            _load(args.rates, {}), _load(args.list_prices, {}),
            leg=args.leg, run_id=run.run_id, job_id=run.job_id, cluster_id=run.cluster_id,
            input_bytes=input_bytes, runs_per_day=args.runs_per_day,
            operating_days_per_month=args.operating_days_per_month,
        )

    output = json.dumps(row, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.write_text(output, encoding="utf-8")
    else:
        sys.stdout.write(output)


if __name__ == "__main__":
    main()
