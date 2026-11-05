#!/usr/bin/env python3
"""Compare a source row and a target row into one migration verdict.

    python3 compare_runs.py --source dataproc-row.json --target databricks-row.json

Both inputs are `collect_run.py` outputs. For every comparable metric the tool
reports source value, target value, absolute delta, and ratio. Lower-is-better
metrics (time, cost, spill) report a speedup/savings factor; a metric that is
unavailable or not_applicable on either side is listed but not scored, so the
comparison never silently drops evidence.
"""
import argparse
import json
from pathlib import Path

# Metrics where a smaller target value is an improvement.
LOWER_IS_BETTER = {
    "B3", "B4", "B5", "B6", "C1", "C2", "C12", "D6", "D7", "D8",
    "I1", "I2", "I8", "I11", "I12", "I13",
}
SECTIONS = ["B_time", "C_efficiency", "D_work", "I_cost"]


def _scalar(envelope):
    v = envelope.get("value")
    return v if isinstance(v, (int, float)) else None


def _iter_metrics(row):
    for section in SECTIONS:
        block = row.get(section) or {}
        metrics = block.get("metrics", block)  # I_cost nests under "metrics"
        if isinstance(metrics, dict):
            for mid, env in metrics.items():
                if isinstance(env, dict) and "metric_id" in env:
                    yield section, mid, env


def compare(source_row, target_row):
    s_metrics = {mid: env for _, mid, env in _iter_metrics(source_row)}
    t_metrics = {mid: env for sec, mid, env in _iter_metrics(target_row)}
    rows = []
    for mid in sorted(set(s_metrics) | set(t_metrics)):
        s_env, t_env = s_metrics.get(mid, {}), t_metrics.get(mid, {})
        sv, tv = _scalar(s_env), _scalar(t_env)
        entry = {
            "metric_id": mid,
            "metric": (t_env or s_env).get("metric"),
            "source_value": sv, "target_value": tv,
            "source_availability": s_env.get("availability", "missing"),
            "target_availability": t_env.get("availability", "missing"),
        }
        if sv is not None and tv is not None:
            entry["delta"] = tv - sv
            entry["ratio_target_over_source"] = (tv / sv) if sv else None
            if mid in LOWER_IS_BETTER and tv:
                entry["improvement_factor"] = (sv / tv) if tv else None
                entry["verdict"] = "target better" if tv < sv else "source better" if tv > sv else "equal"
        else:
            entry["verdict"] = "not comparable"
        rows.append(entry)
    scored = [r for r in rows if "improvement_factor" in r]
    return {
        "source_platform": source_row.get("platform"),
        "target_platform": target_row.get("platform"),
        "comparisons": rows,
        "summary": {
            "comparable_metrics": sum(1 for r in rows if r.get("verdict") not in (None, "not comparable")),
            "target_better": sum(1 for r in scored if r.get("verdict") == "target better"),
            "source_better": sum(1 for r in scored if r.get("verdict") == "source better"),
        },
    }


def main():
    p = argparse.ArgumentParser(description="Compare source vs target benchmark rows")
    p.add_argument("--source", required=True, type=Path)
    p.add_argument("--target", required=True, type=Path)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    result = compare(
        json.loads(args.source.read_text(encoding="utf-8")),
        json.loads(args.target.read_text(encoding="utf-8")),
    )
    text = json.dumps(result, indent=2, sort_keys=True) + "\n"
    if args.output:
        args.output.write_text(text, encoding="utf-8")
    else:
        print(text, end="")


if __name__ == "__main__":
    main()
