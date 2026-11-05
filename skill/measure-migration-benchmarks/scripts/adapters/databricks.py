"""Databricks adapter: Jobs API get-run JSON -> canonical RunDescriptor.

Fetch the raw JSON offline, then feed it in:

    databricks jobs get-run <run_id> --profile <profile> --output json > run.json

Capacity that the run JSON does not carry (vcpus/memory per node, executor
settings) is supplied via `overrides` so the adapter stays a pure transform and
the collectors can compute C/efficiency the same way on every platform.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from canonical import Capacity, RunDescriptor, normalize_result_state  # noqa: E402

APP_ID_KEYS = ("app-", "application_", "local-")
PLATFORM = "databricks"


def _application_ids(run):
    ids = []
    for item in [run, *(run.get("tasks") or [])]:
        instance = item.get("cluster_instance") or {}
        spark_context = instance.get("spark_context_id")
        if spark_context:
            ids.append(str(spark_context))
    return ids


def to_canonical(raw, *, capacity=None, event_log_uris=None, node_timeline=None,
                 application_ids=None, evidence_link=None):
    run = raw
    state = run.get("state") or {}
    tasks = run.get("tasks") or []
    clusters = [
        (item.get("cluster_instance") or {}).get("cluster_id")
        for item in [run, *tasks]
    ]
    clusters = [c for c in clusters if c]
    attempts = max([int(t.get("attempt_number", 0)) + 1 for t in tasks] or [1])

    cap = capacity or Capacity()
    descriptor = RunDescriptor(
        platform=PLATFORM,
        run_id=str(run.get("run_id") or run.get("job_run_id") or ""),
        job_id=str(run["job_id"]) if run.get("job_id") is not None else None,
        cluster_id=clusters[0] if clusters else None,
        workspace_or_project=str(run["workspace_id"]) if run.get("workspace_id") is not None else None,
        application_ids=application_ids or _application_ids(run),
        submit_time_ms=None,
        start_time_ms=run.get("start_time"),
        end_time_ms=run.get("end_time"),
        setup_duration_ms=run.get("setup_duration"),
        execution_duration_ms=run.get("execution_duration"),
        cleanup_duration_ms=run.get("cleanup_duration"),
        result_state=normalize_result_state(state.get("result_state")),
        failure_reason=state.get("state_message") or None,
        attempts=attempts,
        capacity=cap,
        event_log_uris=event_log_uris or [],
        node_timeline=node_timeline,
        evidence_link=evidence_link,
    )
    return descriptor


def load(path, **overrides):
    return to_canonical(json.loads(Path(path).read_text(encoding="utf-8")), **overrides)
