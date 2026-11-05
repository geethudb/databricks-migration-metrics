"""Dataproc adapter (the migration *source* example).

Dataproc runs the same Spark, so its event logs flow through the identical
engine. Only the control plane differs. Fetch the raw JSON offline:

    gcloud dataproc jobs describe <job_id> --region <r> --format=json > job.json
    gcloud dataproc clusters describe <name> --region <r> --format=json > cluster.json

Dataproc machine-type descriptions do not inline vCPU/memory, so pass a
`machine_types` map (name -> {vcpus, memory_gib}) or an explicit `capacity`
override. Event logs usually land in GCS (`gs://.../spark-job-history/...`);
copy them down with `gsutil -m cp -r` before running the collectors.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from canonical import Capacity, RunDescriptor, normalize_result_state  # noqa: E402

PLATFORM = "dataproc"
_RFC3339 = ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f")


def _to_ms(value):
    if not value:
        return None
    import datetime as dt

    text = str(value).replace("Z", "+00:00")
    try:
        return int(dt.datetime.fromisoformat(text).timestamp() * 1000)
    except ValueError:
        return None


def _capacity_from_cluster(cluster, machine_types):
    machine_types = machine_types or {}
    config = (cluster or {}).get("config") or {}

    def spec(group):
        g = config.get(group) or {}
        uri = (g.get("machineTypeUri") or "").rsplit("/", 1)[-1]
        mt = machine_types.get(uri, {})
        return g.get("numInstances"), mt.get("vcpus"), mt.get("memory_gib")

    _, dv, dm = spec("masterConfig")
    wc, wv, wm = spec("workerConfig")
    return Capacity(
        driver_vcpus=dv, driver_memory_gib=dm,
        worker_count=wc, worker_vcpus=wv, worker_memory_gib=wm,
    )


def to_canonical(raw, *, cluster=None, machine_types=None, capacity=None,
                 event_log_uris=None, node_timeline=None, application_ids=None,
                 evidence_link=None):
    job = raw
    status = job.get("status") or {}
    history = job.get("statusHistory") or []
    reference = job.get("reference") or {}
    placement = job.get("placement") or {}

    start_ms = None
    for entry in history:
        if str(entry.get("state")).upper() == "RUNNING":
            start_ms = _to_ms(entry.get("stateStartTime"))
            break
    end_ms = _to_ms(status.get("stateStartTime"))
    submit_ms = _to_ms(history[0].get("stateStartTime")) if history else None

    yarn_apps = job.get("yarnApplications") or []
    derived_apps = [a.get("name") for a in yarn_apps if a.get("name")]

    cap = capacity or _capacity_from_cluster(cluster, machine_types)
    descriptor = RunDescriptor(
        platform=PLATFORM,
        run_id=str(reference.get("jobId") or ""),
        job_id=str(reference.get("jobId") or "") or None,
        cluster_id=placement.get("clusterName"),
        workspace_or_project=reference.get("projectId"),
        application_ids=application_ids or derived_apps,
        submit_time_ms=submit_ms,
        start_time_ms=start_ms or submit_ms,
        end_time_ms=end_ms,
        setup_duration_ms=(start_ms - submit_ms) if (start_ms and submit_ms) else None,
        execution_duration_ms=(end_ms - start_ms) if (end_ms and start_ms) else None,
        cleanup_duration_ms=None,
        result_state=normalize_result_state(status.get("state")),
        failure_reason=status.get("details") if normalize_result_state(status.get("state")) == "FAILED" else None,
        attempts=1,
        capacity=cap,
        event_log_uris=event_log_uris or [],
        node_timeline=node_timeline,
        evidence_link=evidence_link,
    )
    return descriptor


def load(path, cluster_path=None, machine_types=None, **overrides):
    cluster = json.loads(Path(cluster_path).read_text(encoding="utf-8")) if cluster_path else None
    return to_canonical(
        json.loads(Path(path).read_text(encoding="utf-8")),
        cluster=cluster, machine_types=machine_types, **overrides,
    )
