import json
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent.parent / "scripts"
sys.path.insert(0, str(SCRIPTS))

import adapters  # noqa: E402
import cost as cost_module  # noqa: E402
import metrics as metric_module  # noqa: E402
from canonical import Capacity, RunDescriptor, normalize_result_state  # noqa: E402
from compare_runs import compare  # noqa: E402
from spark_event_metrics import summarize_events  # noqa: E402


def _events():
    """A minimal two-task Spark event stream, platform-agnostic."""
    return [
        {"Event": "SparkListenerApplicationStart", "Timestamp": 1000, "App ID": "app-1-1"},
        {"Event": "SparkListenerExecutorAdded", "Timestamp": 1100, "Executor ID": "1"},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 0, "Task Info": {"Launch Time": 1200, "Finish Time": 1700},
         "Task Metrics": {"Executor Run Time": 400, "Executor CPU Time": 300_000_000, "JVM GC Time": 20,
                          "Input Metrics": {"Records Read": 100, "Bytes Read": 2048},
                          "Shuffle Write Metrics": {"Shuffle Bytes Written": 512},
                          "Output Metrics": {"Records Written": 10, "Bytes Written": 256}}},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 1, "Task Info": {"Launch Time": 1800, "Finish Time": 2200, "Failed": True},
         "Task Metrics": {"Executor Run Time": 300, "Executor CPU Time": 200_000_000, "JVM GC Time": 10,
                          "Disk Bytes Spilled": 64, "Memory Bytes Spilled": 128}},
        {"Event": "SparkListenerApplicationEnd", "Timestamp": 2500},
    ]


def test_result_state_normalization():
    assert normalize_result_state("DONE") == "SUCCESS"
    assert normalize_result_state("ERROR") == "FAILED"
    assert normalize_result_state("KILLED") == "CANCELLED"
    assert normalize_result_state("weird") == "UNKNOWN"


def test_event_summary_portable():
    s = summarize_events(_events())
    assert s["first_task_launch_ms"] == 1200
    assert s["last_task_finish_ms"] == 2200
    assert s["input_bytes"] == 2048
    assert s["failed_task_attempts"] == 1
    assert s["stage_count"] == 2
    assert s["peak_concurrent_executors"] == 1


def test_databricks_adapter_to_canonical():
    raw = {"run_id": 42, "job_id": 7, "workspace_id": 9,
           "start_time": 1000, "end_time": 2500, "setup_duration": 200, "execution_duration": 1000,
           "state": {"result_state": "SUCCESS"},
           "tasks": [{"attempt_number": 0, "cluster_instance": {"cluster_id": "c-1"}}]}
    run = adapters.get("databricks").to_canonical(
        raw, capacity=Capacity(driver_vcpus=4, driver_memory_gib=16, worker_count=1, worker_vcpus=4, worker_memory_gib=16))
    assert run.platform == "databricks"
    assert run.run_id == "42"
    assert run.result_state == "SUCCESS"
    assert run.cluster_id == "c-1"


def test_dataproc_adapter_to_canonical():
    raw = {"reference": {"jobId": "job-xyz", "projectId": "proj"},
           "placement": {"clusterName": "dp-cluster"},
           "status": {"state": "DONE", "stateStartTime": "2026-01-01T00:10:00Z"},
           "statusHistory": [{"state": "PENDING", "stateStartTime": "2026-01-01T00:00:00Z"},
                             {"state": "RUNNING", "stateStartTime": "2026-01-01T00:01:00Z"}],
           "yarnApplications": [{"name": "application_123_0001"}]}
    cluster = {"config": {"masterConfig": {"numInstances": 1, "machineTypeUri": "x/n1-standard-4"},
                          "workerConfig": {"numInstances": 2, "machineTypeUri": "x/n1-standard-4"}}}
    machine_types = {"n1-standard-4": {"vcpus": 4, "memory_gib": 15}}
    run = adapters.get("dataproc").to_canonical(raw, cluster=cluster, machine_types=machine_types)
    assert run.platform == "dataproc"
    assert run.result_state == "SUCCESS"
    assert run.application_ids == ["application_123_0001"]
    assert run.capacity.worker_count == 2
    assert run.capacity.worker_vcpus == 4


def test_time_metrics_prefers_measured_events():
    run = RunDescriptor(platform="databricks", run_id="1", start_time_ms=1000, end_time_ms=2500,
                        setup_duration_ms=200, execution_duration_ms=1000)
    s = summarize_events(_events())
    b = metric_module.time_metrics(run, s)
    # B4 compute should use first->last task (2200-1200 = 1.0s), not the proxy.
    assert b["B4"]["value"] == 1.0
    assert b["B4"]["evidence_category"] == "Event-log-derived"
    assert b["B6"]["value"] == 1.5


def test_efficiency_proxy_and_event():
    cap = Capacity(driver_vcpus=4, driver_memory_gib=16, worker_count=1, worker_vcpus=4,
                   worker_memory_gib=16, executor_cores=4, executor_memory_gib=8)
    run = RunDescriptor(platform="databricks", run_id="1", start_time_ms=0, end_time_ms=3_600_000, capacity=cap)
    c = metric_module.efficiency_metrics(run, summarize_events(_events()))
    # 1 hour, 8 total vcpus -> 8 vCPU-hours upper-bound proxy.
    assert c["C1"]["value"] == 8.0
    assert "proxy" in c["C1"]["source"]
    assert c["C3"]["value"] is not None


def test_cost_leg_applicability():
    usage = [{"sku_name": "JOBS", "usage_quantity": 10, "run_id": "1"}]
    cloud = [{"category": "vm", "cost": 5}, {"category": "source_service_fee", "cost": 2}]
    rates = {"JOBS": 0.5}
    target = cost_module.cost_metrics(usage, cloud, rates, leg="target", run_id="1")
    source = cost_module.cost_metrics(usage, cloud, rates, leg="source", run_id="1")
    assert target["metrics"]["I3"]["availability"] == "not_applicable"
    assert source["metrics"]["I3"]["availability"] == "available"
    assert target["metrics"]["I8"]["value"]["total"] == 5.0


def test_compare_runs_scores_improvement():
    source_row = {"platform": "dataproc", "B_time": {"B6": {"metric_id": "B6", "metric": "E2E", "value": 200.0, "availability": "available"}}}
    target_row = {"platform": "databricks", "B_time": {"B6": {"metric_id": "B6", "metric": "E2E", "value": 100.0, "availability": "available"}}}
    result = compare(source_row, target_row)
    b6 = next(r for r in result["comparisons"] if r["metric_id"] == "B6")
    assert b6["improvement_factor"] == 2.0
    assert b6["verdict"] == "target better"
    assert result["summary"]["target_better"] == 1
