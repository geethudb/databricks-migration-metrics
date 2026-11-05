# Platform adapters

An adapter maps one platform's native control-plane JSON into the canonical
`RunDescriptor`. It is the only platform-specific code. Event-log metrics are
never touched by an adapter.

## Interface

```python
def to_canonical(raw, **overrides) -> canonical.RunDescriptor: ...
def load(path, **overrides) -> canonical.RunDescriptor: ...   # convenience
```

Register the module in `scripts/adapters/__init__.py` and make sure the
platform's terminal states are covered by `canonical.normalize_result_state`.

## Capacity note

Several platforms do not inline vCPU/memory per node in the run/cluster JSON.
Supply it with `--capacity-json` (canonical `Capacity` fields) or, for Dataproc,
a `--machine-types-json` map of `machineType -> {vcpus, memory_gib}`. Keeping
capacity explicit means C1/C2 and C8/C9 are computed identically on both legs.

## Databricks (target) — Jobs API `get-run`

```
databricks jobs get-run <run_id> --profile <profile> --output json > run.json
databricks fs cp -r <event-log-dbfs-uri> ./eventlog --profile <profile>
```

| Canonical | Databricks source |
|---|---|
| run_id / job_id | `run_id` / `job_id` |
| cluster_id | `tasks[].cluster_instance.cluster_id` |
| application_ids | `cluster_instance.spark_context_id` or event-log app id |
| start/end_time_ms | `start_time` / `end_time` |
| setup/execution/cleanup_duration_ms | `setup_duration` / `execution_duration` / `cleanup_duration` |
| result_state | `state.result_state` → normalized |
| attempts | max `tasks[].attempt_number` + 1 |

## Dataproc (source example) — `gcloud dataproc`

```
gcloud dataproc jobs describe <job_id> --region <r> --format=json > job.json
gcloud dataproc clusters describe <name> --region <r> --format=json > cluster.json
gsutil -m cp -r gs://<bucket>/.../spark-job-history/<app> ./eventlog
```

| Canonical | Dataproc source |
|---|---|
| run_id / job_id | `reference.jobId` |
| cluster_id | `placement.clusterName` |
| workspace_or_project | `reference.projectId` |
| application_ids | `yarnApplications[].name` or event-log app id |
| submit_time_ms | first `statusHistory[].stateStartTime` |
| start_time_ms | `statusHistory` entry where state = RUNNING |
| end_time_ms | `status.stateStartTime` (terminal) |
| result_state | `status.state` (DONE/ERROR/CANCELLED) → normalized |
| capacity | `config.masterConfig` / `config.workerConfig` + machine-types map |

## Adding EMR, HDInsight, on-prem, ...

Write `to_canonical` for its `describe`/API JSON, map terminal states, supply
capacity. EMR: `aws emr describe-cluster` + step timings, logs in S3. On-prem
YARN: ResourceManager REST app report, logs on HDFS. Once the descriptor is
populated, B/C/D/F/I and the comparison work with no further change.
