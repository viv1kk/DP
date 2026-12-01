# HCL Workload Automation job alerts

The `HCL_JOB_ALERTS` pipeline polls HCL Workload Automation (HWA) and raises two kinds of alert:

| Alert | Raised when |
|---|---|
| `JOB_ERROR` | The job's current run is in `ERROR` (internal status `ABEND`, `FAIL`, …). |
| `JOB_LONG_RUNNING` | The job's current run has been `RUNNING` longer than `interval_multiplier` × its run interval. Jobs with no known interval use a fixed limit instead. |

Alert delivery is not decided yet. New alerts are written to the log at WARNING level, and `HCL_JOB_ALERTS.notify()` is where a channel (email, Teams, ServiceNow or a SQL table) will plug in. Each alert is reported once, and reported again only after it has cleared and come back, or when the job is rerun.

## Running it

Put the HWA API key in `.env`:

```
HCL_WA_API_TOKEN="<API key from the Dynamic Workload Console>"
```

Register and start the pipeline through the existing API:

```
POST /pipeline/register
{"name": "HCL_JOB_ALERTS", "module": "pipelines.hcl.job_alerts.pipeline", "class_name": "HCL_JOB_ALERTS", "interval": 120}
```

## Configuration

`config_yaml/hcl_config.yaml`, under `pipelines.HCL_JOB_ALERTS`:

| Key | Default | Meaning |
|---|---|---|
| `api.base_url` | QA server | HWA REST endpoint, `https://<host>:31116` |
| `api.page_limit` | `500` | Rows per request |
| `api.verify_ssl` | `false` | HWA uses a self-signed certificate |
| `alerts.error_statuses` | `["ERROR"]` | Current-run statuses that raise `JOB_ERROR` |
| `alerts.running_statuses` | `["RUNNING"]` | Current-run statuses checked for run time |
| `alerts.interval_multiplier` | `7.5` | A 2-minute job alerts after 15 minutes |
| `alerts.unknown_interval_max_runtime_minutes` | `120` | Limit for jobs with no schedule, e.g. ad-hoc `USERJOBS` |
| `alerts.schedule_cache_minutes` | `360` | How long schedule definitions are reused before being fetched again |

## How the run interval is found

The checks below were verified against the QA server on 2026-12-01. The full OpenAPI spec is in [`hcl/WA_API3_v2.json`](hcl/WA_API3_v2.json).

1. **The job repeats itself (EVERY option).** The job in the plan carries `repeatInterval`, e.g. `PT5M`. The `jobOptions.every` flag comes back `false` even for these jobs, so it is not used.
2. **The job stream is scheduled several times a day.** The stream definition (`GET /model/jobstream?oql=name = '<stream>'`) has `runCycles`. A run cycle either holds `repeatInterval` itself, or has `type: group` and points to a run cycle group (`runCycleGroup: /NEXPERIA/D_ALL_CY_2H_A0000`). That group's `subsets[].runCycles[]` hold the interval. Groups are matched by full path, because the same name exists in several folders.
3. **The run cycles have no repeat.** The interval is the smallest gap between their start times (05:00 and 17:00 → 12 h). If there is only one start time, it comes from the RRULE (`FREQ=DAILY` → 1 day, `FREQ=WEEKLY;BYDAY=MO,TU` → 1 day).
4. **None of the above applies.** The interval is unknown, and the fixed limit is used.

## Server behaviour the code depends on

- **Status is per run.** It is read from `jobruns[]`, using the run with `lastInRerunChain: true`, from `commonStatus` and `compositeStatus.status`. The job-level `lastRunCommonStatus` field from the spec is not returned.
- **Running jobs report an end time.** While a job runs, `actualEndTime` equals `actualStartTime`. Run time is measured from the start time to now.
- **The status filter is loose.** The OQL filter `jobruns.commonStatus IN [...]` also matches jobs whose earlier run had that status, so the current run's status is checked again in code.
- **The plan holds old instances.** It keeps instances carried forward from earlier days, so the same job can appear several times. Each instance is evaluated separately.
- **The definition list endpoint is broken.** `GET /model/jobstream` without a name filter returns HTTP 500 at any page size, so definitions are fetched per job stream and cached.
- **Paging needs care.** List responses can return `next: null` while more rows exist, and do not always honour `limit`. The connector pages by `offset` until `count` rows are collected, and removes duplicates by `id`.

The connector only sends `GET`. The same URLs accept `PATCH`, `POST`, `PUT` and `DELETE`, which change jobs and definitions. Model queries always pass `lock=false`.
