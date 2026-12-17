# HCL Workload Automation job alerts

The `HCL_JOB_ALERTS` pipeline polls HCL Workload Automation (HWA) and raises two kinds of alert:

| Alert | Raised when |
|---|---|
| `JOB_ERROR` | The job's current run is in `ERROR` (internal status `ABEND`, `FAIL`, …). |
| `JOB_LONG_RUNNING` | The job's current run has been `RUNNING`, or started and in internal status `WAIT` (common status `WAITING`), longer than its threshold: run interval + 15 min. Jobs with no known interval use their average runtime over the last 10 finished runs + 15 min, and a fixed limit if they have no run history either (see [Long-running threshold](#long-running-threshold)). |

Every run fully syncs the open alerts to the MSSQL table `HCL_JOB_ALERTS`: the table is truncated and reloaded in one transaction, so it always holds exactly the alerts open right now, and a cleared alert drops out on the next run. No open alerts empties the table. Each run is recorded in `BACC_ETL_JOB_CONTROL` like the other pipelines.

New alerts are also written to the log at WARNING level. Each alert is logged once, and again only after it has cleared and come back, or when the job is rerun (a rerun has a new job number).

Each alert is mailed once, in a mail of its own. See [Email alerts](#email-alerts).

## The `HCL_JOB_ALERTS` table

One row per open alert, keyed by `alert_key` = `<alert_type>|<job_id>|<job_number>`. Times are naive, in both CET (`_CET`) and IST (`_IST`), like the other BACC tables.

| Column | Meaning |
|---|---|
| `alert_type` | `JOB_ERROR` or `JOB_LONG_RUNNING` |
| `alert_message` | Readable reason, e.g. `ABEND rc=1` or `running 42 min, threshold 17 min (interval 2 min via job_repeat_interval)` |
| `job_id`, `job_name`, `job_stream_name`, `job_stream_workstation`, `workstation`, `folder`, `job_number` | The job instance in the plan |
| `common_status`, `internal_status`, `return_code` | Status of the job's current run |
| `sched_time_*`, `actual_start_time_*`, `actual_end_time_*` | Plan times; `actual_end_time` is NULL for long-running alerts |
| `runtime_minutes` | Long-running: how long the run has been going so far. Error: how long the failed run lasted (end − start, else the API's `elapsedTime`). |
| `interval_minutes`, `interval_source` | The job's run interval and where it came from, for both alert types (see below). NULL with a reason in `interval_source` when unknown. |
| `threshold_minutes` | Long-running alerts only: the runtime limit that was exceeded. NULL for errors. |
| `average_runtime_minutes`, `average_runs` | Both alert types: the job's average runtime over its last (up to `average_runs` config, 10) successful runs in the current plan, and how many runs that average covers. NULL and 0 when the plan holds no successful run of the job. Used as the threshold basis only when the interval is unknown. |
| `mail_excluded` | 1 when the alert matches a rule of the mail exclusion CSV (`email.exclude_file`), so it is never mailed; 0 otherwise. |
| `first_detected_*` | When the alert was first seen. Kept across runs, and across a backend restart (read back from the table on the first run). |
| `last_checked_*` | Time of the run that wrote the row |

Create it once, before the first run, with `POST /maintenance/tables/HCL_JOB_ALERTS/reset {"mode": "recreate"}` (the pipeline must be stopped), or by calling `HCL_JOB_ALERTS().reset_mssql_table()`. The schema is `destination` in `hcl_config.yaml`.

## Email alerts

The agreed specification and the reasons behind the design are in [HCL_JOB_ALERTS_DESIGN.md](HCL_JOB_ALERTS_DESIGN.md).

Each run mails every open alert that has not been mailed yet, one mail per alert, errors first. The subject names the alert, e.g. `[QA] HWA job error: /GRC#JOBS.TEST_GRC_3 (job 86013377) - ABEND rc=1`. The body is a table with the alert type, details, job, job number, workstation, folder, status, return code, scheduled, start and end times, runtime, threshold, interval, average runtime and first detection time, plus a link to the Dynamic Workload Console.

**One mail per alert.** An alert is identified by `alert_key` = `<alert_type>|<job_id>|<job_number>`, so:

- a run that is first long running and then errors is mailed twice (two alert types);
- every new run of a job (a rerun, or the next EVERY repetition) is mailed, however often it fails;
- a long-running job is mailed once, with no reminders;
- no mail is sent when an alert clears.

**State survives restarts.** The mail state is kept in `HCL_JOB_ALERT_NOTIFICATIONS`, one row per `alert_key`, which is updated, never replaced:

| `status` | Meaning |
|---|---|
| `PENDING` | Detected, not mailed yet. Mailed by the next run that still sees the alert open. |
| `SENT` | Mailed. Never mailed again. |
| `EXPIRED` | Cleared before it was mailed, e.g. while the service was down. Not mailed. If the same alert opens again it goes back to `PENDING`, since it was never sent. |
| `FAILED` | The mail server refused the mail `max_attempts` times. Not retried. |

Each run, after the `HCL_JOB_ALERTS` table is loaded:

1. New alerts get a `PENDING` row. Alerts that already have a row keep it, whatever its status.
2. `PENDING` rows whose alert is no longer open become `EXPIRED` (logged as a warning).
3. The open `PENDING` alerts are mailed. A row becomes `SENT` only after the mail server accepted the mail.
4. Rows whose alert was last seen open more than `retention_days` (30) ago are deleted.

So after an outage, alerts detected before it are mailed if they are still open and expire if not, and new alerts are mailed as usual. Problems that started and ended entirely during the outage are not seen. If the service stops between sending a mail and marking it `SENT`, the mail is sent again: a rare duplicate rather than a lost alert.

The rows also record `attempts`, `last_error`, and the first detected, last seen, last attempt, sent and closed (`EXPIRED`/`FAILED`) times, in CET and IST.

**Mail server failures.** Nothing is mailed when the run itself fails (HWA or the database unreachable). A send that fails because the mail server is unreachable, refuses the login, or answers with a temporary (4xx) error is not counted: the alerts stay `PENDING` and are tried again on the next run, and the error is noted in `last_error`. Any failure that cannot be classified is treated the same way. Only a permanent refusal of the mail itself (5xx, e.g. a bad recipient or a mail too big) counts towards `max_attempts`.

**Switching it on.** While `email.enabled` is false, alerts are still recorded as `PENDING` and expire as they clear. Once it is switched on, every alert still open is mailed, including any that were already open at go-live. Only PROD is meant to have it on. For testing, point `email.to` at yourself and set `email.environment`, which is shown in the subject (`[QA] HWA job error: ...`).

**Transport.** `transport: smtp` sends through an anonymous (IP-based) SMTP relay with no login, one connection per mail. Set `email.smtp.host` before enabling. A 5xx reply (bad recipient, relay denied) raises `MailRejected` and counts towards `max_attempts`. An unreachable relay, a timeout or a 4xx reply raises `MailUnavailable` and does not count. If only some recipients are refused, the mail counts as sent and the refused ones are logged. `transport: log` writes the mail to the pipeline log instead. While `enabled` is false nothing is sent, whatever the transport.

**Same run, alert comes back.** An alert whose row is `SENT` is never mailed again, even if it clears (e.g. the job is set to SUCC) and later reappears with the same job number. That case has not been seen in practice. If it turns out to matter, it is a change to step 1 above.

Create the table once, like `HCL_JOB_ALERTS`: `POST /maintenance/tables/HCL_JOB_ALERT_NOTIFICATIONS/reset {"mode": "recreate"}`, or `HCL_JOB_ALERTS().reset_notification_table()`. Recreating it later forgets what was mailed, so every alert still open is mailed again.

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
| `api.max_parallel_requests` | `4` | Most HWA requests in flight at once: the pages of a listing after the first, and the job stream definitions of a run. `1` makes everything sequential. |
| `api.run_cycle_group_page_limit` | `100` | Rows per request for the run cycle group listing, which is slow per row (500 rows take ~65 s, past the timeout) |
| `api.verify_ssl` | `false` | HWA uses a self-signed certificate |
| `alerts.error_statuses` | `["ERROR"]` | Current-run statuses that raise `JOB_ERROR` |
| `alerts.running_statuses` | `["RUNNING"]` | Current-run statuses checked for run time |
| `alerts.running_internal_statuses` | `["WAIT"]` | Current-run internal statuses (`compositeStatus.status`) also checked for run time, whatever the common status. Fetched with `OR jobruns.compositeStatus.status IN [...]`. Run time counts from `actualStartTime`; a run without one is skipped. |
| `alerts.threshold_margin_minutes` | `15` | Added to the interval (or the average runtime): a 2-minute job alerts after 17 minutes |
| `alerts.average_runs` | `10` | How many of the most recent finished runs are averaged when the interval is unknown |
| `alerts.average_run_statuses` | `["SUCCESSFUL"]` | Run statuses that count towards the average |
| `alerts.history_cache_minutes` | `60` | How long a job's run history is reused before being fetched again |
| `alerts.unknown_interval_max_runtime_minutes` | `15` | Limit for jobs with neither an interval nor a finished run in the plan, e.g. a first ad-hoc `USERJOBS` submission |
| `alerts.schedule_cache_minutes` | `360` | How long schedule definitions are reused before being fetched again |
| `alerts.schedule_failure_retry_minutes` | `15` | After a failed schedule lookup, how long to wait before trying it again. Jobs needing it use the fixed limit meanwhile. |
| `email.enabled` | `false` | Send mail. Only PROD should have it on. |
| `email.environment` | `QA` | Shown in the subject, e.g. `[QA]` |
| `email.transport` | `smtp` | `smtp` (anonymous SMTP relay) or `log` (write the mail to the log) |
| `email.smtp.host`, `email.smtp.port` | `""`, `25` | The SMTP relay. `host` must be set when `enabled` is true. |
| `email.smtp.timeout_seconds` | `30` | Connect and reply timeout |
| `email.smtp.starttls` | `false` | Upgrade to TLS with STARTTLS (no login either way) |
| `email.from`, `email.to`, `email.cc` | | Sender and recipients. `to` must be set when `enabled` is true; `from` too with `smtp`. |
| `email.dwc_url` | QA console | Dynamic Workload Console link in each mail; `""` for none |
| `email.max_attempts` | `3` | Permanent refusals by the mail server before the alerts are marked `FAILED` |
| `email.exclude_file` | `hcl/HCL_JOB_ALERT_EXCLUSIONS.csv` | CSV (under `data/`) of alerts never mailed. Edited from the BACC UI as maintenance file `hcl_job_alert_exclusions`; see [Mail exclusions](#mail-exclusions). |
| `notifications.retention_days` | `30` | How long a notification row is kept after its alert was last seen open |
| `notifications.*` | | Table name, primary key and column types of `HCL_JOB_ALERT_NOTIFICATIONS` |
| `destination.*` | | Table name, primary key and column types of `HCL_JOB_ALERTS` |

## How the run interval is found

The checks below were verified against the QA server on 2026-12-01. The full OpenAPI spec is in [`hcl/WA_API3_v2.json`](hcl/WA_API3_v2.json).

1. **The job repeats itself (EVERY option).** The job in the plan carries `repeatInterval`, e.g. `PT5M`. The `jobOptions.every` flag comes back `false` even for these jobs, so it is not used.
2. **The job stream is scheduled several times a day.** The stream definition (`GET /model/jobstream?oql=name = '<stream>'`) has `runCycles`. A run cycle either holds `repeatInterval` itself, or has `type: group` and points to a run cycle group (`runCycleGroup: /NEXPERIA/D_ALL_CY_2H_A0000`). That group's `subsets[].runCycles[]` hold the interval. Groups are matched by full path, because the same name exists in several folders.
3. **The run cycles have no repeat.** The interval is the smallest gap between their start times (05:00 and 17:00 → 12 h). If there is only one start time, it comes from the RRULE (`FREQ=DAILY` → 1 day, `FREQ=WEEKLY;BYDAY=MO,TU` → 1 day).
4. **None of the above applies.** The interval is unknown, and the average runtime is used (below).

## Long-running threshold

| Interval known? | Threshold |
|---|---|
| Yes | interval + `threshold_margin_minutes` |
| No, but the job has finished runs in the plan | average runtime of its last `average_runs` runs + `threshold_margin_minutes` |
| No, and no finished runs | `unknown_interval_max_runtime_minutes` |

The v2 API has no run history endpoint, so the history is taken from the current plan: `GET /plan/job?oql=jobStreamName = '<stream>' AND name = '<job>'` returns every instance of the job in the plan (one per job stream instance), each with its runs in `jobruns`. They are narrowed to the job's workstation and folder. Only runs in `average_run_statuses` count, newest first by end time. A run's runtime is end − start, or `elapsedTime` when they are equal. The `alert_message` says which basis was used, e.g. `running 25 min, threshold 19.2 min (no interval: no_definition, avg runtime 4.2 min of last 10 runs)`.

## Server behaviour the code depends on

- **Status is per run.** It is read from `jobruns[]`, using the run with `lastInRerunChain: true`, from `commonStatus` and `compositeStatus.status`. The job-level `lastRunCommonStatus` field from the spec is not returned.
- **Running jobs report an end time.** While a job runs, `actualEndTime` equals `actualStartTime`. Run time is measured from the start time to now.
- **The status filter is loose.** The OQL filter `jobruns.commonStatus IN [...]` also matches jobs whose earlier run had that status, so the current run's status is checked again in code.
- **The plan holds old instances.** It keeps instances carried forward from earlier days, so the same job can appear several times. Each instance is evaluated separately.
- **The definition list endpoint is broken.** `GET /model/jobstream` without a name filter returns HTTP 500 at any page size, so definitions are fetched per job stream and cached.
- **Paging needs care.** List responses can return `next: null` while more rows exist, and do not always honour `limit`. The connector pages by `offset` until `count` rows are collected, and removes duplicates by `id`.

The connector only sends `GET`. The same URLs accept `PATCH`, `POST`, `PUT` and `DELETE`, which change jobs and definitions. Model queries always pass `lock=false`.

## Mail exclusions

Alerts matching a rule in `data/hcl/HCL_JOB_ALERT_EXCLUSIONS.csv` are not mailed. They still appear in `HCL_JOB_ALERTS`. Step-by-step editing guide for the monitoring team: [HCL_JOB_ALERT_EXCLUSIONS.md](HCL_JOB_ALERT_EXCLUSIONS.md).

```csv
job_stream_workstation,job_stream_name,job_name,workstation,folder,comment
,,,,/NEXPERIA/TEST/*,Test folder
,D_ALL_*,PING,,,Heartbeat job
```

- One rule per row. A rule matches when **all** its non-blank cells match. A blank cell matches anything, and a row with every pattern cell blank is ignored, so it never excludes everything.
- `*` and `?` are wildcards, and case is ignored. `comment` and any other extra columns are ignored.
- Save it as CSV with commas. Excel's "CSV UTF-8" works; a semicolon-separated file is rejected on upload.
- **Editing.** In the BACC UI, the maintenance file `hcl_job_alert_exclusions` uses `GET /maintenance/files/hcl_job_alert_exclusions/download`, then `PUT` with the edited file. The previous version is archived. A file with only the header (no exclusions) is accepted.
- **Takes effect** on the next run. The pipeline re-reads the file whenever it changes. If the file is unreadable, the rules loaded before are kept and an error is logged. If it is missing, nothing is excluded.
- An alert that was already mailed is not affected. An alert that is excluded while still `PENDING` is not mailed, and it expires when it clears.

