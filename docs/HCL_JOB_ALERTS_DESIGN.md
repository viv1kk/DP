# HCL job alerts: email specification and design decisions

How `HCL_JOB_ALERTS` mails its alerts, and why it is built this way. For how to run and configure the pipeline, see [HCL_JOB_ALERTS.md](HCL_JOB_ALERTS.md). Agreed on 2026-12-14; changed on 2026-12-15 to one mail per alert (see D9).

## Specification

### What is mailed

| # | Rule |
|---|---|
| S1 | Every `JOB_ERROR` and `JOB_LONG_RUNNING` alert is mailed. |
| S2 | An alert is one alert type on one job run: `alert_key` = `<alert_type>\|<job_id>\|<job_number>`. Each alert is mailed once. |
| S3 | A run that is first long running and then errors is mailed twice, once per alert type. |
| S4 | Every new run of a job (rerun or next repetition) is mailed, however often the job fails. There is no throttling per job. |
| S5 | A long-running job is mailed once. No reminders while it keeps running. |
| S6 | No mail when an alert clears. |
| S7 | All jobs are tracked. Exclusion rules exist (`email.exclude`) but are empty. |

### Persistence and outages

| # | Rule |
|---|---|
| S8 | Mail state is stored in MSSQL and survives a restart or outage of the service. |
| S9 | After an outage, an alert detected before it is mailed only if it is still open. If it cleared meanwhile, it is not mailed (`EXPIRED`). |
| S10 | Problems that start and end entirely while the service is down are not detected or mailed. |
| S11 | Delivery is at least once: a rare duplicate mail is acceptable, a lost alert is not. |
| S12 | Mail state is kept for 30 days after the alert was last seen open. |

### Sending

| # | Rule |
|---|---|
| S13 | Each alert gets a mail of its own, with the alert's details as a table and a link to the Dynamic Workload Console. *(Changed 2026-12-15; was one digest mail per run.)* |
| S14 | *(Withdrawn 2026-12-15: splitting a large digest into parts. No longer needed with one mail per alert.)* |
| S15 | Failed sends are retried on the following runs. Only attempts made while the pipeline and the mail server are working count: a permanent refusal by the server counts, an unreachable server or a temporary error does not. After 3 counted attempts the alert is marked `FAILED`. |
| S16 | One fixed recipient list, the same for every job. |
| S17 | Only PROD sends mail. Test environments may send to a test recipient. The environment is shown in the subject. |
| S18 | At go-live, every alert already open is mailed. |
| S19 | One instance of the pipeline runs at a time. |

### Not decided yet

- **Transport.** Anonymous (IP-based) SMTP relay, no authentication (`transport: smtp`). `transport: log` still writes mails to the pipeline log.
- **PROD values.** Recipients, sender address and the PROD DWC URL.

## Design

```
extract -> transform -> detect -> track -> load HCL_JOB_ALERTS -> notify
                                                                    |
                                       HCL_JOB_ALERT_NOTIFICATIONS <-+-> one mail per alert
```

`notify()` runs last in the same run as detection (`pipeline.py`). It:

1. drops alerts that match `email.exclude`;
2. records the rest in `HCL_JOB_ALERT_NOTIFICATIONS` and gets back the ones to mail (`notifications.py`, `NotificationStore.sync`, one transaction);
3. builds a mail for each of them, errors first (`mailer.py`, `build_message`), and sends it;
4. marks the alert `SENT`, or records the failure.

Status of a row in `HCL_JOB_ALERT_NOTIFICATIONS`:

```
             alert detected
                   |
                   v
   +-------->  PENDING  ---- mail accepted --------------> SENT
   |               |  \
   | alert open    |   \---- refused max_attempts times --> FAILED
   | again         | alert no longer open
   |               v
   +---------  EXPIRED
```

An unreachable server or a temporary error leaves the row `PENDING` and only fills in `last_error`.

## Design decisions

### D1. Mail state in its own table, not in `HCL_JOB_ALERTS`

`HCL_JOB_ALERTS` is replaced every run so that it shows exactly what is open now. A sent flag stored there would disappear when the alert cleared, and the table would show alerts that have closed. Before this change, a restart treated every alert in that table as already reported. An alert detected but not yet reported when the service stopped would never have been mailed.

**Decision:** keep a separate table, updated and never replaced, with one row per `alert_key`. `HCL_JOB_ALERTS` stays unchanged as the view of what is open now.

### D2. Deduplicate on alert type + job + job number

The job number identifies one run. Keying on the job alone would hide the failure of the next run (against S4). Leaving out the alert type would merge a long-running alert and a later error on the same run (against S3).

### D3. Mail at the end of the same pipeline run, not in a separate service

The rule that only counts retries while "the pipeline works" (S15) falls out naturally: a run that fails earlier never reaches `notify()`. Nothing more has to be deployed or monitored, and with one instance and one recipient list a separate service adds nothing yet.

The cost is that mail timing follows the pipeline interval, and a slow mail server lengthens the run.

**Revisit when** other pipelines need to send mail. The table already separates the two parts: detection would write `PENDING` rows, and a shared sender service would read them.

### D4. At-least-once delivery

A row becomes `SENT` only after the mail server accepted the mail. If the service stops between the two, the alert is mailed again on the next run (S11). The opposite order could lose an alert without anyone noticing.

### D5. Alerts that cleared unsent expire instead of being mailed late

Per S9: a late mail about a job that has already recovered is noise. Expiries are logged as warnings and kept in the table, so they can still be checked.

### D6. An expired alert that reopens is mailed

An `EXPIRED` alert has never been mailed. When it reappears (for example it dropped out for one run because a schedule lookup failed and the threshold changed), it goes back to `PENDING`. Otherwise a real, open alert would never be mailed.

### D7. A sent alert that reappears is not mailed again

If a run's alert clears (for example the job is set to SUCC) and later reappears with the same job number, it is not mailed again. This case has not been seen in practice. It was agreed to ignore it for now and keep a note. Changing it means changing how `sync` treats existing `SENT` rows.

### D8. Only definite refusals count towards `max_attempts`

The mail sender raises one of two errors:

- `MailRejected`: the server refused this mail permanently (5xx, for example a bad recipient or a mail too big). It counts, and after `max_attempts` (3) the alerts become `FAILED`.
- `MailUnavailable`: the server is unreachable, refuses the login, or answers with a temporary 4xx error. It does not count. The alerts stay `PENDING` until the server is back or the alert clears, and the remaining alerts are not tried in that run.

An error that is neither is handled like `MailUnavailable`. When the cause is unclear, the alerts are kept rather than given up on. They cannot be retried forever: they expire when their alert clears.

### D9. One mail per alert

**Changed on 2026-12-15.** The first version sent one digest per run, with all new alerts as a table, split into parts by row count and size. The requirement changed to one mail per alert.

With one mail per alert, the mail and the alert match one to one. Sent, refused and retried are tracked per alert, and the splitting by rows and size (`max_rows_per_mail`, `max_mail_kb`) is gone. Mails are sent errors first, then oldest first.

**Accepted cost:** when many jobs fail together, for example when a workstation goes down, every alert sends its own mail in the same run. At go-live, every alert already open is mailed (S18). If that becomes a problem, the options are a cap on mails per run (the rest stay `PENDING` for the next run) or going back to a digest for runs over a threshold.

### D10. `email.enabled` off by default; state is still recorded while off

A deployment that has not been configured sends nothing. Alerts are still recorded while mail is off, so switching it on mails exactly the alerts open at that moment (S18), not a backlog of old ones that have already cleared.

### D11. Retention counts from when the alert was last seen

Rows are deleted 30 days after the alert was last seen open, not 30 days after it was detected. A job that runs (or stays in error) for more than 30 days would otherwise lose its row and be mailed again.

### D12. Pluggable transport; SMTP relay chosen

A sender implements `send(message)` and raises `MailRejected` or `MailUnavailable`. D8 depends on that classification. The SMTP sender (`SmtpSender`) uses an anonymous relay, as the existing server scripts do. It opens one connection per mail, so a dropped connection affects one alert only. A 5xx reply is `MailRejected`. A 4xx reply, a refused connection, a timeout or a disconnect is `MailUnavailable`. Partial recipient refusal counts as sent, because resending would duplicate the mail for the recipients who got it. With `enabled: false` the pipeline builds the log sender, so an empty relay host never matters.

### D13. No locking for concurrent instances

Only one instance runs (S19), so rows are not claimed before sending. If two instances ever run against the same database, both would mail every alert. `sync` would then need to claim rows (for example an `UPDATE ... OUTPUT` that sets a `sending_by` column) before the send.

## Code

| File | Role |
|---|---|
| `pipelines/hcl/job_alerts/pipeline.py` | `notify()`: the order of the steps above and the handling of send results |
| `pipelines/hcl/job_alerts/notifications.py` | `NotificationStore`: the table and the status changes |
| `pipelines/hcl/job_alerts/mailer.py` | Mail layout (one per alert), exclusions, the sender interface and its errors |
| `config_yaml/hcl_config.yaml` | `email` and `notifications` settings |
