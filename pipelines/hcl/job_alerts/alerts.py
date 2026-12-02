"""Alert rules for HCL WA jobs.

JOB_ERROR         current run's commonStatus is an error status (ERROR).
JOB_LONG_RUNNING  current run is RUNNING for longer than
                  interval_multiplier x the job's run interval, or, when the
                  interval is unknown, longer than the fixed fallback.
"""
from datetime import datetime
import pandas as pd

JOB_ERROR = "JOB_ERROR"
JOB_LONG_RUNNING = "JOB_LONG_RUNNING"


def _alert(alert_type, row, now, **extra):
    return {
        "alert_type": alert_type,
        # One alert per job run: a rerun gets a new job_number and alerts again.
        "alert_key": f"{alert_type}|{row['job_id']}|{row['job_number']}",
        "job_id": row["job_id"],
        "job_name": row["job_name"],
        "job_stream_name": row["job_stream_name"],
        "job_stream_workstation": row["job_stream_workstation"],
        "workstation": row["workstation"],
        "folder": row["folder"],
        "sched_time": row["sched_time"],
        "job_number": row["job_number"],
        "common_status": row["common_status"],
        "internal_status": row["internal_status"],
        "return_code": row["return_code"],
        "actual_start_time": row["actual_start_time"],
        "detected_at": now,
        **extra,
    }


def evaluate(df:pd.DataFrame, now:datetime, resolve_interval, error_statuses, running_statuses,
             interval_multiplier, unknown_interval_max_runtime_minutes)->list:
    """Return the alerts for the parsed jobs in `df`.

    resolve_interval(row) -> (interval_minutes or None, source). It is only
    called for running jobs, so schedules are looked up only when needed.
    """
    alerts = []

    for row in df.to_dict("records"):
        status = row["common_status"]

        if status in error_statuses:
            alerts.append(_alert(JOB_ERROR, row, now, actual_end_time=row["actual_end_time"]))

        elif status in running_statuses:
            start = row["actual_start_time"]
            if start is None:
                continue
            runtime = (now - start).total_seconds() / 60

            interval, source = resolve_interval(row)
            if interval:
                threshold = interval * interval_multiplier
            else:
                threshold = unknown_interval_max_runtime_minutes

            if runtime > threshold:
                alerts.append(_alert(
                    JOB_LONG_RUNNING, row, now,
                    runtime_minutes=round(runtime, 1),
                    interval_minutes=interval,
                    interval_source=source,
                    threshold_minutes=threshold,
                ))

    return alerts
