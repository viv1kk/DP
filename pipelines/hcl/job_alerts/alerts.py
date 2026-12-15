"""Alert rules for HCL WA jobs.

JOB_ERROR         current run's commonStatus is an error status (ERROR).
JOB_LONG_RUNNING  current run is RUNNING (or in a running internal status
                  such as WAIT) for longer than its threshold:
                    1. the job's run interval + threshold_margin_minutes;
                    2. if the interval is unknown, the average runtime of its
                       last runs (see history.py) + threshold_margin_minutes;
                    3. if neither is known, the fixed fallback.

Both alert types carry runtime_minutes, interval_minutes, interval_source and
the job's average runtime over its last runs (average_runtime_minutes,
average_runs).
For JOB_ERROR the runtime is how long the failed run lasted, and the interval
is informational only; threshold_minutes applies to JOB_LONG_RUNNING alone.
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


def _round(value):
    return None if value is None else round(value, 1)


def _finished_runtime_minutes(row):
    """How long a finished run lasted: end - start, else the API's elapsedTime."""
    start, end = row["actual_start_time"], row["actual_end_time"]
    if start is not None and end is not None and end >= start:
        return round((end - start).total_seconds() / 60, 1)
    elapsed = row.get("elapsed_minutes")
    return round(elapsed, 1) if elapsed is not None else None


def long_running_threshold(interval, average_runtime, margin_minutes, fallback_minutes):
    """(threshold in minutes, basis): "interval", "average_runtime" or "fixed"."""
    if interval:
        return interval + margin_minutes, "interval"
    if average_runtime is not None:
        return average_runtime + margin_minutes, "average_runtime"
    return fallback_minutes, "fixed"


def evaluate(df:pd.DataFrame, now:datetime, resolve_interval, resolve_average, error_statuses,
             running_statuses, threshold_margin_minutes, unknown_interval_max_runtime_minutes,
             running_internal_statuses=())->list:
    """Return the alerts for the parsed jobs in `df`.

    resolve_interval(row) -> (interval_minutes or None, source). It is called
    for errored and running jobs only; schedule lookups are cached.
    resolve_average(row) -> (average runtime minutes or None, runs averaged).
    It is called for every alert; it sets the threshold only when the
    interval is unknown. Run history lookups are cached.
    """
    alerts = []

    for row in df.to_dict("records"):
        status = row["common_status"]

        if status in error_statuses:
            interval, source = resolve_interval(row)
            average, average_runs = resolve_average(row)
            alerts.append(_alert(
                JOB_ERROR, row, now,
                actual_end_time=row["actual_end_time"],
                runtime_minutes=_finished_runtime_minutes(row),
                interval_minutes=interval,
                interval_source=source,
                average_runtime_minutes=_round(average),
                average_runs=average_runs,
            ))

        elif status in running_statuses or row["internal_status"] in running_internal_statuses:
            start = row["actual_start_time"]
            if start is None:
                continue
            runtime = (now - start).total_seconds() / 60

            interval, source = resolve_interval(row)
            average, average_runs = resolve_average(row)
            threshold, basis = long_running_threshold(
                interval, average, threshold_margin_minutes, unknown_interval_max_runtime_minutes)

            if runtime > threshold:
                alerts.append(_alert(
                    JOB_LONG_RUNNING, row, now,
                    runtime_minutes=round(runtime, 1),
                    interval_minutes=interval,
                    interval_source=source,
                    threshold_minutes=round(threshold, 1),
                    threshold_basis=basis,
                    average_runtime_minutes=_round(average),
                    average_runs=average_runs,
                ))

    return alerts
