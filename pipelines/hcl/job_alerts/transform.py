import logging
import pandas as pd
from exceptions.RecoverableError import RecoverableError
from .schedule import parse_duration_minutes, parse_instant


COLUMNS = [
    "job_id", "job_name", "job_stream_name", "job_stream_id", "job_stream_workstation",
    "workstation", "folder", "sched_time", "run_id", "job_number", "rerun_type",
    "common_status", "internal_status", "return_code", "actual_start_time",
    "actual_end_time", "elapsed_minutes", "estimated_minutes", "repeat_interval",
]


def _current_run(job:dict)->dict:
    """The job's latest run: the one flagged lastInRerunChain, else the last listed."""
    runs = job.get("jobruns") or []
    latest = [r for r in runs if r.get("lastInRerunChain")]
    if latest:
        return latest[-1]
    return runs[-1] if runs else {}


def _flatten(job:dict)->dict:
    run = _current_run(job)
    status = run.get("compositeStatus") or {}
    time_info = run.get("timeInfo") or {}
    return {
        "job_id": job.get("id"),
        "job_name": job.get("name"),
        "job_stream_name": job.get("jobStreamName"),
        "job_stream_id": job.get("jobStreamId"),
        "job_stream_workstation": job.get("jobStreamWorkstation"),
        "workstation": job.get("workstation"),
        "folder": job.get("folder"),
        "sched_time": parse_instant(job.get("schedTime")),
        "run_id": run.get("id"),
        "job_number": run.get("jobNumber"),
        "rerun_type": run.get("rerunType"),
        # The status lives on the run; the job-level lastRunCommonStatus the
        # spec documents is not returned by the server.
        "common_status": run.get("commonStatus"),
        "internal_status": status.get("status"),
        "return_code": run.get("returnCode"),
        "actual_start_time": parse_instant(time_info.get("actualStartTime")),
        # While a job is RUNNING the server reports actualEndTime equal to the
        # start time, so this is only meaningful for finished runs.
        "actual_end_time": parse_instant(time_info.get("actualEndTime")),
        "elapsed_minutes": parse_duration_minutes(time_info.get("elapsedTime")),
        "estimated_minutes": parse_duration_minutes(time_info.get("estimatedDuration")),
        "repeat_interval": job.get("repeatInterval"),
    }


def transform(data:list, logger:logging.Logger)->pd.DataFrame:
    try:
        rows = [_flatten(job) for job in data]
        df = pd.DataFrame(rows, columns=COLUMNS)
        df = df.drop_duplicates(subset=["job_id"], keep="last").reset_index(drop=True)
        df = df.astype(object).where(pd.notnull(df), None)
        logger.info(f"Parsed {len(df)} jobs")
        return df

    except Exception as e:
        raise RecoverableError(f"Transform failed: {e}")
