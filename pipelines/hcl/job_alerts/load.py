"""Full table sync of the open HCL WA job alerts to MSSQL.

Every run replaces the table with the alerts open right now (truncate +
insert in one transaction), so the table always shows the current state and
an alert disappears as soon as it clears. "No open alerts" is a real result,
so an empty run empties the table.
"""
import logging
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd
from config.mssql_config import MSSQL_Config
from config.sql_tbl_config import TableConfig
from connectors.mssql_connector import MSSQL_Connector
from exceptions.RecoverableError import RecoverableError

CET = ZoneInfo("Europe/Berlin")
IST = ZoneInfo("Asia/Kolkata")

# Alert field -> table column prefix; each becomes <prefix>_CET and <prefix>_IST.
TIME_FIELDS = {
    "sched_time": "sched_time",
    "actual_start_time": "actual_start_time",
    "actual_end_time": "actual_end_time",
    "first_detected_at": "first_detected",
    "detected_at": "last_checked",
}

PLAIN_FIELDS = [
    "alert_key", "alert_type", "alert_message", "job_id", "job_name", "job_stream_name",
    "job_stream_workstation", "workstation", "folder", "job_number", "common_status",
    "internal_status", "return_code", "runtime_minutes", "interval_minutes",
    "interval_source", "threshold_minutes", "average_runtime_minutes", "average_runs",
]


def _naive(value, tz):
    """Aware datetime -> naive wall time in `tz`. None stays None."""
    if value is None or pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    # DATETIME2(0) holds whole seconds; drop the fraction so nothing rounds up.
    return value.astimezone(tz).replace(tzinfo=None, microsecond=0)


def _number(value, cast):
    if value is None or pd.isna(value):
        return None
    return cast(value)


def to_frame(alerts:list, columns:list)->pd.DataFrame:
    """Rows for the alert table, in the table's column order."""
    rows = []
    for a in alerts:
        row = {field: a.get(field) for field in PLAIN_FIELDS}
        # JOB_ERROR alerts do not carry the long-running fields at all.
        row["job_number"] = _number(row["job_number"], int)
        row["return_code"] = _number(row["return_code"], int)
        for field in ("runtime_minutes", "interval_minutes", "threshold_minutes", "average_runtime_minutes"):
            row[field] = _number(row[field], float)
        row["average_runs"] = _number(row["average_runs"], int)
        row["mail_excluded"] = bool(a.get("mail_excluded"))
        for field, prefix in TIME_FIELDS.items():
            row[f"{prefix}_CET"] = _naive(a.get(field), CET)
            row[f"{prefix}_IST"] = _naive(a.get(field), IST)
        rows.append(row)

    df = pd.DataFrame(rows, columns=columns)
    # Keep None (-> SQL NULL) rather than NaN/NaT in every column.
    return df.astype(object).where(pd.notnull(df), None)


def load_data(alerts:list, db:MSSQL_Config, table:TableConfig, logger:logging.Logger):
    try:
        df = to_frame(alerts, columns=list(table.sql_columns))
        mssql = MSSQL_Connector(db)
        mssql.truncate_and_insert_df(df=df, table=table, allow_empty=True)
        logger.info(f"Synced {len(df)} open alerts to {table.sql_table_name}")

    except Exception as e:
        raise RecoverableError(f"load_data -> {e}")


def read_first_detected(db:MSSQL_Config, table:TableConfig)->dict:
    """alert_key -> first detection time (aware) of the alerts already in the table.

    Lets a restarted backend keep the original first-detected time, and not
    report alerts that were already open before it stopped as new.
    """
    mssql = MSSQL_Connector(db)
    df = mssql.select_query(f"SELECT alert_key, first_detected_IST FROM {table.sql_table_name}")
    result = {}
    for key, first in df.itertuples(index=False, name=None):
        if key and first is not None and not pd.isna(first):
            first = pd.Timestamp(first).to_pydatetime()
            result[key] = first.replace(tzinfo=IST)
    return result
