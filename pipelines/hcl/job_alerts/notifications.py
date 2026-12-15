"""Email notification state of HCL WA job alerts, kept in MSSQL.

HCL_JOB_ALERTS holds the alerts open right now and is replaced every run.
This table instead keeps one row per alert_key (<type>|<job_id>|<job_number>)
until `retention_days` after the alert was last seen open, so it survives a
service restart and decides what is mailed:

PENDING  Detected, not mailed yet. Mailed by the next run that still sees it open.
SENT     Mailed. Never mailed again, even if the same run's alert clears and
         comes back (see "Same run, alert comes back" in docs/HCL_JOB_ALERTS.md).
EXPIRED  Cleared before it was mailed, e.g. while the service was down. Not
         mailed; if the same alert opens again it goes back to PENDING, since
         it was never sent.
FAILED   The mail server rejected the mail `max_attempts` times. Not retried.

Delivery is at least once: a row is marked SENT only after the mail server
accepted the mail, so a crash in between mails it again on the next run.
"""
import logging
from datetime import datetime, timedelta
from config.mssql_config import MSSQL_Config
from config.sql_tbl_config import TableConfig
from connectors.mssql_connector import MSSQL_Connector
from .load import CET, IST, _naive

PENDING = "PENDING"
SENT = "SENT"
EXPIRED = "EXPIRED"
FAILED = "FAILED"

# Alert field -> column, copied from the alert when its row is created.
ALERT_FIELDS = [
    "alert_key", "alert_type", "alert_message", "job_id", "job_name", "job_stream_name",
    "job_stream_workstation", "workstation", "folder", "job_number",
]

ERROR_COLUMN_LENGTH = 1000


def _sql_time(value:datetime, tz)->str:
    """Aware datetime -> 'YYYY-MM-DD HH:MM:SS' wall time in `tz`.

    Sent as text, not as a datetime: the legacy "SQL Server" ODBC driver does
    not know DATETIME2 and rejects a datetime parameter for it with "String
    data, right truncation". SQL Server converts this format to DATETIME2
    unambiguously, whatever the driver or DATEFORMAT.
    """
    naive = _naive(value, tz)
    return None if naive is None else naive.strftime("%Y-%m-%d %H:%M:%S")


def _times(value:datetime)->tuple:
    """(CET, IST) wall times of an aware datetime, as SQL text."""
    return _sql_time(value, CET), _sql_time(value, IST)


def _executemany(cursor, query, rows):
    if rows:
        cursor.executemany(query, rows)


class NotificationStore:
    """Reads and updates the notification table. Every method is one transaction."""

    def __init__(self, db:MSSQL_Config, table:TableConfig, retention_days:float,
                 logger:logging.Logger, connector=None):
        self.db = db
        self.table = table.sql_table_name
        self.retention = timedelta(days=retention_days)
        self.logger = logger
        # Anything with run_queries(func) calling func(cursor); a fresh
        # MSSQL_Connector per call by default, like the rest of the pipeline.
        self._connector = connector

    def _run(self, func):
        connector = self._connector or MSSQL_Connector(self.db)
        return connector.run_queries(func)

    def sync(self, alerts:list, now:datetime)->list:
        """Record this run's open alerts and return the ones to mail.

        New alerts become PENDING, PENDING alerts no longer open become
        EXPIRED, EXPIRED alerts open again go back to PENDING, and rows not
        seen open for `retention_days` are deleted. Returns the open alerts
        whose row is PENDING, each with "attempts" (permanent rejections so far).
        """
        t = self.table
        now_cet, now_ist = _times(now)
        cutoff_ist = _sql_time(now - self.retention, IST)
        open_alerts = {a["alert_key"]: a for a in alerts}

        def txn(cursor):
            cursor.execute(f"SELECT alert_key, status, attempts FROM {t}")
            existing = {key: (status, attempts or 0) for key, status, attempts in cursor.fetchall()}

            new = [a for key, a in open_alerts.items() if key not in existing]
            seen = [key for key in open_alerts if key in existing]
            revived = [key for key in seen if existing[key][0] == EXPIRED]
            expired = [key for key, (status, _) in existing.items()
                       if status == PENDING and key not in open_alerts]

            columns = ALERT_FIELDS + ["status", "attempts", "first_detected_CET", "first_detected_IST",
                                      "last_seen_CET", "last_seen_IST"]
            insert = (f"INSERT INTO {t} ({', '.join(f'[{c}]' for c in columns)}) "
                      f"VALUES ({', '.join('?' * len(columns))})")
            _executemany(cursor, insert, [
                tuple(a.get(f) for f in ALERT_FIELDS)
                + (PENDING, 0) + _times(a.get("first_detected_at") or now) + (now_cet, now_ist)
                for a in new
            ])
            _executemany(cursor, f"UPDATE {t} SET last_seen_CET = ?, last_seen_IST = ? WHERE alert_key = ?",
                         [(now_cet, now_ist, key) for key in seen])
            _executemany(cursor, f"UPDATE {t} SET status = ?, closed_CET = NULL, closed_IST = NULL "
                                 f"WHERE alert_key = ? AND status = ?",
                         [(PENDING, key, EXPIRED) for key in revived])
            _executemany(cursor, f"UPDATE {t} SET status = ?, closed_CET = ?, closed_IST = ? "
                                 f"WHERE alert_key = ? AND status = ?",
                         [(EXPIRED, now_cet, now_ist, key, PENDING) for key in expired])
            cursor.execute(f"DELETE FROM {t} WHERE last_seen_IST < ?", cutoff_ist)
            deleted = cursor.rowcount

            pending = {key: 0 for key in revived}
            pending.update({a["alert_key"]: 0 for a in new})
            pending.update({key: existing[key][1] for key in seen if existing[key][0] == PENDING})
            return pending, len(new), len(revived), expired, deleted

        pending, new, revived, expired, deleted = self._run(txn)

        self.logger.info(
            f"Notifications: {new} new, {len(pending)} to mail, {len(expired)} expired unsent"
            + (f", {revived} reopened" if revived else "")
            + (f", {deleted} rows past retention deleted" if deleted and deleted > 0 else "")
        )
        for key in expired:
            self.logger.warning(f"Alert cleared before it was mailed, not sending: {key}")

        return [dict(open_alerts[key], attempts=attempts) for key, attempts in pending.items()]

    def mark_sent(self, keys:list, now:datetime):
        now_cet, now_ist = _times(now)
        self._run(lambda cursor: _executemany(
            cursor,
            f"UPDATE {self.table} SET status = ?, sent_CET = ?, sent_IST = ?, "
            f"last_attempt_CET = ?, last_attempt_IST = ?, last_error = NULL "
            f"WHERE alert_key = ? AND status = ?",
            [(SENT, now_cet, now_ist, now_cet, now_ist, key, PENDING) for key in keys],
        ))

    def record_rejection(self, keys:list, now:datetime, error:str, max_attempts:int)->list:
        """Count a permanent rejection; rows reaching `max_attempts` become FAILED.

        Returns the keys that became FAILED.
        """
        t = self.table
        now_cet, now_ist = _times(now)
        error = error[:ERROR_COLUMN_LENGTH]

        def txn(cursor):
            _executemany(
                cursor,
                f"UPDATE {t} SET attempts = attempts + 1, last_error = ?, "
                f"last_attempt_CET = ?, last_attempt_IST = ? WHERE alert_key = ? AND status = ?",
                [(error, now_cet, now_ist, key, PENDING) for key in keys],
            )
            failed = []
            for key in keys:
                cursor.execute(f"SELECT attempts FROM {t} WHERE alert_key = ? AND status = ?", key, PENDING)
                row = cursor.fetchone()
                if row and row[0] >= max_attempts:
                    failed.append(key)
            _executemany(cursor, f"UPDATE {t} SET status = ?, closed_CET = ?, closed_IST = ? WHERE alert_key = ?",
                         [(FAILED, now_cet, now_ist, key) for key in failed])
            return failed

        return self._run(txn)

    def record_unavailable(self, keys:list, now:datetime, error:str):
        """Note a send that failed because the mail server could not be used.

        The attempt is not counted: the rows stay PENDING until the server is
        back, or until their alert clears.
        """
        now_cet, now_ist = _times(now)
        error = error[:ERROR_COLUMN_LENGTH]
        self._run(lambda cursor: _executemany(
            cursor,
            f"UPDATE {self.table} SET last_error = ?, last_attempt_CET = ?, last_attempt_IST = ? "
            f"WHERE alert_key = ? AND status = ?",
            [(error, now_cet, now_ist, key, PENDING) for key in keys],
        ))
