from datetime import datetime, timezone
import pandas as pd
from config.hcl_config import HCL_CONFIG
from config.mssql_config import MSSQL_Config
from config.sql_tbl_config import TableConfig
from connectors.hcl_connector import HCL_CONNECTOR
from exceptions.RecoverableError import RecoverableError
from framework.base_pipeline import BasePipeline
from framework.decorators import pipeline_run_status, singleton_init_once
from framework.logger import get_logger, log_exception, add_file_handler, format_error
from framework.mssql_table_reset import MSSQL_TABLE_MANAGER
from framework.paths import LOG_DIR, DATA_DIR
from .extract import extract_data
from .transform import transform
from .schedule import IntervalResolver, parse_duration_minutes
from .history import RuntimeHistory
from .alerts import evaluate, JOB_LONG_RUNNING
from .load import load_data, read_first_detected
from .notifications import NotificationStore
from .mailer import (build_message, mail_order, is_excluded, make_sender, ExclusionList,
                     MailRejected, MailUnavailable)


def describe(alert:dict)->str:
    """One-line, human-readable reason for an alert."""
    if alert["alert_type"] == JOB_LONG_RUNNING:
        if alert["threshold_basis"] == "interval":
            basis = f"interval {alert['interval_minutes']:g} min via {alert['interval_source']}"
        elif alert["threshold_basis"] == "average_runtime":
            basis = (f"no interval: {alert['interval_source']}, avg runtime "
                     f"{alert['average_runtime_minutes']:g} min of last {alert['average_runs']} runs")
        else:
            basis = f"no interval: {alert['interval_source']}, no run history, fixed limit"
        state = "running" if alert["common_status"] == "RUNNING" else f"in {alert['internal_status']}"
        return (f"{state} {alert['runtime_minutes']:.0f} min, threshold "
                f"{alert['threshold_minutes']:g} min ({basis})")
    return f"{alert['internal_status']} rc={alert['return_code']}"


@singleton_init_once
class HCL_JOB_ALERTS(BasePipeline):
    """Detects HCL WA jobs in error, or running longer than their interval (or usual runtime).

    Read-only against HCL WA. Each run fully syncs the open alerts to the
    HCL_JOB_ALERTS table (the table is replaced, so cleared alerts drop out),
    logs the alerts that are new since the previous run, and mails the ones
    not mailed yet (state in HCL_JOB_ALERT_NOTIFICATIONS, see notifications.py).
    """

    def __init__(self):
        self.pipeline_name = "HCL_JOB_ALERTS"

        self.hcl_config = HCL_CONFIG(file="hcl_config.yaml",
                            pipeline_name=self.pipeline_name)
        self.mssql_config = MSSQL_Config()
        self.logger = get_logger(self.pipeline_name)
        # The connector, schedule lookups and the orchestrator worker all log
        # under this same name, so the file holds the full trace of each run.
        add_file_handler(self.logger, LOG_DIR / "HCL_JOB_ALERTS.log")

        self.tbl_config = TableConfig(
            sql_table_name = self.hcl_config.sql_table_name,
            sql_pk = self.hcl_config.sql_pk,
            sql_pk_constraint_name = self.hcl_config.sql_pk_constraint_name,
            sql_columnar_index_name = self.hcl_config.sql_columnar_index_name,
            sql_columns = self.hcl_config.sql_columns,
        )
        self.notification_tbl_config = TableConfig(
            sql_table_name = self.hcl_config.notification_sql_table_name,
            sql_pk = self.hcl_config.notification_sql_pk,
            sql_pk_constraint_name = self.hcl_config.notification_sql_pk_constraint_name,
            sql_columns = self.hcl_config.notification_sql_columns,
        )
        # Both tables, for the maintenance API and BACC_ETL_JOB_CONTROL.
        self.tbls_config = {
            "open_alerts": self.tbl_config,
            "notifications": self.notification_tbl_config,
        }
        self.notifications = NotificationStore(
            db=self.mssql_config,
            table=self.notification_tbl_config,
            retention_days=self.hcl_config.notification_retention_days,
            logger=self.logger,
        )
        # With mail off nothing is sent, so the relay settings are not needed:
        # fall back to the log sender rather than build one for an empty host.
        cfg = self.hcl_config
        self.mail_sender = make_sender(cfg.email_transport if cfg.email_enabled else "log",
                                       self.logger, smtp=cfg.email_smtp)
        # Edited from the BACC UI (maintenance file hcl_job_alert_exclusions);
        # re-read on the next run after it changes.
        self.exclusions = ExclusionList(DATA_DIR / cfg.email_exclude_file, self.logger)

        self.connector = HCL_CONNECTOR(config=self.hcl_config)
        self.resolver = IntervalResolver(
            connector=self.connector,
            cache_minutes=self.hcl_config.schedule_cache_minutes,
            failure_retry_minutes=self.hcl_config.schedule_failure_retry_minutes,
            logger=self.logger,
        )
        self.history = RuntimeHistory(
            connector=self.connector,
            runs=self.hcl_config.average_runs,
            statuses=self.hcl_config.average_run_statuses,
            cache_minutes=self.hcl_config.history_cache_minutes,
            failure_retry_minutes=self.hcl_config.schedule_failure_retry_minutes,
            logger=self.logger,
        )
        # alert_key -> first detected time of every alert open on the previous
        # run, so an ongoing problem is reported once and keeps its original
        # detection time. Seeded from the table on the first run, so a restart
        # does not report the already open alerts again.
        self._open_alerts = {}
        self._seeded = False


    @pipeline_run_status()
    def etl(self):
        try:
            self.data = self.extract()
            self.df = self.transform(data=self.data)
            self.alerts = self.flag_excluded(alerts=self.track(alerts=self.detect(df=self.df)))
            self.log_new(alerts=self.alerts)
            self.load(alerts=self.alerts)
            # Last, so a run that failed anywhere before mails nothing.
            self.notify(alerts=self.alerts)
        except Exception as e:
            raise RecoverableError(f"{e}")


    def run(self):
        try:
            self.etl()
        except RecoverableError as e:
            log_exception(self.logger, "Recoverable Error", e)
        except Exception as e:
            log_exception(self.logger, "Unexpected Error", e)


    def extract(self)->list:
        self.logger.info("Extracting data")
        statuses = self.hcl_config.error_statuses + self.hcl_config.running_statuses
        return extract_data(connector=self.connector, statuses=statuses, logger=self.logger,
                            internal_statuses=self.hcl_config.running_internal_statuses)


    def transform(self, data:list)->pd.DataFrame:
        self.logger.info("Transforming data")
        return transform(data, logger=self.logger)


    def detect(self, df:pd.DataFrame)->list:
        now = datetime.now(timezone.utc)
        cfg = self.hcl_config

        # Every job evaluate() will resolve an interval for: errored or running,
        # and not carrying its own repeat interval. Their schedules are fetched
        # in parallel here, so the per-job lookups below hit the cache.
        checked = df[df["common_status"].isin(cfg.error_statuses + cfg.running_statuses)
                     | df["internal_status"].isin(cfg.running_internal_statuses)]
        self.resolver.prefetch(
            row["job_stream_name"] for row in checked.to_dict("records")
            if not parse_duration_minutes(row["repeat_interval"])
        )

        intervals = {
            row["job_id"]: self.resolver.resolve(
                repeat_interval=row["repeat_interval"],
                job_stream_name=row["job_stream_name"],
                job_stream_workstation=row["job_stream_workstation"],
                folder=row["folder"],
                now=now,
            )
            for row in checked.to_dict("records")
        }

        # Every alert shows the job's average runtime, and running jobs with no
        # interval use it as their threshold: fetch the run history of all
        # checked jobs in parallel up front (cached for history_cache_minutes).
        self.history.prefetch(
            (row["job_stream_name"], row["job_name"]) for row in checked.to_dict("records")
        )

        def resolve_average(row):
            return self.history.average(
                job_stream_name=row["job_stream_name"],
                job_name=row["job_name"],
                job_stream_workstation=row["job_stream_workstation"],
                folder=row["folder"],
            )

        return evaluate(
            df, now,
            resolve_interval=lambda row: intervals[row["job_id"]],
            resolve_average=resolve_average,
            error_statuses=cfg.error_statuses,
            running_statuses=cfg.running_statuses,
            running_internal_statuses=cfg.running_internal_statuses,
            threshold_margin_minutes=cfg.threshold_margin_minutes,
            unknown_interval_max_runtime_minutes=cfg.unknown_interval_max_runtime_minutes,
        )


    def _seed_open_alerts(self):
        if self._seeded:
            return
        try:
            self._open_alerts = read_first_detected(db=self.mssql_config, table=self.tbl_config)
            self.logger.info(f"Loaded {len(self._open_alerts)} open alerts from {self.tbl_config.sql_table_name}")
        except Exception as e:
            # Not fatal: the load below fails loudly if the table is unusable.
            self.logger.warning(f"Could not read open alerts from {self.tbl_config.sql_table_name}: {format_error(e)}")
        self._seeded = True


    def track(self, alerts:list)->list:
        """Add first_detected_at, is_new and alert_message to each alert."""
        self._seed_open_alerts()

        for a in alerts:
            first = self._open_alerts.get(a["alert_key"])
            a["is_new"] = first is None
            a["first_detected_at"] = first or a["detected_at"]
            a["alert_message"] = describe(a)

        # Alerts that cleared are forgotten: if they come back they are new.
        self._open_alerts = {a["alert_key"]: a["first_detected_at"] for a in alerts}
        return alerts


    def flag_excluded(self, alerts:list)->list:
        """Set mail_excluded on each alert: matched by a rule of the exclusion
        CSV, so never mailed. Shown in HCL_JOB_ALERTS and used by notify()."""
        rules = self.exclusions.rules()
        for a in alerts:
            a["mail_excluded"] = is_excluded(a, rules)
        return alerts


    def log_new(self, alerts:list):
        new = [a for a in alerts if a["is_new"]]
        self.logger.info(f"{len(alerts)} open alerts, {len(new)} new")
        for a in new:
            self.logger.warning(
                f"{a['alert_type']}: {a['job_stream_workstation']}#{a['job_stream_name']}.{a['job_name']} "
                f"(job {a['job_number']}) {a['alert_message']}"
            )


    def notify(self, alerts:list):
        """Mail each open alert not mailed yet, one mail per alert."""
        cfg = self.hcl_config
        now = datetime.now(timezone.utc)
        tracked = [a for a in alerts if not a["mail_excluded"]]
        if len(tracked) < len(alerts):
            self.logger.info(f"{len(alerts) - len(tracked)} open alerts excluded from mail")

        pending = sorted(self.notifications.sync(alerts=tracked, now=now), key=mail_order)
        if not pending:
            return
        if not cfg.email_enabled:
            self.logger.info(f"Email disabled: {len(pending)} alerts waiting to be mailed")
            return

        sent = 0
        for i, alert in enumerate(pending):
            message = build_message(alert, environment=cfg.email_environment, dwc_url=cfg.email_dwc_url,
                                    sender=cfg.email_from, to=cfg.email_to, cc=cfg.email_cc)
            try:
                self.mail_sender.send(message)
            except MailRejected as e:
                failed = self.notifications.record_rejection(
                    [message.alert_key], now, format_error(e), cfg.email_max_attempts)
                self.logger.error(f"Mail server refused '{message.subject}': {format_error(e)}"
                                  + ("; alert marked FAILED" if failed else ""))
            except Exception as e:
                # MailUnavailable, or a failure we cannot classify: keep this
                # and the remaining alerts PENDING without counting the
                # attempt, and stop here, since the rest would fail the same way.
                kind = "unavailable" if isinstance(e, MailUnavailable) else "failed unexpectedly"
                unsent = [a["alert_key"] for a in pending[i:]]
                self.notifications.record_unavailable(unsent, now, format_error(e))
                self.logger.warning(f"Mail {kind} after {sent} sent, {len(unsent)} alerts kept "
                                    f"for the next run: {format_error(e)}")
                return
            else:
                self.notifications.mark_sent([message.alert_key], datetime.now(timezone.utc))
                sent += 1
        self.logger.info(f"Mailed {sent} of {len(pending)} alerts")


    def load(self, alerts:list):
        self.logger.info("Loading data")
        load_data(alerts=alerts, db=self.mssql_config, table=self.tbl_config, logger=self.logger)


    def reset_mssql_table(self):
        """Recreate the open alerts table. The notification table is left alone."""
        MSSQL_TABLE_MANAGER(tbl_config=self.tbl_config).recreate()


    def reset_notification_table(self):
        """Recreate the notification table: every alert still open is mailed again."""
        MSSQL_TABLE_MANAGER(tbl_config=self.notification_tbl_config).recreate()
