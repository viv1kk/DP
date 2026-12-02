from datetime import datetime, timezone
import pandas as pd
from config.hcl_config import HCL_CONFIG
from connectors.hcl_connector import HCL_CONNECTOR
from exceptions.RecoverableError import RecoverableError
from framework.base_pipeline import BasePipeline
from framework.logger import get_logger, log_exception, add_file_handler
from framework.paths import LOG_DIR
from .extract import extract_data
from .transform import transform
from .schedule import IntervalResolver
from .alerts import evaluate


class HCL_JOB_ALERTS(BasePipeline):
    """Detects HCL WA jobs in error, or running far longer than their interval.

    Read-only against HCL WA. Sending alerts is not decided yet, so new alerts
    are logged; notify() is where a channel (email, Teams, ServiceNow, SQL)
    plugs in.
    """

    def __init__(self):
        self.pipeline_name = "HCL_JOB_ALERTS"

        self.hcl_config = HCL_CONFIG(file="hcl_config.yaml",
                            pipeline_name=self.pipeline_name)
        self.logger = get_logger(self.pipeline_name)
        # The connector, schedule lookups and the orchestrator worker all log
        # under this same name, so the file holds the full trace of each run.
        add_file_handler(self.logger, LOG_DIR / "HCL_JOB_ALERTS.log")
        self.connector = HCL_CONNECTOR(config=self.hcl_config)
        self.resolver = IntervalResolver(
            connector=self.connector,
            cache_minutes=self.hcl_config.schedule_cache_minutes,
            logger=self.logger,
        )
        # alert_key of every alert raised on the previous run, so an ongoing
        # problem is reported once and not on every poll. In memory only: a
        # restart reports the open alerts again.
        self._active_alert_keys = set()


    def run(self):
        try:
            self.data = self.extract()
            self.df = self.transform(data=self.data)
            self.alerts = self.detect(df=self.df)
            self.notify(alerts=self.alerts)
        except RecoverableError as e:
            log_exception(self.logger, "Recoverable Error", e)
        except Exception as e:
            log_exception(self.logger, "Unexpected Error", e)


    def extract(self)->list:
        self.logger.info("Extracting data")
        statuses = self.hcl_config.error_statuses + self.hcl_config.running_statuses
        return extract_data(connector=self.connector, statuses=statuses, logger=self.logger)


    def transform(self, data:list)->pd.DataFrame:
        self.logger.info("Transforming data")
        return transform(data, logger=self.logger)


    def detect(self, df:pd.DataFrame)->list:
        now = datetime.now(timezone.utc)

        def resolve_interval(row):
            return self.resolver.resolve(
                repeat_interval=row["repeat_interval"],
                job_stream_name=row["job_stream_name"],
                job_stream_workstation=row["job_stream_workstation"],
                folder=row["folder"],
                now=now,
            )

        cfg = self.hcl_config
        return evaluate(
            df, now, resolve_interval,
            error_statuses=cfg.error_statuses,
            running_statuses=cfg.running_statuses,
            interval_multiplier=cfg.interval_multiplier,
            unknown_interval_max_runtime_minutes=cfg.unknown_interval_max_runtime_minutes,
        )


    def notify(self, alerts:list):
        current = {a["alert_key"] for a in alerts}
        new = [a for a in alerts if a["alert_key"] not in self._active_alert_keys]
        self._active_alert_keys = current

        self.logger.info(f"{len(alerts)} open alerts, {len(new)} new")
        for a in new:
            if a.get("runtime_minutes") is not None:
                if a["interval_minutes"]:
                    basis = f"interval {a['interval_minutes']:g} min via {a['interval_source']}"
                else:
                    basis = f"no interval: {a['interval_source']}, fixed limit"
                detail = (f"running {a['runtime_minutes']:.0f} min, threshold {a['threshold_minutes']:g} min "
                          f"({basis})")
            else:
                detail = f"{a['internal_status']} rc={a['return_code']}"
            self.logger.warning(
                f"{a['alert_type']}: {a['job_stream_workstation']}#{a['job_stream_name']}.{a['job_name']} "
                f"(job {a['job_number']}) {detail}"
            )
