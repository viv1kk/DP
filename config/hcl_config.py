from config import config
import json

class HCL_CONFIG:
    def __init__(self, file, pipeline_name):
        pipe_conf = config.Config(file).get_pipeline(pipeline_name)
        self.pipeline_name = pipeline_name

        self.base_url = pipe_conf["api"]["base_url"].rstrip("/")
        self.header = json.loads(pipe_conf["api"]["header"])
        self.page_limit = int(pipe_conf["api"]["page_limit"])
        self.run_cycle_group_page_limit = int(pipe_conf["api"].get("run_cycle_group_page_limit", self.page_limit))
        self.max_parallel_requests = max(1, int(pipe_conf["api"].get("max_parallel_requests", 1)))
        self.retry_count = pipe_conf["api"]["retry_count"]
        self.timeout = pipe_conf["api"]["timeout"]
        self.verify_ssl = bool(pipe_conf["api"]["verify_ssl"])

        self.api_token = pipe_conf["api_credentials"]["api_token"]

        alerts = pipe_conf["alerts"]
        self.error_statuses = list(alerts["error_statuses"])
        self.running_statuses = list(alerts["running_statuses"])
        self.running_internal_statuses = list(alerts.get("running_internal_statuses", []))
        self.threshold_margin_minutes = float(alerts.get("threshold_margin_minutes", 15))
        self.average_runs = int(alerts.get("average_runs", 10))
        self.average_run_statuses = list(alerts.get("average_run_statuses", ["SUCCESSFUL"]))
        self.history_cache_minutes = float(alerts.get("history_cache_minutes", 60))
        self.unknown_interval_max_runtime_minutes = float(alerts["unknown_interval_max_runtime_minutes"])
        self.schedule_cache_minutes = float(alerts["schedule_cache_minutes"])
        self.schedule_failure_retry_minutes = float(alerts.get("schedule_failure_retry_minutes", 15))

        email = pipe_conf.get("email") or {}
        self.email_enabled = bool(email.get("enabled", False))
        self.email_environment = str(email.get("environment") or "")
        self.email_transport = str(email.get("transport") or "log")
        self.email_from = str(email.get("from") or "")
        self.email_to = list(email.get("to") or [])
        self.email_cc = list(email.get("cc") or [])
        self.email_dwc_url = str(email.get("dwc_url") or "")
        self.email_max_attempts = max(1, int(email.get("max_attempts", 3)))
        if "exclude" in email:
            raise ValueError("email.exclude has moved to the CSV named by email.exclude_file "
                             "(managed through the maintenance API)")
        # Relative to the data folder.
        self.email_exclude_file = str(email.get("exclude_file") or "hcl/HCL_JOB_ALERT_EXCLUSIONS.csv")
        smtp = email.get("smtp") or {}
        self.email_smtp = {
            "host": str(smtp.get("host") or ""),
            "port": int(smtp.get("port") or 25),
            "timeout": float(smtp.get("timeout_seconds") or 30),
            "starttls": bool(smtp.get("starttls", False)),
        }
        if self.email_enabled and not self.email_to:
            raise ValueError("email.enabled is true but email.to is empty")
        if self.email_enabled and self.email_transport == "smtp":
            if not self.email_smtp["host"]:
                raise ValueError("email.transport is smtp but email.smtp.host is empty")
            if not self.email_from:
                raise ValueError("email.transport is smtp but email.from is empty")

        notifications = pipe_conf["notifications"]
        self.notification_retention_days = float(notifications.get("retention_days", 30))
        self.notification_sql_table_name = notifications["sql_table_name"]
        self.notification_sql_pk = notifications["sql_pk"]
        self.notification_sql_pk_constraint_name = notifications["sql_pk_constraint_name"]
        self.notification_sql_columns = json.loads(notifications["sql_columns"])

        # SQL SPECIFIC
        destination = pipe_conf["destination"]
        self.sql_table_name = destination["sql_table_name"]
        self.sql_pk = destination["sql_pk"]
        self.sql_pk_constraint_name = destination["sql_pk_constraint_name"]
        self.sql_columnar_index_name = destination["sql_columnar_index_name"]
        self.sql_columns = json.loads(destination["sql_columns"])

    def __repr__(self):
        # Never print the API token.
        return f"{self.__class__.__name__}({ {k: v for k, v in self.__dict__.items() if k != 'api_token'} })"
