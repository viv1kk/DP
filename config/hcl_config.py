from config import config
import json

class HCL_CONFIG:
    def __init__(self, file, pipeline_name):
        pipe_conf = config.Config(file).get_pipeline(pipeline_name)
        self.pipeline_name = pipeline_name

        self.base_url = pipe_conf["api"]["base_url"].rstrip("/")
        self.header = json.loads(pipe_conf["api"]["header"])
        self.page_limit = int(pipe_conf["api"]["page_limit"])
        self.retry_count = pipe_conf["api"]["retry_count"]
        self.timeout = pipe_conf["api"]["timeout"]
        self.verify_ssl = bool(pipe_conf["api"]["verify_ssl"])

        self.api_token = pipe_conf["api_credentials"]["api_token"]

        alerts = pipe_conf["alerts"]
        self.error_statuses = list(alerts["error_statuses"])
        self.running_statuses = list(alerts["running_statuses"])
        self.interval_multiplier = float(alerts["interval_multiplier"])
        self.unknown_interval_max_runtime_minutes = float(alerts["unknown_interval_max_runtime_minutes"])
        self.schedule_cache_minutes = float(alerts["schedule_cache_minutes"])

    def __repr__(self):
        # Never print the API token.
        return f"{self.__class__.__name__}({ {k: v for k, v in self.__dict__.items() if k != 'api_token'} })"
