"""Average runtime of a job's recent runs, for jobs with no known interval.

There is no run history endpoint in the v2 API, so the history is what the
current plan holds: every plan instance of the same job (one per job stream
instance), each with its runs in `jobruns` (reruns and EVERY repetitions
included). Verified against the QA server: a job of a stream scheduled every
2 h has ~13 instances in the plan.

Only finished runs in `statuses` (by default SUCCESSFUL) count: a running
run has no runtime yet, and a run that failed after seconds would pull the
average down.
"""
import time
from .schedule import parse_duration_minutes, parse_instant


def run_runtime_minutes(run):
    """How long a finished run lasted: end - start, else the API's elapsedTime."""
    info = run.get("timeInfo") or {}
    start, end = parse_instant(info.get("actualStartTime")), parse_instant(info.get("actualEndTime"))
    if start is not None and end is not None and end > start:
        return (end - start).total_seconds() / 60
    return parse_duration_minutes(info.get("elapsedTime"))


def recent_runtimes(instances, job_stream_workstation, folder, statuses, count):
    """Runtimes (minutes) of the `count` most recently finished runs, newest first."""
    for field, value in (("jobStreamWorkstation", job_stream_workstation), ("folder", folder)):
        narrowed = [i for i in instances if i.get(field) == value]
        if narrowed:
            instances = narrowed

    finished = []
    seen = set()
    for instance in instances:
        for run in instance.get("jobruns") or []:
            if run.get("commonStatus") not in statuses or run.get("id") in seen:
                continue
            seen.add(run.get("id"))
            runtime = run_runtime_minutes(run)
            end = parse_instant((run.get("timeInfo") or {}).get("actualEndTime"))
            if runtime is not None and end is not None:
                finished.append((end, runtime))

    finished.sort(key=lambda r: r[0], reverse=True)
    return [runtime for _, runtime in finished[:count]]


class RuntimeHistory:
    """Average runtime of a job's last `runs` finished runs, cached per job.

    Lookups are per (job stream name, job name). Results are reused for
    `cache_minutes`; a failed lookup is not repeated for `failure_retry_minutes`.
    """

    def __init__(self, connector, runs, statuses, cache_minutes, failure_retry_minutes, logger):
        self.connector = connector
        self.runs = runs
        self.statuses = set(statuses)
        self.cache_seconds = cache_minutes * 60
        self.failure_retry_seconds = failure_retry_minutes * 60
        self.logger = logger
        self._instances = {}  # (stream, job) -> (fetched_at, [plan job instances])
        self._failures = {}   # (stream, job) -> failed_at

    def _needs_fetch(self, key):
        cached = self._instances.get(key)
        if cached is not None and time.monotonic() - cached[0] <= self.cache_seconds:
            return False
        failed_at = self._failures.get(key)
        return not (failed_at is not None and time.monotonic() - failed_at < self.failure_retry_seconds)

    def _store(self, key, result):
        if isinstance(result, Exception):
            self._failures[key] = time.monotonic()
            self.logger.warning(f"Run history lookup failed for {key[0]}.{key[1]}: {result}")
        else:
            self._instances[key] = (time.monotonic(), result)
            self._failures.pop(key, None)

    def prefetch(self, keys):
        """Fetch the plan instances of every (stream, job) in `keys` not cached, in parallel."""
        keys = sorted({k for k in keys if k[0] and k[1] and self._needs_fetch(k)})
        if not keys:
            return
        started = time.monotonic()
        for key, result in self.connector.parallel_map(
                lambda k: self.connector.fetch_plan_job_instances(*k), keys):
            self._store(key, result)
        self.logger.info(f"Fetched run history of {len(keys)} jobs in {time.monotonic() - started:.1f}s")

    def average(self, job_stream_name, job_name, job_stream_workstation, folder):
        """(average runtime in minutes, number of runs averaged); (None, 0) when there is none."""
        key = (job_stream_name, job_name)
        if not key[0] or not key[1]:
            return None, 0
        if self._needs_fetch(key):
            try:
                self._store(key, self.connector.fetch_plan_job_instances(*key))
            except Exception as e:
                self._store(key, e)
        cached = self._instances.get(key)
        if cached is None:
            return None, 0
        runtimes = recent_runtimes(cached[1], job_stream_workstation, folder, self.statuses, self.runs)
        if not runtimes:
            return None, 0
        return sum(runtimes) / len(runtimes), len(runtimes)
