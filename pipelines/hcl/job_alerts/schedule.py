"""Work out how often an HCL WA job runs, from the API's schedule data.

Where the interval lives (verified against the QA server):
  1. EVERY jobs carry it themselves: job.repeatInterval, e.g. "PT5M".
     (jobOptions.every comes back false even for these, so it is not used.)
  2. Otherwise it comes from the job stream definition's run cycles. A run
     cycle either holds repeatInterval itself, or is of type "group" and
     points at a run cycle group (runCycleGroup="/NEXPERIA/D_ALL_CY_2H_A0000")
     whose subsets[].runCycles[] hold it.
  3. Run cycles without repeatInterval give the interval through several
     start times (00:00/06:00/12:00/18:00 -> 6 h) or through their RRULE
     frequency (FREQ=DAILY -> 1 day).
"""
import re
import time
from datetime import datetime, timezone

DAY_MINUTES = 24 * 60

_DURATION = re.compile(
    r"^P(?:(?P<days>\d+(?:\.\d+)?)D)?"
    r"(?:T(?:(?P<hours>\d+(?:\.\d+)?)H)?(?:(?P<minutes>\d+(?:\.\d+)?)M)?(?:(?P<seconds>\d+(?:\.\d+)?)S)?)?$"
)


def parse_duration_minutes(value):
    """ISO-8601 duration ("PT2M", "PT1H30M", "P1D") -> minutes. None if absent or unparseable.

    A bare number is taken as milliseconds: the spec describes repeatInterval
    that way, although the server returns ISO durations.
    """
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return value / 60000
    text = str(value).strip().upper()
    if text.isdigit():
        return int(text) / 60000
    m = _DURATION.match(text)
    if not m or text in ("P", "PT"):
        return None
    parts = {k: float(v) for k, v in m.groupdict().items() if v}
    return (parts.get("days", 0) * DAY_MINUTES + parts.get("hours", 0) * 60
            + parts.get("minutes", 0) + parts.get("seconds", 0) / 60)


def parse_time_of_day_minutes(value):
    """"06:30:00" -> 390. None if absent or unparseable."""
    if not value:
        return None
    try:
        parts = [int(p) for p in str(value).split(":")]
    except ValueError:
        return None
    hours, minutes = parts[0], parts[1] if len(parts) > 1 else 0
    return hours * 60 + minutes


def parse_instant(value):
    """API timestamp ("2026-12-01T10:19:40Z") -> aware datetime, or None."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _rrule_minutes(expression):
    """Interval implied by an RRULE's frequency. None for date lists or no expression."""
    if not expression or "FREQ=" not in expression:
        return None
    rule = dict(p.split("=", 1) for p in expression.split(";") if "=" in p)
    every = int(rule.get("INTERVAL", "1") or 1)
    freq = rule.get("FREQ")
    if freq == "DAILY":
        return every * DAY_MINUTES
    if freq == "WEEKLY":
        days = [d for d in rule.get("BYDAY", "").split(",") if d]
        # Several weekdays: the closest two runs are at least a day apart.
        return DAY_MINUTES if len(days) > 1 and every == 1 else every * 7 * DAY_MINUTES
    if freq == "MONTHLY":
        return every * 30 * DAY_MINUTES
    if freq == "YEARLY":
        return every * 365 * DAY_MINUTES
    return None


def interval_from_run_cycles(run_cycles):
    """Shortest interval implied by a flat list of (non-group) run cycles, in minutes."""
    candidates = []
    start_times = set()

    for rc in run_cycles:
        repeat = parse_duration_minutes(rc.get("repeatInterval"))
        if repeat:
            candidates.append(repeat)
            continue
        start = parse_time_of_day_minutes(rc.get("startTime"))
        if start is not None:
            start_times.add(start)
        freq = _rrule_minutes(rc.get("expression"))
        if freq:
            candidates.append(freq)

    # Several start times within the day: the gap between them, including the
    # wrap from the last run of the day to the first run of the next.
    if len(start_times) > 1:
        times = sorted(start_times)
        gaps = [b - a for a, b in zip(times, times[1:])] + [times[0] + DAY_MINUTES - times[-1]]
        candidates.append(min(gaps))

    return min(candidates) if candidates else None


def _valid_now(definition, now):
    js = definition.get("def") or {}
    valid_from = parse_instant(js.get("validFrom"))
    valid_to = parse_instant(js.get("validTo"))
    return (valid_from is None or valid_from <= now) and (valid_to is None or now < valid_to)


class IntervalResolver:
    """Resolves a plan job's run interval, caching schedule definitions.

    Job stream definitions are fetched one name at a time (the full list
    returns HTTP 500 on the server) and run cycle groups in one listing; both
    are reused for `cache_minutes`.
    """

    def __init__(self, connector, cache_minutes, logger, failure_retry_minutes=15):
        self.connector = connector
        self.cache_seconds = cache_minutes * 60
        self.failure_retry_seconds = failure_retry_minutes * 60
        self.logger = logger
        self._definitions = {}       # job stream name -> (fetched_at, [definitions])
        self._definition_failures = {}  # job stream name -> (failed_at, error)
        self._groups = None          # run cycle group key -> group definition
        self._groups_fetched_at = 0.0
        self._groups_failure = None  # (failed_at, error) of the last failed listing

    def _expired(self, fetched_at):
        return time.monotonic() - fetched_at > self.cache_seconds

    def _recent_failure(self, failure):
        """Re-raise a lookup that failed within failure_retry_minutes.

        A failed fetch has already spent its full retry cycle (minutes, for a
        timing-out endpoint). Without this, every running job that needs the
        same data would spend it again in the same run.
        """
        if failure and time.monotonic() - failure[0] < self.failure_retry_seconds:
            raise RuntimeError(f"skipped, failed {int(time.monotonic() - failure[0])}s ago: {failure[1]}")

    def _run_cycle_groups(self):
        if self._groups is None or self._expired(self._groups_fetched_at):
            self._recent_failure(self._groups_failure)
            try:
                groups = self.connector.fetch_run_cycle_groups()
            except Exception as e:
                self._groups_failure = (time.monotonic(), e)
                raise
            self._groups = {g.get("key"): g for g in groups}
            self._groups_fetched_at = time.monotonic()
            self._groups_failure = None
        return self._groups

    def _definitions_named(self, name):
        cached = self._definitions.get(name)
        if cached is None or self._expired(cached[0]):
            self._recent_failure(self._definition_failures.get(name))
            try:
                cached = (time.monotonic(), self.connector.fetch_jobstream_definitions(name))
            except Exception as e:
                self._definition_failures[name] = (time.monotonic(), e)
                raise
            self._definitions[name] = cached
            self._definition_failures.pop(name, None)
        return cached[1]

    def _needs_fetch(self, name):
        cached = self._definitions.get(name)
        if cached is not None and not self._expired(cached[0]):
            return False
        failure = self._definition_failures.get(name)
        return not (failure and time.monotonic() - failure[0] < self.failure_retry_seconds)

    def prefetch(self, job_stream_names):
        """Fetch the schedule data a run will need up front, in parallel.

        Definitions of every job stream not cached yet are requested at once;
        then, only if one of them uses a run cycle group, the group listing
        (whose pages the connector also fetches in parallel). resolve() then
        works from the cache. Failures are recorded exactly as resolve() would
        record them, so the back-off applies; nothing here raises.
        """
        job_stream_names = {n for n in job_stream_names if n}
        names = sorted(n for n in job_stream_names if self._needs_fetch(n))
        if names:
            started = time.monotonic()
            for name, result in self.connector.parallel_map(self.connector.fetch_jobstream_definitions, names):
                if isinstance(result, Exception):
                    self._definition_failures[name] = (time.monotonic(), result)
                    self.logger.warning(f"Schedule lookup failed for {name}: {result}")
                else:
                    self._definitions[name] = (time.monotonic(), result)
                    self._definition_failures.pop(name, None)
            self.logger.info(f"Fetched {len(names)} job stream definitions in {time.monotonic() - started:.1f}s")

        uses_groups = any(
            rc.get("type") == "group" and not rc.get("repeatInterval")
            for name in job_stream_names if name in self._definitions
            for d in self._definitions[name][1]
            for rc in (d.get("def") or {}).get("runCycles") or []
        )
        if uses_groups:
            try:
                started = time.monotonic()
                fresh = self._groups is None or self._expired(self._groups_fetched_at)
                self._run_cycle_groups()
                if fresh:
                    self.logger.info(f"Fetched {len(self._groups)} run cycle groups in "
                                     f"{time.monotonic() - started:.1f}s")
            except Exception as e:
                self.logger.warning(f"Run cycle group lookup failed: {e}")

    def _definition_for(self, job_stream_name, job_stream_workstation, folder, now):
        """The definition of this job's stream: same workstation and folder, valid now."""
        candidates = self._definitions_named(job_stream_name)
        for field, value in (("workstation", job_stream_workstation), ("folder", folder)):
            narrowed = [d for d in candidates if (d.get("def") or {}).get(field) == value]
            if narrowed:
                candidates = narrowed
        valid = [d for d in candidates if _valid_now(d, now)] or candidates
        if not valid:
            return None
        # Several versions valid at once is unusual; take the most recent one.
        return max(valid, key=lambda d: str((d.get("def") or {}).get("validFrom") or ""))

    def _expand(self, run_cycles):
        """Replace group run cycles with the run cycles of the group they reference."""
        flat = []
        for rc in run_cycles:
            if rc.get("type") == "group" and not rc.get("repeatInterval"):
                group = self._run_cycle_groups().get(rc.get("runCycleGroup"))
                if group is None:
                    self.logger.warning(f"Run cycle group not found: {rc.get('runCycleGroup')}")
                    continue
                for subset in (group.get("def") or {}).get("subsets") or []:
                    flat.extend(subset.get("runCycles") or [])
            else:
                flat.append(rc)
        return flat

    def resolve(self, repeat_interval, job_stream_name, job_stream_workstation, folder, now):
        """(interval_minutes, source) for a plan job; (None, reason) when unknown."""
        own = parse_duration_minutes(repeat_interval)
        if own:
            return own, "job_repeat_interval"

        if not job_stream_name:
            return None, "no_job_stream"
        try:
            definition = self._definition_for(job_stream_name, job_stream_workstation, folder, now)
            if definition is None:
                return None, "no_definition"   # e.g. ad-hoc submissions (USERJOBS)
            run_cycles = self._expand((definition.get("def") or {}).get("runCycles") or [])
        except Exception as e:
            self.logger.warning(f"Schedule lookup failed for {job_stream_name}: {e}")
            return None, "schedule_lookup_failed"

        interval = interval_from_run_cycles(run_cycles)
        if interval is None:
            return None, "no_interval_in_run_cycles"
        return interval, "job_stream_run_cycles"
