from config.hcl_config import HCL_CONFIG
from framework.logger import get_logger
from framework.decorators import hcl_http_exception_handler
from concurrent.futures import ThreadPoolExecutor
import requests
import urllib3
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
from exceptions.RecoverableError import RecoverableError


PLAN_JOB = "/twsd/api/v2/plan/job"
MODEL_JOBSTREAM = "/twsd/api/v2/model/jobstream"
MODEL_RUNCYCLEGROUP = "/twsd/api/v2/model/runcyclegroup"

# Hard stop for a paging loop; far above any real plan or model size.
MAX_PAGES = 200


class HCL_CONNECTOR:
    """Read-only client for the HCL Workload Automation REST API v2.

    Only GET is ever sent. The same URLs also accept PATCH/POST/PUT/DELETE
    (modify, create, lock, delete), so no other method may be added here.
    Model queries always pass lock=false so a read never locks a definition.
    """

    def __init__(self, config:HCL_CONFIG):
        self.config = config
        self.logger = get_logger(config.pipeline_name)

    @hcl_http_exception_handler()
    def _get(self, path, params):
        response = requests.get(
            self.config.base_url + path,
            headers={**self.config.header, "Authorization": f"Bearer {self.config.api_token}"},
            params=params,
            timeout=self.config.timeout,
            verify=self.config.verify_ssl,
        )
        response.raise_for_status()
        return response.json()

    def parallel_map(self, func, items):
        """[(item, result or exception)] for func(item), at most max_parallel_requests at once.

        Exceptions are returned, not raised, so one failure does not hide the
        results of the other calls. Order follows `items`.
        """
        items = list(items)
        workers = min(self.config.max_parallel_requests, len(items))

        def call(item):
            try:
                return item, func(item)
            except Exception as e:
                return item, e

        if workers <= 1:
            return [call(item) for item in items]
        with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="hcl") as pool:
            return list(pool.map(call, items))

    @staticmethod
    def _add_rows(page, rows, seen):
        """Append the rows of `page` not seen yet; return how many were new."""
        new = 0
        for row in page:
            key = row.get("id") or row.get("key") or id(row)
            if key not in seen:
                seen.add(key)
                rows.append(row)
                new += 1
        return new

    def _query_all(self, path, params, limit=None):
        """Fetch every page of a v2 list query.

        Pages by offset rather than following `next`: the server returns
        next=null on the run cycle group list even when more rows exist. It also
        does not always honour `limit`, so pages can overlap; rows are
        de-duplicated by id and paging stops once `count` rows are collected.

        The first page gives `count`, so the remaining offsets are known and
        are fetched in parallel. If those pages come back short of `count`
        (the server ignored `limit`), the rest is paged sequentially.
        """
        limit = limit or self.config.page_limit
        rows, seen = [], set()

        first = self._get(path, {**params, "limit": limit, "offset": 0})
        page = first.get("results") or []
        total = first.get("count")
        self._add_rows(page, rows, seen)

        if not page or (total is not None and len(rows) >= total) or (total is None and len(page) < limit):
            return rows

        offset = len(page)
        if total is not None and len(page) == limit and self.config.max_parallel_requests > 1:
            offsets = list(range(limit, total, limit))[:MAX_PAGES]
            results = self.parallel_map(
                lambda off: self._get(path, {**params, "limit": limit, "offset": off}), offsets)
            for off, result in results:
                if isinstance(result, Exception):
                    raise result
                self._add_rows(result.get("results") or [], rows, seen)
            if len(rows) >= total:
                return rows
            # Short pages leave gaps between the fixed offsets that continuing
            # from the end would never fill, so start over sequentially.
            self.logger.warning(f"Parallel paging of {path} got {len(rows)}/{total} rows; "
                                f"paging it again sequentially")
            return self._page_sequentially(path, params, limit, 0, [], set())

        return self._page_sequentially(path, params, limit, offset, rows, seen)

    def _page_sequentially(self, path, params, limit, offset, rows, seen):
        for _ in range(MAX_PAGES):
            data = self._get(path, {**params, "limit": limit, "offset": offset})
            page = data.get("results") or []
            total = data.get("count")

            new = self._add_rows(page, rows, seen)

            if not page or new == 0:
                break
            if total is not None and len(rows) >= total:
                break
            if total is None and len(page) < limit:
                break
            offset += len(page)
        else:
            self.logger.error(f"Stopped paging {path} after {MAX_PAGES} pages ({len(rows)} rows)")

        return rows

    def fetch_jobs_by_status(self, statuses, internal_statuses=()):
        """Jobs in the current plan that have a run in one of `statuses`
        (commonStatus) or `internal_statuses` (compositeStatus.status, e.g. WAIT).

        The OQL matches any run of the job, not only the latest, so callers
        must still check the current run's status.
        """
        def quoted(values):
            return ",".join(f"'{v}'" for v in values)

        oql = f"jobruns.commonStatus IN [{quoted(statuses)}]"
        if internal_statuses:
            oql += f" OR jobruns.compositeStatus.status IN [{quoted(internal_statuses)}]"
        try:
            return self._query_all(PLAN_JOB, {"plan_id": "current", "oql": oql})
        except Exception as e:
            raise RecoverableError(f"Error fetching jobs in {list(statuses) + list(internal_statuses)}: {e}")

    def fetch_plan_job_instances(self, job_stream_name, job_name):
        """Every instance of job `job_name` of stream `job_stream_name` in the current plan.

        Each instance carries its runs in `jobruns`. Instances of a stream on
        other workstations or in other folders are included; callers narrow.
        """
        stream = job_stream_name.replace("'", "''")
        job = job_name.replace("'", "''")
        try:
            return self._query_all(PLAN_JOB, {
                "plan_id": "current",
                "oql": f"jobStreamName = '{stream}' AND name = '{job}'",
            })
        except Exception as e:
            raise RecoverableError(f"Error fetching plan runs of {job_stream_name}.{job_name}: {e}")

    def fetch_jobstream_definitions(self, name):
        """All definitions named `name` (any folder/workstation/version).

        The unfiltered list endpoint returns HTTP 500 on this server, so
        definitions are fetched one job stream at a time.
        """
        escaped = name.replace("'", "''")
        try:
            return self._query_all(MODEL_JOBSTREAM, {"lock": "false", "oql": f"name = '{escaped}'"})
        except Exception as e:
            raise RecoverableError(f"Error fetching job stream definition {name}: {e}")

    def fetch_run_cycle_groups(self):
        try:
            # Smaller pages: this listing is slow per row, and a full-size page
            # runs past the request timeout.
            return self._query_all(MODEL_RUNCYCLEGROUP, {"lock": "false"},
                                   limit=self.config.run_cycle_group_page_limit)
        except Exception as e:
            raise RecoverableError(f"Error fetching run cycle groups: {e}")

    def __repr__(self):
        return f"{self.config}"
