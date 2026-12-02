from config.hcl_config import HCL_CONFIG
from framework.logger import get_logger
from framework.decorators import hcl_http_exception_handler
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

    def _query_all(self, path, params):
        """Fetch every page of a v2 list query.

        Pages by offset rather than following `next`: the server returns
        next=null on the run cycle group list even when more rows exist. It also
        does not always honour `limit`, so pages can overlap; rows are
        de-duplicated by id and the loop stops once `count` rows are collected.
        """
        limit = self.config.page_limit
        rows, seen = [], set()
        offset = 0

        for _ in range(MAX_PAGES):
            data = self._get(path, {**params, "limit": limit, "offset": offset})
            page = data.get("results") or []
            total = data.get("count")

            new = 0
            for row in page:
                key = row.get("id") or row.get("key") or id(row)
                if key not in seen:
                    seen.add(key)
                    rows.append(row)
                    new += 1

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

    def fetch_jobs_by_status(self, statuses):
        """Jobs in the current plan that have a run in one of `statuses`.

        The OQL matches any run of the job, not only the latest, so callers
        must still check the current run's status.
        """
        quoted = ",".join(f"'{s}'" for s in statuses)
        try:
            return self._query_all(PLAN_JOB, {
                "plan_id": "current",
                "oql": f"jobruns.commonStatus IN [{quoted}]",
            })
        except Exception as e:
            raise RecoverableError(f"Error fetching jobs in {statuses}: {e}")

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
            return self._query_all(MODEL_RUNCYCLEGROUP, {"lock": "false"})
        except Exception as e:
            raise RecoverableError(f"Error fetching run cycle groups: {e}")

    def __repr__(self):
        return f"{self.config}"
