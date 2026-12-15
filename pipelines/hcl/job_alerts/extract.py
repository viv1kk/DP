import logging
from connectors.hcl_connector import HCL_CONNECTOR
from exceptions.RecoverableError import RecoverableError


def extract_data(connector:HCL_CONNECTOR, statuses:list, logger:logging.Logger, internal_statuses=())->list:
    try:
        jobs = connector.fetch_jobs_by_status(statuses, internal_statuses)
        logger.info(f"Fetched {len(jobs)} jobs with a run in {list(statuses) + list(internal_statuses)}")
        return jobs

    except Exception as e:
        raise RecoverableError(f"{e}")
