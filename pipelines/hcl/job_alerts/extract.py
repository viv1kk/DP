import logging
from connectors.hcl_connector import HCL_CONNECTOR
from exceptions.RecoverableError import RecoverableError


def extract_data(connector:HCL_CONNECTOR, statuses:list, logger:logging.Logger)->list:
    try:
        jobs = connector.fetch_jobs_by_status(statuses)
        logger.info(f"Fetched {len(jobs)} jobs with a run in {statuses}")
        return jobs

    except Exception as e:
        raise RecoverableError(f"{e}")
