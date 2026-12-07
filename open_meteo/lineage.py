"""OpenLineage events for the ingestion jobs, sent to Marmot from the code that moves the data.

Env: MARMOT_URL and MARMOT_ADMIN_PASSWORD (no events without them), OPENLINEAGE_NAMESPACE (prod), and DAG_NAME and
DAG_RUN_ID from Dagu, which link a job to the DAG run that started it.

Lineage is observability: whatever goes wrong here is logged and the pipeline carries on.
"""

import json
import logging
import os
import urllib.request
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from urllib.parse import urlsplit

from .config import API_URL, DATASET, TABLE, bucket_url

log = logging.getLogger(__name__)

PRODUCER = "https://github.com/maison-douce-bakery/data-ingestion"
LOGIN_TIMEOUT_SECONDS = 10


def namespace() -> str:
    return os.environ.get("OPENLINEAGE_NAMESPACE", "prod")


# Datasets as (namespace, name), following the OpenLineage naming conventions.

def api_dataset() -> tuple[str, str]:
    url = urlsplit(API_URL)
    return f"{url.scheme}://{url.netloc}", url.path.lstrip("/")


def lake_dataset() -> tuple[str, str]:
    return bucket_url(), f"{DATASET}/{TABLE}"


def table_dataset(schema: str, table: str) -> tuple[str, str]:
    # The same names dbt-ol gives the table when dbt reads it, so Marmot joins the two into one path.
    env = os.environ
    server = f"postgres://{env['DP_LOADER_HOST']}:{env.get('DP_LOADER_PORT', '5432')}"
    return server, f"{env.get('DP_LOADER_DBNAME', 'bakery')}.{schema}.{table}"


def _client():
    url, password = os.environ.get("MARMOT_URL"), os.environ.get("MARMOT_ADMIN_PASSWORD")
    if not (url and password):
        return None
    from openlineage.client import OpenLineageClient

    request = urllib.request.Request(
        f"{url.rstrip('/')}/api/v1/users/login",
        data=json.dumps({"username": "admin", "password": password}).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=LOGIN_TIMEOUT_SECONDS) as response:
        token = json.load(response)["access_token"]
    return OpenLineageClient(config={"transport": {
        "type": "http", "url": url, "timeout": 5, "auth": {"type": "api_key", "apiKey": token},
    }})


def dag_run_uuid(run_id: str) -> str:
    """OpenLineage run ids are UUIDs and Dagu's are not: derive one, the same way the dbt_build DAG does."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"dagu:{run_id}"))


def _parent_facet() -> dict:
    dag, run_id = os.environ.get("DAG_NAME"), os.environ.get("DAG_RUN_ID")
    if not (dag and run_id):
        return {}
    from openlineage.client.facet_v2 import parent_run

    return {"parent": parent_run.ParentRunFacet(
        run=parent_run.Run(runId=dag_run_uuid(run_id)), job=parent_run.Job(namespace=namespace(), name=dag))}


def _start(job_name, tool, describe):
    """Return a function that sends one event of this run, or None when lineage is off or cannot be set up."""
    try:
        client = _client()
        if client is None:
            return None
        from openlineage.client.event_v2 import InputDataset, Job, OutputDataset, Run, RunEvent, RunState
        from openlineage.client.facet_v2 import error_message_run, job_type_job
        from openlineage.client.uuid import generate_new_uuid

        inputs, outputs = describe()
        # The integration is the tool that does the work; Marmot shows its name and logo.
        job = Job(namespace=namespace(), name=job_name, facets={
            "jobType": job_type_job.JobTypeJobFacet(processingType="BATCH", integration=tool, jobType="JOB")})
        run_id = str(generate_new_uuid())
        try:
            facets = _parent_facet()
        except Exception:
            log.warning("lineage: the Dagu run cannot be linked", exc_info=True)
            facets = {}
    except Exception:
        log.warning("lineage is off for %s", job_name, exc_info=True)
        return None

    def send(state, error=None):
        try:
            run_facets = dict(facets)
            if error is not None:
                run_facets["errorMessage"] = error_message_run.ErrorMessageRunFacet(
                    message=type(error).__name__, programmingLanguage="python")
            client.emit(RunEvent(
                eventType=getattr(RunState, state),
                eventTime=datetime.now(timezone.utc).isoformat(),
                run=Run(runId=run_id, facets=run_facets),
                job=job,
                inputs=[InputDataset(namespace=ns, name=name) for ns, name in inputs],
                outputs=[OutputDataset(namespace=ns, name=name) for ns, name in outputs],
                producer=PRODUCER,
            ))
        except Exception:
            log.warning("lineage: could not send the %s event of %s", state, job_name, exc_info=True)

    return send


@contextmanager
def lineage_run(job_name, tool, describe):
    """Report START, then COMPLETE or FAIL, around the work in the block.

    describe() returns (inputs, outputs), each a list of datasets.
    """
    send = _start(job_name, tool, describe)
    if send:
        send("START")
    try:
        yield
    except BaseException as error:  # the jobs also stop with SystemExit
        if send:
            send("FAIL", error)
        raise
    if send:
        send("COMPLETE")
