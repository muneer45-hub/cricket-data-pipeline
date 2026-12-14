"""
Stage 6 - Airflow DAGs that run the cricket pipeline automatically.

A DAG (Directed Acyclic Graph) is a set of tasks plus the order they run in.
The two sources change at very different speeds, so each has its own DAG
and its own schedule:

  1. cricket_recent_matches   three times a day (06:00, 14:00, 22:00)
        ingest_cricapi -> load_cricapi -> dbt_build_recent

  2. cricket_ipl_history      once a week (Monday 05:00)
        download_cricsheet -> cricsheet_to_silver -> silver_to_postgres -> dbt_build_all

Each task simply runs one of the project's scripts, exactly as we ran them
by hand in the earlier stages. Airflow adds the schedule, the ordering,
automatic retries, logs and alerts.
"""

import json
import logging
import os
import urllib.request
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------
# Where the project lives inside the Airflow container, and which Python
# runs the pipeline scripts. The scripts use their own virtual environment,
# separate from Airflow's packages, so the two never conflict.
PROJECT_DIR = os.getenv("PIPELINE_PROJECT_DIR", "/opt/airflow/project")
PYTHON = os.getenv("PIPELINE_PYTHON", "/opt/pipeline-venv/bin/python")
DBT = os.getenv("PIPELINE_DBT", "/opt/pipeline-venv/bin/dbt")

# All schedules below are in India time.
LOCAL_TIMEZONE = "Asia/Kolkata"
START_DATE = pendulum.datetime(2026, 12, 1, tz=LOCAL_TIMEZONE)

# Optional: a Slack-compatible webhook URL. If it is set in .env,
# failure alerts are also posted there.
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "")


# ---------------------------------------------------------------------------
# Alerting
# ---------------------------------------------------------------------------
def alert_on_failure(context) -> None:
    """Runs when a task has failed and has no retries left."""
    task_instance = context["ti"]
    message = (
        "PIPELINE ALERT: task failed\n"
        f"  DAG:      {task_instance.dag_id}\n"
        f"  Task:     {task_instance.task_id}\n"
        f"  Run:      {context.get('run_id')}\n"
        f"  Attempt:  {task_instance.try_number}\n"
        f"  Error:    {context.get('exception')}"
    )

    # 1. Always write the alert to the task log.
    logger.error(message)

    # 2. If a webhook is configured, send the alert there as well.
    if not ALERT_WEBHOOK_URL:
        return
    try:
        request = urllib.request.Request(
            ALERT_WEBHOOK_URL,
            data=json.dumps({"text": message}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
        )
        urllib.request.urlopen(request, timeout=10)
    except Exception as error:  # an alert problem must never hide the real failure
        logger.warning("Could not send the alert to the webhook: %s", error)


# ---------------------------------------------------------------------------
# Defaults applied to every task in both DAGs
# ---------------------------------------------------------------------------
default_args = {
    "owner": "data-engineering",
    "retries": 2,                          # try again twice before failing
    "retry_delay": timedelta(minutes=5),   # wait 5 minutes between tries
    "on_failure_callback": alert_on_failure,
}


def run_script(task_id: str, script: str) -> BashOperator:
    """Create a task that runs one Python script from the project root."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} {script}",
    )


def run_dbt(task_id: str, arguments: str) -> BashOperator:
    """Create a task that runs a dbt command inside the dbt project folder."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT_DIR}/dbt_cricket && {DBT} {arguments}",
    )


# ---------------------------------------------------------------------------
# DAG 1: recent matches from the REST API - three times a day
# ---------------------------------------------------------------------------
# Scores change during the day, so this source is refreshed often.
# Each run uses about 3 API requests, so 3 runs a day stay far below
# the free daily quota.
with DAG(
    dag_id="cricket_recent_matches",
    description="CricAPI -> Bronze -> PostgreSQL -> Gold (recent matches)",
    schedule="0 6,14,22 * * *",      # 06:00, 14:00 and 22:00 every day
    start_date=START_DATE,
    catchup=False,                    # do not run for past times that were missed
    max_active_runs=1,                # never run two copies at once
    default_args=default_args,
    tags=["cricket", "cricapi"],
):
    ingest_cricapi = run_script("ingest_cricapi", "ingestion/cricapi_ingest.py")
    load_cricapi = run_script("load_cricapi", "loading/load_to_postgres.py")

    # Rebuild only the models this source feeds: fact_recent_matches with
    # everything it depends on ("+" in front), plus the date dimension so it
    # includes any new match dates. The dbt tests for those models run too.
    dbt_build_recent = run_dbt(
        "dbt_build_recent",
        "build --select +fact_recent_matches +dim_date",
    )

    ingest_cricapi >> load_cricapi >> dbt_build_recent


# ---------------------------------------------------------------------------
# DAG 2: IPL history from Cricsheet - once a week
# ---------------------------------------------------------------------------
# Cricsheet only changes when new IPL matches are added, so a weekly full
# refresh is enough. It runs at 05:00, an hour before the first API run,
# so the two DAGs do not rebuild the same tables at the same moment.
with DAG(
    dag_id="cricket_ipl_history",
    description="Cricsheet -> Bronze -> PySpark Silver -> PostgreSQL -> Gold (full build)",
    schedule="0 5 * * 1",             # every Monday at 05:00
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["cricket", "cricsheet"],
):
    download_cricsheet = run_script("download_cricsheet", "ingestion/cricsheet_download.py")
    cricsheet_to_silver = run_script("cricsheet_to_silver", "processing/cricsheet_to_silver.py")
    silver_to_postgres = run_script("silver_to_postgres", "loading/silver_to_postgres.py")

    # Build every dbt model and run every dbt test.
    dbt_build_all = run_dbt("dbt_build_all", "build")

    download_cricsheet >> cricsheet_to_silver >> silver_to_postgres >> dbt_build_all
