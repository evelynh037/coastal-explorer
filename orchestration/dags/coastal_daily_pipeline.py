from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import shlex
from typing import Any

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from dags.fivetran_api import inspect_sync, trigger_sync


DBT_PROJECT_DIR = Path("/usr/local/airflow/transformation/coastal_dbt")
DBT_EXECUTABLE = shlex.quote(os.environ.get("DBT_EXECUTABLE", "dbt"))
DBT_PROFILES_DIR = "/usr/local/airflow/include/dbt_profiles"
FIVETRAN_CONNECTION_ID = "fivetran_api"
logger = logging.getLogger(__name__)
FIVETRAN_API_BASE_URL = os.environ.get(
    "FIVETRAN_API_BASE_URL", "https://api.fivetran.com/v1"
)


def _fivetran_auth() -> tuple[str, str]:
    connection = BaseHook.get_connection(FIVETRAN_CONNECTION_ID)
    if not connection.login or not connection.password:
        raise AirflowException(
            "Airflow connection 'fivetran_api' must contain the Fivetran "
            "API key in Login and API secret in Password."
        )
    return connection.login, connection.password


def _trigger_sync(connection_variable: str) -> dict[str, Any]:
    connection_id = Variable.get(connection_variable)
    baseline = trigger_sync(
        connection_id=connection_id,
        auth=_fivetran_auth(),
        api_base_url=FIVETRAN_API_BASE_URL,
    )
    logger.info(
        "Requested Fivetran sync: variable=%s connection_id=%s baseline=%s",
        connection_variable,
        connection_id,
        json.dumps(baseline, sort_keys=True),
    )
    return baseline


def _wait_for_sync(
    connection_variable: str, trigger_task_id: str, **context: Any
) -> bool:
    connection_id = Variable.get(connection_variable)
    task_instance = context["ti"]
    baseline = task_instance.xcom_pull(task_ids=trigger_task_id)
    if not isinstance(baseline, dict):
        raise AirflowException(
            f"Missing pre-sync baseline from task {trigger_task_id}."
        )
    if baseline.get("connection_id") != connection_id:
        raise AirflowException(
            f"Sync baseline from {trigger_task_id} does not match "
            f"Fivetran connection {connection_id}."
        )
    result = inspect_sync(
        connection_id=connection_id,
        baseline=baseline,
        auth=_fivetran_auth(),
        api_base_url=FIVETRAN_API_BASE_URL,
    )
    logger.info(
        "Fivetran sync poll: run_id=%s task_id=%s try_number=%s "
        "poll_at_utc=%s result=%s",
        task_instance.run_id,
        task_instance.task_id,
        task_instance.try_number,
        datetime.now(timezone.utc).isoformat(),
        json.dumps(result, sort_keys=True),
    )
    if result["failed"]:
        raise AirflowException(
            f"Fivetran sync for connection {connection_id} cannot complete: "
            f"{result['reason']} Check the sensor log for status and timestamps."
        )
    return result["completed"]


with DAG(
    dag_id="coastal_explorer_daily",
    description=(
        "Sync Fivetran iNaturalist and NOAA data, then refresh and test dbt models."
    ),
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule="0 9 * * *",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    tags=["coastal-explorer", "fivetran", "dbt"],
) as dag:
    inaturalist_trigger = PythonOperator(
        task_id="trigger_inaturalist_sync",
        python_callable=_trigger_sync,
        op_kwargs={"connection_variable": "FIVETRAN_INATURALIST_CONNECTION_ID"},
        retries=0,
    )
    noaa_trigger = PythonOperator(
        task_id="trigger_noaa_sync",
        python_callable=_trigger_sync,
        op_kwargs={"connection_variable": "FIVETRAN_NOAA_CONNECTION_ID"},
        retries=0,
    )

    inaturalist_wait = PythonSensor(
        task_id="wait_for_inaturalist_sync",
        python_callable=_wait_for_sync,
        op_kwargs={
            "connection_variable": "FIVETRAN_INATURALIST_CONNECTION_ID",
            "trigger_task_id": inaturalist_trigger.task_id,
        },
        mode="reschedule",
        poke_interval=60,
        timeout=timedelta(hours=4).total_seconds(),
        retries=0,
    )
    noaa_wait = PythonSensor(
        task_id="wait_for_noaa_sync",
        python_callable=_wait_for_sync,
        op_kwargs={
            "connection_variable": "FIVETRAN_NOAA_CONNECTION_ID",
            "trigger_task_id": noaa_trigger.task_id,
        },
        mode="reschedule",
        poke_interval=60,
        timeout=timedelta(hours=4).total_seconds(),
        retries=0,
    )

    source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f"{DBT_EXECUTABLE} source freshness",
        cwd=str(DBT_PROJECT_DIR),
        env={"DBT_PROFILES_DIR": DBT_PROFILES_DIR},
        append_env=True,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_EXECUTABLE} build",
        cwd=str(DBT_PROJECT_DIR),
        env={"DBT_PROFILES_DIR": DBT_PROFILES_DIR},
        append_env=True,
        retries=1,
        retry_delay=timedelta(minutes=5),
    )

    inaturalist_trigger >> inaturalist_wait
    inaturalist_wait >> noaa_trigger
    noaa_trigger >> noaa_wait
    noaa_wait >> source_freshness
    source_freshness >> dbt_build
