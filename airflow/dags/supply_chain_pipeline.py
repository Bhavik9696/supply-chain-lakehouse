"""Orchestrate the existing Databricks supply-chain lakehouse job (Airflow 3)."""
from datetime import timedelta
import hashlib
import logging

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator

LOGGER = logging.getLogger(__name__)


def sha256(value):
    """The same Airflow run gets the same Databricks idempotency token."""
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()


with DAG(
    dag_id="supply_chain_lakehouse",
    description="Validate a batch, trigger the Databricks lakehouse job and report completion",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,  # Manual for the two synthetic batches; schedule real ingestion later.
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "batch": Param("batch_001", type="string", enum=["batch_001", "batch_002"]),
        "max_reject_rate": Param("0.50", type="string", pattern=r"^(0(\.[0-9]+)?|1(\.0+)?)$"),
    },
    user_defined_filters={"sha256": sha256},
    tags=["databricks", "delta-lake", "supply-chain", "medallion"],
) as dag:

    @task(task_id="validate_batch_parameters")
    def validate_batch():
        """Validate user input before launching any remote compute."""
        params = get_current_context()["params"]
        batch = params["batch"]
        threshold = float(params["max_reject_rate"])
        if batch not in {"batch_001", "batch_002"} or not 0 <= threshold <= 1:
            raise ValueError("Invalid batch or reject-rate threshold")
        LOGGER.info("Running batch=%s, max_reject_rate=%s", batch, threshold)

    run_pipeline = DatabricksRunNowOperator(
        task_id="run_databricks_lakehouse",
        job_name="Supply Chain Lakehouse",
        databricks_conn_id="databricks_default",
        json={
            "job_parameters": {
                "batch": "{{ params.batch }}",
                "max_reject_rate": "{{ params.max_reject_rate }}",
            },
            "idempotency_token": "{{ (dag.dag_id ~ ':' ~ run_id) | sha256 }}",
        },
        wait_for_termination=True,  # Remote quality-gate failure fails this task.
        polling_period_seconds=30,
        databricks_retry_limit=3,
        do_xcom_push=True,
        execution_timeout=timedelta(hours=2),
    )

    @task(task_id="report_success")
    def report_success():
        """Runs only when the Databricks notebook has completed successfully."""
        ti = get_current_context()["ti"]
        run_id = ti.xcom_pull(task_ids="run_databricks_lakehouse", key="run_id")
        run_url = ti.xcom_pull(task_ids="run_databricks_lakehouse", key="run_page_url")
        LOGGER.info("Lakehouse job completed: run=%s url=%s", run_id, run_url)
        LOGGER.info("Gold release is visible through the control_releases publication marker.")

    validate_batch() >> run_pipeline >> report_success()
