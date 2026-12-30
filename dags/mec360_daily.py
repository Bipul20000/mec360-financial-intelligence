"""T-1 reconciliation. Keep paused until the manual end-to-end run passes."""

import os
import subprocess
from datetime import date, timedelta
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="mec360_daily_reconciliation",
    start_date=pendulum.datetime(2026, 12, 28, tz="Asia/Kolkata"),
    schedule="0 4 * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["mec360", "sandbox", "regression-v1"],
)
def mec360_daily():
    @task
    def run_stage(stage: str) -> None:
        context = get_current_context()
        config = context["dag_run"].conf or {}
        day = (
            date.fromisoformat(config["business_date"])
            if "business_date" in config
            else (
                context["data_interval_end"].in_timezone("Asia/Kolkata").date() - timedelta(days=1)
            )
        )
        fault = config.get("regression_fault")
        if fault is not None:
            # Only explicitly named manual synthetic regression runs can inject a fault.
            if (
                fault != "silver"
                or not context["run_id"].startswith("manual__mec360_regression_")
                or "business_date" not in config
                or config.get("revision") != 1
            ):
                raise AirflowFailException("Invalid MEC360 regression configuration")
            if stage == "silver":
                raise AirflowFailException("MEC360_REGRESSION_FAULT_SILVER")
        root = Path(os.environ["MEC360_ROOT"])
        command = [
            os.environ["MEC360_PYTHON"],
            "-m",
            "mec360.batch",
            stage,
            "--date",
            str(day),
            "--orders",
            str(int(config.get("orders", 1000))),
            "--revision",
            str(int(config.get("revision", 1))),
        ]
        execution_id = uuid5(NAMESPACE_URL, f"mec360:{context['dag'].dag_id}:{context['run_id']}")
        command.extend(
            [
                "--api",
                os.environ["MEC360_API_URL"],
                "--execution-id",
                str(execution_id),
                "--attempt",
                str(context["ti"].try_number),
            ]
        )
        subprocess.run(command, cwd=root, check=True, timeout=600)

    extraction = run_stage.override(task_id="extract_bronze")("extract")
    silver = run_stage.override(task_id="spark_silver")("silver")
    gold = run_stage.override(task_id="reconcile_quality_gold")("gold")
    publication = run_stage.override(task_id="publish_bigquery")("publish")
    extraction >> silver >> gold >> publication


mec360_daily()
