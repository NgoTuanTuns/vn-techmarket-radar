import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from quality.run_quality_gate import run_quality_gate
from source.ingestion.greenhouse_ingestion import run_greenhouse_ats
from source.ingestion.remotive_ingestion import run_remotive
from source.ingestion.smartrecruiters_ingestion import run_smartrecruiters_ats
from source.ingestion.vietnamwork_ingestion import run_vietnamworks

with DAG(
    dag_id="daily_vn_techmarket",
    start_date=datetime.datetime(2026, 12, 1),
    schedule="0 1 * * *",
    catchup=False,
    max_active_runs=1,
):
    vietnamworks_ingestion_task = PythonOperator(
        task_id="vietnamworks_ingestion",
        python_callable=run_vietnamworks,
        op_kwargs={"dt": "{{ds}}"},
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    remotive_ingestion_task = PythonOperator(
        task_id="remotive_ingestion",
        python_callable=run_remotive,
        op_kwargs={"dt": "{{ds}}"},
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    greenhouse_ats_ingestion_task = PythonOperator(
        task_id="greenhouse_ats_ingestion",
        python_callable=run_greenhouse_ats,
        op_kwargs={
            "config_path": "/opt/airflow/project/config/vn_companies.yml",
            "dt": "{{ds}}",
        },
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    smartrecruiters_ats_ingestion_task = PythonOperator(
        task_id="smartrecruiters_ats_ingestion",
        python_callable=run_smartrecruiters_ats,
        op_kwargs={
            "config_path": "/opt/airflow/project/config/vn_companies.yml",
            "dt": "{{ds}}",
        },
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    dbt_build_silver = BashOperator(
        task_id="dbt_build_silver",
        bash_command="""cd /opt/airflow/project/dbt_project &&
        dbt seed --profiles-dir . &&
        dbt build --select staging --profiles-dir . &&
        dbt build --select intermediate --profiles-dir .""",
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
        trigger_rule="all_done",
    )

    quality_gate = PythonOperator(
        task_id="quality_gate",
        python_callable=run_quality_gate,
        op_kwargs={
            "db_path": "/opt/airflow/project/dbt_project/dev.duckdb",
            "checks_path": "/opt/airflow/project/quality/checks.yml",
        },
        retries=0,
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="cd /opt/airflow/project/dbt_project && dbt snapshot --profiles-dir .",
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )

    dbt_build_gold = BashOperator(
        task_id="dbt_build_gold",
        bash_command="""cd /opt/airflow/project/dbt_project && dbt build --select marts --profiles-dir .""",
        retries=1,
        retry_delay=datetime.timedelta(minutes=1),
    )
    (
        [
            vietnamworks_ingestion_task,
            remotive_ingestion_task,
            greenhouse_ats_ingestion_task,
            smartrecruiters_ats_ingestion_task,
        ]
        >> dbt_build_silver
        >> quality_gate
        >> dbt_snapshot
        >> dbt_build_gold
    )
