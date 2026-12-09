from datetime import datetime, timezone

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import DAG


with DAG(
    dag_id="sms_metrics",
    description="Поминутная статистика предсказаний SMS",
    start_date=datetime(2026, 12, 9, tzinfo=timezone.utc),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
):
    SQLExecuteQueryOperator(
        task_id="refresh_sms_metrics_minute",
        conn_id="sms_postgres",
        sql="sql/sms_metrics_minute.sql",
        autocommit=False,
        split_statements=True,
        do_xcom_push=False,
    )
