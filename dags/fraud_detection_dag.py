from airflow import DAG
from airflow.operators.bash import BashOperator

from datetime import datetime


with DAG(
    dag_id="fraud_detection_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["fraud", "spark", "medallion"]
) as dag:


    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command="cd /app && python jobs/ingest_csv.py"
    )


    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command="cd /app && python jobs/bronze_to_silver.py"
    )


    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command="cd /app && python jobs/silver_to_gold.py"
    )


    ingest_bronze >> bronze_to_silver >> silver_to_gold