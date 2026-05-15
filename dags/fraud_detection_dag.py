from airflow import DAG
from airflow.operators.bash import BashOperator

from datetime import datetime


with DAG(
    dag_id="fraud_detection_pipeline",

    start_date=datetime(2025, 1, 1),

    schedule_interval="@daily",

    catchup=False,

    tags=[
        "fraud-detection",
        "spark",
        "medallion"
    ]

) as dag:


    ingest_bronze = BashOperator(
        task_id="ingest_bronze",

        bash_command="""
        docker exec localiza \
        python /app/jobs/ingest_csv.py
        """
    )


    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",

        bash_command="""
        docker exec localiza \
        python /app/jobs/bronze_to_silver.py
        """
    )


    silver_to_gold = BashOperator(
        task_id="silver_to_gold",

        bash_command="""
        docker exec localiza \
        python /app/jobs/silver_to_gold.py
        """
    )


    ingest_bronze >> bronze_to_silver >> silver_to_gold