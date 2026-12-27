from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

JOBS = "/opt/airflow/jobs"
MONTH = "{{ ds[:7] }}"  # ex: 2023-01

with DAG(
    dag_id="taxi_pipeline",
    description="Chicago taxi trips : bronze -> silver -> gold -> postgres",
    schedule="@monthly",
    start_date=datetime(2023, 1, 1),
    end_date=datetime(2023, 3, 1),
    catchup=True,  # lance un run par mois du trimestre
    max_active_runs=1,  # spark est en local, on évite d'en lancer plusieurs
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["taxi"],
) as dag:
    ingest_bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"python {JOBS}/ingest_bronze.py {MONTH}",
    )
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"spark-submit --driver-memory 2g {JOBS}/bronze_to_silver.py {MONTH}",
    )
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"spark-submit --driver-memory 2g {JOBS}/silver_to_gold.py {MONTH}",
    )
    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=f"spark-submit {JOBS}/load_postgres.py {MONTH}",
    )

    ingest_bronze >> bronze_to_silver >> silver_to_gold >> load_postgres
