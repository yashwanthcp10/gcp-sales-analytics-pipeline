from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime
import sys
import os

# Add project root path
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from script.ingest.ingest_to_gcs import ingest_to_gcs
from script.ingest.load_to_bigquery import upload_to_bigquery


default_args = {
    "owner": "yashwanth",
    "start_date": datetime(2025, 5, 1),
    "retries": 1
}

with DAG(
    dag_id="sales_analytics_pipeline",
    default_args=default_args,
    schedule="@daily",
    catchup=False,
    tags=["gcp", "bigquery", "sales"]
) as dag:

    # 1 Upload CSVs to GCS
    ingest_task = PythonOperator(
        task_id="upload_to_gcs",
        python_callable=ingest_to_gcs
    )

    # 2 Load Bronze Tables
    bronze_load_task = PythonOperator(
        task_id="load_to_bigquery",
        python_callable=upload_to_bigquery
    )

    # 3 Bronze Transformation
    bronze_transform = BigQueryInsertJobOperator(
        task_id="bronze_transform",
        configuration={
            "query": {
                "query": open(
                    os.path.join(
                        os.path.dirname(__file__),
                        "../sql/transform_bronze.sql"
                    )
                ).read(),
                "useLegacySql": False
            }
        },
        location="US"
    )

    # 4 Silver Transformation
    silver_transform = BigQueryInsertJobOperator(
        task_id="silver_transform",
        configuration={
            "query": {
                "query": open(
                    os.path.join(
                        os.path.dirname(__file__),
                        "../sql/transform_silver.sql"
                    )
                ).read(),
                "useLegacySql": False
            }
        },
        location="US"
    )

    # 5 Gold Transformation
    gold_transform = BigQueryInsertJobOperator(
        task_id="gold_transform",
        configuration={
            "query": {
                "query": open(
                    os.path.join(
                        os.path.dirname(__file__),
                        "../sql/transform_gold.sql"
                    )
                ).read(),
                "useLegacySql": False
            }
        },
        location="US"
    )

    ingest_task >> bronze_load_task >> bronze_transform >> silver_transform >> gold_transform