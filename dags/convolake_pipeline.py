from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task

from src.ingest import read_csv_file
from src.validate import (
    validate_manifest,
    validate_columns,
    validate_types,
)
from src.transform import transform_data
from src.load import load_to_minio


BASE_PATH = Path("/opt/airflow")

CSV_PATH = BASE_PATH / "data/dataset.csv"
SCHEMA_PATH = BASE_PATH / "schema_contract.yaml"
MANIFEST_PATH = BASE_PATH / "manifest.yaml"


@dag(
    dag_id="convolake_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["convolake", "minio", "parquet"],
)
def convolake_pipeline():

    @task(task_id="validate_data")
    def validate_data():
        validate_manifest(MANIFEST_PATH)

        df = read_csv_file(CSV_PATH)

        validate_columns(df, SCHEMA_PATH)
        validate_types(df, SCHEMA_PATH)

    @task(task_id="transform_and_load")
    def transform_and_load():
        df = read_csv_file(CSV_PATH)

        clean_df = transform_data(df)

        load_to_minio(clean_df)

    validate_data() >> transform_and_load()


convolake_pipeline()