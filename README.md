# ConvoLake: CSV-to-MinIO Data Engineering Pipeline

![Python](https://img.shields.io/badge/Python-3.x-blue)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-Orchestration-017CEE)
![Docker](https://img.shields.io/badge/Docker-Containerization-2496ED)
![MinIO](https://img.shields.io/badge/MinIO-Object_Storage-C72E49)
![Parquet](https://img.shields.io/badge/Apache_Parquet-Columnar_Storage-50ABF1)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Airflow_Metadata-4169E1)
![Pytest](https://img.shields.io/badge/Pytest-Testing-0A9EDC)

## Overview

**ConvoLake** is a containerized data engineering pipeline that automates the ingestion, validation, transformation, and storage of customer care email data.

The project processes the **Customer-Care-Emails** dataset using Python and Pandas, validates its structure against YAML configuration files, and converts the transformed records into date-partitioned Apache Parquet files compressed with Snappy.

Apache Airflow orchestrates the pipeline, Docker Compose manages the infrastructure, and MinIO provides S3-compatible object storage.

PostgreSQL is used exclusively as the Airflow metadata database.

### Project Objective

Build a reproducible CSV-to-MinIO data pipeline that demonstrates:

- Automated data ingestion.
- Schema-driven data validation.
- Data cleaning and standardization.
- Workflow orchestration.
- Parquet serialization.
- Snappy compression.
- Date-based partitioning.
- Object storage integration.
- Containerization.
- Automated testing.
- Logging and error handling.

---

## Key Features

- **Apache Airflow Orchestration:** Manages task dependencies, execution, retries, and monitoring.
- **CSV Ingestion:** Reads customer care email records using Pandas.
- **Manifest Validation:** Validates dataset metadata before processing.
- **Schema Validation:** Checks column names and data types against a YAML schema contract.
- **Timestamp Standardization:** Converts timestamps into UTC datetime values.
- **Numeric Standardization:** Converts customer satisfaction values to `float64`.
- **Text Cleaning:** Removes leading and trailing whitespace from selected columns.
- **Parquet Conversion:** Uses PyArrow to generate columnar Parquet files.
- **Snappy Compression:** Compresses Parquet output.
- **Date Partitioning:** Organizes records by email date.
- **MinIO Storage:** Uploads processed Parquet files into S3-compatible object storage.
- **Docker Compose:** Provides a reproducible execution environment.
- **Pytest:** Supports automated testing of pipeline components.

---

## System Architecture

```mermaid
flowchart TD
    A["Customer-Care-Emails<br/>CSV Dataset"]

    subgraph AIRFLOW["Apache Airflow - ConvoLake Pipeline"]
        direction TB

        B["Task 1: Validate Data"]
        C["Validate Manifest"]
        D["Read CSV"]
        E["Validate Columns"]
        F["Validate Data Types"]

        G["Task 2: Transform and Load"]
        H["Read CSV"]
        I["Transform Data"]
        J["Convert to Parquet"]
        K["Snappy Compression"]
        L["Partition by Email Date"]
        M["Upload to MinIO"]

        B --> C
        C --> D
        D --> E
        E --> F

        F --> G
        G --> H
        H --> I
        I --> J
        J --> K
        K --> L
        L --> M
    end

    A --> D
    A --> H

    M --> N[("MinIO Object Storage")]

    O[("PostgreSQL<br/>Airflow Metadata")]

    P["Docker Compose"]

    AIRFLOW -. "Execution Metadata" .-> O

    P -. "Manages" .-> AIRFLOW
    P -. "Manages" .-> N
    P -. "Manages" .-> O

    style A fill:#E3F2FD,stroke:#1565C0,color:#000
    style N fill:#E8F5E9,stroke:#2E7D32,color:#000
    style O fill:#FFF3E0,stroke:#EF6C00,color:#000
```

### Architecture Components

| Component | Responsibility |
|-----------|----------------|
| Customer-Care-Emails CSV | Source dataset |
| Python | Pipeline processing logic |
| Pandas | Ingestion and transformation |
| Apache Airflow | Workflow orchestration |
| PyArrow | Parquet serialization |
| Snappy | Parquet compression |
| MinIO | Processed data storage |
| PostgreSQL | Airflow metadata storage |
| Docker Compose | Container management |
| Pytest | Automated testing |

**Important:** PostgreSQL stores Airflow metadata. The processed customer care email dataset is stored in MinIO, not PostgreSQL.

---

## Project Structure

```text
ConvoLake-Data-Pipeline/
│
├── config/
│   ├── __init__.py
│   └── logger.py
│
├── dags/
│   └── convolake_pipeline.py
│
├── data/
│   └── dataset.csv
│
├── images/
│
├── src/
│   ├── ingest.py
│   ├── validate.py
│   ├── transform.py
│   └── load.py
│
├── tests/
│   ├── test_ingest.py
│   ├── test_validate.py
│   ├── test_transform.py
│   └── test_load.py
│
├── .env
├── .env.example
├── .gitignore
├── docker-compose.yaml
├── Dockerfile.airflow
├── manifest.yaml
├── schema_contract.yaml
├── requirements.txt
└── README.md
```

The `.env` file contains local configuration and should not be committed to GitHub.

Python cache directories and Pytest cache files are omitted for clarity.

---

## Dataset Information

The pipeline processes the **Customer-Care-Emails** dataset.

### Dataset Columns

| Column | Description |
|--------|-------------|
| `thread_id` | Email conversation thread identifier |
| `subject` | Email subject |
| `timestamp` | Email timestamp |
| `sender` | Email sender |
| `receiver` | Email recipient |
| `message_body` | Email message content |
| `email_types` | Email classification |
| `email_status` | Email status |
| `email_criticality` | Email criticality classification |
| `product_types` | Product classification |
| `agent_effectivity` | Agent effectiveness-related field |
| `agent_efficiency` | Agent efficiency-related field |
| `customer_satisfaction` | Customer satisfaction value |

The pipeline uses the `timestamp` column to create date-based partitions.

---

## Pipeline Workflow

The Airflow DAG is located at:

`dags/convolake_pipeline.py`

The pipeline consists of two Airflow tasks.

### Task 1: Validate Data

**Task ID:** `validate_data`

This task:

1. Validates the dataset manifest.
2. Reads the source CSV.
3. Validates the dataset columns.
4. Validates the dataset data types.

```python
@task(task_id="validate_data")
def validate_data():
    validate_manifest(MANIFEST_PATH)

    df = read_csv_file(CSV_PATH)

    validate_columns(df, SCHEMA_PATH)
    validate_types(df, SCHEMA_PATH)
```

The task uses:

- `manifest.yaml`
- `schema_contract.yaml`
- `data/dataset.csv`

If validation raises an exception, the task fails.

Airflow applies the configured retry policy before marking the task as permanently failed.

### Task 2: Transform and Load

**Task ID:** `transform_and_load`

This task:

1. Reads the source CSV.
2. Transforms the dataset.
3. Converts the transformed records into Parquet.
4. Compresses the Parquet files using Snappy.
5. Partitions the records by email date.
6. Uploads the resulting files to MinIO.

```python
@task(task_id="transform_and_load")
def transform_and_load():
    df = read_csv_file(CSV_PATH)

    clean_df = transform_data(df)

    load_to_minio(clean_df)
```

### Task Dependencies

```python
validate_data() >> transform_and_load()
```

This ensures that validation completes successfully before transformation and loading begin.

**Implementation note:** Both tasks independently read the CSV dataset. The validated DataFrame is not passed directly between tasks.

---

## Data Validation

ConvoLake uses YAML configuration files to define dataset expectations.

### Manifest Validation

File:

`manifest.yaml`

The pipeline calls:

```python
validate_manifest(MANIFEST_PATH)
```

This function validates the dataset manifest.

### Schema Validation

File:

`schema_contract.yaml`

The pipeline calls:

```python
validate_columns(df, SCHEMA_PATH)

validate_types(df, SCHEMA_PATH)
```

These functions check the dataset structure and data types against the schema contract.

### Benefits

- Detects unexpected columns.
- Identifies incompatible data types.
- Enforces dataset expectations.
- Prevents failed validation from being ignored.
- Improves pipeline reliability.

---

## Data Transformation

Transformation logic is implemented in:

`src/transform.py`

The function:

```python
def transform_data(df: pd.DataFrame) -> pd.DataFrame:
```

cleans and standardizes the validated customer care email dataset.

### Transformation Operations

| Operation | Description |
|-----------|-------------|
| DataFrame Copy | Prevents modification of the original DataFrame |
| Timestamp Conversion | Converts timestamps into UTC datetime values |
| Mixed Format Support | Handles multiple timestamp formats |
| Numeric Conversion | Converts customer satisfaction values to `float64` |
| String Standardization | Converts selected columns to Pandas string type |
| Whitespace Cleaning | Removes leading and trailing whitespace |
| Error Handling | Raises exceptions for invalid timestamp or numeric conversions |
| Logging | Records the number of transformed rows |

### 1. Timestamp Standardization

```python
df["timestamp"] = pd.to_datetime(
    df["timestamp"],
    format="mixed",
    errors="raise",
    utc=True,
)
```

This operation:

- Converts timestamp values into datetime objects.
- Supports mixed timestamp formats.
- Standardizes timestamps to UTC.
- Raises an exception when a timestamp cannot be parsed.

### 2. Customer Satisfaction Conversion

```python
df["customer_satisfaction"] = pd.to_numeric(
    df["customer_satisfaction"],
    errors="raise",
).astype("float64")
```

This ensures that customer satisfaction values are represented using the `float64` data type.

### 3. String Standardization

The pipeline standardizes the following columns:

```python
string_columns = [
    "subject",
    "sender",
    "receiver",
    "message_body",
    "thread_id",
    "email_types",
    "email_status",
    "email_criticality",
    "product_types",
    "agent_effectivity",
    "agent_efficiency",
]
```

Each column is processed using:

```python
df[column] = df[column].astype("string").str.strip()
```

This:

- Converts values to Pandas string type.
- Removes leading whitespace.
- Removes trailing whitespace.

### 4. Transformation Logging

```python
logger.info(
    "Transformation completed | Rows: %d",
    len(df),
)
```

The logger records the number of rows processed.

### Transformation Output

The transformed DataFrame is passed to:

```python
load_to_minio(clean_df)
```

The loading function handles Parquet serialization, compression, partitioning, and uploading.

---

## Apache Parquet and Snappy Compression

ConvoLake converts processed data into Apache Parquet format using PyArrow.

```python
table = pa.Table.from_pandas(
    partition.drop(columns=["email_date"]),
    preserve_index=False,
)

pq.write_table(
    table,
    buffer,
    compression="snappy",
)
```

### Why Apache Parquet?

Apache Parquet is a columnar storage format commonly used in data engineering.

Its benefits include:

- Efficient column-oriented storage.
- Support for compression.
- Compatibility with analytical processing tools.
- Reduced data scanning for selected columns.
- Support for structured datasets.

### Why Snappy Compression?

Snappy provides fast compression and decompression.

It is commonly used with Parquet because it offers a practical balance between storage efficiency and processing speed.

---

## Date-Based Partitioning

The pipeline organizes processed records according to their email date.

The loading function extracts the date from the standardized timestamp:

```python
df["email_date"] = df["timestamp"].dt.strftime("%Y-%m-%d")
```

Records are grouped by email date:

```python
for email_date, partition in df.groupby("email_date"):
```

Each date group is converted into a separate Parquet object.

### MinIO Storage Structure

```text
MinIO Bucket/
│
└── customer_care_emails/
    │
    ├── email_date=2023-10-24/
    │   └── part-0001.parquet
    │
    ├── email_date=2023-10-25/
    │   └── part-0001.parquet
    │
    └── email_date=2023-10-26/
        └── part-0001.parquet
```

The dates above are illustrative.

Actual partitions depend on the source dataset.

### Partitioning Benefits

- Organizes data by email date.
- Makes date-specific records easier to locate.
- Supports partition-aware analytical processing.
- Provides a foundation for scalable data lakese the partition date is represented in the object path.

---

## MinIO Object Storage

The loading implementation is located in:

`src/load.py`

### MinIO Client Configuration

The pipeline creates a MinIO client using environment variables.

```python
def get_minio_client() -> Minio:
    endpoint = urlparse(os.getenv("MINIO_ENDPOINT"))

    return Minio(
        endpoint.netloc,
        access_key=os.getenv("MINIO_ROOT_USER"),
        secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
        secure=endpoint.scheme == "https",
    )
```

### Bucket Validation

Before uploading data, the pipeline verifies that the configured MinIO bucket exists.

```python
def check_minio_connection(client: Minio, bucket: str) -> None:
    if not client.bucket_exists(bucket):
        raise RuntimeError(
            f"MinIO bucket '{bucket}' does not exist"
        )

    logger.info("MinIO bucket verified: %s", bucket)
    return True
```

### Empty Dataset Protection

```python
if df.empty:
    raise ValueError("Cannot load an empty DataFrame")
```

The loader rejects empty DataFrames.

### Parquet Upload

The pipeline uploads each partition using:

```python
client.put_object(
    bucket,
    object_name,
    buffer,
    length=buffer.getbuffer().nbytes,
    content_type="application/octet-stream",
)
```

### Object Naming Convention

```text
customer_care_emails/email_date=YYYY-MM-DD/part-0001.parquet
```

### Reprocessing Behavior

The loader uses a fixed object name for each date partition.

Uploading the same date partition again replaces the corresponding object.

This supports repeatable partition loading, although the current implementation does not perform full historical partition reconciliation.

### Error Handling

```python
except Exception:
    logger.exception("MinIO loading failed")
    raise
```

Exceptions are logged and propagated to Airflow so that failures can be detected and retried.

---

## Apache Airflow Configuration

| Configuration | Value |
|---------------|-------|
| DAG ID | `convolake_pipeline` |
| Start Date | December 1, 2026 |
| Schedule | Manual |
| Catchup | Disabled |
| Maximum Active Runs | 1 |
| Retries | 3 |
| Retry Delay | 30 seconds |
| Executor | LocalExecutor |

### Manual Execution

The DAG uses:

```python
schedule=None
```

The pipeline runs when manually or externally triggered.

### Retry Handling

The DAG allows up to three retries after an initial failed attempt.

The configured retry delay is 30 seconds.

---

## Docker Infrastructure

ConvoLake uses Docker Compose to manage its containerized services.

### Services

| Service | Purpose |
|---------|---------|
| `airflow-webserver` | Airflow web interface |
| `airflow-scheduler` | Workflow scheduling and task execution |
| `airflow-init` | Database initialization and administrator creation |
| `airflow-postgres` | Airflow metadata database |
| `minio` | Object storage |
| `minio-init` | Bucket initialization |

### PostgreSQL

The project uses:

`postgres:16`

PostgreSQL stores Airflow metadata, not the processed customer care email dataset.

### Docker Bind Mounts

| Local Path | Container Path |
|------------|----------------|
| `./dags` | `/opt/airflow/dags` |
| `./src` | `/opt/airflow/src` |
| `./config` | `/opt/airflow/config` |
| `./data` | `/opt/airflow/data` |
| `./schema_contract.yaml` | `/opt/airflow/schema_contract.yaml` |
| `./manifest.yaml` | `/opt/airflow/manifest.yaml` |

The data directory and YAML files are mounted as read-only.

### Python Module Discovery

Docker Compose includes:

```yaml
PYTHONPATH: /opt/airflow
```

This allows Airflow to import processing functions from the mounted source directory.

### Custom Airflow Image

The Airflow image is built using:

`Dockerfile.airflow`

The configured image name is:

`convolake-airflow:latest`

Changes to bind-mounted Python files generally do not require rebuilding the Docker image.

Changes to image dependencies or Dockerfile instructions require rebuilding.

---

## Installation and Setup

### Prerequisites

Install:

- Docker Desktop
- Docker Compose
- Git
- Python
- VS Code (optional)

Ensure Docker Desktop is running.

### Step 1: Clone the Repository

```bash
git clone https://github.com/David-Ose-Mike/ConvoLake-Data-Pipeline.git
cd ConvoLake-Data-Pipeline
```

### Step 2: Configure Environment Variables

Create a local `.env` file.

On Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

Configure the required environment variables:

```text
AIRFLOW_DB_USER
AIRFLOW_DB_PASSWORD
AIRFLOW_DB_NAME

AIRFLOW_ADMIN_USER
AIRFLOW_ADMIN_PASSWORD
AIRFLOW_UID

MINIO_ENDPOINT
MINIO_ROOT_USER
MINIO_ROOT_PASSWORD
MINIO_BUCKET

MINIO_API_PORT
MINIO_CONSOLE_PORT
```

Never commit real credentials to GitHub.

### Step 3: Build Docker Images

```bash
docker compose build
```

### Step 4: Start the Environment

```bash
docker compose up -d
```

### Step 5: Verify Container Status

```bash
docker compose ps
```

Verify that Airflow, PostgreSQL, and MinIO are running.

Initialization services should complete successfully.

### Step 6: Open Apache Airflow

Open:

http://localhost:8085

This assumes the default `AIRFLOW_PORT` has not been changed.

Log in using the configured administrator credentials.

### Step 7: Trigger the Pipeline

1. Locate `convolake_pipeline`.
2. Enable the DAG if it is paused.
3. Select **Trigger DAG**.
4. Monitor both tasks.

Alternatively:

```bash
docker compose exec airflow-scheduler airflow dags trigger convolake_pipeline
```

### Step 8: Verify Pipeline Execution

Check that both tasks complete successfully:

- `validate_data`
- `transform_and_load`

Review the task logs for validation, transformation, and upload details.

### Step 9: Verify MinIO Output

Open the MinIO Console using the configured port.

For example:

http://localhost:9001

This applies when `MINIO_CONSOLE_PORT=9001`.

Log in using the configured MinIO credentials.

Navigate to the bucket defined by:

`MINIO_BUCKET`

Look for:

```text
customer_care_emails/
    email_date=YYYY-MM-DD/
        part-0001.parquet
```

Verify that the expected Parquet objects were uploaded.

---

## Automated Testing

ConvoLake includes automated tests using Pytest.

### Test Files

| Test File | Component |
|-----------|-----------|
| `test_ingest.py` | CSV ingestion |
| `test_validate.py` | Dataset validation |
| `test_transform.py` | Data transformation |
| `test_load.py` | MinIO loading |

### Create a Virtual Environment

```powershell
python -m venv .venv
```

Activate:

```powershell
.\.venv\Scripts\Activate.ps1
```

### Install Dependencies

```powershell
python -m pip install -r requirements.txt
```

Install Pytest if required:

```powershell
python -m pip install pytest
```

### Run All Tests

```powershell
python -m pytest tests/ -v
```

### Run Individual Tests

```powershell
python -m pytest tests/test_ingest.py -v
python -m pytest tests/test_validate.py -v
python -m pytest tests/test_transform.py -v
python -m pytest tests/test_load.py -v
```

Some tests may require external services or mocks depending on their implementation.

---

## Logging and Monitoring

The project uses:

`config/logger.py`

The MinIO loader records:

- Successful bucket verification.
- Successful Parquet uploads.
- Total processed records.
- Loading failures.

### View Scheduler Logs

```bash
docker compose logs airflow-scheduler
```

### Follow Scheduler Logs

```bash
docker compose logs -f airflow-scheduler
```

### Check DAG Import Errors

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```

### List Available DAGs

```bash
docker compose exec airflow-scheduler airflow dags list
```

### Verify Source Code Availability

```bash
docker compose exec airflow-scheduler ls /opt/airflow/src
```

---

## Stopping the Environment

Stop the containers:

```bash
docker compose down
```

Rebuild after changing Docker image dependencies:

```bash
docker compose up -d --build
```

**Warning:** Running `docker compose down -v` removes named volumes and can delete persistent Airflow metadata and MinIO data.

---

## Project Screenshots

The `images/` directory is reserved for project screenshots.

Recommended screenshots include:

1. Airflow DAG overview.
2. Successful pipeline execution.
3. MinIO date-partitioned Parquet storage.
4. Docker container status.

Screenshots can be embedded here after their filenames are confirmed.

---

## Engineering Design Decisions

### Modular Architecture

The project separates Airflow orchestration from Python processing functions.

This improves maintainability, readability, and testability.

### Schema-Driven Validation

YAML configuration files define dataset expectations.

Validation occurs before transformation and loading.

### UTC Timestamp Standardization

Converting timestamps to UTC provides a consistent time reference for downstream processing and partitioning.

### Columnar Storage

Apache Parquet provides an efficient storage format for analytical workloads.

### Snappy Compression

Snappy provides fast compression and decompression for Parquet files.

### Date-Based Partitioning

Records are organized by email date, supporting efficient partition-aware processing.

### S3-Compatible Storage

MinIO provides object storage compatible with S3-style data engineering workflows.

### Separation of Storage Responsibilities

PostgreSQL stores Airflow metadata.

MinIO stores processed datasets.

### Containerization

Docker Compose provides a reproducible execution environment.

### Automated Error Handling

Exceptions are logged and propagated to Airflow for task failure detection and retries.

---

## Future Improvements

Potential enhancements include:

- Incremental data ingestion.
- Automated data quality reporting.
- Partition-level validation.
- Historical partition reconciliation.
- CI/CD using GitHub Actions.
- Automated integration testing.
- Data lineage tracking.
- Pipeline failure notifications.
- Scheduled ingestion.
- Object storage lifecycle policies.
- Analytical querying using DuckDB or Trino.
- Dataset versioning.

---

## Skills Demonstrated

This project demonstrates practical experience with:

- Python data engineering.
- Apache Airflow orchestration.
- CSV ingestion.
- Pandas transformations.
- Schema validation.
- YAML configuration.
- UTC timestamp standardization.
- Apache Parquet.
- PyArrow.
- Snappy compression.
- Date-based partitioning.
- MinIO object storage.
- Docker containerization.
- PostgreSQL configuration.
- Automated testing with Pytest.
- Logging and error handling.
- Git and GitHub.
- Modular pipeline architecture.

---

## Author

**David Mike**

Data Engineering

**GitHub:** [David-Ose-Mike](https://github.com/David-Ose-Mike)

**Repository:** https://github.com/David-Ose-Mike/ConvoLake-Data-Pipeline

---

## Project Status

**Status: Operational**

The ConvoLake Airflow pipeline has been successfully executed.

The project demonstrates an end-to-end CSV-to-MinIO workflow involving:

- Customer care email ingestion.
- Dataset validation.
- Data transformation.
- UTC timestamp standardization.
- Parquet conversion.
- Snappy compression.
- Date-based partitioning.
- MinIO object storage.

---

## Conclusion

ConvoLake demonstrates how Apache Airflow, Python, Docker Compose, PyArrow, and MinIO can be integrated to build a modular data engineering pipeline.

By combining schema-driven validation, standardized data transformation, Parquet storage, compression, and date-based partitioning, the project provides a foundation for object-storage-based data engineering and downstream analytical processing.