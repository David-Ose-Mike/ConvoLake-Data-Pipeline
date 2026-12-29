# ConvoFlow

ConvoFlow is a Docker-based ETL pipeline that validates, transforms, and loads customer care email data into PostgreSQL using Apache Airflow.

The project implements schema-driven validation, data transformation, automated testing, and transactional database loading.

## Architecture

The pipeline is orchestrated by Apache Airflow using two sequential tasks.

```mermaid
flowchart TD
    A["Hugging Face Dataset<br/>data/dataset.csv"]
    B["Apache Airflow<br/>convoflow_pipeline"]
    C["validate_data"]
    D["Manifest Validation<br/>manifest.yaml"]
    E["Schema Validation<br/>schema.yaml"]
    F["transform_and_load"]
    G["Data Transformation<br/>Pandas"]
    H[("PostgreSQL<br/>email_threads")]
    I["Stop Pipeline"]

    A --> B
    B --> C
    C --> D
    D --> E
    E -->|Passed| F
    E -->|Failed| I
    F --> G
    G --> H
```

The pipeline reads the CSV independently in each task rather than transferring the entire DataFrame through Airflow XCom.

## Airflow Pipeline

### DAG Overview

![Airflow DAG](images/airflow_dags.png)

### Task Execution

![Airflow Tasks](images/airflow_tasks.png)

## Technology Stack

| Technology | Purpose |
|------------|---------|
| Python | Data processing |
| Pandas | Data transformation |
| Apache Airflow | Workflow orchestration |
| PostgreSQL | Data storage |
| Docker | Containerization |
| Docker Compose | Service orchestration |
| PyYAML | Configuration management |
| Psycopg2 | PostgreSQL integration |
| Pytest | Automated testing |

## Dataset

The project uses the Customer Care Emails dataset available on Hugging Face.

**Source:** [Customer Care Emails Dataset](https://huggingface.co/datasets/rtweera/customer_care_emails)

The dataset contains:

- 2,259 records
- 13 columns
- Customer support email conversations
- Email classifications and customer satisfaction scores

### Dataset Schema

| Column | Data Type |
|--------|-----------|
| subject | String |
| sender | String |
| receiver | String |
| timestamp | Timestamp |
| message_body | String |
| thread_id | String |
| email_types | String |
| email_status | String |
| email_criticality | String |
| product_types | String |
| agent_effectivity | String |
| agent_efficiency | String |
| customer_satisfaction | Float |

The dataset contains synthetic customer care emails and is distributed under the GPL-3.0 license.

## Project Structure

```text
ConvoFlow/
├── config/
│   └── logger.py
│
├── dags/
│   └── convoflow_pipeline.py
│
├── data/
│   └── dataset.csv
│
├── images/
│   ├── airflow_dags.png
│   └── airflow_tasks.png
│
├── sql/
│   └── ddl.sql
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
├── .env.example
├── .gitignore
├── docker-compose.yaml
├── docker-compose.airflow.yaml
├── Dockerfile.airflow
├── requirements.txt
├── manifest.yaml
├── schema.yaml
└── README.md
```

## Configuration Management

The pipeline uses two YAML configuration files.

### manifest.yaml

The manifest controls whether a dataset is approved for ingestion.

```yaml
dataset: Customer-Care-Emails
source: HuggingFace
owner: ConvoFlow-Admin
status: donehen:

- The dataset status is `done`.
- The dataset name matches the schema configuration.

### schema.yaml

The schema defines:

- Expected column names
- Expected data types
- Column nullability
- Primary key configuration

The validation task uses this configuration to ensure that incoming data meets the required structure.

## Data Validation

Validation is performed before transformation and loading.

The pipeline checks:

1. Manifest approval status
2. Manifest and schema consistency
3. Duplicate column names
4. Missing or unexpected columns
5. Data type compatibility
6. Missing values in required columns
7. Timestamp validity

Validation failures stop the pipeline before database loading.

## Data Transformation

The transformation stage standardizes the dataset.

Operations include:

- Removing leading and trailing whitespace from string columns.
- Converting timestamps into UTC-aware datetime values.
- Supporting mixed timestamp formats.
- Converting customer satisfaction scores to `float64`.
- Preserving the original number of records.

The transformation returns a cleaned Pandas DataFrame for loading.

## PostgreSQL Loading

The transformed records are loaded into the PostgreSQL table:

`email_threads`

The table contains the 13 dataset columns and an additional identity primary key:

`record_id`

The loading process:

1. Establishes a PostgreSQL connection.
2. Executes the table creation SQL.
3. Truncates existing records.
4. Inserts transformed records using `execute_values()`.
5. Commits the transaction.

If loading fails, the transaction is rolled back.

This approach provides idempotent full-refresh loading.

## Environment Configuration

Copy the example environment file:

```powershell
Copy-Item .env.example .env
```

Configure the required environment variables:

```dotenv
# Airflow Configuration
AIRFLOW_UID=50000
AIRFLOW_PORT=8085
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=

# Airflow Metadata Database
AIRFLOW_DB_NAME=airflow
AIRFLOW_DB_USER=airflow
AIRFLOW_DB_PASSWORD=

# ConvoFlow PostgreSQL Database
POSTGRES_HOST=convoflow-postgres
POSTGRES_PORT=5432
POSTGRES_DB=convoflow_db
POSTGRES_USER=convoflow_user
POSTGRES_PASSWORD=
```

Set secure passwords before starting the services.

The `.env` file must not be committed to Git.

## Running the Pipeline

### Prerequisites

Ensure the following are installed:

- Docker Desktop
- Docker Compose
- Python
- Git

### 1. Clone the Repository

```bash
git clone https://github.com/David-Ose-Mike/ConvoFlow.git
cd ConvoFlow
```

### 2. Configure Environment Variables

Create `.env` from `.env.example` and provide the required credentials.

### 3. Start PostgreSQL

```powershell
docker compose -f docker-compose.yaml up -d
```

### 4. Start Apache Airflow

```powershell
docker compose -f docker-compose.airflow.yaml up -d --build
```

### 5. Access Airflow

Open:

http://localhost:8085

Sign in using the configured administrator credentials.

### 6. Execute the DAG

Locate:

`convoflow_pipeline`

Trigger the DAG manually.

The following tasks should execute successfully:

1. `validate_data`
2. `transform_and_load`

## Verify PostgreSQL Data

After successful execution, verify the loaded records.

```powershell
docker compose exec convoflow-postgres psql -U convoflow_user -d convoflow_db -c "SELECT COUNT(*) FROM email_threads;"
```

Expected result:

```text
 count
-------
  2259
(1 row)
```

## Automated Testing

The project uses Pytest to verify the behavior of individual pipeline functions.

Tests are executed independently of Apache Airflow.

### Test Coverage

| Test File | Purpose |
|-----------|---------|
| test_ingest.py | CSV ingestion |
| test_validate.py | Schema and manifest validation |
| test_transform.py | Data transformation |
| test_load.py | Data loading logic |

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

Database operations are mocked in loader unit tests to avoid modifying PostgreSQL records.

## Logging and Error Handling

The pipeline uses Python logging to monitor execution.

Logs capture:

- CSV ingestion results
- Validation outcomes
- Transformation completion
- Database loading results
- Exceptions and failures

Airflow provides task-level execution logs for troubleshooting.

## Troubleshooting

### Schema Mismatch

Ensure `schema.yaml` matches the dataset columns.

### Timestamp Conversion Errors

The pipeline supports mixed timestamp formats using:

```python
pd.to_datetime(
    values,
    format="mixed",
    errors="raise",
    utc=True
)
```

### PostgreSQL Column Errors

Ensure the PostgreSQL table structure matches the updated dataset schema.

### DAG Not Appearing

Check DAG import errors:

```powershell
docker compose -f docker-compose.airflow.yaml exec airflow-scheduler airflow dags list-import-errors
```

### Docker Code Changes Not Reflected

If application files are packaged inside the Docker image, rebuild:

```powershell
docker compose -f docker-compose.airflow.yaml up -d --build --force-recreate
```

## Pipeline Design Decisions

The project follows several design principles:

- **Schema-driven validation:** Dataset requirements are defined in YAML.
- **Separation of concerns:** Ingestion, validation, transformation, and loading are implemented independently.
- **Minimal XCom usage:** DataFrames are not transferred between Airflow tasks.
- **Transactional loading:** Database changes are committed only after successful loading.
- **Idempotency:** Repeated pipeline executions replace existing records rather than creating duplicates.
- **Automated testing:** Pytest verifies core functionality independently of orchestration.

## Author

**DAVID MIKE**

GitHub: https://github.com/David-Ose-Mike

## GitHub Repository

https://github.com/David-Ose-Mike/ConvoFlow

## Dataset Attribution

The Customer Care Emails dataset was created by Ravindu Weerasinghe and is available on Hugging Face under the GPL-3.0 license.

Dataset: https://huggingface.co/datasets/rtweera/customer_care_emails