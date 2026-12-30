import pandas as pd
from pathlib import Path
import yaml
from config.logger import logger
from .ingest import read_csv_file
FILE_PATH = Path("data/dataset.csv")
SCHEMA_PATH = "schema_contract.yaml"

def validate_columns(df:pd.DataFrame, SCHEMA_PATH:str | Path) -> None:
    """Validate DataFrame columns against the YAML schema."""
    with open (SCHEMA_PATH , "r", encoding="utf-8") as schema_file:
          schema = yaml.safe_load(schema_file)
    expected_columns = {column["name"] for column in schema["columns"]}
    actual_columns = set(df.columns)
    if not df.columns.is_unique:
        logger.error("Duplicate column names detected")
        raise ValueError("CSV contains duplicate column names")
    if actual_columns != expected_columns:
        logger.error(
                "Schema mismatch. Expected %s, but received %s",
                    expected_columns,
                    actual_columns,
                )
        raise ValueError(
                f"Schema mismatch. Expected {expected_columns}, "
                f"but received {actual_columns}"
        ) 
    logger.info("Column validation passed.")

def validate_types(df: pd.DataFrame, SCHEMA_PATH: str | Path) -> None:
    """Validate DataFrame data types and nullability against YAML schema."""
    with open(SCHEMA_PATH, "r", encoding="utf-8") as schema_file:
        schema = yaml.safe_load(schema_file)
    for column in schema["columns"]:
        column_name = column["name"]
        column_type = column["type"]
        column_nullable = column["nullable"]
        if column_name not in df.columns:
            raise ValueError(f"Missing column: {column_name}")
        # Validate nullability
        if not column_nullable:
            missing_count = (
                df[column_name].isna()
                | df[column_name].astype("string").str.strip().eq("").fillna(False)
            ).sum()
            if missing_count > 0:
                raise ValueError(
                    f"Column '{column_name}' contains "
                    f"{missing_count} missing values"
                )
        # Ignore null values when checking data types
        values = df[column_name].dropna()
        # Validate data types
        if column_type == "integer":
            numbers = pd.to_numeric(values, errors="raise")

            if (numbers % 1 != 0).any():
                raise ValueError(
                    f"Column '{column_name}' contains non-integer values"
                )
        elif column_type == "timestamp":
            pd.to_datetime(values, format="mixed", errors="raise", utc=True)

        elif column_type == "string":
            if not values.map(lambda value: isinstance(value, str)).all():
                raise ValueError(
                    f"Column '{column_name}' contains non-string values"
                )
        elif column_type == "float":
            pd.to_numeric(values, errors="raise")

        else:
            raise ValueError(
                f"Unsupported schema type: {column_type}"
            )
        logger.info(
            "Validation passed: %s | Type: %s | Nullable: %s",
            column_name,
            column_type,
            column_nullable,
        )
    logger.info("All data type and nullability validations passed.")


def validate_manifest(manifest_path: str | Path) -> None:
    """Ensure the dataset is approved for ingestion."""
    with open(manifest_path, "r", encoding="utf-8") as file:
        manifest = yaml.safe_load(file)
    if manifest["status"] != "done":
        logger.error("Dataset is not approved for ingestion")
        raise ValueError("Dataset status must be 'done'")
    with open(SCHEMA_PATH, "r", encoding="utf-8") as file:
        schema = yaml.safe_load(file)
    if manifest["dataset"] != schema["dataset"]:
        raise ValueError("Manifest and schema dataset names do not match")
    logger.info("Manifest validation passed.")
