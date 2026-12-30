import pandas as pd
import pytest

from src.ingest import read_csv_file
from src.validate import (
    validate_manifest,
    validate_columns,
    validate_types,
)

FILE_PATH = "data/dataset.csv"
SCHEMA_PATH = "schema_contract.yaml"
MANIFEST_PATH = "manifest.yaml"


@pytest.fixture
def df():
    return read_csv_file(FILE_PATH)


def test_validate_manifest():
    validate_manifest(MANIFEST_PATH)


def test_validate_columns(df):
    validate_columns(df, SCHEMA_PATH)


def test_validate_types(df):
    validate_types(df, SCHEMA_PATH)


def test_invalid_columns(df):
    df = df.drop(columns=["subject"])

    with pytest.raises(ValueError):
        validate_columns(df, SCHEMA_PATH)


def test_missing_values(df):
    df.loc[0, "subject"] = None

    with pytest.raises(ValueError):
        validate_types(df, SCHEMA_PATH)


def test_invalid_timestamp(df):
    df.loc[0, "timestamp"] = "invalid-date"

    with pytest.raises(ValueError):
        validate_types(df, SCHEMA_PATH)