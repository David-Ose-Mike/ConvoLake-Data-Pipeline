
import sys
from unittest.mock import MagicMock, patch

sys.modules["airflow.providers.postgres"] = MagicMock()
sys.modules["airflow.providers.postgres.hooks"] = MagicMock()
sys.modules["airflow.providers.postgres.hooks.postgres"] = MagicMock()
import pandas as pd
import pytest
from unittest.mock import MagicMock, patch
from src.load import load_data


def test_empty_dataframe():
    with pytest.raises(ValueError):
        load_data(pd.DataFrame(), MagicMock())


def test_invalid_columns():
    df = pd.DataFrame({"subject": ["Test"]})

    with pytest.raises(ValueError):
        load_data(df, MagicMock())


@patch("src.load.execute_values")
def test_valid_data(mock_execute_values):
    df = pd.read_csv("data/dataset.csv")
    cursor = MagicMock()

    load_data(df, cursor)

    cursor.execute.assert_called_once_with(
        "TRUNCATE TABLE email_threads RESTART IDENTITY"
    )
    mock_execute_values.assert_called_once()