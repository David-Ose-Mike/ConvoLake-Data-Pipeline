from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from src.transform import transform_data
from src.load import load_to_minio, check_minio_connection


def test_empty_dataframe():
    with pytest.raises(ValueError):
        load_to_minio(pd.DataFrame())


def test_missing_bucket():
    client = MagicMock()
    client.bucket_exists.return_value = False

    with pytest.raises(RuntimeError):
        check_minio_connection(client, "convolake")


@patch("src.load.get_minio_client")
@patch("src.load.check_minio_connection")
def test_valid_data(mock_check, mock_client, monkeypatch):
    monkeypatch.setenv("MINIO_BUCKET", "convolake")

    df = pd.read_csv("data/dataset.csv")
    df = transform_data(df)

    load_to_minio(df)

    mock_check.assert_called_once()
    assert mock_client.return_value.put_object.called