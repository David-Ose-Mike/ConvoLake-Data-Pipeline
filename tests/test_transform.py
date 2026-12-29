import pandas as pd
from src.transform import transform_data


def test_transform_data():
    df = pd.read_csv("data/dataset.csv")

    result = transform_data(df)

    assert len(result) == len(df)
    assert pd.api.types.is_datetime64_any_dtype(result["timestamp"])
    assert result["customer_satisfaction"].dtype == "float64"
    assert result["subject"].equals(result["subject"].str.strip())