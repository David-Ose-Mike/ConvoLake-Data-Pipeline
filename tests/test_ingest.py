import pytest
from pathlib import Path
from src.ingest import read_csv_file
import pandas as pd
FILE_PATH = Path("data/dataset.csv")

def test_read_csv_file():
    df = read_csv_file(FILE_PATH)
    assert isinstance(df, pd.DataFrame)
    assert not df.empty

