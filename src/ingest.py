import pandas as pd
from pathlib import Path
from config.logger import logger
FILE_PATH = Path("data/dataset.csv")

def read_csv_file(FILE_PATH:str | Path) -> pd.DataFrame:
    """Read a CSV file into a Pandas DataFrame."""
    try:
        df = pd.read_csv(FILE_PATH)
        logger.info(
            "Successfully loaded CSV: %s | Rows: %d | Columns: %d",
            FILE_PATH,
            len(df),
            len(df.columns),
        )
        return df 
    except FileNotFoundError:
        logger.exception("CSV file not found: %s", FILE_PATH)
        raise
    except Exception as e:
        logger.exception(f"Error occured while trying to load csv file: {e}")
        raise


print(read_csv_file(FILE_PATH).columns.to_list())