import pandas as pd
from config.logger import logger


def transform_data(df: pd.DataFrame) -> pd.DataFrame:
    """Clean and standardize validated customer care emails."""
    df = df.copy()
    df["timestamp"] = pd.to_datetime(
        df["timestamp"],
        format="mixed",
        errors="raise",
        utc=True,
    )
    df["customer_satisfaction"] = pd.to_numeric(
        df["customer_satisfaction"], errors="raise"
    ).astype("float64")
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
    for column in string_columns:
        df[column] = df[column].astype("string").str.strip()

    logger.info(
        "Transformation completed | Rows: %d",
        len(df),
    )
    return df