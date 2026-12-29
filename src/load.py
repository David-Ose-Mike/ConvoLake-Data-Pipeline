from airflow.providers.postgres.hooks.postgres import PostgresHook
import psycopg2
import os
import pandas as pd
from psycopg2.extensions import cursor as Cursor
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from config.logger import logger
from pathlib import Path

load_dotenv()


def check_postgres_connection() -> bool:
    """Check if PostgreSQL is ready for connections."""

    hook = PostgresHook(postgres_conn_id="convoflow_postgres")

    with hook.get_conn() as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT 1")
            result = cursor.fetchone()

    if result is None or result[0] != 1:
        raise RuntimeError("PostgreSQL connection check failed")

    return True


def get_connection():
    """Return a PostgreSQL database connection."""

    connection = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST"),
        port=os.getenv("POSTGRES_PORT"),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=10,
    )

    return connection, connection.cursor()


def load_data(df: pd.DataFrame, cursor: Cursor) -> None:
    """Load cleaned customer care emails into PostgreSQL."""

    if df.empty:
        raise ValueError("Cannot load an empty DataFrame")

    required_columns = [
        "subject",
        "sender",
        "receiver",
        "timestamp",
        "message_body",
        "thread_id",
        "email_types",
        "email_status",
        "email_criticality",
        "product_types",
        "agent_effectivity",
        "agent_efficiency",
        "customer_satisfaction",
    ]

    if set(required_columns) != set(df.columns):
        missing = set(required_columns) - set(df.columns)
        unexpected = set(df.columns) - set(required_columns)

        raise ValueError(
            f"Column mismatch | Missing: {missing} | Unexpected: {unexpected}"
        )

    records = list(
        df[required_columns].itertuples(index=False, name=None)
    )

    # Replace existing records for idempotent loading
    cursor.execute("TRUNCATE TABLE email_threads RESTART IDENTITY")

    query = """
        INSERT INTO email_threads (
            subject,
            sender,
            receiver,
            timestamp,
            message_body,
            thread_id,
            email_types,
            email_status,
            email_criticality,
            product_types,
            agent_effectivity,
            agent_efficiency,
            customer_satisfaction
        )
        VALUES %s
    """

    execute_values(
        cursor,
        query,
        records,
        page_size=1000,
    )


def load_to_postgres(df: pd.DataFrame, ddl_path: str | Path) -> None:
    """Create the table and load data in one transaction."""

    connection, cursor = get_connection()

    try:
        cursor.execute(
            Path(ddl_path).read_text(encoding="utf-8")
        )

        load_data(df, cursor)

        connection.commit()

        logger.info(
            "Successfully loaded %d records into PostgreSQL",
            len(df),
        )

    except Exception:
        connection.rollback()
        logger.exception("PostgreSQL loading failed")
        raise

    finally:
        cursor.close()
        connection.close()