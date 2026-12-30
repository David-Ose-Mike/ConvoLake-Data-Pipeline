import os
from io import BytesIO
from urllib.parse import urlparse

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from minio import Minio

from config.logger import logger

load_dotenv()


def get_minio_client() -> Minio:
    """Create a MinIO client using environment variables."""
    endpoint = urlparse(os.getenv("MINIO_ENDPOINT"))

    return Minio(
        endpoint.netloc,
        access_key=os.getenv("MINIO_ROOT_USER"),
        secret_key=os.getenv("MINIO_ROOT_PASSWORD"),
        secure=endpoint.scheme == "https",
    )


def check_minio_connection(client: Minio, bucket: str) -> None:
    """Verify that the target bucket exists."""
    if not client.bucket_exists(bucket):
        raise RuntimeError(f"MinIO bucket '{bucket}' does not exist")

    logger.info("MinIO bucket verified: %s", bucket)
    return True


def load_to_minio(df: pd.DataFrame) -> None:
    """Upload date-partitioned Parquet files to MinIO."""
    if df.empty:
        raise ValueError("Cannot load an empty DataFrame")

    try:
        client = get_minio_client()
        bucket = os.getenv("MINIO_BUCKET")

        if not check_minio_connection(client, bucket):
            raise

        df = df.copy()
        df["email_date"] = df["timestamp"].dt.strftime("%Y-%m-%d")

        for email_date, partition in df.groupby("email_date"):
            buffer = BytesIO()

            table = pa.Table.from_pandas(
                partition.drop(columns=["email_date"]),
                preserve_index=False,
            )
            pq.write_table(table, buffer, compression="snappy")

            buffer.seek(0)

            object_name = (
                f"customer_care_emails/"
                f"email_date={email_date}/part-0001.parquet"
            )

            client.put_object(
                bucket,
                object_name,
                buffer,
                length=buffer.getbuffer().nbytes,
                content_type="application/octet-stream",
            )

            logger.info("Uploaded Parquet: %s", object_name)

        logger.info(
            "Successfully uploaded %d records to MinIO",
            len(df),
        )

    except Exception:
        logger.exception("MinIO loading failed")
        raise