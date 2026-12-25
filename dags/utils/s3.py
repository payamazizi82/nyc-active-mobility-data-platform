from __future__ import annotations

import io
import json
import hashlib
import logging
from typing import Any

import pandas as pd

from airflow.exceptions import AirflowFailException
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from botocore.exceptions import ClientError

from utils.config import load_config

logger = logging.getLogger(__name__)

cfg = load_config()


def get_s3_client():
    """
    Create an S3 client using the configured Airflow connection.

    Retrieves the connection ID from the pipeline storage configuration
    and returns the underlying boto3 S3 client.
    """

    return S3Hook(aws_conn_id=cfg["storage"]["conn_id"]).get_conn()


def get_s3_bytes(s3, bucket: str, key: str, ) -> bytes: # fmt: skip
    """
    Retrieve an S3 object and return its contents as bytes.

    Fetches the specified object from the given bucket and reads
    its response body into memory.
    """

    response = s3.get_object(
        Bucket=bucket,
        Key=key,
    )

    return response["Body"].read()


def put_json(s3, key: str, payload: dict[str, Any]) -> None:
    """
    Serialize and upload a JSON object to the Bronze bucket.

    Converts the payload into formatted UTF-8 JSON and uploads it
    with the appropriate content type.
    """

    body = json.dumps(
        payload,
        indent=2,
        sort_keys=True,
        default=str,
    ).encode("utf-8")

    s3.put_object(
        Bucket=cfg["storage"]["buckets"]["bronze"],
        Key=key,
        Body=body,
        ContentType="application/json",
    )


def read_json(s3, bucket: str, key: str) -> dict[str, Any]:
    """
    Read a JSON object from S3 and return it as a dictionary.

    Fetches the specified object from the given bucket and parses its
    contents as JSON.
    """
    return json.loads(get_s3_bytes(s3, bucket, key).decode("utf-8"))


def dataframe_to_parquet_bytes(
    df: pd.DataFrame, return_buffer: bool = False
) -> bytes | tuple[io.BytesIO, bytes]:
    """
    Serialize a Pandas DataFrame into Parquet format in memory.

    Returns the serialized bytes or both the rewound buffer and its
    contents when return_buffer is enabled, without writing to disk.
    """

    buffer = io.BytesIO()

    df.to_parquet(buffer, engine="pyarrow", index=False)

    if return_buffer:
        buffer.seek(0)
        return buffer, buffer.getvalue()

    return buffer.getvalue()


def object_key(
    *,
    layer: str,
    dataset: str,
    snapshot_id: str,
    file_name: str = "data",
    staging: bool = False,
    quarantine: bool = False,
    file_format: str = "parquet",
) -> tuple[str, str]:
    """
    Resolve the S3 bucket and object key for a dataset snapshot.

    Constructs the object path using the configured dataset name,
    storage layer, snapshot ID, and optional staging or quarantine destination.
    """

    cfg_ = cfg["storage"]
    dataset_name = cfg_["datasets"][dataset]

    extension = f"{file_name}.{file_format}"

    if quarantine:
        bucket = cfg_["buckets"]["quarantine"]
        key = f"{layer}/{dataset_name}/{snapshot_id}/{extension}"
    elif staging:
        bucket = cfg_["buckets"]["staging"]
        key = f"{layer}/{dataset_name}/{snapshot_id}/{extension}"
    else:
        bucket = cfg_["buckets"][layer]
        key = f"{dataset_name}/{snapshot_id}/{extension}"

    return bucket, key


def publish_immutable_object(
    s3,
    bucket: str,
    key: str,
    body: bytes,
    checksum: str,
    content_type: str,
    snapshot_id: str,
    dataset_id: str,
) -> None:
    """
    Publish an immutable object to S3 with snapshot metadata.

    Uploads the object only if it does not already exist. If an object
    exists, verifies its SHA-256 checksum to prevent conflicting overwrites.
    """

    try:
        s3.head_object(Bucket=bucket, Key=key)

    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")

        if error_code not in {"404", "NoSuchKey", "NotFound"}:
            raise

        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentType=content_type,
            Metadata={
                "snapshot-id": snapshot_id,
                "dataset-id": dataset_id,
                "sha256": checksum,
            },
        )

        logger.info("Published s3://%s/%s", bucket, key)

    else:
        existing_bytes = get_s3_bytes(s3, bucket, key)
        existing_checksum = hashlib.sha256(existing_bytes).hexdigest()

        if existing_checksum != checksum:
            raise AirflowFailException(
                f"Immutable publication conflict at "
                f"s3://{bucket}/{key}. "
                f"Expected checksum={checksum}, "
                f"existing checksum={existing_checksum}."
            )

        logger.info(
            "Publication object already exists and checksum matches: " "s3://%s/%s",
            bucket,
            key,
        )
