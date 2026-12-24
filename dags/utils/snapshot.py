from __future__ import annotations

from typing import Any

import pandas as pd
import pendulum

from utils.hashing import record_hash
from utils.s3 import read_json
from utils.config import load_config
from utils.config import parse_aware_datetime

cfg = load_config()

safe_builtins = {
    "list": list,
    "tuple": tuple,
    "set": set,
    "dict": dict,
    "range": range,
    "len": len,
    "str": str,
    "int": int,
    "float": float,
    "bool": bool,
    "abs": abs,
    "min": min,
    "max": max,
}


def find_previous_committed_snapshot(
    s3,
    current_snapshot_id: str,
) -> dict[str, Any] | None:
    """
    Find the most recent committed snapshot preceding the current run.

    Scans Bronze manifests, validates their snapshot references, and selects
    the latest valid snapshot with a chronologically earlier snapshot ID.
    Returns None when no previous committed snapshot exists.
    """

    if not isinstance(current_snapshot_id, str) or not current_snapshot_id:
        raise ValueError("current_snapshot_id must be a non-empty string.")

    paginator = s3.get_paginator("list_objects_v2")

    candidates = {}

    bucket = "bronze"
    prefix = "bicycle_pedestrian_sensors/"

    for page in paginator.paginate(
        Bucket=bucket,
        Prefix=prefix,
    ):
        for obj in page.get("Contents", []):
            manifest_key = obj["Key"]

            if not manifest_key.endswith("/manifest.json"):
                continue

            try:
                manifest = read_json(s3, bucket, manifest_key)
            except Exception as exc:
                raise RuntimeError(
                    f"Failed to read snapshot manifest: {manifest_key}"
                ) from exc

            if not isinstance(manifest, dict):
                raise ValueError(
                    f"Invalid manifest format: {manifest_key}. "
                    "Expected a JSON object."
                )

            snapshot_id = manifest.get("snapshot_id")

            if not isinstance(snapshot_id, str) or not snapshot_id:
                raise ValueError(
                    f"Manifest is missing a valid snapshot_id: {manifest_key}"
                )

            snapshot = manifest.get("snapshot")

            if not isinstance(snapshot, dict):
                raise ValueError(
                    f"Manifest is missing its snapshot reference: {manifest_key}"
                )

            required_fields = {"bucket", "key", "sha256", "row_count"}

            if not required_fields.issubset(snapshot):
                missing_fields = required_fields - snapshot.keys()

                raise ValueError(
                    f"Manifest {manifest_key} has an incomplete snapshot "
                    f"reference. Missing fields: {sorted(missing_fields)}"
                )

            if snapshot["bucket"] != bucket:
                raise ValueError(
                    f"Manifest {manifest_key} references an unexpected "
                    f"Bronze bucket: {snapshot['bucket']}"
                )

            if not isinstance(snapshot["key"], str) or not snapshot["key"]:
                raise ValueError(
                    f"Manifest {manifest_key} contains an invalid snapshot key."
                )

            if not isinstance(snapshot["sha256"], str) or not snapshot["sha256"]:
                raise ValueError(
                    f"Manifest {manifest_key} contains an invalid SHA-256."
                )

            if (
                not isinstance(snapshot["row_count"], int)
                or isinstance(snapshot["row_count"], bool)
                or snapshot["row_count"] < 0
            ):
                raise ValueError(
                    f"Manifest {manifest_key} contains an invalid row_count."
                )

            if snapshot_id >= current_snapshot_id:
                continue

            if snapshot_id in candidates:
                raise ValueError(
                    f"Multiple committed manifests found for snapshot_id "
                    f"{snapshot_id}."
                )

            candidates[snapshot_id] = manifest

    if not candidates:
        return None

    previous_snapshot_id = max(candidates)

    return candidates[previous_snapshot_id]


def get_latest_committed_manifest(
    s3, dataset_id: str, timezone: str
) -> dict[str, Any] | None:
    """
    Retrieve the latest committed manifest for a dataset.

    Validates publication status, dataset identity, and watermark progression.
    Selects the latest manifest based on watermark, publication time, and key.
    Returns None when no committed manifests are found.
    """

    bucket = "bronze"
    prefix = "bicycle_pedestrian_counts/" "ingestion_date="

    paginator = s3.get_paginator("list_objects_v2")

    manifests = []

    pages = paginator.paginate(Bucket=bucket, Prefix=prefix)

    for page in pages:

        for obj in page.get("Contents", []):
            key = obj["Key"]

            if not key.endswith("/manifest.json"):
                continue

            try:
                manifest = read_json(s3, bucket, key)
            except Exception as exc:
                raise RuntimeError(f"Unable to read or parse manifest: {key}") from exc

            if not isinstance(manifest, dict):
                raise RuntimeError(f"Manifest must contain a JSON object: {key}")

            status = manifest.get("publication_status")

            if status != "committed":
                continue

            if manifest.get("dataset_id") != dataset_id:
                raise RuntimeError(f"Dataset ID mismatch in manifest: {key}")

            ingestion_id = manifest.get("ingestion_id")

            if not isinstance(ingestion_id, str) or not ingestion_id.strip():
                raise RuntimeError(f"Missing or invalid ingestion_id: {key}")

            watermark_after = parse_aware_datetime(
                manifest.get("watermark_after"), timezone=timezone
            )

            watermark_before_value = manifest.get("watermark_before")

            watermark_before = (
                parse_aware_datetime(watermark_before_value, timezone=timezone)
                if watermark_before_value is not None
                else None
            )

            if watermark_before is not None and watermark_after <= watermark_before:
                raise RuntimeError(f"Invalid watermark progression in manifest: {key}")

            published_at = parse_aware_datetime(
                manifest.get("published_at"), timezone=timezone
            )

            manifests.append(
                {
                    "key": key,
                    "manifest": manifest,
                    "watermark_after": watermark_after,
                    "watermark_before": watermark_before,
                    "published_at": published_at,
                }
            )

    if not manifests:
        return None

    latest = max(
        manifests,
        key=lambda item: (
            item["watermark_after"],
            item["published_at"],
            item["key"],
        ),
    )

    return latest


def index_snapshot(df: pd.DataFrame) -> dict[tuple[str, str | None], str]:
    """
    Create a hash-based index of snapshot records.

    Validates required columns and composite key uniqueness using
    sensor IDs and counter IDs, then calculates a deterministic hash
    for each record to support snapshot change detection.
    """

    required_columns = {"id", "counters_id"}

    if not required_columns.issubset(df.columns):
        raise ValueError(
            "Cannot compare snapshots: required columns 'id' "
            "and/or 'counters_id' are missing."
        )

    if df["id"].isna().any():
        raise ValueError("Cannot compare snapshots: null sensor IDs were found.")

    sensor_ids = df["id"].astype(str)

    counter_ids = df["counters_id"].astype(str).replace("nan", None)
    counter_ids = counter_ids.str.replace(r"\.0$", "", regex=True)

    composite_keys = list(zip(sensor_ids, counter_ids))

    if len(composite_keys) != len(set(composite_keys)):
        raise ValueError(
            "Cannot compare snapshots: duplicate composite keys "
            "(id, counters_id) were found."
        )

    result = {}

    for record, composite_key in zip(
        df.to_dict(orient="records"),
        composite_keys,
    ):
        result[composite_key] = record_hash(record)

    return result


def get_snapshot_identity(context: dict[str, Any]) -> dict[str, str]:
    """
    Generate snapshot identifiers from the Airflow execution context.

    Converts the data interval end to the America/New_York timezone
    and derives the snapshot date, snapshot ID, and ISO-8601 timestamp.
    """

    interval_end = context["data_interval_end"].in_timezone("America/New_York")

    return {
        "snapshot_date": interval_end.strftime("%Y-%m-%d"),
        "snapshot_id": interval_end.strftime("%Y%m%dT%H%M%S%z"),
        "scheduled_interval_end_new_york": interval_end.to_iso8601_string(),
    }


def flag_snapshot_bad_rows(df: pd.DataFrame, query: str) -> pd.DataFrame:
    """
    Evaluate a configured query to identify unexpected DataFrame rows.

    Executes the query within a restricted evaluation namespace and accepts
    either a filtered DataFrame or a boolean Series for selecting bad rows.
    """

    namespace_globals = {"__builtins__": safe_builtins, "pd": pd}
    namespace_locals = {"df": df}

    result = eval(query, namespace_globals, namespace_locals)  # noqa: S307

    if isinstance(result, pd.DataFrame):
        return result
    if isinstance(result, pd.Series) and pd.api.types.is_bool_dtype(result):
        return df.loc[result]

    raise TypeError(
        "unexpected_index_query must evaluate to a DataFrame or boolean "
        f"Series, got {type(result).__name__}"
    )


def build_daily_intervals(
    window_start: pendulum.DateTime,
    window_end: pendulum.DateTime,
    timezone: str,
) -> list[dict[str, str]]:
    """
    Divide an extraction window into daily, half-open intervals.

    Validates timezone awareness and midnight-aligned boundaries before
    generating consecutive calendar-day intervals in the event timezone.
    Returns each interval with its event date, start, and end timestamps.
    """

    if window_start.tzinfo is None or window_end.tzinfo is None:
        raise ValueError("Both extraction boundaries must be timezone-aware.")

    window_start = window_start.in_timezone(timezone)
    window_end = window_end.in_timezone(timezone)

    if window_start >= window_end:
        raise ValueError("Extraction window start must be earlier than its end.")

    # Daily boundaries must align with local midnight.
    if (
        window_start.hour != 0
        or window_start.minute != 0
        or window_start.second != 0
        or window_start.microsecond != 0
    ):

        raise ValueError(
            "Extraction window start must align with " "midnight in the event timezone."
        )

    if (
        window_end.hour != 0
        or window_end.minute != 0
        or window_end.second != 0
        or window_end.microsecond != 0
    ):

        raise ValueError(
            "Extraction window end must align with midnight in the event timezone."
        )

    intervals = []

    current = window_start

    while current < window_end:
        next_boundary = current.add(days=1)

        intervals.append(
            {
                "event_date": current.to_date_string(),
                "start": (current.to_iso8601_string()),
                "end": (next_boundary.to_iso8601_string()),
            }
        )

        current = next_boundary

    return intervals
