"""
Bronze ingestion DAG for NYC Bicycle and Pedestrian Counts.

Source:
    https://data.cityofnewyork.us/resource/ct66-47at.json (Socrata API)

Dataset ID:
    ct66-47at

Schedule:
    Daily at 00:30, one active run at a time, no catch-up.

Workflow:
    check_api
        -> determine_extraction_window
        -> extract_incremental_data
        -> run_gx_validation (Spark application)
        -> publish_snapshot

Extraction strategy:
    - Initial ingestion starts from the configured historical_start_date.
    - Subsequent ingestions continue from the latest committed watermark.
    - A configurable lookback window re-extracts recent event-time intervals
      to account for late-arriving records.
    - Extraction windows are divided into daily intervals, each independently
      paginated through the Socrata API.
    - Empty extraction windows are treated as no-ops; validation and
      publication are skipped.

Storage layout:
    staging     Working area for extracted Parquet files, organized by
                ingestion date, ingestion ID, event date, and page number.
                GX job parameters and quality reports are also stored here.
                Staged data is not considered committed.

    quarantine  Copies of rows failing warning-level, row-level GX
                expectations, stored as Parquet with their failing rule IDs.

    bronze      Published Parquet data, organized by ingestion date,
                ingestion ID, and event date. A manifest is written last
                and acts as the commit marker.

Data quality (Great Expectations):
    - critical: Validation fails and the snapshot is not published.
    - warning: Identifiable offending rows are copied to quarantine;
               the original staged data remains unchanged.
    - info: Failures are recorded in the quality report and logged.
    - Schema-level warnings are recorded without triggering row quarantine.

Spark application:
    - Airflow prepares a deterministic job-parameters file in MinIO.
    - The dedicated spark-client container submits the GX Spark application
      through spark-submit to the configured Spark master.
    - The application validates each event date independently using the
      configured Great Expectations checkpoint.
    - Failed expectations are collected with their severity, rule ID,
      unexpected count, and unexpected_index_query.
    - Warning-level row failures are traced to their original records
      and copied to quarantine.
    - A consolidated quality report is generated for the ingestion.
    - The application's exit code determines whether Airflow can proceed
      to publication.

Integrity and publication:
    - Each extracted Parquet page receives a SHA-256 checksum.
    - A deterministic hash-of-hashes represents the complete staged snapshot.
    - The Spark application includes this fingerprint in its quality report.
    - Before publication, Airflow verifies that the report fingerprint
      matches the one calculated during extraction.
    - Only snapshots with an accepted overall quality disposition
      are eligible for publication.
    - Staged Parquet objects are promoted to Bronze while preserving
      their event-date and relative object paths.
    - The publication manifest is written last and records ingestion
      metadata, watermarks, quality disposition, quarantine references,
      and published object count.
    - Subsequent runs use committed manifests to discover the latest
      successful ingestion and determine the next extraction window.

Watermark management:
    - watermark_before identifies the latest committed ingestion boundary.
    - watermark_after represents the end of the current extraction window.
    - The watermark advances only through a successfully published manifest.
    - Failed validation or publication does not commit a new watermark.

Inter-task communication:
    XCom carries ingestion metadata, extraction plans, object keys,
    checksums, event-date summaries, and report references—not dataset records.
"""

from __future__ import annotations

import json
import shlex
import subprocess
import hashlib
import logging
from typing import Any
from datetime import timedelta, date

import pendulum
import pandas as pd
from boto3.s3.transfer import TransferConfig

from airflow.exceptions import AirflowFailException

from airflow.sdk import Asset, Metadata, dag, task, get_current_context
from airflow.timetables.interval import CronDataIntervalTimetable
from botocore.exceptions import ClientError

from utils.config import load_config
from utils.snapshot import (
    get_snapshot_identity,
    get_latest_committed_manifest,
    build_daily_intervals,
)
from utils.http import make_http_session
from utils.config import parse_aware_datetime
from utils.s3 import get_s3_client, get_s3_bytes, dataframe_to_parquet_bytes

CFG = load_config()

logger = logging.getLogger(__name__)

COUNTS_CONFIG = CFG["source"]["counts"]
TIMEZONE = COUNTS_CONFIG.get("event_timezone", "America/New_York")

COUNTS_BRONZE_ASSET = Asset("bronze_counts_published")


@dag(
    dag_id="bicycle_pedestrian_counts",
    description=("Ingest, validate, and publish immutable NYC counts snapshots."),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=TIMEZONE),
    start_date=pendulum.datetime(2026, 10, 10, tz=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "nyc-active-mobility-data-platform",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=10),
    },
    tags=[
        "nyc-open-data",
        "counts_data",
        "bronze",
        "socrata",
        "minio",
        "great-expectations",
    ],
)
def bicycle_pedestrian_counts():

    @task
    def check_api() -> dict[str, Any]:
        """
        Check that the dataset endpoint is reachable and responds
        with valid JSON.

        A successful health check does not guarantee that the
        subsequent extraction will succeed.
        """
        context = get_current_context()

        identity = get_snapshot_identity(context)

        logger.info(
            "Checking Socrata API for dataset %s",
            CFG["source"]["counts"]["dataset_id"],
        )

        with make_http_session() as session:
            response = session.get(
                CFG["source"]["counts"]["url"],
                params={"$limit": 1},
                timeout=tuple(CFG["source"]["request_timeout"]),
            )

            response.raise_for_status()

            payload = response.json()

        if not isinstance(payload, list):
            raise ValueError("Unexpected Socrata response: expected a JSON array.")

        logger.info(
            "API check succeeded. HTTP status=%s",
            response.status_code,
        )

        return identity

    @task
    def determine_extraction_window(identity) -> dict[str, Any]:
        """
        Determine the event-time window to extract and split it
        into daily intervals. A historical load starts from the
        configured start date, while an incremental load looks
        back from the latest committed watermark.

        An already committed snapshot is treated as a no-op,
        making repeated executions of the same snapshot idempotent.

        This task only plans the extraction. It does not fetch
        data or advance the committed watermark.
        """

        counts_config = CFG["source"]["counts"]
        dataset_id = CFG["source"]["counts"]["dataset_id"]

        historical_start_date = counts_config.get("historical_start_date")
        lookback_days = counts_config.get("lookback_days", 3)
        event_timezone = counts_config.get("event_timezone", "America/New_York")

        if (
            isinstance(lookback_days, bool)
            or not isinstance(lookback_days, int)
            or lookback_days < 0
        ):
            raise AirflowFailException("lookback_days must be a non-negative integer.")

        snapshot_id = identity["snapshot_id"]
        snapshot_date = identity["snapshot_date"]
        interval_end = parse_aware_datetime(
            identity["scheduled_interval_end_new_york"], timezone=event_timezone
        )

        s3 = get_s3_client()

        bronze_bucket = CFG["storage"]["buckets"]["bronze"]
        bronze_dataset = CFG["storage"]["datasets"]["counts"]
        bronze_prefix = f"{bronze_dataset}/ingestion_date={snapshot_date}/ingestion_id={snapshot_id}/"

        current_manifest_key = f"{bronze_prefix}_quality_job/manifest.json"

        try:
            response = s3.get_object(
                Bucket=bronze_bucket,
                Key=current_manifest_key,
            )

        except ClientError as exc:

            error_code = exc.response.get("Error", {}).get("Code")

            if error_code not in {"NoSuchKey", "404", "NotFound"}:
                raise AirflowFailException(
                    "Failed to check the current snapshot manifest: "
                    f"s3://{bronze_bucket}/{current_manifest_key}. "
                    f"Error: {exc!r}"
                ) from exc

            # current_manifest is not used yet in this branch and whole DAG instead no-op is returned,
            # but we define it for clarity and symmetry with the else branch.
            current_manifest = None

        else:

            try:
                current_manifest = json.loads(response["Body"].read())

            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise AirflowFailException(
                    "The current snapshot manifest contains invalid JSON: "
                    f"s3://{bronze_bucket}/{current_manifest_key}"
                ) from exc

            if not isinstance(current_manifest, dict):
                raise AirflowFailException(
                    "The current snapshot manifest must contain a JSON object."
                )

            expected_identity = {
                "publication_status": "committed",
                "dataset_id": dataset_id,
                "snapshot_id": snapshot_id,
                "snapshot_date": snapshot_date,
                "ingestion_id": snapshot_id,
            }

            for field, expected_value in expected_identity.items():

                actual_value = current_manifest.get(field)

                if actual_value != expected_value:
                    raise AirflowFailException(
                        "The current snapshot manifest has an invalid identity "
                        f"or publication status. Field={field}, "
                        f"expected={expected_value!r}, actual={actual_value!r}"
                    )

            watermark_after = current_manifest.get("watermark_after")
            watermark_before = current_manifest.get("watermark_before")

            if not isinstance(watermark_after, str) or not watermark_after:
                raise AirflowFailException(
                    "The committed snapshot manifest has no valid watermark_after."
                )

            try:
                committed_watermark_after = parse_aware_datetime(
                    watermark_after,
                    timezone=event_timezone,
                )

                if watermark_before:
                    parse_aware_datetime(
                        watermark_before,
                        timezone=event_timezone,
                    )

            except (ValueError, TypeError) as exc:
                raise AirflowFailException(
                    "The committed snapshot manifest contains invalid watermark metadata."
                ) from exc

            if committed_watermark_after != interval_end:
                raise AirflowFailException(
                    "The committed snapshot watermark does not match the current "
                    "Airflow data interval."
                )

            logger.info(
                "Snapshot %s has already been committed. "
                "Skipping extraction, validation, and publication.",
                snapshot_id,
            )

            return {
                "snapshot_id": snapshot_id,
                "snapshot_date": snapshot_date,
                "dataset_id": dataset_id,
                "is_initial_load": not bool(watermark_before),
                "is_noop": True,
                "watermark_before": watermark_before or "",
                "watermark_after": watermark_after,
                "window_start": interval_end.to_iso8601_string(),
                "window_end": interval_end.to_iso8601_string(),
                "lookback_days": 0,
                "event_timezone": event_timezone,
                "daily_intervals": [],
                "total_intervals": 0,
                "event_dates": [],
                "previous_manifest_key": current_manifest_key,
            }

        latest_manifest = get_latest_committed_manifest(
            s3=s3,
            timezone=event_timezone,
            dataset_id=dataset_id,
        )

        window_end = interval_end

        if latest_manifest is None:

            is_initial_load = True

            logger.info("No previous committed ingestion found.")

            if not isinstance(historical_start_date, str):
                raise AirflowFailException(
                    "historical_start_date must be a string in YYYY-MM-DD format."
                )

            try:
                parsed_start_date = date.fromisoformat(historical_start_date)
            except ValueError as exc:
                raise AirflowFailException(
                    "Invalid historical_start_date. Expected YYYY-MM-DD."
                ) from exc

            if parsed_start_date.isoformat() != historical_start_date:
                raise AirflowFailException(
                    "historical_start_date must use YYYY-MM-DD format."
                )

            window_start = pendulum.datetime(
                parsed_start_date.year,
                parsed_start_date.month,
                parsed_start_date.day,
                tz=event_timezone,
            )

            if window_start > window_end:
                raise AirflowFailException(
                    f"historical_start_date must not be greater than window end. "
                    f"historical_start_date={historical_start_date}, "
                    f"window_end={window_end.to_iso8601_string()}"
                )

            watermark_before = None

            logger.info(
                "Initial historical start: %s",
                window_start.to_iso8601_string(),
            )

        else:

            is_initial_load = False

            previous_watermark = latest_manifest["watermark_after"] # fmt: skip
            previous_manifest_key = latest_manifest["key"]

            logger.info("Previous committed watermark: %s", previous_watermark.to_iso8601_string()) # fmt: skip
            logger.info("Previous committed manifest: %s", previous_manifest_key) # fmt: skip

            if previous_watermark > window_end:

                raise AirflowFailException(
                    "The latest committed watermark is ahead of "
                    "the current scheduled extraction boundary. "
                    "An out-of-order execution cannot safely "
                    "continue from this ingestion state."
                )

            if previous_watermark != previous_watermark.start_of("day"):

                raise AirflowFailException(
                    "Committed watermark does not align with "
                    "midnight in the configured event timezone."
                )

            window_start = previous_watermark.subtract(days=lookback_days)

            watermark_before = previous_watermark.to_iso8601_string()

            logger.info("Lookback days: %s", lookback_days)

            logger.info("Calculated extraction start: %s", window_start.to_iso8601_string()) # fmt: skip

        if window_start == window_end:

            logger.info("No new event-time interval is available for extraction.")

            daily_intervals = []

            is_noop = True

        else:

            daily_intervals = build_daily_intervals(
                window_start=window_start,
                window_end=window_end,
                timezone=event_timezone,
            )

            is_noop = False

        total_intervals = len(daily_intervals)

        event_dates = [interval["event_date"] for interval in daily_intervals]

        logger.info(
            "Extraction window: [%s, %s)",
            window_start.to_iso8601_string(),
            window_end.to_iso8601_string(),
        )

        logger.info("Total daily intervals: %s", total_intervals)

        if event_dates:
            logger.info("First event date: %s", event_dates[0])
            logger.info("Last event date: %s", event_dates[-1])

        extraction_plan = {
            "snapshot_id": snapshot_id,
            "snapshot_date": snapshot_date,
            "dataset_id": dataset_id,
            "is_initial_load": is_initial_load,
            "is_noop": is_noop,
            # Airflow bug #55062 (fixed in 3.1.0 via PR #55080): 3.0.x fails to push
            # None as an XCom value, causing a 422 error. Upgrading the Airflow image fixed it.
            "watermark_before": (watermark_before or ""),  # bug 55062
            "watermark_after": (
                window_end.to_iso8601_string() if not is_noop else (watermark_before or "") # bug 55062 # fmt: skip
            ),
            "window_start": (window_start.to_iso8601_string()),
            "window_end": (window_end.to_iso8601_string()),
            "lookback_days": (0 if is_initial_load else lookback_days),
            "event_timezone": event_timezone,
            "daily_intervals": daily_intervals,
            "total_intervals": total_intervals,
            "event_dates": event_dates,
            # Airflow bug #55062 (fixed in 3.1.0 via PR #55080): 3.0.x fails to push
            # None as an XCom value, causing a 422 error. Upgrading the Airflow image fixed it.
            "previous_manifest_key": (
                latest_manifest["key"] if latest_manifest is not None else ""  # bug 55062 # fmt: skip
            ),
        }

        return extraction_plan

    @task(execution_timeout=timedelta(hours=2))
    def extract_incremental_data(
        extraction_plan: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Extract the planned daily event-time intervals from Socrata.

        Each API page is serialized independently to Parquet and
        uploaded to the Bronze staging area.

        The task does not publish Bronze data or advance the
        committed watermark.

        Staging object keys are deterministic for a given
        ingestion ID, event date, and page number. Therefore,
        retries of the same scheduled run overwrite the same
        staging objects rather than creating duplicate paths.
        """

        staging_bucket = "staging"
        dataset_id = extraction_plan["dataset_id"]
        snapshot_id = extraction_plan["snapshot_id"]
        snapshot_date = extraction_plan["snapshot_date"]

        staging_prefix = (
            "bronze/"
            "bicycle_pedestrian_counts/"
            f"ingestion_date={snapshot_date}/"
            f"ingestion_id={snapshot_id}/"
        )

        if extraction_plan["is_noop"]:
            logger.info("Extraction plan is a no-op. No data will be extracted.")

            return {
                "snapshot_id": snapshot_id,
                "snapshot_date": snapshot_date,
                "dataset_id": dataset_id,
                "is_noop": True,
                "watermark_before": extraction_plan["watermark_before"],
                "watermark_after": extraction_plan["watermark_after"],
                "staging_bucket": staging_bucket,
                "staging_prefix": staging_prefix,
                "total_rows": 0,
                "total_files": 0,
                "daily_results": [],
            }

        counts_config = CFG["source"]["counts"]

        source_url = counts_config["url"]

        page_size = counts_config.get("page_size", 50000)

        if (
            isinstance(page_size, bool)
            or not isinstance(page_size, int)
            or page_size <= 0
        ):
            raise AirflowFailException(
                "The configured Socrata page_size must be a positive integer."
            )

        intervals = extraction_plan["daily_intervals"]

        if not isinstance(intervals, list) or not intervals:
            raise AirflowFailException(
                "A non-empty extraction plan must contain daily intervals."
            )

        s3 = get_s3_client()

        daily_results = []

        total_rows = 0
        total_files = 0
        total_bytes = 0

        with make_http_session(
            app_token=counts_config.get("soda_app_token")
        ) as session:

            for interval in intervals:

                event_date = interval["event_date"]
                interval_start = interval["start"]
                interval_end = interval["end"]

                logger.info(
                    "Starting extraction for event_date=%s, interval=[%s, %s)",
                    event_date,
                    interval_start,
                    interval_end,
                )

                start_naive = pendulum.parse(interval_start).replace(tzinfo=None)
                end_naive = pendulum.parse(interval_end).replace(tzinfo=None)

                where_clause = "timestamp >= '{}' AND timestamp < '{}'".format(
                    start_naive.format("YYYY-MM-DDTHH:mm:ss.SSS"),
                    end_naive.format("YYYY-MM-DDTHH:mm:ss.SSS"),
                )

                daily_row_count = 0
                daily_file_count = 0
                daily_bytes = 0

                offset = 0
                page_number = 0

                staged_objects = []

                while True:

                    params = {
                        "$where": where_clause,
                        "$select": "*, :id",
                        "$order": ":id ASC",
                        "$limit": page_size,
                        "$offset": offset,
                    }

                    logger.info(
                        "Requesting event_date=%s, offset=%s, limit=%s",
                        event_date,
                        offset,
                        page_size,
                    )

                    response = session.get(
                        source_url,
                        params=params,
                        timeout=tuple(CFG["source"]["request_timeout"]),
                    )

                    response.raise_for_status()

                    payload = response.json()

                    if not isinstance(payload, list):
                        raise RuntimeError(
                            "Unexpected Socrata response: " "expected a JSON array."
                        )

                    if not payload:
                        logger.info(
                            "No more records returned for event_date=%s.",
                            event_date,
                        )
                        break

                    if not all(isinstance(record, dict) for record in payload):
                        raise RuntimeError(
                            "Unexpected Socrata response: "
                            "every record must be a JSON object."
                        )

                    dataframe = pd.DataFrame.from_records(payload)

                    # Socrata returns counts as strings; convert to numeric for downstream processing.
                    dataframe["counts"] = pd.to_numeric(
                        dataframe["counts"], errors="raise"
                    )

                    if dataframe.empty:
                        break

                    parquet_buffer, parquet_bytes = dataframe_to_parquet_bytes(
                        dataframe, return_buffer=True
                    )

                    if not parquet_bytes:
                        raise RuntimeError(
                            "Parquet serialization produced an empty file."
                        )

                    parquet_sha256 = hashlib.sha256(parquet_bytes).hexdigest()

                    object_key = (
                        f"{staging_prefix}"
                        f"event_date={event_date}/"
                        f"part-{page_number:05d}.parquet"
                    )

                    s3.upload_fileobj(
                        Fileobj=parquet_buffer,
                        Bucket=staging_bucket,
                        Key=object_key,
                        ExtraArgs={
                            "ContentType": "application/vnd.apache.parquet",
                            "Metadata": {
                                "snapshot-id": snapshot_id,
                                "dataset-id": dataset_id,
                                "event-date": event_date,
                                "page-number": str(page_number),
                                "row-count": str(len(dataframe)),
                                "sha256": parquet_sha256,
                            },
                        },
                        Config=TransferConfig(
                            multipart_threshold=8 * 1024 * 1024,
                            multipart_chunksize=8 * 1024 * 1024,
                            max_concurrency=2,
                            use_threads=True,
                        ),
                    )

                    file_size = len(parquet_bytes)
                    row_count = len(dataframe)

                    staged_objects.append(
                        {
                            "key": object_key,
                            "event_date": event_date,
                            "page_number": page_number,
                            "row_count": row_count,
                            "size_bytes": file_size,
                            "sha256": parquet_sha256,
                        }
                    )

                    daily_row_count += row_count
                    daily_file_count += 1
                    daily_bytes += file_size

                    offset += len(payload)
                    page_number += 1

                    logger.info(
                        (
                            "Uploaded page %s for event_date=%s: "
                            "rows=%s, size_bytes=%s, sha256=%s"
                        ),
                        page_number - 1,
                        event_date,
                        row_count,
                        file_size,
                        parquet_sha256,
                    )

                    if len(payload) < page_size:
                        break

                daily_results.append(
                    {
                        "event_date": event_date,
                        "interval_start": interval_start,
                        "interval_end": interval_end,
                        "row_count": daily_row_count,
                        "file_count": daily_file_count,
                        "size_bytes": daily_bytes,
                        "staged_objects": staged_objects,
                    }
                )

                total_rows += daily_row_count
                total_files += daily_file_count
                total_bytes += daily_bytes

                logger.info(
                    ("Completed event_date=%s: " "rows=%s, files=%s, size_bytes=%s"),
                    event_date,
                    daily_row_count,
                    daily_file_count,
                    daily_bytes,
                )

        extraction_result = {
            "snapshot_id": snapshot_id,
            "snapshot_date": snapshot_date,
            "dataset_id": dataset_id,
            "is_noop": False,
            "watermark_before": extraction_plan["watermark_before"],
            "watermark_after": extraction_plan["watermark_after"],
            "window_start": extraction_plan["window_start"],
            "window_end": extraction_plan["window_end"],
            "total_intervals": len(intervals),
            "total_rows": total_rows,
            "total_files": total_files,
            "total_bytes": total_bytes,
            "staging_bucket": staging_bucket,
            "staging_prefix": staging_prefix,
            "daily_results": daily_results,
        }

        logger.info(
            ("Extraction completed: " "total_rows=%s, total_files=%s, total_bytes=%s"),
            total_rows,
            total_files,
            total_bytes,
        )

        return extraction_result

    @task(execution_timeout=timedelta(hours=2))
    def run_gx_validation(extraction_result: dict[str, Any]) -> dict[str, Any]:
        """
        Run the Great Expectations Spark validation job for the
        staged ingestion snapshot.

        - Skips validation for no-op extractions.
        - Calculates the staged-data fingerprint and uploads job parameters to MinIO.
        - Submits the Spark application through the spark-client container.
        - Waits for completion and fails on unsuccessful execution or timeout.

        Returns the job parameters URI, quality report URI, fingerprint,
        and event dates for the publication task.
        """

        snapshot_id = extraction_result["snapshot_id"]
        snapshot_date = extraction_result["snapshot_date"]
        dataset_id = extraction_result["dataset_id"]
        staging_bucket = extraction_result["staging_bucket"]
        staging_prefix = extraction_result["staging_prefix"]

        # The leading underscore marks the folder as metadata so every Spark
        # / Hadoop dataset reader (this app included) skips it.
        quality_prefix = f"{staging_prefix}_quality_job/"
        params_key = f"{quality_prefix}params.json"
        report_key = f"{quality_prefix}report.json"
        params_uri = f"s3a://{staging_bucket}/{params_key}"
        report_uri = f"s3a://{staging_bucket}/{report_key}"

        if extraction_result["is_noop"]:
            logger.info("Extraction was a no-op. Skipping GX validation.")
            return {
                "skipped": True,
                "snapshot_id": snapshot_id,
                "snapshot_date": snapshot_date,
                "report_uri": report_uri,
            }

        daily_results = extraction_result.get("daily_results") or []
        if not daily_results:
            raise AirflowFailException(
                "Extraction result has no daily_results; cannot build a GX job."
            )

        event_dates = [day["event_date"] for day in daily_results]

        logger.info(
            "Preparing GX validation: snapshot_id=%s event_dates=%d dates=%s",
            snapshot_id,
            len(event_dates),
            event_dates,
        )

        # Compute staged_data_sha256 (hash-of-hashes)
        # Deterministic fingerprint of the entire ingestion snapshot, so a
        # future publish task can prove the bytes GX validated are the bytes
        # that will be promoted to Bronze.
        entries: list[tuple[str, str]] = []
        for day in daily_results:
            for obj in day["staged_objects"]:
                entries.append((obj["key"], obj["sha256"]))
        entries.sort()

        digest = hashlib.sha256()
        for key, sha in entries:
            digest.update(key.encode("utf-8"))
            digest.update(sha.encode("utf-8"))
        staged_data_sha256 = digest.hexdigest()
        logger.info("staged_data_sha256=%s", staged_data_sha256)

        job_params = {
            "snapshot_id": snapshot_id,
            "snapshot_date": snapshot_date,
            "dataset_id": dataset_id,
            "staging_bucket": staging_bucket,
            "staging_prefix": staging_prefix,
            "window_start": extraction_result["window_start"],
            "window_end": extraction_result["window_end"],
            "event_dates": event_dates,
            "daily_results": daily_results,
            "staged_data_sha256": staged_data_sha256,
            "report_uri": report_uri,
        }

        s3 = get_s3_client()
        params_bytes = json.dumps(job_params, indent=2, default=str).encode("utf-8")
        s3.put_object(
            Bucket=staging_bucket,
            Key=params_key,
            Body=params_bytes,
            ContentType="application/json",
        )
        logger.info(
            "Uploaded GX job params: bucket=%s key=%s size=%d bytes",
            staging_bucket,
            params_key,
            len(params_bytes),
        )

        try:
            inspect = subprocess.run(
                ["docker", "inspect", "-f", "{{.State.Running}}", "spark-client"],
                capture_output=True,
                text=True,
                check=True,
                timeout=15,
            )
        except FileNotFoundError as exc:
            raise AirflowFailException(
                "Docker CLI not found inside the Airflow container. "
                "Verify that docker.io is installed and /var/run/docker.sock mounted."
            ) from exc
        except subprocess.CalledProcessError as exc:
            raise AirflowFailException(
                f"spark-client container is not reachable: {exc.stderr.strip()}"
            ) from exc

        if inspect.stdout.strip() != "true":
            raise AirflowFailException("spark-client container is not running.")

        spark_cmd = [
            "docker",
            "exec",
            "-e",
            f"JOB_PARAMS_URI={params_uri}",
            "spark-client",
            "/opt/spark/bin/spark-submit",
            "--master",
            "spark://spark-master:7077",
            "--deploy-mode",
            "client",
            "--name",
            f"GX_DQ_{snapshot_id}",
            "/opt/spark/work-dir/spark_jobs/bronze/gx_data_quality_app.py",
        ]
        logger.info("Executing: %s", shlex.join(spark_cmd))

        try:
            subprocess.run(
                spark_cmd,
                check=True,
                timeout=timedelta(minutes=110).total_seconds(),
            )
        except subprocess.CalledProcessError as exc:
            raise AirflowFailException(
                f"Spark GX job exited with code {exc.returncode}. "
                f"Report (if produced): {report_uri}"
            ) from exc
        except subprocess.TimeoutExpired as exc:
            raise AirflowFailException(
                f"Spark GX job exceeded 110 minutes. "
                f"Report (if produced): {report_uri}"
            ) from exc

        logger.info("Spark GX job completed successfully. Report: %s", report_uri)

        return {
            "skipped": False,
            "snapshot_id": snapshot_id,
            "snapshot_date": snapshot_date,
            "params_uri": params_uri,
            "report_uri": report_uri,
            "staged_data_sha256": staged_data_sha256,
            "event_dates": event_dates,
        }

    @task(execution_timeout=timedelta(hours=1), outlets=[COUNTS_BRONZE_ASSET])
    def publish_snapshot(
        extraction_result: dict[str, Any],
        gx_result: dict[str, Any],
    ):
        """
        Verify the GX quality report and publish an accepted snapshot
        to the Bronze layer.

        - Skips publication when extraction or validation was skipped.
        - Verifies the report fingerprint and quality disposition.
        - Copies staged Parquet objects to their Bronze paths.
        - Collects quarantine references and writes the publication manifest.

        The manifest acts as the commit marker and records the ingestion
        metadata and watermark used by subsequent runs.
        """

        bronze_bucket = CFG["storage"]["buckets"]["bronze"]
        bronze_dataset = CFG["storage"]["datasets"]["counts"]

        report_uri = gx_result["report_uri"]
        snapshot_id = extraction_result["snapshot_id"]
        snapshot_date = extraction_result["snapshot_date"]
        dataset_id = extraction_result["dataset_id"]

        if extraction_result.get("is_noop") or gx_result.get("skipped"):
            logger.info("Extraction/GX was a no-op. Skipping publish.")
            yield Metadata(
                COUNTS_BRONZE_ASSET,
                extra={
                    "published": False,
                    "skipped": True,
                    "is_noop": True,
                    "snapshot_id": snapshot_id,
                    "snapshot_date": snapshot_date,
                    "report_uri": report_uri,
                },
            )
            return

        _, _, remainder = report_uri.partition("s3a://")
        report_bucket, _, report_key = remainder.partition("/")

        s3 = get_s3_client()
        report_obj = get_s3_bytes(s3=s3, bucket=report_bucket, key=report_key)
        report = json.loads(report_obj)

        report_sha = report.get("staged_data_sha256")
        gx_sha = gx_result.get("staged_data_sha256")
        if report_sha != gx_sha:
            raise AirflowFailException(
                f"Staged data SHA256 mismatch between report ({report_sha}) "
                f"and GX result ({gx_sha}); refusing to publish."
            )

        overall_disposition = report.get("overall_disposition")
        if overall_disposition not in {
            "passed",
            "passed_with_info",
            "passed_with_schema_warning",
            "quarantined",
        }:
            raise AirflowFailException(
                f"Unexpected overall_disposition '{overall_disposition}' in "
                f"report {report_uri}. Refusing to publish."
            )

        staging_bucket = extraction_result["staging_bucket"]
        staging_prefix = extraction_result["staging_prefix"]

        bronze_prefix = (
            f"{bronze_dataset}/"
            f"ingestion_date={snapshot_date}/ingestion_id={snapshot_id}/"
        )

        logger.info(
            "Publishing snapshot_id=%s disposition=%s: s3://%s/%s -> s3://%s/%s",
            snapshot_id,
            overall_disposition,
            staging_bucket,
            staging_prefix,
            bronze_bucket,
            bronze_prefix,
        )

        paginator = s3.get_paginator("list_objects_v2")
        promoted_objects: list[dict[str, Any]] = []

        event_dates_in_report = list(report.get("event_dates", {}).keys())
        for event_date in event_dates_in_report:
            source_prefix = f"{staging_prefix}event_date={event_date}/"
            dest_prefix = f"{bronze_prefix}event_date={event_date}/"

            logger.info(
                "Copying event_date=%s: %s -> %s",
                event_date,
                source_prefix,
                dest_prefix,
            )

            copied_for_day = 0
            for page in paginator.paginate(Bucket=staging_bucket, Prefix=source_prefix):
                for obj in page.get("Contents", []):
                    src_key = obj["Key"]

                    if src_key.endswith("/"):
                        continue

                    relative = src_key[len(source_prefix) :]
                    dst_key = f"{dest_prefix}{relative}"

                    s3.copy_object(
                        CopySource={"Bucket": staging_bucket, "Key": src_key},
                        Bucket=bronze_bucket,
                        Key=dst_key,
                        MetadataDirective="COPY",
                    )

                    promoted_objects.append(
                        {
                            "event_date": event_date,
                            "source": f"s3://{staging_bucket}/{src_key}",
                            "dest": f"s3://{bronze_bucket}/{dst_key}",
                            "size_bytes": obj["Size"],
                        }
                    )
                    copied_for_day += 1

            logger.info(
                "event_date=%s copied: %d object(s)", event_date, copied_for_day
            )

        logger.info(
            "Total promoted: %d object(s) across %d event_date(s)",
            len(promoted_objects),
            len(event_dates_in_report),
        )

        quarantine_references: list[dict[str, Any]] = []
        for event_date, ed_report in report.get("event_dates", {}).items():
            q = ed_report.get("quarantine")
            if q:
                quarantine_references.append(
                    {
                        "event_date": event_date,
                        "bucket": q["bucket"],
                        "key": q["key"],
                        "row_count": q["row_count"],
                        "rule_ids": q["rule_ids"],
                        "sha256": q["sha256"],
                    }
                )

        # Assemble manifest
        # Critical: extraction emits watermark_before as "" (empty string) on
        # initial load (Airflow XCom bug #55062 workaround). get_latest_committed_manifest
        # does `if watermark_before_value is not None: parse_aware_datetime(...)`
        # — an empty string would raise. Normalize "" to None.
        watermark_before = extraction_result.get("watermark_before") or None
        watermark_after = extraction_result["window_end"]

        manifest = {
            "publication_status": "committed",  # required by discovery
            "snapshot_id": snapshot_id,
            "snapshot_date": snapshot_date,
            "dataset_id": dataset_id,
            "ingestion_id": snapshot_id,  # same value in this pipeline
            "event_dates": sorted(event_dates_in_report),
            "watermark_before": watermark_before,
            "watermark_after": watermark_after,
            "staged_data_sha256": report_sha,
            "report_uri": report_uri,
            "overall_disposition": overall_disposition,
            "maximum_severity": report.get("maximum_severity"),
            "quarantine_references": quarantine_references,
            "promoted_object_count": len(promoted_objects),
            "bronze_bucket": bronze_bucket,
            "bronze_prefix": bronze_prefix,
            "published_at": pendulum.now(TIMEZONE).to_iso8601_string(),
        }

        manifest_key = f"{bronze_prefix}_quality_job/manifest.json"
        try:
            s3.put_object(
                Bucket=bronze_bucket,
                Key=manifest_key,
                Body=json.dumps(manifest, indent=2, default=str).encode("utf-8"),
                ContentType="application/json",
            )
        except Exception as exc:
            raise AirflowFailException(
                f"Failed to write manifest s3://{bronze_bucket}/{manifest_key}: "
                f"{exc!r}"
            ) from exc

        manifest_uri = f"s3://{bronze_bucket}/{manifest_key}"
        logger.info("Manifest committed: %s", manifest_uri)

        yield Metadata(
            COUNTS_BRONZE_ASSET,
            extra={
                "published": True,
                "skipped": False,
                "is_noop": False,
                "snapshot_id": snapshot_id,
                "snapshot_date": snapshot_date,
                "report_uri": report_uri,
            },
        )

    identity = check_api()

    extraction_plan = determine_extraction_window(identity)

    extraction_result = extract_incremental_data(extraction_plan)

    gx_result = run_gx_validation(extraction_result)

    publish_snapshot(extraction_result, gx_result)


bicycle_pedestrian_counts()
