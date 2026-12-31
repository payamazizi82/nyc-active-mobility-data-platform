"""
Bronze ingestion DAG for the NYC Bicycle and Pedestrian Count Sensors dataset.

Source:
    https://data.cityofnewyork.us/resource/6up2-gnw8.json (Socrata API)

Dataset ID:
    6up2-gnw8

Purpose:
    Retrieve the complete sensor metadata snapshot, validate its quality,
    detect changes against the previous committed snapshot, and publish
    the resulting artifacts to the Bronze layer.

Schedule:
    Daily at 00:00 according to the configured timetable timezone.
    One active run at a time; catch-up is disabled.

Workflow:
    check_api
        -> extract_snapshot
        -> gx_quality_gate
            -> validate_snapshot
            -> route_snapshot
        -> detect_changes
        -> publish_snapshot

Extraction:
    - Retrieves the complete dataset using Socrata API pagination,
      ordered by sensor ID and counter ID.
    - Converts latitude and longitude fields to numeric values.
    - Serializes the records into a Parquet snapshot and rejects empty results.
    - Writes the raw snapshot to MinIO staging and calculates its SHA-256 checksum.

Data quality (Great Expectations):
    - Validates the staged snapshot using the configured
      bronze_sensor_snapshot_checkpoint.
    - Persists validation results and updates the corresponding Data Docs.
    - Collects failed expectations, including severity, rule ID,
      unexpected count, exception details, and unexpected index query.

Quality routing:
    - critical: The DAG run fails and the snapshot is not published.
    - warning: Offending records are copied to quarantine; the original
      raw snapshot remains unchanged.
    - info: Failures are recorded and logged; the snapshot can proceed.
    - Unrecognized severity values or warning failures that cannot be
      reliably traced to records cause the run to fail.

Change detection:
    - Compares the current snapshot with the previous committed snapshot,
      verifying both checksums before comparison.
    - Identifies added, updated, removed, and unchanged records using
      the sensor snapshot index.
    - Produces a change report containing change counts and record IDs.
    - The staged Parquet snapshot remains unchanged throughout processing.

Storage layout:
    staging     Working area for the raw snapshot, quality report,
                and change report.
    quarantine  Copies of records failing warning-level expectations.
    bronze      Published snapshot, quality report, change report,
                and commit manifest.

Publication and integrity:
    - Verifies staged artifacts and the optional quarantine artifact
      before publication.
    - Publishes the original raw snapshot without modifying its records.
    - Uses immutable publication logic: identical existing content is
      accepted, while conflicting content is rejected.
    - Reads published artifacts back and verifies their SHA-256 checksums.
    - Writes the manifest last, after the other publication steps succeed.
    - The manifest acts as the commit marker; snapshots without a
      successfully written manifest are not considered committed.
    - Matching existing manifests support idempotent retries, while
      conflicting manifests are rejected.

Inter-task communication:
    XCom carries metadata, object locations, checksums, validation results,
    and change summaries rather than the actual dataset.
"""

from __future__ import annotations

import io
import json
import hashlib
import logging
from datetime import timedelta
from typing import Any

from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.exceptions import AirflowFailException
from botocore.exceptions import ClientError

import great_expectations as gx
import pandas as pd
import pendulum

from airflow.sdk import Asset, dag, task, get_current_context, task_group

from utils.http import make_http_session
from utils.s3 import (
    dataframe_to_parquet_bytes,
    get_s3_client,
    get_s3_bytes,
    object_key,
    publish_immutable_object,
)
from utils.snapshot import (
    get_snapshot_identity,
    flag_snapshot_bad_rows,
    find_previous_committed_snapshot,
    index_snapshot,
)
from utils.config import load_config

CFG = load_config()

logger = logging.getLogger(__name__)

COUNTS_CONFIG = CFG["source"]["counts"]
TIMEZONE = COUNTS_CONFIG.get("event_timezone", "America/New_York")

SENSOR_BRONZE_ASSET = Asset("bronze_sensor_published")


@dag(
    dag_id="bicycle_pedestrian_sensors",
    description=("Ingest, validate, and publish immutable NYC sensors snapshots."),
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
        "sensors_data",
        "bronze",
        "socrata",
        "minio",
        "great-expectations",
    ],
)
def bicycle_pedestrian_sensors():

    @task
    def check_api(**context) -> dict[str, Any]:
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
            CFG["source"]["sensor"]["dataset_id"],
        )

        with make_http_session() as session:
            response = session.get(
                CFG["source"]["sensor"]["url"],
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
    def extract_snapshot(
        identity: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Retrieve all sensor records and write a staged Parquet object.

        XCom contains only metadata and object keys, not the dataset.
        """
        s3 = get_s3_client()

        snapshot_id = identity["snapshot_id"]
        dataset_id = CFG["source"]["sensor"]["dataset_id"]

        manifest_bucket, manifest_key = object_key(
            layer="bronze",
            dataset="sensors",
            snapshot_id=snapshot_id,
            file_name="manifest",
            file_format="json",
        )

        try:
            manifest_bytes = get_s3_bytes(s3, manifest_bucket, manifest_key)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") not in {
                "404",
                "NoSuchKey",
                "NotFound",
            }:
                raise AirflowFailException(
                    "Failed to check the current snapshot manifest: "
                    f"s3://{manifest_bucket}/{manifest_key}. "
                    f"Error: {exc!r}"
                )

        else:
            manifest = json.loads(manifest_bytes.decode("utf-8"))

            if not isinstance(manifest, dict):
                raise ValueError("Manifest is not a JSON object.")

            if manifest.get("dataset_id") != dataset_id:
                raise ValueError(
                    f"Manifest dataset_id mismatch: expected {dataset_id}, "
                    f"found {manifest.get('dataset_id')}"
                )

            if manifest.get("snapshot_id") != snapshot_id:
                raise ValueError(
                    f"Manifest snapshot_id mismatch: expected {snapshot_id}, "
                    f"found {manifest.get('snapshot_id')}"
                )

            logger.info(
                "Snapshot %s has already been committed. "
                "Skipping extraction, validation, and publication.",
                snapshot_id,
            )

            return {
                "snapshot_id": snapshot_id,
                "dataset_id": dataset_id,
                "is_noop": True,
                "skipped": True,
            }

        staging_bucket, sensor_data_staging_key = object_key(
            layer="bronze", dataset="sensors", snapshot_id=snapshot_id, staging=True
        )

        records = []
        offset = 0

        with make_http_session() as session:

            while True:
                response = session.get(
                    CFG["source"]["sensor"]["url"],
                    params={
                        "$limit": CFG["source"]["sensor"]["page_size"],
                        "$select": "*, :id",
                        "$offset": offset,
                        "$order": "id ASC, counters_id ASC",
                    },
                    timeout=tuple(CFG["source"]["request_timeout"]),
                )

                response.raise_for_status()

                batch = response.json()

                if not isinstance(batch, list):
                    raise ValueError("Unexpected API response during extraction.")

                records.extend(batch)

                logger.info(
                    "Fetched %s records at offset %s",
                    len(batch),
                    offset,
                )

                if len(batch) < int(CFG["source"]["sensor"]["page_size"]):
                    break

                offset += len(batch)

        if not records:
            raise ValueError(
                "The sensor snapshot is empty. "
                "Refusing to publish an empty snapshot."
            )

        df = pd.DataFrame.from_records(records)

        df["lat"] = pd.to_numeric(df["lat"], errors="coerce").astype("float64")
        df["lon"] = pd.to_numeric(df["lon"], errors="coerce").astype("float64")

        parquet_bytes = dataframe_to_parquet_bytes(df)

        parquet_bytes_checksum = hashlib.sha256(parquet_bytes).hexdigest()

        s3.put_object(
            Bucket=staging_bucket,
            Key=sensor_data_staging_key,
            Body=parquet_bytes,
            ContentType="application/vnd.apache.parquet",  # system metadata
            Metadata={  # user-defined metadata
                "snapshot-id": snapshot_id,
                "dataset-id": CFG["source"]["sensor"]["dataset_id"],
                "sha256": parquet_bytes_checksum,
            },
        )

        logger.info(
            "Staged %s records at s3://%s/%s",
            len(df),
            staging_bucket,
            sensor_data_staging_key,
        )

        return {
            **identity,
            "sensor_data_staging_key": sensor_data_staging_key,
            "staging_bucket": staging_bucket,
            "staged_data_row_count": len(df),
            "columns": list(df.columns),
            "staged_data_sha256": parquet_bytes_checksum,
            "extracted_at": pendulum.now(TIMEZONE).to_iso8601_string(),
            "is_noop": False,
            "skipped": False,
        }

    @task_group
    def gx_quality_gate(extraction: dict[str, Any]):
        """
        Validate the staged snapshot with Great Expectations, then route it
        by failure severity (pass, pass with info, or quarantine bad rows).
        Critical failures stop the run.
        """

        @task
        def validate_snapshot(extraction: dict[str, Any]):
            """
            Run the GX checkpoint and collect failures by severity.

            GX persists the validation results and updates Data Docs.
            The original staged Parquet remains untouched.
            """

            snapshot_id = extraction["snapshot_id"]

            if extraction["is_noop"] or extraction["skipped"]:
                return {"snapshot_id": snapshot_id, "skipped": True, "is_noop": True}

            staging_bucket = extraction["staging_bucket"]
            sensor_data_staging_key = extraction["sensor_data_staging_key"]

            staged_data_sha256 = extraction["staged_data_sha256"]

            s3 = get_s3_client()

            parquet_bytes = get_s3_bytes(s3, staging_bucket, sensor_data_staging_key)
            parquet_bytes_checksum = hashlib.sha256(parquet_bytes).hexdigest()

            if parquet_bytes_checksum != staged_data_sha256:
                raise AirflowFailException(
                    f"Staged Parquet checksum mismatch for snapshot " f"{snapshot_id}."
                )

            df = pd.read_parquet(io.BytesIO(parquet_bytes))

            logger.info(
                "Starting GX validation for snapshot %s (%s rows).",
                snapshot_id,
                len(df),
            )

            context = gx.get_context(
                context_root_dir=CFG["gx"]["context_root"]["airflow"]
            )
            checkpoint = context.checkpoints.get("bronze_sensor_snapshot_checkpoint")

            checkpoint_result = checkpoint.run(
                batch_parameters={
                    "dataframe": df,
                }
            )

            validation_result = list(checkpoint_result.run_results.values())[0]

            failed_expectations = []

            for every_expectation_result in validation_result.results:

                if every_expectation_result.success:
                    continue

                every_expect_result_dict = every_expectation_result.to_json_dict()

                # fmt: off
                failed_expectations.append(
                    {
                        "expectation_type": every_expect_result_dict["expectation_config"]["type"],
                        "description": every_expect_result_dict["expectation_config"]["meta"]["description"],
                        "severity": every_expect_result_dict["expectation_config"]["severity"],
                        "rule_id": every_expect_result_dict["expectation_config"]["meta"]["rule_id"],
                        "unexpected_count": every_expect_result_dict["result"].get("unexpected_count", None),
                        "exception_info": every_expect_result_dict.get("exception_info"),
                        "unexpected_index_query": every_expect_result_dict["result"].get("unexpected_index_query", None),
                    }
                )
                # fmt: on

            maximum_severity = validation_result.get_max_severity_failure()

            maximum_severity = getattr(
                maximum_severity,
                "value",
                maximum_severity,
            )

            if maximum_severity is not None:
                maximum_severity = str(maximum_severity).lower()

            if validation_result.success:

                logger.info(
                    "All GX validations passed successfully for snapshot %s.",
                    snapshot_id,
                )

            else:

                log_fn = {
                    "critical": logger.error,
                    "warning": logger.warning,
                    "info": logger.info,
                }

                for failure in failed_expectations:

                    message = (
                        "GX expectation failed: "
                        f"expectation_type={failure['expectation_type']}, "
                        f"description={failure['description']}, "
                        f"severity={failure['severity']}, "
                        f"rule_id={failure['rule_id']}, "
                        f"unexpected_count={failure['unexpected_count']}, "
                        f"exception_info={failure['exception_info']}, "
                        f"unexpected_index_query={failure['unexpected_index_query']}"
                    )

                    log = log_fn.get(failure["severity"])

                    if log is None:
                        logger.warning(
                            "GX expectation returned an unrecognized severity %r: %s",
                            failure["severity"],
                            message,
                        )
                    else:
                        log(message)

            quality_report = {
                "snapshot_id": snapshot_id,
                "validation_success": validation_result.success,
                "maximum_severity": maximum_severity,
                "failed_expectations": failed_expectations,
                "staged_data_sha256": staged_data_sha256,
            }

            staging_bucket, quality_report_staging_key = object_key(
                staging=True,
                layer="bronze",
                dataset="sensors",
                snapshot_id=snapshot_id,
                file_name="quality_report",
                file_format="json",
            )

            quality_report_bytes = json.dumps(quality_report, default=str).encode("utf-8") # fmt: skip
            quality_report_checksum = hashlib.sha256(quality_report_bytes).hexdigest()

            s3.put_object(
                Bucket=staging_bucket,
                Key=quality_report_staging_key,
                Body=quality_report_bytes,
                ContentType="application/json",
                Metadata={
                    "snapshot-id": snapshot_id,
                    "dataset-id": CFG["source"]["sensor"]["dataset_id"],
                    "sha256": quality_report_checksum,
                },
            )

            if maximum_severity == "critical":

                raise AirflowFailException(
                    "GX validation failed with Critical severity."
                    f"Snapshot ID: {extraction['snapshot_id']}"
                )

            return {
                **extraction,
                "validation_success": validation_result.success,
                "failed_expectations": failed_expectations,
                "quality_report_sha256": quality_report_checksum,
                "quality_report_key": quality_report_staging_key,
                "is_noop": False,
                "skipped": False,
            }

        @task
        def route_snapshot(extraction: dict[str, Any]) -> dict[str, Any]:
            """
            Route a validated snapshot based on the severity of its GX failures.
            Clean or info-only snapshots pass straight through, while warning-level
            failures are traced back to their rows and written to a quarantine
            Parquet file.

            The staged snapshot is never modified and we only make copy of those bad rows
            which will be quarantined in quaratine bucket.

            If any warning rule cannot be traced to rows,
            the task fails rather than publishing unquarantined bad data.
            """

            snapshot_id = extraction["snapshot_id"]

            if extraction["is_noop"] or extraction["skipped"]:
                return {"snapshot_id": snapshot_id, "skipped": True, "is_noop": True}

            output = {
                **extraction,
                "disposition": None,
                "sensors_data_quarantine_key": None,
                "quarantined_row_count": 0,
                "quarantine_rule_ids": [],
                "info_failure_count": 0,
                "info_failure_rule_ids": [],
                "quarantine_bucket": None,
                "quarantined_data_sha256": None,
            }

            failed = extraction["failed_expectations"]
            staging_bucket = extraction["staging_bucket"]
            sensor_data_staging_key = extraction["sensor_data_staging_key"]

            if extraction["validation_success"]:
                logger.info(
                    "Snapshot %s passed all GX checks; routing to load.",
                    snapshot_id,
                )

                return {
                    **output,
                    "disposition": "passed",
                }

            if not failed:
                raise AirflowFailException(
                    f"Snapshot {snapshot_id}: validation failed but no failed expectations were recorded."
                )

            for f in failed:
                severity = f.get("severity")

                if severity not in {"critical", "warning", "info"}:
                    rule_id = f.get("rule_id", "UNKNOWN_ID")

                    logger.error(
                        "Snapshot %s has unrecognized severity %r in rule_id %s; "
                        "failing the task because it cannot be routed safely.",
                        snapshot_id,
                        severity,
                        rule_id,
                    )

                    raise AirflowFailException(
                        f"Snapshot {snapshot_id} failed: Invalid severity '{severity}' in rule {rule_id}."
                    )

            present = {f["severity"] for f in failed}

            # Defensive — 3-1 raises on critical before we get here.
            if "critical" in present:
                raise AirflowFailException(
                    f"Critical GX failure reached routing for snapshot {snapshot_id}."
                )

            info_failures = [f for f in failed if f["severity"] == "info"]
            info_rule_ids = [f["rule_id"] for f in info_failures]

            if "info" in present:

                logger.info(
                    "Snapshot %s has %d info-level GX failure(s); rule_ids=%s",
                    snapshot_id,
                    len(info_failures),
                    info_rule_ids,
                )

            output = {
                **output,
                "info_failure_count": len(info_failures),
                "info_failure_rule_ids": info_rule_ids,
            }

            # warning path
            warning_failures = [f for f in failed if f["severity"] == "warning"]
            if not warning_failures:
                return {
                    **output,
                    "disposition": "passed_with_info",
                }

            s3 = get_s3_client()

            staged_object = s3.get_object(
                Bucket=staging_bucket,
                Key=sensor_data_staging_key,
            )
            parquet_bytes = staged_object["Body"].read()
            parquet_bytes_checksum = hashlib.sha256(parquet_bytes).hexdigest()

            if parquet_bytes_checksum != extraction["staged_data_sha256"]:
                raise AirflowFailException(
                    f"Staged Parquet checksum mismatch during routing for "
                    f"snapshot {snapshot_id}."
                )

            df = pd.read_parquet(io.BytesIO(parquet_bytes))

            bad_mask = pd.Series(False, index=df.index)
            reasons_per_row: dict[Any, set[str]] = {}
            query_failures: list[str] = []
            skipped_no_query: list[str] = []
            query_empty_result: list[str] = []

            for failure in warning_failures:
                rule_id = failure["rule_id"]
                query = failure.get("unexpected_index_query")

                if not query:
                    logger.warning(
                        "Warning rule %s on snapshot %s has no "
                        "unexpected_index_query; its rows cannot be quarantined.",
                        rule_id,
                        snapshot_id,
                    )
                    skipped_no_query.append(rule_id)
                    continue

                try:
                    flagged = flag_snapshot_bad_rows(df, query)
                except Exception:
                    logger.exception(
                        "Failed to evaluate unexpected_index_query for rule %s "
                        "on snapshot %s; rows from this rule will not be quarantined.",
                        rule_id,
                        snapshot_id,
                    )
                    query_failures.append(rule_id)
                    continue

                if flagged.empty:
                    logger.warning(
                        "Warning rule %s on snapshot %s matched zero rows; "
                        "nothing to quarantine from this rule.",
                        rule_id,
                        snapshot_id,
                    )
                    query_empty_result.append(rule_id)
                    continue

                bad_mask.loc[flagged.index] = True

                for idx in flagged.index:
                    reasons_per_row.setdefault(idx, set()).add(rule_id)

            if skipped_no_query or query_failures or query_empty_result:

                raise AirflowFailException(
                    f"Snapshot {snapshot_id}: warning-level failures could not be fully "
                    f"traced to rows, so nothing was quarantined and the snapshot was not "
                    f"routed. The staged data is unchanged. "
                    f"query_failures={query_failures}, "
                    f"skipped_no_query={skipped_no_query}, "
                    f"query_empty_result={query_empty_result}"
                )

            quarantined = df.loc[bad_mask].copy()

            quarantined["_quarantine_reason"] = quarantined.index.map(
                lambda i: ",".join(sorted(reasons_per_row[i]))
            )

            idx_name = df.index.name or "index"
            quarantined = quarantined.reset_index().rename(
                columns={idx_name: "_original_index"}
            )

            quarantine_bucket, sensors_data_quarantine_key = object_key(
                quarantine=True,
                layer="bronze",
                dataset="sensors",
                snapshot_id=snapshot_id,
                file_name="sensors_bad_records",
            )

            parquet_quarantined = dataframe_to_parquet_bytes(quarantined)
            parquet_quarantined_checksum = hashlib.sha256(
                parquet_quarantined
            ).hexdigest()

            s3.put_object(
                Bucket=quarantine_bucket,
                Key=sensors_data_quarantine_key,
                Body=parquet_quarantined,
                ContentType="application/vnd.apache.parquet",
                Metadata={
                    "snapshot-id": snapshot_id,
                    "dataset-id": CFG["source"]["sensor"]["dataset_id"],
                    "sha256": parquet_quarantined_checksum,
                },
            )

            logger.warning(
                "Snapshot %s: quarantined %d row(s) to s3://%s/%s. "
                "The original staged snapshot remains unchanged.",
                snapshot_id,
                len(quarantined),
                quarantine_bucket,
                sensors_data_quarantine_key,
            )

            disposition = "quarantined"

            return {
                **output,
                "disposition": disposition,
                "quarantine_bucket": quarantine_bucket,
                "sensors_data_quarantine_key": sensors_data_quarantine_key,
                "quarantined_row_count": len(quarantined),
                "quarantine_rule_ids": sorted({r for rules in reasons_per_row.values() for r in rules}), # fmt: skip
                "quarantined_data_sha256": parquet_quarantined_checksum,
                "is_noop": False,
                "skipped": False,
            }

        return route_snapshot(validate_snapshot(extraction))

    @task
    def detect_changes(extraction: dict[str, Any]) -> dict[str, Any]:
        """
        Compare the current staged raw snapshot with the previous committed
        raw snapshot.

        The original staged Parquet is the source of truth. No records are
        removed or modified during change detection.
        """

        snapshot_id = extraction["snapshot_id"]

        if extraction["is_noop"] or extraction["skipped"]:
            return {"snapshot_id": snapshot_id, "skipped": True, "is_noop": True}

        s3 = get_s3_client()

        staging_bucket = extraction["staging_bucket"]
        sensor_data_staging_key = extraction["sensor_data_staging_key"]

        staged_data_bytes = get_s3_bytes(
            s3,
            staging_bucket,
            sensor_data_staging_key,
        )

        staged_data_checksum = hashlib.sha256(staged_data_bytes).hexdigest()

        if staged_data_checksum != extraction["staged_data_sha256"]:
            raise AirflowFailException(
                f"Current staged Parquet checksum mismatch for snapshot {snapshot_id}."
            )

        current_df = pd.read_parquet(io.BytesIO(staged_data_bytes))

        if len(current_df) != extraction["staged_data_row_count"]:
            raise AirflowFailException(
                f"Current snapshot row-count mismatch for snapshot {snapshot_id}. "
                f"Expected={extraction['staged_data_row_count']}, actual={len(current_df)}."
            )

        current_index = index_snapshot(current_df)

        previous_snapshot = find_previous_committed_snapshot(
            s3,
            snapshot_id,
        )

        if previous_snapshot is None:

            logger.info(
                "Snapshot %s is the first committed-candidate snapshot."
                "All %d records will be classified as added.",
                snapshot_id,
                len(current_index),
            )

            added_ids = list(current_index)
            updated_ids = []
            removed_ids = []
            unchanged_ids = []

            previous_snapshot_id = None

        else:

            previous_snapshot_id = previous_snapshot["snapshot_id"]

            previous_bucket = previous_snapshot["snapshot"]["bucket"]
            previous_key = previous_snapshot["snapshot"]["key"]
            previous_checksum = previous_snapshot["snapshot"]["sha256"]

            logger.info(
                "Comparing snapshot %s against previous committed snapshot %s.",
                snapshot_id,
                previous_snapshot_id,
            )

            previous_bytes = get_s3_bytes(
                s3,
                previous_bucket,
                previous_key,
            )

            actual_previous_checksum = hashlib.sha256(previous_bytes).hexdigest()

            if actual_previous_checksum != previous_checksum:
                raise AirflowFailException(
                    f"Previous committed snapshot checksum mismatch. "
                    f"Snapshot ID: {previous_snapshot_id}"
                )

            previous_df = pd.read_parquet(io.BytesIO(previous_bytes))
            previous_index = index_snapshot(previous_df)

            if len(current_index) == len(set(current_index)) and len(previous_index) == len(set(previous_index)): # fmt: skip
                current_ids = set(current_index)
                previous_ids = set(previous_index)

            added_ids = list(current_ids - previous_ids)
            removed_ids = list(previous_ids - current_ids)

            common_ids = current_ids & previous_ids

            updated_ids = [
                sensor_id
                for sensor_id in common_ids
                if current_index[sensor_id] != previous_index[sensor_id]
            ]

            unchanged_ids = [
                sensor_id
                for sensor_id in common_ids
                if current_index[sensor_id] == previous_index[sensor_id]
            ]

        added_count = len(added_ids)
        updated_count = len(updated_ids)
        removed_count = len(removed_ids)
        unchanged_count = len(unchanged_ids)

        quality_disposition = extraction["disposition"]

        change_report = {
            "snapshot_id": snapshot_id,
            "previous_snapshot_id": previous_snapshot_id,
            "detected_at": pendulum.now(TIMEZONE).to_iso8601_string(),
            "dataset_id": CFG["source"]["sensor"]["dataset_id"],
            "current_snapshot": {
                "bucket": staging_bucket,
                "key": sensor_data_staging_key,
                "sha256": staged_data_checksum,
                "row_count": len(current_df),
            },
            "change_summary": {
                "added_count": added_count,
                "updated_count": updated_count,
                "removed_count": removed_count,
                "unchanged_count": unchanged_count,
                "current_record_count": len(current_index),
                "previous_record_count": (
                    None if previous_snapshot is None else len(previous_index)
                ),
            },
            "quality": {
                "disposition": quality_disposition,
                "validation_success": extraction["validation_success"],
                "failed_expectations": extraction["failed_expectations"],
                "quarantined_row_count": extraction["quarantined_row_count"],
                "quarantine_rule_ids": extraction["quarantine_rule_ids"],
            },
            # Record IDs make the report useful for auditing and debugging.
            "changes": {
                "added_ids": sorted(added_ids, key=str),
                "updated_ids": sorted(updated_ids, key=str),
                "removed_ids": sorted(removed_ids, key=str),
                "unchanged_ids": sorted(unchanged_ids, key=str),
            },
        }

        change_report_bucket, change_report_staging_key = object_key(
            staging=True,
            layer="bronze",
            dataset="sensors",
            snapshot_id=snapshot_id,
            file_name="change_report",
            file_format="json",
        )

        change_report_bytes = json.dumps(
            change_report,
            default=str,
            indent=2,
        ).encode("utf-8")

        change_report_checksum = hashlib.sha256(change_report_bytes).hexdigest()

        s3.put_object(
            Bucket=change_report_bucket,
            Key=change_report_staging_key,
            Body=change_report_bytes,
            ContentType="application/json",
            Metadata={
                "snapshot-id": snapshot_id,
                "dataset-id": CFG["source"]["sensor"]["dataset_id"],
                "sha256": change_report_checksum,
            },
        )

        logger.info(
            "Change detection completed for snapshot %s. "
            "Added=%d, updated=%d, removed=%d, unchanged=%d. "
            "Quality disposition=%s.",
            snapshot_id,
            added_count,
            updated_count,
            removed_count,
            unchanged_count,
            quality_disposition,
        )

        return {
            **extraction,
            # Airflow bug #55062 (fixed in 3.1.0 via PR #55080): 3.0.x fails to push
            # None as an XCom value, causing a 422 error. Upgrading the Airflow image fixed it.
            "previous_snapshot_id": previous_snapshot_id or "",
            "added_count": added_count,
            "updated_count": updated_count,
            "removed_count": removed_count,
            "unchanged_count": unchanged_count,
            "change_report_bucket": change_report_bucket,
            "change_report_staging_key": change_report_staging_key,
            "change_report_sha256": change_report_checksum,
            "quality_disposition": quality_disposition,
            "is_noop": False,
            "skipped": False,
        }

    @task(outlets=[SENSOR_BRONZE_ASSET])
    def publish_snapshot(changes: dict[str, Any]) -> dict[str, Any]:
        """
        Publish the original raw snapshot and its associated artifacts.

        Publication is immutable and idempotent:
        - Existing objects with matching content are accepted.
        - Existing objects with different content are never overwritten.
        - The manifest is written last and marks the snapshot as committed.
        """

        s3 = get_s3_client()

        snapshot_id = changes["snapshot_id"]

        if changes["is_noop"] or changes["skipped"]:
            return {"snapshot_id": snapshot_id, "is_noop": True, "skipped": True}

        dataset_id = CFG["source"]["sensor"]["dataset_id"]

        staging_bucket = changes["staging_bucket"]
        sensor_data_staging_key = changes["sensor_data_staging_key"]

        staged_data_checksum = changes["staged_data_sha256"]

        # 1. Verify the original staged raw snapshot

        staged_data_bytes = get_s3_bytes(
            s3,
            staging_bucket,
            sensor_data_staging_key,
        )

        data_checksum = hashlib.sha256(staged_data_bytes).hexdigest()

        if data_checksum != staged_data_checksum:
            raise AirflowFailException(
                f"Raw staged Parquet checksum mismatch before publication. "
                f"Snapshot ID: {snapshot_id}"
            )

        staged_data_df = pd.read_parquet(io.BytesIO(staged_data_bytes))

        if len(staged_data_df) != changes["staged_data_row_count"]:
            raise AirflowFailException(
                f"Raw staged Parquet row-count mismatch before publication. "
                f"Snapshot ID: {snapshot_id}. "
                f"Expected={changes['staged_data_row_count']}, actual={len(staged_data_df)}."
            )

        bronze_bucket, bronze_snapshot_key = object_key(
            layer="bronze",
            dataset="sensors",
            snapshot_id=snapshot_id,
        )

        # 2. Verify the quality report

        quality_report_key = changes["quality_report_key"]

        quality_report_bytes = get_s3_bytes(
            s3,
            staging_bucket,
            quality_report_key,
        )

        quality_report_checksum = hashlib.sha256(quality_report_bytes).hexdigest()

        if quality_report_checksum != changes["quality_report_sha256"]:
            raise AirflowFailException(
                f"Quality report checksum mismatch for snapshot {snapshot_id}."
            )

        quality_report = json.loads(quality_report_bytes.decode("utf-8"))

        if quality_report["snapshot_id"] != snapshot_id:
            raise AirflowFailException(
                f"Quality report belongs to a different snapshot. "
                f"Expected={snapshot_id}, "
                f"actual={quality_report['snapshot_id']}."
            )

        if quality_report["staged_data_sha256"] != staged_data_checksum:
            raise AirflowFailException(
                f"Quality report raw Json checksum does not match "
                f"the staged checksum snapshot {snapshot_id}."
            )

        bronze_quality_bucket, bronze_quality_key = object_key(
            layer="bronze",
            dataset="sensors",
            snapshot_id=snapshot_id,
            file_name="quality_report",
            file_format="json",
        )

        # 3. Verify the change report

        change_report_bytes = get_s3_bytes(
            s3,
            changes["change_report_bucket"],
            changes["change_report_staging_key"],
        )

        change_report_checksum = hashlib.sha256(change_report_bytes).hexdigest()

        if change_report_checksum != changes["change_report_sha256"]:
            raise AirflowFailException(
                f"Change report checksum mismatch for snapshot {snapshot_id}."
            )

        change_report = json.loads(change_report_bytes.decode("utf-8"))

        if change_report["snapshot_id"] != snapshot_id:
            raise AirflowFailException(
                f"Change report belongs to a different snapshot. "
                f"Expected={snapshot_id}, "
                f"actual={change_report['snapshot_id']}."
            )

        if change_report["current_snapshot"]["sha256"] != staged_data_checksum:
            raise AirflowFailException(
                f"Change report raw Json checksum does not match "
                f"the staged checksum snapshot {snapshot_id}."
            )

        bronze_change_bucket, bronze_change_key = object_key(
            layer="bronze",
            dataset="sensors",
            snapshot_id=snapshot_id,
            file_name="change_report",
            file_format="json",
        )

        # 4. Verify quarantine artifact, if one exists

        quarantine_reference = None

        if changes["quarantined_row_count"] > 0:

            quarantine_bucket = changes["quarantine_bucket"]
            quarantine_key = changes["sensors_data_quarantine_key"]

            if not quarantine_bucket or not quarantine_key:
                raise AirflowFailException(
                    f"Snapshot {snapshot_id} reports quarantined rows "
                    "but has no quarantine object location."
                )

            quarantine_bytes = get_s3_bytes(
                s3,
                quarantine_bucket,
                quarantine_key,
            )

            quarantine_checksum = hashlib.sha256(quarantine_bytes).hexdigest()

            if quarantine_checksum != changes["quarantined_data_sha256"]:
                raise AirflowFailException(
                    f"Quarantine Parquet checksum mismatch for snapshot "
                    f"{snapshot_id}."
                )

            quarantine_df = pd.read_parquet(io.BytesIO(quarantine_bytes))

            if len(quarantine_df) != changes["quarantined_row_count"]:
                raise AirflowFailException(
                    f"Quarantine row-count mismatch for snapshot {snapshot_id}. "
                    f"Expected={changes['quarantined_row_count']}, "
                    f"actual={len(quarantine_df)}."
                )

            quarantine_reference = {
                "bucket": quarantine_bucket,
                "key": quarantine_key,
                "sha256": quarantine_checksum,
                "row_count": len(quarantine_df),
                "rule_ids": changes["quarantine_rule_ids"],
            }

        publish_immutable_object(
            s3=s3,
            bucket=bronze_bucket,
            key=bronze_snapshot_key,
            body=staged_data_bytes,
            checksum=staged_data_checksum,
            content_type="application/vnd.apache.parquet",
            snapshot_id=snapshot_id,
            dataset_id=dataset_id,
        )

        publish_immutable_object(
            s3=s3,
            bucket=bronze_quality_bucket,
            key=bronze_quality_key,
            body=quality_report_bytes,
            checksum=quality_report_checksum,
            content_type="application/json",
            snapshot_id=snapshot_id,
            dataset_id=dataset_id,
        )

        publish_immutable_object(
            s3=s3,
            bucket=bronze_change_bucket,
            key=bronze_change_key,
            body=change_report_bytes,
            checksum=change_report_checksum,
            content_type="application/json",
            snapshot_id=snapshot_id,
            dataset_id=dataset_id,
        )

        # Verify published objects
        published_staged_data_bytes = get_s3_bytes(
            s3,
            bronze_bucket,
            bronze_snapshot_key,
        )

        if (
            hashlib.sha256(published_staged_data_bytes).hexdigest()
            != staged_data_checksum
        ):
            raise AirflowFailException(
                f"Published Bronze raw snapshot checksum verification failed "
                f"for snapshot {snapshot_id}."
            )

        published_quality_bytes = get_s3_bytes(
            s3,
            bronze_quality_bucket,
            bronze_quality_key,
        )

        if hashlib.sha256(published_quality_bytes).hexdigest() != quality_report_checksum: # fmt: skip
            raise AirflowFailException(
                f"Published quality report checksum verification failed "
                f"for snapshot {snapshot_id}."
            )

        published_change_bytes = get_s3_bytes(
            s3,
            bronze_change_bucket,
            bronze_change_key,
        )

        if hashlib.sha256(published_change_bytes).hexdigest() != change_report_checksum:
            raise AirflowFailException(
                f"Published change report checksum verification failed "
                f"for snapshot {snapshot_id}."
            )

        manifest = {
            "manifest_version": 1,
            "snapshot_id": snapshot_id,
            "dataset_id": dataset_id,
            "committed_at": pendulum.now(TIMEZONE).to_iso8601_string(),
            "snapshot": {
                "bucket": bronze_bucket,
                "key": bronze_snapshot_key,
                "sha256": staged_data_checksum,
                "row_count": len(staged_data_df),
                "columns": list(staged_data_df.columns),
            },
            "previous_snapshot_id": changes["previous_snapshot_id"],
            "change_summary": {
                "added_count": changes["added_count"],
                "updated_count": changes["updated_count"],
                "removed_count": changes["removed_count"],
                "unchanged_count": changes["unchanged_count"],
            },
            "quality": {
                "disposition": changes["quality_disposition"],
                "validation_success": changes["validation_success"],
                "report": {
                    "bucket": bronze_quality_bucket,
                    "key": bronze_quality_key,
                    "sha256": quality_report_checksum,
                },
            },
            "change_report": {
                "bucket": bronze_change_bucket,
                "key": bronze_change_key,
                "sha256": change_report_checksum,
            },
            "quarantine": quarantine_reference,
        }

        manifest_bytes = json.dumps(
            manifest,
            default=str,
            indent=2,
        ).encode("utf-8")

        manifest_checksum = hashlib.sha256(manifest_bytes).hexdigest()

        manifest_bucket, manifest_key = object_key(
            layer="bronze",
            dataset="sensors",
            snapshot_id=snapshot_id,
            file_name="manifest",
            file_format="json",
        )

        # Write manifest LAST: this commits the snapshot
        try:
            existing_manifest_bytes = get_s3_bytes(
                s3,
                manifest_bucket,
                manifest_key,
            )

        except ClientError as exc:
            error_code = exc.response.get("Error", {}).get("Code")

            if error_code not in {"404", "NoSuchKey", "NotFound"}:
                raise

            s3.put_object(
                Bucket=manifest_bucket,
                Key=manifest_key,
                Body=manifest_bytes,
                ContentType="application/json",
                Metadata={
                    "snapshot-id": snapshot_id,
                    "dataset-id": dataset_id,
                    "sha256": manifest_checksum,
                },
            )

            logger.info(
                "Snapshot %s committed successfully. Manifest: s3://%s/%s",
                snapshot_id,
                manifest_bucket,
                manifest_key,
            )

        else:
            existing_manifest = json.loads(existing_manifest_bytes.decode("utf-8"))

            if (
                existing_manifest["snapshot_id"] != snapshot_id
                or existing_manifest["snapshot"]["sha256"] != staged_data_checksum
                or existing_manifest["change_report"]["sha256"]
                != change_report_checksum
                or existing_manifest["quality"]["report"]["sha256"]
                != quality_report_checksum
            ):
                raise AirflowFailException(
                    f"An existing manifest conflicts with this publication "
                    f"for snapshot {snapshot_id}. Refusing to overwrite it."
                )

            logger.info(
                "Snapshot %s already has a matching committed manifest. "
                "Treating publication as idempotent.",
                snapshot_id,
            )

        return {
            "snapshot_id": snapshot_id,
            "committed": True,
            "is_noop": False,
            "skipped": False,
            "bronze_bucket": bronze_bucket,
            "bronze_snapshot_key": bronze_snapshot_key,
            "bronze_snapshot_sha256": staged_data_checksum,
            "quality_report_bucket": bronze_quality_bucket,
            "quality_report_key": bronze_quality_key,
            "change_report_bucket": bronze_change_bucket,
            "change_report_key": bronze_change_key,
            "manifest_bucket": manifest_bucket,
            "manifest_key": manifest_key,
            "manifest_sha256": manifest_checksum,
            "quarantine": quarantine_reference,
            "added_count": changes["added_count"],
            "updated_count": changes["updated_count"],
            "removed_count": changes["removed_count"],
            "unchanged_count": changes["unchanged_count"],
            "quality_disposition": changes["quality_disposition"],
        }

    api_check = check_api()

    extraction = extract_snapshot(api_check)

    validation = gx_quality_gate(extraction)

    comparison = detect_changes(validation)

    publish_snapshot(comparison)


bicycle_pedestrian_sensors()
