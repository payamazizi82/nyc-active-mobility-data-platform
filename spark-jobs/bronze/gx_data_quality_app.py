"""
Spark-based data quality application for NYC Bicycle and Pedestrian Counts.

Purpose:
    Validate staged Bronze Parquet data with Great Expectations, quarantine
    warning-level records and generate a consolidated quality report.

Execution:
    Submitted through spark-submit from the spark-client container. Takes the
    job-parameters location from JOB_PARAMS_URI and accesses MinIO through
    Hadoop S3A.

Input:
    A JSON job-parameters file in MinIO, containing:
        - snapshot_id, snapshot_date, dataset_id
        - staging_bucket, staging_prefix
        - window_start, window_end, event_dates, daily_results
        - staged_data_sha256, report_uri

Processing workflow:
    1. Start a SparkSession configured for MinIO and read the job parameters.
    2. Load the Great Expectations context and Bronze Counts checkpoint.
    3. For each event date, read and cache the staged data, run the
       checkpoint and route the result by failure severity.
    4. Write the consolidated report.

Severity policy:
    - critical: The event date fails, which blocks publication.
    - warning: Rows identified by unexpected_index_query are copied to the
      quarantine bucket. Schema-level warnings (no query) are only recorded.
    - info: Recorded only.

Quarantine handling:
    - Original staged data is never modified.
    - Records failing multiple rules are deduplicated, with all rule IDs
      kept in _quarantine_reason.
    - The event date fails on an invalid severity, untraceable rows, an
      exceeded row limit or a failed quarantine write.

Quality report:
    Written to report_uri, including when validation fails. It contains
    ingestion metadata, the extraction window, per-date results, the overall
    disposition and the maximum severity. Its staged_data_sha256 lets the
    Airflow publication task match the report to the submitted snapshot.

Dispositions and exit status:
    - Exit 0: passed, passed_with_info, passed_with_schema_warning,
      quarantined.
    - Exit 1: failed, or processing could not complete.

Resource management:
    DataFrames are unpersisted and the Spark cache cleared after each event
    date. The SparkSession is stopped at the end.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import sys
import traceback
from typing import Any

import great_expectations as gx
import pandas as pd
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("gx_dq_app")

CHECKPOINT_NAME = "bronze_counts_batch_checkpoint"
CONTEXT_ROOT_DIR = "/opt/spark/work-dir/gx"

SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}
DEFAULT_SEVERITY = "warning"

# Quarantine configuration
QUARANTINE_BUCKET = os.environ.get("QUARANTINE_BUCKET", "quarantine")
QUARANTINE_DATASET = "bicycle_pedestrian_counts"
QUARANTINE_PANDAS_LIMIT = 100_000  # refuse to quarantine if bad rows exceed this

EXIT_OK_DISPOSITIONS = {
    "passed",
    "passed_with_info",
    "passed_with_schema_warning",
    "quarantined",
}

# Restricted builtins for eval-ing the GX-supplied unexpected_index_query.
# The queries come from our own checkpoint definitions, not user input, but
# restricting the eval surface is defensive.
_SAFE_BUILTINS = {
    "True": True,
    "False": False,
    "None": None,
    "abs": abs,
    "all": all,
    "any": any,
    "bool": bool,
    "dict": dict,
    "float": float,
    "int": int,
    "len": len,
    "list": list,
    "max": max,
    "min": min,
    "range": range,
    "set": set,
    "str": str,
    "sum": sum,
    "tuple": tuple,
}


# ---------------------------------------------------------------------------
# S3A helpers
# ---------------------------------------------------------------------------
def read_text_from_s3a(spark: SparkSession, uri: str) -> str:
    """Read a whole S3A object into driver memory as a UTF-8 string via the JVM Hadoop FileSystem."""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hadoop_conf)
    stream = fs.open(path)
    try:
        return stream.readAllBytes().decode("utf-8")
    finally:
        stream.close()


def write_bytes_to_s3a(spark: SparkSession, uri: str, content: bytes) -> None:
    """Write bytes to an S3A object (overwriting it) via the JVM Hadoop FileSystem class."""
    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(uri)
    fs = path.getFileSystem(hadoop_conf)
    stream = fs.create(path, True)  # True = overwrite
    try:
        if content:
            stream.write(bytearray(content))
    finally:
        stream.close()


def write_text_to_s3a(spark: SparkSession, uri: str, content: str) -> None:
    write_bytes_to_s3a(spark, uri, content.encode("utf-8"))


# ---------------------------------------------------------------------------
# GX result parsing
# ---------------------------------------------------------------------------
def _extract_failed_expectations(validation_result) -> list[dict]:
    failed_expectations: list[dict] = []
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

    return failed_expectations


def _max_severity(failed: list[dict]) -> str:
    if not failed:
        return "none"
    return (
        max(
            failed,
            key=lambda f: SEVERITY_RANK.get(f.get("severity") or DEFAULT_SEVERITY, 0),
        ).get("severity")
        or DEFAULT_SEVERITY
    )


# ---------------------------------------------------------------------------
# Bad-row identification — the exact mechanism Spark's GX emits
# ---------------------------------------------------------------------------
def _eval_unexpected_index_query(df: SparkDataFrame, query: str) -> SparkDataFrame:
    """
    Evaluate a GX Spark unexpected_index_query against ``df``.

    GX emits a Spark Python expression of the form::

        df.filter(F.expr('NOT (sensor_id IS NOT NULL)'))
        df.filter(F.expr("(direction IS NOT NULL) AND (NOT (direction IN ('out', 'southbound')))"))

    The expression is evaluated in a restricted namespace exposing ``df``
    and ``F`` (``pyspark.sql.functions``). The result must be a Spark
    DataFrame of bad rows.
    """
    if not query or not isinstance(query, str):
        raise ValueError(f"Invalid unexpected_index_query: {query!r}")

    namespace = {"df": df, "F": F}
    result = eval(query, {"__builtins__": _SAFE_BUILTINS}, namespace)  # noqa: S307

    if not isinstance(result, SparkDataFrame):
        raise TypeError(
            f"unexpected_index_query must evaluate to a Spark DataFrame, "
            f"got {type(result).__name__}"
        )
    return result


def _pandas_to_parquet_bytes(pandas_df: pd.DataFrame) -> bytes:
    buffer = io.BytesIO()
    pandas_df.to_parquet(buffer, engine="pyarrow", index=False)
    return buffer.getvalue()


# ---------------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------------
def _route_event_date(
    spark: SparkSession,
    df: SparkDataFrame,
    event_date: str,
    failed_expectations: list[dict],
    snapshot_id: str,
) -> dict[str, Any]:
    """
    Route one event_date based on the severity of its GX failures.

    The staged data is never modified. Row-level warning rows are copied to
    the quarantine bucket as a single Parquet file; the copy carries a
    '_quarantine_reason' column with comma-separated failing rule_ids.
    Schema-level warnings are recorded but not quarantined.
    """
    routing: dict[str, Any] = {
        "disposition": None,
        "info_failure_count": 0,
        "info_failure_rule_ids": [],
        "schema_level_warning_rule_ids": [],
        "quarantine": None,
        "error": None,
    }

    # ---- 1. No failures -> passed --------------------------------------
    if not failed_expectations:
        routing["disposition"] = "passed"
        return routing

    # ---- 2. Validate severity values -----------------------------------
    for f in failed_expectations:
        sev = f.get("severity")
        if sev not in SEVERITY_RANK:
            routing["disposition"] = "failed"
            routing["error"] = (
                f"Invalid severity '{sev}' in rule "
                f"{f.get('rule_id')}; cannot route safely"
            )
            return routing

    present = {f["severity"] for f in failed_expectations}

    # ---- 3. Info bookkeeping -------------------------------------------
    info_failures = [f for f in failed_expectations if f["severity"] == "info"]
    routing["info_failure_count"] = len(info_failures)
    routing["info_failure_rule_ids"] = [f["rule_id"] for f in info_failures]

    # ---- 4. Critical -> failed (wins over any other severity) ----------
    if "critical" in present:
        routing["disposition"] = "failed"
        routing["error"] = "Critical GX failure"
        return routing

    # ---- 5. No warning -> passed_with_info -----------------------------
    warning_failures = [f for f in failed_expectations if f["severity"] == "warning"]
    if not warning_failures:
        routing["disposition"] = "passed_with_info"
        return routing

    # ---- 6. Split warnings into row-level vs schema-level --------------
    # Row-level: has unexpected_index_query (traceable to rows).
    # Schema-level: no unexpected_index_query (expect_table_columns_to_match_set,
    #               expect_table_row_count_to_be_between, etc.) — leave alone.
    row_level_warnings = [
        f for f in warning_failures if f.get("unexpected_index_query")
    ]
    schema_level_warnings = [
        f for f in warning_failures if not f.get("unexpected_index_query")
    ]

    routing["schema_level_warning_rule_ids"] = [
        f["rule_id"] for f in schema_level_warnings
    ]

    if schema_level_warnings:
        logger.info(
            "event_date=%s has %d schema-level warning(s) with no "
            "unexpected_index_query; these will be recorded but not "
            "quarantined: rule_ids=%s",
            event_date,
            len(schema_level_warnings),
            routing["schema_level_warning_rule_ids"],
        )

    # ---- 7. No row-level warnings -> nothing to quarantine -------------
    if not row_level_warnings:
        routing["disposition"] = (
            "passed_with_schema_warning"
            if schema_level_warnings
            else "passed_with_info"
        )
        return routing

    # ---- 8. Row-level warnings -> attempt quarantine -------------------
    logger.info(
        "event_date=%s has %d row-level warning(s); attempting quarantine",
        event_date,
        len(row_level_warnings),
    )

    bad_pandas_list: list[pd.DataFrame] = []
    rule_ids_processed: list[str] = []
    trace_failures: list[str] = []

    for failure in row_level_warnings:
        rule_id = failure.get("rule_id", "UNKNOWN")
        query = failure["unexpected_index_query"]

        try:
            bad_df = _eval_unexpected_index_query(df, query)
        except Exception as exc:
            logger.warning(
                "event_date=%s rule=%s: failed to evaluate "
                "unexpected_index_query: %r",
                event_date,
                rule_id,
                exc,
            )
            trace_failures.append(rule_id)
            continue

        try:
            bad_pandas = bad_df.toPandas()
        except Exception as exc:
            logger.warning(
                "event_date=%s rule=%s: toPandas failed: %r",
                event_date,
                rule_id,
                exc,
            )
            trace_failures.append(rule_id)
            continue

        if bad_pandas.empty:
            logger.warning(
                "event_date=%s rule=%s: unexpected_index_query returned "
                "zero rows on a failing expectation; treating as untraceable",
                event_date,
                rule_id,
            )
            trace_failures.append(rule_id)
            continue

        bad_pandas = bad_pandas.copy()
        bad_pandas["_quarantine_reason"] = rule_id
        bad_pandas_list.append(bad_pandas)
        rule_ids_processed.append(rule_id)

    # ---- 9. Any untraceable row-level warning -> failed ----------------
    if trace_failures:
        routing["disposition"] = "failed"
        routing["error"] = (
            f"Row-level warning rules could not be traced to rows: " f"{trace_failures}"
        )
        return routing

    if not bad_pandas_list:
        # Defensive: we had row_level_warnings but nothing collected.
        routing["disposition"] = (
            "passed_with_schema_warning"
            if schema_level_warnings
            else "passed_with_info"
        )
        return routing

    # ---- 10. Combine, deduplicate, merge reasons -----------------------
    combined = pd.concat(bad_pandas_list, ignore_index=True)

    if len(combined) > QUARANTINE_PANDAS_LIMIT:
        routing["disposition"] = "failed"
        routing["error"] = (
            f"Quarantine would exceed safety cap: "
            f"{len(combined)} rows > {QUARANTINE_PANDAS_LIMIT}"
        )
        return routing

    data_cols = [c for c in combined.columns if c != "_quarantine_reason"]
    try:
        combined = combined.groupby(data_cols, as_index=False, dropna=False).agg(
            {"_quarantine_reason": lambda s: ",".join(sorted(set(s)))}
        )
    except Exception as exc:
        logger.warning("Quarantine dedup failed (%r); keeping duplicates", exc)

    quarantined_count = len(combined)

    # ---- 11. Write quarantine Parquet to quarantine bucket -------------
    # Hive-partitioned by event_date so downstream can read the whole
    # snapshot's quarantine with `spark.read.parquet(".../snapshot_id/")`
    # and get event_date as a partition column.
    quarantine_key = (
        f"bronze/{QUARANTINE_DATASET}/{snapshot_id}/"
        f"event_date={event_date}/bad_records.parquet"
    )
    quarantine_uri = f"s3a://{QUARANTINE_BUCKET}/{quarantine_key}"

    try:
        parquet_bytes = _pandas_to_parquet_bytes(combined)
        sha256 = hashlib.sha256(parquet_bytes).hexdigest()
        write_bytes_to_s3a(spark, quarantine_uri, parquet_bytes)
    except Exception as exc:
        routing["disposition"] = "failed"
        routing["error"] = f"Failed to write quarantine file: {exc!r}"
        return routing

    logger.warning(
        "event_date=%s: quarantined %d row(s) to %s",
        event_date,
        quarantined_count,
        quarantine_uri,
    )

    routing["disposition"] = "quarantined"
    routing["quarantine"] = {
        "bucket": QUARANTINE_BUCKET,
        "key": quarantine_key,
        "row_count": quarantined_count,
        "rule_ids": sorted(set(rule_ids_processed)),
        "sha256": sha256,
    }
    return routing


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main() -> int:
    params_uri = os.environ.get("JOB_PARAMS_URI")
    if not params_uri:
        logger.error("JOB_PARAMS_URI is not set.")
        return 1

    logger.info("Loading job params from %s", params_uri)

    # ---- 1. Spark session ----------------------------------------------
    spark = (
        SparkSession.builder.appName("GX_DQ_Job")
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        )
        .config("spark.hadoop.fs.s3a.access.key", os.environ.get("MINIO_ADMIN_USER"))
        .config("spark.hadoop.fs.s3a.secret.key", os.environ.get("MINIO_ADMIN_PASS"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )

    try:
        # ---- 2. Load params ---------------------------------------------
        try:
            params_text = read_text_from_s3a(spark, params_uri)
            job_params = json.loads(params_text)
        except Exception as exc:
            logger.error("Failed to load job params from %s: %r", params_uri, exc)
            return 1

        event_dates: list[str] = job_params.get("event_dates") or []
        if not event_dates:
            logger.error("job_params.event_dates is empty; nothing to validate.")
            return 1

        staging_bucket = job_params["staging_bucket"]
        staging_prefix = job_params["staging_prefix"]
        report_uri = job_params["report_uri"]
        snapshot_id = job_params.get("snapshot_id")
        staged_data_sha256 = job_params.get("staged_data_sha256")

        logger.info(
            "Validating %d event_dates for snapshot_id=%s",
            len(event_dates),
            snapshot_id,
        )

        # ---- 3. GX context + checkpoint (once) --------------------------
        logger.info("Loading GX context from %s", CONTEXT_ROOT_DIR)
        context = gx.get_context(context_root_dir=CONTEXT_ROOT_DIR)

        logger.info("Loading checkpoint: %s", CHECKPOINT_NAME)
        checkpoint = context.checkpoints.get(CHECKPOINT_NAME)

        # ---- 4. Loop over event_dates -----------------------------------
        per_event: dict[str, dict] = {}
        all_failed: list[dict] = []

        for event_date in event_dates:
            event_path = (
                f"s3a://{staging_bucket}/{staging_prefix}event_date={event_date}/"
            )
            logger.info("=== event_date=%s path=%s ===", event_date, event_path)

            df: SparkDataFrame | None = None
            try:
                df = spark.read.parquet(event_path)
                # Cache once: both GX validation and the quarantine
                # unexpected_index_query re-evaluations read the same data.
                df.cache()
                row_count = df.count()

                logger.info(
                    "Loaded event_date=%s rows=%d partitions=%d",
                    event_date,
                    row_count,
                    df.rdd.getNumPartitions(),
                )

                logger.info("Actual Spark columns: %s", df.columns)
                logger.info("Actual Spark schema:")
                df.printSchema()

                checkpoint_result = checkpoint.run(batch_parameters={"dataframe": df})
                validation_result = list(checkpoint_result.run_results.values())[0]

                failed_expectations = _extract_failed_expectations(validation_result)
                all_failed.extend(failed_expectations)

                routing = _route_event_date(
                    spark=spark,
                    df=df,
                    event_date=event_date,
                    failed_expectations=failed_expectations,
                    snapshot_id=snapshot_id,
                )

                per_event[event_date] = {
                    "success": validation_result.success,
                    "disposition": routing["disposition"],
                    "total_rows": row_count,
                    "failed_expectations": failed_expectations,
                    "quarantine": routing["quarantine"],
                    "info_failure_count": routing["info_failure_count"],
                    "info_failure_rule_ids": routing["info_failure_rule_ids"],
                    "schema_level_warning_rule_ids": routing[
                        "schema_level_warning_rule_ids"
                    ],
                    "error": routing["error"],
                }

                logger.info(
                    "event_date=%s success=%s disposition=%s failed_expectations=%d",
                    event_date,
                    validation_result.success,
                    routing["disposition"],
                    len(failed_expectations),
                )

            except Exception as exc:
                logger.error(
                    "event_date=%s validation/routing raised: %r",
                    event_date,
                    exc,
                )
                logger.error(traceback.format_exc())
                per_event[event_date] = {
                    "success": False,
                    "disposition": "failed",
                    "total_rows": None,
                    "failed_expectations": [],
                    "quarantine": None,
                    "info_failure_count": 0,
                    "info_failure_rule_ids": [],
                    "schema_level_warning_rule_ids": [],
                    "error": f"{type(exc).__name__}: {exc}",
                }

            finally:
                if df is not None:
                    try:
                        df.unpersist()
                    except Exception:
                        pass
                    del df
                try:
                    spark.catalog.clearCache()
                except Exception:
                    pass

        # ---- 5. Aggregate overall disposition ---------------------------
        dispositions = {v.get("disposition") for v in per_event.values()}

        if "failed" in dispositions:
            overall_disposition = "failed"
        elif "quarantined" in dispositions:
            overall_disposition = "quarantined"
        elif "passed_with_schema_warning" in dispositions:
            overall_disposition = "passed_with_schema_warning"
        elif "passed_with_info" in dispositions:
            overall_disposition = "passed_with_info"
        else:
            overall_disposition = "passed"

        # ---- 6. Assemble the combined quality report --------------------
        quality_report = {
            "snapshot_id": snapshot_id,
            "snapshot_date": job_params.get("snapshot_date"),
            "window_start": job_params["window_start"],
            "window_end": job_params["window_end"],
            "staging_bucket": staging_bucket,
            "staging_prefix": staging_prefix,
            "staged_data_sha256": staged_data_sha256,
            "validation_success": all(v.get("success") for v in per_event.values()),
            "overall_disposition": overall_disposition,
            "maximum_severity": _max_severity(all_failed),
            "event_dates": per_event,
        }

        report_str = json.dumps(quality_report, indent=2, default=str)

        # ---- 7. Upload report FIRST (always produce the artifact) -------
        try:
            write_text_to_s3a(spark, report_uri, report_str)
            logger.info("Uploaded quality report to %s", report_uri)
        except Exception as exc:
            logger.error("Failed to upload report to %s: %r", report_uri, exc)
            return 1

        # ---- 8. Exit code is the gate -----------------------------------
        if overall_disposition in EXIT_OK_DISPOSITIONS:
            logger.info(
                "Data validation passed. overall_disposition=%s "
                "failed_event_dates=%d quarantined_event_dates=%d",
                overall_disposition,
                sum(1 for v in per_event.values() if v["disposition"] == "failed"),
                sum(1 for v in per_event.values() if v["disposition"] == "quarantined"),
            )
            return 0

        logger.warning(
            "Validation FAILED. overall_disposition=%s "
            "failed_event_dates=%d quarantined_event_dates=%d",
            overall_disposition,
            sum(1 for v in per_event.values() if v["disposition"] == "failed"),
            sum(1 for v in per_event.values() if v["disposition"] == "quarantined"),
        )
        return 1

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
