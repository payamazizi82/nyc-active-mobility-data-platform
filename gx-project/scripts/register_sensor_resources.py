import os
from ruamel.yaml import YAML

import great_expectations as gx
from pathlib import Path

# ---------------------------------------------------------------------
# 1. GX project configuration
# ---------------------------------------------------------------------

GX_PROJECT_ROOT = Path(__file__).resolve().parents[1]

context = gx.get_context(
    mode="file",
    project_root_dir=str(GX_PROJECT_ROOT),
)
print(f"GX project root found at: {GX_PROJECT_ROOT}")

# ---------------------------------------------------------------------
# 2. Data source, asset, and batch definition
# ---------------------------------------------------------------------

sensor_snapshot_source_name = "sensor_snapshot_source"
sensor_snapshot_asset_name = "sensor_snapshot_asset"
sensor_snapshot_batch_definition_name = "sensor_snapshot_batch_definition"

# checking data source existence and creating if it does not exist
if sensor_snapshot_source_name in context.data_sources.all().keys():
    sensor_snapshot_source = context.data_sources.get(sensor_snapshot_source_name)
    print(f"Data source '{sensor_snapshot_source_name}' already exists")
else:
    sensor_snapshot_source = context.data_sources.add_pandas(
        sensor_snapshot_source_name
    )
    print(f"Data source '{sensor_snapshot_source_name}' registered successfully")


# checking data asset existence and creating if it does not exist
if sensor_snapshot_asset_name in [
    asset.name for asset in sensor_snapshot_source.assets
]:
    sensor_snapshot_asset = sensor_snapshot_source.get_asset(sensor_snapshot_asset_name)
    print(f"Data asset '{sensor_snapshot_asset_name}' already exists")
else:
    sensor_snapshot_asset = sensor_snapshot_source.add_dataframe_asset(
        name=sensor_snapshot_asset_name
    )
    print(f"Data asset '{sensor_snapshot_asset_name}' registered successfully")


# checking batch definition existence and creating if it does not exist
if sensor_snapshot_batch_definition_name in [
    batch_definition.name
    for batch_definition in sensor_snapshot_asset.batch_definitions
]:
    sensor_snapshot_batch_definition = sensor_snapshot_asset.get_batch_definition(
        sensor_snapshot_batch_definition_name
    )
    print(f"Batch definition '{sensor_snapshot_batch_definition_name}' already exists")
else:
    sensor_snapshot_batch_definition = (
        sensor_snapshot_asset.add_batch_definition_whole_dataframe(
            name=sensor_snapshot_batch_definition_name
        )
    )
    print(
        f"Batch definition '{sensor_snapshot_batch_definition_name}' registered successfully"
    )


# ---------------------------------------------------------------------
# 3. Expectation suite
# ---------------------------------------------------------------------

suite_name = "bronze_sensor_snapshot_suite"

bronze_sensor_snapshot_suite = gx.ExpectationSuite(name=suite_name)


# ---------------------------------------------------------------------
# 4. Load configuration for required columns
# ---------------------------------------------------------------------

config_path = os.path.expanduser(
    os.environ.get(
        "PIPELINE_CONFIG_PATH",
        "~/data-eng-projects/nyc-active-mobility-data-platform/config/pipeline_config.yml",
    )
)
yaml = YAML(typ="safe", pure=True)
with open(config_path) as f:
    cfg = yaml.load(f)

REQUIRED_COLUMNS = cfg["bronze"]["sensor_quality"]["required_columns"]


# ---------------------------------------------------------------------
# 5. Helper for adding expectations
# ---------------------------------------------------------------------


def add_expectation(expectation) -> None:
    """
    add expectation to the expectation suite.
    quick helper function to avoid repeating the same code for each expectation.
    """
    bronze_sensor_snapshot_suite.add_expectation(expectation)


# =====================================================================
# CRITICAL EXPECTATIONS
# Dataset-level problems that should prevent normal downstream use.
# =====================================================================

# 1. Sensor table must contain EXACTLY the required
# sensor source columns. Missing columns AND any additional columns are both
# rejected. Column order is not enforced.
add_expectation(
    gx.expectations.ExpectTableColumnsToMatchSet(
        column_set=REQUIRED_COLUMNS,
        exact_match=True,
        severity="critical",
        meta={
            "rule_id": "CRIT_001_EXACT_COLUMN_SET",
            "description": (
                "Table column set must exactly equal the required sensor source columns"
                "missing columns and unexpected additional columns are both rejected."
            ),
        },
    ),
)

# 2. The extracted snapshot must contain at least one row. An empty snapshot is a critical failure.
add_expectation(
    gx.expectations.ExpectTableRowCountToBeBetween(
        min_value=1,
        max_value=None,
        severity="critical",
        meta={
            "rule_id": "CRIT_002_NON_EMPTY_SNAPSHOT",
            "description": "The sensor snapshot must contain at least one row.",
        },
    ),
)

# 3. all (sensor) id rows should be non-null because they are composite key with counters_id and
# without sensor ID, both counts and sensors records are not identifiable
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="id",
        severity="critical",
        meta={
            "rule_id": "CRIT_003_SENSOR_ID_NOT_NULL",
            "description": "Every sensor record must have a sensor ID.",
        },
    ),
)

# =====================================================================
# IMPORTANT EXPECTATIONS
# Record-level problems that may require quarantine or exclusion from downstream processing.
# =====================================================================

# 1. Sensor names must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="name",
        severity="warning",
        meta={
            "rule_id": "IMP_001_SENSOR_NAME_NOT_NULL",
            "description": "Every sensor record must have a name.",
        },
    ),
)

# 2. First-data timestamps must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="firstdata",
        severity="warning",
        meta={
            "rule_id": "IMP_002_FIRSTDATA_NOT_NULL",
            "description": "The firstdata field must not be null.",
        },
    ),
)

# 3. Last-data timestamps must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="lastdata",
        severity="warning",
        meta={
            "rule_id": "IMP_003_LASTDATA_NOT_NULL",
            "description": "The lastdata field must not be null.",
        },
    ),
)

# 4. Latitude must be within the valid geographic range.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="lat",
        min_value=40.4,
        max_value=41.0,
        severity="warning",
        meta={
            "rule_id": "IMP_004_LATITUDE_RANGE",
            "description": "Non-null latitude values must be between 40.4 and 41.0.",
        },
    ),
)

# 5. Longitude must be within the valid geographic range.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="lon",
        min_value=-74.3,
        max_value=-73.7,
        severity="warning",
        meta={
            "rule_id": "IMP_005_LONGITUDE_RANGE",
            "description": "Non-null longitude values must be between -74.3 and -73.7.",
        },
    ),
)

# 6. Latitude must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="lat",
        severity="warning",
        meta={
            "rule_id": "IMP_006_LATITUDE_NOT_NULL",
            "description": ("Latitude fields should have valid coordinates."),
        },
    ),
)

# 7. Longitude must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="lon",
        severity="warning",
        meta={
            "rule_id": "IMP_007_LONGITUDE_NOT_NULL",
            "description": ("Longitude fields should have valid coordinates."),
        },
    ),
)

# 8. The first-data timestamp must not be later than the last-data timestamp.
add_expectation(
    gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="lastdata",
        column_B="firstdata",
        or_equal=True,
        severity="warning",
        meta={
            "rule_id": "IMP_008_SENSOR_DATE_ORDER",
            "description": "lastdata must be greater than or equal to firstdata.",
        },
    ),
)

# 9. Validate that detachment date is on or after installation date,
# only for rows where both dates are present.
add_expectation(
    gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="counters_detachmentdate",
        column_B="counters_installationdate",
        or_equal=True,
        ignore_row_if="either_value_is_missing",
        severity="warning",
        meta={
            "rule_id": "IMP_009_DATE_ORDER_VALIDATION",
            "description": (
                "Detachment date must be on or after installation date "
                "when both dates are present."
            ),
        },
    ),
)

# 10. Travel modes must follow the expected comma-separated token format.
add_expectation(
    gx.expectations.ExpectColumnValuesToMatchRegex(
        column="travelmodes",
        regex=(r"^(bike|pedestrian|scooter)" r"(,\s*(bike|pedestrian|scooter))*$"),
        severity="warning",
        meta={
            "rule_id": "IMP_010_TRAVELMODE_FORMAT",
            "description": (
                "Travel modes must contain recognized comma-separated tokens: "
                "bike, pedestrian, or scooter."
            ),
        },
    ),
)

# 11. A sensor ID can occur more than once because a sensor can have multiple counter
# installations. The candidate composite key is (id, counters_id), not id alone.
add_expectation(
    gx.expectations.ExpectCompoundColumnsToBeUnique(
        column_list=["id", "counters_id"],
        severity="warning",
        meta={
            "rule_id": "IMP_011_SENSOR_COUNTER_COMBINATION_UNIQUE",
            "description": (
                "The combination of sensor ID and counter ID should be unique. "
                "Sensor ID alone is not a unique key."
            ),
        },
    ),
)

# 12. all counters_id rows should legitimately have counter metadata because
# they are composite key with sensor ID.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="counters_id",
        severity="warning",
        meta={
            "rule_id": "IMP_012_COUNTERS_ID_NOT_NULL",
            "description": (
                "Counter metadata (counters_id) should not be null; every row is expected "
                "to have it as part of the composite key with sensor ID."
            ),
        },
    ),
)

# =====================================================================
# ORDINARY EXPECTATIONS
# Monitoring and anomaly detection. These should not normally cause records to be quarantined.
# =====================================================================

# 1. Monitor sensor granularity.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="granularity",
        value_set=["PT15M"],
        mostly=0.95,
        severity="info",
        meta={
            "rule_id": "ORD_001_GRANULARITY",
            "description": "Monitor changes in the expected sensor granularity.",
        },
    ),
)

# 2. Directional must contain valid Boolean values.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="directional",
        value_set=[True, False],
        severity="info",
        meta={
            "rule_id": "ORD_002_DIRECTIONAL_BOOLEAN",
            "description": "Monitor whether directional contains valid Boolean values.",
        },
    ),
)

# 3. hastimestampeddata must contain valid Boolean values.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="hastimestampeddata",
        value_set=[True, False],
        severity="info",
        meta={
            "rule_id": "ORD_003_TIMESTAMPEDDATA_BOOLEAN",
            "description": "Monitor whether hastimestampeddata contains valid Boolean values.",
        },
    ),
)

# 4. hasweather must contain valid Boolean values.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="hasweather",
        value_set=[True, False],
        severity="info",
        meta={
            "rule_id": "ORD_004_HASWEATHER_BOOLEAN",
            "description": "Monitor whether hasweather contains valid Boolean values.",
        },
    ),
)

# 5. Monitor the source domain.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="domain_name",
        value_set=["New York City DOT"],
        mostly=0.95,
        severity="info",
        meta={
            "rule_id": "ORD_005_SOURCE_DOMAIN",
            "description": "Monitor changes in the sensor data source domain.",
        },
    ),
)

# 6. Monitor counter serial completeness.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="counters_serial",
        mostly=0.90,
        severity="info",
        meta={
            "rule_id": "ORD_006_COUNTER_SERIAL_COMPLETENESS",
            "description": "Monitor the proportion of records containing counter serials.",
        },
    ),
)

print(
    f"Total expectations added to suite '{suite_name}': {len(bronze_sensor_snapshot_suite.expectations)}"
)

# ---------------------------------------------------------------------
# 6. Register the suite
# ---------------------------------------------------------------------

bronze_sensor_snapshot_suite = context.suites.add_or_update(
    bronze_sensor_snapshot_suite
)
print(f"Expectation suite '{suite_name}' registered successfully.")

# ---------------------------------------------------------------------
# 7. Register the validation definition
# ---------------------------------------------------------------------

validation_definition_name = "bronze_sensor_snapshot_validation_definition"
bronze_sensor_snapshot_validation_definition = gx.ValidationDefinition(
    name=validation_definition_name,
    data=sensor_snapshot_batch_definition,
    suite=bronze_sensor_snapshot_suite,
)

context.validation_definitions.add_or_update(
    bronze_sensor_snapshot_validation_definition
)
print(f"Validation definition '{validation_definition_name}' registered successfully.")

# -----------------------------------------------------------------------
# 8. Data Doc configuration
# -----------------------------------------------------------------------

base_directory = "uncommitted/data_docs/local_site/"

site_config = {
    "class_name": "SiteBuilder",
    "site_index_builder": {"class_name": "DefaultSiteIndexBuilder"},
    "store_backend": {
        "class_name": "TupleFilesystemStoreBackend",
        "base_directory": base_directory,
    },
}

site_name = "sensor_data_doc_site"

if site_name in set(context.list_data_docs_sites().keys()):
    context.update_data_docs_site(site_name=site_name, site_config=site_config)
    print(f"Data Doc '{site_name}' already exists (updated)")
else:
    context.add_data_docs_site(site_name=site_name, site_config=site_config)
    print(f"Data Doc: '{site_name}' registered successfully (created)")

# -----------------------------------------------------------------------
# 9.  Actions list
# -----------------------------------------------------------------------

checkpoint_name = "bronze_sensor_snapshot_checkpoint"

action_list = [
    gx.checkpoint.actions.UpdateDataDocsAction(
        name="update_sensor_data_doc_site", site_names=[site_name]
    )
]

# -----------------------------------------------------------------------
# 10. Register the Checkpoint
# -----------------------------------------------------------------------

bronze_sensor_snapshot_checkpoint = gx.Checkpoint(
    name=checkpoint_name,
    validation_definitions=[
        bronze_sensor_snapshot_validation_definition,
    ],
    actions=action_list,
    result_format={"result_format": "COMPLETE", "partial_unexpected_count": 0},
)

context.checkpoints.add_or_update(bronze_sensor_snapshot_checkpoint)

print(f"Checkpoint '{checkpoint_name}' registered successfully.")

# -----------------------------------------------------------------------
# 11. Completion
# -----------------------------------------------------------------------

print("BRONZE SENSOR SNAPSHOT GX RESOURCES REGISTERED SUCCESSFULLY.")
