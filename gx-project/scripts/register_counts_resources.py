import os
from ruamel.yaml import YAML

import great_expectations as gx
from great_expectations.datasource.fluent import SparkDatasource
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

counts_batch_source_name = "counts_batch_source"
counts_batch_asset_name = "counts_batch_asset"
counts_bronze_batch_definition_name = "counts_bronze_batch_definition"

# checking data source existence and creating if it does not exist
if counts_batch_source_name in context.data_sources.all().keys():
    counts_batch_source = context.data_sources.get(counts_batch_source_name)
    print(f"Data source '{counts_batch_source_name}' already exists")
else:
    counts_batch_source = context.add_datasource(
        datasource=SparkDatasource(name=counts_batch_source_name)
    )
    print(f"Data source '{counts_batch_source_name}' registered successfully")


# checking data asset existence and creating if it does not exist
if counts_batch_asset_name in [asset.name for asset in counts_batch_source.assets]:
    counts_batch_asset = counts_batch_source.get_asset(counts_batch_asset_name)
    print(f"Data asset '{counts_batch_asset_name}' already exists")
else:
    counts_batch_asset = counts_batch_source.add_dataframe_asset(
        name=counts_batch_asset_name
    )
    print(f"Data asset '{counts_batch_asset_name}' registered successfully")


# checking batch definition existence and creating if it does not exist
if counts_bronze_batch_definition_name in [
    batch_definition.name for batch_definition in counts_batch_asset.batch_definitions
]:
    counts_bronze_batch_definition = counts_batch_asset.get_batch_definition(
        counts_bronze_batch_definition_name
    )
    print(f"Batch definition '{counts_bronze_batch_definition_name}' already exists")
else:
    counts_bronze_batch_definition = (
        counts_batch_asset.add_batch_definition_whole_dataframe(
            name=counts_bronze_batch_definition_name
        )
    )
    print(
        f"Batch definition '{counts_bronze_batch_definition_name}' registered successfully"
    )

# ---------------------------------------------------------------------
# 3. Expectation suite
# ---------------------------------------------------------------------

suite_name = "bronze_counts_batch_suite"

bronze_counts_batch_suite = gx.ExpectationSuite(name=suite_name)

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

REQUIRED_COLUMNS = cfg["bronze"]["counts_quality"]["required_columns"]


# ---------------------------------------------------------------------
# 5. Helper for adding expectations
# ---------------------------------------------------------------------


def add_expectation(expectation) -> None:
    """
    add expectation to the expectation suite.
    quick helper function to avoid repeating the same code for each expectation.
    """
    bronze_counts_batch_suite.add_expectation(expectation)


# =====================================================================
# CRITICAL EXPECTATIONS
# Dataset-level problems that should prevent normal downstream use.
# =====================================================================

# 1. Counts table must contain EXACTLY the required
# counts source columns. Missing columns AND any additional columns are both
# rejected. Column order is not enforced.
add_expectation(
    gx.expectations.ExpectTableColumnsToMatchSet(
        column_set=REQUIRED_COLUMNS,
        exact_match=True,
        severity="critical",
        meta={
            "rule_id": "CRIT_001_EXACT_COLUMN_SET",
            "description": (
                "Table column set must exactly equal the required counts source columns ,"
                "missing columns and unexpected additional columns are both rejected."
            ),
        },
    ),
)

# 2. The extracted batch must contain at least one row. An empty batch is a critical failure.
add_expectation(
    gx.expectations.ExpectTableRowCountToBeBetween(
        min_value=1,
        max_value=None,
        severity="critical",
        meta={
            "rule_id": "CRIT_002_NON_EMPTY_BATCH",
            "description": "The counts batch must contain at least one row.",
        },
    ),
)

# 3. Counts values must be non-negative.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="counts",
        min_value=0,
        max_value=None,
        severity="critical",
        meta={
            "rule_id": "CRIT_003_COUNTS_NON_NEGATIVE",
            "description": "Counts values must be non-negative.",
        },
    )
)

# 4. The logical identity of an observation is flowid + timestamp
# and it is considered as business key that must be unique
add_expectation(
    gx.expectations.ExpectCompoundColumnsToBeUnique(
        column_list=["flowid", "timestamp"],
        severity="critical",
        meta={
            "rule_id": "CRIT_004_FLOWID_TIMESTAMP_UNIQUE",
            "description": (
                "The same flow can appear repeatedly at different timestamps, "
                "but the same flow should not have two conflicting observations "
                "for the same timestamp within a single extracted batch."
            ),
        },
    )
)


# =====================================================================
# IMPORTANT EXPECTATIONS
# Record-level problems that may require quarantine or exclusion from downstream processing.
# =====================================================================

# 1. sensor_ids must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="sensor_id",
        severity="warning",
        meta={
            "rule_id": "IMP_001_SENSOR_ID_NOT_NULL",
            "description": "Every counts record must have a sensor ID.",
        },
    ),
)

# 2. flowids must be present.
add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(
        column="flowid",
        severity="warning",
        meta={
            "rule_id": "IMP_002_FLOWID_NOT_NULL",
            "description": "The flowid field must not be null.",
        },
    ),
)

# 3. Sensor IDs must be valid integer-like identifiers (digits only).
# Any other value is considered invalid.
add_expectation(
    gx.expectations.ExpectColumnValuesToMatchRegex(
        column="sensor_id",
        regex=r"^\d+$",
        severity="warning",
        meta={
            "rule_id": "IMP_003_SENSOR_ID_VALID",
            "description": (
                "sensor_id must be a valid integer-like identifier (digits only)"
            ),
        },
    )
)

# 4. Flow IDs must be valid integer-like identifiers (digits only).
add_expectation(
    gx.expectations.ExpectColumnValuesToMatchRegex(
        column="flowid",
        regex=r"^\d+$",
        severity="warning",
        meta={
            "rule_id": "IMP_004_FLOWID_VALID",
            "description": (
                "flowid must be a valid integer-like identifier (digits only)"
            ),
        },
    )
)

# 5. Travelmode must be either 'bike', 'pedestrian', or 'scooter'.
# Any other value is considered invalid.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="travelmode",
        value_set=["bike", "pedestrian", "scooter"],
        severity="warning",
        meta={
            "rule_id": "IMP_005_TRAVELMODE_VALID",
            "description": (
                "The travelmode field must be one of the expected values: "
                "'bike', 'pedestrian', or 'scooter'."
            ),
        },
    )
)

# 6. Direction must be either 'in' or 'out'. Any other value is considered invalid.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="direction",
        value_set=["in", "out"],
        severity="warning",
        meta={
            "rule_id": "IMP_006_DIRECTION_VALID",
            "description": (
                "The direction field must be one of the expected values: "
                "'in' or 'out'."
            ),
        },
    )
)

# =====================================================================
# ORDINARY EXPECTATIONS
# Monitoring and anomaly detection. These should not normally cause records to be quarantined.
# =====================================================================

# 1. Monitor counts granularity.
add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="granularity",
        value_set=["PT15M"],
        mostly=0.95,
        severity="info",
        meta={
            "rule_id": "ORD_001_GRANULARITY",
            "description": "Validate that counts observations use the expected 15-minute measurement interval.",
        },
    ),
)
print(
    f"Total expectations added to suite '{suite_name}': {len(bronze_counts_batch_suite.expectations)}"
)


# ---------------------------------------------------------------------
# 6. Register the suite
# ---------------------------------------------------------------------

bronze_counts_batch_suite = context.suites.add_or_update(bronze_counts_batch_suite)

print(f"Expectation suite '{suite_name}' registered successfully.")

# ---------------------------------------------------------------------
# 7. Register the validation definition
# ---------------------------------------------------------------------

validation_definition_name = "bronze_counts_batch_validation_definition"
bronze_counts_batch_validation_definition = gx.ValidationDefinition(
    name=validation_definition_name,
    data=counts_bronze_batch_definition,
    suite=bronze_counts_batch_suite,
)

context.validation_definitions.add_or_update(bronze_counts_batch_validation_definition)
print(f"Validation definition '{validation_definition_name}' registered successfully.")

# -----------------------------------------------------------------------
# 8. Data Doc configuration
# -----------------------------------------------------------------------

base_directory = "uncommitted/data_docs/counts_site/"

site_config = {
    "class_name": "SiteBuilder",
    "site_index_builder": {"class_name": "DefaultSiteIndexBuilder"},
    "store_backend": {
        "class_name": "TupleFilesystemStoreBackend",
        "base_directory": base_directory,
    },
}

site_name = "counts_data_doc_site"

if site_name in set(context.list_data_docs_sites().keys()):
    context.update_data_docs_site(site_name=site_name, site_config=site_config)
    print(f"Data Doc '{site_name}' already exists (updated)")
else:
    context.add_data_docs_site(site_name=site_name, site_config=site_config)
    print(f"Data Doc: '{site_name}' registered successfully (created)")

# -----------------------------------------------------------------------
# 9.  Actions list
# -----------------------------------------------------------------------

checkpoint_name = "bronze_counts_batch_checkpoint"

action_list = [
    gx.checkpoint.actions.UpdateDataDocsAction(
        name="update_counts_data_doc_site", site_names=[site_name]
    )
]

# -----------------------------------------------------------------------
# 10. Register the Checkpoint
# -----------------------------------------------------------------------

bronze_counts_batch_checkpoint = gx.Checkpoint(
    name=checkpoint_name,
    validation_definitions=[
        bronze_counts_batch_validation_definition,
    ],
    actions=action_list,
    result_format={"result_format": "COMPLETE", "partial_unexpected_count": 0},
)

context.checkpoints.add_or_update(bronze_counts_batch_checkpoint)

print(f"Checkpoint '{checkpoint_name}' registered successfully.")

# -----------------------------------------------------------------------
# 11. Completion
# -----------------------------------------------------------------------

print("BRONZE COUNTS BATCH GX RESOURCES REGISTERED SUCCESSFULLY.")
