# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "fd26b488-f1f3-426b-b37f-568c361db103",
# META       "default_lakehouse_name": "LH_CapitalMarkets_Silver",
# META       "default_lakehouse_workspace_id": "afbaa40d-b077-41f2-865c-23ebfdd05835",
# META       "known_lakehouses": [
# META         {
# META           "id": "fd26b488-f1f3-426b-b37f-568c361db103"
# META         },
# META         {
# META           "id": "ac1b4c2f-8ae3-4a36-903a-d3e388889b9a"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Capital Markets — Silver Dimension Transformation
# 
# **Notebook:** `NB_CapitalMarkets_Silver_Reference`  
# **Silver naming convention:** `dim_client`, `dim_issuer`, `dim_exchange`, `dim_currency`, `dim_instrument`  
# **Source Lakehouse:** `LH_CapitalMarkets_Bronze`  
# **Target Lakehouse:** `LH_CapitalMarkets_Silver`
# 
# This notebook transforms the five reference datasets from Bronze into Silver dimension tables:
# 
# - `clients`
# - `issuers`
# - `exchanges`
# - `currencies`
# - `instruments`
# 
# It standardizes column names and data types, checks business keys, removes duplicates deterministically, validates selected foreign-key relationships, writes valid records to consistently named `dim_*` Silver tables, and retains rejected records in per-source-entity quarantine tables. It initializes SCD Type 2 version metadata for clients, issuers, and instruments; exchanges and currencies remain Type 1.
# 
# **Important implementation note:** The synthetic generator's exact CSV headers are not embedded in this notebook. The notebook therefore uses candidate key/foreign-key names and column-name-based type rules. Run the schema inspection cells first. If your generator uses different key names, update the configuration in Cell 2 before running transformations.


# CELL ********************

from datetime import datetime, timezone
import re
import uuid

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StringType, DecimalType, DateType, TimestampType, LongType, IntegerType
)

print("Silver reference notebook initialized.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CONFIGURATION
# ------------------------------------------------------------

BRONZE_LAKEHOUSE = "LH_CapitalMarkets_Bronze"  # Attach as an additional Lakehouse
SILVER_LAKEHOUSE = "LH_CapitalMarkets_Silver"  # Attach as the default Lakehouse

SOURCE_TABLES = [
    "clients",
    "issuers",
    "exchanges",
    "currencies",
    "instruments"
]

# Bronze keeps source-aligned names. Silver reference entities use dim_* names.
SILVER_TABLE_MAP = {
    "clients": "dim_client",
    "issuers": "dim_issuer",
    "exchanges": "dim_exchange",
    "currencies": "dim_currency",
    "instruments": "dim_instrument"
}

# Each entity may use one of several common key names.
# Confirm the actual names in Cell 3 and adjust if necessary.
PRIMARY_KEY_CANDIDATES = {
    "clients": ["client_id", "clientid", "client_key"],
    "issuers": ["issuer_id", "issuerid", "issuer_key"],
    "exchanges": ["exchange_id", "exchangeid", "exchange_code"],
    "currencies": ["currency_code", "currency_id", "currency"],
    "instruments": ["instrument_id", "instrumentid", "instrument_key"]
}

# Candidate relationship columns. A relationship is checked only when
# the source FK column and target key are both present.
FOREIGN_KEY_RULES = [
    ("issuers", "client_id", "clients"),
    ("instruments", "issuer_id", "issuers"),
    ("instruments", "exchange_id", "exchanges"),
    ("instruments", "currency", "currencies")
]

# Optional alternative FK names. Add or change these based on Cell 3.
# Initial SCD design for Silver reference dimensions.
# Type 2 dimensions retain version metadata; Type 1 dimensions keep only
# the latest attributes and do not receive SCD2 version columns.
SCD_TYPE_BY_ENTITY = {
    "clients": "TYPE2",
    "issuers": "TYPE2",
    "instruments": "TYPE2",
    "exchanges": "TYPE1",
    "currencies": "TYPE1"
}

# Initial effective-date source for Type 2 dimensions.
# If the configured business date is NULL, ingestion_timestamp is used as
# a fallback. If both are unavailable, the run date is used as a final fallback.
SCD_EFFECTIVE_DATE_COLUMNS = {
    "clients": "onboarding_date",
    "issuers": "ingestion_timestamp",
    "instruments": "issue_date"
}

SCD_TECHNICAL_SOURCE_COLUMNS = {
    "source_file_name", "ingestion_timestamp", "batch_id", "load_type",
    "silver_run_id", "silver_processed_at"
}

FOREIGN_KEY_CANDIDATES = {
    ("issuers", "clients"): ["client_id", "clientid"],
    ("instruments", "issuers"): ["issuer_id", "issuerid"],
    ("instruments", "exchanges"): ["exchange_id", "exchange_code"],
    ("instruments", "currencies"): ["currency", "currency_code"]
}

# Prefer the most recent record when duplicate business keys exist.
UPDATED_AT_CANDIDATES = [
    "updated_at", "last_updated", "modified_at", "last_modified_date",
    "updated_timestamp", "last_update_timestamp"
]

RUN_ID = "SILVER_REF_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
RUN_TIMESTAMP = datetime.now(timezone.utc)

SILVER_AUDIT_TABLE = "silver_reference_audit"
QUARANTINE_PREFIX = "quarantine_"

print(f"Run ID: {RUN_ID}")
print(f"Bronze source tables: {SOURCE_TABLES}")
print(f"Silver dimension tables: {SILVER_TABLE_MAP}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# SCHEMA DISCOVERY — RUN AND REVIEW BEFORE TRANSFORMATION
# ------------------------------------------------------------
# Attach LH_CapitalMarkets_Bronze as an additional Lakehouse and
# LH_CapitalMarkets_Silver as the default Lakehouse.
# These references assume schema-enabled Lakehouses with the dbo schema.

def bronze_table_name(table_name):
    return f"{BRONZE_LAKEHOUSE}.dbo.{table_name}"


missing_tables = []

for table_name in SOURCE_TABLES:
    try:
        spark.table(bronze_table_name(table_name)).limit(0)
    except Exception:
        missing_tables.append(table_name)

if missing_tables:
    raise ValueError(
        f"Could not resolve these Bronze tables in "
        f"{BRONZE_LAKEHOUSE}.dbo: {missing_tables}. "
        "Confirm that LH_CapitalMarkets_Bronze is attached as an additional "
        "Lakehouse, that it is schema-enabled, and that the tables are in dbo. "
        "If the Lakehouse is not schema-enabled, change bronze_table_name() "
        "to return f'{BRONZE_LAKEHOUSE}.{table_name}'."
    )

for table_name in SOURCE_TABLES:
    print("\\n" + "=" * 70)
    print(f"BRONZE TABLE: {table_name}")
    print("=" * 70)
    source_table_df = spark.table(bronze_table_name(table_name))
    source_table_df.printSchema()
    display(source_table_df.limit(5))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Review before continuing
# 
# Inspect the schemas above. Confirm the business key columns and foreign-key columns match the configuration in Cell 2. If a key differs, update the corresponding candidates before proceeding.
# 
# **Casting behavior:** Bronze values are read as strings. Silver casts only columns recognized by `detect_type_family()`. The cast-error array is built and filtered with Spark SQL `filter(...)` so NULL entries do not turn the entire array into NULL. Do not change the validation expression to `array_remove(array, NULL)`; that can cause valid rows to be rejected.
# 
# Run the notebook from the top after reviewing the schemas. The transformation overwrites the five Silver dimension tables (`dim_client`, `dim_issuer`, `dim_exchange`, `dim_currency`, `dim_instrument`) and appends quarantine/audit records. Bronze is read-only.
# 
# 
# ## Initial SCD metadata
# 
# The initial full load adds SCD Type 2 columns to `dim_client`, `dim_issuer`, and `dim_instrument`. Each valid initial row is version `1`, `is_current = true`, and has a NULL `effective_end_date`. The initial effective date uses `onboarding_date` for clients, `ingestion_timestamp` for issuers, and `issue_date` for instruments. If the configured date is NULL, the ingestion date is used; if that is also unavailable, the notebook run date is used. `record_hash` is calculated from business attributes and excludes ingestion/processing metadata. `dim_exchange` and `dim_currency` remain Type 1 latest-state dimensions.


# CELL ********************

# ------------------------------------------------------------
# HELPER FUNCTIONS
# ------------------------------------------------------------

def silver_table_name(source_entity):
    """Resolve a Bronze source entity to its Silver dim_* table name."""
    try:
        return SILVER_TABLE_MAP[source_entity]
    except KeyError:
        raise ValueError(f"No Silver table mapping configured for '{source_entity}'.")

def normalize_column_name(name):
    """Convert source headers to lower_snake_case."""
    value = re.sub(r"([a-z0-9])([A-Z])", r"\\1_\\2", name.strip())
    value = re.sub(r"[^A-Za-z0-9]+", "_", value)
    value = re.sub(r"_+", "_", value).strip("_").lower()
    if not value:
        raise ValueError(f"Column name '{name}' becomes empty after normalization.")
    return value


def normalize_columns(df):
    """Normalize headers and fail if two source headers collide."""
    original = df.columns
    normalized = [normalize_column_name(c) for c in original]

    if len(normalized) != len(set(normalized)):
        collisions = sorted({
            c for c in normalized if normalized.count(c) > 1
        })
        raise ValueError(
            f"Column-name collision after normalization: {collisions}. "
            f"Original columns: {original}"
        )

    for old_name, new_name in zip(original, normalized):
        if old_name != new_name:
            df = df.withColumnRenamed(old_name, new_name)

    return df


def resolve_column(columns, candidates):
    """Return first matching candidate from a normalized column list."""
    available = set(columns)
    for candidate in candidates:
        normalized = normalize_column_name(candidate)
        if normalized in available:
            return normalized
    return None


def resolve_primary_key(entity, columns):
    key = resolve_column(
        columns,
        PRIMARY_KEY_CANDIDATES.get(entity, [])
    )
    if key is None:
        raise ValueError(
            f"Could not resolve primary/business key for '{entity}'. "
            f"Available columns: {columns}. "
            "Update PRIMARY_KEY_CANDIDATES in Cell 2."
        )
    return key


def quote_col(column_name):
    return F.col("`" + column_name.replace("`", "``") + "`")


def detect_type_family(column_name):
    """Infer a conservative target type from normalized column names."""
    c = column_name.lower()

    if c in {
        "created_at", "updated_at", "modified_at", "ingestion_timestamp",
        "last_update_timestamp", "updated_timestamp"
    } or c.endswith("_timestamp"):
        return "timestamp"

    if c.endswith("_date") or c in {
        "date", "incorporation_date", "maturity_date", "issue_date",
        "listing_date", "birth_date"
    }:
        return "date"

    if any(token in c for token in [
        "amount", "price", "rate", "yield", "coupon", "spread",
        "percentage", "percent", "market_cap", "face_value"
    ]):
        return "decimal"

    if c.endswith("_count") or c.endswith("_quantity") or c in {
        "quantity", "tenor_days", "lot_size"
    }:
        return "long"

    return "string"


def add_initial_scd_metadata(df, entity, primary_key):
    """Add first-version SCD2 metadata to configured Type 2 dimensions."""
    scd_type = SCD_TYPE_BY_ENTITY.get(entity, "TYPE1")
    if scd_type != "TYPE2":
        return df

    effective_column = SCD_EFFECTIVE_DATE_COLUMNS.get(entity)
    if not effective_column:
        raise ValueError(
            f"No initial effective-date column configured for Type 2 entity '{entity}'."
        )

    if effective_column not in df.columns:
        raise ValueError(
            f"Configured effective-date column '{effective_column}' is missing "
            f"from '{entity}'. Available columns: {df.columns}"
        )

    # Exclude ingestion/processing metadata from the hash so that a new file
    # arrival alone does not create a new business version.
    tracked_columns = [
        c for c in df.columns
        if c != primary_key and c not in SCD_TECHNICAL_SOURCE_COLUMNS
        and not c.startswith("silver_")
    ]
    if tracked_columns:
        hash_payload = F.to_json(
            F.struct(*[quote_col(c).alias(c) for c in tracked_columns]),
            options={"ignoreNullFields": "false"}
        )
        record_hash = F.sha2(hash_payload, 256)
    else:
        record_hash = F.sha2(F.lit("{}"), 256)

    run_date = RUN_TIMESTAMP.date()
    effective_start = F.coalesce(
        quote_col(effective_column).cast("date"),
        F.col("ingestion_timestamp").cast("date")
            if "ingestion_timestamp" in df.columns
            else F.lit(None).cast("date"),
        F.lit(run_date).cast("date")
    )

    return (
        df
        .withColumn("effective_start_date", effective_start.cast("date"))
        .withColumn("effective_end_date", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True).cast("boolean"))
        .withColumn("version_number", F.lit(1).cast("int"))
        .withColumn("record_hash", record_hash.cast("string"))
        .withColumn("created_timestamp", F.lit(RUN_TIMESTAMP).cast("timestamp"))
        .withColumn("updated_timestamp", F.lit(RUN_TIMESTAMP).cast("timestamp"))
    )


def cast_silver_types(df):
    """Cast recognized date/numeric fields while retaining other fields as strings."""
    cast_rules = {}

    for column_name in df.columns:
        if column_name.startswith("silver_") or column_name in {
            "silver_run_id", "silver_processed_at"
        }:
            continue

        family = detect_type_family(column_name)
        if family == "date":
            cast_rules[column_name] = "date"
        elif family == "timestamp":
            cast_rules[column_name] = "timestamp"
        elif family == "decimal":
            cast_rules[column_name] = "decimal(24,8)"
        elif family == "long":
            cast_rules[column_name] = "bigint"

    for column_name, target_type in cast_rules.items():
        df = df.withColumn(
            column_name,
            F.expr(
                f"try_cast(`{column_name.replace('`', '``')}` AS {target_type})"
            )
        )

    return df, cast_rules


def add_rejection_reason(df, primary_key):
    """Build row-level rejection reasons for null business key and failed casts."""
    reasons = []

    reasons.append(
        F.when(
            quote_col(primary_key).isNull() |
            (F.trim(quote_col(primary_key).cast("string")) == ""),
            F.lit("NULL_OR_BLANK_BUSINESS_KEY")
        )
    )

    # A failed cast is identified using the original raw value snapshot,
    # assembled before casting in transform_reference_entity().
    if "_silver_cast_errors" in df.columns:
        reasons.append(
            F.when(
                F.size(F.col("_silver_cast_errors")) > 0,
                F.concat(
                    F.lit("INVALID_TYPE_CAST:"),
                    F.concat_ws(",", F.col("_silver_cast_errors"))
                )
            )
        )

    return df.withColumn(
        "rejection_reason",
        F.concat_ws(";", *reasons)
    )


print("Silver helper functions defined.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# TRANSFORM ONE REFERENCE ENTITY
# ------------------------------------------------------------

def transform_reference_entity(entity):
    print("\n" + "=" * 80)
    print(f"Transforming reference entity: {entity}")
    print("=" * 80)

    source_df = spark.table(bronze_table_name(entity))
    source_df = normalize_columns(source_df)

    # Preserve the raw string values for type-cast quality checks.
    raw_columns = source_df.columns
    raw_df = source_df.select(
        *[quote_col(c).cast("string").alias(c) for c in raw_columns]
    )

    primary_key = resolve_primary_key(entity, source_df.columns)
    print(f"Resolved business key: {primary_key}")

    # Detect recognized typed columns and identify nonblank values
    # that fail conversion. Cast failures are retained in quarantine.
    cast_rules = {}
    cast_error_exprs = []

    for c in raw_columns:
        family = detect_type_family(c)
        target_type = {
            "date": "date",
            "timestamp": "timestamp",
            "decimal": "decimal(24,8)",
            "long": "bigint"
        }.get(family)

        if target_type:
            cast_rules[c] = target_type
            invalid_expr = (
                (F.col(c).isNotNull()) &
                (F.trim(F.col(c)) != "") &
                F.expr(
                    f"try_cast(`{c.replace('`', '``')}` AS {target_type})"
                ).isNull()
            )
            cast_error_exprs.append(
                F.when(invalid_expr, F.lit(c))
            )

    if cast_error_exprs:
        # Build the array first, then remove NULL elements using Spark SQL.
        # array_remove(array, NULL) can itself return NULL in Spark, which
        # makes size(_silver_cast_errors) NULL and incorrectly rejects rows.
        raw_df = raw_df.withColumn(
            "_silver_cast_errors",
            F.array(*cast_error_exprs)
        ).withColumn(
            "_silver_cast_errors",
            F.expr(
                "filter(_silver_cast_errors, x -> x IS NOT NULL)"
            )
        )
    else:
        raw_df = raw_df.withColumn(
            "_silver_cast_errors",
            F.array().cast("array<string>")
        )

    print(f"Recognized cast rules for {entity}: {cast_rules}")

    # Cast recognized fields after capturing invalid values.
    for c, target_type in cast_rules.items():
        raw_df = raw_df.withColumn(
            c,
            F.expr(
                f"try_cast(`{c.replace('`', '``')}` AS {target_type})"
            )
        )

    # Deduplicate by business key. Prefer most recently updated record,
    # otherwise use the Bronze ingestion timestamp when present.
    updated_col = resolve_column(
        raw_columns,
        UPDATED_AT_CANDIDATES
    )

    if updated_col:
        ordering_col = F.col(updated_col).desc_nulls_last()
    elif "ingestion_timestamp" in raw_columns:
        ordering_col = F.col("ingestion_timestamp").desc_nulls_last()
    else:
        ordering_col = F.lit(1)

    dedupe_window = Window.partitionBy(primary_key).orderBy(ordering_col)

    ranked_df = raw_df.withColumn(
        "_silver_dedupe_rank",
        F.row_number().over(dedupe_window)
    )

    duplicate_df = (
        ranked_df
        .filter(F.col("_silver_dedupe_rank") > 1)
        .drop("_silver_dedupe_rank")
        .withColumn("rejection_reason", F.lit("DUPLICATE_BUSINESS_KEY"))
    )

    deduped_df = (
        ranked_df
        .filter(F.col("_silver_dedupe_rank") == 1)
        .drop("_silver_dedupe_rank")
    )

    # Business-key and conversion validation.
    valid_key = (
        quote_col(primary_key).isNotNull() &
        (F.trim(quote_col(primary_key).cast("string")) != "")
    )

    cast_ok = F.coalesce(
        F.size(F.col("_silver_cast_errors")) == 0,
        F.lit(False)
    )

    valid_df = deduped_df.filter(valid_key & cast_ok)
    invalid_df = deduped_df.filter(~valid_key | ~cast_ok)

    invalid_df = invalid_df.withColumn(
        "rejection_reason",
        F.concat_ws(
            ";",
            F.when(~valid_key, F.lit("NULL_OR_BLANK_BUSINESS_KEY")),
            F.when(
                ~cast_ok,
                F.concat(
                    F.lit("INVALID_TYPE_CAST:"),
                    F.concat_ws(",", F.col("_silver_cast_errors"))
                )
            )
        )
    )

    # Append Silver technical metadata.
    valid_df = (
        valid_df
        .drop("_silver_cast_errors")
        .withColumn("silver_run_id", F.lit(RUN_ID))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    # Initialize SCD metadata for Type 2 dimensions on the initial full load.
    # Type 1 dimensions retain the existing latest-state structure.
    valid_df = add_initial_scd_metadata(
        valid_df,
        entity=entity,
        primary_key=primary_key
    )

    # Quarantine schema is source columns + diagnostic metadata.
    quarantine_columns = [
        c for c in invalid_df.columns
        if c != "_silver_cast_errors"
    ]

    invalid_quarantine = (
        invalid_df
        .drop("_silver_cast_errors")
        .withColumn("silver_run_id", F.lit(RUN_ID))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    duplicate_quarantine = (
        duplicate_df
        .drop("_silver_cast_errors")
        .withColumn("silver_run_id", F.lit(RUN_ID))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    quarantine_df = invalid_quarantine.unionByName(
        duplicate_quarantine,
        allowMissingColumns=True
    )

    # Persist cleansed reference entity using the Silver dim_* naming convention.
    silver_entity_table = silver_table_name(entity)
    (
        valid_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(silver_entity_table)
    )

    quarantine_table = QUARANTINE_PREFIX + entity
    (
        quarantine_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(quarantine_table)
    )

    # Metrics are evaluated only after writing; these counts are useful
    # for the reference datasets, which are relatively small.
    source_count = source_df.count()
    silver_count = valid_df.count()
    quarantine_count = quarantine_df.count()
    duplicate_count = duplicate_df.count()
    invalid_count = invalid_df.count()

    result = {
        "entity": entity,
        "silver_table": silver_entity_table,
        "primary_key": primary_key,
        "source_count": source_count,
        "silver_count": silver_count,
        "quarantine_count": quarantine_count,
        "duplicate_count": duplicate_count,
        "invalid_count": invalid_count,
        "status": "SUCCESS",
        "error_message": None
    }

    print(f"Bronze source: {entity} | Silver target: {silver_entity_table}")
    print(result)
    return result


print("Reference transformation function defined.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Foreign-key validation design
# 
# Reference entities are written to Silver using `dim_*` names and must be processed in dependency order: clients, exchanges, currencies, issuers, then instruments. This allows child records to be checked against already-created Silver parent tables.
# 
# The foreign-key checks below are configurable. They run only when the configured source FK and target key can be resolved. If the generator uses a different field name, update the candidate list rather than disabling referential integrity.


# CELL ********************

# ------------------------------------------------------------
# PROCESS REFERENCE TABLES IN DEPENDENCY ORDER
# ------------------------------------------------------------

PROCESS_ORDER = [
    "clients",
    "exchanges",
    "currencies",
    "issuers",
    "instruments"
]

transformation_results = []

for entity in PROCESS_ORDER:
    transformation_results.append(
        transform_reference_entity(entity)
    )

print("Reference transformations completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FOREIGN-KEY VALIDATION AND QUARANTINE
# ------------------------------------------------------------

def apply_foreign_key_check(
    child_table,
    parent_table,
    child_fk_candidates,
    parent_key_candidates
):
    """Validate FK values between Silver dim_* tables; quarantine by source entity."""

    child_silver_table = silver_table_name(child_table)
    parent_silver_table = silver_table_name(parent_table)

    child_df = spark.table(child_silver_table)
    parent_df = spark.table(parent_silver_table)

    child_fk = resolve_column(
        child_df.columns,
        child_fk_candidates
    )
    parent_key = resolve_column(
        parent_df.columns,
        parent_key_candidates
    )

    if not child_fk or not parent_key:
        print(
            f"SKIPPED FK check {child_silver_table} -> {parent_silver_table}: "
            f"could not resolve columns. Child columns={child_df.columns}; "
            f"parent columns={parent_df.columns}"
        )
        return {
            "relationship": f"{child_silver_table}.{child_fk} -> {parent_silver_table}.{parent_key}",
            "checked": False,
            "orphan_count": None
        }

    parent_keys = (
        parent_df
        .select(F.col(parent_key).cast("string").alias("_parent_key"))
        .filter(F.col("_parent_key").isNotNull())
        .distinct()
    )

    child_with_key = child_df.withColumn(
        "_fk_check_value",
        F.col(child_fk).cast("string")
    )

    non_null_child = child_with_key.filter(
        F.col("_fk_check_value").isNotNull() &
        (F.trim(F.col("_fk_check_value")) != "")
    )

    null_fk = child_with_key.filter(
        F.col("_fk_check_value").isNull() |
        (F.trim(F.col("_fk_check_value")) == "")
    ).withColumn(
        "rejection_reason",
        F.lit(f"NULL_FOREIGN_KEY:{child_fk}")
    )

    orphan_rows = (
        non_null_child
        .join(
            parent_keys,
            non_null_child["_fk_check_value"] == parent_keys["_parent_key"],
            "left_anti"
        )
        .withColumn(
            "rejection_reason",
            F.lit(f"ORPHAN_FOREIGN_KEY:{child_fk}->{parent_table}.{parent_key}")
        )
    )

    rejects = (
        null_fk.unionByName(orphan_rows, allowMissingColumns=True)
        .drop("_fk_check_value")
        .withColumn("silver_run_id", F.lit(RUN_ID))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    reject_count = rejects.count()

    if reject_count > 0:
        (
            rejects.write
            .format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(QUARANTINE_PREFIX + child_table)
        )

        rejected_keys = (
            rejects.select(F.col(child_fk).cast("string").alias("_bad_key"))
            .filter(F.col("_bad_key").isNotNull())
            .distinct()
        )

        # Remove rejected rows from the Silver child table for this run.
        # This operation is performed by rewriting the remaining valid set.
        remaining = (
            child_with_key.join(
                rejected_keys,
                child_with_key["_fk_check_value"] == rejected_keys["_bad_key"],
                "left_anti"
            )
            .drop("_fk_check_value")
        )

        # Also remove null/blank FK rows.
        remaining = remaining.filter(
            F.col(child_fk).isNotNull() &
            (F.trim(F.col(child_fk).cast("string")) != "")
        )

        (
            remaining.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(child_silver_table)
        )

    result = {
        "relationship": f"{child_silver_table}.{child_fk} -> {parent_silver_table}.{parent_key}",
        "checked": True,
        "orphan_count": reject_count
    }

    print(result)
    return result


fk_results = []

fk_results.append(
    apply_foreign_key_check(
        child_table="issuers",
        parent_table="clients",
        child_fk_candidates=FOREIGN_KEY_CANDIDATES[("issuers", "clients")],
        parent_key_candidates=PRIMARY_KEY_CANDIDATES["clients"]
    )
)

fk_results.append(
    apply_foreign_key_check(
        child_table="instruments",
        parent_table="issuers",
        child_fk_candidates=FOREIGN_KEY_CANDIDATES[("instruments", "issuers")],
        parent_key_candidates=PRIMARY_KEY_CANDIDATES["issuers"]
    )
)

fk_results.append(
    apply_foreign_key_check(
        child_table="instruments",
        parent_table="exchanges",
        child_fk_candidates=FOREIGN_KEY_CANDIDATES[("instruments", "exchanges")],
        parent_key_candidates=PRIMARY_KEY_CANDIDATES["exchanges"]
    )
)

fk_results.append(
    apply_foreign_key_check(
        child_table="instruments",
        parent_table="currencies",
        child_fk_candidates=FOREIGN_KEY_CANDIDATES[("instruments", "currencies")],
        parent_key_candidates=PRIMARY_KEY_CANDIDATES["currencies"]
    )
)

display(spark.createDataFrame(fk_results))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BUILD AND APPEND SILVER AUDIT
# ------------------------------------------------------------

audit_rows = []

for result in transformation_results:
    audit_rows.append((
        RUN_ID,
        result["entity"],
        result["primary_key"],
        result["source_count"],
        result["silver_count"],
        result["quarantine_count"],
        result["duplicate_count"],
        result["invalid_count"],
        result["status"],
        result["error_message"],
        RUN_TIMESTAMP
    ))

audit_schema = (
    "run_id STRING, entity STRING, business_key STRING, "
    "source_count LONG, silver_count LONG, quarantine_count LONG, "
    "duplicate_count LONG, invalid_count LONG, status STRING, "
    "error_message STRING, audit_timestamp TIMESTAMP"
)

audit_df = spark.createDataFrame(audit_rows, schema=audit_schema)

(
    audit_df.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(SILVER_AUDIT_TABLE)
)

display(audit_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FINAL VALIDATION
# ------------------------------------------------------------

print("Silver dimension tables:")
for entity in PROCESS_ORDER:
    target_table = silver_table_name(entity)
    print(f"\n{entity} -> {target_table}")
    display(spark.table(target_table).limit(5))

print("\nQuarantine table summaries:")
for entity in PROCESS_ORDER:
    quarantine_table = QUARANTINE_PREFIX + entity
    if quarantine_table.lower() in {
        row["tableName"].lower()
        for row in spark.sql("SHOW TABLES").collect()
    }:
        print(quarantine_table)
        display(
            spark.table(quarantine_table)
            .filter(F.col("silver_run_id") == RUN_ID)
            .groupBy("rejection_reason")
            .count()
        )

print("\nSilver reference audit:")
display(
    spark.table(SILVER_AUDIT_TABLE)
    .filter(F.col("run_id") == RUN_ID)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Important operational notes
# 
# 1. Attach `LH_CapitalMarkets_Silver` as the notebook's **default Lakehouse**.
# 2. Attach `LH_CapitalMarkets_Bronze` as an **additional Lakehouse**. The notebook reads from `LH_CapitalMarkets_Bronze.dbo.<table>` and writes to the default Silver Lakehouse. This assumes both Lakehouses are schema-enabled and their tables are in `dbo`. If Bronze is a non-schema Lakehouse, change `bronze_table_name()` in Cell 3 to return `f'{BRONZE_LAKEHOUSE}.{table_name}'`.
# 3. Run Cell 3 and inspect the actual schemas before transformation. Update the key candidate dictionaries in Cell 2 to match the generated CSV headers.
# 4. This reference notebook overwrites the five Silver dimension tables (`dim_client`, `dim_issuer`, `dim_exchange`, `dim_currency`, `dim_instrument`) on each run. Bronze source names remain unchanged; quarantine tables retain the `quarantine_<source_entity>` convention. It does not overwrite Bronze.
# 5. Quarantine tables are append-only and include `silver_run_id` and `rejection_reason`. Re-running a batch can append the same rejected rows again; production idempotency will be added with the incremental processing design.
# 6. The type rules are intentionally conservative and name-based. Review the resulting Silver schemas. Add explicit per-column type rules for any domain-specific fields not covered by the heuristics.
# 7. The foreign-key checks are configured for issuer → client and instrument → issuer/exchange/currency. Confirm the actual FK field names before running.
# 8. This notebook initializes SCD Type 2 metadata on `dim_client`, `dim_issuer`, and `dim_instrument` during the initial full load. `dim_exchange` and `dim_currency` remain Type 1. This notebook still uses full overwrite semantics; incremental SCD Type 2 / Type 1 Delta MERGE processing will be implemented separately after the initial load design is validated. Future transactional Silver datasets use `fact_*` names (for example, `fact_equity_trades` and `fact_bond_trades`).
# 
# **Do not proceed to trading transformations until the reference tables and foreign-key checks have been reviewed.**
# 
# \n## Validation behavior and reruns
# 
# - `INVALID_TYPE_CAST` is generated only when a nonblank source value cannot be converted to the inferred target type.
# - NULL and blank values are not classified as cast failures; mandatory business keys are validated separately.
# - The current foreign-key checks treat NULL/blank foreign keys as invalid for the configured relationships. This matches the synthetic generator's mandatory relationships. Revisit this policy if a relationship becomes optional.
# - Quarantine and audit tables append records. Filter by `silver_run_id` / `run_id` to inspect the current run; older quarantined records are retained.
# - The five Silver dimension tables are overwritten on each run, so rerunning the corrected notebook rebuilds them from Bronze.
# 
# 
# ## Initial SCD behavior and incremental processing boundary
# 
# - Type 2 entities: `clients` → `dim_client`, `issuers` → `dim_issuer`, and `instruments` → `dim_instrument`.
# - Type 1 entities: `exchanges` → `dim_exchange` and `currencies` → `dim_currency`.
# - The initial Type 2 version receives `version_number = 1`, `is_current = true`, and a NULL `effective_end_date`.
# - `record_hash` excludes `source_file_name`, `ingestion_timestamp`, `batch_id`, `load_type`, and Silver processing metadata.
# - This notebook is for the initial/full reference load. Do not use this overwrite notebook to process incremental batches after the SCD MERGE notebook is introduced.


# CELL ********************

from pyspark.sql import functions as F

for table in ["dim_client", "dim_issuer", "dim_instrument"]:

    df = spark.table(table)

    print(f"\n===== {table} =====")

    df.select(
        F.count("*").alias("total_records"),

        F.sum(
            F.when(
                F.col("is_current") &
                F.col("effective_end_date").isNotNull(), 1
            ).otherwise(0)
        ).alias("current_with_end_date"),

        F.sum(
            F.when(
                ~F.col("is_current") &
                F.col("effective_end_date").isNull(), 1
            ).otherwise(0)
        ).alias("historical_without_end_date")
    ).show()

    if table == "dim_client":
        expected = F.col("onboarding_date")

    elif table == "dim_issuer":
        expected = F.to_date("ingestion_timestamp")

    else:
        expected = F.coalesce(
            F.col("issue_date"),
            F.to_date("ingestion_timestamp")
        )

    print("Effective start date mismatches:")
    df.filter(
        F.col("effective_start_date") != expected
    ).count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
