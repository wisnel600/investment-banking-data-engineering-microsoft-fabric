# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ac1b4c2f-8ae3-4a36-903a-d3e388889b9a",
# META       "default_lakehouse_name": "LH_CapitalMarkets_Bronze",
# META       "default_lakehouse_workspace_id": "afbaa40d-b077-41f2-865c-23ebfdd05835",
# META       "known_lakehouses": [
# META         {
# META           "id": "ac1b4c2f-8ae3-4a36-903a-d3e388889b9a"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Capital Markets — Bronze Incremental Load
# 
# **Notebook:** `NB_CapitalMarkets_Bronze_Incremental_Load`  
# **Source:** ADLS Gen2 shortcut at `Files/incremental/<table_name>/`  
# **Target:** Attached `LH_CapitalMarkets_Bronze` Lakehouse
# 
# This notebook ingests the incremental CSV files for the Capital Markets source tables into their existing Bronze Delta tables.
# 
# ## Operating rules
# 
# - Reads only the explicitly listed incremental table folders.
# - Preserves source business values as strings, consistent with the Bronze initial-load design.
# - Adds `source_file_name`, `ingestion_timestamp`, `batch_id`, and `load_type`.
# - Uses **append** only. It never overwrites Bronze source tables.
# - Validates incoming business columns against the existing Bronze table schema.
# - Uses a dedicated file-level audit/ledger table for incremental ingestion.
# - Skips the clients CSV already loaded manually as batch `INCR_CLIENTS_001`.
# - Protects a rerun of the same batch/file from appending the same file twice.
# 
# **Important:** Attach `LH_CapitalMarkets_Bronze` as the default Lakehouse. The `incremental` folder must be visible under `Files` through the existing ADLS shortcut.


# CELL ********************

from datetime import datetime, timezone
import traceback

from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType
)

# -------------------------------------------------------------------
# CONFIGURATION
# -------------------------------------------------------------------

SOURCE_ROOT = "Files/capital-markets/incremental_data"
LOAD_TYPE = "INCREMENTAL"

# Batch IDs are generated per file from its SHA-256 content hash.
# No manual batch ID changes are required for future deliveries.
# Same content => same batch ID; changed content => new batch ID.
BATCH_ID_PREFIX = "INCR"

METADATA_COLUMNS = [
    "source_file_name",
    "ingestion_timestamp",
    "batch_id",
    "load_type"
]

TABLES = [
    "clients",
    "exchanges",
    "currencies",
    "issuers",  # New
    "instruments",
    "equity_trades",
    "bond_trades",
    "equity_market_prices",
    "bond_market_prices",
    "ipo_records",
    "debt_issuance",
    "settlements"
]

AUDIT_TABLE = "bronze_incremental_file_audit"

print("Bronze incremental ingestion configuration loaded.")
print(f"Source root : {SOURCE_ROOT}")
print("Batch IDs   : generated automatically from each file's SHA-256 hash")
print(f"Load type   : {LOAD_TYPE}")
print(f"Tables      : {len(TABLES)}")
print(f"Audit table : {AUDIT_TABLE}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# CREATE THE INCREMENTAL FILE AUDIT / IDEMPOTENCY LEDGER
# -------------------------------------------------------------------

audit_schema = StructType([
    StructField("batch_id", StringType(), False),
    StructField("table_name", StringType(), False),
    StructField("source_path", StringType(), False),
    StructField("source_file_name", StringType(), False),
    StructField("status", StringType(), False),
    StructField("rows_read", LongType(), True),
    StructField("rows_appended", LongType(), True),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("error_message", StringType(), True),
    StructField("audit_timestamp", TimestampType(), False)
])

empty_audit_df = spark.createDataFrame([], schema=audit_schema)

(
    empty_audit_df.write
    .format("delta")
    .mode("ignore")
    .saveAsTable(AUDIT_TABLE)
)

print(f"Audit/ledger table is ready: {AUDIT_TABLE}")
spark.table(AUDIT_TABLE).printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# DISCOVER FILES AND VALIDATE THE EXPECTED FOLDER STRUCTURE
# -------------------------------------------------------------------

def list_incremental_files(table_name):
    """Return CSV file paths directly inside one table's incremental folder."""
    folder_path = f"{SOURCE_ROOT}/{table_name}"

    try:
        items = notebookutils.fs.ls(folder_path)
    except Exception as exc:
        raise RuntimeError(
            f"Cannot access expected incremental folder: {folder_path}. "
            "Check the ADLS shortcut and folder name."
        ) from exc

    csv_files = [
        item.path
        for item in items
        if (not item.isDir) and item.name.lower().endswith(".csv")
    ]

    return sorted(csv_files)


discovered_files = {}
missing_or_empty_folders = []

for table_name in TABLES:
    file_paths = list_incremental_files(table_name)
    discovered_files[table_name] = file_paths

    if not file_paths:
        missing_or_empty_folders.append(table_name)

    print(f"{table_name}: {len(file_paths)} CSV file(s)")
    for file_path in file_paths:
        print(f"    {file_path}")

if missing_or_empty_folders:
    raise ValueError(
        "No CSV files were found in these expected table folders: "
        f"{missing_or_empty_folders}. "
        "Upload the files before running ingestion. "
        "No Bronze source tables have been changed."
    )

total_files = sum(len(paths) for paths in discovered_files.values())
print(f"\nTotal CSV files discovered: {total_files}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# HELPERS: AUDIT WRITING, FILE HASH, AND TARGET IDEMPOTENCY
# -------------------------------------------------------------------

def get_file_name(file_path):
    return file_path.rstrip("/").split("/")[-1]


def get_content_hash(source_path):
    """Return a deterministic SHA-256 hash of the complete source file."""
    hash_row = (
        spark.read
        .format("binaryFile")
        .load(source_path)
        .select(F.sha2(F.col("content"), 256).alias("content_hash"))
        .first()
    )

    if hash_row is None or not hash_row["content_hash"]:
        raise ValueError(f"Could not calculate content hash for {source_path}")

    return hash_row["content_hash"]


def make_batch_id(table_name, content_hash):
    """Stable per-table/per-content ID; changed file content gets a new ID."""
    return f"{BATCH_ID_PREFIX}_{table_name.upper()}_{content_hash[:16].upper()}"


def write_file_audit(
    batch_id,
    table_name,
    source_path,
    source_file_name,
    status,
    rows_read,
    rows_appended,
    start_time,
    end_time,
    error_message=None
):
    record = [(
        batch_id,
        table_name,
        source_path,
        source_file_name,
        status,
        rows_read,
        rows_appended,
        start_time,
        end_time,
        error_message[:4000] if error_message else None,
        datetime.now(timezone.utc)
    )]

    audit_df = spark.createDataFrame(record, schema=audit_schema)
    audit_df.write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)


def target_already_has_batch(table_name, batch_id):
    """Prevent the same content from being appended under another filename."""
    matching_count = (
        spark.table(table_name)
        .filter(
            (F.col("batch_id") == batch_id) &
            (F.col("load_type") == LOAD_TYPE)
        )
        .limit(1)
        .count()
    )
    return matching_count > 0


def target_existing_file_batches(table_name, source_file_name):
    """
    Generic legacy/retry guard. This also protects files loaded before this
    notebook existed, even when their batch IDs were assigned manually.
    """
    rows = (
        spark.table(table_name)
        .filter(
            (F.col("source_file_name") == source_file_name) &
            (F.col("load_type") == LOAD_TYPE)
        )
        .select("batch_id")
        .distinct()
        .limit(2)
        .collect()
    )
    return [row["batch_id"] for row in rows]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# HELPER: READ AND VALIDATE ONE CSV AGAINST ITS BRONZE TABLE
# -------------------------------------------------------------------

def read_and_validate_source(table_name, source_path):
    """
    Read one CSV with all source values as strings and ensure its business
    columns exactly match the existing Bronze table's non-metadata columns.
    """
    target_df = spark.table(table_name)
    target_columns = target_df.columns

    missing_metadata = [
        column for column in METADATA_COLUMNS
        if column not in target_columns
    ]

    if missing_metadata:
        raise ValueError(
            f"Target table {table_name} is missing expected Bronze metadata "
            f"columns: {missing_metadata}"
        )

    expected_business_columns = [
        column for column in target_columns
        if column not in METADATA_COLUMNS
    ]

    source_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "false")
        .option("mode", "FAILFAST")
        .load(source_path)
    )

    source_columns = source_df.columns

    if not source_columns:
        raise ValueError(f"No header/columns found in {source_path}")

    if len(source_columns) != len(set(source_columns)):
        raise ValueError(
            f"Duplicate column names detected in {source_path}: {source_columns}"
        )

    missing_columns = sorted(
        set(expected_business_columns) - set(source_columns)
    )
    unexpected_columns = sorted(
        set(source_columns) - set(expected_business_columns)
    )

    if missing_columns or unexpected_columns:
        raise ValueError(
            f"Schema mismatch for {table_name} from {source_path}. "
            f"Missing columns: {missing_columns}. "
            f"Unexpected columns: {unexpected_columns}. "
            "No automatic column dropping or renaming is performed."
        )

    # Match the target's business-column order.
    source_df = source_df.select(*expected_business_columns)

    return source_df, target_columns

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# INGEST ONE FILE INTO ITS EXISTING BRONZE DELTA TABLE
# -------------------------------------------------------------------

def ingest_one_file(table_name, source_path):
    source_file_name = get_file_name(source_path)
    start_time = datetime.now(timezone.utc)
    batch_id = None

    print("\n" + "=" * 90)
    print(f"TABLE : {table_name}")
    print(f"FILE  : {source_file_name}")
    print(f"PATH  : {source_path}")
    print("=" * 90)

    rows_read = None

    try:
        # Generic filename guard protects legacy/manual loads and retries.
        # This catches the previously appended clients file without any
        # clients-specific configuration or hard-coded batch ID.
        existing_batches = target_existing_file_batches(table_name, source_file_name)
        if existing_batches:
            existing_batch = existing_batches[0] or "LEGACY_BATCH_ID"
            print(
                "SKIPPED: this source filename is already present in Bronze "
                f"under batch {existing_batch}."
            )
            end_time = datetime.now(timezone.utc)
            write_file_audit(
                batch_id=existing_batch,
                table_name=table_name,
                source_path=source_path,
                source_file_name=source_file_name,
                status="SKIPPED_ALREADY_INGESTED",
                rows_read=None,
                rows_appended=0,
                start_time=start_time,
                end_time=end_time,
                error_message="Source filename already exists in the target Bronze table."
            )
            return {
                "table_name": table_name,
                "source_file_name": source_file_name,
                "batch_id": existing_batch,
                "status": "SKIPPED_ALREADY_INGESTED",
                "rows_read": None,
                "rows_appended": 0,
                "error_message": None
            }

        # Hash before loading. A rerun of identical bytes resolves to the same ID.
        content_hash = get_content_hash(source_path)
        batch_id = make_batch_id(table_name, content_hash)
        print(f"CONTENT SHA-256 : {content_hash}")
        print(f"GENERATED BATCH : {batch_id}")

        if target_already_has_batch(table_name, batch_id):
            print("SKIPPED: identical file content is already present in Bronze.")
            end_time = datetime.now(timezone.utc)
            write_file_audit(
                batch_id=batch_id,
                table_name=table_name,
                source_path=source_path,
                source_file_name=source_file_name,
                status="SKIPPED_ALREADY_INGESTED",
                rows_read=None,
                rows_appended=0,
                start_time=start_time,
                end_time=end_time,
                error_message="Target already contains this file content and batch."
            )
            return {
                "table_name": table_name,
                "source_file_name": source_file_name,
                "batch_id": batch_id,
                "status": "SKIPPED_ALREADY_INGESTED",
                "rows_read": None,
                "rows_appended": 0,
                "error_message": None
            }

        source_df, target_columns = read_and_validate_source(table_name, source_path)
        rows_read = source_df.count()
        if rows_read == 0:
            raise ValueError(f"CSV file contains zero data rows: {source_path}")

        prepared_df = (
            source_df
            .withColumn("source_file_name", F.lit(source_file_name))
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .withColumn("batch_id", F.lit(batch_id))
            .withColumn("load_type", F.lit(LOAD_TYPE))
            .select(*target_columns)
        )

        print(f"Rows to append: {rows_read}")
        prepared_df.write.format("delta").mode("append").option(
            "mergeSchema", "false"
        ).saveAsTable(table_name)

        end_time = datetime.now(timezone.utc)
        write_file_audit(
            batch_id=batch_id,
            table_name=table_name,
            source_path=source_path,
            source_file_name=source_file_name,
            status="SUCCESS",
            rows_read=rows_read,
            rows_appended=rows_read,
            start_time=start_time,
            end_time=end_time,
            error_message=None
        )

        print(f"SUCCESS: appended {rows_read} rows to {table_name}")
        return {
            "table_name": table_name,
            "source_file_name": source_file_name,
            "batch_id": batch_id,
            "status": "SUCCESS",
            "rows_read": rows_read,
            "rows_appended": rows_read,
            "error_message": None
        }

    except Exception as exc:
        end_time = datetime.now(timezone.utc)
        error_message = str(exc)
        print(f"FAILED: {table_name}/{source_file_name}")
        print(traceback.format_exc())

        try:
            write_file_audit(
                batch_id=batch_id or f"{BATCH_ID_PREFIX}_{table_name.upper()}_HASH_FAILED",
                table_name=table_name,
                source_path=source_path,
                source_file_name=source_file_name,
                status="FAILED",
                rows_read=rows_read,
                rows_appended=0,
                start_time=start_time,
                end_time=end_time,
                error_message=error_message
            )
        except Exception as audit_exc:
            print(f"Could not write failure audit: {audit_exc}")

        return {
            "table_name": table_name,
            "source_file_name": source_file_name,
            "batch_id": batch_id,
            "status": "FAILED",
            "rows_read": rows_read,
            "rows_appended": 0,
            "error_message": error_message[:4000]
        }


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# EXECUTE THE INCREMENTAL BRONZE LOAD
# -------------------------------------------------------------------

ingestion_results = []

for table_name in TABLES:
    for source_path in discovered_files[table_name]:
        ingestion_results.append(
            ingest_one_file(table_name=table_name, source_path=source_path)
        )

print("\n" + "=" * 90)
print("BRONZE INCREMENTAL INGESTION SUMMARY")
print("=" * 90)

success_count = sum(1 for r in ingestion_results if r["status"] == "SUCCESS")
skipped_count = sum(1 for r in ingestion_results if r["status"] == "SKIPPED_ALREADY_INGESTED")
failed_count = sum(1 for r in ingestion_results if r["status"] == "FAILED")

print(f"Files processed : {len(ingestion_results)}")
print(f"Successful      : {success_count}")
print(f"Skipped         : {skipped_count}")
print(f"Failed          : {failed_count}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# DISPLAY THIS RUN'S RESULTS AND AUDIT EVENTS
# -------------------------------------------------------------------

results_schema = StructType([
    StructField("table_name", StringType(), True),
    StructField("source_file_name", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("rows_read", LongType(), True),
    StructField("rows_appended", LongType(), True),
    StructField("error_message", StringType(), True)
])

results_rows = [
    (r["table_name"], r["source_file_name"], r["batch_id"], r["status"],
     r["rows_read"], r["rows_appended"], r["error_message"])
    for r in ingestion_results
]

results_df = spark.createDataFrame(results_rows, schema=results_schema)
display(results_df)

# Show audit rows for the files handled in this notebook run.
run_batch_ids = [r["batch_id"] for r in ingestion_results if r.get("batch_id")]
if run_batch_ids:
    display(
        spark.table(AUDIT_TABLE)
        .filter(F.col("batch_id").isin(run_batch_ids))
        .orderBy("table_name", "source_file_name", "audit_timestamp")
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# VERIFY BRONZE COUNTS AND PER-FILE BATCH ROWS
# -------------------------------------------------------------------

print("Bronze table counts after incremental ingestion:")
for table_name in TABLES:
    total_rows = spark.table(table_name).count()
    print(f"{table_name:25s} | total_rows={total_rows:>12,}")

print("\nRows associated with each generated batch ID:")
for result in ingestion_results:
    batch_id = result.get("batch_id")
    if not batch_id:
        continue
    batch_rows = (
        spark.table(result["table_name"])
        .filter(
            (F.col("batch_id") == batch_id) &
            (F.col("source_file_name") == result["source_file_name"]) &
            (F.col("load_type") == LOAD_TYPE)
        )
        .count()
    )
    print(
        f"{result['table_name']:25s} | {result['source_file_name']:40s} | "
        f"batch_rows={batch_rows:,} | batch_id={batch_id}"
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# -------------------------------------------------------------------
# PIPELINE-FRIENDLY COMPLETION CHECK
# -------------------------------------------------------------------

failed_files = [
    f"{result['table_name']}/{result['source_file_name']}"
    for result in ingestion_results
    if result["status"] == "FAILED"
]

if failed_files:
    raise Exception(
        "Bronze incremental ingestion completed with failures. "
        f"Failed files: {failed_files}. "
        f"Review {AUDIT_TABLE} for details."
    )

print(
    "Bronze incremental ingestion completed without file-level failures. "
    "Skipped files were already ingested and were not appended again."
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Operational notes
# 
# 1. Attach `LH_CapitalMarkets_Bronze` as the **default Lakehouse**.
# 2. Confirm the ADLS shortcut exposes `Files/incremental/`.
# 3. Keep folder names identical to the Bronze table names.
# 4. Any file whose source filename is already present in its target Bronze table is skipped. This generic guard also protects files loaded manually before this notebook was introduced.
# 5. **No batch ID edits are needed.** Each file receives a deterministic ID: `INCR_<TABLE>_<SHA256-prefix>`.
# 6. Re-running the same file bytes produces the same ID and is skipped. Changing the file content produces a new ID and is ingested as a new delivery.
# 7. If a delivery must be ingested again despite identical content, use a deliberate new delivery filename/version or implement an explicit reprocessing override after reviewing the existing Bronze rows.
# 8. The target Bronze source tables are append-only in this notebook. It does not perform business-key upserts or deletes.
# 9. The notebook validates exact business-column names. It does not silently drop unexpected columns or add missing business columns.
# 10. Source business values remain strings. Type casting, business-key validation, deduplication and referential-integrity checks belong in Silver.
# 11. File-level audit events are stored in `bronze_incremental_file_audit`; the original `bronze_ingestion_audit` table is left unchanged.
# 12. Idempotency uses two generic guards: an existing source filename in the target table protects legacy/manual loads, and a content-derived batch ID protects identical file contents even if uploaded under a different filename. Use a new filename for each new delivery; replacing an existing filename is intentionally treated as a repeat and skipped.
# 13. This notebook processes CSV files directly inside each table folder; it does not recursively scan nested subfolders.
# 14. Run the notebook after intended incremental CSV files have been uploaded through the ADLS shortcut.
# 
# **Scope:** Bronze incremental ingestion only. Silver SCD Type 1/Type 2 processing and fact MERGE logic remain in separate Silver notebooks.

