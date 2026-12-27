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
# META     },
# META     "warehouse": {}
# META   }
# META }

# MARKDOWN ********************

# # Capital Markets — Bronze Initial Load
# 
# **Notebook:** `NB_CapitalMarkets_Bronze_Initial_Load`  
# **Source:** ADLS Gen2 OneLake shortcut `Files/capital-markets`  
# **Target:** Attached `LH_CapitalMarkets_Bronze` Lakehouse
# 
# Discovers source CSV folders, preserves source values as strings, adds ingestion metadata, writes managed Delta tables, and appends an ingestion audit record.
# 
# **Important:** This is the baseline initial-load notebook. It uses `overwrite` for source tables. Do not use it for incremental batches. CDC folders are excluded by default; the illustrative CDC envelopes will be handled separately.


# CELL ********************

from datetime import datetime, timezone
import re
import traceback

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

# CONFIGURATION
SOURCE_ROOT = "Files/capital-markets"
BATCH_ID = "INITIAL_LOAD_001"
LOAD_TYPE = "INITIAL"
INCLUDE_CDC = False
WRITE_MODE = "overwrite"  # Initial baseline load only
AUDIT_TABLE = "bronze_ingestion_audit"

print("Bronze ingestion configuration loaded.")
print(f"Source root: {SOURCE_ROOT}")
print(f"Batch ID: {BATCH_ID}")
print(f"Load type: {LOAD_TYPE}")
print(f"Write mode: {WRITE_MODE}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


def discover_csv_folders(root_path):
    """Recursively return folders containing CSV files."""
    discovered = []

    EXCLUDED_FOLDERS = {"incremental_data"}

    def scan_folder(folder_path):
        try:
            items = notebookutils.fs.ls(folder_path)
        except Exception as e:
            raise RuntimeError(
                f"Unable to list source folder '{folder_path}': {e}"
            ) from e

        has_csv = any(
            (not item.isDir) and item.name.lower().endswith(".csv")
            for item in items
        )

        normalized_path = folder_path.rstrip("/")

        if has_csv:
            path_parts = normalized_path.lower().split("/")

            if (
                (INCLUDE_CDC or "cdc" not in path_parts)
                and not any(
                    part in EXCLUDED_FOLDERS
                    for part in path_parts
                )
            ):
                discovered.append(normalized_path)

        # Continue scanning nested folders.
        for item in items:
            if item.isDir:
                folder_name = item.name.strip("/").lower()

                if folder_name in EXCLUDED_FOLDERS:
                    continue

                if not INCLUDE_CDC and folder_name == "cdc":
                    continue

                scan_folder(item.path)

    scan_folder(root_path)
    return sorted(set(discovered))


source_folders = discover_csv_folders(SOURCE_ROOT)

print(f"Total source folders discovered: {len(source_folders)}")

for folder in source_folders:
    print(folder)

if not source_folders:
    raise ValueError(
        f"No CSV folders found under '{SOURCE_ROOT}'. "
        "Check the shortcut name and folder path."
    )


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def get_table_name(source_folder):
    """Use the leaf source folder name as the Bronze table name."""
    table_name = source_folder.rstrip("/").split("/")[-1].lower()
    if not re.match(r"^[a-z][a-z0-9_]*$", table_name):
        raise ValueError(f"Invalid Bronze table name: {table_name}")
    return table_name


table_mapping = [
    {"source_folder": folder, "table_name": get_table_name(folder)}
    for folder in source_folders
]

# Stop rather than silently overwrite if leaf folder names collide.
table_names = [item["table_name"] for item in table_mapping]
duplicates = sorted({name for name in table_names if table_names.count(name) > 1})

if duplicates:
    raise ValueError(
        f"Duplicate Bronze table names detected: {duplicates}. "
        "Resolve the naming collision before ingestion."
    )

print("Table mapping validated:")
for item in table_mapping:
    print(f"{item['source_folder']} -> {item['table_name']}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def ingest_to_bronze(source_folder, table_name):
    """Read a source CSV folder and write a managed Bronze Delta table."""
    print("=" * 80)
    print(f"Starting ingestion: {table_name}")
    print(f"Source: {source_folder}")
    print("=" * 80)

    start_time = datetime.now(timezone.utc)

    try:
        # Preserve incoming source values as strings. Silver handles type casting.
        df = (
            spark.read
            .format("csv")
            .option("header", "true")
            .option("inferSchema", "false")
            .option("multiLine", "false")
            .option("recursiveFileLookup", "false")
            .option("mode", "PERMISSIVE")
            .load(source_folder)
        )

        source_columns = df.columns
        if not source_columns:
            raise ValueError(f"No columns found in {source_folder}")

        # Add technical metadata without renaming source fields.
        df = (
            df
            .withColumn(
                "source_file_name",
                F.element_at(F.split(F.input_file_name(), "/"), -1)
            )
            .withColumn("ingestion_timestamp", F.current_timestamp())
            .withColumn("batch_id", F.lit(BATCH_ID))
            .withColumn("load_type", F.lit(LOAD_TYPE))
        )

        (
            df.write
            .format("delta")
            .mode(WRITE_MODE)
            .option("overwriteSchema", "true")
            .saveAsTable(table_name)
        )

        # Use Delta operation metrics if available; avoid a separate count() job.
        rows_written = None
        try:
            history = spark.sql(f"DESCRIBE HISTORY `{table_name}` LIMIT 1")
            latest_operation = history.first()
            operation_metrics = latest_operation["operationMetrics"] or {}
            output_rows = operation_metrics.get("numOutputRows")
            if output_rows is not None:
                rows_written = int(output_rows)
        except Exception as metric_error:
            print(f"Delta metrics unavailable for {table_name}: {metric_error}")

        end_time = datetime.now(timezone.utc)
        result = {
            "table_name": table_name,
            "source_folder": source_folder,
            "status": "SUCCESS",
            "rows_written": rows_written,
            "source_column_count": len(source_columns),
            "start_time": start_time,
            "end_time": end_time,
            "error_message": None
        }

        print(f"SUCCESS: {table_name}")
        print(f"Source columns: {len(source_columns)}")
        print(f"Rows written (when available): {rows_written}")
        return result

    except Exception as e:
        end_time = datetime.now(timezone.utc)
        result = {
            "table_name": table_name,
            "source_folder": source_folder,
            "status": "FAILED",
            "rows_written": None,
            "source_column_count": None,
            "start_time": start_time,
            "end_time": end_time,
            "error_message": str(e)[:4000]
        }
        print(f"FAILED: {table_name}")
        print(traceback.format_exc())
        return result

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Execute the initial load for all discovered source folders.
ingestion_results = []

for item in table_mapping:
    result = ingest_to_bronze(
        source_folder=item["source_folder"],
        table_name=item["table_name"]
    )
    ingestion_results.append(result)

success_count = sum(1 for r in ingestion_results if r["status"] == "SUCCESS")
failed_count = sum(1 for r in ingestion_results if r["status"] == "FAILED")

print("\n" + "=" * 80)
print("BRONZE INGESTION SUMMARY")
print("=" * 80)
print(f"Total datasets: {len(ingestion_results)}")
print(f"Successful: {success_count}")
print(f"Failed: {failed_count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Build an append-only audit DataFrame for this execution.
audit_schema = StructType([
    StructField("batch_id", StringType(), True),
    StructField("load_type", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("source_folder", StringType(), True),
    StructField("status", StringType(), True),
    StructField("rows_written", StringType(), True),
    StructField("source_column_count", StringType(), True),
    StructField("start_time", TimestampType(), True),
    StructField("end_time", TimestampType(), True),
    StructField("error_message", StringType(), True),
    StructField("audit_timestamp", TimestampType(), True)
])

audit_timestamp = datetime.now(timezone.utc)
audit_records = []

for result in ingestion_results:
    audit_records.append((
        BATCH_ID,
        LOAD_TYPE,
        result["table_name"],
        result["source_folder"],
        result["status"],
        str(result["rows_written"]) if result["rows_written"] is not None else None,
        str(result["source_column_count"]) if result["source_column_count"] is not None else None,
        result["start_time"],
        result["end_time"],
        result["error_message"],
        audit_timestamp
    ))

audit_df = spark.createDataFrame(audit_records, schema=audit_schema)
display(audit_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Append audit history; do not overwrite earlier audit records.
(
    audit_df.write
    .format("delta")
    .mode("append")
    .saveAsTable(AUDIT_TABLE)
)

print(f"Audit records appended to {AUDIT_TABLE}.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Verify tables created in the attached Bronze Lakehouse.
display(spark.sql("SHOW TABLES"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Inspect a representative Bronze table.
# Change the table name if your source folder has a different name.
df_equity_trades = spark.table("equity_trades")
print("Bronze equity_trades schema:")
df_equity_trades.printSchema()
display(df_equity_trades.limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Review the audit summary for this batch.
display(
    spark.sql(f'''
        SELECT
            batch_id,
            load_type,
            status,
            COUNT(*) AS total_tables,
            SUM(
                CASE
                    WHEN rows_written IS NOT NULL
                    THEN CAST(rows_written AS BIGINT)
                    ELSE 0
                END
            ) AS available_rows_written
        FROM {AUDIT_TABLE}
        WHERE batch_id = '{BATCH_ID}'
        GROUP BY batch_id, load_type, status
        ORDER BY status
    ''')
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Fail the notebook if any source table failed.
# Useful later when this notebook is orchestrated by a Fabric pipeline.
failed_tables = [
    r["table_name"]
    for r in ingestion_results
    if r["status"] == "FAILED"
]

if failed_tables:
    raise Exception(
        "Bronze ingestion completed with failures. "
        f"Failed tables: {failed_tables}"
    )

print("All Bronze datasets ingested successfully.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Operational notes
# 
# 1. Attach `LH_CapitalMarkets_Bronze` as the notebook's **default Lakehouse** before running.
# 2. Confirm the ADLS shortcut is named `capital-markets`, or update `SOURCE_ROOT` in Cell 1.
# 3. Run the discovery and mapping cells first. Confirm the folders and table names are correct before executing ingestion.
# 4. This notebook uses `overwrite` for the initial baseline. Re-running it replaces the corresponding Bronze tables with the files currently available in the source shortcut.
# 5. The audit table uses `append`, preserving prior audit records.
# 6. CDC folders are excluded by default. The generated CDC envelopes are illustrative and are not applied as row-level updates/deletes by this notebook.
# 7. No default partitioning is applied. Decide partition strategy after examining data volume and query patterns.
# 8. Incremental ingestion requires a separate notebook with batch tracking, idempotency and append/upsert handling.
# 
# For the Fabric Spark read/write pattern, see Microsoft's [Load data into your lakehouse with a notebook](https://learn.microsoft.com/en-us/fabric/data-engineering/lakehouse-notebook-load-data).

