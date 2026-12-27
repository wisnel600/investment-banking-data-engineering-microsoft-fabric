# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6ae48cfe-8ad1-4ddf-a3a3-1a02b443b3bf",
# META       "default_lakehouse_name": "LH_CapitalMarkets_Gold",
# META       "default_lakehouse_workspace_id": "afbaa40d-b077-41f2-865c-23ebfdd05835",
# META       "known_lakehouses": [
# META         {
# META           "id": "6ae48cfe-8ad1-4ddf-a3a3-1a02b443b3bf"
# META         },
# META         {
# META           "id": "fd26b488-f1f3-426b-b37f-568c361db103"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Capital Markets — Gold Incremental Load
# 
# **Source:** `LH_CapitalMarkets_Silver` (attach as an additional Lakehouse)  
# **Target:** `LH_CapitalMarkets_Gold` (set as the default Lakehouse)
# 
# This notebook incrementally applies successful Silver batches to the existing Gold dimensional model.
# 
# ## Design commitments
# - Never overwrite Gold business tables.
# - Preserve existing Gold table names and column schemas.
# - Preserve deterministic `xxhash64` surrogate keys based on natural keys.
# - Gold dimensions remain one row per natural key, reflecting the current Silver SCD2 version. Gold does not introduce version-based keys or historical SCD2 rows.
# - For Silver SCD2 dimensions, use the batch's changed natural keys to retrieve the current Silver rows. This is necessary because the expired Silver version retains its original batch metadata.
# - `dim_issuer` feeds both `dim_issuer` and the isolated `dim_ipo_issuer`.
# - Equity and bond market prices feed `fact_market_prices`; the validated matching grain is `asset_class + instrument_key + market_date_key`.
# - `fact_debt_issuances` remains in Silver and is not added to the existing Gold model.
# - The Gold audit tracks each source entity, target table, and batch separately.
# 
# ## Required setup
# 1. Attach `LH_CapitalMarkets_Silver` as an additional Lakehouse.
# 2. Set `LH_CapitalMarkets_Gold` as the default Lakehouse.
# 3. Run the notebook after the Silver incremental notebook has completed successfully.
# 4. Do not run concurrent copies of this notebook against the same Gold tables.


# MARKDOWN ********************

# ## 1. Configuration and preflight
# 
# This cell verifies the existing Gold targets and required Silver inputs. It does not create or overwrite Gold business tables.

# CELL ********************

from datetime import datetime, timezone
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, TimestampType
)

SILVER_LAKEHOUSE = "LH_CapitalMarkets_Silver"
GOLD_LAKEHOUSE = "LH_CapitalMarkets_Gold"

SILVER_AUDIT_TABLE = f"{SILVER_LAKEHOUSE}.dbo.silver_incremental_batch_audit"
GOLD_AUDIT_TABLE = "gold_incremental_batch_audit"

RUN_ID = "GOLD_INCR_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
RUN_TS = datetime.now(timezone.utc)

TECHNICAL_COLUMNS = {
    "silver_run_id", "silver_processed_at",
    "source_file_name", "ingestion_timestamp", "batch_id", "load_type"
}
SCD2_COLUMNS = {
    "effective_start_date", "effective_end_date", "is_current",
    "version_number", "record_hash", "created_timestamp", "updated_timestamp"
}

DIMENSION_CONFIG = {
    "clients": {
        "silver_table": "dim_client", "gold_targets": ["dim_client"],
        "natural_key": "client_id", "scd_type": "TYPE2",
        "surrogate_key": "client_key"
    },
    "issuers": {
        "silver_table": "dim_issuer", "gold_targets": ["dim_issuer", "dim_ipo_issuer"],
        "natural_key": "issuer_id", "scd_type": "TYPE2",
        "surrogate_key": "issuer_key"
    },
    "instruments": {
        "silver_table": "dim_instrument", "gold_targets": ["dim_instrument"],
        "natural_key": "instrument_id", "scd_type": "TYPE2",
        "surrogate_key": "instrument_key"
    },
    "exchanges": {
        "silver_table": "dim_exchange", "gold_targets": ["dim_exchange"],
        "natural_key": "exchange_id", "scd_type": "TYPE1",
        "surrogate_key": "exchange_key"
    },
    "currencies": {
        "silver_table": "dim_currency", "gold_targets": ["dim_currency"],
        "natural_key": "currency_code", "scd_type": "TYPE1",
        "surrogate_key": "currency_key"
    }
}

FACT_CONFIG = {
    "equity_trades": {
        "silver_table": "fact_equity_trades",
        "gold_table": "fact_equity_trades",
        "merge_key": ["trade_id"]
    },
    "bond_trades": {
        "silver_table": "fact_bond_trades",
        "gold_table": "fact_bond_trades",
        "merge_key": ["bond_trade_id"]
    },
    "equity_market_prices": {
        "silver_table": "fact_equity_market_prices",
        "gold_table": "fact_market_prices",
        "merge_key": ["asset_class", "instrument_key", "market_date_key"],
        "asset_class": "EQUITY"
    },
    "bond_market_prices": {
        "silver_table": "fact_bond_market_prices",
        "gold_table": "fact_market_prices",
        "merge_key": ["asset_class", "instrument_key", "market_date_key"],
        "asset_class": "BOND"
    },
    "settlements": {
        "silver_table": "fact_settlements",
        "gold_table": "fact_settlements",
        "merge_key": ["settlement_id"]
    },
    "ipo_records": {
        "silver_table": "fact_ipo",
        "gold_table": "fact_ipo",
        "merge_key": ["ipo_id"]
    }
}

GOLD_DIMENSION_TABLES = [
    "dim_client", "dim_issuer", "dim_ipo_issuer",
    "dim_instrument", "dim_exchange", "dim_currency", "dim_date"
]
GOLD_FACT_TABLES = [
    "fact_equity_trades", "fact_bond_trades",
    "fact_market_prices", "fact_settlements", "fact_ipo"
]

def resolve_silver_table(table_name):
    candidates = [
        f"{SILVER_LAKEHOUSE}.dbo.{table_name}",
        f"{SILVER_LAKEHOUSE}.{table_name}"
    ]
    last_error = None
    for candidate in candidates:
        try:
            return spark.table(candidate)
        except Exception as exc:
            last_error = exc
    raise ValueError(f"Cannot resolve Silver table {table_name}: {last_error}")

def gold_table_exists(table_name):
    try:
        spark.table(table_name).limit(0)
        return True
    except Exception:
        return False

required_silver = (
    [v["silver_table"] for v in DIMENSION_CONFIG.values()] +
    [v["silver_table"] for v in FACT_CONFIG.values()]
)
missing_silver = []
for table_name in sorted(set(required_silver)):
    try:
        resolve_silver_table(table_name).limit(0)
    except Exception as exc:
        missing_silver.append((table_name, str(exc)[:250]))

missing_gold = [t for t in GOLD_DIMENSION_TABLES + GOLD_FACT_TABLES
                if not gold_table_exists(t)]

if missing_silver:
    raise ValueError(f"Required Silver inputs are missing: {missing_silver}")
if missing_gold:
    raise ValueError(
        f"Existing Gold targets are missing: {missing_gold}. "
        "Run the Gold initial dimensional-model notebook first."
    )

if not gold_table_exists(SILVER_AUDIT_TABLE):
    raise ValueError(f"Silver audit table not found: {SILVER_AUDIT_TABLE}")

print("Preflight successful.")
print("Run ID:", RUN_ID)
print("Silver inputs:", sorted(set(required_silver)))
print("Gold targets:", GOLD_DIMENSION_TABLES + GOLD_FACT_TABLES)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Create and inspect the Gold incremental audit
# 
# The audit key is `(source_entity, target_table, batch_id)`. This allows one Silver source batch to update more than one Gold target without confusing completion state.

# CELL ********************

gold_audit_schema = StructType([
    StructField("run_id", StringType(), True),
    StructField("source_entity", StringType(), True),
    StructField("target_table", StringType(), True),
    StructField("batch_id", StringType(), True),
    StructField("source_file_name", StringType(), True),
    StructField("source_count", LongType(), True),
    StructField("inserted_or_updated_count", LongType(), True),
    StructField("status", StringType(), True),
    StructField("audit_timestamp", TimestampType(), True),
    StructField("error_message", StringType(), True)
])

if not gold_table_exists(GOLD_AUDIT_TABLE):
    (spark.createDataFrame([], gold_audit_schema)
         .write.format("delta").mode("overwrite")
         .saveAsTable(GOLD_AUDIT_TABLE))

def append_gold_audit(source_entity, target_table, batch_id, source_file_name,
                      source_count, changed_count, status="SUCCESS", error=None):
    row = [(
        RUN_ID, source_entity, target_table, str(batch_id),
        source_file_name, int(source_count), int(changed_count),
        status, RUN_TS, error
    )]
    (spark.createDataFrame(row, gold_audit_schema)
         .write.format("delta").mode("append")
         .saveAsTable(GOLD_AUDIT_TABLE))

print("Gold audit table ready:", GOLD_AUDIT_TABLE)
display(spark.table(GOLD_AUDIT_TABLE).orderBy(F.desc("audit_timestamp")).limit(10))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Discover successful Silver batches not yet applied to Gold
# 
# Silver's audit is the authoritative batch ledger. We select only successful Silver batches, then anti-join against successful Gold audit records.
# 
# Failed Gold batches remain eligible for retry. A batch may legitimately produce zero changed Gold rows, for example when a Type 2 dimension receives unchanged business attributes.

# CELL ********************

silver_audit = spark.table(SILVER_AUDIT_TABLE)

required_audit_columns = {
    "source_entity", "target_table", "batch_id",
    "source_file_name", "source_count", "status"
}
missing_audit_columns = required_audit_columns - set(silver_audit.columns)
if missing_audit_columns:
    raise ValueError(
        f"Silver audit is missing required columns: {sorted(missing_audit_columns)}"
    )

gold_done = (
    spark.table(GOLD_AUDIT_TABLE)
         .filter(F.upper(F.col("status")) == "SUCCESS")
         .select("source_entity", "target_table", "batch_id")
         .distinct()
)

# Source entity names are those used by the Silver incremental notebook.
source_to_targets = []
for entity, cfg in DIMENSION_CONFIG.items():
    for target in cfg["gold_targets"]:
        source_to_targets.append((entity, target))
for entity, cfg in FACT_CONFIG.items():
    source_to_targets.append((entity, cfg["gold_table"]))

mapping_schema = "source_entity STRING, target_table STRING"
mapping_df = spark.createDataFrame(source_to_targets, mapping_schema)

pending = (
    silver_audit
    .filter(F.upper(F.col("status")) == "SUCCESS")
    .select(
        F.col("source_entity"),
        F.col("batch_id").cast("string").alias("batch_id"),
        F.col("source_file_name"),
        F.col("source_count").cast("long").alias("source_count")
    )
    .dropDuplicates(["source_entity", "batch_id"])
    .join(mapping_df, "source_entity", "inner")
    .join(gold_done, ["source_entity", "target_table", "batch_id"], "left_anti")
    .orderBy("source_entity", "batch_id", "target_table")
)

print("Pending source/target batch combinations:", pending.count())
display(pending)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Shared transformation and MERGE helpers
# 
# The helpers below preserve the existing Gold schema. They never add or remove columns from a Gold target.

# CELL ********************

def remove_silver_metadata(df):
    drop_cols = [c for c in df.columns if c.lower() in TECHNICAL_COLUMNS]
    return df.drop(*drop_cols)

def select_existing_gold_columns(df, gold_table):
    target_columns = spark.table(gold_table).columns
    missing = [c for c in target_columns if c not in df.columns]
    if missing:
        raise ValueError(
            f"{gold_table}: transformed source is missing Gold columns {missing}. "
            f"Available columns: {df.columns}"
        )
    return df.select(*target_columns)

def attach_dimension_key(
    df, dimension_table, fact_natural_key, dimension_natural_key,
    surrogate_key, output_key, required=True
):
    if fact_natural_key not in df.columns:
        if required:
            raise ValueError(
                f"Missing fact key {fact_natural_key}; columns={df.columns}"
            )
        return df.withColumn(output_key, F.lit(None).cast("long"))

    dim = spark.table(dimension_table).select(
        F.col(dimension_natural_key).cast("string").alias("__dim_nk"),
        F.col(surrogate_key).alias(output_key)
    )
    result = (
        df.join(
            dim,
            df[fact_natural_key].cast("string") == F.col("__dim_nk"),
            "left"
        ).drop("__dim_nk")
    )

    if required and result.filter(F.col(output_key).isNull()).limit(1).count():
        raise ValueError(
            f"Unmatched dimension relationship: {fact_natural_key} -> "
            f"{dimension_table}.{dimension_natural_key}"
        )
    return result

def attach_instrument_context(df):
    if "instrument_id" not in df.columns:
        raise ValueError(f"instrument_id missing; columns={df.columns}")

    instrument_lookup = spark.table("dim_instrument").select(
        "instrument_id",
        F.col("issuer_id").alias("__instrument_issuer_id"),
        F.col("exchange_id").alias("__instrument_exchange_id")
    )
    result = df.join(instrument_lookup, "instrument_id", "left")

    if result.filter(F.col("__instrument_issuer_id").isNull()).limit(1).count():
        raise ValueError("An instrument_id could not be resolved to Gold dim_instrument.")

    result = attach_dimension_key(
        result, "dim_instrument", "instrument_id", "instrument_id",
        "instrument_key", "instrument_key"
    )
    result = attach_dimension_key(
        result, "dim_issuer", "__instrument_issuer_id", "issuer_id",
        "issuer_key", "issuer_key"
    )
    result = attach_dimension_key(
        result, "dim_exchange", "__instrument_exchange_id", "exchange_id",
        "exchange_key", "exchange_key"
    )
    return result.drop("__instrument_issuer_id", "__instrument_exchange_id")

def attach_date_key(df, source_date_column, output_key):
    if source_date_column not in df.columns:
        raise ValueError(
            f"Date column {source_date_column} missing; columns={df.columns}"
        )
    return df.withColumn(
        output_key,
        F.date_format(F.col(source_date_column).cast("date"), "yyyyMMdd").cast("int")
    )

def merge_gold(source_df, target_table, merge_keys):
    target_columns = spark.table(target_table).columns
    source_df = source_df.select(*target_columns)

    null_condition = None
    for key in merge_keys:
        condition = F.col(key).isNull()
        null_condition = condition if null_condition is None else (null_condition | condition)
    if source_df.filter(null_condition).limit(1).count():
        raise ValueError(f"NULL merge key found for {target_table}: {merge_keys}")

    duplicate_condition = (
        source_df.groupBy(*merge_keys).count()
                  .filter(F.col("count") > 1).limit(1).count()
    )
    if duplicate_condition:
        raise ValueError(
            f"Duplicate source merge keys for {target_table}: {merge_keys}"
        )

    updates = {c: f"s.`{c}`" for c in target_columns if c not in merge_keys}
    inserts = {c: f"s.`{c}`" for c in target_columns}

    condition = " AND ".join([f"t.`{k}` = s.`{k}`" for k in merge_keys])
    (
        DeltaTable.forName(spark, target_table).alias("t")
        .merge(source_df.alias("s"), condition)
        .whenMatchedUpdate(set=updates)
        .whenNotMatchedInsert(values=inserts)
        .execute()
    )
    return source_df.count()

def make_dimension_source(source_table, natural_key, scd_type, batch_id):
    silver = resolve_silver_table(source_table)

    if "batch_id" not in silver.columns:
        raise ValueError(f"{source_table} has no batch_id column.")

    changed_keys = (
        silver.filter(F.col("batch_id").cast("string") == str(batch_id))
              .select(natural_key).where(F.col(natural_key).isNotNull())
              .distinct()
    )

    if scd_type == "TYPE2":
        # Old expired rows retain their original batch_id in Silver.
        # Resolve the incoming changed keys to their latest current versions.
        current = silver.filter(F.col("is_current") == True)
        source = current.join(changed_keys, natural_key, "inner")
    else:
        # Silver Type 1 MERGE updates the row's metadata with the incoming batch.
        source = silver.filter(
            F.col("batch_id").cast("string") == str(batch_id)
        )

    # Preserve the SCD2 attributes already present in the existing Gold
    # dimension schema (effective dates, current flag, version and hashes).
    # Gold still stores only the current row per natural key.
    source = remove_silver_metadata(source)

    if source.limit(1).count() == 0:
        return None

    duplicate_keys = (
        source.groupBy(natural_key).count()
              .filter(F.col("count") > 1).limit(1).count()
    )
    if duplicate_keys:
        raise ValueError(
            f"Duplicate current natural keys in {source_table}.{natural_key}"
        )

    return source.withColumn(
        "PLACEHOLDER_SURROGATE_KEY",
        F.xxhash64(F.col(natural_key).cast("string")).cast("long")
    )

def process_dimension_target(source_entity, target_table, batch_id, filename,
                             source_count):
    cfg = DIMENSION_CONFIG[source_entity]
    source = make_dimension_source(
        cfg["silver_table"], cfg["natural_key"], cfg["scd_type"], batch_id
    )

    if source is None:
        append_gold_audit(
            source_entity, target_table, batch_id, filename,
            source_count, 0, "SUCCESS",
            "No changed dimension rows for this batch."
        )
        return 0

    source = source.withColumnRenamed(
        "PLACEHOLDER_SURROGATE_KEY", cfg["surrogate_key"]
    )
    source = select_existing_gold_columns(source, target_table)

    count = merge_gold(source, target_table, [cfg["natural_key"]])
    append_gold_audit(
        source_entity, target_table, batch_id, filename,
        source_count, count, "SUCCESS"
    )
    return count

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Incremental `dim_date` extension
# 
# New dates are added without rebuilding or overwriting the existing date dimension. We collect dates from the incoming fact batches and the changed instrument dimension rows.

# CELL ********************

def build_date_rows(date_values):
    dates = (
        date_values
        .select(F.col("calendar_date").cast("date").alias("calendar_date"))
        .filter(F.col("calendar_date").isNotNull())
        .distinct()
    )
    bounds = dates.agg(
        F.min("calendar_date").alias("min_date"),
        F.max("calendar_date").alias("max_date")
    ).first()

    if bounds["min_date"] is None:
        return None

    # Extend the calendar continuously across the new date range.
    generated = dates.sparkSession.range(1).select(
        F.explode(
            F.sequence(
                F.lit(bounds["min_date"]).cast("date"),
                F.lit(bounds["max_date"]).cast("date"),
                F.expr("INTERVAL 1 DAY")
            )
        ).alias("calendar_date")
    )

    return (
        generated
        .withColumn("date_key", F.date_format("calendar_date", "yyyyMMdd").cast("int"))
        .withColumn("calendar_year", F.year("calendar_date"))
        .withColumn("calendar_quarter", F.quarter("calendar_date"))
        .withColumn("month_number", F.month("calendar_date"))
        .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
        .withColumn("year_month", F.date_format("calendar_date", "yyyy-MM"))
        .withColumn("day_of_month", F.dayofmonth("calendar_date"))
        .withColumn("day_of_week_number", F.dayofweek("calendar_date"))
        .withColumn("day_name", F.date_format("calendar_date", "EEEE"))
        .withColumn("week_of_year", F.weekofyear("calendar_date"))
        .withColumn("is_weekend", F.dayofweek("calendar_date").isin([1, 7]))
        .withColumn(
            "calendar_year_quarter",
            F.concat(
                F.col("calendar_year").cast("string"),
                F.lit("-Q"),
                F.col("calendar_quarter").cast("string")
            )
        )
    )

def extend_dim_date_for_batch(source_entity, batch_id):
    date_sources = {
        "equity_trades": ("fact_equity_trades", ["trade_date"]),
        "bond_trades": ("fact_bond_trades", ["trade_date", "settlement_date"]),
        "equity_market_prices": ("fact_equity_market_prices", ["market_date"]),
        "bond_market_prices": ("fact_bond_market_prices", ["market_date"]),
        "settlements": ("fact_settlements", ["settlement_date"]),
        "ipo_records": ("fact_ipo", ["issue_date", "listing_date"]),
        "instruments": ("dim_instrument", ["issue_date", "maturity_date"])
    }

    if source_entity not in date_sources:
        return 0

    table_name, date_columns = date_sources[source_entity]
    df = resolve_silver_table(table_name)
    batch_df = df.filter(F.col("batch_id").cast("string") == str(batch_id))

    frames = []
    for col_name in date_columns:
        if col_name in batch_df.columns:
            frames.append(
                batch_df.select(
                    F.col(col_name).cast("date").alias("calendar_date")
                )
            )

    if not frames:
        return 0

    values = frames[0]
    for frame in frames[1:]:
        values = values.unionByName(frame)

    new_dates = build_date_rows(values)
    if new_dates is None:
        return 0

    existing_keys = spark.table("dim_date").select("date_key").distinct()
    missing_dates = new_dates.join(existing_keys, "date_key", "left_anti")

    if missing_dates.limit(1).count() == 0:
        return 0

    target_columns = spark.table("dim_date").columns
    missing_columns = [c for c in target_columns if c not in missing_dates.columns]
    if missing_columns:
        raise ValueError(
            f"dim_date schema differs from expected calendar attributes: {missing_columns}"
        )

    rows_to_insert = missing_dates.select(*target_columns)
    rows_to_insert.write.format("delta").mode("append").saveAsTable("dim_date")
    return rows_to_insert.count()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Fact transformation helpers
# 
# These transformations mirror the existing Gold initial model: the same dimension lookups, output columns, and business keys are used. The final projection is taken from the already-created Gold target schema.

# CELL ********************

def transform_fact(source_entity, batch_id):

    cfg = FACT_CONFIG[source_entity]
    silver = resolve_silver_table(cfg["silver_table"])

    batch_df = silver.filter(
        F.col("batch_id").cast("string") == str(batch_id)
    )

    if batch_df.limit(1).count() == 0:
        return None

    df = remove_silver_metadata(batch_df)

    # ============================================================
    # 1. EQUITY TRADES
    # ============================================================

    if source_entity == "equity_trades":

        df = attach_dimension_key(
            df, "dim_client", "client_id", "client_id",
            "client_key", "client_key"
        )

        df = attach_dimension_key(
            df, "dim_currency", "currency", "currency_code",
            "currency_key", "currency_key"
        )

        df = attach_instrument_context(df)

        df = attach_date_key(
            df, "trade_date", "trade_date_key"
        )

    # ============================================================
    # 2. BOND TRADES
    # ============================================================

    elif source_entity == "bond_trades":

        df = attach_dimension_key(
            df, "dim_client", "client_id", "client_id",
            "client_key", "client_key"
        )

        df = attach_dimension_key(
            df, "dim_currency", "currency", "currency_code",
            "currency_key", "currency_key"
        )

        df = attach_instrument_context(df)

        df = attach_date_key(
            df, "trade_date", "trade_date_key"
        )

        df = attach_date_key(
            df, "settlement_date", "settlement_date_key"
        )

    # ============================================================
    # 3. MARKET PRICES - SCHEMA HARMONIZATION
    # ============================================================

    elif source_entity in (
        "equity_market_prices",
        "bond_market_prices"
    ):

        # Identify the complementary market price source
        other = (
            "bond_market_prices"
            if source_entity == "equity_market_prices"
            else "equity_market_prices"
        )

        # Retrieve the complementary schema without loading rows
        other_schema = remove_silver_metadata(
            resolve_silver_table(
                FACT_CONFIG[other]["silver_table"]
            ).limit(0)
        )

        # Harmonize Equity and Bond schemas
        # Missing columns are populated with typed NULL values
        df = df.unionByName(
            other_schema,
            allowMissingColumns=True
        )

        # Identify the asset class
        df = df.withColumn(
            "asset_class",
            F.lit(cfg["asset_class"])
        )

        # Resolve currency dimension
        df = attach_dimension_key(
            df, "dim_currency", "currency", "currency_code",
            "currency_key", "currency_key"
        )

        # Resolve instrument, issuer and exchange dimensions
        df = attach_instrument_context(df)

        # Resolve market date
        df = attach_date_key(
            df, "market_date", "market_date_key"
        )

    # ============================================================
    # 4. SETTLEMENTS
    # ============================================================

    elif source_entity == "settlements":

        df = attach_dimension_key(
            df, "dim_currency", "settlement_currency",
            "currency_code", "currency_key", "currency_key"
        )

        df = attach_date_key(
            df, "settlement_date", "settlement_date_key"
        )

    # ============================================================
    # 5. IPO RECORDS
    # ============================================================

    elif source_entity == "ipo_records":

        df = attach_dimension_key(
            df, "dim_ipo_issuer", "issuer_id", "issuer_id",
            "issuer_key", "issuer_key"
        )

        df = attach_dimension_key(
            df, "dim_instrument", "instrument_id", "instrument_id",
            "instrument_key", "instrument_key"
        )

        df = attach_dimension_key(
            df, "dim_exchange", "exchange_id", "exchange_id",
            "exchange_key", "exchange_key"
        )

        df = attach_dimension_key(
            df, "dim_currency", "currency", "currency_code",
            "currency_key", "currency_key"
        )

        if "client_id" in df.columns:

            df = attach_dimension_key(
                df, "dim_client", "client_id", "client_id",
                "client_key", "client_key",
                required=False
            )

            if df.filter(
                F.col("client_id").isNotNull()
                & F.col("client_key").isNull()
            ).limit(1).count():

                raise ValueError(
                    "A populated fact_ipo.client_id could not "
                    "be resolved to dim_client."
                )

        else:
            df = df.withColumn(
                "client_key",
                F.lit(None).cast("long")
            )

        df = attach_date_key(
            df, "issue_date", "issue_date_key"
        )

        if "listing_date" in df.columns:

            df = df.withColumn(
                "listing_date_key",
                F.date_format(
                    F.col("listing_date").cast("date"),
                    "yyyyMMdd"
                ).cast("int")
            )

        else:
            df = df.withColumn(
                "listing_date_key",
                F.lit(None).cast("int")
            )

    # ============================================================
    # 6. PRESERVE EXISTING GOLD SCHEMA
    # ============================================================

    return select_existing_gold_columns(
        df, cfg["gold_table"]
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Process pending dimension batches
# 
# For Type 2 dimensions, a batch can contain an unchanged record that generated no new Silver version. Such a batch is still audited successfully with zero Gold changes. For changed records, the current Silver version is selected by natural key.
# 
# The issuer source is applied independently to both issuer dimensions.

# CELL ********************

dimension_results = []

dimension_pending = (
    pending.filter(F.col("source_entity").isin(list(DIMENSION_CONFIG.keys())))
           .collect()
)

for item in dimension_pending:
    entity = item["source_entity"]
    target = item["target_table"]
    batch_id = item["batch_id"]
    filename = item["source_file_name"]
    source_count = item["source_count"] or 0

    print(f"Dimension: {entity} -> {target} | batch={batch_id}")
    try:
        changed = process_dimension_target(
            entity, target, batch_id, filename, source_count
        )
        dimension_results.append((entity, target, batch_id, changed, "SUCCESS"))
    except Exception as exc:
        append_gold_audit(
            entity, target, batch_id, filename,
            source_count, 0, "FAILED", str(exc)[:4000]
        )
        dimension_results.append((entity, target, batch_id, 0, "FAILED"))
        print("FAILED:", str(exc)[:1000])

print("Dimension processing results:")
for result in dimension_results:
    print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. Process pending fact batches
# 
# Facts are transformed using the same output columns as the existing Gold model and MERGEd into existing targets. Market-price sources are processed independently but share the validated composite Gold grain.

# CELL ********************

fact_results = []

fact_pending = (
    pending.filter(F.col("source_entity").isin(list(FACT_CONFIG.keys())))
           .collect()
)

for item in fact_pending:
    entity = item["source_entity"]
    target = item["target_table"]
    batch_id = item["batch_id"]
    filename = item["source_file_name"]
    source_count = item["source_count"] or 0

    print(f"Fact: {entity} -> {target} | batch={batch_id}")
    try:
        transformed = transform_fact(entity, batch_id)

        if transformed is None:
            changed = 0
        else:
            merge_keys = FACT_CONFIG[entity]["merge_key"]
            changed = merge_gold(transformed, target, merge_keys)

        append_gold_audit(
            entity, target, batch_id, filename,
            source_count, changed, "SUCCESS"
        )
        fact_results.append((entity, target, batch_id, changed, "SUCCESS"))

    except Exception as exc:
        append_gold_audit(
            entity, target, batch_id, filename,
            source_count, 0, "FAILED", str(exc)[:4000]
        )
        fact_results.append((entity, target, batch_id, 0, "FAILED"))
        print("FAILED:", str(exc)[:1000])

print("Fact processing results:")
for result in fact_results:
    print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Extend `dim_date` for incoming dates
# 
# This is intentionally performed for every pending date-bearing source batch. It inserts missing calendar dates only and leaves existing date keys unchanged.

# CELL ********************

date_results = []

date_pending = (
    pending.filter(
        F.col("source_entity").isin([
            "equity_trades", "bond_trades",
            "equity_market_prices", "bond_market_prices",
            "settlements", "ipo_records", "instruments"
        ])
    )
    .select("source_entity", "batch_id")
    .distinct()
    .collect()
)

for item in date_pending:
    try:
        inserted_dates = extend_dim_date_for_batch(
            item["source_entity"], item["batch_id"]
        )
        date_results.append((
            item["source_entity"], item["batch_id"], inserted_dates, "SUCCESS"
        ))
    except Exception as exc:
        date_results.append((
            item["source_entity"], item["batch_id"], 0, "FAILED"
        ))
        print(
            f"dim_date extension failed for {item['source_entity']} "
            f"batch {item['batch_id']}: {str(exc)[:1000]}"
        )

print("Date extension results:")
for result in date_results:
    print(result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 10. Run summary and validation
# 
# Review failed batches before rerunning. Successful `(source_entity, target_table, batch_id)` combinations will be skipped on the next execution. Failed batches remain eligible for retry.

# CELL ********************

run_audit = (
    spark.table(GOLD_AUDIT_TABLE)
         .filter(F.col("run_id") == RUN_ID)
         .orderBy("source_entity", "target_table", "batch_id")
)

display(run_audit)

print("\nGold incremental audit counts:")
display(
    run_audit.groupBy("status")
             .agg(
                 F.count("*").alias("batch_target_count"),
                 F.sum("source_count").alias("source_rows"),
                 F.sum("inserted_or_updated_count").alias("gold_rows_merged")
             )
)

failed = run_audit.filter(F.upper(F.col("status")) != "SUCCESS")
failed_count = failed.count()

print("\nGold table row counts:")
for table_name in GOLD_DIMENSION_TABLES + GOLD_FACT_TABLES:
    print(f"{table_name}: {spark.table(table_name).count():,}")

print("\nCurrent Gold dimension duplicate-key checks:")
dimension_keys = {
    "dim_client": "client_id",
    "dim_issuer": "issuer_id",
    "dim_ipo_issuer": "issuer_id",
    "dim_instrument": "instrument_id",
    "dim_exchange": "exchange_id",
    "dim_currency": "currency_code"
}
for table_name, natural_key in dimension_keys.items():
    duplicates = (
        spark.table(table_name).groupBy(natural_key).count()
             .filter(F.col("count") > 1).count()
    )
    print(f"{table_name}.{natural_key} duplicate groups: {duplicates}")

market_duplicates = (
    spark.table("fact_market_prices")
         .groupBy("asset_class", "instrument_key", "market_date_key")
         .count()
         .filter(F.col("count") > 1)
         .count()
)
print("fact_market_prices duplicate grain groups:", market_duplicates)

if failed_count:
    print(f"WARNING: {failed_count} Gold batch/target operations failed. Review the audit above.")
else:
    print("All Gold operations in this run completed successfully.")

print("\nGold incremental run finished:", RUN_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 11. Operational notes
# 
# 1. Run Silver incremental first. Gold only consumes batches marked `SUCCESS` in `silver_incremental_batch_audit`.
# 2. This notebook expects the existing Gold initial model to be present. It does not initialize missing Gold tables.
# 3. Gold dimensions remain current-state dimensions with one row per natural key. Silver retains SCD2 history.
# 4. The deterministic surrogate key remains `xxhash64(cast(natural_key as string))`; do not change this without a planned semantic-model migration.
# 5. `dim_issuer` and `dim_ipo_issuer` are updated separately from the same issuer source batch.
# 6. Market-price merge grain is `asset_class + instrument_key + market_date_key`, based on the duplicate checks performed against both Silver market-price sources.
# 7. The current Gold `fact_ipo` schema is preserved, including `client_key`, as defined in the existing Gold initial notebook.
# 8. `fact_debt_issuances` is deliberately excluded from Gold.
# 9. `dim_date` is extended by appending missing dates; existing date keys are never regenerated.
# 10. Failed batches are retried on the next run because only successful Gold audit records suppress processing.
# 11. Run a single instance at a time. Concurrent runs can race while applying the same batch.
# 12. This notebook does not delete Gold rows when a Silver source row is removed. Source deletions require an explicit deletion/tombstone design.


# CELL ********************

from pyspark.sql import functions as F

audit_df = spark.table("gold_incremental_batch_audit")

display(
    audit_df
    .filter(F.col("run_id") == "GOLD_INCR_20261112T120329")
    .filter(F.upper(F.col("status")) != "SUCCESS")
    .orderBy("source_entity", "target_table")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
