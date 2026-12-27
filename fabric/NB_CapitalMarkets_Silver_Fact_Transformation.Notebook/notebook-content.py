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

# # Capital Markets — Silver Fact Transformation
# 
# **Notebook:** `NB_CapitalMarkets_Silver_Fact_Transformation`  
# **Source Lakehouse:** `LH_CapitalMarkets_Bronze` (additional)  
# **Target Lakehouse:** `LH_CapitalMarkets_Silver` (default)
# 
# This notebook transforms the seven transactional/market datasets from Bronze into Silver fact tables. It uses the source schemas from the Capital Markets synthetic CSV generator and the Silver dimensions created by `NB_CapitalMarkets_Silver_Reference`.
# 
# ### Silver targets
# - `fact_equity_trades`
# - `fact_bond_trades`
# - `fact_equity_market_prices`
# - `fact_bond_market_prices`
# - `fact_settlements`
# - `fact_ipo`
# - `fact_debt_issuances`
# 
# The notebook standardizes column names, casts known columns explicitly, checks required business keys, deduplicates deterministically, validates dimension/trade references, quarantines rejected rows, writes Delta tables, and appends an audit record per source dataset.
# 
# **Execution order matters:** equity trades and bond trades are processed before settlements because settlement records reference those trades. Bronze is read-only. Fact tables are overwritten on each full rebuild; quarantine and audit tables are append-only.


# CELL ********************

from datetime import datetime, timezone
import re

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import DecimalType

print("Silver fact transformation notebook initialized.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CONFIGURATION
# ------------------------------------------------------------

BRONZE_LAKEHOUSE = "LH_CapitalMarkets_Bronze"  # Additional Lakehouse
SILVER_LAKEHOUSE = "LH_CapitalMarkets_Silver"  # Default Lakehouse

# Bronze source name -> Silver fact table name
FACT_TABLE_MAP = {
    "equity_trades": "fact_equity_trades",
    "bond_trades": "fact_bond_trades",
    "equity_market_prices": "fact_equity_market_prices",
    "bond_market_prices": "fact_bond_market_prices",
    "settlements": "fact_settlements",
    "ipo_records": "fact_ipo",
    "debt_issuance": "fact_debt_issuances",
}

# Exact business keys supplied by the synthetic data generator.
PRIMARY_KEYS = {
    "equity_trades": "trade_id",
    "bond_trades": "bond_trade_id",
    "equity_market_prices": "market_data_id",
    "bond_market_prices": "market_data_id",
    "settlements": "settlement_id",
    "ipo_records": "ipo_id",
    "debt_issuance": "issuance_id",
}

# Explicit data types. Bronze stores source values as strings.
# Decimal precision is intentionally generous for financial values.
TYPE_RULES = {
    "equity_trades": {
        "trade_date": "date", "trade_timestamp": "timestamp",
        "quantity": "long", "price": "decimal(20,4)",
        "gross_amount": "decimal(24,2)", "commission": "decimal(20,2)"
    },
    "bond_trades": {
        "trade_date": "date", "settlement_date": "date",
        "quantity": "long", "face_value": "decimal(20,4)",
        "clean_price": "decimal(20,6)", "dirty_price": "decimal(20,6)",
        "accrued_interest_per_100": "decimal(20,6)",
        "gross_amount": "decimal(24,2)", "yield_to_maturity": "decimal(12,8)"
    },
    "equity_market_prices": {
        "market_date": "date", "open_price": "decimal(20,4)",
        "high_price": "decimal(20,4)", "low_price": "decimal(20,4)",
        "close_price": "decimal(20,4)", "adjusted_close": "decimal(20,4)",
        "traded_volume": "long", "market_cap": "decimal(28,2)"
    },
    "bond_market_prices": {
        "market_date": "date", "clean_price": "decimal(20,6)",
        "dirty_price": "decimal(20,6)",
        "accrued_interest_per_100": "decimal(20,6)",
        "yield_to_maturity": "decimal(12,8)"
    },
    "settlements": {
        "settlement_date": "date", "settlement_amount": "decimal(24,2)"
    },
    "ipo_records": {
        "issue_date": "date", "listing_date": "date",
        "issue_price": "decimal(20,4)", "shares_offered": "long",
        "subscription_ratio": "decimal(16,4)",
        "issue_size": "decimal(28,2)", "underwriting_fee": "decimal(24,2)"
    },
    "debt_issuance": {
        "issue_date": "date", "maturity_date": "date",
        "face_value": "decimal(28,2)", "coupon_rate": "decimal(12,8)",
        "coupon_frequency": "int", "issue_price": "decimal(20,6)",
        "underwriting_fee": "decimal(24,2)"
    }
}

# All listed relationships are mandatory in the synthetic generator.
# (child column, Silver dimension table, parent key)
FOREIGN_KEYS = {
    "equity_trades": [
        ("instrument_id", "dim_instrument", "instrument_id"),
        ("client_id", "dim_client", "client_id"),
        ("exchange_id", "dim_exchange", "exchange_id"),
        ("currency", "dim_currency", "currency_code"),
    ],
    "bond_trades": [
        ("instrument_id", "dim_instrument", "instrument_id"),
        ("client_id", "dim_client", "client_id"),
        ("currency", "dim_currency", "currency_code"),
    ],
    "equity_market_prices": [
        ("instrument_id", "dim_instrument", "instrument_id"),
        ("currency", "dim_currency", "currency_code"),
    ],
    "bond_market_prices": [
        ("instrument_id", "dim_instrument", "instrument_id"),
        ("currency", "dim_currency", "currency_code"),
    ],
    "ipo_records": [
        ("issuer_id", "dim_issuer", "issuer_id"),
        ("client_id", "dim_client", "client_id"),
        ("instrument_id", "dim_instrument", "instrument_id"),
        ("exchange_id", "dim_exchange", "exchange_id"),
        ("currency", "dim_currency", "currency_code"),
    ],
    "debt_issuance": [
        ("issuer_id", "dim_issuer", "issuer_id"),
        ("client_id", "dim_client", "client_id"),
        ("instrument_id", "dim_instrument", "instrument_id"),
        ("issue_currency", "dim_currency", "currency_code"),
    ],
    "settlements": [
        ("settlement_currency", "dim_currency", "currency_code"),
    ],
}

RUN_ID = "SILVER_FACT_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
RUN_TIMESTAMP = datetime.now(timezone.utc)
QUARANTINE_PREFIX = "quarantine_"
AUDIT_TABLE = "silver_fact_audit"

# Full rebuild behavior for fact tables. Quarantine and audit append.
FACT_WRITE_MODE = "overwrite"

print("Run ID:", RUN_ID)
print("Fact mapping:", FACT_TABLE_MAP)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# PREFLIGHT: CHECK SOURCE AND DIMENSION TABLES
# ------------------------------------------------------------

def bronze_table_name(table_name):
    # This assumes schema-enabled Lakehouses with tables in dbo.
    return f"{BRONZE_LAKEHOUSE}.dbo.{table_name}"

SOURCE_TABLES = list(FACT_TABLE_MAP.keys())
DIMENSION_TABLES = [
    "dim_client", "dim_issuer", "dim_exchange", "dim_currency", "dim_instrument"
]

missing = []
for table_name in SOURCE_TABLES:
    try:
        spark.table(bronze_table_name(table_name)).limit(0)
    except Exception as exc:
        missing.append((table_name, str(exc)[:250]))

for table_name in DIMENSION_TABLES:
    try:
        spark.table(table_name).limit(0)
    except Exception as exc:
        missing.append((table_name, str(exc)[:250]))

if missing:
    raise ValueError(
        "Preflight failed. Missing/unresolvable tables: " + str(missing) +
        ". Confirm Bronze is attached as additional, Silver is default, "
        "and the five Silver dimensions have been successfully created. "
        "For a non-schema-enabled Bronze Lakehouse, change bronze_table_name()."
    )

for table_name in SOURCE_TABLES:
    print("\nBRONZE:", table_name)
    source_df = spark.table(bronze_table_name(table_name))
    source_df.printSchema()
    display(source_df.limit(3))

print("\nSilver dimensions found:")
for table_name in DIMENSION_TABLES:
    print(table_name, spark.table(table_name).count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Review source schemas
# 
# Run the preflight cell and confirm the source headers match the configured primary keys and type rules. The notebook expects the generator's exact source names, including `ipo_records`, `debt_issuance`, `equity_market_prices`, and `bond_market_prices`.
# 
# The transformation cells use explicit types for financial measures and dates. Unmapped descriptive/identifier columns remain strings. Nonblank values that fail a configured cast are quarantined as `INVALID_TYPE_CAST`.

# CELL ********************

# ------------------------------------------------------------
# STANDARDIZATION AND CASTING HELPERS
# ------------------------------------------------------------

def normalize_column_name(name):
    value = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    value = re.sub(r"[^A-Za-z0-9]+", "_", value)
    value = re.sub(r"_+", "_", value).strip("_").lower()
    if not value:
        raise ValueError(f"Column name '{name}' becomes empty after normalization.")
    return value


def normalize_columns(df):
    original = df.columns
    normalized = [normalize_column_name(c) for c in original]
    if len(normalized) != len(set(normalized)):
        raise ValueError(f"Column-name collision after normalization: {normalized}")
    for old, new in zip(original, normalized):
        if old != new:
            df = df.withColumnRenamed(old, new)
    return df


def cast_fact_columns(df, source_entity):
    rules = TYPE_RULES.get(source_entity, {})
    missing_rules = sorted(set(rules) - set(df.columns))
    if missing_rules:
        raise ValueError(
            f"Configured typed columns missing from {source_entity}: {missing_rules}. "
            f"Available columns: {df.columns}"
        )

    # Build cast-error expressions against the original Bronze string columns
    # BEFORE replacing any source columns with their typed versions.
    cast_error_exprs = []
    for column_name, target_type in rules.items():
        source_value = F.trim(F.col(column_name).cast("string"))
        cast_value = F.col(column_name).cast(target_type)
        cast_error_exprs.append(
            F.when(
                F.col(column_name).isNotNull() & (source_value != "") & cast_value.isNull(),
                F.lit(f"INVALID_TYPE_CAST:{column_name}->{target_type}")
            )
        )

    if cast_error_exprs:
        df = df.withColumn("_cast_errors_raw", F.array(*cast_error_exprs))
        df = df.withColumn(
            "_cast_errors",
            F.expr("filter(_cast_errors_raw, x -> x IS NOT NULL)")
        ).drop("_cast_errors_raw")
    else:
        df = df.withColumn("_cast_errors", F.array().cast("array<string>"))

    # Apply the casts only after the error expressions have been materialized.
    for column_name, target_type in rules.items():
        df = df.withColumn(column_name, F.col(column_name).cast(target_type))

    return df

def get_parent_keys(parent_table, parent_key):
    parent_df = spark.table(parent_table)
    if parent_key not in parent_df.columns:
        raise ValueError(
            f"Parent key {parent_key} not found in {parent_table}. "
            f"Available columns: {parent_df.columns}"
        )
    return (
        parent_df.select(F.trim(F.col(parent_key).cast("string")).alias("_parent_key"))
        .filter(F.col("_parent_key").isNotNull() & (F.col("_parent_key") != ""))
        .distinct()
    )


def quarantine_write(df, source_entity):
    if df.limit(1).count() == 0:
        return 0
    target = QUARANTINE_PREFIX + source_entity
    (
        df.withColumn("silver_run_id", F.lit(RUN_ID))
          .withColumn("silver_processed_at", F.current_timestamp())
          .write.format("delta")
          .mode("append")
          .option("mergeSchema", "true")
          .saveAsTable(target)
    )
    return df.count()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# FACT TRANSFORMATION FUNCTION
# ------------------------------------------------------------

def transform_fact(source_entity, fk_rules=None):
    source_name = bronze_table_name(source_entity)
    target_name = FACT_TABLE_MAP[source_entity]
    business_key = PRIMARY_KEYS[source_entity]

    print("\n" + "=" * 80)
    print(f"Processing {source_name} -> {target_name}")
    print("=" * 80)

    source_df = normalize_columns(spark.table(source_name))
    source_count = source_df.count()

    if business_key not in source_df.columns:
        raise ValueError(
            f"Business key '{business_key}' not found in {source_entity}. "
            f"Available columns: {source_df.columns}"
        )

    typed_df = cast_fact_columns(source_df, source_entity)

    # Add Silver processing metadata without changing Bronze source columns.
    typed_df = (
        typed_df
        .withColumn("silver_run_id", F.lit(RUN_ID))
        .withColumn("silver_processed_at", F.current_timestamp())
    )

    # Base validation: mandatory business key and failed explicit casts.
    key_missing = (
        F.col(business_key).isNull() |
        (F.trim(F.col(business_key).cast("string")) == "")
    )
    cast_failed = F.coalesce(F.size(F.col("_cast_errors")) > 0, F.lit(False))

    base_rejects = (
        typed_df.filter(key_missing | cast_failed)
        .withColumn(
            "rejection_reason",
            F.when(key_missing, F.lit(f"NULL_OR_BLANK_BUSINESS_KEY:{business_key}"))
             .otherwise(F.concat_ws(";", F.col("_cast_errors")))
        )
    )
    valid_df = typed_df.filter(~key_missing & ~cast_failed)

    # Deterministic deduplication: keep the most recently ingested row when possible.
    order_cols = []
    if "ingestion_timestamp" in valid_df.columns:
        order_cols.append(F.col("ingestion_timestamp").cast("timestamp").desc_nulls_last())
    if "source_file_name" in valid_df.columns:
        order_cols.append(F.col("source_file_name").desc_nulls_last())
    if not order_cols:
        order_cols.append(F.col(business_key).asc())

    dedup_window = Window.partitionBy(F.col(business_key)).orderBy(*order_cols)
    ranked = valid_df.withColumn("_dedup_rank", F.row_number().over(dedup_window))
    duplicate_rejects = (
        ranked.filter(F.col("_dedup_rank") > 1)
        .drop("_dedup_rank")
        .withColumn("rejection_reason", F.lit(f"DUPLICATE_BUSINESS_KEY:{business_key}"))
    )
    valid_df = ranked.filter(F.col("_dedup_rank") == 1).drop("_dedup_rank")

    rejected_frames = [base_rejects, duplicate_rejects]
    fk_results = []

    # Validate mandatory foreign keys against the Silver dimensions.
    for child_fk, parent_table, parent_key in (fk_rules or []):
        if child_fk not in valid_df.columns:
            raise ValueError(
                f"FK column '{child_fk}' not found in {source_entity}. "
                f"Available columns: {valid_df.columns}"
            )
        parent_keys = get_parent_keys(parent_table, parent_key)
        child_keyed = valid_df.withColumn(
            "_fk_value", F.trim(F.col(child_fk).cast("string"))
        )
        missing_fk = (
            F.col("_fk_value").isNull() | (F.col("_fk_value") == "")
        )
        null_rejects = (
            child_keyed.filter(missing_fk)
            .drop("_fk_value")
            .withColumn("rejection_reason", F.lit(f"NULL_FOREIGN_KEY:{child_fk}"))
        )
        orphan_rejects = (
            child_keyed.filter(~missing_fk)
            .join(parent_keys, F.col("_fk_value") == F.col("_parent_key"), "left_anti")
            .drop("_fk_value")
            .withColumn(
                "rejection_reason",
                F.lit(f"ORPHAN_FOREIGN_KEY:{child_fk}->{parent_table}.{parent_key}")
            )
        )
        rejected_frames.extend([null_rejects, orphan_rejects])
        valid_df = (
            child_keyed.filter(~missing_fk)
            .join(parent_keys, F.col("_fk_value") == F.col("_parent_key"), "left_semi")
            .drop("_fk_value")
        )
        fk_results.append({
            "foreign_key": f"{child_fk} -> {parent_table}.{parent_key}",
            "checked": True
        })

    # Write current-run rejects. The _cast_errors helper is retained in quarantine
    # for diagnosis and removed from the curated fact table.
    rejects = rejected_frames[0]
    for frame in rejected_frames[1:]:
        rejects = rejects.unionByName(frame, allowMissingColumns=True)
    reject_count = quarantine_write(rejects, source_entity)

    final_df = valid_df.drop("_cast_errors")
    final_count = final_df.count()
    (
        final_df.write.format("delta")
        .mode(FACT_WRITE_MODE)
        .option("overwriteSchema", "true")
        .saveAsTable(target_name)
    )

    audit = {
        "run_id": RUN_ID,
        "source_entity": source_entity,
        "target_table": target_name,
        "business_key": business_key,
        "source_count": source_count,
        "silver_count": final_count,
        "quarantine_count": reject_count,
        "status": "SUCCESS",
        "audit_timestamp": RUN_TIMESTAMP
    }
    print(audit)
    return audit


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Execute facts in dependency order
# 
# Trades are created first so settlement foreign keys can be validated against the resulting Silver trade facts. Market prices, IPO and debt issuance facts are then processed.

# CELL ********************

# ------------------------------------------------------------
# 1. EQUITY TRADES
# ------------------------------------------------------------

audit_results = []
audit_results.append(transform_fact(
    "equity_trades",
    FOREIGN_KEYS["equity_trades"]
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# 2. BOND TRADES
# ------------------------------------------------------------

audit_results.append(transform_fact(
    "bond_trades",
    FOREIGN_KEYS["bond_trades"]
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# 3. EQUITY MARKET PRICES
# ------------------------------------------------------------

audit_results.append(transform_fact(
    "equity_market_prices",
    FOREIGN_KEYS["equity_market_prices"]
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# 4. BOND MARKET PRICES
# ------------------------------------------------------------

audit_results.append(transform_fact(
    "bond_market_prices",
    FOREIGN_KEYS["bond_market_prices"]
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# 5. IPO RECORDS
# ------------------------------------------------------------

audit_results.append(transform_fact(
    "ipo_records",
    FOREIGN_KEYS["ipo_records"]
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# 6. DEBT ISSUANCE
# ------------------------------------------------------------

audit_results.append(transform_fact(
    "debt_issuance",
    FOREIGN_KEYS["debt_issuance"]
))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# 7. SETTLEMENTS — VALIDATE AGAINST BOTH TRADE FACTS
# ------------------------------------------------------------

settlement_audit = transform_fact(
    "settlements",
    FOREIGN_KEYS["settlements"]
)

# Settlement trade references are polymorphic: trade_source identifies
# which trade fact should contain trade_id.
equity_trade_keys = (
    spark.table("fact_equity_trades")
    .select(F.col("trade_id").cast("string").alias("_trade_id"))
    .withColumn("_expected_source", F.lit("EQUITY"))
)
bond_trade_keys = (
    spark.table("fact_bond_trades")
    .select(F.col("bond_trade_id").cast("string").alias("_trade_id"))
    .withColumn("_expected_source", F.lit("BOND"))
)
valid_trade_refs = equity_trade_keys.unionByName(bond_trade_keys).distinct()

settlement_df = spark.table("fact_settlements")
settlement_with_ref = settlement_df.join(
    valid_trade_refs,
    (settlement_df["trade_id"] == valid_trade_refs["_trade_id"]) &
    (F.upper(settlement_df["trade_source"]) == valid_trade_refs["_expected_source"]),
    "left"
)

bad_settlement_refs = settlement_with_ref.filter(F.col("_trade_id").isNull())
if bad_settlement_refs.limit(1).count() > 0:
    settlement_rejects = (
        bad_settlement_refs.drop("_trade_id", "_expected_source")
        .withColumn("rejection_reason", F.lit("ORPHAN_OR_MISMATCHED_TRADE_REFERENCE"))
    )
    orphan_count = quarantine_write(settlement_rejects, "settlements")

    bad_ids = bad_settlement_refs.select("settlement_id").distinct()
    settlement_valid = settlement_df.join(bad_ids, "settlement_id", "left_anti")
    (settlement_valid.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("fact_settlements"))
    settlement_audit["silver_count"] = settlement_valid.count()
    settlement_audit["quarantine_count"] += orphan_count
    settlement_audit["status"] = "SUCCESS_WITH_QUARANTINE"

audit_results.append(settlement_audit)

print("Settlement trade-reference validation completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# APPEND SILVER FACT AUDIT
# ------------------------------------------------------------

audit_schema = (
    "run_id STRING, source_entity STRING, target_table STRING, business_key STRING, "
    "source_count LONG, silver_count LONG, quarantine_count LONG, "
    "status STRING, audit_timestamp TIMESTAMP"
)
audit_df = spark.createDataFrame(
    [(
        x["run_id"], x["source_entity"], x["target_table"], x["business_key"],
        int(x["source_count"]), int(x["silver_count"]), int(x["quarantine_count"]),
        x["status"], x["audit_timestamp"]
    ) for x in audit_results],
    schema=audit_schema
)

(audit_df.write.format("delta").mode("append")
    .option("mergeSchema", "true").saveAsTable(AUDIT_TABLE))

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

print("Silver fact table counts:")
for source_entity, target_table in FACT_TABLE_MAP.items():
    fact_df = spark.table(target_table)
    print(f"{source_entity} -> {target_table}: {fact_df.count():,} rows")
    fact_df.printSchema()
    display(fact_df.limit(5))

print("\nCurrent-run quarantine summaries:")
for source_entity in FACT_TABLE_MAP:
    quarantine_table = QUARANTINE_PREFIX + source_entity
    try:
        qdf = spark.table(quarantine_table)
        print(quarantine_table)
        display(
            qdf.filter(F.col("silver_run_id") == RUN_ID)
               .groupBy("rejection_reason").count()
               .orderBy(F.desc("count"))
        )
    except Exception:
        print(f"No quarantine table created for {source_entity}.")

print("\nCurrent-run audit:")
display(spark.table(AUDIT_TABLE).filter(F.col("run_id") == RUN_ID))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Operational notes and assumptions
# 
# 1. Attach `LH_CapitalMarkets_Silver` as the **default Lakehouse** and `LH_CapitalMarkets_Bronze` as an **additional Lakehouse**.
# 2. The Bronze resolver assumes schema-enabled Lakehouses and tables under `dbo`: `LH_CapitalMarkets_Bronze.dbo.<source_table>`. For a non-schema-enabled Bronze Lakehouse, change `bronze_table_name()` to `return f"{BRONZE_LAKEHOUSE}.{table_name}"`.
# 3. Run the preflight/schema cell first. The notebook expects the exact source table names and business keys listed in the configuration.
# 4. All configured foreign keys are mandatory for the synthetic generator. NULL/blank and orphan references are quarantined. If a relationship becomes optional in a later source, update its rule rather than weakening validation globally.
# 5. Settlement validation checks both `trade_id` and `trade_source` against the Silver equity/bond trade facts. This catches a valid trade ID paired with the wrong source type.
# 6. Fact tables are overwritten on each full rebuild. Quarantine tables (`quarantine_<source_entity>`) and `silver_fact_audit` append records. Filter quarantine by `silver_run_id` and audit by `run_id` to inspect a particular run.
# 7. The notebook is a full-load transformation, not yet an incremental MERGE/CDC implementation. Incremental idempotency, late-arriving dimensions, SCD handling and CDC application will be handled in a later phase.
# 8. Bronze is never modified.
# 
# **Validation status:** notebook code is syntax-checked locally. It has not been executed against your Fabric workspace; run preflight first and review actual table counts and quarantine reasons before using the facts downstream.

