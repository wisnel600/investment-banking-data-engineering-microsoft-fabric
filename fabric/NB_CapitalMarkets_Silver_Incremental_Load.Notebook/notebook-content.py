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

# # Capital Markets — Silver Incremental Load
# 
# **Purpose:** Process only new Bronze incremental batches into the existing Silver dimensions and facts. This notebook is separate from the Silver initial-load notebooks and must never overwrite the complete Silver tables.
# 
# ## Required Lakehouse attachments
# - `LH_CapitalMarkets_Silver` — default Lakehouse
# - `LH_CapitalMarkets_Bronze` — attached as an additional Lakehouse
# 
# ## Processing design
# - `dim_client`, `dim_issuer`, `dim_instrument`: SCD Type 2
# - `dim_exchange`, `dim_currency`: SCD Type 1
# - Seven Silver fact tables: incremental business-key MERGE (insert new rows; update matching rows)
# - Invalid/orphan rows: append to entity-specific quarantine tables
# - `silver_incremental_batch_audit`: records each successfully processed Bronze batch
# 
# **Important:** Run the initial Silver reference and fact notebooks first. This notebook expects all five dimensions and seven facts to exist. It does not create or initialize missing business tables.

# CELL ********************

from datetime import datetime, timezone
import re
from pyspark.sql import functions as F
from pyspark.sql import Window
from delta.tables import DeltaTable

RUN_ID = "SILVER_INCR_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
RUN_TS = datetime.now(timezone.utc)
BRONZE_LAKEHOUSE = "LH_CapitalMarkets_Bronze"

DIM_MAP = {
    "clients": ("dim_client", "client_id", "TYPE2", "onboarding_date"),
    "issuers": ("dim_issuer", "issuer_id", "TYPE2", "ingestion_timestamp"),
    "instruments": ("dim_instrument", "instrument_id", "TYPE2", "issue_date"),
    "exchanges": ("dim_exchange", "exchange_id", "TYPE1", None),
    "currencies": ("dim_currency", "currency_code", "TYPE1", None),
}
FACT_MAP = {
    "equity_trades": ("fact_equity_trades", "trade_id"),
    "bond_trades": ("fact_bond_trades", "bond_trade_id"),
    "equity_market_prices": ("fact_equity_market_prices", "market_data_id"),
    "bond_market_prices": ("fact_bond_market_prices", "market_data_id"),
    "ipo_records": ("fact_ipo", "ipo_id"),
    "debt_issuance": ("fact_debt_issuances", "issuance_id"),
    "settlements": ("fact_settlements", "settlement_id"),
}
AUDIT_TABLE = "silver_incremental_batch_audit"
QUARANTINE_PREFIX = "quarantine_incremental_"
TECH_COLS = {"source_file_name", "ingestion_timestamp", "batch_id", "load_type", "silver_run_id", "silver_processed_at"}
print("Run:", RUN_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Validate Lakehouse tables and discover pending Bronze batches
# 
# The notebook uses the deterministic `batch_id` and source file metadata written by the Bronze incremental notebook. A batch is considered complete only after its Silver work and audit record have succeeded.

# CELL ********************

def bronze_name(table):
    return f"{BRONZE_LAKEHOUSE}.dbo.{table}"

def table_exists(name):
    try:
        spark.table(name).limit(0)
        return True
    except Exception:
        return False

required_silver = [v[0] for v in DIM_MAP.values()] + [v[0] for v in FACT_MAP.values()]
missing = [t for t in required_silver if not table_exists(t)]
if missing:
    raise ValueError(f"Required Silver tables are missing: {missing}. Run the Silver initial-load notebooks first.")

for source in list(DIM_MAP) + list(FACT_MAP):
    if not table_exists(bronze_name(source)):
        raise ValueError(f"Missing Bronze source table: {bronze_name(source)}")

if not table_exists(AUDIT_TABLE):
    audit_schema = "run_id STRING, source_entity STRING, target_table STRING, batch_id STRING, source_file_name STRING, source_count LONG, inserted_or_updated_count LONG, quarantined_count LONG, status STRING, audit_timestamp TIMESTAMP, error_message STRING"
    spark.createDataFrame([], audit_schema).write.format("delta").saveAsTable(AUDIT_TABLE)

audit_done = (spark.table(AUDIT_TABLE).filter(F.col("status") == "SUCCESS")
              .select("source_entity", "batch_id").distinct())
print("Required Silver tables verified. Existing successful batch audit loaded.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Shared helpers: casting, hashing, audit and quarantine

# CELL ********************

def norm_cols(df):
    for old in list(df.columns):
        new = re.sub(r"_+", "_", re.sub(r"[^A-Za-z0-9]+", "_", re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", old.strip()))).strip("_").lower()
        if old != new:
            if new in df.columns:
                raise ValueError(f"Column normalization collision: {old} -> {new}")
            df = df.withColumnRenamed(old, new)
    return df

def cast_types(df):
    for c in list(df.columns):
        if c in TECH_COLS or c.startswith("silver_"):
            continue
        low = c.lower()
        if low.endswith("_timestamp") or low in {"trade_timestamp"}:
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS timestamp)"))
        elif low.endswith("_date") or low in {"trade_date", "market_date", "settlement_date", "issue_date", "listing_date", "maturity_date", "onboarding_date"}:
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS date)"))
        elif any(x in low for x in ["amount", "price", "rate", "yield", "coupon", "spread", "market_cap", "face_value", "fee", "interest", "ratio"]):
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS decimal(24,8))"))
        elif low in {"quantity", "shares_offered", "traded_volume"}:
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` AS bigint)"))
    return df

def record_hash(df, key):
    cols = [c for c in df.columns if c != key and c not in TECH_COLS and not c.startswith("silver_") and c not in {"effective_start_date", "effective_end_date", "is_current", "version_number", "record_hash", "created_timestamp", "updated_timestamp"}]
    payload = F.to_json(F.struct(*[F.col(c).alias(c) for c in cols]), options={"ignoreNullFields":"false"}) if cols else F.lit("{}")
    return df.withColumn("record_hash", F.sha2(payload, 256))

def write_quarantine(df, entity, reason):
    if df.limit(1).count() == 0:
        return 0
    q = (df.withColumn("rejection_reason", F.lit(reason))
         .withColumn("silver_run_id", F.lit(RUN_ID))
         .withColumn("silver_processed_at", F.current_timestamp()))
    q.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(QUARANTINE_PREFIX + entity)
    return q.count()

def append_audit(entity, target, batch, filename, source_count, changed_count, quarantine_count, status="SUCCESS", error=None):
    row = [(RUN_ID, entity, target, batch, filename, int(source_count), int(changed_count), int(quarantine_count), status, RUN_TS, error)]
    schema = "run_id STRING, source_entity STRING, target_table STRING, batch_id STRING, source_file_name STRING, source_count LONG, inserted_or_updated_count LONG, quarantined_count LONG, status STRING, audit_timestamp TIMESTAMP, error_message STRING"
    spark.createDataFrame(row, schema).write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)

def pending_batches(source):
    df = norm_cols(spark.table(bronze_name(source))).filter(F.upper(F.col("load_type")) == "INCREMENTAL")
    if "batch_id" not in df.columns:
        raise ValueError(f"{source}: batch_id missing in Bronze")
    pending = df.groupBy("batch_id").agg(F.min("source_file_name").alias("source_file_name"))
    done = spark.table(AUDIT_TABLE).filter(F.col("status") == "SUCCESS").filter(F.col("source_entity") == source).select("batch_id").distinct()
    return pending.join(done, "batch_id", "left_anti")

print("Shared helpers ready.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Process reference dimensions in dependency order
# 
# Only Bronze batches not present in the successful Silver audit are selected. Type 2 hashes exclude ingestion metadata so re-arriving unchanged business attributes do not create a new version.

# CELL ********************

def process_dimension(source):
    target, key, scd_type, effective_col = DIM_MAP[source]
    bronze = norm_cols(spark.table(bronze_name(source))).filter(F.upper(F.col("load_type")) == "INCREMENTAL")
    todo = pending_batches(source)
    results = []
    for batch_row in todo.collect():
        batch = batch_row["batch_id"]
        filename = batch_row["source_file_name"]
        batch_df = bronze.filter(F.col("batch_id") == batch)
        src_count = batch_df.count()
        if src_count == 0:
            continue
        df = cast_types(batch_df)
        df = df.filter(F.col(key).isNotNull() & (F.trim(F.col(key).cast("string")) != ""))
        df = df.dropDuplicates([key])
        df = record_hash(df, key)
        df = df.withColumn("silver_run_id", F.lit(RUN_ID)).withColumn("silver_processed_at", F.current_timestamp())
        rejects = batch_df.filter(F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == ""))
        q_count = write_quarantine(rejects, source, f"NULL_OR_BLANK_BUSINESS_KEY:{key}")
        target_df = spark.table(target)
        if scd_type == "TYPE2":
            current = target_df.filter(F.col("is_current") == True).select(key, F.col("record_hash").alias("_old_hash"), F.col("version_number").alias("_old_version"))
            compare = df.join(current, key, "left")
            changed = compare.filter(F.col("_old_hash").isNull() | (F.col("record_hash") != F.col("_old_hash")))
            changed_count = changed.count()
            if changed_count:
                # Expire only existing current versions whose business attributes changed.
                effective_expr = F.col(effective_col).cast("date") if effective_col in df.columns else F.lit(None).cast("date")
                if "ingestion_timestamp" in df.columns:
                    effective_expr = F.coalesce(effective_expr, F.col("ingestion_timestamp").cast("date"))
                changed_existing = (changed.filter(F.col("_old_hash").isNotNull())
                                    .select(key, F.coalesce(effective_expr, F.current_date()).alias("_new_start_date")).distinct())
                if changed_existing.limit(1).count():
                    (DeltaTable.forName(spark, target).alias("t")
                     .merge(changed_existing.alias("s"), f"t.{key} = s.{key} AND t.is_current = true")
                     .whenMatchedUpdate(set={"is_current": "false", "effective_end_date": "date_sub(s._new_start_date, 1)", "updated_timestamp": "current_timestamp()"})
                     .execute())
                new_versions = (changed
                    .withColumn("effective_start_date", F.coalesce(effective_expr, F.current_date()))
                    .withColumn("effective_end_date", F.lit(None).cast("date"))
                    .withColumn("is_current", F.lit(True))
                    .withColumn("version_number", (F.coalesce(F.col("_old_version"), F.lit(0)) + 1).cast("int"))
                    .withColumn("created_timestamp", F.current_timestamp())
                    .withColumn("updated_timestamp", F.current_timestamp())
                    .drop("_old_hash", "_old_version"))
                # Align to existing Silver schema; add only columns present in target.
                target_cols = target_df.columns
                for c in target_cols:
                    if c not in new_versions.columns:
                        new_versions = new_versions.withColumn(c, F.lit(None).cast(target_df.schema[c].dataType))
                new_versions.select(*target_cols).write.format("delta").mode("append").saveAsTable(target)
        else:
            changed_count = df.count()
            # Type 1: merge by business key; update matched attributes, insert new keys.
            src_cols = [c for c in df.columns if c in target_df.columns]
            update_set = {c: f"s.`{c}`" for c in src_cols if c != key}
            insert_set = {c: f"s.`{c}`" for c in src_cols}
            (DeltaTable.forName(spark, target).alias("t")
             .merge(df.select(*src_cols).alias("s"), f"t.`{key}` = s.`{key}`")
             .whenMatchedUpdate(set=update_set)
             .whenNotMatchedInsert(values=insert_set).execute())
        append_audit(source, target, batch, filename, src_count, changed_count, q_count)
        results.append((source, batch, src_count, changed_count, q_count, "SUCCESS"))
    return results

dimension_results = []
for entity in ["clients", "exchanges", "currencies", "issuers", "instruments"]:
    print("Processing dimension:", entity)
    dimension_results.extend(process_dimension(entity))
print("Dimension processing complete:", dimension_results)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Process fact tables
# 
# Facts are matched by their natural business key. This makes reruns safe and also handles corrected rows delivered in a later incremental batch. Foreign-key checks use the curated Silver dimensions; invalid rows are quarantined.

# CELL ********************

FACT_FK_RULES = {
    "equity_trades": [("client_id", "dim_client", "client_id"), ("instrument_id", "dim_instrument", "instrument_id"), ("exchange_id", "dim_exchange", "exchange_id")],
    "bond_trades": [("client_id", "dim_client", "client_id"), ("instrument_id", "dim_instrument", "instrument_id")],
    "equity_market_prices": [("instrument_id", "dim_instrument", "instrument_id")],
    "bond_market_prices": [("instrument_id", "dim_instrument", "instrument_id")],
    "ipo_records": [("issuer_id", "dim_issuer", "issuer_id"), ("instrument_id", "dim_instrument", "instrument_id"), ("exchange_id", "dim_exchange", "exchange_id")],
    "debt_issuance": [("issuer_id", "dim_issuer", "issuer_id"), ("instrument_id", "dim_instrument", "instrument_id")],
    "settlements": [],
}

def process_fact(source):
    target, key = FACT_MAP[source]
    bronze = norm_cols(spark.table(bronze_name(source))).filter(F.upper(F.col("load_type")) == "INCREMENTAL")
    todo = pending_batches(source)
    results = []
    for batch_row in todo.collect():
        batch, filename = batch_row["batch_id"], batch_row["source_file_name"]
        batch_df = bronze.filter(F.col("batch_id") == batch)
        src_count = batch_df.count()
        df = cast_types(batch_df)
        bad_key = F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == "")
        q_count = write_quarantine(df.filter(bad_key), source, f"NULL_OR_BLANK_BUSINESS_KEY:{key}")
        df = df.filter(~bad_key).dropDuplicates([key])
        # Apply dimension FK checks; parent business keys are the natural keys in Silver.
        for child_fk, parent_table, parent_key in FACT_FK_RULES[source]:
            if child_fk not in df.columns:
                raise ValueError(f"{source}: expected FK column {child_fk} missing")
            parent_keys = spark.table(parent_table).select(F.col(parent_key).cast("string").alias("_parent_key")).distinct()
            child = df.withColumn("_fk", F.col(child_fk).cast("string"))
            invalid = child.join(parent_keys, F.col("_fk") == F.col("_parent_key"), "left_anti")
            q_count += write_quarantine(invalid.drop("_fk"), source, f"ORPHAN_FOREIGN_KEY:{child_fk}->{parent_table}.{parent_key}")
            df = child.join(parent_keys, F.col("_fk") == F.col("_parent_key"), "left_semi").drop("_fk")
        # Settlements use a polymorphic trade reference, validated against the declared source.
        if source == "settlements":
            equity = spark.table("fact_equity_trades").select(F.col("trade_id").cast("string").alias("_trade_id")).withColumn("_src", F.lit("EQUITY"))
            bond = spark.table("fact_bond_trades").select(F.col("bond_trade_id").cast("string").alias("_trade_id")).withColumn("_src", F.lit("BOND"))
            refs = equity.unionByName(bond).distinct()
            valid = df.join(refs, (df.trade_id.cast("string") == refs._trade_id) & (F.upper(df.trade_source) == refs._src), "left_semi")
            invalid = df.join(refs, (df.trade_id.cast("string") == refs._trade_id) & (F.upper(df.trade_source) == refs._src), "left_anti")
            q_count += write_quarantine(invalid, source, "ORPHAN_OR_MISMATCHED_TRADE_REFERENCE")
            df = valid
        df = df.withColumn("silver_run_id", F.lit(RUN_ID)).withColumn("silver_processed_at", F.current_timestamp())
        target_df = spark.table(target)
        target_cols = target_df.columns
        # Match source fields to the established Silver schema; do not change its schema on incremental runs.
        for c in target_cols:
            if c not in df.columns:
                df = df.withColumn(c, F.lit(None).cast(target_df.schema[c].dataType))
        df = df.select(*target_cols)
        updates = {c: f"s.`{c}`" for c in target_cols if c != key}
        inserts = {c: f"s.`{c}`" for c in target_cols}
        DeltaTable.forName(spark, target).alias("t").merge(df.alias("s"), f"t.`{key}` = s.`{key}`").whenMatchedUpdate(set=updates).whenNotMatchedInsert(values=inserts).execute()
        changed_count = df.count()
        append_audit(source, target, batch, filename, src_count, changed_count, q_count)
        results.append((source, batch, src_count, changed_count, q_count, "SUCCESS"))
    return results

fact_results = []
for entity in ["equity_trades", "bond_trades", "equity_market_prices", "bond_market_prices", "ipo_records", "debt_issuance", "settlements"]:
    print("Processing fact:", entity)
    fact_results.extend(process_fact(entity))
print("Fact processing complete:", fact_results)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Final run summary and validation

# CELL ********************

run_audit = spark.table(AUDIT_TABLE).filter(F.col("run_id") == RUN_ID)
display(run_audit.orderBy("source_entity", "batch_id"))

print("\nSilver row counts:")
for table in [v[0] for v in DIM_MAP.values()] + [v[0] for v in FACT_MAP.values()]:
    print(f"{table}: {spark.table(table).count():,}")

print("\nCurrent SCD2 dimension versions:")
for source in ["clients", "issuers", "instruments"]:
    target = DIM_MAP[source][0]
    d = spark.table(target)
    display(d.groupBy("is_current").count())

print("\nCurrent-run quarantine counts:")
for source in list(DIM_MAP) + list(FACT_MAP):
    qtable = QUARANTINE_PREFIX + source
    if table_exists(qtable):
        q = spark.table(qtable).filter(F.col("silver_run_id") == RUN_ID)
        n = q.count()
        if n:
            print(qtable, n)
            display(q.groupBy("rejection_reason").count().orderBy(F.desc("count")))

print("\nSilver incremental run finished:", RUN_ID)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Operational notes and important assumptions
# 
# 1. This notebook requires the five Silver dimensions and seven Silver facts to exist from the completed initial load.
# 2. It processes rows where Bronze `load_type = 'INCREMENTAL'` only.
# 3. Successful `(source_entity, batch_id)` pairs are skipped on subsequent runs. A failed batch is not marked successful and can be retried.
# 4. Type 2 dimensions compare business-attribute hashes, expire changed current versions, and append a new version. Unchanged records do not create new versions.
# 5. Type 1 dimensions and facts use Delta `MERGE` by their natural business key.
# 6. Quarantine tables are append-only and named `quarantine_incremental_<source_entity>`.
# 7. The effective end date for an expired SCD2 row is set to the day before the new version's effective start date in a production refinement. Review this rule if historical effective dates arrive out of order.
# 8. Foreign-key validation is intentionally limited to relationships configured in `FACT_FK_RULES`; add further rules only after confirming source business rules.
# 9. The notebook does not generate Gold surrogate keys. Gold continues to resolve dimension keys from Silver business keys.
# 10. Run the notebook as a single orchestrated job to avoid concurrent processing of the same batch.

