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

# # Capital Markets — Gold Dimensional Model (Optimized)
# 
# **Notebook:** `NB_CapitalMarkets_Gold_Dimensional_Model_Optimized`  
# **Source Lakehouse:** `LH_CapitalMarkets_Silver` (additional)  
# **Target Lakehouse:** `LH_CapitalMarkets_Gold` (default)
# 
# This notebook rebuilds the existing Gold star schema with narrower fact tables. It does **not** add another layer or change Gold table names.
# 
# ### Gold dimensions
# - `dim_date`
# - `dim_client`
# - `dim_issuer` (used by trading and market facts)
# - `dim_ipo_issuer` (IPO-specific copy, isolated to prevent ambiguous filter paths)
# - `dim_instrument`
# - `dim_exchange`
# - `dim_currency`
# 
# ### Gold facts
# - `fact_equity_trades`
# - `fact_bond_trades`
# - `fact_market_prices` (unifies equity and bond market observations)
# - `fact_settlements`
# - `fact_ipo`
# 
# ### Optimization rules
# - Keep every surrogate key used by the existing semantic-model relationships, including `client_key` for now.
# - Remove redundant natural foreign keys from Gold facts only **after** they have been used to look up surrogate keys. Natural keys remain available in Silver and in Gold dimensions.
# - Retain `trade_id`, `bond_trade_id`, and `settlement_id` because existing distinct-count measures use them. They can be reconsidered only after the semantic model measures are changed and validated.
# - Remove market observation identifiers and unused transaction references from Gold because the agreed reporting scope has no transaction-level drill-through.
# - Retain reporting measures and attributes, including `asset_class`, settlement status/failure details, and IPO pricing, proceeds, subscription, and status fields.
# - Build `fact_ipo` at one row per `ipo_id`; `client_key` and `listing_date_key` may be NULL when the Silver source attributes are absent.
# - Silver remains unchanged and is the recovery/source-of-truth layer.
# 
# **Important:** The notebook overwrites the existing Gold tables. Run it only after reviewing the output column lists and ensuring no other reports depend on columns being removed. Refresh/sync the semantic model after the rebuild.
# 
# 
# **IPO issuer modeling:** `dim_ipo_issuer` is built from the same Silver `dim_issuer` source and uses the same deterministic `issuer_key`, but it is a physically separate Gold dimension. Relate it only to `fact_ipo`; do not relate it to `dim_issuer` or other facts. This prevents the IPO issuer path from creating ambiguous filter routes through shared dimensions.


# CELL ********************

from datetime import datetime, date, timedelta, timezone
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import IntegerType, LongType

print("Capital Markets Gold dimensional model initialized.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# CONFIGURATION
# ------------------------------------------------------------

SILVER_LAKEHOUSE = "LH_CapitalMarkets_Silver"  # Attach as additional Lakehouse
GOLD_LAKEHOUSE = "LH_CapitalMarkets_Gold"      # Set as default Lakehouse

SILVER_DIMENSIONS = {
    "dim_client": ("dim_client", "client_id", "client_key"),
    "dim_issuer": ("dim_issuer", "issuer_id", "issuer_key"),
    "dim_ipo_issuer": ("dim_issuer", "issuer_id", "issuer_key"),
    "dim_instrument": ("dim_instrument", "instrument_id", "instrument_key"),
    "dim_exchange": ("dim_exchange", "exchange_id", "exchange_key"),
    "dim_currency": ("dim_currency", "currency_code", "currency_key"),
}

SILVER_FACTS = [
    "fact_equity_trades",
    "fact_bond_trades",
    "fact_equity_market_prices",
    "fact_bond_market_prices",
    "fact_settlements",
    "fact_ipo",
]

GOLD_DIMENSION_TABLES = [
    "dim_date", "dim_client", "dim_issuer", "dim_instrument",
    "dim_exchange", "dim_currency", "dim_ipo_issuer"
]
GOLD_FACT_TABLES = [
    "fact_equity_trades", "fact_bond_trades",
    "fact_market_prices", "fact_settlements", "fact_ipo"
]

RUN_ID = "GOLD_MODEL_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
RUN_TIMESTAMP = datetime.now(timezone.utc)
AUDIT_TABLE = "gold_model_audit"
WRITE_MODE = "overwrite"

TECHNICAL_COLUMNS = {
    "silver_run_id", "silver_processed_at",
    "source_file_name", "ingestion_timestamp", "batch_id", "load_type"
}

print("Run ID:", RUN_ID)
print("Gold dimensions:", GOLD_DIMENSION_TABLES)
print("Gold facts:", GOLD_FACT_TABLES)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Preflight — verify Silver inputs, including IPO data
# 
# Attach `LH_CapitalMarkets_Silver` as an additional Lakehouse and set `LH_CapitalMarkets_Gold` as the notebook's default Lakehouse.
# 
# Run this cell first. It checks the expected Silver tables and prints their schemas. If any source is missing, stop and complete the relevant Silver transformation before continuing.


# CELL ********************

# ------------------------------------------------------------
# PREFLIGHT: CHECK SILVER TABLES
# ------------------------------------------------------------

REQUIRED_SILVER_TABLES = (
    [x[0] for x in SILVER_DIMENSIONS.values()] + SILVER_FACTS
)

missing_tables = []
for table_name in REQUIRED_SILVER_TABLES:
    try:
        spark.table(f"{SILVER_LAKEHOUSE}.dbo.{table_name}").limit(0)
    except Exception:
        try:
            # Fallback for a Lakehouse that is not schema-enabled.
            spark.table(f"{SILVER_LAKEHOUSE}.{table_name}").limit(0)
        except Exception as exc:
            missing_tables.append((table_name, str(exc)[:300]))

if missing_tables:
    raise ValueError(
        "Gold preflight failed. Missing Silver tables: " + str(missing_tables)
    )

def silver_table(table_name):
    candidates = [
        f"{SILVER_LAKEHOUSE}.dbo.{table_name}",
        f"{SILVER_LAKEHOUSE}.{table_name}",
    ]
    last_error = None
    for candidate in candidates:
        try:
            return spark.table(candidate)
        except Exception as exc:
            last_error = exc
    raise ValueError(f"Cannot resolve Silver table {table_name}: {last_error}")

for table_name in REQUIRED_SILVER_TABLES:
    df = silver_table(table_name)
    print(f"\n{table_name}: {df.count():,} rows")
    df.printSchema()


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Build Gold dimensions
# 
# Each Gold dimension preserves its natural key and business attributes, removes Silver/ingestion technical metadata, and adds a deterministic hash surrogate key.
# 
# The notebook fails on duplicate natural keys or hash collisions rather than silently creating an ambiguous dimension.


# CELL ********************

# ------------------------------------------------------------
# DIMENSION BUILD HELPERS
# ------------------------------------------------------------

def business_columns(df):
    return [c for c in df.columns if c.lower() not in TECHNICAL_COLUMNS]

def build_dimension(silver_name, natural_key, surrogate_key, gold_name):
    source = silver_table(silver_name)
    if natural_key not in source.columns:
        raise ValueError(
            f"{silver_name} is missing natural key '{natural_key}'. "
            f"Available columns: {source.columns}"
        )

    df = source.select(*business_columns(source))
    duplicate_natural_keys = (
        df.groupBy(natural_key).count().filter(F.col("count") > 1).limit(1).count()
    )
    if duplicate_natural_keys:
        raise ValueError(
            f"Duplicate natural keys found in {silver_name}.{natural_key}. "
            "Resolve duplicates in Silver before building Gold."
        )

    df = df.withColumn(
        surrogate_key,
        F.xxhash64(F.col(natural_key).cast("string")).cast("long")
    )

    hash_collisions = (
        df.groupBy(surrogate_key)
          .agg(F.countDistinct(natural_key).alias("natural_key_count"))
          .filter(F.col("natural_key_count") > 1)
          .limit(1).count()
    )
    if hash_collisions:
        raise ValueError(
            f"Surrogate-key hash collision detected for {gold_name}.{surrogate_key}."
        )

    (df.write.format("delta")
       .mode(WRITE_MODE)
       .option("overwriteSchema", "true")
       .saveAsTable(gold_name))

    print(f"{gold_name}: {df.count():,} rows")
    return df

for gold_name, (silver_name, natural_key, surrogate_key) in SILVER_DIMENSIONS.items():
    build_dimension(silver_name, natural_key, surrogate_key, gold_name)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Build the conformed date dimension
# 
# The date dimension spans the minimum through maximum dates found across transaction facts, IPO facts, optional debt-issuance facts, and reference instrument issue/maturity dates. Including `dim_instrument` is important because historical issue dates and future maturity dates may fall outside the trade/market observation period.
# 
# The cell also prints per-source date ranges so missing historical coverage can be identified before the dimension is written. No fiscal calendar is imposed because fiscal-year conventions can differ by issuer and jurisdiction.


# CELL ********************

# ------------------------------------------------------------
# DATE DIMENSION
# ------------------------------------------------------------

# Include business dates from facts AND date attributes on reference
# dimensions. The previous version scanned facts only, which could
# exclude earlier instrument issue dates and future maturities.
DATE_COLUMN_CANDIDATES = {
    "fact_equity_trades": ["trade_date"],
    "fact_bond_trades": ["trade_date", "settlement_date"],
    "fact_equity_market_prices": ["market_date"],
    "fact_bond_market_prices": ["market_date"],
    "fact_settlements": ["settlement_date"],
    "fact_ipo": ["issue_date", "listing_date"],
    "fact_debt_issuances": ["issue_date", "maturity_date"],
    "dim_instrument": ["issue_date", "maturity_date"],
}

date_frames = []
date_range_diagnostics = []

for table_name, date_columns in DATE_COLUMN_CANDIDATES.items():
    try:
        source = silver_table(table_name)
    except Exception as exc:
        print(f"Skipping optional date source {table_name}: {str(exc)[:180]}")
        continue

    for column_name in date_columns:
        if column_name not in source.columns:
            print(f"Skipping {table_name}.{column_name}: column not present")
            continue

        date_values = (
            source
            .select(F.col(column_name).cast("date").alias("calendar_date"))
            .filter(F.col("calendar_date").isNotNull())
        )

        # Capture each source column's range so unexpected date coverage
        # can be diagnosed before the date dimension is written.
        bounds = date_values.agg(
            F.min("calendar_date").alias("min_date"),
            F.max("calendar_date").alias("max_date"),
            F.count("calendar_date").alias("non_null_dates")
        ).first()

        date_range_diagnostics.append((
            table_name, column_name,
            bounds["min_date"], bounds["max_date"],
            bounds["non_null_dates"]
        ))

        if bounds["non_null_dates"] > 0:
            date_frames.append(date_values)

if not date_frames:
    raise ValueError("No usable date columns were found in Silver.")

print("Date coverage by source:")
for row in date_range_diagnostics:
    print(
        f"{row[0]}.{row[1]} | "
        f"min={row[2]} | max={row[3]} | "
        f"non_null_dates={row[4]:,}"
    )

all_dates = date_frames[0]
for frame in date_frames[1:]:
    all_dates = all_dates.unionByName(frame)

date_bounds = all_dates.agg(
    F.min("calendar_date").alias("min_date"),
    F.max("calendar_date").alias("max_date")
).first()

min_date = date_bounds["min_date"]
max_date = date_bounds["max_date"]

if min_date is None or max_date is None:
    raise ValueError("Could not determine date range for dim_date.")

number_of_days = (max_date - min_date).days
date_rows = [
    (min_date + timedelta(days=i),)
    for i in range(number_of_days + 1)
]

date_df = spark.createDataFrame(date_rows, ["calendar_date"])
date_df = (
    date_df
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
            F.col("calendar_year"), F.lit("-Q"),
            F.col("calendar_quarter")
        )
    )
)

(date_df.write.format("delta")
 .mode(WRITE_MODE)
 .option("overwriteSchema", "true")
 .saveAsTable("dim_date"))

print(f"dim_date range: {min_date} to {max_date}")
print(f"dim_date rows: {date_df.count():,}")
display(date_df.orderBy("calendar_date").limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Shared Gold enrichment helpers
# 
# Fact tables use natural keys from Silver temporarily to look up dimension surrogate keys. The natural foreign keys are then projected out of the Gold fact tables, while the surrogate keys required by Power BI relationships are retained. Instrument attributes provide issuer and exchange context where the source fact does not carry those keys directly.


# CELL ********************

# ------------------------------------------------------------
# FACT ENRICHMENT HELPERS
# ------------------------------------------------------------

def attach_dimension_key(
    df, dimension_table, fact_natural_key, dimension_natural_key,
    surrogate_key, output_key, required=True
):
    if fact_natural_key not in df.columns:
        if required:
            raise ValueError(
                f"Fact is missing required key column '{fact_natural_key}'. "
                f"Columns: {df.columns}"
            )
        return df

    dim = spark.table(dimension_table).select(
        F.col(dimension_natural_key).alias("__dim_natural_key"),
        F.col(surrogate_key).alias(output_key)
    )
    result = (
        df.join(
            dim,
            df[fact_natural_key].cast("string") == F.col("__dim_natural_key").cast("string"),
            "left"
        )
        .drop("__dim_natural_key")
    )

    if required:
        missing = result.filter(F.col(output_key).isNull()).limit(1).count()
        if missing:
            raise ValueError(
                f"Unmatched dimension relationship: {fact_natural_key} "
                f"-> {dimension_table}.{dimension_natural_key}"
            )
    return result


def attach_instrument_context(df):
    if "instrument_id" not in df.columns:
        raise ValueError(f"Fact does not contain instrument_id. Columns: {df.columns}")

    instrument_lookup = spark.table("dim_instrument").select(
        "instrument_id",
        F.col("issuer_id").alias("__instrument_issuer_id"),
        F.col("exchange_id").alias("__instrument_exchange_id")
    )

    result = df.join(instrument_lookup, "instrument_id", "left")
    if result.filter(F.col("__instrument_issuer_id").isNull()).limit(1).count():
        raise ValueError("A fact instrument_id could not be resolved to dim_instrument.")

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
            f"Date column '{source_date_column}' is missing. Available: {df.columns}"
        )
    result = df.withColumn(
        output_key,
        F.date_format(F.col(source_date_column).cast("date"), "yyyyMMdd").cast("int")
    )
    missing = result.filter(F.col(output_key).isNull()).limit(1).count()
    if missing:
        raise ValueError(f"Null/unparseable date values found in {source_date_column}.")
    return result


def remove_silver_metadata(df):
    drop_cols = [c for c in df.columns if c.lower() in TECHNICAL_COLUMNS]
    return df.drop(*drop_cols)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 5. Gold transaction facts
# 
# Equity and bond trades remain separate facts. Natural IDs used only to resolve dimension members are removed after enrichment. Surrogate keys are retained for the existing relationships. Trade-level identifiers remain because the current semantic model uses distinct-count measures; they are not being removed in this optimization pass.


# CELL ********************

# ------------------------------------------------------------
# EQUITY TRADE FACT — NARROW GOLD PROJECTION
# ------------------------------------------------------------

equity = remove_silver_metadata(silver_table("fact_equity_trades"))
equity = attach_dimension_key(
    equity, "dim_client", "client_id", "client_id", "client_key", "client_key"
)
equity = attach_dimension_key(
    equity, "dim_currency", "currency", "currency_code", "currency_key", "currency_key"
)
equity = attach_instrument_context(equity)
equity = attach_date_key(equity, "trade_date", "trade_date_key")

# Keep the trade identifier for the existing DISTINCTCOUNT measure.
# Keep all dimension surrogate keys used by the current semantic model.
EQUITY_GOLD_COLUMNS = [
    "trade_id", "trade_type", "trade_status",
    "quantity", "price", "gross_amount", "commission",
    "client_key", "currency_key", "instrument_key", "issuer_key",
    "exchange_key", "trade_date_key"
]
missing = [c for c in EQUITY_GOLD_COLUMNS if c not in equity.columns]
if missing:
    raise ValueError(f"Equity Gold projection is missing columns: {missing}")
equity = equity.select(*EQUITY_GOLD_COLUMNS)

(equity.write.format("delta")
 .mode(WRITE_MODE).option("overwriteSchema", "true")
 .saveAsTable("fact_equity_trades"))

print("fact_equity_trades:", equity.count())
print("Gold columns:", equity.columns)
display(equity.limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ------------------------------------------------------------
# BOND TRADE FACT — NARROW GOLD PROJECTION
# ------------------------------------------------------------

bond = remove_silver_metadata(silver_table("fact_bond_trades"))
bond = attach_dimension_key(
    bond, "dim_client", "client_id", "client_id", "client_key", "client_key"
)
bond = attach_dimension_key(
    bond, "dim_currency", "currency", "currency_code", "currency_key", "currency_key"
)
bond = attach_instrument_context(bond)
bond = attach_date_key(bond, "trade_date", "trade_date_key")
bond = attach_date_key(bond, "settlement_date", "settlement_date_key")

# Keep the bond trade identifier for the existing DISTINCTCOUNT measure.
BOND_GOLD_COLUMNS = [
    "bond_trade_id", "trade_status",
    "quantity", "face_value", "clean_price", "dirty_price",
    "accrued_interest_per_100", "gross_amount", "yield_to_maturity",
    "client_key", "currency_key", "instrument_key", "issuer_key",
    "exchange_key", "trade_date_key", "settlement_date_key"
]
missing = [c for c in BOND_GOLD_COLUMNS if c not in bond.columns]
if missing:
    raise ValueError(f"Bond Gold projection is missing columns: {missing}")
bond = bond.select(*BOND_GOLD_COLUMNS)

(bond.write.format("delta")
 .mode(WRITE_MODE).option("overwriteSchema", "true")
 .saveAsTable("fact_bond_trades"))

print("fact_bond_trades:", bond.count())
print("Gold columns:", bond.columns)
display(bond.limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 6. Unified market-price fact
# 
# Equity and bond market observations have different measures. The Gold fact unifies them at the common grain of one instrument observation per market date while preserving asset-specific measures as nullable columns.
# 
# `asset_class` distinguishes the two source domains. The high-cardinality source market-data identifiers and composed `market_price_id` are not retained in Gold because transaction-level drill-through is out of scope. They remain available in Silver.


# CELL ********************

# ------------------------------------------------------------
# UNIFIED MARKET PRICE FACT — NARROW GOLD PROJECTION
# ------------------------------------------------------------

equity_prices = remove_silver_metadata(
    silver_table("fact_equity_market_prices")
).withColumn("asset_class", F.lit("EQUITY"))

bond_prices = remove_silver_metadata(
    silver_table("fact_bond_market_prices")
).withColumn("asset_class", F.lit("BOND"))

market_prices = equity_prices.unionByName(
    bond_prices, allowMissingColumns=True
)

market_prices = attach_dimension_key(
    market_prices, "dim_currency", "currency", "currency_code",
    "currency_key", "currency_key"
)
market_prices = attach_instrument_context(market_prices)
market_prices = attach_date_key(
    market_prices, "market_date", "market_date_key"
)

# No market-data row identifier is required for the agreed reporting scope.
# Retain every conformed dimension key and the price/volume/yield measures.
MARKET_PRICE_GOLD_COLUMNS = [
    "asset_class", "open_price", "high_price", "low_price", "close_price",
    "adjusted_close", "traded_volume", "market_cap", "clean_price",
    "dirty_price", "accrued_interest_per_100", "yield_to_maturity",
    "currency_key", "instrument_key", "issuer_key", "exchange_key",
    "market_date_key"
]
missing = [c for c in MARKET_PRICE_GOLD_COLUMNS if c not in market_prices.columns]
if missing:
    raise ValueError(f"Market price Gold projection is missing columns: {missing}")
market_prices = market_prices.select(*MARKET_PRICE_GOLD_COLUMNS)

(market_prices.write.format("delta")
 .mode(WRITE_MODE).option("overwriteSchema", "true")
 .saveAsTable("fact_market_prices"))

print("fact_market_prices:", market_prices.count())
print("Gold columns:", market_prices.columns)
display(market_prices.groupBy("asset_class").count())
display(market_prices.limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 7. Settlement fact
# 
# Settlement remains at one row per settlement event. It retains the settlement identifier for the existing distinct-count measure, settlement amount/status/failure details, and the currency/date surrogate keys. The polymorphic trade reference and payment reference are omitted from Gold because transaction-level investigation is out of scope; they remain available in Silver.


# CELL ********************

# ------------------------------------------------------------
# SETTLEMENT FACT — NARROW GOLD PROJECTION
# ------------------------------------------------------------

settlements = remove_silver_metadata(silver_table("fact_settlements"))
settlements = attach_dimension_key(
    settlements, "dim_currency", "settlement_currency", "currency_code",
    "currency_key", "currency_key"
)
settlements = attach_date_key(
    settlements, "settlement_date", "settlement_date_key"
)

SETTLEMENT_GOLD_COLUMNS = [
    "settlement_id", "settlement_amount", "settlement_status",
    "failure_reason", "currency_key", "settlement_date_key"
]
missing = [c for c in SETTLEMENT_GOLD_COLUMNS if c not in settlements.columns]
if missing:
    raise ValueError(f"Settlement Gold projection is missing columns: {missing}")
settlements = settlements.select(*SETTLEMENT_GOLD_COLUMNS)

(settlements.write.format("delta")
 .mode(WRITE_MODE).option("overwriteSchema", "true")
 .saveAsTable("fact_settlements"))

print("fact_settlements:", settlements.count())
print("Gold columns:", settlements.columns)
display(settlements.limit(5))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 8. IPO fact
# 
# Build `fact_ipo` from the existing Silver `fact_ipo` table. The grain is one row per `ipo_id`. The fact retains IPO measures and status, plus conformed issuer, client, instrument, exchange, currency, issue-date, and listing-date keys.
# 
# `issuer_key`, `instrument_key`, `exchange_key`, `currency_key`, and `issue_date_key` are required. `client_key` and `listing_date_key` remain nullable because the Silver schema allows those attributes to be absent (for example, an IPO may not yet have a listing date). A non-null client ID that fails to match the client dimension still raises an error.


# CELL ********************

# ------------------------------------------------------------
# IPO FACT — NARROW GOLD PROJECTION
# ------------------------------------------------------------

ipo = remove_silver_metadata(silver_table("fact_ipo"))

required_ipo_columns = [
    "ipo_id", "issuer_id", "instrument_id", "exchange_id",
    "issue_date", "issue_price", "shares_offered",
    "subscription_ratio", "issue_size", "underwriting_fee",
    "ipo_status", "currency"
]
missing = [c for c in required_ipo_columns if c not in ipo.columns]
if missing:
    raise ValueError(f"Silver fact_ipo is missing required columns: {missing}")

# One row per IPO is the declared fact grain.
if ipo.filter(F.col("ipo_id").isNull()).limit(1).count():
    raise ValueError("Silver fact_ipo contains a NULL ipo_id.")

duplicate_ipo_ids = (
    ipo.groupBy("ipo_id").count()
       .filter(F.col("count") > 1)
       .limit(1).count()
)
if duplicate_ipo_ids:
    raise ValueError("Duplicate ipo_id values found in Silver fact_ipo.")

# Required conformed dimensions.
ipo = attach_dimension_key(
    ipo, "dim_ipo_issuer", "issuer_id", "issuer_id",
    "issuer_key", "issuer_key"
)
ipo = attach_dimension_key(
    ipo, "dim_instrument", "instrument_id", "instrument_id",
    "instrument_key", "instrument_key"
)
ipo = attach_dimension_key(
    ipo, "dim_exchange", "exchange_id", "exchange_id",
    "exchange_key", "exchange_key"
)
ipo = attach_dimension_key(
    ipo, "dim_currency", "currency", "currency_code",
    "currency_key", "currency_key"
)

# Client is optional in the Silver schema. Preserve NULL client_key
# when client_id is NULL, but fail if a populated ID cannot be matched.
if "client_id" in ipo.columns:
    ipo = attach_dimension_key(
        ipo, "dim_client", "client_id", "client_id",
        "client_key", "client_key", required=False
    )
    unmatched_clients = (
        ipo.filter(F.col("client_id").isNotNull() & F.col("client_key").isNull())
           .limit(1).count()
    )
    if unmatched_clients:
        raise ValueError(
            "A populated fact_ipo.client_id could not be resolved to dim_client."
        )
else:
    ipo = ipo.withColumn("client_key", F.lit(None).cast("long"))

# Issue date is required; listing date is nullable.
ipo = attach_date_key(ipo, "issue_date", "issue_date_key")
if "listing_date" in ipo.columns:
    ipo = ipo.withColumn(
        "listing_date_key",
        F.date_format(
            F.col("listing_date").cast("date"), "yyyyMMdd"
        ).cast("int")
    )
else:
    ipo = ipo.withColumn("listing_date_key", F.lit(None).cast("int"))

# A populated listing date must be represented in the conformed date range.
unresolved_listing_dates = (
    ipo.filter(F.col("listing_date").isNotNull() & F.col("listing_date_key").isNull())
       .limit(1).count()
)
if unresolved_listing_dates:
    raise ValueError(
        "A populated fact_ipo.listing_date could not be converted to listing_date_key."
    )

IPO_GOLD_COLUMNS = [
    "ipo_id", "issue_price", "shares_offered", "subscription_ratio",
    "issue_size", "underwriting_fee", "ipo_status",
    "issue_date_key", "listing_date_key",
    "issuer_key", "client_key", "instrument_key",
    "exchange_key", "currency_key"
]
missing = [c for c in IPO_GOLD_COLUMNS if c not in ipo.columns]
if missing:
    raise ValueError(f"IPO Gold projection is missing columns: {missing}")

ipo = ipo.select(*IPO_GOLD_COLUMNS)

(ipo.write.format("delta")
 .mode(WRITE_MODE).option("overwriteSchema", "true")
 .saveAsTable("fact_ipo"))

print("fact_ipo:", ipo.count())
print("Gold columns:", ipo.columns)
display(ipo.groupBy("ipo_status").count())
display(ipo.limit(5))




# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 9. Gold validation
# 
# The final checks verify expected Gold tables, row counts, schemas, and required relationship surrogate keys. The fact projections also print their final columns so the schema change is visible during the run.
# 
# Compare row counts with the previous Gold build. Fact row counts should remain unchanged; only columns are being pruned.


# CELL ********************

# ------------------------------------------------------------
# FINAL VALIDATION
# ------------------------------------------------------------

EXPECTED_GOLD_TABLES = GOLD_DIMENSION_TABLES + GOLD_FACT_TABLES

validation_rows = []
for table_name in EXPECTED_GOLD_TABLES:
    df = spark.table(table_name)
    row_count = df.count()
    validation_rows.append((RUN_ID, table_name, row_count, "SUCCESS", RUN_TIMESTAMP))
    print(f"\n{table_name}: {row_count:,} rows | {len(df.columns)} columns")
    df.printSchema()
    display(df.limit(5))

# Keep client_key because the existing semantic model has dim_client
# relationships. If you later remove client analysis, remove those
# relationships and client_key together as a separate model change.
FACT_KEY_CHECKS = {
    "fact_equity_trades": [
        "client_key", "issuer_key", "instrument_key",
        "exchange_key", "currency_key", "trade_date_key"
    ],
    "fact_bond_trades": [
        "client_key", "issuer_key", "instrument_key",
        "exchange_key", "currency_key", "trade_date_key", "settlement_date_key"
    ],
    "fact_market_prices": [
        "issuer_key", "instrument_key", "exchange_key",
        "currency_key", "market_date_key"
    ],
    "fact_settlements": ["currency_key", "settlement_date_key"],
    "fact_ipo": [
        "issuer_key", "instrument_key", "exchange_key",
        "currency_key", "issue_date_key"
    ]
}

for table_name, key_columns in FACT_KEY_CHECKS.items():
    df = spark.table(table_name)
    for key_column in key_columns:
        if key_column not in df.columns:
            raise ValueError(f"{table_name} is missing expected Gold key {key_column}.")
        null_count = df.filter(F.col(key_column).isNull()).limit(1).count()
        if null_count:
            raise ValueError(
                f"{table_name}.{key_column} contains NULL values. "
                "Investigate the Silver relationship or source data."
            )

audit_schema = (
    "run_id STRING, table_name STRING, row_count LONG, "
    "status STRING, audit_timestamp TIMESTAMP"
)
audit_df = spark.createDataFrame(
    validation_rows,
    schema=audit_schema
)
(audit_df.write.format("delta")
 .mode("append").option("mergeSchema", "true")
 .saveAsTable(AUDIT_TABLE))

display(audit_df)
print("Optimized Gold dimensional model build and validation completed.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Operational notes and next steps
# 
# 1. Set `LH_CapitalMarkets_Gold` as the notebook's default Lakehouse and attach `LH_CapitalMarkets_Silver` as an additional Lakehouse.
# 2. This is a full Gold rebuild. It overwrites only the Gold tables listed in the configuration; it does not modify Silver.
# 3. **Before running:** verify that no existing report, notebook, or downstream process uses the fact columns intentionally removed by the narrow projections.
# 4. Existing fact row counts should remain the same as the previous build; `fact_ipo` is a new Gold fact. Compare the printed counts and schemas.
# 5. The existing surrogate keys are preserved for Power BI relationships. `fact_ipo` adds `issuer_key`, `instrument_key`, `exchange_key`, `currency_key`, `issue_date_key`, and nullable `client_key` / `listing_date_key`. Do not replace deterministic hash surrogate keys with random IDs.
# 6. After a successful rebuild, refresh/sync the semantic model, add `fact_ipo` and `dim_ipo_issuer`, create the IPO-specific relationship, and confirm all existing relationships and measures. `trade_id`, `bond_trade_id`, and `settlement_id` remain for current distinct-count measures.
# 7. If the semantic model still exceeds the trial memory limit, the next step is to inspect model memory/query usage and selectively remove unused dimensions/columns; this column pruning alone is not guaranteed to bring the model under 3 GB.
# 8. IPO data is included in Gold as `fact_ipo`, with an isolated `dim_ipo_issuer` dimension. Connect `dim_ipo_issuer` only to `fact_ipo`. Debt-issuance data remains in Silver and is not included in this Gold star schema.
# 9. This notebook has not been executed against your Fabric workspace. Run it in Fabric and review all preflight, row-count, schema, and key-validation output before refreshing Power BI.
# 
# **Next project stage:** rebuild Gold, validate unchanged row counts and required keys, then sync the existing Power BI semantic model.

