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
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Capital Markets • Reprise Silver des rejets liés aux émetteurs
# V2 • Vérifier le workspace DEV et le Lakehouse Silver. Toutes les tables sont qualifiées par workspace, Lakehouse et schéma dbo. La première cellule Python contrôle la résolution des huit tables.
# 
# En DEV, attacher LH_CapitalMarkets_Silver par défaut. Suspendre les exécutions concurrentes pendant la reprise.
# Exécuter toutes les cellules en simulation. Vérifier les cinq identifiants et les deux lots, puis passer DRY_RUN à False et réexécuter toutes les cellules.
# Les rejets d’origine restent en quarantaine pour la traçabilité. Le préfixe REC_ISSUER_V1_ identifie les lots de reprise dans l’audit incrémental. Exclure ces reprises du décompte des nouvelles entrées Bronze.
# Les écritures Delta et l’audit sont distincts. En cas d’interruption, relancer en simulation. AUDIT_ONLY indique que les faits sont présents et que le succès reste à journaliser. ALREADY_RECOVERED ne déclenche aucune écriture.
# Après les deux succès, lancer Gold Incremental pour les IPO. Les émissions de dette restent dans Silver.


# CELL ********************

from pyspark.sql import functions as F
from delta.tables import DeltaTable
from datetime import datetime, timezone
from uuid import uuid4

DRY_RUN = True
RUN = "SILVER_RECOVERY_" + uuid4().hex
AUDIT = "silver_incremental_batch_audit"
REASON = "ORPHAN_FOREIGN_KEY:issuer_id->dim_issuer.issuer_id"
SCOPE = {
    "ipo_records": ("fact_ipo", "ipo_id", ["IPO9000001","IPO9000002","IPO9000003"]),
    "debt_issuance": ("fact_debt_issuances", "issuance_id", ["DEBT9000001","DEBT9000003"])
}
WORKSPACE = "YOUR_WORKSPACE"
LAKEHOUSE = "LH_CapitalMarkets_Silver"

def silver_name(table):
    return f"`{WORKSPACE}`.`{LAKEHOUSE}`.`dbo`.`{table}`"

def read_silver(table):
    return spark.table(silver_name(table))

print("Target", silver_name(AUDIT), "DRY_RUN", DRY_RUN, RUN)
for table in [AUDIT,"dim_issuer","dim_instrument","dim_exchange"] + [v[0] for v in SCOPE.values()] + ["quarantine_incremental_"+e for e in SCOPE]:
    read_silver(table).limit(0).collect()
    print("Resolved", table)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def check(condition, message):
    if not condition:
        raise RuntimeError(message)

def existing(target, key, ids, batch):
    rows = (read_silver(target).filter(F.col(key).isin(ids) | (F.col("batch_id")==batch))
            .select(key,"batch_id").limit(len(ids)+1).collect())
    check(not rows or (len(rows)==len(ids) and {r[key] for r in rows}==set(ids)
          and all(r.batch_id==batch for r in rows)), f"{target}: partial batch or conflicting IDs")
    return bool(rows)

def succeeded(entity, batch, n):
    rows = (read_silver(AUDIT).filter((F.col("source_entity")==entity) &
            (F.col("batch_id")==batch) & (F.col("status")=="SUCCESS")).collect())
    check(not rows or (len(rows)==1 and rows[0].inserted_or_updated_count==n
          and rows[0].source_count==n and rows[0].target_table==SCOPE[entity][0]),
          f"{entity}: inconsistent recovery audit")
    return bool(rows)

def prepare(entity):
    target,key,ids = SCOPE[entity]
    n = len(ids)
    q = (read_silver("quarantine_incremental_"+entity)
         .filter((F.col("rejection_reason")==REASON) & F.col(key).isin(ids)))
    rows = q.select(key,"batch_id","source_file_name").collect()
    check(len(rows)==n and {r[key] for r in rows}==set(ids), f"{entity}: missing or duplicate reject")
    origins = {(r.batch_id,r.source_file_name) for r in rows}
    check(len(origins)==1 and all(next(iter(origins))), f"{entity}: ambiguous origin")
    original,filename = next(iter(origins))
    batch = "REC_ISSUER_V1_" + original
    loaded = existing(target,key,ids,batch)
    logged = succeeded(entity,batch,n)
    check(not logged or loaded, f"{entity}: audit exists without target rows")
    # Validate current reference keys and instrument ownership together.
    valid = q.join(read_silver("dim_issuer").filter("is_current = true").select("issuer_id"),
                   ["issuer_id"],"left_semi")
    keys = ["instrument_id","issuer_id"]
    if entity=="ipo_records":
        keys.append("exchange_id")
        valid = valid.join(read_silver("dim_exchange").select("exchange_id"),["exchange_id"],"left_semi")
    valid = valid.join(read_silver("dim_instrument").filter("is_current = true").select(*keys),
                       keys,"left_semi")
    check(valid.count()==n, f"{entity}: invalid issuer, instrument or exchange relationship")
    schema = read_silver(target).schema
    df = (valid.withColumn("batch_id",F.lit(batch)).withColumn("silver_run_id",F.lit(RUN))
          .withColumn("silver_processed_at", F.current_timestamp()))
    missing = set(schema.names)-set(df.columns)
    check(not missing, f"{target}: missing fields {missing}")
    check("batch_id" in schema.names, f"{target}: batch_id required")
    projected = df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in schema])
    # Materialize the 2 or 3 rows before any Delta write. Reject lossy null casts.
    before = {r[key]:r for r in df.collect()}
    after = projected.collect()
    for r in after:
        for f in schema:
            check(r[f.name] is not None or (f.nullable and before[r[key]][f.name] is None),
                  f"{target}: unexpected null in {f.name}")
    state = "ALREADY_RECOVERED" if logged else "AUDIT_ONLY" if loaded else "READY_FOR_RECOVERY"
    print(entity, state, n, batch, ids)
    return entity,target,key,ids,batch,filename,spark.createDataFrame(after,schema)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

def log_result(entity,target,batch,filename,n,status,error=None):
    record = dict(run_id=RUN, source_entity=entity, target_table=target,
                  batch_id=batch, source_file_name=filename, source_count=n,
                  inserted_or_updated_count=n if status=="SUCCESS" else 0,
                  quarantined_count=0, status=status, audit_timestamp=datetime.now(timezone.utc),
                  error_message=error)
    spark.createDataFrame([record],read_silver(AUDIT).schema).write.format("delta").mode("append").saveAsTable(silver_name(AUDIT))

def recover(entity,target,key,ids,batch,filename,data):
    n = len(ids)
    if succeeded(entity,batch,n):
        check(existing(target,key,ids,batch), "Audit without target rows")
        return
    try:
        if not existing(target,key,ids,batch):
            (DeltaTable.forName(spark,silver_name(target)).alias("t")
             .merge(data.alias("s"),f"t.{key} = s.{key}")
             .whenNotMatchedInsertAll().execute())
        check(existing(target,key,ids,batch), f"{target}: post-merge check failed")
        actual = read_silver(target).filter(F.col("batch_id")==batch)
        compare = [c for c in data.columns if c not in ("silver_run_id","silver_processed_at")]
        check(not data.select(*compare).exceptAll(actual.select(*compare)).take(1),
              f"{target}: target differs from quarantine")
    except Exception as exc:
        log_result(entity,target,batch,filename,n,"FAILED",str(exc)[:2000])
        raise
    log_result(entity,target,batch,filename,n,"SUCCESS")
    print("SUCCESS", target, n, batch)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

plans = [prepare(entity) for entity in SCOPE]
if DRY_RUN:
    print("Preview only. No writes.")
else:
    for plan in plans:
        recover(*plan)
    display(read_silver(AUDIT).filter(F.col("batch_id").isin([p[4] for p in plans])))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
