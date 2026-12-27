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
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Capital Markets • Data Quality & Monitoring
# **DEV · Simulation par défaut**  
# Attacher le Lakehouse Gold. Vérifier le workspace, puis exécuter toutes les cellules. La publication facultative remplace uniquement la table de suivi. Les six journaux et les quarantaines restent intacts. Bronze couvre les fichiers incrémentaux. Le modèle initial Gold fournit des instantanés, exclus des flux.

# CELL ********************

WORKSPACE = "YOUR_WORKSPACE"
def prefix(layer):
    return f"`{WORKSPACE}`.`LH_CapitalMarkets_{layer}`.`dbo`."
B, S, G = [prefix(layer) for layer in ("Bronze","Silver","Gold")]
TARGET = G+"gold_data_quality_monitoring"
print(TARGET)
publish = True
fail_on_open_gold = False
sources = {
    "dq_b": B+"bronze_incremental_file_audit",
    "dq_ref": S+"silver_reference_audit",
    "dq_f": S+"silver_fact_audit",
    "dq_s": S+"silver_incremental_batch_audit",
    "dq_q": S+"quarantine_settlements",
    "dq_model": G+"gold_model_audit",
    "dq_g": G+"gold_incremental_batch_audit"
}
for alias, table in sources.items():
    spark.table(table).createOrReplaceTempView(alias)
    print(alias, table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Historique des tentatives
# Une ligne par événement. is_latest désigne le dernier événement. is_effective retient une tentative par lot et cible, en écartant les fichiers ignorés. Sans batch_id initial, la dernière exécution par entité et cible fait référence. Les échecs historiques restent consultables.
# Pour les règlements, la quarantaine est recomptée par silver_run_id. Une absence de détail ne prouve pas un zéro si les volumes divergent.

# CELL ********************

dq = spark.sql("""
WITH rejects AS (
 SELECT silver_run_id, COUNT(*) AS observed
 FROM dq_q GROUP BY silver_run_id
), events AS (
 SELECT 'BRONZE' AS data_layer, 'INCREMENTAL' AS load_type,
 'FILE' AS audit_type, CAST(NULL AS STRING) AS run_id, batch_id,
 table_name AS source_entity, table_name AS target_table, audit_timestamp,
 status, rows_read AS source_count, rows_appended AS processed_count,
 CAST(NULL AS BIGINT) AS audit_quarantine_count,
 CAST(NULL AS BIGINT) AS actual_quarantine_count,
 CAST(NULL AS BIGINT) AS snapshot_count, error_message
 FROM dq_b
 UNION ALL
 SELECT 'SILVER','INITIAL','REFERENCE',run_id,NULL,entity,
 CONCAT('dim_',CASE entity WHEN 'currencies' THEN 'currency'
 WHEN 'exchanges' THEN 'exchange' WHEN 'clients' THEN 'client'
 WHEN 'issuers' THEN 'issuer' WHEN 'instruments' THEN 'instrument' ELSE entity END),
 audit_timestamp,status,source_count,silver_count,quarantine_count,NULL,NULL,error_message
 FROM dq_ref
 UNION ALL
 SELECT 'SILVER','INITIAL','FACT',a.run_id,NULL,source_entity,target_table,
 audit_timestamp,status,source_count,silver_count,quarantine_count,
 CASE WHEN source_entity='settlements' THEN CASE WHEN r.observed IS NOT NULL THEN r.observed WHEN a.source_count=a.silver_count THEN 0 END END,NULL,NULL
 FROM dq_f a LEFT JOIN rejects r ON a.run_id=r.silver_run_id
 UNION ALL
 SELECT 'SILVER','INCREMENTAL','BATCH',run_id,batch_id,source_entity,target_table,
 audit_timestamp,status,source_count,inserted_or_updated_count,quarantined_count,NULL,NULL,error_message
 FROM dq_s
 UNION ALL
 SELECT 'GOLD','INITIAL','MODEL',run_id,NULL,table_name,table_name,
 audit_timestamp,status,NULL,NULL,NULL,NULL,row_count,NULL FROM dq_model
 UNION ALL
 SELECT 'GOLD','INCREMENTAL','BATCH',run_id,batch_id,source_entity,target_table,
 audit_timestamp,status,source_count,inserted_or_updated_count,NULL,NULL,NULL,error_message
 FROM dq_g
), tagged AS (
 SELECT *, CAST(audit_timestamp AS DATE) AS audit_date,
 CASE WHEN SUBSTR(batch_id,1,14)='REC_ISSUER_V1_' THEN 1 ELSE 0 END AS is_recovery,
 CASE WHEN SUBSTR(batch_id,1,14)='REC_ISSUER_V1_' THEN SUBSTR(batch_id,15) ELSE batch_id END AS original_batch_id,
 CASE WHEN UPPER(status) LIKE 'SKIPPED%' THEN 1 ELSE 0 END AS skipped,
 CASE WHEN UPPER(status) IN ('SUCCESS','SUCCESS_WITH_QUARANTINE') THEN 1 ELSE 0 END AS ok,
 COALESCE(actual_quarantine_count,audit_quarantine_count) AS quarantine_count,
 actual_quarantine_count-audit_quarantine_count AS audit_discrepancy
 FROM events
), ranked AS (
 SELECT *,
 ROW_NUMBER() OVER (PARTITION BY data_layer,load_type,audit_type,source_entity,target_table,batch_id
 ORDER BY audit_timestamp DESC,run_id DESC,status DESC) AS attempt_rank,
 ROW_NUMBER() OVER (PARTITION BY data_layer,load_type,audit_type,source_entity,target_table,batch_id
 ORDER BY skipped,audit_timestamp DESC,run_id DESC,status DESC) AS effective_rank
 FROM tagged
), flags AS (
 SELECT *,CASE WHEN attempt_rank=1 THEN 1 ELSE 0 END AS is_latest,
 CASE WHEN effective_rank=1 AND skipped=0 THEN 1 ELSE 0 END AS is_effective,
 CASE WHEN data_layer='SILVER' AND load_type='INITIAL'
 THEN source_count-processed_count-quarantine_count END AS reconciliation_gap
 FROM ranked
), recoveries AS (
 SELECT source_entity,target_table,original_batch_id,SUM(processed_count) AS recovered,
 MAX(audit_timestamp) AS recovery_timestamp
 FROM flags WHERE data_layer='SILVER' AND is_recovery=1 AND is_effective=1 AND ok=1
 GROUP BY source_entity,target_table,original_batch_id
), linked AS (
 SELECT f.*,r.recovery_timestamp,
 CASE WHEN f.is_effective=1 AND f.is_recovery=0 AND f.ok=1 AND f.data_layer='SILVER'
 THEN f.source_count END AS quality_input,
 CASE WHEN f.is_effective=1 AND f.is_recovery=0 AND f.ok=1 AND f.data_layer='SILVER'
 THEN f.quarantine_count END AS rejected_rows,
 CASE WHEN f.is_effective=1 AND f.is_recovery=0 AND f.ok=1 AND f.data_layer='SILVER'
 THEN COALESCE(r.recovered,0) END AS recovered_rows,
 CASE WHEN f.data_layer='GOLD' AND f.load_type='INCREMENTAL' AND f.is_effective=1
 AND UPPER(f.status)='FAILED' THEN 1 ELSE 0 END AS open_gold_failure,
 CASE WHEN f.is_effective=1 AND f.ok=1 AND f.is_recovery=0 THEN f.processed_count END AS regular_output
 FROM flags f LEFT JOIN recoveries r ON f.source_entity=r.source_entity
 AND f.target_table=r.target_table AND f.batch_id=r.original_batch_id
 AND f.data_layer='SILVER' AND f.is_effective=1 AND f.is_recovery=0 AND f.ok=1
)
SELECT *, rejected_rows-recovered_rows AS open_rejects,
 quality_input-rejected_rows AS accepted_first_pass
FROM linked""").cache()
dq.createOrReplaceTempView("dq_events")
print("Audit events",dq.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Contrôles avant publication
# Les reprises REC_ISSUER_V1_ sont créditées au lot Silver d'origine. La date des KPI est donc celle du lot initial. Pour suivre le jour de reprise, examiner les événements is_recovery = 1. Les rejets ouverts sont ceux qui ne disposent pas d’une reprise enregistrée dans ce périmètre.

# CELL ********************

display(spark.sql("""
SELECT source_entity,load_type,quality_input,accepted_first_pass,rejected_rows,
 recovered_rows,open_rejects,audit_discrepancy,reconciliation_gap
FROM dq_events WHERE quality_input IS NOT NULL AND
 (rejected_rows>0 OR recovered_rows>0 OR source_entity='settlements')
ORDER BY load_type,source_entity
"""))
display(spark.sql("""
SELECT data_layer,source_entity,target_table,batch_id,status,processed_count,audit_timestamp
FROM dq_events WHERE is_recovery=1 ORDER BY audit_timestamp
"""))
display(spark.sql("""
SELECT data_layer,load_type,status,COUNT(*) AS attempts,
 SUM(is_effective) AS effective_events,SUM(open_gold_failure) AS blocked
FROM dq_events GROUP BY data_layer,load_type,status ORDER BY data_layer,load_type,status
"""))
blocked=dq.filter("open_gold_failure=1")
display(blocked.select("source_entity","batch_id","error_message"))
issues=dq.filter("""
 (quality_input IS NOT NULL AND (rejected_rows IS NULL OR rejected_rows<0
 OR rejected_rows>quality_input OR open_rejects<0 OR recovered_rows<0))
 OR (data_layer='SILVER' AND is_effective=1 AND ok=1 AND is_recovery=0 AND source_count IS NULL)
 OR (data_layer='SILVER' AND is_effective=1 AND ok=1 AND load_type='INITIAL'
 AND (reconciliation_gap IS NULL OR reconciliation_gap<>0))
""")
display(issues)
balance=spark.sql("""
SELECT COALESCE(SUM(recovered_rows),0) AS linked,
 COALESCE(SUM(CASE WHEN data_layer='SILVER' AND is_effective=1 AND is_recovery=1
 AND ok=1 THEN processed_count ELSE 0 END),0) AS logged
FROM dq_events
""").first()
print("Silver recovery",balance,"Open Gold failures",blocked.count())
if issues.take(1) or balance.linked!=balance.logged:
    raise ValueError("Contrôler les écarts ou reprises sans lot source avant publication.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Identifier les clés manquantes
# Ces contrôles relisent les faits Silver des lots encore bloqués. Une seule référence absente peut bloquer tout un lot. Les résultats décrivent les dimensions actuelles, qui peuvent avoir changé depuis l’erreur.

# CELL ********************

from pyspark.sql import functions as F
for entity in ["bond_trades","equity_trades","bond_market_prices","equity_market_prices"]:
    batches = blocked.filter(F.col("source_entity")==entity).select("batch_id").distinct()
    if not batches.take(1):
        continue
    facts = spark.table(S+"fact_"+entity).join(batches,"batch_id","left_semi")
    facts.select("batch_id","instrument_id").createOrReplaceTempView("dq_keys")
    print(entity)
    display(spark.sql(f"""
    SELECT k.batch_id,k.instrument_id,i.issuer_id,i.exchange_id,
      CASE WHEN i.instrument_id IS NULL THEN 'INSTRUMENT_MISSING'
           WHEN u.issuer_key IS NULL THEN 'ISSUER_MISSING'
           WHEN x.exchange_key IS NULL THEN 'EXCHANGE_MISSING'
           ELSE 'KEYS_FOUND' END AS diagnostic,
      COUNT(*) AS joined_rows
    FROM dq_keys k
    LEFT JOIN {G}dim_instrument i ON k.instrument_id=i.instrument_id
    LEFT JOIN {G}dim_issuer u ON i.issuer_id=u.issuer_id
    LEFT JOIN {G}dim_exchange x ON i.exchange_id=x.exchange_id
    GROUP BY k.batch_id,k.instrument_id,i.instrument_id,i.issuer_id,i.exchange_id,u.issuer_key,x.exchange_key
    """))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 4. Publication Delta
# Après validation, passer publish à True et relancer toutes les cellules. Seule la table dédiée est reconstruite. Les messages d'erreur détaillés restent dans les journaux. Le contrôle facultatif fail_on_open_gold signale les échecs après publication.

# CELL ********************

if publish:
    output = dq.drop("error_message")
    expected = output.count()
    if not expected or dq.select("data_layer").distinct().count()!=3:
        raise ValueError("Historique incomplet")
    output.write.format("delta").mode("overwrite").saveAsTable(TARGET)
    if spark.table(TARGET).count()!=expected:
        raise RuntimeError("Vérifier le nombre de lignes publié")
    print("Published", TARGET, expected)
else:
    print("Preview only. No writes.")
if fail_on_open_gold and blocked.take(1):
    raise RuntimeError("Open Gold failures")
dq.unpersist()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
