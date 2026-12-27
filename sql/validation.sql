-- Read-only checks on the Gold SQL analytics endpoint.
SELECT SUM(quality_input) AS evaluated, SUM(accepted_first_pass) AS accepted,
       SUM(rejected_rows) AS rejected, SUM(recovered_rows) AS recovered,
       SUM(open_rejects) AS open_rejects, SUM(open_gold_failure) AS unresolved_gold,
       COUNT_BIG(*) AS attempts,
       SUM(quality_input)-SUM(accepted_first_pass)-SUM(rejected_rows) AS input_gap,
       SUM(rejected_rows)-SUM(recovered_rows)-SUM(open_rejects) AS recovery_gap
FROM dbo.gold_data_quality_monitoring;

SELECT data_layer, load_type, status, COUNT_BIG(*) AS attempts
FROM dbo.gold_data_quality_monitoring
GROUP BY data_layer, load_type, status ORDER BY 1,2,3;

-- Check the actual Gold merge keys. Investigate any nonzero result.
SELECT 'fact_equity_trades' AS fact, COUNT_BIG(*) AS invalid_key_groups FROM (
    SELECT trade_id FROM dbo.fact_equity_trades
    GROUP BY trade_id
    HAVING COUNT_BIG(*) > 1 OR trade_id IS NULL
) AS anomalies
UNION ALL
SELECT 'fact_bond_trades' AS fact, COUNT_BIG(*) AS invalid_key_groups FROM (
    SELECT bond_trade_id FROM dbo.fact_bond_trades
    GROUP BY bond_trade_id
    HAVING COUNT_BIG(*) > 1 OR bond_trade_id IS NULL
) AS anomalies
UNION ALL
SELECT 'fact_market_prices' AS fact, COUNT_BIG(*) AS invalid_key_groups FROM (
    SELECT asset_class, instrument_key, market_date_key FROM dbo.fact_market_prices
    GROUP BY asset_class, instrument_key, market_date_key
    HAVING COUNT_BIG(*) > 1 OR asset_class IS NULL OR instrument_key IS NULL OR market_date_key IS NULL
) AS anomalies
UNION ALL
SELECT 'fact_ipo' AS fact, COUNT_BIG(*) AS invalid_key_groups FROM (
    SELECT ipo_id FROM dbo.fact_ipo
    GROUP BY ipo_id
    HAVING COUNT_BIG(*) > 1 OR ipo_id IS NULL
) AS anomalies
UNION ALL
SELECT 'fact_settlements' AS fact, COUNT_BIG(*) AS invalid_key_groups FROM (
    SELECT settlement_id FROM dbo.fact_settlements
    GROUP BY settlement_id
    HAVING COUNT_BIG(*) > 1 OR settlement_id IS NULL
) AS anomalies;
