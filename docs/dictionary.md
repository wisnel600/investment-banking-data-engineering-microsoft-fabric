# Gold data dictionary

Physical columns exposed by the semantic model, including audit tables. Types refer to the model.

## dim_client

Column | Type
---|---
`client_id` | string
`client_name` | string
`client_type` | string
`industry` | string
`country_code` | string
`country` | string
`region` | string
`base_currency` | string
`relationship_manager_id` | string
`onboarding_date` | dateTime
`client_status` | string
`risk_category` | string
`effective_start_date` | dateTime
`effective_end_date` | dateTime
`is_current` | boolean
`version_number` | int64
`record_hash` | string
`created_timestamp` | dateTime
`updated_timestamp` | dateTime
`client_key` | int64

## dim_currency

Column | Type
---|---
`currency_code` | string
`currency_name` | string
`currency_key` | int64

## dim_date

Column | Type
---|---
`calendar_date` | dateTime
`date_key` | int64
`calendar_year` | int64
`calendar_quarter` | int64
`month_number` | int64
`month_name` | string
`year_month` | string
`day_of_month` | int64
`day_of_week_number` | int64
`day_name` | string
`week_of_year` | int64
`is_weekend` | boolean
`calendar_year_quarter` | string

## dim_exchange

Column | Type
---|---
`exchange_id` | string
`exchange_name` | string
`country_code` | string
`currency` | string
`exchange_key` | int64

## dim_instrument

Column | Type
---|---
`instrument_id` | string
`instrument_name` | string
`instrument_type` | string
`isin` | string
`ticker_symbol` | string
`exchange_id` | string
`issuer_id` | string
`currency` | string
`country_code` | string
`sector` | string
`issue_date` | dateTime
`maturity_date` | dateTime
`face_value` | double
`coupon_rate` | double
`credit_rating` | string
`instrument_status` | string
`effective_start_date` | dateTime
`effective_end_date` | dateTime
`is_current` | boolean
`version_number` | int64
`record_hash` | string
`created_timestamp` | dateTime
`updated_timestamp` | dateTime
`instrument_key` | int64

## dim_ipo_issuer

Column | Type
---|---
`issuer_id` | string
`issuer_name` | string
`client_id` | string
`country_code` | string
`base_currency` | string
`sector` | string
`issuer_status` | string
`effective_start_date` | dateTime
`effective_end_date` | dateTime
`is_current` | boolean
`version_number` | int64
`record_hash` | string
`created_timestamp` | dateTime
`updated_timestamp` | dateTime
`issuer_key` | int64

## dim_issuer

Column | Type
---|---
`issuer_id` | string
`issuer_name` | string
`client_id` | string
`country_code` | string
`base_currency` | string
`sector` | string
`issuer_status` | string
`effective_start_date` | dateTime
`effective_end_date` | dateTime
`is_current` | boolean
`version_number` | int64
`record_hash` | string
`created_timestamp` | dateTime
`updated_timestamp` | dateTime
`issuer_key` | int64

## fact_bond_trades

Column | Type
---|---
`bond_trade_id` | string
`trade_status` | string
`quantity` | int64
`face_value` | double
`clean_price` | double
`dirty_price` | double
`accrued_interest_per_100` | double
`gross_amount` | double
`yield_to_maturity` | double
`client_key` | int64
`currency_key` | int64
`instrument_key` | int64
`issuer_key` | int64
`exchange_key` | int64
`trade_date_key` | int64
`settlement_date_key` | int64

## fact_equity_trades

Column | Type
---|---
`trade_id` | string
`trade_type` | string
`trade_status` | string
`quantity` | int64
`price` | double
`gross_amount` | double
`commission` | double
`client_key` | int64
`currency_key` | int64
`instrument_key` | int64
`issuer_key` | int64
`exchange_key` | int64
`trade_date_key` | int64

## fact_ipo

Column | Type
---|---
`ipo_id` | string
`issue_price` | double
`shares_offered` | int64
`subscription_ratio` | decimal
`issue_size` | double
`underwriting_fee` | double
`ipo_status` | string
`issue_date_key` | int64
`listing_date_key` | int64
`issuer_key` | int64
`client_key` | int64
`instrument_key` | int64
`exchange_key` | int64
`currency_key` | int64

## fact_market_prices

Column | Type
---|---
`asset_class` | string
`open_price` | double
`high_price` | double
`low_price` | double
`close_price` | double
`adjusted_close` | double
`traded_volume` | int64
`market_cap` | double
`clean_price` | double
`dirty_price` | double
`accrued_interest_per_100` | double
`yield_to_maturity` | double
`currency_key` | int64
`instrument_key` | int64
`issuer_key` | int64
`exchange_key` | int64
`market_date_key` | int64

## fact_settlements

Column | Type
---|---
`settlement_id` | string
`settlement_amount` | double
`settlement_status` | string
`failure_reason` | string
`currency_key` | int64
`settlement_date_key` | int64

## gold_data_quality_monitoring

Column | Type
---|---
`data_layer` | string
`load_type` | string
`audit_type` | string
`run_id` | string
`batch_id` | string
`source_entity` | string
`target_table` | string
`audit_timestamp` | dateTime
`status` | string
`source_count` | int64
`processed_count` | int64
`audit_quarantine_count` | int64
`actual_quarantine_count` | int64
`snapshot_count` | int64
`audit_date` | dateTime
`is_recovery` | int64
`original_batch_id` | string
`skipped` | int64
`ok` | int64
`quarantine_count` | int64
`audit_discrepancy` | int64
`attempt_rank` | int64
`effective_rank` | int64
`is_latest` | int64
`is_effective` | int64
`reconciliation_gap` | int64
`recovery_timestamp` | dateTime
`quality_input` | int64
`rejected_rows` | int64
`recovered_rows` | int64
`open_gold_failure` | int64
`regular_output` | int64
`open_rejects` | int64
`accepted_first_pass` | int64

## gold_incremental_batch_audit

Column | Type
---|---
`run_id` | string
`source_entity` | string
`target_table` | string
`batch_id` | string
`source_file_name` | string
`source_count` | int64
`inserted_or_updated_count` | int64
`status` | string
`audit_timestamp` | dateTime
`error_message` | string

## gold_model_audit

Column | Type
---|---
`run_id` | string
`table_name` | string
`row_count` | int64
`status` | string
`audit_timestamp` | dateTime
