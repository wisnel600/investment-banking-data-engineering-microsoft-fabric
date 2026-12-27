# DAX catalogue

Extracted from [the semantic model](../fabric/SM_Capital_First.SemanticModel/definition/tables/_Measures.tmdl). Formatting and display metadata remain in TMDL.

## Equity Gross Traded Value

```dax
Equity Gross Traded Value =
SUM('fact_equity_trades'[gross_amount])
```

## Equity Trade Count

```dax
Equity Trade Count =
COUNTROWS('fact_equity_trades')
```

## Equity Shares Traded

```dax
Equity Shares Traded =
SUM('fact_equity_trades'[quantity])
```

## Equity Commission

```dax
Equity Commission =
SUM('fact_equity_trades'[commission])
```

## Equity Weighted Average Price

```dax
Equity Weighted Average Price =
DIVIDE(
    SUMX(
        'fact_equity_trades',
        'fact_equity_trades'[quantity] *
        'fact_equity_trades'[price]
    ),
    [Equity Shares Traded]
)
```

## Bond Gross Traded Value

```dax
Bond Gross Traded Value =
SUM('fact_bond_trades'[gross_amount])
```

## Bond Trade Count

```dax
Bond Trade Count =
DISTINCTCOUNT('fact_bond_trades'[bond_trade_id])
```

## Bond Weighted Average Yield

```dax
Bond Weighted Average Yield =
DIVIDE(
    SUMX(
        'fact_bond_trades',
        'fact_bond_trades'[gross_amount] *
        'fact_bond_trades'[yield_to_maturity]
    ),
    [Bond Gross Traded Value]
)
```

## Market Observation Count

```dax
Market Observation Count =
COUNTROWS('fact_market_prices')
```

## Equity Market Volume

```dax
Equity Market Volume =
CALCULATE(
    SUM('fact_market_prices'[traded_volume]),
    'fact_market_prices'[asset_class] = "EQUITY"
)
```

## Equity Market Cap - Latest Snapshot

```dax
Equity Market Cap - Latest Snapshot =
VAR LatestDate =
    CALCULATE(
        MAX('fact_market_prices'[market_date_key]),
        REMOVEFILTERS('dim_date'),
        'fact_market_prices'[asset_class] = "EQUITY"
    )
RETURN
    CALCULATE(
        SUM('fact_market_prices'[market_cap]),
        REMOVEFILTERS('dim_date'),
        'fact_market_prices'[asset_class] = "EQUITY",
        'fact_market_prices'[market_date_key] = LatestDate
    )
```

## Total Settlement Amount

```dax
Total Settlement Amount =
SUM('fact_settlements'[settlement_amount])
```

## Settlement Count

```dax
Settlement Count =
DISTINCTCOUNT('fact_settlements'[settlement_id])
```

## Total Trade Count

```dax
Total Trade Count =
[Equity Trade Count] + [Bond Trade Count]
```

## Total Gross Traded Value

```dax
Total Gross Traded Value =
[Equity Gross Traded Value] + [Bond Gross Traded Value]
```

## Latest Equity Closing Price

```dax
Latest Equity Closing Price =
VAR LatestDate =
    CALCULATE(
        MAX('fact_market_prices'[market_date_key]),
        'fact_market_prices'[asset_class] = "EQUITY"
    )
RETURN
    CALCULATE(
        AVERAGE('fact_market_prices'[close_price]),
        'fact_market_prices'[asset_class] = "EQUITY",
        'fact_market_prices'[market_date_key] = LatestDate
    )
```

## Equity Daily High

```dax
Equity Daily High =
CALCULATE(
    MAX('fact_market_prices'[high_price]),
    'fact_market_prices'[asset_class] = "EQUITY"
)
```

## Equity Daily Low

```dax
Equity Daily Low =
CALCULATE(
    MIN('fact_market_prices'[low_price]),
    'fact_market_prices'[asset_class] = "EQUITY"
)
```

## IPO Count

```dax
IPO Count =
DISTINCTCOUNT('fact_ipo'[ipo_id])
```

## Total IPO Proceeds

```dax
Total IPO Proceeds =
SUM('fact_ipo'[issue_size])
```

## Average IPO Size

```dax
Average IPO Size =
DIVIDE(
    [Total IPO Proceeds],
    [IPO Count]
)
```

## IPO Shares Offered

```dax
IPO Shares Offered =
SUM('fact_ipo'[shares_offered])
```

## Average Subscription Ratio

```dax
Average Subscription Ratio =
AVERAGE('fact_ipo'[subscription_ratio])
```

## Maximum Subscription Ratio

```dax
Maximum Subscription Ratio =
MAX('fact_ipo'[subscription_ratio])
```

## Minimum Subscription Ratio

```dax
Minimum Subscription Ratio =
MIN('fact_ipo'[subscription_ratio])
```

## Total Underwriting Fees

```dax
Total Underwriting Fees =
SUM('fact_ipo'[underwriting_fee])
```

## Average Underwriting Fee

```dax
Average Underwriting Fee =
AVERAGE('fact_ipo'[underwriting_fee])
```

## Underwriting Fee Percentage

```dax
Underwriting Fee Percentage =
DIVIDE(
    [Total Underwriting Fees],
    [Total IPO Proceeds]
)
```

## IPO Status Count

```dax
IPO Status Count =
DISTINCTCOUNT('fact_ipo'[ipo_id])
```

## IPOs Listed

```dax
IPOs Listed =
CALCULATE(
    [IPO Count],
    NOT ISBLANK('fact_ipo'[listing_date_key])
)
```

## IPO Listing Rate

```dax
IPO Listing Rate =
DIVIDE(
    [IPOs Listed],
    [IPO Count]
)
```

## Average Bond Trade Size

```dax
Average Bond Trade Size =
DIVIDE(
    [Bond Gross Traded Value],
    [Bond Trade Count]
)
```

## Successful Settlements

```dax
Successful Settlements =
CALCULATE(
    [Settlement Count],
    'fact_settlements'[settlement_status] = "SETTLED"
)
```

## Failed Settlements

```dax
Failed Settlements =
CALCULATE(
    [Settlement Count],
    'fact_settlements'[settlement_status] = "FAILED"
)
```

## Pending Settlements

```dax
Pending Settlements =
CALCULATE(
    [Settlement Count],
    'fact_settlements'[settlement_status] = "PENDING"
)
```

## Cancelled Settlements

```dax
Cancelled Settlements =
CALCULATE(
    [Settlement Count],
    'fact_settlements'[settlement_status] = "CANCELLED"
)
```

## Settlement Success Rate

```dax
Settlement Success Rate =
DIVIDE(
    COALESCE([Successful Settlements], 0),
    CALCULATE(
        [Settlement Count],
        REMOVEFILTERS(
            'fact_settlements'[settlement_status]
        )
    )
)
```

## Settlement Failure Rate

```dax
Settlement Failure Rate =
DIVIDE(
    COALESCE([Failed Settlements], 0),
    CALCULATE(
        [Settlement Count],
        REMOVEFILTERS(
            'fact_settlements'[settlement_status]
        )
    )
)
```

## Settlement Pending Rate

```dax
Settlement Pending Rate =
DIVIDE(
    COALESCE([Pending Settlements], 0),
    CALCULATE(
        [Settlement Count],
        REMOVEFILTERS(
            'fact_settlements'[settlement_status]
        )
    )
)
```

## Settlement Cancellation Rate

```dax
Settlement Cancellation Rate =
DIVIDE(
    COALESCE([Cancelled Settlements], 0),
    CALCULATE(
        [Settlement Count],
        REMOVEFILTERS(
            'fact_settlements'[settlement_status]
        )
    )
)
```

## Settlement Status Percentage

```dax
Settlement Status Percentage =
DIVIDE(
    [Settlement Count],
    CALCULATE(
        [Settlement Count],
        REMOVEFILTERS(
            'fact_settlements'[settlement_status]
        )
    )
)
```

## Total Records Evaluated

```dax
Total Records Evaluated =
SUM(
    'gold_data_quality_monitoring'[quality_input]
)
```

## Accepted Records

```dax
Accepted Records =
SUM(
    'gold_data_quality_monitoring'[accepted_first_pass]
)
```

## Quarantined Records

```dax
Quarantined Records =
SUM(
    'gold_data_quality_monitoring'[rejected_rows]
)
```

## Recovered Records

```dax
Recovered Records =
SUM(
    'gold_data_quality_monitoring'[recovered_rows]
)
```

## Open Rejects

```dax
Open Rejects =
SUM(
    'gold_data_quality_monitoring'[open_rejects]
)
```

## Data Quality Rate

```dax
Data Quality Rate =
DIVIDE(
    [Accepted Records],
    [Total Records Evaluated]
)
```

## Quarantine Rate

```dax
Quarantine Rate =
DIVIDE(
    [Quarantined Records],
    [Total Records Evaluated]
)
```

## Recovery Rate

```dax
Recovery Rate =
DIVIDE(
    [Recovered Records],
    [Quarantined Records]
)
```

## Open Gold Failures

```dax
Open Gold Failures =
SUM(
    'gold_data_quality_monitoring'[open_gold_failure]
)
```

## Processing Attempts

```dax
Processing Attempts =
COUNTROWS(
    'gold_data_quality_monitoring'
)
```

## Failed Attempts

```dax
Failed Attempts =
COALESCE(
    CALCULATE(
        [Processing Attempts],
        KEEPFILTERS(
            'gold_data_quality_monitoring'[status] = "FAILED"
        )
    ),
    0
)
```

## Regular Output

```dax
Regular Output =
IF(
    HASONEVALUE(
        'gold_data_quality_monitoring'[data_layer]
    ),
    SUM(
        'gold_data_quality_monitoring'[regular_output]
    )
)
```

## Data Quality Color

```dax
Data Quality Color =
SWITCH(
    TRUE(),
    ISBLANK([Data Quality Rate]), "#808080",
    [Data Quality Rate] >= 0.99, "#00876C",
    [Data Quality Rate] >= 0.95, "#D97706",
    "#C0392B"
)
```

## Quarantine Color

```dax
Quarantine Color =
SWITCH(
    TRUE(),
    ISBLANK([Quarantined Records]), "#808080",
    [Quarantined Records] = 0, "#00876C",
    "#D97706"
)
```

## Gold Failure Color

```dax
Gold Failure Color =
SWITCH(
    TRUE(),
    ISBLANK([Open Gold Failures]), "#808080",
    [Open Gold Failures] = 0, "#00876C",
    "#C0392B"
)
```
