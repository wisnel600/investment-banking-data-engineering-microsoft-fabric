# Power BI report guide

Each page lists visual bindings from the exported report, including tooltip fields. The links open the corresponding PBIR definitions.

## Fixed Income Intelligence

[View the 2022 USD dashboard](images/fixed-income.webp)

Visual | Fields and measures
---|---
[slicer](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/1cdacd27799e1e933612/visual.json) | dim_currency.currency_name
[slicer](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/de31f963a85c7b72bed3/visual.json) | dim_exchange.exchange_name
[slicer](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/82a00195ed4c0351556e/visual.json) | dim_date.calendar_year
[Bond Gross Traded Value](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/2a45eadea7c011e104c1/visual.json) | _Measures.Bond Gross Traded Value
[Bond Trade Count](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/ba3fa93b20789e881a35/visual.json) | _Measures.Bond Trade Count
[Bond Weighted Average Yield](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/43f69a753d00ea2b2e00/visual.json) | _Measures.Bond Weighted Average Yield
[Average Bond Trade Size](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/428d024cd72e00eb593c/visual.json) | _Measures.Average Bond Trade Size
[Monthly Bond Trading Value](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/349a863580c540c0030e/visual.json) | dim_date.year_month, _Measures.Bond Gross Traded Value
[Monthly Bond Weighted Yield](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/e0e2e504c4a01e7400ec/visual.json) | dim_date.year_month, _Measures.Bond Weighted Average Yield
[Top 10 Bond Issuers by Traded Value](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/60898cb66a90c108b443/visual.json) | dim_issuer.issuer_name, _Measures.Bond Gross Traded Value
[Bond Trading Value by Sector](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/2d10eb52147aed67a269/visual.json) | dim_issuer.sector, _Measures.Bond Gross Traded Value
[Monthly Bond Trade Count](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/17965d220d59491a9403/visual.json) | dim_date.year_month, _Measures.Bond Trade Count
[Bond Trading Value by Exchange](../fabric/Capital_First_Report.Report/definition/pages/eea22f6c39c7515363ac/visuals/47f313f0048011b0a96b/visual.json) | dim_exchange.exchange_id, Min(dim_exchange.exchange_name), _Measures.Bond Gross Traded Value

## Equity Intelligence

[View the 2022 USD equity dashboard](images/equity.webp)

Visual | Fields and measures
---|---
[slicer](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/938e9ef02c5100e48723/visual.json) | dim_currency.currency_name
[slicer](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/1e4ae0dd2287de49571d/visual.json) | dim_date.calendar_year
[slicer](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/7d4bd20b44d5a026a233/visual.json) | dim_exchange.exchange_name
[Equity Gross Traded Value](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/73a9f0b4ac6e478e1777/visual.json) | _Measures.Equity Gross Traded Value
[Equity Trade Count](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/260b5be04b84a2a63762/visual.json) | _Measures.Equity Trade Count
[Equity Shares Traded](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/044aa313a0bb88864416/visual.json) | _Measures.Equity Shares Traded
[Equity Market Volume](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/9873f01100cb5ad04e18/visual.json) | _Measures.Equity Market Volume
[Top 10 Equity Issuers by Traded Value](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/a9fada284e5951ee8a34/visual.json) | dim_issuer.issuer_name, _Measures.Equity Gross Traded Value
[Monthly Equity Trading Value](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/ed71632f352b046bc03c/visual.json) | dim_date.year_month, _Measures.Equity Trade Count, _Measures.Equity Gross Traded Value
[Monthly Equity Weighted Average Price](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/24b65ab80a0a46c91d29/visual.json) | dim_date.year_month, _Measures.Equity Weighted Average Price
[Monthly Equity Trade Count](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/86373b4d638c36e25345/visual.json) | dim_date.year_month, _Measures.Equity Trade Count
[Equity Trading Value by Sector](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/866aa680301367ba500c/visual.json) | dim_issuer.sector, _Measures.Equity Gross Traded Value
[Equity Trading Value by Exchange](../fabric/Capital_First_Report.Report/definition/pages/9b69eeb490271dd80022/visuals/2ee6e6c6aab2e085eecb/visual.json) | dim_exchange.exchange_id, Min(dim_exchange.exchange_name), _Measures.Equity Gross Traded Value

## IPO Intelligence

[View the 2022 USD IPO dashboard](images/ipo.webp)

Visual | Fields and measures
---|---
[slicer](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/984a5ea6be3bdd1cb389/visual.json) | dim_date.calendar_year
[slicer](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/ebaf2acec8655200dda9/visual.json) | dim_currency.currency_name
[slicer](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/d525799488120badeaa6/visual.json) | dim_exchange.exchange_name
[IPO Count](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/efeaa484d0142618be44/visual.json) | _Measures.IPO Count
[Total IPO Proceeds](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/03e36aa064c7c904dac8/visual.json) | _Measures.Total IPO Proceeds
[Average IPO Size](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/5805d28dc15a7896b746/visual.json) | _Measures.Average IPO Size
[Total Underwriting Fees](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/1a18a45952a024624632/visual.json) | _Measures.Total Underwriting Fees
[Top 10 IPO Issuers by Proceeds](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/fc45b660c66550edc29e/visual.json) | dim_ipo_issuer.issuer_name, _Measures.IPO Count, _Measures.Underwriting Fee Percentage, _Measures.Total IPO Proceeds
[Monthly IPO Proceeds](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/0e2b98539509eb15880a/visual.json) | dim_date.year_month, _Measures.IPO Count, _Measures.Average IPO Size, _Measures.Total IPO Proceeds
[Monthly Average Subscription Ratio](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/555b15a94790758bc430/visual.json) | dim_date.year_month, _Measures.Maximum Subscription Ratio, _Measures.Minimum Subscription Ratio, _Measures.Average Subscription Ratio
[Monthly IPO Count](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/5217a17d5702a923bd87/visual.json) | dim_date.year_month, _Measures.Total IPO Proceeds, _Measures.Average IPO Size, _Measures.IPO Count
[IPO Proceeds by Sector](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/4ef2fbbfc0122482813e/visual.json) | dim_ipo_issuer.sector, _Measures.IPO Count, _Measures.Average IPO Size, _Measures.Total IPO Proceeds
[IPO Proceeds by Exchange](../fabric/Capital_First_Report.Report/definition/pages/b52211264b4d52ba0135/visuals/c37b3ec69b17604372a5/visual.json) | dim_exchange.exchange_id, Min(dim_exchange.exchange_name), _Measures.IPO Count, _Measures.Average IPO Size, _Measures.Total IPO Proceeds

## Settlement Intelligence

[View the 2022 USD settlement dashboard](images/settlement.webp)

Visual | Fields and measures
---|---
[slicer](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/6ebb2f7caa077e339cc1/visual.json) | dim_currency.currency_name
[slicer](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/c182e1b824e9060ab0e2/visual.json) | fact_settlements.settlement_status
[slicer](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/d7b7478d57ab1264e9c9/visual.json) | dim_date.calendar_year
[Total Settlement Amount](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/42a365290865455a1167/visual.json) | Sum(fact_settlements.settlement_amount)
[Settlement Count](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/b55e0f22a8deac8b801a/visual.json) | _Measures.Settlement Count
[Settlement Success Rate](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/716baf07311950ae155d/visual.json) | _Measures.Settlement Success Rate
[Settlement Failure Rate](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/c2f06bb0b571800d0138/visual.json) | _Measures.Settlement Failure Rate
[Monthly Settlement Failure Rate](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/7061f100dcbe9094802e/visual.json) | dim_date.year_month, _Measures.Failed Settlements, _Measures.Settlement Failure Rate
[Monthly Settlement Amount](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/f1c3382c7b105baa965e/visual.json) | dim_date.year_month, _Measures.Settlement Count, _Measures.Total Settlement Amount
[Monthly Settlement Success Rate](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/13b19fbedb0d16db237b/visual.json) | dim_date.year_month, _Measures.Successful Settlements, _Measures.Settlement Success Rate
[Settlement Amount by Status](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/b16aae4f31b0ee57b43d/visual.json) | fact_settlements.settlement_status, _Measures.Settlement Count, _Measures.Total Settlement Amount
[Monthly Settlement Count](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/9be4012d6921324ecbb6/visual.json) | dim_date.year_month, _Measures.Total Settlement Amount, _Measures.Settlement Count
[Settlement Status Distribution](../fabric/Capital_First_Report.Report/definition/pages/99801b097581e1c9b2c6/visuals/12078b301143e91e35b9/visual.json) | fact_settlements.settlement_status, _Measures.Total Settlement Amount, _Measures.Settlement Status Percentage, _Measures.Settlement Count

## Data Quality & Monitoring

[View the monitoring dashboard with all filters cleared](images/data-quality.webp)

Visual | Fields and measures
---|---
[slicer](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/b9d061593104610638ea/visual.json) | gold_data_quality_monitoring.data_layer
[slicer](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/564004a6004aa82227d8/visual.json) | gold_data_quality_monitoring.source_entity
[slicer](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/849a5b6001754cd31b9a/visual.json) | gold_data_quality_monitoring.audit_date
[Data Quality Rate](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/fe5d8b58880b14e9d9ed/visual.json) | _Measures.Data Quality Rate
[Total Records Evaluated](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/9e15254f80ad87659245/visual.json) | _Measures.Total Records Evaluated
[Open Gold Failures](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/4d67402771a82c85d074/visual.json) | _Measures.Open Gold Failures
[Quarantined Records](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/1ba97e49e3732814438b/visual.json) | _Measures.Quarantined Records
[Records Evaluated by Audit Date](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/4f9bf9709a650a241c04/visual.json) | gold_data_quality_monitoring.audit_date, _Measures.Accepted Records, _Measures.Quarantined Records, _Measures.Data Quality Rate, _Measures.Total Records Evaluated
[Open Rejects by Entity](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/4f82fbc054dd4598025d/visual.json) | gold_data_quality_monitoring.source_entity, _Measures.Quarantined Records, _Measures.Recovered Records, _Measures.Recovery Rate, _Measures.Open Rejects
[Data Quality Rate by Audit Date](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/4055e9757e0d0b054cb3/visual.json) | gold_data_quality_monitoring.audit_date, _Measures.Total Records Evaluated, _Measures.Accepted Records, _Measures.Quarantined Records, _Measures.Quarantine Rate, _Measures.Data Quality Rate
[Processing Status Distribution](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/a3469db01bd1c803752b/visual.json) | gold_data_quality_monitoring.status, _Measures.Total Settlement Amount, _Measures.Settlement Status Percentage, _Measures.Processing Attempts
[Incremental Quarantine & Recovery](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/cdf6d2807d7c80d87487/visual.json) | gold_data_quality_monitoring.source_entity, _Measures.Recovery Rate, _Measures.Open Rejects, _Measures.Quarantined Records, _Measures.Recovered Records
[Regular Output by Data Layer](../fabric/Capital_First_Report.Report/definition/pages/f699ab20851db0b02001/visuals/58d657299adbe99561e0/visual.json) | gold_data_quality_monitoring.data_layer, _Measures.Processing Attempts, _Measures.Failed Attempts, Sum(gold_data_quality_monitoring.regular_output)
