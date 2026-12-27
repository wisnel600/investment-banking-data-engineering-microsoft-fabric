# Capital First | Capital markets analytics on Microsoft Fabric

How can an investment banking team tell whether a missing IPO represents a quiet trading day or an incomplete load? Capital First connects a five-page Power BI report to a Fabric lakehouse built with synthetic data and tracks rejected records from ingestion through recovery.

**Microsoft Fabric · PySpark · Delta Lake · ADLS Gen2 · Direct Lake · Power BI · DAX**

[Report guide](docs/report.md) · [56 DAX measures](docs/dax.md) · [Gold dictionary](docs/dictionary.md) · [Operations and setup](docs/operations.md) · [SQL checks](sql/validation.sql)

## Fixed Income Intelligence

![Power BI bond trading dashboard for 2022 in US dollars, with all exchanges selected](docs/images/fixed-income.webp)

**2022 · USD · All exchanges** — The report shows $418.65 billion in gross traded value across approximately 228,000 bond trades. The weighted average yield was 8.52%. Monthly trading value reached its lowest point in February at $31.8 billion and recovered to $36.1 billion in August.

## Equity Intelligence

![Power BI equity dashboard showing monthly activity, issuers, sectors and exchanges for 2022 in USD](docs/images/equity.webp)

**2022 · USD · All exchanges** — Equity trades totaled $51.19 trillion across approximately 409,270 transactions. February recorded the lowest monthly traded value ($3.9 trillion) and trade count (31,200).

The two volume cards use different sources. **Equity Market Volume** sums reported volume from equity market price records (8.48 trillion shares). **Equity Shares Traded** sums quantities on the trades recorded in the transaction table (20.46 billion shares).

## IPO Intelligence

![Power BI IPO dashboard showing monthly proceeds, subscription ratios, issuers, sectors and exchanges for 2022 in USD](docs/images/ipo.webp)

**2022 · USD · All exchanges** — In this synthetic dataset, 5,897 distinct IPOs raised $380.07 trillion and generated $8.51 trillion in underwriting fees. January had the highest proceeds ($35.9 trillion) and the most IPOs (540). February had the lowest proceeds ($28.6 trillion) and the fewest IPOs (463).

[Average IPO Size](docs/dax.md#average-ipo-size) divides total issue size by the number of distinct IPO IDs, yielding $64.45 billion per offering. These figures illustrate the model using simulated transactions.

## Settlement Intelligence

![Power BI settlement dashboard for 2022 in USD showing monthly amounts, counts, success rates and failures across all statuses](docs/images/settlement.webp)

**2022 · USD · All statuses** — The 1,865 settlement records totaled $144.21 billion. Completed settlements accounted for $126.17 billion. The remaining $18.04 billion consisted of pending ($8.78 billion), failed ($5.13 billion) and cancelled ($4.13 billion) transactions.

The [success rate](docs/dax.md#settlement-success-rate) of 88.15% and [failure rate](docs/dax.md#settlement-failure-rate) of 3.65% use distinct settlement IDs across all statuses. Pending and cancelled settlements account for the remaining 8.20% of records.

## Data Quality & Monitoring

![Power BI audit dashboard showing 99.61% first-pass quality, 66,631 open settlement rejects and zero unresolved Gold failures](docs/images/data-quality.webp)

**All audit dates · All layers · All entities** — The audit recorded 131 processing attempts across Bronze, Silver and Gold. Of these, 85 succeeded, 2 succeeded with quarantine, 34 skipped inputs already ingested and 10 failed. All 10 historical Gold failures were resolved by the time of this snapshot.

The 100% acceptance rate on December 26 covers just two records. December 17 accounts for the other 17,150,056. The [overall rate](docs/dax.md#data-quality-rate) divides the total accepted on the first pass by the total evaluated across both dates.

### Results from the development run

| Silver quality check | Records |
|---|---:|
| Evaluated | 17,150,058 |
| Accepted on the first pass | 17,083,422 |
| Quarantined | 66,636 |
| Recovered after issuer repair | 5 |
| Unresolved settlement references | 66,631 |

The overall first-pass acceptance rate of **99.61%** hid a concentrated issue. Of 100,000 initial settlements, 66,631 lacked a matching trade reference. The monitoring notebook checks the physical quarantine against the audit so that a successful pipeline run cannot hide the size of this backlog.

## Architecture

```mermaid
flowchart TD
    A["ADLS Gen2 · 12 CSV sources"] --> B["Bronze · file hashes and batch IDs"]
    B --> S["Silver · dimensions, facts and reference checks"]
    S --> G["Gold · 7 dimensions and 5 business facts"]
    S --> Q["Quarantine · rejected rows"]
    Q -->|Targeted replay| S
    B -.-> M["Audit reconciliation"]
    S -.-> M
    G -.-> M
    M --> D["Direct Lake semantic model"]
    G --> D
    D --> P["Power BI · 5 pages"]
```

The [initial pipeline](fabric/Capital_First_Full_Load.DataPipeline/pipeline-content.json) builds dimensions before facts. The [incremental pipeline](fabric/Capital_First_Incremental_Load.DataPipeline/pipeline-content.json) uses file content hashes to identify previously ingested batches. Silver retains history for clients, issuers and instruments. Gold exposes current dimension records and combines equity and bond prices in one fact table. Debt issuance stays in Silver.

## What the report answers

| Page | Decision supported |
|---|---|
| Fixed Income Intelligence | Compare traded amounts and weighted yields across exchanges. |
| Equity Intelligence | Review volume, prices and trading activity by market. |
| IPO Intelligence | Compare proceeds, subscriptions and underwriting fees. |
| Settlement Intelligence | Identify failed or pending settlements and their amounts. |
| Data Quality & Monitoring | Separate unresolved rejects from historical processing failures. |

## Three checks behind the dashboard

- **Replay.** Reprocessing the same inputs increased audit attempts from 119 to 131. All 12 additional entries were Bronze skips. Quality totals held steady. Use the SQL checks for a separate test of fact keys.
- **Recovery.** Two missing issuer records affected three IPOs and two debt issuances. After the references were restored, all five records reached Silver and the three IPOs reached Gold. A follow-up simulation reported both batches already recovered.
- **Capacity incident.** Spark refused to start the monitoring session with HTTP 430. A targeted rerun completed monitoring in 94 seconds while Bronze, Silver and Gold were skipped. The conditional retry policy was added afterwards.

## Review the source

This portfolio contains sanitized [Fabric item definitions](fabric/). Source data, credentials, live connections and Git history are excluded. The report is available as PBIR source.

Run `python tests/check.py` with Python 3.10+ for offline checks. Read the [setup and change notes](docs/operations.md) before deploying. **Full Load overwrites tables. Use an isolated workspace.**
