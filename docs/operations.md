# Setup, controls and limitations

## Prepare an isolated development environment

1. Keep the original Azure DevOps branch and its workspace intact. Use a separate copy of the fabric directory. Keep the sibling item folders together so the report can resolve the semantic model.
2. Create the Bronze, Silver and Gold lakehouses using the names in the definitions. Replace YOUR_WORKSPACE in monitoring and recovery. Rebind each notebook to its layer and verify cross-lakehouse access. Generated UUIDs are stand-ins. Rebind the Direct Lake source in expressions.tmdl to the new workspace and Gold lakehouse. Confirm the pipeline notebook references in Fabric.
3. Create your own ADLS Gen2 connection and configure the Bronze Files shortcut named capital-markets. Replace the example storage host, connection ID and subpath. Keep credentials outside the repository.
4. Supply synthetic CSV inputs. The initial notebook discovers CSV folders recursively and excludes incremental_data. Place incremental files under incremental_data in one directory per entity. Inspect the source notebooks for the required headers and types.

| Group | Source folders |
|---|---|
| Reference | clients, issuers, currencies, exchanges, instruments |
| Trading | bond_trades, equity_trades |
| Market data | bond_market_prices, equity_market_prices |
| Issuance and settlement | ipo_records, debt_issuance, settlements |

## Bootstrap and operate

The monitoring notebook directly reads seven tables. A new environment may lack incremental audits or a quarantine table. For the first baseline, run the initial notebooks individually in Bronze, Silver reference, Silver facts and Gold order in an empty sandbox. Prepare incremental audits with the incremental notebooks. Check these inputs before enabling orchestration. If a source is missing, supply its correct empty schema or adapt the reader before publication.

| Layer | Required inputs |
|---|---|
| Bronze | bronze_incremental_file_audit |
| Silver | silver_reference_audit, silver_fact_audit, silver_incremental_batch_audit, quarantine_settlements |
| Gold | gold_model_audit, gold_incremental_batch_audit |

Monitoring aggregates existing logs. It does not ingest a Bronze initial audit or detect an activity that fails before logging. The initial Gold counts are snapshots. Recovery metrics attach to the original rejected batch. The exported monitoring defaults publish the Delta output and leave fail_on_open_gold disabled. Review unresolved failures independently because the incremental Gold notebook can finish with a warning after a batch error.

Keep full and incremental schedules separate. Concurrency 1 applies per pipeline. Both write to the same monitoring table. Never run the targeted recovery notebook as a routine stage. Its dry run defaults to true and its five example IDs are specific to the development incident.

## Failure paths to test in a sandbox

| Scenario | Expected result |
|---|---|
| Gold succeeds | Monitoring runs and the status check finishes without raising an error. |
| Gold activity fails | Monitoring runs on completion. If it succeeds, the True branch fails the pipeline. |
| An upstream dependency prevents Gold from starting | The skip branch runs its own monitoring activity and then raises an upstream failure. |
| Monitoring encounters TooManyRequestsForCapacity | Up to three retries at 120-second intervals on the matching message. |
| Same files arrive twice | Audit skips increase. Compare quality totals and run the SQL key checks on both snapshots. |

The original incremental recovery succeeded. The edited definitions, failure simulations, retry triggers and initial pipeline have not been executed in Fabric as part of this export.

## Portfolio changes

- Removed the exploratory Bronze initial-load test notebook. Kept nine notebooks, both pipelines, three lakehouse definitions, one report and one semantic model. Regenerated UUIDs consistently and replaced environment references.
- Corrected the Full Load upstream retry expression to inspect its own error message. In the original it inspected the primary monitoring activity.
- Captured the count returned by quarantine_write before overwriting Silver settlements. This avoids reevaluating a lazy rejection query against the rewritten table. Historical audit rows remain unchanged.
- Bound EXCHANGE slicers on Fixed Income, Equity and IPO to dim_exchange.exchange_name. The original filters reused currency_name. Check each slicer in Power BI with two exchanges that share a currency.
- The DAX catalogue and visual guide are generated extracts. TMDL and PBIR remain the authoritative definitions. All reported numbers come from the original development run.
