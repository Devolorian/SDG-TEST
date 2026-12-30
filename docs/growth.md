# Growth

The samples hold about 900 rows a month. This page says what happens when that becomes millions, what is already prepared, and what to do later.

## What each run calculates

A run touches the month being loaded, not the whole history.

| Tables | How they are built | Why |
| --- | --- | --- |
| `RAW_TPCH` | The month's rows are replaced | |
| `STAGING.STG_*` | Transient tables with one month | Each hash is calculated once, instead of again for every hub, link and satellite |
| `RAW_VAULT` | New and changed rows are added | |
| `PIT_*`, `BRIDGE_CUSTOMER_REGION`, `BRIDGE_SUPPLIER_REGION`, `FACT_INVENTORY` | The month's rows are deleted and inserted | One row per key and month: these grow fastest |
| `BSAT_ORDER_LINE`, `BRIDGE_ORDER_LINE`, `FACT_SALES` | Merge of the orders delivered or corrected this month; lines that the month's last file no longer has are deleted first | An order can come late or be corrected, so its own date does not decide |
| Dimensions, `DIM_DATE`, `AS_OF_MONTH` | Rebuilt in full | They grow with the number of versions, not with sales |

- **No watermark is stored.** `guard_period_order` accepts a new month only after the previous one succeeded, and never an older one. So the month being loaded is the only one that can have changed, and a repeat calculates it again as a whole.
- **The result equals a full rebuild.** `test_incremental_tables_equal_a_full_rebuild` compares both after a normal month, late orders, a corrected month and a repeat, technical columns included.
- **`FACT_SALES` writes only new and changed rows**, so repeating a month writes nothing.

## Full rebuild

After a change to the logic or columns of an incremental model, old rows need to be calculated again. A changed column list stops the run with a message, instead of leaving old rows empty.

```bash
dbt build --full-refresh --select business_vault mart --vars '{period: "202601", run_id: "rebuild"}'
```

Use the last loaded month. Rows that come out the same keep `CREATED_AT`, `UPDATED_AT` and `RUN_ID`. The Raw Vault ignores `--full-refresh` (`full_refresh: false`): staging has one month, so a rebuild would lose the history.

## Measured on Snowflake

On 2026-12-30, with Snowflake's TPC-H sample data as 79 months of orders, on the project's warehouse (adaptive, Small). For the dimensions, 1% of the keys change every month. Both ways of loading the last month were timed, once each; the contents were equal.

| Table | Rows | Full rebuild, s | One month, s |
| --- | ---: | ---: | ---: |
| `PIT_CUSTOMER` | 118.5 million | 10.5 | 2.9 |
| `PIT_PART` | 158 million | 13.5 | 1.8 |
| `PIT_SUPPLIER` | 7.9 million | 2.2 | 1.4 |
| `PIT_PART_SUPPLIER` | 632 million | 99.1 | 3.6 |
| `BSAT_ORDER_LINE` | 59.9 million | 14.7 | 3.2 |
| `BRIDGE_ORDER_LINE` | 59.9 million | 18.5 | 6.1 |
| `FACT_SALES` | 59.9 million | 122.2 | 15.9 |
| Together | | 280.7 | 34.9 |

`FACT_INVENTORY` was measured with a tenth of this data, at 63.2 million rows: 16.8 s in full, 3.0 s for one month. At that size `BRIDGE_ORDER_LINE` gained nothing. With the samples of this project the difference is not noticeable.

`BSAT_ORDER_LINE` and the two tables after it have since gained the comparison with the month's last file and a delete. Their times above do not include that.

These are the statements of the models, run directly. Loading files, the Raw Vault, staging, the region bridges, the dimensions and the dbt tests were not part of the measurement.

## Later, when the volume is there

- **Files:** one large CSV is read by one thread. Ask the source for compressed parts of 100 to 250 MB, and unpack in cloud storage instead of on the Airflow disk.
- **Point-in-time tables** hold every key for every month: 10 million customers over five years are 600 million rows. If old months are no longer needed one by one, keep only their year ends.
- **dbt tests** read whole tables. Limit those on the facts to the loaded month and run the full set less often.
- **Hash keys are random**, so joins on them read the whole key column. If the merge into `FACT_SALES` becomes slow, cluster the table by `ORDER_KEY`, the column the merge joins on. This is not measured.
- **Dimensions** can become incremental too, once their rebuild takes noticeable time.
- **Clustering keys and larger warehouses** only add cost on small tables.
