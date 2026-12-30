# Testing

## What was tested

- `pytest`: 30 kinds of metadata mistakes, personal columns staying in their own schema, a second source with the same table name, new and disabled tables, environments, scheduling, file checks.
- Airflow 3.4.1 with Cosmos 1.16.1 reads the DAG: 146 tasks, no import errors. The runs below had 144, before `record_failure` and the warning about dropped lines were added.
- `tests/emulator_run.py` runs 202512, 202601 and 202601 again on fakesnow, a local Snowflake emulator, with dbt 1.12.8 and AutomateDV 0.12.0. All 22 vault tables, the Business Vault and the mart match the expected row counts, and 183 dbt tests pass in each run. The repeated run leaves every mart row identical, `UPDATED_AT` included. Net sales, sales with tax, supply cost and stock value equal the same sums calculated from the CSV files alone.
- On the real Snowflake account (2026-12-30), the DAG ran in local Airflow for 202512, 202601 and 202601 again, starting from empty schemas. This was the version before the growing tables became incremental (see [Growth](growth.md)). All 144 tasks passed on the first try each time, in about 2 minutes per run. The row counts and sales amounts match the emulator. The repeated run changed none of the 47 tables, apart from the load time and run ID in `RAW_TPCH`. The only warning is in the source data: 12 January order lines were received before they were shipped. Every table has its comment, and so does every column in the Business Vault and the mart.
- The version with incremental tables then repeated 202601 on that account: all 144 tasks passed, and all 48 compared objects, the mart's `CREATED_AT`, `UPDATED_AT` and `RUN_ID` included, stayed identical (in `RAW_TPCH` apart from the load time and run ID). It then loaded 202512 and 202601 from empty schemas, in 1 min 49 s and 2 min 11 s: all 144 tasks passed on the first try in both runs, and the row counts and sales amounts match the expected values.

## Damaged data and failed runs

`tests/test_broken_data.py` damages copies of the monthly files, or interrupts a run, and checks what the pipeline does. It uses a local Snowflake emulator and never a real account.

```bash
pip install -e ".[emulator]"
pytest tests/test_broken_data.py -n 4
```

It reads `landing/YYYYMM_sample.zip` (or the folder in `SDG_SAMPLES`), and the made-up files of `tests/make_sample_data.py` when the archives are not there. The tests of the vault and the mart also need dbt.

| Case | What happens |
| --- | --- |
| Archive or file missing, archive damaged | Stops before anything is loaded |
| Column renamed, missing, added or moved; other delimiter or encoding | `check_file` stops that table |
| Row with too many or too few fields, blank line, quote never closed | `check_file` stops and names the line |
| Repeated key, empty required value, bad number or date, unknown customer, country or part | `gate` stops; the vault keeps its previous state |
| Another month's file under this month's name | `order_date_in_period` stops the run |
| File cut short | `order_exists` or `order_has_lines` stops the run; a shorter master table gives a warning |
| Receipt before shipment, key gone from a master table | Warning in `CHECK_RESULT`, the run continues |
| Stock position missing from a month's file | Warning in `CHECK_RESULT`; `FACT_INVENTORY` leaves it out for that month, and it returns with a later or corrected file |
| Connection lost during a load | The period's previous rows stay; a repeated run gives no duplicates |
| Line amounts that do not add up to the order's total | A dbt test stops the run after the mart; a corrected file repairs it |
| Files loaded in another order | The vault is the same: one load time per run, and `RECORD_SOURCE` does not depend on the order |
| Load task cleared for a corrected file inside a run | Its new versions get a later load time than the first ones |
| Transform interrupted | A repeated run finishes it; the next month is refused until then |
| Any failure after the run was recorded | Its status in `PIPELINE_RUN` is `FAILED`; the month can be repeated, the next one is refused |
| Older month, or a month skipped | `guard_period_order` refuses it |
| Personal data of one customer erased | It is gone from `RAW_TPCH`, the satellite and the dimension; sales and account history do not change |
| Late or corrected orders, lines, customers, parts and stock; the same month again | The incremental tables equal a full rebuild, technical columns included |
| Corrected file for a month already loaded | The satellite keeps both versions; the mart shows the corrected one |
| Corrected file without one order, without one line, or with a line moved to another part; then the first file again | The mart follows the last file each time, a warning lists the dropped lines, and a repeat changes nothing |
| Customer moves to another country, country moves to another region, order moves to another customer | The vault keeps the old and the new link; the bridges use the one in force |

Not detected: a wrong but well-formed value that no rule covers, such as a customer balance of 10 instead of 100.
