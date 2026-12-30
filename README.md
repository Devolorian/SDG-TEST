# SDG assessment: metadata and generator

One YAML file describes each source table. `sdg-meta` checks these files and builds the ingestion SQL, the dbt staging and Raw Vault models, and the Airflow DAG from them.

```
metadata/platform.yml        databases, warehouses, roles, schemas, landing zone, file formats
metadata/pipelines/*.yml     one DAG each: schedule, retries, archive name
metadata/entities/*.yml      one source table each
metadata/schema/*.json       the rules the YAML files must follow
src/sdg_meta/                loader (checks), render (generator), templates, runtime (Python steps of the DAG)
generated/                   built: DAG, SQL, ingestion configuration, dbt profile
dbt/models/generated/        built: staging and Raw Vault models
dbt/models/business_vault/   written by hand: point-in-time tables and calculated amounts
dbt/models/mart/             written by hand: dimensional models
dbt/tests/                   written by hand: checks that compare several models
```

Never edit the two generated folders. They are kept in Git so that a review shows what a metadata change does.

## Commands

```bash
pip install -e ".[dev]"
sdg-meta validate            # check the metadata only
sdg-meta build --env dev     # check, then write the files; files nothing describes any more are removed
sdg-meta check               # for CI: fail if the generated files are out of date
pytest
```

A mistake stops the build before anything is written, and all mistakes are listed at once:

```
Metadata has 1 problem(s). Nothing was generated.
  metadata/entities/customer.yml:6: load.type: 'full_snapshoot' is not allowed. Did you mean 'full_snapshot'? Allowed: full_snapshot, incremental
```

## What the DAG does

Run `sdg_monthly_load` with `{"period": "202512"}`, then `{"period": "202601"}`. The same DAG handles both.

1. `start`: create shared objects, stop if a newer period is already loaded, record the run, unpack `<period>_sample.zip`.
2. `ingest_<entity>`, in parallel: check the file header, upload, load to RAW, run the checks, stop on a failed check. A foreign key check waits for the parent table's load.
3. `transform`: one Airflow task per dbt model, through Cosmos, followed by its tests. A failed test stops the models that depend on it. A test that compares two models is a task of its own.
4. `close_run`: mark the run as successful.

`CONTROL.PIPELINE_RUN`, `LOAD_LOG` and `CHECK_RESULT` hold the status, row counts and check results of every run. If a run fails, its status stays `RUNNING` or `LOADED`; Airflow shows the failed task.

The DAG reads `dbt/target/manifest.json`, so run `dbt deps` and `dbt parse` after each build. `SDG_PROJECT_HOME` and `DBT_EXECUTABLE` tell the DAG where the project and dbt are.

## Business Vault and mart

| Model | One row per |
| --- | --- |
| `BUSINESS_VAULT.PIT_CUSTOMER`, `PIT_SUPPLIER`, `PIT_PART`, `PIT_PART_SUPPLIER` | key and month: which satellite row was in force |
| `BUSINESS_VAULT.BSAT_ORDER_LINE` | order line: discount, net, tax and total amounts, late and date anomaly flags |
| `BUSINESS_VAULT.AS_OF_MONTH`, `NATION_CURRENT` | month since the first delivery; country with its region |
| `MART.DIM_CUSTOMER`, `DIM_SUPPLIER`, `DIM_PART` | version (SCD2), with `VALID_FROM`, `VALID_TO` and `IS_CURRENT` |
| `MART.DIM_DATE` | day |
| `MART.FACT_SALES` | order line |
| `MART.FACT_INVENTORY` | part, supplier and month. Do not add quantities up across months |

- **Facts point to the version in force in the month of the order or of the stock.** A December sale keeps the December price of the part after January changes it.
- **Amounts are not rounded per line.** The source rounds once per order. Added up and then rounded, the lines give `o_totalprice` for all 210 orders; rounded per line, many orders would be off by a cent.
- **These models are rebuilt on every run** from the vault, so a repeated run gives the same rows. With large data, the facts would become incremental.
- **Every mart table has `CREATED_AT`, `UPDATED_AT` (UTC) and `RUN_ID`**, the run that added the row or last changed it (`CONTROL.PIPELINE_RUN`). The rebuild compares each row with the previous table and keeps the three values when nothing changed (`dbt/macros/with_audit_columns.sql`), so a repeated run leaves the mart identical. When a new version closes an old one, the old row gets a new `UPDATED_AT`. Dropping a mart table restarts these values. The vault has no `UPDATED_AT`, because its rows are only added: `LOAD_DATETIME` is enough there.
- **An order dated before the first delivered month** has no version to point to. Its keys stay empty and the `not_null` tests stop the run.

## Run Airflow locally

Needs Docker with 4 GB of memory. Run everything from this folder.

1. `bash scripts/prepare.sh ORGANIZATION-ACCOUNT` writes `.env`, a private key and `secrets/snowflake_user.sql`. None of them go to Git.
2. In Snowsight, run once `snowflake/setup.sql` (warehouse, role, database), then `secrets/snowflake_user.sql`. The second one creates the user `SDG_PIPELINE`, which signs in with the key and has only `SDG_MCP_ROLE`.
3. Put `202512_sample.zip` and `202601_sample.zip` in `landing/`.
4. `docker compose up -d --build`, then open http://localhost:8080. There is no login; the port is open to this computer only.
5. Trigger `sdg_monthly_load` with period `202512`, and after it succeeds with `202601`.

| Task | Command |
| --- | --- |
| Apply a metadata change | `sdg-meta build`, then `docker compose up -d`: it parses dbt again before Airflow starts |
| See why the start failed | `docker compose logs airflow-init` |
| Stop, keep the run history | `docker compose down` |
| Stop, delete the run history | `docker compose down -v` |

Port 8080 is taken: change `AIRFLOW_PORT` in `.env`. Airflow and dbt share one image but have separate Python environments (`docker/Dockerfile`).

## Common changes

| Change | Edit |
| --- | --- |
| Add a table | Add one file in `metadata/entities/` |
| Add a column | Add a line under `columns`; it reaches RAW, staging and the satellite. Existing keys get one new satellite version, because the hash now covers one more column |
| Pause a table | `enabled: false`. The mart reads all eight tables, so also disable the mart models that use it |
| Add a data check | Add a line under `checks`, with `severity: error` or `warn` |
| Schedule the DAG | `schedule` in the pipeline file |
| Read files from S3 | `landing` of that environment in `platform.yml`: `mode: external_stage`, the URL and the storage integration. `dev` reads a local folder and `prod` reads S3 from the same commit. In S3 the files must already be unpacked |

## Design choices

- **One raw schema per source system.** `source.system: TPCH` gives `RAW_TPCH`, with its own tables, stage and file format. A second source can deliver its own `CUSTOMER` without touching this one. The pattern `RAW_{source}` is set once in `platform.yml`. Staging, vault and satellite names are still shared: a second source needs its own entity and satellite names (`crm_customer`, `customer_crm`), and the build stops on a repeated one. Hubs join sources by key, so two systems whose key 1 means different customers also need separate hubs.
- **RAW is text, types come later.** The January files write `2091.2` where December has `2091.20`. Casting before hashing keeps these equal, so the second load finds the 11 real changes and no false ones.
- **History starts on the first day of the period**, not on the day of the run (`EFFECTIVE_FROM`).
- **Hubs collect keys from every table that has them.** `hub_nation` reads nation, customer and supplier, so no table has to be loaded first.
- **Other tables' keys stay in the satellites.** `sat_customer` keeps `C_NATIONKEY`, which dates a customer's move to another country without an extra object.
- **A repeated run is safe.** The period's rows in RAW are replaced in one transaction, and the vault only adds what is new.
- **Every table has a comment in Snowflake.** The text comes from `description` in the metadata. dbt writes it for its models (`persist_docs`), the generated SQL for RAW, CONTROL and the schemas.
- **Snowflake details are in one place:** `snowflake.py` and the SQL templates. The metadata contains none, except for SQL conditions under `checks`.

## Damaged data and failed runs

`tests/test_broken_data.py` damages copies of the monthly files, or interrupts a run, and checks what the pipeline does. It uses a local Snowflake emulator and never a real account.

```bash
pip install -e ".[emulator]"
pytest tests/test_broken_data.py -n 4
```

It reads `landing/YYYYMM_sample.zip` (or the folder in `SDG_SAMPLES`), and the made-up files of `tests/make_sample_data.py` when the archives are not there. The four tests of the vault and the mart also need dbt.

| Case | What happens |
| --- | --- |
| Archive or file missing, archive damaged | Stops before anything is loaded |
| Column renamed, missing, added or moved; other delimiter or encoding | `check_file` stops that table |
| Row with too many or too few fields, blank line, quote never closed | `check_file` stops and names the line |
| Repeated key, empty required value, bad number or date, unknown customer, country or part | `gate` stops; the vault keeps its previous state |
| Another month's file under this month's name | `order_date_in_period` stops the run |
| File cut short | `order_exists` or `order_has_lines` stops the run; a shorter master table gives a warning |
| Receipt before shipment, key gone from a master table | Warning in `CHECK_RESULT`, the run continues |
| Connection lost during a load | The period's previous rows stay; a repeated run gives no duplicates |
| Line amounts that do not add up to the order's total | A dbt test stops the run after the mart; a corrected file repairs it |
| Transform interrupted | A repeated run finishes it; the next month is refused until then |
| Older month, or a month skipped | `guard_period_order` refuses it |
| Corrected file for a month already loaded | The satellite keeps both versions; the mart shows the corrected one |

Not detected: a wrong but well-formed value that no rule covers, such as a customer balance of 10 instead of 100.

## How it was tested

- `pytest`: 22 kinds of metadata mistakes, a second source with the same table name, new and disabled tables, environments, scheduling, file checks.
- Airflow 3.4.1 with Cosmos 1.16.1 reads the DAG: 118 tasks, no import errors.
- `tests/emulator_run.py` runs 202512, 202601 and 202601 again on fakesnow, a local Snowflake emulator, with dbt 1.12.8 and AutomateDV 0.12.0. All 20 vault tables, the Business Vault and the mart match the expected row counts, and 120 dbt tests pass in each run. The repeated run leaves every mart row identical, `UPDATED_AT` included. Net sales, sales with tax, supply cost and stock value equal the same sums calculated from the CSV files alone.
- On the real Snowflake account (2026-12-30), the DAG ran in local Airflow for 202512, 202601 and 202601 again. All 118 tasks passed on the first try each time, the row counts and sales amounts match the emulator, and the repeated run changed nothing. Every table and column in the Business Vault and the mart has its comment.

To start again from December, drop the schemas `RAW_TPCH`, `STAGING`, `RAW_VAULT`, `BUSINESS_VAULT`, `MART` and `CONTROL`: the order guard stops an older period after a newer one.
