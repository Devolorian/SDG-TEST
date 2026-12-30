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
3. `transform`: one Airflow task per dbt model, through Cosmos.
4. `close_run`: mark the run as successful.

`CONTROL.PIPELINE_RUN`, `LOAD_LOG` and `CHECK_RESULT` hold the status, row counts and check results of every run. If a run fails, its status stays `RUNNING` or `LOADED`; Airflow shows the failed task.

The DAG reads `dbt/target/manifest.json`, so run `dbt deps` and `dbt parse` after each build. `SDG_PROJECT_HOME` and `DBT_EXECUTABLE` tell the DAG where the project and dbt are.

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
| Pause a table | `enabled: false` |
| Add a data check | Add a line under `checks`, with `severity: error` or `warn` |
| Schedule the DAG | `schedule` in the pipeline file |
| Read files from S3 | `landing.mode: external_stage` in `platform.yml`, and remove `archive` from the pipeline |

## Design choices

- **RAW is text, types come later.** The January files write `2091.2` where December has `2091.20`. Casting before hashing keeps these equal, so the second load finds the 11 real changes and no false ones.
- **History starts on the first day of the period**, not on the day of the run (`EFFECTIVE_FROM`).
- **Hubs collect keys from every table that has them.** `hub_nation` reads nation, customer and supplier, so no table has to be loaded first.
- **Other tables' keys stay in the satellites.** `sat_customer` keeps `C_NATIONKEY`, which dates a customer's move to another country without an extra object.
- **A repeated run is safe.** The period's rows in RAW are replaced in one transaction, and the vault only adds what is new.
- **Snowflake details are in one place:** `snowflake.py` and the SQL templates. The metadata contains none, except for SQL conditions under `checks`.

## How it was tested

- `pytest`: 19 kinds of metadata mistakes, new and disabled tables, environments, scheduling, file checks.
- Airflow 3.4.1 with Cosmos 1.16.1 reads the DAG: 82 tasks, no import errors.
- `tests/emulator_run.py` runs 202512, 202601 and 202601 again on fakesnow, a local Snowflake emulator, with dbt 1.12.8 and AutomateDV 0.12.0. All 20 vault tables match the expected row counts.

Not tested yet: a real Snowflake account and a DAG run in Airflow. The emulator does not support `COPY INTO` with a `SELECT`, so that statement in particular still has to be tried.
