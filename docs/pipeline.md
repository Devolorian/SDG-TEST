# Pipeline

Run `sdg_monthly_load` with `{"period": "202512"}`, then `{"period": "202601"}`. The same DAG handles both.

1. `start`: create shared objects, stop if a newer period is already loaded, record the run, unpack `<period>_sample.zip`.
2. `ingest_<entity>`, in parallel: check the file header, upload, load to RAW, run the checks, stop on a failed check. A foreign key check waits for the parent table's load.
3. `transform`: one Airflow task per dbt model, through Cosmos, followed by its tests. A failed test stops the models that depend on it. A test that compares two models is a task of its own.
4. `close_run`: mark the run as successful.

`CONTROL.PIPELINE_RUN`, `LOAD_LOG` and `CHECK_RESULT` hold the status, row counts and check results of every run. If a run fails, its status stays `RUNNING` or `LOADED`; Airflow shows the failed task.

The DAG reads `dbt/target/manifest.json`, so run `dbt deps` and `dbt parse` after each build. `SDG_PROJECT_HOME` and `DBT_EXECUTABLE` tell the DAG where the project and dbt are.

## Why a repeated run is safe

The period's rows in RAW are replaced in one transaction, and the vault only adds what is new. Only one run is active at a time, because the staging views show one period.

`_RUN_ID` in RAW is the Airflow run, so any raw row can be traced to its file and to the run that loaded it.

## Start again from December

Drop the schemas `RAW_TPCH`, `STAGING`, `RAW_VAULT`, `BUSINESS_VAULT`, `PERSONAL_DATA`, `MART` and `CONTROL`: the order guard stops an older period after a newer one.
