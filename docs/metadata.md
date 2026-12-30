# Metadata and generator

One YAML file describes each source table. `sdg-meta` checks these files and builds the ingestion SQL, the dbt staging and Raw Vault models, and the Airflow DAG from them.

| File | What it describes | What is built from it |
| --- | --- | --- |
| `metadata/platform.yml` | Environments, databases, roles, warehouses, schemas, landing zone, file formats | Connections, stage, dbt profile, `dbt_project.yml` |
| `metadata/pipelines/*.yml` | Schedule, retries, timeouts, parallelism, archive name, folders with hand-written dbt models | One DAG per file, the tag that selects its models |
| `metadata/sources.yml` | Source systems: three-letter key and description | `RAW_VAULT.REF_SOURCE`, `SOURCE_KEY` in the hubs and in all hub and link hashes |
| `metadata/entities/*.yml` | File, columns and types, key, load type, hubs, links, satellites, checks | Load and check SQL, `STAGING` and `RAW_VAULT` models, a task group in the DAG |

`metadata/schema/*.json` holds the rules these files must follow. The results go to `generated/`, `dbt/models/generated/` and `dbt/dbt_project.yml`. Never edit them; the template of the last one is `src/sdg_meta/templates/dbt_project.yml`. They are kept in Git so that a review shows what a metadata change does.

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

## Common changes

| Change | Edit |
| --- | --- |
| Add a table | Add one file in `metadata/entities/` |
| Add a source system | Add it to `metadata/sources.yml` with a new three-letter key, then name it in `source.system` of its tables |
| Add a column | Add a line under `columns`; it reaches RAW, staging and the satellite. Existing keys get one new satellite version, because the hash now covers one more column |
| Mark a column as personal data | `personal: true` on the column; it moves to the satellite with `personal: true`, in the schema `PERSONAL_DATA` |
| Rename a schema | `schemas` in `platform.yml`. If it already holds data, first run `ALTER SCHEMA old RENAME TO new` in Snowflake; otherwise the next run creates an empty one |
| Rename the pipeline | Its file in `metadata/pipelines/`, the name in it, and `pipeline` in the entity files |
| Add a Business Vault or mart model | A SQL file in `dbt/models/business_vault/`, `mart/` or `personal/`. The folder gives it the schema and the pipeline |
| Pause a table | `enabled: false`. The mart reads all eight tables, so also disable the mart models that use it |
| Add a data check | Add a line under `checks`, with `severity: error` or `warn` |
| Schedule the DAG | `schedule` in the pipeline file |
| Read files from S3 | `landing` of that environment in `platform.yml`: `mode: external_stage`, the URL and the storage integration. `dev` reads a local folder and `prod` reads S3 from the same commit. In S3 the files must already be unpacked |

## Design choices

- **One raw schema per source system.** `source.system: TPCH` gives `RAW_TPCH`, with its own tables, stage and file format. A second source can deliver its own `CUSTOMER` without touching this one. The pattern `RAW_{source}` is set once in `platform.yml`. Staging, vault and satellite names are still shared: a second source needs its own entity and satellite names (`crm_customer`, `customer_crm`), and the build stops on a repeated one. Hubs can be shared: the source key is part of their hash, so equal numbers from two systems stay apart. The mart still reads only the satellites of this source.
- **Every table has a comment in Snowflake.** The text comes from `description` in the metadata. dbt writes it for its models (`persist_docs`), the generated SQL for RAW, CONTROL and the schemas.
- **Snowflake details are in one place:** `snowflake.py` and the SQL templates. The metadata contains none, except for SQL conditions under `checks`.
