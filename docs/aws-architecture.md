# AWS reference architecture

In production, Snowflake stores and processes all data, and AWS receives the files (S3) and runs the orchestration (Amazon MWAA). The load SQL, the Raw Vault models and the DAG come from the same YAML files as in the demo. This is a design: the assessment does not deploy a cloud environment.

```mermaid
flowchart LR
  source[Source system] --> s3[(S3 landing)]
  subgraph AWS
    s3
    mwaa[Amazon MWAA<br/>Airflow, Cosmos, dbt]
    sec[IAM, Secrets Manager]
    obs[CloudWatch, SNS]
  end
  subgraph Snowflake
    raw[RAW_TPCH] --> stg[STAGING] --> rv[RAW_VAULT] --> bv[BUSINESS_VAULT] --> mart[MART]
    control[CONTROL]
  end
  s3 -- external stage, COPY INTO --> raw
  mwaa -- runs SQL and dbt --> Snowflake
  sec -.-> mwaa
  mwaa -.-> obs
  mart --> bi[BI and analysts]
```

Airflow never passes rows through itself. It starts SQL and dbt, and Snowflake warehouses do the work.

## AWS services

AWS was chosen because the Snowflake account already runs there, in eu-west-3 (Paris). Files and compute stay in one region.

| Need | Service | Why | Alternative considered |
| --- | --- | --- | --- |
| Store incoming files | S3 with object versions | Snowflake reads it directly through an external stage, and the original file stays available for another load | Snowflake internal stage: simpler, but the source would need access to Snowflake |
| Storage and processing | Snowflake Enterprise | Required by the assessment; every transformation runs as SQL where the data is | Glue or EMR: a second engine with no benefit at this volume |
| Orchestration | Amazon MWAA | Managed Airflow: the same generated DAG, no cluster to maintain | Airflow on EKS: full control, but it needs a team to run it |
| Run dbt | A separate Python environment on the MWAA workers | No container start for each model; dbt's dependencies stay apart from Airflow's | ECS Fargate: better isolated but slower; worth it once there are several dbt projects |
| Access and secrets | IAM and Secrets Manager | Sign-in to Snowflake with an IAM role, no stored password | Key files: acceptable only for the local demo |
| Monitoring | CloudWatch and SNS | They take MWAA's logs and metrics and send alerts | A separate monitoring system: connect it if the customer already has one |

The Enterprise edition allows Time Travel of up to 90 days; the default is 1 day, so set `DATA_RETENTION_TIME_IN_DAYS` on `SDG_PROD` (see [Data model](data-model.md#how-long-snowflake-keeps-old-rows)). If the security policy requires a private connection (AWS PrivateLink), Business Critical is needed. An Iceberg lakehouse has no use while only Snowflake reads these tables.

## Data layers

| Layer | Where | Responsible for | Written by | Kept as |
| --- | --- | --- | --- | --- |
| Landing | S3, `<source>/<period>/` | Original files, unchanged | The source and the unpack task | Files; the customer's policy sets how long |
| `RAW_<source>`, now `RAW_TPCH` | Snowflake | Every value as text, with period, file, row number and run | `SDG_LOADER` | Tables; a period is replaced as a whole |
| `STAGING` | Snowflake | Types, business keys, hashes | dbt | Transient tables with one period |
| `RAW_VAULT` | Snowflake | Hubs, links, satellites: full history without business rules | dbt | Incremental tables, insert only |
| `BUSINESS_VAULT` | Snowflake | Point-in-time tables and calculations that marts share | dbt | Tables that can be rebuilt |
| `PERSONAL_DATA` | Snowflake | Personal data of customers, readable with a separate role | dbt | Satellite: insert only, except for erasure; its dimension can be rebuilt |
| `MART` | Snowflake | Facts and dimensions for BI | dbt | Tables that can be rebuilt |
| `CONTROL` | Snowflake | Log of runs, rows and checks | `SDG_LOADER` | Tables |

The Raw Vault can be rebuilt by loading the periods from S3 in order. So the main copy of the data is in S3, and Time Travel is for mistakes noticed within the retention period. [Data model](data-model.md) describes the tables.

## Snowflake objects

Databases separate environments, schemas separate layers, and warehouses separate workloads. The names are set in `metadata/platform.yml`, so the code and templates do not depend on them.

| Object | Purpose | Why |
| --- | --- | --- |
| Database `SDG_PROD` | Production data | Rights, cloning and recovery apply to a whole environment at once |
| Database `SDG_DEV` | Development and acceptance | The same schemas, so the same code runs in both |
| Database `SDG_ADMIN` | Management objects shared by all environments | Dropping or cloning an environment does not touch them |
| Schemas `RAW_TPCH`, `STAGING`, `RAW_VAULT`, `BUSINESS_VAULT`, `PERSONAL_DATA`, `MART`, `CONTROL` | One per layer; in the raw layer, one per source; one for personal data | Rights are granted per schema, and equal table names from two sources do not clash |
| External stage `RAW_TPCH.LANDING` | Points to the S3 prefix of its environment | Reads files through a storage integration, with no AWS keys in SQL |
| File format `RAW_TPCH.CSV_UTF8` | Rules for reading the CSV files | Built from the metadata, with the encoding set explicitly |

An account administrator creates the storage integration once. Its IAM role can only read the S3 prefix it needs. Schemas use managed access: the schema owner grants rights, not whoever created a table.

### Roles

```mermaid
flowchart BT
  la[RAW_TPCH_RW, CONTROL_RW] --> loader[SDG_LOADER<br/>Airflow load]
  ta[RAW_TPCH_R, CONTROL_R, VAULT_RW, PERSONAL_DATA_RW, MART_RW] --> tr[SDG_TRANSFORMER<br/>dbt]
  aa[MART_R] --> analyst[SDG_ANALYST<br/>BI and analysts]
  deploy[SDG_DEPLOY<br/>CI/CD: owns databases, schemas, stages]
  loader --> sys[SYSADMIN<br/>people only]
  tr --> sys
  analyst --> sys
  deploy --> sys
```

An arrow means "is granted to".

Access roles hold rights on objects, and the four working roles are granted access roles. A new tool gets an existing role instead of a list of tables.

- **Raw data access is per source.** The load gets `RAW_TPCH_RW` and dbt gets `RAW_TPCH_R`. A new source adds its own schema and pair of roles, and nothing changes for the others.
- **Load and transformation are separate.** A mistake in a dbt model cannot change RAW, and the load cannot change the vault.
- **Analysts see only `MART`.** Customer names, addresses, phone numbers and comments are in `PERSONAL_DATA`, not in `MART`. People who need them get the access role `PERSONAL_DATA_R` separately.
- **Environments do not overlap.** `SDG_DEV` has its own roles with the suffix `_DEV` and its own service users.
- **No program uses `ACCOUNTADMIN`.** It is for the first setup and belongs to at least two people with MFA.
- **Programs have no passwords.** Airflow, dbt and CI/CD sign in as users with `TYPE = SERVICE`.

### Warehouses

| Warehouse | Workload | First size | When to grow |
| --- | --- | --- | --- |
| `SDG_LOAD_WH` | `COPY INTO` and checks | XS | Many or large files |
| `SDG_TRANSFORM_WH` | dbt models and tests | XS | Queries run out of memory or miss the load window |
| `SDG_ANALYTICS_WH` | BI and analysts | XS | Queries queue: add clusters, not size |
| `SDG_DEV_WH` | Development | XS | Not needed |

A load brings 809 rows in December and 888 in January, so XS is more than enough. Separate warehouses show what each workload costs and keep them from slowing each other down. They suspend after 60 seconds; Snowflake bills at least 60 seconds per start, so a shorter time saves little. A resource monitor limits total spending with an alert and a stop.

## Orchestration and dbt

Airflow handles order, retries and the log. The DAG waits for the archive in S3, unpacks it and loads the previous month; a manual run takes any allowed period. Snowpipe is not used: files come once a month, and order with checks matters more than speed. [Pipeline](pipeline.md) describes the steps of a run.

dbt handles everything between RAW and MART: transformations, model dependencies, tests and documentation. It does not load files or manage the schedule. CI builds its manifest with the package, and Cosmos turns each model into an Airflow task. dbt runs as `SDG_TRANSFORMER` on `SDG_TRANSFORM_WH`.

## CI/CD

```mermaid
flowchart LR
  pr[Pull request] --> checks[Checks on an emulator] --> main[Merge to main] --> dev[Deploy to SDG_DEV]
  dev --> tag[Tag v*] --> approve{Approval} --> prod[Deploy to SDG_PROD]
```

Metadata, code and models share one repository and one path. The dev and prod packages come from the same commit and differ only in the environment's settings. GitHub Actions signs in to AWS and Snowflake through OIDC, so the repository holds no keys.

A deployment pauses the DAG, waits for the active run to finish, applies the Snowflake objects as `SDG_DEPLOY`, copies the package to the MWAA bucket and resumes the DAG. No run sees half of a new version. A column is dropped in a separate release, once nothing reads it. [CI/CD](ci-cd.md) has the checks, setup and rollback.

## From the demo to AWS

The metadata was built for `SDG_PROD` with files in S3, and that DAG loads without errors on Airflow 3.3.1, the newest version in MWAA on 18 December 2026. It has not run in MWAA.

| Area | Demo | AWS | Still to do |
| --- | --- | --- | --- |
| Airflow | 3.4.1 in Docker | MWAA 3.3.1 | Pin 3.3.1 in the MWAA build |
| Files | Local folder, internal stage | S3, external stage | Set the real bucket; for a second source, move the source name from the shared landing root to the file paths |
| Archives | Unpacked on disk | Unpacked in S3 | Make the unpack task work with S3 and add a task that waits for the file |
| Snowflake sign-in | Key file | IAM role (workload identity federation) | Add this method to the dbt profile and test it in MWAA; fallback: a key in Secrets Manager |
| Snowflake objects | The DAG creates them at its start | CI/CD creates them as `SDG_DEPLOY` | Move the creation of schemas and stage out of the DAG |
| Roles | One role in `SDG_DEV` | Separate load and transformation roles | Create the `_DEV` roles and set them in `platform.yml` |

One MWAA environment has one IAM role, so the load and dbt sign in as one Snowflake user and choose a role for each task. That protects against mistakes, not against a break-in to the environment. For full isolation, dbt moves to ECS with its own IAM role.

## Operations

- **Failure:** the task is retried automatically, then SNS alerts the person on duty. A failed data check is not retried.
- **Monitoring:** Airflow shows the run, CloudWatch has the logs, and `CONTROL` has the row counts and checks.
- **Network:** MWAA runs in private subnets and reaches Snowflake over TLS through NAT. Snowflake's network policy accepts only its addresses.
- **Another cloud:** the storage, storage integration, Airflow hosting and sign-in change. The metadata, dbt models and layers stay the same.

## Sources

- Amazon MWAA: [Airflow versions](https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html), [updating DAGs through S3](https://docs.aws.amazon.com/mwaa/latest/userguide/configuring-dag-folder.html)
- Cosmos: [on MWAA](https://github.com/astronomer/astronomer-cosmos/blob/main/docs/getting_started/mwaa.rst), [dbt execution modes](https://astronomer.github.io/astronomer-cosmos/_sources/guides/run_dbt/execution-modes.rst.txt)
- Snowflake: [storage integration for S3](https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration), [access control](https://docs.snowflake.com/en/user-guide/security-access-control-considerations), [warehouses](https://docs.snowflake.com/en/user-guide/warehouses-considerations), [editions](https://docs.snowflake.com/en/user-guide/intro-editions), [workload identity federation](https://docs.snowflake.com/en/user-guide/workload-identity-federation), [GitHub Actions](https://docs.snowflake.com/en/developer-guide/cicd/github-action)
- Airflow: [Snowflake connection](https://airflow.apache.org/docs/apache-airflow-providers-snowflake/stable/connections/snowflake.html)
