# SDG assessment: monthly load into a Data Vault on Snowflake

Eight source tables arrive as a monthly archive. Airflow loads them into Snowflake, and dbt builds a Data Vault 2.0 and a dimensional mart. The ingestion SQL, the staging and Raw Vault models and the DAG are generated from YAML files, one per table. One DAG handles the first load (`202512`), the next one (`202601`) and repeated runs.

```mermaid
flowchart LR
  zip[Monthly archive] --> raw[RAW_TPCH] --> stg[STAGING] --> rv[RAW_VAULT] --> bv[BUSINESS_VAULT] --> mart[MART]
  rv --> pd[PERSONAL_DATA]
  yaml[metadata/*.yml] -- sdg-meta --> gen[DAG, SQL, dbt models]
  gen -. runs .-> raw
  gen -. runs .-> rv
```

## Documentation

| Document | Answers |
| --- | --- |
| [Data model](docs/data-model.md) | Which layers and tables there are, and why the hubs, links and satellites are split this way |
| [Metadata and generator](docs/metadata.md) | How to add a table, a column or a check |
| [Pipeline](docs/pipeline.md) | What the DAG does, how it handles repeated and failed runs |
| [Run Airflow locally](docs/local-airflow.md) | How to start the demo with Docker and a Snowflake account |
| [Growth](docs/growth.md) | What a run calculates, how it behaves with 60 million order lines, what to do later |
| [Testing](docs/testing.md) | What was tested, and what happens with damaged files |
| [CI/CD](docs/ci-cd.md) | How a change is checked, deployed and rolled back |
| [AWS reference architecture](docs/aws-architecture.md) | How the solution would run in production: services, roles, warehouses |

## Quick start

Check the metadata and the generator. This needs Python 3.11 or newer and no Snowflake account:

```bash
pip install -e ".[dev]"
sdg-meta validate && sdg-meta check && pytest
```

To run both loads on Snowflake, follow [Run Airflow locally](docs/local-airflow.md).

## Folders

```
metadata/platform.yml        databases, warehouses, roles, schemas, landing zone, file formats
metadata/sources.yml         source systems and their three-letter keys
metadata/pipelines/*.yml     one DAG each: schedule, retries, archive name
metadata/entities/*.yml      one source table each
metadata/schema/*.json       the rules the YAML files must follow
src/sdg_meta/                loader (checks), render (generator), templates, runtime (Python steps of the DAG)
generated/                   built: DAG, SQL, ingestion configuration, dbt profile
dbt/models/generated/        built: staging and Raw Vault models
dbt/models/business_vault/   written by hand: point-in-time tables, bridges and calculated amounts
dbt/models/mart/             written by hand: dimensional models
dbt/models/personal/         written by hand: customer dimension with personal data
dbt/tests/                   written by hand: checks that compare several models
snowflake/, docker/, ci/     account setup, Airflow image, deployment
tests/                       generator, damaged files, both loads on an emulator
docs/                        documentation
```

SDG's files are not in this repository. Put the two archives in `landing/` before a run.
