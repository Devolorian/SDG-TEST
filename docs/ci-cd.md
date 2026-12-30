# CI/CD

Every change, from a table's YAML file to the Airflow version, takes the same path: a pull request with checks, a merge to `main` that deploys to dev, and a tag that deploys to prod after an approval.

| Event | What happens | File |
| --- | --- | --- |
| Pull request | Checks without access to Snowflake or the cloud | `.github/workflows/ci.yml` |
| Merge to `main` | The same checks, then deployment to dev | `.github/workflows/deploy.yml` |
| Tag `v*` on a commit of `main` | The same checks, a GitHub release with the packages, then prod after an approval | `.github/workflows/deploy.yml` |

## What is checked

| Check | The mistake it finds |
| --- | --- |
| `sdg-meta validate` | A typo or a wrong reference in the YAML; the message names the file and line |
| `sdg-meta check` | The YAML changed, but the generated SQL, models and DAG were not updated |
| `pytest`, `actionlint` | A mistake in the generator or in the workflows themselves |
| Building the package for dev and prod | dbt cannot parse the project, or the DAG does not load in the Airflow image from `docker/` |
| Loading the DAG in Airflow 3.3.1 | The DAG does not work with the Amazon MWAA version |
| Damaged files and failed runs on the emulator | A bad file reaches the vault, or a run after a failure spoils the data |
| 202512, 202601 and 202601 again on the Snowflake emulator | Wrong history or duplicates: Raw Vault row counts and mart totals are compared |

The repository is public, so SDG's files are not in it. `tests/make_sample_data.py` makes up data with the same number of rows and the same traps, such as `10.50` in December and `10.5` in January.

The emulator cannot run `COPY INTO` with a `SELECT`, so the test replaces that command with `INSERT`. Only a run in dev tests the real file load.

## What is deployed

Each environment gets its own package, `sdg-<environment>-<version>.tar.gz`: the metadata, the generated DAG and SQL, the dbt project with its packages and `manifest.json`, and the code from `src`. Database, role and warehouse names come from `metadata/platform.yml`. Git holds only the dev variant; the prod variant is built from the same commit.

The package is built once per workflow run. The file that passed the checks is the file that is deployed.

| Component | How it reaches the environment |
| --- | --- |
| Schemas, stage, file formats, control tables | `ci/deploy_snowflake.py` runs the generated `setup.sql`; running it again is safe |
| Data Vault and mart tables | dbt creates and extends them while the DAG runs |
| DAG, SQL, dbt project | In the package; on AWS it is copied to S3 for MWAA |
| Airflow, Cosmos and dbt versions | `docker/Dockerfile`; in MWAA, `requirements.txt` and `startup.sh` set the same versions |

The order is: Snowflake objects first, then the package, while the DAG is paused and no run is active.

The AWS step is described here but not written, because the assessment does not deploy a cloud environment. `deploy-environment.yml` marks its place. Local Airflow reads the code straight from the project folder.

## Sign-in without passwords

GitHub gives a job a token that lasts a few minutes, and Snowflake checks that it comes from this repository and this environment. So GitHub stores no keys, and a dev job cannot sign in to prod. AWS uses an IAM role in the same way. Pull request checks cannot get a token.

## Turn deployment on

Until the variables below are set, the deployment steps are skipped and the checks still run.

1. In the GitHub repository settings, create the environments `dev` and `prod`. Add a required reviewer to `prod`; without one, nobody is asked for an approval.
2. Create the secret `SNOWFLAKE_ACCOUNT` with the value `ORGANIZATION-ACCOUNT`. It is not a password, but as a secret it stays hidden in the public logs.
3. Create the variable `DEPLOY_DEV` with the value `true` and run Deploy. The first sign-in fails, but the log then shows a line `GitHub subject`.
4. Put that value in `ci/snowflake_ci_users.sql`, run the script in Snowsight and run the job again.
5. For prod, create `SDG_PROD` and the roles, warehouses and storage integration named in `metadata/platform.yml`, and set the real S3 address there. The load role must own the schemas, because `setup.sql` creates them and adds their comments. Then run the second part of the script and set `DEPLOY_PROD`.
6. Protect `main`: allow merges only through a pull request with passed checks.

## Rollback

Run the prod job of the previous tag's workflow run again. GitHub allows this for 30 days. To deploy an older version, put a new tag on a commit that undoes the changes (`git revert`).

A rollback restores the code, not the data. Running a period again creates no duplicates. Damaged data is restored with Time Travel, within the [retention period](data-model.md#how-long-snowflake-keeps-old-rows): 1 day unless it was raised. After that, load the months again.

## Run the checks yourself

```bash
pip install -e ".[dev]"
sdg-meta validate && sdg-meta check && pytest
bash ci/build_package.sh dev /tmp/dist    # needs Docker and Git
```
