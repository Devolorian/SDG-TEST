# Run Airflow locally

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
