# [[ banner ]]
"""[[ pipeline.description ]]"""
from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param, TaskGroup
from cosmos import DbtTaskGroup, ExecutionConfig, LoadMode, ProfileConfig, ProjectConfig, RenderConfig

from sdg_meta.runtime import check_source_file[[ ", unpack_archive" if pipeline.archive ]]

PROJECT_HOME = Path(os.environ.get("SDG_PROJECT_HOME", Path(__file__).resolve().parents[2]))
DBT_PROJECT = PROJECT_HOME / "dbt"
PERIOD = "[[ period ]]"
SQL = {
    "conn_id": "[[ env.connection_id ]]",
    "hook_params": {"role": "[[ env.load.role ]]", "warehouse": "[[ env.load.warehouse ]]", "database": "[[ env.database ]]"},
}
CHECK = {**SQL, "retries": 0}  # a failed check does not pass on a second try

with DAG(
    dag_id="[[ pipeline.pipeline ]]",
    description=[[ pipeline.description | tojson ]],
    schedule=[[ pipeline.schedule | py ]],
    start_date=datetime([[ start_date ]]),
    catchup=False,
    max_active_runs=1,  # staging holds one period at a time
    max_active_tasks=[[ pipeline.max_active_tasks ]],
    default_args={
        "owner": [[ pipeline.owner | tojson ]],
        "retries": [[ pipeline.execution.retries ]],
        "retry_delay": timedelta(minutes=[[ pipeline.execution.retry_delay_minutes ]]),
        "execution_timeout": timedelta(minutes=[[ pipeline.execution.timeout_minutes ]]),
    },
    params={
        "period": Param(
[% if pipeline.schedule %]            None,
            type=["null", "string"],
            description="Month to load, YYYYMM. Empty: derived from the schedule.",
[% else %]            type="string",
            description="Month to load, YYYYMM",
[% endif %]            pattern=r"^20[0-9]{2}(0[1-9]|1[0-2])$",
        )
    },
    template_searchpath=[str(PROJECT_HOME / "generated" / "sql")],
    tags=[[ pipeline.tags | py ]],
) as dag:
    with TaskGroup("start") as start:
        setup = SQLExecuteQueryOperator(task_id="setup", sql="[[ pipeline.pipeline ]]/setup.sql", split_statements=True, **SQL)
        guard = SQLCheckOperator(task_id="guard_period_order", sql="[[ pipeline.pipeline ]]/guard_period_order.sql", **CHECK)
        open_run = SQLExecuteQueryOperator(task_id="open_run", sql="[[ pipeline.pipeline ]]/open_run.sql", split_statements=True, **SQL)
        setup >> guard >> open_run
[% if pipeline.archive %]
        unpack = PythonOperator(
            task_id="unpack_archive",
            python_callable=unpack_archive,
            op_kwargs={
                "root": "[[ landing.root ]]",
                "archive": "[[ pipeline.archive | replace("{period}", period) ]]",
                "files": [
[% for x in items %]                    "[[ x.file ]]",
[% endfor %]                ],
            },
        )
        open_run >> unpack
[% endif %]
[% for x in items %][% set n = x.entity.entity %]
    with TaskGroup("ingest_[[ n ]]", default_args=[[ x.default_args ]]) as ingest_[[ n ]]:
        check_file_[[ n ]] = PythonOperator(
            task_id="check_file",
            python_callable=check_source_file,
            op_kwargs={
                "path": "[[ landing.root ]]/[[ x.file ]]",
                "columns": "[[ x.entity.columns | map(attribute="name") | join(" ") ]]".split(),
                "delimiter": [[ x.format.delimiter | py ]],
                "quotechar": [[ x.format.quote | py ]],
                "encoding": "[[ x.format.encoding ]]",
            },
        )
[% if landing.mode == "local" %]        upload_[[ n ]] = SQLExecuteQueryOperator(task_id="upload", sql="[[ x.dir ]]/upload.sql", split_statements=False, **SQL)
[% endif %]        load_[[ n ]] = SQLExecuteQueryOperator(task_id="load", sql="[[ x.dir ]]/load.sql", split_statements=True, autocommit=True, **SQL)
        checks_[[ n ]] = SQLExecuteQueryOperator(task_id="checks", sql="[[ x.dir ]]/checks.sql", split_statements=True, **SQL)
        gate_[[ n ]] = SQLCheckOperator(task_id="gate", sql="[[ x.dir ]]/gate.sql", **CHECK)
        check_file_[[ n ]] >> [[ ("upload_" ~ n ~ " >> ") if landing.mode == "local" ]]load_[[ n ]] >> checks_[[ n ]] >> gate_[[ n ]]
[% endfor %]
    mark_loaded = SQLExecuteQueryOperator(task_id="mark_loaded", sql="[[ pipeline.pipeline ]]/mark_loaded.sql", **SQL)

    transform = DbtTaskGroup(
        group_id="transform",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT,
            manifest_path=DBT_PROJECT / "target" / "manifest.json",
            install_dbt_deps=False,
        ),
        profile_config=ProfileConfig(
            profile_name="sdg", target_name="[[ env_name ]]", profiles_yml_filepath=PROJECT_HOME / "generated" / "dbt" / "profiles.yml"
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST,
            select=["tag:[[ pipeline.pipeline ]]"],
            should_detach_multiple_parents_tests=True,  # a test that compares two models waits for both
        ),
        execution_config=ExecutionConfig(dbt_executable_path=os.environ.get("DBT_EXECUTABLE", "dbt")),
        operator_args={"vars": {"period": PERIOD, "run_id": "{{ run_id }}"}},
    )

    close_run = SQLExecuteQueryOperator(task_id="close_run", sql="[[ pipeline.pipeline ]]/close_run.sql", **SQL)
    # A teardown runs whatever happened before it and does not count for the state of the DAG run, so a failed run stays failed.
    # It changes nothing after a successful run, or when the guard refused the period and no run was recorded.
    record_failure = SQLExecuteQueryOperator(task_id="record_failure", sql="[[ pipeline.pipeline ]]/record_failure.sql", **SQL).as_teardown()

    start >> [[ "[" ~ (items | map(attribute="entity.entity") | map("prefix", "ingest_") | join(", ")) ~ "]" ]] >> mark_loaded >> transform >> close_run >> record_failure
[% if order %]
    # A foreign key check waits for the parent's load; "depends_on" waits for the parent's checks before loading
[% for parent, child, kind in order %]    [[ "load_" ~ parent ~ " >> checks_" ~ child if kind == "check" else "gate_" ~ parent ~ " >> load_" ~ child ]]
[% endfor %][% endif -%]
