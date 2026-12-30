"""Run both monthly loads against fakesnow, a local Snowflake emulator, and compare row counts with the plan.

    python tests/emulator_run.py <folder with YYYYMM_sample.zip files> <dbt executable>

Needs fakesnow, jinja2 and an installed dbt project (dbt deps). The emulator does not implement COPY with a SELECT,
so that one statement is replaced by plain inserts here. It also rejects a length on BINARY, so a copy of AutomateDV is
patched to leave the length out. Everything else is the generated SQL and the generated models.
"""
from __future__ import annotations

import csv
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from io import StringIO
from pathlib import Path

import jinja2
import snowflake.connector
from snowflake.connector.util_text import split_statements

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from sdg_meta.loader import dependencies, load  # noqa: E402
from sdg_meta.runtime import check_source_file, unpack_archive  # noqa: E402

PIPELINE = "sdg_monthly_load"
EXPECTED = {  # after 202512, after 202601 (plan, "Контрольные числа")
    "SAT_CUSTOMER": (20, 25), "SAT_SUPPLIER": (15, 18), "SAT_PART": (40, 46), "SAT_PART_SUPPLIER": (120, 135),
    "SAT_REGION": (4, 4), "SAT_NATION": (10, 11), "SAT_ORDER": (100, 210), "SAT_ORDER_LINE": (500, 1050),
    "HUB_CUSTOMER": (20, 22), "HUB_SUPPLIER": (15, 16), "HUB_PART": (40, 43), "HUB_ORDER": (100, 210),
    "HUB_NATION": (10, 11), "HUB_REGION": (4, 4),
    "LINK_ORDER_LINE": (500, 1050), "LINK_PART_SUPPLIER": (120, 132), "LINK_ORDER_CUSTOMER": (100, 210),
    "LINK_CUSTOMER_NATION": (20, 22), "LINK_SUPPLIER_NATION": (15, 16), "LINK_NATION_REGION": (10, 11),
    "DIM_CUSTOMER": (20, 25),
}


def main(landing: Path, dbt: str) -> int:
    meta = load(ROOT)
    entities = list(meta.entities.values())
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = subprocess.Popen([sys.executable, "-m", "fakesnow", "-s", "-p", str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    work = Path(tempfile.mkdtemp())
    try:
        link = dict(account="fakesnow", user="fake", password="fake", host="127.0.0.1", port=port, protocol="http")
        for _ in range(50):
            try:
                cur = snowflake.connector.connect(**link, database="SDG_DEV", login_timeout=5).cursor()
                break
            except Exception:
                time.sleep(0.3)
        cur.execute("CREATE DATABASE IF NOT EXISTS SDG_DEV")
        (work / "profiles.yml").write_text(
            "sdg:\n  target: dev\n  outputs:\n    dev: {type: snowflake, account: fakesnow, user: fake, password: fake, host: 127.0.0.1, "
            f"port: {port}, protocol: http, database: SDG_DEV, schema: STAGING, warehouse: W, role: SYSADMIN, threads: 1}}\n")

        project = work / "dbt"
        shutil.copytree(ROOT / "dbt", project, ignore=shutil.ignore_patterns("target", "logs"))
        settings = project / "dbt_project.yml"  # the emulator has no column comments, only table comments
        settings.write_text(settings.read_text().replace("columns: true}", "columns: false}"))
        for macro in (project / "dbt_packages/automate_dv/macros").rglob("*.sql"):
            text = macro.read_text(encoding="utf-8")
            if "BINARY(" in text:
                macro.write_text(re.sub(r"\bBINARY\(\d+\)", "BINARY", text), encoding="utf-8")

        def run_sql(name: str, period: str, run_id: str):
            text = (ROOT / "generated/sql" / PIPELINE / name).read_text()
            text = jinja2.Template(text).render(params={"period": period}, run_id=run_id).replace("/opt/airflow/landing", str(landing))
            row = None
            for stmt, is_put in split_statements(StringIO(text), remove_comments=True):
                if stmt and re.match(r"\s*COPY INTO", stmt):
                    copy_with_inserts(stmt, period, run_id)
                elif stmt and stmt.strip(" ;\n") and not stmt.lstrip().startswith("COMMENT ON SCHEMA"):  # unknown to the emulator
                    row = cur.execute(stmt).fetchone()
            return row

        def copy_with_inserts(stmt: str, period: str, run_id: str) -> None:
            table = re.search(r"COPY INTO (\S+)", stmt)[1]
            columns = re.search(r"\((.*?)\)", stmt, re.S)[1]
            file = re.search(r"FROM @[\w.]+/(\S+)", stmt)[1]
            with open(landing / file, encoding="utf-8", newline="") as fh:
                rows = list(csv.reader(fh))[1:]
            lit = lambda v: "NULL" if v == "" else "'" + v.replace("'", "''") + "'"  # noqa: E731
            values = ", ".join(
                f"('{period}', '{file}', {i}, SYSDATE(), '{run_id}', {', '.join(map(lit, r))})" for i, r in enumerate(rows, 2))
            cur.execute(f"INSERT INTO {table} ({columns}) SELECT * FROM VALUES {values}")

        def run(period: str, run_id: str) -> dict[str, int]:
            run_sql("setup.sql", period, run_id)
            if not run_sql("guard_period_order.sql", period, run_id)[0]:
                raise RuntimeError(f"{period} is older than a loaded period")
            run_sql("open_run.sql", period, run_id)
            files = [e["source"]["path"].replace("{period}", period) for e in entities]
            unpack_archive(str(landing), f"{period}_sample.zip", files)
            for e, file in zip(entities, files):
                check_source_file(str(landing / file), [c["name"] for c in e["columns"]], ",", '"', "UTF8")
                run_sql(f"{e['entity']}/upload.sql", period, run_id)
                run_sql(f"{e['entity']}/load.sql", period, run_id)
            for e in entities:
                run_sql(f"{e['entity']}/checks.sql", period, run_id)
                if not run_sql(f"{e['entity']}/gate.sql", period, run_id)[0]:
                    raise RuntimeError(f"{e['entity']}: checks failed")
            run_sql("mark_loaded.sql", period, run_id)
            out = subprocess.run(
                [dbt, "run", "--project-dir", str(project), "--profiles-dir", str(work), "--vars", f"{{period: '{period}'}}",
                 "--target-path", str(work / "target"), "--log-path", str(work)],
                capture_output=True, text=True, env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
            print(f"  dbt: {out.stdout.strip().splitlines()[-1]}")
            if out.returncode:
                print(out.stdout[-6000:])
                raise RuntimeError("dbt failed")
            if any("UPPER(" in f.read_text() for f in (work / "target/run").rglob("stg_*.sql")):
                raise RuntimeError("hashes ignore letter case: hash_content_casing is not applied")
            run_sql("close_run.sql", period, run_id)
            return {t: cur.execute(f"SELECT COUNT(*) FROM SDG_DEV.{'MART' if t.startswith('DIM_') else 'RAW_VAULT'}.{t}").fetchone()[0] for t in EXPECTED}

        failures = 0
        for i, (period, column) in enumerate([("202512", 0), ("202601", 1), ("202601", 1)]):
            print(f"Run {i + 1}: {period}")
            for table, count in run(period, f"run_{i + 1}").items():
                ok = count == EXPECTED[table][column]
                failures += not ok
                print(f"  {'ok  ' if ok else 'FAIL'} {table}: {count}" + ("" if ok else f", expected {EXPECTED[table][column]}"))
        warnings = cur.execute(
            "SELECT RUN_ID, ENTITY, CHECK_NAME, FAILED_ROWS FROM SDG_DEV.CONTROL.CHECK_RESULT WHERE FAILED_ROWS > 0 ORDER BY 1, 2").fetchall()
        print("Warnings:", warnings)
        bare = cur.execute("SELECT table_schema, table_name FROM SDG_DEV.INFORMATION_SCHEMA.TABLES WHERE table_schema IN "
                           "('RAW', 'STAGING', 'RAW_VAULT', 'BUSINESS_VAULT', 'MART', 'CONTROL') AND COALESCE(comment, '') = ''").fetchall()
        failures += len(bare)
        print("Without a comment:", bare)
        print("Versions valid from:", cur.execute(
            "SELECT EFFECTIVE_FROM, COUNT(*) FROM SDG_DEV.RAW_VAULT.SAT_CUSTOMER GROUP BY 1 ORDER BY 1").fetchall())
        print("Runs:", cur.execute("SELECT RUN_ID, PERIOD, STATUS FROM SDG_DEV.CONTROL.PIPELINE_RUN ORDER BY 1").fetchall())
        try:
            run("202512", "run_4")
            failures += 1
            print("FAIL an older period was accepted")
        except RuntimeError as err:
            print("Older period stopped:", err)
        return 1 if failures else 0
    finally:
        server.terminate()
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main(Path(sys.argv[1]).resolve(), sys.argv[2]))
