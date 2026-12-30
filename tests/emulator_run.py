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
from decimal import Decimal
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
EXPECTED = {  # after 202512, after 202601 (control numbers)
    "SAT_CUSTOMER": (20, 25), "SAT_CUSTOMER_PERSONAL": (20, 25), "SAT_SUPPLIER": (15, 18), "SAT_PART": (40, 46), "SAT_PART_SUPPLIER": (120, 135),
    "SAT_REGION": (4, 4), "SAT_NATION": (10, 11), "SAT_ORDER": (100, 210), "SAT_ORDER_LINE": (500, 1050),
    "REF_SOURCE": (1, 1), "HUB_CUSTOMER": (20, 22), "HUB_SUPPLIER": (15, 16), "HUB_PART": (40, 43), "HUB_ORDER": (100, 210),
    "HUB_NATION": (10, 11), "HUB_REGION": (4, 4),
    "LINK_ORDER_LINE": (500, 1050), "LINK_PART_SUPPLIER": (120, 132), "LINK_ORDER_CUSTOMER": (100, 210),
    "LINK_CUSTOMER_NATION": (20, 22), "LINK_SUPPLIER_NATION": (15, 16), "LINK_NATION_REGION": (10, 11),
    "AS_OF_MONTH": (1, 2), "PIT_CUSTOMER": (20, 42), "PIT_SUPPLIER": (15, 31), "PIT_PART": (40, 83),
    "PIT_PART_SUPPLIER": (120, 252), "BSAT_ORDER_LINE": (500, 1050), "NATION_CURRENT": (10, 11),
    "PIT_NATION": (10, 21), "BRIDGE_ORDER_LINE": (500, 1050), "BRIDGE_CUSTOMER_REGION": (20, 42), "BRIDGE_SUPPLIER_REGION": (15, 31),
    "DIM_CUSTOMER": (20, 25), "DIM_CUSTOMER_PERSONAL": (20, 25), "DIM_SUPPLIER": (15, 18), "DIM_PART": (40, 46), "DIM_DATE": (730, 730),
    "FACT_SALES": (500, 1050), "FACT_INVENTORY": (120, 252),
}
SCHEMAS = {"REF": "RAW_VAULT", "HUB": "RAW_VAULT", "LINK": "RAW_VAULT", "SAT": "RAW_VAULT", "DIM": "MART", "FACT": "MART"}  # others: BUSINESS_VAULT


def schema_of(table: str) -> str:
    return "PERSONAL_DATA" if table.endswith("_PERSONAL") else SCHEMAS.get(table.split("_")[0], "BUSINESS_VAULT")


MART_TOTALS = {  # compared with source_totals()
    "net sales": "SELECT SUM(NET_AMOUNT) FROM SDG_DEV.MART.FACT_SALES",
    "sales with tax": "SELECT SUM(TOTAL_AMOUNT) FROM SDG_DEV.MART.FACT_SALES",
    "supply cost": "SELECT SUM(SUPPLY_COST_AMOUNT) FROM SDG_DEV.MART.FACT_SALES",
    "lines at the retail price of the part version": (
        "SELECT COUNT(*) FROM SDG_DEV.MART.FACT_SALES f JOIN SDG_DEV.MART.DIM_PART p ON p.PART_SK = f.PART_SK "
        "WHERE f.GROSS_AMOUNT = f.QUANTITY * p.RETAIL_PRICE"),
    "stock value, all months": "SELECT SUM(STOCK_VALUE) FROM SDG_DEV.MART.FACT_INVENTORY",
}


AUDIT = {  # rows of 202601 by (added by, last changed by): only versions that got an end date in January were changed
    "DIM_CUSTOMER": {("run_1", "run_1"): 17, ("run_1", "run_2"): 3, ("run_2", "run_2"): 5},
    "DIM_CUSTOMER_PERSONAL": {("run_1", "run_1"): 17, ("run_1", "run_2"): 3, ("run_2", "run_2"): 5},
    "DIM_SUPPLIER": {("run_1", "run_1"): 13, ("run_1", "run_2"): 2, ("run_2", "run_2"): 3},
    "DIM_PART": {("run_1", "run_1"): 37, ("run_1", "run_2"): 3, ("run_2", "run_2"): 6},
    "DIM_DATE": {("run_1", "run_1"): 730},
    "FACT_SALES": {("run_1", "run_1"): 500, ("run_2", "run_2"): 550},
    "FACT_INVENTORY": {("run_1", "run_1"): 120, ("run_2", "run_2"): 132},
}


def source_totals(landing: Path, periods: list[str]) -> dict[str, Decimal]:
    """The same totals from the CSV files alone, each month with its own prices and costs."""
    out = dict.fromkeys(MART_TOTALS, Decimal(0))
    for period in periods:
        def rows(name: str) -> list[dict]:
            with open(landing / period / f"{name}.csv", encoding="utf-8", newline="") as fh:
                return list(csv.DictReader(fh))
        price = {p["p_partkey"]: Decimal(p["p_retailprice"]) for p in rows("part")}
        stock = rows("partsupp")
        cost = {(s["ps_partkey"], s["ps_suppkey"]): Decimal(s["ps_supplycost"]) for s in stock}
        for x in rows("lineitem"):
            quantity, gross = Decimal(x["l_quantity"]), Decimal(x["l_extendedprice"])
            net = gross * (1 - Decimal(x["l_discount"]))
            out["net sales"] += net
            out["sales with tax"] += net * (1 + Decimal(x["l_tax"]))
            out["supply cost"] += quantity * cost[x["l_partkey"], x["l_suppkey"]]
            out["lines at the retail price of the part version"] += gross == quantity * price[x["l_partkey"]]
        out["stock value, all months"] += sum(Decimal(s["ps_supplycost"]) * int(s["ps_availqty"]) for s in stock)
    return out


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
                [dbt, "build", "--project-dir", str(project), "--profiles-dir", str(work), "--vars", f"{{period: '{period}', run_id: '{run_id}'}}",
                 "--target-path", str(work / "target"), "--log-path", str(work)],
                capture_output=True, text=True, env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
            print(f"  dbt: {out.stdout.strip().splitlines()[-1]}")
            if out.returncode:
                print(out.stdout[-6000:])
                raise RuntimeError("dbt failed")
            if any("UPPER(" in f.read_text() for f in (work / "target/run").rglob("stg_*.sql")):
                raise RuntimeError("hashes ignore letter case: hash_content_casing is not applied")
            for f in (work / "target/run").rglob("*.sql"):  # dbt's own default would make every table transient
                created = re.search(r"create or replace\s+(transient )?table", f.read_text())
                if created and bool(created[1]) != f.name.startswith("stg_"):
                    raise RuntimeError(f"{f.name}: only staging tables should be transient")
            run_sql("close_run.sql", period, run_id)
            return {t: cur.execute(f"SELECT COUNT(*) FROM SDG_DEV.{schema_of(t)}.{t}").fetchone()[0] for t in EXPECTED}

        def mart() -> dict[str, list[tuple]]:
            return {t: sorted(cur.execute(f"SELECT * FROM SDG_DEV.{schema_of(t)}.{t}").fetchall(), key=repr) for t in AUDIT}

        failures, mart_before = 0, None
        for i, (period, column) in enumerate([("202512", 0), ("202601", 1), ("202601", 1)]):
            print(f"Run {i + 1}: {period}")
            for table, count in run(period, f"run_{i + 1}").items():
                ok = count == EXPECTED[table][column]
                failures += not ok
                print(f"  {'ok  ' if ok else 'FAIL'} {table}: {count}" + ("" if ok else f", expected {EXPECTED[table][column]}"))
            for name, expected in source_totals(landing, ["202512", "202601"][:column + 1]).items():
                value = cur.execute(MART_TOTALS[name]).fetchone()[0]
                ok = Decimal(str(value)) == expected
                failures += not ok
                print(f"  {'ok  ' if ok else 'FAIL'} {name}: {value}" + ("" if ok else f", expected {expected}"))
            if i == 1:
                mart_before = mart()
                for table, expected in AUDIT.items():
                    found = {(a, b): n for a, b, n in cur.execute(
                        f"SELECT IFF(CREATED_AT < UPDATED_AT OR RUN_ID = 'run_1', 'run_1', 'run_2'), RUN_ID, COUNT(*) "
                        f"FROM SDG_DEV.{schema_of(table)}.{table} GROUP BY 1, 2").fetchall()}
                    failures += found != expected
                    print(f"  {'ok  ' if found == expected else 'FAIL'} {table} rows by run added and run changed: {found}")
        same = mart() == mart_before
        failures += not same
        print("ok   the repeated run left the mart identical" if same else "FAIL the repeated run changed the mart", "(CREATED_AT, UPDATED_AT and RUN_ID included)")
        warnings = cur.execute(
            "SELECT RUN_ID, ENTITY, CHECK_NAME, FAILED_ROWS FROM SDG_DEV.CONTROL.CHECK_RESULT WHERE FAILED_ROWS > 0 ORDER BY 1, 2").fetchall()
        print("Warnings:", warnings)
        bare = cur.execute("SELECT table_schema, table_name FROM SDG_DEV.INFORMATION_SCHEMA.TABLES WHERE table_schema IN "
                           "('RAW_TPCH', 'STAGING', 'RAW_VAULT', 'BUSINESS_VAULT', 'PERSONAL_DATA', 'MART', 'CONTROL') AND COALESCE(comment, '') = ''").fetchall()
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
