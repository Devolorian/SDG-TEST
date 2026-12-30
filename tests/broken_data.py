"""Helpers for test_broken_data.py: sample files that can be damaged, and the DAG's steps run on a local Snowflake emulator.

Source files, first match wins: <SDG_SAMPLES>/YYYYMM_sample.zip, landing/YYYYMM_sample.zip, or the made-up files of make_sample_data.py.
The delivered archives are only read; every test damages its own copy.
"""
from __future__ import annotations

import atexit
import csv
import io
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import zipfile
from decimal import Decimal
from functools import cache
from io import StringIO
from pathlib import Path

import jinja2
from snowflake.connector.util_text import split_statements

from names import CONTROL, DATABASE, META, PIPELINE, SCHEMAS
from sdg_meta.loader import dependencies
from sdg_meta.runtime import check_source_file, unpack_archive

ROOT = Path(__file__).resolve().parents[1]
DEC, JAN = "202512", "202601"


# ---------------------------------------------------------------- source files

class Files:
    """The CSV files of one period as lists of rows; row 0 is the header."""

    def __init__(self, period: str, tables: dict[str, list[list[str]]]):
        self.period, self.tables, self.raw = period, tables, {}

    def __getitem__(self, name: str) -> list[list[str]]:
        return self.tables[name]

    def set(self, name: str, row: int, column: str, value: str) -> None:
        self[name][row][self[name][0].index(column)] = value

    def get(self, name: str, row: int, column: str) -> str:
        return self[name][row][self[name][0].index(column)]

    def text(self, name: str) -> str:
        out = io.StringIO()
        csv.writer(out, lineterminator="\n").writerows(self[name])
        return out.getvalue()

    def write(self, landing: Path) -> None:
        """`raw` holds bytes that replace a whole file; None leaves the file out."""
        with zipfile.ZipFile(landing / f"{self.period}_sample.zip", "w") as zf:
            for name in self.tables:
                data = self.raw.get(name, self.text(name).encode())
                if data is not None:
                    zf.writestr(f"{name}.csv", data)


@cache
def _made_up() -> Path:
    folder = Path(tempfile.mkdtemp(prefix="sdg_samples_"))
    atexit.register(shutil.rmtree, folder, ignore_errors=True)
    subprocess.run([sys.executable, str(ROOT / "tests/make_sample_data.py"), str(folder)], check=True, stdout=subprocess.DEVNULL)
    return folder


def sample(period: str) -> Files:
    folders = [Path(f) for f in (os.environ.get("SDG_SAMPLES"), ROOT / "landing") if f]
    folder = next((f for f in folders if (f / f"{period}_sample.zip").exists()), None) or _made_up()
    with zipfile.ZipFile(folder / f"{period}_sample.zip") as zf:
        return Files(period, {Path(m).stem: list(csv.reader(io.StringIO(zf.read(m).decode("utf-8-sig"), newline="")))
                              for m in zf.namelist() if m.endswith(".csv")})


def typed_rows(files: Files, name: str) -> dict[tuple, tuple]:
    """{primary key: whole row}, with numbers compared as numbers: 2091.20 equals 2091.2."""
    entity = META.entities[name]
    out = {}
    for row in files[name][1:]:
        typed = {c["name"]: Decimal(v) if c["type"] == "integer" or c["type"].startswith("decimal") else v.strip()
                 for c, v in zip(entity["columns"], row)}
        out[tuple(typed[k] for k in entity["primary_key"])] = tuple(typed.values())
    return out


# ---------------------------------------------------------------- the pipeline

class Stopped(Exception):
    """A DAG task failed. `failures` maps "entity.step" to the reason."""

    def __init__(self, failures: dict[str, str]):
        self.failures = failures
        super().__init__("; ".join(f"{k}: {v}" for k, v in failures.items()))


class Pipeline:
    """Runs the generated SQL and the Python steps in the order of the DAG, with its rule that a failed task blocks what follows."""

    def __init__(self, cursor, landing: Path, dbt=None):
        self.cur, self.landing, self.dbt, self.runs = cursor, landing, dbt, 0
        self.crash_in_load: str | None = None  # entity whose COPY dies, like a lost connection
        self.load_order = list(META.entities)  # Airflow loads in parallel, so any order can happen

    def deliver(self, files: Files) -> None:
        files.write(self.landing)

    def query(self, sql: str) -> list[tuple]:
        return self.cur.execute(sql).fetchall()

    def status(self, period: str) -> list[str]:
        return [s for (s,) in self.query(f"SELECT STATUS FROM {CONTROL}.PIPELINE_RUN WHERE PERIOD = '{period}' ORDER BY RUN_ID")]

    def findings(self) -> dict[str, int]:
        """Checks of the latest run that found something, warnings included."""
        return {f"{e}.{c}": n for e, c, n in self.query(
            f"SELECT ENTITY, CHECK_NAME, FAILED_ROWS FROM {CONTROL}.CHECK_RESULT WHERE RUN_ID = 'run_{self.runs}' AND FAILED_ROWS > 0")}

    def run(self, period: str, transform=True) -> None:
        self.runs += 1
        run_id = f"run_{self.runs}"
        self._sql("setup.sql", period, run_id)
        if not all(self._sql("guard_period_order.sql", period, run_id)):
            raise Stopped({"start.guard_period_order": "older period"})
        self._sql("open_run.sql", period, run_id)
        try:
            self._load(period, run_id, transform)
        finally:
            self._sql("record_failure.sql", period, run_id)

    def _load(self, period: str, run_id: str, transform: bool) -> None:
        entities = META.entities
        paths = {n: e["source"]["path"].replace("{period}", period) for n, e in entities.items()}
        try:
            unpack_archive(str(self.landing), f"{period}_sample.zip", list(paths.values()))
        except Exception as err:
            raise Stopped({"start.unpack_archive": f"{type(err).__name__}: {err}"}) from err

        failures, loaded = {}, set()
        for name in self.load_order:
            entity, step = entities[name], "check_file"
            try:
                check_source_file(str(self.landing / paths[name]), [c["name"] for c in entity["columns"]], ",", '"', "UTF8")
                step = "upload"
                self._sql(f"{name}/upload.sql", period, run_id)
                step = "load"
                self._sql(f"{name}/load.sql", period, run_id)
                loaded.add(name)
            except Exception as err:
                if step == "load":
                    self.cur.execute("ROLLBACK")  # Snowflake does this when the task's connection closes
                failures[f"{name}.{step}"] = f"{type(err).__name__}: {err}"
        for name, entity in entities.items():
            if loaded >= {name, *dependencies(entity)}:
                self._sql(f"{name}/checks.sql", period, run_id)
                if not self._sql(f"{name}/gate.sql", period, run_id)[0]:
                    failures[f"{name}.gate"] = ", ".join(c.split(".")[1] for c in self.findings() if c.startswith(name + "."))
        if failures:
            raise Stopped(failures)
        self._sql("mark_loaded.sql", period, run_id)
        if transform:
            if self.dbt:
                self.dbt(period, run_id)
            self._sql("close_run.sql", period, run_id)

    def _sql(self, name: str, period: str, run_id: str):
        text = (ROOT / "generated/sql" / PIPELINE / name).read_text(encoding="utf-8")
        text = jinja2.Template(text).render(params={"period": period}, run_id=run_id).replace("/opt/airflow/landing", str(self.landing))
        row = None
        for stmt, _ in split_statements(StringIO(text), remove_comments=True):
            if stmt and re.match(r"\s*COPY INTO", stmt):
                self._copy(stmt, period, run_id, name.split("/")[0])
            elif stmt and stmt.strip(" ;\n") and not stmt.lstrip().startswith("COMMENT ON SCHEMA"):  # unknown to the emulator
                row = self.cur.execute(stmt).fetchone()
        return row

    def _copy(self, stmt: str, period: str, run_id: str, entity: str) -> None:
        """The emulator has no COPY with a SELECT. This one treats odd files as Snowflake did on 2026-12-30 with the same file format:

        missing fields become NULL, extra fields are dropped without an error, a blank line is a row of NULLs,
        a quote that is never closed is an error. Not tried on Snowflake: a file that is not UTF-8; here it is an error.
        """
        if self.crash_in_load == entity:
            raise ConnectionError("connection lost during COPY")
        table = re.search(r"COPY INTO (\S+)", stmt)[1]
        columns = re.search(r"\((.*?)\)", stmt, re.S)[1]
        file = re.search(r"FROM @[\w.]+/(\S+)", stmt)[1]
        width = len(META.entities[entity]["columns"])
        with open(self.landing / file, encoding="utf-8-sig", newline="") as fh:
            rows = list(csv.reader(fh, strict=True))[1:]
        lit = lambda v: "NULL" if v == "" else "'" + v.replace("'", "''") + "'"  # noqa: E731
        if rows:
            values = ", ".join(f"('{period}', '{file}', {i}, CURRENT_TIMESTAMP()::TIMESTAMP_NTZ, '{run_id}', "
                               f"{', '.join(map(lit, (r + [''] * width)[:width]))})" for i, r in enumerate(rows, 1))
            self.cur.execute(f"INSERT INTO {table} ({columns}) SELECT * FROM VALUES {values}")


# ---------------------------------------------------------------- dbt on the emulator

def dbt_executable() -> str | None:
    """dbt is optional: without it, or without installed packages, only the tests that need it are skipped."""
    found = os.environ.get("DBT_EXECUTABLE") or shutil.which("dbt")
    return found if found and (ROOT / "dbt/dbt_packages/automate_dv").exists() else None


class Server:
    """fakesnow as a server, because dbt runs in another process."""

    def __init__(self, work: Path):
        self.work = work
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.process = subprocess.Popen([sys.executable, "-m", "fakesnow", "-s", "-p", str(self.port)],
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.project = work / "dbt"
        shutil.copytree(ROOT / "dbt", self.project, ignore=shutil.ignore_patterns("target", "logs"))
        settings = self.project / "dbt_project.yml"  # the emulator has no column comments, only table comments
        settings.write_text(settings.read_text().replace("columns: true}", "columns: false}"))
        for macro in (self.project / "dbt_packages/automate_dv/macros").rglob("*.sql"):
            text = macro.read_text(encoding="utf-8")
            if "BINARY(" in text:  # the emulator rejects a length on BINARY
                macro.write_text(re.sub(r"\bBINARY\(\d+\)", "BINARY", text), encoding="utf-8")
        (work / "profiles.yml").write_text(
            "sdg:\n  target: dev\n  outputs:\n    dev: {type: snowflake, account: fakesnow, user: fake, password: fake, host: 127.0.0.1, "
            f"port: {self.port}, protocol: http, database: {DATABASE}, schema: {SCHEMAS['staging']}, warehouse: W, role: SYSADMIN, threads: 1}}\n")

    def connect(self):
        import snowflake.connector

        for attempt in range(60):
            try:
                return snowflake.connector.connect(account="fakesnow", user="fake", password="fake", host="127.0.0.1", port=self.port,
                                                   protocol="http", database=DATABASE, login_timeout=5)
            except Exception:
                if attempt == 59:
                    raise
                time.sleep(0.3)

    def dbt(self, period: str, run_id: str, *args: str) -> None:
        out = subprocess.run(
            [dbt_executable(), "build", "--project-dir", str(self.project), "--profiles-dir", str(self.work), "--vars", f"{{period: '{period}', run_id: '{run_id}'}}",
             "--target-path", str(self.work / "target"), "--log-path", str(self.work), *args],
            capture_output=True, text=True, env={**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false"})
        if out.returncode:
            raise Stopped({"transform": out.stdout[-3000:]})

    def stop(self) -> None:
        self.process.terminate()
        self.process.wait(10)
