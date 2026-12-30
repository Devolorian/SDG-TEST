"""What the pipeline does with damaged files, failed runs and repeated runs.

    pytest tests/test_broken_data.py -n 4

Needs `fakesnow[server]`. The tests at the end also need dbt (DBT_EXECUTABLE or on PATH) with the packages installed.
Never touches a real Snowflake account.
"""
import shutil
import warnings
from collections import Counter
from decimal import Decimal

import pytest

fakesnow = pytest.importorskip("fakesnow")

import snowflake.connector  # noqa: E402
from broken_data import DEC, JAN, META, Files, Pipeline, Server, Stopped, dbt_executable, sample, typed_rows  # noqa: E402
from sdg_meta.loader import satellite_columns  # noqa: E402

pytestmark = pytest.mark.filterwarnings("ignore")


@pytest.fixture
def pipeline(tmp_path):
    with fakesnow.patch(), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        yield Pipeline(snowflake.connector.connect(database="SDG_DEV", schema="PUBLIC").cursor(), tmp_path)


def stopped(pipeline, files) -> dict[str, str]:
    """Deliver the files, expect the run to stop, and return what stopped it."""
    pipeline.deliver(files)
    with pytest.raises(Stopped) as err:
        pipeline.run(files.period)
    assert set(pipeline.status(files.period)) == {"FAILED"}
    return err.value.failures


def raw_rows(pipeline, table, period):
    return pipeline.query(f"SELECT COUNT(*) FROM SDG_DEV.RAW_TPCH.{table} WHERE _PERIOD = '{period}'")[0][0]


def replace_text(name, old, new):
    def change(f: Files):
        text = f.text(name)
        assert old in text
        f.raw[name] = text.replace(old, new).encode()
    return change


def cell(name, column, value, row=1):
    return lambda f: f.set(name, row, column, value)


def lines(name, edit):
    """Edit the file as a list of text lines."""
    def change(f: Files):
        f.raw[name] = ("\n".join(edit(f.text(name).splitlines())) + "\n").encode()
    return change


# ---------------------------------------------------------------- 1. files that must be stopped

@pytest.mark.parametrize("damage, step, reason", [
    pytest.param(lambda f: f.raw.update(customer=None), "start.unpack_archive", "does not contain: customer.csv", id="file_missing_in_archive"),
    pytest.param(lambda f: f.raw.update(customer=b""), "customer.check_file", "missing: c_custkey", id="empty_file"),
    pytest.param(replace_text("customer", "c_phone", "c_telephone"), "customer.check_file", "missing: c_phone; not described: c_telephone", id="column_renamed"),
    pytest.param(lambda f: [r.pop(4) for r in f["customer"]], "customer.check_file", "missing: c_phone", id="column_removed"),
    pytest.param(lambda f: [r.append("x") for r in f["customer"]], "customer.check_file", "not described: x", id="column_added"),
    pytest.param(lambda f: [r.insert(1, r.pop(2)) for r in f["customer"]], "customer.check_file", "order differs", id="columns_swapped"),
    pytest.param(replace_text("customer", ",", ";"), "customer.check_file", "missing: c_custkey", id="other_delimiter"),
    pytest.param(lambda f: f.raw.update(customer=f.text("customer").replace("1,", "1,\u00e2", 1).encode("cp1252")), "customer.check_file", "UnicodeDecodeError", id="not_utf8"),
    pytest.param(lines("customer", lambda t: t[:1]), "customer.gate", "file_has_rows", id="header_only"),
    pytest.param(lambda f: f["customer"].append(f["customer"][1]), "customer.gate", "primary_key_unique", id="row_repeated"),
    pytest.param(lambda f: f["customer"].append([f["customer"][1][0] + ".0", *f["customer"][1][1:]]), "customer.gate", "primary_key_unique", id="same_key_written_differently"),
    pytest.param(cell("customer", "c_custkey", ""), "customer.gate", "required_values", id="key_empty"),
    pytest.param(cell("part", "p_retailprice", "  "), "part.gate", "required_values", id="price_blank"),
    pytest.param(cell("part", "p_retailprice", "n/a"), "part.gate", "values_match_types", id="text_in_number"),
    pytest.param(cell("part", "p_retailprice", "478,76"), "part.gate", "values_match_types", id="decimal_comma"),
    pytest.param(cell("part", "p_retailprice", "478.765"), "part.gate", "values_match_types", id="too_many_decimals"),
    pytest.param(cell("orders", "o_orderdate", "2026-02-30"), "orders.gate", "values_match_types", id="date_does_not_exist"),
    pytest.param(cell("orders", "o_orderdate", "15/01/2026"), "orders.gate", "values_match_types", id="other_date_format"),
    pytest.param(cell("customer", "c_nationkey", "999"), "customer.gate", "nation_exists", id="unknown_country"),
    pytest.param(cell("orders", "o_custkey", "999"), "orders.gate", "customer_exists", id="unknown_customer"),
    pytest.param(cell("lineitem", "l_suppkey", "999"), "lineitem.gate", "part_supplier_exists", id="unknown_supplier"),
    pytest.param(lambda f: f["orders"].pop(), "lineitem.gate", "order_exists", id="orders_file_cut_short"),
])
def test_damaged_file_stops_the_run(pipeline, damage, step, reason):
    files = sample(JAN)
    damage(files)
    failures = stopped(pipeline, files)
    assert step in failures, failures
    assert reason in failures[step]


def test_quote_never_closed_stops_the_run(pipeline):
    files = sample(JAN)
    text = files.text("customer").splitlines()
    first, rest = text[-1].split(",", 1)
    files.raw["customer"] = "\n".join([*text[:-1], f'{first},"{rest}']).encode()
    assert "not a valid CSV" in stopped(pipeline, files)["customer.check_file"]


def test_archive_missing_or_cut_short(pipeline):
    with pytest.raises(Stopped, match="not found"):
        pipeline.run(JAN)
    pipeline.deliver(sample(JAN))
    archive = pipeline.landing / f"{JAN}_sample.zip"
    archive.write_bytes(archive.read_bytes()[:-100])
    with pytest.raises(Stopped, match="BadZipFile"):
        pipeline.run(JAN)


@pytest.mark.parametrize("damage", [
    pytest.param(lambda t: [*t[:-1], t[-1] + ", second part"], id="unquoted_comma_adds_a_field"),
    pytest.param(lambda t: [*t[:-1], t[-1].rsplit(",", 1)[0]], id="last_field_missing"),
    pytest.param(lambda t: [*t[:2], "", *t[2:]], id="blank_line"),
])
def test_row_with_wrong_number_of_fields(pipeline, damage):
    """Snowflake loads such rows without an error when COPY has a SELECT, and quietly loses the extra text."""
    files = sample(JAN)
    lines("region", damage)(files)
    failures = stopped(pipeline, files)
    assert "region.check_file" in failures and "line" in failures["region.check_file"], failures


def test_archive_with_another_months_data(pipeline):
    """December's files delivered under January's name: without a check the run succeeds and January is simply missing."""
    pipeline.deliver(sample(DEC))
    pipeline.run(DEC)
    wrong = sample(DEC)
    wrong.period = JAN
    assert "order_date_in_period" in stopped(pipeline, wrong)["orders.gate"]


def test_lineitem_file_cut_short(pipeline):
    files = sample(JAN)
    last_order = files["lineitem"][-1][0]
    files.tables["lineitem"] = [r for r in files["lineitem"] if r[0] != last_order]
    assert "order_has_lines" in stopped(pipeline, files)["lineitem.gate"]


# ---------------------------------------------------------------- 2. unusual but correct files, and warnings

def test_harmless_differences_are_accepted(pipeline):
    files = sample(JAN)
    files.set("region", 1, "r_comment", 'It\'s "quoted", with a comma\nand a second line, São Paulo')
    comment = files.get("region", 1, "r_comment")
    header, rest = files.text("region").split("\n", 1)
    files.raw["region"] = f"\ufeff{header.upper()}\n{rest}".encode()
    files.raw["nation"] = files.text("nation").replace("\n", "\r\n").encode()
    files.set("part", 1, "p_retailprice", " 100.5000 ")
    pipeline.deliver(files)
    pipeline.run(JAN)
    assert pipeline.query("SELECT R_COMMENT FROM SDG_DEV.RAW_TPCH.REGION ORDER BY _ROW_NUMBER LIMIT 1")[0][0] == comment


def test_warnings_are_recorded_and_do_not_stop_the_run(pipeline):
    pipeline.deliver(sample(DEC))
    pipeline.run(DEC)
    files = sample(JAN)
    before = sum(r[12] < r[10] for r in files["lineitem"][1:])
    files.set("lineitem", 1, "l_shipdate", "2026-01-31")
    files.set("lineitem", 1, "l_receiptdate", "2026-01-01")
    unused = {r[0] for r in files["part"][1:]} - {r[1] for r in files["lineitem"][1:]}
    for name in ("part", "partsupp"):  # a part nobody ordered disappears from the catalogue
        files.tables[name] = [r for r in files[name] if r[0] != min(unused, default=None)]
    gone = len(typed_rows(sample(DEC), "part").keys() - typed_rows(files, "part").keys())
    pipeline.deliver(files)
    pipeline.run(JAN)
    found = pipeline.findings()
    assert found["lineitem.received_after_shipped"] in (before, before + 1)
    assert found.get("part.keys_missing_since_previous_period", 0) == gone
    assert pipeline.status(JAN) == ["SUCCESS"]


# ---------------------------------------------------------------- 3. failed, repeated and out-of-order runs

def test_all_broken_tables_are_reported_in_one_run(pipeline):
    files = sample(JAN)
    files.set("part", 1, "p_retailprice", "n/a")
    files.set("orders", 1, "o_clerk", "")
    files["nation"][0][1] = "country"
    assert stopped(pipeline, files).keys() == {"part.gate", "orders.gate", "nation.check_file"}


def test_connection_lost_during_load_keeps_the_loaded_rows(pipeline):
    """The period is replaced in one transaction: a crash after DELETE must not leave the table empty."""
    files = sample(JAN)
    pipeline.deliver(files)
    pipeline.run(JAN)
    pipeline.crash_in_load = "customer"
    with pytest.raises(Stopped, match="customer.load"):
        pipeline.run(JAN)
    assert raw_rows(pipeline, "CUSTOMER", JAN) == len(files["customer"]) - 1
    pipeline.crash_in_load = None
    pipeline.run(JAN)
    for name in files.tables:
        assert raw_rows(pipeline, name.upper(), JAN) == len(files[name]) - 1
    assert pipeline.status(JAN) == ["SUCCESS", "FAILED", "SUCCESS"]


def test_corrected_file_after_a_failed_run(pipeline):
    files = sample(JAN)
    files["customer"].append(files["customer"][1])
    assert "customer.gate" in stopped(pipeline, files)
    pipeline.deliver(sample(JAN))
    pipeline.run(JAN)
    assert raw_rows(pipeline, "CUSTOMER", JAN) == len(sample(JAN)["customer"]) - 1
    assert pipeline.findings().keys() <= {"lineitem.received_after_shipped"}


def test_run_that_failed_before_the_vault_does_not_count_as_loaded(pipeline):
    pipeline.deliver(sample(DEC))
    pipeline.run(DEC)
    broken = sample(JAN)
    broken.set("customer", 1, "c_nationkey", "999")
    stopped(pipeline, broken)
    with pytest.raises(Stopped, match="guard_period_order"):
        pipeline.run("202602")
    assert pipeline.query("SELECT STATUS, LOADED_AT FROM SDG_DEV.CONTROL.PIPELINE_RUN WHERE PERIOD = '202601'") == [("FAILED", None)]
    assert pipeline.status("202602") == []  # a refused period is not recorded
    pipeline.run(DEC)  # January has not reached the vault, so December is still the latest month there
    pipeline.deliver(sample(JAN))
    pipeline.run(JAN)
    assert pipeline.status(JAN) == ["FAILED", "SUCCESS"]


def test_control_table_from_an_older_version_gets_the_new_column(pipeline):
    pipeline.deliver(sample(DEC))
    pipeline.run(DEC)
    pipeline.query("ALTER TABLE SDG_DEV.CONTROL.PIPELINE_RUN DROP COLUMN LOADED_AT")
    pipeline.deliver(sample(JAN))
    pipeline.run(JAN)
    assert pipeline.status(DEC) + pipeline.status(JAN) == ["SUCCESS", "SUCCESS"]
    with pytest.raises(Stopped, match="guard_period_order"):
        pipeline.run(DEC)


def test_older_period_after_a_newer_one_is_refused(pipeline):
    for period in (DEC, JAN):
        pipeline.deliver(sample(period))
    pipeline.run(JAN)
    with pytest.raises(Stopped, match="guard_period_order"):
        pipeline.run(DEC)


def test_month_cannot_be_skipped(pipeline):
    pipeline.deliver(sample(DEC))
    pipeline.run(DEC)
    with pytest.raises(Stopped, match="guard_period_order"):
        pipeline.run("202602")


def test_next_month_waits_until_the_previous_one_is_finished(pipeline):
    pipeline.deliver(sample(DEC))
    pipeline.run(DEC, transform=False)  # data loaded, vault not built
    assert pipeline.status(DEC) == ["FAILED"]
    pipeline.deliver(sample(JAN))
    with pytest.raises(Stopped, match="guard_period_order"):
        pipeline.run(JAN)
    pipeline.run(DEC)
    pipeline.run(JAN)


# ---------------------------------------------------------------- 4. the Data Vault after a failure (needs dbt)

needs_dbt = pytest.mark.skipif(not dbt_executable(), reason="dbt or its packages are not installed")


@pytest.fixture
def vault(tmp_path):
    server = Server(tmp_path)
    try:
        landing = tmp_path / "landing"
        landing.mkdir()
        p = Pipeline(server.connect().cursor(), landing, server.dbt)
        p.server = server
        yield p
    finally:
        server.stop()
        shutil.rmtree(server.project, ignore_errors=True)


def vault_counts(pipeline):
    tables = pipeline.query("SELECT TABLE_SCHEMA, TABLE_NAME FROM SDG_DEV.INFORMATION_SCHEMA.TABLES "
                            "WHERE TABLE_SCHEMA = 'RAW_VAULT' OR TABLE_SCHEMA = 'PERSONAL_DATA' AND TABLE_NAME LIKE 'SAT%'")
    return {t: pipeline.query(f"SELECT COUNT(*) FROM SDG_DEV.{s}.{t}")[0][0] for s, t in tables}


def expected_satellites(*deliveries):
    """Versions per satellite: a row counts when it is new or differs from the key's previous version."""
    out = {}
    for name, entity in META.entities.items():
        names = [c["name"] for c in entity["columns"]]
        for sat, spec in entity["vault"]["satellites"].items():
            held = [names.index(c) for c in satellite_columns(entity, spec)]
            seen, versions = {}, 0
            for files in deliveries:
                rows = {k: [v[i] for i in held] for k, v in typed_rows(files, name).items()}
                versions += sum(seen.get(k) != v for k, v in rows.items())
                seen |= rows
            out[f"SAT_{sat.upper()}"] = versions
    return out


def satellites(pipeline):
    return {t: n for t, n in vault_counts(pipeline).items() if t.startswith("SAT_")}


@needs_dbt
def test_failed_checks_leave_the_vault_unchanged(vault):
    dec, jan = sample(DEC), sample(JAN)
    vault.deliver(dec)
    vault.run(DEC)
    before = vault_counts(vault)
    broken = sample(JAN)
    broken.set("customer", 1, "c_nationkey", "999")
    assert "customer.gate" in stopped(vault, broken)
    assert vault_counts(vault) == before
    vault.deliver(jan)
    vault.run(JAN)
    assert satellites(vault) == expected_satellites(dec, jan)


@needs_dbt
def test_transform_interrupted_halfway_then_repeated(vault):
    dec, jan = sample(DEC), sample(JAN)
    vault.deliver(dec)
    vault.run(DEC)
    vault.deliver(jan)

    def dies_after_customer(period, run_id):
        vault.server.dbt(period, run_id, "--select", "+hub_customer", "+sat_customer", "+sat_customer_personal")
        raise Stopped({"transform": "worker killed"})

    vault.dbt = dies_after_customer
    with pytest.raises(Stopped, match="worker killed"):
        vault.run(JAN)
    assert vault.status(JAN) == ["FAILED"]
    for refused in (DEC, "202602"):  # the vault may hold a part of January already
        with pytest.raises(Stopped, match="guard_period_order"):
            vault.run(refused)
    vault.dbt = vault.server.dbt
    vault.run(JAN)
    assert satellites(vault) == expected_satellites(dec, jan)


@needs_dbt
def test_wrong_line_price_stops_after_the_mart_and_is_repaired(vault):
    """The checks on RAW cannot see it, but the lines no longer add up to the order's total."""
    dec, wrong = sample(DEC), sample(DEC)
    wrong.set("lineitem", 1, "l_extendedprice", "1.00")
    assert "sales_match_order_totals" in stopped(vault, wrong)["transform"]
    assert vault.status(DEC) == ["FAILED"]
    vault.deliver(sample(JAN))
    with pytest.raises(Stopped, match="guard_period_order"):
        vault.run(JAN)
    vault.deliver(dec)
    vault.run(DEC)
    assert satellites(vault) == expected_satellites(wrong, dec)
    lines = vault.query("SELECT COUNT(*) FROM SDG_DEV.MART.FACT_SALES")
    assert lines == [(len(dec["lineitem"]) - 1,)]


@needs_dbt
def test_wrong_value_loaded_then_corrected_file_for_the_same_month(vault):
    """No check can see a wrong but well-formed value. The corrected file adds a version; the mart shows the corrected one."""
    dec, jan, wrong = sample(DEC), sample(JAN), sample(JAN)
    key = jan.get("customer", 1, "c_custkey")
    wrong.set("customer", 1, "c_mktsegment", jan.get("customer", 1, "c_mktsegment").lower())
    for files in (dec, wrong, jan):
        vault.deliver(files)
        vault.run(files.period)
    assert satellites(vault) == expected_satellites(dec, wrong, jan)
    current = vault.query(f"SELECT MARKET_SEGMENT FROM SDG_DEV.MART.DIM_CUSTOMER WHERE CUSTOMER_KEY = {key} AND IS_CURRENT")
    assert current == [(jan.get("customer", 1, "c_mktsegment"),)]
    overlaps = vault.query("SELECT COUNT(*) FROM (SELECT CUSTOMER_KEY FROM SDG_DEV.MART.DIM_CUSTOMER WHERE IS_CURRENT "
                           "GROUP BY 1 HAVING COUNT(*) > 1)")
    assert overlaps == [(0,)]
    touched = vault.query("SELECT CUSTOMER_KEY, VALID_FROM = '2026-01-01', CREATED_AT < UPDATED_AT FROM SDG_DEV.MART.DIM_CUSTOMER WHERE RUN_ID = 'run_3'")
    assert touched == [(int(key), True, True)]  # the correction changed this one row and kept its CREATED_AT


@needs_dbt
def test_one_load_time_per_run_whatever_file_comes_first(vault):
    """Files load in parallel. The vault must not show which one was first, and a corrected file must count as later."""
    dec = sample(DEC)
    vault.load_order.reverse()
    vault.deliver(dec)
    vault.run(DEC)

    def times(table):
        return [t for (t,) in vault.query(f"SELECT DISTINCT LOAD_DATETIME FROM SDG_DEV.RAW_VAULT.{table} ORDER BY 1")]

    run_time = "SELECT LOADED_AT FROM SDG_DEV.CONTROL.PIPELINE_RUN WHERE RUN_ID = 'run_1'"
    first = vault.query(run_time)[0][0]
    tables = [t for (t,) in vault.query("SELECT TABLE_NAME FROM SDG_DEV.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'RAW_VAULT'") if t != "REF_SOURCE"]
    assert {t: times(t) for t in tables} == {t: [first] for t in tables}
    # At equal times AutomateDV takes the first RECORD_SOURCE in the alphabet among the files that have the key.
    for hub in {h for e in META.entities.values() for h in e["vault"]["hubs"]}:
        columns = {n: e["vault"]["hubs"][hub] for n, e in META.entities.items() if hub in e["vault"]["hubs"]}
        expected = {}
        for name in sorted(columns, reverse=True):
            held = [dec[name][0].index(c) for c in columns[name]]
            expected |= {tuple(int(r[i]) for i in held): f"TPCH.{name.upper()}" for r in dec[name][1:]}
        found = vault.query(f"SELECT RECORD_SOURCE, COUNT(*) FROM SDG_DEV.RAW_VAULT.HUB_{hub} GROUP BY 1")
        assert dict(found) == Counter(expected.values()), hub

    # The load task of one table is cleared in Airflow after its file was corrected: same run, but a later time.
    dec.set("region", 1, "r_comment", "corrected")
    (vault.landing / DEC / "region.csv").write_text(dec.text("region"), encoding="utf-8")
    for step in ("region/load.sql", "mark_loaded.sql"):
        vault._sql(step, DEC, "run_1")
    vault.dbt(DEC, "run_1")
    second = vault.query(run_time)[0][0]
    assert second > first
    assert times("SAT_REGION") == [first, second]
    assert times("HUB_REGION") == times("SAT_NATION") == [first]


@needs_dbt
def test_same_customer_number_in_a_second_source_does_not_double_sales(vault):
    dec = sample(DEC)
    vault.deliver(dec)
    vault.run(DEC)
    # The hub as it looks once another system has delivered customers with the same numbers.
    vault.query("INSERT INTO SDG_DEV.RAW_VAULT.HUB_CUSTOMER (HK_CUSTOMER, SOURCE_KEY, CUSTOMER_KEY, LOAD_DATETIME, RECORD_SOURCE) "
                "SELECT MD5_BINARY('CRM' || CUSTOMER_KEY), 'CRM', CUSTOMER_KEY, LOAD_DATETIME, 'CRM.CUSTOMER' FROM SDG_DEV.RAW_VAULT.HUB_CUSTOMER")
    vault.server.dbt(DEC, "run_2", "--select", "bridge_order_line", "fact_sales")
    assert vault.query("SELECT COUNT(*) FROM SDG_DEV.MART.FACT_SALES") == [(len(dec["lineitem"]) - 1,)]


@needs_dbt
def test_personal_data_of_one_customer_can_be_erased(vault):
    """RAW and the personal satellite are the only tables to clean. The source stops sending the values, or they would come back."""
    dec, jan = sample(DEC), sample(JAN)
    key, name = dec.get("customer", 1, "c_custkey"), dec.get("customer", 1, "c_name")
    row = next(i for i, r in enumerate(jan["customer"]) if r[0] == key)
    for column in ("c_name", "c_address", "c_phone", "c_comment"):
        jan.set("customer", row, column, "ERASED")
    vault.deliver(dec)
    vault.run(DEC)
    sales = "SELECT COUNT(*), SUM(NET_AMOUNT) FROM SDG_DEV.MART.FACT_SALES WHERE ORDER_DATE < '2026-01-01'"
    before = vault.query(sales)
    vault.query(f"UPDATE SDG_DEV.RAW_TPCH.CUSTOMER SET C_NAME = NULL, C_ADDRESS = NULL, C_PHONE = NULL, C_COMMENT = NULL WHERE C_CUSTKEY = '{key}'")
    vault.query("DELETE FROM SDG_DEV.PERSONAL_DATA.SAT_CUSTOMER_PERSONAL WHERE HK_CUSTOMER IN "
                f"(SELECT HK_CUSTOMER FROM SDG_DEV.RAW_VAULT.HUB_CUSTOMER WHERE CUSTOMER_KEY = {key})")
    vault.deliver(jan)
    vault.run(JAN)
    personal = f"SELECT CUSTOMER_NAME, PHONE FROM SDG_DEV.PERSONAL_DATA.DIM_CUSTOMER_PERSONAL WHERE CUSTOMER_KEY = {key}"
    assert vault.query(personal) == [("ERASED", "ERASED")]
    assert vault.query(f"SELECT COUNT(*) FROM SDG_DEV.RAW_TPCH.CUSTOMER WHERE C_NAME = '{name}'") == [(0,)]
    assert vault.query(sales) == before
    assert vault.query(f"SELECT MIN(VALID_FROM) = '2025-12-01' FROM SDG_DEV.MART.DIM_CUSTOMER WHERE CUSTOMER_KEY = {key}") == [(True,)]


@needs_dbt
def test_bridges_follow_a_moved_customer_country_and_order(vault):
    """The old link rows stay in the vault, so the bridges must pick the ones that count in each month."""
    dec, jan = sample(DEC), sample(JAN)

    def other(files, table, column, current):
        return next(v for v in (r[files[table][0].index(column)] for r in files[table][1:]) if v != current)

    jan.set("customer", 1, "c_nationkey", other(jan, "nation", "n_nationkey", jan.get("customer", 1, "c_nationkey")))
    country = jan.get("customer", 2, "c_nationkey")
    row = next(i for i in range(1, len(jan["nation"])) if jan.get("nation", i, "n_nationkey") == country)
    jan.set("nation", row, "n_regionkey", other(jan, "region", "r_regionkey", jan.get("nation", row, "n_regionkey")))
    for files in (dec, jan):
        vault.deliver(files)
        vault.run(files.period)
    jan.set("orders", 1, "o_custkey", other(jan, "customer", "c_custkey", jan.get("orders", 1, "o_custkey")))
    vault.deliver(jan)
    vault.run(JAN)

    def column(files, table, key, value):
        header = files[table][0]
        return {int(r[header.index(key)]): int(r[header.index(value)]) for r in files[table][1:]}

    for entity, prefix in (("customer", "c"), ("supplier", "s")):
        expected, nations = set(), {}
        for month, files in ((12, dec), (1, jan)):
            region = column(files, "nation", "n_nationkey", "n_regionkey")
            nations |= column(files, entity, f"{prefix}_{'custkey' if prefix == 'c' else 'suppkey'}", f"{prefix}_nationkey")
            expected |= {(month, key, nation, region[nation]) for key, nation in nations.items()}
        found = vault.query(
            f"SELECT MONTH(b.AS_OF_DATE), h.{entity}_KEY, n.NATION_KEY, r.REGION_KEY FROM SDG_DEV.BUSINESS_VAULT.BRIDGE_{entity}_REGION b "
            f"JOIN SDG_DEV.RAW_VAULT.HUB_{entity} h ON h.HK_{entity} = b.HK_{entity} "
            "JOIN SDG_DEV.RAW_VAULT.HUB_NATION n ON n.HK_NATION = b.HK_NATION JOIN SDG_DEV.RAW_VAULT.HUB_REGION r ON r.HK_REGION = b.HK_REGION")
        assert sorted(tuple(map(int, r)) for r in found) == sorted(expected)

    customers = column(dec, "orders", "o_orderkey", "o_custkey") | column(jan, "orders", "o_orderkey", "o_custkey")
    lines = [(int(r[0]), customers[int(r[0])]) for files in (dec, jan) for r in files["lineitem"][1:]]  # l_orderkey is the first column
    found = vault.query("SELECT ORDER_KEY, CUSTOMER_KEY FROM SDG_DEV.BUSINESS_VAULT.BRIDGE_ORDER_LINE")
    assert sorted(tuple(map(int, r)) for r in found) == sorted(lines)
    assert vault.query("SELECT COUNT(*) FROM SDG_DEV.RAW_VAULT.LINK_ORDER_CUSTOMER") == [(len(customers) + 1,)]  # both link rows are there


@needs_dbt
def test_incremental_tables_equal_a_full_rebuild(vault, monkeypatch):
    """Only the loaded month is calculated. After normal loads, late changes, corrections and a repeat, a full rebuild must change nothing.

    The rebuild compares each mart row with the row before it, so equal rows keep CREATED_AT, UPDATED_AT and RUN_ID too.
    """
    tables = [("BUSINESS_VAULT", t) for t in ("PIT_CUSTOMER", "PIT_SUPPLIER", "PIT_PART", "PIT_PART_SUPPLIER", "PIT_NATION", "BSAT_ORDER_LINE",
                                              "BRIDGE_ORDER_LINE", "BRIDGE_CUSTOMER_REGION", "BRIDGE_SUPPLIER_REGION")]
    tables += [("MART", "FACT_SALES"), ("MART", "FACT_INVENTORY")]

    def content():
        return {t: sorted(vault.query(f"SELECT * FROM SDG_DEV.{s}.{t}"), key=repr) for s, t in tables}

    def load(files):
        vault.deliver(files)
        vault.run(files.period)
        found = content()
        vault.server.dbt(files.period, "rebuild", "--full-refresh", "--exclude-resource-type", "test", "--select", *(t.lower() for _, t in tables))
        rebuilt = content()
        for name in found:
            assert found[name] == rebuilt[name], f"{files.period}: {name}"
        return found

    dec, jan, fixed = sample(DEC), sample(JAN), sample(JAN)
    load(dec)
    # The gate refuses such orders today (order_date_in_period). The calculation must not depend on that rule, so it is switched off here.
    run_sql = vault._sql
    monkeypatch.setattr(vault, "_sql", lambda name, *args: [True] if name == "orders/gate.sql" else run_sql(name, *args))
    # January also delivers two December orders again: one moves to another customer, the other has a line for another part and supplier.
    moved, kept = list(dec["orders"][1]), dec["orders"][2]
    customer = dec["orders"][0].index("o_custkey")
    moved[customer] = next(r[0] for r in dec["customer"][1:] if r[0] != moved[customer])
    late_lines = [list(r) for r in dec["lineitem"][1:] if r[0] in (moved[0], kept[0])]
    changed_line = next(r for r in late_lines if r[0] == kept[0])
    pairs = {(r[1], r[2]) for r in late_lines}
    changed_line[1:3] = next(r[:2] for r in dec["partsupp"][1:] if (r[0], r[1]) not in pairs)
    for files in (jan, fixed):
        files.tables["orders"] = files["orders"] + [moved, kept]
        files.tables["lineitem"] = files["lineitem"] + late_lines
    before = load(jan)
    # A corrected January: another version of a customer, a part and a stock row, while the orders that use them stay as they were.
    order = jan["orders"][1]
    line = next(r for r in jan["lineitem"][1:] if r[0] == order[0])
    row = {name: next(i for i, r in enumerate(fixed[name]) if r[0] == key) for name, key in (("customer", order[1]), ("part", line[1]))}
    stock = next(i for i, r in enumerate(fixed["partsupp"]) if r[:2] == line[1:3])
    fixed.set("customer", row["customer"], "c_acctbal", "1234.56")
    fixed.set("part", row["part"], "p_comment" if "p_comment" in fixed["part"][0] else "p_name", "corrected")
    fixed.set("partsupp", stock, "ps_supplycost", "77.77")
    after = load(fixed)
    assert after["FACT_SALES"] != before["FACT_SALES"] and after["FACT_INVENTORY"] != before["FACT_INVENTORY"]
    assert load(fixed) == after  # the same month once more changes nothing


@needs_dbt
def test_corrected_file_drops_and_moves_lines(vault):
    """The vault only gains rows, so the mart must follow the last file of the month: dropped orders and lines go, moved lines move back."""
    dec, jan, fixed = sample(DEC), sample(JAN), sample(JAN)
    header = jan["lineitem"][0]
    order_key, line_key, part, supplier = (header.index(c) for c in ("l_orderkey", "l_linenumber", "l_partkey", "l_suppkey"))

    def in_file(*deliveries):
        return sorted(tuple(int(r[i]) for i in (order_key, line_key, part, supplier)) for f in deliveries for r in f["lineitem"][1:])

    def in_mart():
        return sorted(tuple(map(int, r)) for r in vault.query(
            "SELECT f.ORDER_KEY, f.LINE_NUMBER, p.PART_KEY, s.SUPPLIER_KEY FROM SDG_DEV.MART.FACT_SALES f "
            "JOIN SDG_DEV.MART.DIM_PART p ON p.PART_SK = f.PART_SK JOIN SDG_DEV.MART.DIM_SUPPLIER s ON s.SUPPLIER_SK = f.SUPPLIER_SK"))

    def tables():
        return {t: sorted(vault.query(f"SELECT * FROM SDG_DEV.{t}"), key=repr)
                for t in ("BUSINESS_VAULT.BSAT_ORDER_LINE", "BUSINESS_VAULT.BRIDGE_ORDER_LINE", "MART.FACT_SALES")}

    def load(files):
        vault.deliver(files)
        vault.run(files.period)
        assert in_mart() == (in_file(files) if files is dec else in_file(dec, files))

    def warned(count):
        """The test only warns, so it is asked to fail here to read what it found."""
        try:
            vault.server.dbt(JAN, "warning", "--warn-error", "--select", "lines_dropped_by_corrected_file")
            return count == 0
        except Stopped as err:
            return f"Got {count} result" in str(err)

    # The corrected file: one order gone, another order one line shorter with its total adjusted, a line of a third order moved.
    sizes = {}
    for r in jan["lineitem"][1:]:
        sizes.setdefault(r[order_key], []).append(r)
    gone, shorter, moved = [k for k, rows in sizes.items() if len(rows) > 1][:3]
    fixed.tables["orders"] = [r for r in fixed["orders"] if r[0] != gone]
    last_line = sizes[shorter][-1][line_key]
    fixed.tables["lineitem"] = [r for r in fixed["lineitem"] if r[order_key] != gone and (r[order_key], r[line_key]) != (shorter, last_line)]
    total = sum(Decimal(r[5]) * (1 - Decimal(r[6])) * (1 + Decimal(r[7])) for r in sizes[shorter][:-1])
    fixed.set("orders", next(i for i, r in enumerate(fixed["orders"]) if r[0] == shorter), "o_totalprice", str(round(total, 2)))
    line = next(r for r in fixed["lineitem"] if r[order_key] == moved)
    used = {(r[part], r[supplier]) for r in sizes[moved]}
    line[part], line[supplier] = next(r[:2] for r in fixed["partsupp"][1:] if (r[0], r[1]) not in used)

    load(dec)
    load(jan)
    before = tables()
    assert warned(0)
    load(fixed)
    after = tables()
    assert warned(len(sizes[gone]) + 1)
    run_ids = vault.query("SELECT ORDER_KEY, LINE_NUMBER, CREATED_AT < UPDATED_AT FROM SDG_DEV.MART.FACT_SALES WHERE RUN_ID = 'run_3'")
    assert [tuple(map(int, r)) for r in run_ids] == [(int(moved), int(line[line_key]), 1)]  # the other lines were not touched
    load(fixed)
    assert tables() == after  # a plain repeat changes nothing, technical columns included
    vault.server.dbt(JAN, "rebuild", "--full-refresh", "--select", "bsat_order_line", "bridge_order_line", "fact_sales", "--exclude-resource-type", "test")
    assert tables() == after

    load(jan)  # the first file was right after all: no satellite gets a new line row, yet everything is back
    restored = tables()
    for name in ("BUSINESS_VAULT.BSAT_ORDER_LINE", "BUSINESS_VAULT.BRIDGE_ORDER_LINE"):
        assert restored[name] == before[name]
    assert warned(0)
    assert vault.status(JAN) == ["SUCCESS"] * 4  # so the next month is not refused


@needs_dbt
def test_stock_position_missing_from_a_file_is_not_counted_that_month(vault):
    """December has two more positions that January's file leaves out and February's brings back, one unchanged and one with a new quantity."""
    dec, jan, feb = sample(DEC), sample(JAN), sample(JAN)
    feb.period = "202602"
    for name, column in (("orders", "o_orderkey"), ("lineitem", "l_orderkey")):  # January's orders under new numbers
        for i in range(1, len(feb[name])):
            feb.set(name, i, column, str(int(feb.get(name, i, column)) + 1_000_000))
    for i in range(1, len(feb["orders"])):
        feb.set("orders", i, "o_orderdate", "2026-02-10")
    paired = {tuple(r[:2]) for f in (dec, jan) for r in f["partsupp"][1:]}
    free = [(p[0], s[0]) for p in dec["part"][1:] for s in dec["supplier"][1:] if (p[0], s[0]) not in paired][:2]  # no order line needs them
    extra = [[*pair, "10", "5.50", "made up"] for pair in free]
    dec["partsupp"].extend(extra)
    feb["partsupp"].extend([extra[0], [*free[1], "17", "5.50", "made up"]])
    without, complete = list(jan["partsupp"]), jan["partsupp"] + extra

    def stock():
        return sorted(tuple(map(int, r)) for r in vault.query(
            "SELECT YEAR(f.SNAPSHOT_DATE) * 100 + MONTH(f.SNAPSHOT_DATE), p.PART_KEY, s.SUPPLIER_KEY, f.AVAILABLE_QUANTITY FROM SDG_DEV.MART.FACT_INVENTORY f "
            "JOIN SDG_DEV.MART.DIM_PART p ON p.PART_SK = f.PART_SK JOIN SDG_DEV.MART.DIM_SUPPLIER s ON s.SUPPLIER_SK = f.SUPPLIER_SK"))

    def load(files, *months):
        """Load one month. The fact must equal the files of all months so far."""
        vault.deliver(files)
        vault.run(files.period)
        expected = sorted((int(f.period), *(int(f.get("partsupp", i, c)) for c in ("ps_partkey", "ps_suppkey", "ps_availqty")))
                          for f in months for i in range(1, len(f["partsupp"])))
        assert stock() == expected

    load(dec, dec)
    load(jan, dec, jan)
    assert vault.findings()["partsupp.keys_missing_since_previous_period"] == 2  # still reported
    for rows in (complete, without):  # January corrected twice: the positions return, then are left out again
        jan.tables["partsupp"] = rows
        load(jan, dec, jan)
    load(feb, dec, jan, feb)
    calculated = stock()
    vault.server.dbt(feb.period, "rebuild", "--full-refresh", "--exclude-resource-type", "test", "--select", "fact_inventory")
    assert stock() == calculated
