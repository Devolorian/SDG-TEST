"""Write made-up 202512_sample.zip and 202601_sample.zip, for checks where SDG's own files must not be published.

    python tests/make_sample_data.py <output folder>

Same tables, columns and number of rows, new keys and changes as SDG's files, so tests/emulator_run.py expects the same
result. The traps are here too: decimals lose their last zero in January, one order repeats a part and supplier,
12 lines are received before they are shipped, a name is not ASCII. The output is the same on every run.
"""
from __future__ import annotations

import csv
import io
import sys
import zipfile
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

NATIONS = ["Norland", "Sudmark", "Estia", "Westria", "Ostrava", "Veridia", "Calmar", "Dorne", "Lirien", "Tarsis", "Atlântica"]


def money(value: Decimal, month: int) -> str:
    text = f"{value:.2f}"
    return text if month == 0 else text.rstrip("0").ljust(text.index(".") + 2, "0")  # 10.50 -> 10.5, 10.00 -> 10.0


def tables(month: int) -> dict[str, list[dict]]:
    """month 0 is December (first load), 1 is January. January's snapshots add the new keys and change 11 rows."""
    customers, suppliers, parts = (20, 15, 40) if month == 0 else (22, 16, 43)
    nations = 10 + month
    changed = lambda key, *keys: month == 1 and key in keys  # noqa: E731
    price = {p: Decimal(10 + p) + Decimal(p * 7 % 100) / 100 + (5 if changed(p, 4, 8, 12) else 0) for p in range(1, parts + 1)}

    # Three suppliers per part; January also gives the new supplier 16 three older parts: 43 * 3 + 3 = 132 rows.
    supply = [(p, (p + i * 5) % 15 + 1) for p in price for i in range(3)] + ([(p, 16) for p in (1, 2, 3)] if month else [])
    out = {
        "region": [{"r_regionkey": r, "r_name": f"REGION {r}", "r_comment": ""} for r in range(4)],
        "nation": [{"n_nationkey": n, "n_name": NATIONS[n], "n_regionkey": n % 4, "n_comment": f"Made-up country {n}"} for n in range(nations)],
        "customer": [{
            "c_custkey": c, "c_name": f"Customer {c}", "c_address": f"{c} Test Street, Building {c % 3}", "c_nationkey": 10 if c > 20 else c % 10,
            "c_phone": f"{'999' if changed(c, 5, 10, 15) else '000'}-{c:04d}", "c_acctbal": money(Decimal(c * 100) + Decimal(c * 10 % 100) / 100, month),
            "c_mktsegment": "MOVED" if changed(c, 5, 10, 15) else "TEST", "c_comment": "Contains, a comma"} for c in range(1, customers + 1)],
        "supplier": [{
            "s_suppkey": s, "s_name": f"Supplier {s}", "s_address": f"{s} Test Road", "s_nationkey": s % 10, "s_phone": f"111-{s:04d}",
            "s_acctbal": money(Decimal(s * 50) + (1 if changed(s, 2, 9) else 0), month), "s_comment": ""} for s in range(1, suppliers + 1)],
        "part": [{
            "p_partkey": p, "p_name": f"Part {p}", "p_mfgr": "Maker 1", "p_brand": "Brand 1", "p_type": "TEST", "p_size": p % 50 + 1,
            "p_container": "BOX", "p_retailprice": money(price[p], month), "p_comment": ""} for p in price],
        "partsupp": [{
            "ps_partkey": p, "ps_suppkey": s, "ps_availqty": 100 + p + s + (1 if changed(i, 0, 30, 60) else 0),
            "ps_supplycost": money(Decimal(p) + Decimal(s) / 10, month), "ps_comment": ""} for i, (p, s) in enumerate(supply)],
        "orders": [], "lineitem": [],
    }
    for o in range(100 + 10 * month):
        order, ordered = 1000 * (month + 1) + o, date(2025 + month, 1 if month else 12, o % 28 + 1)
        total = Decimal(0)
        for line in range(1, 6):
            repeats = month == 1 and o == 7 and line == 2  # the same part and supplier as line 1
            part, supplier = supply[(o * 5 + (1 if repeats else line)) % len(supply)]
            quantity, discount, tax = Decimal(line + o % 4), Decimal(line) / 100, Decimal(o % 9) / 100
            extended = quantity * price[part]
            total += extended * (1 - discount) * (1 + tax)
            shipped = ordered + timedelta(days=5)
            early = month == 1 and o < 12 and line == 5
            out["lineitem"].append({
                "l_orderkey": order, "l_partkey": part, "l_suppkey": supplier, "l_linenumber": line, "l_quantity": money(quantity, month),
                "l_extendedprice": money(extended, month), "l_discount": money(discount, month), "l_tax": money(tax, month),
                "l_returnflag": "N", "l_linestatus": "O", "l_shipdate": shipped, "l_commitdate": shipped + timedelta(days=2),
                "l_receiptdate": shipped + timedelta(days=-1 if early else 4), "l_shipinstruct": "NONE", "l_shipmode": "TRUCK", "l_comment": ""})
        out["orders"].append({
            "o_orderkey": order, "o_custkey": o % customers + 1, "o_orderstatus": "O", "o_totalprice": money(total, month), "o_orderdate": ordered,
            "o_orderpriority": "3-MEDIUM", "o_clerk": f"Clerk {o % 5}", "o_shippriority": 0, "o_comment": ""})
    return out


def main(folder: Path) -> None:
    folder.mkdir(parents=True, exist_ok=True)
    for month, period in enumerate(["202512", "202601"]):
        with zipfile.ZipFile(folder / f"{period}_sample.zip", "w", zipfile.ZIP_DEFLATED) as archive:
            for name, rows in tables(month).items():
                text = io.StringIO()
                writer = csv.DictWriter(text, fieldnames=list(rows[0]), lineterminator="\n")
                writer.writeheader()
                writer.writerows(rows)
                archive.writestr(f"{name}.csv", text.getvalue().encode("utf-8"))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
