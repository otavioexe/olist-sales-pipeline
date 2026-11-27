"""Deterministic CSV exports of the three answers (committed under results/, R6).

Byte-identical across reruns: total ORDER BY in each query, numbers rounded to 2 decimals in
SQL (PostgreSQL round(): half away from zero), dates as ISO, UTF-8, '\n' line endings, and
no run/lineage columns.
"""

from __future__ import annotations

import csv
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg

from olist_pipeline.db import read_sql_file

QUERIES = (
    ("q1_sales_by_month_state", "queries/q1_sales_by_month_state.sql"),
    ("q2_top_categories_by_month", "queries/q2_top_categories_by_month.sql"),
    ("q3_payment_reconciliation", "queries/q3_payment_reconciliation.sql"),
)


def _fmt(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return f"{value:.2f}"
    if isinstance(value, datetime | date):
        return value.isoformat()
    return str(value)


def run_query(conn: psycopg.Connection, relative_sql: str) -> tuple[list[str], list[tuple]]:
    cur = conn.execute(read_sql_file(relative_sql))  # type: ignore[arg-type]
    header = [d.name for d in cur.description or []]
    return header, cur.fetchall()


def export_results(conn: psycopg.Connection, results_dir: Path) -> dict[str, int]:
    results_dir.mkdir(parents=True, exist_ok=True)
    written: dict[str, int] = {}
    for name, relative_sql in QUERIES:
        header, rows = run_query(conn, relative_sql)
        path = results_dir / f"{name}.csv"
        tmp = path.with_suffix(".csv.tmp")
        with tmp.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.writer(fh, lineterminator="\n")
            writer.writerow(header)
            writer.writerows([_fmt(v) for v in row] for row in rows)
        tmp.replace(path)
        written[name] = len(rows)
    return written
