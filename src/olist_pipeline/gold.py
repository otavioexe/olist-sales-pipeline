"""Gold: rebuild the business tables from silver (inside the run's Tx2, all-or-nothing)."""

from __future__ import annotations

import psycopg

from olist_pipeline.db import read_sql_file

GOLD_BUILDS = (
    ("gold.sales_by_month_state", "gold/build_sales_by_month_state.sql"),
    ("gold.top_categories_by_month", "gold/build_top_categories_by_month.sql"),
    ("gold.payment_reconciliation", "gold/build_payment_reconciliation.sql"),
)


def rebuild(conn: psycopg.Connection, run_id: int) -> dict[str, int]:
    """Full rebuild: at this volume it takes milliseconds and gold can never drift from silver."""
    counts: dict[str, int] = {}
    for table, path in GOLD_BUILDS:
        conn.execute(f"TRUNCATE {table}")
        cur = conn.execute(read_sql_file(path), {"run_id": run_id})  # type: ignore[arg-type]
        counts[table] = cur.rowcount
    return counts
