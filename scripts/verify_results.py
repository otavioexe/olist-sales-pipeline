"""Independent cross-check of results/ against the raw CSVs (no PostgreSQL, no pipeline code).

Usage:  poetry run python scripts/verify_results.py data/raw results

Recomputes Q1, Q2 and Q3 from the original files with polars - a different engine and
an independent implementation of the business rules - and compares them row by row with the
committed exports. Any difference is printed and the script exits non-zero.
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

D = pl.Decimal(18, 2)


def load(raw: Path, name: str) -> pl.DataFrame:
    return pl.read_csv(raw / f"olist_{name}_dataset.csv", infer_schema=False)


def compare(name: str, expected: pl.DataFrame, path: Path) -> bool:
    actual = pl.read_csv(path, infer_schema=False)
    expected = expected.select(actual.columns).cast(pl.String)
    if actual.equals(expected):
        print(f"OK    {name}: {actual.height} rows identical")
        return True
    print(f"DIFF  {name}: expected {expected.height} rows, got {actual.height}")
    print(expected.join(actual, on=actual.columns, how="anti").head(5))
    print(actual.join(expected, on=actual.columns, how="anti").head(5))
    return False


def main(raw: Path, results: Path) -> int:
    orders, items = load(raw, "orders"), load(raw, "order_items")
    pays, customers, products = (
        load(raw, "order_payments"),
        load(raw, "customers"),
        load(raw, "products"),
    )
    items = items.with_columns(pl.col("price").cast(D), pl.col("freight_value").cast(D))
    pays = pays.with_columns(pl.col("payment_value").cast(D))
    delivered = orders.filter(pl.col("order_status") == "delivered").with_columns(
        pl.col("order_purchase_timestamp").str.slice(0, 7).add("-01").alias("purchase_month")
    )

    # Q1 - per-order item sums first, then month x state
    order_sales = items.group_by("order_id").agg(pl.col("price").sum().alias("sales"))
    q1 = (
        delivered.join(order_sales, on="order_id")
        .join(customers.select("customer_id", "customer_state"), on="customer_id", how="left")
        .group_by("purchase_month", "customer_state")
        .agg(pl.col("sales").sum().alias("sales_value"), pl.len().alias("orders"))
        .with_columns(
            (pl.col("sales_value").cast(pl.Float64) / pl.col("orders"))
            .map_elements(lambda v: f"{v + 1e-9:.2f}", return_dtype=pl.String)  # half-up
            .alias("avg_ticket"),
            pl.col("sales_value").cast(pl.String),
        )
        .sort("purchase_month", "customer_state")
    )

    # Q2 - top 10 categories per month, ties by name
    q2 = (
        items.join(delivered.select("order_id", "purchase_month"), on="order_id")
        .join(products.select("product_id", "product_category_name"), on="product_id", how="left")
        .with_columns(pl.col("product_category_name").fill_null("unknown").alias("category"))
        .group_by("purchase_month", "category")
        .agg(
            pl.col("price").sum().alias("sales_value"),
            pl.col("order_id").n_unique().alias("orders"),
        )
        .sort(["purchase_month", "sales_value", "category"], descending=[False, True, False])
        .with_columns(pl.int_range(1, pl.len() + 1).over("purchase_month").alias("category_rank"))
        .filter(pl.col("category_rank") <= 10)
        .sort("purchase_month", "category_rank")
    )

    # Q3 - reconciliation, one reason per order
    due = items.group_by("order_id").agg(
        (pl.col("price") + pl.col("freight_value")).sum().alias("total_items_freight")
    )
    paid = pays.group_by("order_id").agg(pl.col("payment_value").sum().alias("total_paid"))
    q3 = (
        orders.select("order_id", "order_status")
        .join(due, on="order_id", how="left")
        .join(paid, on="order_id", how="left")
        .with_columns(
            pl.when(pl.col("total_paid").is_null()).then(pl.lit("no_payment"))
            .when(pl.col("total_items_freight").is_null()).then(pl.lit("no_items"))
            .when((pl.col("total_paid") - pl.col("total_items_freight")).abs() > 0.01).then(pl.lit("amount_mismatch"))
            .alias("reason"),
            pl.col("total_paid").fill_null(0).cast(D),
            pl.col("total_items_freight").fill_null(0).cast(D),
        )
        .filter(pl.col("reason").is_not_null())
        .with_columns((pl.col("total_paid") - pl.col("total_items_freight")).alias("difference"),
                      pl.lit("0").alias("quarantined_rows"), pl.lit(None, pl.String).alias("excluded_paid"),
                      pl.lit(None, pl.String).alias("excluded_items_freight"))
        .sort([pl.col("reason"), pl.col("difference").abs(), pl.col("order_id")],
              descending=[False, True, False])
    )  # fmt: skip

    ok = all(
        [
            compare("Q1 sales by month/state", q1, results / "q1_sales_by_month_state.csv"),
            compare("Q2 top categories", q2, results / "q2_top_categories_by_month.csv"),
            compare("Q3 reconciliation", q3, results / "q3_payment_reconciliation.csv"),
        ]
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), Path(sys.argv[2])))
