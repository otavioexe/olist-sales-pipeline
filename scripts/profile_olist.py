"""Profile the raw Olist files and print markdown tables of data-quality facts (U2).

Usage:  poetry run python scripts/profile_olist.py data/raw

Everything is read as text (exactly like the pipeline) and measured with polars, so the
counts here are the evidence behind the rules in src/olist_pipeline/quality/rules.py and
the issues documented in docs/data-quality.md.
"""

from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

import polars as pl

from olist_pipeline.landing import read_source
from olist_pipeline.quality.rules import DECIMAL_RE, INTEGER_RE, TIMESTAMP_FMT
from olist_pipeline.sources import ENTITIES


def table(title: str, rows: list[tuple], header: tuple[str, ...]) -> None:
    print(f"\n### {title}\n")
    print("| " + " | ".join(header) + " |")
    print("|" + "|".join("---" for _ in header) + "|")
    for row in rows:
        print("| " + " | ".join(f"{v:,}" if isinstance(v, int) else str(v) for v in row) + " |")


def main(raw: Path) -> None:
    f = {s.name: read_source(raw / s.file_name, s) for s in ENTITIES}
    orders, items, pays = f["orders"], f["order_items"], f["order_payments"]
    customers, products = f["customers"], f["products"]

    # volumes, keys, duplicates
    rows = []
    for s in ENTITIES:
        df = f[s.name]
        dup_rows = df.height - df.unique().height
        dup_keys = df.height - df.unique(subset=list(s.key)).height
        null_keys = df.filter(pl.any_horizontal(pl.col(c).is_null() for c in s.key)).height
        rows.append((s.name, df.height, null_keys, dup_rows, dup_keys))
    table("Volumes and keys", rows, ("entity", "rows", "null key", "exact dup rows", "dup keys"))

    # nulls per column (only columns with nulls)
    rows = []
    for s in ENTITIES:
        nulls = f[s.name].null_count().row(0, named=True)
        rows += [(s.name, c, n) for c, n in nulls.items() if n]
    table("Columns with empty values", rows, ("entity", "column", "empty"))

    def bad(df, col, regex):
        return df.filter(pl.col(col).is_not_null() & ~pl.col(col).str.contains(regex)).height

    def ts_bad(df, col):
        parsed = pl.col(col).str.strptime(pl.Datetime, TIMESTAMP_FMT, strict=False)
        return df.filter(pl.col(col).is_not_null() & parsed.is_null()).height

    oid_items, oid_pays = set(items["order_id"]), set(pays["order_id"])
    oid_orders = set(orders["order_id"])
    item_units = items.group_by(["order_id", "product_id", "price", "freight_value"]).len()
    facts = [
        ("unparseable price / freight", bad(items, "price", DECIMAL_RE) + bad(items, "freight_value", DECIMAL_RE)),
        ("unparseable payment_value", bad(pays, "payment_value", DECIMAL_RE)),
        ("negative price / freight / payment",
         items.filter(pl.col("price").str.starts_with("-") | pl.col("freight_value").str.starts_with("-")).height
         + pays.filter(pl.col("payment_value").str.starts_with("-")).height),
        ("money with > 2 decimals",
         items.filter(pl.col("price").str.contains(r"\.\d{3,}$") | pl.col("freight_value").str.contains(r"\.\d{3,}$")).height
         + pays.filter(pl.col("payment_value").str.contains(r"\.\d{3,}$")).height),
        ("zero payment_value", pays.filter(pl.col("payment_value").cast(pl.Float64) == 0).height),
        ("payment_type = not_defined", pays.filter(pl.col("payment_type") == "not_defined").height),
        ("payment_installments = 0", pays.filter(pl.col("payment_installments") == "0").height),
        ("non-integer product attributes",
         sum(bad(products, c, INTEGER_RE) for c in products.columns[2:])),
        ("unparseable purchase timestamp", ts_bad(orders, "order_purchase_timestamp")),
        ("products without category", products.filter(pl.col("product_category_name").is_null()).height),
        ("items whose product is not in products", items.filter(~pl.col("product_id").is_in(products["product_id"].implode())).height),
        ("orders whose customer is not in customers", orders.filter(~pl.col("customer_id").is_in(customers["customer_id"].implode())).height),
        ("items whose order is not in orders (orphans)", items.filter(~pl.col("order_id").is_in(orders["order_id"].implode())).height),
        ("payments whose order is not in orders (orphans)", pays.filter(~pl.col("order_id").is_in(orders["order_id"].implode())).height),
        ("orders without items", len(oid_orders - oid_items)),
        ("orders without payments", len(oid_orders - oid_pays)),
        ("delivered orders without items",
         orders.filter((pl.col("order_status") == "delivered") & ~pl.col("order_id").is_in(items["order_id"].implode())).height),
        ("delivered orders without delivered date",
         orders.filter((pl.col("order_status") == "delivered") & pl.col("order_delivered_customer_date").is_null()).height),
        ("item rows that are extra units of the same product (no quantity column)",
         int(item_units.filter(pl.col("len") > 1).select((pl.col("len") - 1).sum()).item() or 0)),
        ("customers sharing a customer_unique_id (repeat buyers)",
         customers.height - customers["customer_unique_id"].n_unique()),
    ]  # fmt: skip
    table("Data-quality facts", facts, ("check", "rows"))

    table("Order status distribution",
          orders.group_by("order_status").len().sort("len", descending=True).rows(),
          ("order_status", "orders"))  # fmt: skip

    # first-pass reconciliation (exact decimals)
    def sums(df, expr):
        return {k: Decimal(str(v)) for k, v in df.group_by("order_id").agg(expr.sum()).rows()}

    due = sums(
        items,
        pl.col("price").cast(pl.Decimal(18, 2)) + pl.col("freight_value").cast(pl.Decimal(18, 2)),
    )
    paid = sums(pays, pl.col("payment_value").cast(pl.Decimal(18, 2)))
    buckets = {"no payment": 0, "payments but no items": 0, "|diff| <= 0.01": 0,
               "0.01 < |diff| <= 1.00": 0, "|diff| > 1.00": 0}  # fmt: skip
    for oid in oid_orders | set(paid):
        if oid not in paid:
            buckets["no payment"] += 1
        elif oid not in due:
            buckets["payments but no items"] += 1
        else:
            d = abs(paid[oid] - due[oid])
            key = "|diff| <= 0.01" if d <= Decimal("0.01") else (
                "0.01 < |diff| <= 1.00" if d <= 1 else "|diff| > 1.00")  # fmt: skip
            buckets[key] += 1
    table("First-pass reconciliation (all statuses)", list(buckets.items()), ("bucket", "orders"))

    ts = orders["order_purchase_timestamp"].str.strptime(pl.Datetime, TIMESTAMP_FMT, strict=False)
    table("Purchase timestamp range", [(str(ts.min()), str(ts.max()))], ("min", "max"))


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw"))
