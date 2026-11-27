"""CDC demo: derive a new FULL delivery from an existing one with a few scripted changes,
and print the expected effect on Q1 and Q3 *before* running it (used in the video walkthrough).

Changes applied (deterministic: always the first eligible orders by id):
  1. up to 3 orders 'shipped' -> 'delivered'        (they start counting in Q1/Q2)
  2. one balanced delivered order gets an extra R$ 10.00 voucher payment (new Q3 mismatch)
  3. one delivered order is removed with its items and payments (soft-deleted everywhere)
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import polars as pl

from olist_pipeline import landing
from olist_pipeline.config import Settings
from olist_pipeline.sources import ENTITY_BY_NAME

EXTRA_PAYMENT = Decimal("10.00")


def _last_accepted_delivery(settings: Settings) -> Path:
    for entry in reversed(landing.read_ledger(settings.landing_dir)):
        if entry["outcome"] == "accepted":
            path = landing.find_delivery(settings.landing_dir, str(entry["delivery_id"]))
            if path:
                return path
    raise FileNotFoundError("no accepted delivery in landing; run the pipeline first")


def _order_line(orders: pl.DataFrame, customers: pl.DataFrame, items: pl.DataFrame, oid: str):
    order = orders.filter(pl.col("order_id") == oid).row(0, named=True)
    state = customers.filter(pl.col("customer_id") == order["customer_id"])
    sales = sum(Decimal(p) for p in items.filter(pl.col("order_id") == oid)["price"].to_list())
    return (order["order_purchase_timestamp"][:7],
            state["customer_state"][0] if state.height else "unknown", sales)  # fmt: skip


def build_delta(settings: Settings, out: Path, source: Path | None = None) -> str:
    source = source or _last_accepted_delivery(settings)
    frames = {
        name: landing.read_source(source / spec.file_name, spec)
        for name, spec in ENTITY_BY_NAME.items()
    }
    orders, items = frames["orders"], frames["order_items"]
    payments, customers = frames["order_payments"], frames["customers"]
    lines = [f"CDC demo delta built from {source.name}", "", "Expected effect after running it:"]

    # 1. shipped -> delivered
    shipped = (
        orders.filter(pl.col("order_status") == "shipped")
        .filter(pl.col("order_id").is_in(items["order_id"].implode()))
        .sort("order_id")
        .head(3)["order_id"]
        .to_list()
    )
    for oid in shipped:
        month, state, sales = _order_line(orders, customers, items, oid)
        lines.append(f"  Q1 {month} {state}: +R$ {sales} sales, +1 order  "
                     f"(order {oid[:8]}… shipped -> delivered)")  # fmt: skip
    orders = orders.with_columns(
        pl.when(pl.col("order_id").is_in(pl.Series(shipped, dtype=pl.String).implode()))
        .then(pl.lit("delivered"))
        .otherwise(pl.col("order_status"))
        .alias("order_status")
    )

    # 2. extra payment on a balanced delivered order -> new amount_mismatch in Q3
    paid = payments.group_by("order_id").agg(pl.col("payment_value").cast(pl.Decimal(18, 2)).sum())
    due = items.group_by("order_id").agg(
        (pl.col("price").cast(pl.Decimal(18, 2)) + pl.col("freight_value").cast(pl.Decimal(18, 2)))
        .sum()
        .alias("due")
    )
    delivered = orders.filter(pl.col("order_status") == "delivered").select("order_id")
    balanced = (
        delivered.join(paid, on="order_id")
        .join(due, on="order_id")
        .filter(pl.col("payment_value") == pl.col("due"))
        .filter(~pl.col("order_id").is_in(pl.Series(shipped, dtype=pl.String).implode()))
        .sort("order_id")
    )
    target = balanced["order_id"][0]
    next_seq = (
        payments.filter(pl.col("order_id") == target)["payment_sequential"].cast(pl.Int64).max() + 1  # type: ignore[operator]
    )
    payments = pl.concat(
        [
            payments,
            pl.DataFrame(
                {"order_id": [target], "payment_sequential": [str(next_seq)],
                 "payment_type": ["voucher"], "payment_installments": ["1"],
                 "payment_value": [str(EXTRA_PAYMENT)]},
                schema=dict.fromkeys(payments.columns, pl.String),
            ),
        ]
    )  # fmt: skip
    lines.append(
        f"  Q3: order {target[:8]}… appears as amount_mismatch, difference +{EXTRA_PAYMENT}"
    )

    # 3. remove one delivered order (and its children) from the snapshot
    removed = balanced["order_id"][1]
    month, state, sales = _order_line(orders, customers, items, removed)
    orders = orders.filter(pl.col("order_id") != removed)
    items = items.filter(pl.col("order_id") != removed)
    payments = payments.filter(pl.col("order_id") != removed)
    lines.append(f"  Q1 {month} {state}: -R$ {sales} sales, -1 order  "
                 f"(order {removed[:8]}… removed with its items and payments)")  # fmt: skip
    lines.append(f"  change trail: orders update x{len(shipped)}, orders delete x1, "
                 f"payments insert x1, items/payments deletes for the removed order")  # fmt: skip

    frames.update(orders=orders, order_items=items, order_payments=payments)
    out.mkdir(parents=True, exist_ok=True)
    for name, spec in ENTITY_BY_NAME.items():
        frames[name].write_csv(out / spec.file_name, line_terminator="\n")
    lines += ["", f"Delivery written to {out}", f"Run it with: olist-pipeline run --input {out}"]
    return "\n".join(lines)
