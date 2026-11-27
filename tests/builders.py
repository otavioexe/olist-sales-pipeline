"""Fictitious Olist deliveries for tests (never real data).

`Delivery` holds rows per entity as dicts with sensible defaults; `write()` produces the five
CSVs with the real Olist headers so the pipeline treats them exactly like a Kaggle download.
"""

from __future__ import annotations

import copy
import csv
from dataclasses import dataclass, field
from pathlib import Path

from olist_pipeline.sources import ENTITY_BY_NAME

DEFAULTS = {
    "customers": {"customer_unique_id": None, "customer_zip_code_prefix": "01000",
                  "customer_city": "sao paulo", "customer_state": "SP"},
    "products": {"product_name_lenght": "40", "product_description_lenght": "300",
                 "product_photos_qty": "1", "product_weight_g": "500", "product_length_cm": "20",
                 "product_height_cm": "10", "product_width_cm": "15"},
    "orders": {"order_status": "delivered", "order_purchase_timestamp": "2018-01-15 10:00:00",
               "order_approved_at": "2018-01-15 10:30:00",
               "order_delivered_carrier_date": "2018-01-16 09:00:00",
               "order_delivered_customer_date": "2018-01-20 15:00:00",
               "order_estimated_delivery_date": "2018-01-30 00:00:00"},
    "order_items": {"seller_id": "seller-1", "shipping_limit_date": "2018-01-18 10:00:00"},
    "order_payments": {"payment_type": "credit_card", "payment_installments": "1"},
}  # fmt: skip


@dataclass
class Delivery:
    rows: dict[str, list[dict]] = field(
        default_factory=lambda: {name: [] for name in ENTITY_BY_NAME}
    )

    def customer(self, customer_id: str, state: str = "SP", **kw) -> Delivery:
        self.rows["customers"].append(
            {"customer_id": customer_id, "customer_unique_id": f"u-{customer_id}",
             "customer_state": state, **kw}
        )  # fmt: skip
        return self

    def product(self, product_id: str, category: str | None, **kw) -> Delivery:
        self.rows["products"].append(
            {"product_id": product_id, "product_category_name": category, **kw}
        )
        return self

    def order(self, order_id: str, customer_id: str, status: str = "delivered",
              purchased: str = "2018-01-15 10:00:00", **kw) -> Delivery:  # fmt: skip
        self.rows["orders"].append(
            {"order_id": order_id, "customer_id": customer_id, "order_status": status,
             "order_purchase_timestamp": purchased, **kw}
        )  # fmt: skip
        return self

    def item(self, order_id: str, item_id: int, product_id: str, price: str, freight: str,
             **kw) -> Delivery:  # fmt: skip
        self.rows["order_items"].append(
            {"order_id": order_id, "order_item_id": str(item_id), "product_id": product_id,
             "price": price, "freight_value": freight, **kw}
        )  # fmt: skip
        return self

    def payment(self, order_id: str, seq: int, value: str, **kw) -> Delivery:
        self.rows["order_payments"].append(
            {"order_id": order_id, "payment_sequential": str(seq), "payment_value": value, **kw}
        )
        return self

    def copy(self) -> Delivery:
        return Delivery(copy.deepcopy(self.rows))

    def drop(self, entity: str, **match: str) -> Delivery:
        self.rows[entity] = [
            r for r in self.rows[entity] if not all(r.get(k) == v for k, v in match.items())
        ]
        return self

    def set(self, entity: str, match: dict[str, str], **values: str | None) -> Delivery:
        for row in self.rows[entity]:
            if all(row.get(k) == v for k, v in match.items()):
                row.update(values)
        return self

    def write(self, folder: Path, *, line_ending: str = "\n", skip: tuple[str, ...] = ()) -> Path:
        folder.mkdir(parents=True, exist_ok=True)
        for name, spec in ENTITY_BY_NAME.items():
            if name in skip:
                continue
            with (folder / spec.file_name).open("w", encoding="utf-8", newline="") as fh:
                writer = csv.writer(fh, lineterminator=line_ending)
                writer.writerow(spec.columns)
                for row in self.rows[name]:
                    merged = {**DEFAULTS[name], **row}
                    writer.writerow(["" if merged.get(c) is None else merged.get(c)
                                     for c in spec.columns])  # fmt: skip
        return folder


def statement_example() -> Delivery:
    """The challenge's own example: orders A, B, C - all January 2018, SP customers."""
    return (
        Delivery()
        .customer("c1").customer("c2").customer("c3")
        .product("p-book", "livros").product("p-stat", "papelaria")
        .order("A", "c1").order("B", "c2").order("C", "c3", status="canceled")
        .item("A", 1, "p-book", "60.00", "6.00").item("A", 2, "p-book", "40.00", "4.00")
        .item("B", 1, "p-stat", "50.00", "5.00")
        .item("C", 1, "p-book", "30.00", "3.00")
        .payment("A", 1, "70.00").payment("A", 2, "40.00")
        .payment("B", 1, "54.98")
    )  # fmt: skip
