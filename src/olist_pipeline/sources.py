"""Source contracts: one declaration per Olist entity, the single source of truth for
file names, required columns, business keys and processing order."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass


@dataclass(frozen=True)
class EntitySpec:
    name: str
    file_name: str
    columns: tuple[str, ...]  # canonical column order (also the order hashed into _source_hash)
    key: tuple[str, ...]  # business key = silver primary key (R9 grain)
    parent: str | None = None  # entity whose valid keys this one references (order_id)

    @property
    def bronze_table(self) -> str:
        return f"bronze.{self.name}"

    @property
    def silver_table(self) -> str:
        return f"silver.{self.name}"


CUSTOMERS = EntitySpec(
    name="customers",
    file_name="olist_customers_dataset.csv",
    columns=(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ),
    key=("customer_id",),
)

PRODUCTS = EntitySpec(
    name="products",
    file_name="olist_products_dataset.csv",
    columns=(
        "product_id",
        "product_category_name",
        "product_name_lenght",  # sic: misspelled in the source dataset
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ),
    key=("product_id",),
)

ORDERS = EntitySpec(
    name="orders",
    file_name="olist_orders_dataset.csv",
    columns=(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ),
    key=("order_id",),
)

ORDER_ITEMS = EntitySpec(
    name="order_items",
    file_name="olist_order_items_dataset.csv",
    columns=(
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ),
    key=("order_id", "order_item_id"),
    parent="orders",
)

ORDER_PAYMENTS = EntitySpec(
    name="order_payments",
    file_name="olist_order_payments_dataset.csv",
    columns=(
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ),
    key=("order_id", "payment_sequential"),
    parent="orders",
)

# Processing order matters: referential rules need the parents' valid keys first.
ENTITIES: tuple[EntitySpec, ...] = (CUSTOMERS, PRODUCTS, ORDERS, ORDER_ITEMS, ORDER_PAYMENTS)
ENTITY_BY_NAME = {e.name: e for e in ENTITIES}

KEY_SEPARATOR = "|"


def business_key(values: Sequence[str | None]) -> str | None:
    """Canonical text form of a (possibly composite) key; None if any part is missing."""
    if any(v is None or v == "" for v in values):
        return None
    return KEY_SEPARATOR.join(values)  # type: ignore[arg-type]


def source_row_hash(values: Sequence[str | None]) -> str:
    """Stable md5 of a source row.

    A JSON array is used as the canonical form: it escapes separators and distinguishes
    NULL from the empty string, and unlike polars' built-in row hash it is stable across
    library versions and processes (a hard requirement for CDC across runs).
    """
    canonical = json.dumps(list(values), ensure_ascii=False, separators=(",", ":"))
    return hashlib.md5(canonical.encode("utf-8")).hexdigest()
