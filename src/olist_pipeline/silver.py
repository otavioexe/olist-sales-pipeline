"""Silver conformance: turn the *valid* raw rows of each entity into silver columns.

Values stay as canonical text here and are cast by PostgreSQL on insert (`::numeric`,
`::timestamp`, `::integer`), so money is exact end to end and never touches a float.
"""

from __future__ import annotations

import polars as pl

from olist_pipeline.quality.rules import TIMESTAMP_FMT, canonical_int
from olist_pipeline.sources import EntitySpec

UNKNOWN = "unknown"


def _int(col: str, alias: str | None = None) -> pl.Expr:
    """Integer as canonical text, NULL when not an integer or out of range (a rule reports it)."""
    return canonical_int(col).alias(alias or col)


def _ts(col: str) -> pl.Expr:
    """Naive timestamp as canonical text (R19: no timezone conversion), NULL if unparseable."""
    return (
        pl.col(col)
        .str.strptime(pl.Datetime("us"), TIMESTAMP_FMT, strict=False)
        .dt.strftime(TIMESTAMP_FMT)
        .alias(col)
    )


# silver column -> expression over the raw (text) columns, plus the SQL cast on insert.
SILVER_COLUMNS: dict[str, list[tuple[str, pl.Expr, str]]] = {
    "customers": [
        ("customer_id", pl.col("customer_id"), "text"),
        ("customer_unique_id", pl.col("customer_unique_id"), "text"),
        ("customer_zip_code_prefix", pl.col("customer_zip_code_prefix"), "text"),
        ("customer_city", pl.col("customer_city"), "text"),
        ("customer_state", pl.col("customer_state"), "text"),
    ],
    "products": [
        ("product_id", pl.col("product_id"), "text"),
        (
            "product_category_name",
            pl.col("product_category_name").fill_null(UNKNOWN),
            "text",
        ),
        ("product_name_length", _int("product_name_lenght", "product_name_length"), "integer"),
        (
            "product_description_length",
            _int("product_description_lenght", "product_description_length"),
            "integer",
        ),
        ("product_photos_qty", _int("product_photos_qty"), "integer"),
        ("product_weight_g", _int("product_weight_g"), "integer"),
        ("product_length_cm", _int("product_length_cm"), "integer"),
        ("product_height_cm", _int("product_height_cm"), "integer"),
        ("product_width_cm", _int("product_width_cm"), "integer"),
    ],
    "orders": [
        ("order_id", pl.col("order_id"), "text"),
        ("customer_id", pl.col("customer_id"), "text"),
        ("order_status", pl.col("order_status"), "text"),
        ("order_purchase_timestamp", _ts("order_purchase_timestamp"), "timestamp"),
        ("order_approved_at", _ts("order_approved_at"), "timestamp"),
        ("order_delivered_carrier_date", _ts("order_delivered_carrier_date"), "timestamp"),
        ("order_delivered_customer_date", _ts("order_delivered_customer_date"), "timestamp"),
        ("order_estimated_delivery_date", _ts("order_estimated_delivery_date"), "timestamp"),
    ],
    "order_items": [
        ("order_id", pl.col("order_id"), "text"),
        ("order_item_id", _int("order_item_id"), "integer"),
        ("product_id", pl.col("product_id"), "text"),
        ("seller_id", pl.col("seller_id"), "text"),
        ("shipping_limit_date", _ts("shipping_limit_date"), "timestamp"),
        ("price", pl.col("price"), "numeric"),
        ("freight_value", pl.col("freight_value"), "numeric"),
    ],
    "order_payments": [
        ("order_id", pl.col("order_id"), "text"),
        ("payment_sequential", _int("payment_sequential"), "integer"),
        ("payment_type", pl.col("payment_type"), "text"),
        ("payment_installments", _int("payment_installments"), "integer"),
        ("payment_value", pl.col("payment_value"), "numeric"),
    ],
}

PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "customers": ("customer_id",),
    "products": ("product_id",),
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
}


def conform(spec: EntitySpec, valid: pl.DataFrame) -> pl.DataFrame:
    """Valid raw rows -> silver columns (text) + `_business_key` and `_source_hash`."""
    columns = SILVER_COLUMNS[spec.name]
    return valid.select(
        *(expr.alias(name) for name, expr, _ in columns),
        pl.col("_business_key"),
        pl.col("_source_hash"),
    )


def silver_column_casts(entity: str) -> list[tuple[str, str]]:
    return [(name, cast) for name, _, cast in SILVER_COLUMNS[entity]]
