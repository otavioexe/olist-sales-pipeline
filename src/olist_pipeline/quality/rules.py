"""Declarative data-quality rules (in the spirit of PyDeequ's Check/Constraint).

Each rule is data: entity + name + severity + a polars predicate that is True when a row
FAILS. Severities (R11):

* ``quarantine`` – the row is excluded from silver and recorded in `quality.quarantine`
  with its rule and reason (valid rows of the same delivery still load).
* ``warn``       – the row is kept; the failure is counted in `quality.check_results`.

File/delivery-level ``blocking`` checks (missing file, missing columns, mass delete) are not
row predicates; they raise `BlockingError` from landing/merge and are recorded with the same
`CheckResult` shape.

All predicates operate on the raw *text* columns, so validation never goes through floats.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

import polars as pl

Severity = Literal["blocking", "quarantine", "warn"]

# ASCII digits only: `\d` is Unicode-aware in polars (and Python), so "١٠" or "１０" would pass
# validation and then fail the PostgreSQL cast. Lengths are bounded for the same reason.
DECIMAL_RE = r"^-?[0-9]{1,15}(\.[0-9]{1,10})?$"
INTEGER_RE = r"^[0-9]+$"
INT4_MAX = 2_147_483_647  # silver integer columns are PostgreSQL `integer`
TIMESTAMP_FMT = "%Y-%m-%d %H:%M:%S"
ORDER_STATUSES = frozenset({"created", "approved", "invoiced", "processing", "shipped",
                            "delivered", "canceled", "unavailable"})  # fmt: skip


def parse_ts(col: str) -> pl.Expr:
    """Naive timestamp, NULL when unparseable. A leap second (":60") is rejected instead of
    being rolled into the next minute, which could move a purchase into the next month."""
    leap_second = pl.col(col).str.contains(r":6[0-9](\.[0-9]*)?\s*$")
    parsed = pl.col(col).str.strptime(pl.Datetime("us"), TIMESTAMP_FMT, strict=False)
    return pl.when(leap_second).then(None).otherwise(parsed)


def canonical_int(col: str) -> pl.Expr:
    """Digits-only text that fits a PostgreSQL `integer`, as canonical text ("01" -> "1").

    NULL when the value is not an integer or is out of range, so a value that would overflow
    the `::integer` cast on insert is caught by validation instead of crashing the merge.
    """
    stripped = pl.col(col).str.strip_chars_start("0")
    digits = pl.when(stripped == "").then(pl.lit("0")).otherwise(stripped)
    fits = pl.col(col).str.contains(INTEGER_RE) & (digits.str.len_chars() <= 10)
    value = digits.cast(pl.Int64, strict=False)
    return pl.when(fits & (value <= INT4_MAX)).then(value.cast(pl.String)).otherwise(None)


@dataclass(frozen=True)
class RuleContext:
    """Cross-entity facts some rules need (keys of already-evaluated parents)."""

    valid_customer_ids: frozenset[str] = frozenset()
    valid_product_ids: frozenset[str] = frozenset()


@dataclass(frozen=True)
class Rule:
    entity: str
    name: str
    severity: Severity
    description: str
    fails: Callable[[RuleContext], pl.Expr]


@dataclass(frozen=True)
class CheckResult:
    entity: str
    rule: str
    severity: Severity
    description: str
    failed_rows: int
    total_rows: int

    @property
    def status(self) -> str:
        if self.failed_rows == 0:
            return "pass"
        return "warn" if self.severity == "warn" else "fail"


# --- reusable predicate builders (True = row fails) -------------------------------------


def _bad_decimal(col: str) -> Callable[[RuleContext], pl.Expr]:
    return lambda _: pl.col(col).is_null() | ~pl.col(col).str.contains(DECIMAL_RE)


def _negative(col: str) -> Callable[[RuleContext], pl.Expr]:
    # "-0.00" is not negative; only a leading minus followed by a non-zero digit counts.
    # A missing value is not "negative" (the invalid_* rule reports it).
    return lambda _: pl.col(col).str.contains(r"^-[0-9]*\.?[0-9]*[1-9]").fill_null(False)


def _too_many_decimals(*cols: str) -> Callable[[RuleContext], pl.Expr]:
    def build(_: RuleContext) -> pl.Expr:
        expr = pl.lit(False)
        for col in cols:
            expr = expr | pl.col(col).str.contains(r"\.[0-9]{3,}$").fill_null(False)
        return expr

    return build


def _bad_integer(col: str, *, required: bool) -> Callable[[RuleContext], pl.Expr]:
    if required:
        return lambda _: canonical_int(col).is_null()
    return lambda _: pl.col(col).is_not_null() & canonical_int(col).is_null()


def _bad_timestamp(col: str, *, required: bool) -> Callable[[RuleContext], pl.Expr]:
    def build(_: RuleContext) -> pl.Expr:
        parsed = parse_ts(col)
        unparseable = pl.col(col).is_not_null() & parsed.is_null()
        return (pl.col(col).is_null() | unparseable) if required else unparseable

    return build


def in_keys(expr: pl.Expr, keys: frozenset[str]) -> pl.Expr:
    """`is_in` with an explicitly typed set (an empty Python list would be untyped)."""
    return expr.is_in(pl.Series(sorted(keys), dtype=pl.String).implode())


def _not_in(col: str, keys: Callable[[RuleContext], frozenset[str]]) -> Callable[..., pl.Expr]:
    return lambda ctx: pl.col(col).is_not_null() & ~in_keys(pl.col(col), keys(ctx))


# --- the rule registry ------------------------------------------------------------------

RULES: tuple[Rule, ...] = (
    # customers
    Rule("customers", "invalid_state", "warn",
         "customer_state is not a 2-letter UF code (kept; reported)",
         lambda _: ~pl.col("customer_state").fill_null("").str.contains(r"^[A-Z]{2}$")),
    # products
    Rule("products", "missing_category", "warn",
         "product_category_name is empty -> conformed to 'unknown' (kept in sales)",
         lambda _: pl.col("product_category_name").is_null()),
    Rule("products", "invalid_numeric_attribute", "warn",
         "a product dimension/length is not an integer (or out of range) -> stored as NULL",
         lambda _: pl.any_horizontal(
             pl.col(c).is_not_null() & canonical_int(c).is_null()
             for c in ("product_name_lenght", "product_description_lenght",
                       "product_photos_qty", "product_weight_g", "product_length_cm",
                       "product_height_cm", "product_width_cm"))),
    # orders
    Rule("orders", "missing_status", "quarantine",
         "order_status is empty or blank",
         lambda _: pl.col("order_status").str.strip_chars().fill_null("") == ""),
    Rule("orders", "unknown_order_status", "warn",
         "order_status is not one of Olist's 8 statuses (e.g. 'Delivered', 'delivered ') -> "
         "kept as is; only the exact status 'delivered' counts in Q1/Q2",
         lambda _: pl.col("order_status").is_not_null()
         & ~pl.col("order_status").is_in(pl.Series(sorted(ORDER_STATUSES)).implode())),
    Rule("orders", "invalid_purchase_timestamp", "quarantine",
         "order_purchase_timestamp is missing or not 'YYYY-MM-DD HH:MM:SS'",
         _bad_timestamp("order_purchase_timestamp", required=True)),
    Rule("orders", "invalid_optional_timestamp", "warn",
         "an approval/carrier/delivery/estimate timestamp is unparseable -> stored as NULL",
         lambda ctx: pl.any_horizontal(
             _bad_timestamp(c, required=False)(ctx)
             for c in ("order_approved_at", "order_delivered_carrier_date",
                       "order_delivered_customer_date", "order_estimated_delivery_date"))),
    Rule("orders", "customer_not_found", "warn",
         "customer_id not in the delivery's valid customers -> state reported as 'unknown'",
         lambda ctx: pl.col("customer_id").is_null()
         | ~in_keys(pl.col("customer_id"), ctx.valid_customer_ids)),
    Rule("orders", "delivered_without_delivery_date", "warn",
         "status 'delivered' but order_delivered_customer_date is empty (kept; Q1 uses purchase date)",
         lambda _: (pl.col("order_status") == "delivered")
         & pl.col("order_delivered_customer_date").is_null()),
    # order items
    Rule("order_items", "invalid_item_id", "quarantine",
         "order_item_id is missing, not an integer or out of range", _bad_integer("order_item_id", required=True)),
    Rule("order_items", "invalid_price", "quarantine",
         "price is missing or not a decimal number", _bad_decimal("price")),
    Rule("order_items", "invalid_freight", "quarantine",
         "freight_value is missing or not a decimal number", _bad_decimal("freight_value")),
    Rule("order_items", "negative_price", "quarantine", "price is negative", _negative("price")),
    Rule("order_items", "negative_freight", "quarantine",
         "freight_value is negative", _negative("freight_value")),
    Rule("order_items", "invalid_shipping_limit_date", "warn",
         "shipping_limit_date is unparseable -> stored as NULL",
         _bad_timestamp("shipping_limit_date", required=False)),
    Rule("order_items", "product_not_found", "warn",
         "product_id not in the delivery's valid products -> category 'unknown'",
         _not_in("product_id", lambda ctx: ctx.valid_product_ids)),
    Rule("order_items", "more_than_2_decimals", "warn",
         "price/freight has more than 2 decimals (kept exactly, never rounded)",
         _too_many_decimals("price", "freight_value")),
    # order payments
    Rule("order_payments", "invalid_payment_sequential", "quarantine",
         "payment_sequential is missing, not an integer or out of range",
         _bad_integer("payment_sequential", required=True)),
    Rule("order_payments", "invalid_payment_value", "quarantine",
         "payment_value is missing or not a decimal number", _bad_decimal("payment_value")),
    Rule("order_payments", "negative_payment_value", "quarantine",
         "payment_value is negative", _negative("payment_value")),
    Rule("order_payments", "invalid_installments", "warn",
         "payment_installments is not an integer (or out of range) -> stored as NULL",
         _bad_integer("payment_installments", required=False)),
    Rule("order_payments", "payment_type_not_defined", "warn",
         "payment_type is 'not_defined' (kept; reconciliation shows its effect)",
         lambda _: pl.col("payment_type") == "not_defined"),
    Rule("order_payments", "zero_installments", "warn",
         "payment_installments is 0 (kept)", lambda _: pl.col("payment_installments") == "0"),
    Rule("order_payments", "more_than_2_decimals", "warn",
         "payment_value has more than 2 decimals (kept exactly, never rounded)",
         _too_many_decimals("payment_value")),
)  # fmt: skip

# Structural rules evaluated by the engine itself (not simple row predicates).
NULL_KEY = (
    "null_key",
    "business key is missing, blank or contains the reserved '|' separator (row cannot be identified)",
)
CONFLICTING_DUPLICATE = (
    "conflicting_duplicate_key",
    "same business key delivered more than once with different content",
)
EXACT_DUPLICATE = ("exact_duplicate_row", "identical row delivered more than once (one kept)")
ORPHAN = ("orphan_row", "order_id does not exist in the delivery or in silver history")
PARENT_QUARANTINED = (
    "parent_quarantined",
    "the parent order row is quarantined, so this row is held back with it",
)
CASCADED = (
    "cascaded_with_parent",
    "parent order is no longer delivered: row is soft-deleted with it (CDC cascade, not a DQ issue)",
)


def rules_for(entity: str) -> tuple[Rule, ...]:
    return tuple(r for r in RULES if r.entity == entity)
