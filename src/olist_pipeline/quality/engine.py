"""Evaluates the rule registry on one entity of one delivery.

Order of operations per entity (all on raw text columns):

1. exact duplicate rows are collapsed (counted, one kept);
2. business key computed; NULL keys and conflicting duplicate keys are quarantined;
3. row rules (`quarantine` severity) are evaluated - every failing rule is recorded;
4. for child entities (items/payments) the parent order decides the row's fate:
   valid parent -> ok; quarantined parent -> `parent_quarantined`; parent known in silver but
   absent from this delivery -> *cascaded* (soft-deleted with it, not a DQ issue);
   parent never seen -> `orphan_row`;
5. `warn` rules are counted on the rows that survive.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation

import polars as pl

from olist_pipeline.quality.rules import (
    CASCADED,
    CONFLICTING_DUPLICATE,
    DECIMAL_RE,
    EXACT_DUPLICATE,
    NULL_KEY,
    ORPHAN,
    PARENT_QUARANTINED,
    CheckResult,
    RuleContext,
    canonical_int,
    in_keys,
    rules_for,
)
from olist_pipeline.sources import KEY_SEPARATOR, EntitySpec

QUARANTINE_COLUMNS = (
    "entity",
    "business_key",
    "order_ref",
    "rule",
    "reason",
    "source_hash",
    "excluded_amount",
    "payload",
    "source_file",
    "row_number",
    "occurrences",
)


@dataclass(frozen=True)
class ParentKeys:
    """Facts about the parent `orders` entity, used by item/payment rows."""

    valid: frozenset[str] = frozenset()  # valid orders in this delivery
    quarantined: frozenset[str] = frozenset()  # orders quarantined in this delivery
    known: frozenset[str] = frozenset()  # every order key ever stored in silver


@dataclass
class EntityResult:
    entity: str
    valid: pl.DataFrame  # raw columns + _business_key, _source_hash, _row_number
    quarantine: pl.DataFrame  # one row per (source row, failing rule)
    checks: list[CheckResult] = field(default_factory=list)
    rows_read: int = 0
    duplicates_dropped: int = 0
    rows_quarantined: int = 0  # distinct source rows (not rule hits)
    rows_cascaded: int = 0
    cascaded_keys: frozenset[str] = frozenset()

    @property
    def rows_valid(self) -> int:
        return self.valid.height

    @property
    def valid_keys(self) -> frozenset[str]:
        return frozenset(self.valid.get_column("_business_key").to_list())

    @property
    def quarantined_keys(self) -> frozenset[str]:
        keys = self.quarantine.get_column("business_key").drop_nulls().unique().to_list()
        return frozenset(keys)


# Key columns stored as `integer` in silver: the business key uses their canonical value, so
# "01" and "1" are the same key here exactly as they are the same primary key in PostgreSQL.
INTEGER_KEY_COLUMNS = frozenset({"order_item_id", "payment_sequential"})


def _key_part(col: str) -> pl.Expr:
    if col not in INTEGER_KEY_COLUMNS:
        return pl.col(col)
    # non-integer / out-of-range values keep their raw text; a quarantine rule rejects them
    return pl.coalesce(canonical_int(col), pl.col(col))


def _business_key_expr(spec: EntitySpec) -> pl.Expr:
    raw = [pl.col(c) for c in spec.key]
    # blank parts count as missing; the key separator inside a part would make keys ambiguous
    any_missing = pl.any_horizontal(
        p.is_null() | (p.str.strip_chars() == "") | p.str.contains(KEY_SEPARATOR, literal=True)
        for p in raw
    )
    joined = pl.concat_str([_key_part(c) for c in spec.key], separator=KEY_SEPARATOR)
    return pl.when(any_missing).then(None).otherwise(joined).alias("_business_key")


def _to_decimal(value: str | None) -> Decimal | None:
    # Same grammar as the validator: Python's Decimal alone accepts "1e3", "1_000", " 10 ", ...
    if value is None or not re.fullmatch(DECIMAL_RE, value):
        return None
    try:
        number = Decimal(value)
    except InvalidOperation:
        return None
    return number if number.is_finite() else None  # "NaN", "sNaN", "Infinity" are not money


def excluded_amount(entity: str, row: dict[str, str | None]) -> str | None:
    """Money a quarantined row removes from reconciliation (None when it is unparseable)."""
    if entity == "order_items":
        price, freight = _to_decimal(row.get("price")), _to_decimal(row.get("freight_value"))
        return None if price is None or freight is None else str(price + freight)
    if entity == "order_payments":
        value = _to_decimal(row.get("payment_value"))
        return None if value is None else str(value)
    return None


def evaluate_entity(
    spec: EntitySpec,
    frame: pl.DataFrame,
    ctx: RuleContext,
    parents: ParentKeys | None = None,
) -> EntityResult:
    """Split one entity's delivered rows into valid / quarantined / cascaded."""
    rows_read = frame.height
    occurrences = frame.group_by("_source_hash").len("occurrences")

    # 1. exact duplicates: same source content -> same hash. Keep the first occurrence.
    deduped = frame.unique(subset=["_source_hash"], keep="first", maintain_order=True)
    duplicates_dropped = rows_read - deduped.height

    # 2. business key + structural failures
    work = deduped.with_columns(_business_key_expr(spec))
    flags: dict[str, tuple[str, pl.Expr]] = {
        NULL_KEY[0]: (NULL_KEY[1], pl.col("_business_key").is_null()),
        CONFLICTING_DUPLICATE[0]: (
            CONFLICTING_DUPLICATE[1],
            pl.col("_business_key").is_not_null() & (pl.len().over("_business_key") > 1),
        ),
    }
    # 3. row rules (quarantine severity)
    entity_rules = rules_for(spec.name)
    for rule in entity_rules:
        if rule.severity == "quarantine":
            flags[rule.name] = (rule.description, rule.fails(ctx).fill_null(True))

    # 4. parent order decides child rows
    cascade_expr = pl.lit(False)
    if spec.parent is not None:
        parents = parents or ParentKeys()
        order_id = pl.col("order_id")
        in_valid = in_keys(order_id, parents.valid)
        in_quarantine = in_keys(order_id, parents.quarantined)
        in_known = in_keys(order_id, parents.known)
        flags[PARENT_QUARANTINED[0]] = (PARENT_QUARANTINED[1], ~in_valid & in_quarantine)
        cascade_expr = ~in_valid & ~in_quarantine & in_known
        flags[ORPHAN[0]] = (ORPHAN[1], ~in_valid & ~in_quarantine & ~in_known)

    flag_cols = {f"__fail__{name}": expr.fill_null(False) for name, (_, expr) in flags.items()}
    work = work.with_columns(**flag_cols, __cascade=cascade_expr.fill_null(False)).with_columns(
        __quarantined=pl.any_horizontal(list(flag_cols))
    )

    quarantined = work.filter(pl.col("__quarantined"))
    cascaded = work.filter(~pl.col("__quarantined") & pl.col("__cascade"))
    valid = work.filter(~pl.col("__quarantined") & ~pl.col("__cascade"))

    # quarantine records: one per (row, failing rule)
    records: list[dict[str, object]] = []
    occ = dict(occurrences.iter_rows())
    for row in quarantined.iter_rows(named=True):
        payload = {c: row[c] for c in spec.columns}
        for name, (reason, _) in flags.items():
            if row[f"__fail__{name}"]:
                records.append(
                    {
                        "entity": spec.name,
                        "business_key": row["_business_key"],
                        "order_ref": row.get("order_id"),
                        "rule": name,
                        "reason": reason,
                        "source_hash": row["_source_hash"],
                        "excluded_amount": excluded_amount(spec.name, payload),
                        "payload": json.dumps(payload, ensure_ascii=False),
                        "source_file": spec.file_name,
                        "row_number": row["_row_number"],
                        "occurrences": occ.get(row["_source_hash"], 1),
                    }
                )
    quarantine_frame = pl.DataFrame(
        records,
        schema={
            c: (pl.Int64 if c in ("row_number", "occurrences") else pl.String)
            for c in QUARANTINE_COLUMNS
        },
    )

    # check results: structural + every rule of the entity
    checks = [
        CheckResult(spec.name, EXACT_DUPLICATE[0], "warn", EXACT_DUPLICATE[1],
                    duplicates_dropped, rows_read),
    ]  # fmt: skip
    for name, (reason, _) in flags.items():
        failed = int(work.get_column(f"__fail__{name}").sum())
        checks.append(CheckResult(spec.name, name, "quarantine", reason, failed, work.height))
    if spec.parent is not None:
        checks.append(
            CheckResult(spec.name, CASCADED[0], "warn", CASCADED[1], cascaded.height, work.height)
        )
    for rule in entity_rules:
        if rule.severity == "warn":
            failed = int(valid.select(rule.fails(ctx).fill_null(False).sum()).item())
            checks.append(
                CheckResult(spec.name, rule.name, "warn", rule.description, failed, valid.height)
            )

    keep = [*spec.columns, "_business_key", "_source_hash", "_row_number"]
    return EntityResult(
        entity=spec.name,
        valid=valid.select(keep),
        quarantine=quarantine_frame,
        checks=checks,
        rows_read=rows_read,
        duplicates_dropped=duplicates_dropped,
        rows_quarantined=quarantined.height,
        rows_cascaded=cascaded.height,
        cascaded_keys=frozenset(cascaded.get_column("_business_key").to_list()),
    )
