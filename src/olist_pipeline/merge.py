"""The merge engine: one mechanism for idempotency AND snapshot CDC (R14, R15).

Every delivery is a full snapshot. For each entity the delivery's *valid* rows are compared
with ALL silver rows (active and soft-deleted) by business key + source-row hash:

    key only in delivery              -> insert
    key in both, silver soft-deleted  -> revive   (recorded as its own op)
    key in both, hash differs         -> update
    key in both, same hash            -> unchanged (a rerun produces zero changes)
    key active in silver, not valid   -> delete   (soft) | cascade_delete (parent order gone)

Because silver stores the hash of the SOURCE row, the comparison is equivalent to diffing
against the last accepted delivery's valid rows: transformed values (e.g. 'unknown' category)
can never look like changes. Rows moving into quarantine show up as deletes, rows leaving it
as revives/updates; rows that stay quarantined never appear as changes.
"""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl
import psycopg
from psycopg import sql

from olist_pipeline.db import copy_rows
from olist_pipeline.errors import BlockingError
from olist_pipeline.silver import PRIMARY_KEYS, silver_column_casts
from olist_pipeline.sources import KEY_SEPARATOR, EntitySpec


@dataclass(frozen=True)
class GuardConfig:
    threshold: float = 0.5  # max share of active rows an entity may lose in one run
    min_rows: int = 100  # guard only applies to entities at least this large
    allow_mass_delete: bool = False


@dataclass
class MergeResult:
    entity: str
    inserted: int = 0
    updated: int = 0
    revived: int = 0
    deleted: int = 0
    cascade_deleted: int = 0

    @property
    def total_changes(self) -> int:
        return self.inserted + self.updated + self.revived + self.deleted + self.cascade_deleted


def current_state(conn: psycopg.Connection, spec: EntitySpec) -> pl.DataFrame:
    rows = conn.execute(
        sql.SQL("SELECT _business_key, _source_hash, _is_deleted FROM {}").format(
            sql.Identifier("silver", spec.name)
        )
    ).fetchall()
    return pl.DataFrame(
        rows,
        schema={"_business_key": pl.String, "_source_hash": pl.String, "_is_deleted": pl.Boolean},
        orient="row",
    )


def plan_changes(
    incoming: pl.DataFrame,
    current: pl.DataFrame,
    *,
    valid_parent_keys: frozenset[str] | None = None,
) -> pl.DataFrame:
    """Pure diff: returns (_business_key, op, old_hash, new_hash) for every change."""
    joined = incoming.select("_business_key", pl.col("_source_hash").alias("new_hash")).join(
        current.rename({"_source_hash": "old_hash"}),
        on="_business_key",
        how="full",
        coalesce=True,
    )
    in_new, in_old = pl.col("new_hash").is_not_null(), pl.col("old_hash").is_not_null()
    deleted = pl.col("_is_deleted").fill_null(False)

    delete_op = pl.lit("delete")
    if valid_parent_keys is not None:  # child entity: parent order gone -> cascade
        parent = pl.col("_business_key").str.split(KEY_SEPARATOR).list.first()
        delete_op = (
            pl.when(parent.is_in(pl.Series(sorted(valid_parent_keys), dtype=pl.String).implode()))
            .then(pl.lit("delete"))
            .otherwise(pl.lit("cascade_delete"))
        )

    op = (
        pl.when(in_new & ~in_old)
        .then(pl.lit("insert"))
        .when(in_new & in_old & deleted)
        .then(pl.lit("revive"))
        .when(in_new & in_old & (pl.col("new_hash") != pl.col("old_hash")))
        .then(pl.lit("update"))
        .when(~in_new & in_old & ~deleted)
        .then(delete_op)
        .otherwise(None)
    )
    return (
        joined.with_columns(op.alias("op"))
        .filter(pl.col("op").is_not_null())
        .select("_business_key", "op", "old_hash", "new_hash")
        .sort("_business_key")
    )


def check_mass_delete(spec: EntitySpec, changes: pl.DataFrame, active: int, guard: GuardConfig):
    deletes = changes.filter(
        pl.col("op").is_in(pl.Series(["delete", "cascade_delete"]).implode())
    ).height
    if guard.allow_mass_delete or active < guard.min_rows or active == 0:
        return
    share = deletes / active
    if share > guard.threshold:
        raise BlockingError(
            "mass_delete_guard",
            f"{spec.name}: delivery would soft-delete {deletes} of {active} active rows "
            f"({share:.0%} > {guard.threshold:.0%}). Truncated or partial file? "
            "Re-run with --allow-mass-delete if this is intentional.",
            spec.name,
        )


def apply_changes(
    conn: psycopg.Connection,
    spec: EntitySpec,
    conformed: pl.DataFrame,
    *,
    run_id: int,
    delivery_id: str,
    guard: GuardConfig,
    valid_parent_keys: frozenset[str] | None = None,
) -> MergeResult:
    """Diff + guard + apply for one entity, inside the caller's transaction (Tx2)."""
    current = current_state(conn, spec)
    changes = plan_changes(conformed, current, valid_parent_keys=valid_parent_keys)
    active = current.filter(~pl.col("_is_deleted")).height
    check_mass_delete(spec, changes, active, guard)

    result = MergeResult(spec.name)
    counts = dict(changes.group_by("op").len().iter_rows())
    result.inserted = counts.get("insert", 0)
    result.updated = counts.get("update", 0)
    result.revived = counts.get("revive", 0)
    result.deleted = counts.get("delete", 0)
    result.cascade_deleted = counts.get("cascade_delete", 0)
    if changes.is_empty():
        return result

    casts = silver_column_casts(spec.name)
    silver_cols = [name for name, _ in casts]
    upsert_keys = changes.filter(
        pl.col("op").is_in(pl.Series(["insert", "update", "revive"]).implode())
    ).get_column("_business_key")
    upserts = conformed.filter(pl.col("_business_key").is_in(upsert_keys.implode()))

    if upserts.height:
        tmp = f"tmp_merge_{spec.name}"
        stage_cols = [*silver_cols, "_business_key", "_source_hash"]
        conn.execute(
            sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
                sql.Identifier(tmp),
                sql.SQL(", ").join(
                    sql.SQL("{} text").format(sql.Identifier(c)) for c in stage_cols
                ),
            )
        )
        copy_rows(conn, tmp, stage_cols, upserts.select(stage_cols).iter_rows())
        target_cols = [*silver_cols, "_business_key", "_source_hash", "_delivery_id",
                       "_first_seen_run", "_last_changed_run"]  # fmt: skip
        select_exprs = [
            sql.SQL("{}::{}").format(sql.Identifier(c), sql.SQL(cast)) for c, cast in casts
        ] + [
            sql.Identifier("_business_key"),
            sql.Identifier("_source_hash"),
            sql.Literal(delivery_id),
            sql.Literal(run_id),
            sql.Literal(run_id),
        ]
        update_cols = [*silver_cols, "_business_key", "_source_hash", "_delivery_id",
                       "_last_changed_run"]  # fmt: skip
        conn.execute(
            sql.SQL(
                "INSERT INTO {target} ({cols}) SELECT {exprs} FROM {tmp} "
                "ON CONFLICT ({pk}) DO UPDATE SET {updates}, "
                "_is_deleted = false, _deleted_by_run = NULL"
            ).format(
                target=sql.Identifier("silver", spec.name),
                cols=sql.SQL(", ").join(map(sql.Identifier, target_cols)),
                exprs=sql.SQL(", ").join(select_exprs),
                tmp=sql.Identifier(tmp),
                pk=sql.SQL(", ").join(map(sql.Identifier, PRIMARY_KEYS[spec.name])),
                updates=sql.SQL(", ").join(
                    sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c)) for c in update_cols
                ),
            )
        )

    delete_keys = changes.filter(
        pl.col("op").is_in(pl.Series(["delete", "cascade_delete"]).implode())
    ).get_column("_business_key")
    if delete_keys.len():
        conn.execute(
            sql.SQL(
                "UPDATE {} SET _is_deleted = true, _deleted_by_run = %(run)s, "
                "_last_changed_run = %(run)s WHERE _business_key = ANY(%(keys)s) "
                "AND NOT _is_deleted"
            ).format(sql.Identifier("silver", spec.name)),
            {"run": run_id, "keys": delete_keys.to_list()},
        )

    copy_rows(
        conn,
        "meta.change_log",
        ["run_id", "entity", "business_key", "op", "old_hash", "new_hash"],
        ((run_id, spec.name, key, op, old, new) for key, op, old, new in changes.iter_rows()),
    )
    return result
