"""Bronze: the delivered rows exactly as received (text), plus lineage and a source-row hash.

Bronze makes raw rows queryable in SQL for investigations (F4) and is reloaded per delivery:
loading the same delivery again replaces its partition, so it never duplicates.
"""

from __future__ import annotations

import polars as pl
import psycopg

from olist_pipeline.db import copy_rows
from olist_pipeline.sources import EntitySpec, source_row_hash

LINEAGE_COLUMNS = ("_run_id", "_delivery_id", "_source_file", "_row_number", "_source_hash")


def with_lineage(frame: pl.DataFrame, spec: EntitySpec) -> pl.DataFrame:
    """Add `_row_number` (1-based data row) and the stable `_source_hash` of each source row."""
    hashes = [source_row_hash(row) for row in frame.select(spec.columns).iter_rows()]
    return frame.with_columns(
        pl.int_range(1, frame.height + 1, dtype=pl.Int32).alias("_row_number"),
        pl.Series("_source_hash", hashes, dtype=pl.String),
    )


def load_partition(
    conn: psycopg.Connection,
    spec: EntitySpec,
    frame: pl.DataFrame,
    *,
    run_id: int,
    delivery_id: str,
) -> int:
    """Replace this delivery's partition in bronze (caller owns the transaction)."""
    conn.execute(f"DELETE FROM {spec.bronze_table} WHERE _delivery_id = %s", (delivery_id,))
    rows = (
        (*values, run_id, delivery_id, spec.file_name, row_number, source_hash)
        for *values, row_number, source_hash in frame.select(
            [*spec.columns, "_row_number", "_source_hash"]
        ).iter_rows()
    )
    return copy_rows(conn, spec.bronze_table, [*spec.columns, *LINEAGE_COLUMNS], rows)
