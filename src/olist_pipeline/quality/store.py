"""Persistence of quality outcomes: quarantine (current state) and per-run check results."""

from __future__ import annotations

from collections.abc import Iterable

import polars as pl
import psycopg

from olist_pipeline.db import copy_rows
from olist_pipeline.quality.engine import QUARANTINE_COLUMNS
from olist_pipeline.quality.rules import CheckResult


def upsert_quarantine(
    conn: psycopg.Connection, frames: Iterable[pl.DataFrame], *, run_id: int, delivery_id: str
) -> int:
    """Upsert this run's quarantine records and deactivate the ones no longer observed.

    Identity is (entity, business_key, rule, source_hash) with NULLS NOT DISTINCT, so a rerun
    re-observes the same rows instead of inserting them again (R14).
    """
    conn.execute(
        "CREATE TEMP TABLE tmp_quarantine ("
        + ", ".join(f"{c} text" for c in QUARANTINE_COLUMNS)
        + ") ON COMMIT DROP"
    )
    staged = 0
    for frame in frames:
        staged += copy_rows(
            conn, "tmp_quarantine", QUARANTINE_COLUMNS, frame.select(QUARANTINE_COLUMNS).iter_rows()
        )
    conn.execute(
        """
        INSERT INTO quality.quarantine
            (entity, business_key, order_ref, rule, reason, source_hash, excluded_amount,
             payload, delivery_id, source_file, row_number, occurrences,
             first_seen_run, last_seen_run, is_active)
        SELECT entity, business_key, order_ref, rule, reason, source_hash,
               excluded_amount::numeric, payload::jsonb, %(delivery)s, source_file,
               row_number::integer, occurrences::integer, %(run)s, %(run)s, true
        FROM tmp_quarantine
        ON CONFLICT ON CONSTRAINT quarantine_identity DO UPDATE SET
            order_ref = EXCLUDED.order_ref,
            reason = EXCLUDED.reason,
            excluded_amount = EXCLUDED.excluded_amount,
            delivery_id = EXCLUDED.delivery_id,
            source_file = EXCLUDED.source_file,
            row_number = EXCLUDED.row_number,
            occurrences = EXCLUDED.occurrences,
            last_seen_run = EXCLUDED.last_seen_run,
            is_active = true
        """,
        {"run": run_id, "delivery": delivery_id},
    )
    conn.execute(
        "UPDATE quality.quarantine SET is_active = false WHERE is_active AND last_seen_run <> %s",
        (run_id,),
    )
    return staged


def write_check_results(
    conn: psycopg.Connection, run_id: int, results: Iterable[CheckResult]
) -> None:
    """Record rule outcomes (called on the autocommit connection so failed runs keep them)."""
    with conn.cursor() as cur:
        cur.executemany(
            """
            INSERT INTO quality.check_results
                (run_id, entity, rule, severity, description, failed_rows, total_rows, status)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, entity, rule) DO UPDATE SET
                failed_rows = EXCLUDED.failed_rows, total_rows = EXCLUDED.total_rows,
                status = EXCLUDED.status
            """,
            [
                (run_id, r.entity, r.rule, r.severity, r.description, r.failed_rows,
                 r.total_rows, r.status)
                for r in results
            ],
        )  # fmt: skip
