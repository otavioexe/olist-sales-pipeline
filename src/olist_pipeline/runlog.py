"""Run log (R16): every execution is recorded on its own autocommit connection, so a failed
run is always visible even when its data transaction was rolled back."""

from __future__ import annotations

import json
from collections.abc import Iterable

import psycopg
from psycopg.types.json import Jsonb

RUN_LOCK_ID = 727_100_010  # advisory lock: one pipeline run at a time per database


def start_run(
    conn: psycopg.Connection, command: str, *, input_dir: str | None, forced: bool,
    allow_mass_delete: bool,
) -> int:  # fmt: skip
    row = conn.execute(
        """INSERT INTO meta.pipeline_runs (command, input_dir, forced, allow_mass_delete)
           VALUES (%s, %s, %s, %s) RETURNING run_id""",
        (command, input_dir, forced, allow_mass_delete),
    ).fetchone()
    assert row is not None
    return int(row[0])


def set_delivery(conn: psycopg.Connection, run_id: int, delivery_id: str) -> None:
    conn.execute(
        "UPDATE meta.pipeline_runs SET delivery_id = %s WHERE run_id = %s", (delivery_id, run_id)
    )


def register_delivery(
    conn: psycopg.Connection, delivery_id: str, landing_path: str, files: dict[str, str],
    run_id: int,
) -> None:  # fmt: skip
    conn.execute(
        """INSERT INTO meta.deliveries (delivery_id, landing_path, files, first_seen_run)
           VALUES (%s, %s, %s, %s) ON CONFLICT (delivery_id) DO NOTHING""",
        (delivery_id, landing_path, Jsonb(files), run_id),
    )


def reject_delivery(conn: psycopg.Connection, delivery_id: str) -> None:
    """Mark rejected unless it was accepted before: a later failed rerun never downgrades it."""
    conn.execute(
        "UPDATE meta.deliveries SET status = 'rejected' WHERE delivery_id = %s "
        "AND status <> 'accepted'",
        (delivery_id,),
    )


def write_entity_metrics(conn: psycopg.Connection, run_id: int, rows: Iterable[dict]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            """INSERT INTO meta.run_entity_metrics
                 (run_id, entity, rows_read, duplicates_dropped, rows_quarantined, rows_cascaded,
                  rows_valid, inserted, updated, revived, deleted)
               VALUES (%(run_id)s, %(entity)s, %(rows_read)s, %(duplicates_dropped)s,
                       %(rows_quarantined)s, %(rows_cascaded)s, %(rows_valid)s, %(inserted)s,
                       %(updated)s, %(revived)s, %(deleted)s)
               ON CONFLICT (run_id, entity) DO UPDATE SET
                 rows_read = EXCLUDED.rows_read, duplicates_dropped = EXCLUDED.duplicates_dropped,
                 rows_quarantined = EXCLUDED.rows_quarantined,
                 rows_cascaded = EXCLUDED.rows_cascaded, rows_valid = EXCLUDED.rows_valid,
                 inserted = EXCLUDED.inserted, updated = EXCLUDED.updated,
                 revived = EXCLUDED.revived, deleted = EXCLUDED.deleted""",
            [{"run_id": run_id, **r} for r in rows],
        )


def finish_run(
    conn: psycopg.Connection, run_id: int, *, status: str, outcome: str | None,
    error: str | None = None, warnings: list[str] | None = None, summary: dict | None = None,
) -> None:  # fmt: skip
    conn.execute(
        """UPDATE meta.pipeline_runs
           SET status = %s, delivery_outcome = %s, error = %s, warnings = %s, summary = %s,
               finished_at = now()
           WHERE run_id = %s""",
        (status, outcome, error, Jsonb(warnings or []),
         Jsonb(json.loads(json.dumps(summary or {}, default=str))), run_id),
    )  # fmt: skip
