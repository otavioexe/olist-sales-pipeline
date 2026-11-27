"""PostgreSQL access: connections, the tiny migration runner and bulk COPY helpers."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path

import psycopg
from psycopg import sql

from olist_pipeline.config import SQL_DIR

MIGRATIONS_DIR = SQL_DIR / "migrations"
APP_SCHEMAS = ("bronze", "silver", "quality", "gold", "meta")


def connect(database_url: str, *, autocommit: bool = False) -> psycopg.Connection:
    conn = psycopg.connect(database_url, autocommit=autocommit)
    # Results must never depend on the client/session timezone (R19). Timestamps are stored
    # as `timestamp without time zone`, so this is belt-and-braces for any timestamptz math.
    conn.execute("SET TIME ZONE 'UTC'")
    if not autocommit:
        conn.commit()
    return conn


def apply_migrations(database_url: str, migrations_dir: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply `*.sql` files in lexical order, each exactly once. Returns the newly applied ones."""
    applied: list[str] = []
    with connect(database_url) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS meta")
        conn.execute(
            """CREATE TABLE IF NOT EXISTS meta.schema_migrations (
                   version    text PRIMARY KEY,
                   applied_at timestamptz NOT NULL DEFAULT now())"""
        )
        done = {r[0] for r in conn.execute("SELECT version FROM meta.schema_migrations")}
        for path in sorted(migrations_dir.glob("*.sql")):
            if path.name in done:
                continue
            conn.execute(path.read_text(encoding="utf-8"))  # type: ignore[arg-type]
            conn.execute("INSERT INTO meta.schema_migrations (version) VALUES (%s)", (path.name,))
            applied.append(path.name)
        conn.commit()
    return applied


def reset_database(database_url: str) -> None:
    """Drop every application schema (used by tests and by `replay`). Landing files are untouched."""
    with connect(database_url) as conn:
        conn.execute("SET lock_timeout = '10s'")
        for schema in APP_SCHEMAS:
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.commit()


def copy_rows(
    conn: psycopg.Connection,
    table: str,
    columns: Sequence[str],
    rows: Iterable[Sequence[object]],
) -> int:
    """Bulk-load rows with COPY (values are sent as text; None becomes NULL)."""
    schema, _, name = table.rpartition(".")
    target = sql.Identifier(schema, name) if schema else sql.Identifier(name)
    stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
        target, sql.SQL(", ").join(sql.Identifier(c) for c in columns)
    )
    count = 0
    with conn.cursor() as cur, cur.copy(stmt) as copy:
        for row in rows:
            copy.write_row(row)
            count += 1
    return count


def read_sql_file(relative: str) -> str:
    return (SQL_DIR / relative).read_text(encoding="utf-8")
