"""Shared fixtures. Integration tests run against a dedicated PostgreSQL database
(TEST_DATABASE_URL, default: the `olist_test` database of the compose service), reset per test."""

from __future__ import annotations

import os
from pathlib import Path

import psycopg
import pytest

from olist_pipeline.config import get_settings
from olist_pipeline.db import apply_migrations, reset_database
from olist_pipeline.pipeline import RunOptions, RunReport, run_pipeline

TEST_DATABASE_URL = os.getenv(
    "TEST_DATABASE_URL", "postgresql://olist:olist@localhost:5433/olist_test"
)


@pytest.fixture(scope="session")
def database_available() -> str:
    try:
        psycopg.connect(TEST_DATABASE_URL, connect_timeout=3).close()
    except psycopg.OperationalError as exc:
        pytest.skip(f"test database unavailable ({exc}); run `make up`")
    return TEST_DATABASE_URL


@pytest.fixture
def db(database_available: str) -> str:
    reset_database(database_available)
    apply_migrations(database_available)
    return database_available


@pytest.fixture
def settings(db: str, tmp_path: Path):
    return get_settings(
        database_url=db,
        landing_dir=tmp_path / "landing",
        results_dir=tmp_path / "results",
        reports_dir=tmp_path / "reports",
        mass_delete_threshold=0.5,
        mass_delete_min_rows=100,
        alert_webhook_url=None,
        alert_smtp_host=None,
    )


@pytest.fixture
def run(settings):
    """run(folder, **options) -> RunReport, with the dashboard off unless asked for."""

    def _run(folder: Path, **options) -> RunReport:
        options.setdefault("dashboard", False)
        return run_pipeline(settings, RunOptions(input_dir=folder, **options))

    return _run


@pytest.fixture
def query(db: str):
    """query(sql, params) -> list of tuples, on a fresh connection."""

    def _query(sql: str, params: tuple | dict | None = None) -> list[tuple]:
        with psycopg.connect(db) as conn:
            return conn.execute(sql, params).fetchall()  # type: ignore[arg-type]

    return _query
