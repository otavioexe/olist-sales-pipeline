"""Runtime settings, read from environment variables (optionally from a local `.env` file).

Only a handful of knobs exist on purpose: the pipeline should behave the same on every machine.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SQL_DIR = PROJECT_ROOT / "sql"


def _load_dotenv(path: Path) -> None:
    """Minimal `.env` loader (KEY=VALUE lines). Real environment variables always win."""
    if not path.is_file():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ.setdefault(key.strip(), value.strip())


_load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class Settings:
    database_url: str = field(
        default_factory=lambda: os.getenv(
            "DATABASE_URL", "postgresql://olist:olist@localhost:5433/olist"
        )
    )
    raw_dir: Path = field(default_factory=lambda: PROJECT_ROOT / os.getenv("RAW_DIR", "data/raw"))
    landing_dir: Path = field(
        default_factory=lambda: PROJECT_ROOT / os.getenv("LANDING_DIR", "data/landing")
    )
    results_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "results")
    reports_dir: Path = field(default_factory=lambda: PROJECT_ROOT / "reports")
    mass_delete_threshold: float = field(
        default_factory=lambda: float(os.getenv("MASS_DELETE_THRESHOLD", "0.5"))
    )
    mass_delete_min_rows: int = field(
        default_factory=lambda: int(os.getenv("MASS_DELETE_MIN_ROWS", "100"))
    )
    alert_webhook_url: str | None = field(
        default_factory=lambda: os.getenv("ALERT_WEBHOOK_URL") or None
    )
    # Email alerts (off unless a host is set). Plain SMTP, meant for a local catcher (Mailpit).
    alert_smtp_host: str | None = field(
        default_factory=lambda: os.getenv("ALERT_SMTP_HOST") or None
    )
    alert_smtp_port: int = field(
        default_factory=lambda: int(os.getenv("ALERT_SMTP_PORT") or "1025")
    )
    alert_email_from: str = field(
        default_factory=lambda: os.getenv("ALERT_EMAIL_FROM") or "olist-pipeline@localhost"
    )
    alert_email_to: str = field(
        default_factory=lambda: os.getenv("ALERT_EMAIL_TO") or "data-team@localhost"
    )


def get_settings(**overrides: object) -> Settings:
    """Build settings from the environment, with explicit overrides (used by tests and the CLI)."""
    base = Settings()
    if not overrides:
        return base
    values = {f: getattr(base, f) for f in base.__dataclass_fields__}
    values.update(overrides)
    return Settings(**values)  # type: ignore[arg-type]
