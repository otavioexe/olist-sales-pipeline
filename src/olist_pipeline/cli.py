"""Command-line interface: `olist-pipeline --help` (wrapped by the Makefile)."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated

import typer

from olist_pipeline.config import get_settings
from olist_pipeline.db import apply_migrations, connect, reset_database
from olist_pipeline.errors import PipelineError
from olist_pipeline.logs import configure_logging
from olist_pipeline.pipeline import RunOptions, RunReport, replay, run_pipeline

app = typer.Typer(add_completion=False, no_args_is_help=True, help=__doc__)


@app.callback()
def _main() -> None:
    configure_logging()


def _print_report(report: RunReport) -> None:
    color = typer.colors.GREEN if report.status == "success" else typer.colors.RED
    typer.secho(
        f"\nrun #{report.run_id}: {report.status.upper()}"
        + (
            f"  delivery={report.delivery_id[:12]} ({report.outcome})" if report.delivery_id else ""
        ),
        fg=color,
        bold=True,
    )
    if report.entities:
        header = ("entity", "read", "dup", "quar", "casc", "valid", "ins", "upd", "rev", "del")
        typer.echo(
            "  " + "".join(f"{h:>15}" if i == 0 else f"{h:>8}" for i, h in enumerate(header))
        )
        for e in report.entities:
            values = (e["entity"], e["rows_read"], e["duplicates_dropped"], e["rows_quarantined"],
                      e["rows_cascaded"], e["rows_valid"], e["inserted"], e["updated"],
                      e["revived"], e["deleted"])  # fmt: skip
            typer.echo(
                "  " + "".join(f"{v:>15}" if i == 0 else f"{v:>8}" for i, v in enumerate(values))
            )
        typer.echo(f"  changes applied: {report.total_changes}   "
                   f"active quarantine rows: {report.active_quarantine}")  # fmt: skip
    if report.gold:
        typer.echo(
            "  gold: " + ", ".join(f"{k.split('.')[-1]}={v}" for k, v in report.gold.items())
        )
    if report.exports:
        typer.echo(
            "  results/: " + ", ".join(f"{k}.csv ({v} rows)" for k, v in report.exports.items())
        )
    for warning in report.warnings:
        typer.secho(f"  warning: {warning}", fg=typer.colors.YELLOW)
    if report.error:
        typer.secho(f"  error: {report.error}", fg=typer.colors.RED)


@app.command("init-db")
def init_db(
    reset: Annotated[bool, typer.Option(help="Drop all pipeline schemas first.")] = False,
) -> None:
    """Apply database migrations (idempotent)."""
    settings = get_settings()
    if reset:
        reset_database(settings.database_url)
    applied = apply_migrations(settings.database_url)
    typer.echo(f"migrations applied: {', '.join(applied) if applied else 'none (up to date)'}")


@app.command()
def run(
    input_dir: Annotated[
        Path | None, typer.Option("--input", help="Folder with the 5 Olist CSVs.")
    ] = None,
    force: Annotated[
        bool, typer.Option(help="Record the run as a forced reprocess (every run diffs fully).")
    ] = False,
    allow_mass_delete: Annotated[
        bool, typer.Option(help="Bypass the CDC mass-delete guard (intentional large deletes).")
    ] = False,
    dashboard: Annotated[bool, typer.Option(help="Regenerate the HTML dashboard.")] = True,
) -> None:
    """Run the pipeline on one delivery: landing -> bronze -> silver -> gold -> results/."""
    settings = get_settings()
    apply_migrations(settings.database_url)
    report = run_pipeline(
        settings,
        RunOptions(
            input_dir=(input_dir or settings.raw_dir).resolve(), force=force,
            allow_mass_delete=allow_mass_delete, dashboard=dashboard,
        ),
    )  # fmt: skip
    _print_report(report)
    raise typer.Exit(0 if report.status == "success" else 1)


@app.command("replay")
def replay_cmd() -> None:
    """Wipe the database and rebuild it from the landing archive (accepted deliveries, in order)."""
    settings = get_settings()
    try:
        reports = replay(settings)
    except PipelineError as exc:
        typer.secho(f"replay failed: {exc}", fg=typer.colors.RED)
        raise typer.Exit(1) from exc
    for report in reports:
        _print_report(report)


@app.command()
def export() -> None:
    """Re-export the three answers from gold to results/."""
    from olist_pipeline.export import export_results

    settings = get_settings()
    with connect(settings.database_url) as conn:
        written = export_results(conn, settings.results_dir)
    typer.echo(", ".join(f"{k}.csv ({v} rows)" for k, v in written.items()))


@app.command("dashboard")
def dashboard_cmd() -> None:
    """Regenerate reports/dashboard.html from the current database."""
    from olist_pipeline.dashboard.render import render_dashboard

    path = render_dashboard(get_settings())
    typer.echo(f"dashboard written to {path}")


@app.command("make-delta")
def make_delta(
    out: Annotated[Path, typer.Option(help="Folder to write the new full delivery to.")],
    source: Annotated[
        Path | None,
        typer.Option("--from", help="Delivery folder to start from (default: last accepted)."),
    ] = None,
) -> None:
    """Build a CDC demo delivery (status change, new payment, removed order) and print expectations."""
    from olist_pipeline.demo import build_delta

    settings = get_settings()
    expectations = build_delta(settings, out.resolve(), source.resolve() if source else None)
    typer.echo(expectations)


if __name__ == "__main__":
    app()
