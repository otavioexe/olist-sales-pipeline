"""Orchestration of one pipeline run, and of `replay` (rebuild everything from landing).

    verify ──► land ──► Tx1: bronze ──► quality ──► Tx2: merge + quarantine + gold ──► exports
      │          │                         │              │ (all-or-nothing)            │
      └──────────┴──── BlockingError ──────┴──────────────┘                     dashboard (non-fatal)

The run log lives on a separate autocommit connection: whatever happens, the run row ends as
`success` or `failed` with a reason, and silver/gold are never partially updated.

The database commit (Tx2) and the landing ledger append cannot be one atomic step. The database
is the source of truth: before each run and before a replay, `heal_ledger` appends the entry a
crash may have left out (only the latest accepted run can be missing).
"""

from __future__ import annotations

import contextlib
import traceback
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import psycopg

from olist_pipeline import bronze, gold, landing, runlog
from olist_pipeline.config import Settings
from olist_pipeline.db import apply_migrations, connect, reset_database
from olist_pipeline.errors import BlockingError, ConcurrentRunError, PipelineError
from olist_pipeline.export import export_results
from olist_pipeline.logs import get_logger
from olist_pipeline.merge import GuardConfig, MergeResult, apply_changes
from olist_pipeline.quality.engine import EntityResult, ParentKeys, evaluate_entity
from olist_pipeline.quality.rules import CheckResult, RuleContext
from olist_pipeline.quality.store import upsert_quarantine, write_check_results
from olist_pipeline.silver import conform
from olist_pipeline.sources import ENTITIES

log = get_logger("pipeline")

FILE_LEVEL_CHECKS = ("files_present", "readable_file", "required_columns", "non_empty_file")


@dataclass
class RunOptions:
    input_dir: Path
    force: bool = False
    allow_mass_delete: bool = False
    export: bool = True
    dashboard: bool = True
    record_ledger: bool = True
    command: str = "run"
    lock_held: bool = False  # internal: `replay` already holds the run lock for the sequence


@dataclass
class RunReport:
    run_id: int
    started_at: str | None = None
    status: str = "running"
    delivery_id: str | None = None
    outcome: str | None = None
    error: str | None = None
    entities: list[dict] = field(default_factory=list)
    gold: dict[str, int] = field(default_factory=dict)
    exports: dict[str, int] = field(default_factory=dict)
    active_quarantine: int = 0
    warnings: list[str] = field(default_factory=list)

    @property
    def total_changes(self) -> int:
        return sum(
            e["inserted"] + e["updated"] + e["revived"] + e["deleted"] for e in self.entities
        )

    def summary(self) -> dict:
        return {
            "entities": self.entities,
            "gold": self.gold,
            "exports": self.exports,
            "active_quarantine": self.active_quarantine,
            "total_changes": self.total_changes,
        }


def _evaluate_all(
    frames: dict, known_orders: frozenset[str]
) -> tuple[dict[str, EntityResult], list[CheckResult]]:
    """Evaluate quality entity by entity, feeding parents' valid keys to their children."""
    results: dict[str, EntityResult] = {}
    ctx = RuleContext()
    parents = ParentKeys(known=known_orders)
    for spec in ENTITIES:
        result = evaluate_entity(spec, frames[spec.name], ctx, parents)
        results[spec.name] = result
        if spec.name == "customers":
            ctx = RuleContext(valid_customer_ids=result.valid_keys)
        elif spec.name == "products":
            ctx = RuleContext(ctx.valid_customer_ids, valid_product_ids=result.valid_keys)
        elif spec.name == "orders":
            parents = ParentKeys(
                valid=result.valid_keys, quarantined=result.quarantined_keys, known=known_orders
            )
    checks = [c for r in results.values() for c in r.checks]
    return results, checks


def _metrics(result: EntityResult, merged: MergeResult | None) -> dict:
    merged = merged or MergeResult(result.entity)
    return {
        "entity": result.entity,
        "rows_read": result.rows_read,
        "duplicates_dropped": result.duplicates_dropped,
        "rows_quarantined": result.rows_quarantined,
        "rows_cascaded": result.rows_cascaded,
        "rows_valid": result.rows_valid,
        "inserted": merged.inserted,
        "updated": merged.updated,
        "revived": merged.revived,
        "deleted": merged.deleted + merged.cascade_deleted,
    }


def _blocking_check(exc: BlockingError) -> CheckResult:
    return CheckResult(exc.entity or "*", exc.check, "blocking", exc.message, 1, 1)


def run_pipeline(settings: Settings, opts: RunOptions) -> RunReport:
    """Run one delivery end to end. Never raises for expected failures: returns a report."""
    log_conn = connect(settings.database_url, autocommit=True)
    try:
        if not opts.lock_held:
            try:
                _acquire_run_lock(log_conn)
            except ConcurrentRunError as exc:
                return _refused_run(settings, opts, log_conn, exc)
        if opts.record_ledger:
            heal_ledger(settings, log_conn)
        run_id = runlog.start_run(
            log_conn, opts.command, input_dir=str(opts.input_dir), forced=opts.force,
            allow_mass_delete=opts.allow_mass_delete,
        )  # fmt: skip
        report = RunReport(run_id=run_id, started_at=_started_at(log_conn, run_id))
        log.info("run started", extra={"run_id": run_id, "input": str(opts.input_dir)})
        try:
            _execute(settings, opts, log_conn, report)
        except BlockingError as exc:
            report.status, report.outcome, report.error = "failed", None, exc.message
            write_check_results(log_conn, run_id, [_blocking_check(exc)])
            if report.delivery_id:
                report.outcome = "rejected"
                runlog.reject_delivery(log_conn, report.delivery_id)
                _ledger(settings, opts, report)
            log.error("run blocked", extra={"run_id": run_id, "check": exc.check,
                                            "reason": exc.message})  # fmt: skip
        except Exception as exc:
            report.status, report.error = "failed", f"{type(exc).__name__}: {exc}"
            log.error("run crashed", extra={"run_id": run_id, "trace": traceback.format_exc()})
            if report.delivery_id and report.outcome is None:  # crashed before its commit
                report.outcome = "rejected"
                runlog.reject_delivery(log_conn, report.delivery_id)
                _ledger(settings, opts, report)
        _finish(log_conn, report)
        # 7. dashboard is a convenience layer: failure is a warning, never a failed run (R20).
        #    Rendered after the run row is final, so the page shows this run as finished.
        if report.status == "success" and opts.dashboard:
            _render_dashboard(settings, log_conn, report)
        _alert(settings, report)
        return report
    finally:
        if not opts.lock_held:
            log_conn.execute("SELECT pg_advisory_unlock_all()")
        log_conn.close()


def _refused_run(
    settings: Settings, opts: RunOptions, log_conn: psycopg.Connection, exc: ConcurrentRunError
) -> RunReport:
    """Another run holds the lock: record the refused run (the run log keeps every attempt)."""
    run_id = runlog.start_run(
        log_conn, opts.command, input_dir=str(opts.input_dir), forced=opts.force,
        allow_mass_delete=opts.allow_mass_delete,
    )  # fmt: skip
    report = RunReport(run_id=run_id, status="failed", error=str(exc))
    _finish(log_conn, report)
    log.error("run refused", extra={"run_id": run_id, "reason": str(exc)})
    _alert(settings, report)
    return report


def _acquire_run_lock(conn: psycopg.Connection) -> None:
    locked = conn.execute("SELECT pg_try_advisory_lock(%s)", (runlog.RUN_LOCK_ID,))
    if not locked.fetchone()[0]:  # type: ignore[index]
        raise ConcurrentRunError("another pipeline run is in progress on this database")


def _started_at(conn: psycopg.Connection, run_id: int) -> str:
    row = conn.execute(
        "SELECT started_at FROM meta.pipeline_runs WHERE run_id = %s", (run_id,)
    ).fetchone()
    return row[0].isoformat()  # type: ignore[index]


def _finish(conn: psycopg.Connection, report: RunReport) -> None:
    runlog.finish_run(
        conn, report.run_id, status=report.status, outcome=report.outcome, error=report.error,
        warnings=report.warnings, summary=report.summary(),
    )  # fmt: skip


def _render_dashboard(settings: Settings, log_conn: psycopg.Connection, report: RunReport) -> None:
    try:
        from olist_pipeline.dashboard.render import render_dashboard

        render_dashboard(settings, report.run_id)
    except Exception as exc:
        report.warnings.append(f"dashboard not generated: {type(exc).__name__}: {exc}")
        log.warning("dashboard failed", extra={"run_id": report.run_id, "error": str(exc)})
        _finish(log_conn, report)  # persist the warning on the run row


def _execute(
    settings: Settings, opts: RunOptions, log_conn: psycopg.Connection, report: RunReport
) -> None:
    run_id = report.run_id
    # 1. file-level verification (blocking) - nothing is archived for an invalid delivery
    verified = landing.verify_inputs(opts.input_dir)
    # 2. landing: immutable archive (once per distinct delivery)
    delivery = landing.archive(opts.input_dir, settings.landing_dir)
    report.delivery_id = delivery.delivery_id
    runlog.set_delivery(log_conn, run_id, delivery.delivery_id)
    runlog.register_delivery(
        log_conn, delivery.delivery_id, str(delivery.path), delivery.files, run_id
    )
    frames = {s.name: bronze.with_lineage(verified.frames[s.name], s) for s in ENTITIES}

    with connect(settings.database_url) as conn:
        # 3. Tx1 - bronze partition for this delivery (kept even if later steps fail)
        for spec in ENTITIES:
            bronze.load_partition(
                conn, spec, frames[spec.name], run_id=run_id, delivery_id=delivery.delivery_id
            )
        conn.commit()

        # 4. quality (in memory)
        known_orders = frozenset(r[0] for r in conn.execute("SELECT order_id FROM silver.orders"))
        results, checks = _evaluate_all(frames, known_orders)
        write_check_results(log_conn, run_id, checks)

        # 5. Tx2 - merge every entity, quarantine, gold, accept delivery: all or nothing
        guard = GuardConfig(
            settings.mass_delete_threshold, settings.mass_delete_min_rows, opts.allow_mass_delete
        )
        merged: dict[str, MergeResult] = {}
        valid_orders = results["orders"].valid_keys
        try:
            for spec in ENTITIES:
                merged[spec.name] = apply_changes(
                    conn, spec, conform(spec, results[spec.name].valid), run_id=run_id,
                    delivery_id=delivery.delivery_id, guard=guard,
                    valid_parent_keys=valid_orders if spec.parent else None,
                )  # fmt: skip
            upsert_quarantine(
                conn, (r.quarantine for r in results.values()), run_id=run_id,
                delivery_id=delivery.delivery_id,
            )  # fmt: skip
            report.gold = gold.rebuild(conn, run_id)
            conn.execute(
                "UPDATE meta.deliveries SET status = 'accepted', accepted_run = %s "
                "WHERE delivery_id = %s",
                (run_id, delivery.delivery_id),
            )
            conn.commit()
            report.outcome = "accepted"  # from here on, a later failure never rejects it
        except BaseException:
            conn.rollback()
            merged.clear()  # nothing was applied: metrics must not report rolled-back changes
            raise
        finally:
            report.entities = [_metrics(results[s.name], merged.get(s.name)) for s in ENTITIES]
            runlog.write_entity_metrics(log_conn, run_id, report.entities)

        blocking_passed = [
            CheckResult("*", name, "blocking", "file-level verification", 0, 1)
            for name in FILE_LEVEL_CHECKS
        ] + [
            CheckResult(s.name, "mass_delete_guard", "blocking", "CDC mass-delete guard", 0, 1)
            for s in ENTITIES
        ]
        write_check_results(log_conn, run_id, blocking_passed)
        report.active_quarantine = conn.execute(
            "SELECT count(*) FROM quality.quarantine WHERE is_active"
        ).fetchone()[0]  # type: ignore[index]
        _ledger(settings, opts, report)

        # 6. exports are part of the deliverable: a failure fails the run (data stays committed)
        if opts.export:
            report.exports = export_results(conn, settings.results_dir)

    report.status = "success"
    log.info("run finished", extra={"run_id": run_id, "changes": report.total_changes})


def _ledger(settings: Settings, opts: RunOptions, report: RunReport) -> None:
    if not opts.record_ledger or not report.delivery_id:
        return
    landing.append_ledger(
        settings.landing_dir,
        {
            "run_id": report.run_id,
            "delivery_id": report.delivery_id,
            "outcome": report.outcome,
            "allow_mass_delete": opts.allow_mass_delete,
            "run_started_at": report.started_at,
            "recorded_at": datetime.now(UTC).isoformat(),
        },
    )


def heal_ledger(settings: Settings, conn: psycopg.Connection) -> bool:
    """Append the ledger entry of an accepted run whose process died right after its commit.

    Runs hold the run lock, so only the most recent accepted run can be missing: compare it
    with the last accepted ledger entry. Replay runs are never ledgered, so they are skipped.
    Returns True when an entry was appended.
    """
    # `accepted_run` is written inside Tx2, so it is set even when the process died before
    # `finish_run`; the latest accepted run is always the max of it.
    row = conn.execute(
        """SELECT r.run_id, d.delivery_id, r.allow_mass_delete, r.started_at
           FROM meta.deliveries d JOIN meta.pipeline_runs r ON r.run_id = d.accepted_run
           WHERE r.command <> 'replay'
           ORDER BY r.run_id DESC LIMIT 1"""
    ).fetchone()
    if row is None:
        return False
    run_id, delivery_id, allow_mass_delete, started_at = row
    accepted = [e for e in landing.read_ledger(settings.landing_dir) if e["outcome"] == "accepted"]
    last = accepted[-1] if accepted else None
    if (
        last is not None
        and last["run_id"] == run_id
        and last["delivery_id"] == delivery_id
        and (last.get("run_started_at") in (None, started_at.isoformat()))
    ):
        return False
    landing.append_ledger(
        settings.landing_dir,
        {
            "run_id": run_id,
            "delivery_id": delivery_id,
            "outcome": "accepted",
            "allow_mass_delete": allow_mass_delete,
            "run_started_at": started_at.isoformat(),
            "recorded_at": datetime.now(UTC).isoformat(),
            "healed": True,
        },
    )
    log.warning("ledger healed", extra={"run_id": run_id, "delivery_id": delivery_id})
    return True


def _alert(settings: Settings, report: RunReport) -> None:
    try:
        from olist_pipeline.alerts import emit_run_alerts

        emit_run_alerts(settings, report)
    except ImportError:
        pass
    except Exception as exc:  # alerting must never break a run
        log.warning("alerting failed", extra={"run_id": report.run_id, "error": str(exc)})


def replay(settings: Settings) -> list[RunReport]:
    """Rebuild the database from the landing archive alone (R18).

    Re-applies, in their original order and with their original flags, the deliveries the
    ledger records as accepted. Rejected deliveries are skipped.
    """
    # Hold the run lock for the whole sequence: no run may write while schemas are dropped.
    with connect(settings.database_url, autocommit=True) as lock_conn:
        _acquire_run_lock(lock_conn)
        try:
            with contextlib.suppress(psycopg.errors.UndefinedTable):  # empty database
                heal_ledger(settings, lock_conn)
            return _replay_locked(settings)
        finally:
            lock_conn.execute("SELECT pg_advisory_unlock_all()")


def _replay_locked(settings: Settings) -> list[RunReport]:
    entries = [e for e in landing.read_ledger(settings.landing_dir) if e["outcome"] == "accepted"]
    if not entries:
        raise PipelineError(f"nothing to replay: no accepted delivery in {settings.landing_dir}")
    reset_database(settings.database_url)
    apply_migrations(settings.database_url)
    reports = []
    for index, entry in enumerate(entries):
        path = landing.find_delivery(settings.landing_dir, str(entry["delivery_id"]))
        if path is None:
            raise PipelineError(f"delivery {entry['delivery_id']} missing from landing")
        last = index == len(entries) - 1
        report = run_pipeline(
            settings,
            RunOptions(
                input_dir=path, allow_mass_delete=bool(entry.get("allow_mass_delete")),
                export=last, dashboard=last, record_ledger=False, command="replay",
                lock_held=True,
            ),
        )  # fmt: skip
        reports.append(report)
        if report.status != "success":
            raise PipelineError(f"replay stopped at delivery {entry['delivery_id']}: "
                                f"{report.error}")  # fmt: skip
    return reports
