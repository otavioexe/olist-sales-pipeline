"""End-to-end run accounting and blocking failures (F1, AE6)."""

from tests.builders import statement_example


def test_full_run_records_reconciling_metrics(tmp_path, run, query):
    report = run(statement_example().write(tmp_path / "d"))
    assert report.status == "success" and report.outcome == "accepted"
    rows = query("SELECT entity, rows_read, rows_valid, rows_quarantined, duplicates_dropped, "
                 "rows_cascaded, inserted FROM meta.run_entity_metrics WHERE run_id = %s",
                 (report.run_id,))  # fmt: skip
    assert {r[0]: r[1] for r in rows} == {"customers": 3, "products": 2, "orders": 3,
                                          "order_items": 4, "order_payments": 3}  # fmt: skip
    for _, read, valid, quarantined, dups, cascaded, inserted in rows:
        assert read == valid + quarantined + dups + cascaded
        assert inserted == valid
    assert query("SELECT status, delivery_outcome FROM meta.pipeline_runs WHERE run_id = %s",
                 (report.run_id,)) == [("success", "accepted")]  # fmt: skip
    assert set(report.exports) == {"q1_sales_by_month_state", "q2_top_categories_by_month",
                                   "q3_payment_reconciliation"}  # fmt: skip


def test_missing_file_fails_without_touching_silver_or_gold(tmp_path, run, query, settings):
    """AE6: blocking failure -> run failed with a reason, layers unchanged, nothing archived."""
    assert run(statement_example().write(tmp_path / "ok")).status == "success"
    before = query("SELECT (SELECT count(*) FROM silver.orders), "
                   "(SELECT count(*) FROM gold.payment_reconciliation)")  # fmt: skip
    archived = sorted(settings.landing_dir.glob("*_*"))

    report = run(statement_example().write(tmp_path / "bad", skip=("order_payments",)))
    assert report.status == "failed"
    assert "olist_order_payments_dataset.csv" in report.error
    assert query("SELECT status, error IS NOT NULL FROM meta.pipeline_runs WHERE run_id = %s",
                 (report.run_id,)) == [("failed", True)]  # fmt: skip
    assert query("SELECT (SELECT count(*) FROM silver.orders), "
                 "(SELECT count(*) FROM gold.payment_reconciliation)") == before  # fmt: skip
    assert sorted(settings.landing_dir.glob("*_*")) == archived
    assert query("SELECT status FROM quality.check_results WHERE run_id = %s AND rule = "
                 "'files_present'", (report.run_id,)) == [("fail",)]  # fmt: skip


def test_dashboard_failure_is_a_warning_not_a_failed_run(tmp_path, run, monkeypatch):
    import olist_pipeline.dashboard.render as render

    def boom(_settings, _run_id=None):
        raise RuntimeError("template exploded")

    monkeypatch.setattr(render, "render_dashboard", boom)
    report = run(statement_example().write(tmp_path / "d"), dashboard=True)
    assert report.status == "success"
    assert any("template exploded" in w for w in report.warnings)
