"""R14 / AE4: reruns never duplicate or change anything - proven through the real diff path."""

import psycopg

from tests.builders import Delivery, statement_example


def snapshot(db):
    with psycopg.connect(db) as conn:
        return {
            t: conn.execute(f"SELECT count(*) FILTER (WHERE NOT _is_deleted), count(*) FROM {t}").fetchone()
            for t in ("silver.customers", "silver.products", "silver.orders",
                      "silver.order_items", "silver.order_payments")
        } | {
            "quarantine": conn.execute(
                "SELECT count(*) FILTER (WHERE is_active), count(*) FROM quality.quarantine"
            ).fetchone(),
            "bronze_orders": conn.execute("SELECT count(*) FROM bronze.orders").fetchone(),
        }  # fmt: skip


def dirty() -> Delivery:
    d = statement_example()
    d.payment("A", None, "1.00")  # null key -> quarantined with NULL business key
    d.item("B", 2, "p-stat", "-1.00", "0.00")
    d.item("B", 2, "p-stat", "-1.00", "0.00")  # exact duplicate of an invalid row
    return d


def test_forced_rerun_changes_nothing(tmp_path, run, settings, db, query):
    folder = dirty().write(tmp_path / "d")
    assert run(folder).status == "success"
    before, exports = snapshot(db), {p.name: p.read_bytes() for p in settings.results_dir.iterdir()}
    report = run(folder, force=True)
    assert report.status == "success" and report.total_changes == 0
    assert snapshot(db) == before
    assert {p.name: p.read_bytes() for p in settings.results_dir.iterdir()} == exports
    second_run = report.run_id
    assert query("SELECT count(*) FROM meta.change_log WHERE run_id = %s", (second_run,)) == [(0,)]


def test_content_identical_file_with_crlf_changes_nothing(tmp_path, run, db):
    assert run(dirty().write(tmp_path / "lf")).status == "success"
    before = snapshot(db)
    report = run(dirty().write(tmp_path / "crlf", line_ending="\r\n"))
    assert report.status == "success" and report.total_changes == 0
    assert snapshot(db)["quarantine"] == before["quarantine"]


def silver_state(db):
    with psycopg.connect(db) as conn:
        return {
            t: conn.execute(
                f"SELECT _business_key, _source_hash FROM {t} WHERE NOT _is_deleted ORDER BY 1"
            ).fetchall()
            for t in ("silver.orders", "silver.order_items", "silver.order_payments",
                      "silver.customers", "silver.products")
        }  # fmt: skip


def test_merge_equals_full_rebuild_from_latest_snapshot(tmp_path, run, db, settings):
    """Property: D1 then D2 via merge == a fresh database that only ever saw D2."""
    d1 = statement_example()
    d2 = (d1.copy().set("orders", {"order_id": "C"}, order_status="delivered")
          .drop("order_payments", order_id="B").payment("C", 1, "33.00")
          .order("D", "c1").item("D", 1, "p-book", "15.00", "2.00").payment("D", 1, "17.00"))  # fmt: skip
    assert run(d1.write(tmp_path / "d1")).status == "success"
    assert run(d2.write(tmp_path / "d2")).status == "success"
    merged = silver_state(db)

    from olist_pipeline.db import apply_migrations, reset_database

    reset_database(db)
    apply_migrations(db)
    assert run(d2.write(tmp_path / "d2b")).status == "success"
    assert silver_state(db) == merged


def test_soft_deleted_row_that_reappears_is_revived_not_duplicated(tmp_path, run, query):
    d1 = statement_example()
    assert run(d1.write(tmp_path / "d1")).status == "success"
    assert (
        run(d1.copy().drop("order_payments", order_id="B").write(tmp_path / "d2")).status
        == "success"
    )
    report = run(d1.write(tmp_path / "d3"))
    payments = next(e for e in report.entities if e["entity"] == "order_payments")
    assert payments["revived"] == 1
    assert query("SELECT count(*), bool_or(_is_deleted) FROM silver.order_payments "
                 "WHERE order_id = 'B'") == [(1, False)]  # fmt: skip


def test_row_turning_invalid_then_fixed_moves_through_quarantine(tmp_path, run, query):
    good = statement_example()
    bad = good.copy().set("order_payments", {"order_id": "B"}, payment_value="oops")
    assert run(good.write(tmp_path / "1")).status == "success"
    assert run(bad.write(tmp_path / "2")).status == "success"
    assert query("SELECT _is_deleted FROM silver.order_payments WHERE order_id = 'B'") == [(True,)]
    assert query("SELECT count(*) FROM quality.quarantine WHERE is_active") == [(1,)]
    assert run(good.write(tmp_path / "3")).status == "success"
    assert query("SELECT _is_deleted FROM silver.order_payments WHERE order_id = 'B'") == [(False,)]
    assert query("SELECT count(*) FROM quality.quarantine WHERE is_active") == [(0,)]
