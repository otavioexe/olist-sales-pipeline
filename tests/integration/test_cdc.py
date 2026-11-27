"""R15 / AE5 / AE6: incremental full-snapshot deliveries apply exactly their delta."""

from decimal import Decimal

from olist_pipeline.demo import build_delta
from tests.builders import Delivery, statement_example


def base() -> Delivery:
    """D1: X shipped, Y balanced, Z delivered, plus the statement example."""
    return (
        statement_example()
        .order("X", "c1", status="shipped").item("X", 1, "p-book", "20.00", "2.00")
        .payment("X", 1, "22.00")
        .order("Y", "c2").item("Y", 1, "p-stat", "15.00", "1.00").payment("Y", 1, "16.00")
        .order("Z", "c3").item("Z", 1, "p-book", "70.00", "7.00").payment("Z", 1, "77.00")
    )  # fmt: skip


def trail(query, run_id):
    return sorted(query("SELECT entity, business_key, op FROM meta.change_log WHERE run_id = %s",
                        (run_id,)))  # fmt: skip


def test_delta_applies_exactly_the_changes(tmp_path, run, query):
    """AE5: X shipped->delivered, extra payment on Y, Z removed with its children."""
    d1 = base()
    assert run(d1.write(tmp_path / "d1")).status == "success"
    d2 = (d1.copy().set("orders", {"order_id": "X"}, order_status="delivered")
          .payment("Y", 2, "10.00")
          .drop("orders", order_id="Z").drop("order_items", order_id="Z")
          .drop("order_payments", order_id="Z"))  # fmt: skip
    report = run(d2.write(tmp_path / "d2"))
    assert report.status == "success"

    assert trail(query, report.run_id) == [
        ("order_items", "Z|1", "cascade_delete"),
        ("order_payments", "Y|2", "insert"),
        ("order_payments", "Z|1", "cascade_delete"),
        ("orders", "X", "update"),
        ("orders", "Z", "delete"),
    ]
    # Q1: + X (20.00), - Z (70.00) -> 150 + 15 + 20 = 185 over A, B, X, Y
    assert query("SELECT sales_value, orders FROM gold.sales_by_month_state") == [
        (Decimal("185.00"), 4)]  # fmt: skip
    # Q3: Y now overpaid by 10.00; Z gone everywhere
    q3 = dict(query("SELECT order_id, reason FROM gold.payment_reconciliation"))
    assert q3 == {"B": "amount_mismatch", "C": "no_payment", "Y": "amount_mismatch"}
    assert query("SELECT bool_and(_is_deleted) FROM silver.order_items WHERE order_id = 'Z'") == [
        (True,)]  # fmt: skip

    rerun = run(d2.write(tmp_path / "d2-again"), force=True)
    assert rerun.total_changes == 0


def test_children_left_behind_by_a_removed_order_are_cascaded_not_quarantined(tmp_path, run, query):
    d1 = base()
    assert run(d1.write(tmp_path / "d1")).status == "success"
    report = run(d1.copy().drop("orders", order_id="Z").write(tmp_path / "d2"))  # children stay
    assert report.status == "success"
    assert query("SELECT count(*) FROM quality.quarantine WHERE is_active") == [(0,)]
    assert ("order_payments", "Z|1", "cascade_delete") in trail(query, report.run_id)


def test_truncated_delivery_trips_the_mass_delete_guard(tmp_path, settings, query):
    """AE6: most orders missing -> blocking, nothing applied; the override applies it."""
    from olist_pipeline.config import get_settings
    from olist_pipeline.pipeline import RunOptions, run_pipeline

    strict = get_settings(**{**settings.__dict__, "mass_delete_min_rows": 3})
    d1 = base()
    assert (
        run_pipeline(strict, RunOptions(d1.write(tmp_path / "d1"), dashboard=False)).status
        == "success"
    )
    truncated = Delivery(
        {k: [r for r in v if r.get("order_id") in (None, "A")] for k, v in d1.rows.items()}
    ).customer("c-new")  # merged before orders trip the guard, then rolled back
    before = query("SELECT count(*) FROM silver.orders WHERE NOT _is_deleted")
    blocked = run_pipeline(strict, RunOptions(truncated.write(tmp_path / "d2"), dashboard=False))
    assert blocked.status == "failed"
    assert "would soft-delete" in blocked.error
    assert blocked.outcome == "rejected"
    assert query("SELECT entity, status FROM quality.check_results WHERE run_id = %s "
                 "AND rule = 'mass_delete_guard'", (blocked.run_id,)) == [("orders", "fail")]  # fmt: skip
    assert query("SELECT count(*) FROM silver.orders WHERE NOT _is_deleted") == before
    # the run log never reports changes that were rolled back
    assert blocked.total_changes == 0
    assert query("SELECT sum(inserted + updated + revived + deleted) FROM meta.run_entity_metrics "
                 "WHERE run_id = %s", (blocked.run_id,)) == [(0,)]  # fmt: skip
    assert query("SELECT count(*) FROM silver.customers WHERE customer_id = 'c-new'") == [(0,)]

    forced = run_pipeline(
        strict,
        RunOptions(truncated.write(tmp_path / "d3"), allow_mass_delete=True, dashboard=False),
    )
    assert forced.status == "success"
    assert query("SELECT count(*) FROM silver.orders WHERE NOT _is_deleted") == [(1,)]


def test_demo_delta_generator_produces_a_valid_full_delivery(tmp_path, run, settings, query):
    d1 = base()
    assert run(d1.write(tmp_path / "d1")).status == "success"
    text = build_delta(settings, tmp_path / "delta")
    assert "shipped -> delivered" in text and "amount_mismatch" in text
    report = run(tmp_path / "delta")
    assert report.status == "success"
    ops = dict(query("SELECT op, count(*) FROM meta.change_log WHERE run_id = %s GROUP BY op",
                     (report.run_id,)))  # fmt: skip
    assert ops["update"] == 1 and ops["insert"] == 1 and ops["delete"] == 1
