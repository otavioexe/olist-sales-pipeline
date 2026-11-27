"""R18 / AE9 (replay from landing) and R17 / F4 (lineage)."""

import psycopg

from olist_pipeline.config import get_settings
from olist_pipeline.db import read_sql_file
from olist_pipeline.pipeline import RunOptions, replay, run_pipeline
from tests.builders import statement_example
from tests.integration.test_cdc import base


def exports(settings):
    return {p.name: p.read_bytes() for p in sorted(settings.results_dir.glob("*.csv"))}


def test_replay_after_wiping_the_database_reproduces_the_results(tmp_path, run, settings, db):
    """AE9 incl. a redelivery of an older snapshot (D1 -> D2 -> D1) and a rejected delivery."""
    d1, d2 = base(), base().set("orders", {"order_id": "X"}, order_status="delivered")
    assert run(d1.write(tmp_path / "d1")).status == "success"
    assert run(d2.write(tmp_path / "d2")).status == "success"
    assert run(statement_example().write(tmp_path / "bad", skip=("orders",))).status == "failed"
    assert run(d1.write(tmp_path / "d1-again")).status == "success"  # back to D1 state
    original = exports(settings)

    reports = replay(settings)  # wipes every schema, rebuilds from landing + ledger only
    assert [r.status for r in reports] == ["success"] * 3
    assert exports(settings) == original


def test_replay_reapplies_a_recorded_mass_delete_override(tmp_path, settings, db):
    strict = get_settings(**{**settings.__dict__, "mass_delete_min_rows": 3})
    d1 = base()
    run_pipeline(strict, RunOptions(d1.write(tmp_path / "d1"), dashboard=False))
    keep_a = {k: [r for r in v if r.get("order_id") in (None, "A")] for k, v in d1.rows.items()}
    from tests.builders import Delivery

    forced = run_pipeline(strict, RunOptions(Delivery(keep_a).write(tmp_path / "d2"),
                                             allow_mass_delete=True, dashboard=False))  # fmt: skip
    assert forced.status == "success"
    original = exports(strict)
    assert [r.status for r in replay(strict)] == ["success", "success"]
    assert exports(strict) == original


def test_lineage_query_traces_a_quarantined_row_to_its_file(tmp_path, run, db, settings):
    """F4: from an order id to quarantine rule, raw payload, bronze row and landing folder."""
    d = statement_example().item("B", 2, "p-stat", "-3.00", "0.00")
    assert run(d.write(tmp_path / "d")).status == "success"
    with psycopg.connect(db) as conn:
        rows = conn.execute(
            read_sql_file("queries/lineage_order.sql"), {"order_id": "B"}
        ).fetchall()
    quarantined = [r for r in rows if r[0] == "quarantine"]
    assert len(quarantined) == 1
    layer, entity, key, detail, source_file, row_number, landing_path = quarantined[0]
    assert (entity, key) == ("order_items", "B|2")
    assert "negative_price" in detail
    assert source_file == "olist_order_items_dataset.csv" and row_number == 5
    assert landing_path.startswith(str(settings.landing_dir))


def test_replay_refuses_to_wipe_the_database_while_a_run_holds_the_lock(tmp_path, run, settings, db,
                                                                        query):  # fmt: skip
    import pytest

    from olist_pipeline.errors import ConcurrentRunError
    from olist_pipeline.runlog import RUN_LOCK_ID

    assert run(base().write(tmp_path / "d1")).status == "success"
    with psycopg.connect(db, autocommit=True) as other:  # a run in progress elsewhere
        other.execute("SELECT pg_advisory_lock(%s)", (RUN_LOCK_ID,))
        with pytest.raises(ConcurrentRunError):
            replay(settings)
    assert query("SELECT count(*) FROM silver.orders") != [(0,)]  # nothing was dropped


def test_replay_heals_a_ledger_entry_lost_after_the_commit(tmp_path, run, settings, db):
    """Crash between Tx2 commit and the ledger append: the database is the source of truth."""
    from olist_pipeline.landing import read_ledger

    d1, d2 = base(), base().set("orders", {"order_id": "X"}, order_status="delivered")
    assert run(d1.write(tmp_path / "d1")).status == "success"
    # D2 is committed but its ledger line is never written (what a kill -9 would leave)
    assert run(d2.write(tmp_path / "d2"), record_ledger=False).status == "success"
    assert len(read_ledger(settings.landing_dir)) == 1
    original = exports(settings)

    assert [r.status for r in replay(settings)] == ["success", "success"]
    assert exports(settings) == original
    healed = read_ledger(settings.landing_dir)[-1]
    assert healed["healed"] is True and healed["outcome"] == "accepted"
    assert len(read_ledger(settings.landing_dir)) == 2  # healed once, not on every replay
    replay(settings)
    assert len(read_ledger(settings.landing_dir)) == 2
