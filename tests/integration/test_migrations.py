from olist_pipeline.db import apply_migrations


def test_migrations_create_the_five_schemas(db, query):
    schemas = {r[0] for r in query("SELECT schema_name FROM information_schema.schemata")}
    assert {"bronze", "silver", "quality", "gold", "meta"} <= schemas
    tables = {r[0] for r in query(
        "SELECT table_schema || '.' || table_name FROM information_schema.tables "
        "WHERE table_schema IN ('silver', 'gold')")}  # fmt: skip
    assert "silver.order_items" in tables and "gold.payment_reconciliation" in tables


def test_applying_migrations_twice_is_a_no_op(db, query):
    before = query("SELECT count(*) FROM meta.schema_migrations")
    assert apply_migrations(db) == []
    assert query("SELECT count(*) FROM meta.schema_migrations") == before
