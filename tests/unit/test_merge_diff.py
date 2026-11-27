"""The pure diff of the merge engine (no database)."""

import polars as pl
import pytest

from olist_pipeline.errors import BlockingError
from olist_pipeline.merge import GuardConfig, check_mass_delete, plan_changes
from olist_pipeline.sources import ORDERS


def incoming(*pairs):
    return pl.DataFrame(
        {"_business_key": [k for k, _ in pairs], "_source_hash": [h for _, h in pairs]},
        schema={"_business_key": pl.String, "_source_hash": pl.String},
    )


def current(*triples):
    return pl.DataFrame(
        {"_business_key": [k for k, _, _ in triples], "_source_hash": [h for _, h, _ in triples],
         "_is_deleted": [d for _, _, d in triples]},
        schema={"_business_key": pl.String, "_source_hash": pl.String, "_is_deleted": pl.Boolean},
    )  # fmt: skip


def ops(changes):
    return dict(zip(changes["_business_key"], changes["op"], strict=True))


def test_first_load_is_all_inserts():
    assert ops(plan_changes(incoming(("a", "h1"), ("b", "h2")), current())) == {
        "a": "insert", "b": "insert"}  # fmt: skip


def test_identical_snapshot_produces_no_changes():
    cur = current(("a", "h1", False), ("b", "h2", False))
    assert plan_changes(incoming(("a", "h1"), ("b", "h2")), cur).is_empty()


def test_update_delete_and_revive():
    cur = current(("a", "h1", False), ("b", "h2", False), ("c", "h3", True))
    changes = plan_changes(incoming(("a", "h1-new"), ("c", "h3")), cur)
    assert ops(changes) == {"a": "update", "b": "delete", "c": "revive"}


def test_already_deleted_row_absent_again_is_not_deleted_twice():
    assert plan_changes(incoming(), current(("a", "h1", True))).is_empty()


def test_child_delete_is_cascade_when_parent_order_is_gone():
    cur = current(("o1|1", "h", False), ("o2|1", "h", False))
    changes = plan_changes(incoming(), cur, valid_parent_keys=frozenset({"o1"}))
    assert ops(changes) == {"o1|1": "delete", "o2|1": "cascade_delete"}


def deletes(n):
    return pl.DataFrame({"op": ["delete"] * n})


def test_mass_delete_guard_blocks_large_share():
    with pytest.raises(BlockingError, match="60%"):
        check_mass_delete(ORDERS, deletes(60), 100, GuardConfig(0.5, 100))


def test_mass_delete_guard_respects_override_and_minimum_size():
    check_mass_delete(ORDERS, deletes(60), 100, GuardConfig(0.5, 100, allow_mass_delete=True))
    check_mass_delete(ORDERS, deletes(3), 4, GuardConfig(0.5, 100))  # too small to judge
    check_mass_delete(ORDERS, deletes(0), 0, GuardConfig(0.5, 0))  # empty entity: no div by 0
