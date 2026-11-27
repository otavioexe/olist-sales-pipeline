"""Quality engine on tiny in-memory frames (no database)."""

import polars as pl

from olist_pipeline.bronze import with_lineage
from olist_pipeline.quality.engine import ParentKeys, evaluate_entity
from olist_pipeline.quality.rules import RuleContext
from olist_pipeline.sources import ORDER_ITEMS, ORDER_PAYMENTS, ORDERS, PRODUCTS


def frame(spec, rows):
    data = {c: [r.get(c) for r in rows] for c in spec.columns}
    return with_lineage(pl.DataFrame(data, schema={c: pl.String for c in spec.columns}), spec)


def item(order="o1", item_id="1", product="p1", price="10.00", freight="1.00"):
    return {"order_id": order, "order_item_id": item_id, "product_id": product,
            "seller_id": "s", "shipping_limit_date": "2018-01-01 00:00:00",
            "price": price, "freight_value": freight}  # fmt: skip


def payment(order="o1", seq="1", value="11.00", ptype="credit_card", inst="1"):
    return {"order_id": order, "payment_sequential": seq, "payment_type": ptype,
            "payment_installments": inst, "payment_value": value}  # fmt: skip


PARENTS = ParentKeys(valid=frozenset({"o1"}))
CTX = RuleContext(valid_product_ids=frozenset({"p1"}))


def rules_hit(result):
    return sorted(result.quarantine.get_column("rule").to_list())


def test_clean_rows_are_all_valid():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(), item(item_id="2")]),
                             CTX, PARENTS)  # fmt: skip
    assert (result.rows_valid, result.rows_quarantined, result.duplicates_dropped) == (2, 0, 0)
    assert all(c.status == "pass" for c in result.checks)


def test_identical_units_differing_only_by_item_id_are_both_kept():
    """AE3: Olist has no quantity column - two units are two rows, never deduplicated."""
    rows = [item(item_id="1"), item(item_id="2")]  # same product, price and freight
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert result.rows_valid == 2
    assert result.duplicates_dropped == 0


def test_exact_duplicate_row_is_collapsed_and_counted():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(), item()]), CTX, PARENTS)
    assert (result.rows_valid, result.duplicates_dropped) == (1, 1)


def test_same_key_with_different_content_quarantines_both_rows():
    rows = [item(price="10.00"), item(price="12.00")]  # same (order_id, order_item_id)
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert result.rows_valid == 0
    assert rules_hit(result) == ["conflicting_duplicate_key", "conflicting_duplicate_key"]


def test_negative_price_is_quarantined_with_reason_and_excluded_amount():
    """AE7 (engine part): the bad item is held back, the order's other item loads."""
    rows = [item(item_id="1", price="-5.00"), item(item_id="2")]
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert result.rows_valid == 1
    record = result.quarantine.row(0, named=True)
    assert record["rule"] == "negative_price"
    assert record["reason"] == "price is negative"
    assert record["order_ref"] == "o1"
    assert record["excluded_amount"] == "-4.00"  # price + freight, exact


def test_negative_zero_is_not_negative():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(price="-0.00")]), CTX, PARENTS)
    assert result.rows_valid == 1


def test_unparseable_payment_is_quarantined_and_payload_preserved():
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, [payment(value="12,50")]),
                             CTX, PARENTS)  # fmt: skip
    record = result.quarantine.row(0, named=True)
    assert record["rule"] == "invalid_payment_value"
    assert record["excluded_amount"] is None  # unparseable money cannot be summed
    assert '"payment_value": "12,50"' in record["payload"]


def test_row_failing_two_rules_is_one_quarantined_row_with_two_records():
    rows = [item(item_id="1", price="-5.00", freight="abc")]
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert result.rows_quarantined == 1
    assert rules_hit(result) == ["invalid_freight", "negative_price"]


def test_child_of_unknown_order_is_orphan():
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, [payment(order="ghost")]),
                             CTX, PARENTS)  # fmt: skip
    assert rules_hit(result) == ["orphan_row"]


def test_child_of_quarantined_order_is_held_back_with_it():
    parents = ParentKeys(valid=frozenset(), quarantined=frozenset({"o1"}))
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, [payment()]), CTX, parents)
    assert rules_hit(result) == ["parent_quarantined"]


def test_child_of_order_no_longer_delivered_is_cascaded_not_quarantined():
    parents = ParentKeys(valid=frozenset(), known=frozenset({"o1"}))
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, [payment()]), CTX, parents)
    assert (result.rows_valid, result.rows_quarantined, result.rows_cascaded) == (0, 0, 1)


def test_missing_category_is_a_warning_not_a_rejection():
    rows = [{"product_id": "p1", "product_category_name": None}]
    result = evaluate_entity(PRODUCTS, frame(PRODUCTS, rows), CTX)
    assert result.rows_valid == 1
    check = next(c for c in result.checks if c.rule == "missing_category")
    assert (check.failed_rows, check.status) == (1, "warn")


def test_unparseable_purchase_timestamp_quarantines_the_order():
    rows = [{"order_id": "o1", "customer_id": "c1", "order_status": "delivered",
             "order_purchase_timestamp": "15/01/2018"}]  # fmt: skip
    result = evaluate_entity(ORDERS, frame(ORDERS, rows), RuleContext())
    assert rules_hit(result) == ["invalid_purchase_timestamp"]


def test_null_key_is_quarantined():
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, [payment(seq=None)]),
                             CTX, PARENTS)  # fmt: skip
    assert "null_key" in rules_hit(result)


def test_more_than_two_decimals_is_kept_exactly_with_warning():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(price="10.005")]), CTX, PARENTS)
    assert result.valid.get_column("price").to_list() == ["10.005"]  # never rounded
    check = next(c for c in result.checks if c.rule == "more_than_2_decimals")
    assert check.failed_rows == 1


def test_counts_reconcile_read_rows():
    rows = [item(item_id="1"), item(item_id="1"), item(item_id="2", price="x"),
            item(order="ghost", item_id="3")]  # fmt: skip
    r = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert r.rows_read == r.rows_valid + r.rows_quarantined + r.duplicates_dropped + r.rows_cascaded


# --- review fixes: integer range, canonical keys, non-finite money ----------------------


def test_integer_key_out_of_postgres_range_is_quarantined_not_a_crash():
    rows = [payment(seq="1"), payment(seq="3000000000"), payment(seq="99999999999999999999")]
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, rows), CTX, PARENTS)
    assert result.rows_valid == 1
    assert rules_hit(result) == ["invalid_payment_sequential"] * 2


def test_largest_postgres_integer_is_still_valid():
    rows = [payment(seq="2147483647")]
    assert (
        evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, rows), CTX, PARENTS).rows_valid == 1
    )


def test_leading_zeros_are_the_same_key_as_in_the_silver_primary_key():
    """'01' and '1' are one silver PK (order_item_id::integer): different content conflicts."""
    rows = [item(item_id="1", price="10.00"), item(item_id="01", price="99.00")]
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert result.rows_valid == 0
    assert rules_hit(result) == ["conflicting_duplicate_key"] * 2
    assert result.quarantined_keys == frozenset({"o1|1"})


def test_leading_zero_alone_is_normalised_in_the_business_key():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(item_id="007")]), CTX, PARENTS)
    assert result.valid_keys == frozenset({"o1|7"})


def test_non_finite_money_is_quarantined_with_no_excluded_amount():
    rows = [payment(seq="1", value="NaN"), payment(seq="2", value="Infinity")]
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, rows), CTX, PARENTS)
    assert result.rows_valid == 0
    assert result.quarantine.get_column("excluded_amount").to_list() == [None, None]


def test_signalling_nan_price_does_not_crash_the_engine():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(price="sNaN")]), CTX, PARENTS)
    assert rules_hit(result) == ["invalid_price"]
    assert result.quarantine.get_column("excluded_amount").to_list() == [None]


def test_out_of_range_product_attribute_is_a_warning_and_stored_as_null():
    from olist_pipeline.silver import conform

    row = {"product_id": "p1", "product_category_name": "books", "product_weight_g": "9999999999"}
    result = evaluate_entity(PRODUCTS, frame(PRODUCTS, [row]), CTX)
    assert result.rows_valid == 1
    warn = {c.rule: c.failed_rows for c in result.checks if c.severity == "warn"}
    assert warn["invalid_numeric_attribute"] == 1
    assert conform(PRODUCTS, result.valid).get_column("product_weight_g").to_list() == [None]


# --- adversarial review: validation must match what PostgreSQL will accept ---------------


def order(oid="o1", status="delivered", ts="2018-01-31 23:59:59"):
    return {"order_id": oid, "customer_id": "c1", "order_status": status,
            "order_purchase_timestamp": ts}  # fmt: skip


def test_non_ascii_digits_are_not_money():
    """polars' \\d is Unicode-aware: Arabic-Indic or full-width digits would crash ::numeric."""
    rows = [payment(seq="1", value="١٠.٠٠"), payment(seq="2", value="１１.００")]
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, rows), CTX, PARENTS)
    assert result.rows_valid == 0
    assert rules_hit(result) == ["invalid_payment_value"] * 2
    assert result.quarantine.get_column("excluded_amount").to_list() == [None, None]


def test_absurdly_long_amount_is_quarantined_not_a_crash():
    rows = [item(item_id="1", price="9" * 20), item(item_id="2", price="1." + "0" * 20)]
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, rows), CTX, PARENTS)
    assert rules_hit(result) == ["invalid_price"] * 2


def test_excluded_amount_uses_the_validator_grammar_not_python_decimal():
    rows = [
        payment(seq=str(i), value=v) for i, v in enumerate(["1e3", "1_000", " 10.00 ", "+5"], 1)
    ]
    result = evaluate_entity(ORDER_PAYMENTS, frame(ORDER_PAYMENTS, rows), CTX, PARENTS)
    assert result.rows_valid == 0
    assert set(result.quarantine.get_column("excluded_amount").to_list()) == {None}


def test_missing_amount_is_invalid_but_not_negative():
    result = evaluate_entity(ORDER_ITEMS, frame(ORDER_ITEMS, [item(price=None)]), CTX, PARENTS)
    assert rules_hit(result) == ["invalid_price"]


def test_leap_second_is_rejected_instead_of_rolling_into_the_next_month():
    rows = [order("ok"), order("leap", ts="2018-01-31 23:59:60")]
    result = evaluate_entity(ORDERS, frame(ORDERS, rows), CTX)
    assert result.valid_keys == frozenset({"ok"})
    assert rules_hit(result) == ["invalid_purchase_timestamp"]


def test_blank_or_separator_keys_cannot_identify_a_row():
    rows = [order(" "), order("a|b"), order("ok")]
    result = evaluate_entity(ORDERS, frame(ORDERS, rows), CTX)
    assert result.valid_keys == frozenset({"ok"})
    assert rules_hit(result) == ["null_key", "null_key"]


def test_blank_status_is_missing_and_unexpected_status_is_a_warning():
    rows = [order("blank", status="  "), order("cap", status="Delivered"), order("ok")]
    result = evaluate_entity(ORDERS, frame(ORDERS, rows), CTX)
    assert result.valid_keys == frozenset({"cap", "ok"})
    assert rules_hit(result) == ["missing_status"]
    warn = {c.rule: c.failed_rows for c in result.checks if c.severity == "warn"}
    assert warn["unknown_order_status"] == 1
