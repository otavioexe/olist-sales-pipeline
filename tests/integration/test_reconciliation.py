"""Q3 reconciliation edge cases (AE2, AE7 and the quarantine interplay)."""

from decimal import Decimal

from tests.builders import Delivery


def base() -> Delivery:
    return Delivery().customer("c1").product("p1", "livros")


def q3(query):
    return {
        r[0]: r[1:]
        for r in query(
            "SELECT order_id, reason, difference, quarantined_rows, excluded_paid, "
            "excluded_items_freight "
            "FROM gold.payment_reconciliation"
        )
    }


def test_one_cent_boundary_is_not_flagged_but_two_cents_is(tmp_path, run, query):
    """AE2: strictly greater than R$ 0.01."""
    d = (base().order("exact", "c1").item("exact", 1, "p1", "10.00", "1.00")
         .payment("exact", 1, "10.99")
         .order("over", "c1").item("over", 1, "p1", "10.00", "1.00").payment("over", 1, "10.98"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert q3(query) == {"over": ("amount_mismatch", Decimal("-0.02"), 0, None, None)}


def test_many_items_and_payments_do_not_fan_out(tmp_path, run, query):
    """AE3: 3 items x 2 payments must not multiply either side."""
    d = (base().order("o", "c1")
         .item("o", 1, "p1", "10.00", "1.00").item("o", 2, "p1", "10.00", "1.00")
         .item("o", 3, "p1", "20.00", "2.00")
         .payment("o", 1, "30.00").payment("o", 2, "14.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert q3(query) == {}  # 44.00 paid == 44.00 items + freight
    assert query("SELECT sales_value, orders FROM gold.sales_by_month_state") == [
        (Decimal("40.00"), 1)]  # fmt: skip


def test_reason_precedence_for_missing_sides(tmp_path, run, query):
    d = (base()
         .order("items_only", "c1").item("items_only", 1, "p1", "10.00", "1.00")
         .order("payments_only", "c1").payment("payments_only", 1, "11.00")
         .order("empty", "c1"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    reasons = {k: v[0] for k, v in q3(query).items()}
    assert reasons == {
        "items_only": "no_payment",
        "payments_only": "no_items",
        "empty": "no_payment",
    }


def test_quarantined_item_is_reported_as_such_not_as_mismatch(tmp_path, run, query):
    """AE7: the negative item is excluded from sales, and Q3 says why the totals differ."""
    d = (base().order("o", "c1")
         .item("o", 1, "p1", "50.00", "5.00").item("o", 2, "p1", "-10.00", "1.00")
         .payment("o", 1, "55.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert q3(query) == {"o": ("has_quarantined_rows", Decimal("0.00"), 1, None, Decimal("-9.00"))}
    assert query("SELECT sales_value FROM gold.sales_by_month_state") == [(Decimal("50.00"),)]


def test_only_payment_quarantined_is_not_reported_as_no_payment(tmp_path, run, query):
    d = (
        base().order("o", "c1").item("o", 1, "p1", "10.00", "1.00").payment("o", 1, "11,00")
    )  # fmt: skip  (comma decimal -> unparseable)
    assert run(d.write(tmp_path / "d")).status == "success"
    reason, _, rows, paid, items = q3(query)["o"]
    assert (reason, rows, paid, items) == ("has_quarantined_rows", 1, None, None)


def test_quarantined_order_row_still_appears_in_reconciliation(tmp_path, run, query):
    d = (base().order("bad", "c1", purchased="not-a-date")
         .item("bad", 1, "p1", "10.00", "1.00").payment("bad", 1, "11.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert query("SELECT order_status, reason, quarantined_rows FROM gold.payment_reconciliation "
                 "WHERE order_id = 'bad'") == [("delivered", "has_quarantined_rows", 3)]  # fmt: skip


def test_payment_for_unknown_order_is_surfaced(tmp_path, run, query):
    """An orphan payment is quarantined, yet still visible in Q3 (precedence: no_items)."""
    d = base().order("o", "c1").item("o", 1, "p1", "10.00", "1.00").payment("o", 1, "11.00")
    d.payment("ghost", 1, "99.00")
    assert run(d.write(tmp_path / "d")).status == "success"
    assert query("SELECT order_status, reason, excluded_paid FROM gold.payment_reconciliation "
                 "WHERE order_id = 'ghost'") == [("(order not found)", "no_items",
                                                  Decimal("99.00"))]  # fmt: skip


def test_canceled_order_is_reconciled_but_not_sold(tmp_path, run, query):
    d = (base().order("x", "c1", status="canceled").item("x", 1, "p1", "10.00", "1.00")
         .payment("x", 1, "5.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert q3(query)["x"][0] == "amount_mismatch"
    assert query("SELECT count(*) FROM gold.sales_by_month_state") == [(0,)]


def test_excluded_money_is_reported_per_side_not_summed(tmp_path, run, query):
    """A quarantined item of 100 and a quarantined payment of 100 are not 'R$ 200 excluded'."""
    d = (base().order("o", "c1").item("o", 1, "p1", "-100.00", "0.00")
         .payment("o", 1, "100.00").payment("o", 2, "-100.00")
         .item("o", 2, "p1", "100.00", "0.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert q3(query)["o"] == ("has_quarantined_rows", Decimal("0.00"), 2,
                              Decimal("-100.00"), Decimal("-100.00"))  # fmt: skip


def test_partially_unparseable_side_is_unknown_not_a_partial_sum(tmp_path, run, query):
    d = (base().order("o", "c1").item("o", 1, "p1", "10.00", "1.00")
         .item("o", 2, "p1", "-1.00", "0.00").item("o", 3, "p1", "abc", "0.00")
         .payment("o", 1, "11.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert q3(query)["o"][2:] == (2, None, None)
