"""Q1/Q2 business definitions: months, states, ranking and its tie-breaks."""

from decimal import Decimal

from tests.builders import Delivery


def test_month_end_purchase_counts_in_its_own_month_whatever_the_timezone(
    tmp_path, run, query, monkeypatch
):
    """AE8: naive timestamps, no conversion - 2018-01-31 23:59:59 is January."""
    monkeypatch.setenv("TZ", "America/Sao_Paulo")
    d = (Delivery().customer("c1").product("p1", "livros")
         .order("o", "c1", purchased="2018-01-31 23:59:59").item("o", 1, "p1", "10.00", "1.00")
         .payment("o", 1, "11.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert query("SELECT purchase_month::text FROM gold.sales_by_month_state") == [("2018-01-01",)]


def test_sales_split_by_month_and_state_with_distinct_order_ticket(tmp_path, run, query):
    d = (Delivery().customer("sp", "SP").customer("rj", "RJ").product("p1", "livros")
         .order("a", "sp", purchased="2018-01-10 08:00:00").item("a", 1, "p1", "100.00", "9.00")
         .item("a", 2, "p1", "50.00", "9.00")
         .order("b", "sp", purchased="2018-01-11 08:00:00").item("b", 1, "p1", "30.00", "1.00")
         .order("c", "rj", purchased="2018-02-01 00:00:00").item("c", 1, "p1", "20.00", "1.00")
         .payment("a", 1, "168.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert query(
        "SELECT purchase_month::text, customer_state, sales_value, orders, avg_ticket "
        "FROM gold.sales_by_month_state ORDER BY 1, 2"
    ) == [
        ("2018-01-01", "SP", Decimal("180.00"), 2, Decimal("90.00")),  # freight excluded
        ("2018-02-01", "RJ", Decimal("20.00"), 1, Decimal("20.00")),
    ]


def test_order_with_missing_customer_is_sold_under_unknown_state(tmp_path, run, query):
    d = Delivery().customer("c1").product("p1", "livros")
    d.order("o", "nobody").item("o", 1, "p1", "10.00", "1.00").payment("o", 1, "11.00")
    assert run(d.write(tmp_path / "d")).status == "success"
    assert query("SELECT customer_state FROM gold.sales_by_month_state") == [("unknown",)]


def top10(query):
    return query("SELECT category_rank, category, sales_value::text FROM gold.top_categories_by_month "
                 "ORDER BY category_rank")  # fmt: skip


def test_exactly_ten_categories_with_alphabetical_tie_break(tmp_path, run, query):
    d = Delivery().customer("c1")
    sales = {f"cat{n:02d}": str(100 - n) for n in range(1, 13)}  # 12 categories
    sales["cat10"] = sales["cat11"] = "50"  # tie for the 10th place...
    sales["cat12"] = "10"  # ...and a clear 12th
    for n, (cat, price) in enumerate(sales.items(), start=1):
        d.product(f"p{n}", cat).order(f"o{n}", "c1").item(f"o{n}", 1, f"p{n}", price, "1.00")
    d.payment("o1", 1, "1.00")
    assert run(d.write(tmp_path / "d")).status == "success"
    rows = top10(query)
    assert len(rows) == 10
    assert rows[-1][:2] == (10, "cat10")  # cat10 beats cat11 on the tie (name ascending)


def test_month_with_fewer_categories_and_unknown_ranked_like_any_other(tmp_path, run, query):
    d = (Delivery().customer("c1").product("p1", None).product("p2", "livros")
         .order("o1", "c1").item("o1", 1, "p1", "500.00", "1.00")
         .order("o2", "c1").item("o2", 1, "p2", "10.00", "1.00")
         .order("o3", "c1").item("o3", 1, "missing-product", "5.00", "1.00")
         .payment("o1", 1, "501.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert top10(query) == [(1, "unknown", "505.00"), (2, "livros", "10.00")]


def test_q2_tie_break_is_byte_order_whatever_the_server_locale(tmp_path, run, query):
    """A locale collation (glibc en_US) ignores '_' and would put 'moveisdecoracao' first."""
    d = (Delivery().customer("c1").product("p1", "moveisdecoracao")
         .product("p2", "moveis_escritorio")
         .order("o", "c1").item("o", 1, "p1", "10.00", "0.00").item("o", 2, "p2", "10.00", "0.00")
         .payment("o", 1, "20.00"))  # fmt: skip
    assert run(d.write(tmp_path / "d")).status == "success"
    assert query("SELECT category FROM gold.top_categories_by_month ORDER BY category_rank") == [
        ("moveis_escritorio",), ("moveisdecoracao",)]  # fmt: skip
