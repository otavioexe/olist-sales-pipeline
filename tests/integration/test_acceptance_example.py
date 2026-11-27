"""AE1 - the challenge statement's own example, end to end through the real pipeline.

Orders A, B, C (Jan/2018, SP): A delivered (2 items, 2 payments, balanced), B delivered
(paid 0.02 short), C canceled (no payment). Expected answers are taken from the statement.
"""

from decimal import Decimal

from tests.builders import statement_example


def test_statement_example_answers_all_three_questions(tmp_path, run, query):
    report = run(statement_example().write(tmp_path / "d1"))
    assert report.status == "success", report.error

    # Q1: January 2018 / SP -> sales 150.00, average ticket 75.00 (C is canceled: excluded)
    assert query(
        "SELECT purchase_month::text, customer_state, sales_value, orders, avg_ticket "
        "FROM gold.sales_by_month_state"
    ) == [("2018-01-01", "SP", Decimal("150.00"), 2, Decimal("75.00"))]

    # Q2: livros 100.00, papelaria 50.00 (C's 30.00 of livros excluded)
    assert query(
        "SELECT category_rank, category, sales_value FROM gold.top_categories_by_month "
        "ORDER BY category_rank"
    ) == [(1, "livros", Decimal("100.00")), (2, "papelaria", Decimal("50.00"))]

    # Q3: A balanced (absent); B off by 0.02; C has no payment
    assert query(
        "SELECT order_id, order_status, total_paid, total_items_freight, difference, reason "
        "FROM gold.payment_reconciliation ORDER BY order_id"
    ) == [
        ("B", "delivered", Decimal("54.98"), Decimal("55.00"), Decimal("-0.02"), "amount_mismatch"),
        ("C", "canceled", Decimal("0"), Decimal("33.00"), Decimal("-33.00"), "no_payment"),
    ]


def test_rerun_preserves_the_example_results(tmp_path, run, settings):
    folder = statement_example().write(tmp_path / "d1")
    assert run(folder).status == "success"
    first = {p.name: p.read_bytes() for p in settings.results_dir.glob("*.csv")}
    second_report = run(folder, force=True)
    assert second_report.status == "success"
    assert second_report.total_changes == 0
    assert {p.name: p.read_bytes() for p in settings.results_dir.glob("*.csv")} == first
