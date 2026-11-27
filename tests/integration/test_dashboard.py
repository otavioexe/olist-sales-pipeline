"""R20: the dashboard is generated, self-contained and consistent with gold."""

import re

from olist_pipeline.dashboard.render import render_dashboard
from tests.builders import statement_example


def test_dashboard_is_self_contained_and_shows_the_answers(tmp_path, run, settings):
    report = run(statement_example().write(tmp_path / "d"), dashboard=True)
    assert report.status == "success" and not report.warnings
    html = (settings.reports_dir / "dashboard.html").read_text()
    assert f"run #{report.run_id}" in html
    # rendered after the run row is final: the current run is shown as finished
    row = re.search(rf"<td>#{report.run_id}</td>.*?</tr>", html, re.S).group(0)
    assert "✓ success" in row and "running" not in row
    assert "R$ 150.00" in html  # Q1 total for the statement example
    assert "amount_mismatch" in html and "no_payment" in html
    # offline: no external scripts, stylesheets or images
    assert not re.search(r'<(script|link|img)[^>]+(src|href)="https?://', html)


def test_dashboard_renders_on_an_empty_database(settings):
    path = render_dashboard(settings)
    assert path.is_file()


def test_source_text_cannot_break_out_of_the_inline_script(tmp_path, run, settings):
    evil = "</script><img src=x onerror=alert(1)>"
    delivery = statement_example().set("products", {"product_id": "p-book"},
                                       product_category_name=evil)  # fmt: skip
    assert run(delivery.write(tmp_path / "d"), dashboard=True).status == "success"
    html = (settings.reports_dir / "dashboard.html").read_text()
    assert evil not in html
    assert "\\u003c/script\\u003e" in html  # still in the data, escaped
