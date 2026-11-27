"""Render `reports/dashboard.html`: one self-contained, offline, interactive page (R20).

Reads only gold + quality + meta. Plotly's JS is inlined, so the file opens with no server,
no login and no network. Each chart has one series (a dropdown switches state/month instead
of drawing 27 lines), so identity never depends on telling colors apart.
"""

from __future__ import annotations

import json
from collections import defaultdict
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import plotly.graph_objects as go
from jinja2 import Environment, FileSystemLoader, select_autoescape
from plotly.offline import get_plotlyjs

from olist_pipeline.config import Settings
from olist_pipeline.db import connect

TEMPLATE_DIR = Path(__file__).parent
SERIES = "#2a78d6"  # categorical slot 1 (blue); the dark step is applied client-side


def _script_safe_json(value: object) -> str:
    """JSON that is safe inside an inline <script>: source text (category names, states) can
    never close the element. `<`, `>` and `&` only occur inside JSON strings, where the
    \\u escapes decode to the same characters."""
    text = json.dumps(value, default=str)
    return text.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")


def _f(value: Decimal | None) -> float:
    return float(value or 0)


def _brl(value: Decimal | float | None) -> str:
    amount = float(value or 0)
    for limit, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if abs(amount) >= limit:
            return f"R$ {amount / limit:.1f}{suffix}"
    return f"R$ {amount:,.2f}"


def _base_layout(**kw) -> dict:
    return {
        "margin": {"l": 56, "r": 16, "t": 40, "b": 40},
        "paper_bgcolor": "rgba(0,0,0,0)",
        "plot_bgcolor": "rgba(0,0,0,0)",
        "font": {"family": "system-ui, -apple-system, Segoe UI, sans-serif", "size": 12},
        "hoverlabel": {"font": {"size": 12}},
        "showlegend": False,
        **kw,
    }


def _sales_figure(rows: list[tuple]) -> go.Figure:
    by_state: dict[str, dict[str, Decimal]] = defaultdict(dict)
    totals: dict[str, Decimal] = defaultdict(Decimal)
    for month, state, sales, _orders, _ticket in rows:
        key = month.isoformat()[:7]
        by_state[state][key] = sales
        totals[key] += sales
    series = {"All states": dict(sorted(totals.items()))} | {
        s: dict(sorted(v.items())) for s, v in sorted(by_state.items())
    }
    fig = go.Figure()
    for i, (name, points) in enumerate(series.items()):
        fig.add_trace(go.Scatter(
            x=list(points), y=[_f(v) for v in points.values()], name=name, mode="lines+markers",
            line={"width": 2, "color": SERIES}, marker={"size": 8, "color": SERIES},
            visible=i == 0, hovertemplate="%{x}<br>R$ %{y:,.2f}<extra>" + name + "</extra>",
        ))  # fmt: skip
    buttons = [
        {"label": name, "method": "update",
         "args": [{"visible": [j == i for j in range(len(series))]}]}
        for i, name in enumerate(series)
    ]  # fmt: skip
    fig.update_layout(**_base_layout(
        updatemenus=[{"buttons": buttons, "x": 0, "y": 1.18, "xanchor": "left",
                      "showactive": True}],
        yaxis={"title": "Sales (R$, freight excluded)", "rangemode": "tozero"},
        hovermode="x unified",
    ))  # fmt: skip
    return fig


def _categories_figure(rows: list[tuple]) -> go.Figure:
    by_month: dict[str, list[tuple]] = defaultdict(list)
    for month, rank, category, sales, orders in rows:
        by_month[month.isoformat()[:7]].append((rank, category, sales, orders))
    months = sorted(by_month)
    fig = go.Figure()
    for i, month in enumerate(reversed(months)):  # latest month first
        top = sorted(by_month[month])
        fig.add_trace(go.Bar(
            x=[_f(s) for _, _, s, _ in top][::-1], y=[f"{r}. {c}" for r, c, _, _ in top][::-1],
            orientation="h", marker={"color": SERIES, "cornerradius": 4}, visible=i == 0, name=month,
            customdata=[o for *_, o in top][::-1],
            hovertemplate="%{y}<br>R$ %{x:,.2f} · %{customdata} orders<extra></extra>",
        ))  # fmt: skip
    buttons = [
        {"label": m, "method": "update",
         "args": [{"visible": [j == i for j in range(len(months))]}]}
        for i, m in enumerate(reversed(months))
    ]  # fmt: skip
    fig.update_layout(**_base_layout(
        updatemenus=[{"buttons": buttons, "x": 0, "y": 1.18, "xanchor": "left"}],
        xaxis={"title": "Sales (R$)"}, bargap=0.35, height=420,
    ))  # fmt: skip
    return fig


def _reasons_figure(rows: list[tuple]) -> go.Figure:
    rows = sorted(rows, key=lambda r: r[1])
    fig = go.Figure(go.Bar(
        x=[r[1] for r in rows], y=[r[0] for r in rows], orientation="h",
        marker={"color": SERIES, "cornerradius": 4}, text=[f"{r[1]:,}" for r in rows],
        textposition="outside",
        cliponaxis=False, hovertemplate="%{y}: %{x:,} orders<extra></extra>",
    ))  # fmt: skip
    fig.update_layout(**_base_layout(xaxis={"title": "Flagged orders"}, bargap=0.4, height=260))
    return fig


def _query(conn, sql: str) -> list[tuple]:
    return conn.execute(sql).fetchall()


def collect(settings: Settings, run_id: int | None = None) -> dict:
    with connect(settings.database_url) as conn:
        sales = _query(conn, "SELECT purchase_month, customer_state, sales_value, orders, "
                             "avg_ticket FROM gold.sales_by_month_state ORDER BY 1, 2")  # fmt: skip
        categories = _query(conn, "SELECT purchase_month, category_rank, category, sales_value, "
                                  "orders FROM gold.top_categories_by_month ORDER BY 1, 2")  # fmt: skip
        reasons = _query(conn, "SELECT reason, count(*) FROM gold.payment_reconciliation "
                               "GROUP BY reason ORDER BY 2 DESC")  # fmt: skip
        divergences = _query(conn, "SELECT order_id, order_status, total_paid, "
                                   "total_items_freight, difference, reason "
                                   "FROM gold.payment_reconciliation "
                                   "WHERE reason = 'amount_mismatch' "
                                   "ORDER BY abs(difference) DESC, order_id LIMIT 15")  # fmt: skip
        last_run = (
            run_id
            or conn.execute(
                "SELECT max(run_id) FROM meta.pipeline_runs WHERE status = 'success'"
            ).fetchone()[0]
        )
        checks = _query(conn, f"""SELECT entity, rule, severity, status, failed_rows, total_rows,
                                  description FROM quality.check_results
                                  WHERE run_id = {int(last_run or 0)} AND (failed_rows > 0
                                        OR severity = 'blocking')
                                  ORDER BY CASE status WHEN 'fail' THEN 0 WHEN 'warn' THEN 1
                                  ELSE 2 END, failed_rows DESC, entity, rule""")  # fmt: skip
        quarantine = _query(conn, "SELECT entity, rule, count(*) FROM quality.quarantine "
                                  "WHERE is_active GROUP BY 1, 2 ORDER BY 3 DESC")  # fmt: skip
        runs = _query(conn, """SELECT r.run_id, r.command, r.status, r.started_at,
                                      r.finished_at - r.started_at, r.delivery_outcome,
                                      left(r.delivery_id, 12),
                                      coalesce(sum(m.rows_read), 0), coalesce(sum(m.inserted), 0),
                                      coalesce(sum(m.updated + m.revived), 0),
                                      coalesce(sum(m.deleted), 0), r.error
                               FROM meta.pipeline_runs r
                               LEFT JOIN meta.run_entity_metrics m USING (run_id)
                               GROUP BY r.run_id ORDER BY r.run_id DESC LIMIT 12""")  # fmt: skip

    total_sales = sum((r[2] for r in sales), Decimal(0))
    total_orders = sum(r[3] for r in sales)
    flagged = sum(r[1] for r in reasons)
    return {
        "generated_at": datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC"),
        "last_run": last_run,
        "kpis": [
            ("Sales, delivered orders", _brl(total_sales), "sum of item price, freight excluded"),
            ("Delivered orders", f"{total_orders:,}", "with at least one valid item"),
            (
                "Average ticket",
                _brl(total_sales / total_orders if total_orders else 0),
                "sales / distinct orders",
            ),
            ("Orders flagged in reconciliation", f"{flagged:,}", "all statuses (Q3)"),
            ("Rows in quarantine", f"{sum(q[2] for q in quarantine):,}", "held out of silver"),
        ],  # fmt: skip
        "figures": {
            "sales": _sales_figure(sales).to_plotly_json(),
            "categories": _categories_figure(categories).to_plotly_json(),
            "reasons": _reasons_figure(reasons).to_plotly_json(),
        },
        "divergences": divergences,
        "checks": checks,
        "quarantine": quarantine,
        "runs": runs,
    }


def render_dashboard(settings: Settings, run_id: int | None = None) -> Path:
    """Render for `run_id` (the run in progress), or the last successful run by default."""
    data = collect(settings, run_id)
    env = Environment(
        loader=FileSystemLoader(TEMPLATE_DIR), autoescape=select_autoescape(["html", "j2"])
    )
    env.filters["brl"] = lambda v: f"{float(v):,.2f}"
    html = env.get_template("template.html.j2").render(
        **data,
        figures_json=_script_safe_json(data["figures"]),
        plotly_js=get_plotlyjs(),
    )
    settings.reports_dir.mkdir(parents=True, exist_ok=True)
    path = settings.reports_dir / "dashboard.html"
    path.write_text(html, encoding="utf-8")
    return path
