# ADR 0005 — Static, offline HTML dashboard

**Status:** accepted · 2026-11-25

## Decision
After every successful run, `reports/dashboard.html` is generated (Jinja2 + Plotly with inlined JS): the three
answers, quality checks, active quarantine and run history. It opens in any browser with no server, login or
network. A rendering failure is a run warning, never a failed run.

## Alternatives considered
Metabase/Superset (one more service to run and configure), Streamlit (needs a running Python server), Power BI
(paid, Windows, explicitly excluded). None of them adds value for three questions.

## Consequences
Reviewers get a visual check with zero setup. The file is about 5 MB because Plotly's JS is inlined, so it is
gitignored, and a screenshot is committed in `docs/img/`.
