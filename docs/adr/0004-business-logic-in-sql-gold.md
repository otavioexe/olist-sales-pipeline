# ADR 0004 — Business definitions live in versioned SQL (gold), rebuilt every run

**Status:** accepted · 2026-11-25

## Context
The three answers must be readable and reviewable as SQL, and must stay correct with multiple items or payments per order.

## Decision
`sql/gold/build_*.sql` holds the definitions:
- sales = `sum(price)`;
- ticket = sales ÷ distinct delivered orders;
- top 10 by `row_number()` with a tie on name;
- reconciliation precedence `no_payment > no_items > has_quarantined_rows > amount_mismatch`, with `> 0.01`.

Each side is aggregated per order before any join, so there is no fan-out. Gold tables are truncated and rebuilt
inside the same transaction as the silver merge (all or nothing), stamped `_built_by_run`. `sql/queries/q*.sql`
are thin ordered selects used by `psql`, the exports and the dashboard.

## Alternatives considered
- **Views**: always fresh, but every export and dashboard read would recompute them, and they cannot be
  stamped per run.
- **Incremental gold**: unnecessary at this volume, since a full rebuild takes milliseconds.

## Consequences
The rules the panel audits sit in a few commented SQL files. `scripts/verify_results.py` re-implements them
independently in polars and matches the committed results row by row.
