# ADR 0002 — Data quality with severities and a current-state quarantine

**Status:** accepted · 2026-11-25

## Context
Real deliveries contain bad rows. If any bad row failed the whole run, nothing would load. If everything loaded,
problems would be hidden. Question 3 must also stay correct: orders without payments or items are *findings*,
not defects to throw away.

## Decision
A declarative rule registry (`quality/rules.py`, in the spirit of PyDeequ's Check/Constraint) with three severities:
- **blocking**: file/delivery level (missing file or column, empty file, CDC mass delete). The run fails before
  silver/gold change.
- **quarantine**: row level (bad key, unparseable or negative money, bad purchase date, orphan). The row is
  excluded from silver and recorded with its rule, reason, raw payload and excluded amount.
- **warn**: kept and counted (missing category → `unknown`, `not_defined` payment type, …).

`quality.quarantine` holds **current state**, not a log. Its identity is `(entity, key, rule, source_hash)` with
`NULLS NOT DISTINCT`. Reruns re-observe rows instead of inserting them again, and rows no longer delivered are
deactivated. Q3 reads it, so quarantine never masks reconciliation (`has_quarantined_rows`).

## Alternatives considered
- **pandera / Great Expectations**: both are good at validating schema and expectations. Neither gives this
  three-severity, row-level routing (with excluded amounts that feed Q3) without wrapping, and the in-house engine
  is about 500 lines of tested code (rules, engine, persistence).
- **PyDeequ**: needs Spark (see ADR 0001).

## Consequences
The rules are data, so they are easy to review, extend and report (`quality.check_results`, dashboard). The
engine is in-house code we maintain, and it is covered by unit tests on tiny frames.
