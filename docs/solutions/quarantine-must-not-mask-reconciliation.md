---
title: Row-level quarantine silently corrupts reconciliation unless the reconciliation reads it
category: data-quality
tags: [quarantine, reconciliation, precedence]
date: 2026-11-25
---

## Problem
Dropping a bad item or payment row (quarantine) changes the order's totals. The reconciliation then reports a false
`amount_mismatch`, or `no_payment` / `no_items` when the dropped row was the only one. This was found by the
adversarial review of the requirements, before any code was written.

## Solution
- Q3 reads active quarantine aggregated per `order_ref`, counting distinct source rows so a row failing two rules
  counts once. It uses a typed `excluded_amount`, never casting the raw payload.
- Reason precedence: `no_payment > no_items > has_quarantined_rows > amount_mismatch`. "No payment" and "no items"
  also consider quarantined rows.
- The Q3 universe also includes quarantined orders and orders referenced only by orphans.
Tests: `tests/integration/test_reconciliation.py`.

## Prevention
Any filter applied before an aggregate that is compared with another source needs an explicit "excluded" channel
in the output.
