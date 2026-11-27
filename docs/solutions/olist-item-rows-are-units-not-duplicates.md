---
title: Olist order_items repeats rows to mean quantity — never dedup on content
category: data-modeling
tags: [olist, deduplication, grain, reconciliation]
date: 2026-11-25
---

## Problem
10,225 `order_items` rows repeat another row's (order, product, price, freight), differing only in
`order_item_id`. They look like load duplicates.

## Evidence
- No quantity column exists. `order_item_id` is a gapless 1..n sequence in every order (0 exceptions).
- Of the 6,968 orders with repeated rows (6,967 have payments), 6,909 balance against payments when every row is counted, and **0** balance after dedup.
- A content dedup removes R$ 847,719.70 of price (R$ 1.04M with freight), of which R$ 822,074.67 is delivered sales (Q1).

## Solution
The grain is `(order_id, order_item_id)`. Only *exact* duplicate rows, identified by the same `_source_hash` over
every column, are collapsed and counted (`exact_duplicate_row`).
Tests: `tests/unit/test_quality_engine.py::test_identical_units_differing_only_by_item_id_are_both_kept`, AE3.

## Prevention
Before any dedup, state the grain and prove it against an independent total (here: payments).
