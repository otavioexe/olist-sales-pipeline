---
title: Snapshot CDC needs a full-snapshot contract, a mass-delete guard and a replay ledger outside the DB
category: reliability
tags: [cdc, idempotency, replay, merge]
date: 2026-11-25
---

## Problem
When deletes are inferred from absence, a partial or truncated file soft-deletes most of silver. Replay that
depends on DB state (`meta.deliveries`) cannot work after the DB is wiped, and it mis-orders redeliveries
(D1→D2→D1) and loses overrides.

## Solution
- Contract: every delivery holds all five files. A missing file is blocking.
- Guard: more than 50% deletes of an entity's active rows (above a minimum size) is blocking. `--allow-mass-delete`
  overrides it.
- Diff on a hash of the **source** row, against all silver rows (revive op), so conformance never looks like change.
- `data/landing/runs.jsonl`: an append-only ledger of run outcomes and flags. Replay re-applies the accepted
  entries in order.
- Property test: merge(D1, D2) == fresh load(D2).

## Prevention
Idempotency must be proven through the real write path. Never short-circuit a rerun on a checksum, or the test
proves nothing.
