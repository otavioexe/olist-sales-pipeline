# ADR 0003 — One merge engine for idempotency and snapshot CDC

**Status:** accepted · 2026-11-25

## Context
Rerunning with the same files must not duplicate rows or change totals, and new deliveries must apply only what
changed. The sources are full CSV snapshots with no change log.

## Decision
Silver stores `_source_hash`, the md5 of the *source* row (a canonical JSON array: stable across processes,
NULL kept distinct from the empty string). Every run diffs the delivery's valid rows against **all** silver rows
by business key + hash: insert / update / revive / soft-delete / cascade-delete. Changes are applied set-based
through temp tables, and every change is written to `meta.change_log`.

- A rerun of the same delivery always goes through the full diff and yields **0 changes**. Idempotency is proven,
  not skipped by a checksum short-circuit.
- Comparing source hashes, not transformed values, means conformance such as `unknown` never shows up as a change.
- Contract: every delivery is a **full snapshot of all five files**. A missing file is blocking, never treated as
  "everything deleted".
- **Mass-delete guard**: losing more than 50% of an entity's active rows is blocking (`--allow-mass-delete`
  overrides it, and the override is recorded in the ledger).
- Items/payments of an order that disappeared are **cascade-deleted** (CDC), not quarantined.
- Replay re-applies the ledger's accepted deliveries, in order, with their flags.

## Alternatives considered
- **Truncate and reload**: simple and idempotent, but there is no change trail and no incremental story, and
  it fails at scale.
- **Delta/Iceberg MERGE, Debezium**: the right tools once sources emit changes or volume grows. Out of scope locally.
- **SCD Type 2 history**: deferred. The change trail gives auditability. SCD2 on orders (status history) is the
  documented next step.

## Consequences
One code path covers first load, reruns, deltas and replay, and a property test pins it: a merge of D1 then D2
equals a fresh load of D2. Bronze keeps one partition per delivery, so retention is a future concern.
