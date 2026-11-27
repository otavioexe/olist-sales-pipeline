# Video script (≤ 30 min, English)

> Goal: show it working on a scenario **different from the statement's example**, state the expected result first,
> run, compare; walk through key code/SQL and one test; discuss choices, alternatives, limits, an investigation,
> and how AI suggestions were verified.

## 0. Framing (2 min)
- Case 10, focus: **processing reliability**: correct answers that stay correct across reruns, new deliveries and dirty data.
- One slide-free diagram: `docs/architecture.md`.

## 1. Clean run on real data (4 min)
- `make up && make init && make run`: point at the per-entity table (read / valid / quarantined / inserted).
- `results/`: open Q1, Q2, Q3. Mention 1,079 flagged orders = 775 `no_items` + 1 `no_payment` + 303 `amount_mismatch`.
- `make rerun` → **0 changes**, `diff` of results is empty (idempotency through the real diff, not a skip).
- Independent check: `poetry run python scripts/verify_results.py data/raw results` → 3 × OK.

## 2. The custom scenario: a CDC delivery (6 min)
- `poetry run olist-pipeline make-delta --out data/deliveries/demo_delta`. **Read the expectations out loud first**:
  3 shipped orders become delivered (+R$ 53.98 BA Mar/18, +R$ 52.99 BA Aug/18, +R$ 25.00 RJ Jan/18), one order removed
  (−R$ 239.90 SP Apr/17), one extra R$ 10.00 voucher → new `amount_mismatch`.
- Run it: `poetry run olist-pipeline run --input data/deliveries/demo_delta` → exactly 7 changes.
- `diff` the Q1/Q3 CSVs against the previous ones and match each line with the stated expectation.
- Show `meta.change_log` for the run (update ×3, delete, cascade_delete ×2, insert, or `revive` if the demo ran before).
- Show the guard: a truncated delivery is **blocked** (test `test_truncated_delivery_trips_the_mass_delete_guard`).
- `make replay`: wipe the DB and rebuild from landing → identical results.
- `make run` on the original files: CDC reverts the delta (revives).

## 3. Code and SQL walkthrough (7 min)
- `sql/gold/build_payment_reconciliation.sql`: per-order aggregation before joins, precedence, `> 0.01`, why quarantine is read here.
- `merge.py::plan_changes`: the five ops; why hashing the **source** row.
- `quality/rules.py`: rules as data, three severities; `engine.py` parent logic (orphan vs parent_quarantined vs cascade).
- One test, live: `tests/integration/test_reconciliation.py::test_one_cent_boundary_is_not_flagged_but_two_cents_is`
  (0.01 not flagged, 0.02 flagged) and the SQL line it protects.

## 4. An investigation (4 min)
- "303 mismatches — is the pipeline wrong?" Query: 264 overpaid; 249/264 (94%) used installments vs 51.5% baseline.
  Largest: R$ 1,299.00 + 104.66 freight, paid R$ 1,586.47 in 10 installments → interest inside `payment_value`.
  Conclusion: a real business finding, reported, not "fixed".
- The dedup trap: 10,225 item rows look like duplicates; they are extra units (no quantity column) worth R$ 847.7k.
  Dedup on content would have silently shrunk Q1.

## 5. Choices, alternatives, limits (4 min)
- Python ETL vs ELT/dbt; polars vs pandas/Spark; in-house rules vs pandera/GE/PyDeequ; snapshot CDC vs Debezium/Delta.
- Limits: full snapshots only; single node, in memory (~450k rows in ~10 s); bronze keeps every delivery; no SCD2;
  dashboard is static.

## 6. How AI was used and verified (3 min)
- Compound-engineering workflow: brainstorm → requirements → multi-persona review (caught: quarantine masking Q3,
  the identical-items dedup trap, NULL keys in the quarantine unique constraint, replay without a ledger) → plan → execution.
- Verification: tests written from the acceptance examples first; real-data profiling; an independent polars
  re-implementation of all three answers; every figure in the docs re-queried (one AI-written estimate,
  "~R$ 1.2M", was wrong: the measured value is R$ 847.7k).
