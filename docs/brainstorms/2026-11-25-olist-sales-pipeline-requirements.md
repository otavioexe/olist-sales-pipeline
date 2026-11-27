---
date: 2026-11-25
topic: olist-sales-pipeline
case: "Case 10 — Sales pipeline and payment reconciliation"
source: "technical assessment, case 10 (pipeline de dados)"
reviewed: "ce-doc-review round 1 (coherence, feasibility, scope-guardian, product-lens, adversarial) — 2026-11-25"
---

# Olist Sales Pipeline & Payment Reconciliation

## Summary

A local, Python-based ETL pipeline that runs the five Olist CSVs through a medallion architecture (**landing → bronze → silver → gold**) into PostgreSQL. It loads idempotently, applies changes with snapshot-based CDC, and handles data quality with severity levels and a quarantine. SQL on the gold layer answers the three business questions, and each run regenerates a static HTML dashboard. The deliverable is a reproducible repository with tests, CI and English documentation, built for review and for the recorded walkthrough.

---

## Problem Frame

An e-commerce operation keeps its orders, order items, payments, customers and products in separate flat files. Nobody can say with confidence how much was sold per month and state, which categories drive revenue, or which orders were paid incorrectly or not at all. The data is real and messy: orders with several items or several payments, orders with no payment, products with no category, repeated identical item rows (Olist has no quantity column), and timestamps and money stored as text. A naive join double-counts, and a naive dedup deletes real sales.

The audience is a technical hiring panel. They will judge correctness of results, reliability of processing, clarity of communication, and **whether the design fits the problem**. A senior candidate's risk is over-engineering as much as under-delivering. Every layer and feature has to earn its place and come with its reasoning.

---

## Actors

- A1. Reviewer / evaluator: clones the repo, follows the README, runs the pipeline and tests, inspects the SQL and results, and watches the video.
- A2. Pipeline operator (the candidate during the demo): drops new file deliveries, reruns the pipeline, investigates data-quality findings and run history.
- A3. Business consumer: reads the three answers and reconciliation findings through SQL or the HTML dashboard.

---

## Key Flows

- F1. First full load
  - **Trigger:** A1 has placed the five Olist CSVs in the documented input folder and runs the pipeline once.
  - **Actors:** A1
  - **Steps:** Inputs are verified (all five present, readable, expected columns) → the delivery is archived immutably in landing → bronze receives it as-is with lineage metadata → silver receives cleaned, typed data at its defined grain, with rejected rows sent to quarantine → gold is built → the three answers are exported → the dashboard is regenerated → the run is recorded.
  - **Outcome:** All three questions can be answered via SQL. A run record shows counts read/loaded/quarantined per entity and the data-quality outcomes.
  - **Failure path:** A blocking check fails (missing file, missing columns, unreadable file). The run is recorded as failed with the reason and silver/gold are unchanged. Landing and bronze keep the delivery for investigation and replay, but a failed delivery never becomes the CDC baseline. If only dashboard regeneration fails, the failure is logged and the core run still counts as successful.
  - **Covered by:** R1–R12, R16, R17, R20

- F2. Re-run with identical files
  - **Trigger:** A1 runs the pipeline again without changing inputs, or forces a reprocess of the same delivery.
  - **Actors:** A1
  - **Steps:** The pipeline sees the delivery is the same as the last accepted one → change detection yields zero inserts, updates and deletes → silver, gold, quarantine and exports are unchanged → the run is still recorded as a zero-change run.
  - **Outcome:** Row counts and every total in the three answers are identical to the previous run, and nothing accumulates (no duplicate quarantine or change-trail rows).
  - **Covered by:** R14, R16

- F3. Incremental delivery (CDC)
  - **Trigger:** A2 drops a new **full delivery of all five files** in which some orders changed status, some rows were added and some rows are no longer present.
  - **Actors:** A2
  - **Steps:** The delivery is archived in landing next to the previous ones → each entity's source rows are compared with the last accepted delivery by business key and source-row content hash → inserts, updates and logical deletes are applied to silver (order deletes cascade to their items and payments) → a change trail records what changed in this run → gold and dashboard are refreshed.
  - **Outcome:** Answers reflect only the new state, the change trail lists exactly the delta, and untouched rows are unaffected.
  - **Failure path:** If an entity's logical deletes exceed the documented safety threshold (for example a truncated file), the run aborts as blocking and silver/gold are unchanged.
  - **Covered by:** R14, R15, R16, R20

- F4. Investigating an inconsistency
  - **Trigger:** A2 sees a reconciliation flag or a quarantined row count in the dashboard or run log.
  - **Actors:** A2, A3
  - **Steps:** Open the run record → inspect quarantine rows with their rule and reason, or the reconciliation result with its reason → trace back to the bronze row and landing file via lineage metadata, querying bronze in SQL.
  - **Outcome:** Any flagged record can be traced to its source file, the run that last changed it, and the rule that flagged it.
  - **Covered by:** R3, R5, R8, R9, R11, R17

---

## Requirements

**Business answers (gold)**
- R1. Sales value and average ticket per **purchase month** and **customer state**, delivered orders only (`order_status = 'delivered'`), freight excluded. Sales value is the sum of item `price`. Average ticket is sales value ÷ count of **distinct** delivered orders that have at least one valid item.
- R2. Top 10 product categories by sales value **per purchase month**, delivered orders only, freight excluded. Exactly 10 per month (fewer only if the month has fewer categories), ties broken deterministically by category name ascending. `unknown` is ranked like any other category and can take a slot.
- R3. Reconciliation across **all statuses**, with exactly **one row per flagged order**: order id, order status, total paid (sum of `payment_value`), total items+freight (sum of `price + freight_value`), difference, and one reason. An order is flagged when it has no payment rows (even if it also has no items), or when its absolute difference is **strictly greater than R$ 0.01**.
- R4. Results stay correct with multiple items and/or multiple payments per order: each side is aggregated per order before comparing or joining (no fan-out).
- R5. Reconciliation reasons, assigned in this precedence: (1) `no_payment` – no payment rows; (2) `no_items` – payments but no item rows; (3) `has_quarantined_rows` – some item or payment rows were quarantined, with the excluded amounts shown so the cause is visible and not mistaken for a payment problem; (4) `amount_mismatch` – both sides present and |difference| > 0.01. Orders with quarantined rows whose remaining totals still match are flagged too, because their reconciliation is incomplete.
- R6. All three answers are queryable through versioned SQL against the gold layer and exported as files committed to the repository, with deterministic row ordering and fixed decimal formatting so reruns produce byte-identical exports.

**Medallion layers**
- R7. Landing: every delivery (the five files together) is kept unaltered, identified by ingestion time and content checksums. It is the replay source for recovery (R18).
- R8. Bronze: source rows stored faithfully (no business transformation), each with lineage metadata (source file, checksum, run) and a source-row content hash. Its job beyond landing is to make raw rows **queryable in SQL** for investigation (F4) and to serve as the CDC baseline.
- R9. Silver: typed, cleaned, conformed entities holding the **current state**, at a defined grain and key: orders `(order_id)`, order items `(order_id, order_item_id)`, payments `(order_id, payment_sequential)`, customers `(customer_id)`, products `(product_id)`. Deduplication removes only exact duplicate rows on that key. Identical item rows that differ only in `order_item_id` are distinct sales and are all kept. Money uses exact decimal arithmetic, never floating point.
- R10. Gold: business-ready datasets for R1–R3, built from silver only, each stamped with the run that built it.

**Data quality**
- R11. Declarative quality checks per entity, each with a severity:
  - **blocking (file/delivery level):** the run aborts with no partial effect on silver/gold. Covers missing input file, missing expected columns, unreadable file, and the CDC mass-delete guard (R15).
  - **row level:** offending rows go to a quarantine with entity, key, rule and reason, and valid rows proceed. Covers null or unparseable primary keys, unparseable money/dates, negative prices or payments, and orphan items/payments whose order does not exist (or was logically deleted).
- R12. Orders without payments or without items are **reconciliation findings, never quarantined**. Quarantined item/payment rows never silently change reconciliation (see R5). Missing product category is labelled `unknown` and kept in sales figures. Every quality issue found in the real dataset is documented with its **row count** and the treatment adopted.
- R13. Alerting (lean): blocking failures and quarantine counts above zero emit an alert through a small sink interface. Structured log is the default sink. An optional webhook is enabled only by environment variable. No other channels are implemented.

**Reliability**
- R14. Idempotency: re-running with the same delivery produces no duplicate rows and no change to any total. This holds through the full change-detection path. A forced reprocess of the same delivery, and a byte-different but content-identical file (for example different line endings), both produce zero inserts, updates and deletes. Quarantine and change-trail rows do not accumulate on reruns.
- R15. CDC: every delivery is a **complete snapshot of all five entities**, and a missing file is a blocking error (R11), never an empty entity. Each entity's source rows are diffed by business key and source-row content hash against the **last accepted delivery** (never against transformed silver, never against a failed delivery). Inserts, updates and logical deletes are then applied to silver. A logically deleted order cascades the delete to its items and payments. If logical deletes for an entity exceed a documented threshold, the run aborts as blocking. A per-run change trail records every applied change.
- R16. Run log: every execution records start/end, status, input checksums, per-entity counts (read, loaded, quarantined, inserted/updated/deleted), quality-check outcomes, and the failure reason when applicable.
- R17. Lineage: any silver row, quarantine row and R3 reconciliation row can be traced to its bronze row, landing file, and the run that last changed it. Gold aggregates (R1/R2) trace to the run that built them.
- R18. Replay: one documented command rebuilds bronze/silver/gold from the landing archive alone (no re-download), producing R1–R3 outputs identical to the original run.
- R19. Time: purchase timestamps are treated as naive local (Brazil) time with no timezone conversion, and the month is the calendar month of that naive value. Results never depend on the machine's or database session's timezone.

**BI layer**
- R20. A self-contained static HTML dashboard is regenerated after every successful run. It shows R1–R3, quality/quarantine health and run history, and opens in a browser with no server or login. A dashboard failure is logged and does not fail the core run.

**Delivery & developer experience**
- R21. Runs fully locally with free tooling: one command to start PostgreSQL, one to run the pipeline, one to run tests. No paid or cloud services.
- R22. Data acquisition: documented manual Kaggle download into a fixed input folder, plus an optional Kaggle CLI shortcut. The pipeline fails fast with a clear message when files are missing.
- R23. Automated tests on fictitious data against a real PostgreSQL. They include the statement's example (orders A/B/C) as an acceptance test, the R$ 0.01 boundary, multi-item/multi-payment orders, identical item rows, a month-end 23:59:59 purchase, forced-reprocess idempotency, a CDC delta and replay from landing.
- R24. CI runs lint and the test suite on every push.
- R25. English README covering: case number, **chosen focus** (see Key Decisions), time spent, data acquisition, setup, run, querying results, tests (≤3 highlighted scenarios with expected result and what error each catches), two investigated decisions, assumptions, quality issues found with counts, implemented-vs-proposed (mirroring the delivery tiers), an **evolution discussion** (larger volumes, new sources, streaming, SCD2, orchestration, cloud), and AI usage & verification.
- R26. Supporting docs: short ADRs only for the main decisions, linked from the README rather than restating it; the agent workflow trail (brainstorm → plan → learnings); a video script outline whose custom scenario is the CDC delta (expected R1–R3 changes stated beforehand, then run and compared) and whose inconsistency walkthrough follows F4.

---

## Delivery Tiers & Build Order

The core is built and verified first. Extras are added in order only once the core is green, and an overrun cuts extras (downgraded to "proposed" in the README), never the core.

- **Core (must be complete and verified):** R1–R12, R14, R16, R19, R21–R23, R25. This covers the three correct answers, the medallion layers, quality with quarantine, idempotency, run log, tests and README.
- **Extras (user-confirmed, in build order):** R15 CDC → R17 lineage + R18 replay → R20 dashboard → R13 alerting → R24 CI → R26 supporting docs.

---

## Acceptance Examples

- AE1. **Covers R1, R2, R3, R5, R23.** Given the statement's fictitious orders (A: delivered, Books, items 60+40, freight 6+4, payments 70+40; B: delivered, Stationery, item 50, freight 5, payment 54.98; C: canceled, Books, item 30, freight 3, no payment), all purchased Jan/2018 by SP customers: Jan/2018 SP sales = 150.00, average ticket = 75.00. Books = 100.00, Stationery = 50.00. C is excluded from R1/R2. A is not flagged. B is flagged `amount_mismatch` with difference 0.02. C is flagged `no_payment`.
- AE2. **Covers R3.** Given an order whose payments differ from items+freight by exactly 0.01, it is **not** flagged. At 0.02 it is flagged.
- AE3. **Covers R4, R9.** Given an order with 3 items (two of them identical except for `order_item_id`) and 2 payments, its sales value counts all 3 items once each and its paid total counts each payment once (no cartesian multiplication, no dedup of the identical items).
- AE4. **Covers R6, R14.** Given a completed run, when the pipeline runs again with identical files, with a forced reprocess, or with a content-identical file that has different line endings, the change trail shows zero changes, and all silver row counts, quarantine counts and R1–R3 exports are byte-for-byte equal to the previous run.
- AE5. **Covers R15.** Given a completed run, when a new full delivery changes order X from `shipped` to `delivered`, adds a payment to order Y, and omits order Z (along with its items and payments): X now counts in R1/R2, Y's reconciliation is re-evaluated, Z and its items and payments are logically deleted and excluded everywhere, and the change trail lists exactly those changes.
- AE6. **Covers R11, R15.** Given a delivery missing the payments file, or one whose orders file has lost most of its rows (beyond the delete threshold), the run fails, is logged as failed with the reason, and silver/gold are unchanged.
- AE7. **Covers R5, R11, R12.** Given an order whose item rows include one with a negative price, that row lands in quarantine with its rule and reason and is excluded from sales. The rest of the order's valid data still loads, and the order appears in R3 as `has_quarantined_rows`, with the excluded amount shown, not as `amount_mismatch`.
- AE8. **Covers R19.** Given an order purchased at 2018-01-31 23:59:59, it counts in January 2018 no matter the machine or session timezone.
- AE9. **Covers R18.** Given a completed run, when the database is wiped and the replay command runs from landing, the R1–R3 exports are byte-for-byte equal to the original run.

---

## Success Criteria

- A reviewer can go from `git clone` to the three answers, the dashboard and green tests by following only the README.
- On the real Olist data the outputs are consistent with the definitions, and the README documents the real quality issues found with counts. Expected real-world mismatches (for example installment interest included in `payment_value`) are explained, not hidden.
- Rerunning never changes results, and a CDC delta demonstrably changes only what it should.
- In the interview, the candidate can justify each layer and feature against the problem and clearly separate what was implemented and validated from what is proposed.
- `ce-plan` can produce an implementation plan from this document without inventing behavior, scope or acceptance rules.

---

## Scope Boundaries

- No cloud services, no Spark/PyDeequ, no Power BI. Data volume (~100k orders) fits comfortably in single-node, in-memory processing.
- No running orchestrator (Airflow/Dagster). The pipeline is a CLI, and the docs describe how its steps map to a DAG.
- No full SCD Type 2 history. Silver holds current state and the change trail provides auditability. SCD2 is documented as an evolution.
- No partial (delta-only) deliveries. Every delivery is a full snapshot (R15).
- Other Olist files (reviews, sellers, geolocation, category translation) are not used. Near-duplicate category names (for example `casa_conforto` / `casa_conforto_2`) are kept distinct as given.
- No interactive BI server (Metabase/Streamlit). The static HTML is enough for the three questions.
- Alerting is limited to structured log + optional webhook. No email, pager or chat integrations.
- Large-volume, streaming and multi-source scenarios are discussed, not implemented.

---

## Key Decisions

- **Chosen focus: processing reliability.** The answers are correct and stay correct across reruns, incremental deliveries and dirty data (idempotency, snapshot CDC, severity-based quality, lineage). The HTML dashboard is a convenience layer, not the focus. The README's "focus" line uses this wording.
- **Case 10, "lean senior" depth:** the panel weighs fit-to-problem, so depth goes into correctness, reliability and quality rather than tool count.
- **ETL in Python (not ELT/dbt):** the candidate's choice. Transformations stay in testable Python. SQL owns the gold business answers, which keeps "answered through SQL" literal.
- **Medallion with a landing zone:** landing keeps every delivery as received, for replay and failure recovery without re-downloading. Bronze makes those raw rows queryable in SQL for investigation and is the CDC baseline. Silver holds clean current state, and gold holds business meaning. This **implements** the statement's optional prompts on data updates and failure recovery instead of only discussing them. Large volumes and new sources stay discussed-only.
- **Snapshot-diff CDC against source-row hashes:** the sources are static files with no change log, so CDC compares full deliveries by key and source-row content hash. Comparing with transformed silver would report phantom changes. Order status changes are the realistic change case.
- **Severity + quarantine for quality:** fail-fast would never load the real data, and load-everything hides problems. Only file/delivery-level problems block. Row-level problems, including bad keys, are quarantined.
- **Reconciliation gaps are findings, not rejects, and quarantine never masks them:** quarantining whole orders would make question 3 silently wrong. Row-level quarantine gets its own visible reason instead of a misleading mismatch.
- **Order deletes cascade, orphans are quarantined:** keeps reconciliation independent of query shape and makes referential problems visible with counts.
- **Lean alerting kept on purpose:** quality alerting is part of the candidate's real-world experience. A small sink interface (log by default, optional webhook) shows the pattern without building a framework.
- **Static HTML dashboard:** zero extra services for the reviewer, rebuilt from gold every run.
- **Exact decimals and a strict `> 0.01` tolerance, naive timestamps:** avoids float artifacts at the one-cent boundary and timezone drift at month boundaries.
- **Categories kept in original Portuguese, missing → `unknown` (ranked normally); top-10 ties broken by name:** deterministic and documented, with no use of out-of-scope files.
- **English for code and docs:** the README must be in English, and one language keeps everything consistent.
- **Honest time accounting:** medallion + CDC + BI go beyond the suggested 4h. The README states the real time spent and mirrors the delivery tiers.

---

## Dependencies / Assumptions

- Docker is available locally to run PostgreSQL (verified on the dev machine). Python 3.13 with Poetry is the project baseline (verified from `pyproject.toml`).
- The Olist dataset is downloaded manually from Kaggle. A Kaggle CLI token is optional.
- Customer state comes from the order's `customer_id` in the customers file (not `customer_unique_id`). Month comes from `order_purchase_timestamp`.
- Real `payment_value` can include installment interest, so a meaningful number of real `amount_mismatch` flags is expected. Profiling will quantify it.

---

## Outstanding Questions

### Deferred to Planning

_All resolved in the [plan](../plans/2026-11-25-001-feat-olist-medallion-pipeline-plan.md) (Key Technical Decisions) and validated by the data profile in [`docs/data-quality.md`](../data-quality.md)._

- [Affects R7, R15][Technical] How deliveries are identified in landing (folder per delivery vs. checksum manifest) and how the CDC demo delta is generated.
- [Affects R11][Technical] Validation library (e.g., pandera on polars) vs. a small in-house rule engine, and where checks live.
- [Affects R10, R20][Technical] Gold as SQL views vs. materialized tables, and the HTML templating/charting approach.
- [Affects R11, R14, R15][Technical] Transaction boundaries guaranteeing no partial effect on silver/gold, and how "last accepted delivery" is recorded.
- [Affects R15][Technical] The mass-delete threshold value and whether it is configurable.
- [Affects R23, R24][Technical] How tests get an isolated PostgreSQL (compose service vs. testcontainers) locally and in CI.
- [Affects R12][Needs research] Profile the real dataset to enumerate actual quality issues and their counts.
