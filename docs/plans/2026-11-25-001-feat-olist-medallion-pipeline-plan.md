---
title: "feat: Olist medallion ETL pipeline with reconciliation, CDC and quality gates"
type: feat
status: completed
date: 2026-11-25
origin: docs/brainstorms/2026-11-25-olist-sales-pipeline-requirements.md
---

# feat: Olist medallion ETL pipeline with reconciliation, CDC and quality gates

## Summary

Build a Python CLI that moves the five Olist CSVs through **landing (files) → bronze → silver → gold (PostgreSQL schemas)**. Python owns parsing, typing, quality rules and one key+hash **merge engine**, which provides both idempotency and CDC. Versioned SQL owns the business definitions of the three answers in gold. Delivery has two phases: a verified **core** (correct answers, idempotent, quality-gated, logged, tested) first, then the **extras** in their agreed order (CDC completion, replay/lineage, HTML dashboard, webhook alerts, CI, docs).

---

## Problem Frame

The case requires three SQL-answerable business questions over messy multi-file e-commerce data. The answers must stay correct across reruns, and quality issues must be documented. The panel judges correctness, reliability, clarity and fit of decisions. See origin for the full frame (`docs/brainstorms/2026-11-25-olist-sales-pipeline-requirements.md`).

---

## Requirements

All requirements are carried from origin (R1–R26). Grouped trace:

- **Business answers:** R1 sales/ticket by month×state · R2 top-10 categories/month (`unknown` ranked) · R3 one reconciliation row per flagged order · R4 no fan-out · R5 reason precedence `no_payment > no_items > has_quarantined_rows > amount_mismatch` · R6 versioned SQL + deterministic committed exports.
- **Medallion:** R7 immutable landing per delivery · R8 bronze faithful + lineage + source-row hash · R9 silver grain/keys, exact decimals · R10 gold from silver, run-stamped.
- **Quality:** R11 severities (blocking file-level / row-level quarantine) · R12 reconciliation gaps never quarantined, `unknown` category, issues with counts · R13 lean alert sink (log + optional webhook).
- **Reliability:** R14 idempotency through the full path · R15 full-snapshot CDC, source-hash diff, cascade, mass-delete guard, change trail · R16 run log · R17 lineage · R18 replay from landing · R19 naive timestamps.
- **BI / delivery:** R20 static offline dashboard (non-fatal) · R21 local one-command DX · R22 data acquisition · R23 tests · R24 CI · R25 README · R26 ADRs, workflow trail, video script.

**Origin actors:** A1 reviewer, A2 operator, A3 business consumer
**Origin flows:** F1 first full load, F2 identical rerun, F3 incremental delivery, F4 investigation
**Origin acceptance examples:** AE1 statement example (R1–R3, R5) · AE2 one-cent boundary (R3) · AE3 multi-item/payment + identical items (R4, R9) · AE4 idempotency incl. forced/line-ending variants (R6, R14) · AE5 CDC delta (R15) · AE6 blocking failures (R11, R15) · AE7 quarantined row in reconciliation (R5, R11, R12) · AE8 month-end timestamp (R19) · AE9 replay (R18)

**Delivery tiers (from origin):** Core = R1–R12, R14, R16, R19, R21–R23, R25 → units U1–U7. Extras in order: R15 → R17+R18 → R20 → R13 webhook → R24 → R26 → units U8–U13.

---

## Scope Boundaries

Carried from origin: no cloud, Spark/PyDeequ, Power BI or running orchestrator; no SCD2; no partial (delta-only) deliveries; no other Olist files; no BI server; alerting limited to log + optional webhook; volume/streaming/multi-source discussed only.

### Deferred to Follow-Up Work

- Airflow/Dagster DAG wrapping the CLI steps: documented mapping in README only.
- Bronze retention/compaction policy (bronze keeps one partition per delivery): documented as evolution.
- Type checking with mypy in CI: optional polish if time remains after U13.

---

## Context & Research

### Relevant Code and Patterns

- Greenfield repo. It has only `pyproject.toml` (Poetry, Python ≥3.13, empty deps), an empty placeholder package and `tests/__init__.py`. No existing patterns to follow. This plan establishes them.
- Local environment verified: Docker running, Poetry available, Python 3.13.

### Institutional Learnings

- None yet (`docs/solutions/` does not exist). `ce-compound` will seed it after execution.

### External References

- Not gathered. The stack is mature and well known: polars, psycopg 3 (COPY support), PostgreSQL 16, pytest, Jinja2, Plotly. Version pinning happens in U1.
- Known Olist dataset traits to verify in U2: ~99k orders, products with null category (~600), order_items with repeated identical rows per unit (no quantity column), `payment_type = 'not_defined'` rows, payment values possibly including installment interest, `customer_unique_id` repeating across `customer_id`, misspelled product columns (`product_name_lenght`).

---

## Key Technical Decisions

> Written before implementation. Where the build deviated (quality runs in memory before Tx2, the source hash is
> md5 over a JSON array of the row, exports are fatal), the [Execution Notes](#execution-notes-2026-11-25) at the
> end are authoritative.

- **Package `olist_pipeline`** (replacing the empty placeholder package), Poetry project `olist-sales-pipeline`. A console script `olist-pipeline` is exposed.
- **All CSV columns read as strings (no schema inference).** Floats never enter the pipeline. Money is validated as a decimal string by rule and cast to PostgreSQL `numeric` (unconstrained scale, so nothing is rounded silently). A rule flags values with more than 2 decimals. Timestamps are parsed as naive datetimes into `timestamp without time zone` (R19).
- **In-house declarative quality engine**. It works like PyDeequ's Check/Constraint: each rule = entity + name + severity + polars predicate + description. Three severities: `blocking` (abort before silver), `quarantine` (row excluded, recorded with reason), `warn` (counted and reported, row kept). An example of `warn`: an order whose customer is missing keeps the order for Q3 and its state becomes `unknown`.
- **Python = cleaning, SQL = business**. Python builds landing/bronze/silver. Versioned SQL files rebuild gold tables inside the run's silver transaction. The three question queries are thin, ordered selects over gold. Every business definition the panel audits sits in SQL.
- **One merge engine for idempotency and CDC**. Silver rows carry `_source_hash`, a stable hash of the source-row fields. Each run compares the delivery's *valid* rows with active silver rows by business key + `_source_hash` and applies insert / update / soft-delete. Silver stores the source hash, not transformed values, so this is equivalent to diffing against the last accepted delivery and produces no phantom changes (origin R15). Quarantined rows are absent from both sides, so they never reappear as changes.
- **Stable row hashing.** md5 over a canonical string of source fields (fixed column order, explicit null marker, separator), never polars' built-in row hash, which is not stable across versions or processes. Line endings vanish at CSV parse, so content-identical files hash identically (AE4).
- **Delivery identity.** `delivery_id` = sha256 over the sorted per-file sha256s. Landing path `data/landing/<UTC timestamp>_<delivery_id[:12]>/` holds the 5 files + `manifest.json`. A delivery whose `delivery_id` already exists is not re-archived.
- **Transactions.** The run log is written on its own autocommit connection (`running` → `success`/`failed`), so failures are always recorded. **Tx1:** bronze partition replace for this delivery (delete-by-delivery + COPY), committed so a failed delivery stays queryable. **Tx2:** quality → silver merge → quarantine upsert → change trail → gold rebuild → mark delivery `accepted`, all-or-nothing (R11 "no partial effect on silver/gold"). Dashboard and exports run after Tx2 commits and are non-fatal (R20).
- **Quarantine as current state.** `quality.quarantine` is unique on (entity, business key, rule, source hash), with first/last-seen run and an `is_active` flag. Entries not re-observed in a run are deactivated. Reruns never accumulate rows (R14). The reconciliation build reads active item/payment quarantine rows by `order_ref` to produce `has_quarantined_rows` with excluded amounts (R5).
- **Referential rules use the delivery's valid parent set.** Items/payments whose order is missing from the current valid orders become `orphan_*` quarantine rows. This one rule implements the delete cascade too: an order omitted from a delivery makes its children orphans, which soft-deletes them from silver (R15, AE5).
- **Mass-delete guard.** If soft-deletes for an entity exceed a share of its active rows (default 0.5, env `MASS_DELETE_THRESHOLD`, CLI override `--allow-mass-delete`), Tx2 aborts as blocking (AE6).
- **Gold materialized as tables, fully rebuilt each run** inside Tx2, each row stamped `_built_by_run`. At ~100k orders a full rebuild takes milliseconds, keeps gold always consistent with silver, and avoids view-time recomputation for exports and the dashboard.
- **Deterministic exports.** Each query has an explicit total ORDER BY. Decimals are formatted with 2 fixed places, UTF-8, `\n` line endings, written to `results/q{1,2,3}_*.csv` (R6).
- **Tests on a dedicated PostgreSQL test database** in the same compose service (`olist_test`), and a `services: postgres` container in CI. A fixture drops/recreates the app schemas and applies migrations per test. A fixture builder writes small fictitious CSV deliveries to tmp dirs.
- **Schema migrations = ordered plain SQL files** applied by a tiny runner that records `meta.schema_migrations`. This avoids an Alembic dependency for a handful of DDL files.
- **CLI with Typer**, structured JSON logging via stdlib, settings from env (`DATABASE_URL`, `TEST_DATABASE_URL`, `ALERT_WEBHOOK_URL`, `MASS_DELETE_THRESHOLD`) with `.env.example`. Webhook via stdlib `urllib` (no extra dependency).
- **Dashboard: Jinja2 template + Plotly with inline JS**. One offline, interactive HTML file at `reports/dashboard.html` (gitignored). A screenshot is committed under `docs/` for the README.
- **Tooling:** ruff (lint + format), pytest, Makefile as the single entry point (`up`, `init`, `run`, `delta-demo`, `replay`, `dashboard`, `test`, `lint`, `down`).

---

## Open Questions

### Resolved During Planning

- Delivery identification in landing → folder per delivery + manifest + `delivery_id` from file checksums (see Key Technical Decisions).
- Validation library → in-house rule engine.
- Gold as views vs tables → rebuilt tables inside Tx2.
- Transaction boundaries / "last accepted delivery" → Tx1 bronze, Tx2 silver+gold. `meta.deliveries.status` records accepted/rejected, and silver's `_source_hash` is the effective baseline.
- Mass-delete threshold → 0.5 default, env-configurable, CLI override.
- Test DB isolation → dedicated database, per-test schema reset.
- CDC demo delta generation → a `make-delta` command derives a full delivery from an existing one: flip N `shipped`/`invoiced` orders to `delivered`, add a payment to one order, drop one order with its children, and print the expected R1–R3 deltas for the video.

### Deferred to Implementation

- Exact rule list and thresholds: finalized from U2 profiling counts.
- Whether polars' `Decimal` dtype is needed at all, or validated strings → PostgreSQL `numeric` is enough: decide when writing U4. Strings are preferred.
- Exact Plotly chart set and layout: settled in U10 (one series per chart, accessible palette, light/dark).
- Whether replay should process all accepted deliveries in order or only the latest: start with all in order (exercises CDC), and check that outputs match AE9.

---

## Output Structure

    .
    ├── docker-compose.yml            # postgres:16, creates olist + olist_test
    ├── Makefile
    ├── .env.example
    ├── .gitignore                    # data/raw/*, data/landing/, data/deliveries/, reports/
    ├── .github/workflows/ci.yml
    ├── pyproject.toml
    ├── README.md
    ├── data/raw/.gitkeep             # user drops the 5 Olist CSVs here
    ├── results/                      # committed q1/q2/q3 CSV exports
    ├── sql/
    │   ├── migrations/               # 001_schemas … 00N_gold (ordered DDL)
    │   ├── gold/                     # business definitions (build_*.sql)
    │   └── queries/                  # q1_*.sql q2_*.sql q3_*.sql (+ lineage helpers)
    ├── src/olist_pipeline/
    │   ├── cli.py  config.py  logging.py  db.py
    │   ├── sources.py                # entity contracts: file, columns, key, parse spec
    │   ├── landing.py  bronze.py
    │   ├── quality/ (rules.py, engine.py)
    │   ├── silver.py                 # parse/type/dedup per entity
    │   ├── merge.py                  # key+hash diff, apply, change trail, guard
    │   ├── gold.py  export.py  runlog.py  alerts.py
    │   ├── pipeline.py               # orchestration: run / replay
    │   ├── demo.py                   # make-delta generator
    │   └── dashboard/ (render.py, template.html.j2)
    ├── scripts/profile_olist.py      # U2 profiling, writes docs/data-quality.md tables
    ├── tests/
    │   ├── conftest.py  builders.py
    │   ├── unit/ …
    │   └── integration/ …
    └── docs/
        ├── brainstorms/ plans/ solutions/
        ├── adr/                      # 0001…000N short ADRs
        ├── architecture.md  data-quality.md  video-script.md
        └── img/dashboard.png

---

## High-Level Technical Design

> *This illustrates the intended approach and is directional guidance for review, not implementation specification. The implementing agent should treat it as context, not code to reproduce.*

```mermaid
flowchart LR
    RAW[data/raw/*.csv] -->|verify: 5 files, columns, readable<br/>BLOCKING| LAND[(landing/<ts>_<id>/<br/>files + manifest)]
    LAND -->|Tx1: replace partition<br/>strings + lineage + _source_hash| BRZ[(bronze.*)]
    BRZ --> QE{quality engine}
    QE -->|quarantine rules| QUA[(quality.quarantine<br/>current state)]
    QE -->|warn rules| CHK[(quality.check_results)]
    QE -->|valid rows| MRG[merge: key + _source_hash<br/>insert / update / soft-delete<br/>mass-delete guard BLOCKING]
    MRG -->|Tx2| SLV[(silver.*)]
    MRG --> CT[(meta.change_log)]
    SLV -->|sql/gold/*.sql<br/>Tx2| GLD[(gold.*)]
    QUA -.excluded amounts.-> GLD
    GLD --> EXP[results/q1..q3.csv]
    GLD --> DASH[reports/dashboard.html<br/>non-fatal]
    RUN[(meta.pipeline_runs<br/>autocommit)] -.wraps every step.- QE
```

Run lifecycle: `running` → (blocking failure → `failed`, delivery `rejected`, silver/gold untouched) | (Tx2 commit → `success`, delivery `accepted`) → post-steps (exports, dashboard, alerts) whose failures are logged as warnings on the run.

---

## Implementation Units

### Phase A — Core

### U1. Scaffolding, local infrastructure and migrations

**Goal:** A reviewer can `make up && make init` and get a PostgreSQL with all schemas. The project installs and the test harness connects.

**Requirements:** R21, R9/R10 (DDL), R16 (meta tables)

**Dependencies:** None

**Files:**
- Modify: `pyproject.toml` (deps: polars, psycopg[binary], typer, jinja2, plotly; dev: pytest, ruff; console script; package rename)
- Create: `src/olist_pipeline/__init__.py`, `config.py`, `logging.py`, `db.py`, `cli.py` (skeleton with `init-db`)
- Delete: the empty placeholder package
- Create: `docker-compose.yml`, `Makefile`, `.env.example`, `.gitignore`, `data/raw/.gitkeep`
- Create: `sql/migrations/001_schemas.sql` (landing metadata in `meta`; schemas `bronze`, `silver`, `quality`, `gold`, `meta`), `002_meta.sql` (pipeline_runs, run_entity_metrics, deliveries, change_log, schema_migrations), `003_bronze.sql`, `004_silver.sql` (typed tables, PKs per R9, `_source_hash`, `_is_deleted`, `_deleted_by_run`, `_last_changed_run`, `_delivery_id`), `005_quality.sql` (quarantine, check_results), `006_gold.sql`
- Test: `tests/conftest.py`, `tests/integration/test_migrations.py`

**Approach:**
- Compose runs postgres:16 on a non-default host port (to avoid clashing with a local Postgres) with a healthcheck, plus an init script creating `olist_test`.
- The migration runner applies files in lexical order once each, recorded in `meta.schema_migrations`.
- Silver numeric columns use unconstrained `numeric`. Timestamps use `timestamp without time zone`.

**Test scenarios:**
- Happy path: applying migrations on an empty DB creates all five schemas (bronze, silver, quality, gold, meta) and expected tables.
- Edge case: applying migrations twice is a no-op (no errors, no duplicate migration rows).

**Verification:** `make up && make init` succeeds on a clean machine. The pytest fixture can reset and migrate the test DB.

---

### U2. Profile the real Olist dataset

**Goal:** Turn "quality issues" into measured facts with counts. They drive the rule list in U4 and seed `docs/data-quality.md`.

**Requirements:** R12 (issues with counts), R25 (quality section), Success Criteria (real mismatches explained)

**Dependencies:** U1. **External prerequisite:** the 5 CSVs in `data/raw/`.

**Files:**
- Create: `scripts/profile_olist.py`
- Create: `docs/data-quality.md` (draft tables: issue, entity, count, treatment)

**Approach:**
- Read all files as strings with polars. Measure: row counts. Key uniqueness per R9 grain. Exact-duplicate rows. Same-key-different-content rows. Nulls per column. Unparseable money/timestamps. Values with >2 decimals. Negative or zero amounts. `payment_type` distribution (incl. `not_defined`). Orphans across entities. Orders without items or payments. Products without category. Identical item rows per order (multi-unit). Delivered orders lacking a delivered date. Purchase timestamps near month boundaries. A first-pass reconciliation mismatch distribution (to size the installment-interest effect).
- Output is markdown tables. The script is rerunnable and documented in README.

**Execution note:** Run before finalizing U4's rule set. Rules must be justified by observed issues (or by the challenge's own edge cases), not invented.

**Test expectation:** none. This is an exploratory script, and its findings are verified by U4/U6 tests and reviewed in the doc.

**Verification:** `docs/data-quality.md` lists every observed issue with a count and a proposed treatment that maps to a U4 rule or an explicit "accepted as-is" note.

---

### U3. Source contracts, input verification, landing and bronze

**Goal:** Deterministically verify, archive and load a delivery into bronze with lineage, and fail loudly and early on file-level problems.

**Requirements:** R7, R8, R11 (blocking file checks), R16 (run start/end, delivery record), R22, F1 failure path, AE6 (missing file)

**Dependencies:** U1

**Files:**
- Create: `src/olist_pipeline/sources.py`, `landing.py`, `bronze.py`, `runlog.py`
- Test: `tests/builders.py` (fictitious delivery writer), `tests/unit/test_landing.py`, `tests/integration/test_bronze.py`

**Approach:**
- `sources.py` declares, per entity, the file name, required columns, business key, the canonical field order used for `_source_hash`, and the parse spec consumed by U4.
- Verification checks all five files exist, are readable as UTF-8 CSV, and contain the required columns. Any failure is blocking: the run is recorded as `failed` with the reason, and nothing touches the DB beyond the run log.
- Landing computes per-file sha256 and `delivery_id`, copies the files into the delivery folder with `manifest.json`, and skips the copy when the delivery exists already.
- Bronze Tx1 deletes the rows for this `delivery_id` and COPYs the string rows plus `_run_id`, `_delivery_id`, `_source_file`, `_row_number`, `_source_hash`.
- `runlog.py` handles start, finish and fail on an autocommit connection, plus the per-entity metrics writer.

**Test scenarios:**
- Happy path: a valid fictitious delivery is archived with a manifest whose checksums match, and bronze row counts equal file row counts with lineage columns populated.
- Edge case: loading the same delivery twice leaves bronze row counts unchanged and does not create a second landing folder.
- Edge case: the same content with CRLF line endings → a different `delivery_id`, but identical `_source_hash` values per row.
- Covers AE6 (part). Error path: missing `olist_order_payments_dataset.csv` → run `failed` with a reason naming the file, no bronze rows written, silver/gold untouched.
- Error path: a file missing a required column → blocking failure naming the column.
- Error path: a non-UTF-8 or unreadable file → blocking failure.

**Verification:** Bronze is queryable in SQL by delivery, and every failure mode leaves a `failed` run row with a human-readable reason.

---

### U4. Quality engine and silver parsing

**Goal:** Produce valid, typed rows per entity at the R9 grain, plus quarantine and warn results, from one delivery's bronze rows.

**Requirements:** R9, R11 (row-level), R12, R19, AE3 (identical items kept), AE7 (quarantined row), AE8 (timestamp)

**Dependencies:** U2 (rule list), U3

**Files:**
- Create: `src/olist_pipeline/quality/rules.py`, `quality/engine.py`, `silver.py`
- Test: `tests/unit/test_quality_engine.py`, `tests/unit/test_silver_parsing.py`

**Approach:**
- The engine evaluates rules entity by entity in dependency order (customers, products → orders → items, payments), because referential rules need the parent's *valid* key set.
- Per row it collects every failing quarantine rule, so all reasons are recorded. Warn rules only count.
- Dedup: exact duplicate rows on the R9 key are dropped and counted. Same key with different content quarantines all rows of that key (`conflicting_duplicate_key`).
- Starting rule set, to be adjusted by U2:
  - Quarantine: null or unparseable key, unparseable money or timestamp, negative price/freight/payment, orphan item, orphan payment.
  - Warn: order without customer (state → `unknown`), item without product or with null category (→ `unknown`), money with >2 decimals, `payment_type = 'not_defined'`, delivered order without delivered date.
- `unknown` category labelling happens in silver conformance, not in gold.
- Outputs feed U5: valid rows per entity, quarantine records (entity, key, `order_ref`, rule, reason, raw payload, source hash), and check results (rule, severity, failed count).

**Execution note:** Implement test-first. These rules are the heart of correctness and are cheap to unit-test on tiny in-memory frames.

**Test scenarios:**
- Happy path: a clean fictitious delivery → all rows valid, zero quarantine, all check results passing.
- Covers AE3. Edge case: two item rows identical except `order_item_id` → both valid, neither deduplicated.
- Edge case: an exact duplicate row (same key and content) → one kept, duplicate count = 1.
- Edge case: same key, different content → both quarantined with `conflicting_duplicate_key`.
- Covers AE7. Error path: an item with negative price → quarantined with rule and reason, other items of the order valid.
- Error path: a payment with `payment_value` "12,50" (unparseable) → quarantined. The raw payload is preserved.
- Edge case: a payment whose order is absent from the valid orders → quarantined `orphan_payment`.
- Edge case: a product with null category → valid, conformed category `unknown`, warn count incremented.
- Edge case: an order whose customer is missing → kept (warn), state `unknown`.
- Covers AE8. Edge case: purchase `2018-01-31 23:59:59` parses to a naive datetime in January, whatever `TZ` env is set to in the test.
- Edge case: money "10.005" → valid value kept exactly, plus a warn for >2 decimals (no rounding).

**Verification:** For any delivery, valid + quarantined + dropped duplicates = read rows for each entity, and the engine's counts reconcile in the run metrics.

---

### U5. Silver merge engine (idempotency foundation)

**Goal:** Apply valid rows to silver by business key + `_source_hash` with insert/update/soft-delete in Tx2. Maintain quarantine current state and the change trail. Running twice yields zero changes.

**Requirements:** R14, R15 (merge, change trail, guard), R12 (quarantine current state), R16 (inserted/updated/deleted counts), F2, AE4

**Dependencies:** U4

**Files:**
- Create: `src/olist_pipeline/merge.py`
- Test: `tests/unit/test_merge_diff.py`, `tests/integration/test_idempotency.py`

**Approach:**
- The diff is computed in Python by joining incoming valid (key, hash) with active silver (key, hash): new key = insert, changed hash = update, missing active key = soft-delete, equal = unchanged.
- Rows are applied via temp staging tables + COPY + set-based `INSERT … ON CONFLICT` / `UPDATE` / soft-delete statements. A previously soft-deleted key that reappears is revived as an update.
- The mass-delete guard is evaluated per entity before applying. A breach raises a blocking error that rolls back Tx2.
- The change trail inserts one row per applied change (run, entity, key, op, old/new hash).
- Quarantine upsert on its unique key, with entries not observed this run deactivated.
- A `--force` flag bypasses the "delivery already accepted" short-circuit so the full diff path runs (AE4). Without `--force`, an already-accepted `delivery_id` still runs the full path. The short-circuit is only an optimization flag and is off by default, so idempotency is always proven by the diff.

**Execution note:** Write the idempotency and merge-equivalence integration tests first.

**Test scenarios:**
- Happy path: first load inserts all valid rows, and the change trail counts equal the inserted counts.
- Covers AE4. Integration: run the same delivery twice → second run has 0 inserts/updates/deletes, identical silver counts, identical active quarantine count, no new change-trail rows.
- Covers AE4. Integration: rerun with the CRLF variant of the same delivery → 0 changes.
- Integration (property): load delivery D1, then D2 via merge → silver equals a fresh DB that loaded only D2 (active rows, values and hashes).
- Edge case: a soft-deleted key that reappears in a later delivery is revived (not duplicated).
- Edge case: a previously valid row that becomes invalid → quarantined and soft-deleted from silver. When fixed later → revived and its quarantine entry deactivated.
- Error path: deletes beyond the threshold → blocking failure, silver/gold/quarantine unchanged, delivery `rejected`, run `failed` with the entity and share.

**Verification:** Idempotency holds through the real diff path, not through a checksum skip, and the merge-equivalence property holds.

---

### U6. Gold business SQL, question queries and exports

**Goal:** Encode the three answers' business definitions in versioned SQL, rebuilt in Tx2, with deterministic exports.

**Requirements:** R1–R6, R10, R12 (reconciliation never quarantined), AE1, AE2, AE3, AE7

**Dependencies:** U5

**Files:**
- Create: `sql/gold/build_sales_by_month_state.sql`, `build_top_categories_by_month.sql`, `build_payment_reconciliation.sql`
- Create: `sql/queries/q1_sales_by_month_state.sql`, `q2_top_categories_by_month.sql`, `q3_payment_reconciliation.sql`
- Create: `src/olist_pipeline/gold.py`, `export.py`
- Test: `tests/integration/test_acceptance_example.py`, `tests/integration/test_reconciliation.py`, `tests/integration/test_gold_sales.py`

**Approach:**
- **Q1:** active delivered orders joined to their per-order item sums (aggregated before joining), grouped by `date_trunc('month', purchase_ts)` and customer state. Ticket = sales ÷ count of distinct orders having ≥1 valid item.
- **Q2:** per-month category sums over delivered orders. Rank with `row_number()` ordered by sales desc, category asc. Keep ≤10. `unknown` participates.
- **Q3:** a full outer combination of per-order item totals, per-order payment totals and per-order active quarantine aggregates, attached to every active order. Exactly one reason per flagged order by the R5 precedence, and it includes orders with neither items nor payments (`no_payment`). Output includes status, both totals, difference, excluded quarantined amounts and reason.
- Each gold table carries `_built_by_run`. Queries ORDER BY a total key. Exports use fixed 2-decimal formatting.

**Execution note:** Start with a failing acceptance test reproducing the statement's A/B/C example (AE1).

**Test scenarios:**
- Covers AE1. Integration: A/B/C fixture → Jan/2018 SP sales 150.00, ticket 75.00. Books 100.00 and Stationery 50.00 in the top list. Q3 has exactly B (`amount_mismatch`, 0.02) and C (`no_payment`). A is absent.
- Covers AE2. Edge case: difference exactly 0.01 → not flagged. 0.02 → flagged.
- Covers AE3. Integration: an order with 3 items (2 identical) and 2 payments → sales counts 3 items once each, paid total counts each payment once, and there is no mismatch when the totals agree.
- Covers AE7. Integration: an order with one negative-price item quarantined → Q3 reason `has_quarantined_rows` with the excluded amount, not `amount_mismatch`. Sales exclude that item.
- Edge case: an order with payments and no items → `no_items`. An order with neither → `no_payment`.
- Edge case: an order with no payments and items → exactly one row, reason `no_payment` (not duplicated as a mismatch).
- Edge case: a canceled order is excluded from Q1/Q2 but still evaluated in Q3.
- Edge case: a month with 12 categories where 10th and 11th tie → exactly 10 rows, and the alphabetically first wins the tie.
- Edge case: a month with 4 categories → 4 rows.
- Edge case: `unknown` with the highest sales ranks #1.
- Integration: exporting twice produces byte-identical files.

**Verification:** All AE-linked tests pass, and the queries run standalone in `psql` against gold.

---

### U7. Pipeline orchestration, CLI, run log and log alert sink

**Goal:** One command runs the whole core flow end to end with full run accounting. The core is complete and verifiable on real data.

**Requirements:** R11, R13 (log sink + interface), R16, R21, F1, F2, AE6

**Dependencies:** U3–U6

**Files:**
- Create: `src/olist_pipeline/pipeline.py`, `alerts.py`
- Modify: `src/olist_pipeline/cli.py` (commands: `init-db`, `run [--input] [--force] [--allow-mass-delete]`, `export`)
- Modify: `Makefile`
- Test: `tests/integration/test_pipeline_run.py`, `tests/unit/test_alerts.py`

**Approach:**
- `pipeline.run` steps: start run → verify → land → Tx1 bronze → quality → Tx2 (merge + quarantine + change trail + gold + delivery accepted) → finish `success` → post-steps (exports, dashboard hook, alerts).
- Any blocking exception → finish `failed` with reason, delivery `rejected`, alert emitted, non-zero exit code.
- The alert sink interface emits an event on blocking failures and when active quarantine > 0, plus a summary. The default sink is structured log.
- Run metrics are persisted per entity, along with check results. A concise run summary table is printed to the console.

**Test scenarios:**
- Covers F1. Integration: a full run on a fictitious delivery → run `success`, metrics rows per entity with read/valid/quarantined/inserted counts that reconcile, gold populated, exports written.
- Covers AE6. Integration: missing file → exit code non-zero, run `failed`, alert event logged, silver/gold row counts unchanged from before.
- Integration: an export/dashboard post-step raising → run stays `success` with a recorded warning.
- Unit: the log sink formats blocking and quarantine events with run id, entity, rule and count.

**Verification (core done gate):** on the real Olist data, `make run` succeeds, `results/` contains the three CSVs, a second `make run` changes nothing, and `make test` is green. Only then start Phase B.

---

### Phase B — Extras (in agreed order)

### U8. CDC completion: demo delta generator and delta scenarios

**Goal:** Make CDC demonstrable and verified for incremental deliveries (the merge engine already exists from U5).

**Requirements:** R15, F3, AE5, AE6 (mass delete), R26 (video scenario)

**Dependencies:** U7

**Files:**
- Create: `src/olist_pipeline/demo.py`
- Modify: `src/olist_pipeline/cli.py` (`make-delta --from <delivery> --out data/deliveries/<name>`)
- Test: `tests/integration/test_cdc.py`

**Approach:**
- `make-delta` copies a delivery and applies scripted mutations: flip selected non-delivered orders to `delivered`, append a payment to one order, remove one order and its items/payments. It prints the expected deltas to R1–R3 (computed beforehand from silver) so the video can state expectations before running.
- Also add a `truncate` mode that produces a delivery with most orders missing, to demo the guard.

**Test scenarios:**
- Covers AE5. Integration: D1 then D2 (X shipped→delivered, extra payment on Y, Z removed with its children) → X appears in Q1/Q2. Y's Q3 row is re-evaluated. Z and its items/payments are soft-deleted and absent from Q1–Q3. The change trail lists exactly: orders update X, payments insert Y, orders delete Z, items/payments delete for Z.
- Covers AE6. Integration: D2 with 80% of orders removed → blocking failure, nothing applied. The same with `--allow-mass-delete` → applied.
- Integration: D2 rerun → zero changes.

**Verification:** The `make delta-demo` target produces a delta, runs it and shows the change summary, matching the printed expectations.

---

### U9. Replay from landing and lineage queries

**Goal:** Prove recovery without re-download, and make F4 investigations a documented SQL path.

**Requirements:** R17, R18, F4, AE9

**Dependencies:** U8

**Files:**
- Modify: `src/olist_pipeline/pipeline.py` (`replay`), `cli.py`
- Create: `sql/queries/lineage_order.sql` (an order → its silver rows, quarantine entries, bronze rows, landing file, runs that changed it)
- Test: `tests/integration/test_replay.py`, `tests/integration/test_lineage.py`

**Approach:**
- Replay resets silver/quality/gold/meta change state (keeping landing files), then re-runs every `accepted` delivery from landing manifests in landing order through the normal pipeline.
- Lineage relies on columns already in place: silver `_delivery_id`/`_last_changed_run`, bronze `_source_file`/`_row_number`, landing manifest.

**Test scenarios:**
- Covers AE9. Integration: run D1 and D2, capture exports, wipe the DB, replay → exports byte-identical.
- Integration: replay skips a delivery recorded as `rejected`.
- Covers F4. Integration: the lineage query for a quarantined item returns its rule, raw payload, bronze row number and landing file path.

**Verification:** `make replay` reproduces committed results exactly.

---

### U10. Static HTML dashboard

**Goal:** One offline, interactive page for A3 showing the answers, quality health and run history.

**Requirements:** R20

**Dependencies:** U7 (U9 optional)

**Files:**
- Create: `src/olist_pipeline/dashboard/render.py`, `dashboard/template.html.j2`
- Modify: `pipeline.py` (post-step), `cli.py` (`dashboard`)
- Create: `docs/img/dashboard.png` (screenshot after real run)
- Test: `tests/integration/test_dashboard.py`

**Approach:**
- Reads only gold + meta + quality. Sections:
  - KPIs: total sales, orders, ticket, flagged orders.
  - Q1: sales by month with a state filter, plus a state table.
  - Q2: top-10 per month with a month selector.
  - Q3: reasons breakdown + a top-N divergences table.
  - Quality: checks by severity, active quarantine by rule.
  - Run history: last N runs with status and counts.
- Plotly JS inlined. One series per chart, with a validated accessible palette in light and dark mode.

**Test scenarios:**
- Integration: after a fictitious run, the HTML exists, is self-contained (no external `src`/`href` URLs), and contains the run id and the Q1 total.
- Error path: a template error → run still `success`, warning recorded.

**Verification:** The file opens offline in a browser and its numbers match the `results/` CSVs.

---

### U11. Optional webhook alert sink

**Goal:** Show the real-world quality alerting pattern with zero default footprint.

**Requirements:** R13

**Dependencies:** U7

**Files:**
- Modify: `src/olist_pipeline/alerts.py`, `config.py`, `.env.example`
- Test: `tests/unit/test_alerts.py`

**Approach:** When `ALERT_WEBHOOK_URL` is set, POST a compact JSON summary (run id, status, failing rules, counts) with timeout. A webhook failure is logged and never fails the run.

**Test scenarios:**
- Happy path: with a URL set and a local stub HTTP server, a quarantine event POSTs the expected JSON fields.
- Error path: an unreachable URL → warning logged, run unaffected.
- Edge case: env unset → no HTTP attempted.

**Verification:** The default run makes no network calls.

---

### U12. CI workflow

**Goal:** Every push runs lint and the full test suite against a real PostgreSQL.

**Requirements:** R24

**Dependencies:** U7 (works with whatever tests exist)

**Files:**
- Create: `.github/workflows/ci.yml`

**Approach:** Ubuntu runner, Python 3.13, Poetry install with cache, `services: postgres:16` with healthcheck, env `TEST_DATABASE_URL`, `ruff check`, `ruff format --check`, `pytest`.

**Test expectation:** none. This is config, validated by a green CI run on push.

**Verification:** The workflow passes on GitHub after the first push.

---

### U13. Documentation, real-data run and submission package

**Goal:** A reviewer can reproduce everything and understand every decision. The video has a script.

**Requirements:** R6 (committed results), R12, R25, R26, Success Criteria

**Dependencies:** U7 (core). Extras sections reflect whatever of U8–U12 shipped.

**Files:**
- Create/Modify: `README.md`, `docs/architecture.md` (mermaid of the flow above), `docs/data-quality.md` (finalized with real counts and treatments), `docs/video-script.md`, `docs/adr/0001-python-etl-medallion.md`, `0002-severity-quarantine.md`, `0003-single-merge-engine-cdc.md`, `0004-business-logic-in-sql-gold.md`, `0005-static-dashboard.md`
- Create: `results/q1_sales_by_month_state.csv`, `results/q2_top_categories_by_month.csv`, `results/q3_payment_reconciliation.csv` (from the real run)

**Approach:**
- README follows R25 exactly: case + focus ("processing reliability") + time spent; data download (manual + Kaggle CLI); `make` workflow; querying (psql examples); tests with ≤3 highlighted scenarios (AE4 idempotency, AE3/AE1 multi-item/payment, AE2 one-cent boundary) each with expected result and the bug class it catches; two investigated decisions (candidates: the identical-item-rows dedup trap; quarantine masking reconciliation, found by agent review); assumptions; quality issues with counts; implemented-vs-proposed mirroring tiers; evolution discussion; AI usage & verification (the compound-engineering workflow, the multi-persona doc review and what it caught, how outputs were verified).
- ADRs are short (context / decision / alternatives / consequences) and linked from the README, not duplicated.
- The video script uses the U8 delta scenario (expectations first, then run, then compare) and an F4 investigation of a real Q3 mismatch (installment interest).

**Test expectation:** none. This is documentation, validated by following the README from a clean clone.

**Verification:** A fresh clone + data download + README commands reproduces `results/` byte-for-byte, and every R25 item is present.

---

## System-Wide Impact

- **Interaction graph:** a single CLI entry point. `pipeline.run` is reused by `replay` and the delta demo, so every path exercises the same code.
- **Error propagation:** file-level and guard failures raise typed blocking errors, which the run log records as failed with reason and the delivery as rejected. Post-step errors are downgraded to run warnings. Row-level issues never raise.
- **State lifecycle risks:**
  - Partial writes are prevented by the Tx2 boundary.
  - Bronze partitions from rejected deliveries persist by design.
  - Quarantine and change trail are idempotent by unique keys.
  - Replay must reset all derived state together.
- **Integration coverage:** idempotency, merge-equivalence, CDC delta, replay and acceptance tests all run against real PostgreSQL. Unit tests alone cannot prove them.
- **Unchanged invariants:** landing files are never modified after archival, and gold is never written outside Tx2.

---

## Risks & Dependencies

| Risk | Mitigation |
|------|------------|
| Olist CSVs not yet downloaded (blocks U2 and the real run) | U1, U3–U6 proceed on fictitious fixtures. U2 runs as soon as data lands in `data/raw/`. |
| Unstable row hash makes reruns look like changes | Explicit md5 over canonical strings, and the CRLF/forced rerun tests guard it. |
| Silent float or rounding errors at the one-cent boundary | String reads + `numeric` without scale, and the boundary tests (AE2, 10.005 case). |
| Real Q3 shows many mismatches that look like bugs | U2 sizes them up front. README/data-quality explain installment interest with examples, and the F4 lineage query shows one live. |
| Scope overrun past the core | Hard gate after U7. Extras are cut from the bottom of the order and labelled "proposed". |
| Plotly inline makes a ~4 MB HTML file | Gitignored, with a screenshot committed. |
| Port clash with a local PostgreSQL | Compose maps a non-default host port. |

---

## Documentation / Operational Notes

- `docs/solutions/` is seeded by `ce-compound` after execution with non-obvious learnings (e.g., the identical-items trap, quarantine vs reconciliation).
- Time spent is tracked roughly per phase for the README.

---

## Sources & References

- **Origin document:** [docs/brainstorms/2026-11-25-olist-sales-pipeline-requirements.md](../brainstorms/2026-11-25-olist-sales-pipeline-requirements.md)
- Challenge statement: technical assessment, case 10 (not redistributed in this repo)

---

## Execution Notes (2026-11-25)

The post-plan document review (coherence, feasibility, scope-guardian, adversarial) found correctness gaps. They were
**implemented directly** instead of rewriting this plan. Deviations from the text above:

| Area | Plan said | Implemented | Why |
|---|---|---|---|
| Replay source of truth | `meta.deliveries` status, landing order | Append-only ledger `data/landing/runs.jsonl` (run order, outcome, `allow_mass_delete`) | Survives a DB wipe; handles D1→D2→D1 and recorded overrides (AE9) |
| Order-level quarantine | Children become `orphan_*`; Q3 built only on active orders | `parent_quarantined` rule; Q3 universe = silver orders ∪ quarantined orders ∪ orders referenced only by quarantine | A quarantined order must never vanish from Q3 |
| Delete cascade | Implemented via orphan quarantine | Children of an order no longer delivered are `cascade_delete` (change trail), not quarantine; true orphans stay quarantined | Separates legitimate CDC deletes from DQ issues; avoids alert noise |
| `no_payment` / `no_items` | Based on silver rows | Also count active quarantined rows | An order whose only payment is quarantined DID register a payment |
| Excluded amounts | Read from raw payload in SQL | Typed `excluded_amount` + `order_ref` columns filled by the engine; counted once per distinct source row | Unparseable money would crash the SQL cast; multi-rule rows would fan out |
| Quarantine identity | UNIQUE (entity, key, rule, hash) | `UNIQUE NULLS NOT DISTINCT`; exact duplicates collapsed before evaluation | NULL keys would be re-inserted on every rerun |
| Merge diff | Against active silver rows | Against all silver rows, explicit `revive` op | Correct op labels/counts for reappearing keys |
| Delivery status | Single status, set `rejected` on failure | Outcome per run in `meta.pipeline_runs`; an accepted delivery is never downgraded | A failed rerun must not rewrite history |
| Mass-delete guard | Share of active rows | Plus `MASS_DELETE_MIN_ROWS` (default 100) and 0-row safety | No division by zero; tiny fixtures don't trip it |
| `--force` | Bypasses an off-by-default short-circuit | No short-circuit exists; every run diffs fully; `--force` only records intent | Idempotency is proven, never skipped |
| Exports | Non-fatal post-step | Fatal (run `failed`, data committed); only dashboard/alerts are non-fatal | Exports are a core deliverable (R6) |
| File-verification failure | Delivery `rejected` | No delivery record (nothing archived); failed run only | Delivery identity requires the files |
| Alert interface | In U7 (core) | Module `alerts.py` (U11) hooked after the run log; core never depends on it | Keeps R13 an extra |
| `unknown` category | Labelled on silver items | Labelled on silver products; gold resolves via `COALESCE` | CDC on products keeps Q2 current |
| Demo `truncate` mode | In `make-delta` | Dropped; guard demo lives in tests | Unneeded production surface |
| Extras | — | Added `scripts/verify_results.py` (independent polars re-implementation of Q1–Q3) and an advisory lock against concurrent runs | Verification evidence; reliability focus |

### Final code review (2026-11-27)

A high-effort code review of the finished code reported 10 findings: nine code defects, all fixed with regression
tests, and one repository-hygiene item (a local, untracked folder kept out of the repo):

| # | Finding | Fix |
|---|---|---|
| 1 | Integers beyond PostgreSQL `integer` passed `^\d+$` and crashed Tx2 on `::integer` | `canonical_int` checks the int4 range; keys quarantined, attributes NULL + warn |
| 2 | Business key used raw text (`01` ≠ `1`) while the silver PK is integer → `ON CONFLICT` crash | Integer key columns canonicalised before building the key |
| 3 | `NaN`/`sNaN` accepted by `Decimal` for `excluded_amount` | Only finite decimals are money |
| 4 | Rolled-back Tx2 still reported merge counts in run metrics | Merge results cleared on rollback |
| 5 | Q2 tie-break depended on server collation | `COLLATE "C"` on text ordering in gold/exports |
| 6 | Crash between Tx2 commit and ledger append lost a delivery from replay | Ledger fsync + `heal_ledger` from `meta.deliveries` before each run/replay |
| 7 | `replay` dropped schemas before taking the run lock | Lock held for the whole replay sequence |
| 8 | Dashboard rendered before the run row was final (showed "running") | Rendered after `finish_run` |
| 9 | Source text could close the dashboard's inline `<script>` | `<`, `>`, `&` escaped in the embedded JSON |

### Deep validation (2026-11-27)

A clean clone of the published repository was run by following the README alone (fresh database volume): results
byte-identical to the committed ones, every `make` target working, `git status` clean afterwards. Then two review
passes ran in parallel: an adversarial one (crafted dirty deliveries against an isolated database) and a
docs-versus-reality one (every number re-derived, every command and link exercised). Code findings, all fixed with
regression tests:

| Finding | Fix |
|---|---|
| `\d` is Unicode-aware: Arabic-Indic/full-width digits and 20-digit amounts passed validation, then crashed `::numeric` in Tx2 | ASCII-only, length-bounded `DECIMAL_RE`; `excluded_amount` parses with the same grammar (no `1e3`, `1_000`, `+5`) |
| Unexpected (non-blocking) errors in Tx2 left the delivery `pending` and unrecorded in the ledger | Any error before the commit rejects the delivery and records it |
| Leap second `23:59:60` rolled a purchase into the next month | Rejected by `parse_ts` (quarantine for the purchase date, NULL + warn elsewhere) |
| Q3 `excluded_amount` summed item money and payment money; partial sums hid unparseable rows | Split into `excluded_paid` / `excluded_items_freight` (migration 007), NULL when a side is not fully parseable |
| `negative_*` rules fired on missing values | A missing value is only `invalid_*` |
| A run refused by the lock was not recorded and printed a traceback | Recorded as a `failed` run with the reason |
| A torn ledger line broke replay and swallowed the next entry | Torn lines are skipped (logged) and never glued to the next entry |
| Blank keys/status counted as present; unexpected status (`Delivered`) silently left Q1/Q2; `|` inside a key mislabelled CDC ops; a duplicated header column was silently resolved | Blank = missing, `unknown_order_status` warn rule, keys with `|` rejected, duplicated header is blocking |

Doc fixes: 6,968 (not 6,967) orders with repeated item rows, repeat-buyer wording, price-vs-freight wording of the
dedup figure, demo prints Q1 and Q3 (not Q2), change-log counts in the video script, engine size in ADR 0002,
Tx2 failure semantics, module map, `poetry run` prefixes, a psql example for the parameterised lineage query.

Verification at completion: 92 tests green (68 before the reviews), ruff clean; real data: 448,369 rows, rerun 0 changes, replay and CDC demo
byte-exact, independent cross-check identical for Q1–Q3.
