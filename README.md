# Olist sales pipeline & payment reconciliation

**Case 10 — Pipeline de vendas e conciliação de pagamentos** · Python · polars · PostgreSQL 16 · Docker

**Focus: processing reliability.** The answers are correct, and they stay correct across reruns, new deliveries
and dirty data. That means idempotent loads, snapshot CDC, severity-based data quality with a quarantine, lineage,
and a run log. A small offline HTML dashboard sits on top as a convenience layer.

**Time spent:** ≈ 3.5 h, built with Claude Code and the compound-engineering workflow (brainstorm/requirements,
plan, implementation, tests, docs). See [How AI was used](#how-ai-was-used-and-how-i-verified-it) for the workflow
and [Implemented vs proposed](#implemented-vs-proposed) for what goes beyond the core scope.

![dashboard](docs/img/dashboard.png)

---

## Contents
1. [Quick start](#quick-start)
2. [Getting the data](#getting-the-data)
3. [Running the pipeline](#running-the-pipeline)
4. [Querying the results](#querying-the-results)
5. [Tests](#tests)
6. [How it works](#how-it-works)
7. [Results on the real data](#results-on-the-real-data)
8. [Data-quality issues found](#data-quality-issues-found)
9. [Assumptions](#assumptions)
10. [Two decisions I investigated](#two-decisions-i-investigated)
11. [Implemented vs proposed](#implemented-vs-proposed)
12. [Scaling, new sources, updates and recovery](#scaling-new-sources-updates-and-recovery)
13. [How AI was used and how I verified it](#how-ai-was-used-and-how-i-verified-it)

---

## Quick start

Requirements: **Docker**, **Python 3.13**, **[Poetry](https://python-poetry.org/) 2.x**, `make`.

```bash
cp .env.example .env        # local-only defaults (PostgreSQL on localhost:5433)
make install                # poetry install
make up                     # PostgreSQL 16 in Docker (creates olist + olist_test on a fresh volume)
make init                   # apply migrations
# put the 5 Olist CSVs in data/raw/  (next section)
make run                    # landing -> bronze -> silver -> gold -> results/ + dashboard
make test                   # 94 tests (unit + integration on the real PostgreSQL)
```

`make help` lists every target. The underlying CLI: `poetry run olist-pipeline --help`.

## Getting the data

The dataset is the public [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
Only these five files are used. Any other file in the folder is ignored:

```
data/raw/olist_orders_dataset.csv
data/raw/olist_order_items_dataset.csv
data/raw/olist_order_payments_dataset.csv
data/raw/olist_customers_dataset.csv
data/raw/olist_products_dataset.csv
```

- **Manual:** download the zip from the Kaggle page (free account), then unzip it into `data/raw/`.
- **Kaggle CLI** (optional, needs `~/.kaggle/kaggle.json`):
  `pip install kaggle && kaggle datasets download -d olistbr/brazilian-ecommerce -p data/raw --unzip`

If a file is missing, the run fails immediately with a message naming the file. `data/raw/` is gitignored.

## Running the pipeline

| Command | What it does |
|---|---|
| `make run` | Processes `data/raw/` as one delivery. Prints a per-entity table (read / duplicates / quarantined / cascaded / valid / inserted / updated / revived / deleted). |
| `make rerun` | Same delivery again (`--force` only records intent: every run diffs fully). **Expect 0 changes** and byte-identical `results/`. |
| `make delta-demo` | Builds a CDC delivery from the last accepted one (3 status changes, 1 extra payment, 1 removed order), **prints the expected effect on Q1 and Q3**, then runs it. |
| `make replay` | Wipes every schema and rebuilds from the landing archive, re-applying the accepted deliveries in order. No download needed. |
| `make dashboard` | Regenerates `reports/dashboard.html` (offline, opens in any browser). |
| `make profile` | Data-quality profile of the raw files (the numbers in [docs/data-quality.md](docs/data-quality.md)). |
| `make alerts-demo` | Five alert scenarios (clean, dirty rows, truncated file, missing file, concurrent run) on the **test** database, through all three sinks: log, a local webhook, and email to a local [Mailpit](https://mailpit.axllent.org/) inbox at http://localhost:8025. |
| `poetry run olist-pipeline run --input <dir> [--allow-mass-delete]` | Runs any folder that holds the five files. |

A run on the full dataset (~450k rows) takes about 10 s on a laptop.

## Querying the results

The three answers are committed in [`results/`](results/) (generated from the Kaggle snapshot) and can be queried live:

```bash
docker exec -i olist-postgres psql -U olist -d olist < sql/queries/q1_sales_by_month_state.sql
docker exec -it olist-postgres psql -U olist -d olist   # interactive; or any client on localhost:5433 (olist/olist)
```

| Question | Business definition (commented SQL) | Query | Export |
|---|---|---|---|
| Q1 — sales & average ticket by month × customer state | [`sql/gold/build_sales_by_month_state.sql`](sql/gold/build_sales_by_month_state.sql) | [`q1`](sql/queries/q1_sales_by_month_state.sql) | [`results/q1_sales_by_month_state.csv`](results/q1_sales_by_month_state.csv) |
| Q2 — top 10 categories per month | [`sql/gold/build_top_categories_by_month.sql`](sql/gold/build_top_categories_by_month.sql) | [`q2`](sql/queries/q2_top_categories_by_month.sql) | [`results/q2_top_categories_by_month.csv`](results/q2_top_categories_by_month.csv) |
| Q3 — orders without payment or with \|paid − items − freight\| > R$ 0.01 | [`sql/gold/build_payment_reconciliation.sql`](sql/gold/build_payment_reconciliation.sql) | [`q3`](sql/queries/q3_payment_reconciliation.sql) | [`results/q3_payment_reconciliation.csv`](results/q3_payment_reconciliation.csv) |

Other useful tables:
- `meta.pipeline_runs`, `meta.run_entity_metrics`, `meta.change_log`: what each run did.
- `quality.check_results` and `quality.quarantine`: rule outcomes and rows held back.
- [`sql/queries/lineage_order.sql`](sql/queries/lineage_order.sql): everything about one order, traced to its bronze row and landing file.
  It takes a parameter, so from psql:
  `sed "s/%(order_id)s/'<order_id>'/g" sql/queries/lineage_order.sql | docker exec -i olist-postgres psql -U olist -d olist`.

## Tests

`make test` runs 94 tests: unit tests on in-memory frames, and integration tests on a dedicated PostgreSQL
database that is reset per test. Fixtures are **fictitious** deliveries built by `tests/builders.py`. CI
(`.github/workflows/ci.yml`) runs lint plus the full suite against a PostgreSQL service on every push.

Three scenarios that explain the solution:

| Scenario | Expected result | What kind of bug it catches |
|---|---|---|
| **Rerunning the same load** — `test_idempotency.py::test_forced_rerun_changes_nothing` (a dirty delivery with a NULL-key row and a duplicated invalid row, run twice) | Second run: 0 inserts/updates/deletes, identical silver and quarantine counts, no change-trail rows, byte-identical `results/` | Duplicates on reload, phantom changes from unstable hashing, quarantine rows piling up (NULL keys are "distinct" in a plain UNIQUE), and the classic "idempotent only because the run was skipped" |
| **One order, many items and payments** — `test_reconciliation.py::test_many_items_and_payments_do_not_fan_out` (3 items × 2 payments) plus the unit test that two identical item rows are both kept | Paid 44.00 = items + freight 44.00 (not flagged); sales 40.00, 1 order | Join fan-out (summing payments after joining items multiplies them) and the dedup trap (Olist repeats item rows to mean quantity) |
| **The one-cent boundary** — `test_reconciliation.py::test_one_cent_boundary_is_not_flagged_but_two_cents_is` | A difference of exactly 0.01 is **not** flagged, 0.02 is | `>=` vs `>` and float rounding (money never becomes a float: text → `numeric`) |

Also covered:
- the statement's own A/B/C example (AE1);
- reason precedence;
- quarantined rows never masking Q3;
- month-end timestamps whatever the timezone;
- top-10 tie-break, and `unknown` competing in the ranking;
- CDC delta, cascade and mass-delete guard;
- replay (including D1→D2→D1 and a recorded override);
- lineage;
- dashboard being offline and non-fatal;
- webhook alerts.

## How it works

Full diagram and lifecycle: [docs/architecture.md](docs/architecture.md). In short:

1. **Verify** (blocking): five files, readable, required columns, non-empty.
2. **Landing**: an immutable archive per delivery (sha256 → `delivery_id`) plus an append-only ledger of run outcomes.
3. **Bronze** (Tx1): rows as text plus lineage and `_source_hash`, one partition per delivery.
4. **Quality** (in memory, polars): a rule registry with three severities (blocking / quarantine / warn). Child rows are judged by their parent order: valid, quarantined, gone (cascade) or never existed (orphan).
5. **Tx2, all or nothing**: the **merge engine** diffs valid rows against silver by key + source hash (insert / update / revive / delete / cascade-delete, with a mass-delete guard), upserts the quarantine (current state), rebuilds gold from SQL, and marks the delivery accepted.
6. **Exports** (deterministic CSVs) and the **dashboard** (non-fatal).
7. The **run log** (autocommit connection + advisory lock) records every run, including failed ones, with per-entity counts and rule outcomes. Alerts go to the structured log, plus an optional webhook (`ALERT_WEBHOOK_URL`) and optional email (`ALERT_SMTP_HOST`).

Decision records:
- [ADR 0001 Python ETL + medallion](docs/adr/0001-python-etl-medallion.md)
- [ADR 0002 severities + quarantine](docs/adr/0002-severity-quarantine.md)
- [ADR 0003 one merge engine for idempotency and CDC](docs/adr/0003-single-merge-engine-cdc.md)
- [ADR 0004 business logic in SQL](docs/adr/0004-business-logic-in-sql-gold.md)
- [ADR 0005 static dashboard](docs/adr/0005-static-dashboard.md)

## Results on the real data

| | |
|---|---|
| Rows processed | 448,369 (5 entities); 0 duplicates, 0 quarantined, 0 cascaded |
| Q1 | 556 month × state rows; delivered sales R$ 13.2M over 96,478 orders (ticket R$ 137.04) |
| Q2 | 212 rows (top 10 for each of the 23 months with delivered orders; 2 early months have fewer than 10 categories) |
| Q3 | **1,079 flagged orders** = 775 `no_items` + 1 `no_payment` + 303 `amount_mismatch` |
| Rerun | 0 changes, byte-identical exports |
| Independent check | `scripts/verify_results.py` re-implements Q1–Q3 in polars from the raw CSVs and matches all three exports row by row |

## Data-quality issues found

Full table with counts and treatments: **[docs/data-quality.md](docs/data-quality.md)**. Highlights:

- **10,225 item rows are extra units** of the same product, because there is no quantity column. They are kept: the grain is `(order_id, order_item_id)`.
- **775 orders have payments but no items** (mostly `unavailable`/`canceled`). Q3 reports them as `no_items`.
- **1 delivered order has no payment.** Q3 reports it as `no_payment`.
- **303 orders have a mismatch** above R$ 0.01, mostly installment interest (see decision 2).
- **610 products have no category.** They get the label `unknown`, are kept in sales, and are ranked normally.
- Smaller items, all kept and counted as warnings: 8 delivered orders without a delivery date, 3 `not_defined` payments, 2 payments with 0 installments.
- Two source columns are misspelled (`product_name_lenght`, `product_description_lenght`); silver renames them.

## Assumptions

- **Month** is the calendar month of `order_purchase_timestamp`, taken as naive local time with no timezone conversion.
- **State** is the `customer_state` of the order's `customer_id`, not of `customer_unique_id`. An order whose customer is missing would count under `unknown` (it does not happen in this snapshot).
- **Average ticket** = sales ÷ distinct delivered orders with at least one item. It is rounded to 2 decimals with PostgreSQL `round()` (half away from zero).
- **Top 10**: exactly 10 per month (fewer if the month has fewer categories). Ties are broken by category name ascending. Missing category is `unknown` and competes like any other. Category names stay in the original Portuguese (the translation file is out of scope). Near-duplicates such as `casa_conforto` and `casa_conforto_2` are kept distinct.
- **Q3** has one row per flagged order, with one reason chosen by precedence: `no_payment` > `no_items` > `has_quarantined_rows` > `amount_mismatch`. The tolerance is strictly `> 0.01`. An order with no items and no payments is `no_payment`. `difference` = paid − (items + freight).
- **Deliveries are full snapshots** of all five files. A missing file is an error, never "everything deleted".
- Money is exact (`numeric`). Values with more than 2 decimals would be kept and flagged, never rounded.

## Two decisions I investigated

**1. "These item rows look duplicated. Should I deduplicate them?"**
Profiling found 10,225 `order_items` rows that repeat another row's order, product, price and freight, differing
only in `order_item_id`. The question was whether they were load duplicates or real units. The dataset has no
quantity column, and `order_item_id` is a gapless 1..n sequence in every order. Most importantly, of the 6,968
orders with repeated rows (6,967 have payments), **6,909 balance against their payments when every row is counted, and 0 balance after
deduplication**. So they are units. A content-based dedup (an easy default,
and one an AI assistant might suggest) would remove **R$ 847,719.70** of price (R$ 1.04M with freight), of which R$ 822,074.67 is delivered sales,
and turn balanced orders into false Q3 mismatches. Decision: the silver grain is `(order_id, order_item_id)`, only
*exact* duplicate rows (same source hash) are collapsed, and a unit test pins it.

**2. "303 orders don't reconcile. Is the pipeline wrong?"**
Before reporting them, I checked whether the mismatches were artefacts of my joins. First, an independent polars
implementation (`scripts/verify_results.py`) produces the same 303. Then I profiled them:
- 264 of the 303 are **overpayments**, and 249 of those 264 (**94%**) were paid in installments, against 51.5% of all orders;
- the largest one is R$ 1,299.00 + 104.66 freight, paid as R$ 1,586.47 in 10 installments;
- the 39 underpayments are small (median R$ 0.04).

Conclusion: the pipeline is right, and the data says something real. `payment_value` includes card installment
interest (plus rounding on a few orders). These are reported as findings, not "fixed", and they are explained here
and in the video.

**Also found in review: quarantine must not distort Q3.** It came from the agent review of the requirements: if a
negative-price item were simply dropped, its order would show up as a false `amount_mismatch`, or as `no_items` if
it was the only item. I added the `has_quarantined_rows` reason (with the excluded money per side, `excluded_paid` and `excluded_items_freight`) and made "no payment /
no items" also look at quarantined rows. Tests cover the single-item and single-payment cases, a quarantined order
row, and an orphan payment.

## Implemented vs proposed

**Implemented and validated (tests + real run):**
- the three answers;
- the medallion layers;
- the quality engine and quarantine;
- idempotent merge and snapshot CDC with cascade and mass-delete guard;
- the run log, per-entity metrics, change trail and lineage query;
- replay from landing;
- deterministic exports and the independent cross-check;
- the offline dashboard;
- log and webhook alerts;
- CI;
- docs and ADRs.

Beyond the core scope (chosen on purpose): CDC, replay, the dashboard, alerts and CI. The core (the
three correct answers, idempotent and quality-gated, with tests and README) was finished and verified before any
of them was started.

**Proposed, not implemented:**
- **SCD Type 2** on orders, so the status history is queryable and not only the current state plus the change trail.
- **Orchestration** with Airflow or Dagster (task mapping in [architecture.md](docs/architecture.md#mapping-to-an-orchestrator-not-implemented)), with retries and SLAs.
- **Bronze retention**: compact or expire old delivery partitions.
- **dbt** for the gold layer (tests, docs and lineage graph), keeping the Python ingestion.
- **Delta deliveries** (partial files) with explicit tombstones, instead of full snapshots only.
- A per-run **data contract** file (expected schema and versions), enforced in `landing.verify_inputs`.
- **mypy** in CI.

## Scaling, new sources, updates and recovery

- **Volume.** Today everything runs on a single node in memory, and 450k rows take about 10 s. The next steps,
  in order:
  1. polars lazy/streaming scans, and computing the hash in a polars expression;
  2. partition-wise processing, by delivery and month;
  3. the same layer contracts on Spark/Databricks with Delta `MERGE`. `_source_hash` and soft deletes map
     directly, and landing becomes object storage (ADLS/S3) with the same manifest.
- **New sources.** Each one needs an `EntitySpec` (file, columns, key, parent), its rules, its silver column map
  and a gold definition. The engine, merge, run log and lineage are generic.
- **Updates.** Snapshot CDC already applies only the delta and records it. Sources that emit changes (CDC logs,
  APIs with `updated_at`) would feed the same merge with deltas plus tombstones.
- **Failure recovery.** Tx2 is all or nothing, so a failure leaves silver and gold at the last good state. The run
  log keeps the reason and the quality outcomes, the delivery stays in landing and bronze for investigation, and
  `make replay` rebuilds everything from landing, re-applying the overrides recorded in the ledger. An advisory
  lock prevents two concurrent runs, and `replay` holds it for its whole drop-and-rebuild sequence. The commit and
  the ledger append cannot be atomic, so the database is the source of truth: if a process dies between them, the
  next run (or replay) appends the missing ledger entry before doing anything else.

## How AI was used and how I verified it

I used Claude Code with the **compound-engineering** workflow. Every artefact is in the repo:
- [requirements](docs/brainstorms/2026-11-25-olist-sales-pipeline-requirements.md): brainstorm → requirements with acceptance examples;
- reviewed by five reviewer personas: coherence, feasibility, scope, product, adversarial;
- [plan](docs/plans/2026-11-25-001-feat-olist-medallion-pipeline-plan.md): implementation units with test scenarios, reviewed again by four personas;
- execution, test-first where the plan asked for it;
- learnings in [`docs/solutions/`](docs/solutions/).

**What the reviews changed** (I accepted these after checking them):
- quarantine was masking Q3;
- the dedup trap in Olist's item rows;
- partial deliveries would have mass-deleted under snapshot CDC;
- a NULL business key would have broken the quarantine's unique constraint;
- replay had no source of truth once the database was wiped (hence the landing ledger);
- order deletes should cascade, not become "orphan" quality issues.

**What I changed or rejected:**
- Reviewers suggested dropping the alerting. I kept a lean version on purpose, because quality alerting is part of
  the work I do.
- I made export failures fatal, while dashboard failures stay non-fatal.
- I removed a `--force` short-circuit that would have made the idempotency test meaningless.

**Final review rounds.** After the build I ran a high-effort code review, a clean-clone run of the README, an
adversarial pass that fed crafted dirty deliveries to the pipeline, and a check of every number in the docs. The
real data never triggers what they found, but a next delivery could, so each code fix has a regression test.
Examples:
- the validator accepted values PostgreSQL then rejected inside the transaction: an integer key beyond `integer`,
  Arabic-Indic or full-width digits (`\d` is Unicode-aware), a 20-digit price;
- `"01"` and `"1"` were different keys for the quality engine but the same primary key in silver;
- a leap second (`23:59:60`) rolled a purchase into the next month;
- Q3's single `excluded_amount` added quarantined item money to quarantined payment money (now split per side);
- the Q2 tie-break depended on the server's collation;
- `replay` dropped schemas before taking the run lock, and a crash between commit and ledger append lost a
  delivery from replay (the ledger is now healed from the database).

**How I verified:**
- tests written from the acceptance examples before the code (the statement's A/B/C example first);
- profiling of the real data before finalizing the rules;
- an **independent re-implementation** of Q1–Q3 in polars, which matches the committed results row by row;
- byte-identical results across rerun and replay;
- the CDC demo's printed expectations matched the actual diff of the exports to the cent;
- every number in these docs was re-queried. One AI-written estimate ("~R$ 1.2M" for the dedup trap) was wrong.
  The measured value is R$ 847.7k, and it was corrected.
