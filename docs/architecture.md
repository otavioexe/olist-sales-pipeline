# Architecture

```mermaid
flowchart LR
    RAW[data/raw/*.csv<br/>5 Olist files] -->|verify: present, readable,<br/>columns, non-empty — BLOCKING| LAND[(data/landing/<br/>&lt;ts&gt;_&lt;id&gt;/ files + manifest<br/>runs.jsonl ledger)]
    LAND -->|Tx1: replace delivery partition<br/>text + lineage + _source_hash| BRZ[(bronze.*)]
    BRZ --> QE{quality engine<br/>rules.py}
    QE -->|quarantine rules| QUA[(quality.quarantine<br/>current state)]
    QE -->|all outcomes| CHK[(quality.check_results)]
    QE -->|valid rows| MRG[merge: key + _source_hash<br/>insert · update · revive · delete · cascade<br/>mass-delete guard — BLOCKING]
    MRG -->|Tx2| SLV[(silver.*)]
    MRG --> CT[(meta.change_log)]
    SLV -->|sql/gold/*.sql — Tx2| GLD[(gold.*)]
    QUA -.excluded amounts.-> GLD
    GLD --> EXP[results/q1..q3.csv]
    GLD --> DASH[reports/dashboard.html<br/>non-fatal]
    RUN[(meta.pipeline_runs<br/>autocommit + advisory lock)] -.wraps every step.- QE
```

## Run lifecycle

| Step | What happens | On failure |
|---|---|---|
| 1. verify | 5 files present, UTF-8 CSV, required columns, ≥1 row | run `failed`, nothing archived |
| 2. land | sha256 per file → `delivery_id`, archived once (atomic rename) | run `failed` |
| 3. Tx1 bronze | delete + COPY this delivery's partition | rolled back, run `failed` |
| 4. quality | rules per entity in dependency order (customers, products → orders → items, payments) | — (row-level only) |
| 5. Tx2 | merge every entity → quarantine upsert → gold rebuild → delivery `accepted` | any error (mass-delete guard or unexpected): rolled back, silver/gold untouched, delivery `rejected` (unless accepted before), ledger records it |
| 6. exports | `results/*.csv` (deterministic) | run `failed` (data stays committed, rerun regenerates) |
| 7. dashboard | `reports/dashboard.html`, rendered after the run row is final | warning only (recorded on the run) |
| lock busy | another run holds the advisory lock | the refused attempt is still recorded as a `failed` run |
| always | before the run: missing ledger entry healed from `meta.deliveries`; after: run row finished, check results, per-entity metrics, alerts (log + optional webhook) | — |

## Code map

| Module | Responsibility |
|---|---|
| `sources.py` | entity contracts: file, columns, key, hash |
| `landing.py` | verification, delivery identity, archive, ledger |
| `bronze.py` | lineage columns, partition load |
| `quality/rules.py` · `engine.py` · `store.py` | rule registry · evaluation · persistence |
| `silver.py` | conformance (text → typed columns, `unknown`) |
| `merge.py` | diff, guard, apply, change trail |
| `gold.py` · `sql/gold/` | business definitions |
| `export.py` · `sql/queries/` | the three answers + lineage query |
| `pipeline.py` | orchestration, transactions, `replay` |
| `runlog.py` · `alerts.py` | run log · alert sinks |
| `dashboard/` | static HTML |
| `demo.py` | CDC demo delivery generator |
| `cli.py` · `config.py` | Typer commands · settings from env / `.env` |
| `db.py` · `logs.py` · `errors.py` | connections and migrations · JSON logging · error types |

## Mapping to an orchestrator (not implemented)
Each step above is a natural Airflow/Dagster task: `verify_and_land` → `load_bronze` → `quality_and_merge` (Tx2) →
`export` → `dashboard`, with the run log replaced by the orchestrator's metadata plus the same `meta` tables. The
advisory lock maps to `max_active_runs=1`. The ledger maps to dataset/asset events.
