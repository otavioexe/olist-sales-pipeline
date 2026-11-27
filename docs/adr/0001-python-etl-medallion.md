# ADR 0001 — Python ETL over a medallion layout (landing → bronze → silver → gold)

**Status:** accepted · 2026-11-25

## Context
The case asks for a Python pipeline that loads PostgreSQL and answers three questions with SQL. It also asks how
the solution would handle updates, recovery and growth. The data is about 450k rows across 5 files.

## Decision
- **Landing** (`data/landing/<ts>_<id>/`): every delivery is archived once, unaltered, with sha256 checksums.
  It is the replay source, so no re-download is needed. An append-only ledger (`runs.jsonl`) records each run's
  outcome and flags.
- **Bronze** (`bronze.*`): rows exactly as delivered, all text, plus lineage (`_delivery_id`, `_source_file`,
  `_row_number`, `_source_hash`). It makes raw rows queryable in SQL for investigations. Each delivery has its
  own partition, and reloading a delivery replaces that partition.
- **Silver** (`silver.*`): typed, conformed current state at an explicit grain, with soft deletes.
- **Gold** (`gold.*`): the three answers, rebuilt from silver on every run (see ADR 0004).
- Transformations run in Python with **polars**. Reading every column as text means floats never appear.

## Alternatives considered
- **ELT in SQL / dbt**: very good for this shape. It was not chosen because the challenge explicitly asks for a
  Python pipeline, and Python keeps parsing and quality rules unit-testable without a database. dbt is the natural
  next step for the gold layer (see README, Implemented vs proposed).
- **pandas**: works, but polars gives strict typing, faster CSV reads, and a lazy API that can grow into
  out-of-core processing.
- **Spark/Databricks**: unjustified at this volume. The same layer contracts map 1:1 to Delta tables if the
  volume ever requires it.

## Consequences
Each layer has a single job and a test surface of its own. The landing archive and the ledger make replay and
recovery possible (ADR 0003). The cost is more moving parts than a single script, which is why every layer has
to earn its place in the README.
