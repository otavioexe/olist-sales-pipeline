-- Medallion layers. Landing is a folder on disk (data/landing/); its metadata lives in `meta`.
CREATE SCHEMA IF NOT EXISTS bronze;   -- source rows exactly as delivered (all text) + lineage
CREATE SCHEMA IF NOT EXISTS silver;   -- typed, conformed current state per entity
CREATE SCHEMA IF NOT EXISTS quality;  -- quarantine (current state) and per-run check results
CREATE SCHEMA IF NOT EXISTS gold;     -- business-ready answers, rebuilt from silver every run
CREATE SCHEMA IF NOT EXISTS meta;     -- run log, deliveries, per-entity metrics, change trail
