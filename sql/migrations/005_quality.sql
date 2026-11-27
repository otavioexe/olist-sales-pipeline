-- Quarantine is CURRENT STATE, not a log: one row per (entity, key, rule, source row).
-- NULLS NOT DISTINCT so rows with a NULL key are upserted, not re-inserted on every rerun (R14).
CREATE TABLE quality.quarantine (
    quarantine_id   bigserial PRIMARY KEY,
    entity          text    NOT NULL,
    business_key    text,                 -- NULL when the key itself is missing/unparseable
    order_ref       text,                 -- order the row belongs to (for reconciliation, R5)
    rule            text    NOT NULL,
    reason          text    NOT NULL,
    source_hash     text    NOT NULL,
    excluded_amount numeric,              -- money excluded from silver (NULL when unparseable)
    payload         jsonb   NOT NULL,     -- the raw source row, exactly as delivered
    delivery_id     text    NOT NULL,
    source_file     text    NOT NULL,
    row_number      integer NOT NULL,
    occurrences     integer NOT NULL DEFAULT 1,
    first_seen_run  bigint  NOT NULL,
    last_seen_run   bigint  NOT NULL,
    is_active       boolean NOT NULL DEFAULT true,
    CONSTRAINT quarantine_identity UNIQUE NULLS NOT DISTINCT (entity, business_key, rule, source_hash)
);
CREATE INDEX quarantine_order_ref_idx ON quality.quarantine (order_ref) WHERE is_active;

-- Outcome of every rule on every run (kept even when the run fails).
CREATE TABLE quality.check_results (
    run_id      bigint  NOT NULL,
    entity      text    NOT NULL,
    rule        text    NOT NULL,
    severity    text    NOT NULL CHECK (severity IN ('blocking', 'quarantine', 'warn')),
    description text    NOT NULL,
    failed_rows integer NOT NULL,
    total_rows  integer NOT NULL,
    status      text    NOT NULL CHECK (status IN ('pass', 'fail', 'warn')),
    PRIMARY KEY (run_id, entity, rule)
);
