-- Run log: written on an autocommit connection so failures are always recorded (R16).
CREATE TABLE meta.pipeline_runs (
    run_id            bigserial PRIMARY KEY,
    command           text        NOT NULL,              -- run | replay
    status            text        NOT NULL DEFAULT 'running'
                      CHECK (status IN ('running', 'success', 'failed')),
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    input_dir         text,
    delivery_id       text,
    delivery_outcome  text CHECK (delivery_outcome IN ('accepted', 'rejected')),
    forced            boolean     NOT NULL DEFAULT false,
    allow_mass_delete boolean     NOT NULL DEFAULT false,
    error             text,
    warnings          jsonb       NOT NULL DEFAULT '[]'::jsonb,
    summary           jsonb       NOT NULL DEFAULT '{}'::jsonb
);

-- One row per distinct delivery (identified by the checksums of its five files).
CREATE TABLE meta.deliveries (
    delivery_id    text PRIMARY KEY,
    landing_path   text        NOT NULL,
    files          jsonb       NOT NULL,                -- {file_name: sha256}
    status         text        NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending', 'accepted', 'rejected')),
    first_seen_run bigint      NOT NULL REFERENCES meta.pipeline_runs (run_id),
    accepted_run   bigint      REFERENCES meta.pipeline_runs (run_id),
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- Per-run, per-entity accounting: read = valid + quarantined + duplicates + cascaded.
CREATE TABLE meta.run_entity_metrics (
    run_id             bigint NOT NULL REFERENCES meta.pipeline_runs (run_id),
    entity             text   NOT NULL,
    rows_read          integer NOT NULL DEFAULT 0,
    duplicates_dropped integer NOT NULL DEFAULT 0,
    rows_quarantined   integer NOT NULL DEFAULT 0,
    rows_cascaded      integer NOT NULL DEFAULT 0,
    rows_valid         integer NOT NULL DEFAULT 0,
    inserted           integer NOT NULL DEFAULT 0,
    updated            integer NOT NULL DEFAULT 0,
    revived            integer NOT NULL DEFAULT 0,
    deleted            integer NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, entity)
);

-- CDC change trail: one row per change applied to silver (empty for a no-op rerun).
CREATE TABLE meta.change_log (
    change_id    bigserial PRIMARY KEY,
    run_id       bigint NOT NULL REFERENCES meta.pipeline_runs (run_id),
    entity       text   NOT NULL,
    business_key text   NOT NULL,
    op           text   NOT NULL CHECK (op IN ('insert', 'update', 'revive', 'delete', 'cascade_delete')),
    old_hash     text,
    new_hash     text,
    changed_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX change_log_run_idx ON meta.change_log (run_id, entity);
