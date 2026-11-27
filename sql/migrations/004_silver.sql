-- Silver: typed, conformed CURRENT STATE per entity, at an explicit grain (R9).
-- Money is `numeric` without scale (exact, never rounded on write); timestamps are naive (R19).
-- Every table carries the same CDC/lineage columns:
--   _business_key      canonical text form of the primary key (used by the merge engine)
--   _source_hash       md5 of the SOURCE row -> change detection never compares transformed values
--   _delivery_id       delivery that last changed the row (lineage to landing/bronze)
--   _first_seen_run / _last_changed_run, _is_deleted / _deleted_by_run (soft delete)

CREATE TABLE silver.customers (
    customer_id              text PRIMARY KEY,
    customer_unique_id       text,
    customer_zip_code_prefix text,
    customer_city            text,
    customer_state           text,
    _business_key text NOT NULL UNIQUE, _source_hash text NOT NULL, _delivery_id text NOT NULL,
    _first_seen_run bigint NOT NULL, _last_changed_run bigint NOT NULL,
    _is_deleted boolean NOT NULL DEFAULT false, _deleted_by_run bigint
);

CREATE TABLE silver.products (
    product_id                 text PRIMARY KEY,
    product_category_name      text NOT NULL,  -- missing category conformed to 'unknown'
    product_name_length        integer,         -- source column is misspelled "lenght"
    product_description_length integer,
    product_photos_qty         integer,
    product_weight_g           integer,
    product_length_cm          integer,
    product_height_cm          integer,
    product_width_cm           integer,
    _business_key text NOT NULL UNIQUE, _source_hash text NOT NULL, _delivery_id text NOT NULL,
    _first_seen_run bigint NOT NULL, _last_changed_run bigint NOT NULL,
    _is_deleted boolean NOT NULL DEFAULT false, _deleted_by_run bigint
);

CREATE TABLE silver.orders (
    order_id                      text PRIMARY KEY,
    customer_id                   text,
    order_status                  text NOT NULL,
    order_purchase_timestamp      timestamp NOT NULL,
    order_approved_at             timestamp,
    order_delivered_carrier_date  timestamp,
    order_delivered_customer_date timestamp,
    order_estimated_delivery_date timestamp,
    _business_key text NOT NULL UNIQUE, _source_hash text NOT NULL, _delivery_id text NOT NULL,
    _first_seen_run bigint NOT NULL, _last_changed_run bigint NOT NULL,
    _is_deleted boolean NOT NULL DEFAULT false, _deleted_by_run bigint
);

-- Grain: one row per item UNIT. Olist has no quantity column: 3 units = 3 rows that differ
-- only by order_item_id. They are distinct sales and must never be deduplicated.
CREATE TABLE silver.order_items (
    order_id            text    NOT NULL,
    order_item_id       integer NOT NULL,
    product_id          text,
    seller_id           text,
    shipping_limit_date timestamp,
    price               numeric NOT NULL,
    freight_value       numeric NOT NULL,
    PRIMARY KEY (order_id, order_item_id),
    _business_key text NOT NULL UNIQUE, _source_hash text NOT NULL, _delivery_id text NOT NULL,
    _first_seen_run bigint NOT NULL, _last_changed_run bigint NOT NULL,
    _is_deleted boolean NOT NULL DEFAULT false, _deleted_by_run bigint
);

CREATE TABLE silver.order_payments (
    order_id             text    NOT NULL,
    payment_sequential   integer NOT NULL,
    payment_type         text,
    payment_installments integer,
    payment_value        numeric NOT NULL,
    PRIMARY KEY (order_id, payment_sequential),
    _business_key text NOT NULL UNIQUE, _source_hash text NOT NULL, _delivery_id text NOT NULL,
    _first_seen_run bigint NOT NULL, _last_changed_run bigint NOT NULL,
    _is_deleted boolean NOT NULL DEFAULT false, _deleted_by_run bigint
);

CREATE INDEX silver_order_items_order_idx    ON silver.order_items (order_id);
CREATE INDEX silver_order_payments_order_idx ON silver.order_payments (order_id);
