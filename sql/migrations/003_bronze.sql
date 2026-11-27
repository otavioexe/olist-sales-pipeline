-- Bronze: faithful copy of each delivered file (every value kept as text) + lineage.
-- One partition per delivery (_delivery_id); reloading a delivery replaces its partition.

CREATE TABLE bronze.customers (
    customer_id text,
    customer_unique_id text,
    customer_zip_code_prefix text,
    customer_city text,
    customer_state text,
    _run_id      bigint  NOT NULL,
    _delivery_id text    NOT NULL,
    _source_file text    NOT NULL,
    _row_number  integer NOT NULL,   -- 1-based data row number in the source file
    _source_hash text    NOT NULL    -- md5 of the canonical source row (CDC + lineage)
);
CREATE INDEX bronze_customers_delivery_idx ON bronze.customers (_delivery_id);

CREATE TABLE bronze.products (
    product_id text,
    product_category_name text,
    product_name_lenght text,
    product_description_lenght text,
    product_photos_qty text,
    product_weight_g text,
    product_length_cm text,
    product_height_cm text,
    product_width_cm text,
    _run_id      bigint  NOT NULL,
    _delivery_id text    NOT NULL,
    _source_file text    NOT NULL,
    _row_number  integer NOT NULL,   -- 1-based data row number in the source file
    _source_hash text    NOT NULL    -- md5 of the canonical source row (CDC + lineage)
);
CREATE INDEX bronze_products_delivery_idx ON bronze.products (_delivery_id);

CREATE TABLE bronze.orders (
    order_id text,
    customer_id text,
    order_status text,
    order_purchase_timestamp text,
    order_approved_at text,
    order_delivered_carrier_date text,
    order_delivered_customer_date text,
    order_estimated_delivery_date text,
    _run_id      bigint  NOT NULL,
    _delivery_id text    NOT NULL,
    _source_file text    NOT NULL,
    _row_number  integer NOT NULL,   -- 1-based data row number in the source file
    _source_hash text    NOT NULL    -- md5 of the canonical source row (CDC + lineage)
);
CREATE INDEX bronze_orders_delivery_idx ON bronze.orders (_delivery_id);

CREATE TABLE bronze.order_items (
    order_id text,
    order_item_id text,
    product_id text,
    seller_id text,
    shipping_limit_date text,
    price text,
    freight_value text,
    _run_id      bigint  NOT NULL,
    _delivery_id text    NOT NULL,
    _source_file text    NOT NULL,
    _row_number  integer NOT NULL,   -- 1-based data row number in the source file
    _source_hash text    NOT NULL    -- md5 of the canonical source row (CDC + lineage)
);
CREATE INDEX bronze_order_items_delivery_idx ON bronze.order_items (_delivery_id);

CREATE TABLE bronze.order_payments (
    order_id text,
    payment_sequential text,
    payment_type text,
    payment_installments text,
    payment_value text,
    _run_id      bigint  NOT NULL,
    _delivery_id text    NOT NULL,
    _source_file text    NOT NULL,
    _row_number  integer NOT NULL,   -- 1-based data row number in the source file
    _source_hash text    NOT NULL    -- md5 of the canonical source row (CDC + lineage)
);
CREATE INDEX bronze_order_payments_delivery_idx ON bronze.order_payments (_delivery_id);
