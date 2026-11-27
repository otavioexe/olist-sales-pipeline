-- Gold: business answers, fully rebuilt from silver inside the run transaction.
-- Business definitions live in sql/gold/*.sql; the question queries live in sql/queries/.

CREATE TABLE gold.sales_by_month_state (
    purchase_month date    NOT NULL,
    customer_state text    NOT NULL,
    sales_value    numeric NOT NULL,   -- sum(price), freight excluded
    orders         integer NOT NULL,   -- distinct delivered orders with >= 1 valid item
    avg_ticket     numeric NOT NULL,   -- sales_value / orders
    _built_by_run  bigint  NOT NULL,
    PRIMARY KEY (purchase_month, customer_state)
);

CREATE TABLE gold.top_categories_by_month (
    purchase_month date    NOT NULL,
    category_rank  integer NOT NULL,
    category       text    NOT NULL,
    sales_value    numeric NOT NULL,
    orders         integer NOT NULL,
    _built_by_run  bigint  NOT NULL,
    PRIMARY KEY (purchase_month, category_rank)
);

CREATE TABLE gold.payment_reconciliation (
    order_id            text    PRIMARY KEY,
    order_status        text    NOT NULL,
    total_paid          numeric NOT NULL,
    total_items_freight numeric NOT NULL,
    difference          numeric NOT NULL,   -- total_paid - total_items_freight
    quarantined_rows    integer NOT NULL,   -- distinct source rows of this order in quarantine
    excluded_amount     numeric,            -- money held in quarantine (NULL if unparseable)
    reason              text    NOT NULL CHECK (reason IN
                        ('no_payment', 'no_items', 'has_quarantined_rows', 'amount_mismatch')),
    _built_by_run       bigint  NOT NULL
);
