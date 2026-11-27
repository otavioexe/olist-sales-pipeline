-- Q1 business definition: sales value and average ticket per purchase month and customer state.
--   * delivered orders only (order_status = 'delivered'), current (not soft-deleted) state
--   * month = calendar month of order_purchase_timestamp (naive local time, no TZ conversion)
--   * sales value = sum(price) of the order's items; freight excluded
--   * each side aggregated per order BEFORE joining -> no fan-out with many items/payments
--   * avg ticket = sales value / distinct delivered orders having at least one valid item
--   * state from the order's customer; 'unknown' if the customer is missing (warn rule)
INSERT INTO gold.sales_by_month_state
    (purchase_month, customer_state, sales_value, orders, avg_ticket, _built_by_run)
WITH item_sales AS (
    SELECT order_id, sum(price) AS sales_value
    FROM silver.order_items
    WHERE NOT _is_deleted
    GROUP BY order_id
),
delivered AS (
    SELECT o.order_id,
           date_trunc('month', o.order_purchase_timestamp)::date AS purchase_month,
           coalesce(c.customer_state, 'unknown')                 AS customer_state
    FROM silver.orders o
    LEFT JOIN silver.customers c
           ON c.customer_id = o.customer_id AND NOT c._is_deleted
    WHERE NOT o._is_deleted
      AND o.order_status = 'delivered'
)
SELECT d.purchase_month,
       d.customer_state,
       sum(s.sales_value)                             AS sales_value,
       count(*)                                       AS orders,   -- one row per order here
       round(sum(s.sales_value) / count(*), 2)        AS avg_ticket,
       %(run_id)s
FROM delivered d
JOIN item_sales s USING (order_id)
GROUP BY d.purchase_month, d.customer_state
