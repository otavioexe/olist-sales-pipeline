-- Q3 business definition: orders with no payment recorded, or whose total paid differs from
-- the sum of items + freight by MORE than R$ 0.01 (all statuses). One row per flagged order.
--
--   total_paid          = sum(payment_value)          (aggregated per order first)
--   total_items_freight = sum(price + freight_value)  (aggregated per order first)
--
-- Quarantine never masks reconciliation (R5/R12):
--   * "no payment"/"no items" consider quarantined rows too: an order whose only payment was
--     quarantined DID register a payment -> it is reported as has_quarantined_rows;
--   * orders whose own row is quarantined, and orders referenced only by orphan rows, are
--     still reported (they are not in silver);
--   * a source row failing several rules is counted once (DISTINCT source row);
--   * excluded money is reported per side (excluded_paid / excluded_items_freight), NULL when
--     that side has no quarantined row or any of its amounts is unparseable.
-- Reason precedence: no_payment > no_items > has_quarantined_rows > amount_mismatch.
INSERT INTO gold.payment_reconciliation
    (order_id, order_status, total_paid, total_items_freight, difference,
     quarantined_rows, excluded_paid, excluded_items_freight, reason, _built_by_run)
WITH items AS (
    SELECT order_id, count(*) AS n, sum(price + freight_value) AS total
    FROM silver.order_items WHERE NOT _is_deleted GROUP BY order_id
),
payments AS (
    SELECT order_id, count(*) AS n, sum(payment_value) AS total
    FROM silver.order_payments WHERE NOT _is_deleted GROUP BY order_id
),
quarantined_rows AS (   -- distinct quarantined SOURCE rows, not rule hits
    SELECT DISTINCT entity, business_key, source_hash, order_ref, excluded_amount
    FROM quality.quarantine
    WHERE is_active AND order_ref IS NOT NULL
),
quarantine AS (
    SELECT order_ref AS order_id,
           count(*)                                          AS n_rows,
           count(*) FILTER (WHERE entity = 'order_items')    AS n_items,
           count(*) FILTER (WHERE entity = 'order_payments') AS n_payments,
           CASE WHEN bool_and(excluded_amount IS NOT NULL) FILTER (WHERE entity = 'order_payments')
                THEN sum(excluded_amount) FILTER (WHERE entity = 'order_payments')
           END                                               AS excluded_paid,
           CASE WHEN bool_and(excluded_amount IS NOT NULL) FILTER (WHERE entity = 'order_items')
                THEN sum(excluded_amount) FILTER (WHERE entity = 'order_items')
           END                                               AS excluded_items_freight
    FROM quarantined_rows
    GROUP BY order_ref
),
quarantined_orders AS (
    SELECT DISTINCT ON (business_key) business_key AS order_id, payload ->> 'order_status' AS status
    FROM quality.quarantine
    WHERE is_active AND entity = 'orders' AND business_key IS NOT NULL
    ORDER BY business_key, quarantine_id
),
universe AS (
    SELECT order_id, order_status FROM silver.orders WHERE NOT _is_deleted
    UNION
    SELECT qo.order_id, coalesce(qo.status, '(missing status)')
    FROM quarantined_orders qo
    WHERE NOT EXISTS (SELECT 1 FROM silver.orders o
                      WHERE o.order_id = qo.order_id AND NOT o._is_deleted)
    UNION
    SELECT q.order_id, '(order not found)'
    FROM quarantine q
    WHERE NOT EXISTS (SELECT 1 FROM silver.orders o
                      WHERE o.order_id = q.order_id AND NOT o._is_deleted)
      AND NOT EXISTS (SELECT 1 FROM quarantined_orders qo WHERE qo.order_id = q.order_id)
),
compared AS (
    SELECT u.order_id,
           u.order_status,
           coalesce(p.total, 0)                        AS total_paid,
           coalesce(i.total, 0)                        AS total_items_freight,
           coalesce(p.total, 0) - coalesce(i.total, 0) AS difference,
           coalesce(q.n_rows, 0)                       AS quarantined_rows,
           q.excluded_paid,
           q.excluded_items_freight,
           CASE
               WHEN coalesce(p.n, 0) = 0 AND coalesce(q.n_payments, 0) = 0 THEN 'no_payment'
               WHEN coalesce(i.n, 0) = 0 AND coalesce(q.n_items, 0) = 0    THEN 'no_items'
               WHEN coalesce(q.n_rows, 0) > 0                              THEN 'has_quarantined_rows'
               WHEN abs(coalesce(p.total, 0) - coalesce(i.total, 0)) > 0.01 THEN 'amount_mismatch'
           END AS reason
    FROM universe u
    LEFT JOIN items      i USING (order_id)
    LEFT JOIN payments   p USING (order_id)
    LEFT JOIN quarantine q USING (order_id)
)
SELECT order_id, order_status, total_paid, total_items_freight, difference,
       quarantined_rows, excluded_paid, excluded_items_freight, reason, %(run_id)s
FROM compared
WHERE reason IS NOT NULL
