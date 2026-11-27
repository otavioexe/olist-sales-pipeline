-- Q3. Orders with no payment recorded, or |total paid - (items + freight)| > R$ 0.01 (all statuses).
--     Definition and reason precedence: sql/gold/build_payment_reconciliation.sql
SELECT order_id,
       order_status,
       round(total_paid, 2)          AS total_paid,
       round(total_items_freight, 2) AS total_items_freight,
       round(difference, 2)          AS difference,
       reason,
       quarantined_rows,
       round(excluded_paid, 2)          AS excluded_paid,
       round(excluded_items_freight, 2) AS excluded_items_freight
FROM gold.payment_reconciliation
ORDER BY reason COLLATE "C", abs(difference) DESC, order_id COLLATE "C";
