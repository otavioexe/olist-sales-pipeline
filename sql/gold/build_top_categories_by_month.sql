-- Q2 business definition: top 10 product categories by sales value in each purchase month.
--   * delivered orders only, purchase month, freight excluded (sales = sum(price))
--   * missing category / unknown product -> 'unknown', ranked like any other category
--   * exactly 10 per month (fewer if the month has fewer categories); ties broken by
--     category name ascending -> deterministic (row_number, not rank/dense_rank). The tie-break
--     uses the "C" collation (byte order) so the ranking does not depend on the server's locale.
INSERT INTO gold.top_categories_by_month
    (purchase_month, category_rank, category, sales_value, orders, _built_by_run)
WITH item_sales AS (
    SELECT date_trunc('month', o.order_purchase_timestamp)::date AS purchase_month,
           coalesce(p.product_category_name, 'unknown')          AS category,
           i.order_id,
           i.price
    FROM silver.order_items i
    JOIN silver.orders o
      ON o.order_id = i.order_id AND NOT o._is_deleted AND o.order_status = 'delivered'
    LEFT JOIN silver.products p
      ON p.product_id = i.product_id AND NOT p._is_deleted
    WHERE NOT i._is_deleted
),
by_category AS (
    SELECT purchase_month, category,
           sum(price)               AS sales_value,
           count(DISTINCT order_id) AS orders
    FROM item_sales
    GROUP BY purchase_month, category
),
ranked AS (
    SELECT *, row_number() OVER (PARTITION BY purchase_month
                                 ORDER BY sales_value DESC, category COLLATE "C" ASC) AS category_rank
    FROM by_category
)
SELECT purchase_month, category_rank, category, sales_value, orders, %(run_id)s
FROM ranked
WHERE category_rank <= 10
