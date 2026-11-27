-- Q2. Top 10 product categories by sales value in each month
--     (delivered orders, purchase date, freight excluded). Definition: sql/gold/build_top_categories_by_month.sql
SELECT purchase_month,
       category_rank,
       category,
       round(sales_value, 2) AS sales_value,
       orders
FROM gold.top_categories_by_month
ORDER BY purchase_month, category_rank;
