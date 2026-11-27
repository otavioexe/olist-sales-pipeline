-- Q1. Sales value and average ticket by purchase month and customer state
--     (delivered orders, purchase date, freight excluded). Definition: sql/gold/build_sales_by_month_state.sql
SELECT purchase_month,
       customer_state,
       round(sales_value, 2) AS sales_value,
       orders,
       round(avg_ticket, 2)  AS avg_ticket
FROM gold.sales_by_month_state
ORDER BY purchase_month, customer_state COLLATE "C";
