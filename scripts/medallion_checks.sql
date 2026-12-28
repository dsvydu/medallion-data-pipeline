-- Synthetic layer checks; adapt names to this repo's tables.
SELECT 'bronze' AS layer, COUNT(*) AS rows_cnt FROM bronze_orders
UNION ALL SELECT 'silver', COUNT(*) FROM silver_orders
UNION ALL SELECT 'gold', COUNT(*) FROM gold_daily_sales;

-- Silver duplicates / null keys
SELECT order_id, COUNT(*) AS n FROM silver_orders GROUP BY order_id HAVING COUNT(*) > 1;
SELECT COUNT(*) AS null_keys FROM silver_orders WHERE order_id IS NULL;

-- Silver vs Gold reconciliation
SELECT (SELECT SUM(amount) FROM silver_orders) AS silver_amount,
       (SELECT SUM(revenue) FROM gold_daily_sales) AS gold_revenue;

-- Orphans
SELECT o.order_id FROM silver_orders o LEFT JOIN dim_customer c
  ON c.customer_id = o.customer_id WHERE c.customer_id IS NULL;
