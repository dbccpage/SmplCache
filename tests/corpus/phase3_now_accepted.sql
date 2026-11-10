SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id HAVING SUM(amount) > 100
SELECT COUNT(DISTINCT customer_id) FROM orders
SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id HAVING SUM(amount) > 10
SELECT region, SUM(amount_cents) FROM orders GROUP BY region HAVING SUM(amount_cents) > 50000
