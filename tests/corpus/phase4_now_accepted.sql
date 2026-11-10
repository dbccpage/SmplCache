WITH paid AS (SELECT customer_id, amount FROM orders) SELECT customer_id, SUM(amount) FROM paid GROUP BY customer_id
