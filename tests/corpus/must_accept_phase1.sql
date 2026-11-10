SELECT customer_id, SUM(CASE WHEN status = 'paid' THEN amount ELSE 0 END) FROM orders GROUP BY customer_id
SELECT customer_id FROM orders WHERE amount BETWEEN 10 AND 100
SELECT customer_id FROM orders WHERE status = 'paid' OR status = 'pending'
SELECT customer_id FROM orders WHERE NOT status = 'cancelled'
SELECT customer_id FROM orders WHERE status IN ('paid', 'pending')
SELECT customer_id FROM orders WHERE status IS NULL
