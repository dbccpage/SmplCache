SELECT o.customer_id, SUM(o.amount) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY o.customer_id
SELECT o.customer_id, SUM(o.amount) FROM orders o LEFT JOIN customers c ON o.customer_id = c.id GROUP BY o.customer_id
SELECT o.customer_id FROM orders o CROSS JOIN customers c
SELECT * FROM orders
SELECT o.* FROM orders o
SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id HAVING COUNT(*) > 100
SELECT DISTINCT customer_id FROM orders
SELECT SUM(DISTINCT customer_id) FROM orders
SELECT customer_id, amount FROM orders ORDER BY amount DESC
SELECT customer_id FROM orders LIMIT 10
SELECT customer_id FROM orders LIMIT 10 OFFSET 5
SELECT customer_id, SUM(CASE WHEN status = 'paid' THEN amount ELSE 1 END) FROM orders GROUP BY customer_id
SELECT customer_id FROM orders WHERE status LIKE 'paid%'
SELECT customer_id FROM orders WHERE status ILIKE 'paid%'
SELECT customer_id FROM orders WHERE amount BETWEEN tax AND 100
SELECT customer_id FROM orders WHERE status = 'paid' OR random() = 1
SELECT customer_id FROM orders WHERE NOT random() = 1
SELECT customer_id FROM orders WHERE status IN (SELECT status FROM other)
SELECT customer_id FROM orders WHERE status IS TRUE
SELECT customer_id, SUM(amount) OVER (PARTITION BY customer_id + 1) FROM orders
SELECT customer_id FROM orders WHERE amount > (SELECT AVG(amount) FROM orders)
SELECT customer_id FROM (SELECT customer_id FROM orders) sub
WITH paid AS (SELECT customer_id, SUM(amount) AS amount FROM orders GROUP BY customer_id) SELECT customer_id, SUM(amount) FROM paid GROUP BY customer_id
SELECT customer_id FROM orders UNION SELECT customer_id FROM archived_orders
SELECT customer_id, MIN(amount) FROM orders GROUP BY customer_id
SELECT customer_id, MAX(amount) FROM orders GROUP BY customer_id
SELECT customer_id, COALESCE(amount, 0) FROM orders
SELECT customer_id, SUM(amount * tax_rate) FROM orders GROUP BY customer_id
SELECT customer_id FROM orders; SELECT customer_id FROM orders
SELECT customer_id FROM orders -- trailing comment
SELECT /* inline comment */ customer_id FROM orders
SELECT customer_id FROM "orders"
SELECT "customer_id", SUM(amount) FROM orders GROUP BY "customer_id"
SELECT c.customer_id FROM orders o
SELECT customer_id, SUM(amount), COUNT(amount) FROM orders GROUP BY customer_id
UPDATE orders SET amount = 0
SELECT customer_id FROM orders WHERE customer_id = @customer_id
SELECT customer_id FROM orders WHERE amount = tax
SELECT customer_id FROM orders WHERE amount = CAST(1 AS VARCHAR)
SELECT customer_id FROM orders WHERE (amount = 1 OR NULL) AND TRUE AND random() = 1
SELECT SUM(amount) FILTER (WHERE random() = 1) FROM orders
SELECT customer_id FROM orders WHERE status LIKE 'x%' ESCAPE 'ab'
SELECT id FROM orders ORDER BY amount, id LIMIT 2
SELECT id FROM orders ORDER BY id + 1 LIMIT 2
SELECT id FROM orders ORDER BY id LIMIT 0
SELECT COUNT(DISTINCT customer_id, amount) FROM orders
SELECT COUNT(*) FROM orders o WHERE EXISTS (SELECT random() FROM witnesses w)
SELECT x FROM a UNION SELECT x FROM b ORDER BY x
SELECT x FROM a INTERSECT ALL SELECT x FROM b
SELECT x FROM a EXCEPT ALL SELECT x FROM b
SELECT g, SUM(random()) OVER (PARTITION BY g) FROM orders
SELECT g, ROW_NUMBER() OVER (PARTITION BY g) FROM orders
SELECT g, RANK() OVER (PARTITION BY g) FROM orders
SELECT g, DENSE_RANK() OVER (PARTITION BY g) FROM orders
SELECT g, SUM(x) OVER (PARTITION BY g ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM orders
WITH RECURSIVE r(id) AS (DELETE FROM orders RETURNING id UNION ALL SELECT id FROM r) SELECT id FROM r
WITH RECURSIVE r(id) AS MATERIALIZED (SELECT id FROM orders UNION ALL SELECT id FROM r) SELECT id FROM r
WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+random() FROM r WHERE n<3) SELECT n FROM r
WITH RECURSIVE r(n) AS (SELECT 3 UNION ALL SELECT n-random() FROM r WHERE n>1) SELECT n FROM r
