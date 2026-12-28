SELECT order_date, product_id, warehouse_id,
       COUNT(*) AS order_lines,
       SUM(ordered_qty) AS ordered_units,
       SUM(received_qty) AS received_units,
       SUM(ordered_value) AS committed_value,
       SUM(received_value) AS received_value,
       SUM(open_qty) AS open_units
FROM fact_orders
WHERE status <> 'CANCELLED'
GROUP BY order_date, product_id, warehouse_id
