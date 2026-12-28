SELECT supplier_id, COUNT(*) AS active_order_lines,
       SUM(ordered_qty) AS ordered_units, SUM(received_qty) AS received_units,
       ROUND(100.0 * SUM(received_qty) / NULLIF(SUM(ordered_qty), 0), 2) AS unit_fill_rate_pct,
       COUNT(CASE WHEN status = 'RECEIVED' THEN 1 END) AS completed_lines,
       COUNT(CASE WHEN delivered_on_time THEN 1 END) AS on_time_completed_lines,
       ROUND(100.0 * COUNT(CASE WHEN delivered_on_time THEN 1 END) /
             NULLIF(COUNT(CASE WHEN status = 'RECEIVED' THEN 1 END), 0), 2) AS on_time_delivery_pct,
       SUM(ordered_value) AS committed_value
FROM fact_orders
WHERE status <> 'CANCELLED'
GROUP BY supplier_id
