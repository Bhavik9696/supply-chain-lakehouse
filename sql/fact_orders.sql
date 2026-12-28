SELECT o.order_id, o.line_id, o.product_id, o.supplier_id, o.warehouse_id,
       o.order_date, o.due_date, o.received_date, o.status, o.ordered_qty,
       o.received_qty, o.unit_price,
       CAST(o.ordered_qty * o.unit_price AS DECIMAL(20,2)) AS ordered_value,
       CAST(o.received_qty * o.unit_price AS DECIMAL(20,2)) AS received_value,
       CASE WHEN o.status <> 'CANCELLED' THEN o.ordered_qty - o.received_qty ELSE 0 END AS open_qty,
       CASE WHEN o.status = 'RECEIVED' THEN o.received_date <= o.due_date END AS delivered_on_time,
       o.source_version
FROM current_orders o
