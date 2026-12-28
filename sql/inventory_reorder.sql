SELECT i.product_id, i.warehouse_id, i.snapshot_date, i.on_hand_qty, p.reorder_point,
       GREATEST(p.reorder_point - i.on_hand_qty, 0) AS units_below_threshold,
       CASE WHEN i.on_hand_qty < p.reorder_point THEN 'REORDER' ELSE 'OK' END AS stock_flag
FROM current_inventory i JOIN dim_product p ON i.product_id = p.product_id
