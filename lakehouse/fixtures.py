"""Deterministic, completely fictional data. No company data is required."""
from datetime import date, timedelta
import csv
import json
from pathlib import Path

PRODUCT_COLUMNS = ["product_id", "product_name", "category", "reorder_point"]
SUPPLIER_COLUMNS = ["supplier_id", "supplier_name", "country"]
WAREHOUSE_COLUMNS = ["warehouse_id", "warehouse_name", "region"]
ORDER_COLUMNS = ["event_id", "order_id", "line_id", "product_id", "supplier_id",
                 "warehouse_id", "order_date", "due_date", "received_date",
                 "ordered_qty", "received_qty", "unit_price", "status", "source_version"]
INVENTORY_COLUMNS = ["event_id", "product_id", "warehouse_id", "snapshot_date",
                     "on_hand_qty", "source_version"]

PRODUCTS = [("P01", "Bearing", "Components", "30"), ("P02", "Controller", "Electronics", "20"),
            ("P03", "Seal kit", "Components", "10")]
SUPPLIERS = [("S01", "Aster Parts", "India"), ("S02", "Boreal Systems", "Singapore"),
             ("S03", "Cedar Supply", "India")]
WAREHOUSES = [("W01", "Bengaluru DC", "South"), ("W02", "Mumbai DC", "West")]

def order(event, oid, line, pid, sid, wid, ordered, received, price, version,
          status="OPEN", due="2026-01-05", receipt=None, day="2026-01-01"):
    return tuple(None if v is None else str(v) for v in
                 (event, oid, line, pid, sid, wid, day, due, receipt, ordered, received, price, status, version))

def fixtures(extra_orders=0):
    """Two batches with exact duplicates, late versions, corrections and bad rows."""
    first = [
        order("o001", "PO1001", 1, "P01", "S01", "W01", 10, 10, "12.50", 2, "RECEIVED", receipt="2026-01-04"),
        order("o002", "PO1002", 1, "P02", "S02", "W01", 5, 0, "20.00", 1),
        order("o003", "PO1003", 1, "P03", "S03", "W02", 7, 5, "15.00", 1, "PARTIAL", receipt="2026-01-06"),
        order("o004", "PO1003", 2, "P01", "S01", "W02", 4, 0, "12.50", 1),
    ]
    second = [
        order("o005", "PO1002", 1, "P02", "S02", "W01", 8, 8, "20.00", 2, "RECEIVED", receipt="2026-01-05"),
        order("o006", "PO1004", 1, "P03", "S01", "W01", 6, 0, "15.00", 1, day="2026-01-02", due="2026-01-08"),
        order("o007", "PO1005", 1, "P02", "S02", "W02", 4, 0, "20.00", 1, "CANCELLED", day="2026-01-02"),
        order("o008", "PO1006", 1, "P01", "S01", "W01", 9, 9, "12.50", 1, "RECEIVED", receipt="2026-01-06"),
        order("o009", "PO1001", 1, "P01", "S01", "W01", 3, 0, "12.50", 1),  # late old version
        order("o010", "PO1007", 1, "P01", "S01", "W01", "bad", 0, "12.50", 1),
        order("o011", "PO1008", 1, "P99", "S01", "W01", 2, 0, "12.50", 1),
        order("o012", "PO1009", 1, "P03", None, "W02", 2, 0, "15.00", 1),
        order("o013", "PO1010", 1, "P03", "S03", "W02", 2, 0, "-15.00", 1),
    ]
    second.append(second[1])  # exact duplicate within batch, retained only once in Bronze
    for i in range(extra_orders):
        day = date(2026, 1, 1) + timedelta(days=i % 10)
        pid, sid, wid = PRODUCTS[i % 3][0], SUPPLIERS[i % 3][0], WAREHOUSES[i % 2][0]
        row = order(f"bulk{i:08d}", f"POX{i:08d}", 1, pid, sid, wid, i % 50 + 1, 0,
                    "25.00", 1, day=day.isoformat(), due=(day+timedelta(days=7)).isoformat())
        (first if i % 2 == 0 else second).append(row)
    i1 = [(f"i00{k+1}", p, w, "2026-01-01", str(q), "1") for k, (p,w,q) in enumerate(
        [("P01","W01",24),("P01","W02",16),("P02","W01",40),("P02","W02",12),("P03","W01",8),("P03","W02",12)])]
    i2 = [("i007","P01","W01","2026-01-02","35","2"),
          ("i008","P02","W02","2026-01-02","19","2"),
          ("i009","P03","W01","2026-01-02","-1","2")]
    return {"products": PRODUCTS, "suppliers": SUPPLIERS, "warehouses": WAREHOUSES,
            "batch_001": {"orders": first, "inventory": i1},
            "batch_002": {"orders": second, "inventory": i2}}

def write_fixtures(root, extra_orders=0):
    """Never silently replace an existing input batch."""
    root = Path(root)
    if root.exists() and any(root.iterdir()):
        raise FileExistsError(f"Input directory is not empty: {root}. Choose a new path.")
    root.mkdir(parents=True, exist_ok=True)
    data = fixtures(extra_orders)
    def write_csv(path, columns, rows):
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(columns)
            writer.writerows(rows)
    for name, columns in [("products", PRODUCT_COLUMNS), ("suppliers", SUPPLIER_COLUMNS), ("warehouses", WAREHOUSE_COLUMNS)]:
        write_csv(root / f"{name}.csv", columns, data[name])
    for batch in ("batch_001", "batch_002"):
        folder = root / batch
        folder.mkdir()
        write_csv(folder / "purchase_orders.csv", ORDER_COLUMNS, data[batch]["orders"])
        with (folder / "inventory.jsonl").open("w", encoding="utf-8") as f:
            for row in data[batch]["inventory"]:
                f.write(json.dumps(dict(zip(INVENTORY_COLUMNS, row))) + "\n")
