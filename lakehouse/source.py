"""Read an explicit source contract. Hash files to detect mutated batch IDs."""
import hashlib
from pathlib import Path
from pyspark.sql.types import StructType, StructField, StringType
from .fixtures import PRODUCT_COLUMNS, SUPPLIER_COLUMNS, WAREHOUSE_COLUMNS, ORDER_COLUMNS, INVENTORY_COLUMNS, fixtures

COLUMNS = {"products": PRODUCT_COLUMNS, "suppliers": SUPPLIER_COLUMNS, "warehouses": WAREHOUSE_COLUMNS,
           "orders": ORDER_COLUMNS, "inventory": INVENTORY_COLUMNS}

def schema(name):
    return StructType([StructField(c, StringType(), True) for c in COLUMNS[name]])

def file_hash(paths):
    h = hashlib.sha256()
    for p in paths:
        h.update(p.name.encode() + b"\0")
        inner = hashlib.sha256()
        with p.open("rb") as f:
            for block in iter(lambda: f.read(1024*1024), b""):
                inner.update(block)
        h.update(inner.digest())
    return h.hexdigest()

def read_files(spark, root, batch):
    root = Path(root).resolve()
    if not batch.startswith("batch_") or not batch[6:].isdigit():
        raise ValueError("Batch must have format batch_001")
    masters = [root/f"{name}.csv" for name in ("products","suppliers","warehouses")]
    paths = [root/batch/"purchase_orders.csv", root/batch/"inventory.jsonl"]
    # Read data using Spark; files must not be modified while a run is active.
    frames = {}
    for path, name in zip(masters+paths[:1], ["products","suppliers","warehouses","orders"]):
        frames[name] = (spark.read.schema(schema(name)).option("header",True)
                        .option("enforceSchema",False).option("mode","FAILFAST").csv(str(path)))
    frames["inventory"] = spark.read.schema(schema("inventory")).option("mode","FAILFAST").json(str(paths[1]))
    return frames, file_hash(masters), file_hash(paths)

def read_demo(spark, batch, extra_orders=0):
    """Small inline fixture for Databricks Free Edition; avoids driver-local file paths."""
    import json
    data = fixtures(extra_orders)
    if batch not in ("batch_001","batch_002"):
        raise ValueError("Choose batch_001 or batch_002")
    masters = {name:data[name] for name in ("products","suppliers","warehouses")}
    frames = {name:spark.createDataFrame(rows, schema(name)) for name,rows in {**masters, **data[batch]}.items()}
    digest = lambda obj: hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()
    return frames, digest(masters), digest(data[batch])
