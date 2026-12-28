"""SQL-based dimensional warehouse, KPI marts and atomic publication pointer."""
from pathlib import Path
from pyspark.sql import functions as F
from .silver import require_unique

def sql_queries():
    folder=Path(__file__).resolve().parents[1]/"sql"
    return {p.stem:p.read_text(encoding="utf-8") for p in folder.glob("*.sql")}

def build_gold(warehouse, queries, release_id):
    spark=warehouse.spark
    orders=warehouse.read("silver_orders")
    inventory=warehouse.read("silver_inventory")
    products=warehouse.read("silver_products")
    suppliers=warehouse.read("silver_suppliers")
    warehouses=warehouse.read("silver_warehouses")
    orders.createOrReplaceTempView("current_orders")
    inventory.createOrReplaceTempView("current_inventory")
    products.createOrReplaceTempView("dim_product")
    fact=spark.sql(queries["fact_orders"])
    fact.createOrReplaceTempView("fact_orders")
    daily=spark.sql(queries["daily_procurement"])
    scorecard=spark.sql(queries["supplier_scorecard"])
    reorder=spark.sql(queries["inventory_reorder"])
    dates=(orders.select(F.col("order_date").alias("date_id")).union(orders.select("due_date"))
           .union(orders.select("received_date")).filter("date_id IS NOT NULL").distinct()
           .withColumn("year",F.year("date_id")).withColumn("month",F.month("date_id")))
    require_unique(fact,["order_id","line_id"],"Gold fact")
    # Reconcile counts and foreign keys before writing any report.
    if fact.count()!=orders.count():
        raise ValueError("Gold order-line reconciliation failed")
    for dim,key in [(products,"product_id"),(suppliers,"supplier_id"),(warehouses,"warehouse_id")]:
        if fact.join(dim.select(key),key,"left_anti").limit(1).count():
            raise ValueError(f"Gold fact has missing dimension: {key}")
    if reorder.count()!=inventory.count():
        raise ValueError("Gold inventory reconciliation failed")
    control=fact.filter("status <> 'CANCELLED'").agg(F.count("*").alias("lines"),F.sum("ordered_qty").alias("units"),
                                                     F.sum("ordered_value").alias("value")).first()
    summary=daily.agg(F.sum("order_lines").alias("lines"),F.sum("ordered_units").alias("units"),
                      F.sum("committed_value").alias("value")).first()
    if (control["lines"] or 0,control["units"] or 0,control["value"] or 0)!=(summary["lines"] or 0,summary["units"] or 0,summary["value"] or 0):
        raise ValueError("Gold daily totals disagree with fact")
    tables={"dim_product":products,"dim_supplier":suppliers,"dim_warehouse":warehouses,
            "dim_date":dates,"fact_orders":fact,"daily_procurement":daily,
            "supplier_scorecard":scorecard,"inventory_reorder":reorder}
    # A release is invisible to report consumers until the manifest is committed.
    for name,frame in tables.items():
        warehouse.write("gold_"+name,frame.withColumn("release_id",F.lit(release_id)))
    return {"active_lines":control["lines"],"ordered_units":control["units"] or 0,
            "committed_value":str(control["value"] or 0),"gold_tables":len(tables)}

def latest_release(warehouse):
    if not warehouse.exists("control_releases"):
        raise ValueError("No successful Gold release. Run the pipeline first.")
    row=warehouse.read("control_releases").orderBy(F.col("published_at").desc(),F.col("release_id").desc()).first()
    if row is None:
        raise ValueError("No successful Gold release")
    return row["release_id"]

def current_gold(warehouse,name):
    return warehouse.read("gold_"+name).filter(F.col("release_id")==latest_release(warehouse)).drop("release_id")
