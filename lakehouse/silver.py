"""Data quality rules and source-version-aware upserts."""
from pyspark.sql import functions as F, Window

def require_unique(frame, keys, label):
    missing = F.lit(False)
    for key in keys:
        missing = missing | F.col(key).isNull() | (F.trim(F.col(key).cast("string")) == "")
    if frame.filter(missing).limit(1).count() or frame.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise ValueError(f"{label}: missing or duplicate business key")

def references(warehouse, frames):
    """Immutable reference snapshot in this lab. A changing master requires CDC/SCD policy."""
    for name, key in [("products","product_id"),("suppliers","supplier_id"),("warehouses","warehouse_id")]:
        raw = frames[name]
        require_unique(raw,[key],name)
        if not warehouse.exists("bronze_"+name):
            warehouse.write("bronze_"+name,raw,"error")
        clean = raw
        if name == "products":
            clean = raw.withColumn("reorder_point",F.expr("try_cast(reorder_point AS INT)"))
            if clean.filter("reorder_point IS NULL OR reorder_point < 0").limit(1).count():
                raise ValueError("Invalid product reorder point")
        if not warehouse.exists("silver_"+name):
            warehouse.write("silver_"+name,clean,"error")

def reason(condition, label):
    return F.when(condition, F.lit(label))

def mark(frame, rules):
    return frame.withColumn("reject_reason",F.concat_ws("; ",*rules))

def unknown(warehouse, frame, name, key):
    return frame.join(warehouse.read("silver_"+name).select(key).withColumn(f"_known_{key}", F.lit(True)),key,"left")

def validate_orders(warehouse, raw):
    df = raw
    for col, typ in {"line_id":"INT","ordered_qty":"INT","received_qty":"INT","unit_price":"DECIMAL(12,2)",
                     "source_version":"BIGINT","order_date":"DATE","due_date":"DATE","received_date":"DATE"}.items():
        df = df.withColumn("_"+col,F.expr(f"try_cast({col} AS {typ})"))
    for name,key in [("products","product_id"),("suppliers","supplier_id"),("warehouses","warehouse_id")]:
        df = unknown(warehouse,df,name,key)
    c=F.col
    required = c("order_id").isNull() | (F.trim("order_id")=="") | c("_line_id").isNull() | (c("_line_id")<=0)
    rules=[reason(required,"invalid_order_key"),
           reason(c("_known_product_id").isNull(),"missing_or_unknown_product"),
           reason(c("_known_supplier_id").isNull(),"missing_or_unknown_supplier"),
           reason(c("_known_warehouse_id").isNull(),"missing_or_unknown_warehouse"),
           reason(c("_ordered_qty").isNull() | (c("_ordered_qty")<=0),"invalid_ordered_qty"),
           reason(c("_received_qty").isNull() | (c("_received_qty")<0) | (c("_received_qty")>c("_ordered_qty")),"invalid_received_qty"),
           reason(c("_unit_price").isNull() | (c("_unit_price")<0),"invalid_price"),
           reason(c("_source_version").isNull() | (c("_source_version")<1),"invalid_version"),
           reason(c("_order_date").isNull() | c("_due_date").isNull() | (c("_due_date")<c("_order_date")),"invalid_order_or_due_date"),
           reason((c("received_date").isNotNull() & (F.trim("received_date")!="") & c("_received_date").isNull()) |
                  (c("_received_date")<c("_order_date")) |
                  ((c("_received_qty")>0) & c("_received_date").isNull()),"invalid_received_date"),
           reason(c("status").isNull() | ~c("status").isin("OPEN","PARTIAL","RECEIVED","CANCELLED"),"invalid_status"),
           reason(((c("status")=="RECEIVED") & (c("_received_qty")!=c("_ordered_qty"))) |
                  ((c("status")=="PARTIAL") & ((c("_received_qty")<=0)|(c("_received_qty")>=c("_ordered_qty")))) |
                  (c("status").isin("OPEN","CANCELLED") & (c("_received_qty")!=0)),"status_quantity_mismatch")]
    verified = mark(df,rules)
    clean = verified.filter("reject_reason = ''").select(
        "event_id","order_id",F.col("_line_id").alias("line_id"),"product_id","supplier_id","warehouse_id",
        *[F.col("_"+name).alias(name) for name in ("order_date","due_date","received_date","ordered_qty","received_qty","unit_price")],
        "status",F.col("_source_version").alias("source_version"),"payload_hash","first_batch_id")
    rejects = verified.filter("reject_reason <> ''").select(*raw.columns,"reject_reason")
    return clean,rejects

def validate_inventory(warehouse, raw):
    c=F.col
    df=raw.withColumn("_qty",F.expr("try_cast(on_hand_qty AS INT)")).withColumn(
        "_date",F.expr("try_cast(snapshot_date AS DATE)")).withColumn("_version",F.expr("try_cast(source_version AS BIGINT)"))
    df=unknown(warehouse,df,"products","product_id")
    df=unknown(warehouse,df,"warehouses","warehouse_id")
    df=mark(df,[reason(c("_known_product_id").isNull(),"missing_or_unknown_product"),
                reason(c("_known_warehouse_id").isNull(),"missing_or_unknown_warehouse"),
                reason(c("_qty").isNull() | (c("_qty")<0),"invalid_on_hand_qty"),
                reason(c("_date").isNull(),"invalid_snapshot_date"),
                reason(c("_version").isNull() | (c("_version")<1),"invalid_version")])
    return (df.filter("reject_reason = ''").select("event_id","product_id","warehouse_id",c("_date").alias("snapshot_date"),
             c("_qty").alias("on_hand_qty"),c("_version").alias("source_version"),"payload_hash","first_batch_id"),
            df.filter("reject_reason <> ''").select(*raw.columns,"reject_reason"))

def prepare(warehouse, name, raw):
    clean,rejects = (validate_orders if name=="orders" else validate_inventory)(warehouse,raw)
    reject_count = rejects.count()
    valid_count = clean.count()
    warehouse.merge("quarantine_"+name,rejects,["event_id"])
    return clean, {"valid_events":valid_count,"rejected_events":reject_count}

def merge_valid(warehouse,name,clean,metrics):
    keys = ["order_id","line_id"] if name=="orders" else ["product_id","warehouse_id"]
    # A version identifies one state. Conflicting versions fail rather than arbitrarily choosing one.
    if clean.groupBy(*keys,"source_version").agg(F.countDistinct("event_id").alias("n")).filter("n > 1").limit(1).count():
        raise ValueError(f"{name}: conflicting event IDs for same business key/version")
    # Check all historical valid versions, not just the current Silver row.
    history = "silver_"+name+"_versions"
    if warehouse.exists(history):
        collision = clean.alias("s").join(warehouse.read(history).alias("d"),
            [F.col(f"s.{k}")==F.col(f"d.{k}") for k in keys+["source_version"]], "inner").filter(F.col("s.event_id")!=F.col("d.event_id"))
        if collision.limit(1).count():
            raise ValueError(f"{name}: a historical business key/version already has a different event")
    warehouse.merge(history,clean,["event_id"])
    w=Window.partitionBy(*keys).orderBy(F.col("source_version").desc())
    latest=clean.withColumn("_rn",F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    inserted, updated=warehouse.merge("silver_"+name,latest,keys,versioned=True)
    print(f"SILVER {name}: inserted={inserted}, updated={updated}, rejected={metrics['rejected_events']}")
    return {**metrics,"silver_inserts":inserted,"silver_updates":updated,"current_rows":warehouse.read("silver_"+name).count()}
