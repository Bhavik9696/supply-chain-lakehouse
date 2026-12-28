"""Raw events are immutable: exact duplicate event IDs deduplicate; collisions fail."""
from pyspark.sql import functions as F

def bronze(warehouse, name, incoming, batch):
    target = f"bronze_{name}"
    raw_columns = incoming.columns
    tagged = incoming.withColumn("payload_hash", F.sha2(F.to_json(F.struct(*raw_columns),
                                options={"ignoreNullFields":"false"}),256))
    if tagged.filter(F.col("event_id").isNull() | (F.trim("event_id")=="")).limit(1).count():
        raise ValueError(f"{name}: missing event_id is a structural contract failure")
    if tagged.groupBy("event_id").agg(F.countDistinct("payload_hash").alias("hashes")).filter("hashes > 1").limit(1).count():
        raise ValueError(f"{name}: same event_id has multiple payloads in input")
    received = incoming.count()
    events = tagged.dropDuplicates(["event_id"])
    unique = events.count()
    if warehouse.exists(target):
        collisions = events.alias("s").join(warehouse.read(target).alias("d"),"event_id").filter(
            F.col("s.payload_hash") != F.col("d.payload_hash"))
        if collisions.limit(1).count():
            raise ValueError(f"{name}: event_id was previously ingested with different content")
    stored = events.withColumn("first_batch_id",F.lit(batch)).withColumn("ingested_at",F.current_timestamp())
    inserts,_ = warehouse.merge(target, stored, ["event_id"])
    # Re-read committed events so file retries and timestamps are consistent.
    committed = warehouse.read(target).join(events.select("event_id"), "event_id", "inner")
    print(f"BRONZE {name}: received={received}, unique={unique}, inserted={inserts}")
    return committed, {"received":received, "unique":unique, "bronze_inserts":inserts, "duplicates":received-unique}
