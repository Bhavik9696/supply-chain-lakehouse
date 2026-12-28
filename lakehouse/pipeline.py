"""Orchestrate one batch; gate quality, audit attempts and publish only complete Gold."""
from datetime import datetime, timezone
import json
import uuid
from pyspark.sql import functions as F
from .bronze import bronze
from .silver import references, prepare, merge_valid
from .gold import build_gold

def now():
    return datetime.now(timezone.utc)

def register(warehouse, table, key, value, digest):
    spark=warehouse.spark
    if warehouse.exists(table):
        previous=warehouse.read(table).filter(F.col(key)==value).first()
        if previous and previous["fingerprint"]!=digest:
            raise ValueError(f"Immutable input changed: {table} / {value}. Use a new batch or fresh demo namespace.")
        if previous:
            return
    warehouse.write(table,spark.createDataFrame([(value,digest,now())],
                    f"{key} STRING, fingerprint STRING, registered_at TIMESTAMP"))

def record(warehouse, run_id, batch, started, status, metrics, error=None):
    warehouse.write("control_runs",warehouse.spark.createDataFrame(
        [(run_id,batch,started,now(),status,json.dumps(metrics,default=str,sort_keys=True),error)],
        "run_id STRING,batch_id STRING,started_at TIMESTAMP,finished_at TIMESTAMP,status STRING,metrics_json STRING,error STRING"))

def run_pipeline(warehouse, frames, master_hash, batch_hash, batch, queries, max_reject_rate=0.50):
    if not 0 <= max_reject_rate <= 1:
        raise ValueError("Reject threshold must be between 0 and 1")
    run_id,started=uuid.uuid4().hex,now()
    metrics={}
    try:
        register(warehouse,"control_reference","reference_id","v1",master_hash)
        register(warehouse,"control_batches","batch_id",batch,batch_hash)
        references(warehouse,frames)
        pending={}
        for name in ("orders","inventory"):
            committed,counts=bronze(warehouse,name,frames[name],batch)
            clean,quality=prepare(warehouse,name,committed)
            metrics[name]={**counts,**quality}
            if counts["unique"] != quality["valid_events"]+quality["rejected_events"]:
                raise ValueError(f"{name}: Bronze-to-Silver reconciliation failed")
            pending[name]=clean
        # Gate both entities before changing either Silver current table.
        for name,counts in metrics.items():
            ratio=counts["rejected_events"]/max(counts["unique"],1)
            if ratio>max_reject_rate:
                raise ValueError(f"{name} reject rate {ratio:.1%} exceeds {max_reject_rate:.1%}; Gold remains unpublished")
        for name in ("orders","inventory"):
            metrics[name]=merge_valid(warehouse,name,pending[name],metrics[name])
        metrics["gold"]=build_gold(warehouse,queries,run_id)
        warehouse.write("control_releases",warehouse.spark.createDataFrame(
            [(run_id,batch,now())],"release_id STRING,batch_id STRING,published_at TIMESTAMP"))
    except Exception as error:
        try:
            record(warehouse,run_id,batch,started,"FAILED",metrics,str(error)[:1000])
        except Exception as audit_error:
            print("Audit write failed:",type(audit_error).__name__)
        raise
    # Publish marker is the authoritative success state even if a later audit write fails.
    try:
        record(warehouse,run_id,batch,started,"SUCCESS",metrics)
    except Exception as audit_error:
        print("Gold published but audit write failed:",type(audit_error).__name__)
    print("PUBLISHED",run_id,json.dumps(metrics,default=str,sort_keys=True))
    return metrics
