"""Run the complete local Delta pipeline, including replay and quality-gate behavior."""
from pathlib import Path
import tempfile
from decimal import Decimal
from lakehouse.fixtures import write_fixtures
from lakehouse.storage import make_spark, Warehouse
from lakehouse.source import read_files
from lakehouse.pipeline import run_pipeline
from lakehouse.gold import current_gold,latest_release,sql_queries

def execute(spark, wh, input_dir,batch,threshold=0.50):
    frames,m,b=read_files(spark,input_dir,batch)
    return run_pipeline(wh,frames,m,b,batch,sql_queries(),threshold)

def main():
    spark=make_spark()
    try:
        with tempfile.TemporaryDirectory() as directory:
            p=Path(directory)
            write_fixtures(p/"input")
            wh=Warehouse(spark,root=p/"lakehouse")
            a=execute(spark,wh,p/"input","batch_001")
            assert a["orders"]["current_rows"]==4
            assert a["gold"]["ordered_units"]==26
            assert Decimal(a["gold"]["committed_value"])==Decimal("380")
            release=latest_release(wh)
            try:
                execute(spark,wh,p/"input","batch_002",0.01)
                raise AssertionError("Quality gate should have failed")
            except ValueError as err:
                assert "reject rate" in str(err)
            assert latest_release(wh)==release, "Failed batch must not publish"
            b=execute(spark,wh,p/"input","batch_002")
            assert b["orders"]["silver_inserts"]==3 and b["orders"]["silver_updates"]==1
            assert b["orders"]["rejected_events"]==4
            assert b["inventory"]["rejected_events"]==1
            assert b["orders"]["current_rows"]==7
            assert b["gold"]["ordered_units"]==44
            assert Decimal(b["gold"]["committed_value"])==Decimal("642.50")
            replay=execute(spark,wh,p/"input","batch_002")
            for entity in ("orders","inventory"):
                assert all(replay[entity][key]==0 for key in ("bronze_inserts","silver_inserts","silver_updates"))
            assert current_gold(wh,"fact_orders").filter("order_id='PO1001'").first()["ordered_qty"]==10
            assert current_gold(wh,"fact_orders").filter("order_id='PO1002'").first()["ordered_qty"]==8
            assert wh.read("quarantine_orders").count()==4
            assert wh.read("quarantine_inventory").count()==1
            print("PASS: initial load, quality gate, corrected retry, exact replay, late arrival and published KPIs")
    finally:
        spark.stop()

if __name__=="__main__":
    main()
