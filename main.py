"""CLI: generate input, execute a batch, inspect the latest published release."""
import argparse
from contextlib import contextmanager
from pathlib import Path
from lakehouse.fixtures import write_fixtures

@contextmanager
def single_writer(root):
    # Linux/WSL/Docker file lock is released automatically if the process crashes.
    import fcntl
    root=Path(root).resolve()
    root.mkdir(parents=True,exist_ok=True)
    with (root/".pipeline.lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input",default="data/input")
    parser.add_argument("--warehouse",default="data/lakehouse")
    sub=parser.add_subparsers(dest="command",required=True)
    g=sub.add_parser("generate");g.add_argument("--extra-orders",type=int,default=0)
    r=sub.add_parser("run");r.add_argument("--batch",required=True);r.add_argument("--max-reject-rate",type=float,default=0.50)
    v=sub.add_parser("report");v.add_argument("--limit",type=int,default=20)
    args=parser.parse_args()
    if args.command=="generate":
        if args.extra_orders<0: parser.error("--extra-orders must be nonnegative")
        write_fixtures(args.input,args.extra_orders)
        print("Generated synthetic files at",args.input)
        return
    from lakehouse.storage import Warehouse,make_spark
    from lakehouse.source import read_files
    from lakehouse.pipeline import run_pipeline
    from lakehouse.gold import current_gold,sql_queries
    spark=make_spark()
    try:
        warehouse=Warehouse(spark,root=args.warehouse)
        if args.command=="run":
            with single_writer(args.warehouse):
                frames,masters,batch_hash=read_files(spark,args.input,args.batch)
                run_pipeline(warehouse,frames,masters,batch_hash,args.batch,sql_queries(),args.max_reject_rate)
        else:
            for mart in ("daily_procurement","supplier_scorecard","inventory_reorder"):
                print("\n"+mart.upper());current_gold(warehouse,mart).show(args.limit,truncate=False)
            print("\nPIPELINE RUNS")
            warehouse.read("control_runs").select("batch_id","status","finished_at").orderBy("finished_at").show(args.limit,False)
    finally:
        spark.stop()

if __name__=="__main__":
    main()
