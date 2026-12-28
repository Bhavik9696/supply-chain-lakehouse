"""Regenerate the self-contained notebook from the canonical Python/SQL source."""
import json
from pathlib import Path
root=Path(__file__).resolve().parents[1]
cells=[]
def add(kind,s):
    c={"id":f"cell-{len(cells):02d}","cell_type":kind,"metadata":{},"source":s.strip().splitlines(keepends=True)}
    if kind=="code": c.update(execution_count=None,outputs=[])
    cells.append(c)
add("markdown","# Supply Chain Lakehouse — Databricks\nUse a fresh writable schema. This is the self-contained training edition of the Python/SQL repo. Run batch_001, then batch_002, then replay. Demo mode uses inline fixtures, not driver-local files.")
add("code",'''dbutils.widgets.text("catalog",spark.sql("SELECT current_catalog()").first()[0])
dbutils.widgets.text("schema","supply_chain_portfolio")
dbutils.widgets.dropdown("batch","batch_001",["batch_001","batch_002"])
dbutils.widgets.text("max_reject_rate","0.50")
CATALOG=dbutils.widgets.get("catalog")
SCHEMA=dbutils.widgets.get("schema")
BATCH=dbutils.widgets.get("batch")
THRESHOLD=float(dbutils.widgets.get("max_reject_rate"))''')
for name,label in [("fixtures","Synthetic source fixtures"),("storage","Delta storage adapter"),("source","Data contracts"),
                   ("bronze","Bronze — ingest"),("silver","Silver — validation and upserts"),("gold","Gold — dimensional model"),("pipeline","Pipeline orchestration")]:
    add("markdown","## "+label)
    lines=(root/"lakehouse"/f"{name}.py").read_text().splitlines()
    add("code","\n".join(line for line in lines if not line.startswith("from .")))
add("markdown","## Gold SQL queries")
queries={p.stem:p.read_text() for p in (root/"sql").glob("*.sql")}
add("code","QUERIES = "+repr(queries))
add("markdown","## Run a batch")
add("code",'''warehouse=Warehouse(spark,catalog=CATALOG,schema=SCHEMA)
frames,master_hash,batch_hash=read_demo(spark,BATCH)
metrics=run_pipeline(warehouse,frames,master_hash,batch_hash,BATCH,QUERIES,THRESHOLD)
print(metrics)''')
add("markdown","## Inspect the published business reports and control logs")
add("code",'''for name in ("supplier_scorecard","daily_procurement","inventory_reorder"):
    print(name)
    display(current_gold(warehouse,name))
display(warehouse.read("control_runs").orderBy("finished_at"))
display(warehouse.read("quarantine_orders").select("event_id","order_id","reject_reason"))''')
notebook={"cells":cells,"metadata":{"kernelspec":{"display_name":"Python 3","language":"python","name":"python3"},"language_info":{"name":"python","version":"3.11"}},"nbformat":4,"nbformat_minor":5}
(root/"databricks"/"Supply_Chain_Lakehouse.ipynb").write_text(json.dumps(notebook,indent=2)+"\n")
