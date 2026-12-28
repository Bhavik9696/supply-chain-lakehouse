# Supply Chain Lakehouse | Production-style Data Engineering

A portfolio-grade procurement and inventory analytics pipeline built with **Python, PySpark, Spark SQL, Delta Lake, Medallion Architecture and optional Apache Airflow**. It uses synthetic source files, handles incremental batches, duplicate events, late changes, invalid rows, and produces business-ready reporting tables. It is designed to be read and explained, not a black-box framework.

## Business problem
A company receives purchase order lines, inventory snapshots, and product/supplier/warehouse data from multiple systems. Bad data and retries can corrupt reports. This lakehouse provides trustworthy procurement spend, supplier delivery performance and stock alerts.

```mermaid
flowchart TD
    A[CSV orders + JSONL inventory + reference CSVs] --> B[Bronze: immutable events and source fingerprints]
    B --> C[Silver: PySpark type, master and business validation]
    C --> Q[Quarantine: source event and reject reason]
    C --> S[Silver: Delta MERGE current state and version history]
    S --> G[Gold: Spark SQL facts, dimensions and KPI marts]
    G --> R[Reconciliation gate and atomic publication marker]
    R --> D[Databricks SQL / dashboards / BI]
    B --> M[Control: batch fingerprints and run audit]
    C --> M
    R --> M
```

## Start here — Databricks Free Edition (recommended)

1. Extract the repo. Open your Databricks workspace, create a folder and import `databricks/Supply_Chain_Lakehouse.ipynb`. It is self-contained and seeds the same synthetic fixtures inline, so it requires no external storage upload.
2. Use serverless compute. Run the first configuration cell and choose a writable existing catalog, e.g. your workspace catalog. Use a **new** dedicated schema such as `supply_chain_portfolio`.
3. Run all cells for `batch_001`. Run again for `batch_002`, first with `max_reject_rate=0.01` if you want to see the quality gate block publication, then with the demo threshold `0.50`. Replay `batch_002` with 0.50: no new Bronze or Silver records should be written.
4. View the final report cells for current Gold marts and run audit. The generated notebook uses managed Delta tables instead of local files. Use a fresh schema for a clean run.

Free Edition has serverless quotas and non-commercial usage restrictions; see [Databricks documentation](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). The notebook has been constructed to avoid RDDs, cross-notebook temp views and local filesystem input, but you must validate it in your workspace.

## Local alternative — Windows Docker Desktop / WSL2

The repo contains ready-to-use CSV/JSONL files at `data/input`. On your Windows laptop, open Docker Desktop first, then run these commands in the extracted project's root:
```sh
docker compose build
docker compose run --rm lakehouse run --batch batch_001
docker compose run --rm lakehouse run --batch batch_002 --max-reject-rate 0.01
# This run intentionally fails; previous Gold release remains visible.
docker compose run --rm lakehouse run --batch batch_002 --max-reject-rate 0.50
docker compose run --rm lakehouse run --batch batch_002
docker compose run --rm lakehouse report
```
On first use, Spark downloads Delta JARs from Maven. Allow internet connectivity. Data persists in the mounted `data/` folder. Read the report, not unfiltered Gold tables (they contain snapshots for multiple release IDs).

Alternatively use Python 3.11/3.12 and Java 17 or 21 in Linux/WSL:
```sh
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python main.py run --batch batch_001
python main.py run --batch batch_002
python main.py report
```
This pins Spark 4.0.1 and Delta 4.0.0; see [compatibility](https://docs.delta.io/releases/) and [PySpark setup](https://spark.apache.org/docs/4.0.1/api/python/getting_started/install.html). For higher volume, generate a new source folder: `python main.py --input data/input_large generate --extra-orders 10000`. Use the same --input and a different --warehouse path on each run. CLI options before subcommand.

## Code map

| File | Purpose |
|---|---|
| main.py | CLI orchestration and single-writer lock |
| lakehouse/fixtures.py | Repeatable data generator |
| lakehouse/source.py | Explicit CSV/JSON schema, file SHA-256 |
| lakehouse/bronze.py | Immutable event storage, dedup and collision detection |
| lakehouse/silver.py | PySpark validation, quarantine, history and version-aware MERGE |
| lakehouse/storage.py | Delta storage for local and managed catalog |
| sql/*.sql | Gold facts and business KPI queries |
| lakehouse/gold.py | Build fact/dimensions, reconcile, stage release |
| lakehouse/pipeline.py | Manifest, audit, reject-rate gate, publication |
| tests/integration.py | End-to-end test: gate, retry, replay, reporting |
| databricks/*.ipynb | Self-contained Databricks practice notebook |
| airflow/dags/supply_chain_pipeline.py | Airflow 3 job orchestration, retries and monitoring |

## Tables and grain

| Layer | Table | Grain |
|---|---|---|
| Bronze | orders / inventory | One immutable event_id; source batch and hash |
| Bronze / Silver | products / suppliers / warehouses | One master business key (fixed fixture) |
| Silver | orders | One (order_id, line_id), latest valid source version |
| Silver | inventory | One (product_id, warehouse_id), latest valid source version |
| Silver | orders_versions / inventory_versions | One valid source event |
| Quarantine | orders / inventory | One invalid event_id, original fields and reason |
| Gold | dim_product / dim_supplier / dim_warehouse / dim_date | One key per published release |
| Gold | fact_orders | One purchase order line per release |
| Gold | daily_procurement | One date + product + warehouse per release |
| Gold | supplier_scorecard | One supplier per release |
| Gold | inventory_reorder | One product + warehouse per release |
| Control | batches / reference / runs / releases | Manifest fingerprints, per-attempt audit, successful release pointer |

Each Gold snapshot is tagged with release_id. Reports choose the latest ID from control_releases, committed only after all Gold tables are written and assertions pass. Failed or partial runs cannot appear through this reader. Retain or prune old snapshots via an explicit retention policy when deploying.

## Acceptance criteria (default fixture)

| Metric | Batch 1 | Batch 2 successful retry | Exact replay |
|---|---:|---:|---:|
| Orders unique Bronze events in this batch | 4 | 9 | 9 |
| Orders current Silver lines | 4 | 7 | 7 |
| New Silver lines | 4 | 3 | 0 |
| Updated Silver lines | 0 | 1 | 0 |
| Rejected order events in batch | 0 | 4 | 4 |
| Inventory current positions | 6 | 6 | 6 |
| Inventory rejected events in batch | 0 | 1 | 1 |
| Active order units (excluding cancelled) | 26 | 44 | 44 |
| Committed value | 380.00 | 642.50 | 642.50 |

A strict 1% reject gate deliberately fails batch 2 after storing Bronze/quarantine and does not change the previous Gold publication. The demo 50% threshold is intentionally generous so you can inspect rejects while processing the good records. The late PO1001 source version 1 must not overwrite version 2 (10 units); PO1002 version 2 updates its quantity from 5 to 8. Cancelled orders remain in facts for audit but are excluded from spend and fill-rate KPIs. Fill rate = received units / ordered units; on-time delivery = completed lines received by due date / completed lines. No completed lines => NULL, not zero. All monetary values are synthetic single-currency units.

## Production design decisions

- **Idempotency:** immutable file manifests, event hash, version-aware upserts. Exact replay creates no duplicate Bronze or Silver records. Gold may publish a fresh identical snapshot.
- **Late arrival:** source_version is the business CDC sequence. A source timestamp is insufficient to resolve ties.
- **Data quality:** explicit schema; structural failures stop the run; row-level failures are quarantined; invalid later changes do not overwrite good Silver; configurable reject threshold.
- **Observability:** durable run IDs, timestamps, counts, errors and publish marker. Inspect control_runs and quarantines.
- **Recoverability:** rerun a batch after fixing the issue; no destructive reset, no credentials in source. Changed batch files require a new batch ID. Reference master data is intentionally immutable in this demo.
- **Limitations:** local single-writer lock and Databricks Jobs max concurrency=1; no cross-table ACID transaction, streaming ingestion, cloud IAM, cluster sizing, retention, SCD2, or actual o9 tenant setup. Production deployment requires workload-specific scale testing, managed storage, permissions, secret management, CI/CD, repair procedures and data SLAs. Snapshot-style Gold rebuild is kept simple; incremental affected-partition Gold processing is a future optimization. The project is a production-style learning implementation, not a certified enterprise deployment.

## Deploy on Databricks

After the notebook succeeds manually, create a Databricks Job with the notebook task. Define batch, catalog, schema and max_reject_rate parameters, use serverless compute and set max concurrent runs to 1. Run on demand first; for a real scheduled pipeline replace the inline demo input with approved cloud/Unity Catalog Volume input, discover immutable new batches, and orchestrate ingestion through publish. Never use Free Edition for commercial data. Configure a dashboard that filters every Gold table to the published release ID. Example:
```sql
SELECT g.*
FROM your_catalog.supply_chain_portfolio.gold_supplier_scorecard g
JOIN (
  SELECT release_id FROM your_catalog.supply_chain_portfolio.control_releases
  ORDER BY published_at DESC, release_id DESC LIMIT 1
) r ON g.release_id = r.release_id;
```

## Airflow orchestration (optional)

The DAG at [`airflow/dags/supply_chain_pipeline.py`](airflow/dags/supply_chain_pipeline.py) connects Airflow 3 to the existing Databricks notebook without moving data through Airflow.

```mermaid
flowchart LR
  A[Validate batch parameters] --> B[Run Databricks lakehouse job]
  B --> C[Report success]
  B --> D[Databricks: Bronze → Silver → Quality gate → Gold publication]
```

### Setup

1. Import and manually test the Databricks notebook first. In **Jobs & Pipelines**, create a job named exactly **Supply Chain Lakehouse** with one notebook task pointing to the notebook. Choose serverless compute and set max concurrent runs to 1.
2. Add job parameters `catalog` (your writable catalog), `schema` (a fresh supply_chain_ schema), `batch` (batch_001), and `max_reject_rate` (0.50). Databricks pushes matching job parameters to notebook widgets. Test the job manually.
3. Install Airflow 3 locally using Linux, WSL2, or Docker (see [Airflow Docker Quickstart](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html)). Install a compatible `apache-airflow-providers-databricks` provider (version 7.16.1 or later supporting your Airflow version). Follow the [Databricks provider documentation](https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/operators/run_now.html); do not add credentials to Git.
4. Configure an Airflow connection named `databricks_default` with the workspace host and authentication allowed by your workspace. Prefer supported OAuth and store secrets in Airflow's connection manager or secret backend. Databricks Free Edition may restrict external API authentication; if so, use the native Databricks Job or manual notebooks.
5. Copy the DAG into your Airflow DAGs folder and confirm it appears in the Airflow UI. Trigger it manually with `batch_001` and threshold `0.50`, then `batch_002` with threshold `0.01` to deliberately fail the quality gate. Verify that the success task is skipped and the previous Gold release remains visible. Trigger a **new** DAG run with `batch_002`, threshold `0.50`; replay it to verify no duplicate Silver/Bronze records.

The DAG waits for Databricks to finish. A 64-character deterministic idempotency token prevents an Airflow retry from creating a duplicate remote job run. The pipeline itself separately deduplicates source events. A terminally failed remote job must be repaired or started via a new DAG run after the underlying problem is resolved. The DAG has no automatic schedule, so the two fixed demo batches aren't accidentally repeated. A real deployment would use a schedule or source arrival sensor plus batch discovery. Airflow runtime and external authentication have not been verified in your workspace.

## GitHub portfolio

Create a new empty repository (private during development). From this project's folder:
```sh
git init
git add .
git commit -m "Build production-style supply chain lakehouse"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/supply-chain-lakehouse.git
git push -u origin main
```
No credentials, client data, or generated warehouse files should be added. Capture your own actual Databricks run screenshots, audit output and business reports before making the repository public. This is a synthetic supply-chain integration project, not an actual deployed o9 implementation.

## Test and learn
Run `python -m unittest discover -s tests -p "test_*.py" -v` for the file/fixture and syntax checks. Run `python -m tests.integration` with dependencies installed for actual local Delta validation. The included notebook is generated from the same source code for convenience. Review VERIFICATION.md for the recorded test status.

Interview questions: Why Bronze history vs Silver current? What makes a replay idempotent? What happens after a late source version? Why MERGE needs deduplicated keys? How does the quality gate differ from quarantine? How do you provide consistent Gold reads after a failed job? What would change for billions of records?
