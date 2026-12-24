# Workflow & Tools

## Tools

* **Databricks**
    * Databricks Connect send local Python to Databricks serverless compute where Spark Runs.
    * It executes the job there, reading the Parquet files and computing the aggregates, and returns only the small result.
    * Storage (Unity Catalog Volumes and Delta tables)

* **Spark**
    * Distributed data processing engine.
    * It splits a dataset into paritions, spreads the work across many machines and combines the results.

* **JupyterLab**
    * Used for writing code and exploring data.
 
## Where each tool is used
| Tool | Purpose |
|---|---|
| Databricks UI | Run notebooks, browse Catalog, monitor jobs, commit/pull in the Git folder |
| Local terminal | Git, Databricks CLI, venv, running scripts |
| Local venv (`.venv`) | Python 3.12 plus `databricks-connect==19.*` and JupyterLab, isolated from system Python |
| Databricks Connect | Runs local Spark code on serverless against Unity Catalog data |
| Jupyter (local) | Exploration and development using the Connect session |
| Git | Sync between laptop, GitHub, and the workspace Git folder |

    
**Benefits**
* Scale: the taxi trip dataset is large enough to cause pandas on my machine run out of memory
* parquet-friendly: spark reads only the columns and row groups it needs, which makes code checks run fast
* databricks connect + serverless: the code runs locally but I dont need to manage it 

#### Architecture (confirmed so far)
- **Medallion architecture:** raw files in a Unity Catalog Volume, then Bronze, Silver, and Gold Delta tables.
- Ingestion is fully automated from the TLC CDN into a Unity Catalog Volume (no local downloads).
- Tooling, orchestration, testing, and CI/CD choices: *to be defined in the next phase.*

#### Not yet in place
- Asset Bundles (`databricks.yml`) and scheduled jobs
- GitHub Actions CI and pytest suite
- dbt and DuckDB validation
- Decision on notebook format in the repo (`.py` source vs `.ipynb`)

## Workflow


#### Start of every session
```bash
cd ~/Desktop/PROJECTS/NYCTrips
source .venv/bin/activate        # prompt shows (.venv)
git pull                         # always pull before editing
jupyter lab                      # or: python <script>.py
```
- In Jupyter, select kernel **NYCTrips (.venv)**.
- The CLI and Connect read the profile from the `DATABRICKS_CONFIG_PROFILE` environment variable (set in `~/.zshrc`). Never hardcode it or commit it.


#### What runs where
- **Local:** development, exploration, unit tests (pytest), Git operations.
- **Workspace / Jobs:** scheduled and production runs (via Asset Bundles once set up).
- Local Connect sessions use the same serverless quota as the workspace. Free Edition shuts compute down for the rest of the day if the quota is exceeded.


#### One-time setup (done)
- GitHub repo, fine-grained PAT (Contents: read/write; add Workflows when CI is introduced)
- Workspace Git folder linked to the repo
- Databricks CLI installed and authenticated
- Python 3.12 venv with `databricks-connect==19.*`, `jupyterlab`, `ipykernel`
- Jupyter kernel registered as `nyctrips`



***

## Backfill runbook (Jan 2024 to latest)

Run in the Databricks workspace. No code edits are needed: `START` defaults to 2024-01 and `END_MONTH` to the current month. Each notebook handles at most 9 files per run (3 months), and `ingestion_log` records progress, so every run resumes where the last one stopped.

**One round (repeat until done)**
1. Run `01_ingest_raw` (Run all). Check the `Counter` line.
2. Run `02_bronze_load` (Run all). It loads what 01 landed.
3. Run `03_silver_build` (Run all). It builds what 02 loaded.

Always run 01, then 02, then 03. A full backfill is about 10 to 11 rounds.

**Reading the output**
| Output | Meaning |
|---|---|
| `download` / `loaded` / `built` | Work done this run |
| `deferred` | Cap reached, more work remains: run another round |
| `skip` / `adopt` | Already landed (01 only), nothing to do |
| `unpublished` | Not published by TLC yet: fine for recent months |
| `error`, or the notebook stops on an assertion | A slice failed: see "If something fails" |

**Done when** a full round shows no `download` or `deferred` in 01 and an empty `Counter()` in 02 and 03. Confirm with this cell (empty result = fully caught up):

```python
# Backfill status: list dataset-months that landed but are not loaded, or loaded but not built in Silver (empty = caught up)
spark.sql("""
    SELECT dataset, month,
           max(event_ts) FILTER (WHERE event = 'landed')        AS landed,
           max(event_ts) FILTER (WHERE event = 'loaded')        AS loaded,
           max(event_ts) FILTER (WHERE event = 'silver_loaded') AS silver
    FROM workspace.bronze.ingestion_log
    GROUP BY dataset, month
    HAVING loaded IS NULL OR loaded < landed OR silver IS NULL OR silver < loaded
    ORDER BY month, dataset
""").show()
```

**If something fails**
- Find the failing slice (newest first):
```python
# Show the 10 most recent error events from the ingestion log
spark.table("workspace.bronze.ingestion_log").filter("event = 'error'").orderBy("event_ts", ascending=False).show(10, truncate=False)
```
- Fix the cause, then rerun the same notebook. Only unfinished slices run again.
- If compute shuts down (Free Edition quota), stop and resume the next day. Nothing is lost.

**After the backfill**
```python
# Silver rows per month and dataset (valid vs quarantined): look for gaps or sudden jumps
silver.slice_summary(spark).show(200)
```
```python
# HVFHV operator mix per month at airports: do Juno or Via ever appear?
from pyspark.sql import functions as F
(spark.table("workspace.silver.airport_trips").filter("source_dataset = 'fhvhv'")
    .groupBy("source_month", "operator").count().orderBy("source_month", "operator").show(200))
```

