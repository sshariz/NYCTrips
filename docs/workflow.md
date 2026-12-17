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







