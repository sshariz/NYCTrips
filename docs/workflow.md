# Local Workflow

## Mental model
- **GitHub is the source of truth.** The workspace Git folder and the local repo are both clones of it.
- **Data lives only in Databricks** (Unity Catalog Volumes and Delta tables). Nothing is downloaded to the laptop.
- **Spark always runs on Databricks serverless**, whether started from the workspace or from the laptop (via Databricks Connect).

## Where each tool is used
| Tool | Purpose |
|---|---|
| Databricks UI | Run notebooks, browse Catalog, monitor jobs, commit/pull in the Git folder |
| Local terminal | Git, Databricks CLI, venv, running scripts |
| Local venv (`.venv`) | Python 3.12 plus `databricks-connect==19.*` and JupyterLab, isolated from system Python |
| Databricks Connect | Runs local Spark code on serverless against Unity Catalog data |
| Jupyter (local) | Exploration and development using the Connect session |
| Git | Sync between laptop, GitHub, and the workspace Git folder |

## Start of every session
```bash
cd ~/Desktop/PROJECTS/NYCTrips
source .venv/bin/activate        # prompt shows (.venv)
git pull                         # always pull before editing
jupyter lab                      # or: python <script>.py
```
- In Jupyter, select kernel **NYCTrips (.venv)**.
- Notebook starts with:
```python
from databricks.connect import DatabricksSession
spark = DatabricksSession.builder.serverless().getOrCreate()
```
- The CLI and Connect read the profile from the `DATABRICKS_CONFIG_PROFILE` environment variable (set in `~/.zshrc`). Never hardcode it or commit it.

## Daily loop
1. **Pull** in whichever place you're about to edit (`git pull` locally, or Pull in the workspace Git dialog).
2. Edit and run code (local Jupyter/IDE, or workspace notebook).
3. **Commit and push** from that same place.
4. Pull in the other place before touching anything there.

Rule: one place edits at a time. Always push before switching.

## What runs where
- **Local:** development, exploration, unit tests (pytest), Git operations.
- **Workspace / Jobs:** scheduled and production runs (via Asset Bundles once set up).
- Local Connect sessions use the same serverless quota as the workspace. Free Edition shuts compute down for the rest of the day if the quota is exceeded.

## One-time setup (done)
- GitHub repo, fine-grained PAT (Contents: read/write; add Workflows when CI is introduced)
- Workspace Git folder linked to the repo
- Databricks CLI installed and authenticated
- Python 3.12 venv with `databricks-connect==19.*`, `jupyterlab`, `ipykernel`
- Jupyter kernel registered as `nyctrips`

## Gotchas
- `ModuleNotFoundError: databricks` means the wrong Python is running. Activate the venv, and check that the kernel is NYCTrips (.venv).
- Check `sys.executable` ends in `.venv/bin/python` if in doubt.
- Do not commit tokens, `.venv/`, or scratch files.
- macOS may prompt for local network access when running Connect. It still works if denied.

## Not yet in place
- Asset Bundles (`databricks.yml`) and scheduled jobs
- GitHub Actions CI and pytest suite
- dbt and DuckDB validation
- Decision on notebook format in the repo (`.py` source vs `.ipynb`)