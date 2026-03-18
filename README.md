# spark_poc

Template repo for building a local, virtualised Azure Synapse-style Spark workspace on a workstation.

Start with the usage guide:

## What this sets up

- `mise` manages the local toolchain for Python 3.10 and Java 11.
- `pyspark` runs a local Spark session with warehouse and metastore state kept inside the repo.
- `spark_poc.workspace.bootstrap_local_synapse()` creates a local workspace shape with repo-local lakehouse-style folders and a default Spark database.
- `ruff` handles formatting and linting.
- `ty` handles static type checking.
- `pytest` runs a smoke test against the workspace bootstrap.

This is not a full Synapse emulator. It gives you a predictable local Spark environment that is close enough for most ETL and transformation development before deploying to Synapse.

## Quick start

```bash
mise install
mise run install
mise run spark-smoke
```

`mise run install` uses `uv sync --extra dev`, so the repo boots into a local `.venv` without needing `pip` pre-seeded in the environment.

## Main entrypoints

```bash
mise run lab
mise run spark-smoke
```

For the full setup, command reference, workflow, and customization guide, read [docs/USAGE.md](/./spark_poc/docs/USAGE.md).

## Notebook workflow

After setup, launch JupyterLab:

```bash
mise run lab
```

Then open [notebooks/01_synapse_style_starter.ipynb](/./spark_poc/notebooks/01_synapse_style_starter.ipynb). The notebook is structured to resemble a Synapse Spark notebook, but it writes data locally under repo-managed paths.

## Project layout

```text
docs/
  USAGE.md          How to use the template
src/spark_poc/
  settings.py        Local Spark and workspace configuration
  spark.py           Spark session factory
  workspace.py       Synapse-style local workspace bootstrap/helper
  smoke.py           Simple entrypoint for manual verification
notebooks/
  01_synapse_style_starter.ipynb
tests/
  test_spark.py      Smoke test for local workspace bootstrap
```

## Notes

- The Spark helper uses `local[*]` and stores Derby metastore files in the repo directory so nothing leaks into your global environment.
- `LocalSynapseSettings` is the template seam for per-project customisation such as workspace name, local storage roots, and database naming.
- If you need Synapse-specific libraries later, add them to `pyproject.toml` and keep the session and workspace helpers as the single place where local-vs-cloud behavior diverges.
