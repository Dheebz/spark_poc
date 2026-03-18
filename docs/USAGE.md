# Using The Local Synapse Template

This repo is a local development template for Spark workloads that will eventually run in Azure Synapse.

It does not emulate Synapse end to end. It gives you a repeatable local Spark workspace with:

- a local Spark session
- a repo-local metastore and warehouse
- a lakehouse-style folder layout
- a default Spark database for table-oriented development
- a notebook path that resembles a Synapse notebook workflow

## What You Get

When you bootstrap the workspace, the template creates these local paths:

```text
var/
  spark/
    warehouse/
    metastore/
  synapse/
    lakehouse/
      raw/
      curated/
      serving/
    databases/
      workspace/
```

Those directories act as the local stand-ins for storage accounts, curated zones, and managed-table storage.

## Prerequisites

You need these tools available locally:

- `mise`
- a working JDK 11 runtime
- Python 3.10

The repo already declares the exact versions through `mise.toml`, so in normal use you should not install those manually.

## First-Time Setup

From the repo root:

```bash
mise install
mise run install
```

What those commands do:

- `mise install` installs the pinned toolchain versions
- `mise run install` creates `.venv` and installs Python dependencies with `uv`
- all `mise run ...` commands in this repo assume you are in this repo root

## Day-To-Day Commands

Use these from the repo root:

```bash
mise run lab
mise run spark-smoke
mise run seed-raw
mise run format
mise run lint
mise run typecheck
mise run test
mise run check
mise run clean-data
mise run clean
mise run reset
mise run teardown
```

What each one is for:

- `mise run lab` starts JupyterLab for notebook work
- `mise run spark-smoke` boots the local workspace and writes a small parquet output
- `mise run seed-raw` copies the tracked sample CSV into the local lakehouse `raw` zone
- `mise run format` formats Python code with Ruff
- `mise run lint` runs Ruff lint checks
- `mise run typecheck` runs `ty`
- `mise run test` runs `pytest`
- `mise run check` runs lint, type checks, and tests together
- `mise run clean-data` removes generated Spark workspace data under `var/`
- `mise run clean` removes generated workspace data, Python caches, and local build artifacts
- `mise run reset` clears generated state and rebuilds the local workspace with a smoke run
- `mise run teardown` removes generated state plus `.venv` so the repo is close to a fresh clone again

## Core Usage Pattern

Most code in this template should start by bootstrapping the local workspace:

```python
from spark_poc.settings import DEFAULT_SETTINGS
from spark_poc.workspace import bootstrap_local_synapse

workspace = bootstrap_local_synapse(DEFAULT_SETTINGS)
spark = workspace.spark
```

That gives you:

- `spark`, a ready-to-use local `SparkSession`
- `workspace.path_for(zone, *parts)`, a consistent way to build local storage paths
- `workspace.table_name(name)`, a consistent way to refer to tables in the default database
- `workspace.write_parquet(...)`, a convenience method for writing data into one of the local lakehouse zones
- `workspace.write_snapshot_parquet(...)`, a parquet-only snapshot writer that preserves prior versions
- `workspace.read_snapshot_as_of(...)`, a helper for reconstructing a dataset at a UTC point in time
- `workspace.ensure_parquet_table(...)`, a helper that creates a parquet-backed table once and then refreshes it

## Snapshot Model

This template uses native parquet for snapshot-aware datasets.

That means:

- snapshots are stored as parquet files, not Delta/Iceberg tables
- changed rows get a new version with `effective_from_utc`
- superseded rows get `effective_to_utc`
- unchanged rows are left as-is
- parquet-backed tables are refreshed in place instead of being dropped and recreated
- as-of reads filter the parquet history using those metadata columns

This is enough to answer questions like "what did this dataset look like on date N?" without introducing a heavier table format.

## Sample Dataset

The repo includes a tracked 10-row CSV at [sample_data/raw/customers.csv](/Users/dheebz/Workspace/spark_poc/sample_data/raw/customers.csv).

To materialize that into the local lakehouse `raw` zone, run:

```bash
mise run seed-raw
```

That writes the file to:

```text
var/synapse/lakehouse/raw/customers/customers.csv
```

This gives the notebook and any sample jobs a stable starting dataset that can progress through `raw`, `curated`, and `serving`.

## Reading And Writing Data

### File-oriented workflow

Use this when your Synapse jobs mostly read and write files:

```python
from spark_poc.settings import DEFAULT_SETTINGS
from spark_poc.workspace import bootstrap_local_synapse

workspace = bootstrap_local_synapse(DEFAULT_SETTINGS)
spark = workspace.spark

input_path = workspace.path_for("raw", "customers", "customers.csv")
output_path = workspace.write_parquet(
    spark.read.option("header", True).option("inferSchema", True).csv(str(input_path)),
    "curated",
    "customers_curated",
)

print(output_path)
spark.stop()
```

### Table-oriented workflow

Use this when you want your local development loop to look closer to SQL or managed-table usage:

```python
from spark_poc.settings import DEFAULT_SETTINGS
from spark_poc.workspace import bootstrap_local_synapse

workspace = bootstrap_local_synapse(DEFAULT_SETTINGS)
spark = workspace.spark

df = spark.createDataFrame([(1, "alice")], ["id", "name"])
df.write.mode("overwrite").saveAsTable(workspace.table_name("customers_curated"))

result = spark.table(workspace.table_name("customers_curated"))
result.show()

spark.stop()
```

## Notebook Workflow

Start JupyterLab:

```bash
mise run lab
```

Then open [01_synapse_style_starter.ipynb](/Users/dheebz/Workspace/spark_poc/notebooks/01_synapse_style_starter.ipynb).

The intended notebook structure is:

1. parameters and run metadata
2. workspace bootstrap
3. seed the tracked sample CSV into `raw`
4. read source data from `raw`
5. transform and write `curated`
6. aggregate and publish `serving`
7. explicit `spark.stop()` at the end

This gives you a local analogue of the usual Synapse notebook flow where `spark` is the central runtime object and data is staged across storage zones. The notebook writes snapshot-aware parquet datasets for `curated` and `serving`, then reads them back `as of` the current UTC run timestamp.

## Customising The Template

The main extension point is `LocalSynapseSettings`.

Example:

```python
from spark_poc.settings import LocalSparkSettings, LocalSynapseSettings
from spark_poc.workspace import bootstrap_local_synapse

settings = LocalSynapseSettings(
    workspace_name="customer-analytics",
    root_dir="var/customer-analytics",
    default_database="analytics",
    spark=LocalSparkSettings(
        app_name="customer-analytics-local",
        warehouse_dir="var/customer-analytics/spark/warehouse",
        metastore_dir="var/customer-analytics/spark/metastore",
    ),
)

workspace = bootstrap_local_synapse(settings)
```

You will typically customise:

- `workspace_name`
- `root_dir`
- `default_database`
- Spark app name
- Spark warehouse and metastore locations

## Recommended Project Conventions

If you use this repo as a template for other teams, keep these conventions stable:

- `raw` is append-only landing data
- `curated` is cleaned and modeled data
- `serving` is reporting- or application-facing output
- all local storage paths should be constructed through the workspace helper
- all table names should be built through `workspace.table_name(...)`
- the only place that should differ between local and cloud runtime wiring is the bootstrap/configuration layer

That keeps notebook and job logic portable.

## What This Template Does Not Do

This template does not currently emulate:

- Synapse pipelines
- linked services
- ADLS authentication
- Spark pool management
- serverless SQL
- Synapse workspace publishing
- permission models

If you need those later, treat this repo as the local execution layer, not as a full platform emulator.

## Troubleshooting

### Spark fails to start

Check:

- Java 11 is installed through `mise`
- you ran `mise install`
- you ran `mise run install`
- you are starting commands from the repo root
- `mise tasks` shows the repo tasks you expect

### Tables or files go to unexpected locations

Check your `LocalSynapseSettings` values, especially:

- `root_dir`
- `default_database`
- `spark.warehouse_dir`
- `spark.metastore_dir`

### You want cloud parity later

Do not spread environment-specific path logic throughout notebooks and jobs.

Keep local-vs-cloud differences behind:

- `LocalSynapseSettings`
- `build_spark_session(...)`
- `bootstrap_local_synapse(...)`

That is the seam that should eventually swap from local paths to real Synapse storage and catalog wiring.
