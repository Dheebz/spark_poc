from __future__ import annotations

from spark_poc.seed import seed_raw_csv
from spark_poc.settings import DEFAULT_SETTINGS
from spark_poc.workspace import bootstrap_local_synapse


def main() -> None:
    workspace = bootstrap_local_synapse(DEFAULT_SETTINGS)
    try:
        seeded_path = seed_raw_csv(DEFAULT_SETTINGS)
        print(f"seeded_raw_csv={seeded_path}")
        print(f"default_database={workspace.spark.catalog.currentDatabase()}")
    finally:
        workspace.spark.stop()


if __name__ == "__main__":
    main()
