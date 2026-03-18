from __future__ import annotations

from spark_poc.settings import DEFAULT_SETTINGS
from spark_poc.workspace import bootstrap_local_synapse


def main() -> None:
    workspace = bootstrap_local_synapse(DEFAULT_SETTINGS)
    spark = workspace.spark
    try:
        df = spark.createDataFrame(
            [(1, "alice", "active"), (2, "bob", "inactive")],
            ["customer_id", "customer_name", "status"],
        )
        active_customers = df.where("status = 'active'")
        output_path = workspace.write_parquet(
            active_customers, DEFAULT_SETTINGS.curated_container, "smoke"
        )

        active_customers.show()
        print(f"default_database={spark.catalog.currentDatabase()}")
        print(f"curated_output={output_path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
