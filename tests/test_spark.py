from __future__ import annotations

from datetime import datetime, timezone

from spark_poc.settings import LocalSparkSettings, LocalSynapseSettings
from spark_poc.workspace import bootstrap_local_synapse


def test_bootstrap_local_synapse_smoke(tmp_path) -> None:
    settings = LocalSynapseSettings(
        root_dir=str(tmp_path / "synapse"),
        spark=LocalSparkSettings(
            warehouse_dir=str(tmp_path / "spark" / "warehouse"),
            metastore_dir=str(tmp_path / "spark" / "metastore"),
        ),
    )
    workspace = bootstrap_local_synapse(settings)
    spark = workspace.spark
    try:
        rows = spark.createDataFrame([(1, "alpha"), (2, "beta")], ["id", "value"]).collect()
        spark.sql("CREATE TABLE IF NOT EXISTS sample_values AS SELECT 1 AS id")
        output_path = workspace.write_parquet(
            spark.createDataFrame([(1, "alpha")], ["id", "value"]),
            settings.curated_container,
            "sample_values",
        )
    finally:
        spark.stop()

    assert [row["value"] for row in rows] == ["alpha", "beta"]
    assert output_path.exists()
    assert settings.container_path(settings.curated_container).exists()
    assert settings.database_path().exists()


def test_snapshot_parquet_supports_as_of_reads(tmp_path) -> None:
    settings = LocalSynapseSettings(
        root_dir=str(tmp_path / "synapse"),
        spark=LocalSparkSettings(
            warehouse_dir=str(tmp_path / "spark" / "warehouse"),
            metastore_dir=str(tmp_path / "spark" / "metastore"),
        ),
    )
    workspace = bootstrap_local_synapse(settings)
    spark = workspace.spark
    try:
        snapshot_one = datetime(2026, 3, 18, 0, 0, tzinfo=timezone.utc).isoformat()
        snapshot_two = datetime(2026, 3, 19, 0, 0, tzinfo=timezone.utc).isoformat()

        first_df = spark.createDataFrame(
            [(1, "Alice", 1200), (2, "Bob", 300)],
            ["customer_id", "customer_name", "monthly_revenue"],
        )
        second_df = spark.createDataFrame(
            [(1, "Alice", 1500), (2, "Bob", 300)],
            ["customer_id", "customer_name", "monthly_revenue"],
        )

        workspace.write_snapshot_parquet(
            first_df,
            settings.curated_container,
            "customers_snapshot",
            key_columns=["customer_id"],
            snapshot_at_utc=snapshot_one,
        )
        workspace.write_snapshot_parquet(
            second_df,
            settings.curated_container,
            "customers_snapshot",
            key_columns=["customer_id"],
            snapshot_at_utc=snapshot_two,
        )

        as_of_first = workspace.read_snapshot_as_of(
            settings.curated_container,
            "customers_snapshot",
            snapshot_one,
        ).orderBy("customer_id")
        as_of_second = workspace.read_snapshot_as_of(
            settings.curated_container,
            "customers_snapshot",
            snapshot_two,
        ).orderBy("customer_id")
        as_of_first_rows = as_of_first.collect()
        as_of_second_rows = as_of_second.collect()
    finally:
        spark.stop()

    assert [row["monthly_revenue"] for row in as_of_first_rows] == [1200, 300]
    assert [row["monthly_revenue"] for row in as_of_second_rows] == [1500, 300]
