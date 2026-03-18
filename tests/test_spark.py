from __future__ import annotations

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
