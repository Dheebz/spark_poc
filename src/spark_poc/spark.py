from __future__ import annotations

from pyspark.sql import SparkSession

from spark_poc.settings import LocalSparkSettings


def build_spark_session(settings: LocalSparkSettings) -> SparkSession:
    warehouse_path = settings.warehouse_path()
    metastore_path = settings.metastore_path()

    warehouse_path.mkdir(parents=True, exist_ok=True)
    metastore_path.mkdir(parents=True, exist_ok=True)

    return (
        SparkSession.builder.appName(settings.app_name)
        .master(settings.master)
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.legacy.createHiveTableByDefault", "false")
        .config("spark.sql.warehouse.dir", str(warehouse_path))
        .config(
            "spark.hadoop.javax.jdo.option.ConnectionURL",
            f"jdbc:derby:;databaseName={metastore_path};create=true",
        )
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
