from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from spark_poc.settings import LocalSynapseSettings
from spark_poc.spark import build_spark_session


@dataclass(frozen=True)
class LocalSynapseWorkspace:
    settings: LocalSynapseSettings
    spark: SparkSession

    def path_for(self, zone: str, *parts: str) -> Path:
        base = self.settings.container_path(zone)
        return base.joinpath(*parts)

    def table_name(self, name: str) -> str:
        return f"{self.settings.default_database}.{name}"

    def write_parquet(self, df: DataFrame, zone: str, *parts: str, mode: str = "overwrite") -> Path:
        target_path = self.path_for(zone, *parts)
        target_path.parent.mkdir(parents=True, exist_ok=True)
        df.write.mode(mode).parquet(str(target_path))
        return target_path


def bootstrap_local_synapse(settings: LocalSynapseSettings) -> LocalSynapseWorkspace:
    spark = build_spark_session(settings.spark)

    for path in (
        settings.root_path(),
        settings.lakehouse_path(),
        settings.container_path(settings.raw_container),
        settings.container_path(settings.curated_container),
        settings.container_path(settings.serving_container),
        settings.databases_path(),
        settings.database_path(),
    ):
        path.mkdir(parents=True, exist_ok=True)

    spark.sql(
        f"""
        CREATE DATABASE IF NOT EXISTS {settings.default_database}
        LOCATION '{settings.database_path().as_posix()}'
        """
    )
    spark.catalog.setCurrentDatabase(settings.default_database)

    return LocalSynapseWorkspace(settings=settings, spark=spark)
