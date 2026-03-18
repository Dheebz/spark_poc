from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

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

    def ensure_parquet_table(
        self,
        zone: str,
        dataset_name: str,
        table_name: str | None = None,
    ) -> str:
        resolved_table_name = self.table_name(table_name or dataset_name)
        target_path = self.path_for(zone, dataset_name)
        self.spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {resolved_table_name}
            USING PARQUET
            LOCATION '{target_path.as_posix()}'
            """
        )
        self.spark.sql(f"REFRESH TABLE {resolved_table_name}")
        return resolved_table_name

    def write_snapshot_parquet(
        self,
        df: DataFrame,
        zone: str,
        dataset_name: str,
        key_columns: Sequence[str],
        snapshot_at_utc: str,
    ) -> Path:
        target_path = self.path_for(zone, dataset_name)
        target_path.mkdir(parents=True, exist_ok=True)

        payload_columns = list(df.columns)
        incoming = self._with_snapshot_metadata(df, payload_columns, snapshot_at_utc)

        if not any(target_path.iterdir()):
            incoming.write.mode("overwrite").parquet(str(target_path))
            return target_path

        existing = self.spark.read.parquet(str(target_path))
        current = existing.where(F.col("is_current"))

        changed_or_new = (
            incoming.alias("incoming")
            .join(
                current.select(*key_columns, "record_hash").alias("current"),
                on=list(key_columns),
                how="left",
            )
            .where(
                F.col("current.record_hash").isNull()
                | (F.col("incoming.record_hash") != F.col("current.record_hash"))
            )
            .select("incoming.*")
        )

        if changed_or_new.rdd.isEmpty():
            return target_path

        changed_keys = changed_or_new.select(*key_columns).distinct()
        historical = existing.join(changed_keys, on=list(key_columns), how="left_anti")
        retired = (
            current.join(changed_keys, on=list(key_columns), how="inner")
            .withColumn("effective_to_utc", F.to_timestamp(F.lit(snapshot_at_utc)))
            .withColumn("is_current", F.lit(False))
        )

        combined = historical.unionByName(retired).unionByName(changed_or_new)
        combined.write.mode("overwrite").parquet(str(target_path))
        return target_path

    def read_snapshot_as_of(self, zone: str, dataset_name: str, as_of_utc: str) -> DataFrame:
        target_path = self.path_for(zone, dataset_name)
        df = self.spark.read.parquet(str(target_path))
        as_of = F.to_timestamp(F.lit(as_of_utc))
        return (
            df.where(F.col("effective_from_utc") <= as_of)
            .where(F.col("effective_to_utc").isNull() | (F.col("effective_to_utc") > as_of))
            .drop("record_hash", "effective_from_utc", "effective_to_utc", "is_current")
        )

    def _with_snapshot_metadata(
        self,
        df: DataFrame,
        payload_columns: Sequence[str],
        snapshot_at_utc: str,
    ) -> DataFrame:
        hash_columns = [
            F.coalesce(F.col(column).cast("string"), F.lit("__null__"))
            for column in payload_columns
        ]
        return (
            df.withColumn("record_hash", F.sha2(F.concat_ws("||", *hash_columns), 256))
            .withColumn("effective_from_utc", F.to_timestamp(F.lit(snapshot_at_utc)))
            .withColumn("effective_to_utc", F.lit(None).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
        )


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
