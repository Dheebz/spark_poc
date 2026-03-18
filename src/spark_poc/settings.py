from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class LocalSparkSettings:
    app_name: str = "spark-poc-local"
    master: str = "local[*]"
    warehouse_dir: str = "var/spark/warehouse"
    metastore_dir: str = "var/spark/metastore"
    catalog_name: str = "spark_catalog"

    def warehouse_path(self) -> Path:
        return Path(self.warehouse_dir).resolve()

    def metastore_path(self) -> Path:
        return Path(self.metastore_dir).resolve()


@dataclass(frozen=True)
class LocalSynapseSettings:
    workspace_name: str = "local-synapse-dev"
    root_dir: str = "var/synapse"
    raw_container: str = "raw"
    curated_container: str = "curated"
    serving_container: str = "serving"
    default_database: str = "workspace"
    spark: LocalSparkSettings = LocalSparkSettings()

    def root_path(self) -> Path:
        return Path(self.root_dir).resolve()

    def lakehouse_path(self) -> Path:
        return self.root_path() / "lakehouse"

    def container_path(self, container: str) -> Path:
        return self.lakehouse_path() / container

    def databases_path(self) -> Path:
        return self.root_path() / "databases"

    def database_path(self) -> Path:
        return self.databases_path() / self.default_database


DEFAULT_SPARK_SETTINGS = LocalSparkSettings()
DEFAULT_SETTINGS = LocalSynapseSettings()
