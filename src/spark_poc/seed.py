from __future__ import annotations

from pathlib import Path
from shutil import copy2

from spark_poc.settings import LocalSynapseSettings


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def sample_raw_csv_path(dataset_name: str = "customers") -> Path:
    return project_root() / "sample_data" / "raw" / f"{dataset_name}.csv"


def seed_raw_csv(settings: LocalSynapseSettings, dataset_name: str = "customers") -> Path:
    source_path = sample_raw_csv_path(dataset_name)
    target_dir = settings.container_path(settings.raw_container) / dataset_name
    target_dir.mkdir(parents=True, exist_ok=True)
    target_path = target_dir / source_path.name
    copy2(source_path, target_path)
    return target_path
