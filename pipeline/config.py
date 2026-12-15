"""Pipeline configuration loader."""

import os
from pathlib import Path
from typing import Any

import yaml


def get_project_root() -> Path:
    """Return the repository root directory."""
    return Path(__file__).resolve().parent.parent


def get_data_base_dir() -> Path:
    """Return the base data directory (configurable via DATA_BASE_DIR env var)."""
    override = os.getenv("DATA_BASE_DIR")
    if override:
        return Path(override)
    return get_project_root() / "data"


def get_spark_config() -> dict[str, str]:
    """Return Spark tuning parameters sourced from environment variables."""
    return {
        "master": os.getenv("SPARK_MASTER", "local[4]"),
        "driver_memory": os.getenv("SPARK_DRIVER_MEMORY", "2g"),
        "executor_memory": os.getenv("SPARK_EXECUTOR_MEMORY", "2g"),
        "shuffle_partitions": os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"),
        "default_parallelism": os.getenv("SPARK_DEFAULT_PARALLELISM", "4"),
        "max_partition_bytes": os.getenv("SPARK_MAX_PARTITION_BYTES", "134217728"),
    }


def load_yaml_config(relative_path: str) -> dict[str, Any]:
    """Load a YAML configuration file relative to the project root.

    Args:
        relative_path: Path string relative to root, e.g. 'config/silver_rules.yml'.

    Returns:
        Parsed configuration dictionary.
    """
    path = get_project_root() / relative_path
    if not path.exists():
        return {}
    with open(path, encoding="utf-8") as f:
        return yaml.safe_load(f) or {}


DEMO_MODE: bool = os.getenv("DEMO_MODE", "true").lower() == "true"
PR_MODE: str = os.getenv("PR_MODE", "dry_run").lower()
AGENT_ENABLED: bool = os.getenv("AGENT_ENABLED", "true").lower() == "true"
OPENAI_MODEL: str = os.getenv("OPENAI_MODEL", "gpt-4o")
