"""PySpark session factory configured for local Delta Lake operation."""

from pyspark.sql import SparkSession

from pipeline.config import get_spark_config

_SPARK_INSTANCE: SparkSession | None = None


def get_spark_session(app_name: str = "PipelineSentinel") -> SparkSession:
    """Create or return a shared PySpark session with Delta Lake support.

    Settings (master, driver/executor memory, shuffle partitions, parallelism) are
    read from environment variables via ``pipeline.config.get_spark_config()``.

    Returns:
        Configured SparkSession with Delta Lake catalog and AQE enabled.
    """
    global _SPARK_INSTANCE
    if _SPARK_INSTANCE is not None:
        try:
            if not _SPARK_INSTANCE.sparkContext._jsc.sc().isStopped():
                return _SPARK_INSTANCE
        except Exception:
            _SPARK_INSTANCE = None

    cfg = get_spark_config()
    builder = SparkSession.builder.appName(app_name)
    if cfg["master"].lower() != "external":
        builder = builder.master(cfg["master"])

    builder = (
        builder.config("spark.driver.memory", cfg["driver_memory"])
        .config("spark.executor.memory", cfg["executor_memory"])
        .config("spark.sql.shuffle.partitions", cfg["shuffle_partitions"])
        .config("spark.default.parallelism", cfg["default_parallelism"])
        .config("spark.sql.files.maxPartitionBytes", cfg["max_partition_bytes"])
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.databricks.delta.replaceWhere.dataSkipping", "true")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    _SPARK_INSTANCE = builder.getOrCreate()
    return _SPARK_INSTANCE
