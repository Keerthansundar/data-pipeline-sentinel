"""Silver layer cleaning, aliasing, and quarantine partitioning."""

from datetime import UTC, datetime
from typing import Any

from pipeline.config import get_data_base_dir, load_yaml_config
from pipeline.errors import FormatDriftError, MissingColumnError
from pipeline.logging_config import get_logger
from pipeline.observability import record_pipeline_run
from pipeline.profiling import profile_batch
from pipeline.spark_session import get_spark_session

logger = get_logger(__name__)

_STRPTIME_TO_SPARK = (
    ("%Y", "yyyy"),
    ("%y", "yy"),
    ("%m", "MM"),
    ("%d", "dd"),
    ("%H", "HH"),
    ("%M", "mm"),
    ("%S", "ss"),
)


def strptime_to_spark_format(fmt: str) -> str:
    """Convert Python strptime date format string to Spark DateTimeFormatter pattern."""
    out = fmt
    for py_tok, spark_tok in _STRPTIME_TO_SPARK:
        out = out.replace(py_tok, spark_tok)
    return out


def transform_silver(
    batch_date: str,
    dag_run_id: str = "manual",
    task_id: str = "silver_transform",
    rules_file_path: str = "config/silver_rules.yml",
) -> dict[str, Any]:
    """Transform Bronze data to Silver in native PySpark applying silver_rules.yml.

    Args:
        batch_date: Batch date string in YYYY-MM-DD format.
        dag_run_id: DagRun ID for observability tracking.
        task_id: Task name.
        rules_file_path: Relative path to silver rules YAML.

    Returns:
        Summary dict containing rows in, rows out, rows quarantined, and duration.
    """
    start_time = datetime.now(UTC)
    data_dir = get_data_base_dir()
    bronze_dir = data_dir / "bronze"
    silver_dir = data_dir / "silver"
    quarantine_dir = data_dir / "quarantine"

    logger.info(
        "Starting Silver transform: batch_date=%s, rules_file=%s",
        batch_date,
        rules_file_path,
    )

    rules = load_yaml_config(rules_file_path)
    orders_rules = rules.get("orders", {})
    required_cols = orders_rules.get("required_columns", [])
    aliases = orders_rules.get("column_aliases", {})
    accepted_formats = orders_rules.get("date_formats", {}).get("order_date", ["%Y-%m-%d"])
    max_unparseable_ratio = float(orders_rules.get("max_unparseable_ratio", 0.01))

    from pyspark.sql.functions import (
        coalesce,
        col,
        count,
        date_format,
        lit,
        to_date,
        trim,
        when,
    )
    from pyspark.sql.functions import (
        sum as spark_sum,
    )

    spark = get_spark_session("SilverTransform")
    bronze_orders_path = bronze_dir / "orders"
    bronze_cust_path = bronze_dir / "customers"

    if not bronze_orders_path.exists():
        raise FileNotFoundError(f"Bronze orders Delta table missing at {bronze_orders_path}")

    orders_df = (
        spark.read.format("delta")
        .load(str(bronze_orders_path))
        .filter(col("_batch_date") == batch_date)
    ).cache()

    # 1. Single-pass row count and populated column detection (no toPandas)
    data_cols = [c for c in orders_df.columns if not c.startswith("_")]
    count_exprs = [count("*").alias("__rows_in")] + [
        spark_sum(
            when(
                col(c).isNotNull() & ~trim(col(c).cast("string")).isin("", "None", "nan"),
                1,
            ).otherwise(0)
        ).alias(f"__nn_{c}")
        for c in data_cols
    ]
    counts_row = orders_df.agg(*count_exprs).collect()[0]
    rows_in = int(counts_row["__rows_in"] or 0)
    populated_cols = [c for c in data_cols if int(counts_row[f"__nn_{c}"] or 0) > 0]

    # Check required columns and apply aliases
    for req_col in required_cols:
        is_missing = (req_col not in orders_df.columns) or (req_col not in populated_cols)
        if is_missing:
            col_aliases = aliases.get(req_col, [])
            mapped = False
            for alias in col_aliases:
                if alias in orders_df.columns and alias in populated_cols:
                    logger.info("Applying column alias: %s -> %s", alias, req_col)
                    orders_df = orders_df.withColumn(req_col, col(alias))
                    mapped = True
                    break
            if not mapped:
                orders_df.unpersist()
                msg = f"Missing required column '{req_col}'; found columns: {populated_cols}"
                logger.error(msg)
                record_pipeline_run(
                    dag_run_id,
                    task_id,
                    batch_date,
                    "FAILED",
                    rows_in=rows_in,
                    error_type="MissingColumnError",
                    error_message=msg,
                    started_at=start_time,
                )
                raise MissingColumnError(missing_column=req_col, available_columns=populated_cols)

    # 2. Native PySpark date parsing and format drift check
    date_str_col = trim(col("order_date").cast("string"))
    valid_input_date = col("order_date").isNotNull() & ~date_str_col.isin("", "None", "nan")
    spark_formats = [strptime_to_spark_format(fmt) for fmt in accepted_formats]
    parsed_date_col = coalesce(
        *[when(valid_input_date, to_date(date_str_col, s_fmt)) for s_fmt in spark_formats]
    )

    unparseable_cond = parsed_date_col.isNull()
    unparseable_count = int(
        orders_df.agg(spark_sum(when(unparseable_cond, 1).otherwise(0))).collect()[0][0] or 0
    )
    unparseable_ratio = float(unparseable_count / rows_in) if rows_in > 0 else 0.0

    logger.info(
        "Date parsing results for column 'order_date': total=%d, unparseable=%d (%.2f%%), accepted_formats=%s",
        rows_in,
        unparseable_count,
        unparseable_ratio * 100,
        accepted_formats,
    )

    if unparseable_ratio > max_unparseable_ratio:
        sample_rows = (
            orders_df.filter(unparseable_cond & valid_input_date)
            .select(date_str_col.alias("bad_val"))
            .distinct()
            .limit(5)
            .collect()
        )
        bad_samples = [str(r["bad_val"]) for r in sample_rows]
        orders_df.unpersist()
        msg = (
            f"unparseable date ratio {unparseable_ratio:.2%} exceeds max {max_unparseable_ratio:.2%} "
            f"(column=order_date, accepted_formats={accepted_formats}, sample_bad_values={bad_samples})"
        )
        logger.error(msg)
        record_pipeline_run(
            dag_run_id,
            task_id,
            batch_date,
            "FAILED",
            rows_in=rows_in,
            error_type="FormatDriftError",
            error_message=msg,
            started_at=start_time,
        )
        raise FormatDriftError(
            column="order_date",
            unparseable_ratio=unparseable_ratio,
            threshold=max_unparseable_ratio,
            accepted_formats=accepted_formats,
            sample_bad_values=bad_samples,
            message=msg,
        )

    # 3. Native PySpark Quarantine Classification (high priority overwrites low)
    amt_str = trim(col("amount").cast("string"))
    amt_num = col("amount").cast("double")
    amt_invalid = col("amount").isNotNull() & ~amt_str.isin("", "None", "nan") & amt_num.isNull()

    null_cust = col("customer_id").isNull() | trim(col("customer_id").cast("string")).isin(
        "", "None", "nan"
    )
    null_order = col("order_id").isNull() | trim(col("order_id").cast("string")).isin(
        "", "None", "nan"
    )

    reason_col = (
        when(null_order, lit("null_key:order_id"))
        .when(null_cust, lit("null_key:customer_id"))
        .when(amt_num < 0, lit("negative_amount"))
        .when(amt_invalid, lit("invalid_amount_format"))
        .when(unparseable_cond, lit("unparseable_date"))
        .otherwise(lit(None).cast("string"))
    )

    classified_df = (
        orders_df.withColumn("_quarantine_reason", reason_col)
        .withColumn("_parsed_order_date", date_format(parsed_date_col, "yyyy-MM-dd"))
        .cache()
    )

    # 4. Save Quarantine Delta table (partitioned by _batch_date, clear stale rows if 0)
    quarantine_orders_path = quarantine_dir / "orders"
    q_df = classified_df.filter(col("_quarantine_reason").isNotNull()).select(
        col("order_id").cast("string").alias("order_id"),
        col("customer_id").cast("string").alias("customer_id"),
        col("order_date").cast("string").alias("order_date"),
        col("amount").cast("string").alias("amount"),
        col("status").cast("string").alias("status"),
        col("channel").cast("string").alias("channel"),
        col("_batch_date").cast("string").alias("_batch_date"),
        col("_quarantine_reason").cast("string").alias("_quarantine_reason"),
    )
    rows_quarantined = int(q_df.count())

    if rows_quarantined > 0:
        quarantine_orders_path.mkdir(parents=True, exist_ok=True)
        q_df.write.format("delta").mode("overwrite").partitionBy("_batch_date").option(
            "replaceWhere", f"_batch_date = '{batch_date}'"
        ).save(str(quarantine_orders_path))
    elif (quarantine_orders_path / "_delta_log").exists():
        from delta.tables import DeltaTable

        DeltaTable.forPath(spark, str(quarantine_orders_path)).delete(
            f"_batch_date = '{batch_date}'"
        )

    # 5. Deduplicate & Save Silver Orders Delta table
    silver_orders_path = silver_dir / "orders"
    silver_orders_path.mkdir(parents=True, exist_ok=True)
    s_df = (
        classified_df.filter(col("_quarantine_reason").isNull())
        .dropDuplicates(["order_id"])
        .select(
            col("order_id").cast("string").alias("order_id"),
            col("customer_id").cast("string").alias("customer_id"),
            col("_parsed_order_date").cast("string").alias("order_date"),
            coalesce(col("amount").cast("double"), lit(0.0)).alias("amount"),
            col("status").cast("string").alias("status"),
            col("channel").cast("string").alias("channel"),
            col("_batch_date").cast("string").alias("_batch_date"),
        )
        .cache()
    )
    rows_out = int(s_df.count())
    s_df.write.format("delta").mode("overwrite").partitionBy("_batch_date").option(
        "replaceWhere", f"_batch_date = '{batch_date}'"
    ).save(str(silver_orders_path))
    s_df.unpersist()

    # 6. Transform and Save Customers Silver (PII Masking)
    if bronze_cust_path.exists():
        cust_df = (
            spark.read.format("delta")
            .load(str(bronze_cust_path))
            .filter(col("_batch_date") == batch_date)
        )
        masked_cust_df = cust_df.withColumn(
            "email",
            when(col("email").isNotNull(), lit("[REDACTED_PII]")).otherwise(None),
        ).dropDuplicates(["customer_id"])

        silver_cust_path = silver_dir / "customers"
        silver_cust_path.mkdir(parents=True, exist_ok=True)
        masked_cust_df.write.format("delta").mode("overwrite").partitionBy("_batch_date").option(
            "replaceWhere", f"_batch_date = '{batch_date}'"
        ).save(str(silver_cust_path))

    # 7. Compute Column Profiles natively in Spark using cached Bronze DF
    profile_batch(batch_date, spark_df=orders_df)
    classified_df.unpersist()
    orders_df.unpersist()

    end_time = datetime.now(UTC)
    duration_s = (end_time - start_time).total_seconds()

    logger.info(
        "Silver transform completed: batch=%s, rows_in=%d, rows_out=%d, rows_quarantined=%d, duration=%.2fs",
        batch_date,
        rows_in,
        rows_out,
        rows_quarantined,
        duration_s,
    )

    record_pipeline_run(
        dag_run_id=dag_run_id,
        task_id=task_id,
        batch_date=batch_date,
        status="SUCCESS",
        rows_in=rows_in,
        rows_out=rows_out,
        rows_quarantined=rows_quarantined,
        started_at=start_time,
        ended_at=end_time,
    )

    return {
        "batch_date": batch_date,
        "rows_in": rows_in,
        "rows_out": rows_out,
        "rows_quarantined": rows_quarantined,
        "duration_seconds": duration_s,
    }
