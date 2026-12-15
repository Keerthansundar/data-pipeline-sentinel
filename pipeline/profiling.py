"""Dataset column and value profiling."""

from typing import Any

from pipeline.config import get_data_base_dir
from pipeline.logging_config import get_logger
from pipeline.observability import record_column_profile
from pipeline.spark_session import get_spark_session

logger = get_logger(__name__)


def _profile_pandas(batch_date: str, pdf: Any) -> dict[str, Any]:
    """Compute column profiles from an in-memory Pandas DataFrame (unit tests/small batches)."""
    active_cols = [c for c in pdf.columns if not c.startswith("_")]
    total_rows = len(pdf)

    if total_rows == 0:
        logger.warning("No rows found in Bronze orders for batch %s", batch_date)
        return {"batch_date": batch_date, "profiles": {}}

    profiles = {}
    for col_name in active_cols:
        series = pdf[col_name]
        null_count = int(series.isna().sum() + (series == "").sum())
        null_rate = float(null_count / total_rows)
        distinct_count = int(series.nunique(dropna=True))

        patterns: dict[str, Any] = {}
        ambiguous_share = 0.0

        if col_name == "order_date":
            non_null_dates = [
                str(v)
                for v in series
                if v is not None and str(v).strip() != "" and str(v) != "None"
            ]
            slash_dates = [d for d in non_null_dates if "/" in d]
            iso_dates = [d for d in non_null_dates if "-" in d]
            patterns["iso_format_count"] = len(iso_dates)
            patterns["slash_format_count"] = len(slash_dates)

            ambiguous_slash_count = 0
            if slash_dates:
                for d in slash_dates:
                    parts = d.split("/")
                    if len(parts) == 3:
                        try:
                            p1, p2 = int(parts[0]), int(parts[1])
                            if p1 <= 12 and p2 <= 12:
                                ambiguous_slash_count += 1
                        except ValueError:
                            pass
                ambiguous_share = float(ambiguous_slash_count / len(slash_dates))
            patterns["ambiguous_slash_count"] = ambiguous_slash_count

        profiles[col_name] = {
            "total_rows": total_rows,
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct_count,
            "patterns": patterns,
            "ambiguous_day_month_share": ambiguous_share,
        }

        record_column_profile(
            batch_date=batch_date,
            table_name="bronze.orders",
            column_name=col_name,
            total_rows=total_rows,
            null_count=null_count,
            null_rate=null_rate,
            distinct_count=distinct_count,
            patterns=patterns,
            ambiguous_day_month_share=ambiguous_share,
        )

    return {"batch_date": batch_date, "profiles": profiles}


def profile_batch(
    batch_date: str,
    pdf: Any | None = None,
    spark_df: Any | None = None,
) -> dict[str, Any]:
    """Compute column profile metrics including ambiguous_day_month_share in single-pass Spark.

    Args:
        batch_date: Target batch date YYYY-MM-DD.
        pdf: Optional pre-loaded Pandas DataFrame (for small tests).
        spark_df: Optional pre-loaded PySpark DataFrame (avoids Delta re-read).

    Returns:
        Summary dictionary of profiled columns and metrics.
    """
    logger.info("Starting column profiling for batch_date=%s", batch_date)

    if pdf is not None:
        return _profile_pandas(batch_date, pdf)

    from pyspark.sql.functions import (
        approx_count_distinct,
        col,
        count,
        regexp_extract,
        trim,
        when,
    )
    from pyspark.sql.functions import (
        sum as spark_sum,
    )

    if spark_df is None:
        spark = get_spark_session("Profiling")
        bronze_orders_path = get_data_base_dir() / "bronze" / "orders"
        if not bronze_orders_path.exists():
            logger.warning(
                "Bronze orders table not found at %s for profiling",
                bronze_orders_path,
            )
            return {"batch_date": batch_date, "profiles": {}}

        spark_df = (
            spark.read.format("delta")
            .load(str(bronze_orders_path))
            .filter(col("_batch_date") == batch_date)
        )

    active_cols = [c for c in spark_df.columns if not c.startswith("_")]
    agg_exprs = [count("*").alias("__total_rows")]
    for c in active_cols:
        c_str = trim(col(c).cast("string"))
        agg_exprs.append(
            spark_sum(when(col(c).isNull() | (c_str == ""), 1).otherwise(0)).alias(f"__null_{c}")
        )
        agg_exprs.append(approx_count_distinct(col(c)).alias(f"__dist_{c}"))

    if "order_date" in active_cols:
        od_str = trim(col("order_date").cast("string"))
        non_null_od = col("order_date").isNotNull() & ~od_str.isin("", "None")
        p1 = regexp_extract(od_str, r"^(\d+)/(\d+)/([^/]+)$", 1).cast("int")
        p2 = regexp_extract(od_str, r"^(\d+)/(\d+)/([^/]+)$", 2).cast("int")
        agg_exprs.extend(
            [
                spark_sum(when(non_null_od & od_str.contains("-"), 1).otherwise(0)).alias(
                    "__od_iso"
                ),
                spark_sum(when(non_null_od & od_str.contains("/"), 1).otherwise(0)).alias(
                    "__od_slash"
                ),
                spark_sum(
                    when(
                        non_null_od
                        & od_str.contains("/")
                        & p1.isNotNull()
                        & p2.isNotNull()
                        & (p1 <= 12)
                        & (p2 <= 12),
                        1,
                    ).otherwise(0)
                ).alias("__od_ambig"),
            ]
        )

    stats = spark_df.agg(*agg_exprs).collect()[0]
    total_rows = int(stats["__total_rows"] or 0)
    if total_rows == 0:
        logger.warning("No rows found in Bronze orders for batch %s", batch_date)
        return {"batch_date": batch_date, "profiles": {}}

    profiles: dict[str, Any] = {}
    for col_name in active_cols:
        null_count = int(stats[f"__null_{col_name}"] or 0)
        null_rate = float(null_count / total_rows)
        distinct_count = int(stats[f"__dist_{col_name}"] or 0)

        patterns: dict[str, Any] = {}
        ambiguous_share = 0.0
        if col_name == "order_date":
            iso_cnt = int(stats["__od_iso"] or 0)
            slash_cnt = int(stats["__od_slash"] or 0)
            ambig_cnt = int(stats["__od_ambig"] or 0)
            patterns["iso_format_count"] = iso_cnt
            patterns["slash_format_count"] = slash_cnt
            patterns["ambiguous_slash_count"] = ambig_cnt
            if slash_cnt > 0:
                ambiguous_share = float(ambig_cnt / slash_cnt)

        profiles[col_name] = {
            "total_rows": total_rows,
            "null_count": null_count,
            "null_rate": null_rate,
            "distinct_count": distinct_count,
            "patterns": patterns,
            "ambiguous_day_month_share": ambiguous_share,
        }

        record_column_profile(
            batch_date=batch_date,
            table_name="bronze.orders",
            column_name=col_name,
            total_rows=total_rows,
            null_count=null_count,
            null_rate=null_rate,
            distinct_count=distinct_count,
            patterns=patterns,
            ambiguous_day_month_share=ambiguous_share,
        )

    logger.info(
        "Completed column profiling for batch=%s, total_rows=%d, date_ambiguous_share=%.4f",
        batch_date,
        total_rows,
        profiles.get("order_date", {}).get("ambiguous_day_month_share", 0.0),
    )
    return {"batch_date": batch_date, "profiles": profiles}
