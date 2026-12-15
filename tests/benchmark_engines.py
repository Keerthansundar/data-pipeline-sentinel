"""Subprocess-isolated benchmark comparing PySpark, Pandas, and DuckDB across dataset scales.

Usage (inside airflow-scheduler container or local env):
    python -m tests.benchmark_engines --smoke
    python -m tests.benchmark_engines --sizes 100000 1000000 10000000 30000000
"""

from __future__ import annotations

import argparse
import csv
import importlib.util
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from pipeline.config import get_data_base_dir
from simulator.generate_history import generate_history


def _get_peak_rss_mb() -> float:
    """Return peak RSS in MiB for the current process."""
    try:
        import resource

        return round(float(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) / 1024.0, 2)
    except Exception:
        return 0.0


def run_pandas_pipeline(csv_path: Path, out_dir: Path) -> dict[str, Any]:
    """Run Bronze -> Silver -> Gold aggregation in pure Pandas."""
    import pandas as pd

    t0 = time.perf_counter()
    df = pd.read_csv(csv_path, dtype=str)
    rows_in = len(df)

    parsed_dates = pd.to_datetime(df["order_date"], format="%Y-%m-%d", errors="coerce")
    amt_num = pd.to_numeric(df["amount"], errors="coerce")

    bad_mask = (
        df["order_id"].isna()
        | df["order_id"].astype(str).str.strip().isin(["", "None", "nan"])
        | df["customer_id"].isna()
        | df["customer_id"].astype(str).str.strip().isin(["", "None", "nan"])
        | amt_num.isna()
        | (amt_num < 0)
        | parsed_dates.isna()
    )

    q_df = df[bad_mask]
    s_df = df[~bad_mask].drop_duplicates(subset=["order_id"]).copy()
    s_df["amount"] = pd.to_numeric(s_df["amount"], errors="coerce").fillna(0.0)

    daily = s_df.groupby("order_date", as_index=False).agg(
        total_revenue=("amount", "sum"),
        order_count=("order_id", "count"),
    )
    by_channel = s_df.groupby("channel", as_index=False).agg(
        channel_revenue=("amount", "sum"),
        order_count=("order_id", "count"),
    )
    daily.to_parquet(out_dir / "pandas_daily.parquet", index=False)
    by_channel.to_parquet(out_dir / "pandas_channel.parquet", index=False)

    elapsed = round(time.perf_counter() - t0, 3)
    return {
        "status": "OK",
        "wall_sec": elapsed,
        "rows_per_sec": int(rows_in / elapsed) if elapsed > 0 else 0,
        "peak_rss_mb": _get_peak_rss_mb(),
        "silver_rows": len(s_df),
        "quarantine_rows": len(q_df),
        "total_revenue": round(float(daily["total_revenue"].sum()), 2) if not daily.empty else 0.0,
    }


def run_duckdb_pipeline(csv_path: Path, out_dir: Path) -> dict[str, Any]:
    """Run Bronze -> Silver -> Gold aggregation in DuckDB SQL."""
    import duckdb

    t0 = time.perf_counter()
    con = duckdb.connect(database=":memory:")
    con.execute(
        f"""
        CREATE TEMP TABLE bronze AS
        SELECT * FROM read_csv_auto('{csv_path.as_posix()}', all_varchar=true, header=true);
        """
    )
    con.execute(
        """
        CREATE TEMP TABLE classified AS
        SELECT
            order_id,
            customer_id,
            try_strptime(trim(order_date), '%Y-%m-%d') AS parsed_date,
            try_cast(amount AS DOUBLE) AS amt_num,
            status,
            channel,
            CASE
                WHEN order_id IS NULL OR trim(order_id) IN ('', 'None', 'nan') THEN 'null_order'
                WHEN customer_id IS NULL OR trim(customer_id) IN ('', 'None', 'nan') THEN 'null_cust'
                WHEN try_cast(amount AS DOUBLE) < 0 THEN 'neg_amt'
                WHEN try_cast(amount AS DOUBLE) IS NULL THEN 'bad_amt'
                WHEN try_strptime(trim(order_date), '%Y-%m-%d') IS NULL THEN 'bad_date'
                ELSE NULL
            END AS q_reason
        FROM bronze;
        """
    )
    q_cnt = int(
        con.execute("SELECT COUNT(*) FROM classified WHERE q_reason IS NOT NULL;").fetchone()[0]
    )
    con.execute(
        """
        CREATE TEMP TABLE silver AS
        SELECT DISTINCT ON (order_id)
            order_id, customer_id, strftime(parsed_date, '%Y-%m-%d') AS order_date,
            amt_num AS amount, status, channel
        FROM classified
        WHERE q_reason IS NULL;
        """
    )
    s_cnt, rev = con.execute("SELECT COUNT(*), COALESCE(SUM(amount), 0.0) FROM silver;").fetchone()
    con.execute(
        f"""
        COPY (
            SELECT order_date, ROUND(SUM(amount), 2) AS total_revenue, COUNT(*) AS order_count
            FROM silver GROUP BY order_date
        ) TO '{(out_dir / "duckdb_daily.parquet").as_posix()}' (FORMAT PARQUET);
        """
    )
    con.execute(
        f"""
        COPY (
            SELECT channel, ROUND(SUM(amount), 2) AS channel_revenue, COUNT(*) AS order_count
            FROM silver GROUP BY channel
        ) TO '{(out_dir / "duckdb_channel.parquet").as_posix()}' (FORMAT PARQUET);
        """
    )
    elapsed = round(time.perf_counter() - t0, 3)
    rows_in = int(s_cnt) + q_cnt
    con.close()
    return {
        "status": "OK",
        "wall_sec": elapsed,
        "rows_per_sec": int(rows_in / elapsed) if elapsed > 0 else 0,
        "peak_rss_mb": _get_peak_rss_mb(),
        "silver_rows": int(s_cnt),
        "quarantine_rows": q_cnt,
        "total_revenue": round(float(rev), 2),
    }


def run_pyspark_pipeline(csv_path: Path, out_dir: Path) -> dict[str, Any]:
    """Run Bronze -> Silver -> Gold aggregation in native PySpark + Delta."""
    from pyspark.sql.functions import coalesce, col, count, lit, to_date, trim
    from pyspark.sql.functions import round as spark_round
    from pyspark.sql.functions import sum as spark_sum

    from pipeline.spark_session import get_spark_session

    t0 = time.perf_counter()
    spark = get_spark_session("EngineBenchmark")
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .load(str(csv_path))
    )

    amt_num = col("amount").cast("double")
    parsed_date = to_date(trim(col("order_date")), "yyyy-MM-dd")
    bad_cond = (
        col("order_id").isNull()
        | trim(col("order_id")).isin("", "None", "nan")
        | col("customer_id").isNull()
        | trim(col("customer_id")).isin("", "None", "nan")
        | amt_num.isNull()
        | (amt_num < 0)
        | parsed_date.isNull()
    )

    classified = df.withColumn("_is_bad", bad_cond).cache()
    q_cnt = int(classified.filter(col("_is_bad")).count())
    s_df = (
        classified.filter(~col("_is_bad"))
        .dropDuplicates(["order_id"])
        .withColumn("amount", coalesce(amt_num, lit(0.0)))
        .cache()
    )
    s_cnt = int(s_df.count())

    daily = s_df.groupBy("order_date").agg(
        spark_round(spark_sum("amount"), 2).alias("total_revenue"),
        count("order_id").alias("order_count"),
    )
    by_channel = s_df.groupBy("channel").agg(
        spark_round(spark_sum("amount"), 2).alias("channel_revenue"),
        count("order_id").alias("order_count"),
    )
    daily.write.format("delta").mode("overwrite").save(str(out_dir / "spark_daily"))
    by_channel.write.format("delta").mode("overwrite").save(str(out_dir / "spark_channel"))
    rev_row = daily.agg(spark_sum("total_revenue")).first()
    total_rev = float(rev_row[0] or 0.0) if rev_row else 0.0

    s_df.unpersist()
    classified.unpersist()

    elapsed = round(time.perf_counter() - t0, 3)
    rows_in = s_cnt + q_cnt
    return {
        "status": "OK",
        "wall_sec": elapsed,
        "rows_per_sec": int(rows_in / elapsed) if elapsed > 0 else 0,
        "peak_rss_mb": _get_peak_rss_mb(),
        "silver_rows": s_cnt,
        "quarantine_rows": q_cnt,
        "total_revenue": round(total_rev, 2),
    }


def _ensure_pylibs_on_path() -> None:
    """Include persistent DATA_BASE_DIR/pylibs (if present) on sys.path for optional packages like duckdb."""
    pylibs_dir = get_data_base_dir() / "pylibs"
    if pylibs_dir.is_dir() and str(pylibs_dir) not in sys.path:
        sys.path.insert(0, str(pylibs_dir))


def _run_worker(engine: str, csv_path: Path, out_dir: Path) -> None:
    """Execute one engine inside an isolated subprocess and print a JSON result line."""
    _ensure_pylibs_on_path()
    try:
        if engine == "pandas":
            res = run_pandas_pipeline(csv_path, out_dir)
        elif engine == "duckdb":
            if importlib.util.find_spec("duckdb") is None:
                res = {"status": "SKIPPED (duckdb not installed)"}
            else:
                res = run_duckdb_pipeline(csv_path, out_dir)
        elif engine == "pyspark":
            res = run_pyspark_pipeline(csv_path, out_dir)
        else:
            res = {"status": f"ERROR: unknown engine {engine}"}
    except MemoryError:
        res = {"status": "OOM (MemoryError)", "peak_rss_mb": _get_peak_rss_mb()}
    except Exception as exc:
        res = {"status": f"ERROR: {str(exc)[:180]}", "peak_rss_mb": _get_peak_rss_mb()}

    print(f"BENCH_RESULT:{json.dumps(res)}", flush=True)


def run_benchmark(
    sizes: list[int],
    engines: list[str],
    output_csv: Path | None = None,
) -> list[dict[str, Any]]:
    """Generate test CSVs per scale and benchmark each engine in isolated subprocesses."""
    if output_csv is None:
        output_csv = get_data_base_dir() / "benchmark" / "engine_benchmark.csv"
    output_csv.parent.mkdir(parents=True, exist_ok=True)

    fieldnames = [
        "engine",
        "rows",
        "csv_mb",
        "status",
        "wall_sec",
        "rows_per_sec",
        "peak_rss_mb",
        "silver_rows",
        "quarantine_rows",
        "total_revenue",
    ]
    rows_out: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory(prefix="sentinel_bench_") as tmp:
        tmp_path = Path(tmp)
        for n_rows in sizes:
            gen_dir = tmp_path / f"input_{n_rows}"
            generate_history(
                days=1, orders_per_day=n_rows, seed=42, start_date="2026-10-01", target_dir=gen_dir
            )
            csv_path = gen_dir / "orders_2026-10-01.csv"
            csv_mb = round(csv_path.stat().st_size / (1024 * 1024), 2)

            for engine in engines:
                eng_out = tmp_path / f"out_{engine}_{n_rows}"
                eng_out.mkdir(parents=True, exist_ok=True)
                proc = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "tests.benchmark_engines",
                        "--worker",
                        "--engine",
                        engine,
                        "--csv-path",
                        str(csv_path),
                        "--out-dir",
                        str(eng_out),
                    ],
                    capture_output=True,
                    text=True,
                )

                parsed: dict[str, Any] | None = None
                for line in proc.stdout.splitlines():
                    if line.startswith("BENCH_RESULT:"):
                        parsed = json.loads(line.removeprefix("BENCH_RESULT:"))
                        break

                if parsed is None:
                    if proc.returncode in (-9, 137):
                        parsed = {"status": "OOM (SIGKILL 137)"}
                    else:
                        err = (proc.stderr or proc.stdout or f"rc={proc.returncode}").strip()[-180:]
                        parsed = {"status": f"CRASH (rc={proc.returncode}): {err}"}

                record = {
                    "engine": engine,
                    "rows": n_rows,
                    "csv_mb": csv_mb,
                    "status": parsed.get("status", "UNKNOWN"),
                    "wall_sec": parsed.get("wall_sec", ""),
                    "rows_per_sec": parsed.get("rows_per_sec", ""),
                    "peak_rss_mb": parsed.get("peak_rss_mb", ""),
                    "silver_rows": parsed.get("silver_rows", ""),
                    "quarantine_rows": parsed.get("quarantine_rows", ""),
                    "total_revenue": parsed.get("total_revenue", ""),
                }
                rows_out.append(record)
                print(
                    f"[{engine:<7}] rows={n_rows:<10} csv={csv_mb:<7}MB "
                    f"status={record['status']} time={record['wall_sec']}s rss={record['peak_rss_mb']}MB",
                    flush=True,
                )

    with open(output_csv, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows_out)
    print(f"Benchmark results written to {output_csv}", flush=True)
    return rows_out


def main() -> None:
    """CLI entrypoint supporting orchestrator mode and isolated --worker mode."""
    parser = argparse.ArgumentParser(description="Benchmark PySpark vs Pandas vs DuckDB")
    parser.add_argument(
        "--sizes", type=int, nargs="+", default=[100_000, 1_000_000, 10_000_000, 30_000_000]
    )
    parser.add_argument("--engines", nargs="+", default=["pandas", "duckdb", "pyspark"])
    parser.add_argument(
        "--smoke", action="store_true", help="Run tiny smoke benchmark (1000 and 10000 rows)"
    )
    parser.add_argument("--output", type=Path, default=None)
    parser.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--engine", default="", help=argparse.SUPPRESS)
    parser.add_argument("--csv-path", type=Path, default=None, help=argparse.SUPPRESS)
    parser.add_argument("--out-dir", type=Path, default=None, help=argparse.SUPPRESS)
    args = parser.parse_args()

    if args.worker:
        if not args.csv_path or not args.out_dir:
            raise SystemExit("--worker requires --csv-path and --out-dir")
        _run_worker(args.engine, args.csv_path, args.out_dir)
        return

    sizes = [1_000, 10_000] if args.smoke else args.sizes
    run_benchmark(sizes=sizes, engines=args.engines, output_csv=args.output)


if __name__ == "__main__":
    main()
