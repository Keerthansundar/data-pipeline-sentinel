"""Unit tests for scaling utilities, native Spark helpers, backfill, and streaming simulator."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from pipeline.backfill import iter_dates, run_backfill
from pipeline.config import get_data_base_dir, get_spark_config
from pipeline.silver import strptime_to_spark_format
from simulator.failures import FailureMode, stream_failure_to_orders_file
from simulator.generate_history import generate_history


def test_config_env_overrides(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Verify DATA_BASE_DIR and Spark config read from environment variables."""
    monkeypatch.setenv("DATA_BASE_DIR", str(tmp_path))
    monkeypatch.setenv("SPARK_MASTER", "local[*]")
    monkeypatch.setenv("SPARK_DRIVER_MEMORY", "6g")
    monkeypatch.setenv("SPARK_SHUFFLE_PARTITIONS", "32")

    assert get_data_base_dir() == tmp_path
    cfg = get_spark_config()
    assert cfg["master"] == "local[*]"
    assert cfg["driver_memory"] == "6g"
    assert cfg["shuffle_partitions"] == "32"


def test_strptime_to_spark_format() -> None:
    """Verify all whitelisted strptime patterns translate cleanly to Java DateTimeFormatter."""
    assert strptime_to_spark_format("%Y-%m-%d") == "yyyy-MM-dd"
    assert strptime_to_spark_format("%d/%m/%Y") == "dd/MM/yyyy"
    assert strptime_to_spark_format("%m/%d/%Y") == "MM/dd/yyyy"
    assert strptime_to_spark_format("%d-%m-%Y") == "dd-MM-yyyy"
    assert strptime_to_spark_format("%Y/%m/%d") == "yyyy/MM/dd"
    assert strptime_to_spark_format("%d.%m.%Y") == "dd.MM.yyyy"


def test_iter_dates_range_and_validation() -> None:
    """Verify inclusive date range expansion and error on inverted dates."""
    assert iter_dates("2026-10-01", "2026-10-03") == [
        "2026-10-01",
        "2026-10-02",
        "2026-10-03",
    ]
    with pytest.raises(ValueError, match="must be >="):
        iter_dates("2026-10-05", "2026-10-01")


def test_stream_failure_to_orders_file(tmp_path: Path) -> None:
    """Verify streaming failure injection mutates header without full-file buffering."""
    src = tmp_path / "src.csv"
    dst = tmp_path / "dst.csv"
    src.write_text(
        "order_id,customer_id,order_date,amount,status,channel\n"
        "ORD-1,CUST-1,2026-10-01,25.00,placed,web\n",
        encoding="utf-8",
    )
    stream_failure_to_orders_file(src, dst, FailureMode.COLUMN_RENAME)
    lines = dst.read_text(encoding="utf-8").strip().splitlines()
    assert lines[0] == "order_id,customer_id,order_date,total_amount,status,channel"
    assert lines[1] == "ORD-1,CUST-1,2026-10-01,25.00,placed,web"


def test_generate_history_duplicates_and_parquet(tmp_path: Path) -> None:
    """Verify chunked generator supports duplicate_rate and tiny chunk boundary."""
    generate_history(
        days=2,
        orders_per_day=200,
        seed=7,
        start_date="2026-10-01",
        target_dir=tmp_path,
        duplicate_rate=0.25,
        chunk_size=75,
    )
    df1 = pd.read_csv(tmp_path / "orders_2026-10-01.csv", dtype=str)
    assert len(df1) == 200
    assert df1["order_id"].nunique() < 200


def test_run_backfill_mocked(tmp_path: Path) -> None:
    """Verify run_backfill loops dates and writes benchmark CSV cleanly."""
    import sys

    out_csv = tmp_path / "backfill.csv"
    mock_pyspark = MagicMock()
    with (
        patch.dict(
            sys.modules,
            {
                "pyspark": mock_pyspark,
                "pyspark.sql": mock_pyspark.sql,
                "pyspark.sql.functions": mock_pyspark.sql.functions,
            },
        ),
        patch("pipeline.bronze.ingest_bronze", return_value={"orders_rows": 100}),
        patch(
            "pipeline.silver.transform_silver",
            return_value={"rows_out": 99, "rows_quarantined": 1},
        ),
        patch("pipeline.dq.run_dq_checks", return_value={"passed": True}),
        patch("pipeline.gold.build_gold", return_value={"total_revenue": 1234.56}),
    ):
        results = run_backfill("2026-10-01", "2026-10-02", output_csv=out_csv)

    assert len(results) == 2
    assert all(r["status"] == "SUCCESS" for r in results)
    saved = pd.read_csv(out_csv)
    assert len(saved) == 2
    assert list(saved["batch_date"]) == ["2026-10-01", "2026-10-02"]


def test_pandas_benchmark_worker_tiny(tmp_path: Path) -> None:
    """Verify Pandas benchmark pipeline runs cleanly on a tiny generated batch."""
    from tests.benchmark_engines import run_pandas_pipeline

    generate_history(
        days=1, orders_per_day=50, seed=1, start_date="2026-10-01", target_dir=tmp_path
    )
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    res = run_pandas_pipeline(tmp_path / "orders_2026-10-01.csv", out_dir)
    assert res["status"] == "OK"
    assert res["silver_rows"] + res["quarantine_rows"] == 50
