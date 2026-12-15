"""Date-range backfill runner for the Medallion pipeline with per-day CSV benchmarking."""

from __future__ import annotations

import argparse
import csv
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from pipeline.config import get_data_base_dir
from pipeline.logging_config import get_logger
from simulator.failures import FailureMode
from simulator.publish_batch import publish_batch

logger = get_logger(__name__)


def _peak_rss_mb() -> float:
    """Return process peak RSS in MiB where supported (Linux/macOS), else 0.0."""
    try:
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF)
        # Linux reports KiB; macOS reports bytes
        rss_kb = float(usage.ru_maxrss)
        return round(rss_kb / 1024.0, 2)
    except Exception:
        return 0.0


def iter_dates(start_date: str, end_date: str) -> list[str]:
    """Return inclusive list of YYYY-MM-DD strings from start_date through end_date."""
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").date()
    end_dt = datetime.strptime(end_date, "%Y-%m-%d").date()
    if end_dt < start_dt:
        raise ValueError(f"end_date ({end_date}) must be >= start_date ({start_date})")

    days = (end_dt - start_dt).days + 1
    return [(start_dt + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(days)]


def run_backfill(
    start_date: str,
    end_date: str,
    publish: bool = False,
    failure: str = FailureMode.NONE.value,
    output_csv: Path | None = None,
) -> list[dict[str, Any]]:
    """Execute Bronze -> Silver -> DQ -> Gold across an inclusive date range.

    Args:
        start_date: Inclusive start date (YYYY-MM-DD).
        end_date: Inclusive end date (YYYY-MM-DD).
        publish: If True, publish from source_archive to landing before each batch.
        failure: Failure mode to inject when publish=True.
        output_csv: Path for per-day timing/metric CSV (defaults to DATA_BASE_DIR/benchmark/backfill.csv).

    Returns:
        List of per-batch timing and row metric dictionaries.
    """
    from pipeline.bronze import ingest_bronze
    from pipeline.dq import run_dq_checks
    from pipeline.gold import build_gold
    from pipeline.silver import transform_silver

    dates = iter_dates(start_date, end_date)
    if output_csv is None:
        output_csv = get_data_base_dir() / "benchmark" / "backfill.csv"
    output_csv.parent.mkdir(parents=True, exist_ok=True)

    fieldnames = [
        "batch_date",
        "status",
        "rows_in",
        "rows_out",
        "rows_quarantined",
        "total_revenue",
        "bronze_sec",
        "silver_sec",
        "dq_sec",
        "gold_sec",
        "total_sec",
        "peak_rss_mb",
        "error",
    ]

    results: list[dict[str, Any]] = []
    write_header = not output_csv.exists() or output_csv.stat().st_size == 0

    for batch_date in dates:
        logger.info("Backfill starting batch_date=%s (publish=%s)", batch_date, publish)
        t_start = time.perf_counter()
        row: dict[str, Any] = {
            "batch_date": batch_date,
            "status": "FAILED",
            "rows_in": 0,
            "rows_out": 0,
            "rows_quarantined": 0,
            "total_revenue": 0.0,
            "bronze_sec": 0.0,
            "silver_sec": 0.0,
            "dq_sec": 0.0,
            "gold_sec": 0.0,
            "total_sec": 0.0,
            "peak_rss_mb": 0.0,
            "error": "",
        }
        try:
            if publish:
                publish_batch(batch_date=batch_date, failure=FailureMode(failure))

            tb0 = time.perf_counter()
            b_res = ingest_bronze(batch_date)
            row["bronze_sec"] = round(time.perf_counter() - tb0, 2)

            ts0 = time.perf_counter()
            s_res = transform_silver(batch_date)
            row["silver_sec"] = round(time.perf_counter() - ts0, 2)

            td0 = time.perf_counter()
            run_dq_checks(batch_date)
            row["dq_sec"] = round(time.perf_counter() - td0, 2)

            tg0 = time.perf_counter()
            g_res = build_gold(batch_date)
            row["gold_sec"] = round(time.perf_counter() - tg0, 2)

            row.update(
                {
                    "status": "SUCCESS",
                    "rows_in": int(b_res.get("orders_rows", 0)),
                    "rows_out": int(s_res.get("rows_out", 0)),
                    "rows_quarantined": int(s_res.get("rows_quarantined", 0)),
                    "total_revenue": float(g_res.get("total_revenue", 0.0)),
                }
            )
        except Exception as exc:
            logger.exception("Backfill failed for batch_date=%s: %s", batch_date, exc)
            row["error"] = str(exc)[:300]

        row["total_sec"] = round(time.perf_counter() - t_start, 2)
        row["peak_rss_mb"] = _peak_rss_mb()
        results.append(row)

        with open(output_csv, "a", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if write_header:
                writer.writeheader()
                write_header = False
            writer.writerow(row)

        logger.info(
            "Backfill batch=%s status=%s rows_in=%d rows_out=%d total_sec=%.2fs",
            batch_date,
            row["status"],
            row["rows_in"],
            row["rows_out"],
            row["total_sec"],
        )

    return results


def main() -> None:
    """CLI entrypoint for pipeline backfill."""
    parser = argparse.ArgumentParser(description="Run medallion pipeline across a date range")
    parser.add_argument("--start-date", required=True, help="Start date YYYY-MM-DD")
    parser.add_argument("--end-date", required=True, help="End date YYYY-MM-DD")
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Publish each date from source_archive to landing before processing",
    )
    parser.add_argument(
        "--failure",
        default=FailureMode.NONE.value,
        choices=[m.value for m in FailureMode],
        help="Optional failure mode to inject when --publish is enabled",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Output benchmark CSV path (default: DATA_BASE_DIR/benchmark/backfill.csv)",
    )
    args = parser.parse_args()
    run_backfill(
        start_date=args.start_date,
        end_date=args.end_date,
        publish=args.publish,
        failure=args.failure,
        output_csv=args.output,
    )


if __name__ == "__main__":
    main()
