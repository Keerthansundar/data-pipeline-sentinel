"""Generate chunked synthetic historical data (scales from 5k to 33M+ rows/day)."""

from __future__ import annotations

import argparse
import json
import os
import random
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

from pipeline.config import get_data_base_dir
from pipeline.logging_config import get_logger
from simulator.failures import FailureMode

logger = get_logger(__name__)

_STATUSES = np.array(["placed", "shipped", "cancelled", "returned"])
_STATUS_WEIGHTS = np.array([0.60, 0.25, 0.10, 0.05])
_CHANNELS = np.array(["web", "mobile", "store", "partner"])


def _build_orders_chunk(
    rng: np.random.Generator,
    date_str: str,
    date_compact: str,
    start_idx: int,
    count: int,
    customer_ids: np.ndarray,
    mode: FailureMode,
    duplicate_rate: float,
) -> pd.DataFrame:
    """Build one vectorized chunk of order rows with realistic noise and optional failure injection."""
    order_nums = np.arange(start_idx, start_idx + count, dtype=np.int64)
    if duplicate_rate > 0.0 and count > 1:
        dup_mask = rng.random(count) < duplicate_rate
        dup_targets = rng.integers(1, max(2, start_idx + count), size=count)
        order_nums = np.where(dup_mask, dup_targets, order_nums)

    width = 8 if (start_idx + count) >= 100_000 else 5
    order_ids = [f"ORD-{date_compact}-{n:0{width}d}" for n in order_nums]

    cust_idx = rng.integers(0, len(customer_ids), size=count)
    cust_vals = customer_ids[cust_idx].astype(object)

    amounts = np.round(rng.uniform(10.0, 500.0, size=count), 2)
    statuses = rng.choice(_STATUSES, size=count, p=_STATUS_WEIGHTS)
    channels = rng.choice(_CHANNELS, size=count)

    # Inject ~0.5% natural quarantine noise (~0.25% null customer_id, ~0.25% negative amount)
    noise_roll = rng.random(count)
    null_cust_mask = noise_roll < 0.0025
    neg_amt_mask = (noise_roll >= 0.0025) & (noise_roll < 0.0050)
    cust_vals[null_cust_mask] = ""
    if neg_amt_mask.any():
        amounts[neg_amt_mask] = -np.round(rng.uniform(5.0, 50.0, size=int(neg_amt_mask.sum())), 2)

    order_dates = np.full(count, date_str, dtype=object)
    amount_strs = np.char.mod("%.2f", amounts).astype(object)

    # Optional failure injection during generation
    if mode == FailureMode.DATE_FORMAT:
        year, month, _ = date_str.split("-")
        drift_mask = rng.random(count) < 0.05
        if drift_mask.any():
            days = rng.integers(13, 29, size=int(drift_mask.sum()))
            order_dates[drift_mask] = [f"{d:02d}/{month}/{year}" for d in days]
    elif mode == FailureMode.AMBIGUOUS_DATE:
        year, month, _ = date_str.split("-")
        m_int = min(12, int(month))
        drift_mask = rng.random(count) < 0.05
        if drift_mask.any():
            days = rng.integers(1, 13, size=int(drift_mask.sum()))
            order_dates[drift_mask] = [f"{d:02d}/{m_int:02d}/{year}" for d in days]
    elif mode == FailureMode.NULL_SPIKE:
        null_amt_mask = rng.random(count) < 0.30
        amount_strs[null_amt_mask] = ""

    data: dict[str, object] = {
        "order_id": order_ids,
        "customer_id": cust_vals,
        "order_date": order_dates,
    }
    amt_col_name = "total_amount" if mode == FailureMode.COLUMN_RENAME else "amount"
    data[amt_col_name] = amount_strs
    data["status"] = statuses
    data["channel"] = channels
    return pd.DataFrame(data)


def generate_history(
    days: int = 30,
    orders_per_day: int | None = None,
    seed: int = 42,
    start_date: str = "2026-10-01",
    target_dir: Path | None = None,
    failure_mode: FailureMode | str = FailureMode.NONE,
    duplicate_rate: float = 0.0,
    missing_day_rate: float = 0.0,
    output_format: str = "csv",
    chunk_size: int = 250_000,
) -> None:
    """Generate chunked historical orders and customer files with bounded driver memory.

    Args:
        days: Number of days of history to create.
        orders_per_day: Number of daily order rows (default from ORDERS_PER_DAY or 5000).
        seed: Random seed for reproducibility.
        start_date: Starting batch date in YYYY-MM-DD format.
        target_dir: Output directory (defaults to DATA_BASE_DIR/source_archive).
        failure_mode: Optional failure mode injected inline while writing.
        duplicate_rate: Fraction of rows with duplicate order_id values (0.0-1.0).
        missing_day_rate: Fraction of days skipped (missing vendor delivery simulation).
        output_format: Output format for orders ('csv' or 'parquet').
        chunk_size: Rows per in-memory generation chunk (keeps RAM bounded).
    """
    if target_dir is None:
        target_dir = get_data_base_dir() / "source_archive"
    target_dir.mkdir(parents=True, exist_ok=True)

    mode = FailureMode(failure_mode) if isinstance(failure_mode, str) else failure_mode
    random.seed(seed)
    Faker.seed(seed)
    fake = Faker()
    np_rng = np.random.default_rng(seed)

    if orders_per_day is None:
        env_orders = os.getenv("ORDERS_PER_DAY")
        orders_per_day = int(env_orders) if env_orders and env_orders.isdigit() else 5000

    logger.info(
        "Starting synthetic data generation: days=%d, orders_per_day=%d, seed=%d, start_date=%s, format=%s, chunk_size=%d",
        days,
        orders_per_day,
        seed,
        start_date,
        output_format,
        chunk_size,
    )

    customer_pool_size = 1500
    customers = []
    segments = ["Consumer", "Corporate", "Small Business"]
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").date()

    for idx in range(1, customer_pool_size + 1):
        cust_id = f"CUST-{idx:05d}"
        signup = start_dt - timedelta(days=random.randint(10, 365))
        customers.append(
            {
                "customer_id": cust_id,
                "name": fake.name(),
                "email": fake.email(),
                "city": fake.city(),
                "segment": random.choice(segments),
                "signup_date": signup.strftime("%Y-%m-%d"),
            }
        )
    customer_ids_arr = np.array([c["customer_id"] for c in customers], dtype=object)

    total_orders_generated = 0
    for day_idx in range(days):
        current_date: date = start_dt + timedelta(days=day_idx)
        date_str = current_date.strftime("%Y-%m-%d")
        date_compact = current_date.strftime("%Y%m%d")

        if missing_day_rate > 0.0 and random.random() < missing_day_rate:
            logger.info(
                "Skipping batch date %s (missing_day_rate=%.2f)", date_str, missing_day_rate
            )
            continue

        # A. Write customers_<date>.json (JSON Lines)
        cust_file = target_dir / f"customers_{date_str}.json"
        daily_cust_sample = random.sample(customers, min(len(customers), random.randint(250, 400)))
        with open(cust_file, "w", encoding="utf-8") as f:
            for cust in daily_cust_sample:
                f.write(json.dumps(cust) + "\n")

        # B. Write orders_<date>.csv (or .parquet) in chunks
        if output_format == "parquet":
            orders_file = target_dir / f"orders_{date_str}.parquet"
            if orders_file.exists():
                orders_file.unlink()
            chunks = []
            for offset in range(0, orders_per_day, chunk_size):
                cur_n = min(chunk_size, orders_per_day - offset)
                chunks.append(
                    _build_orders_chunk(
                        np_rng,
                        date_str,
                        date_compact,
                        offset + 1,
                        cur_n,
                        customer_ids_arr,
                        mode,
                        duplicate_rate,
                    )
                )
            pd.concat(chunks, ignore_index=True).to_parquet(orders_file, index=False)
        else:
            orders_file = target_dir / f"orders_{date_str}.csv"
            if orders_file.exists():
                orders_file.unlink()
            for offset in range(0, orders_per_day, chunk_size):
                cur_n = min(chunk_size, orders_per_day - offset)
                chunk_df = _build_orders_chunk(
                    np_rng,
                    date_str,
                    date_compact,
                    offset + 1,
                    cur_n,
                    customer_ids_arr,
                    mode,
                    duplicate_rate,
                )
                chunk_df.to_csv(
                    orders_file,
                    mode="w" if offset == 0 else "a",
                    header=(offset == 0),
                    index=False,
                    lineterminator="\n",
                )

        total_orders_generated += orders_per_day

    logger.info(
        "Successfully generated %d days of data in %s (total_orders=%d)",
        days,
        target_dir,
        total_orders_generated,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate scalable synthetic data history")
    parser.add_argument("--days", type=int, default=30)
    parser.add_argument("--orders-per-day", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start-date", type=str, default="2026-10-01")
    parser.add_argument(
        "--failure-mode",
        type=str,
        default="none",
        choices=[m.value for m in FailureMode],
    )
    parser.add_argument("--duplicate-rate", type=float, default=0.0)
    parser.add_argument("--missing-day-rate", type=float, default=0.0)
    parser.add_argument("--format", dest="output_format", default="csv", choices=["csv", "parquet"])
    parser.add_argument("--chunk-size", type=int, default=250_000)
    args = parser.parse_args()
    generate_history(
        days=args.days,
        orders_per_day=args.orders_per_day,
        seed=args.seed,
        start_date=args.start_date,
        failure_mode=args.failure_mode,
        duplicate_rate=args.duplicate_rate,
        missing_day_rate=args.missing_day_rate,
        output_format=args.output_format,
        chunk_size=args.chunk_size,
    )
