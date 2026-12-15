"""Failure injection transformations for simulator (in-memory and streaming)."""

import csv
import io
import random
import shutil
from enum import StrEnum
from pathlib import Path


class FailureMode(StrEnum):
    """Allowed failure modes supported by the simulator."""

    NONE = "none"
    TRANSIENT_ERROR = "transient_error"
    MISSING_FILE = "missing_file"
    DATE_FORMAT = "date_format"
    COLUMN_RENAME = "column_rename"
    NULL_SPIKE = "null_spike"
    AMBIGUOUS_DATE = "ambiguous_date"
    AUTH_ERROR = "auth_error"


FAILURE_MODES: list[str] = [m.value for m in FailureMode]


def _transform_row(
    row: dict[str, str],
    mode: FailureMode,
    rng: random.Random,
) -> dict[str, str]:
    """Mutate a single order row in-place according to the active failure mode."""
    order_date = row.get("order_date", "")

    if mode == FailureMode.DATE_FORMAT:
        if rng.random() < 0.05 and "-" in order_date:
            parts = order_date.split("-")
            if len(parts) == 3:
                year, month, _ = parts
                day = rng.randint(13, 28)
                row["order_date"] = f"{day:02d}/{month}/{year}"
    elif mode == FailureMode.AMBIGUOUS_DATE:
        if rng.random() < 0.05 and "-" in order_date:
            parts = order_date.split("-")
            if len(parts) == 3:
                year, month, _ = parts
                m_int = int(month) if int(month) <= 12 else 12
                day = rng.randint(1, 12)
                row["order_date"] = f"{day:02d}/{m_int:02d}/{year}"
    elif mode == FailureMode.NULL_SPIKE:
        if rng.random() < 0.30:
            row["amount"] = ""

    return row


def apply_failure_to_orders(
    csv_content: str,
    failure_mode: FailureMode | str,
    seed: int = 42,
) -> str:
    """Apply failure transformation to orders CSV content string.

    Args:
        csv_content: Raw CSV string of orders.
        failure_mode: The failure mode to inject.
        seed: Random seed for deterministic transformation.

    Returns:
        Transformed CSV content as string.
    """
    mode = FailureMode(failure_mode) if isinstance(failure_mode, str) else failure_mode
    if mode in (FailureMode.NONE, FailureMode.TRANSIENT_ERROR, FailureMode.AUTH_ERROR):
        return csv_content

    in_buf = io.StringIO(csv_content)
    out_buf = io.StringIO()
    stream_failure_csv(in_buf, out_buf, mode, seed=seed)
    return out_buf.getvalue()


def stream_failure_csv(
    in_file: io.TextIOBase,
    out_file: io.TextIOBase,
    mode: FailureMode,
    seed: int = 42,
) -> None:
    """Stream-transform CSV rows from an open text stream to an output stream in O(1) memory."""
    reader = csv.DictReader(in_file)
    fieldnames = list(reader.fieldnames or [])
    rng = random.Random(seed)

    if mode == FailureMode.COLUMN_RENAME:
        new_fieldnames = ["total_amount" if col == "amount" else col for col in fieldnames]
        writer = csv.writer(out_file, lineterminator="\n")
        writer.writerow(new_fieldnames)
        for row in reader:
            writer.writerow([row.get(col, "") for col in fieldnames])
        return

    writer = csv.DictWriter(out_file, fieldnames=fieldnames, lineterminator="\n")
    writer.writeheader()
    for row in reader:
        _transform_row(row, mode, rng)
        writer.writerow(row)


def stream_failure_to_orders_file(
    src_path: Path,
    dest_path: Path,
    failure_mode: FailureMode | str,
    seed: int = 42,
) -> None:
    """Copy or stream-transform an orders CSV file to dest_path without loading it into RAM."""
    mode = FailureMode(failure_mode) if isinstance(failure_mode, str) else failure_mode
    if mode in (FailureMode.NONE, FailureMode.TRANSIENT_ERROR, FailureMode.AUTH_ERROR):
        shutil.copy2(src_path, dest_path)
        return

    with (
        open(src_path, encoding="utf-8", newline="") as fin,
        open(dest_path, "w", encoding="utf-8", newline="") as fout,
    ):
        stream_failure_csv(fin, fout, mode, seed=seed)
