"""High-speed Excel extraction, schema mapping, and Feishu Bitable type formatting."""

from __future__ import annotations

import logging
import math
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

# Feishu Bitable field type constants
FIELD_TEXT = 1
FIELD_NUMBER = 2
FIELD_SINGLE_SELECT = 3
FIELD_MULTI_SELECT = 4
FIELD_DATE = 5
FIELD_CHECKBOX = 7

# Read-only / computed field types that Bitable API rejects on write
READONLY_FIELD_TYPES = frozenset({17, 18, 19, 20, 21, 1001, 1002, 1003, 1004, 1005})

_TRUTHY_STRINGS = frozenset({"true", "1", "是", "yes", "y", "√", "on"})
_FALSY_STRINGS = frozenset({"false", "0", "否", "no", "n", "×", "off"})
_MULTI_SPLIT_RE = re.compile(r"[,，;；]+")
_NUMERIC_CLEAN_RE = re.compile(r"[^\d.\-]")


@dataclass
class TransformResult:
    """Structured output and telemetry from Excel ETL transformation."""

    records: List[Dict[str, Any]]
    total_rows: int
    valid_rows: int
    skipped_empty_rows: int
    duplicate_pk_rows: int
    elapsed_sec: float


def _is_missing(value: Any) -> bool:
    """Return True if value is None, NaN, NaT, or blank whitespace."""
    if value is None:
        return True
    if isinstance(value, (list, dict, tuple, set)):
        return len(value) == 0
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    if isinstance(value, str) and not value.strip():
        return True
    return False


def _format_text(value: Any) -> Optional[str]:
    """Format scalar values cleanly into text without 'nan' or '.0' artifacts."""
    if isinstance(value, bool):
        return "是" if value else "否"
    if isinstance(value, (int, np.integer)):
        return str(int(value))
    if isinstance(value, (float, np.floating)):
        fval = float(value)
        if not math.isfinite(fval):
            return None
        if fval.is_integer():
            return str(int(fval))
        return format(fval, "g")
    text = str(value).strip()
    if not text or text.lower() in ("nan", "nat", "none"):
        return None
    return text


def _format_number(value: Any) -> Optional[float]:
    """Parse numeric or currency strings into finite floats."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float, np.integer, np.floating)):
        fval = float(value)
        return fval if math.isfinite(fval) else None
    cleaned = _NUMERIC_CLEAN_RE.sub("", str(value).strip())
    if not cleaned or cleaned in ("-", ".", "-."):
        return None
    try:
        fval = float(cleaned)
    except ValueError:
        return None
    return fval if math.isfinite(fval) else None


def _format_multi_select(value: Any) -> Optional[List[str]]:
    """Split delimiter-separated strings or iterables into deduplicated option lists."""
    items: List[str] = []
    seen = set()
    raw_items = value if isinstance(value, (list, tuple, set)) else _MULTI_SPLIT_RE.split(str(value))
    for item in raw_items:
        text = str(item).strip()
        if text and text not in seen:
            seen.add(text)
            items.append(text)
    return items or None


def _format_date_ms(value: Any) -> Optional[int]:
    """Convert date strings, Timestamps, or epoch values to positive Unix ms timestamps."""
    if isinstance(value, (int, float, np.integer, np.floating)) and not isinstance(value, bool):
        fval = float(value)
        if not math.isfinite(fval) or fval <= 0:
            return None
        # Heuristic: values >= 1e11 are already milliseconds; smaller positive values are seconds
        return int(fval if fval >= 1e11 else fval * 1000)

    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        ms = int(dt.timestamp() * 1000)
        return ms if ms >= 0 else None

    ts = pd.to_datetime(value, errors="coerce")
    if pd.isna(ts):
        return None
    py_dt = ts.to_pydatetime()
    if py_dt.tzinfo is None:
        py_dt = py_dt.replace(tzinfo=timezone.utc)
    ms = int(py_dt.timestamp() * 1000)
    return ms if ms >= 0 else None


def _format_checkbox(value: Any) -> Optional[bool]:
    """Explicitly map Chinese/English truthy and falsy representations to bool."""
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, float, np.integer, np.floating)):
        fval = float(value)
        if not math.isfinite(fval):
            return None
        return fval != 0.0
    text = str(value).strip().lower()
    if text in _TRUTHY_STRINGS:
        return True
    if text in _FALSY_STRINGS:
        return False
    return None


def format_field_value(field_name: str, value: Any, field_type: int) -> Any:
    """Format a raw cell value according to the target Feishu Bitable field type."""
    if field_type in READONLY_FIELD_TYPES:
        return None
    if _is_missing(value):
        return None

    try:
        if field_type == FIELD_TEXT:
            return _format_text(value)
        if field_type == FIELD_NUMBER:
            return _format_number(value)
        if field_type == FIELD_SINGLE_SELECT:
            return _format_text(value)
        if field_type == FIELD_MULTI_SELECT:
            return _format_multi_select(value)
        if field_type == FIELD_DATE:
            return _format_date_ms(value)
        if field_type == FIELD_CHECKBOX:
            return _format_checkbox(value)
        return _format_text(value)
    except Exception as exc:
        logger.warning(
            "Failed to format field '%s' (type=%s) value=%r: %s",
            field_name,
            field_type,
            value,
            exc,
        )
        return None


def _calamine_available() -> bool:
    try:
        import python_calamine  # noqa: F401
        return True
    except ImportError:
        return False


def read_excel_fast(
    file_path: Union[Path, str],
    usecols: Optional[List[str]] = None,
) -> pd.DataFrame:
    """Read an Excel workbook using calamine if available, falling back to openpyxl."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Excel file not found: {path}")

    engine = "calamine" if _calamine_available() else "openpyxl"
    logger.info("Reading Excel file '%s' with engine='%s'", path, engine)
    kwargs: Dict[str, Any] = {"engine": engine}
    if usecols is not None:
        kwargs["usecols"] = usecols
    return pd.read_excel(path, **kwargs)


def transform_excel(
    file_path: Union[Path, str],
    fields_info: Dict[str, int],
    column_mapping: Dict[str, Optional[str]],
    primary_key: Optional[str] = None,
) -> TransformResult:
    """Read, normalize, map, and type-format Excel rows into Feishu record payloads."""
    started = time.perf_counter()
    df = read_excel_fast(file_path)
    total_rows = len(df)

    # Normalize column headers and check for accidental collisions after stripping whitespace
    stripped_cols: List[str] = []
    seen_cols = set()
    for col in df.columns:
        clean_col = str(col).strip()
        if clean_col in seen_cols:
            raise ValueError(f"Duplicate Excel column header after trimming whitespace: '{clean_col}'")
        seen_cols.add(clean_col)
        stripped_cols.append(clean_col)
    df.columns = stripped_cols

    # Determine effective source -> (feishu_field, feishu_type) plan before iterating rows
    active_columns: List[tuple] = []
    mapped_targets = set()
    for excel_col in df.columns:
        if excel_col in column_mapping:
            feishu_col = column_mapping[excel_col]
        else:
            feishu_col = excel_col

        if feishu_col is None:
            continue
        if feishu_col not in fields_info:
            continue

        field_type = fields_info[feishu_col]
        if field_type in READONLY_FIELD_TYPES:
            logger.debug("Skipping read-only Feishu field '%s' (type=%s)", feishu_col, field_type)
            continue
        if feishu_col in mapped_targets:
            raise ValueError(
                f"Multiple source columns map to the same Feishu field '{feishu_col}'."
            )
        mapped_targets.add(feishu_col)
        active_columns.append((excel_col, feishu_col, field_type))

    if not active_columns:
        elapsed = time.perf_counter() - started
        return TransformResult(
            records=[],
            total_rows=total_rows,
            valid_rows=0,
            skipped_empty_rows=total_rows,
            duplicate_pk_rows=0,
            elapsed_sec=elapsed,
        )

    # Prune unused columns prior to row conversion for faster iteration
    pruned_df = df[[item[0] for item in active_columns]]
    raw_rows = pruned_df.to_dict(orient="records")

    records: List[Dict[str, Any]] = []
    skipped_empty_rows = 0
    for row in raw_rows:
        record: Dict[str, Any] = {}
        for excel_col, feishu_col, field_type in active_columns:
            formatted = format_field_value(feishu_col, row.get(excel_col), field_type)
            if formatted is not None:
                record[feishu_col] = formatted
        if record:
            records.append(record)
        else:
            skipped_empty_rows += 1

    duplicate_pk_rows = 0
    if primary_key:
        deduped: Dict[str, Dict[str, Any]] = {}
        no_pk_records: List[Dict[str, Any]] = []
        for rec in records:
            pk_val = rec.get(primary_key)
            if _is_missing(pk_val):
                no_pk_records.append(rec)
                continue
            pk_key = str(pk_val).strip()
            if pk_key in deduped:
                duplicate_pk_rows += 1
            deduped[pk_key] = rec
        if duplicate_pk_rows:
            logger.warning(
                "Deduplicated %d rows with duplicate primary key '%s' (kept latest).",
                duplicate_pk_rows,
                primary_key,
            )
        records = list(deduped.values()) + no_pk_records

    elapsed = time.perf_counter() - started
    logger.info(
        "Transformed %d -> %d valid records in %.3fs (skipped_empty=%d, deduped=%d)",
        total_rows,
        len(records),
        elapsed,
        skipped_empty_rows,
        duplicate_pk_rows,
    )
    return TransformResult(
        records=records,
        total_rows=total_rows,
        valid_rows=len(records),
        skipped_empty_rows=skipped_empty_rows,
        duplicate_pk_rows=duplicate_pk_rows,
        elapsed_sec=elapsed,
    )
