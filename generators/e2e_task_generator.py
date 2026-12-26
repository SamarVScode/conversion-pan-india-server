#!/usr/bin/env python3
"""
E2E Task Report Generator Module
================================
Streams 'task_per_1k' and 'raw_data' (filtering to 19 required columns during
streaming), builds Dexter Task-per-1k and Dexter Category-3 pivots, and
assembles a memory-efficient 7-tab (or 4-tab standalone) Excel report using
openpyxl write-only streaming.
"""

import gc
import inspect
import logging
import math
import numbers
import re
import sys
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd
from openpyxl import Workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.styles import Alignment
from openpyxl.utils import get_column_letter

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from config.dc_config import normalize_dc_code
from core.stream_engine import _clean_key, get_sheet_names, open_stream_reader
from generators.conversion_report_generator import (
    CENTER,
    HEADER_FILL,
    HEADER_FONT,
    PCT_COLS_DC,
    THIN_BORDER,
    _build_agent_view_and_map,
    _clean_pct_val,
    _find_col,
    _pct_fill_font,
    _rows_to_dataframe,
    build_dc_view,
    build_dexter_view,
    extract_report_date_from_agent_view,
)

log = logging.getLogger("conversion_report_server.e2e_task")

RAW_REQUIRED_COLUMNS: List[str] = [
    "category_3",
    "t_created_date",
    "leg_flag",
    "rev_tracking_no",
    "fwd_tracking_no",
    "status_status",
    "Source_DC",
    "Region",
    "City",
    "AL",
    "CL",
    "Final_Tracking_No",
    "Dexter",
    "fwd_agent_no",
    "fwd_agent_name",
    "rev_agent_no",
    "rev_agent_name",
]

# Clean canonical output columns written to Excel `raw_data` and `e2e_raw_data`:
# single acting agent pair (Agent_Name, Casper_FHR_ID) derived from FWD (FORWARD/DELAYED)
# or REV (REVERSE) columns in the source Raw sheet.
_RAW_HELPER_AGENT_COLUMNS = (
    "fwd_agent_no",
    "fwd_agent_name",
    "rev_agent_no",
    "rev_agent_name",
)
RAW_OUTPUT_COLUMNS: List[str] = [
    c for c in RAW_REQUIRED_COLUMNS if c not in _RAW_HELPER_AGENT_COLUMNS
] + ["Agent_Name", "Casper_FHR_ID"]

DC_TASK_PER_1K_COLUMNS: List[str] = [
    "Date",
    "Source_DC",
    "OFD",
    "Forward_Task",
    "Fwd_Task_per_1k",
    "OFP",
    "Reverse_Task",
    "Rev_Task_per_1k",
]

DEXTER_TASK_PER_1K_COLUMNS: List[str] = [
    "Date",
    "Region",
    "City",
    "Source_DC",
    "Dexter",
    "OFD",
    "Forward_Task",
    "Fwd_Task_per_1k",
    "OFP",
    "Reverse_Task",
    "Rev_Task_per_1k",
    "Data_Status",
]

# Fuzzy/synonym header candidates matched via _clean_key() (strips spaces/underscores/hyphens)
RAW_COLUMN_ALIASES: Dict[str, Tuple[str, ...]] = {
    "category_3": ("category_3", "category 3", "category3", "cat_3", "cat 3", "cat3", "esc_category", "escalation_category", "issue_category"),
    "t_created_date": ("t_created_date", "t created date", "created_date", "ticket_created_date", "created_at", "t_created_at", "ticket_date", "report_date", "date"),
    "leg_flag": ("leg_flag", "leg flag", "legflag", "leg", "trip_leg", "movement_leg"),
    "rev_tracking_no": ("rev_tracking_no", "rev tracking no", "reverse_tracking_no", "rev_awb", "rev_tracking", "r_tracking_no"),
    "fwd_tracking_no": ("fwd_tracking_no", "fwd tracking no", "forward_tracking_no", "fwd_awb", "fwd_tracking", "f_tracking_no"),
    "status_status": ("status_status", "status status", "status", "ticket_status", "current_status"),
    "Source_DC": ("Source_DC", "source dc", "source_dc", "SourceDC", "src_dc", "src dc", "parent_dc", "parent dc", "dc_code"),
    "Region": ("Region", "region", "zone"),
    "City": ("City", "city", "city_name"),
    "AL": ("AL", "al", "area_lead", "area lead", "area_leader", "arealead"),
    "CL": ("CL", "cl", "cluster_lead", "cluster lead", "cluster_leader", "clusterlead"),
    "Final_Tracking_No": ("Final_Tracking_No", "final tracking no", "final_tracking_no", "tracking_no", "tracking_id", "awb", "awb_no", "waybill"),
    "Dexter": ("Dexter", "dexter", "dexter_dc", "dexter dc", "dexter_hub", "dexter hub", "mini_dc", "mini dc", "minidc", "hub", "dc"),
    "fwd_agent_no": (
        "fwd_agent_no",
        "fwd agent no",
        "fw_agent_no",
        "forward_agent_no",
        "forward_agent_id",
        "fwd_agent_id",
        "fwdagentno",
        "fwdagentid",
        "fwagentno",
        "fwagentid",
        "delivery_agent_id",
        "delivery_agent_no",
    ),
    "fwd_agent_name": (
        "fwd_agent_name",
        "fwd agent name",
        "fw_agent_name",
        "forward_agent_name",
        "fwdagentname",
        "fwagentname",
        "delivery_agent_name",
    ),
    "rev_agent_no": (
        "rev_agent_no",
        "rev agent no",
        "rv_agent_no",
        "reverse_agent_no",
        "reverse_agent_id",
        "rev_agent_id",
        "revagentno",
        "revagentid",
        "rvagentno",
        "rvagentid",
        "pickup_agent_id",
        "pickup_agent_no",
    ),
    "rev_agent_name": (
        "rev_agent_name",
        "rev agent name",
        "rv_agent_name",
        "reverse_agent_name",
        "revagentname",
        "rvagentname",
        "pickup_agent_name",
    ),
}

_RAW_SHEET_CLEAN_SYNONYMS = {
    "rawdata",
    "raw",
}

_DELAYED_CAT3_CLEAN_KEYS = {
    "promise date crossed reached dc",
    "promise date crossed not reached dc",
    "delayed_delivery",
    "delayed delivery",
}

_LEG_ORDER: Dict[str, int] = {
    "FORWARD": 0,
    "REVERSE": 1,
    "DELAYED_DELIVERY": 2,
}

_EMPTY_TOKENS = {"", "none", "nan", "nat", "null"}

_DATE_FORMATS = (
    "%Y-%m-%d",
    "%d-%m-%Y",
    "%d/%m/%Y",
    "%m/%d/%Y",
    "%Y/%m/%d",
    "%d-%b-%Y",
    "%d-%B-%Y",
    "%Y-%m-%d %H:%M:%S.%f",
    "%d-%m-%Y %H:%M:%S.%f",
    "%d/%m/%Y %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%d-%m-%Y %H:%M:%S",
    "%d/%m/%Y %H:%M:%S",
    "%d-%b-%Y %H:%M:%S",
)

_DATA_CENTER = Alignment(horizontal="center")

_AGENT_PCT_THRESHOLDS: Dict[str, Tuple[float, float]] = {
    "REV %": (0.85, 0.90),
    "FWD %": (0.85, 0.90),
}
_DC_PCT_THRESHOLDS: Dict[str, Tuple[float, float]] = {
    col: (0.85, 0.90) for col in PCT_COLS_DC
}


def _is_empty(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, float) and math.isnan(val):
        return True
    return str(val).strip().lower() in _EMPTY_TOKENS


def _clean_str(val: Any) -> str:
    if _is_empty(val):
        return ""
    return str(val).strip()


def _normalize_sheet_name(name: Any) -> str:
    return str(name).strip().lower().replace(" ", "_").replace("-", "_")


def _resolve_prefix(sub_type: Optional[str]) -> str:
    clean_sub = str(sub_type).strip().lower() if sub_type else "d-1"
    if clean_sub in ("d1", "d-1", "d_1", "nextday", ""):
        return "D-1"
    if clean_sub == "sameday":
        return "Sameday"
    return str(sub_type).strip()


def _parse_e2e_date(val: Any) -> Optional[datetime]:
    """Parse datetime, date, Excel serial (number or numeric string), or string date."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, datetime):
        return val
    if isinstance(val, date):
        return datetime(val.year, val.month, val.day)
    if isinstance(val, (int, float)):
        if math.isnan(val) or math.isinf(val):
            return None
        if 20000 <= val <= 100000:
            return datetime(1899, 12, 30) + timedelta(days=int(val))
        return None

    val_str = str(val).strip()
    if val_str.lower() in _EMPTY_TOKENS:
        return None

    if re.fullmatch(r"\d+(\.\d+)?", val_str):
        serial = float(val_str)
        if 20000 <= serial <= 100000:
            return datetime(1899, 12, 30) + timedelta(days=int(serial))
        return None

    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(val_str, fmt)
        except ValueError:
            pass

    match = re.search(
        r"(\d{4}-\d{2}-\d{2})|(\d{2}-\d{2}-\d{4})|(\d{2}/\d{2}/\d{4})|(\d{1,2}-[A-Za-z]{3}-\d{4})",
        val_str,
    )
    if match:
        matched = match.group(0)
        for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y", "%d-%b-%Y"):
            try:
                return datetime.strptime(matched, fmt)
            except ValueError:
                pass
    return None


def _format_e2e_date(val: Any) -> Optional[str]:
    """Normalize a date value (datetime, date, Excel serial, or string) to DD-MM-YYYY."""
    parsed = _parse_e2e_date(val)
    return parsed.strftime("%d-%m-%Y") if parsed else None


def _format_e2e_date_iso(val: Any) -> Optional[str]:
    parsed = _parse_e2e_date(val)
    return parsed.strftime("%Y-%m-%d") if parsed else None


def _iso_to_e2e_date(iso_date: Optional[str]) -> str:
    if not iso_date:
        return ""
    try:
        return datetime.strptime(iso_date, "%Y-%m-%d").strftime("%d-%m-%Y")
    except ValueError:
        return ""


_EXCLUDED_DELAYED_NOT_REACHED_KEYS = {
    "promise date crossed not reached dc",
}


def _is_not_reached_dc_row(cat_val: Any) -> bool:
    """Delayed tickets that never reached the DC are excluded from counts."""
    cat_norm = " ".join(_clean_str(cat_val).split()).lower()
    return bool(cat_norm) and cat_norm in _EXCLUDED_DELAYED_NOT_REACHED_KEYS


def _is_delayed_task_row(cat_val: Any, leg_val: Any) -> bool:
    leg_str = _clean_str(leg_val).upper()
    if leg_str in ("DELAYED_DELIVERY", "DELAYED DELIVERY"):
        return True
    cat_norm = " ".join(_clean_str(cat_val).split()).lower()
    return bool(cat_norm) and cat_norm in _DELAYED_CAT3_CLEAN_KEYS


def _effective_leg(cat_val: Any, leg_val: Any) -> str:
    """Normalize a raw row to the counting leg.

    DELAYED_DELIVERY counts as FORWARD, except "Promise date crossed Not Reached DC".
    """
    if _is_not_reached_dc_row(cat_val):
        return ""
    if _is_delayed_task_row(cat_val, leg_val):
        return "FORWARD"
    leg_str = _clean_str(leg_val).upper()
    if leg_str in ("FORWARD", "REVERSE"):
        return leg_str
    return ""


_AGENT_NA_TOKENS = {
    "",
    "#n/a",
    "#na",
    "n/a",
    "na",
    "none",
    "nan",
    "nat",
    "null",
    "-",
    "--",
}


def _clean_agent_text(val: Any) -> Optional[str]:
    if _is_empty(val):
        return None
    text = str(val).strip()
    if text.lower() in _AGENT_NA_TOKENS:
        return None
    return text or None


def _clean_agent_no(val: Any) -> Optional[str]:
    if _is_empty(val) or isinstance(val, bool):
        return None
    if isinstance(val, (int, float)):
        num = float(val)
        if not math.isfinite(num):
            return None
        if abs(num - round(num)) < 1e-9:
            return str(int(round(num)))
        return str(num)
    text = str(val).strip()
    if text.lower() in _AGENT_NA_TOKENS:
        return None
    if re.fullmatch(r"\d+\.0+", text):
        return text.split(".", 1)[0]
    return text or None


def enrich_raw_with_agent_columns(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Derive the single canonical acting agent pair (`Agent_Name`, `Casper_FHR_ID`)
    directly from the source Raw sheet's FWD/REV agent columns.

    - FORWARD / DELAYED_DELIVERY tasks -> FWD agent name & no.
    - REVERSE tasks -> REV agent name & no (never falls back to FWD agent).
    """
    out = raw_df.copy() if raw_df is not None else pd.DataFrame()
    if out.empty:
        for col in ("Agent_Name", "Casper_FHR_ID"):
            out[col] = pd.Series(dtype="object")
        return out

    cols_lower = {str(c).strip().lower(): c for c in out.columns}
    c_fwd_name = cols_lower.get("fwd_agent_name")
    c_fwd_no = cols_lower.get("fwd_agent_no")
    c_rev_name = cols_lower.get("rev_agent_name")
    c_rev_no = cols_lower.get("rev_agent_no")
    c_leg = cols_lower.get("leg_flag")
    c_cat = cols_lower.get("category_3")

    if not any((c_fwd_name, c_fwd_no, c_rev_name, c_rev_no)):
        log.warning(
            "Raw sheet has none of the expected agent columns (fwd_agent_name/no, rev_agent_name/no); "
            "all rows will be marked NA."
        )

    n = len(out)
    agent_names: List[str] = []
    agent_nos: List[str] = []
    leg_totals: Counter = Counter()
    leg_mapped: Counter = Counter()

    col_lists = {
        key: (out[col].tolist() if col else [None] * n)
        for key, col in (
            ("fwd_name", c_fwd_name),
            ("fwd_no", c_fwd_no),
            ("rev_name", c_rev_name),
            ("rev_no", c_rev_no),
            ("leg", c_leg),
            ("cat", c_cat),
        )
    }

    for fwd_name_v, fwd_no_v, rev_name_v, rev_no_v, leg_v, cat_v in zip(
        col_lists["fwd_name"],
        col_lists["fwd_no"],
        col_lists["rev_name"],
        col_lists["rev_no"],
        col_lists["leg"],
        col_lists["cat"],
    ):
        fwd_name = _clean_agent_text(fwd_name_v)
        fwd_no = _clean_agent_no(fwd_no_v)
        rev_name = _clean_agent_text(rev_name_v)
        rev_no = _clean_agent_no(rev_no_v)

        leg_up = (_clean_str(leg_v) or "").upper()
        if leg_up == "REVERSE":
            acting_name, acting_no = rev_name, rev_no
            bucket = "REVERSE"
        elif leg_up in ("FORWARD", "DELAYED_DELIVERY", "DELAYED DELIVERY"):
            acting_name, acting_no = fwd_name, fwd_no
            bucket = "DELAYED_DELIVERY" if "DELAYED" in leg_up else "FORWARD"
        else:
            eff_leg = _effective_leg(cat_v, leg_v)
            if eff_leg == "REVERSE":
                acting_name, acting_no = rev_name, rev_no
                bucket = "REVERSE"
            elif eff_leg == "FORWARD":
                acting_name, acting_no = fwd_name, fwd_no
                bucket = "FORWARD"
            else:
                acting_name, acting_no = None, None
                bucket = leg_up or "OTHER"

        leg_totals[bucket] += 1
        if acting_name:
            leg_mapped[bucket] += 1

        agent_names.append(acting_name or "NA")
        agent_nos.append(acting_no or "NA")

    out["Agent_Name"] = agent_names
    out["Casper_FHR_ID"] = agent_nos

    total_mapped = sum(leg_mapped.values())
    stats_msg = ", ".join(
        f"{k}: {leg_mapped.get(k, 0)}/{leg_totals[k]}" for k in sorted(leg_totals.keys())
    )
    if total_mapped == 0 and n > 0:
        log.warning("Agent mapping produced 0 mapped names out of %d raw rows (%s).", n, stats_msg)
    else:
        log.info("Mapped agent names from Raw sheet (%d/%d rows; %s).", total_mapped, n, stats_msg)
    return out


def _find_task_per_1k_sheet(file_path: Path) -> str:
    sheet_names = get_sheet_names(file_path)
    for name in sheet_names:
        if _normalize_sheet_name(name) == "task_per_1k" or _clean_key(name) == "taskper1k":
            return name
    raise ValueError(
        f"Required sheet 'task_per_1k' not found in {Path(file_path).name}. "
        f"Available sheets: {sheet_names}"
    )


def _resolve_raw_column_indices(headers: List[Any]) -> List[Optional[int]]:
    """
    Resolve RAW_REQUIRED_COLUMNS indices across heterogeneous Excel header styles
    ('Source DC', 'source_dc', 'SourceDC', synonyms) without column stealing.
    """
    clean_to_indices: Dict[str, List[int]] = defaultdict(list)
    lower_to_idx: Dict[str, int] = {}
    for idx, h in enumerate(headers or []):
        if h is None:
            continue
        h_str = str(h).strip()
        if not h_str:
            continue
        h_lower = h_str.lower()
        if h_lower not in lower_to_idx:
            lower_to_idx[h_lower] = idx
        ck = _clean_key(h_str)
        if ck:
            clean_to_indices[ck].append(idx)

    resolved: List[Optional[int]] = [None] * len(RAW_REQUIRED_COLUMNS)
    claimed_indices: set = set()

    # Pass 1: exact canonical header match (either raw lowercase or stripped _clean_key)
    for pos, req_col in enumerate(RAW_REQUIRED_COLUMNS):
        idx = lower_to_idx.get(req_col.lower())
        if idx is None:
            candidates = clean_to_indices.get(_clean_key(req_col), [])
            idx = candidates[0] if candidates else None
        if idx is not None and idx not in claimed_indices:
            resolved[pos] = idx
            claimed_indices.add(idx)

    # Pass 2: synonym / alias exact _clean_key match for any remaining columns
    for pos, req_col in enumerate(RAW_REQUIRED_COLUMNS):
        if resolved[pos] is not None:
            continue
        aliases = RAW_COLUMN_ALIASES.get(req_col, (req_col,))
        for alias in aliases:
            alias_ck = _clean_key(alias)
            for idx in clean_to_indices.get(alias_ck, []):
                if idx not in claimed_indices:
                    resolved[pos] = idx
                    claimed_indices.add(idx)
                    break
            if resolved[pos] is not None:
                break

    return resolved


def _find_raw_data_sheet(file_path: Path) -> str:
    sheet_names = get_sheet_names(file_path)
    # Strictly accept only 'raw', 'raw_data', or 'raw data' (case-insensitive).
    # Never match tabs like 'raw_task_1K'.
    for name in sheet_names:
        if _clean_key(name) in _RAW_SHEET_CLEAN_SYNONYMS:
            return name
    raise ValueError(
        f"Required raw data sheet ('raw_data', 'raw data', or 'raw') not found in {Path(file_path).name}. "
        f"Available sheets: {sheet_names}"
    )


def extract_task_per_1k(task_file: Path) -> pd.DataFrame:
    """Stream and extract all non-empty rows from the 'task_per_1k' sheet."""
    task_path = Path(task_file)
    matched_sheet = _find_task_per_1k_sheet(task_path)

    with open_stream_reader(task_path, sheet_name=matched_sheet) as (headers, row_iter):
        df = _rows_to_dataframe(headers, row_iter)

    # Drop completely empty unnamed trailing columns if Excel formatting left them behind
    empty_unnamed = [
        col for col in df.columns if str(col).strip() == "" and df[col].isna().all()
    ]
    if empty_unnamed:
        df = df.drop(columns=empty_unnamed)

    return df


def extract_filtered_raw_data(task_file: Path) -> pd.DataFrame:
    """
    Stream the raw data sheet (handling raw_data / raw data / raw / header-matched tabs)
    and keep only the exact 19 RAW_REQUIRED_COLUMNS with fuzzy header matching.
    """
    task_path = Path(task_file)
    matched_sheet = _find_raw_data_sheet(task_path)

    with open_stream_reader(task_path, sheet_name=matched_sheet) as (headers, row_iter):
        target_indices = _resolve_raw_column_indices(headers)
        matched_log = {
            req: (headers[idx] if (idx is not None and idx < len(headers)) else None)
            for req, idx in zip(RAW_REQUIRED_COLUMNS, target_indices)
            if req in ("t_created_date", "leg_flag", "Dexter", "fwd_agent_no", "fwd_agent_name", "rev_agent_no", "rev_agent_name")
        }
        log.info("Raw sheet '%s' resolved key columns: %s", matched_sheet, matched_log)

        rows: List[List[Any]] = []
        for r in row_iter:
            if not r or not any(c is not None and str(c).strip() != "" for c in r):
                continue
            row_len = len(r)
            rows.append(
                [
                    r[idx] if (idx is not None and idx < row_len) else None
                    for idx in target_indices
                ]
            )

    return pd.DataFrame(rows, columns=RAW_REQUIRED_COLUMNS)


def _extract_date_from_df(df: Optional[pd.DataFrame], candidates: Tuple[str, ...]) -> Optional[str]:
    if df is None or df.empty:
        return None
    col = _find_col(df.columns, candidates)
    if col is None:
        return None
    for val in df[col].tolist():
        parsed = _format_e2e_date(val)
        if parsed:
            return parsed
    return None


def extract_e2e_task_report_date(task_file: Path) -> Optional[str]:
    """
    Extract normalized report date (DD-MM-YYYY) strictly from the raw data sheet
    ('t_created_date' or date-like column).
    """
    task_path = Path(task_file)
    try:
        raw_sheet = _find_raw_data_sheet(task_path)
    except ValueError:
        raw_sheet = None

    if raw_sheet:
        try:
            with open_stream_reader(task_path, sheet_name=raw_sheet) as (headers, row_iter):
                indices = _resolve_raw_column_indices(headers)
                date_pos = RAW_REQUIRED_COLUMNS.index("t_created_date")
                date_idx = indices[date_pos]
                if date_idx is None:
                    for idx, h in enumerate(headers):
                        if h is not None and "date" in str(h).strip().lower():
                            date_idx = idx
                            break
                if date_idx is not None:
                    for r in row_iter:
                        if len(r) > date_idx:
                            parsed = _format_e2e_date(r[date_idx])
                            if parsed:
                                return parsed
        except Exception as exc:
            log.warning(f"Failed to read t_created_date from '{raw_sheet}': {exc}")

    return None


def _to_number(val: Any) -> float:
    if _is_empty(val):
        return 0.0
    try:
        num = float(val)
        return num if math.isfinite(num) else 0.0
    except (ValueError, TypeError):
        return 0.0


def _to_clean_int_or_float(val: float) -> Any:
    if abs(val - round(val)) < 1e-9:
        return int(round(val))
    return round(val, 2)


def _prepare_dexter_context(
    raw_df: Optional[pd.DataFrame],
    dexter_df: Optional[pd.DataFrame],
    dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None,
    dc_mapping_lookup: Optional[Dict[str, str]] = None,
):
    """
    Build shared lookups from raw_df and dexter_df:
    - hierarchy_by_dc: Source_DC -> (Region, City) from first non-empty row per Source_DC
    - dexter_info: dexter_key -> {display, source_dc, ofd, ofp}
    - raw_source_counts: dexter_key -> Counter of non-empty raw Source_DC
    - raw_display: dexter_key -> first seen trimmed Dexter label in raw_df

    When `dc_mapping_lookup` is provided (`DEXTER_UPPER -> canonical Source_DC`),
    it is strictly authoritative for parent-child Source_DC ownership.
    """
    strict_map: Dict[str, str] = {}
    if dc_mapping_lookup:
        for dk, sv in dc_mapping_lookup.items():
            dk_clean = _clean_str(dk).upper()
            sv_clean = _clean_str(sv)
            if dk_clean and sv_clean:
                strict_map[dk_clean] = sv_clean
    hierarchy_by_dc: Dict[str, List[str]] = {}
    raw_source_counts: Dict[str, Counter] = defaultdict(Counter)
    raw_display: Dict[str, str] = {}

    if raw_df is not None and not raw_df.empty:
        src_vals = raw_df["Source_DC"].tolist() if "Source_DC" in raw_df.columns else [None] * len(raw_df)
        reg_vals = raw_df["Region"].tolist() if "Region" in raw_df.columns else [None] * len(raw_df)
        city_vals = raw_df["City"].tolist() if "City" in raw_df.columns else [None] * len(raw_df)
        dex_vals = raw_df["Dexter"].tolist() if "Dexter" in raw_df.columns else [None] * len(raw_df)

        for src_v, reg_v, city_v, dex_v in zip(
            src_vals, reg_vals, city_vals, dex_vals
        ):
            src_str = _clean_str(src_v)
            if src_str:
                for key in {src_str.upper(), normalize_dc_code(src_str)}:
                    if not key:
                        continue
                    existing = hierarchy_by_dc.get(key)
                    fields = (
                        _clean_str(reg_v),
                        _clean_str(city_v),
                    )
                    if existing is None:
                        if any(fields):
                            hierarchy_by_dc[key] = list(fields)
                    else:
                        for i, f_val in enumerate(fields):
                            if not existing[i] and f_val:
                                existing[i] = f_val

            dex_str = _clean_str(dex_v)
            if dex_str:
                dex_key = dex_str.upper()
                if dex_key not in raw_display:
                    raw_display[dex_key] = dex_str
                if src_str:
                    raw_source_counts[dex_key][src_str] += 1

    dexter_info: Dict[str, Dict[str, Any]] = {}
    if dexter_df is not None and not dexter_df.empty:
        dex_col = _find_col(dexter_df.columns, ("dexter", "dc"))
        src_col = _find_col(dexter_df.columns, ("source_dc", "source dc", "sourcedc"))
        ofd_col = _find_col(dexter_df.columns, ("ofd",))
        ofp_col = _find_col(dexter_df.columns, ("ofp",))

        if dex_col:
            d_vals = dexter_df[dex_col].tolist()
            s_vals = dexter_df[src_col].tolist() if src_col else [None] * len(dexter_df)
            ofd_vals = dexter_df[ofd_col].tolist() if ofd_col else [0] * len(dexter_df)
            ofp_vals = dexter_df[ofp_col].tolist() if ofp_col else [0] * len(dexter_df)

            for d_v, s_v, ofd_v, ofp_v in zip(d_vals, s_vals, ofd_vals, ofp_vals):
                dex_str = _clean_str(d_v)
                if not dex_str:
                    continue
                dex_key = dex_str.upper()
                src_str = _clean_str(s_v)
                ofd_num = _to_number(ofd_v)
                ofp_num = _to_number(ofp_v)

                if dex_key not in dexter_info:
                    dexter_info[dex_key] = {
                        "display": dex_str,
                        "source_dc": src_str,
                        "ofd": ofd_num,
                        "ofp": ofp_num,
                    }
                else:
                    if not dexter_info[dex_key]["source_dc"] and src_str:
                        dexter_info[dex_key]["source_dc"] = src_str
                    dexter_info[dex_key]["ofd"] += ofd_num
                    dexter_info[dex_key]["ofp"] += ofp_num

    fallback_by_dc: Dict[str, Tuple[str, str]] = {}
    if dc_hierarchy_fallback:
        for raw_k, vals in dc_hierarchy_fallback.items():
            k_str = _clean_str(raw_k)
            if not k_str or not vals:
                continue
            cleaned_vals = tuple(_clean_str(v) for v in vals[:2])
            if len(cleaned_vals) < 2:
                cleaned_vals = cleaned_vals + ("",) * (2 - len(cleaned_vals))
            if any(cleaned_vals):
                for key in {k_str.upper(), normalize_dc_code(k_str)}:
                    if key and key not in fallback_by_dc:
                        fallback_by_dc[key] = cleaned_vals

    def resolve_meta(dex_key: str) -> Tuple[str, str, str, str]:
        info = dexter_info.get(dex_key)
        display_name = (info["display"] if info else "") or raw_display.get(dex_key, dex_key)
        canonical_src = strict_map.get(dex_key, "")
        if not canonical_src:
            canonical_src = info["source_dc"] if info else ""
        if not canonical_src:
            counts = raw_source_counts.get(dex_key)
            if counts:
                canonical_src = min(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0]

        hier: Optional[Any] = None
        if canonical_src:
            norm_src = normalize_dc_code(canonical_src)
            hier = hierarchy_by_dc.get(canonical_src.upper()) or hierarchy_by_dc.get(norm_src)
            fb = (
                fallback_by_dc.get(canonical_src.upper()) or fallback_by_dc.get(norm_src)
                if fallback_by_dc
                else None
            )
            if hier is None:
                hier = fb
            elif fb is not None:
                hier = [h_val or fb_val for h_val, fb_val in zip(hier, fb)]

        region, city = tuple(hier) if hier else ("", "")
        return region, city, canonical_src, display_name

    return dexter_info, raw_display, resolve_meta


def build_dexter_task_per_1k(
    raw_df: Optional[pd.DataFrame],
    dexter_df: Optional[pd.DataFrame],
    report_date: Optional[str],
    dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None,
    dc_mapping_lookup: Optional[Dict[str, str]] = None,
) -> pd.DataFrame:
    """
    Build the dexter_task_per_1k summary DataFrame combining raw task counts
    with Dexter OFD/OFP denominators via FULL OUTER JOIN on Dexter.
    """
    dexter_info, raw_display, resolve_meta = _prepare_dexter_context(
        raw_df,
        dexter_df,
        dc_hierarchy_fallback=dc_hierarchy_fallback,
        dc_mapping_lookup=dc_mapping_lookup,
    )

    fwd_counts: Counter = Counter()
    rev_counts: Counter = Counter()

    if raw_df is not None and not raw_df.empty and "Dexter" in raw_df.columns:
        leg_vals = raw_df["leg_flag"].tolist() if "leg_flag" in raw_df.columns else [None] * len(raw_df)
        cat_vals = raw_df["category_3"].tolist() if "category_3" in raw_df.columns else [None] * len(raw_df)
        for dex_v, leg_v, cat_v in zip(raw_df["Dexter"].tolist(), leg_vals, cat_vals):
            dex_str = _clean_str(dex_v)
            if not dex_str:
                continue
            dex_key = dex_str.upper()
            eff_leg = _effective_leg(cat_v, leg_v)
            if eff_leg == "FORWARD":
                fwd_counts[dex_key] += 1
            elif eff_leg == "REVERSE":
                rev_counts[dex_key] += 1

    all_dexters = set(raw_display.keys()) | set(dexter_info.keys())
    if not all_dexters:
        return pd.DataFrame(columns=DEXTER_TASK_PER_1K_COLUMNS)

    date_str = report_date if report_date else ""
    records: List[Dict[str, Any]] = []

    for dex_key in all_dexters:
        region, city, source_dc, dex_display = resolve_meta(dex_key)
        info = dexter_info.get(dex_key)
        in_dexter_df = info is not None
        ofd_raw = info["ofd"] if info else 0.0
        ofp_raw = info["ofp"] if info else 0.0

        fwd_tasks = int(fwd_counts.get(dex_key, 0))
        rev_tasks = int(rev_counts.get(dex_key, 0))

        fwd_rate = round(fwd_tasks / ofd_raw * 1000.0, 2) if ofd_raw > 0 else None
        rev_rate = round(rev_tasks / ofp_raw * 1000.0, 2) if ofp_raw > 0 else None

        if not in_dexter_df:
            status = "No Self OFD/OFP"
        elif ofd_raw <= 0 and ofp_raw <= 0:
            status = "Zero OFD & OFP"
        elif ofd_raw <= 0:
            status = "Zero OFD"
        elif ofp_raw <= 0:
            status = "Zero OFP"
        else:
            status = "OK"

        records.append(
            {
                "Date": date_str,
                "Region": region,
                "City": city,
                "Source_DC": source_dc,
                "Dexter": dex_display,
                "OFD": _to_clean_int_or_float(ofd_raw),
                "Forward_Task": fwd_tasks,
                "Fwd_Task_per_1k": fwd_rate,
                "OFP": _to_clean_int_or_float(ofp_raw),
                "Reverse_Task": rev_tasks,
                "Rev_Task_per_1k": rev_rate,
                "Data_Status": status,
            }
        )

    records.sort(key=lambda r: (r["Region"], r["Source_DC"], r["Dexter"]))
    df_out = pd.DataFrame(records, columns=DEXTER_TASK_PER_1K_COLUMNS)
    # Preserve explicit Python None in rate columns instead of NaN
    df_out["Fwd_Task_per_1k"] = pd.Series(
        [r["Fwd_Task_per_1k"] for r in records], dtype=object
    )
    df_out["Rev_Task_per_1k"] = pd.Series(
        [r["Rev_Task_per_1k"] for r in records], dtype=object
    )
    return df_out


def _collect_dc_denominators(
    df: Optional[pd.DataFrame],
    dc_info: Dict[str, Dict[str, Any]],
    covered_norm_keys: set,
    skip_covered: bool = False,
    dc_mapping_lookup: Optional[Dict[str, str]] = None,
) -> None:
    """Aggregate OFD/OFP by canonical Source_DC (strictly per dc_mapping when provided)."""
    if df is None or df.empty:
        return
    src_col = _find_col(df.columns, ("source_dc", "source dc", "sourcedc", "dc", "dc_code"))
    if not src_col:
        return
    dex_col = _find_col(df.columns, ("dexter", "dc")) if dc_mapping_lookup else None
    ofd_col = _find_col(df.columns, ("ofd",))
    ofp_col = _find_col(df.columns, ("ofp",))

    s_vals = df[src_col].tolist()
    d_vals = df[dex_col].tolist() if dex_col else [None] * len(df)
    ofd_vals = df[ofd_col].tolist() if ofd_col else [0] * len(df)
    ofp_vals = df[ofp_col].tolist() if ofp_col else [0] * len(df)

    for s_v, d_v, ofd_v, ofp_v in zip(s_vals, d_vals, ofd_vals, ofp_vals):
        dex_str = _clean_str(d_v)
        mapped_src = dc_mapping_lookup.get(dex_str.upper(), "") if (dc_mapping_lookup and dex_str) else ""
        src_str = mapped_src or _clean_str(s_v)
        if not src_str:
            continue
        src_key = src_str.upper()
        norm_key = normalize_dc_code(src_str)
        if skip_covered and (src_key in dc_info or (norm_key and norm_key in covered_norm_keys)):
            continue
        if norm_key and not skip_covered:
            covered_norm_keys.add(norm_key)
        entry = dc_info.get(src_key)
        if entry is None:
            dc_info[src_key] = {
                "display": src_str,
                "ofd": _to_number(ofd_v),
                "ofp": _to_number(ofp_v),
            }
        else:
            entry["ofd"] += _to_number(ofd_v)
            entry["ofp"] += _to_number(ofp_v)


def build_source_dc_task_per_1k(
    raw_df: Optional[pd.DataFrame],
    dc_df: Optional[pd.DataFrame],
    dexter_df: Optional[pd.DataFrame] = None,
    report_date: Optional[str] = None,
    dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None,
    dc_mapping_lookup: Optional[Dict[str, str]] = None,
) -> pd.DataFrame:
    """
    Build the Source_DC task_per_1k summary DataFrame aligned to e2e_task_per_1k
    (8 columns: Date, Source_DC, OFD, Forward_Task, Fwd_Task_per_1k, OFP,
    Reverse_Task, Rev_Task_per_1k).

    When `dc_mapping_lookup` is provided, every row's parent Source_DC is strictly
    resolved from `dc_mapping[Dexter]` so e2e_task_per_1k reconciles 100% with
    sum(e2e_dexter_task_per_1k).
    """
    strict_map: Dict[str, str] = {}
    if dc_mapping_lookup:
        for dk, sv in dc_mapping_lookup.items():
            dk_clean = _clean_str(dk).upper()
            sv_clean = _clean_str(sv)
            if dk_clean and sv_clean:
                strict_map[dk_clean] = sv_clean

    # Fall back to dexter_df's Source_DC mapping when dc_mapping_lookup is absent
    resolve_meta = None
    if strict_map or (dexter_df is not None and not dexter_df.empty):
        _, _, resolve_meta = _prepare_dexter_context(
            raw_df,
            dexter_df,
            dc_hierarchy_fallback=dc_hierarchy_fallback,
            dc_mapping_lookup=strict_map or None,
        )

    dc_info: Dict[str, Dict[str, Any]] = {}
    covered_norm_keys: set = set()

    # 1. Prefer Dexter_View grouped by canonical Source_DC
    has_dexter_denom = dexter_df is not None and not dexter_df.empty
    _collect_dc_denominators(
        dexter_df,
        dc_info,
        covered_norm_keys,
        skip_covered=False,
        dc_mapping_lookup=strict_map or None,
    )
    # 2. Fill any remaining DCs (or all DCs when dexter_df is absent) from DC_View
    _collect_dc_denominators(
        dc_df,
        dc_info,
        covered_norm_keys,
        skip_covered=has_dexter_denom,
        dc_mapping_lookup=strict_map or None,
    )

    raw_display: Dict[str, str] = {}
    fwd_counts: Counter = Counter()
    rev_counts: Counter = Counter()

    if raw_df is not None and not raw_df.empty:
        src_vals = raw_df["Source_DC"].tolist() if "Source_DC" in raw_df.columns else [None] * len(raw_df)
        dex_vals = raw_df["Dexter"].tolist() if "Dexter" in raw_df.columns else [None] * len(raw_df)
        leg_vals = raw_df["leg_flag"].tolist() if "leg_flag" in raw_df.columns else [None] * len(raw_df)
        cat_vals = raw_df["category_3"].tolist() if "category_3" in raw_df.columns else [None] * len(raw_df)

        for src_v, dex_v, leg_v, cat_v in zip(src_vals, dex_vals, leg_vals, cat_vals):
            dex_str = _clean_str(dex_v)
            src_str = ""
            if dex_str and strict_map:
                src_str = strict_map.get(dex_str.upper(), "")
            if not src_str and dex_str and resolve_meta is not None and strict_map:
                _, _, resolved_src, _ = resolve_meta(dex_str.upper())
                src_str = resolved_src
            if not src_str:
                src_str = _clean_str(src_v)
            if not src_str:
                continue
            src_key = src_str.upper()
            if src_key not in raw_display:
                raw_display[src_key] = dc_info[src_key]["display"] if src_key in dc_info else src_str

            eff_leg = _effective_leg(cat_v, leg_v)
            if eff_leg == "FORWARD":
                fwd_counts[src_key] += 1
            elif eff_leg == "REVERSE":
                rev_counts[src_key] += 1

    all_dcs = set(raw_display.keys()) | set(dc_info.keys())
    if not all_dcs:
        return pd.DataFrame(columns=DC_TASK_PER_1K_COLUMNS)

    date_str = report_date if report_date else ""
    records: List[Dict[str, Any]] = []

    for src_key in all_dcs:
        info = dc_info.get(src_key)
        display_name = (info["display"] if info else "") or raw_display.get(src_key, src_key)
        ofd_raw = info["ofd"] if info else 0.0
        ofp_raw = info["ofp"] if info else 0.0
        fwd_tasks = int(fwd_counts.get(src_key, 0))
        rev_tasks = int(rev_counts.get(src_key, 0))

        fwd_rate = round(fwd_tasks / ofd_raw * 1000.0, 2) if ofd_raw > 0 else None
        rev_rate = round(rev_tasks / ofp_raw * 1000.0, 2) if ofp_raw > 0 else None

        records.append(
            {
                "Date": date_str,
                "Source_DC": display_name,
                "OFD": _to_clean_int_or_float(ofd_raw),
                "Forward_Task": fwd_tasks,
                "Fwd_Task_per_1k": fwd_rate,
                "OFP": _to_clean_int_or_float(ofp_raw),
                "Reverse_Task": rev_tasks,
                "Rev_Task_per_1k": rev_rate,
            }
        )

    records.sort(key=lambda r: r["Source_DC"])
    df_out = pd.DataFrame(records, columns=DC_TASK_PER_1K_COLUMNS)
    df_out["Fwd_Task_per_1k"] = pd.Series([r["Fwd_Task_per_1k"] for r in records], dtype=object)
    df_out["Rev_Task_per_1k"] = pd.Series([r["Rev_Task_per_1k"] for r in records], dtype=object)
    return df_out


build_task_per_1k = build_source_dc_task_per_1k


def build_dexter_category_3(
    raw_df: Optional[pd.DataFrame],
    dexter_df: Optional[pd.DataFrame],
    report_date: Optional[str],
    dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None,
    dc_mapping_lookup: Optional[Dict[str, str]] = None,
) -> pd.DataFrame:
    """
    Build the dexter_category_3 pivot table across all raw_df rows, ordering
    category_3 columns by leg_flag (FORWARD, REVERSE, DELAYED_DELIVERY, then
    alphabetically) plus 'Grand Total'.
    """
    base_cols = ["Date", "Region", "City", "Source_DC", "Dexter"]
    _, raw_display, resolve_meta = _prepare_dexter_context(
        raw_df,
        dexter_df,
        dc_hierarchy_fallback=dc_hierarchy_fallback,
        dc_mapping_lookup=dc_mapping_lookup,
    )

    if raw_df is None or raw_df.empty or not raw_display:
        return pd.DataFrame(columns=base_cols + ["Grand Total"])

    cat_counts_by_dex: Dict[str, Counter] = defaultdict(Counter)
    cat_leg_counts: Dict[str, Counter] = defaultdict(Counter)
    cat_variant_counts: Dict[str, Counter] = defaultdict(Counter)

    dex_vals = raw_df["Dexter"].tolist() if "Dexter" in raw_df.columns else [None] * len(raw_df)
    cat_vals = raw_df["category_3"].tolist() if "category_3" in raw_df.columns else [None] * len(raw_df)
    leg_vals = raw_df["leg_flag"].tolist() if "leg_flag" in raw_df.columns else [None] * len(raw_df)

    for dex_v, cat_v, leg_v in zip(dex_vals, cat_vals, leg_vals):
        dex_str = _clean_str(dex_v)
        if not dex_str:
            continue
        dex_key = dex_str.upper()
        cat_raw = _clean_str(cat_v)
        if not cat_raw:
            continue
        if _is_not_reached_dc_row(cat_raw):
            continue
        cat_clean = " ".join(cat_raw.split())
        cat_key = cat_clean.lower()
        leg_str = _clean_str(leg_v).upper()
        cat_counts_by_dex[dex_key][cat_key] += 1
        cat_leg_counts[cat_key][leg_str] += 1
        cat_variant_counts[cat_key][cat_clean] += 1

    canonical_display: Dict[str, str] = {
        cat_key: min(variants.items(), key=lambda kv: (-kv[1], kv[0]))[0]
        for cat_key, variants in cat_variant_counts.items()
    }

    def _category_sort_key(cat_key: str) -> Tuple[int, str, str]:
        leg_counter = cat_leg_counts.get(cat_key)
        if not leg_counter:
            rank = 3
        else:
            primary_leg = min(
                leg_counter.items(),
                key=lambda kv: (-kv[1], _LEG_ORDER.get(kv[0], 3), kv[0]),
            )[0]
            rank = _LEG_ORDER.get(primary_leg, 3)
        return (rank, cat_key, canonical_display[cat_key])

    sorted_cat_keys = sorted(cat_leg_counts.keys(), key=_category_sort_key)
    sorted_categories = [canonical_display[k] for k in sorted_cat_keys]
    all_cols = base_cols + sorted_categories + ["Grand Total"]
    date_str = report_date if report_date else ""

    records: List[Dict[str, Any]] = []
    for dex_key in raw_display.keys():
        region, city, source_dc, dex_display = resolve_meta(dex_key)
        row_dict: Dict[str, Any] = {
            "Date": date_str,
            "Region": region,
            "City": city,
            "Source_DC": source_dc,
            "Dexter": dex_display,
        }
        dex_cats = cat_counts_by_dex.get(dex_key)
        grand_total = 0
        for cat_key, cat_display in zip(sorted_cat_keys, sorted_categories):
            cnt = int(dex_cats.get(cat_key, 0)) if dex_cats else 0
            row_dict[cat_display] = cnt
            grand_total += cnt
        row_dict["Grand Total"] = grand_total
        records.append(row_dict)

    records.sort(key=lambda r: (r["Region"], r["Source_DC"], r["Dexter"]))
    return pd.DataFrame(records, columns=all_cols)


def _write_df_to_write_only_sheet(
    wb: Workbook,
    title: str,
    df: pd.DataFrame,
    pct_thresholds: Optional[Dict[str, Tuple[float, float]]] = None,
) -> None:
    """Write a DataFrame to an openpyxl write_only worksheet with full styling."""
    ws = wb.create_sheet(title=title)
    headers = [str(c) for c in df.columns]
    num_cols = len(headers)
    num_rows = len(df)

    if num_cols > 0:
        ws.freeze_panes = "A2"
        ws.auto_filter.ref = f"A1:{get_column_letter(num_cols)}{max(1, num_rows + 1)}"

    header_cells: List[WriteOnlyCell] = []
    pct_col_indices: Dict[int, Tuple[float, float]] = {}
    pct_lookup = {k.strip().lower(): v for k, v in (pct_thresholds or {}).items()}

    for c_idx, h in enumerate(headers):
        if h.strip().lower() in pct_lookup:
            pct_col_indices[c_idx] = pct_lookup[h.strip().lower()]
        cell = WriteOnlyCell(ws, value=h)
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT
        cell.alignment = CENTER
        cell.border = THIN_BORDER
        header_cells.append(cell)

    if header_cells:
        ws.append(header_cells)

    for row_tuple in df.itertuples(index=False, name=None):
        row_cells: List[WriteOnlyCell] = []
        for c_idx, raw_val in enumerate(row_tuple):
            val = raw_val
            num_fmt: Optional[str] = None
            fill = None
            font = None

            if val is None or val is pd.NaT or val is pd.NA:
                clean_val = None
            elif isinstance(val, bool):
                clean_val = val
            elif isinstance(val, numbers.Integral):
                clean_val = int(val)
                if c_idx in pct_col_indices:
                    clean_val = float(clean_val)
                    fill, font = _pct_fill_font(clean_val, pct_col_indices[c_idx])
                    num_fmt = "0.0%"
                else:
                    num_fmt = "0"
            elif isinstance(val, numbers.Real):
                f_val = float(val)
                if not math.isfinite(f_val):
                    clean_val = None
                elif c_idx in pct_col_indices:
                    clean_val = f_val
                    fill, font = _pct_fill_font(clean_val, pct_col_indices[c_idx])
                    num_fmt = "0.0%"
                elif abs(f_val - round(f_val)) < 1e-9:
                    clean_val = int(round(f_val))
                    num_fmt = "0"
                else:
                    clean_val = f_val
                    num_fmt = "0.00"
            elif isinstance(val, (datetime, date)):
                clean_val = val
            else:
                clean_val = val

            cell = WriteOnlyCell(ws, value=clean_val)
            cell.border = THIN_BORDER
            cell.alignment = _DATA_CENTER
            if num_fmt is not None:
                cell.number_format = num_fmt
            if fill is not None:
                cell.fill = fill
            if font is not None:
                cell.font = font
            row_cells.append(cell)

        ws.append(row_cells)


def _find_generated_view_sheet(
    sheet_names: List[str], suffix: str, prefix: str
) -> Optional[str]:
    norm_prefix = _normalize_sheet_name(prefix)
    matches = [s for s in sheet_names if _normalize_sheet_name(s).endswith(suffix)]
    if not matches:
        return None
    for s in matches:
        if _normalize_sheet_name(s).startswith(norm_prefix):
            return s
    return matches[0]


def _read_generated_view_df(
    file_path: Path, sheet_name: str, pct_cols: Tuple[str, ...]
) -> pd.DataFrame:
    with open_stream_reader(file_path, sheet_name=sheet_name) as (headers, row_iter):
        df = _rows_to_dataframe(headers, row_iter)
    pct_set = {c.strip().lower() for c in pct_cols}
    for col in df.columns:
        if str(col).strip().lower() in pct_set:
            df[col] = df[col].apply(_clean_pct_val)
    return df


def _load_conversion_views(
    conversion_file: Path, prefix: str
) -> Tuple[Optional[pd.DataFrame], Optional[pd.DataFrame], Optional[pd.DataFrame]]:
    """
    Load (df_dc, df_agent, df_dexter) from either a raw E2E tracker workbook
    ('E2E_DC' + 'Agent_view') or an already-generated conversion report.
    """
    conv_path = Path(conversion_file)
    sheet_names = get_sheet_names(conv_path)
    norm_map = {_normalize_sheet_name(s): s for s in sheet_names}

    if "e2e_dc" in norm_map and "agent_view" in norm_map:
        df_dc = build_dc_view(conv_path)
        df_agent, dc_source_map = _build_agent_view_and_map(conv_path)
        df_dexter = build_dexter_view(conv_path, dc_source_map=dc_source_map)
        return df_dc, df_agent, df_dexter

    dc_sheet = _find_generated_view_sheet(sheet_names, "dc_view", prefix)
    agent_sheet = _find_generated_view_sheet(sheet_names, "agent_view", prefix)
    dexter_sheet = _find_generated_view_sheet(sheet_names, "dexter_view", prefix)

    if not dc_sheet and not agent_sheet and not dexter_sheet:
        raise ValueError(
            f"Conversion file '{conv_path.name}' does not contain raw tracker sheets "
            f"('E2E_DC', 'Agent_view') or generated 'DC_View'/'Agent_View'/'Dexter_View' tabs. "
            f"Available sheets: {sheet_names}"
        )

    df_dc = _read_generated_view_df(conv_path, dc_sheet, tuple(PCT_COLS_DC)) if dc_sheet else None
    df_agent = _read_generated_view_df(conv_path, agent_sheet, ("REV %", "FWD %")) if agent_sheet else None
    df_dexter = _read_generated_view_df(conv_path, dexter_sheet, tuple(PCT_COLS_DC)) if dexter_sheet else None
    return df_dc, df_agent, df_dexter


def _is_matchable_leg(val: Any) -> bool:
    """Match Forward, Reverse, and Delayed Delivery legs for agent attribution."""
    return str(val or "").strip().upper() in ("FORWARD", "REVERSE", "DELAYED_DELIVERY", "DELAYED DELIVERY")


def enrich_raw_with_agent_lookup(
    raw_df: pd.DataFrame,
    agent_lookup: Dict[str, Tuple[str, str]],
) -> pd.DataFrame:
    """
    Append `Agent_Name` and `Casper_FHR_ID` columns to raw_df using
    `agent_lookup` (`{shipment_id: (agent_name, casper_fhr_id)}`),
    matching strictly on `Final_Tracking_No` for FORWARD and REVERSE rows only.
    """
    if raw_df is None or len(raw_df) == 0:
        out = raw_df.copy()
        out["Agent_Name"] = pd.Series(dtype="object")
        out["Casper_FHR_ID"] = pd.Series(dtype="object")
        return out

    out = raw_df.copy()
    cols_lower = {str(c).strip().lower(): c for c in out.columns}
    col_final = cols_lower.get("final_tracking_no")
    col_leg = cols_lower.get("leg_flag")
    finals = out[col_final].tolist() if col_final else [""] * len(out)
    legs = out[col_leg].tolist() if col_leg else [""] * len(out)

    agents: List[str] = []
    fhrs: List[str] = []
    for f_v, l_v in zip(finals, legs):
        if not _is_matchable_leg(l_v):
            agents.append("NA")
            fhrs.append("NA")
            continue
        s = str(f_v or "").strip()
        hit = agent_lookup.get(s) if (s and s.lower() not in ("nan", "none")) else None
        if hit:
            agents.append(hit[0] or "NA")
            fhrs.append(hit[1] or "NA")
        else:
            agents.append("NA")
            fhrs.append("NA")

    out["Agent_Name"] = agents
    out["Casper_FHR_ID"] = fhrs
    return out


def _call_table_sink(
    table_sink: Optional[Callable[..., None]],
    table_key: str,
    df: pd.DataFrame,
    report_date_iso: Optional[str],
) -> None:
    if table_sink is None:
        return
    try:
        sig = inspect.signature(table_sink)
        params = list(sig.parameters.values())
        positional = [
            p for p in params
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == inspect.Parameter.VAR_POSITIONAL for p in params)
        if has_varargs or len(positional) >= 3:
            table_sink(table_key, df, report_date_iso)
            return
    except (TypeError, ValueError):
        pass
    table_sink(table_key, df)


def _concat_date_frames(frames: List[Tuple[Optional[str], pd.DataFrame]]) -> pd.DataFrame:
    non_empty = [df for _, df in frames if df is not None and not df.empty]
    if not non_empty:
        return frames[0][1] if frames else pd.DataFrame()
    return pd.concat(non_empty, ignore_index=True)


def generate_e2e_task_report(
    task_file: Path,
    output_file: Path,
    conversion_file: Optional[Path] = None,
    sub_type: str = "d-1",
    table_sink: Optional[Callable[..., None]] = None,
    dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None,
    dc_view_fallback: Optional[pd.DataFrame] = None,
    dexter_view_fallback: Optional[pd.DataFrame] = None,
    agent_lookup_fn: Optional[Callable[[List[str]], Dict[str, Tuple[str, str]]]] = None,
    dexter_view_by_date: Optional[Dict[str, Optional[pd.DataFrame]]] = None,
    dexter_view_resolver: Optional[Callable[[str], Optional[pd.DataFrame]]] = None,
    report_meta: Optional[Dict[str, Any]] = None,
    dc_mapping_lookup: Optional[Dict[str, str]] = None,
) -> Path:
    """
    Generate the E2E Task Report workbook.
    - With conversion_file: writes 7 tabs ({prefix} DC_View, {prefix} Agent_View,
      {prefix} Dexter_View, task_per_1k, dexter_task_per_1k, dexter_category_3, raw_data).
    - Without conversion_file: writes 4 tabs (task_per_1k, dexter_task_per_1k,
      dexter_category_3, raw_data).

    The source Raw tab contains a full week of rows; only rows for the latest
    `t_created_date` (max date in the sheet) are processed and all summary tables
    are built for that single date. Source_DC and Dexter OFD/OFP denominators come
    from the conversion summary (`DC_View` / `Dexter_View` / per-date resolver).
    Acting agents are derived directly from raw FWD/REV agent columns.
    """
    task_path = Path(task_file)
    out_path = Path(output_file)
    prefix = _resolve_prefix(sub_type)

    log.info(f"Generating {prefix} E2E Task Report for: {task_path.name}")

    wb = Workbook(write_only=True)
    conv_dc: Optional[pd.DataFrame] = None
    conv_dexter: Optional[pd.DataFrame] = None
    df_agent: Optional[pd.DataFrame] = None
    conv_date_iso: Optional[str] = None

    if conversion_file is not None:
        conv_dc, df_agent, conv_dexter = _load_conversion_views(Path(conversion_file), prefix)
        try:
            conv_date_iso = _format_e2e_date_iso(
                extract_report_date_from_agent_view(Path(conversion_file))
            )
        except Exception:
            conv_date_iso = None

    raw_df = extract_filtered_raw_data(task_path)
    report_date = _extract_date_from_df(raw_df, ("t_created_date", "date")) or extract_e2e_task_report_date(task_path)

    # Strictly enforce parent-child Source_DC ownership per dc_mapping when provided
    strict_dc_map: Dict[str, str] = {}
    if dc_mapping_lookup:
        for dk, sv in dc_mapping_lookup.items():
            dk_clean = _clean_str(dk).upper()
            sv_clean = _clean_str(sv)
            if dk_clean and sv_clean:
                strict_dc_map[dk_clean] = sv_clean
        if strict_dc_map and "Dexter" in raw_df.columns and "Source_DC" in raw_df.columns and len(raw_df) > 0:
            raw_df["Source_DC"] = [
                strict_dc_map.get(_clean_str(d_v).upper(), s_v)
                for d_v, s_v in zip(raw_df["Dexter"].tolist(), raw_df["Source_DC"].tolist())
            ]

    raw_df = enrich_raw_with_agent_columns(raw_df)
    if agent_lookup_fn is not None:
        log.info("Ignoring legacy agent_lookup_fn; agent columns are mapped directly from the Raw sheet.")

    # Partition raw rows by their own t_created_date and normalize dates to YYYY-MM-DD.
    if "t_created_date" in raw_df.columns and len(raw_df) > 0:
        parsed_iso_list = [_format_e2e_date_iso(v) for v in raw_df["t_created_date"].tolist()]
        raw_date_iso = pd.Series(parsed_iso_list, index=raw_df.index, dtype="object")
        raw_df["t_created_date"] = [
            iso if iso else v for iso, v in zip(parsed_iso_list, raw_df["t_created_date"].tolist())
        ]
    else:
        raw_date_iso = pd.Series([None] * len(raw_df), index=raw_df.index, dtype="object")

    valid_dates = [d for d in raw_date_iso.tolist() if d]
    if valid_dates:
        latest_iso = max(set(valid_dates))
        dates_sorted = [latest_iso]
        fallback_iso = latest_iso
    else:
        latest_iso = _format_e2e_date_iso(report_date)
        fallback_iso = latest_iso
        dates_sorted = [fallback_iso] if fallback_iso else [""]

    if len(raw_df) > 0:
        raw_date_iso = raw_date_iso.where(raw_date_iso.notna() & (raw_date_iso != ""), fallback_iso or "")
        if valid_dates and latest_iso:
            keep_mask = raw_date_iso == latest_iso
            raw_df = raw_df.loc[keep_mask].reset_index(drop=True)
            raw_date_iso = raw_date_iso.loc[keep_mask].reset_index(drop=True)

    if latest_iso:
        report_date = _iso_to_e2e_date(latest_iso) or report_date
    if report_meta is not None:
        report_meta["dates_iso"] = [d for d in dates_sorted if d]
        report_meta["report_date"] = report_date or ""

    primary_iso = dates_sorted[0] or None
    conv_view_iso = conv_date_iso or primary_iso

    if conversion_file is not None:
        dc_to_write = conv_dc if conv_dc is not None else dc_view_fallback
        dex_to_write = conv_dexter if conv_dexter is not None else dexter_view_fallback
        if dc_to_write is not None:
            _write_df_to_write_only_sheet(
                wb, f"{prefix} DC_View", dc_to_write, pct_thresholds=_DC_PCT_THRESHOLDS
            )
            _call_table_sink(table_sink, "dc_view", dc_to_write, conv_view_iso)
        if df_agent is not None:
            _write_df_to_write_only_sheet(
                wb, f"{prefix} Agent_View", df_agent, pct_thresholds=_AGENT_PCT_THRESHOLDS
            )
            _call_table_sink(table_sink, "agent_view", df_agent, conv_view_iso)
            del df_agent
            gc.collect()
        if dex_to_write is not None:
            _write_df_to_write_only_sheet(
                wb, f"{prefix} Dexter_View", dex_to_write, pct_thresholds=_DC_PCT_THRESHOLDS
            )
            _call_table_sink(table_sink, "dexter_view", dex_to_write, conv_view_iso)

    dexter_by_date = dexter_view_by_date or {}
    fallback_dexter_iso = _format_e2e_date_iso(report_date)

    task_frames: List[Tuple[Optional[str], pd.DataFrame]] = []
    dex1k_frames: List[Tuple[Optional[str], pd.DataFrame]] = []
    cat3_frames: List[Tuple[Optional[str], pd.DataFrame]] = []
    raw_frames: List[Tuple[Optional[str], pd.DataFrame]] = []

    for iso in dates_sorted:
        if len(raw_df) > 0 and iso:
            raw_date_df = raw_df.loc[raw_date_iso == iso].copy()
        elif len(raw_df) > 0:
            raw_date_df = raw_df.copy()
        else:
            raw_date_df = raw_df

        display_date = _iso_to_e2e_date(iso) if iso else (report_date or "")

        dex_date_df: Optional[pd.DataFrame] = None
        if iso and dexter_view_resolver is not None:
            try:
                dex_date_df = dexter_view_resolver(iso)
            except Exception as res_err:
                log.warning(f"Dexter view resolver failed for {iso}: {res_err}")
        if dex_date_df is None and dexter_by_date:
            dex_date_df = dexter_by_date.get(iso)
        if dex_date_df is None and conv_dexter is not None:
            if conv_date_iso is None or conv_date_iso == iso:
                dex_date_df = conv_dexter
        if dex_date_df is None and dexter_view_fallback is not None:
            if iso == fallback_dexter_iso:
                dex_date_df = dexter_view_fallback

        dc_date_df = conv_dc if (
            conv_dc is not None and (conv_date_iso is None or conv_date_iso == iso)
        ) else dc_view_fallback

        task_df = build_source_dc_task_per_1k(
            raw_date_df,
            dc_date_df,
            dexter_df=dex_date_df,
            report_date=display_date,
            dc_hierarchy_fallback=dc_hierarchy_fallback,
            dc_mapping_lookup=strict_dc_map or None,
        )
        task_frames.append((iso or None, task_df))

        df_dexter_1k = build_dexter_task_per_1k(
            raw_date_df,
            dex_date_df,
            display_date,
            dc_hierarchy_fallback=dc_hierarchy_fallback,
            dc_mapping_lookup=strict_dc_map or None,
        )
        dex1k_frames.append((iso or None, df_dexter_1k))

        df_dexter_cat3 = build_dexter_category_3(
            raw_date_df,
            dex_date_df,
            display_date,
            dc_hierarchy_fallback=dc_hierarchy_fallback,
            dc_mapping_lookup=strict_dc_map or None,
        )
        cat3_frames.append((iso or None, df_dexter_cat3))

        raw_frames.append((iso or None, raw_date_df))

    _write_df_to_write_only_sheet(wb, "task_per_1k", _concat_date_frames(task_frames))
    for iso, df in task_frames:
        _call_table_sink(table_sink, "task_per_1k", df, iso)
    del task_frames
    gc.collect()

    _write_df_to_write_only_sheet(wb, "dexter_task_per_1k", _concat_date_frames(dex1k_frames))
    for iso, df in dex1k_frames:
        _call_table_sink(table_sink, "dexter_task_per_1k", df, iso)
    del dex1k_frames
    gc.collect()

    _write_df_to_write_only_sheet(wb, "dexter_category_3", _concat_date_frames(cat3_frames))
    for iso, df in cat3_frames:
        _call_table_sink(table_sink, "dexter_category_3", df, iso)
    del cat3_frames
    gc.collect()

    # Drop intermediate raw fwd/rev agent helper columns so Excel raw_data & Supabase
    # keep strictly one canonical pair: Agent_Name & Casper_FHR_ID.
    drop_helpers = [c for c in _RAW_HELPER_AGENT_COLUMNS if c in raw_df.columns]
    raw_output_df = raw_df.drop(columns=drop_helpers) if drop_helpers else raw_df
    raw_output_frames = [
        (iso, (df.drop(columns=[c for c in _RAW_HELPER_AGENT_COLUMNS if c in df.columns]) if df is not None and not df.empty else df))
        for iso, df in raw_frames
    ]

    _write_df_to_write_only_sheet(wb, "raw_data", raw_output_df)
    for iso, df in raw_output_frames:
        _call_table_sink(table_sink, "raw_data", df, iso)
    del raw_frames, raw_output_frames, raw_output_df, raw_df
    gc.collect()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(out_path)
    wb.close()
    gc.collect()

    log.info(f"Saved E2E Task Report to: {out_path.name}")
    return out_path
