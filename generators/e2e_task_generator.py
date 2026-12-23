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
    "cts_cohort",
    "item_mrp_value",
    "Final_Tracking_No",
    "Dexter",
]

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
    "cts_cohort": ("cts_cohort", "cts cohort", "ctscohort", "cohort", "age_cohort", "aging_cohort"),
    "item_mrp_value": ("item_mrp_value", "item mrp value", "item_mrp", "mrp_value", "mrp", "item_value"),
    "Final_Tracking_No": ("Final_Tracking_No", "final tracking no", "final_tracking_no", "tracking_no", "tracking_id", "awb", "awb_no", "waybill"),
    "Dexter": ("Dexter", "dexter", "dexter_dc", "dexter dc", "dexter_hub", "dexter hub", "mini_dc", "mini dc", "minidc", "hub", "dc"),
}

_RAW_SHEET_CLEAN_SYNONYMS = {
    "rawdata",
    "raw",
    "rawsheet",
    "rawtickets",
    "rawticket",
    "rawexport",
    "taskraw",
    "e2erawdata",
    "escalationsraw",
    "rawdataexport",
    "rawescalation",
    "rawescalations",
}

_NON_RAW_SUMMARY_SHEETS = {
    "taskper1k",
    "dcview",
    "agentview",
    "dexterview",
    "dextertaskper1k",
    "dextercategory3",
    "d1dcview",
    "d1agentview",
    "d1dexterview",
    "samedaydcview",
    "samedayagentview",
    "samedaydexterview",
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


def _format_e2e_date(val: Any) -> Optional[str]:
    """Normalize a date value (datetime, date, Excel serial, or string) to DD-MM-YYYY."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, datetime):
        return val.strftime("%d-%m-%Y")
    if isinstance(val, date):
        return val.strftime("%d-%m-%Y")
    if isinstance(val, (int, float)):
        if math.isnan(val) or math.isinf(val):
            return None
        if 20000 <= val <= 100000:
            return (datetime(1899, 12, 30) + timedelta(days=int(val))).strftime("%d-%m-%Y")
        return None

    val_str = str(val).strip()
    if val_str.lower() in _EMPTY_TOKENS:
        return None

    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(val_str, fmt).strftime("%d-%m-%Y")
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
                return datetime.strptime(matched, fmt).strftime("%d-%m-%Y")
            except ValueError:
                pass
    return None


def _is_delayed_task_row(cat_val: Any, leg_val: Any) -> bool:
    leg_str = _clean_str(leg_val).upper()
    if leg_str in ("DELAYED_DELIVERY", "DELAYED DELIVERY"):
        return True
    cat_norm = " ".join(_clean_str(cat_val).split()).lower()
    return bool(cat_norm) and cat_norm in _DELAYED_CAT3_CLEAN_KEYS


def _effective_leg(cat_val: Any, leg_val: Any) -> str:
    """Normalize a raw row to the counting leg: DELAYED_DELIVERY counts as FORWARD."""
    if _is_delayed_task_row(cat_val, leg_val):
        return "FORWARD"
    leg_str = _clean_str(leg_val).upper()
    if leg_str in ("FORWARD", "REVERSE"):
        return leg_str
    return ""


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
    # 1. Exact synonym match ("raw_data", "raw data", "raw", "Raw_Export", etc.)
    for name in sheet_names:
        if _clean_key(name) in _RAW_SHEET_CLEAN_SYNONYMS:
            return name
    # 2. Substring match on "raw" or "escalat"
    for name in sheet_names:
        name_low = str(name).lower()
        name_ck = _clean_key(name)
        if "raw" in name_low or "escalat" in name_ck:
            if name_ck not in _NON_RAW_SUMMARY_SHEETS:
                return name
    # 3. Header-based detection on non-summary sheets (supports Sheet1, Data, etc.)
    best_sheet: Optional[str] = None
    best_score = 0
    core_positions = {
        RAW_REQUIRED_COLUMNS.index(col)
        for col in ("category_3", "Source_DC", "Dexter", "leg_flag", "Final_Tracking_No", "t_created_date")
    }
    for name in sheet_names:
        if _clean_key(name) in _NON_RAW_SUMMARY_SHEETS:
            continue
        try:
            with open_stream_reader(file_path, sheet_name=name) as (headers, _):
                indices = _resolve_raw_column_indices(headers)
                score = sum(1 for i in indices if i is not None)
                core_hits = sum(1 for pos in core_positions if indices[pos] is not None)
                if core_hits >= 2 and score >= 3 and score > best_score:
                    best_score = score
                    best_sheet = name
        except Exception:
            continue
    if best_sheet is not None:
        return best_sheet
    raise ValueError(
        f"Required raw data sheet ('raw_data', 'raw data', 'raw', etc.) not found in {Path(file_path).name}. "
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
):
    """
    Build shared lookups from raw_df and dexter_df:
    - hierarchy_by_dc: Source_DC -> (Region, City) from first non-empty row per Source_DC
    - dexter_info: dexter_key -> {display, source_dc, ofd, ofp}
    - raw_source_counts: dexter_key -> Counter of non-empty raw Source_DC
    - raw_display: dexter_key -> first seen trimmed Dexter label in raw_df
    """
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
) -> pd.DataFrame:
    """
    Build the dexter_task_per_1k summary DataFrame combining raw task counts
    with Dexter OFD/OFP denominators via FULL OUTER JOIN on Dexter.
    """
    dexter_info, raw_display, resolve_meta = _prepare_dexter_context(
        raw_df, dexter_df, dc_hierarchy_fallback=dc_hierarchy_fallback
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
) -> None:
    """Aggregate OFD/OFP by exact uppercased Source_DC (preserving CAR vs CAR-KHR)."""
    if df is None or df.empty:
        return
    src_col = _find_col(df.columns, ("source_dc", "source dc", "sourcedc", "dc", "dc_code"))
    if not src_col:
        return
    ofd_col = _find_col(df.columns, ("ofd",))
    ofp_col = _find_col(df.columns, ("ofp",))

    s_vals = df[src_col].tolist()
    ofd_vals = df[ofd_col].tolist() if ofd_col else [0] * len(df)
    ofp_vals = df[ofp_col].tolist() if ofp_col else [0] * len(df)

    for s_v, ofd_v, ofp_v in zip(s_vals, ofd_vals, ofp_vals):
        src_str = _clean_str(s_v)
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
) -> pd.DataFrame:
    """
    Build the Source_DC task_per_1k summary DataFrame aligned to e2e_task_per_1k
    (8 columns: Date, Source_DC, OFD, Forward_Task, Fwd_Task_per_1k, OFP,
    Reverse_Task, Rev_Task_per_1k). Counts raw_data by Source_DC without alias
    collapsing (keeping CAR-KHR separate) and prefers Dexter_View grouped by
    Source_DC for unmerged OFD/OFP denominators, falling back to DC_View.
    """
    dc_info: Dict[str, Dict[str, Any]] = {}
    covered_norm_keys: set = set()

    # 1. Prefer Dexter_View grouped by exact Source_DC (preserves CAR vs CAR-KHR)
    has_dexter_denom = dexter_df is not None and not dexter_df.empty
    _collect_dc_denominators(dexter_df, dc_info, covered_norm_keys, skip_covered=False)
    # 2. Fill any remaining DCs (or all DCs when dexter_df is absent) from DC_View
    _collect_dc_denominators(dc_df, dc_info, covered_norm_keys, skip_covered=has_dexter_denom)

    raw_display: Dict[str, str] = {}
    fwd_counts: Counter = Counter()
    rev_counts: Counter = Counter()

    if raw_df is not None and not raw_df.empty:
        src_vals = raw_df["Source_DC"].tolist() if "Source_DC" in raw_df.columns else [None] * len(raw_df)
        leg_vals = raw_df["leg_flag"].tolist() if "leg_flag" in raw_df.columns else [None] * len(raw_df)
        cat_vals = raw_df["category_3"].tolist() if "category_3" in raw_df.columns else [None] * len(raw_df)

        for src_v, leg_v, cat_v in zip(src_vals, leg_vals, cat_vals):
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
) -> pd.DataFrame:
    """
    Build the dexter_category_3 pivot table across all raw_df rows, ordering
    category_3 columns by leg_flag (FORWARD, REVERSE, DELAYED_DELIVERY, then
    alphabetically) plus 'Grand Total'.
    """
    base_cols = ["Date", "Region", "City", "Source_DC", "Dexter"]
    _, raw_display, resolve_meta = _prepare_dexter_context(
        raw_df, dexter_df, dc_hierarchy_fallback=dc_hierarchy_fallback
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


def generate_e2e_task_report(
    task_file: Path,
    output_file: Path,
    conversion_file: Optional[Path] = None,
    sub_type: str = "d-1",
    table_sink: Optional[Callable[[str, pd.DataFrame], None]] = None,
    dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None,
    dc_view_fallback: Optional[pd.DataFrame] = None,
    dexter_view_fallback: Optional[pd.DataFrame] = None,
    agent_lookup_fn: Optional[Callable[[List[str]], Dict[str, Tuple[str, str]]]] = None,
) -> Path:
    """
    Generate the E2E Task Report workbook.
    - With conversion_file: writes 7 tabs ({prefix} DC_View, {prefix} Agent_View,
      {prefix} Dexter_View, task_per_1k, dexter_task_per_1k, dexter_category_3, raw_data).
    - Without conversion_file: writes 4 tabs (task_per_1k, dexter_task_per_1k,
      dexter_category_3, raw_data).
    Builds BOTH Source_DC (task_per_1k) and Dexter (dexter_task_per_1k) directly
    from the raw data sheet + Conversion summary views (with optional Supabase fallback).
    """
    task_path = Path(task_file)
    out_path = Path(output_file)
    prefix = _resolve_prefix(sub_type)

    log.info(f"Generating {prefix} E2E Task Report for: {task_path.name}")

    wb = Workbook(write_only=True)
    df_dc: Optional[pd.DataFrame] = dc_view_fallback
    df_dexter: Optional[pd.DataFrame] = dexter_view_fallback

    if conversion_file is not None:
        conv_dc, df_agent, conv_dexter = _load_conversion_views(Path(conversion_file), prefix)
        if conv_dc is not None:
            df_dc = conv_dc
        if conv_dexter is not None:
            df_dexter = conv_dexter

        if df_dc is not None:
            _write_df_to_write_only_sheet(
                wb, f"{prefix} DC_View", df_dc, pct_thresholds=_DC_PCT_THRESHOLDS
            )
            if table_sink is not None:
                table_sink("dc_view", df_dc)

        if df_agent is not None:
            _write_df_to_write_only_sheet(
                wb, f"{prefix} Agent_View", df_agent, pct_thresholds=_AGENT_PCT_THRESHOLDS
            )
            if table_sink is not None:
                table_sink("agent_view", df_agent)
            del df_agent
            gc.collect()

        if df_dexter is not None:
            _write_df_to_write_only_sheet(
                wb, f"{prefix} Dexter_View", df_dexter, pct_thresholds=_DC_PCT_THRESHOLDS
            )
            if table_sink is not None:
                table_sink("dexter_view", df_dexter)

    raw_df = extract_filtered_raw_data(task_path)
    report_date = extract_e2e_task_report_date(task_path) or _extract_date_from_df(
        raw_df, ("t_created_date", "date")
    )

    task_df = build_source_dc_task_per_1k(
        raw_df,
        df_dc,
        dexter_df=df_dexter,
        report_date=report_date,
        dc_hierarchy_fallback=dc_hierarchy_fallback,
    )
    if df_dc is not None:
        del df_dc
        gc.collect()

    _write_df_to_write_only_sheet(wb, "task_per_1k", task_df)
    if table_sink is not None:
        table_sink("task_per_1k", task_df)
    del task_df
    gc.collect()

    df_dexter_1k = build_dexter_task_per_1k(
        raw_df, df_dexter, report_date, dc_hierarchy_fallback=dc_hierarchy_fallback
    )
    _write_df_to_write_only_sheet(wb, "dexter_task_per_1k", df_dexter_1k)
    if table_sink is not None:
        table_sink("dexter_task_per_1k", df_dexter_1k)
    del df_dexter_1k
    gc.collect()

    df_dexter_cat3 = build_dexter_category_3(
        raw_df, df_dexter, report_date, dc_hierarchy_fallback=dc_hierarchy_fallback
    )
    if df_dexter is not None:
        del df_dexter
        gc.collect()
    _write_df_to_write_only_sheet(wb, "dexter_category_3", df_dexter_cat3)
    if table_sink is not None:
        table_sink("dexter_category_3", df_dexter_cat3)
    del df_dexter_cat3
    gc.collect()

    if agent_lookup_fn is not None and len(raw_df) > 0:
        cols_lower = {str(c).strip().lower(): c for c in raw_df.columns}
        seen_trks: List[str] = []
        seen_set = set()
        c_name = cols_lower.get("final_tracking_no")
        c_leg = cols_lower.get("leg_flag")
        if c_name:
            legs_list = raw_df[c_leg].tolist() if c_leg else [""] * len(raw_df)
            for v, leg_v in zip(raw_df[c_name].tolist(), legs_list):
                if not _is_matchable_leg(leg_v):
                    continue
                s = str(v or "").strip()
                if s and s.lower() not in ("nan", "none") and s not in seen_set:
                    seen_set.add(s)
                    seen_trks.append(s)
        try:
            agent_map = agent_lookup_fn(seen_trks) if seen_trks else {}
        except Exception as lookup_err:
            log.warning(f"Agent snapshot lookup failed (continuing without enrichment): {lookup_err}")
            agent_map = {}
        raw_df = enrich_raw_with_agent_lookup(raw_df, agent_map or {})
    elif agent_lookup_fn is not None:
        raw_df = enrich_raw_with_agent_lookup(raw_df, {})

    _write_df_to_write_only_sheet(wb, "raw_data", raw_df)
    if table_sink is not None:
        table_sink("raw_data", raw_df)
    del raw_df
    gc.collect()

    out_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(out_path)
    wb.close()
    gc.collect()

    log.info(f"Saved E2E Task Report to: {out_path.name}")
    return out_path
