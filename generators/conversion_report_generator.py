#!/usr/bin/env python3
"""
Conversion Report Generator Module
==================================
Streams 'E2E_DC' and 'Agent_view' from input Excel files, processes all DCs
with alias normalization, computes percentages and conditional color thresholds,
and writes the formatted Conversion Report workbook.
"""

import sys
import re
import math
import logging
from datetime import datetime, date
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
import pandas as pd
from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from config.dc_config import normalize_dc_code
from core.stream_engine import get_sheet_names, open_stream_reader

PCT_COLS_DC = ["Succ_pickup%", "Succ_del%", "COD_Succ_del%", "PP_Succ_del%"]

HEADER_FILL = PatternFill(start_color="1F4E79", end_color="1F4E79", fill_type="solid")
HEADER_FONT = Font(bold=True, color="FFFFFF", size=11)
THIN_BORDER = Border(
    left=Side(style="thin"),
    right=Side(style="thin"),
    top=Side(style="thin"),
    bottom=Side(style="thin"),
)
CENTER = Alignment(horizontal="center", vertical="center")

FILL_RED = PatternFill(start_color="FFC7CE", end_color="FFC7CE", fill_type="solid")
FILL_YELLOW = PatternFill(start_color="FFEB9C", end_color="FFEB9C", fill_type="solid")
FILL_GREEN = PatternFill(start_color="C6EFCE", end_color="C6EFCE", fill_type="solid")
FONT_RED = Font(color="9C0006")
FONT_YELLOW = Font(color="9C6500")
FONT_GREEN = Font(color="006100")

log = logging.getLogger("conversion_report_server.conversion_report")


def _rows_to_dataframe(headers: List[str], row_iter) -> pd.DataFrame:
    """Materialize streamed rows into a DataFrame while aligning row widths to headers."""
    col_count = len(headers)
    rows = []
    for r in row_iter:
        if not r or not any(c is not None and str(c).strip() != "" for c in r):
            continue
        if len(r) < col_count:
            rows.append(list(r) + [None] * (col_count - len(r)))
        elif len(r) > col_count:
            rows.append(list(r[:col_count]))
        else:
            rows.append(list(r))
    return pd.DataFrame(rows, columns=headers)


def _find_col(columns, candidates: Tuple[str, ...]) -> Optional[str]:
    """Return the first column name matching any candidate (case-insensitive, trimmed)."""
    cand_set = {c.lower() for c in candidates}
    for col in columns:
        if str(col).strip().lower() in cand_set:
            return col
    return None


def _format_date(val: Any) -> Optional[str]:
    if isinstance(val, (datetime, date)):
        return val.strftime("%d-%m-%Y")
    val_str = str(val).strip()
    for fmt in (
        "%Y-%m-%d",
        "%d-%m-%Y",
        "%d/%m/%Y",
        "%m/%d/%Y",
        "%Y/%m/%d",
        "%d-%b-%Y",
        "%d-%B-%Y",
        "%Y-%m-%d %H:%M:%S",
    ):
        try:
            return datetime.strptime(val_str, fmt).strftime("%d-%m-%Y")
        except ValueError:
            pass
    date_match = re.search(
        r"(\d{4}-\d{2}-\d{2})|(\d{2}-\d{2}-\d{4})|(\d{2}/\d{2}/\d{4})", val_str
    )
    if date_match:
        matched = date_match.group(0)
        for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%d/%m/%Y"):
            try:
                return datetime.strptime(matched, fmt).strftime("%d-%m-%Y")
            except ValueError:
                pass
    return None


def extract_report_date_from_agent_view(input_file: Path) -> Optional[str]:
    """
    Extracts the report date from the 'Date' column of the 'Agent_view' tab.
    Returns normalized date string (e.g. '26-11-2026') or None if not found.
    """
    try:
        with open_stream_reader(input_file, sheet_name="Agent_view") as (headers, row_iter):
            date_col_idx = 0
            for c_idx, h in enumerate(headers):
                if h and "date" in str(h).strip().lower():
                    date_col_idx = c_idx
                    break

            for row in row_iter:
                if len(row) > date_col_idx:
                    val = row[date_col_idx]
                    if val is not None and str(val).strip() not in ("", "None", "nan", "NaT"):
                        return _format_date(val)
                elif len(row) > 0:
                    val = row[0]
                    if val is not None and str(val).strip() not in ("", "None", "nan", "NaT"):
                        return _format_date(val)
        return None
    except Exception as e:
        log.warning(f"Could not extract report date: {e}")
        return None


def _clean_pct_val(val: Any) -> float:
    if val is None or val == "" or pd.isna(val):
        return 0.0
    had_pct = False
    if isinstance(val, str):
        had_pct = "%" in val
        val_clean = val.rstrip("%").strip()
        try:
            val = float(val_clean)
        except ValueError:
            return 0.0
    else:
        try:
            val = float(val)
        except (ValueError, TypeError):
            return 0.0

    if had_pct or val > 1.0:
        return val / 100.0
    return val


def build_dc_view(input_file: Path) -> pd.DataFrame:
    """Build DC_View DataFrame from 'E2E_DC' for all DCs with alias consolidation."""
    with open_stream_reader(input_file, sheet_name="E2E_DC") as (headers, row_iter):
        df = _rows_to_dataframe(headers, row_iter)

    dc_col = _find_col(df.columns, ("source_dc", "source dc", "dc", "sourcedc", "hub"))
    if dc_col and dc_col != "Source_DC":
        df.rename(columns={dc_col: "Source_DC"}, inplace=True)

    if "Source_DC" in df.columns:
        df["Source_DC"] = df["Source_DC"].apply(normalize_dc_code)
        df = df[df["Source_DC"] != ""].copy()

    count_cols = [
        "L4D",
        "#Stores",
        "OFP",
        "Picked-up",
        "OFD",
        "Success_Del",
        "OFD_COD",
        "OFD_PP",
        "cod_del_update",
        "pp_del_update",
    ]
    for col in count_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    if "Source_DC" in df.columns and df["Source_DC"].duplicated().any():
        agg_dict = {}
        for col in df.columns:
            if col == "Source_DC":
                continue
            elif col in count_cols:
                agg_dict[col] = "sum"
            elif col in PCT_COLS_DC:
                continue
            else:
                agg_dict[col] = "first"
        df = df.groupby("Source_DC", as_index=False).agg(agg_dict)

        if "Picked-up" in df.columns and "OFP" in df.columns:
            ofp_denom = df["OFP"].replace(0, float("nan"))
            df["Succ_pickup%"] = (df["Picked-up"] / ofp_denom).astype("float64").round(4).fillna(0.0)
        if "Success_Del" in df.columns and "OFD" in df.columns:
            ofd_denom = df["OFD"].replace(0, float("nan"))
            df["Succ_del%"] = (df["Success_Del"] / ofd_denom).astype("float64").round(4).fillna(0.0)
        if "cod_del_update" in df.columns and "OFD_COD" in df.columns:
            ofd_cod_denom = df["OFD_COD"].replace(0, float("nan"))
            df["COD_Succ_del%"] = (df["cod_del_update"] / ofd_cod_denom).astype("float64").round(4).fillna(0.0)
        if "pp_del_update" in df.columns and "OFD_PP" in df.columns:
            ofd_pp_denom = df["OFD_PP"].replace(0, float("nan"))
            df["PP_Succ_del%"] = (df["pp_del_update"] / ofd_pp_denom).astype("float64").round(4).fillna(0.0)
    else:
        for col in PCT_COLS_DC:
            if col in df.columns:
                df[col] = df[col].apply(_clean_pct_val)

        if "Picked-up" in df.columns and "OFP" in df.columns:
            if "Succ_pickup%" not in df.columns or df["Succ_pickup%"].sum() == 0:
                ofp_denom = df["OFP"].replace(0, float("nan"))
                df["Succ_pickup%"] = (df["Picked-up"] / ofp_denom).astype("float64").round(4).fillna(0.0)

    return df


def _build_agent_view_and_map(input_file: Path) -> Tuple[pd.DataFrame, Dict[str, str]]:
    """Stream 'Agent_view' once and return (Agent_View DataFrame, raw DC -> Source_DC map)."""
    with open_stream_reader(input_file, sheet_name="Agent_view") as (headers, row_iter):
        df = _rows_to_dataframe(headers, row_iter)

    # Capture raw DC -> Source_DC mapping before any normalize_dc_code aliasing
    dc_source_map: Dict[str, str] = {}
    raw_dc_col = _find_col(df.columns, ("dc",))
    raw_src_col = _find_col(df.columns, ("source_dc", "source dc", "sourcedc"))
    if raw_dc_col and raw_src_col:
        empty_tokens = {"", "none", "nan", "nat"}
        for dc_val, src_val in zip(df[raw_dc_col].tolist(), df[raw_src_col].tolist()):
            if dc_val is None or src_val is None:
                continue
            dc_key = str(dc_val).strip().upper()
            src_clean = str(src_val).strip()
            if dc_key.lower() in empty_tokens or src_clean.lower() in empty_tokens:
                continue
            if dc_key not in dc_source_map:
                dc_source_map[dc_key] = src_clean

    # Prefer Source_DC over DC when both are present
    dc_col = _find_col(df.columns, ("source_dc", "source dc", "sourcedc"))
    if not dc_col:
        dc_col = _find_col(df.columns, ("dc", "hub"))
    if dc_col and dc_col != "Source_DC":
        df.rename(columns={dc_col: "Source_DC"}, inplace=True)

    if "Source_DC" in df.columns:
        df["Source_DC"] = df["Source_DC"].apply(normalize_dc_code)

    for extra_col in ["Total OFP", "Total OFD"]:
        if extra_col in df.columns:
            df.drop(columns=[extra_col], inplace=True)

    del_col = None
    if "del_update" in df.columns:
        del_col = "del_update"
    elif "del_ppdate" in df.columns:
        del_col = "del_ppdate"

    cols_to_coerce = ["OFP", "Picked-up", "OFD"]
    if del_col:
        cols_to_coerce.append(del_col)

    for col in cols_to_coerce:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    if "OFP" in df.columns and "Picked-up" in df.columns:
        ofp_denom = df["OFP"].replace(0, float("nan"))
        df["REV %"] = (df["Picked-up"] / ofp_denom).astype("float64").round(4).fillna(0.0)

    if "OFD" in df.columns and del_col and del_col in df.columns:
        ofd_denom = df["OFD"].replace(0, float("nan"))
        df["FWD %"] = (df[del_col] / ofd_denom).astype("float64").round(4).fillna(0.0)

    return df, dc_source_map


def build_agent_view(input_file: Path) -> pd.DataFrame:
    """Build Agent_View DataFrame from 'Agent_view' for all DCs."""
    return _build_agent_view_and_map(input_file)[0]


def build_dexter_view(
    input_file: Path,
    dc_source_map: Optional[Dict[str, str]] = None,
) -> Optional[pd.DataFrame]:
    """Build Dexter_View DataFrame from 'E2E_Dexter' if present, prepending Source_DC from Agent_view."""
    sheet_names = get_sheet_names(input_file)
    matched_sheet = None
    for name in sheet_names:
        if str(name).strip().lower().replace(" ", "_").replace("-", "_") == "e2e_dexter":
            matched_sheet = name
            break

    if not matched_sheet:
        return None

    if dc_source_map is None:
        has_agent_view = any(
            str(name).strip().lower().replace(" ", "_").replace("-", "_") == "agent_view"
            for name in sheet_names
        )
        if has_agent_view:
            try:
                dc_source_map = _build_agent_view_and_map(input_file)[1]
            except Exception:
                dc_source_map = {}
        else:
            dc_source_map = {}

    with open_stream_reader(input_file, sheet_name=matched_sheet) as (headers, row_iter):
        df = _rows_to_dataframe(headers, row_iter)

    pct_lookup = {col.lower() for col in PCT_COLS_DC}
    for col in df.columns:
        if str(col).strip().lower() in pct_lookup:
            df[col] = df[col].apply(_clean_pct_val)

    dc_col = _find_col(df.columns, ("dc", "dexter"))
    if dc_col and "Source_DC" not in df.columns:
        mapped_sources = [
            "" if val is None else dc_source_map.get(str(val).strip().upper(), "")
            for val in df[dc_col].tolist()
        ]
        df.insert(0, "Source_DC", mapped_sources)

    return df


def _pct_fill_font(value: float, thresholds: Tuple[float, float]):
    lo, mid = thresholds
    if value < lo:
        return FILL_RED, FONT_RED
    elif value < mid:
        return FILL_YELLOW, FONT_YELLOW
    else:
        return FILL_GREEN, FONT_GREEN


def style_sheet(ws, pct_cols: Optional[Dict[str, Tuple[float, float]]] = None) -> None:
    pct_cols = pct_cols or {}
    for cell in ws[1]:
        cell.fill = HEADER_FILL
        cell.font = HEADER_FONT
        cell.alignment = CENTER
        cell.border = THIN_BORDER

    for row in ws.iter_rows(min_row=2, max_row=ws.max_row, max_col=ws.max_column):
        for cell in row:
            cell.border = THIN_BORDER
            cell.alignment = Alignment(horizontal="center")
            if cell.column_letter in pct_cols:
                if isinstance(cell.value, (int, float)):
                    if not math.isfinite(cell.value):
                        cell.value = 0.0
                    thresholds = pct_cols[cell.column_letter]
                    fill, font = _pct_fill_font(cell.value, thresholds)
                    cell.fill = fill
                    cell.font = font
                    cell.number_format = "0.0%"
            else:
                if isinstance(cell.value, (int, float)):
                    if not math.isfinite(cell.value):
                        cell.value = 0
                        cell.number_format = "0"
                    elif isinstance(cell.value, float) and abs(cell.value - round(cell.value)) < 1e-9:
                        cell.value = int(round(cell.value))
                        cell.number_format = "0"
                    elif isinstance(cell.value, int):
                        cell.number_format = "0"
                    elif isinstance(cell.value, float):
                        cell.number_format = "0.00"

    ws.auto_filter.ref = ws.dimensions


def _col_letter_by_name(ws, col_name: str) -> Optional[str]:
    for cell in ws[1]:
        if cell.value and str(cell.value).strip().lower() == col_name.strip().lower():
            return cell.column_letter
    return None


def generate_conversion_report(input_file: Path, output_file: Path, sub_type: str = "sameday") -> Path:
    clean_sub = str(sub_type).strip().lower() if sub_type else "sameday"
    if clean_sub in ("d1", "d-1", "d_1", "nextday"):
        prefix = "D-1"
    elif clean_sub == "sameday":
        prefix = "Sameday"
    else:
        prefix = str(sub_type).strip()

    log.info(f"Generating {prefix} Conversion Report for: {input_file.name}")

    df_dc = build_dc_view(input_file)
    df_agent, dc_source_map = _build_agent_view_and_map(input_file)
    df_dexter = build_dexter_view(input_file, dc_source_map=dc_source_map)

    wb = Workbook()

    # 1. DC View tab
    ws_dc = wb.active
    ws_dc.title = f"{prefix} DC_View"
    ws_dc.append(list(df_dc.columns))
    for row in df_dc.itertuples(index=False):
        ws_dc.append(list(row))

    dc_pct_cols: Dict[str, Tuple[float, float]] = {}
    for col, thresholds in [
        ("Succ_pickup%", (0.85, 0.90)),
        ("Succ_del%", (0.85, 0.90)),
        ("COD_Succ_del%", (0.85, 0.90)),
        ("PP_Succ_del%", (0.85, 0.90)),
    ]:
        letter = _col_letter_by_name(ws_dc, col)
        if letter:
            dc_pct_cols[letter] = thresholds

    style_sheet(ws_dc, dc_pct_cols)

    # 2. Agent View tab
    ws_agent = wb.create_sheet(title=f"{prefix} Agent_View")
    ws_agent.append(list(df_agent.columns))
    for row in df_agent.itertuples(index=False):
        ws_agent.append(list(row))

    agent_pct_cols: Dict[str, Tuple[float, float]] = {}
    for col, thresholds in [
        ("REV %", (0.85, 0.90)),
        ("FWD %", (0.85, 0.90)),
    ]:
        letter = _col_letter_by_name(ws_agent, col)
        if letter:
            agent_pct_cols[letter] = thresholds

    style_sheet(ws_agent, agent_pct_cols)

    # 3. Dexter View tab (optional)
    if df_dexter is not None:
        ws_dexter = wb.create_sheet(title=f"{prefix} Dexter_View")
        ws_dexter.append(list(df_dexter.columns))
        for row in df_dexter.itertuples(index=False):
            ws_dexter.append(list(row))

        dexter_pct_cols: Dict[str, Tuple[float, float]] = {}
        for col in PCT_COLS_DC:
            letter = _col_letter_by_name(ws_dexter, col)
            if letter:
                dexter_pct_cols[letter] = (0.85, 0.90)

        style_sheet(ws_dexter, pct_cols=dexter_pct_cols)

    output_file.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output_file)
    wb.close()

    log.info(f"Saved {prefix} Conversion Report to: {output_file.name}")
    return output_file
