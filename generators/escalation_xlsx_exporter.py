#!/usr/bin/env python3
"""
Escalation BI Multi-Tab Styled Excel (.xlsx) Exporter
=====================================================
Generates Swiss Daylight styled, formula-backed `.xlsx` workbooks matching
`GRM-UBL_2026-12-18_Verification.xlsx` for every Escalation BI view:
  - overview   : Summary + Trends + Region/CL/AL + Source DC + Hubs + Category 3 (+ Weekly_Hubs)
  - hierarchy  : Summary + By_Region + By_CL + By_AL + All_Hubs + Category_3
  - al         : Summary (live formulas) + Source_DCs + AL_Hubs + Agent_Defaulters + Tickets
  - source_dc  : Summary + Source_DC_Summary + Child_Hubs + Daily_Trend (+ Tickets if single DC)
  - hubs       : Summary + Hub_Ledger + Data_Hygiene_Issues
  - weekly     : Summary + Weekly_Matrix + Chronic_Breachers
  - cat3       : Summary + All_Category_3 + Cat3_Daily_Trend + Cross_Pivot_Matrix
  - audit      : Summary + Tickets + Backlog_Summary + Unmapped_Hubs
  - hub_detail : Summary (live COUNTIF/COUNTIFS/SUMIF/EI/Reconciliation) + Agent_Defaulters + Tickets
  - pivot      : Summary + Cross_Pivot_Matrix + Tickets
"""

import io
import re
from collections import Counter
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

from core.supabase_store import SupabaseStore, _to_clean_str, normalize_iso_date

FWD_THRESHOLD = 2.49
REV_THRESHOLD = 6.1
MAX_RAW_TICKETS = 25000

VALID_EXPORT_VIEWS = (
    "overview",
    "hierarchy",
    "cl",
    "al",
    "source_dc",
    "hubs",
    "weekly",
    "cat3",
    "audit",
    "hub_detail",
    "source_dc_detail",
    "region_detail",
    "cl_detail",
    "al_detail",
    "agent_detail",
    "pivot",
    "agents",
)

# Swiss Daylight Palette
_NAVY = "0F172A"
_BLUE = "2563EB"
_SLATE_HDR = "475569"
_SLATE_BG = "F1F5F9"
_ALT_BG = "F8FAFC"
_BORDER = "CBD5E1"
_ROSE_BG = "FFE4E6"
_ROSE_TX = "BE123C"
_AMBER_BG = "FEF3C7"
_AMBER_TX = "B45309"
_EMER_BG = "D1FAE5"
_EMER_TX = "047857"

_THIN = Side(border_style="thin", color=_BORDER)
_BORDER_ALL = Border(left=_THIN, right=_THIN, top=_THIN, bottom=_THIN)

_F_TITLE = Font(name="Calibri", size=14, bold=True, color=_NAVY)
_F_SUB = Font(name="Calibri", size=10, italic=True, color="475569")
_F_SEC = Font(name="Calibri", size=11, bold=True, color=_NAVY)
_F_HDR = Font(name="Calibri", size=10, bold=True, color="FFFFFF")
_F_BOLD = Font(name="Calibri", size=10, bold=True, color=_NAVY)
_F_REG = Font(name="Calibri", size=10, color=_NAVY)
_F_ROSE = Font(name="Calibri", size=10, bold=True, color=_ROSE_TX)
_F_AMBER = Font(name="Calibri", size=10, bold=True, color=_AMBER_TX)
_F_EMER = Font(name="Calibri", size=10, bold=True, color=_EMER_TX)

_FILL_HDR = PatternFill("solid", fgColor=_NAVY)
_FILL_BLUE = PatternFill("solid", fgColor=_BLUE)
_FILL_SLATE = PatternFill("solid", fgColor=_SLATE_HDR)
_FILL_SEC = PatternFill("solid", fgColor=_SLATE_BG)
_FILL_ALT = PatternFill("solid", fgColor=_ALT_BG)
_FILL_ROSE = PatternFill("solid", fgColor=_ROSE_BG)
_FILL_AMBER = PatternFill("solid", fgColor=_AMBER_BG)
_FILL_EMER = PatternFill("solid", fgColor=_EMER_BG)

_ALIGN_CENTER = Alignment(horizontal="center", vertical="center", wrap_text=True)
_ALIGN_LEFT = Alignment(horizontal="left", vertical="center")
_ALIGN_RIGHT = Alignment(horizontal="right", vertical="center")

_SAFETY_RE = re.compile(
    r"abuse|harassment|children|trespass|racial|religious|physical|verbal|non-official|threat",
    re.IGNORECASE,
)

_TICKET_COLS: List[Tuple[str, str, int]] = [
    ("Date", "report_date", 12),
    ("Tracking No", "final_tracking_no", 18),
    ("Agent Name", "agent_name", 20),
    ("Casper FHR ID", "casper_fhr_id", 15),
    ("Fwd Tracking", "fwd_tracking_no", 18),
    ("Rev Tracking", "rev_tracking_no", 18),
    ("Leg", "leg_flag", 18),
    ("Category 3", "category_3", 36),
    ("Status", "status_status", 14),
    ("Source DC", "source_dc", 12),
    ("Dexter", "dexter", 13),
    ("Region", "region", 11),
    ("City", "city", 13),
    ("AL", "al", 14),
    ("CL", "cl", 15),
]


def _safe_filename_part(val: Any) -> str:
    s = re.sub(r"[^A-Za-z0-9_-]+", "_", str(val or "").strip()).strip("_")
    return s[:40] if s else ""


def _ei_num(tasks: int, vol: int) -> Optional[float]:
    return round((tasks / vol) * 1000.0, 2) if vol > 0 else None


def _is_delayed_row(row: Dict[str, Any]) -> bool:
    return str(row.get("leg_flag") or "").strip().upper() == "DELAYED_DELIVERY"


def _is_not_reached_dc_row(row: Dict[str, Any]) -> bool:
    """Deprecated helper retained for compatibility; DELAYED_DELIVERY is now excluded from EI."""
    return False


def _style_header_row(ws, row_idx: int, ncols: int, fill: PatternFill = _FILL_HDR, start_col: int = 1) -> None:
    for c in range(start_col, start_col + ncols):
        cell = ws.cell(row=row_idx, column=c)
        cell.font = _F_HDR
        cell.fill = fill
        cell.alignment = _ALIGN_CENTER
        cell.border = _BORDER_ALL
    ws.row_dimensions[row_idx].height = 24


def _section_banner(ws, row_idx: int, text: str, end_col: int, start_col: int = 1) -> None:
    c = ws.cell(row=row_idx, column=start_col, value=text)
    c.font = _F_SEC
    c.fill = _FILL_SEC
    c.alignment = _ALIGN_LEFT
    if end_col > start_col:
        ws.merge_cells(
            start_row=row_idx, start_column=start_col, end_row=row_idx, end_column=end_col
        )
    for col in range(start_col, end_col + 1):
        ws.cell(row=row_idx, column=col).fill = _FILL_SEC
        ws.cell(row=row_idx, column=col).border = _BORDER_ALL
    ws.row_dimensions[row_idx].height = 20


def _apply_ei_badge(cell, val: Optional[float], threshold: float) -> None:
    if val is None:
        cell.value = None
        cell.alignment = _ALIGN_CENTER
        return
    cell.value = float(val)
    cell.number_format = "0.00"
    if val > threshold:
        cell.fill = _FILL_ROSE
        cell.font = _F_ROSE
    else:
        cell.fill = _FILL_EMER
        cell.font = _F_EMER


def _auto_col_widths(ws, widths: Dict[int, int]) -> None:
    for col_idx, w in widths.items():
        ws.column_dimensions[get_column_letter(col_idx)].width = w


def _write_generic_table_sheet(
    wb: Workbook,
    title: str,
    headers: Sequence[Tuple[str, int, str]],
    rows: Sequence[Sequence[Any]],
    banner_title: Optional[str] = None,
    banner_sub: Optional[str] = None,
    hdr_fill: PatternFill = _FILL_HDR,
    ei_cols: Optional[Dict[int, float]] = None,
    total_row: Optional[Sequence[Any]] = None,
) -> Any:
    """Write a formatted flat table sheet with freeze panes, auto-filter, and typed values."""
    ws = wb.create_sheet(title=title[:31])
    start_row = 1
    if banner_title:
        ws.cell(row=1, column=1, value=banner_title).font = _F_TITLE
        start_row = 2
    if banner_sub:
        ws.cell(row=start_row, column=1, value=banner_sub).font = _F_SUB
        start_row += 1
    if banner_title or banner_sub:
        start_row += 1

    hdr_row = start_row
    for ci, (label, width, _) in enumerate(headers, start=1):
        ws.cell(row=hdr_row, column=ci, value=label)
        ws.column_dimensions[get_column_letter(ci)].width = width
    _style_header_row(ws, hdr_row, len(headers), fill=hdr_fill)

    ei_map = ei_cols or {}
    for offset, vals in enumerate(rows):
        ri = hdr_row + 1 + offset
        is_alt = offset % 2 == 1
        for ci, val in enumerate(vals, start=1):
            cell = ws.cell(row=ri, column=ci, value=val)
            cell.font = _F_REG
            cell.border = _BORDER_ALL
            if is_alt:
                cell.fill = _FILL_ALT
            if ci in ei_map and isinstance(val, (int, float)):
                _apply_ei_badge(cell, float(val), ei_map[ci])
            else:
                fmt = headers[ci - 1][2]
                if fmt and isinstance(val, (int, float)):
                    cell.number_format = fmt
                if fmt == "center":
                    cell.alignment = _ALIGN_CENTER

    last_data_row = hdr_row + len(rows)
    if total_row:
        tr = last_data_row + 1
        for ci, val in enumerate(total_row, start=1):
            cell = ws.cell(row=tr, column=ci, value=val)
            cell.font = _F_BOLD
            cell.fill = _FILL_SEC
            cell.border = _BORDER_ALL
            fmt = headers[ci - 1][2]
            if fmt and fmt != "center" and (isinstance(val, (int, float)) or (isinstance(val, str) and val.startswith("="))):
                cell.number_format = fmt

    ws.freeze_panes = f"A{hdr_row + 1}"
    if rows:
        ws.auto_filter.ref = f"A{hdr_row}:{get_column_letter(len(headers))}{last_data_row}"
    return ws


def _write_ticket_sheet(
    wb: Workbook,
    title: str,
    rows: Sequence[Dict[str, Any]],
    hdr_fill: PatternFill,
    capped_note: Optional[str] = None,
) -> Any:
    ws = wb.create_sheet(title=title[:31])
    for ci, (label, _, w) in enumerate(_TICKET_COLS, start=1):
        ws.cell(row=1, column=ci, value=label)
        ws.column_dimensions[get_column_letter(ci)].width = w
    _style_header_row(ws, 1, len(_TICKET_COLS), fill=hdr_fill)

    sorted_rows = sorted(
        rows,
        key=lambda r: (
            str(r.get("report_date") or ""),
            str(r.get("leg_flag") or ""),
            str(r.get("category_3") or ""),
            str(r.get("final_tracking_no") or ""),
        ),
    )
    for ri, row in enumerate(sorted_rows, start=2):
        is_alt = ri % 2 == 1
        for ci, (_, key, _) in enumerate(_TICKET_COLS, start=1):
            val = row.get(key)
            if key == "final_tracking_no" and not val:
                val = row.get("fwd_tracking_no") or row.get("rev_tracking_no") or ""
            cell = ws.cell(row=ri, column=ci, value=val)
            cell.font = _F_REG
            cell.border = _BORDER_ALL
            if is_alt:
                cell.fill = _FILL_ALT
            if key == "leg_flag":
                cell.alignment = _ALIGN_CENTER

    if capped_note:
        nr = len(sorted_rows) + 2
        c = ws.cell(row=nr, column=1, value=capped_note)
        c.font = _F_SUB

    ws.freeze_panes = "A2"
    ws.auto_filter.ref = f"A1:{get_column_letter(len(_TICKET_COLS))}{max(2, len(sorted_rows) + 1)}"
    return ws


def _fetch_raw_tickets_split(
    store: SupabaseStore,
    start_date: Optional[str],
    end_date: Optional[str],
    filters: Dict[str, Any],
    max_rows: int = MAX_RAW_TICKETS,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], bool]:
    """Fetch raw tickets and split into non-delayed (EI) vs DELAYED_DELIVERY (audit only)."""
    raw_filters: Dict[str, Any] = {}
    for k in ("region", "city", "al", "cl", "source_dc", "dexter", "category_3", "leg_flag", "status_status"):
        if filters.get(k):
            raw_filters[k] = filters[k]
    if "leg" in filters and "leg_flag" not in raw_filters and str(filters["leg"]).upper() in ("FORWARD", "REVERSE"):
        raw_filters["leg_flag"] = str(filters["leg"]).upper()

    rows, total_count = store.query_raw_search_with_count(
        start_date=start_date,
        end_date=end_date,
        filters=raw_filters or None,
        limit=max_rows,
        offset=0,
        exclude_delayed=False,
    )
    capped = total_count > len(rows) or len(rows) >= max_rows
    non_delayed = [r for r in rows if not _is_delayed_row(r) and not _is_not_reached_dc_row(r)]
    delayed = [r for r in rows if _is_delayed_row(r) and not _is_not_reached_dc_row(r)]
    return non_delayed, delayed, capped


def _build_ticket_summary_sheet(
    wb: Workbook,
    title_text: str,
    subtitle_text: str,
    meta_pairs: Sequence[Tuple[str, Any]],
    ofd: int,
    ofp: int,
    fwd_fallback: int,
    rev_fallback: int,
    cat3_rows: Sequence[Dict[str, Any]],
    non_delayed: Sequence[Dict[str, Any]],
    delayed: Sequence[Dict[str, Any]],
    reconciliation_rows: Optional[Sequence[Tuple[str, Any, Any, Any, Any]]] = None,
    counts_only: bool = False,
) -> None:
    """Build the signature Swiss Daylight Summary sheet with live Excel formulas."""
    ws = wb.active
    ws.title = "Summary"
    ws["A1"] = title_text
    ws["A1"].font = _F_TITLE
    ws["A2"] = subtitle_text
    ws["A2"].font = _F_SUB

    _section_banner(ws, 4, "1. Scope Metadata & Headline KPIs", 4, 1)
    for ci, h in enumerate(("Metric", "Value", "Formula / Threshold", "Status"), start=1):
        ws.cell(row=5, column=ci, value=h)
    _style_header_row(ws, 5, 4)

    has_tickets = (len(non_delayed) + len(delayed)) > 0
    all_tickets_count = len(non_delayed) + len(delayed)
    tk_last = max(2, all_tickets_count + 1)

    r_idx = 6
    for label, val in meta_pairs:
        c1 = ws.cell(row=r_idx, column=1, value=label)
        c2 = ws.cell(row=r_idx, column=2, value=val)
        c3 = ws.cell(row=r_idx, column=3, value="")
        c4 = ws.cell(row=r_idx, column=4, value="")
        c1.font = _F_REG
        c2.font = _F_REG
        for c in (c1, c2, c3, c4):
            c.border = _BORDER_ALL
            if r_idx % 2 == 1:
                c.fill = _FILL_ALT
        r_idx += 1

    if counts_only:
        r_fwd = r_idx
        r_rev = r_idx + 1
        r_tot = r_idx + 2
        r_del = r_idx + 3
        r_raw = r_idx + 4

        fwd_val = (
            f'=COUNTIF(Tickets!$G$2:$G${tk_last},"FORWARD")'
            if has_tickets
            else fwd_fallback
        )
        rev_val = f'=COUNTIF(Tickets!$G$2:$G${tk_last},"REVERSE")' if has_tickets else rev_fallback
        del_val = f'=COUNTIF(Tickets!$G$2:$G${tk_last},"DELAYED_DELIVERY")' if has_tickets else 0
        tot_status = (
            f'=IF(B{r_tot}+B{r_del}=COUNTA(Tickets!$B$2:$B${tk_last}),"MATCH","CHECK")'
            if has_tickets
            else "SUMMARY"
        )
        kpi_defs = [
            (r_fwd, "Forward Tasks (excl. Delayed)", fwd_val, "FORWARD only (DELAYED_DELIVERY excluded)" if has_tickets else "Server summary", "", "#,##0", None),
            (r_rev, "Reverse Tasks", rev_val, "REVERSE only" if has_tickets else "Server summary", "", "#,##0", None),
            (r_tot, "Total Escalation Tasks", f"=B{r_fwd}+B{r_rev}", "Forward + Reverse (excl. DELAYED_DELIVERY)", tot_status, "#,##0", "match"),
            (r_del, "DELAYED_DELIVERY Rows (Audit Only)", del_val, "Viewable in Tickets tab; excluded from task totals", "EXCLUDED", "#,##0", "excl"),
            (r_raw, "Total Raw Rows (incl. Delayed)", f"=B{r_tot}+B{r_del}", "Forward + Reverse + Delayed Delivery", "", "#,##0", None),
        ]
        bold_rows = (r_tot, r_raw)
    else:
        r_ofd = r_idx
        r_fwd = r_idx + 1
        r_fei = r_idx + 2
        r_ofp = r_idx + 3
        r_rev = r_idx + 4
        r_rei = r_idx + 5
        r_tot = r_idx + 6
        r_del = r_idx + 7
        r_raw = r_idx + 8

        fwd_val = (
            f'=COUNTIF(Tickets!$G$2:$G${tk_last},"FORWARD")'
            if has_tickets
            else fwd_fallback
        )
        rev_val = f'=COUNTIF(Tickets!$G$2:$G${tk_last},"REVERSE")' if has_tickets else rev_fallback
        del_val = f'=COUNTIF(Tickets!$G$2:$G${tk_last},"DELAYED_DELIVERY")' if has_tickets else 0
        tot_status = (
            f'=IF(B{r_tot}+B{r_del}=COUNTA(Tickets!$B$2:$B${tk_last}),"MATCH","CHECK")'
            if has_tickets
            else "SUMMARY"
        )

        kpi_defs = [
            (r_ofd, "OFD (Denominator)", int(ofd), "Self OFD volume", "", "#,##0", None),
            (r_fwd, "Forward Tasks (excl. Delayed)", fwd_val, "FORWARD only (DELAYED_DELIVERY excluded)" if has_tickets else "Server summary", "", "#,##0", None),
            (r_fei, "Fwd EI (/1k)", f"=IF(B{r_ofd}>0,(B{r_fwd}/B{r_ofd})*1000,0)", "(Fwd / OFD) × 1000 · Limit ≤ 2.49", f'=IF(B{r_fei}>2.49,"HIGH (> 2.49)","OK (≤ 2.49)")', "0.00", "fwd"),
            (r_ofp, "OFP (Denominator)", int(ofp), "Self OFP volume", "", "#,##0", None),
            (r_rev, "Reverse Tasks", rev_val, "REVERSE only" if has_tickets else "Server summary", "", "#,##0", None),
            (r_rei, "Rev EI (/1k)", f"=IF(B{r_ofp}>0,(B{r_rev}/B{r_ofp})*1000,0)", "(Rev / OFP) × 1000 · Limit ≤ 6.10", f'=IF(B{r_rei}>6.1,"HIGH (> 6.1)","OK (≤ 6.1)")', "0.00", "rev"),
            (r_tot, "Total EI Tasks", f"=B{r_fwd}+B{r_rev}", "Forward + Reverse (excl. DELAYED_DELIVERY)", tot_status, "#,##0", "match"),
            (r_del, "DELAYED_DELIVERY Rows (Audit Only)", del_val, "Viewable in Tickets tab; excluded from EI", "EXCLUDED", "#,##0", "excl"),
            (r_raw, "Total Raw Rows (incl. Delayed)", f"=B{r_tot}+B{r_del}", "Forward + Reverse + Delayed Delivery", "", "#,##0", None),
        ]
        bold_rows = (r_fei, r_rei, r_tot, r_raw)
    for ri, label, val, note, st, num_fmt, badge in kpi_defs:
        c1 = ws.cell(row=ri, column=1, value=label)
        c2 = ws.cell(row=ri, column=2, value=val)
        c3 = ws.cell(row=ri, column=3, value=note)
        c4 = ws.cell(row=ri, column=4, value=st)
        c1.font = _F_BOLD
        c2.font = _F_BOLD if ri in bold_rows else _F_REG
        c2.number_format = num_fmt
        c3.font = _F_SUB
        for c in (c1, c2, c3, c4):
            c.border = _BORDER_ALL
            if ri % 2 == 1:
                c.fill = _FILL_ALT
        if badge == "fwd":
            is_hi = (fwd_fallback / ofd * 1000.0 > FWD_THRESHOLD) if ofd > 0 else False
            c4.fill = _FILL_ROSE if is_hi else _FILL_EMER
            c4.font = _F_ROSE if is_hi else _F_EMER
            c4.alignment = _ALIGN_CENTER
        elif badge == "rev":
            is_hi = (rev_fallback / ofp * 1000.0 > REV_THRESHOLD) if ofp > 0 else False
            c4.fill = _FILL_ROSE if is_hi else _FILL_EMER
            c4.font = _F_ROSE if is_hi else _F_EMER
            c4.alignment = _ALIGN_CENTER
        elif badge == "match":
            c4.fill = _FILL_EMER
            c4.font = _F_EMER
            c4.alignment = _ALIGN_CENTER
        elif badge == "excl":
            c4.font = _F_BOLD
            c4.alignment = _ALIGN_CENTER

    # Section 2: Category 3 Breakdown
    cat_sec = r_raw + 2
    _section_banner(ws, cat_sec, "2. Category 3 Breakdown (DELAYED_DELIVERY excluded from EI)", 5, 1)
    for ci, h in enumerate(("Category 3", "Leg", "API Count", "Sheet COUNTIF" if has_tickets else "Count", "Share %"), start=1):
        ws.cell(row=cat_sec + 1, column=ci, value=h)
    _style_header_row(ws, cat_sec + 1, 5)

    cat_start = cat_sec + 2
    cat_tot_r = cat_start + len(cat3_rows)
    for i, cat in enumerate(cat3_rows):
        ri = cat_start + i
        c_name = ws.cell(row=ri, column=1, value=cat.get("category_3"))
        c_leg = ws.cell(row=ri, column=2, value=cat.get("leg"))
        c_api = ws.cell(row=ri, column=3, value=int(cat.get("task_count") or 0))
        c_cnt = ws.cell(
            row=ri,
            column=4,
            value=(
                f"=COUNTIF(Tickets!$H$2:$H${tk_last},A{ri})"
                if has_tickets
                else int(cat.get("task_count") or 0)
            ),
        )
        c_shr = ws.cell(row=ri, column=5, value=f"=IF($D${cat_tot_r}>0,D{ri}/$D${cat_tot_r},0)")
        c_name.font = _F_REG
        c_leg.alignment = _ALIGN_CENTER
        c_api.number_format = "#,##0"
        c_cnt.number_format = "#,##0"
        c_shr.number_format = "0.00%"
        for col in range(1, 6):
            ws.cell(row=ri, column=col).border = _BORDER_ALL
            if ri % 2 == 1:
                ws.cell(row=ri, column=col).fill = _FILL_ALT

    if cat3_rows:
        ws.cell(row=cat_tot_r, column=1, value="Total Tasks")
        ws.cell(row=cat_tot_r, column=2, value="FWD + REV").alignment = _ALIGN_CENTER
        ws.cell(row=cat_tot_r, column=3, value=f"=SUM(C{cat_start}:C{cat_tot_r-1})").number_format = "#,##0"
        ws.cell(row=cat_tot_r, column=4, value=f"=SUM(D{cat_start}:D{cat_tot_r-1})").number_format = "#,##0"
        ws.cell(row=cat_tot_r, column=5, value=f"=SUM(E{cat_start}:E{cat_tot_r-1})").number_format = "0.00%"
        for col in range(1, 6):
            cell = ws.cell(row=cat_tot_r, column=col)
            cell.font = _F_BOLD
            cell.fill = _FILL_SEC
            cell.border = _BORDER_ALL

    # Section 3: Endpoint Reconciliation (optional)
    if reconciliation_rows:
        er = cat_tot_r + 2
        _section_banner(ws, er, "3. Endpoint Reconciliation", 5, 1)
        for ci, h in enumerate(("Endpoint", "Total Tasks", "Forward", "Reverse", "Cat-3 Sum"), start=1):
            ws.cell(row=er + 1, column=ci, value=h)
        _style_header_row(ws, er + 1, 5, fill=_FILL_BLUE)
        for off, vals in enumerate(reconciliation_rows):
            ri = er + 2 + off
            for ci, v in enumerate(vals, start=1):
                cell = ws.cell(row=ri, column=ci, value=v)
                cell.font = _F_REG
                cell.border = _BORDER_ALL
                if ci >= 2 and isinstance(v, (int, float)):
                    cell.number_format = "#,##0"
                if ri % 2 == 1:
                    cell.fill = _FILL_ALT

    # Right panel: Status Breakdown (when tickets exist)
    if has_tickets:
        _section_banner(ws, 4, "4. Backlog Status Breakdown", 9, 7)
        for ci, h in enumerate(("Status", "Count", "Share %"), start=7):
            ws.cell(row=5, column=ci, value=h)
        _style_header_row(ws, 5, 3, start_col=7)

        all_tix = list(non_delayed) + list(delayed)
        st_counts = Counter((_to_clean_str(r.get("status_status")) or "Unknown") for r in all_tix)
        st_items = sorted(st_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        st_start = 6
        st_tot = st_start + len(st_items)
        for i, (st_name, _) in enumerate(st_items):
            ri = st_start + i
            ws.cell(row=ri, column=7, value=st_name).font = _F_REG
            ws.cell(row=ri, column=8, value=f"=COUNTIF(Tickets!$I$2:$I${tk_last},G{ri})").number_format = "#,##0"
            ws.cell(row=ri, column=9, value=f"=IF($H${st_tot}>0,H{ri}/$H${st_tot},0)").number_format = "0.00%"
            for col in range(7, 10):
                ws.cell(row=ri, column=col).border = _BORDER_ALL
        ws.cell(row=st_tot, column=7, value="Total")
        ws.cell(row=st_tot, column=8, value=f"=SUM(H{st_start}:H{st_tot-1})").number_format = "#,##0"
        ws.cell(row=st_tot, column=9, value=f"=SUM(I{st_start}:I{st_tot-1})").number_format = "0.00%"
        for col in range(7, 10):
            c = ws.cell(row=st_tot, column=col)
            c.font = _F_BOLD
            c.fill = _FILL_SEC
            c.border = _BORDER_ALL

    _auto_col_widths(ws, {1: 38, 2: 18, 3: 38, 4: 16, 5: 13, 6: 4, 7: 18, 8: 11, 9: 11})


def _add_hub_ledger_sheet(wb: Workbook, title: str, hubs: Sequence[Dict[str, Any]], banner_sub: str) -> None:
    headers = [
        ("Hub / Dexter", 14, ""),
        ("Source DC", 12, ""),
        ("Region", 11, ""),
        ("City", 13, ""),
        ("AL", 15, ""),
        ("CL", 15, ""),
        ("OFD", 11, "#,##0"),
        ("Fwd Tasks", 11, "#,##0"),
        ("Fwd EI (/1k)", 12, "0.00"),
        ("OFP", 11, "#,##0"),
        ("Rev Tasks", 11, "#,##0"),
        ("Rev EI (/1k)", 12, "0.00"),
        ("Total Tasks", 12, "#,##0"),
        ("Top Category 3", 32, ""),
        ("Data Status", 16, "center"),
    ]
    rows = [
        [
            h.get("dexter"),
            h.get("source_dc"),
            h.get("region"),
            h.get("city"),
            h.get("al"),
            h.get("cl"),
            int(h.get("ofd") or 0),
            int(h.get("forward_task") or 0),
            _ei_num(int(h.get("forward_task") or 0), int(h.get("ofd") or 0)),
            int(h.get("ofp") or 0),
            int(h.get("reverse_task") or 0),
            _ei_num(int(h.get("reverse_task") or 0), int(h.get("ofp") or 0)),
            int(h.get("total_tasks") or 0),
            h.get("top_category_3") or "",
            h.get("data_status") or "",
        ]
        for h in hubs
    ]
    _write_generic_table_sheet(
        wb, title, headers, rows,
        banner_title=f"{title.replace('_', ' ')}",
        banner_sub=banner_sub,
        ei_cols={9: FWD_THRESHOLD, 12: REV_THRESHOLD},
    )


def _add_source_dc_sheet(wb: Workbook, title: str, dcs: Sequence[Dict[str, Any]], banner_sub: str) -> None:
    headers = [
        ("Source DC", 13, ""),
        ("Region", 11, ""),
        ("AL", 15, ""),
        ("CL", 15, ""),
        ("Hubs", 9, "#,##0"),
        ("OFD", 12, "#,##0"),
        ("Fwd Tasks", 11, "#,##0"),
        ("Fwd EI (/1k)", 12, "0.00"),
        ("OFP", 12, "#,##0"),
        ("Rev Tasks", 11, "#,##0"),
        ("Rev EI (/1k)", 12, "0.00"),
        ("Total Tasks", 12, "#,##0"),
        ("Top Category 3", 32, ""),
    ]
    rows = [
        [
            d.get("source_dc"),
            d.get("region"),
            d.get("al"),
            d.get("cl"),
            int(d.get("dexter_count") or 0),
            int(d.get("ofd") or 0),
            int(d.get("forward_task") or 0),
            _ei_num(int(d.get("forward_task") or 0), int(d.get("ofd") or 0)),
            int(d.get("ofp") or 0),
            int(d.get("reverse_task") or 0),
            _ei_num(int(d.get("reverse_task") or 0), int(d.get("ofp") or 0)),
            int(d.get("total_tasks") or 0),
            d.get("top_category_3") or "",
        ]
        for d in dcs
    ]
    _write_generic_table_sheet(
        wb, title, headers, rows,
        banner_title="Source DC Performance",
        banner_sub=banner_sub,
        ei_cols={8: FWD_THRESHOLD, 11: REV_THRESHOLD},
    )


def _add_cat3_sheet(wb: Workbook, title: str, cats: Sequence[Dict[str, Any]], banner_sub: str) -> None:
    headers = [
        ("Rank", 7, "#,##0"),
        ("Category 3", 42, ""),
        ("Leg", 12, "center"),
        ("Severity", 13, "center"),
        ("Tasks", 12, "#,##0"),
        ("Share %", 11, "0.00%"),
        ("Affected Hubs", 13, "#,##0"),
    ]
    tot = sum(int(c.get("task_count") or 0) for c in cats) or 1
    rows = [
        [
            i,
            c.get("category_3"),
            c.get("leg"),
            "Safety / Critical" if _SAFETY_RE.search(str(c.get("category_3") or "")) else "Standard",
            int(c.get("task_count") or 0),
            (int(c.get("task_count") or 0) / tot),
            int(c.get("dexter_count") or 0),
        ]
        for i, c in enumerate(cats, start=1)
    ]
    _write_generic_table_sheet(
        wb, title, headers, rows,
        banner_title="All Category 3 Breakdown (DELAYED_DELIVERY excluded from EI)",
        banner_sub=banner_sub,
        total_row=["", f"Total ({len(cats)} categories)", "FWD + REV", "", sum(int(c.get("task_count") or 0) for c in cats), 1.0 if cats else 0.0, ""],
    )


def _add_daily_weekly_sheets(
    wb: Workbook,
    daily: Sequence[Dict[str, Any]],
    weekly: Sequence[Dict[str, Any]],
    banner_sub: str,
    counts_only: bool = False,
) -> None:
    """Create dedicated formula-backed `Daily_Trend` and `Weekly_Trend` (Sun–Sat) tabs."""
    def _write_one(sheet_name: str, title: str, first_col: str, rows_src: Sequence[Dict[str, Any]], key_name: str, include_days: bool) -> None:
        ws = wb.create_sheet(title=sheet_name[:31])
        ws.cell(row=1, column=1, value=title).font = _F_TITLE
        ws.cell(row=2, column=1, value=banner_sub).font = _F_SUB
        hdr_row = 4
        if counts_only:
            hdrs = (
                [(first_col, 22, ""), ("Days", 8, "#,##0")]
                if include_days
                else [(first_col, 14, "")]
            ) + [
                ("Fwd Tasks", 11, "#,##0"),
                ("Rev Tasks", 11, "#,##0"),
                ("Total Tasks", 12, "#,##0"),
                ("IMD", 9, "#,##0"),
                ("PNDWH", 9, "#,##0"),
                ("Delayed >3BD", 12, "#,##0"),
            ]
            for ci, (lbl, w, _) in enumerate(hdrs, start=1):
                ws.cell(row=hdr_row, column=ci, value=lbl)
                ws.column_dimensions[get_column_letter(ci)].width = w
            _style_header_row(ws, hdr_row, len(hdrs))
            c_off = 1 if include_days else 0
            L = get_column_letter
            for idx, r in enumerate(rows_src):
                ri = hdr_row + 1 + idx
                is_alt = idx % 2 == 1
                fwd = int(r.get("forward_task") or 0)
                rev = int(r.get("reverse_task") or 0)
                ws.cell(row=ri, column=1, value=r.get(key_name) or "")
                if include_days:
                    cd = ws.cell(row=ri, column=2, value=int(r.get("days_count") or 0))
                    cd.number_format = "#,##0"
                    cd.alignment = _ALIGN_CENTER
                ws.cell(row=ri, column=2 + c_off, value=fwd).number_format = "#,##0"
                ws.cell(row=ri, column=3 + c_off, value=rev).number_format = "#,##0"
                ws.cell(row=ri, column=4 + c_off, value=f"={L(2 + c_off)}{ri}+{L(3 + c_off)}{ri}").number_format = "#,##0"
                ws.cell(row=ri, column=5 + c_off, value=int(r.get("imd_count") or 0)).number_format = "#,##0"
                ws.cell(row=ri, column=6 + c_off, value=int(r.get("pndwh_count") or 0)).number_format = "#,##0"
                ws.cell(row=ri, column=7 + c_off, value=int(r.get("delayed_3bd_count") or 0)).number_format = "#,##0"
                for ci in range(1, len(hdrs) + 1):
                    cell = ws.cell(row=ri, column=ci)
                    cell.border = _BORDER_ALL
                    cell.font = _F_REG
                    if is_alt:
                        cell.fill = _FILL_ALT
            if rows_src:
                first_d = hdr_row + 1
                last_d = hdr_row + len(rows_src)
                tr = last_d + 1
                ws.cell(row=tr, column=1, value="Total")
                if include_days:
                    ws.cell(row=tr, column=2, value=f"=SUM(B{first_d}:B{last_d})").number_format = "#,##0"
                for ci in range(2 + c_off, len(hdrs) + 1):
                    ws.cell(row=tr, column=ci, value=f"=SUM({L(ci)}{first_d}:{L(ci)}{last_d})").number_format = "#,##0"
                for ci in range(1, len(hdrs) + 1):
                    c = ws.cell(row=tr, column=ci)
                    c.font = _F_BOLD
                    c.fill = _FILL_SEC
                    c.border = _BORDER_ALL
                ws.auto_filter.ref = f"A{hdr_row}:{L(len(hdrs))}{last_d}"
            ws.freeze_panes = f"A{hdr_row + 1}"
            return

        hdrs = (
            [(first_col, 22, ""), ("Days", 8, "#,##0")]
            if include_days
            else [(first_col, 14, "")]
        ) + [
            ("OFD", 12, "#,##0"),
            ("Fwd Tasks", 11, "#,##0"),
            ("Fwd EI (/1k)", 12, "0.00"),
            ("Fwd Status", 14, "center"),
            ("OFP", 12, "#,##0"),
            ("Rev Tasks", 11, "#,##0"),
            ("Rev EI (/1k)", 12, "0.00"),
            ("Rev Status", 14, "center"),
            ("Total Tasks", 12, "#,##0"),
        ]
        for ci, (lbl, w, _) in enumerate(hdrs, start=1):
            ws.cell(row=hdr_row, column=ci, value=lbl)
            ws.column_dimensions[get_column_letter(ci)].width = w
        _style_header_row(ws, hdr_row, len(hdrs))

        c_off = 1 if include_days else 0
        c_ofd = 2 + c_off
        c_fwd = 3 + c_off
        c_fei = 4 + c_off
        c_fst = 5 + c_off
        c_ofp = 6 + c_off
        c_rev = 7 + c_off
        c_rei = 8 + c_off
        c_rst = 9 + c_off
        c_tot = 10 + c_off

        L = get_column_letter
        for idx, r in enumerate(rows_src):
            ri = hdr_row + 1 + idx
            is_alt = idx % 2 == 1
            ofd = int(r.get("ofd") or 0)
            fwd = int(r.get("forward_task") or 0)
            ofp = int(r.get("ofp") or 0)
            rev = int(r.get("reverse_task") or 0)

            ws.cell(row=ri, column=1, value=r.get(key_name) or "")
            if include_days:
                cd = ws.cell(row=ri, column=2, value=int(r.get("days_count") or 0))
                cd.number_format = "#,##0"
                cd.alignment = _ALIGN_CENTER
            ws.cell(row=ri, column=c_ofd, value=ofd).number_format = "#,##0"
            ws.cell(row=ri, column=c_fwd, value=fwd).number_format = "#,##0"
            c_fe = ws.cell(row=ri, column=c_fei, value=f"=IF({L(c_ofd)}{ri}>0,({L(c_fwd)}{ri}/{L(c_ofd)}{ri})*1000,0)")
            c_fe.number_format = "0.00"
            c_fs = ws.cell(row=ri, column=c_fst, value=f'=IF({L(c_ofd)}{ri}=0,"No OFD",IF({L(c_fei)}{ri}>2.49,"HIGH (> 2.49)","OK (≤ 2.49)"))')
            c_fs.alignment = _ALIGN_CENTER
            ws.cell(row=ri, column=c_ofp, value=ofp).number_format = "#,##0"
            ws.cell(row=ri, column=c_rev, value=rev).number_format = "#,##0"
            c_re = ws.cell(row=ri, column=c_rei, value=f"=IF({L(c_ofp)}{ri}>0,({L(c_rev)}{ri}/{L(c_ofp)}{ri})*1000,0)")
            c_re.number_format = "0.00"
            c_rs = ws.cell(row=ri, column=c_rst, value=f'=IF({L(c_ofp)}{ri}=0,"No OFP",IF({L(c_rei)}{ri}>6.1,"HIGH (> 6.1)","OK (≤ 6.1)"))')
            c_rs.alignment = _ALIGN_CENTER
            ws.cell(row=ri, column=c_tot, value=f"={L(c_fwd)}{ri}+{L(c_rev)}{ri}").number_format = "#,##0"

            for ci in range(1, len(hdrs) + 1):
                cell = ws.cell(row=ri, column=ci)
                cell.border = _BORDER_ALL
                cell.font = _F_REG
                if is_alt:
                    cell.fill = _FILL_ALT
            if ofd > 0:
                f_hi = (fwd / ofd * 1000.0) > FWD_THRESHOLD
                c_fs.fill = _FILL_ROSE if f_hi else _FILL_EMER
                c_fs.font = _F_ROSE if f_hi else _F_EMER
            if ofp > 0:
                r_hi = (rev / ofp * 1000.0) > REV_THRESHOLD
                c_rs.fill = _FILL_ROSE if r_hi else _FILL_EMER
                c_rs.font = _F_ROSE if r_hi else _F_EMER

        if rows_src:
            first_d = hdr_row + 1
            last_d = hdr_row + len(rows_src)
            tr = last_d + 1
            ws.cell(row=tr, column=1, value="Total / Weighted EI")
            if include_days:
                ws.cell(row=tr, column=2, value=f"=SUM(B{first_d}:B{last_d})").number_format = "#,##0"
            ws.cell(row=tr, column=c_ofd, value=f"=SUM({L(c_ofd)}{first_d}:{L(c_ofd)}{last_d})").number_format = "#,##0"
            ws.cell(row=tr, column=c_fwd, value=f"=SUM({L(c_fwd)}{first_d}:{L(c_fwd)}{last_d})").number_format = "#,##0"
            ws.cell(row=tr, column=c_fei, value=f"=IF({L(c_ofd)}{tr}>0,({L(c_fwd)}{tr}/{L(c_ofd)}{tr})*1000,0)").number_format = "0.00"
            ws.cell(row=tr, column=c_fst, value=f'=IF({L(c_ofd)}{tr}=0,"No OFD",IF({L(c_fei)}{tr}>2.49,"HIGH (> 2.49)","OK (≤ 2.49)"))').alignment = _ALIGN_CENTER
            ws.cell(row=tr, column=c_ofp, value=f"=SUM({L(c_ofp)}{first_d}:{L(c_ofp)}{last_d})").number_format = "#,##0"
            ws.cell(row=tr, column=c_rev, value=f"=SUM({L(c_rev)}{first_d}:{L(c_rev)}{last_d})").number_format = "#,##0"
            ws.cell(row=tr, column=c_rei, value=f"=IF({L(c_ofp)}{tr}>0,({L(c_rev)}{tr}/{L(c_ofp)}{tr})*1000,0)").number_format = "0.00"
            ws.cell(row=tr, column=c_rst, value=f'=IF({L(c_ofp)}{tr}=0,"No OFP",IF({L(c_rei)}{tr}>6.1,"HIGH (> 6.1)","OK (≤ 6.1)"))').alignment = _ALIGN_CENTER
            ws.cell(row=tr, column=c_tot, value=f"=SUM({L(c_tot)}{first_d}:{L(c_tot)}{last_d})").number_format = "#,##0"
            for ci in range(1, len(hdrs) + 1):
                c = ws.cell(row=tr, column=ci)
                c.font = _F_BOLD
                c.fill = _FILL_SEC
                c.border = _BORDER_ALL
            ws.auto_filter.ref = f"A{hdr_row}:{L(len(hdrs))}{last_d}"
        ws.freeze_panes = f"A{hdr_row + 1}"

    _write_one("Daily_Trend", "Daily Escalation Trend (Weighted EI /1k)", "Date", daily, "report_date", include_days=False)
    _write_one("Weekly_Trend", "Weekly Escalation Trend (Sun–Sat Weighted EI /1k)", "Week (Sun–Sat)", weekly, "week_label", include_days=True)


def _add_trend_sheet(wb: Workbook, title: str, daily: Sequence[Dict[str, Any]], weekly: Sequence[Dict[str, Any]], monthly: Sequence[Dict[str, Any]]) -> None:
    headers = [
        ("Granularity", 12, "center"),
        ("Period", 24, ""),
        ("OFD", 12, "#,##0"),
        ("Fwd Tasks", 11, "#,##0"),
        ("Fwd EI (/1k)", 12, "0.00"),
        ("OFP", 12, "#,##0"),
        ("Rev Tasks", 11, "#,##0"),
        ("Rev EI (/1k)", 12, "0.00"),
        ("Total Tasks", 12, "#,##0"),
    ]
    rows: List[List[Any]] = []
    for label, seq, pkey in (("Daily", daily, "report_date"), ("Weekly", weekly, "week_label"), ("Monthly", monthly, "month_label")):
        for r in seq:
            rows.append([
                label,
                r.get(pkey) or "",
                int(r.get("ofd") or 0),
                int(r.get("forward_task") or 0),
                _ei_num(int(r.get("forward_task") or 0), int(r.get("ofd") or 0)),
                int(r.get("ofp") or 0),
                int(r.get("reverse_task") or 0),
                _ei_num(int(r.get("reverse_task") or 0), int(r.get("ofp") or 0)),
                int(r.get("total_tasks") or 0),
            ])
    _write_generic_table_sheet(wb, title, headers, rows, banner_title="Daily / Weekly (Sun–Sat) / Monthly Trends", ei_cols={5: FWD_THRESHOLD, 8: REV_THRESHOLD})


def _add_matrix_sheet(wb: Workbook, title: str, mat: Dict[str, Any]) -> None:
    cols = list(mat.get("columns") or [])
    dim_label = str(mat.get("dimension") or "entity").upper()
    headers = [(dim_label, 20, "")] + [(c, 20, "#,##0") for c in cols] + [("Total", 12, "#,##0")]
    rows = []
    for r in mat.get("rows") or []:
        cnts = r.get("counts") or {}
        vals = [int(cnts.get(c) or 0) for c in cols]
        rows.append([r.get("entity")] + vals + [sum(vals)])
    col_tots = [sum(row[i + 1] for row in rows) for i in range(len(cols))]
    tot_row = ["Grand Total"] + col_tots + [sum(col_tots)]
    _write_generic_table_sheet(
        wb, title, headers, rows,
        banner_title=f"Cross-Pivot Matrix ({dim_label} × Category 3)",
        banner_sub="FORWARD & REVERSE only (DELAYED_DELIVERY excluded from EI)",
        total_row=tot_row,
    )


def _add_weekly_matrix_sheet(wb: Workbook, title: str, wk_data: Dict[str, Any], only_chronic: bool = False) -> None:
    weeks = list(wk_data.get("weeks") or [])
    dim = str(wk_data.get("dimension") or "dexter").upper()
    headers: List[Tuple[str, int, str]] = [
        (dim, 16, ""),
        ("Source DC", 11, ""),
        ("AL", 14, ""),
        ("CL", 14, ""),
        ("Region", 10, ""),
        ("Breach Wks", 11, "#,##0"),
        ("Status", 12, "center"),
        ("Trend", 11, "center"),
        ("WoW Fwd Δ", 11, "0.00"),
        ("WoW Rev Δ", 11, "0.00"),
        ("Total OFD", 11, "#,##0"),
        ("Total Fwd", 10, "#,##0"),
        ("Fwd EI (/1k)", 11, "0.00"),
        ("Total OFP", 11, "#,##0"),
        ("Total Rev", 10, "#,##0"),
        ("Rev EI (/1k)", 11, "0.00"),
        ("Total Tasks", 11, "#,##0"),
    ]
    ei_cols: Dict[int, float] = {13: FWD_THRESHOLD, 16: REV_THRESHOLD}
    col_idx = len(headers) + 1
    for w in weeks:
        short = f"{w['short_label']} ({w['days_count']}/7d)"
        headers.append((f"{short} Fwd EI", 14, "0.00"))
        ei_cols[col_idx] = FWD_THRESHOLD
        col_idx += 1
        headers.append((f"{short} Rev EI", 14, "0.00"))
        ei_cols[col_idx] = REV_THRESHOLD
        col_idx += 1
        headers.append((f"{short} Tasks", 12, "#,##0"))
        col_idx += 1

    src_rows = list(wk_data.get("rows") or [])
    if only_chronic:
        src_rows = [r for r in src_rows if r.get("breach_status") == "chronic" or int(r.get("breach_weeks") or 0) >= 2]

    rows = []
    for r in src_rows:
        base = [
            r.get("entity"), r.get("source_dc"), r.get("al"), r.get("cl"), r.get("region"),
            int(r.get("breach_weeks") or 0), r.get("breach_status"), r.get("trend_dir"),
            r.get("wow_fwd_delta"), r.get("wow_rev_delta"),
            int(r.get("total_ofd") or 0), int(r.get("total_forward_task") or 0), r.get("total_fwd_ei"),
            int(r.get("total_ofp") or 0), int(r.get("total_reverse_task") or 0), r.get("total_rev_ei"),
            int(r.get("total_tasks") or 0),
        ]
        wm = r.get("weeks") or {}
        for w in weeks:
            cell = wm.get(w["week_key"])
            if cell:
                base.extend([cell.get("fwd_task_per_1k"), cell.get("rev_task_per_1k"), int(cell.get("total_tasks") or 0)])
            else:
                base.extend([None, None, None])
        rows.append(base)

    _write_generic_table_sheet(
        wb, title, headers, rows,
        banner_title="Chronic Breachers (≥2 Weeks)" if only_chronic else f"Sun–Sat Weekly Analysis ({dim})",
        banner_sub=" | ".join(w["week_label"] + f" [{w['days_count']}/7d]" for w in weeks) or "No weeks",
        ei_cols=ei_cols,
    )


def _write_agent_defaulters_sheet(
    wb: Workbook,
    agents: Sequence[Dict[str, Any]],
    banner_title: str,
    sheet_name: str = "Agent_Defaulters",
) -> None:
    """Write ranked Agent Defaulters sheet (highest task count first, counts only — no individual EI)."""
    if not agents:
        return
    ranked = sorted(
        agents,
        key=lambda a: (-(int(a.get("total_task") or 0)), -(int(a.get("forward_task") or 0)), str(a.get("agent_name") or "")),
    )
    grand_total = sum(int(a.get("total_task") or 0) for a in ranked) or 1
    _write_generic_table_sheet(
        wb,
        sheet_name,
        [
            ("#", 6, "#,##0"),
            ("Agent Name", 24, ""),
            ("Casper FHR ID", 15, ""),
            ("Source DC", 13, ""),
            ("Dexter", 14, ""),
            ("Fwd Tasks", 11, "#,##0"),
            ("Rev Tasks", 11, "#,##0"),
            ("Total Tasks", 12, "#,##0"),
            ("IMD", 9, "#,##0"),
            ("PNDWH", 9, "#,##0"),
            ("Delayed >3BD", 12, "#,##0"),
            ("Share %", 10, "0.00%"),
            ("Top Category 3", 34, ""),
            ("Top Cat 3 Count", 13, "#,##0"),
        ],
        [
            [
                idx + 1,
                a.get("agent_name") or "",
                a.get("casper_fhr_id") or "",
                a.get("source_dc") or "",
                a.get("dexter") or a.get("dc") or "",
                int(a.get("forward_task") or 0),
                int(a.get("reverse_task") or 0),
                int(a.get("total_task") or 0),
                int(a.get("imd_count") or 0),
                int(a.get("pndwh_count") or 0),
                int(a.get("delayed_3bd_count") or 0),
                (float(a.get("share_pct")) / 100.0) if a.get("share_pct") is not None else (int(a.get("total_task") or 0) / grand_total),
                a.get("top_category_3") or "",
                int(a.get("top_category_count") or 0),
            ]
            for idx, a in enumerate(ranked)
        ],
        banner_title=banner_title,
    )


def build_escalation_xlsx(
    store: SupabaseStore,
    view: str = "overview",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    filters: Optional[Dict[str, Any]] = None,
    dimension: str = "dexter",
    min_vol: int = 0,
    matrix_dimension: str = "region",
) -> Tuple[bytes, str]:
    """Build a complete styled `.xlsx` workbook for the requested view and return `(bytes, filename)`."""
    v = (view or "overview").strip().lower()
    if v not in VALID_EXPORT_VIEWS:
        raise ValueError(f"Unsupported export view {view!r}; expected one of {VALID_EXPORT_VIEWS}")

    clean_filters = {
        k: str(val).strip()
        for k, val in (filters or {}).items()
        if val is not None and str(val).strip()
    }
    s_iso = normalize_iso_date(start_date) if start_date else None
    e_iso = normalize_iso_date(end_date) if end_date else None
    range_tag = f"{s_iso or 'all'}_to_{e_iso or 'all'}"
    scope_tag = _safe_filename_part(
        clean_filters.get("agent_name")
        or clean_filters.get("casper_fhr_id")
        or clean_filters.get("dexter")
        or clean_filters.get("source_dc")
        or clean_filters.get("al")
        or clean_filters.get("cl")
        or clean_filters.get("region")
        or "PanIndia"
    )
    filename = f"Escalation_{v}_{scope_tag}_{range_tag}.xlsx"

    wb = Workbook()
    sub_base = f"Range: {s_iso or 'All'} to {e_iso or 'All'} · Generated {datetime.now().strftime('%Y-%m-%d %H:%M')} · Weighted EI /1k · DELAYED_DELIVERY excluded from EI"
    min_v = max(0, int(min_vol or 0))

    if v == "hub_detail":
        dexter = clean_filters.get("dexter")
        if not dexter:
            raise ValueError("Parameter 'dexter' is required for view='hub_detail'")
        hub_data = store.get_escalation_hub_detail(
            dexter=dexter, start_date=start_date, end_date=end_date, raw_limit=1
        )
        non_delayed, delayed, capped = _fetch_raw_tickets_split(store, start_date, end_date, {"dexter": dexter})
        hmeta = hub_data.get("hub") or {}
        hsum = hub_data.get("summary") or {}
        cap_note = f"Capped at {MAX_RAW_TICKETS:,} raw rows." if capped else None
        _build_ticket_summary_sheet(
            wb,
            f"{dexter} Escalation Verification Report ({range_tag})",
            sub_base,
            [
                ("Dexter / Hub", hmeta.get("dexter") or dexter),
                ("Source DC", hmeta.get("source_dc") or ""),
                ("Region / City", f"{hmeta.get('region') or ''} / {hmeta.get('city') or ''}"),
                ("AL / CL", f"{hmeta.get('al') or ''} / {hmeta.get('cl') or ''}"),
                ("Date Range", f"{s_iso or 'All'} to {e_iso or 'All'}"),
                ("Data Status", hmeta.get("data_status") or ""),
            ],
            int(hsum.get("total_ofd") or 0),
            int(hsum.get("total_ofp") or 0),
            int(hsum.get("total_forward_task") or 0),
            int(hsum.get("total_reverse_task") or 0),
            hub_data.get("by_category_3") or [],
            non_delayed,
            delayed,
            reconciliation_rows=[
                ("escalation-hub-detail", int(hsum.get("total_tasks") or 0), int(hsum.get("total_forward_task") or 0), int(hsum.get("total_reverse_task") or 0), int(hsum.get("total_cat3_tasks") or 0)),
                ("raw-search (FORWARD + REVERSE)", len(non_delayed), sum(1 for r in non_delayed if str(r.get("leg_flag") or "").upper() == "FORWARD"), sum(1 for r in non_delayed if str(r.get("leg_flag") or "").upper() == "REVERSE"), len(non_delayed)),
                ("raw-search (delayed audit only)", len(delayed), "", "", ""),
            ],
        )
        hub_daily = hub_data.get("daily_trend") or []
        hub_weekly = SupabaseStore._build_weekly_trend(list(hub_daily)) if hub_daily else []
        _add_daily_weekly_sheets(wb, hub_daily, hub_weekly, f"{dexter} · {sub_base}")
        hub_agents = hub_data.get("top_agents") or []
        _write_agent_defaulters_sheet(wb, hub_agents, f"{dexter} — Agent Defaulters")
        _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)

    elif v == "source_dc_detail":
        source_dc = clean_filters.get("source_dc")
        if not source_dc:
            raise ValueError("Parameter 'source_dc' is required for view='source_dc_detail'")
        sdc_data = store.get_source_dc_detail(
            source_dc=source_dc, start_date=start_date, end_date=end_date, raw_limit=1
        )
        sdc_meta = sdc_data.get("meta") or {}
        sdc_sum = sdc_data.get("summary") or {}
        sdc_dexters = sdc_data.get("dexters") or []
        canon_dex_names = [d.get("dexter") for d in sdc_dexters if d.get("dexter")]
        raw_scope = {"dexter": store._postgrest_in_expr(canon_dex_names)} if canon_dex_names else {"source_dc": source_dc}
        non_delayed, delayed, capped = _fetch_raw_tickets_split(store, start_date, end_date, raw_scope)
        cap_note = f"Capped at {MAX_RAW_TICKETS:,} raw rows." if capped else None
        _build_ticket_summary_sheet(
            wb,
            f"{source_dc} Source DC Report ({range_tag})",
            sub_base,
            [
                ("Source DC", source_dc),
                ("Region", sdc_meta.get("region") or ""),
                ("AL / CL", f"{sdc_meta.get('al') or ''} / {sdc_meta.get('cl') or ''}"),
                ("Child Dexters", int(sdc_meta.get("child_dexter_count") or 0)),
                ("Date Range", f"{s_iso or 'All'} to {e_iso or 'All'}"),
            ],
            int(sdc_sum.get("total_ofd") or 0),
            int(sdc_sum.get("total_ofp") or 0),
            int(sdc_sum.get("total_forward_task") or 0),
            int(sdc_sum.get("total_reverse_task") or 0),
            sdc_data.get("by_category_3") or [],
            non_delayed,
            delayed,
        )
        sdc_daily = sdc_data.get("daily_trend") or []
        sdc_weekly = SupabaseStore._build_weekly_trend(list(sdc_daily)) if sdc_daily else []
        _add_daily_weekly_sheets(wb, sdc_daily, sdc_weekly, f"{source_dc} · {sub_base}")
        _add_hub_ledger_sheet(wb, "Child_Dexters", sdc_dexters, f"Strictly mapped children of {source_dc} per dc_mapping")
        sdc_agents = sdc_data.get("top_agents") or []
        _write_agent_defaulters_sheet(wb, sdc_agents, f"{source_dc} — Agent Defaulters")
        _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)

    elif v == "agent_detail":
        casper = clean_filters.get("casper_fhr_id") or ""
        ag_name = clean_filters.get("agent_name") or ""
        ag_dc = clean_filters.get("dc") or clean_filters.get("dexter") or None
        if not casper and not ag_name:
            raise ValueError("Parameter 'casper_fhr_id' or 'agent_name' is required for view='agent_detail'")
        ag_det = store.get_agent_detail(
            casper_fhr_id=casper,
            agent_name=ag_name,
            dc=ag_dc,
            start_date=start_date,
            end_date=end_date,
            raw_limit=MAX_RAW_TICKETS,
        )
        ameta = ag_det.get("agent") or {}
        asum = ag_det.get("summary") or {}
        raw_rows = ag_det.get("raw_rows") or []
        non_delayed = [r for r in raw_rows if not _is_delayed_row(r) and not _is_not_reached_dc_row(r)]
        delayed = [r for r in raw_rows if _is_delayed_row(r) and not _is_not_reached_dc_row(r)]
        label = ameta.get("agent_name") or ag_name or casper
        _build_ticket_summary_sheet(
            wb,
            f"Agent Profile — {label} ({range_tag})",
            sub_base,
            [
                ("Agent Name", label),
                ("Casper FHR ID", ameta.get("casper_fhr_id") or casper or "NA"),
                ("Dexter / Source DC", f"{ameta.get('dexter') or ''} / {ameta.get('source_dc') or ''}"),
                ("AL / CL", f"{ameta.get('al') or ''} / {ameta.get('cl') or ''}"),
                ("Active Days", int(asum.get("active_days") or asum.get("dates_count") or 0)),
                ("Date Range", f"{s_iso or 'All'} to {e_iso or 'All'}"),
            ],
            0,
            0,
            int(asum.get("total_forward_task") or 0),
            int(asum.get("total_reverse_task") or 0),
            ag_det.get("by_category_3") or [],
            non_delayed,
            delayed,
            counts_only=True,
        )
        _add_daily_weekly_sheets(wb, ag_det.get("daily_trend") or [], ag_det.get("weekly_trend") or [], f"{label} · {sub_base}", counts_only=True)
        _add_cat3_sheet(wb, "Category_3", ag_det.get("by_category_3") or [], f"{label} · Category 3 Breakdown")
        _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, None)

    elif v == "weekly":
        wk_dim = dimension if dimension in ("dexter", "source_dc", "al", "cl") else "dexter"
        wk_data = store.get_escalation_hub_weekly(
            dimension=wk_dim, start_date=start_date, end_date=end_date, filters=clean_filters, mode="weekly"
        )
        if min_v > 0:
            wk_data = {
                **wk_data,
                "rows": [r for r in wk_data.get("rows") or [] if max(int(r.get("total_ofd") or 0), int(r.get("total_ofp") or 0)) >= min_v],
            }
        wsum = wk_data.get("summary") or {}
        _build_ticket_summary_sheet(
            wb,
            f"Weekly EI Analysis ({wk_dim.upper()}) — {range_tag}",
            sub_base + (f" · Min Vol ≥ {min_v}" if min_v > 0 else ""),
            [
                ("Dimension", wk_dim.upper()),
                ("Weeks Included", len(wk_data.get("weeks") or [])),
                ("Entities Exported", len(wk_data.get("rows") or [])),
                ("Chronic Breachers (≥2w)", sum(1 for r in wk_data.get("rows") or [] if r.get("breach_status") == "chronic")),
                ("New Breaches", sum(1 for r in wk_data.get("rows") or [] if r.get("breach_status") == "new_breach")),
                ("Recovered", sum(1 for r in wk_data.get("rows") or [] if r.get("breach_status") == "recovered")),
            ],
            int(wsum.get("total_ofd") or 0),
            int(wsum.get("total_ofp") or 0),
            int(wsum.get("total_forward_task") or 0),
            int(wsum.get("total_reverse_task") or 0),
            [],
            [],
            [],
        )
        _add_weekly_matrix_sheet(wb, "Weekly_Matrix", wk_data, only_chronic=False)
        _add_weekly_matrix_sheet(wb, "Chronic_Breachers", wk_data, only_chronic=True)

    elif v == "agents":
        gran = "weekly" if (dimension or "").strip().lower() == "weekly" else "daily"
        ag_data = store.get_agent_analytics(
            start_date=start_date,
            end_date=end_date,
            granularity=gran,
            filters=clean_filters,
            limit=50000,
            include_daily_rows=True,
        )
        ag_sum = ag_data.get("summary") or {}
        periods = ag_data.get("periods") or []
        p_keys = [p["period_key"] for p in periods]
        p_hdrs = [(p["short_label"], 11, "#,##0") for p in periods]
        cat_list = ag_data.get("by_category_3") or []
        cat_names = [c["category_3"] for c in cat_list if c.get("category_3")]
        cat_hdrs = [(cn, 18, "#,##0") for cn in cat_names]

        meta_pairs = [
            ("View", f"AGENTS ({gran.upper()})"),
            ("Date Range", f"{s_iso or 'All'} to {e_iso or 'All'}"),
            ("Ingested Days", int(ag_sum.get("dates_count") or 0)),
            ("Active Filters", ", ".join(f"{k}={val}" for k, val in clean_filters.items()) or "None (Pan-India)"),
            ("Matched Agents", int(ag_sum.get("total_agents") or 0)),
            ("Total Tasks (Fwd+Rev)", int(ag_sum.get("total_tasks") or 0)),
        ]
        _build_ticket_summary_sheet(
            wb,
            f"Agent Escalations ({gran.upper()}) — {scope_tag}",
            sub_base,
            meta_pairs,
            0,
            0,
            int(ag_sum.get("total_forward_task") or 0),
            int(ag_sum.get("total_reverse_task") or 0),
            cat_list,
            [],
            [],
            counts_only=True,
        )

        # Period trend sheet (Daily or Weekly + Category 3 mix)
        pt_hdrs = [
            ("Period", 20, ""),
            ("Start Date", 12, ""),
            ("End Date", 12, ""),
            ("Days", 8, "#,##0"),
            ("Agents", 10, "#,##0"),
            ("Fwd Tasks", 11, "#,##0"),
            ("Rev Tasks", 11, "#,##0"),
            ("Total Tasks", 12, "#,##0"),
        ]
        pt_rows = [
            [
                p.get("period_label") or p.get("period_key"),
                p.get("start_date"),
                p.get("end_date"),
                int(p.get("days_count") or 0),
                int(p.get("agent_count") or 0),
                int(p.get("forward_task") or 0),
                int(p.get("reverse_task") or 0),
                int(p.get("total_task") or 0),
            ]
            for p in periods
        ]
        _write_generic_table_sheet(wb, "Period_Trend", pt_hdrs, pt_rows, banner_title=f"Agent Escalation {gran.title()} Trend")

        pan = ag_data.get("pan_india") or {}
        pan_hdrs = [
            ("Scope", 16, ""),
            ("Agents", 10, "#,##0"),
            ("Fwd Tasks", 11, "#,##0"),
            ("Rev Tasks", 11, "#,##0"),
            ("Total Tasks", 12, "#,##0"),
            ("Avg / Agent", 12, "0.00"),
            ("Top Category 3", 32, ""),
        ] + p_hdrs + cat_hdrs
        pan_row = [
            [
                "Pan India" if not clean_filters else scope_tag,
                int(pan.get("agent_count") or 0),
                int(pan.get("forward_task") or 0),
                int(pan.get("reverse_task") or 0),
                int(pan.get("total_task") or 0),
                float(pan.get("avg_per_agent") or 0),
                pan.get("top_category_3") or "",
            ]
            + [int(((pan.get("periods") or {}).get(pk) or {}).get("total_task") or 0) for pk in p_keys]
            + [int(((pan.get("cat3_counts") or {}).get(cn)) or 0) for cn in cat_names]
        ] if pan else []
        _write_generic_table_sheet(wb, "Pan_India", pan_hdrs, pan_row, banner_title=f"Pan-India Scope Summary ({gran})")

        for title, key_name, items in (
            ("By_Region", "region", ag_data.get("by_region") or []),
            ("By_CL", "cl", ag_data.get("by_cl") or []),
            ("By_AL", "al", ag_data.get("by_al") or []),
            ("By_Source_DC", "source_dc", ag_data.get("by_source_dc") or []),
            ("By_Dexter", "dexter", ag_data.get("by_dexter") or []),
        ):
            hdrs = [
                (key_name.upper(), 20, ""),
                ("Agents", 10, "#,##0"),
                ("Fwd Tasks", 11, "#,##0"),
                ("Rev Tasks", 11, "#,##0"),
                ("Total Tasks", 12, "#,##0"),
                ("Avg / Agent", 12, "0.00"),
                ("Top Category 3", 32, ""),
            ] + p_hdrs + cat_hdrs
            rws = [
                [
                    x.get(key_name),
                    int(x.get("agent_count") or 0),
                    int(x.get("forward_task") or 0),
                    int(x.get("reverse_task") or 0),
                    int(x.get("total_task") or 0),
                    float(x.get("avg_per_agent") or 0),
                    x.get("top_category_3") or "",
                ]
                + [int(((x.get("periods") or {}).get(pk) or {}).get("total_task") or 0) for pk in p_keys]
                + [int(((x.get("cat3_counts") or {}).get(cn)) or 0) for cn in cat_names]
                for x in items
            ]
            _write_generic_table_sheet(wb, title, hdrs, rws, banner_title=f"Agent Escalations {title.replace('_', ' ')} ({gran})")

        ag_hdrs = [
            ("Casper FHR ID", 14, ""),
            ("Agent Name", 24, ""),
            ("Region", 12, ""),
            ("CL", 18, ""),
            ("AL", 18, ""),
            ("Source DC", 12, ""),
            ("Dexter", 14, ""),
            ("Active Days", 11, "#,##0"),
            ("Fwd Tasks", 11, "#,##0"),
            ("Rev Tasks", 11, "#,##0"),
            ("Total Tasks", 12, "#,##0"),
            ("Top Category 3", 32, ""),
        ] + p_hdrs + cat_hdrs
        ag_rows = [
            [
                a.get("casper_fhr_id"),
                a.get("agent_name"),
                a.get("region"),
                a.get("cl"),
                a.get("al"),
                a.get("source_dc"),
                a.get("dc"),
                int(a.get("active_days") or 0),
                int(a.get("forward_task") or 0),
                int(a.get("reverse_task") or 0),
                int(a.get("total_task") or 0),
                a.get("top_category_3") or "",
            ]
            + [int(((a.get("periods") or {}).get(pk) or {}).get("total_task") or 0) for pk in p_keys]
            + [int(((a.get("cat3_counts") or {}).get(cn)) or 0) for cn in cat_names]
            for a in ag_data.get("agents") or []
        ]
        _write_generic_table_sheet(wb, "Agents_Summary", ag_hdrs, ag_rows, banner_title=f"Individual Agents ({gran} + Category 3 Columns)")

        dr_hdrs = [
            ("Date", 12, ""),
            ("Casper FHR ID", 14, ""),
            ("Agent Name", 24, ""),
            ("Region", 12, ""),
            ("CL", 18, ""),
            ("AL", 18, ""),
            ("Source DC", 12, ""),
            ("Dexter", 14, ""),
            ("Fwd Tasks", 10, "#,##0"),
            ("Rev Tasks", 10, "#,##0"),
            ("Total Tasks", 11, "#,##0"),
        ] + cat_hdrs
        dr_rows = [
            [
                dr.get("report_date"),
                dr.get("casper_fhr_id"),
                dr.get("agent_name"),
                dr.get("region"),
                dr.get("cl"),
                dr.get("al"),
                dr.get("source_dc"),
                dr.get("dc"),
                int(dr.get("forward_task") or 0),
                int(dr.get("reverse_task") or 0),
                int(dr.get("total_task") or 0),
            ]
            + [int(((dr.get("cat3_counts") or {}).get(cn)) or 0) for cn in cat_names]
            for dr in ag_data.get("daily_rows") or []
        ]
        _write_generic_table_sheet(wb, "Agents_Date_Cat3", dr_hdrs, dr_rows, banner_title="Agent × Date × Category 3 Complete Breakdown")
        _add_cat3_sheet(wb, "Agent_Category_3", cat_list, sub_base)
        if clean_filters.get("casper_fhr_id"):
            non_delayed, delayed, cap_t = _fetch_raw_tickets_split(store, start_date, end_date, {"casper_fhr_id": clean_filters["casper_fhr_id"]})
            cap_note = f"Capped at {MAX_RAW_TICKETS:,} raw rows." if cap_t else None
            _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)

    else:
        sm = store.get_escalation_summary(start_date=start_date, end_date=end_date, filters=clean_filters)
        ssum = sm.get("summary") or {}
        hubs = sm.get("by_dexter") or []
        if v == "hubs" and min_v > 0:
            hubs = [h for h in hubs if max(int(h.get("ofd") or 0), int(h.get("ofp") or 0)) >= min_v]
        dcs = sm.get("by_source_dc") or []
        cats = sm.get("by_category_3") or []

        include_tickets = v in ("cl", "al", "region_detail", "cl_detail", "al_detail", "audit", "pivot") or (v == "source_dc" and bool(clean_filters.get("source_dc")))
        non_delayed: List[Dict[str, Any]] = []
        delayed: List[Dict[str, Any]] = []
        cap_note: Optional[str] = None
        if include_tickets:
            non_delayed, delayed, capped = _fetch_raw_tickets_split(store, start_date, end_date, clean_filters)
            if capped:
                cap_note = f"Capped at {MAX_RAW_TICKETS:,} raw rows."

        meta_pairs = [
            ("View", v.upper()),
            ("Date Range", f"{s_iso or 'All'} to {e_iso or 'All'}"),
            ("Ingested Days", int(ssum.get("dates_count") or 0)),
            ("Active Filters", ", ".join(f"{k}={val}" for k, val in clean_filters.items()) or "None (Pan-India)"),
            ("Unique Source DCs", len(dcs)),
            ("Unique Hubs", len(hubs)),
        ]
        _build_ticket_summary_sheet(
            wb,
            f"Escalation BI — {v.upper()} ({scope_tag})",
            sub_base + (f" · Min Vol ≥ {min_v}" if min_v > 0 else ""),
            meta_pairs,
            int(ssum.get("total_ofd") or 0),
            int(ssum.get("total_ofp") or 0),
            int(ssum.get("total_forward_task") or 0),
            int(ssum.get("total_reverse_task") or 0),
            cats,
            non_delayed,
            delayed,
        )

        if v == "overview":
            _add_daily_weekly_sheets(wb, sm.get("daily_trend") or [], sm.get("weekly_trend") or [], sub_base)
            _add_trend_sheet(wb, "Daily_Weekly_Monthly", sm.get("daily_trend") or [], sm.get("weekly_trend") or [], sm.get("monthly_trend") or [])
            _add_source_dc_sheet(wb, "By_Source_DC", dcs, sub_base)
            _add_hub_ledger_sheet(wb, "By_Hub_Dexter", hubs, sub_base)
            _add_cat3_sheet(wb, "Category_3", cats, sub_base)
            if int(ssum.get("dates_count") or 0) >= 8:
                wk_data = store.get_escalation_hub_weekly(
                    dimension="dexter", start_date=start_date, end_date=end_date, filters=clean_filters, mode="weekly"
                )
                _add_weekly_matrix_sheet(wb, "Weekly_Hubs", wk_data)

        elif v == "hierarchy":
            for title, key_name, items in (
                ("By_Region", "region", sm.get("by_region") or []),
                ("By_CL", "cl", sm.get("by_cl") or []),
                ("By_AL", "al", sm.get("by_al") or []),
            ):
                hdrs = [
                    (key_name.upper(), 20, ""),
                    ("OFD", 12, "#,##0"), ("Fwd Tasks", 11, "#,##0"), ("Fwd EI (/1k)", 12, "0.00"),
                    ("OFP", 12, "#,##0"), ("Rev Tasks", 11, "#,##0"), ("Rev EI (/1k)", 12, "0.00"),
                    ("Total Tasks", 12, "#,##0"), ("Hubs", 9, "#,##0"), ("Top Category 3", 32, ""),
                ]
                rws = [
                    [x.get(key_name), int(x.get("ofd") or 0), int(x.get("forward_task") or 0), _ei_num(int(x.get("forward_task") or 0), int(x.get("ofd") or 0)),
                     int(x.get("ofp") or 0), int(x.get("reverse_task") or 0), _ei_num(int(x.get("reverse_task") or 0), int(x.get("ofp") or 0)),
                     int(x.get("total_tasks") or 0), int(x.get("dexter_count") or 0), x.get("top_category_3") or ""]
                    for x in items
                ]
                _write_generic_table_sheet(wb, title, hdrs, rws, banner_title=f"Performance {title.replace('_', ' ')}", ei_cols={4: FWD_THRESHOLD, 7: REV_THRESHOLD})
            _add_hub_ledger_sheet(wb, "All_Hubs", hubs, sub_base)
            _add_cat3_sheet(wb, "Category_3", cats, sub_base)
            _add_daily_weekly_sheets(wb, sm.get("daily_trend") or [], sm.get("weekly_trend") or [], sub_base)

        elif v in ("al", "al_detail", "cl", "cl_detail", "region_detail"):
            _add_daily_weekly_sheets(wb, sm.get("daily_trend") or [], sm.get("weekly_trend") or [], sub_base)
            if v in ("region_detail", "cl", "cl_detail"):
                sub_key = "cl" if v == "region_detail" else "al"
                sub_items = sm.get("by_cl") if v == "region_detail" else sm.get("by_al")
                hdrs = [
                    (sub_key.upper(), 20, ""),
                    ("OFD", 12, "#,##0"), ("Fwd Tasks", 11, "#,##0"), ("Fwd EI (/1k)", 12, "0.00"),
                    ("OFP", 12, "#,##0"), ("Rev Tasks", 11, "#,##0"), ("Rev EI (/1k)", 12, "0.00"),
                    ("Total Tasks", 12, "#,##0"), ("Hubs", 9, "#,##0"), ("Top Category 3", 32, ""),
                ]
                rws = [
                    [x.get(sub_key), int(x.get("ofd") or 0), int(x.get("forward_task") or 0), _ei_num(int(x.get("forward_task") or 0), int(x.get("ofd") or 0)),
                     int(x.get("ofp") or 0), int(x.get("reverse_task") or 0), _ei_num(int(x.get("reverse_task") or 0), int(x.get("ofp") or 0)),
                     int(x.get("total_tasks") or 0), int(x.get("dexter_count") or 0), x.get("top_category_3") or ""]
                    for x in (sub_items or [])
                ]
                _write_generic_table_sheet(wb, f"By_{sub_key.upper()}", hdrs, rws, banner_title=f"Performance By {sub_key.upper()}", ei_cols={4: FWD_THRESHOLD, 7: REV_THRESHOLD})
            _add_source_dc_sheet(wb, "Source_DCs", dcs, sub_base)
            hubs_tab = "AL_Hubs" if v in ("al", "al_detail") else "Hubs"
            _add_hub_ledger_sheet(wb, hubs_tab, hubs, sub_base)
            try:
                scoped_ag_filters = {k: clean_filters[k] for k in ("region", "cl", "al", "source_dc", "dexter") if k in clean_filters}
                ag_res = store.get_agent_analytics(
                    start_date=start_date,
                    end_date=end_date,
                    granularity="daily",
                    filters=scoped_ag_filters or None,
                    limit=5000,
                )
                _write_agent_defaulters_sheet(wb, ag_res.get("agents") or [], f"{scope_tag} — Agent Defaulters (Highest Task Count First)")
            except Exception:
                pass
            _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)

        elif v == "source_dc":
            _add_daily_weekly_sheets(wb, sm.get("daily_trend") or [], sm.get("weekly_trend") or [], sub_base)
            _add_source_dc_sheet(wb, "Source_DC_Summary", dcs, sub_base)
            _add_hub_ledger_sheet(wb, "Child_Hubs", hubs, sub_base)
            if include_tickets:
                _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)

        elif v == "hubs":
            _add_hub_ledger_sheet(wb, "Hub_Ledger", hubs, sub_base + (f" · Min Vol ≥ {min_v}" if min_v > 0 else ""))
            hygiene = [h for h in hubs if str(h.get("data_status") or "OK") != "OK"]
            _add_hub_ledger_sheet(wb, "Data_Hygiene_Issues", hygiene, "Hubs with No Self OFD/OFP or Zero OFD/OFP")

        elif v == "cat3":
            _add_cat3_sheet(wb, "All_Category_3", cats, sub_base)
            cat_names = [c.get("category_3") for c in cats if c.get("category_3")]
            c_hdrs = [("Date", 12, "")] + [(cn, 18, "#,##0") for cn in cat_names]
            c_rows = [
                [d.get("report_date")] + [int((d.get("counts") or {}).get(cn) or 0) for cn in cat_names]
                for d in sm.get("cat3_daily_trend") or []
            ]
            _write_generic_table_sheet(wb, "Cat3_Daily_Trend", c_hdrs, c_rows, banner_title="All Category 3 Daily Trend")
            mat_dim = matrix_dimension if matrix_dimension in ("region", "cl", "al", "source_dc", "dexter") else "region"
            mat = store.get_escalation_matrix(dimension=mat_dim, start_date=start_date, end_date=end_date, filters=clean_filters)
            _add_matrix_sheet(wb, "Cross_Pivot_Matrix", mat)

        elif v == "pivot":
            mat_dim = matrix_dimension if matrix_dimension in ("region", "cl", "al", "source_dc", "dexter") else "region"
            mat = store.get_escalation_matrix(dimension=mat_dim, start_date=start_date, end_date=end_date, filters=clean_filters)
            _add_matrix_sheet(wb, "Cross_Pivot_Matrix", mat)
            _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)

        elif v == "audit":
            _write_ticket_sheet(wb, "Tickets", list(non_delayed) + list(delayed), _FILL_HDR, cap_note)
            bl = store.get_escalation_backlog(start_date=start_date, end_date=end_date, filters=clean_filters)
            bl_hdrs = [("Category 3", 38, ""), ("Leg", 12, "center"), ("Total", 10, "#,##0"), ("Open", 10, "#,##0"), ("Closed", 10, "#,##0"), ("Open %", 10, "0.00%")]
            bl_rows = [
                [c.get("category_3"), c.get("leg"), int(c.get("total") or 0), int(c.get("open_count") or 0), int(c.get("closed_count") or 0), (float(c.get("open_pct") or 0) / 100.0)]
                for c in bl.get("by_category_3_backlog") or []
            ]
            _write_generic_table_sheet(wb, "Backlog_By_Cat3", bl_hdrs, bl_rows, banner_title="Open Backlog by Category 3")
            unmapped = [h for h in hubs if h.get("al") == "Unassigned" or h.get("cl") == "Unassigned" or not h.get("al") or not h.get("cl")]
            _add_hub_ledger_sheet(wb, "Unassigned_AL_CL", unmapped, "Hubs missing AL / CL mapping")

    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue(), filename
