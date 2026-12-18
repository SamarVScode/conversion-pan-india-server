#!/usr/bin/env python3
"""
L4D Retention & Fake Activation Dashboard Engine
================================================
1:1 Python port of gas-agent-summary-app's MappingService.js, L4DEngine.js,
FakeActivationService.js, and Controller.js, backed by SupabaseStore and
CACHE_DIR session JSON files (`L4D_SESSION_{session_id}.json`).
"""

import json
import logging
import math
import re
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple, Union

try:
    from zoneinfo import ZoneInfo

    _IST_TZ = ZoneInfo("Asia/Kolkata")
except Exception:  # pragma: no cover - fallback when tzdata is absent
    _IST_TZ = timezone(timedelta(hours=5, minutes=30))

from config import settings
from core.supabase_store import SupabaseStore, normalize_iso_date

log = logging.getLogger("conversion_report_server.l4d_dashboard_engine")

_EMPTY_TOKENS = {"", "none", "nan", "nat", "null"}
_PLACEHOLDER_NAME_RE = re.compile(r"^Agent\s*\(", re.IGNORECASE)
_TRAILING_DOT_ZERO_RE = re.compile(r"^\d+\.0+$")


def _now_ist() -> datetime:
    return datetime.now(_IST_TZ)


def _today_ist() -> date:
    return _now_ist().date()


def _parse_date(val: Any) -> Optional[date]:
    """Parse date/datetime/ISO/DD-MM-YYYY/DD-MMM-YYYY values into a `datetime.date`."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val

    iso = normalize_iso_date(val)
    if iso:
        try:
            return date.fromisoformat(iso)
        except ValueError:
            pass

    if isinstance(val, str):
        s = val.strip()
        if not s or s.lower() in _EMPTY_TOKENS:
            return None
        parts = re.split(r"[-/]", s)
        if len(parts) == 3:
            try:
                if len(parts[0]) == 4:
                    return date(int(parts[0]), int(parts[1]), int(parts[2]))
                if len(parts[2]) == 4:
                    return date(int(parts[2]), int(parts[1]), int(parts[0]))
            except ValueError:
                pass
    return None


def _fmt_d_mmm(d: date) -> str:
    """Format date as `d-MMM` without leading zero (e.g. `5-Dec`)."""
    return f"{d.day}-{d.strftime('%b')}"


def _fmt_dd_mmm(d: date) -> str:
    """Format date as `dd-MMM` with leading zero (e.g. `05-Dec`)."""
    return d.strftime("%d-%b")


def _fmt_d_mmm_yyyy(d: date) -> str:
    """Format date as `d MMM yyyy` without leading zero (e.g. `5 Dec 2026`)."""
    return f"{d.day} {d.strftime('%b %Y')}"


def _fmt_dd_mmm_yyyy(d: date) -> str:
    """Format date as `dd-MMM-yyyy` (e.g. `05-Dec-2026`)."""
    return d.strftime("%d-%b-%Y")


def _normalize_casper_id(val: Any) -> str:
    if val is None or isinstance(val, bool):
        return ""
    if isinstance(val, int):
        s = str(val)
    elif isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return ""
        s = str(int(val)) if val.is_integer() else str(val)
    else:
        s = str(val)
    s = s.strip().upper()
    if _TRAILING_DOT_ZERO_RE.fullmatch(s):
        s = s.split(".", 1)[0]
    if not s or s in ("NONE", "NAN", "NAT", "NULL", "N/A", "0"):
        return ""
    return s


def _canonical_label(raw: Any) -> str:
    t = str(raw if raw is not None else "").strip()
    if not t or t.lower() in ("unassigned", "none", "nan", "nat", "null"):
        return "Unassigned"
    return t


def _normalize_zone(raw: Any) -> str:
    t = str(raw if raw is not None else "").strip()
    if not t or t.lower() in ("unassigned", "none", "nan", "nat", "null"):
        return "Unassigned"
    low = t.lower()
    if low in ("north", "east", "west", "south"):
        return low.capitalize()
    return t


def _is_placeholder_name(name: Any) -> bool:
    s = str(name or "").strip()
    return (not s) or bool(_PLACEHOLDER_NAME_RE.match(s))


# ---------------------------------------------------------------------------
# Mapping Service Port
# ---------------------------------------------------------------------------


def normalize_source_dc(raw_dc: Any) -> str:
    """
    Universal 3-letter Source DC normalizer matching MappingService.normalizeSourceDC:
    CAR-KHR, CAR_KHR, CARKHR, DKU-PNV -> CAR, DKU. Preserves 'UNKNOWN'.
    """
    if raw_dc is None or isinstance(raw_dc, bool):
        return ""
    if isinstance(raw_dc, float) and (math.isnan(raw_dc) or math.isinf(raw_dc)):
        return ""
    clean = str(raw_dc).strip().upper()
    if not clean or clean in ("NONE", "NAN", "NAT", "NULL"):
        return ""
    if clean == "UNKNOWN":
        return "UNKNOWN"
    base = re.split(r"[-_]", clean)[0].strip()
    return base[:3] if len(base) >= 3 else base


def build_mapping_index(
    dc_mapping_rows: Optional[Iterable[Dict[str, Any]]],
) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, str]], Dict[str, Dict[str, str]]]:
    """
    Build MappingService structures from `dc_mapping` rows:
    - mapping_list: deduped per normalized 3-letter `sourceDC` (first row wins), with sorted `miniDCs`
    - dc_lookup_map: `sourceDC.lower()` -> `{mensaAL, mensaCL, zone, sourceDC}` (first row wins)
    - mini_dc_map: `dc_code.lower()` -> `{sourceDC, mensaAL, mensaCL, zone}` (first row wins)
    """
    mapping_list: List[Dict[str, Any]] = []
    dc_lookup_map: Dict[str, Dict[str, str]] = {}
    mini_dc_map: Dict[str, Dict[str, str]] = {}
    source_dc_to_mini_dcs: Dict[str, List[str]] = {}

    for row in dc_mapping_rows or []:
        if not isinstance(row, dict):
            continue
        raw_src = row.get("source_dc") if "source_dc" in row else row.get("sourceDC")
        source_dc = normalize_source_dc(raw_src)

        raw_code_val = row.get("dc_code") if "dc_code" in row else row.get("dcCode")
        if raw_code_val is None and "miniDC" in row:
            raw_code_val = row.get("miniDC")
        raw_dc_code = str(raw_code_val or "").strip().upper()
        if raw_dc_code in ("NONE", "NAN", "NAT", "NULL"):
            raw_dc_code = ""

        mensa_al = _canonical_label(
            row.get("mensa_al") if "mensa_al" in row else row.get("mensaAL")
        )
        mensa_cl = _canonical_label(
            row.get("mensa_cl") if "mensa_cl" in row else row.get("mensaCL")
        )
        zone = _normalize_zone(row.get("zone"))

        meta = {
            "sourceDC": source_dc,
            "mensaAL": mensa_al,
            "mensaCL": mensa_cl,
            "zone": zone,
        }

        if raw_dc_code:
            dc_code_key = raw_dc_code.lower()
            if dc_code_key not in mini_dc_map:
                mini_dc_map[dc_code_key] = meta
            if source_dc and source_dc != "UNKNOWN":
                src_key = source_dc.lower()
                arr = source_dc_to_mini_dcs.setdefault(src_key, [])
                if raw_dc_code not in arr:
                    arr.append(raw_dc_code)

        # Also absorb pre-populated `miniDCs` list if caller passed MappingService format
        extra_minis = row.get("miniDCs")
        if isinstance(extra_minis, list) and source_dc and source_dc != "UNKNOWN":
            src_key = source_dc.lower()
            arr = source_dc_to_mini_dcs.setdefault(src_key, [])
            for mc in extra_minis:
                mc_up = str(mc or "").strip().upper()
                if not mc_up:
                    continue
                if mc_up not in arr:
                    arr.append(mc_up)
                mc_key = mc_up.lower()
                if mc_key not in mini_dc_map:
                    mini_dc_map[mc_key] = meta

        if source_dc and source_dc != "UNKNOWN":
            key = source_dc.lower()
            if key not in dc_lookup_map:
                dc_lookup_map[key] = {
                    "mensaAL": mensa_al,
                    "mensaCL": mensa_cl,
                    "zone": zone,
                    "sourceDC": source_dc,
                }
                mapping_list.append(
                    {
                        "mensaAL": mensa_al,
                        "mensaCL": mensa_cl,
                        "zone": zone,
                        "sourceDC": source_dc,
                        "miniDCs": [],
                    }
                )

    for entry in mapping_list:
        src = entry["sourceDC"]
        minis = source_dc_to_mini_dcs.get(src.lower()) or [src]
        entry["miniDCs"] = sorted(minis)

    return mapping_list, dc_lookup_map, mini_dc_map


def resolve_source_dc(
    raw_dc_code: Any,
    raw_source_dc: Any = "",
    mini_dc_map: Optional[Dict[str, Dict[str, str]]] = None,
) -> str:
    """
    Resolve a 3-letter Source DC given a raw DC Code (e.g. 'BLD-SJP') and/or raw Source DC.
    Priority:
      1. mini_dc_map[raw_dc_code.lower()].sourceDC
      2. mini_dc_map[raw_source_dc.lower()].sourceDC
      3. normalize_source_dc(raw_source_dc or raw_dc_code) or 'UNKNOWN'
    """
    if mini_dc_map:
        if raw_dc_code is not None:
            key_code = str(raw_dc_code).strip().lower()
            if key_code and key_code in mini_dc_map:
                hit_src = mini_dc_map[key_code].get("sourceDC", "")
                if hit_src and hit_src != "UNKNOWN":
                    return hit_src
        if raw_source_dc is not None:
            key_src = str(raw_source_dc).strip().lower()
            if key_src and key_src in mini_dc_map:
                hit_src = mini_dc_map[key_src].get("sourceDC", "")
                if hit_src and hit_src != "UNKNOWN":
                    return hit_src

    fallback = normalize_source_dc(raw_source_dc or raw_dc_code)
    return fallback or "UNKNOWN"


def resolve_dc_meta(
    dc_clean: Any,
    mini_dc_clean: Any = "",
    dc_lookup_map: Optional[Dict[str, Dict[str, str]]] = None,
    mini_dc_map: Optional[Dict[str, Dict[str, str]]] = None,
    dc_to_al_map: Optional[Dict[str, str]] = None,
) -> Dict[str, str]:
    """
    Resolve `{mensaAL, mensaCL, zone}` matching L4DEngine.js `resolveDcMeta`:
      1. mini_dc_map[mini_dc_clean.lower()]
      2. dc_lookup_map[dc_clean.lower()] (or substring fallback when not 'unknown')
      3. dc_to_al_map[dc_clean.lower()]
      4. Default Unassigned
    """
    lower = str(dc_clean or "").strip().lower()
    mini_lower = str(mini_dc_clean or "").strip().lower()

    meta: Optional[Dict[str, str]] = None
    if mini_lower and mini_dc_map:
        mini_hit = mini_dc_map.get(mini_lower)
        if mini_hit:
            meta = {
                "mensaAL": mini_hit.get("mensaAL", "Unassigned"),
                "mensaCL": mini_hit.get("mensaCL", "Unassigned"),
                "zone": mini_hit.get("zone", "Unassigned"),
            }

    if meta is None and dc_lookup_map:
        meta = dc_lookup_map.get(lower)
        if meta is None and lower and lower != "unknown":
            for k, v in dc_lookup_map.items():
                if k and (k in lower or lower in k):
                    meta = v
                    break

    if meta is None and dc_to_al_map and lower in dc_to_al_map:
        meta = {
            "mensaAL": dc_to_al_map[lower],
            "mensaCL": "Unassigned",
            "zone": "Unassigned",
        }

    if meta:
        return {
            "mensaAL": _canonical_label(meta.get("mensaAL")),
            "mensaCL": _canonical_label(meta.get("mensaCL")),
            "zone": _canonical_label(meta.get("zone")),
        }
    return {"mensaAL": "Unassigned", "mensaCL": "Unassigned", "zone": "Unassigned"}


# ---------------------------------------------------------------------------
# L4D Retention & Inactivity Engine Port
# ---------------------------------------------------------------------------


def _get_formatted_offset_date(
    ref_date: date,
    days_back: int,
    cache: Optional[Dict[int, str]] = None,
) -> str:
    if cache is not None and days_back in cache:
        return cache[days_back]
    formatted = _fmt_d_mmm(ref_date - timedelta(days=days_back))
    if cache is not None:
        cache[days_back] = formatted
    return formatted


def analyze_retention_and_inactivity(
    today: Any,
    days_ago_latest: int,
    days_ago_prev: Optional[int],
    has_same_day: bool,
    offset_date_cache: Optional[Dict[int, str]] = None,
) -> Dict[str, Any]:
    """
    Exact 1:1 port of L4DEngine.analyzeRetentionAndInactivity.
    """
    today_date = _parse_date(today) or _today_ist()
    today_formatted = _fmt_d_mmm(today_date)
    cache = offset_date_cache if offset_date_cache is not None else {}

    def get_offset(days_back: int) -> str:
        return _get_formatted_offset_date(today_date, days_back, cache)

    if days_ago_latest == 0:
        if days_ago_prev is None:
            return {
                "code": "ACTIVE_TODAY",
                "label": "Incrementals (New)",
                "isL4D": True,
                "isNew": True,
                "idleDays": 0,
                "inactiveRange": "None",
                "reactivationType": "NEW_AGENT",
                "reactivationLabel": "Incrementals (New)",
                "badgeClass": "bg-cyan-50 text-cyan-700 border border-cyan-200 font-bold",
                "dotColor": "bg-cyan-500",
            }

        idle_gap = days_ago_prev - 1
        if idle_gap <= 0:
            return {
                "code": "ACTIVE_TODAY",
                "label": "Active",
                "isL4D": True,
                "idleDays": 0,
                "inactiveRange": "None",
                "reactivationType": "ACTIVE",
                "reactivationLabel": "Active",
                "badgeClass": "bg-emerald-50 text-emerald-700 border border-emerald-200 font-semibold",
                "dotColor": "bg-emerald-500",
            }
        if idle_gap == 1:
            return {
                "code": "ACTIVE_TODAY",
                "label": "Active Today (Reactivated after 1d idle)",
                "isL4D": True,
                "idleDays": 0,
                "priorIdleDays": 1,
                "inactiveRange": get_offset(1),
                "reactivationType": "REACTIVATED_1D",
                "reactivationLabel": "Reactivated (1d Idle)",
                "badgeClass": "bg-emerald-50 text-emerald-800 border border-emerald-300 font-bold",
                "dotColor": "bg-emerald-600",
            }
        if idle_gap == 2:
            return {
                "code": "ACTIVE_TODAY",
                "label": "Active Today (Reactivated after 2d idle)",
                "isL4D": True,
                "idleDays": 0,
                "priorIdleDays": 2,
                "inactiveRange": f"{get_offset(2)} to {get_offset(1)}",
                "reactivationType": "REACTIVATED_2D",
                "reactivationLabel": "Reactivated (2d Idle)",
                "badgeClass": "bg-emerald-100 text-emerald-900 border border-emerald-400 font-bold",
                "dotColor": "bg-emerald-600",
            }
        if idle_gap == 3:
            return {
                "code": "ACTIVE_TODAY",
                "label": "Active Today (Reactivated on Cutoff Day)",
                "isL4D": True,
                "idleDays": 0,
                "priorIdleDays": 3,
                "inactiveRange": f"{get_offset(3)} to {get_offset(1)}",
                "reactivationType": "REACTIVATED_DAY4_SAVED",
                "reactivationLabel": "Reactivated on Cutoff Day",
                "badgeClass": "bg-emerald-100 text-emerald-900 border border-emerald-500 font-extrabold",
                "dotColor": "bg-emerald-700",
            }
        return {
            "code": "ACTIVE_TODAY",
            "label": "Incrementals (L4D)",
            "isL4D": True,
            "isNew": True,
            "idleDays": 0,
            "priorIdleDays": idle_gap,
            "inactiveRange": f"{get_offset(idle_gap)} to {get_offset(1)}",
            "reactivationType": "INCREMENTAL",
            "reactivationLabel": "Incrementals (L4D)",
            "badgeClass": "bg-cyan-100 text-cyan-900 border border-cyan-300 font-bold",
            "dotColor": "bg-cyan-600",
        }

    if days_ago_latest == 1:
        if not has_same_day:
            d1_str = get_offset(1)
            return {
                "code": "DAY_1",
                "label": f"Active ({d1_str})",
                "isL4D": True,
                "idleDays": 0,
                "inactiveRange": "None",
                "reactivationType": "NONE",
                "reactivationLabel": f"Active ({d1_str})",
                "badgeClass": "bg-emerald-50 text-emerald-700 border border-emerald-200 font-semibold",
                "dotColor": "bg-emerald-500",
            }
        return {
            "code": "DAY_1",
            "label": "1 Day Ago",
            "isL4D": True,
            "idleDays": 1,
            "inactiveRange": today_formatted,
            "reactivationType": "NONE",
            "reactivationLabel": "Safe (1d Idle)",
            "badgeClass": "bg-blue-50 text-blue-700 border border-blue-200 font-semibold",
            "dotColor": "bg-blue-500",
        }

    if days_ago_latest == 2:
        if not has_same_day:
            d2_str = get_offset(2)
            return {
                "code": "DAY_2",
                "label": f"Safe Idle ({d2_str})",
                "isL4D": True,
                "idleDays": 1,
                "inactiveRange": get_offset(1),
                "reactivationType": "NONE",
                "reactivationLabel": f"Safe Idle ({d2_str})",
                "badgeClass": "bg-blue-50 text-blue-700 border border-blue-200 font-semibold",
                "dotColor": "bg-blue-500",
            }
        return {
            "code": "DAY_2",
            "label": "2 Days Ago",
            "isL4D": True,
            "idleDays": 2,
            "inactiveRange": f"{get_offset(1)} to {today_formatted}",
            "reactivationType": "NONE",
            "reactivationLabel": "Safe (2d Idle)",
            "badgeClass": "bg-slate-100 text-slate-700 border border-slate-200 font-medium",
            "dotColor": "bg-slate-400",
        }

    if days_ago_latest == 3:
        return {
            "code": "DUE_TOMORROW",
            "label": "Need Activation Tomorrow",
            "isL4D": True,
            "idleDays": 3 if has_same_day else 2,
            "inactiveRange": f"{get_offset(2)} to {today_formatted if has_same_day else get_offset(1)}",
            "reactivationType": "NONE",
            "reactivationLabel": "Due Tomorrow (3d Idle)",
            "badgeClass": "bg-amber-100 text-amber-900 border border-amber-300 font-bold",
            "dotColor": "bg-amber-500",
        }

    if days_ago_latest == 4:
        return {
            "code": "DUE_TODAY",
            "label": "Need Activation Today (Day 4)",
            "isL4D": True,
            "idleDays": 4 if has_same_day else 3,
            "inactiveRange": f"{get_offset(3)} to {today_formatted if has_same_day else get_offset(1)}",
            "reactivationType": "NONE",
            "reactivationLabel": "Critical Due Today (4d Cutoff)",
            "badgeClass": "bg-rose-100 text-rose-800 border border-rose-300 font-bold",
            "dotColor": "bg-rose-600",
        }

    return {
        "code": "INACTIVE",
        "label": f"{days_ago_latest}d ago (Inactive)",
        "isL4D": False,
        "idleDays": days_ago_latest,
        "inactiveRange": f"{get_offset(days_ago_latest - 1)} to {today_formatted if has_same_day else get_offset(1)}",
        "reactivationType": "NONE",
        "reactivationLabel": "Inactive (>4d Idle)",
        "badgeClass": "bg-slate-100 text-slate-400 border border-slate-200",
        "dotColor": "bg-slate-300",
    }


def _extract_entry_fields(entry: Dict[str, Any]) -> Tuple[str, str, str, str, Any]:
    """Normalize both camelCase (JS) and snake_case (d1_agent_view) entry dicts."""
    raw_cid = (
        entry.get("casperId")
        if "casperId" in entry
        else entry.get("casper_fhr_id", entry.get("casper_id"))
    )
    casper_id = _normalize_casper_id(raw_cid)

    raw_name = (
        entry.get("name")
        if "name" in entry
        else entry.get("agent_name", entry.get("agentName", ""))
    )
    entry_name = str(raw_name or "").strip()

    raw_src = (
        entry.get("sourceDC")
        if "sourceDC" in entry
        else entry.get("source_dc", "")
    )
    raw_mini = (
        entry.get("miniDC")
        if "miniDC" in entry
        else entry.get("mini_dc", entry.get("dc", ""))
    )
    raw_date = (
        entry.get("activityDate")
        if "activityDate" in entry
        else entry.get("report_date", entry.get("date"))
    )
    return casper_id, entry_name, str(raw_src or ""), str(raw_mini or ""), raw_date


def process_l4d_data(
    raw_entries: Iterable[Dict[str, Any]],
    mapping_rows: Optional[Iterable[Dict[str, Any]]] = None,
    has_same_day: bool = False,
    dates_processed: Optional[List[str]] = None,
    reference_date: Any = None,
    *,
    dc_lookup_map: Optional[Dict[str, Dict[str, str]]] = None,
    mini_dc_map: Optional[Dict[str, Dict[str, str]]] = None,
    mapping_list: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    """
    Exact 1:1 port of L4DEngine.processL4DData.
    Merges raw agent activity entries into unique master agent rows and builds
    DC, Mini-DC, AL, CL, Zone, and Global aggregations.
    """
    today = _parse_date(reference_date) or _today_ist()
    offset_date_cache: Dict[int, str] = {}
    date_info_cache: Dict[str, Optional[Dict[str, Any]]] = {}

    if mapping_list is None or dc_lookup_map is None or mini_dc_map is None:
        built_list, built_dc_map, built_mini_map = build_mapping_index(mapping_rows)
        if mapping_list is None:
            mapping_list = built_list
        if dc_lookup_map is None:
            dc_lookup_map = built_dc_map
        if mini_dc_map is None:
            mini_dc_map = built_mini_map

    def get_date_info(raw_date: Any) -> Optional[Dict[str, Any]]:
        if isinstance(raw_date, (date, datetime)):
            key = raw_date.isoformat()
        else:
            key = str(raw_date or "").strip()
        if not key:
            return None
        if key in date_info_cache:
            return date_info_cache[key]

        dt = _parse_date(raw_date)
        if dt is None:
            date_info_cache[key] = None
            return None
        info = {
            "dateObj": dt,
            "iso": dt.strftime("%Y-%m-%d"),
            "dMmmYyyy": _fmt_d_mmm_yyyy(dt),
            "dMmm": _fmt_d_mmm(dt),
        }
        date_info_cache[key] = info
        date_info_cache[info["iso"]] = info
        return info

    # 1. Group by Casper ID to track all distinct active dates and best metadata
    agent_map: Dict[str, Dict[str, Any]] = {}
    for entry in raw_entries or []:
        if not isinstance(entry, dict):
            continue
        casper_id, entry_name, raw_src, raw_mini, raw_date = _extract_entry_fields(entry)
        if not casper_id:
            continue

        d_info = get_date_info(raw_date)
        if d_info is None:
            continue

        entry_date = d_info["dateObj"]
        norm_mini_dc = str(raw_mini or raw_src or "").strip().upper()
        norm_source_dc = resolve_source_dc(norm_mini_dc, raw_src, mini_dc_map) or "UNKNOWN"

        existing = agent_map.get(casper_id)
        if existing is None:
            agent_map[casper_id] = {
                "casperId": casper_id,
                "name": entry_name,
                "sourceDC": norm_source_dc,
                "miniDC": norm_mini_dc,
                "lastMetaDate": entry_date,
                "datesSet": {d_info["iso"]},
                "datesList": [d_info],
            }
        else:
            if d_info["iso"] not in existing["datesSet"]:
                existing["datesSet"].add(d_info["iso"])
                existing["datesList"].append(d_info)

            is_newer = entry_date > existing["lastMetaDate"]
            is_same_date = entry_date == existing["lastMetaDate"]
            existing_is_generic = (
                not existing["miniDC"]
                or existing["miniDC"] == existing["sourceDC"]
                or existing["miniDC"] == "UNKNOWN"
            )
            entry_has_specific_mini_dc = bool(
                norm_mini_dc and norm_mini_dc != "UNKNOWN" and norm_mini_dc != norm_source_dc
            )

            if is_newer:
                existing["lastMetaDate"] = entry_date
                if entry_name and (
                    not _is_placeholder_name(entry_name)
                    or _is_placeholder_name(existing["name"])
                ):
                    existing["name"] = entry_name
                if norm_source_dc and norm_source_dc != "UNKNOWN":
                    existing["sourceDC"] = norm_source_dc
                elif not existing["sourceDC"] and norm_source_dc:
                    existing["sourceDC"] = norm_source_dc
                if norm_mini_dc and norm_mini_dc != "UNKNOWN":
                    existing["miniDC"] = norm_mini_dc
                elif norm_source_dc and not existing["miniDC"]:
                    existing["miniDC"] = norm_source_dc
            elif is_same_date:
                if entry_name and (
                    not _is_placeholder_name(entry_name)
                    and _is_placeholder_name(existing["name"])
                ):
                    existing["name"] = entry_name
                if (
                    norm_source_dc
                    and norm_source_dc != "UNKNOWN"
                    and (not existing["sourceDC"] or existing["sourceDC"] == "UNKNOWN")
                ):
                    existing["sourceDC"] = norm_source_dc
                if entry_has_specific_mini_dc and existing_is_generic:
                    existing["miniDC"] = norm_mini_dc
                    if norm_source_dc and norm_source_dc != "UNKNOWN":
                        existing["sourceDC"] = norm_source_dc

    # 2. Classify each agent
    agents_list: List[Dict[str, Any]] = []
    dc_mapping_cache: Dict[str, Dict[str, str]] = {}

    def _cached_resolve_meta(dc_clean: str, mini_dc_clean: str) -> Dict[str, str]:
        cache_key = str(mini_dc_clean or "").strip().lower() or str(dc_clean or "").strip().lower()
        if cache_key in dc_mapping_cache:
            return dc_mapping_cache[cache_key]
        res = resolve_dc_meta(
            dc_clean,
            mini_dc_clean,
            dc_lookup_map=dc_lookup_map,
            mini_dc_map=mini_dc_map,
        )
        dc_mapping_cache[cache_key] = res
        return res

    for agent in agent_map.values():
        if len(agent["datesList"]) > 1:
            agent["datesList"].sort(key=lambda d: d["dateObj"], reverse=True)

        latest_info = agent["datesList"][0]
        prev_info = agent["datesList"][1] if len(agent["datesList"]) > 1 else None

        days_ago_latest = (today - latest_info["dateObj"]).days
        days_ago_prev = (today - prev_info["dateObj"]).days if prev_info else None

        analysis = analyze_retention_and_inactivity(
            today,
            days_ago_latest,
            days_ago_prev,
            has_same_day,
            offset_date_cache=offset_date_cache,
        )

        dc_clean = (
            resolve_source_dc(agent["miniDC"], agent["sourceDC"], mini_dc_map) or "UNKNOWN"
        )
        mini_dc_clean = str(agent["miniDC"] or dc_clean).strip().upper() or dc_clean
        meta = _cached_resolve_meta(dc_clean, mini_dc_clean)

        agents_list.append(
            {
                "casperId": agent["casperId"],
                "name": agent["name"] or f"Agent ({agent['casperId']})",
                "sourceDC": dc_clean,
                "miniDC": mini_dc_clean,
                "mensaAL": meta["mensaAL"],
                "mensaCL": meta["mensaCL"],
                "zone": meta["zone"],
                "lastActive": latest_info["iso"],
                "lastActiveFormatted": latest_info["dMmmYyyy"],
                "prevActive": prev_info["iso"] if prev_info else "N/A",
                "prevActiveFormatted": prev_info["dMmmYyyy"] if prev_info else "None",
                "inactiveRange": analysis["inactiveRange"],
                "idleDays": analysis["idleDays"],
                "statusCode": analysis["code"],
                "statusLabel": analysis["label"],
                "reactivationType": analysis["reactivationType"],
                "reactivationLabel": analysis["reactivationLabel"],
                "badgeClass": analysis["badgeClass"],
                "dotColor": analysis["dotColor"],
                "isL4D": analysis["isL4D"],
                "isNew": analysis.get("isNew", False),
            }
        )

    # 3. Build DC, Mini-DC, AL, CL, and Zone Aggregations
    dc_metrics: Dict[str, Dict[str, Any]] = {}
    mini_dc_metrics: Dict[str, Dict[str, Any]] = {}
    al_metrics: Dict[str, Dict[str, Any]] = {}
    cl_metrics: Dict[str, Dict[str, Any]] = {}
    zone_metrics: Dict[str, Dict[str, Any]] = {}

    def create_group_bucket(key_field: str, key_value: str) -> Dict[str, Any]:
        return {
            key_field: key_value,
            "mappedDCs": [],
            "totalAgents": 0,
            "totalL4D": 0,
            "totalActiveToday": 0,
            "totalReactivated": 0,
            "totalNew": 0,
            "totalDay1": 0,
            "totalDay2": 0,
            "totalDay3": 0,
            "totalIdle1_2": 0,
            "totalDueTomorrow": 0,
            "totalDueToday": 0,
            "totalInactive": 0,
        }

    def create_dc_bucket(dc: str, al: str, cl: str, zone: str) -> Dict[str, Any]:
        return {
            "sourceDC": dc,
            "mensaAL": al,
            "mensaCL": cl,
            "zone": zone,
            "totalAgents": 0,
            "l4dCount": 0,
            "activeTodayCount": 0,
            "reactivatedCount": 0,
            "newCount": 0,
            "day1Count": 0,
            "day2Count": 0,
            "day3Count": 0,
            "idle1_2Count": 0,
            "dueTomorrowCount": 0,
            "dueTodayCount": 0,
            "inactiveCount": 0,
        }

    def create_mini_dc_bucket(mini_dc: str, src_dc: str, al: str) -> Dict[str, Any]:
        return {
            "miniDC": mini_dc,
            "sourceDC": src_dc,
            "mensaAL": al,
            "totalAgents": 0,
            "l4dCount": 0,
            "activeTodayCount": 0,
            "newCount": 0,
            "day1Count": 0,
            "day2Count": 0,
            "idle1_2Count": 0,
            "dueTomorrowCount": 0,
            "dueTodayCount": 0,
            "inactiveCount": 0,
        }

    def get_or_create_group_bucket(
        map_obj: Dict[str, Dict[str, Any]], key_field: str, raw_label: str, dc: str
    ) -> Dict[str, Any]:
        display_val = _canonical_label(raw_label)
        lower_key = display_val.lower()
        if lower_key not in map_obj:
            map_obj[lower_key] = create_group_bucket(key_field, display_val)
        elif map_obj[lower_key][key_field] == "Unassigned" and display_val != "Unassigned":
            map_obj[lower_key][key_field] = display_val
        if dc and dc not in map_obj[lower_key]["mappedDCs"]:
            map_obj[lower_key]["mappedDCs"].append(dc)
        return map_obj[lower_key]

    for m in mapping_list:
        dc = normalize_source_dc(m.get("sourceDC"))
        if not dc or dc == "UNKNOWN":
            continue
        al = _canonical_label(m.get("mensaAL"))
        cl = _canonical_label(m.get("mensaCL"))
        zone = _canonical_label(m.get("zone"))

        if dc not in dc_metrics:
            dc_metrics[dc] = create_dc_bucket(dc, al, cl, zone)
        get_or_create_group_bucket(al_metrics, "mensaAL", al, dc)
        get_or_create_group_bucket(cl_metrics, "mensaCL", cl, dc)
        get_or_create_group_bucket(zone_metrics, "zone", zone, dc)

    for dc_code_lower, meta in mini_dc_map.items():
        mini_key = str(dc_code_lower or "").strip().upper()
        src_dc = normalize_source_dc(meta.get("sourceDC"))
        if not mini_key or mini_key == "UNKNOWN" or not src_dc or src_dc == "UNKNOWN":
            continue
        if mini_key not in mini_dc_metrics:
            mini_dc_metrics[mini_key] = create_mini_dc_bucket(
                mini_key, src_dc, _canonical_label(meta.get("mensaAL"))
            )

    total_l4d = 0
    total_active_today = 0
    total_reactivated = 0
    total_new = 0
    day1_total = 0
    day2_total = 0
    day3_total = 0
    total_due_tomorrow = 0
    total_due_today = 0
    total_inactive = 0

    for a in agents_list:
        dc = a["sourceDC"]
        mini_dc_key = str(a["miniDC"] or dc or "").strip().upper()
        al = a["mensaAL"]
        cl = a["mensaCL"]
        zone = a["zone"]

        if dc != "UNKNOWN" and dc not in dc_metrics:
            dc_metrics[dc] = create_dc_bucket(dc, al, cl, zone)
        if mini_dc_key and mini_dc_key != "UNKNOWN" and mini_dc_key not in mini_dc_metrics:
            mini_dc_metrics[mini_dc_key] = create_mini_dc_bucket(
                mini_dc_key, dc if dc != "UNKNOWN" else mini_dc_key, al
            )

        al_bucket = get_or_create_group_bucket(al_metrics, "mensaAL", al, dc)
        cl_bucket = get_or_create_group_bucket(cl_metrics, "mensaCL", cl, dc)
        zone_bucket = get_or_create_group_bucket(zone_metrics, "zone", zone, dc)

        status_code = a["statusCode"]
        react_type = a["reactivationType"] or ""
        is_active_today = status_code == "ACTIVE_TODAY"
        is_reactivated = react_type.startswith("REACTIVATED")
        is_new_agent = bool(a["isNew"] or react_type in ("NEW_AGENT", "INCREMENTAL"))
        is_day1 = status_code == "DAY_1"
        is_day2 = status_code == "DAY_2"
        is_day3 = status_code == "DAY_3"
        is_due_tomorrow = status_code == "DUE_TOMORROW"
        is_due_today = status_code == "DUE_TODAY"
        is_inactive = status_code == "INACTIVE"

        if not is_inactive:
            total_l4d += 1
        if is_active_today:
            total_active_today += 1
        if is_reactivated:
            total_reactivated += 1
        if has_same_day and is_new_agent:
            total_new += 1
        if is_day1:
            day1_total += 1
        if is_day2:
            day2_total += 1
        if is_day3:
            day3_total += 1
        if is_due_tomorrow:
            total_due_tomorrow += 1
        if is_due_today:
            total_due_today += 1
        if is_inactive:
            total_inactive += 1

        if dc != "UNKNOWN":
            dcm = dc_metrics[dc]
            dcm["totalAgents"] += 1
            if a["isL4D"]:
                dcm["l4dCount"] += 1
            if is_active_today:
                dcm["activeTodayCount"] += 1
            if is_reactivated:
                dcm["reactivatedCount"] += 1
            if is_new_agent:
                dcm["newCount"] += 1
            if is_day1:
                dcm["day1Count"] += 1
            if is_day2:
                dcm["day2Count"] += 1
            if is_day3:
                dcm["day3Count"] += 1
            if is_due_tomorrow:
                dcm["dueTomorrowCount"] += 1
            if is_due_today:
                dcm["dueTodayCount"] += 1
            if is_inactive:
                dcm["inactiveCount"] += 1

        if mini_dc_key and mini_dc_key != "UNKNOWN":
            mdm = mini_dc_metrics[mini_dc_key]
            mdm["totalAgents"] += 1
            if a["isL4D"]:
                mdm["l4dCount"] += 1
            if is_active_today:
                mdm["activeTodayCount"] += 1
            if is_new_agent:
                mdm["newCount"] += 1
            if is_day1:
                mdm["day1Count"] += 1
            if is_day2:
                mdm["day2Count"] += 1
            if is_due_tomorrow:
                mdm["dueTomorrowCount"] += 1
            if is_due_today:
                mdm["dueTodayCount"] += 1
            if is_inactive:
                mdm["inactiveCount"] += 1

        for gb in (al_bucket, cl_bucket, zone_bucket):
            gb["totalAgents"] += 1
            if a["isL4D"]:
                gb["totalL4D"] += 1
            if is_active_today:
                gb["totalActiveToday"] += 1
            if is_reactivated:
                gb["totalReactivated"] += 1
            if is_new_agent:
                gb["totalNew"] += 1
            if is_day1:
                gb["totalDay1"] += 1
            if is_day2:
                gb["totalDay2"] += 1
            if is_day3:
                gb["totalDay3"] += 1
            if is_due_tomorrow:
                gb["totalDueTomorrow"] += 1
            if is_due_today:
                gb["totalDueToday"] += 1
            if is_inactive:
                gb["totalInactive"] += 1

    dc_metrics_list = [d for d in dc_metrics.values() if d["sourceDC"] != "UNKNOWN"]
    for d in dc_metrics_list:
        d["idle1_2Count"] = (d["day1Count"] + d["day2Count"]) if has_same_day else d["day2Count"]

    mini_dc_metrics_list = [d for d in mini_dc_metrics.values() if d["miniDC"] != "UNKNOWN"]
    for d in mini_dc_metrics_list:
        d["idle1_2Count"] = (d["day1Count"] + d["day2Count"]) if has_same_day else d["day2Count"]

    al_metrics_list = list(al_metrics.values())
    cl_metrics_list = list(cl_metrics.values())
    zone_metrics_list = list(zone_metrics.values())
    for grp_list in (al_metrics_list, cl_metrics_list, zone_metrics_list):
        for g in grp_list:
            g["totalIdle1_2"] = (g["totalDay1"] + g["totalDay2"]) if has_same_day else g["totalDay2"]

    global_stats = {
        "totalDCs": len(dc_metrics_list),
        "totalMiniDCs": len(mini_dc_metrics_list),
        "totalALs": len(al_metrics_list),
        "totalCLs": len(cl_metrics_list),
        "totalZones": len(zone_metrics_list),
        "totalAgents": len(agents_list),
        "totalL4D": total_l4d,
        "totalActiveToday": total_active_today,
        "totalReactivated": total_reactivated,
        "totalNew": total_new,
        "totalDay1": day1_total,
        "totalDay2": day2_total,
        "totalDay3": day3_total,
        "totalIdle1_2": (day1_total + day2_total) if has_same_day else day2_total,
        "totalDueTomorrow": total_due_tomorrow,
        "totalDueToday": total_due_today,
        "totalInactive": total_inactive,
        "hasSameDay": has_same_day,
        "datesProcessed": list(dates_processed or []),
        "referenceDate": _fmt_dd_mmm_yyyy(today),
        "syncTimestamp": _now_ist().strftime("%d %b %Y, %I:%M:%S %p"),
    }

    return {
        "success": True,
        "globalStats": global_stats,
        "mapping": mapping_list,
        "alMetrics": al_metrics_list,
        "clMetrics": cl_metrics_list,
        "zoneMetrics": zone_metrics_list,
        "dcMetrics": dc_metrics_list,
        "miniDcMetrics": mini_dc_metrics_list,
        "agents": agents_list,
    }


# ---------------------------------------------------------------------------
# Fake Activation Audit Service Port
# ---------------------------------------------------------------------------


def _compute_fake_audit_rows(
    historical_by_date: Dict[str, List[Dict[str, Any]]],
    same_day_rows: List[Dict[str, Any]],
    same_day_date_str: str,
    d1_date_str: str,
    dc_lookup_map: Optional[Dict[str, Dict[str, str]]] = None,
    mini_dc_map: Optional[Dict[str, Dict[str, str]]] = None,
) -> List[Dict[str, Any]]:
    """Compute Fake Activation candidates (FakeActivationService.computeAudit)."""
    # 1. Build D-1 Active Set
    d1_active_set: Set[str] = set()
    for r in historical_by_date.get(d1_date_str, []) or []:
        cid, _, _, _, _ = _extract_entry_fields(r)
        if cid:
            d1_active_set.add(cid)

    # 2. Build Historical Agent Map across all dates
    hist_agent_map: Dict[str, Dict[str, Any]] = {}
    for d_str, rows in (historical_by_date or {}).items():
        if not rows:
            continue
        d_obj = _parse_date(d_str)
        if d_obj is None:
            continue
        for r in rows:
            cid, r_name, raw_src, raw_mini, _ = _extract_entry_fields(r)
            if not cid:
                continue
            norm_src = resolve_source_dc(raw_mini, raw_src, mini_dc_map)
            norm_mini = str(raw_mini or norm_src or "").strip().upper()
            ex = hist_agent_map.get(cid)
            if ex is None:
                hist_agent_map[cid] = {
                    "name": r_name,
                    "sourceDC": norm_src,
                    "miniDC": norm_mini,
                    "latestDate": d_obj,
                    "datesList": [d_obj],
                }
            else:
                ex["datesList"].append(d_obj)
                is_newer = d_obj > ex["latestDate"]
                is_same = d_obj == ex["latestDate"]
                ex_generic = (
                    not ex["miniDC"]
                    or ex["miniDC"] == ex["sourceDC"]
                    or ex["miniDC"] == "UNKNOWN"
                )
                has_specific_mini = bool(
                    norm_mini and norm_mini != "UNKNOWN" and norm_mini != norm_src
                )
                if is_newer:
                    ex["latestDate"] = d_obj
                    if r_name and (
                        not _is_placeholder_name(r_name) or _is_placeholder_name(ex["name"])
                    ):
                        ex["name"] = r_name
                    if norm_src and norm_src != "UNKNOWN":
                        ex["sourceDC"] = norm_src
                    if norm_mini and norm_mini != "UNKNOWN":
                        ex["miniDC"] = norm_mini
                elif is_same:
                    if r_name and (
                        not _is_placeholder_name(r_name) and _is_placeholder_name(ex["name"])
                    ):
                        ex["name"] = r_name
                    if norm_src and norm_src != "UNKNOWN" and (not ex["sourceDC"] or ex["sourceDC"] == "UNKNOWN"):
                        ex["sourceDC"] = norm_src
                    if has_specific_mini and ex_generic:
                        ex["miniDC"] = norm_mini
                        if norm_src and norm_src != "UNKNOWN":
                            ex["sourceDC"] = norm_src

    today_date = _parse_date(same_day_date_str) or _today_ist()
    today_formatted = _fmt_dd_mmm(today_date)
    offset_cache: Dict[int, str] = {}

    def get_offset(days_back: int) -> str:
        if days_back not in offset_cache:
            offset_cache[days_back] = _fmt_dd_mmm(today_date - timedelta(days=days_back))
        return offset_cache[days_back]

    flagged: List[Dict[str, Any]] = []
    seen_live: Set[str] = set()

    for row in same_day_rows or []:
        if not isinstance(row, dict):
            continue
        cid, row_name, raw_src, raw_mini, _ = _extract_entry_fields(row)
        if not cid or cid in seen_live:
            continue
        seen_live.add(cid)

        if cid in d1_active_set:
            continue

        hist_rec = hist_agent_map.get(cid)
        last_active_date_str = same_day_date_str
        last_active_formatted = today_formatted
        prev_active_date_str = "N/A"
        prev_active_formatted = "None"
        inactive_range = "None"
        idle_days = 0
        cat_code = "NEW"
        cat_label = "Fake Activation (New Joinee)"
        badge_class = "bg-cyan-100 text-cyan-800 border border-cyan-300 font-bold"
        dot_color = "bg-cyan-500"

        if hist_rec and hist_rec["datesList"]:
            latest_hist = max(hist_rec["datesList"])
            idle_days = max(0, (today_date - latest_hist).days)
            prev_active_date_str = latest_hist.strftime("%Y-%m-%d")
            prev_active_formatted = _fmt_dd_mmm(latest_hist)

            if idle_days >= 5:
                cat_code = "INACTIVE"
                cat_label = "Fake Activation (Escaped >4d)"
                badge_class = "bg-rose-100 text-rose-800 border border-rose-300 font-bold"
                dot_color = "bg-rose-600"
                inactive_range = f"{get_offset(idle_days - 1)} to {get_offset(1)}"
            elif idle_days == 4:
                cat_code = "CUTOFF"
                cat_label = "Fake Activation (Cutoff Day 4)"
                badge_class = "bg-rose-50 text-rose-700 border border-rose-200 font-bold"
                dot_color = "bg-rose-500"
                inactive_range = f"{get_offset(3)} to {get_offset(1)}"
            elif idle_days == 3:
                cat_code = "IDLE"
                cat_label = "Fake Activation (Due Tomorrow 3d)"
                badge_class = "bg-amber-100 text-amber-800 border border-amber-300 font-semibold"
                dot_color = "bg-amber-500"
                inactive_range = f"{get_offset(2)} to {get_offset(1)}"
            else:
                cat_code = "IDLE"
                cat_label = "Fake Activation (Safe Idle 2d)"
                badge_class = "bg-blue-50 text-blue-700 border border-blue-200 font-semibold"
                dot_color = "bg-blue-500"
                inactive_range = get_offset(1)

        hist_src = hist_rec["sourceDC"] if hist_rec else ""
        hist_mini = hist_rec["miniDC"] if hist_rec else ""
        dc_clean = resolve_source_dc(raw_mini or hist_mini, raw_src or hist_src, mini_dc_map) or "UNKNOWN"
        mini_dc_clean = str(raw_mini or hist_mini or dc_clean).strip().upper() or dc_clean
        meta = resolve_dc_meta(
            dc_clean, mini_dc_clean, dc_lookup_map=dc_lookup_map, mini_dc_map=mini_dc_map
        )

        flagged.append(
            {
                "casperId": cid,
                "name": row_name or (hist_rec["name"] if hist_rec and hist_rec["name"] else f"Agent ({cid})"),
                "sourceDC": dc_clean,
                "miniDC": mini_dc_clean,
                "mensaAL": meta["mensaAL"],
                "mensaCL": meta["mensaCL"],
                "zone": meta["zone"],
                "lastActive": last_active_date_str,
                "lastActiveFormatted": last_active_formatted,
                "prevActive": prev_active_date_str,
                "prevActiveFormatted": prev_active_formatted,
                "inactiveRange": inactive_range,
                "idleDays": idle_days,
                "catCode": cat_code,
                "catLabel": cat_label,
                "badgeClass": badge_class,
                "dotColor": dot_color,
            }
        )

    return flagged


def _format_fake_rows_for_db(agents: List[Dict[str, Any]], saved_at: str) -> List[Dict[str, Any]]:
    """Map camelCase fake activation agent dicts to `fake_activations_audit` column names."""
    db_rows: List[Dict[str, Any]] = []
    for a in agents:
        db_rows.append(
            {
                "casper_id": a.get("casperId"),
                "agent_name": a.get("name"),
                "source_dc": a.get("sourceDC"),
                "mini_dc": a.get("miniDC"),
                "mensa_al": a.get("mensaAL"),
                "mensa_cl": a.get("mensaCL"),
                "zone": a.get("zone"),
                "last_active_date": a.get("lastActive"),
                "prev_active_date": a.get("prevActive"),
                "inactive_range": a.get("inactiveRange"),
                "idle_days": a.get("idleDays", 0),
                "cat_code": a.get("catCode"),
                "cat_label": a.get("catLabel"),
                "saved_at": saved_at,
            }
        )
    return db_rows


def _hydrate_fake_rows_from_db(
    db_rows: List[Dict[str, Any]],
    snapshot_date: str,
    dc_lookup_map: Optional[Dict[str, Dict[str, str]]] = None,
    mini_dc_map: Optional[Dict[str, Dict[str, str]]] = None,
) -> Tuple[List[Dict[str, Any]], str]:
    """Hydrate `fake_activations_audit` Supabase rows into UI agent format."""
    agents: List[Dict[str, Any]] = []
    saved_at = ""

    for row in db_rows or []:
        cid = _normalize_casper_id(row.get("casper_id"))
        if not cid:
            continue
        if not saved_at and row.get("saved_at"):
            saved_at = str(row.get("saved_at"))

        raw_src = str(row.get("source_dc") or "").strip().upper()
        raw_mini = str(row.get("mini_dc") or raw_src).strip().upper()
        source_dc = resolve_source_dc(raw_mini, raw_src, mini_dc_map) or "UNKNOWN"
        mini_dc = raw_mini or source_dc

        meta = resolve_dc_meta(
            source_dc, mini_dc, dc_lookup_map=dc_lookup_map, mini_dc_map=mini_dc_map
        )
        raw_al = str(row.get("mensa_al") or "").strip()
        mensa_al = meta["mensaAL"] if (not raw_al or raw_al.lower() == "unassigned") else raw_al
        raw_cl = str(row.get("mensa_cl") or "").strip()
        mensa_cl = meta["mensaCL"] if (not raw_cl or raw_cl.lower() == "unassigned") else raw_cl
        raw_zone = str(row.get("zone") or "").strip()
        zone = meta["zone"] if (not raw_zone or raw_zone.lower() == "unassigned") else raw_zone

        idle = int(row.get("idle_days") or 0)
        label = str(row.get("cat_label") or "")
        cat_code = str(row.get("cat_code") or "").strip().upper()

        if "Escaped" in label or idle >= 5 or cat_code == "INACTIVE":
            cat_code = "INACTIVE"
            badge_class = "bg-rose-100 text-rose-800 border border-rose-300 font-bold"
            dot_color = "bg-rose-600"
        elif "Cutoff" in label or idle == 4 or cat_code == "CUTOFF":
            cat_code = "CUTOFF"
            badge_class = "bg-rose-50 text-rose-700 border border-rose-200 font-bold"
            dot_color = "bg-rose-500"
        elif "Due Tomorrow" in label or idle == 3:
            cat_code = "IDLE"
            badge_class = "bg-amber-100 text-amber-800 border border-amber-300 font-semibold"
            dot_color = "bg-amber-500"
        elif idle > 0 or cat_code == "IDLE":
            cat_code = "IDLE"
            badge_class = "bg-blue-50 text-blue-700 border border-blue-200 font-semibold"
            dot_color = "bg-blue-500"
        else:
            cat_code = cat_code or "NEW"
            badge_class = "bg-cyan-100 text-cyan-800 border border-cyan-300 font-bold"
            dot_color = "bg-cyan-500"

        last_raw = str(row.get("last_active_date") or snapshot_date or "").strip()
        last_dt = _parse_date(last_raw)
        last_fmt = _fmt_dd_mmm(last_dt) if last_dt else (last_raw or "Today")

        prev_raw = str(row.get("prev_active_date") or "N/A").strip()
        prev_dt = _parse_date(prev_raw)
        prev_fmt = _fmt_dd_mmm(prev_dt) if prev_dt else "None"

        agents.append(
            {
                "casperId": cid,
                "name": str(row.get("agent_name") or "").strip() or f"Agent ({cid})",
                "sourceDC": source_dc,
                "miniDC": mini_dc,
                "mensaAL": mensa_al,
                "mensaCL": mensa_cl,
                "zone": zone,
                "lastActive": last_raw or snapshot_date,
                "lastActiveFormatted": last_fmt,
                "prevActive": prev_raw if prev_raw else "N/A",
                "prevActiveFormatted": prev_fmt,
                "inactiveRange": str(row.get("inactive_range") or "None"),
                "idleDays": idle,
                "catCode": cat_code,
                "catLabel": label or cat_code,
                "badgeClass": badge_class,
                "dotColor": dot_color,
            }
        )

    return agents, saved_at


def compute_fake_activation_audit(
    historical_by_date: Dict[str, List[Dict[str, Any]]],
    same_day_report: Optional[Dict[str, Any]] = None,
    store: Optional[SupabaseStore] = None,
    dc_lookup_map: Optional[Dict[str, Dict[str, str]]] = None,
    mini_dc_map: Optional[Dict[str, Dict[str, str]]] = None,
) -> Dict[str, Any]:
    """
    1:1 port of FakeActivationService.getFakeActivationAudit:
    - Condition A: sameDayDateStr == latestHistDateStr (Active Transition Window) ->
      computes live audit and saves frozen snapshot via `store.save_fake_activations_audit`.
    - Condition B: different date or no Same-Day -> loads frozen snapshot from
      `fake_activations_audit` ONLY if `snapshot_date == latestHistDateStr`.
    - Fallback: if no fresh snapshot in DB and same_day_rows exist, computes against
      `latestHistDateStr` and persists snapshot via `store.save_fake_activations_audit`.
    """
    today_date_str = _today_ist().strftime("%Y-%m-%d")
    hist_dates = sorted((historical_by_date or {}).keys(), reverse=True)
    latest_hist_date_str = hist_dates[0] if hist_dates else None

    same_day_rows = (same_day_report or {}).get("rows") or []
    raw_sd_date = (same_day_report or {}).get("dateStr") or (same_day_report or {}).get("date_str")
    same_day_date_str = normalize_iso_date(raw_sd_date) or (str(raw_sd_date).strip() if raw_sd_date else None)

    def _persist_snapshot(snapshot_iso: str, computed_agents: List[Dict[str, Any]], saved_at_str: str) -> None:
        if store is None or not store.is_configured():
            return
        try:
            store.save_fake_activations_audit(
                snapshot_iso,
                _format_fake_rows_for_db(computed_agents, saved_at_str),
                saved_at=saved_at_str,
            )
        except Exception as exc:
            log.warning(f"Failed to persist fake_activations_audit snapshot ({snapshot_iso}): {exc}")

    # Condition A: Active Transition Window
    if (
        same_day_date_str
        and latest_hist_date_str
        and same_day_date_str == latest_hist_date_str
        and len(same_day_rows) > 0
    ):
        computed = _compute_fake_audit_rows(
            historical_by_date,
            same_day_rows,
            same_day_date_str,
            latest_hist_date_str,
            dc_lookup_map=dc_lookup_map,
            mini_dc_map=mini_dc_map,
        )
        saved_at = _now_ist().strftime("%Y-%m-%d %H:%M:%S")
        _persist_snapshot(same_day_date_str, computed, saved_at)
        return {
            "isSnapshot": False,
            "snapshotDate": same_day_date_str,
            "savedAt": saved_at,
            "total": len(computed),
            "agents": computed,
        }

    # Condition B: Check saved frozen snapshot in Supabase
    latest_hist_iso = normalize_iso_date(latest_hist_date_str)
    if store is not None and store.is_configured():
        try:
            saved = store.get_fake_activations_audit()
        except Exception as exc:
            log.warning(f"Failed to load fake_activations_audit snapshot: {exc}")
            saved = None

        if saved and saved.get("success") and saved.get("rows"):
            saved_snap_iso = normalize_iso_date(saved.get("snapshot_date"))
            if not latest_hist_iso or (saved_snap_iso and saved_snap_iso == latest_hist_iso):
                snap_date = saved_snap_iso or latest_hist_date_str or "D-1 Finalized"
                hydrated, saved_at_db = _hydrate_fake_rows_from_db(
                    saved["rows"],
                    snap_date,
                    dc_lookup_map=dc_lookup_map,
                    mini_dc_map=mini_dc_map,
                )
                if hydrated:
                    return {
                        "isSnapshot": True,
                        "snapshotDate": snap_date,
                        "savedAt": saved_at_db or "Previous Transition",
                        "total": len(hydrated),
                        "agents": hydrated,
                    }

    # Fallback: Compute on latest historical D-1 baseline
    if same_day_rows and latest_hist_date_str:
        fallback_computed = _compute_fake_audit_rows(
            historical_by_date,
            same_day_rows,
            same_day_date_str or today_date_str,
            latest_hist_date_str,
            dc_lookup_map=dc_lookup_map,
            mini_dc_map=mini_dc_map,
        )
        saved_at = _now_ist().strftime("%Y-%m-%d %H:%M:%S")
        _persist_snapshot(latest_hist_date_str, fallback_computed, saved_at)
        return {
            "isSnapshot": True,
            "snapshotDate": latest_hist_date_str,
            "savedAt": saved_at,
            "total": len(fallback_computed),
            "agents": fallback_computed,
        }

    return {
        "isSnapshot": True,
        "snapshotDate": latest_hist_date_str or "N/A",
        "savedAt": "N/A",
        "total": 0,
        "agents": [],
    }


def _build_fake_summary(
    fake_activation_data: Dict[str, Any], reference_date_str: str
) -> Dict[str, Any]:
    fake_agents = fake_activation_data.get("agents") or []
    summary: Dict[str, Any] = {
        "isSnapshot": bool(fake_activation_data.get("isSnapshot")),
        "snapshotDate": fake_activation_data.get("snapshotDate") or reference_date_str,
        "savedAt": fake_activation_data.get("savedAt") or "N/A",
        "total": len(fake_agents),
        "byCat": {"NEW": 0, "CUTOFF": 0, "IDLE": 0, "INACTIVE": 0},
        "byAL": {},
        "byCL": {},
        "byZone": {},
        "byDC": {},
    }

    al_canon: Dict[str, str] = {}
    cl_canon: Dict[str, str] = {}
    zone_canon: Dict[str, str] = {}

    def accum_ci(bucket_obj: Dict[str, int], canon_map: Dict[str, str], raw_val: Any) -> None:
        trimmed = str(raw_val or "").strip()
        if not trimmed:
            return
        canon = "Unassigned" if trimmed.lower() == "unassigned" else trimmed
        lower = canon.lower()
        if lower not in canon_map:
            canon_map[lower] = canon
        elif canon_map[lower] == "Unassigned" and canon != "Unassigned":
            canon_map[lower] = canon
        key = canon_map[lower]
        bucket_obj[key] = bucket_obj.get(key, 0) + 1

    for fa in fake_agents:
        cat = fa.get("catCode") or "NEW"
        summary["byCat"][cat] = summary["byCat"].get(cat, 0) + 1
        accum_ci(summary["byAL"], al_canon, fa.get("mensaAL"))
        accum_ci(summary["byCL"], cl_canon, fa.get("mensaCL"))
        accum_ci(summary["byZone"], zone_canon, fa.get("zone"))
        if fa.get("sourceDC"):
            dc_norm = (
                normalize_source_dc(fa["sourceDC"]) or str(fa["sourceDC"]).strip().upper()
            )
            if dc_norm:
                summary["byDC"][dc_norm] = summary["byDC"].get(dc_norm, 0) + 1

    return summary


# ---------------------------------------------------------------------------
# Session Storage & On-Demand Drilldown Queries
# ---------------------------------------------------------------------------


def _resolve_cache_dir(cache_dir: Optional[Union[str, Path]] = None) -> Path:
    return Path(cache_dir) if cache_dir is not None else Path(settings.CACHE_DIR)


def _sanitize_session_id(session_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]", "", str(session_id or "").strip())


def _session_file_path(session_id: str, cache_dir: Optional[Union[str, Path]] = None) -> Path:
    clean_id = _sanitize_session_id(session_id)
    return _resolve_cache_dir(cache_dir) / f"L4D_SESSION_{clean_id}.json"


def cleanup_expired_l4d_sessions(
    cache_dir: Optional[Union[str, Path]] = None,
    max_age_seconds: Optional[int] = None,
) -> int:
    """Remove `L4D_SESSION_*.json` files older than CACHE_TTL / CACHE_MAX_AGE."""
    target_dir = _resolve_cache_dir(cache_dir)
    if not target_dir.exists():
        return 0
    ttl_limit = (
        int(max_age_seconds)
        if max_age_seconds is not None
        else max(int(settings.CACHE_TTL), int(settings.CACHE_MAX_AGE))
    )
    now = time.time()
    deleted = 0
    for fpath in target_dir.glob("L4D_SESSION_*.json"):
        try:
            age = now - fpath.stat().st_mtime
            if age > ttl_limit:
                fpath.unlink(missing_ok=True)
                deleted += 1
        except Exception as exc:
            log.warning(f"Could not clean up session file {fpath.name}: {exc}")
    return deleted


def _save_session_file(
    session_id: str,
    payload: Dict[str, Any],
    cache_dir: Optional[Union[str, Path]] = None,
) -> Path:
    target_dir = _resolve_cache_dir(cache_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    cleanup_expired_l4d_sessions(target_dir)
    out_path = _session_file_path(session_id, target_dir)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(payload, f)
    return out_path


def _read_session_file(
    session_id: str,
    cache_dir: Optional[Union[str, Path]] = None,
) -> Optional[Dict[str, Any]]:
    clean_id = _sanitize_session_id(session_id)
    if not clean_id:
        return None
    fpath = _session_file_path(clean_id, cache_dir)
    if not fpath.is_file():
        return None
    try:
        with open(fpath, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception as exc:
        log.warning(f"Failed to read L4D session {clean_id}: {exc}")
        return None


def filter_agents_by_scope_and_status(
    agents: List[Dict[str, Any]],
    scope: str = "GLOBAL",
    value: str = "",
    filter_name: str = "ALL",
    has_same_day: bool = False,
) -> List[Dict[str, Any]]:
    """Exact 1:1 port of Controller.filterAgentsByScopeAndStatus_."""
    if not agents:
        return []

    norm_scope = str(scope or "GLOBAL").strip().upper()
    norm_val = str(value or "").strip().lower()
    norm_filter = str(filter_name or "ALL").strip().upper()

    out: List[Dict[str, Any]] = []
    for a in agents:
        if norm_scope == "AL" and norm_val:
            if str(a.get("mensaAL") or "").strip().lower() != norm_val:
                continue
        elif norm_scope == "CL" and norm_val:
            if str(a.get("mensaCL") or "").strip().lower() != norm_val:
                continue
        elif norm_scope == "ZONE" and norm_val:
            if str(a.get("zone") or "").strip().lower() != norm_val:
                continue
        elif norm_scope == "DC" and norm_val:
            if str(a.get("sourceDC") or "").strip().lower() != norm_val:
                continue
        elif norm_scope == "MINI_DC" and norm_val:
            if str(a.get("miniDC") or a.get("sourceDC") or "").strip().lower() != norm_val:
                continue

        status_code = a.get("statusCode")
        react_type = str(a.get("reactivationType") or "")

        if not norm_filter or norm_filter == "ALL":
            pass
        elif norm_filter == "L4D":
            if status_code == "INACTIVE":
                continue
        elif norm_filter == "ACTIVE_TODAY":
            if status_code != "ACTIVE_TODAY":
                continue
        elif norm_filter == "REACTIVATED":
            if not react_type.startswith("REACTIVATED"):
                continue
        elif norm_filter == "NEW":
            if not (a.get("isNew") or react_type in ("NEW_AGENT", "INCREMENTAL")):
                continue
        elif norm_filter == "DAY_1":
            if status_code != "DAY_1":
                continue
        elif norm_filter == "DAY_2":
            if status_code != "DAY_2":
                continue
        elif norm_filter == "DAY_3":
            if status_code != "DAY_3":
                continue
        elif norm_filter == "IDLE_1_2":
            if has_same_day:
                if status_code not in ("DAY_1", "DAY_2"):
                    continue
            elif status_code != "DAY_2":
                continue
        elif norm_filter == "DUE_TOMORROW":
            if status_code != "DUE_TOMORROW":
                continue
        elif norm_filter == "DUE_TODAY":
            if status_code != "DUE_TODAY":
                continue
        elif norm_filter == "INACTIVE":
            if status_code != "INACTIVE":
                continue

        out.append(a)
    return out


def _paginate_rows(rows: List[Dict[str, Any]], page: int, page_size: int) -> Dict[str, Any]:
    size = max(1, int(page_size or 50))
    total = len(rows)
    total_pages = max(1, math.ceil(total / size))
    current_page = min(max(1, int(page or 1)), total_pages)
    start_idx = (current_page - 1) * size
    return {
        "success": True,
        "total": total,
        "page": current_page,
        "pageSize": size,
        "totalPages": total_pages,
        "rows": rows[start_idx : start_idx + size],
    }


def query_session_agents(
    session_id: str,
    scope: str = "GLOBAL",
    value: str = "",
    filter: str = "ALL",
    page: int = 1,
    page_size: int = 50,
    search: str = "",
    cache_dir: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Paginated modal agent drilldown reader from `L4D_SESSION_{session_id}.json`."""
    session = _read_session_file(session_id, cache_dir=cache_dir)
    if not session or not isinstance(session.get("agents"), list):
        return {
            "success": False,
            "error": "Session cache not found. Please refresh dashboard.",
            "total": 0,
            "page": 1,
            "pageSize": 50,
            "totalPages": 0,
            "rows": [],
        }

    filtered = filter_agents_by_scope_and_status(
        session["agents"],
        scope=scope,
        value=value,
        filter_name=filter,
        has_same_day=bool(session.get("hasSameDay")),
    )

    q = str(search or "").strip().lower()
    if q:
        filtered = [
            a
            for a in filtered
            if any(
                q in str(a.get(field) or "").lower()
                for field in (
                    "casperId",
                    "name",
                    "sourceDC",
                    "miniDC",
                    "mensaAL",
                    "mensaCL",
                    "zone",
                )
            )
        ]

    return _paginate_rows(filtered, page, page_size)


def query_session_fake_agents(
    session_id: str,
    category: str = "ALL",
    page: int = 1,
    page_size: int = 50,
    search: str = "",
    cache_dir: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Paginated Fake Activation modal drilldown reader from `L4D_SESSION_{session_id}.json`."""
    session = _read_session_file(session_id, cache_dir=cache_dir)
    if not session or not isinstance(session.get("fakeActivationAgents"), list):
        return {
            "success": False,
            "error": "Session cache not found. Please refresh dashboard.",
            "total": 0,
            "page": 1,
            "pageSize": 50,
            "totalPages": 0,
            "rows": [],
        }

    filtered = list(session["fakeActivationAgents"])
    norm_cat = str(category or "ALL").strip().upper()
    if norm_cat and norm_cat != "ALL":
        filtered = [
            a
            for a in filtered
            if any(
                str(a.get(field) or "").strip().upper() == norm_cat
                for field in ("catCode", "mensaAL", "mensaCL", "zone", "sourceDC")
            )
        ]

    q = str(search or "").strip().lower()
    if q:
        filtered = [
            a
            for a in filtered
            if any(
                q in str(a.get(field) or "").lower()
                for field in (
                    "casperId",
                    "name",
                    "sourceDC",
                    "miniDC",
                    "mensaAL",
                    "mensaCL",
                    "zone",
                    "catLabel",
                )
            )
        ]

    return _paginate_rows(filtered, page, page_size)


def export_session_agents(
    session_id: str,
    scope: str = "GLOBAL",
    value: str = "",
    filter: str = "ALL",
    cache_dir: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Full filtered dataset export reader from `L4D_SESSION_{session_id}.json`."""
    session = _read_session_file(session_id, cache_dir=cache_dir)
    if not session:
        return {
            "success": False,
            "error": "Session cache not found. Please refresh dashboard.",
            "total": 0,
            "rows": [],
        }

    norm_scope = str(scope or "GLOBAL").strip().upper()
    if norm_scope == "FAKE":
        fake_rows = list(session.get("fakeActivationAgents") or [])
        norm_filter = str(filter or value or "ALL").strip().upper()
        if norm_filter and norm_filter != "ALL":
            fake_rows = [
                a
                for a in fake_rows
                if any(
                    str(a.get(field) or "").strip().upper() == norm_filter
                    for field in ("catCode", "mensaAL", "mensaCL", "zone", "sourceDC")
                )
            ]
        return {"success": True, "total": len(fake_rows), "rows": fake_rows}

    rows = filter_agents_by_scope_and_status(
        session.get("agents") or [],
        scope=scope,
        value=value,
        filter_name=filter,
        has_same_day=bool(session.get("hasSameDay")),
    )
    return {"success": True, "total": len(rows), "rows": rows}


def _expand_baseline_rows_to_history(
    baseline_data: Dict[str, Any],
    mini_dc_map: Dict[str, Dict[str, str]],
) -> Dict[str, List[Dict[str, Any]]]:
    """Expand 7-column baseline rows into `{YYYY-MM-DD: [entry, ...]}`."""
    historical_by_date: Dict[str, List[Dict[str, Any]]] = {}
    date_cache: Dict[str, Optional[str]] = {}

    for row in baseline_data.get("rows") or []:
        if not isinstance(row, (list, tuple)) or not row:
            continue
        cid = _normalize_casper_id(row[0])
        if not cid:
            continue
        name = str(row[1] or "").strip() if len(row) > 1 else ""
        raw_src = str(row[2] or "").strip().upper() if len(row) > 2 else ""
        mini_dc = (
            (str(row[3] or raw_src).strip().upper() or raw_src)
            if len(row) > 3
            else raw_src
        )
        source_dc = resolve_source_dc(mini_dc, raw_src, mini_dc_map) or "UNKNOWN"
        agent_name = name or f"Agent ({cid})"

        last_raw = str(row[4] or "").strip() if len(row) > 4 else ""
        prev_raw = str(row[5] or "").strip() if len(row) > 5 else ""
        csv_raw = str(row[6] or "").strip() if len(row) > 6 else ""

        tokens = [t.strip() for t in csv_raw.split(",") if t.strip()] if csv_raw else []
        if last_raw:
            tokens.append(last_raw)
        if prev_raw:
            tokens.append(prev_raw)

        seen_row_dates: Set[str] = set()
        for tok in tokens:
            if tok not in date_cache:
                date_cache[tok] = normalize_iso_date(tok)
            d_iso = date_cache[tok]
            if not d_iso or d_iso in seen_row_dates:
                continue
            seen_row_dates.add(d_iso)
            historical_by_date.setdefault(d_iso, []).append(
                {
                    "casperId": cid,
                    "name": agent_name,
                    "sourceDC": source_dc,
                    "miniDC": mini_dc or source_dc,
                    "activityDate": d_iso,
                }
            )

    return historical_by_date


def _group_raw_history_rows(
    raw_rows: Iterable[Dict[str, Any]],
    mini_dc_map: Dict[str, Dict[str, str]],
    days: int,
) -> Dict[str, List[Dict[str, Any]]]:
    """Group `d1_agent_view` or normalized entry dicts into `{YYYY-MM-DD: [...]}` (latest `days` dates)."""
    grouped: Dict[str, List[Dict[str, Any]]] = {}
    for r in raw_rows or []:
        if not isinstance(r, dict):
            continue
        cid, name, raw_src, raw_mini, raw_date = _extract_entry_fields(r)
        if not cid:
            continue
        d_iso = normalize_iso_date(raw_date)
        if not d_iso:
            continue
        norm_mini = str(raw_mini or raw_src).strip().upper() or str(raw_src).strip().upper()
        norm_src = resolve_source_dc(norm_mini, raw_src, mini_dc_map) or "UNKNOWN"
        grouped.setdefault(d_iso, []).append(
            {
                "casperId": cid,
                "name": name or f"Agent ({cid})",
                "sourceDC": norm_src,
                "miniDC": norm_mini or norm_src,
                "activityDate": d_iso,
            }
        )

    keep_dates = sorted(grouped.keys(), reverse=True)[: max(1, int(days or 15))]
    return {d: grouped[d] for d in keep_dates}


def compute_l4d_dashboard(
    same_day_rows: Optional[List[Dict[str, Any]]] = None,
    *,
    same_day_report: Optional[Dict[str, Any]] = None,
    days: int = 15,
    reference_date: Any = None,
    session_id: Optional[str] = None,
    store: Optional[SupabaseStore] = None,
    cache_dir: Optional[Union[str, Path]] = None,
    historical_rows: Optional[Union[List[Dict[str, Any]], Dict[str, List[Dict[str, Any]]]]] = None,
    mapping_rows: Optional[List[Dict[str, Any]]] = None,
    force_refresh: bool = False,
) -> Dict[str, Any]:
    """
    Compute the full L4D retention + Fake Activation dashboard summary payload,
    persist `L4D_SESSION_{session_id}.json` in `CACHE_DIR`, and return
    `{ ...summaryPayload, "session_id": session_id }`.
    """
    db = store if store is not None else SupabaseStore()
    sid = _sanitize_session_id(session_id or uuid.uuid4().hex[:12])
    warnings: List[str] = []

    try:
        # 1. Load Mapping Index
        if mapping_rows is None:
            mapping_rows = db.get_dc_mapping() if db.is_configured() else []
        mapping_list, dc_lookup_map, mini_dc_map = build_mapping_index(mapping_rows)

        # 2. Load Historical d1_agent_view Data (latest `days` dates)
        if isinstance(historical_rows, dict):
            keep = sorted(historical_rows.keys(), reverse=True)[: max(1, int(days or 15))]
            historical_by_date: Dict[str, List[Dict[str, Any]]] = {}
            for d_key in keep:
                d_iso = normalize_iso_date(d_key) or str(d_key)
                historical_by_date[d_iso] = list(historical_rows[d_key] or [])
        elif isinstance(historical_rows, list):
            historical_by_date = _group_raw_history_rows(historical_rows, mini_dc_map, days)
        else:
            if db.is_configured():
                baseline_data = (
                    db.refresh_l4d_agent_cache(days=days)
                    if force_refresh
                    else db.get_l4d_agent_cache(days=days)
                )
                historical_by_date = _expand_baseline_rows_to_history(baseline_data, mini_dc_map)
            else:
                historical_by_date = {}
                warnings.append("Supabase is not configured; historical baseline is empty.")

        hist_dates = sorted(historical_by_date.keys(), reverse=True)

        # 3. Normalize Same-Day Report & Rows
        sd_report = dict(same_day_report) if same_day_report else {}
        sd_rows = list(same_day_rows) if same_day_rows is not None else list(sd_report.get("rows") or [])
        has_same_day = len(sd_rows) > 0

        today_date = _today_ist()
        today_date_str = today_date.strftime("%Y-%m-%d")

        sd_date_str = normalize_iso_date(
            sd_report.get("dateStr") or sd_report.get("date_str")
        )
        if not sd_date_str and sd_rows:
            for r in sd_rows:
                _, _, _, _, raw_dt = _extract_entry_fields(r)
                sd_date_str = normalize_iso_date(raw_dt)
                if sd_date_str:
                    break
        if has_same_day and not sd_date_str:
            sd_date_str = today_date_str

        if reference_date is not None:
            reference_date_str = normalize_iso_date(reference_date) or today_date_str
        elif has_same_day:
            reference_date_str = sd_date_str or today_date_str
        else:
            reference_date_str = today_date_str

        # 4. Merge Historical + Same-Day and build manifest
        raw_entries: List[Dict[str, Any]] = []
        dates_processed: List[str] = []
        manifest: List[Dict[str, Any]] = []

        if has_same_day:
            sd_label_date = sd_date_str or today_date_str
            raw_entries.extend(sd_rows)
            dates_processed.append(sd_label_date)
            manifest.append(
                {
                    "dateStr": sd_label_date,
                    "isSameDay": True,
                    "label": f"Today ({sd_label_date})",
                    "rowCount": len(sd_rows),
                }
            )

        for d_str in hist_dates:
            day_rows = historical_by_date.get(d_str) or []
            raw_entries.extend(day_rows)
            dates_processed.append(d_str)
            manifest.append(
                {
                    "dateStr": d_str,
                    "isSameDay": False,
                    "label": d_str,
                    "rowCount": len(day_rows),
                }
            )

        l4d_result = process_l4d_data(
            raw_entries,
            has_same_day=has_same_day,
            dates_processed=dates_processed,
            reference_date=reference_date_str,
            dc_lookup_map=dc_lookup_map,
            mini_dc_map=mini_dc_map,
            mapping_list=mapping_list,
        )

        # 5. Fake Activation Audit
        effective_sd_report = (
            {
                "hasSameDay": has_same_day,
                "dateStr": sd_date_str or "",
                "lastUpdatedOn": sd_report.get("lastUpdatedOn", ""),
                "cronTime": sd_report.get("cronTime", ""),
                "totalAgents": sd_report.get("totalAgents", len(sd_rows)),
                "rows": sd_rows,
            }
            if (same_day_report is not None or same_day_rows is not None)
            else None
        )

        try:
            fake_activation_data = compute_fake_activation_audit(
                historical_by_date,
                same_day_report=effective_sd_report,
                store=db,
                dc_lookup_map=dc_lookup_map,
                mini_dc_map=mini_dc_map,
            )
        except Exception as fake_exc:
            log.warning(f"Fake activation audit error: {fake_exc}")
            fake_activation_data = {
                "isSnapshot": True,
                "snapshotDate": reference_date_str,
                "savedAt": "N/A",
                "total": 0,
                "agents": [],
            }

        fake_agents = fake_activation_data.get("agents") or []
        fake_summary = _build_fake_summary(fake_activation_data, reference_date_str)

        # 6. Persist Session JSON to CACHE_DIR
        _save_session_file(
            sid,
            {
                "sessionId": sid,
                "createdAt": datetime.now(timezone.utc).isoformat(),
                "referenceDateStr": reference_date_str,
                "hasSameDay": has_same_day,
                "agents": l4d_result.get("agents") or [],
                "fakeActivationAgents": fake_agents,
            },
            cache_dir=cache_dir,
        )

        if not has_same_day:
            today_display = _fmt_dd_mmm_yyyy(today_date)
            latest_hist_display = hist_dates[0] if hist_dates else "previous dates"
            warnings.append(
                f"Same-Day summary report for today ({today_display}) is not available yet. "
                f"Operating in D-1 mode based on reports up to {latest_hist_display}."
            )

        same_day_meta = (
            {
                "hasSameDay": has_same_day,
                "dateStr": sd_date_str or "",
                "lastUpdatedOn": sd_report.get("lastUpdatedOn", ""),
                "cronTime": sd_report.get("cronTime", ""),
                "totalAgents": sd_report.get("totalAgents", len(sd_rows)),
            }
            if effective_sd_report is not None
            else None
        )

        return {
            "success": True,
            "summaryMode": True,
            "session_id": sid,
            "mapping": mapping_list,
            "globalStats": l4d_result["globalStats"],
            "alMetrics": l4d_result["alMetrics"],
            "clMetrics": l4d_result["clMetrics"],
            "zoneMetrics": l4d_result["zoneMetrics"],
            "dcMetrics": l4d_result["dcMetrics"],
            "miniDcMetrics": l4d_result["miniDcMetrics"],
            "fakeSummary": fake_summary,
            "sameDayReport": same_day_meta,
            "referenceDateStr": reference_date_str,
            "hasSameDay": has_same_day,
            "manifest": manifest,
            "warnings": warnings,
        }
    except Exception as exc:
        log.exception(f"compute_l4d_dashboard failed: {exc}")
        return {
            "success": False,
            "summaryMode": True,
            "session_id": sid,
            "error": str(exc),
            "mapping": [],
            "globalStats": None,
            "alMetrics": [],
            "clMetrics": [],
            "zoneMetrics": [],
            "dcMetrics": [],
            "miniDcMetrics": [],
            "fakeSummary": None,
            "sameDayReport": None,
            "referenceDateStr": None,
            "hasSameDay": False,
            "manifest": [],
            "warnings": [str(exc)],
        }
