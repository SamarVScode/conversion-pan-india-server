"""
Supabase PostgREST Store
========================
Memory-safe, zero-binary-dependency client using `requests.Session()` to
persist and query conversion / E2E task reports in Supabase PostgreSQL.
"""

import gc
import json
import logging
import math
import os
import re
import threading
import time
from collections import Counter, OrderedDict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple, Union

import pandas as pd
import requests
from requests.adapters import HTTPAdapter

from config.dc_config import DC_ALIASES_MAP, normalize_dc_code
from config.settings import (
    AGENT_RETENTION_DAYS,
    ANALYTICS_CACHE_TTL,
    HOT_SNAPSHOT_DAYS,
    RAW_RETENTION_DAYS,
    SUMMARY_RETENTION_DAYS,
    SUPABASE_BATCH_SIZE,
    SUPABASE_SERVICE_ROLE_KEY,
    SUPABASE_URL,
    normalize_supabase_key,
    normalize_supabase_url,
    sanitize_env_value,
)

log = logging.getLogger("conversion_report_server.supabase_store")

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

# Canonical table specs: key/alias -> (db_table, conflict_cols_or_None)
_TABLE_SPECS: Dict[str, Tuple[str, Optional[str]]] = {
    "dc_view": ("d1_dc_view", "report_date,source_dc"),
    "d1_dc_view": ("d1_dc_view", "report_date,source_dc"),
    "agent_view": ("d1_agent_view", "report_date,casper_fhr_id,dc"),
    "d1_agent_view": ("d1_agent_view", "report_date,casper_fhr_id,dc"),
    "dexter_view": ("d1_dexter_view", "report_date,dc"),
    "d1_dexter_view": ("d1_dexter_view", "report_date,dc"),
    "task_per_1k": ("e2e_task_per_1k", "report_date,source_dc"),
    "e2e_task_per_1k": ("e2e_task_per_1k", "report_date,source_dc"),
    "dexter_task_per_1k": ("e2e_dexter_task_per_1k", "report_date,dexter"),
    "e2e_dexter_task_per_1k": ("e2e_dexter_task_per_1k", "report_date,dexter"),
    "dexter_category_3": ("e2e_dexter_category_3", "report_date,dexter,category_3"),
    "e2e_dexter_category_3": ("e2e_dexter_category_3", "report_date,dexter,category_3"),
    "raw_data": ("e2e_raw_data", None),
    "e2e_raw_data": ("e2e_raw_data", None),
    "agent_tasks": ("e2e_agent_tasks", "report_date,casper_fhr_id,agent_name,source_dc,dc"),
    "e2e_agent_tasks": ("e2e_agent_tasks", "report_date,casper_fhr_id,agent_name,source_dc,dc"),
    "dc_hierarchy": ("dc_hierarchy", "source_dc"),
    "dc_mapping": ("dc_mapping", "dc_code"),
    "fake_activations_audit": ("fake_activations_audit", "snapshot_date,casper_id"),
    "l4d_agent_cache": ("l4d_agent_cache", "casper_id"),
}

_SUMMARY_RETENTION_TABLES = (
    "d1_dc_view",
    "d1_dexter_view",
    "e2e_task_per_1k",
    "e2e_dexter_task_per_1k",
    "e2e_dexter_category_3",
    "e2e_agent_tasks",
    "e2e_ingest_runs",
)

_CAT3_FIXED_COLS = {
    "date",
    "report_date",
    "region",
    "city",
    "al",
    "cl",
    "source_dc",
    "dexter",
    "grand total",
    "grand_total",
}

_POSTGREST_OPS = (
    "eq.",
    "neq.",
    "gt.",
    "gte.",
    "lt.",
    "lte.",
    "like.",
    "ilike.",
    "is.",
    "in.",
    "not.",
)

_PAGE_SIZE = 1000
_PAGINATED_MAX_WORKERS = 6
_ANALYTICS_CACHE_TTL_SECONDS = ANALYTICS_CACHE_TTL
_RAW_AL_CL_SCAN_CAP = 50000

_DELAYED_CATEGORY_KEYS: Set[str] = {
    "promise date crossed reached dc",
    "promise date crossed not reached dc",
    "delayed_delivery",
    "delayed delivery",
}

_REVERSE_CATEGORY_KEYS: Set[str] = {
    "disputing pick up attempt",
    "delayed more than 3 business days",
    "picked up not delivered to wh",
    "disputing pick up attempt-rfr",
}

_IMD_CATEGORY_KEY = "incorrectly marked delivered"
_PNDWH_CATEGORY_KEY = "picked up not delivered to wh"
_DELAYED_3BD_CATEGORY_KEY = "delayed more than 3 business days"

ACTION_TYPE_TO_CODE: Dict[str, int] = {
    "trained": 1,
    "verbal_warning": 2,
    "written_warning": 3,
    "termination": 4,
}

ACTION_CODE_TO_TYPE: Dict[int, str] = {
    1: "trained",
    2: "verbal_warning",
    3: "written_warning",
    4: "termination",
}

ACTION_CAPS: Dict[str, int] = {
    "trained": 1,
    "verbal_warning": 3,
    "written_warning": 1,
    "termination": 1,
}

_IST_TZ = timezone(timedelta(hours=5, minutes=30))
_INGEST_VERSION_MEMO_SECONDS = 60.0


class ActionCapExceededError(ValueError):
    """Raised when an agent has already reached the maximum cap for an action_type."""


class MissingTableError(RuntimeError):
    """Raised when a required Supabase table has not been created yet."""


def _is_missing_table_error(exc: BaseException) -> bool:
    msg = str(exc)
    return (
        "42P01" in msg
        or "PGRST205" in msg
        or "HTTP 404" in msg
        or "failed (404)" in msg
        or ("relation" in msg.lower() and "does not exist" in msg.lower())
        or ("could not find the table" in msg.lower())
    )


def _delayed_3bd_count_from_counter(counter: Optional[Counter]) -> int:
    """Return `delayed_3bd_count` from a Category 3 Counter."""
    if not counter:
        return 0
    total = 0
    for cat_name, cnt in counter.items():
        if cnt and _normalize_cat3_str(cat_name).casefold() == _DELAYED_3BD_CATEGORY_KEY:
            total += int(cnt)
    return total


def _parse_cat3_counts(raw_val: Any) -> Dict[str, Any]:
    """Safely parse a `cat3_counts` JSONB value (dict or JSON string) into a dict."""
    if isinstance(raw_val, dict):
        return raw_val
    if isinstance(raw_val, str):
        try:
            parsed = json.loads(raw_val)
        except (ValueError, TypeError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _is_imd_cat3(cat3: Any) -> bool:
    return _normalize_cat3_str(cat3).casefold() == _IMD_CATEGORY_KEY


def _is_pndwh_cat3(cat3: Any) -> bool:
    return _normalize_cat3_str(cat3).casefold() == _PNDWH_CATEGORY_KEY


def _tracked_counts_from_counter(counter: Optional[Counter]) -> Tuple[int, int]:
    """Return `(imd_count, pndwh_count)` from a Category 3 Counter."""
    if not counter:
        return 0, 0
    imd = 0
    pndwh = 0
    for cat_name, cnt in counter.items():
        if not cnt:
            continue
        cf = _normalize_cat3_str(cat_name).casefold()
        if cf == _IMD_CATEGORY_KEY:
            imd += int(cnt)
        elif cf == _PNDWH_CATEGORY_KEY:
            pndwh += int(cnt)
    return imd, pndwh


def _tracked_counts_from_cat3_rows(cat3_rows: List[Dict[str, Any]]) -> Tuple[int, int]:
    imd = 0
    pndwh = 0
    for r in cat3_rows:
        cf = _normalize_cat3_str(r.get("category_3")).casefold()
        if cf == _IMD_CATEGORY_KEY:
            imd += _to_clean_int(r.get("task_count")) or 0
        elif cf == _PNDWH_CATEGORY_KEY:
            pndwh += _to_clean_int(r.get("task_count")) or 0
    return imd, pndwh


def _normalize_cat3_str(val: Any) -> str:
    """Clean and collapse internal whitespace in a `category_3` label."""
    clean = _to_clean_str(val)
    return " ".join(clean.split()) if clean else ""


def _is_delayed_category3(cat3: Any) -> bool:
    s = _normalize_cat3_str(cat3).casefold()
    return bool(s) and s in _DELAYED_CATEGORY_KEYS


_DELAYED_NOT_REACHED_CATEGORY_KEYS: Set[str] = {
    "promise date crossed not reached dc",
}

_FORWARD_LEGS = {"FORWARD"}


def _is_delayed_not_reached_category3(cat3: Any) -> bool:
    """Deprecated helper retained for compatibility; all DELAYED_DELIVERY is now excluded from EI."""
    return False


def _is_forward_leg(leg_val: Any) -> bool:
    return (_to_clean_str(leg_val) or "").upper() in _FORWARD_LEGS


def _effective_leg(leg_val: Any, cat3: Any = None) -> str:
    """Normalize a raw row's leg to the EI counting bucket.

    DELAYED_DELIVERY is strictly excluded from EI/task counts; only FORWARD and REVERSE count.
    """
    s = (_to_clean_str(leg_val) or "").upper()
    if s in ("DELAYED_DELIVERY", "DELAYED DELIVERY"):
        return ""
    if s in ("FORWARD", "REVERSE"):
        return s
    if s:
        return ""
    if _is_delayed_category3(cat3):
        return ""
    if _normalize_cat3_str(cat3).casefold() in _REVERSE_CATEGORY_KEYS:
        return "REVERSE"
    return ""


def _resolve_category3_leg(cat3: Any) -> str:
    """Classify a `category_3` label into its counting leg (`FORWARD` or `REVERSE`).

    Delayed-delivery categories return `""` (excluded from EI/task counts).
    """
    s = _normalize_cat3_str(cat3).casefold()
    if s in _DELAYED_CATEGORY_KEYS:
        return ""
    if s in _REVERSE_CATEGORY_KEYS:
        return "REVERSE"
    return "FORWARD"


def _expand_dc_aliases(dc_codes: Iterable[str]) -> List[str]:
    """Expand DC codes with canonical/alias variants configured in `DC_ALIASES_MAP`."""
    codes = [str(c).strip() for c in dc_codes if c is not None and str(c).strip()]
    if not codes:
        return []
    alias_targets = set(DC_ALIASES_MAP.values())
    relevant_canons: Set[str] = set()
    for code in codes:
        cu = code.upper()
        canon = normalize_dc_code(code).upper()
        if cu in DC_ALIASES_MAP or canon in alias_targets:
            relevant_canons.add(canon)
    if not relevant_canons:
        return codes

    seen_upper: Set[str] = {c.upper() for c in codes}
    expanded: List[str] = list(codes)
    for canon in sorted(relevant_canons):
        if canon not in seen_upper:
            expanded.append(canon)
            seen_upper.add(canon)
    for alias_upper, target_upper in sorted(DC_ALIASES_MAP.items()):
        if target_upper in relevant_canons and alias_upper not in seen_upper:
            expanded.append(alias_upper)
            seen_upper.add(alias_upper)
    return expanded


def _canonical_rank(label: str, weight: int) -> Tuple[int, int, int, int, int, str]:
    words = re.findall(r"[A-Za-z]+", label)
    has_upper = int(any(c.isupper() for c in label))
    has_lower = int(any(c.islower() for c in label))
    mixed_multi = int(has_upper and has_lower and len(words) > 1)
    cap_words = sum(1 for w in words if w[0].isupper())
    all_words_cap = int(bool(words) and cap_words == len(words))
    return (has_upper, mixed_multi, cap_words, weight, all_words_cap, label)


def _build_case_canonical_map(
    weighted_values: Iterable[Tuple[Any, int]],
) -> Dict[str, str]:
    """Map casefolded non-empty strings to their preferred canonical display spelling."""
    grouped: Dict[str, Counter] = {}
    for raw_val, weight in weighted_values:
        clean = _to_clean_str(raw_val)
        if not clean:
            continue
        cf = clean.casefold()
        bucket = grouped.setdefault(cf, Counter())
        bucket[clean] += max(1, int(weight))
    return {
        cf: max(counts.keys(), key=lambda s: _canonical_rank(s, counts[s]))
        for cf, counts in grouped.items()
    }


def normalize_iso_date(val: Any) -> Optional[str]:
    """Normalize a date value (DD-MM-YYYY, DD-Mon-YYYY, YYYY-MM-DD, datetime, serial) to YYYY-MM-DD."""
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, pd.Timestamp):
        if pd.isna(val):
            return None
        return val.strftime("%Y-%m-%d")
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, date):
        return val.strftime("%Y-%m-%d")
    if isinstance(val, (int, float)):
        if math.isnan(val) or math.isinf(val):
            return None
        if 20000 <= val <= 100000:
            return (datetime(1899, 12, 30) + timedelta(days=int(val))).strftime("%Y-%m-%d")
        return None

    val_str = str(val).strip()
    if val_str.lower() in _EMPTY_TOKENS:
        return None

    # ISO timestamp prefix like 2026-12-16T10:30:00Z
    iso_prefix = re.match(r"^(\d{4}-\d{2}-\d{2})[T\s]", val_str)
    if iso_prefix:
        try:
            return datetime.strptime(iso_prefix.group(1), "%Y-%m-%d").strftime("%Y-%m-%d")
        except ValueError:
            pass

    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(val_str, fmt).strftime("%Y-%m-%d")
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
                return datetime.strptime(matched, fmt).strftime("%Y-%m-%d")
            except ValueError:
                pass
    return None


def _is_nullish(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, float) and (math.isnan(val) or math.isinf(val)):
        return True
    try:
        if pd.isna(val):
            return True
    except (TypeError, ValueError):
        pass
    if isinstance(val, str) and val.strip().lower() in _EMPTY_TOKENS:
        return True
    return False


def _to_clean_str(val: Any) -> Optional[str]:
    if _is_nullish(val):
        return None
    if isinstance(val, float) and val.is_integer():
        return str(int(val))
    s = str(val).strip()
    return s if s and s.lower() not in _EMPTY_TOKENS else None


def _to_clean_int(val: Any) -> Optional[int]:
    if _is_nullish(val):
        return None
    if isinstance(val, bool):
        return int(val)
    if isinstance(val, int):
        return val
    try:
        num = float(str(val).strip().replace(",", ""))
        if not math.isfinite(num):
            return None
        return int(round(num))
    except (ValueError, TypeError):
        return None


def _to_clean_float(val: Any) -> Optional[float]:
    if _is_nullish(val):
        return None
    if isinstance(val, bool):
        return float(int(val))
    try:
        if isinstance(val, str):
            s = val.strip().replace(",", "")
            if s.endswith("%"):
                num = float(s[:-1].strip()) / 100.0
                return round(num, 6) if math.isfinite(num) else None
            num = float(s)
        else:
            num = float(val)
        return num if math.isfinite(num) else None
    except (ValueError, TypeError):
        return None


def _normalize_casper_id(val: Any) -> str:
    if _is_nullish(val):
        return ""
    if isinstance(val, int) and not isinstance(val, bool):
        s = str(val)
    elif isinstance(val, float):
        s = str(int(val)) if val.is_integer() else str(val)
    else:
        s = str(val)
    s = s.strip().upper()
    if re.fullmatch(r"\d+\.0+", s):
        s = s.split(".", 1)[0]
    if s in ("", "NONE", "NAN", "NAT", "NULL"):
        return ""
    return s


def _clean_col_key(name: Any) -> str:
    return re.sub(r"[^a-z0-9]", "", str(name).strip().lower())


def _build_col_index_map(columns: Iterable[Any]) -> Dict[str, int]:
    """Map exact lowercased names and alphanumeric-stripped keys to column indices."""
    col_map: Dict[str, int] = {}
    for idx, col in enumerate(columns):
        raw_lower = str(col).strip().lower()
        if raw_lower and raw_lower not in col_map:
            col_map[raw_lower] = idx
        clean = _clean_col_key(col)
        if clean and clean not in col_map:
            col_map[clean] = idx
    return col_map


def _find_col_idx(col_map: Dict[str, int], *candidates: str) -> Optional[int]:
    for cand in candidates:
        low = cand.strip().lower()
        if low in col_map:
            return col_map[low]
        clean = _clean_col_key(cand)
        if clean in col_map:
            return col_map[clean]
    return None


def _row_val(row: Tuple[Any, ...], idx: Optional[int]) -> Any:
    if idx is None or idx >= len(row):
        return None
    return row[idx]


def _coerce_to_dataframe(data: Any) -> pd.DataFrame:
    """Convert DataFrame, list[dict], 2D sheet matrix, or {headers, rows} dict to DataFrame."""
    if data is None:
        return pd.DataFrame()
    if isinstance(data, pd.DataFrame):
        return data
    if isinstance(data, dict) and "headers" in data and "rows" in data:
        return pd.DataFrame(data["rows"], columns=data["headers"])
    if isinstance(data, list):
        if not data:
            return pd.DataFrame()
        if isinstance(data[0], dict):
            return pd.DataFrame(data)
        if isinstance(data[0], (list, tuple)):
            headers = [str(h) for h in data[0]]
            return pd.DataFrame(data[1:], columns=headers)
    raise ValueError(f"Unsupported table payload type: {type(data).__name__}")


def _resolve_table_spec(table_key: str) -> Tuple[str, Optional[str]]:
    norm = re.sub(r"[\s\-]+", "_", str(table_key).strip().lower())
    if norm in _TABLE_SPECS:
        return _TABLE_SPECS[norm]
    # Handle prefixed sheet names like "d_1_dc_view" or "sameday_agent_view"
    for suffix, spec in _TABLE_SPECS.items():
        if norm.endswith(f"_{suffix}"):
            return spec
    raise ValueError(f"Unknown table key: {table_key!r}")


class SupabaseStore:
    """PostgREST client for persisting and querying report tables in Supabase."""

    def __init__(
        self,
        url: Optional[str] = None,
        service_role_key: Optional[str] = None,
        batch_size: Optional[int] = None,
        timeout: int = 30,
        analytics_cache_ttl: float = _ANALYTICS_CACHE_TTL_SECONDS,
    ) -> None:
        raw_url = url if url is not None else SUPABASE_URL
        raw_key = (
            service_role_key if service_role_key is not None else SUPABASE_SERVICE_ROLE_KEY
        )
        self.url = normalize_supabase_url(raw_url)
        self.service_role_key = normalize_supabase_key(raw_key)
        self.batch_size = max(1, int(batch_size if batch_size is not None else SUPABASE_BATCH_SIZE))
        self.timeout = timeout
        self._analytics_cache_ttl = max(0.0, float(analytics_cache_ttl))
        self._cache_lock = threading.RLock()
        self._cache_epoch: int = 0
        self._analytics_cache: Dict[Tuple[Any, ...], Tuple[float, Any]] = {}
        self._d1_period_maps_cache: OrderedDict[Tuple[Any, ...], Tuple[float, Any]] = OrderedDict()
        self._cache_local = threading.local()
        self._hot_snapshot_lock = threading.Lock()
        self._hot_snapshot: Optional[Dict[str, Any]] = None
        self._ingest_version: Optional[str] = None
        self._ingest_version_checked_at: float = 0.0
        self._agent_actions_summary_cache: Dict[Tuple[str, str], Tuple[float, Dict[str, Any]]] = {}
        self._dc_mapping_code_maps_attr: Optional[
            Tuple[Dict[str, str], Dict[str, str], Dict[str, str]]
        ] = None

        self._session = requests.Session()
        adapter = HTTPAdapter(pool_connections=24, pool_maxsize=24)
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)
        if self.service_role_key:
            headers = {
                "apikey": self.service_role_key,
                "Content-Type": "application/json",
                "Accept": "application/json",
            }
            if not self.service_role_key.startswith("sb_secret_"):
                headers["Authorization"] = f"Bearer {self.service_role_key}"
            self._session.headers.update(headers)

    def clear_analytics_cache(self) -> None:
        """Clear the in-memory analytics cache and hot snapshot on this store instance."""
        with self._cache_lock:
            self._cache_epoch += 1
            self._analytics_cache.clear()
            self._hot_snapshot = None
            self._ingest_version_checked_at = 0.0
            if hasattr(self, "_d1_agent_maps_cache"):
                self._d1_agent_maps_cache.clear()
            if hasattr(self, "_d1_period_maps_cache"):
                self._d1_period_maps_cache.clear()
            if hasattr(self, "_agent_actions_summary_cache"):
                self._agent_actions_summary_cache.clear()
            self._dc_mapping_code_maps_attr = None

    def clear_agent_actions_cache(self) -> None:
        """Invalidate only the cached agent disciplinary action summary maps."""
        with self._cache_lock:
            if hasattr(self, "_agent_actions_summary_cache"):
                self._agent_actions_summary_cache.clear()

    def get_ingest_version(self, force: bool = False) -> str:
        """
        Return a lightweight ingest version string derived from the latest row in
        `e2e_ingest_runs` (`report_date` + max timestamp across `ingested_at`,
        `finished_at`, `updated_at`, `created_at`). Memoized for 60s so normal
        cache hits never hit Supabase. Automatically clears the analytics cache
        if the ingest version advances to a new non-empty value.
        """
        if not self.is_configured():
            return "unconfigured"
        now = time.monotonic()
        with self._cache_lock:
            if (
                not force
                and self._ingest_version is not None
                and (now - self._ingest_version_checked_at) < _INGEST_VERSION_MEMO_SECONDS
            ):
                return f"{self._ingest_version}:e{self._cache_epoch}"
            prev_ver = self._ingest_version

        try:
            rows = self._paginated_get(
                "e2e_ingest_runs",
                params=[("select", "*")],
                order="report_date.desc",
                limit=1,
                offset=0,
            )
        except Exception as exc:
            log.debug(f"get_ingest_version fallback (non-fatal): {exc}")
            with self._cache_lock:
                self._ingest_version_checked_at = now
                return f"{self._ingest_version or 'unknown'}:e{self._cache_epoch}"

        if not rows:
            new_ver = "empty"
        else:
            top = rows[0]
            r_date = normalize_iso_date(top.get("report_date")) or str(top.get("report_date") or "")
            ts_candidates = [
                str(top.get(col) or "").strip()
                for col in ("ingested_at", "finished_at", "updated_at", "created_at")
                if top.get(col)
            ]
            max_ts = max(ts_candidates) if ts_candidates else ""
            new_ver = f"{r_date}:{max_ts}" if max_ts else (r_date or "unknown")

        if prev_ver is not None and prev_ver not in ("", "unknown") and new_ver != prev_ver:
            log.info(f"Ingest version changed ({prev_ver} -> {new_ver}); clearing analytics cache.")
            self.clear_analytics_cache()

        with self._cache_lock:
            self._ingest_version = new_ver
            self._ingest_version_checked_at = time.monotonic()
            return f"{new_ver}:e{self._cache_epoch}"

    def get_cache_status(self) -> Dict[str, Any]:
        """Lightweight diagnostics for the in-memory analytics cache & hot snapshot."""
        now = time.monotonic()
        with self._cache_lock:
            snap = self._hot_snapshot
            active_keys = sum(1 for exp, _ in self._analytics_cache.values() if now < exp)
            d1_keys = len(getattr(self, "_d1_agent_maps_cache", {}) or {})
        if snap is None:
            return {
                "hot_snapshot_warm": False,
                "ingest_version": self._ingest_version,
                "analytics_cache_ttl_seconds": self._analytics_cache_ttl,
                "cached_entries": active_keys,
                "d1_agent_maps_cached": d1_keys,
            }
        return {
            "hot_snapshot_warm": now < snap["expires_at"],
            "ingest_version": self._ingest_version,
            "snapshot_start_date": snap["start_date"],
            "snapshot_end_date": snap["end_date"],
            "snapshot_dexter_rows": snap["dexter_count"],
            "snapshot_cat3_rows": snap["cat3_count"],
            "snapshot_age_seconds": round(max(0.0, now - snap["loaded_at"]), 1),
            "analytics_cache_ttl_seconds": self._analytics_cache_ttl,
            "cached_entries": active_keys,
            "d1_agent_maps_cached": d1_keys,
        }

    def warm_hot_snapshot(self, days: Optional[int] = None, force: bool = False) -> Dict[str, Any]:
        """
        Load the latest `days` (default `HOT_SNAPSHOT_DAYS`) of summary tables
        (`e2e_dexter_task_per_1k`, `e2e_dexter_category_3`, `dc_mapping`, `dc_hierarchy`,
        `e2e_ingest_runs`) into RAM once, indexed by date for sub-5ms slicing with zero
        Supabase roundtrips. Single-flight locked so concurrent callers never double-scan.
        """
        if not self.is_configured() or self._analytics_cache_ttl <= 0:
            return {"warm": False, "reason": "unconfigured_or_disabled"}

        win_days = max(1, int(days if days is not None else HOT_SNAPSHOT_DAYS))
        now = time.monotonic()
        with self._cache_lock:
            snap = self._hot_snapshot
            if not force and snap is not None and now < snap["expires_at"]:
                return {"warm": True, "reused": True, **self.get_cache_status()}

        with self._hot_snapshot_lock:
            now = time.monotonic()
            with self._cache_lock:
                snap = self._hot_snapshot
                if not force and snap is not None and now < snap["expires_at"]:
                    return {"warm": True, "reused": True, **self.get_cache_status()}

            t0 = time.monotonic()
            ingested = self.list_ingested_dates(limit=60)
            done = [r for r in ingested if str(r.get("status") or "done").lower() == "done"]
            usable = done or ingested
            if not usable:
                return {"warm": False, "reason": "no_ingested_dates"}

            anchor_iso = normalize_iso_date(usable[0].get("report_date"))
            if not anchor_iso:
                return {"warm": False, "reason": "invalid_anchor_date"}
            end_dt = date.fromisoformat(anchor_iso)
            start_iso = (end_dt - timedelta(days=win_days - 1)).isoformat()

            dex_select = "report_date,region,city,source_dc,dexter,ofd,forward_task,ofp,reverse_task,data_status"
            cat3_select = "report_date,region,source_dc,dexter,category_3,task_count"

            with ThreadPoolExecutor(max_workers=4) as executor:
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=self._build_query_params(
                        start_date=start_iso,
                        end_date=anchor_iso,
                        select_cols=dex_select,
                    ),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=200000,
                    offset=0,
                )
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=self._build_query_params(
                        start_date=start_iso,
                        end_date=anchor_iso,
                        select_cols=cat3_select,
                    ),
                    order="report_date.desc,dexter.asc,category_3.asc,id.desc",
                    limit=250000,
                    offset=0,
                )
                fut_map = executor.submit(self._load_dc_mapping_al_cl)
                fut_hier = executor.submit(self._load_dc_hierarchy_map)
                dex_rows = fut_dex.result()
                cat_rows = fut_cat.result()
                fut_map.result()
                fut_hier.result()

            if len(cat_rows) >= 250000:
                log.warning(
                    "Hot snapshot e2e_dexter_category_3 hit limit=250000 (%s..%s); "
                    "older dates may be truncated (newest dates preserved).",
                    start_iso,
                    anchor_iso,
                )
            if len(dex_rows) >= 200000:
                log.warning(
                    "Hot snapshot e2e_dexter_task_per_1k hit limit=200000 (%s..%s); "
                    "some rows may be truncated.",
                    start_iso,
                    anchor_iso,
                )

            dex_by_date: Dict[str, List[Dict[str, Any]]] = {}
            for r in dex_rows:
                d_iso = normalize_iso_date(r.get("report_date"))
                if d_iso:
                    dex_by_date.setdefault(d_iso, []).append(r)

            cat_by_date: Dict[str, List[Dict[str, Any]]] = {}
            for r in cat_rows:
                d_iso = normalize_iso_date(r.get("report_date"))
                if d_iso:
                    cat_by_date.setdefault(d_iso, []).append(r)

            loaded_at = time.monotonic()
            snapshot = {
                "start_date": start_iso,
                "end_date": anchor_iso,
                "loaded_at": loaded_at,
                "expires_at": loaded_at + self._analytics_cache_ttl,
                "dex_by_date": dex_by_date,
                "cat_by_date": cat_by_date,
                "dexter_count": len(dex_rows),
                "cat3_count": len(cat_rows),
            }
            with self._cache_lock:
                self._hot_snapshot = snapshot

            elapsed = round(time.monotonic() - t0, 2)
            log.info(
                f"Hot snapshot warm ({start_iso}..{anchor_iso}): "
                f"dexter={len(dex_rows)}, cat3={len(cat_rows)} in {elapsed}s"
            )
            # Pre-compute Overview's default 1D views so the very first browser load is <20ms
            try:
                self.get_period_ei_matrix(anchor_date=anchor_iso, include_agents=False)
                self.get_escalation_summary(start_date=anchor_iso, end_date=anchor_iso, compact=True)
            except Exception as exc:
                log.warning(f"Hot snapshot post-warm failed (non-fatal): {exc}")
            return {"warm": True, "reused": False, "elapsed_seconds": elapsed, **self.get_cache_status()}

    def _slice_hot_snapshot(
        self,
        start_date: Any,
        end_date: Any,
        need_cat3: bool = True,
    ) -> Optional[Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]]:
        """
        Return `(dexter_rows, cat3_rows)` sliced from RAM if the requested date range
        falls completely inside the warm hot snapshot; otherwise return `None`.
        """
        if self._is_cache_bypassed():
            return None
        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        if not s_iso or not e_iso:
            return None
        with self._cache_lock:
            snap = self._hot_snapshot
            if snap is None or time.monotonic() >= snap["expires_at"]:
                return None
            if s_iso < snap["start_date"] or e_iso > snap["end_date"]:
                return None
            dex_out: List[Dict[str, Any]] = []
            for d_iso in sorted(snap["dex_by_date"].keys()):
                if s_iso <= d_iso <= e_iso:
                    dex_out.extend(snap["dex_by_date"][d_iso])
            cat_out: List[Dict[str, Any]] = []
            if need_cat3:
                for d_iso in sorted(snap["cat_by_date"].keys()):
                    if s_iso <= d_iso <= e_iso:
                        cat_out.extend(snap["cat_by_date"][d_iso])
            return dex_out, cat_out

    def _is_cache_bypassed(self) -> bool:
        return bool(getattr(self._cache_local, "bypass", False))

    def _with_fresh(self, fresh: bool, fn, *args, **kwargs):
        if not fresh:
            return fn(*args, **kwargs)
        prev = getattr(self._cache_local, "bypass", False)
        self._cache_local.bypass = True
        try:
            return fn(*args, **kwargs)
        finally:
            self._cache_local.bypass = prev

    def _cache_get(self, key: Tuple[Any, ...]) -> Tuple[bool, Any]:
        if self._analytics_cache_ttl <= 0 or self._is_cache_bypassed():
            return False, None
        now = time.monotonic()
        with self._cache_lock:
            entry = self._analytics_cache.get(key)
            if entry is not None:
                expires_at, value = entry
                if now < expires_at:
                    return True, value
                self._analytics_cache.pop(key, None)
        return False, None

    def _cache_set(self, key: Tuple[Any, ...], value: Any, ttl: Optional[float] = None) -> Any:
        eff_ttl = self._analytics_cache_ttl if ttl is None else max(0.0, float(ttl))
        if eff_ttl <= 0:
            return value
        expires_at = time.monotonic() + eff_ttl
        with self._cache_lock:
            if len(self._analytics_cache) > 64 and key not in self._analytics_cache:
                now = time.monotonic()
                expired_keys = [k for k, (exp, _) in self._analytics_cache.items() if now >= exp]
                for ek in expired_keys:
                    self._analytics_cache.pop(ek, None)
                if len(self._analytics_cache) > 64:
                    oldest_key = min(self._analytics_cache.items(), key=lambda kv: kv[1][0])[0]
                    self._analytics_cache.pop(oldest_key, None)
            self._analytics_cache[key] = (expires_at, value)
        return value

    @staticmethod
    def _cache_filters_key(clean_filters: Dict[str, Any]) -> Tuple[Tuple[str, Any], ...]:
        items: List[Tuple[str, Any]] = []
        for k in sorted(clean_filters.keys()):
            v = clean_filters[k]
            if isinstance(v, (list, tuple, set)):
                items.append((k, tuple(sorted(str(x) for x in v))))
            else:
                items.append((k, str(v)))
        return tuple(items)

    @property
    def supabase_url(self) -> str:
        return self.url

    def is_configured(self) -> bool:
        """Return True only when both SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY are non-empty."""
        return bool(self.url and self.service_role_key)

    @staticmethod
    def normalize_iso_date(val: Any) -> Optional[str]:
        return normalize_iso_date(val)

    def _require_configured(self) -> None:
        if not self.is_configured():
            raise RuntimeError("SupabaseStore is not configured (missing SUPABASE_URL or key).")

    def _rest_url(self, path: str) -> str:
        clean_path = path if path.startswith("/") else f"/{path}"
        return f"{self.url}{clean_path}"

    def _request(
        self,
        method: str,
        path: str,
        *,
        params: Optional[Union[Dict[str, Any], List[Tuple[str, str]]]] = None,
        json_body: Any = None,
        extra_headers: Optional[Dict[str, str]] = None,
        context: str = "request",
    ) -> requests.Response:
        self._require_configured()
        headers = dict(extra_headers) if extra_headers else None
        try:
            resp = self._session.request(
                method=method,
                url=self._rest_url(path),
                params=params,
                json=json_body,
                headers=headers,
                timeout=self.timeout,
            )
        except requests.RequestException as exc:
            raise RuntimeError(
                f"Supabase {context} network/request error: {type(exc).__name__}"
            ) from exc
        if not resp.ok:
            raise RuntimeError(
                f"Supabase {context} failed ({resp.status_code}): {resp.text[:500]}"
            )
        return resp

    def _post_chunks(
        self,
        table: str,
        rows: Iterable[Dict[str, Any]],
        conflict_cols: Optional[str] = None,
    ) -> int:
        """Send rows to PostgREST in chunks of `self.batch_size` without buffering everything."""
        if conflict_cols:
            params: Optional[Dict[str, str]] = {"on_conflict": conflict_cols}
            headers = {"Prefer": "resolution=merge-duplicates,return=minimal"}
        else:
            params = None
            headers = {"Prefer": "return=minimal"}

        total = 0
        chunk: List[Dict[str, Any]] = []
        for row in rows:
            chunk.append(row)
            if len(chunk) >= self.batch_size:
                self._request(
                    "POST",
                    f"/rest/v1/{table}",
                    params=params,
                    json_body=chunk,
                    extra_headers=headers,
                    context=f"upsert {table}" if conflict_cols else f"insert {table}",
                )
                total += len(chunk)
                chunk = []
        if chunk:
            self._request(
                "POST",
                f"/rest/v1/{table}",
                params=params,
                json_body=chunk,
                extra_headers=headers,
                context=f"upsert {table}" if conflict_cols else f"insert {table}",
            )
            total += len(chunk)
        return total

    @staticmethod
    def _parse_content_range_total(resp: requests.Response) -> Optional[int]:
        content_range = (
            resp.headers.get("Content-Range")
            or resp.headers.get("content-range")
            or ""
        )
        if "/" in content_range:
            count_part = content_range.split("/", 1)[1].strip()
            if count_part.isdigit():
                return int(count_part)
        return None

    def _delete_where(self, table: str, filters: List[Tuple[str, str]]) -> Optional[int]:
        resp = self._request(
            "DELETE",
            f"/rest/v1/{table}",
            params=filters,
            extra_headers={"Prefer": "count=exact,return=minimal"},
            context=f"delete {table}",
        )
        return self._parse_content_range_total(resp)

    # ------------------------------------------------------------------
    # Ingestion checks & persistence
    # ------------------------------------------------------------------

    def is_date_ingested(self, report_date_iso: Any) -> bool:
        """Return True if `e2e_ingest_runs` has status='done' for `report_date_iso`."""
        if not self.is_configured():
            return False
        iso_date = normalize_iso_date(report_date_iso)
        if not iso_date:
            return False
        resp = self._request(
            "GET",
            "/rest/v1/e2e_ingest_runs",
            params=[
                ("report_date", f"eq.{iso_date}"),
                ("status", "eq.done"),
                ("select", "report_date"),
                ("limit", "1"),
            ],
            context="check ingested date",
        )
        data = resp.json()
        return isinstance(data, list) and len(data) > 0

    def persist_table(
        self,
        table_key: str,
        df: pd.DataFrame,
        report_date_iso: Any,
    ) -> int:
        """
        Convert a report DataFrame to clean DB records and batch-upsert/insert to Supabase.
        Returns the number of persisted rows.
        """
        self._require_configured()
        iso_date = normalize_iso_date(report_date_iso)
        if not iso_date:
            raise ValueError(f"Invalid report_date_iso: {report_date_iso!r}")

        db_table, conflict_cols = _resolve_table_spec(table_key)
        if df is None or df.empty:
            if db_table == "e2e_raw_data":
                self._delete_where("e2e_raw_data", [("report_date", f"eq.{iso_date}")])
                self.clear_analytics_cache()
            return 0

        if db_table == "e2e_raw_data":
            inserted = self._persist_raw_data(df, iso_date)
            self.clear_analytics_cache()
            return inserted
        if db_table == "dc_hierarchy":
            records = self._build_dc_hierarchy_records(df)
            return self._post_chunks(db_table, records, conflict_cols=conflict_cols)

        builders = {
            "d1_dc_view": self._build_dc_view_records,
            "d1_agent_view": self._build_agent_view_records,
            "d1_dexter_view": self._build_dexter_view_records,
            "e2e_task_per_1k": self._build_task_per_1k_records,
            "e2e_dexter_task_per_1k": self._build_dexter_task_per_1k_records,
            "e2e_dexter_category_3": self._build_dexter_cat3_records,
        }
        records = builders[db_table](df, iso_date)
        if not records:
            return 0
        persisted = self._post_chunks(db_table, records, conflict_cols=conflict_cols)
        self.clear_analytics_cache()
        return persisted

    def _build_dc_view_records(self, df: pd.DataFrame, iso_date: str) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_dc = _find_col_idx(cmap, "Source_DC", "source_dc", "DC")
        idx_l4d = _find_col_idx(cmap, "L4D", "l4d")
        idx_stores = _find_col_idx(cmap, "#Stores", "stores", "Stores")
        idx_ofp = _find_col_idx(cmap, "OFP", "ofp")
        idx_picked = _find_col_idx(cmap, "Picked-up", "picked_up", "pickedup")
        idx_ofd = _find_col_idx(cmap, "OFD", "ofd")
        idx_succ_del = _find_col_idx(cmap, "Success_Del", "success_del")
        idx_prod = _find_col_idx(cmap, "Productivity", "productivity")
        idx_ofd_cod = _find_col_idx(cmap, "OFD_COD", "ofd_cod")
        idx_ofd_pp = _find_col_idx(cmap, "OFD_PP", "ofd_pp")
        idx_cod_upd = _find_col_idx(cmap, "cod_del_update")
        idx_pp_upd = _find_col_idx(cmap, "pp_del_update")
        idx_sp_pct = _find_col_idx(cmap, "Succ_pickup%", "succ_pickup_pct")
        idx_sd_pct = _find_col_idx(cmap, "Succ_del%", "succ_del_pct")
        idx_csd_pct = _find_col_idx(cmap, "COD_Succ_del%", "cod_succ_del_pct")
        idx_psd_pct = _find_col_idx(cmap, "PP_Succ_del%", "pp_succ_del_pct")

        dedup: Dict[str, Dict[str, Any]] = {}
        for row in df.itertuples(index=False, name=None):
            src_dc = _to_clean_str(_row_val(row, idx_dc))
            if not src_dc:
                continue
            dedup[src_dc] = {
                "report_date": iso_date,
                "source_dc": src_dc,
                "l4d": _to_clean_int(_row_val(row, idx_l4d)),
                "stores": _to_clean_int(_row_val(row, idx_stores)),
                "ofp": _to_clean_int(_row_val(row, idx_ofp)),
                "picked_up": _to_clean_int(_row_val(row, idx_picked)),
                "ofd": _to_clean_int(_row_val(row, idx_ofd)),
                "success_del": _to_clean_int(_row_val(row, idx_succ_del)),
                "productivity": _to_clean_str(_row_val(row, idx_prod)),
                "ofd_cod": _to_clean_int(_row_val(row, idx_ofd_cod)),
                "ofd_pp": _to_clean_int(_row_val(row, idx_ofd_pp)),
                "cod_del_update": _to_clean_int(_row_val(row, idx_cod_upd)),
                "pp_del_update": _to_clean_int(_row_val(row, idx_pp_upd)),
                "succ_pickup_pct": _to_clean_float(_row_val(row, idx_sp_pct)),
                "succ_del_pct": _to_clean_float(_row_val(row, idx_sd_pct)),
                "cod_succ_del_pct": _to_clean_float(_row_val(row, idx_csd_pct)),
                "pp_succ_del_pct": _to_clean_float(_row_val(row, idx_psd_pct)),
            }
        return list(dedup.values())

    def _build_agent_view_records(self, df: pd.DataFrame, iso_date: str) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_casper = _find_col_idx(
            cmap, "CasperFHRID", "casper_fhr_id", "CasperID", "casper_id", "FHRID", "Agent_ID"
        )
        idx_name = _find_col_idx(cmap, "AgentName", "agent_name", "Agent Name", "Name")
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc", "Source DC", "SourceDC")
        idx_ofp = _find_col_idx(cmap, "OFP", "ofp")
        idx_ofd = _find_col_idx(cmap, "OFD", "ofd")
        idx_del_upd = _find_col_idx(cmap, "del_update", "del_ppdate")
        idx_picked = _find_col_idx(cmap, "Picked-up", "picked_up", "pickedup")
        idx_dc = _find_col_idx(cmap, "DC", "dc", "mini_dc", "Mini_DC")
        idx_rev_pct = _find_col_idx(cmap, "REV %", "rev_pct", "rev%")
        idx_fwd_pct = _find_col_idx(cmap, "FWD %", "fwd_pct", "fwd%")

        dedup: Dict[Tuple[str, str], Dict[str, Any]] = {}
        dup_keys: Set[Tuple[str, str]] = set()
        for row in df.itertuples(index=False, name=None):
            casper_id = _normalize_casper_id(_row_val(row, idx_casper))
            if not casper_id:
                continue
            src_dc = _to_clean_str(_row_val(row, idx_src_dc))
            dc_val = _to_clean_str(_row_val(row, idx_dc)) or ""
            key = (casper_id, dc_val)

            ofp_v = _to_clean_int(_row_val(row, idx_ofp))
            ofd_v = _to_clean_int(_row_val(row, idx_ofd))
            del_v = _to_clean_int(_row_val(row, idx_del_upd))
            pick_v = _to_clean_int(_row_val(row, idx_picked))
            name_v = _to_clean_str(_row_val(row, idx_name))
            rev_v = _to_clean_float(_row_val(row, idx_rev_pct))
            fwd_v = _to_clean_float(_row_val(row, idx_fwd_pct))

            existing = dedup.get(key)
            if existing is None:
                dedup[key] = {
                    "report_date": iso_date,
                    "casper_fhr_id": casper_id,
                    "agent_name": name_v,
                    "source_dc": src_dc,
                    "ofp": ofp_v,
                    "ofd": ofd_v,
                    "del_update": del_v,
                    "picked_up": pick_v,
                    "dc": dc_val,
                    "rev_pct": rev_v,
                    "fwd_pct": fwd_v,
                }
            else:
                dup_keys.add(key)
                if not existing["agent_name"] and name_v:
                    existing["agent_name"] = name_v
                if not existing["source_dc"] and src_dc:
                    existing["source_dc"] = src_dc
                existing["ofp"] = (existing["ofp"] or 0) + (ofp_v or 0)
                existing["ofd"] = (existing["ofd"] or 0) + (ofd_v or 0)
                existing["del_update"] = (existing["del_update"] or 0) + (del_v or 0)
                existing["picked_up"] = (existing["picked_up"] or 0) + (pick_v or 0)

        for key in dup_keys:
            rec = dedup[key]
            ofp_tot = rec["ofp"] or 0
            ofd_tot = rec["ofd"] or 0
            rec["rev_pct"] = round((rec["picked_up"] or 0) / ofp_tot, 4) if ofp_tot > 0 else 0.0
            rec["fwd_pct"] = round((rec["del_update"] or 0) / ofd_tot, 4) if ofd_tot > 0 else 0.0

        return list(dedup.values())

    def _build_dexter_view_records(self, df: pd.DataFrame, iso_date: str) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc", "Source DC", "SourceDC")
        idx_dc = _find_col_idx(cmap, "DC", "dc", "Dexter", "dexter")
        idx_l4d = _find_col_idx(cmap, "L4D", "l4d")
        idx_stores = _find_col_idx(cmap, "#Stores", "stores", "Stores")
        idx_ofp = _find_col_idx(cmap, "OFP", "ofp")
        idx_picked = _find_col_idx(cmap, "Picked-up", "picked_up", "pickedup")
        idx_ofd = _find_col_idx(cmap, "OFD", "ofd")
        idx_succ_del = _find_col_idx(cmap, "Success_Del", "success_del")
        idx_prod = _find_col_idx(cmap, "Productivity", "productivity")

        dedup: Dict[str, Dict[str, Any]] = {}
        for row in df.itertuples(index=False, name=None):
            dc_val = _to_clean_str(_row_val(row, idx_dc))
            if not dc_val:
                continue
            dedup[dc_val] = {
                "report_date": iso_date,
                "source_dc": _to_clean_str(_row_val(row, idx_src_dc)),
                "dc": dc_val,
                "l4d": _to_clean_int(_row_val(row, idx_l4d)),
                "stores": _to_clean_int(_row_val(row, idx_stores)),
                "ofp": _to_clean_int(_row_val(row, idx_ofp)),
                "picked_up": _to_clean_int(_row_val(row, idx_picked)),
                "ofd": _to_clean_int(_row_val(row, idx_ofd)),
                "success_del": _to_clean_int(_row_val(row, idx_succ_del)),
                "productivity": _to_clean_str(_row_val(row, idx_prod)),
            }
        return list(dedup.values())

    def _build_task_per_1k_records(self, df: pd.DataFrame, iso_date: str) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc", "Source DC", "DC")
        idx_ofd = _find_col_idx(cmap, "OFD", "ofd")
        idx_fwd_task = _find_col_idx(cmap, "Forward_Task", "forward_task")
        idx_fwd_1k = _find_col_idx(cmap, "Fwd_Task_per_1k", "fwd_task_per_1k")
        idx_ofp = _find_col_idx(cmap, "OFP", "ofp")
        idx_rev_task = _find_col_idx(cmap, "Reverse_Task", "reverse_task")
        idx_rev_1k = _find_col_idx(cmap, "Rev_Task_per_1k", "rev_task_per_1k")

        dedup: Dict[str, Dict[str, Any]] = {}
        for row in df.itertuples(index=False, name=None):
            src_dc = _to_clean_str(_row_val(row, idx_src_dc))
            if not src_dc:
                continue
            dedup[src_dc] = {
                "report_date": iso_date,
                "source_dc": src_dc,
                "ofd": _to_clean_int(_row_val(row, idx_ofd)),
                "forward_task": _to_clean_int(_row_val(row, idx_fwd_task)),
                "fwd_task_per_1k": _to_clean_float(_row_val(row, idx_fwd_1k)),
                "ofp": _to_clean_int(_row_val(row, idx_ofp)),
                "reverse_task": _to_clean_int(_row_val(row, idx_rev_task)),
                "rev_task_per_1k": _to_clean_float(_row_val(row, idx_rev_1k)),
            }
        return list(dedup.values())

    def _build_dexter_task_per_1k_records(
        self, df: pd.DataFrame, iso_date: str
    ) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_reg = _find_col_idx(cmap, "Region", "region")
        idx_city = _find_col_idx(cmap, "City", "city")
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc")
        idx_dex = _find_col_idx(cmap, "Dexter", "dexter")
        idx_ofd = _find_col_idx(cmap, "OFD", "ofd")
        idx_fwd_task = _find_col_idx(cmap, "Forward_Task", "forward_task")
        idx_fwd_1k = _find_col_idx(cmap, "Fwd_Task_per_1k", "fwd_task_per_1k")
        idx_ofp = _find_col_idx(cmap, "OFP", "ofp")
        idx_rev_task = _find_col_idx(cmap, "Reverse_Task", "reverse_task")
        idx_rev_1k = _find_col_idx(cmap, "Rev_Task_per_1k", "rev_task_per_1k")
        idx_status = _find_col_idx(cmap, "Data_Status", "data_status")

        dedup: Dict[str, Dict[str, Any]] = {}
        for row in df.itertuples(index=False, name=None):
            dexter = _to_clean_str(_row_val(row, idx_dex))
            if not dexter:
                continue
            dedup[dexter] = {
                "report_date": iso_date,
                "region": _to_clean_str(_row_val(row, idx_reg)),
                "city": _to_clean_str(_row_val(row, idx_city)),
                "source_dc": _to_clean_str(_row_val(row, idx_src_dc)),
                "dexter": dexter,
                "ofd": _to_clean_int(_row_val(row, idx_ofd)),
                "forward_task": _to_clean_int(_row_val(row, idx_fwd_task)),
                "fwd_task_per_1k": _to_clean_float(_row_val(row, idx_fwd_1k)),
                "ofp": _to_clean_int(_row_val(row, idx_ofp)),
                "reverse_task": _to_clean_int(_row_val(row, idx_rev_task)),
                "rev_task_per_1k": _to_clean_float(_row_val(row, idx_rev_1k)),
                "data_status": _to_clean_str(_row_val(row, idx_status)),
            }
        return list(dedup.values())

    def _build_dexter_cat3_records(self, df: pd.DataFrame, iso_date: str) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_reg = _find_col_idx(cmap, "Region", "region")
        idx_city = _find_col_idx(cmap, "City", "city")
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc")
        idx_dex = _find_col_idx(cmap, "Dexter", "dexter")
        idx_cat3 = _find_col_idx(cmap, "category_3")
        idx_count = _find_col_idx(cmap, "task_count")

        dedup: Dict[Tuple[str, str], Dict[str, Any]] = {}

        # Already long format (e.g., recovered payload)
        if idx_cat3 is not None and idx_count is not None:
            for row in df.itertuples(index=False, name=None):
                dexter = _to_clean_str(_row_val(row, idx_dex))
                cat3 = _to_clean_str(_row_val(row, idx_cat3))
                cnt = _to_clean_int(_row_val(row, idx_count))
                if not dexter or not cat3 or cnt is None or cnt <= 0:
                    continue
                key = (dexter, cat3)
                if key in dedup:
                    dedup[key]["task_count"] += cnt
                else:
                    dedup[key] = {
                        "report_date": iso_date,
                        "region": _to_clean_str(_row_val(row, idx_reg)),
                        "city": _to_clean_str(_row_val(row, idx_city)),
                        "source_dc": _to_clean_str(_row_val(row, idx_src_dc)),
                        "dexter": dexter,
                        "category_3": cat3,
                        "task_count": cnt,
                    }
            return list(dedup.values())

        # Wide pivot DataFrame -> unpivot non-zero category columns
        cat_cols: List[Tuple[int, str]] = []
        for col_idx, col_name in enumerate(df.columns):
            col_str = str(col_name).strip()
            if not col_str or col_str.lower() in _CAT3_FIXED_COLS:
                continue
            cat_cols.append((col_idx, col_str))

        if not cat_cols:
            return []

        for row in df.itertuples(index=False, name=None):
            dexter = _to_clean_str(_row_val(row, idx_dex))
            if not dexter:
                continue
            reg_v = _to_clean_str(_row_val(row, idx_reg))
            city_v = _to_clean_str(_row_val(row, idx_city))
            src_v = _to_clean_str(_row_val(row, idx_src_dc))

            for c_idx, cat_name in cat_cols:
                cnt = _to_clean_int(_row_val(row, c_idx))
                if cnt is None or cnt <= 0:
                    continue
                key = (dexter, cat_name)
                if key in dedup:
                    dedup[key]["task_count"] += cnt
                else:
                    dedup[key] = {
                        "report_date": iso_date,
                        "region": reg_v,
                        "city": city_v,
                        "source_dc": src_v,
                        "dexter": dexter,
                        "category_3": cat_name,
                        "task_count": cnt,
                    }
        return list(dedup.values())

    def _build_dc_hierarchy_records(self, df: pd.DataFrame) -> List[Dict[str, Any]]:
        cmap = _build_col_index_map(df.columns)
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc")
        idx_reg = _find_col_idx(cmap, "Region", "region")
        idx_city = _find_col_idx(cmap, "City", "city")
        idx_al = _find_col_idx(cmap, "AL", "al")
        idx_cl = _find_col_idx(cmap, "CL", "cl")

        now_iso = datetime.now(timezone.utc).isoformat()
        hierarchy: Dict[str, Dict[str, Any]] = {}
        for row in df.itertuples(index=False, name=None):
            src_dc = _to_clean_str(_row_val(row, idx_src_dc))
            if not src_dc:
                continue
            existing = hierarchy.get(src_dc)
            vals = {
                "region": _to_clean_str(_row_val(row, idx_reg)),
                "city": _to_clean_str(_row_val(row, idx_city)),
                "al": _to_clean_str(_row_val(row, idx_al)),
                "cl": _to_clean_str(_row_val(row, idx_cl)),
            }
            if existing is None:
                hierarchy[src_dc] = {"source_dc": src_dc, **vals, "updated_at": now_iso}
            else:
                for k, v in vals.items():
                    if not existing[k] and v:
                        existing[k] = v
        return list(hierarchy.values())

    def _raw_supports_agent_cols(self) -> bool:
        """Return True if live e2e_raw_data table already has agent_name & casper_fhr_id columns."""
        try:
            r = self._request(
                "GET",
                "/rest/v1/e2e_raw_data",
                params={"select": "agent_name,casper_fhr_id", "limit": "0"},
                context="probe_raw_agent_cols",
            )
            return r.status_code == 200
        except Exception:
            return False

    def _supports_agent_tasks_table(self) -> bool:
        """Return True if live e2e_agent_tasks table exists in Supabase."""
        try:
            r = self._request(
                "GET",
                "/rest/v1/e2e_agent_tasks",
                params={"select": "id", "limit": "0"},
                context="probe_agent_tasks_table",
            )
            return r.status_code == 200
        except Exception:
            return False

    @staticmethod
    def _accumulate_agent_task_row(
        agg: Dict[Tuple[str, str, str, str], Dict[str, Any]],
        iso_date: str,
        leg_val: Any,
        agent_val: Any,
        casper_val: Any,
        source_dc_val: Any,
        dc_val: Any,
        cat3_val: Any,
    ) -> None:
        leg = _effective_leg(leg_val, cat3_val)
        if leg not in ("FORWARD", "REVERSE"):
            return
        agent = _to_clean_str(agent_val)
        if not agent or agent.upper() == "NA":
            return
        casper = _to_clean_str(casper_val) or "NA"
        src_dc = _to_clean_str(source_dc_val) or "NA"
        dc = _to_clean_str(dc_val) or src_dc
        cat3 = " ".join(_to_clean_str(cat3_val).split())

        key = (casper, agent, src_dc, dc)
        entry = agg.get(key)
        if entry is None:
            entry = {
                "report_date": iso_date,
                "casper_fhr_id": casper,
                "agent_name": agent,
                "source_dc": src_dc,
                "dc": dc,
                "forward_task": 0,
                "reverse_task": 0,
                "total_task": 0,
                "cat3_counts": {},
            }
            agg[key] = entry

        if leg == "FORWARD":
            entry["forward_task"] += 1
        else:
            entry["reverse_task"] += 1
        entry["total_task"] += 1
        if cat3:
            cdict = entry["cat3_counts"]
            cdict[cat3] = cdict.get(cat3, 0) + 1

    def persist_agent_tasks_for_date(
        self,
        report_date_iso: Any,
        records: Sequence[Dict[str, Any]],
    ) -> int:
        """Replace one day's aggregated agent task & cat3 counts in `e2e_agent_tasks` (60d retention)."""
        self._require_configured()
        iso_date = normalize_iso_date(report_date_iso)
        if not iso_date:
            raise ValueError(f"Invalid report_date_iso: {report_date_iso!r}")
        if not self._supports_agent_tasks_table():
            log.warning(
                "e2e_agent_tasks table not found in Supabase; run supabase_schema.sql to preserve 60-day agent counts."
            )
            return 0
        self._delete_where("e2e_agent_tasks", [("report_date", f"eq.{iso_date}")])
        if not records:
            return 0
        return self._post_chunks(
            "e2e_agent_tasks",
            records,
            conflict_cols="report_date,casper_fhr_id,agent_name,source_dc,dc",
        )

    def sync_agent_tasks_from_raw(
        self,
        dates_iso: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """Rebuild `e2e_agent_tasks` (60-day table) from matched rows in `e2e_raw_data`
        (FORWARD and REVERSE only; DELAYED_DELIVERY is excluded from EI/task counts)."""
        self._require_configured()
        if not self._supports_agent_tasks_table():
            return {
                "success": False,
                "reason": "e2e_agent_tasks table does not exist yet (run supabase_schema.sql first).",
                "synced_dates": {},
            }

        target_dates: List[str] = []
        if dates_iso is not None:
            target_dates = sorted(
                {d for d in (normalize_iso_date(x) for x in dates_iso) if d},
                reverse=True,
            )
        else:
            latest_r = self._request(
                "GET",
                "/rest/v1/e2e_raw_data",
                params={"select": "report_date", "order": "report_date.desc", "limit": "1"},
                context="sync_agent_tasks_max_date",
            )
            latest_rows = (latest_r.json() or []) if latest_r.status_code == 200 else []
            if latest_rows:
                anchor = date.fromisoformat(normalize_iso_date(latest_rows[0]["report_date"]))
                target_dates = [(anchor - timedelta(days=i)).isoformat() for i in range(RAW_RETENTION_DAYS)]

        synced: Dict[str, int] = {}
        total_rows = 0
        for dt in target_dates:
            raw_rows: List[Dict[str, Any]] = []
            offset = 0
            while True:
                r = self._request(
                    "GET",
                    "/rest/v1/e2e_raw_data",
                    params=[
                        ("select", "leg_flag,agent_name,casper_fhr_id,source_dc,dexter,category_3"),
                        ("report_date", f"eq.{dt}"),
                        ("leg_flag", "in.(FORWARD,REVERSE)"),
                        ("agent_name", "neq.NA"),
                        ("agent_name", "not.is.null"),
                        ("order", "id.asc"),
                        ("limit", "1000"),
                        ("offset", str(offset)),
                    ],
                    context="sync_agent_tasks_fetch_raw",
                )
                if r.status_code != 200:
                    raise RuntimeError(f"sync_agent_tasks_fetch_raw HTTP {r.status_code}: {r.text[:250]}")
                batch = r.json() or []
                if not batch:
                    break
                raw_rows.extend(batch)
                if len(batch) < 1000:
                    break
                offset += 1000

            agg: Dict[Tuple[str, str, str, str], Dict[str, Any]] = {}
            for row in raw_rows:
                self._accumulate_agent_task_row(
                    agg,
                    dt,
                    row.get("leg_flag"),
                    row.get("agent_name"),
                    row.get("casper_fhr_id"),
                    row.get("source_dc"),
                    row.get("dexter"),
                    row.get("category_3"),
                )
            recs = sorted(
                agg.values(),
                key=lambda x: (-x["total_task"], x["source_dc"], x["dc"], x["agent_name"], x["casper_fhr_id"]),
            )
            written = self.persist_agent_tasks_for_date(dt, recs)
            synced[dt] = written
            total_rows += written

        self.clear_analytics_cache()
        return {"success": True, "total_rows": total_rows, "synced_dates": synced}

    def query_agent_tasks(
        self,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        order: str = "report_date.desc,total_task.desc,id.desc",
        limit: int = 5000,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Query the 60-day `e2e_agent_tasks` rollup table."""
        return self.query_rows(
            "e2e_agent_tasks",
            start_date=start_date,
            end_date=end_date,
            filters=filters,
            order=order,
            limit=limit,
            offset=offset,
        )

    def _persist_raw_data(self, df: pd.DataFrame, iso_date: str) -> int:
        # Forced re-run safety: clear prior rows for report_date before inserting.
        self._delete_where("e2e_raw_data", [("report_date", f"eq.{iso_date}")])

        cmap = _build_col_index_map(df.columns)
        idx_cat3 = _find_col_idx(cmap, "category_3")
        idx_tdate = _find_col_idx(cmap, "t_created_date")
        idx_leg = _find_col_idx(cmap, "leg_flag")
        idx_rev_trk = _find_col_idx(cmap, "rev_tracking_no")
        idx_fwd_trk = _find_col_idx(cmap, "fwd_tracking_no")
        idx_status = _find_col_idx(cmap, "status_status")
        idx_src_dc = _find_col_idx(cmap, "Source_DC", "source_dc")
        idx_reg = _find_col_idx(cmap, "Region", "region")
        idx_city = _find_col_idx(cmap, "City", "city")
        idx_al = _find_col_idx(cmap, "AL", "al")
        idx_cl = _find_col_idx(cmap, "CL", "cl")
        idx_final_trk = _find_col_idx(cmap, "Final_Tracking_No", "final_tracking_no")
        idx_dex = _find_col_idx(cmap, "Dexter", "dexter")
        idx_agent_name = _find_col_idx(cmap, "Agent_Name", "agent_name", "AgentName")
        idx_casper = _find_col_idx(cmap, "Casper_FHR_ID", "casper_fhr_id", "CasperFHRID")

        include_agent_cols = (
            (idx_agent_name is not None or idx_casper is not None)
            and self._raw_supports_agent_cols()
        )
        if (idx_agent_name is not None or idx_casper is not None) and not include_agent_cols:
            log.warning(
                "e2e_raw_data in Supabase does not yet have agent_name/casper_fhr_id columns; "
                "run supabase_schema.sql ALTER TABLE migration to persist them."
            )

        now_iso = datetime.now(timezone.utc).isoformat()
        hierarchy: Dict[str, Dict[str, Any]] = {}
        agent_agg: Dict[Tuple[str, str, str, str], Dict[str, Any]] = {}

        def _raw_iter() -> Iterable[Dict[str, Any]]:
            for row in df.itertuples(index=False, name=None):
                src_dc = _to_clean_str(_row_val(row, idx_src_dc))
                reg_v = _to_clean_str(_row_val(row, idx_reg))
                city_v = _to_clean_str(_row_val(row, idx_city))
                al_v = _to_clean_str(_row_val(row, idx_al))
                cl_v = _to_clean_str(_row_val(row, idx_cl))

                if src_dc:
                    existing = hierarchy.get(src_dc)
                    if existing is None:
                        hierarchy[src_dc] = {
                            "source_dc": src_dc,
                            "region": reg_v,
                            "city": city_v,
                            "al": al_v,
                            "cl": cl_v,
                            "updated_at": now_iso,
                        }
                    else:
                        for k, v in (
                            ("region", reg_v),
                            ("city", city_v),
                            ("al", al_v),
                            ("cl", cl_v),
                        ):
                            if not existing[k] and v:
                                existing[k] = v

                cat3_v = _to_clean_str(_row_val(row, idx_cat3))
                leg_v = _to_clean_str(_row_val(row, idx_leg))
                dex_v = _to_clean_str(_row_val(row, idx_dex))
                raw_tdate = _row_val(row, idx_tdate)
                norm_tdate = normalize_iso_date(raw_tdate) or _to_clean_str(raw_tdate)
                rec: Dict[str, Any] = {
                    "report_date": iso_date,
                    "category_3": cat3_v,
                    "t_created_date": norm_tdate,
                    "leg_flag": leg_v,
                    "rev_tracking_no": _to_clean_str(_row_val(row, idx_rev_trk)),
                    "fwd_tracking_no": _to_clean_str(_row_val(row, idx_fwd_trk)),
                    "status_status": _to_clean_str(_row_val(row, idx_status)),
                    "source_dc": src_dc,
                    "region": reg_v,
                    "city": city_v,
                    "al": al_v,
                    "cl": cl_v,
                    "final_tracking_no": _to_clean_str(_row_val(row, idx_final_trk)),
                    "dexter": dex_v,
                }
                if include_agent_cols:
                    ag_v = _to_clean_str(_row_val(row, idx_agent_name)) if idx_agent_name is not None else None
                    fhr_v = _normalize_casper_id(_row_val(row, idx_casper)) if idx_casper is not None else ""
                    rec["agent_name"] = ag_v or "NA"
                    rec["casper_fhr_id"] = fhr_v or "NA"
                    self._accumulate_agent_task_row(
                        agent_agg, iso_date, leg_v, rec["agent_name"], rec["casper_fhr_id"], src_dc, dex_v, cat3_v
                    )
                yield rec

        inserted = self._post_chunks("e2e_raw_data", _raw_iter(), conflict_cols=None)
        if hierarchy:
            self._post_chunks("dc_hierarchy", hierarchy.values(), conflict_cols="source_dc")
        agent_task_rows = 0
        if include_agent_cols:
            agent_task_rows = self.persist_agent_tasks_for_date(iso_date, list(agent_agg.values()))
        log.info(
            "Persisted e2e_raw_data (%d rows) and e2e_agent_tasks (%d rows) for %s.",
            inserted,
            agent_task_rows,
            iso_date,
        )
        gc.collect()
        return inserted

    def backfill_raw_agents(
        self,
        snapshot_store: Any,
        *,
        days: int = 7,
        snapshot_dates: Optional[Sequence[str]] = None,
        overwrite: bool = False,
        mark_older_na: bool = True,
    ) -> Dict[str, Any]:
        """
        Backfill `agent_name` and `casper_fhr_id` on existing `e2e_raw_data` rows
        for the latest `days` (anchored to max report_date in `e2e_raw_data`),
        and mark older rows (< cutoff) + unmatched rows with `'NA'`.
        """
        self._require_configured()
        if not self._raw_supports_agent_cols():
            return {
                "success": False,
                "reason": "e2e_raw_data missing agent_name/casper_fhr_id columns (run ALTER TABLE first).",
                "updated_rows": 0,
            }

        # Anchor window to newest ingested date in e2e_raw_data so historical runs behave accurately.
        latest_r = self._request(
            "GET",
            "/rest/v1/e2e_raw_data",
            params={"select": "report_date", "order": "report_date.desc", "limit": "1"},
            context="backfill_max_date",
        )
        latest_rows = (latest_r.json() or []) if latest_r.status_code == 200 else []
        anchor_iso = normalize_iso_date(latest_rows[0]["report_date"]) if latest_rows else datetime.now(_IST_TZ).date().isoformat()
        cutoff_iso = (date.fromisoformat(anchor_iso) - timedelta(days=max(1, int(days)) - 1)).isoformat()

        older_marked_na = 0
        if mark_older_na:
            pr_old = self._request(
                "PATCH",
                "/rest/v1/e2e_raw_data",
                params=[
                    ("report_date", f"lt.{cutoff_iso}"),
                    ("or", "(agent_name.is.null,agent_name.eq.)"),
                ],
                json_body={"agent_name": "NA", "casper_fhr_id": "NA"},
                extra_headers={"Prefer": "return=representation"},
                context="backfill_mark_older_na",
            )
            if pr_old.status_code in (200, 204):
                try:
                    older_marked_na = len(pr_old.json() or [])
                except Exception:
                    older_marked_na = 0

        if snapshot_dates is None:
            # Only unknown/unmatched legs stay 'NA'; FORWARD, REVERSE, and DELAYED_DELIVERY are all matched.
            self._request(
                "PATCH",
                "/rest/v1/e2e_raw_data",
                params=[
                    ("report_date", f"gte.{cutoff_iso}"),
                    ("leg_flag", "not.in.(FORWARD,REVERSE,DELAYED_DELIVERY)"),
                    ("or", "(agent_name.is.null,agent_name.neq.NA)"),
                ],
                json_body={"agent_name": "NA", "casper_fhr_id": "NA"},
                extra_headers={"Prefer": "return=minimal"},
                context="backfill_mark_non_matchable_na",
            )

        rows: List[Dict[str, Any]] = []
        offset = 0
        page_size = 1000
        while True:
            params: List[Tuple[str, str]] = [
                ("select", "id,report_date,final_tracking_no,leg_flag,agent_name"),
                ("report_date", f"gte.{cutoff_iso}"),
                ("leg_flag", "in.(FORWARD,REVERSE,DELAYED_DELIVERY)"),
                ("order", "id.asc"),
                ("limit", str(page_size)),
                ("offset", str(offset)),
            ]
            if not overwrite:
                params.append(("or", "(agent_name.is.null,agent_name.eq.,agent_name.eq.NA)"))
            r = self._request("GET", "/rest/v1/e2e_raw_data", params=params, context="backfill_fetch_raw")
            if r.status_code != 200:
                raise RuntimeError(f"backfill_fetch_raw HTTP {r.status_code}: {r.text[:250]}")
            batch = r.json() or []
            if not batch:
                break
            rows.extend(batch)
            if len(batch) < page_size:
                break
            offset += page_size

        if not rows:
            return {
                "success": True,
                "anchor_date": anchor_iso,
                "cutoff_date": cutoff_iso,
                "older_marked_na": older_marked_na,
                "scanned_rows": 0,
                "matched_rows": 0,
                "updated_rows": 0,
            }

        def _is_matchable_leg(val: Any) -> bool:
            return str(val or "").strip().upper() in (
                "FORWARD",
                "REVERSE",
                "DELAYED_DELIVERY",
                "DELAYED DELIVERY",
            )

        trk_set: List[str] = []
        seen = set()
        for row in rows:
            if not _is_matchable_leg(row.get("leg_flag")):
                continue
            v = (row.get("final_tracking_no") or "").strip()
            if v and v not in seen:
                seen.add(v)
                trk_set.append(v)

        agent_map = snapshot_store.match_tracking_ids(trk_set, only_dates=snapshot_dates) if trk_set else {}

        grouped_ids: Dict[Tuple[str, str], List[int]] = {}
        matched_rows = 0
        for row in rows:
            if row.get("id") is None:
                continue
            if not _is_matchable_leg(row.get("leg_flag")):
                cur_agent = (row.get("agent_name") or "").strip()
                if cur_agent != "NA":
                    grouped_ids.setdefault(("NA", "NA"), []).append(int(row["id"]))
                continue
            v = (row.get("final_tracking_no") or "").strip()
            hit = agent_map.get(v) if v else None
            if hit:
                matched_rows += 1
                key_pair = (hit[0] or "NA", hit[1] or "NA")
                grouped_ids.setdefault(key_pair, []).append(int(row["id"]))
            elif snapshot_dates is None:
                # Only mark unmatched rows as "NA" on full window pass (not single-snapshot incremental pass)
                cur_agent = (row.get("agent_name") or "").strip()
                if cur_agent != "NA":
                    grouped_ids.setdefault(("NA", "NA"), []).append(int(row["id"]))

        updated_rows = 0
        for (agent_v, fhr_v), id_list in grouped_ids.items():
            for i in range(0, len(id_list), 200):
                id_chunk = id_list[i : i + 200]
                id_filter = "in.(" + ",".join(str(x) for x in id_chunk) + ")"
                pr = self._request(
                    "PATCH",
                    "/rest/v1/e2e_raw_data",
                    params=[("id", id_filter)],
                    json_body={"agent_name": agent_v, "casper_fhr_id": fhr_v},
                    extra_headers={"Prefer": "return=minimal"},
                    context="backfill_patch_raw_agents",
                )
                if pr.status_code not in (200, 204):
                    log.warning("backfill PATCH HTTP %s: %s", pr.status_code, pr.text[:200])
                else:
                    updated_rows += len(id_chunk)

        if updated_rows > 0 and self._supports_agent_tasks_table():
            touched_dates = sorted(
                {d for d in (normalize_iso_date(r.get("report_date")) for r in rows) if d}
            )
            if touched_dates:
                self.sync_agent_tasks_from_raw(touched_dates)

        self.clear_analytics_cache()
        return {
            "success": True,
            "anchor_date": anchor_iso,
            "cutoff_date": cutoff_iso,
            "older_marked_na": older_marked_na,
            "scanned_rows": len(rows),
            "matched_rows": matched_rows,
            "updated_rows": updated_rows,
        }

    def record_ingest_run(
        self,
        report_date_iso: Any,
        counts: Optional[Dict[str, Any]] = None,
        gsheet_url: Optional[str] = None,
        status: str = "done",
    ) -> Dict[str, Any]:
        """Upsert an ingestion run summary row into `e2e_ingest_runs`."""
        self._require_configured()
        iso_date = normalize_iso_date(report_date_iso)
        if not iso_date:
            raise ValueError(f"Invalid report_date_iso: {report_date_iso!r}")

        counts = counts or {}

        def _pick_count(*keys: str) -> Optional[int]:
            for k in keys:
                if k in counts and counts[k] is not None:
                    return _to_clean_int(counts[k])
            return None

        payload = {
            "report_date": iso_date,
            "status": status,
            "dc_view_rows": _pick_count("dc_view_rows", "dc_view", "d1_dc_view"),
            "agent_view_rows": _pick_count("agent_view_rows", "agent_view", "d1_agent_view"),
            "dexter_view_rows": _pick_count("dexter_view_rows", "dexter_view", "d1_dexter_view"),
            "task_per_1k_rows": _pick_count("task_per_1k_rows", "task_per_1k", "e2e_task_per_1k"),
            "dexter_task_per_1k_rows": _pick_count(
                "dexter_task_per_1k_rows", "dexter_task_per_1k", "e2e_dexter_task_per_1k"
            ),
            "dexter_cat3_rows": _pick_count(
                "dexter_cat3_rows", "dexter_category_3", "e2e_dexter_category_3", "dexter_cat3"
            ),
            "raw_data_rows": _pick_count("raw_data_rows", "raw_data", "e2e_raw_data"),
            "gsheet_url": _to_clean_str(gsheet_url),
        }
        self._post_chunks("e2e_ingest_runs", [payload], conflict_cols="report_date")
        self.clear_analytics_cache()
        return payload

    def prune_expired_data(self, reference_date_iso: Any = None) -> Dict[str, Any]:
        """
        Delete records older than configured retention windows:
        - e2e_raw_data: strictly before the current Sun–Sat week's Sunday
          (report_date < current_week_sunday)
        - d1_agent_view: AGENT_RETENTION_DAYS (default 30d)
        - summary tables + e2e_agent_tasks + e2e_ingest_runs: SUMMARY_RETENTION_DAYS (default 60d)
        - agent_actions: NEVER pruned (permanent audit log)
        """
        self._require_configured()
        if reference_date_iso is not None:
            ref_iso = normalize_iso_date(reference_date_iso)
            if not ref_iso:
                raise ValueError(f"Invalid reference_date_iso: {reference_date_iso!r}")
            ref_date = date.fromisoformat(ref_iso)
        else:
            ref_date = datetime.now(_IST_TZ).date()

        _, _, _, current_week_sunday, _ = self._sun_sat_week_info(ref_date)
        raw_cutoff = current_week_sunday.isoformat()
        agent_cutoff = (ref_date - timedelta(days=AGENT_RETENTION_DAYS)).isoformat()
        summary_cutoff = (ref_date - timedelta(days=SUMMARY_RETENTION_DAYS)).isoformat()

        deleted: Dict[str, Optional[int]] = {}
        deleted["e2e_raw_data"] = self._delete_where(
            "e2e_raw_data", [("report_date", f"lt.{raw_cutoff}")]
        )
        deleted["d1_agent_view"] = self._delete_where(
            "d1_agent_view", [("report_date", f"lt.{agent_cutoff}")]
        )
        for tbl in _SUMMARY_RETENTION_TABLES:
            deleted[tbl] = self._delete_where(tbl, [("report_date", f"lt.{summary_cutoff}")])
        deleted["fake_activations_audit"] = self._delete_where(
            "fake_activations_audit", [("snapshot_date", f"lt.{summary_cutoff}")]
        )
        self.clear_analytics_cache()

        return {
            "reference_date": ref_date.isoformat(),
            "cutoffs": {
                "raw": raw_cutoff,
                "agent": agent_cutoff,
                "summary": summary_cutoff,
            },
            "deleted": deleted,
        }

    # ------------------------------------------------------------------
    # Query & Recovery Methods
    # ------------------------------------------------------------------

    def list_ingested_dates(self, limit: int = 60) -> List[Dict[str, Any]]:
        """Return recent ingestion run rows ordered by report_date descending."""
        if not self.is_configured():
            return []
        safe_limit = max(1, int(limit))
        cache_key = ("list_ingested_dates", safe_limit)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached
        rows = self._paginated_get(
            "e2e_ingest_runs",
            params=[("select", "*")],
            order="report_date.desc",
            limit=safe_limit,
            offset=0,
        )
        return self._cache_set(cache_key, rows, ttl=min(1800.0, self._analytics_cache_ttl))

    def _paginated_get_with_total(
        self,
        db_table: str,
        params: List[Tuple[str, str]],
        order: Optional[str] = None,
        limit: int = 5000,
        offset: int = 0,
        extra_headers: Optional[Dict[str, str]] = None,
        include_total: bool = True,
    ) -> Tuple[List[Dict[str, Any]], Optional[int]]:
        """Fetch rows from PostgREST across pages up to `limit`, using parallel workers after page 0."""
        target_limit = max(0, int(limit))
        if target_limit == 0:
            return [], None

        start_offset = max(0, int(offset))

        def _fetch_page(
            page_offset: int,
            page_limit: int,
            headers_override: Optional[Dict[str, str]],
        ) -> Tuple[List[Dict[str, Any]], Optional[int]]:
            req_params = list(params)
            if order:
                req_params.append(("order", order))
            req_params.append(("limit", str(page_limit)))
            req_params.append(("offset", str(page_offset)))

            resp = self._request(
                "GET",
                f"/rest/v1/{db_table}",
                params=req_params,
                extra_headers=headers_override,
                context=f"query {db_table}",
            )
            page_total = self._parse_content_range_total(resp)
            batch = resp.json()
            if not isinstance(batch, list):
                return [], page_total
            return batch, page_total

        first_headers = dict(extra_headers) if extra_headers else {}
        if include_total:
            prefer_val = first_headers.get("Prefer", "")
            if "count=" not in prefer_val:
                first_headers["Prefer"] = f"{prefer_val},count=exact" if prefer_val else "count=exact"

        first_limit = min(_PAGE_SIZE, target_limit)
        first_batch, exact_total = _fetch_page(start_offset, first_limit, first_headers or None)
        if not first_batch or len(first_batch) < first_limit or len(first_batch) >= target_limit:
            return first_batch[:target_limit], exact_total

        results: List[Dict[str, Any]] = list(first_batch)
        next_offset = start_offset + len(first_batch)
        remaining = target_limit - len(results)

        if exact_total is not None:
            available_after = max(0, exact_total - next_offset)
            remaining_to_fetch = min(remaining, available_after)
            if remaining_to_fetch <= 0:
                return results, exact_total

            page_specs: List[Tuple[int, int]] = []
            pos = next_offset
            rem = remaining_to_fetch
            while rem > 0:
                pl = min(_PAGE_SIZE, rem)
                page_specs.append((pos, pl))
                pos += pl
                rem -= pl

            if len(page_specs) == 1:
                batch, _ = _fetch_page(page_specs[0][0], page_specs[0][1], extra_headers)
                if batch:
                    results.extend(batch[:remaining])
            else:
                with ThreadPoolExecutor(
                    max_workers=min(_PAGINATED_MAX_WORKERS, len(page_specs))
                ) as executor:
                    futures = [
                        executor.submit(_fetch_page, off, pl, extra_headers)
                        for off, pl in page_specs
                    ]
                    for (_, pl), fut in zip(page_specs, futures):
                        batch, _ = fut.result()
                        if not batch:
                            break
                        results.extend(batch)
                        if len(batch) < pl:
                            break
            return results[:target_limit], exact_total

        # Fallback when Content-Range total is unavailable: fetch in parallel waves
        while remaining > 0:
            wave_specs: List[Tuple[int, int]] = []
            pos = next_offset
            rem = remaining
            while rem > 0 and len(wave_specs) < _PAGINATED_MAX_WORKERS:
                pl = min(_PAGE_SIZE, rem)
                wave_specs.append((pos, pl))
                pos += pl
                rem -= pl
            if not wave_specs:
                break

            if len(wave_specs) == 1:
                wave_batches = [_fetch_page(wave_specs[0][0], wave_specs[0][1], extra_headers)[0]]
            else:
                with ThreadPoolExecutor(
                    max_workers=min(_PAGINATED_MAX_WORKERS, len(wave_specs))
                ) as executor:
                    futures = [
                        executor.submit(_fetch_page, off, pl, extra_headers)
                        for off, pl in wave_specs
                    ]
                    wave_batches = [fut.result()[0] for fut in futures]

            done = False
            for (off, pl), batch in zip(wave_specs, wave_batches):
                if not batch:
                    done = True
                    break
                results.extend(batch)
                next_offset = off + len(batch)
                remaining = target_limit - len(results)
                if len(batch) < pl or remaining <= 0:
                    done = True
                    break
            if done:
                break

        return results[:target_limit], exact_total

    def _paginated_get(
        self,
        db_table: str,
        params: List[Tuple[str, str]],
        order: Optional[str] = None,
        limit: int = 5000,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Fetch rows from PostgREST across multiple pages up to `limit` (skips slow COUNT(*))."""
        rows, _ = self._paginated_get_with_total(
            db_table,
            params=params,
            order=order,
            limit=limit,
            offset=offset,
            include_total=False,
        )
        return rows

    def _build_query_params(
        self,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        select_cols: str = "*",
    ) -> List[Tuple[str, str]]:
        params: List[Tuple[str, str]] = [("select", select_cols)]
        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        if s_iso:
            params.append(("report_date", f"gte.{s_iso}"))
        if e_iso:
            params.append(("report_date", f"lte.{e_iso}"))

        if filters:
            for col, val in filters.items():
                if val is None or val == "":
                    continue
                if isinstance(val, (list, tuple, set)):
                    clean_items = [str(v).strip() for v in val if v is not None and str(v).strip()]
                    if clean_items:
                        params.append((col, f"in.({','.join(clean_items)})"))
                else:
                    val_str = str(val).strip()
                    if any(val_str.startswith(op) for op in _POSTGREST_OPS):
                        params.append((col, val_str))
                    else:
                        params.append((col, f"eq.{val_str}"))
        return params

    def query_rows(
        self,
        table: str,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        order: Optional[str] = None,
        limit: int = 5000,
        offset: int = 0,
    ) -> List[Dict[str, Any]]:
        """Query rows from a Supabase table with date range, filters, ordering, and pagination."""
        if not self.is_configured():
            return []
        try:
            db_table, _ = _resolve_table_spec(table)
        except ValueError:
            db_table = table.strip()

        params = self._build_query_params(start_date=start_date, end_date=end_date, filters=filters)
        return self._paginated_get(
            db_table,
            params=params,
            order=order,
            limit=limit,
            offset=offset,
        )

    _RAW_SORT_ORDERS: Dict[str, str] = {
        "report_date": "report_date.desc,id.desc",
    }

    @staticmethod
    def _append_or_ilike_param(
        params: List[Tuple[str, str]],
        term: Optional[str],
        columns: Tuple[str, ...],
    ) -> None:
        if not term:
            return
        clean = re.sub(r"[,()]", "", str(term).strip())
        if clean:
            clauses = ",".join(f"{col}.ilike.*{clean}*" for col in columns)
            params.append(("or", f"({clauses})"))

    @staticmethod
    def _escape_ilike_literal(val: str) -> str:
        return (
            val.replace("\\", "\\\\")
            .replace("%", "\\%")
            .replace("_", "\\_")
            .replace("*", "%")
        )

    @classmethod
    def _format_or_ilike_exact(cls, col: str, values: Sequence[str]) -> str:
        clauses: List[str] = []
        for val in values:
            escaped = cls._escape_ilike_literal(val)
            if re.search(r'[,\s()"\\]', escaped):
                quoted = escaped.replace("\\", "\\\\").replace('"', '\\"')
                clauses.append(f'{col}.ilike."{quoted}"')
            else:
                clauses.append(f"{col}.ilike.{escaped}")
        return f"({','.join(clauses)})"

    def _execute_raw_search(
        self,
        start_date: Any = None,
        end_date: Any = None,
        tracking_no: Optional[str] = None,
        filters: Optional[Dict[str, Any]] = None,
        limit: int = 200,
        offset: int = 0,
        exclude_delayed: bool = False,
        q: Optional[str] = None,
        sort_by: Optional[str] = None,
        include_total: bool = False,
    ) -> Tuple[List[Dict[str, Any]], int]:
        if not self.is_configured():
            return [], 0

        clean_filters = self._clean_filters_dict(filters)
        al_allowed_cf = self._parse_filter_values_cf(clean_filters.pop("al", None))
        cl_allowed_cf = self._parse_filter_values_cf(clean_filters.pop("cl", None))

        db_filters = dict(clean_filters)
        leg_filter_val = _to_clean_str(db_filters.get("leg_flag")) or ""
        leg_filter_up = leg_filter_val.upper()
        if leg_filter_up == "FORWARD":
            db_filters["leg_flag"] = "eq.FORWARD"
        elif leg_filter_up in ("DELAYED_DELIVERY", "DELAYED DELIVERY"):
            db_filters["leg_flag"] = "eq.DELAYED_DELIVERY"
        if exclude_delayed and "leg_flag" not in db_filters:
            db_filters["leg_flag"] = "neq.DELAYED_DELIVERY"

        if "source_dc" in db_filters:
            raw_src = db_filters["source_dc"]
            src_vals: Optional[List[str]] = None
            if isinstance(raw_src, (list, tuple, set)):
                src_vals = [str(v).strip() for v in raw_src if v is not None and str(v).strip()]
            else:
                src_str = str(raw_src).strip()
                if src_str.startswith("in.(") and src_str.endswith(")"):
                    src_vals = sorted(self._parse_filter_values(src_str) or set())
                elif src_str.startswith("eq.") or not any(
                    src_str.startswith(op) for op in _POSTGREST_OPS
                ):
                    val = src_str[3:].strip() if src_str.startswith("eq.") else src_str
                    if val:
                        src_vals = [val]
            if src_vals:
                expanded_src = _expand_dc_aliases(src_vals)
                if len(expanded_src) > len(src_vals):
                    db_filters["source_dc"] = self._format_in_filter(sorted(expanded_src))

        # Case-insensitive matching for category_3 when eq./in./bare value(s) are passed
        cat3_allowed_cf: Optional[Set[str]] = None
        extra_or_clauses: List[str] = []
        if "category_3" in db_filters:
            raw_cat3 = db_filters["category_3"]
            if isinstance(raw_cat3, (list, tuple, set)):
                vals = [str(v).strip() for v in raw_cat3 if v is not None and str(v).strip()]
                db_filters.pop("category_3", None)
                if vals:
                    cat3_allowed_cf = {v.casefold() for v in vals}
                    if len(vals) == 1:
                        db_filters["category_3"] = f"ilike.{self._escape_ilike_literal(vals[0])}"
                    else:
                        extra_or_clauses.append(self._format_or_ilike_exact("category_3", vals))
            else:
                cat3_str = str(raw_cat3).strip()
                if cat3_str.startswith("in.(") and cat3_str.endswith(")"):
                    vals_set = self._parse_filter_values(cat3_str)
                    db_filters.pop("category_3", None)
                    if vals_set:
                        sorted_vals = sorted(vals_set)
                        cat3_allowed_cf = {v.casefold() for v in sorted_vals}
                        if len(sorted_vals) == 1:
                            db_filters["category_3"] = (
                                f"ilike.{self._escape_ilike_literal(sorted_vals[0])}"
                            )
                        else:
                            extra_or_clauses.append(
                                self._format_or_ilike_exact("category_3", sorted_vals)
                            )
                elif cat3_str.startswith("eq.") or not any(
                    cat3_str.startswith(op) for op in _POSTGREST_OPS
                ):
                    val = cat3_str[3:].strip() if cat3_str.startswith("eq.") else cat3_str
                    if val:
                        cat3_allowed_cf = {val.casefold()}
                        db_filters["category_3"] = f"ilike.{self._escape_ilike_literal(val)}"
                    else:
                        db_filters.pop("category_3", None)

        # Case-insensitive exact matching for agent_name when eq./in./bare value(s) are passed
        if "agent_name" in db_filters:
            raw_agent = db_filters["agent_name"]
            if isinstance(raw_agent, (list, tuple, set)):
                vals = [str(v).strip() for v in raw_agent if v is not None and str(v).strip()]
                db_filters.pop("agent_name", None)
                if vals:
                    if len(vals) == 1:
                        db_filters["agent_name"] = f"ilike.{self._escape_ilike_literal(vals[0])}"
                    else:
                        extra_or_clauses.append(self._format_or_ilike_exact("agent_name", vals))
            else:
                agent_str = str(raw_agent).strip()
                if agent_str.startswith("in.(") and agent_str.endswith(")"):
                    vals_set = self._parse_filter_values(agent_str)
                    db_filters.pop("agent_name", None)
                    if vals_set:
                        sorted_vals = sorted(vals_set)
                        if len(sorted_vals) == 1:
                            db_filters["agent_name"] = (
                                f"ilike.{self._escape_ilike_literal(sorted_vals[0])}"
                            )
                        else:
                            extra_or_clauses.append(
                                self._format_or_ilike_exact("agent_name", sorted_vals)
                            )
                elif agent_str.startswith("eq.") or not any(
                    agent_str.startswith(op) for op in _POSTGREST_OPS
                ):
                    val = agent_str[3:].strip() if agent_str.startswith("eq.") else agent_str
                    if val:
                        db_filters["agent_name"] = f"ilike.{self._escape_ilike_literal(val)}"
                    else:
                        db_filters.pop("agent_name", None)

        needs_al_cl_filter = al_allowed_cf is not None or cl_allowed_cf is not None
        by_dexter: Dict[str, Tuple[str, str]] = {}
        by_source_dc: Dict[str, Tuple[str, str]] = {}

        if needs_al_cl_filter:
            by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
            wants_unassigned = (
                (al_allowed_cf is not None and "unassigned" in al_allowed_cf)
                or (cl_allowed_cf is not None and "unassigned" in cl_allowed_cf)
            )

            def _pair_matches_al_cl(pair: Tuple[str, str]) -> bool:
                p_al, p_cl = pair[0].casefold(), pair[1].casefold()
                if al_allowed_cf is not None and p_al not in al_allowed_cf:
                    return False
                if cl_allowed_cf is not None and p_cl not in cl_allowed_cf:
                    return False
                return True

            if not wants_unassigned and "source_dc" not in db_filters and "dexter" not in db_filters:
                dex_orig_map, src_orig_map, dex_to_src_orig = self._get_dc_mapping_code_maps()
                matched_dexters: Set[str] = set()
                matched_source_dcs: Set[str] = set()
                missing_src_for_dex = False

                for dex_k, pair in by_dexter.items():
                    if _pair_matches_al_cl(pair):
                        matched_dexters.add(dex_orig_map.get(dex_k, dex_k.upper()))
                        src_v = dex_to_src_orig.get(dex_k)
                        if src_v:
                            matched_source_dcs.add(src_v)
                        else:
                            missing_src_for_dex = True

                for src_k, pair in by_source_dc.items():
                    if _pair_matches_al_cl(pair):
                        matched_source_dcs.add(src_orig_map.get(src_k, src_k.upper()))

                if not matched_dexters and not matched_source_dcs:
                    return [], 0

                if not missing_src_for_dex and matched_source_dcs:
                    expanded_source_dcs = _expand_dc_aliases(matched_source_dcs)
                    if 0 < len(expanded_source_dcs) <= 150:
                        db_filters["source_dc"] = self._format_in_filter(sorted(expanded_source_dcs))
                    elif 0 < len(matched_source_dcs) <= 150:
                        db_filters["source_dc"] = self._format_in_filter(sorted(matched_source_dcs))
                elif 0 < len(matched_dexters) <= 150 and not matched_source_dcs:
                    db_filters["dexter"] = self._format_in_filter(sorted(matched_dexters))

        raw_select_cols = (
            "id,report_date,final_tracking_no,fwd_tracking_no,rev_tracking_no,"
            "category_3,leg_flag,t_created_date,status_status,"
            "region,city,al,cl,source_dc,dexter,agent_name,casper_fhr_id"
        )
        params = self._build_query_params(
            start_date=start_date,
            end_date=end_date,
            filters=db_filters or None,
            select_cols=raw_select_cols,
        )
        for or_clause in extra_or_clauses:
            params.append(("or", or_clause))
        self._append_or_ilike_param(
            params,
            tracking_no,
            ("final_tracking_no", "fwd_tracking_no", "rev_tracking_no"),
        )
        self._append_or_ilike_param(
            params,
            q,
            (
                "final_tracking_no",
                "fwd_tracking_no",
                "rev_tracking_no",
                "category_3",
                "dexter",
                "source_dc",
                "city",
                "agent_name",
                "casper_fhr_id",
            ),
        )

        sort_key = (_to_clean_str(sort_by) or "report_date").lower()
        order_clause = self._RAW_SORT_ORDERS.get(sort_key, "report_date.desc,id.desc")

        fetch_limit = max(limit + offset, _RAW_AL_CL_SCAN_CAP) if needs_al_cl_filter else limit
        fetch_offset = 0 if needs_al_cl_filter else offset
        want_total = bool(include_total and not needs_al_cl_filter)
        req_headers = {"Prefer": "count=exact"} if want_total else None

        rows, exact_total = self._paginated_get_with_total(
            "e2e_raw_data",
            params=params,
            order=order_clause,
            limit=fetch_limit,
            offset=fetch_offset,
            extra_headers=req_headers,
            include_total=want_total,
        )
        raw_fetched_len = len(rows)

        if exclude_delayed:
            rows = [
                r
                for r in rows
                if (_to_clean_str(r.get("leg_flag")) or "").upper() != "DELAYED_DELIVERY"
                and not _is_delayed_category3(r.get("category_3"))
            ]
        if leg_filter_up in ("FORWARD", "REVERSE"):
            want_leg = leg_filter_up
            rows = [
                r
                for r in rows
                if _effective_leg(r.get("leg_flag"), r.get("category_3")) == want_leg
            ]

        if cat3_allowed_cf is not None:
            rows = [
                r
                for r in rows
                if (_to_clean_str(r.get("category_3")) or "").casefold() in cat3_allowed_cf
            ]

        if needs_al_cl_filter:
            dexter_to_src = self._get_dc_mapping_code_maps()[2]
            rows = self._enrich_al_cl_rows(rows, by_dexter, by_source_dc, dexter_to_src)
            al_cl_filters = {
                k: v
                for k, v in (("al", al_allowed_cf), ("cl", cl_allowed_cf))
                if v is not None
            }
            for key, allowed in al_cl_filters.items():
                rows = [
                    r for r in rows
                    if (_to_clean_str(r.get(key)) or "").casefold() in allowed
                ]
            return rows[offset : offset + limit], len(rows)

        if include_total:
            dropped = raw_fetched_len - len(rows)
            if exact_total is not None:
                total_count = max(len(rows), exact_total - dropped)
            else:
                total_count = (offset + len(rows)) if rows else 0
        else:
            total_count = len(rows)
        return rows, total_count

    def query_raw_search(
        self,
        start_date: Any = None,
        end_date: Any = None,
        tracking_no: Optional[str] = None,
        filters: Optional[Dict[str, Any]] = None,
        limit: int = 200,
        offset: int = 0,
        exclude_delayed: bool = False,
        q: Optional[str] = None,
        sort_by: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Search `e2e_raw_data` by tracking number, unified keyword `q`, and optional metadata filters."""
        rows, _ = self._execute_raw_search(
            start_date=start_date,
            end_date=end_date,
            tracking_no=tracking_no,
            filters=filters,
            limit=limit,
            offset=offset,
            exclude_delayed=exclude_delayed,
            q=q,
            sort_by=sort_by,
            include_total=False,
        )
        return rows

    def query_raw_search_with_count(
        self,
        start_date: Any = None,
        end_date: Any = None,
        tracking_no: Optional[str] = None,
        filters: Optional[Dict[str, Any]] = None,
        limit: int = 200,
        offset: int = 0,
        exclude_delayed: bool = False,
        q: Optional[str] = None,
        sort_by: Optional[str] = None,
    ) -> Tuple[List[Dict[str, Any]], int]:
        """Search `e2e_raw_data` and return `(rows, total_count)`."""
        return self._execute_raw_search(
            start_date=start_date,
            end_date=end_date,
            tracking_no=tracking_no,
            filters=filters,
            limit=limit,
            offset=offset,
            exclude_delayed=exclude_delayed,
            q=q,
            sort_by=sort_by,
            include_total=True,
        )

    def get_l4d_baseline_from_db(self, days: int = 15) -> Dict[str, Any]:
        """
        Fetch the L4D baseline via `get_l4d_baseline(p_days)` RPC, falling back
        cleanly to PostgREST pagination over `d1_agent_view` if the RPC is unavailable.

        Returns the exact 7-column structure matching `l4d_baseline_generator.py`:
        [casperId, agentName, sourceDC, miniDC, lastActiveDate, prevActiveDate, activeDatesCSV]
        """
        self._require_configured()
        target_days = max(1, int(days or 15))

        try:
            rpc_rows: List[Dict[str, Any]] = []
            offset = 0
            rpc_valid = True
            while True:
                resp = self._request(
                    "POST",
                    "/rest/v1/rpc/get_l4d_baseline",
                    params={"limit": str(_PAGE_SIZE), "offset": str(offset)},
                    json_body={"p_days": target_days},
                    extra_headers={
                        "Range-Unit": "items",
                        "Range": f"{offset}-{offset + _PAGE_SIZE - 1}",
                    },
                    context="rpc get_l4d_baseline",
                )
                chunk = resp.json()
                if not isinstance(chunk, list):
                    rpc_valid = False
                    break
                rpc_rows.extend(chunk)
                if len(chunk) < _PAGE_SIZE:
                    break
                offset += len(chunk)

            if rpc_valid:
                rows: List[List[str]] = []
                dates_processed: Set[str] = set()
                for item in rpc_rows:
                    active_csv = str(item.get("active_dates_csv") or "")
                    for d_str in active_csv.split(","):
                        d_clean = d_str.strip()
                        if d_clean:
                            dates_processed.add(d_clean)
                    rows.append(
                        [
                            str(item.get("casper_id") or ""),
                            str(item.get("agent_name") or ""),
                            str(item.get("source_dc") or ""),
                            str(item.get("mini_dc") or ""),
                            str(item.get("last_active_date") or ""),
                            str(item.get("prev_active_date") or ""),
                            active_csv,
                        ]
                    )
                return {
                    "success": True,
                    "total_agents": len(rows),
                    "dates_processed": sorted(dates_processed, reverse=True),
                    "rows": rows,
                }
        except Exception as exc:
            log.warning(f"RPC get_l4d_baseline failed, falling back to PostgREST query: {exc}")

        return self._compute_l4d_baseline_fallback(target_days)

    def _compute_l4d_baseline_fallback(self, days: int) -> Dict[str, Any]:
        """Paginated PostgREST fallback matching `l4d_baseline_generator.py` semantics."""
        dates_seen: Set[str] = set()
        agents: Dict[str, Dict[str, Any]] = {}
        offset = 0

        while True:
            resp = self._request(
                "GET",
                "/rest/v1/d1_agent_view",
                params=[
                    ("select", "report_date,casper_fhr_id,agent_name,source_dc,dc"),
                    ("order", "report_date.desc,id.asc"),
                    ("limit", str(_PAGE_SIZE)),
                    ("offset", str(offset)),
                ],
                context="fallback query d1_agent_view",
            )
            batch = resp.json()
            if not isinstance(batch, list) or not batch:
                break

            reached_limit = False
            for item in batch:
                norm_date = normalize_iso_date(item.get("report_date"))
                if not norm_date:
                    continue
                if norm_date not in dates_seen:
                    if len(dates_seen) >= days:
                        reached_limit = True
                        break
                    dates_seen.add(norm_date)

                casper_id = _normalize_casper_id(item.get("casper_fhr_id"))
                if not casper_id or casper_id in ("N/A", "0"):
                    continue

                agent_name = _to_clean_str(item.get("agent_name")) or ""
                raw_src = _to_clean_str(item.get("source_dc")) or ""
                source_dc = normalize_dc_code(raw_src) if raw_src else ""
                raw_dc = _to_clean_str(item.get("dc")) or ""
                mini_dc = raw_dc.upper() if raw_dc else (raw_src.upper() or source_dc)

                entry = agents.get(casper_id)
                if entry is None:
                    agents[casper_id] = {
                        "dates": {norm_date},
                        "latest_date": norm_date,
                        "agent_name": agent_name,
                        "source_dc": source_dc,
                        "mini_dc": mini_dc,
                    }
                else:
                    entry["dates"].add(norm_date)
                    if norm_date > entry["latest_date"]:
                        entry["latest_date"] = norm_date
                        entry["agent_name"] = agent_name
                        entry["source_dc"] = source_dc
                        entry["mini_dc"] = mini_dc
                    elif norm_date == entry["latest_date"]:
                        if agent_name:
                            entry["agent_name"] = agent_name
                        if source_dc:
                            entry["source_dc"] = source_dc
                        if mini_dc:
                            entry["mini_dc"] = mini_dc

            if reached_limit or len(batch) < _PAGE_SIZE:
                break
            offset += len(batch)

        rows: List[List[str]] = []
        for casper_id, entry in agents.items():
            sorted_dates = sorted(entry["dates"], reverse=True)
            last_active = sorted_dates[0]
            prev_active = sorted_dates[1] if len(sorted_dates) > 1 else ""
            rows.append(
                [
                    casper_id,
                    entry["agent_name"],
                    entry["source_dc"],
                    entry["mini_dc"],
                    last_active,
                    prev_active,
                    ",".join(sorted_dates),
                ]
            )

        rows.sort(key=lambda r: (r[4], r[0]), reverse=False)
        rows.sort(key=lambda r: r[4], reverse=True)

        return {
            "success": True,
            "total_agents": len(rows),
            "dates_processed": sorted(dates_seen, reverse=True),
            "rows": rows,
        }

    def recover_date_payload(
        self,
        report_date_iso: Any,
        tables_dict: Dict[str, Any],
        gsheet_url: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Re-ingest archived GSheet / JSON table payloads for a given date into Supabase.
        Accepts DataFrames, list[dict], 2D header+rows matrices, or {headers, rows}.
        """
        self._require_configured()
        iso_date = normalize_iso_date(report_date_iso)
        if not iso_date:
            raise ValueError(f"Invalid report_date_iso: {report_date_iso!r}")
        if not tables_dict:
            raise ValueError("tables_dict must not be empty")

        counts: Dict[str, int] = {}
        for table_key, payload in tables_dict.items():
            df = _coerce_to_dataframe(payload)
            db_table, _ = _resolve_table_spec(table_key)
            counts[db_table] = self.persist_table(table_key, df, iso_date)

        self.record_ingest_run(iso_date, counts=counts, gsheet_url=gsheet_url)
        self.clear_analytics_cache()
        return {
            "success": True,
            "report_date": iso_date,
            "counts": counts,
        }

    # ------------------------------------------------------------------
    # DC Mapping & Fake Activations Audit
    # ------------------------------------------------------------------

    @staticmethod
    def _format_in_filter(values: Sequence[str]) -> str:
        formatted = []
        for val in values:
            if re.search(r'[,\s()"\\]', val):
                escaped = val.replace("\\", "\\\\").replace('"', '\\"')
                formatted.append(f'"{escaped}"')
            else:
                formatted.append(val)
        return f"in.({','.join(formatted)})"

    @staticmethod
    def _coerce_rows_df(payload: Any) -> pd.DataFrame:
        if payload is None:
            return pd.DataFrame()
        if not isinstance(payload, (pd.DataFrame, dict, list)):
            payload = list(payload)
        return _coerce_to_dataframe(payload)

    def _delete_stale_keys(
        self, table: str, key_col: str, synced_keys: Set[str]
    ) -> int:
        keep_upper = {k.upper() for k in synced_keys if k}
        existing_rows = self._paginated_get(
            table,
            params=[("select", key_col)],
            order=f"{key_col}.asc",
            limit=100000,
            offset=0,
        )
        stale_keys: List[str] = []
        for item in existing_rows:
            raw_existing = _to_clean_str(item.get(key_col))
            if raw_existing and raw_existing.upper() not in keep_upper:
                stale_keys.append(raw_existing)

        deleted = 0
        for i in range(0, len(stale_keys), 200):
            chunk = stale_keys[i : i + 200]
            del_count = self._delete_where(
                table, [(key_col, self._format_in_filter(chunk))]
            )
            deleted += del_count if del_count is not None else len(chunk)
        return deleted

    def refresh_l4d_agent_cache(self, days: int = 15) -> Dict[str, Any]:
        """
        Compute the `days`-day L4D baseline from `d1_agent_view` and upsert all
        rows into `l4d_agent_cache`, deleting any stale `casper_id`s not in the
        refreshed set.
        """
        self._require_configured()
        target_days = max(1, int(days or 15))
        baseline = self.get_l4d_baseline_from_db(days=target_days)
        rows = baseline.get("rows") or []
        dates_processed = baseline.get("dates_processed") or []
        latest_d1_date = str(dates_processed[0]) if dates_processed else ""

        now_iso = datetime.now(timezone.utc).isoformat()
        dedup: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 7:
                continue
            casper_id = _normalize_casper_id(row[0])
            last_active = str(row[4] or "").strip()
            active_csv = str(row[6] or "").strip()
            if not casper_id or not last_active or not active_csv:
                continue
            dedup[casper_id] = {
                "casper_id": casper_id,
                "agent_name": str(row[1] or ""),
                "source_dc": str(row[2] or ""),
                "mini_dc": str(row[3] or ""),
                "last_active_date": last_active,
                "prev_active_date": str(row[5] or ""),
                "active_dates_csv": active_csv,
                "latest_d1_date": latest_d1_date or last_active,
                "window_days": target_days,
                "updated_at": now_iso,
            }

        records = list(dedup.values())
        upserted = (
            self._post_chunks("l4d_agent_cache", records, conflict_cols="casper_id")
            if records
            else 0
        )
        deleted = self._delete_stale_keys(
            "l4d_agent_cache", "casper_id", set(dedup.keys())
        )

        return {
            "success": True,
            "total_agents": len(rows),
            "upserted": upserted,
            "deleted": deleted,
            "latest_d1_date": latest_d1_date,
            "window_days": target_days,
            "dates_processed": [latest_d1_date] if latest_d1_date else [],
            "rows": rows,
        }

    def get_l4d_agent_cache(self, days: int = 15) -> Dict[str, Any]:
        """
        Read materialized baseline rows from `l4d_agent_cache` for `window_days == days`.
        Falls back to `refresh_l4d_agent_cache(days=days)` when empty or mismatched.
        """
        self._require_configured()
        target_days = max(1, int(days or 15))
        cached_rows = self._paginated_get(
            "l4d_agent_cache",
            params=[("select", "*")],
            order="last_active_date.desc,casper_id.asc",
            limit=100000,
            offset=0,
        )
        if not cached_rows or any(
            _to_clean_int(r.get("window_days")) != target_days for r in cached_rows
        ):
            refreshed = self.refresh_l4d_agent_cache(days=target_days)
            return {
                "success": True,
                "total_agents": refreshed["total_agents"],
                "dates_processed": refreshed["dates_processed"],
                "rows": refreshed["rows"],
            }

        rows: List[List[str]] = []
        latest_d1_date = ""
        for item in cached_rows:
            item_latest = str(item.get("latest_d1_date") or "").strip()
            if item_latest and item_latest > latest_d1_date:
                latest_d1_date = item_latest
            rows.append(
                [
                    str(item.get("casper_id") or ""),
                    str(item.get("agent_name") or ""),
                    str(item.get("source_dc") or ""),
                    str(item.get("mini_dc") or ""),
                    str(item.get("last_active_date") or ""),
                    str(item.get("prev_active_date") or ""),
                    str(item.get("active_dates_csv") or ""),
                ]
            )

        return {
            "success": True,
            "total_agents": len(rows),
            "dates_processed": [latest_d1_date] if latest_d1_date else [],
            "rows": rows,
        }

    def sync_dc_mapping(self, rows: Any, replace_all: bool = False) -> Dict[str, int]:
        """
        Upsert normalized `(dc_code, source_dc, mensa_al, mensa_cl, zone)` records
        into `dc_mapping`. When `replace_all=True`, stale `dc_code`s missing from the
        synced set are deleted so deletions in the 'MAPPING' sheet mirror cleanly.
        """
        self._require_configured()
        df = self._coerce_rows_df(rows)
        if df.empty:
            return {"upserted": 0, "deleted": 0}

        cmap = _build_col_index_map(df.columns)
        idx_dc = _find_col_idx(cmap, "dc_code", "DC Code", "dc", "DC", "mini_dc", "Mini DC", "Dexter")
        idx_src = _find_col_idx(cmap, "source_dc", "Source DC", "Source_DC", "SourceDC")
        idx_al = _find_col_idx(cmap, "mensa_al", "Mensa AL", "al", "AL")
        idx_cl = _find_col_idx(cmap, "mensa_cl", "Mensa CL", "cl", "CL")
        idx_zone = _find_col_idx(cmap, "zone", "Zone", "region", "Region")

        now_iso = datetime.now(timezone.utc).isoformat()
        dedup: Dict[str, Dict[str, Any]] = {}
        for row in df.itertuples(index=False, name=None):
            raw_dc = _to_clean_str(_row_val(row, idx_dc))
            if not raw_dc:
                continue
            dc_code = raw_dc.upper()

            raw_src = _to_clean_str(_row_val(row, idx_src))
            source_dc = normalize_dc_code(raw_src) if raw_src else ""
            if not source_dc:
                continue

            dedup[dc_code] = {
                "dc_code": dc_code,
                "source_dc": source_dc,
                "mensa_al": _to_clean_str(_row_val(row, idx_al)) or "Unassigned",
                "mensa_cl": _to_clean_str(_row_val(row, idx_cl)) or "Unassigned",
                "zone": _to_clean_str(_row_val(row, idx_zone)) or "Unassigned",
                "updated_at": now_iso,
            }

        records = list(dedup.values())
        if not records:
            return {"upserted": 0, "deleted": 0}

        upserted = self._post_chunks("dc_mapping", records, conflict_cols="dc_code")
        deleted = 0

        if replace_all:
            deleted = self._delete_stale_keys("dc_mapping", "dc_code", set(dedup.keys()))

        self.clear_analytics_cache()
        return {"upserted": upserted, "deleted": deleted}

    def get_dc_mapping(self) -> List[Dict[str, Any]]:
        """Return all `dc_mapping` rows ordered by `source_dc, dc_code` (cached)."""
        if not self.is_configured():
            return []
        cache_key = ("get_dc_mapping",)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached
        rows = self._paginated_get(
            "dc_mapping",
            params=[("select", "dc_code,source_dc,mensa_al,mensa_cl,zone")],
            order="source_dc.asc,dc_code.asc",
            limit=100000,
            offset=0,
        )
        return self._cache_set(cache_key, rows)

    def _load_dc_hierarchy_map(self) -> Dict[str, Dict[str, str]]:
        """Return cached `source_dc.lower() -> {region, city, al, cl}` map."""
        if not self.is_configured():
            return {}
        cache_key = ("_load_dc_hierarchy_map",)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached
        hier_by_src: Dict[str, Dict[str, str]] = {}
        for hr in self._paginated_get(
            "dc_hierarchy",
            params=[("select", "source_dc,region,city,al,cl")],
            order="source_dc.asc",
            limit=5000,
            offset=0,
        ):
            sc = _to_clean_str(hr.get("source_dc"))
            if not sc:
                continue
            meta = {
                "region": _to_clean_str(hr.get("region")) or "Unassigned",
                "city": _to_clean_str(hr.get("city")) or "",
                "al": _to_clean_str(hr.get("al")) or "Unassigned",
                "cl": _to_clean_str(hr.get("cl")) or "Unassigned",
            }
            hier_by_src[sc.lower()] = meta
            hier_by_src.setdefault(normalize_dc_code(sc).lower(), meta)
        return self._cache_set(cache_key, hier_by_src)

    def save_fake_activations_audit(
        self,
        snapshot_date_iso: Any,
        agents: Any,
        saved_at: Optional[str] = None,
    ) -> int:
        """
        Delete prior `fake_activations_audit` rows for `snapshot_date_iso` and
        batch-insert normalized audit records.
        """
        self._require_configured()
        iso_date = normalize_iso_date(snapshot_date_iso)
        if not iso_date:
            raise ValueError(f"Invalid snapshot_date_iso: {snapshot_date_iso!r}")

        self._delete_where("fake_activations_audit", [("snapshot_date", f"eq.{iso_date}")])

        df = self._coerce_rows_df(agents)
        if df.empty:
            return 0

        cmap = _build_col_index_map(df.columns)
        idx_casper = _find_col_idx(
            cmap, "casper_id", "casperId", "casper_fhr_id", "CasperFHRID", "CasperID", "fhr_id"
        )
        idx_name = _find_col_idx(cmap, "agent_name", "agentName", "AgentName", "Agent Name", "name")
        idx_src_dc = _find_col_idx(cmap, "source_dc", "sourceDC", "Source_DC", "Source DC")
        idx_mini_dc = _find_col_idx(cmap, "mini_dc", "miniDC", "Mini_DC", "dc", "DC")
        idx_al = _find_col_idx(cmap, "mensa_al", "mensaAL", "Mensa_AL", "al", "AL")
        idx_cl = _find_col_idx(cmap, "mensa_cl", "mensaCL", "Mensa_CL", "cl", "CL")
        idx_zone = _find_col_idx(cmap, "zone", "Zone", "region", "Region")
        idx_last = _find_col_idx(cmap, "last_active_date", "lastActiveDate", "Last Active Date")
        idx_prev = _find_col_idx(cmap, "prev_active_date", "prevActiveDate", "Prev Active Date")
        idx_range = _find_col_idx(cmap, "inactive_range", "inactiveRange", "Inactive Range")
        idx_idle = _find_col_idx(cmap, "idle_days", "idleDays", "Idle Days")
        idx_cat_code = _find_col_idx(cmap, "cat_code", "catCode", "category_code", "cat")
        idx_cat_label = _find_col_idx(cmap, "cat_label", "catLabel", "category_label", "category")
        idx_saved = _find_col_idx(cmap, "saved_at", "savedAt")

        default_saved_at = _to_clean_str(saved_at) or datetime.now(timezone.utc).isoformat()
        dedup: Dict[str, Dict[str, Any]] = {}

        for row in df.itertuples(index=False, name=None):
            casper_id = _normalize_casper_id(_row_val(row, idx_casper))
            if not casper_id:
                continue

            raw_src = _to_clean_str(_row_val(row, idx_src_dc))
            source_dc = (
                normalize_dc_code(raw_src)
                if raw_src and raw_src.lower() != "unassigned"
                else raw_src
            )

            raw_mini = _to_clean_str(_row_val(row, idx_mini_dc))
            mini_dc = (
                raw_mini.upper()
                if raw_mini and raw_mini.lower() != "unassigned"
                else raw_mini
            )

            raw_last = _row_val(row, idx_last)
            raw_prev = _row_val(row, idx_prev)
            idle_val = _to_clean_int(_row_val(row, idx_idle))
            cat_code = _to_clean_str(_row_val(row, idx_cat_code)) or "UNKNOWN"
            cat_label = _to_clean_str(_row_val(row, idx_cat_label)) or cat_code

            dedup[casper_id] = {
                "snapshot_date": iso_date,
                "casper_id": casper_id,
                "agent_name": _to_clean_str(_row_val(row, idx_name)),
                "source_dc": source_dc,
                "mini_dc": mini_dc,
                "mensa_al": _to_clean_str(_row_val(row, idx_al)),
                "mensa_cl": _to_clean_str(_row_val(row, idx_cl)),
                "zone": _to_clean_str(_row_val(row, idx_zone)),
                "last_active_date": normalize_iso_date(raw_last) or _to_clean_str(raw_last),
                "prev_active_date": normalize_iso_date(raw_prev) or _to_clean_str(raw_prev),
                "inactive_range": _to_clean_str(_row_val(row, idx_range)),
                "idle_days": idle_val if idle_val is not None else 0,
                "cat_code": cat_code,
                "cat_label": cat_label,
                "saved_at": _to_clean_str(_row_val(row, idx_saved)) or default_saved_at,
            }

        records = list(dedup.values())
        if not records:
            return 0
        return self._post_chunks("fake_activations_audit", records, conflict_cols=None)

    def get_fake_activations_audit(self, snapshot_date_iso: Any = None) -> Dict[str, Any]:
        """
        Return `fake_activations_audit` snapshot rows for `snapshot_date_iso`,
        or the latest stored `snapshot_date` when `snapshot_date_iso` is None.
        """
        if not self.is_configured():
            return {"success": False, "snapshot_date": None, "count": 0, "rows": []}

        if snapshot_date_iso is not None:
            target_date = normalize_iso_date(snapshot_date_iso)
            if not target_date:
                raise ValueError(f"Invalid snapshot_date_iso: {snapshot_date_iso!r}")
        else:
            resp = self._request(
                "GET",
                "/rest/v1/fake_activations_audit",
                params=[
                    ("select", "snapshot_date"),
                    ("order", "snapshot_date.desc"),
                    ("limit", "1"),
                ],
                context="get latest fake_activations_audit date",
            )
            latest = resp.json()
            if not isinstance(latest, list) or not latest:
                return {"success": True, "snapshot_date": None, "count": 0, "rows": []}
            target_date = normalize_iso_date(latest[0].get("snapshot_date"))
            if not target_date:
                return {"success": True, "snapshot_date": None, "count": 0, "rows": []}

        rows = self._paginated_get(
            "fake_activations_audit",
            params=[
                ("select", "*"),
                ("snapshot_date", f"eq.{target_date}"),
            ],
            order="idle_days.desc,casper_id.asc",
            limit=100000,
            offset=0,
        )
        return {
            "success": True,
            "snapshot_date": target_date,
            "count": len(rows),
            "rows": rows,
        }

    # ------------------------------------------------------------------
    # E2E Escalation Analytics & GSheet Backfill
    # ------------------------------------------------------------------

    def update_ingest_gsheet_url(self, report_date_iso: Any, gsheet_url: str) -> Dict[str, Any]:
        """Patch `gsheet_url` on `e2e_ingest_runs` for `report_date_iso`."""
        self._require_configured()
        iso_date = normalize_iso_date(report_date_iso)
        if not iso_date:
            raise ValueError(f"Invalid report_date_iso: {report_date_iso!r}")

        clean_url = _to_clean_str(gsheet_url)
        resp = self._request(
            "PATCH",
            "/rest/v1/e2e_ingest_runs",
            params=[("report_date", f"eq.{iso_date}")],
            json_body={"gsheet_url": clean_url},
            extra_headers={"Prefer": "return=representation"},
            context="update ingest gsheet_url",
        )
        rows = resp.json() if resp.text else []
        if not isinstance(rows, list):
            rows = []
        self.clear_analytics_cache()
        return {
            "success": True,
            "report_date": iso_date,
            "gsheet_url": clean_url,
            "updated": len(rows),
            "rows": rows,
        }

    def _get_dc_mapping_code_maps(
        self,
    ) -> Tuple[Dict[str, str], Dict[str, str], Dict[str, str]]:
        hit, cached = self._cache_get(("_dc_mapping_code_maps",))
        if hit:
            return cached
        attr_maps = getattr(self, "_dc_mapping_code_maps_attr", None)
        if attr_maps is not None:
            return attr_maps
        return {}, {}, {}

    def _load_dc_mapping_al_cl(
        self,
    ) -> Tuple[Dict[str, Tuple[str, str]], Dict[str, Tuple[str, str]]]:
        """Build lowercased `dexter -> (mensa_al, mensa_cl)` and `source_dc -> (mensa_al, mensa_cl)` lookups."""
        if not self.is_configured():
            return {}, {}
        cache_key = ("_load_dc_mapping_al_cl",)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        mapping_rows = self.get_dc_mapping()
        al_canon = _build_case_canonical_map(
            (v, 1)
            for m in mapping_rows
            for v in (_to_clean_str(m.get("mensa_al")),)
            if v and v.casefold() != "unassigned"
        )
        cl_canon = _build_case_canonical_map(
            (v, 1)
            for m in mapping_rows
            for v in (_to_clean_str(m.get("mensa_cl")),)
            if v and v.casefold() != "unassigned"
        )

        by_dexter: Dict[str, Tuple[str, str]] = {}
        by_source_dc: Dict[str, Tuple[str, str]] = {}
        dexter_orig_by_lower: Dict[str, str] = {}
        src_orig_by_lower: Dict[str, str] = {}
        dexter_to_src_orig: Dict[str, str] = {}

        for m in mapping_rows:
            raw_al = _to_clean_str(m.get("mensa_al"))
            al = (
                "Unassigned"
                if (not raw_al or raw_al.casefold() == "unassigned")
                else al_canon.get(raw_al.casefold(), raw_al)
            )
            raw_cl = _to_clean_str(m.get("mensa_cl"))
            cl = (
                "Unassigned"
                if (not raw_cl or raw_cl.casefold() == "unassigned")
                else cl_canon.get(raw_cl.casefold(), raw_cl)
            )
            pair = (al, cl)

            raw_dex = _to_clean_str(m.get("dc_code")) or ""
            dex_key = raw_dex.lower()
            raw_src = _to_clean_str(m.get("source_dc")) or ""
            if dex_key:
                by_dexter[dex_key] = pair
                dexter_orig_by_lower[dex_key] = raw_dex
                if raw_src:
                    dexter_to_src_orig[dex_key] = raw_src

            if raw_src:
                for src_orig in (raw_src, normalize_dc_code(raw_src)):
                    src_key = src_orig.lower()
                    if not src_key:
                        continue
                    src_orig_by_lower.setdefault(src_key, src_orig)
                    existing = by_source_dc.get(src_key)
                    if existing is None or (
                        existing == ("Unassigned", "Unassigned")
                        and pair != ("Unassigned", "Unassigned")
                    ):
                        by_source_dc[src_key] = pair

        code_maps = (dexter_orig_by_lower, src_orig_by_lower, dexter_to_src_orig)
        self._dc_mapping_code_maps_attr = code_maps
        self._cache_set(("_dc_mapping_code_maps",), code_maps)
        return self._cache_set(cache_key, (by_dexter, by_source_dc))

    @staticmethod
    def _resolve_al_cl(
        dexter: Any,
        source_dc: Any,
        by_dexter: Dict[str, Tuple[str, str]],
        by_source_dc: Dict[str, Tuple[str, str]],
    ) -> Tuple[str, str]:
        dex_key = (_to_clean_str(dexter) or "").lower()
        if dex_key and dex_key in by_dexter:
            return by_dexter[dex_key]
        raw_src = _to_clean_str(source_dc) or ""
        if raw_src:
            src_key = raw_src.lower()
            if src_key in by_source_dc:
                return by_source_dc[src_key]
            norm_key = normalize_dc_code(raw_src).lower()
            if norm_key and norm_key in by_source_dc:
                return by_source_dc[norm_key]
        return ("Unassigned", "Unassigned")

    @staticmethod
    def _postgrest_in_expr(values: List[str]) -> str:
        safe: List[str] = []
        for v in values:
            s = str(v).strip()
            if not s:
                continue
            if any(ch in s for ch in (",", "(", ")", " ", '"')):
                escaped = s.replace('"', '\\"')
                safe.append(f'"{escaped}"')
            else:
                safe.append(s)
        return f"in.({','.join(safe)})"

    def _get_canonical_dexters_for_source_dc(self, source_dc: str) -> List[str]:
        """Return all `dc_code`s strictly mapped under `source_dc` in `dc_mapping`."""
        src_clean = _to_clean_str(source_dc)
        if not src_clean:
            return []
        self._load_dc_mapping_al_cl()
        dex_orig, _, dex_to_src = self._get_dc_mapping_code_maps()
        target_cf = src_clean.casefold()
        matched: List[str] = []
        for dex_lower, mapped_src in dex_to_src.items():
            if mapped_src.casefold() == target_cf:
                matched.append(dex_orig.get(dex_lower, dex_lower.upper()))
        return sorted(set(matched))

    @classmethod
    def _enrich_al_cl_rows(
        cls,
        rows: List[Dict[str, Any]],
        by_dexter: Dict[str, Tuple[str, str]],
        by_source_dc: Dict[str, Tuple[str, str]],
        dexter_to_src: Optional[Dict[str, str]] = None,
    ) -> List[Dict[str, Any]]:
        enriched: List[Dict[str, Any]] = []
        for r in rows:
            dex_raw = _to_clean_str(r.get("dexter")) or _to_clean_str(r.get("dc")) or ""
            src_raw = r.get("source_dc")
            canon_src = (
                dexter_to_src.get(dex_raw.lower())
                if (dexter_to_src and dex_raw)
                else None
            )
            eff_src = canon_src if canon_src else src_raw
            al, cl = cls._resolve_al_cl(dex_raw or None, eff_src, by_dexter, by_source_dc)
            out = {**r, "al": al, "cl": cl}
            if canon_src:
                out["source_dc"] = canon_src
            enriched.append(out)
        return enriched

    @staticmethod
    def _parse_filter_values(filter_val: Any) -> Optional[Set[str]]:
        if filter_val is None:
            return None
        if isinstance(filter_val, (list, tuple, set)):
            vals = {str(v).strip() for v in filter_val if v is not None and str(v).strip()}
            return vals or None
        s = str(filter_val).strip()
        if not s:
            return None
        if s.startswith("eq."):
            val = s[3:].strip()
            return {val} if val else None
        if s.startswith("in.(") and s.endswith(")"):
            vals = {item.strip() for item in s[4:-1].split(",") if item.strip()}
            return vals or None
        return {s}

    @classmethod
    def _parse_filter_values_cf(cls, filter_val: Any) -> Optional[Set[str]]:
        vals = cls._parse_filter_values(filter_val)
        return {v.casefold() for v in vals} if vals is not None else None

    @staticmethod
    def _clean_filters_dict(filters: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        clean_filters: Dict[str, Any] = {}
        for k, v in (filters or {}).items():
            if v is None:
                continue
            if isinstance(v, (list, tuple, set)):
                cleaned = [str(item).strip() for item in v if item is not None and str(item).strip()]
                if cleaned:
                    clean_filters[k] = cleaned
            else:
                s = str(v).strip()
                if s:
                    clean_filters[k] = s
        return clean_filters

    @staticmethod
    def _rate_1k(tasks: int, vol: int) -> float:
        return round((tasks / vol) * 1000.0, 2) if vol > 0 else 0.0

    @staticmethod
    def _leg_task_counts(r: Dict[str, Any], leg_filter: Optional[str]) -> Tuple[int, int, int, int]:
        ofd = _to_clean_int(r.get("ofd")) or 0
        fwd = _to_clean_int(r.get("forward_task")) or 0
        ofp = _to_clean_int(r.get("ofp")) or 0
        rev = _to_clean_int(r.get("reverse_task")) or 0
        if leg_filter == "FORWARD":
            rev = 0
        elif leg_filter == "REVERSE":
            fwd = 0
        return ofd, fwd, ofp, rev

    @staticmethod
    def _empty_escalation_summary_kpis() -> Dict[str, Any]:
        return {
            "total_ofd": 0,
            "total_forward_task": 0,
            "fwd_task_per_1k": 0.0,
            "total_ofp": 0,
            "total_reverse_task": 0,
            "rev_task_per_1k": 0.0,
            "total_tasks": 0,
            "total_cat3_tasks": 0,
            "imd_count": 0,
            "pndwh_count": 0,
            "unique_source_dcs": 0,
            "unique_dexters": 0,
            "dates_count": 0,
            "start_date": None,
            "end_date": None,
        }

    @classmethod
    def _filter_rows_by_cf(
        cls,
        rows: List[Dict[str, Any]],
        clean_filters: Dict[str, Any],
        keys: Tuple[str, ...],
    ) -> List[Dict[str, Any]]:
        filtered = rows
        for key in keys:
            allowed_cf = cls._parse_filter_values_cf(clean_filters.get(key))
            if allowed_cf is not None:
                filtered = [
                    r for r in filtered
                    if (_to_clean_str(r.get(key)) or "").casefold() in allowed_cf
                ]
        return filtered

    @classmethod
    def _cross_filter_cat3_by_dexter(
        cls,
        cat3_rows: List[Dict[str, Any]],
        dexter_rows: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        dex_pairs = {
            (normalize_iso_date(r.get("report_date")) or "", _to_clean_str(r.get("dexter")) or "")
            for r in dexter_rows
        }
        return [
            r
            for r in cat3_rows
            if (normalize_iso_date(r.get("report_date")) or "", _to_clean_str(r.get("dexter")) or "")
            in dex_pairs
        ]

    def _prepare_cat3_rows(
        self,
        raw_cat3_rows: List[Dict[str, Any]],
        by_dexter: Dict[str, Tuple[str, str]],
        by_source_dc: Dict[str, Tuple[str, str]],
        clean_filters: Dict[str, Any],
        leg_filter: Optional[str],
    ) -> List[Dict[str, Any]]:
        """Canonicalize display casing, enrich AL/CL, classify effective leg, and filter.

        Delayed-delivery categories are retained and classified as FORWARD; they keep
        an `is_delayed` flag so callers can show the delayed split when needed.
        """
        cat3_canon = _build_case_canonical_map(
            (_normalize_cat3_str(r.get("category_3")), _to_clean_int(r.get("task_count")) or 1)
            for r in raw_cat3_rows
        )

        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        prepared: List[Dict[str, Any]] = []
        for r in self._enrich_al_cl_rows(raw_cat3_rows, by_dexter, by_source_dc, dexter_to_src):
            norm_cat = _normalize_cat3_str(r.get("category_3"))
            if not norm_cat:
                continue
            canon_cat = cat3_canon.get(norm_cat.casefold(), norm_cat)
            if _is_delayed_category3(canon_cat):
                continue
            leg = _resolve_category3_leg(canon_cat)
            if not leg:
                continue
            prepared.append(
                {
                    **r,
                    "category_3": canon_cat,
                    "_leg": leg,
                    "is_delayed": _is_delayed_category3(canon_cat),
                }
            )

        cat3_filters = dict(clean_filters)
        if "category_3" in cat3_filters:
            parsed_cats = self._parse_filter_values(cat3_filters["category_3"])
            if parsed_cats:
                cat3_filters["category_3"] = [
                    _normalize_cat3_str(v) for v in parsed_cats if _normalize_cat3_str(v)
                ]
        prepared = self._filter_rows_by_cf(prepared, cat3_filters, ("al", "cl", "category_3"))

        if leg_filter in ("FORWARD", "REVERSE"):
            prepared = [r for r in prepared if r.get("_leg") == leg_filter]

        return prepared

    @staticmethod
    def _top_category_for(counter: Optional[Counter]) -> Tuple[Optional[str], int]:
        if not counter:
            return (None, 0)
        cat, cnt = min(counter.items(), key=lambda kv: (-kv[1], kv[0]))
        return (cat, cnt) if cnt > 0 else (None, 0)

    @staticmethod
    def _build_cat_counters(
        cat3_rows: List[Dict[str, Any]],
        key_fn,
    ) -> Dict[str, Counter]:
        counters: Dict[str, Counter] = {}
        for r in cat3_rows:
            cat3 = _to_clean_str(r.get("category_3"))
            cnt = _to_clean_int(r.get("task_count")) or 0
            if not cat3 or cnt <= 0:
                continue
            bucket_key = key_fn(r)
            if not bucket_key:
                continue
            counters.setdefault(bucket_key, Counter())[cat3] += cnt
        return counters

    @classmethod
    def _build_kpi_summary(
        cls,
        kpi_source_rows: List[Dict[str, Any]],
        dexter_rows: List[Dict[str, Any]],
        cat3_rows: List[Dict[str, Any]],
        leg_filter: Optional[str],
    ) -> Dict[str, Any]:
        total_ofd = 0
        total_fwd = 0
        total_ofp = 0
        total_rev = 0
        dates_seen: Set[str] = set()
        dcs_seen: Set[str] = set()

        for r in kpi_source_rows:
            ofd, fwd, ofp, rev = cls._leg_task_counts(r, leg_filter)
            total_ofd += ofd
            total_fwd += fwd
            total_ofp += ofp
            total_rev += rev
            d_iso = normalize_iso_date(r.get("report_date"))
            if d_iso:
                dates_seen.add(d_iso)
            src_dc = _to_clean_str(r.get("source_dc"))
            if src_dc:
                dcs_seen.add(src_dc)

        dexters_seen = {
            _to_clean_str(r.get("dexter"))
            for r in dexter_rows
            if _to_clean_str(r.get("dexter"))
        }
        total_cat3_tasks = 0
        imd_count = 0
        pndwh_count = 0
        for r in cat3_rows:
            cnt = _to_clean_int(r.get("task_count")) or 0
            total_cat3_tasks += cnt
            cf = _normalize_cat3_str(r.get("category_3")).casefold()
            if cf == _IMD_CATEGORY_KEY:
                imd_count += cnt
            elif cf == _PNDWH_CATEGORY_KEY:
                pndwh_count += cnt
            d_iso = normalize_iso_date(r.get("report_date"))
            if d_iso:
                dates_seen.add(d_iso)

        sorted_dates = sorted(dates_seen)
        return {
            "total_ofd": total_ofd,
            "total_forward_task": total_fwd,
            "fwd_task_per_1k": cls._rate_1k(total_fwd, total_ofd),
            "total_ofp": total_ofp,
            "total_reverse_task": total_rev,
            "rev_task_per_1k": cls._rate_1k(total_rev, total_ofp),
            "total_tasks": total_fwd + total_rev,
            "total_cat3_tasks": total_cat3_tasks,
            "imd_count": imd_count,
            "pndwh_count": pndwh_count,
            "unique_source_dcs": len(dcs_seen),
            "unique_dexters": len(dexters_seen),
            "dates_count": len(sorted_dates),
            "start_date": sorted_dates[0] if sorted_dates else None,
            "end_date": sorted_dates[-1] if sorted_dates else None,
        }

    @classmethod
    def _build_by_category_3(
        cls,
        cat3_rows: List[Dict[str, Any]],
        total_cat3_tasks: int,
    ) -> List[Dict[str, Any]]:
        cat_buckets: Dict[str, Dict[str, Any]] = {}
        for r in cat3_rows:
            cat3 = _to_clean_str(r.get("category_3"))
            if not cat3:
                continue
            b = cat_buckets.setdefault(
                cat3,
                {
                    "category_3": cat3,
                    "leg": r.get("_leg") or _resolve_category3_leg(cat3),
                    "task_count": 0,
                    "_dexters": set(),
                },
            )
            b["task_count"] += _to_clean_int(r.get("task_count")) or 0
            if _to_clean_str(r.get("dexter")):
                b["_dexters"].add(_to_clean_str(r.get("dexter")))

        by_category_3 = []
        for b in cat_buckets.values():
            share = (
                round((b["task_count"] / total_cat3_tasks) * 100.0, 2)
                if total_cat3_tasks > 0
                else 0.0
            )
            by_category_3.append(
                {
                    "category_3": b["category_3"],
                    "leg": b["leg"],
                    "is_delayed": _is_delayed_category3(b["category_3"]),
                    "task_count": b["task_count"],
                    "share_pct": share,
                    "dexter_count": len(b["_dexters"]),
                }
            )
        by_category_3.sort(key=lambda x: (-x["task_count"], x["category_3"]))
        return by_category_3

    @classmethod
    def _build_daily_trend(
        cls,
        kpi_source_rows: List[Dict[str, Any]],
        cat3_rows: List[Dict[str, Any]],
        leg_filter: Optional[str],
    ) -> List[Dict[str, Any]]:
        daily_buckets: Dict[str, Dict[str, Any]] = {}

        def _ensure_day(d_iso: str) -> Dict[str, Any]:
            return daily_buckets.setdefault(
                d_iso,
                {
                    "report_date": d_iso,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                    "cat3_tasks": 0,
                    "imd_count": 0,
                    "pndwh_count": 0,
                    "delayed_3bd_count": 0,
                },
            )

        for r in kpi_source_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            ofd, fwd, ofp, rev = cls._leg_task_counts(r, leg_filter)
            b = _ensure_day(d_iso)
            b["ofd"] += ofd
            b["forward_task"] += fwd
            b["ofp"] += ofp
            b["reverse_task"] += rev

        for r in cat3_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            cnt = _to_clean_int(r.get("task_count")) or 0
            day_b = _ensure_day(d_iso)
            day_b["cat3_tasks"] += cnt
            cf = _normalize_cat3_str(r.get("category_3")).casefold()
            if cf == _IMD_CATEGORY_KEY:
                day_b["imd_count"] += cnt
            elif cf == _PNDWH_CATEGORY_KEY:
                day_b["pndwh_count"] += cnt
            elif cf == _DELAYED_3BD_CATEGORY_KEY:
                day_b["delayed_3bd_count"] += cnt

        daily_trend = []
        for d_iso in sorted(daily_buckets.keys()):
            b = daily_buckets[d_iso]
            daily_trend.append(
                {
                    **b,
                    "fwd_task_per_1k": cls._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": cls._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": b["forward_task"] + b["reverse_task"],
                }
            )
        return daily_trend

    @staticmethod
    def _sun_sat_week_info(d_obj: date) -> Tuple[str, str, str, date, date]:
        """Compute Sunday–Saturday week metadata: (week_key, week_label, short_label, sunday, saturday)."""
        diff_to_sun = (d_obj.weekday() + 1) % 7
        sunday = d_obj - timedelta(days=diff_to_sun)
        saturday = sunday + timedelta(days=6)
        iso_year, iso_week, _ = (sunday + timedelta(days=1)).isocalendar()
        week_key = f"{iso_year}-W{iso_week:02d}"
        if sunday.month == saturday.month:
            span = f"{sunday.strftime('%b %d')}–{saturday.strftime('%d')}"
        else:
            span = f"{sunday.strftime('%b %d')}–{saturday.strftime('%b %d')}"
        week_label = f"W{iso_week:02d} ({span})"
        return week_key, week_label, f"W{iso_week:02d}", sunday, saturday

    @classmethod
    def _build_weekly_trend(cls, daily_trend: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        weekly_buckets: Dict[str, Dict[str, Any]] = {}
        for day_row in daily_trend:
            d_iso = day_row["report_date"]
            d_obj = date.fromisoformat(d_iso)
            week_key, week_label, _, _, _ = cls._sun_sat_week_info(d_obj)

            b = weekly_buckets.setdefault(
                week_key,
                {
                    "week_key": week_key,
                    "week_label": week_label,
                    "start_date": d_iso,
                    "end_date": d_iso,
                    "days_count": 0,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                    "cat3_tasks": 0,
                },
            )
            if d_iso < b["start_date"]:
                b["start_date"] = d_iso
            if d_iso > b["end_date"]:
                b["end_date"] = d_iso
            b["days_count"] += 1
            b["ofd"] += day_row["ofd"]
            b["forward_task"] += day_row["forward_task"]
            b["ofp"] += day_row["ofp"]
            b["reverse_task"] += day_row["reverse_task"]
            b["cat3_tasks"] += day_row["cat3_tasks"]

        weekly_trend = []
        for wk in sorted(weekly_buckets.keys()):
            b = weekly_buckets[wk]
            weekly_trend.append(
                {
                    **b,
                    "fwd_task_per_1k": cls._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": cls._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": b["forward_task"] + b["reverse_task"],
                }
            )
        return weekly_trend

    @classmethod
    def _build_monthly_trend(
        cls,
        daily_trend: List[Dict[str, Any]],
        kpi_source_rows: List[Dict[str, Any]],
        dexter_rows: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        dcs_by_month: Dict[str, Set[str]] = {}
        for r in kpi_source_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            src_dc = _to_clean_str(r.get("source_dc"))
            if d_iso and src_dc:
                dcs_by_month.setdefault(d_iso[:7], set()).add(src_dc)

        dex_by_month: Dict[str, Set[str]] = {}
        for r in dexter_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            dex = _to_clean_str(r.get("dexter"))
            if d_iso and dex:
                dex_by_month.setdefault(d_iso[:7], set()).add(dex)

        monthly_buckets: Dict[str, Dict[str, Any]] = {}
        for day_row in daily_trend:
            d_iso = day_row["report_date"]
            mk = d_iso[:7]
            d_obj = date.fromisoformat(d_iso)
            b = monthly_buckets.setdefault(
                mk,
                {
                    "month_key": mk,
                    "month_label": d_obj.strftime("%b %Y"),
                    "start_date": d_iso,
                    "end_date": d_iso,
                    "days_count": 0,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                    "cat3_tasks": 0,
                },
            )
            if d_iso < b["start_date"]:
                b["start_date"] = d_iso
            if d_iso > b["end_date"]:
                b["end_date"] = d_iso
            b["days_count"] += 1
            b["ofd"] += day_row["ofd"]
            b["forward_task"] += day_row["forward_task"]
            b["ofp"] += day_row["ofp"]
            b["reverse_task"] += day_row["reverse_task"]
            b["cat3_tasks"] += day_row["cat3_tasks"]

        monthly_trend = []
        for mk in sorted(monthly_buckets.keys()):
            b = monthly_buckets[mk]
            monthly_trend.append(
                {
                    **b,
                    "fwd_task_per_1k": cls._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": cls._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": b["forward_task"] + b["reverse_task"],
                    "unique_source_dcs": len(dcs_by_month.get(mk, set())),
                    "unique_dexters": len(dex_by_month.get(mk, set())),
                }
            )
        return monthly_trend

    @staticmethod
    def _build_cat3_daily_trend(
        daily_trend: List[Dict[str, Any]],
        cat3_rows: List[Dict[str, Any]],
        by_category_3: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """Aggregate daily counts across all non-delayed categories ordered by `by_category_3`."""
        if not daily_trend or not by_category_3:
            return []
        cat_names = [c["category_3"] for c in by_category_3]
        cat_set = set(cat_names)
        cat_by_day: Dict[str, Counter] = {}
        for r in cat3_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            cat3 = _to_clean_str(r.get("category_3"))
            cnt = _to_clean_int(r.get("task_count")) or 0
            if d_iso and cat3 in cat_set and cnt > 0:
                cat_by_day.setdefault(d_iso, Counter())[cat3] += cnt

        cat3_daily_trend: List[Dict[str, Any]] = []
        for day_row in daily_trend:
            d_iso = day_row["report_date"]
            day_cnts = cat_by_day.get(d_iso, Counter())
            ordered_counts = {
                cat: day_cnts[cat] for cat in cat_names if day_cnts.get(cat, 0) > 0
            }
            cat3_daily_trend.append({"report_date": d_iso, "counts": ordered_counts})
        return cat3_daily_trend

    def _load_scoped_dexter_and_cat3(
        self,
        start_date: Any,
        end_date: Any,
        clean_filters: Dict[str, Any],
        leg_filter: Optional[str],
        fetch_cat3: bool = True,
    ) -> Tuple[
        List[Dict[str, Any]],
        List[Dict[str, Any]],
        Dict[str, Tuple[str, str]],
        Dict[str, Tuple[str, str]],
    ]:
        """Fetch, enrich, and cross-filter `e2e_dexter_task_per_1k` and `e2e_dexter_category_3`."""
        dexter_filter_keys = ("region", "city", "dexter", "data_status")
        cat3_filter_keys = ("region", "dexter")
        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]

        # Strict dc_mapping parent-child resolution when filtering by source_dc
        dexter_filters = {k: clean_filters[k] for k in dexter_filter_keys if k in clean_filters}
        if "source_dc" in clean_filters and "dexter" not in dexter_filters:
            src_vals = self._parse_filter_values(clean_filters["source_dc"]) or set()
            mapped_dexs: Set[str] = set()
            for sv in src_vals:
                mapped_dexs.update(self._get_canonical_dexters_for_source_dc(sv))
            if not mapped_dexs:
                dexter_filters["source_dc"] = clean_filters["source_dc"]

        need_cat3 = fetch_cat3 or ("category_3" in clean_filters)
        cat3_filters = {k: clean_filters[k] for k in cat3_filter_keys if k in clean_filters}
        if need_cat3 and "source_dc" in clean_filters and "dexter" not in cat3_filters:
            src_vals = self._parse_filter_values(clean_filters["source_dc"]) or set()
            mapped_dexs = set()
            for sv in src_vals:
                mapped_dexs.update(self._get_canonical_dexters_for_source_dc(sv))
            if not mapped_dexs:
                cat3_filters["source_dc"] = clean_filters["source_dc"]

        dex_select = "report_date,region,city,source_dc,dexter,ofd,forward_task,ofp,reverse_task,data_status"
        cat3_select = "report_date,region,source_dc,dexter,category_3,task_count"

        snap_hit = self._slice_hot_snapshot(start_date, end_date, need_cat3=need_cat3)
        if snap_hit is not None:
            raw_dex_snap, raw_cat_snap = snap_hit
            dexter_rows = (
                self._filter_rows_by_cf(raw_dex_snap, dexter_filters, tuple(dexter_filters.keys()))
                if dexter_filters
                else list(raw_dex_snap)
            )
            raw_cat3_rows = (
                (
                    self._filter_rows_by_cf(raw_cat_snap, cat3_filters, tuple(cat3_filters.keys()))
                    if cat3_filters
                    else list(raw_cat_snap)
                )
                if need_cat3
                else []
            )
        elif need_cat3:
            with ThreadPoolExecutor(max_workers=2) as executor:
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=dexter_filters or None,
                        select_cols=dex_select,
                    ),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=cat3_filters or None,
                        select_cols=cat3_select,
                    ),
                    order="report_date.asc,dexter.asc,category_3.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                dexter_rows = fut_dex.result()
                raw_cat3_rows = fut_cat.result()
        else:
            dexter_rows = self._paginated_get(
                "e2e_dexter_task_per_1k",
                params=self._build_query_params(
                    start_date=start_date,
                    end_date=end_date,
                    filters=dexter_filters or None,
                    select_cols=dex_select,
                ),
                order="report_date.asc,dexter.asc,id.asc",
                limit=100000,
                offset=0,
            )
            raw_cat3_rows = []

        dexter_rows = self._filter_rows_by_cf(
            self._enrich_al_cl_rows(dexter_rows, by_dexter, by_source_dc, dexter_to_src),
            clean_filters,
            ("source_dc", "al", "cl"),
        )

        cat3_rows: List[Dict[str, Any]] = []
        if need_cat3:
            cat3_rows = self._prepare_cat3_rows(
                raw_cat3_rows, by_dexter, by_source_dc, clean_filters, leg_filter
            )
            cat3_rows = self._filter_rows_by_cf(cat3_rows, clean_filters, ("source_dc",))
            if "city" in clean_filters:
                cat3_rows = self._cross_filter_cat3_by_dexter(cat3_rows, dexter_rows)
            if "category_3" in clean_filters:
                cat_pairs = {
                    (
                        normalize_iso_date(r.get("report_date")) or "",
                        _to_clean_str(r.get("dexter")) or "",
                    )
                    for r in cat3_rows
                }
                dexter_rows = [
                    r
                    for r in dexter_rows
                    if (
                        normalize_iso_date(r.get("report_date")) or "",
                        _to_clean_str(r.get("dexter")) or "",
                    )
                    in cat_pairs
                ]
            if "data_status" in clean_filters:
                cat3_rows = self._cross_filter_cat3_by_dexter(cat3_rows, dexter_rows)

        if not fetch_cat3:
            cat3_rows = []
        return dexter_rows, cat3_rows, by_dexter, by_source_dc

    def get_e2e_filters(
        self,
        start_date: Any = None,
        end_date: Any = None,
    ) -> Dict[str, List[str]]:
        """
        Return sorted unique filter options (`regions`, `als`, `cls`, `source_dcs`,
        `dexters`, `categories`, `data_statuses`, `statuses`) across
        `e2e_dexter_task_per_1k`, `e2e_dexter_category_3`, and lightweight rows
        of `e2e_raw_data` (with `al` / `cl` resolved from `dc_mapping`,
        deduplicating `category_3` case-insensitively; DELAYED_DELIVERY rows
        and categories are included and count toward FORWARD).
        """
        empty: Dict[str, List[str]] = {
            "regions": [],
            "als": [],
            "cls": [],
            "source_dcs": [],
            "dexters": [],
            "categories": [],
            "data_statuses": [],
            "statuses": [],
        }
        if not self.is_configured():
            return empty

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        cache_key = ("get_e2e_filters", s_iso, e_iso)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        snap_hit = self._slice_hot_snapshot(s_iso, e_iso, need_cat3=True)
        if snap_hit is not None:
            dexter_rows, cat3_rows = snap_hit
        else:
            def _date_params(select_cols: str) -> List[Tuple[str, str]]:
                params: List[Tuple[str, str]] = [("select", select_cols)]
                if s_iso:
                    params.append(("report_date", f"gte.{s_iso}"))
                if e_iso:
                    params.append(("report_date", f"lte.{e_iso}"))
                return params

            with ThreadPoolExecutor(max_workers=2) as executor:
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=_date_params("region,source_dc,dexter,data_status"),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=_date_params("region,source_dc,dexter,category_3"),
                    order="report_date.asc,dexter.asc,category_3.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                dexter_rows = fut_dex.result()
                cat3_rows = fut_cat.result()

        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        dexter_rows = self._enrich_al_cl_rows(dexter_rows, by_dexter, by_source_dc, dexter_to_src)
        cat3_canon = _build_case_canonical_map(
            (_normalize_cat3_str(r.get("category_3")), 1) for r in cat3_rows
        )
        cat3_rows = [
            {
                **r,
                "category_3": cat3_canon.get(
                    _normalize_cat3_str(r.get("category_3")).casefold(),
                    _normalize_cat3_str(r.get("category_3")),
                ),
            }
            for r in self._enrich_al_cl_rows(cat3_rows, by_dexter, by_source_dc, dexter_to_src)
        ]

        sets: Dict[str, Set[str]] = {k: set() for k in empty}

        def _collect(rows: List[Dict[str, Any]], col_map: Tuple[Tuple[str, str], ...]) -> None:
            for r in rows:
                for src_col, out_key in col_map:
                    val = _to_clean_str(r.get(src_col))
                    if not val:
                        continue
                    if out_key == "categories" and _is_delayed_category3(val):
                        continue
                    sets[out_key].add(val)

        _collect(
            dexter_rows,
            (
                ("region", "regions"),
                ("al", "als"),
                ("cl", "cls"),
                ("source_dc", "source_dcs"),
                ("dexter", "dexters"),
                ("data_status", "data_statuses"),
            ),
        )
        _collect(
            cat3_rows,
            (
                ("region", "regions"),
                ("al", "als"),
                ("cl", "cls"),
                ("source_dc", "source_dcs"),
                ("dexter", "dexters"),
                ("category_3", "categories"),
            ),
        )

        return self._cache_set(cache_key, {k: sorted(v) for k, v in sets.items()})

    def get_escalation_summary(
        self,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        compact: bool = False,
    ) -> Dict[str, Any]:
        """
        Aggregate `e2e_task_per_1k`, `e2e_dexter_task_per_1k`, and
        `e2e_dexter_category_3` over the requested date range and filters into
        `summary`, `by_region`, `by_cl`, `by_al`, `by_source_dc`, `by_dexter`,
        `by_category_3`, `daily_trend`, `weekly_trend`, `monthly_trend`,
        `region_daily_trend`, and `cat3_daily_trend` (strictly excluding `DELAYED_DELIVERY`).

        When `compact=True`, `by_dexter` rows omit redundant fields (`city`, and
        zero-valued `imd_count`, `pndwh_count`, `top_category_count`) while keeping
        every row and required summary/filter field.
        """
        def _compact_response(payload: Dict[str, Any]) -> Dict[str, Any]:
            if not compact:
                return payload
            slim_dexter: List[Dict[str, Any]] = []
            for r in payload.get("by_dexter", []):
                fwd_ei = r.get("fwd_task_per_1k")
                rev_ei = r.get("rev_task_per_1k")
                row: Dict[str, Any] = {
                    "region": r.get("region", ""),
                    "cl": r.get("cl", ""),
                    "al": r.get("al", ""),
                    "source_dc": r.get("source_dc", ""),
                    "dexter": r.get("dexter", ""),
                    "data_status": r.get("data_status", ""),
                    "is_parent_dc": bool(r.get("is_parent_dc")),
                    "ofd": r.get("ofd", 0),
                    "forward_task": r.get("forward_task", 0),
                    "ofp": r.get("ofp", 0),
                    "reverse_task": r.get("reverse_task", 0),
                    "fwd_task_per_1k": round(fwd_ei, 2) if isinstance(fwd_ei, float) else fwd_ei,
                    "rev_task_per_1k": round(rev_ei, 2) if isinstance(rev_ei, float) else rev_ei,
                    "total_tasks": r.get("total_tasks", 0),
                    "top_category_3": r.get("top_category_3", ""),
                }
                imd_v = r.get("imd_count") or 0
                if imd_v:
                    row["imd_count"] = imd_v
                pndwh_v = r.get("pndwh_count") or 0
                if pndwh_v:
                    row["pndwh_count"] = pndwh_v
                top_cnt_v = r.get("top_category_count") or 0
                if top_cnt_v:
                    row["top_category_count"] = top_cnt_v
                slim_dexter.append(row)
            return {**payload, "by_dexter": slim_dexter}

        empty_summary = self._empty_escalation_summary_kpis()
        if not self.is_configured():
            return {
                "success": False,
                "summary": empty_summary,
                "by_region": [],
                "by_cl": [],
                "by_al": [],
                "by_source_dc": [],
                "by_dexter": [],
                "by_category_3": [],
                "daily_trend": [],
                "weekly_trend": [],
                "monthly_trend": [],
                "region_daily_trend": [],
                "cat3_daily_trend": [],
            }

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        clean_filters = self._clean_filters_dict(filters)
        cache_key = (
            "get_escalation_summary",
            s_iso,
            e_iso,
            self._cache_filters_key(clean_filters),
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return _compact_response(cached)
        leg_raw = (_to_clean_str(clean_filters.get("leg")) or "").upper()
        leg_filter = leg_raw if leg_raw in ("FORWARD", "REVERSE") else None

        dexter_rows, cat3_rows, by_dexter, by_source_dc = self._load_scoped_dexter_and_cat3(
            start_date=start_date,
            end_date=end_date,
            clean_filters=clean_filters,
            leg_filter=leg_filter,
            fetch_cat3=True,
        )

        has_sub_dc_filter = any(
            k in clean_filters
            for k in ("region", "city", "al", "cl", "dexter", "data_status", "category_3")
        )
        task_1k_rows: List[Dict[str, Any]] = []
        if not dexter_rows and not has_sub_dc_filter:
            task1k_filters = (
                {"source_dc": clean_filters["source_dc"]} if "source_dc" in clean_filters else None
            )
            task_1k_rows = self._paginated_get(
                "e2e_task_per_1k",
                params=self._build_query_params(
                    start_date=start_date, end_date=end_date, filters=task1k_filters
                ),
                order="report_date.asc,source_dc.asc,id.asc",
                limit=100000,
                offset=0,
            )

        kpi_source_rows = dexter_rows if dexter_rows else task_1k_rows

        # Metadata lookup and dexter count per source_dc from dexter_rows/cat3_rows
        dc_meta: Dict[str, Dict[str, str]] = {}
        dc_dexters: Dict[str, Set[str]] = {}
        for r in dexter_rows or cat3_rows:
            src_dc = _to_clean_str(r.get("source_dc"))
            if not src_dc:
                continue
            entry = dc_meta.setdefault(src_dc, {"region": "", "al": "", "cl": ""})
            for fld in ("region", "al", "cl"):
                if not entry[fld]:
                    entry[fld] = _to_clean_str(r.get(fld)) or ""
        for r in dexter_rows:
            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            dex = _to_clean_str(r.get("dexter"))
            if dex:
                dc_dexters.setdefault(src_dc, set()).add(dex)

        # Category 3 counters by dimension
        reg_cats = self._build_cat_counters(cat3_rows, lambda r: _to_clean_str(r.get("region")) or "Unassigned")
        cl_cats = self._build_cat_counters(cat3_rows, lambda r: _to_clean_str(r.get("cl")) or "Unassigned")
        al_cats = self._build_cat_counters(cat3_rows, lambda r: _to_clean_str(r.get("al")) or "Unassigned")
        dc_cats = self._build_cat_counters(cat3_rows, lambda r: _to_clean_str(r.get("source_dc")) or "Unassigned")
        dex_cats = self._build_cat_counters(cat3_rows, lambda r: _to_clean_str(r.get("dexter")) or "")

        # 1. Summary KPIs
        summary = self._build_kpi_summary(kpi_source_rows, dexter_rows, cat3_rows, leg_filter)

        # 2. by_region, by_cl, by_al (from dexter_rows)
        reg_buckets: Dict[str, Dict[str, Any]] = {}
        cl_buckets: Dict[str, Dict[str, Any]] = {}
        al_buckets: Dict[str, Dict[str, Any]] = {}
        reg_daily_buckets: Dict[Tuple[str, str], Dict[str, Any]] = {}

        for r in dexter_rows:
            ofd, fwd, ofp, rev = self._leg_task_counts(r, leg_filter)
            reg = _to_clean_str(r.get("region")) or "Unassigned"
            al = _to_clean_str(r.get("al")) or "Unassigned"
            cl = _to_clean_str(r.get("cl")) or "Unassigned"
            dex = _to_clean_str(r.get("dexter"))
            src_dc = _to_clean_str(r.get("source_dc"))
            d_iso = normalize_iso_date(r.get("report_date"))

            rb = reg_buckets.setdefault(
                reg,
                {
                    "region": reg,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                    "_dexters": set(),
                    "_dcs": set(),
                },
            )
            rb["ofd"] += ofd
            rb["forward_task"] += fwd
            rb["ofp"] += ofp
            rb["reverse_task"] += rev
            if dex:
                rb["_dexters"].add(dex)
            if src_dc:
                rb["_dcs"].add(src_dc)

            cb = cl_buckets.setdefault(
                cl,
                {
                    "cl": cl,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                    "_regions": set(),
                    "_als": set(),
                    "_dcs": set(),
                    "_dexters": set(),
                },
            )
            cb["ofd"] += ofd
            cb["forward_task"] += fwd
            cb["ofp"] += ofp
            cb["reverse_task"] += rev
            if reg and reg != "Unassigned":
                cb["_regions"].add(reg)
            if al and al.casefold() != "unassigned":
                cb["_als"].add(al)
            if src_dc:
                cb["_dcs"].add(src_dc)
            if dex:
                cb["_dexters"].add(dex)

            ab = al_buckets.setdefault(
                al,
                {
                    "al": al,
                    "cl": cl,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                    "_regions": set(),
                    "_dcs": set(),
                    "_dexters": set(),
                },
            )
            if ab["cl"] == "Unassigned" and cl != "Unassigned":
                ab["cl"] = cl
            ab["ofd"] += ofd
            ab["forward_task"] += fwd
            ab["ofp"] += ofp
            ab["reverse_task"] += rev
            if reg and reg != "Unassigned":
                ab["_regions"].add(reg)
            if src_dc:
                ab["_dcs"].add(src_dc)
            if dex:
                ab["_dexters"].add(dex)

            if d_iso:
                rdb = reg_daily_buckets.setdefault(
                    (d_iso, reg),
                    {
                        "report_date": d_iso,
                        "region": reg,
                        "ofd": 0,
                        "forward_task": 0,
                        "ofp": 0,
                        "reverse_task": 0,
                    },
                )
                rdb["ofd"] += ofd
                rdb["forward_task"] += fwd
                rdb["ofp"] += ofp
                rdb["reverse_task"] += rev

        by_region = []
        for b in reg_buckets.values():
            tot = b["forward_task"] + b["reverse_task"]
            reg_ctr = reg_cats.get(b["region"])
            top_cat, top_cnt = self._top_category_for(reg_ctr)
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(reg_ctr)
            by_region.append(
                {
                    "region": b["region"],
                    "ofd": b["ofd"],
                    "forward_task": b["forward_task"],
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "ofp": b["ofp"],
                    "reverse_task": b["reverse_task"],
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": tot,
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                    "dexter_count": len(b["_dexters"]),
                    "source_dc_count": len(b["_dcs"]),
                    "top_category_3": top_cat,
                    "top_category_count": top_cnt,
                }
            )
        by_region.sort(key=lambda x: (-x["total_tasks"], x["region"]))

        by_cl = []
        for b in cl_buckets.values():
            tot = b["forward_task"] + b["reverse_task"]
            cl_ctr = cl_cats.get(b["cl"])
            top_cat, top_cnt = self._top_category_for(cl_ctr)
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(cl_ctr)
            by_cl.append(
                {
                    "cl": b["cl"],
                    "regions": sorted(b["_regions"]),
                    "al_count": len(b["_als"]),
                    "source_dc_count": len(b["_dcs"]),
                    "dexter_count": len(b["_dexters"]),
                    "ofd": b["ofd"],
                    "forward_task": b["forward_task"],
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "ofp": b["ofp"],
                    "reverse_task": b["reverse_task"],
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": tot,
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                    "top_category_3": top_cat,
                    "top_category_count": top_cnt,
                }
            )
        by_cl.sort(key=lambda x: (-x["total_tasks"], x["cl"]))

        by_al = []
        for b in al_buckets.values():
            tot = b["forward_task"] + b["reverse_task"]
            al_ctr = al_cats.get(b["al"])
            top_cat, top_cnt = self._top_category_for(al_ctr)
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(al_ctr)
            by_al.append(
                {
                    "al": b["al"],
                    "cl": b["cl"],
                    "regions": sorted(b["_regions"]),
                    "source_dc_count": len(b["_dcs"]),
                    "dexter_count": len(b["_dexters"]),
                    "ofd": b["ofd"],
                    "forward_task": b["forward_task"],
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "ofp": b["ofp"],
                    "reverse_task": b["reverse_task"],
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": tot,
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                    "top_category_3": top_cat,
                    "top_category_count": top_cnt,
                }
            )
        by_al.sort(key=lambda x: (-x["total_tasks"], x["al"]))

        region_daily_trend = []
        for key_dt_reg in sorted(reg_daily_buckets.keys()):
            b = reg_daily_buckets[key_dt_reg]
            region_daily_trend.append(
                {
                    **b,
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": b["forward_task"] + b["reverse_task"],
                }
            )

        # 3. by_source_dc
        dc_buckets: Dict[str, Dict[str, Any]] = {}
        for r in kpi_source_rows:
            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            meta = dc_meta.get(src_dc, {})
            mapped_al, mapped_cl = self._resolve_al_cl(None, src_dc, by_dexter, by_source_dc)
            ofd, fwd, ofp, rev = self._leg_task_counts(r, leg_filter)
            b = dc_buckets.setdefault(
                src_dc,
                {
                    "source_dc": src_dc,
                    "region": _to_clean_str(r.get("region")) or meta.get("region") or "",
                    "al": _to_clean_str(r.get("al")) or meta.get("al") or mapped_al,
                    "cl": _to_clean_str(r.get("cl")) or meta.get("cl") or mapped_cl,
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                },
            )
            b["ofd"] += ofd
            b["forward_task"] += fwd
            b["ofp"] += ofp
            b["reverse_task"] += rev

        by_source_dc = []
        for b in dc_buckets.values():
            tot = b["forward_task"] + b["reverse_task"]
            dc_ctr = dc_cats.get(b["source_dc"])
            top_cat, top_cnt = self._top_category_for(dc_ctr)
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(dc_ctr)
            src_name = b["source_dc"]
            all_dex_set = dc_dexters.get(src_name, set())
            child_cnt = sum(1 for d in all_dex_set if d.casefold() != src_name.casefold())
            by_source_dc.append(
                {
                    **b,
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": tot,
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                    "dexter_count": len(all_dex_set),
                    "child_dexter_count": child_cnt,
                    "top_category_3": top_cat,
                    "top_category_count": top_cnt,
                }
            )
        by_source_dc.sort(key=lambda x: (-x["total_tasks"], x["source_dc"]))

        # 4. by_dexter
        dex_buckets: Dict[str, Dict[str, Any]] = {}
        for r in dexter_rows:
            dex = _to_clean_str(r.get("dexter"))
            if not dex:
                continue
            ofd, fwd, ofp, rev = self._leg_task_counts(r, leg_filter)
            b = dex_buckets.setdefault(
                dex,
                {
                    "dexter": dex,
                    "source_dc": _to_clean_str(r.get("source_dc")) or "",
                    "region": _to_clean_str(r.get("region")) or "",
                    "city": _to_clean_str(r.get("city")) or "",
                    "al": _to_clean_str(r.get("al")) or "",
                    "cl": _to_clean_str(r.get("cl")) or "",
                    "data_status": _to_clean_str(r.get("data_status")) or "",
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                },
            )
            for fld in ("source_dc", "region", "city", "al", "cl", "data_status"):
                if not b[fld] and _to_clean_str(r.get(fld)):
                    b[fld] = _to_clean_str(r.get(fld)) or ""
            b["ofd"] += ofd
            b["forward_task"] += fwd
            b["ofp"] += ofp
            b["reverse_task"] += rev

        by_dexter = []
        for b in dex_buckets.values():
            tot = b["forward_task"] + b["reverse_task"]
            dex_ctr = dex_cats.get(b["dexter"])
            top_cat, top_cnt = self._top_category_for(dex_ctr)
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(dex_ctr)
            is_parent_dc = bool(
                b["dexter"]
                and b["source_dc"]
                and b["dexter"].casefold() == b["source_dc"].casefold()
            )
            by_dexter.append(
                {
                    **b,
                    "is_parent_dc": is_parent_dc,
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": tot,
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                    "top_category_3": top_cat,
                    "top_category_count": top_cnt,
                }
            )
        by_dexter.sort(key=lambda x: (-x["total_tasks"], x["dexter"]))

        # 5. by_category_3, daily_trend, weekly_trend, monthly_trend, cat3_daily_trend
        by_category_3 = self._build_by_category_3(cat3_rows, summary["total_cat3_tasks"])
        daily_trend = self._build_daily_trend(kpi_source_rows, cat3_rows, leg_filter)
        weekly_trend = self._build_weekly_trend(daily_trend)
        monthly_trend = self._build_monthly_trend(daily_trend, kpi_source_rows, dexter_rows)
        cat3_daily_trend = self._build_cat3_daily_trend(daily_trend, cat3_rows, by_category_3)

        full_payload = self._cache_set(
            cache_key,
            {
                "success": True,
                "summary": summary,
                "by_region": by_region,
                "by_cl": by_cl,
                "by_al": by_al,
                "by_source_dc": by_source_dc,
                "by_dexter": by_dexter,
                "by_category_3": by_category_3,
                "daily_trend": daily_trend,
                "weekly_trend": weekly_trend,
                "monthly_trend": monthly_trend,
                "region_daily_trend": region_daily_trend,
                "cat3_daily_trend": cat3_daily_trend,
            },
        )
        return _compact_response(full_payload)

    def get_escalation_matrix(
        self,
        dimension: str = "region",
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Build a Category 3 x Entity matrix from `e2e_dexter_category_3`
        for `dimension` in `{"region", "cl", "al", "source_dc", "dexter"}`,
        strictly excluding `DELAYED_DELIVERY`.
        """
        valid_dims = ("region", "cl", "al", "source_dc", "dexter")
        dim = (dimension or "region").strip().lower()
        if dim not in valid_dims:
            raise ValueError(
                f"Unsupported matrix dimension {dimension!r}; expected one of {valid_dims}"
            )

        if not self.is_configured():
            return {
                "success": False,
                "dimension": dim,
                "columns": [],
                "rows": [],
                "col_totals": {},
                "grand_total": 0,
            }

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        clean_filters = self._clean_filters_dict(filters)
        cache_key = (
            "get_escalation_matrix",
            dim,
            s_iso,
            e_iso,
            self._cache_filters_key(clean_filters),
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached
        leg_raw = (_to_clean_str(clean_filters.get("leg")) or "").upper()
        leg_filter = leg_raw if leg_raw in ("FORWARD", "REVERSE") else None

        cat3_filter_keys = ("region", "source_dc", "dexter")
        cat3_filters = {k: clean_filters[k] for k in cat3_filter_keys if k in clean_filters}

        cat3_select = "report_date,region,source_dc,dexter,category_3,task_count"
        need_dex = ("data_status" in clean_filters) or ("city" in clean_filters) or (dim == "dexter")
        dex_filter_keys = ("region", "city", "source_dc", "dexter", "data_status")
        dexter_filters = {k: clean_filters[k] for k in dex_filter_keys if k in clean_filters}

        snap_hit = self._slice_hot_snapshot(start_date, end_date, need_cat3=True)
        if snap_hit is not None:
            raw_dex_snap, raw_cat_snap = snap_hit
            raw_cat3_rows = (
                self._filter_rows_by_cf(raw_cat_snap, cat3_filters, tuple(cat3_filters.keys()))
                if cat3_filters
                else list(raw_cat_snap)
            )
            dexter_rows = (
                (
                    self._filter_rows_by_cf(raw_dex_snap, dexter_filters, tuple(dexter_filters.keys()))
                    if dexter_filters
                    else list(raw_dex_snap)
                )
                if need_dex
                else []
            )
        elif need_dex:
            with ThreadPoolExecutor(max_workers=2) as executor:
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=cat3_filters or None,
                        select_cols=cat3_select,
                    ),
                    order="report_date.asc,dexter.asc,category_3.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=dexter_filters or None,
                        select_cols="report_date,region,city,source_dc,dexter,data_status",
                    ),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                raw_cat3_rows = fut_cat.result()
                dexter_rows = fut_dex.result()
        else:
            raw_cat3_rows = self._paginated_get(
                "e2e_dexter_category_3",
                params=self._build_query_params(
                    start_date=start_date,
                    end_date=end_date,
                    filters=cat3_filters or None,
                    select_cols=cat3_select,
                ),
                order="report_date.asc,dexter.asc,category_3.asc,id.asc",
                limit=100000,
                offset=0,
            )
            dexter_rows = []

        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        cat3_rows = self._prepare_cat3_rows(
            raw_cat3_rows, by_dexter, by_source_dc, clean_filters, leg_filter
        )

        city_by_dex: Dict[str, str] = {}
        hier_by_src: Dict[str, Dict[str, str]] = {}
        if need_dex:
            for dr in dexter_rows:
                dx_l = (_to_clean_str(dr.get("dexter")) or "").lower()
                ct_v = _to_clean_str(dr.get("city"))
                if dx_l and ct_v and dx_l not in city_by_dex:
                    city_by_dex[dx_l] = ct_v
        if dim == "dexter":
            hier_by_src = self._load_dc_hierarchy_map()

        if "data_status" in clean_filters or "city" in clean_filters:
            dexter_rows = self._filter_rows_by_cf(
                self._enrich_al_cl_rows(dexter_rows, by_dexter, by_source_dc, dexter_to_src),
                clean_filters,
                ("al", "cl"),
            )
            cat3_rows = self._cross_filter_cat3_by_dexter(cat3_rows, dexter_rows)

        col_totals_ctr: Counter = Counter()
        entity_buckets: Dict[str, Dict[str, Any]] = {}

        for r in cat3_rows:
            cat3 = _to_clean_str(r.get("category_3"))
            cnt = _to_clean_int(r.get("task_count")) or 0
            if not cat3 or cnt <= 0:
                continue

            reg = _to_clean_str(r.get("region")) or "Unassigned"
            cl = _to_clean_str(r.get("cl")) or "Unassigned"
            al = _to_clean_str(r.get("al")) or "Unassigned"
            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            dex = _to_clean_str(r.get("dexter")) or "Unassigned"
            city = (
                _to_clean_str(r.get("city"))
                or city_by_dex.get(dex.lower())
                or (
                    (hier_by_src.get(src_dc.lower()) or hier_by_src.get(normalize_dc_code(src_dc).lower()) or {}).get("city", "")
                    if hier_by_src
                    else ""
                )
            )

            if dim == "region":
                entity = reg
            elif dim == "cl":
                entity = cl
            elif dim == "al":
                entity = al
            elif dim == "source_dc":
                entity = src_dc
            else:
                entity = dex

            eb = entity_buckets.setdefault(
                entity,
                {
                    "entity": entity,
                    "counts": Counter(),
                    "total": 0,
                    "_regions": set(),
                    "_cl": cl,
                    "_al": al,
                    "_source_dc": src_dc,
                    "_region": reg,
                    "_city": city,
                },
            )
            if reg and reg != "Unassigned":
                eb["_regions"].add(reg)
            if eb["_cl"] == "Unassigned" and cl != "Unassigned":
                eb["_cl"] = cl
            if eb["_al"] == "Unassigned" and al != "Unassigned":
                eb["_al"] = al
            if eb["_region"] == "Unassigned" and reg != "Unassigned":
                eb["_region"] = reg
            if not eb["_city"] and city:
                eb["_city"] = city

            eb["counts"][cat3] += cnt
            eb["total"] += cnt
            col_totals_ctr[cat3] += cnt

        columns = [
            cat for cat, _ in sorted(col_totals_ctr.items(), key=lambda kv: (-kv[1], kv[0]))
        ]
        col_totals = {cat: col_totals_ctr[cat] for cat in columns}
        grand_total = sum(col_totals.values())

        rows: List[Dict[str, Any]] = []
        for eb in entity_buckets.values():
            if dim == "region":
                meta: Dict[str, Any] = {}
            elif dim == "cl":
                meta = {"regions": sorted(eb["_regions"])}
            elif dim == "al":
                meta = {"cl": eb["_cl"], "regions": sorted(eb["_regions"])}
            elif dim == "source_dc":
                meta = {"region": eb["_region"], "al": eb["_al"], "cl": eb["_cl"]}
            else:
                meta = {
                    "source_dc": eb["_source_dc"],
                    "region": eb["_region"],
                    "city": eb["_city"],
                    "al": eb["_al"],
                    "cl": eb["_cl"],
                }

            counts_ordered = {
                cat: eb["counts"][cat] for cat in columns if eb["counts"].get(cat, 0) > 0
            }
            rows.append(
                {
                    "entity": eb["entity"],
                    "meta": meta,
                    "counts": counts_ordered,
                    "total": eb["total"],
                }
            )
        rows.sort(key=lambda x: (-x["total"], x["entity"]))

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "dimension": dim,
                "columns": columns,
                "rows": rows,
                "col_totals": col_totals,
                "grand_total": grand_total,
            },
        )

    def _load_d1_agent_ofd_ofp_maps(
        self,
        start_date: Any = None,
        end_date: Any = None,
        casper_ids: Optional[Sequence[str]] = None,
        agent_names: Optional[Sequence[str]] = None,
        limit: int = 100000,
    ) -> Tuple[
        Dict[Tuple[str, str, str], Tuple[int, int]],
        Dict[Tuple[str, str], Tuple[int, int]],
        Dict[Tuple[str, str, str], Tuple[int, int]],
    ]:
        """
        Load per-day agent OFD/OFP from `d1_agent_view` indexed by:
          1) exact `(report_date, casper_fhr_id, dc.lower())`
          2) fallback `(report_date, casper_fhr_id)`
          3) fallback `(report_date, agent_name.lower(), dc.lower())`
        """
        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        clean_cids = sorted(
            {
                c.strip()
                for c in (casper_ids or [])
                if c and c.strip() and c.strip().upper() != "NA"
            }
        )
        clean_names = sorted(
            {
                n.strip()
                for n in (agent_names or [])
                if n and n.strip() and n.strip().upper() != "NA"
            }
        )
        is_scoped_names_only = (not clean_cids) and bool(clean_names) and len(clean_names) <= 150

        # Reuse cached full-range map when available (turns 3–8s HTTPS scans into <5ms hits)
        full_cache_key = (s_iso, e_iso)
        if s_iso and e_iso and (not clean_cids or len(clean_cids) > 800) and not is_scoped_names_only:
            with self._cache_lock:
                cache = getattr(self, "_d1_agent_maps_cache", None)
                if cache is not None:
                    entry = cache.get(full_cache_key)
                    if entry is not None:
                        exp, cached_maps = entry
                        if time.monotonic() < exp:
                            return cached_maps
                        cache.pop(full_cache_key, None)

        by_cid_dc: Dict[Tuple[str, str, str], List[int]] = {}
        by_cid: Dict[Tuple[str, str], List[int]] = {}
        by_name_dc: Dict[Tuple[str, str, str], List[int]] = {}
        select_cols = "report_date,casper_fhr_id,agent_name,dc,ofd,ofp"

        d1_rows: List[Dict[str, Any]] = []
        used_full_range = False
        query_specs: List[Tuple[str, List[str], int]] = []
        if clean_cids and len(clean_cids) <= 800:
            for idx in range(0, len(clean_cids), 100):
                query_specs.append(("casper_fhr_id", clean_cids[idx : idx + 100], 50000))
            if clean_names and len(clean_names) <= 150:
                for idx in range(0, len(clean_names), 50):
                    query_specs.append(("agent_name", clean_names[idx : idx + 50], 20000))
        elif is_scoped_names_only:
            for idx in range(0, len(clean_names), 50):
                query_specs.append(("agent_name", clean_names[idx : idx + 50], 20000))
        else:
            used_full_range = True
            d1_rows = self._paginated_get(
                "d1_agent_view",
                params=self._build_query_params(
                    start_date=start_date,
                    end_date=end_date,
                    select_cols=select_cols,
                ),
                order="report_date.asc,id.asc",
                limit=limit,
                offset=0,
            )

        if query_specs:
            def _fetch_d1_chunk(spec: Tuple[str, List[str], int]) -> List[Dict[str, Any]]:
                col_name, chunk_vals, chunk_limit = spec
                return self._paginated_get(
                    "d1_agent_view",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters={col_name: self._postgrest_in_expr(chunk_vals)},
                        select_cols=select_cols,
                    ),
                    order="report_date.asc,id.asc",
                    limit=chunk_limit,
                    offset=0,
                )

            if len(query_specs) == 1:
                d1_rows.extend(_fetch_d1_chunk(query_specs[0]))
            else:
                with ThreadPoolExecutor(max_workers=4) as executor:
                    for batch in executor.map(_fetch_d1_chunk, query_specs):
                        d1_rows.extend(batch)

        seen_keys: Set[Tuple[str, str, str, str]] = set()
        for r in d1_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            cid = _to_clean_str(r.get("casper_fhr_id")) or ""
            nm = (_to_clean_str(r.get("agent_name")) or "").lower()
            dc_l = (_to_clean_str(r.get("dc")) or "").lower()
            ofd = _to_clean_int(r.get("ofd")) or 0
            ofp = _to_clean_int(r.get("ofp")) or 0
            dedup_k = (d_iso, cid, nm, dc_l)
            if dedup_k in seen_keys:
                continue
            seen_keys.add(dedup_k)

            if cid and cid.upper() != "NA":
                k1 = (d_iso, cid, dc_l)
                acc1 = by_cid_dc.setdefault(k1, [0, 0])
                acc1[0] += ofd
                acc1[1] += ofp

                k2 = (d_iso, cid)
                acc2 = by_cid.setdefault(k2, [0, 0])
                acc2[0] += ofd
                acc2[1] += ofp
            if nm:
                k3 = (d_iso, nm, dc_l)
                acc3 = by_name_dc.setdefault(k3, [0, 0])
                acc3[0] += ofd
                acc3[1] += ofp

        result_maps = (
            {k: (v[0], v[1]) for k, v in by_cid_dc.items()},
            {k: (v[0], v[1]) for k, v in by_cid.items()},
            {k: (v[0], v[1]) for k, v in by_name_dc.items()},
        )
        if used_full_range and s_iso and e_iso and self._analytics_cache_ttl > 0:
            with self._cache_lock:
                cache = getattr(self, "_d1_agent_maps_cache", None)
                if cache is None:
                    cache = {}
                    self._d1_agent_maps_cache = cache
                # Bound cache to 3 date windows so Render Free 512 MB RAM stays lean
                if len(cache) >= 3 and full_cache_key not in cache:
                    oldest_key = next(iter(cache))
                    cache.pop(oldest_key, None)
                cache[full_cache_key] = (time.monotonic() + self._analytics_cache_ttl, result_maps)
        return result_maps

    @staticmethod
    def _match_agent_day_ofd_ofp(
        d_iso: str,
        casper: str,
        agent_name: str,
        dc_val: str,
        by_cid_dc: Dict[Tuple[str, str, str], Tuple[int, int]],
        by_cid: Dict[Tuple[str, str], Tuple[int, int]],
        by_name_dc: Dict[Tuple[str, str, str], Tuple[int, int]],
        claimed_cid_dc: Set[Tuple[str, str, str]],
        claimed_cid: Set[Tuple[str, str]],
        claimed_name_dc: Set[Tuple[str, str, str]],
    ) -> Tuple[int, int]:
        """Match a single agent-day-dc row against `d1_agent_view` without double-counting."""
        cid = (casper or "").strip()
        dc_l = (dc_val or "").strip().lower()
        nm_l = (agent_name or "").strip().lower()
        if cid and cid.upper() != "NA":
            k1 = (d_iso, cid, dc_l)
            if k1 in by_cid_dc:
                if k1 in claimed_cid_dc:
                    return 0, 0
                claimed_cid_dc.add(k1)
                claimed_cid.add((d_iso, cid))
                return by_cid_dc[k1]
            k2 = (d_iso, cid)
            if k2 in by_cid:
                if k2 in claimed_cid:
                    return 0, 0
                claimed_cid.add(k2)
                return by_cid[k2]
        if nm_l:
            k3 = (d_iso, nm_l, dc_l)
            if k3 in by_name_dc:
                if k3 in claimed_name_dc:
                    return 0, 0
                claimed_name_dc.add(k3)
                return by_name_dc[k3]
        return 0, 0

    def _resolve_anchor_iso(self, anchor_date: Any = None) -> str:
        """Resolve an anchor ISO date, defaulting to latest ingested date (or yesterday IST)."""
        anchor_iso = normalize_iso_date(anchor_date) if anchor_date else None
        if not anchor_iso:
            ingested = self.list_ingested_dates(limit=10)
            done = [r for r in ingested if str(r.get("status") or "done").lower() == "done"]
            usable = done or ingested
            if usable:
                anchor_iso = normalize_iso_date(usable[0].get("report_date"))
        if not anchor_iso:
            anchor_iso = (datetime.now(_IST_TZ).date() - timedelta(days=1)).isoformat()
        return anchor_iso

    @staticmethod
    def _period_defs_for_anchor(
        anchor_iso: str,
    ) -> Tuple[Dict[str, Tuple[str, str]], str, str]:
        """Return `(period_defs, fetch_start, fetch_end)` for today/yesterday/Sun-Sat this_week."""
        anchor_dt = date.fromisoformat(anchor_iso)
        yest_dt = anchor_dt - timedelta(days=1)
        diff_to_sun = (anchor_dt.weekday() + 1) % 7
        this_sun = anchor_dt - timedelta(days=diff_to_sun)
        this_sat = this_sun + timedelta(days=6)
        period_defs: Dict[str, Tuple[str, str]] = {
            "today": (anchor_iso, anchor_iso),
            "yesterday": (yest_dt.isoformat(), yest_dt.isoformat()),
            "this_week": (this_sun.isoformat(), this_sat.isoformat()),
        }
        return period_defs, min(this_sun, yest_dt).isoformat(), anchor_iso

    def _enrich_agents_period_ofd_ofp(
        self,
        agents: List[Dict[str, Any]],
        anchor_iso: str,
        period_defs: Dict[str, Tuple[str, str]],
        p_start: str,
        p_end: str,
        dc_field: str = "dexter",
        clone: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        Attach scoped raw `ofd` and `ofp` counts from `d1_agent_view` to each returned
        agent's `period_ei` cells (`today`, `yesterday`, `this_week`).

        NEVER computes or attaches individual agent `fwd_ei` or `rev_ei`.
        NEVER scans the full `d1_agent_view` table: queries are strictly scoped to the
        unique non-`NA` `casper_fhr_id`s (and `agent_name`s for `NA` rows) of `agents`.
        """
        if not agents:
            return agents

        target_agents: List[Dict[str, Any]] = []
        for ag in agents:
            ag_copy = dict(ag) if clone else ag
            raw_pei = ag.get("period_ei") if isinstance(ag.get("period_ei"), dict) else {}
            new_pei: Dict[str, Dict[str, Any]] = {}
            for pk in period_defs:
                src_cell = raw_pei.get(pk) if isinstance(raw_pei.get(pk), dict) else {}
                cell = dict(src_cell) if clone else src_cell
                cell.pop("fwd_ei", None)
                cell.pop("rev_ei", None)
                cell["ofd"] = 0
                cell["ofp"] = 0
                new_pei[pk] = cell
            ag_copy["period_ei"] = new_pei
            target_agents.append(ag_copy)

        if not self.is_configured():
            return target_agents

        clean_cids = sorted(
            {
                cid
                for cid in ((_to_clean_str(ag.get("casper_fhr_id")) or "") for ag in target_agents)
                if cid and cid.upper() != "NA"
            }
        )
        na_names = sorted(
            {
                nm
                for nm in (
                    (_to_clean_str(ag.get("agent_name")) or "")
                    for ag in target_agents
                    if (_to_clean_str(ag.get("casper_fhr_id")) or "NA").upper() == "NA"
                )
                if nm and nm.upper() != "NA"
            }
        )
        if not clean_cids and not na_names:
            return target_agents

        can_cache_maps = len(clean_cids) <= 800 and len(na_names) <= 150
        maps_cache_key = (
            "_d1_period_ofd_ofp",
            anchor_iso,
            p_start,
            p_end,
            tuple(clean_cids),
            tuple(na_names),
        )
        hit = False
        cached_maps = None
        if can_cache_maps and self._analytics_cache_ttl > 0 and not self._is_cache_bypassed():
            now_m = time.monotonic()
            with self._cache_lock:
                entry = self._d1_period_maps_cache.get(maps_cache_key)
                if entry is not None:
                    exp, val = entry
                    if now_m < exp:
                        self._d1_period_maps_cache.move_to_end(maps_cache_key)
                        hit, cached_maps = True, val
                    else:
                        self._d1_period_maps_cache.pop(maps_cache_key, None)
        if hit and cached_maps is not None:
            by_cid_dc, by_cid, by_name_dc = cached_maps
        else:
            if len(clean_cids) <= 800 and len(na_names) <= 150:
                maps = self._load_d1_agent_ofd_ofp_maps(
                    start_date=p_start,
                    end_date=p_end,
                    casper_ids=clean_cids,
                    agent_names=na_names or None,
                )
            else:
                merged_cid_dc: Dict[Tuple[str, str, str], Tuple[int, int]] = {}
                merged_cid: Dict[Tuple[str, str], Tuple[int, int]] = {}
                merged_name_dc: Dict[Tuple[str, str, str], Tuple[int, int]] = {}
                for i in range(0, len(clean_cids), 500):
                    m1, m2, m3 = self._load_d1_agent_ofd_ofp_maps(
                        start_date=p_start,
                        end_date=p_end,
                        casper_ids=clean_cids[i : i + 500],
                    )
                    merged_cid_dc.update(m1)
                    merged_cid.update(m2)
                    merged_name_dc.update(m3)
                for i in range(0, len(na_names), 150):
                    m1, m2, m3 = self._load_d1_agent_ofd_ofp_maps(
                        start_date=p_start,
                        end_date=p_end,
                        casper_ids=[],
                        agent_names=na_names[i : i + 150],
                    )
                    merged_cid_dc.update(m1)
                    merged_cid.update(m2)
                    merged_name_dc.update(m3)
                maps = (merged_cid_dc, merged_cid, merged_name_dc)
            if can_cache_maps and self._analytics_cache_ttl > 0:
                exp = time.monotonic() + self._analytics_cache_ttl
                with self._cache_lock:
                    self._d1_period_maps_cache[maps_cache_key] = (exp, maps)
                    self._d1_period_maps_cache.move_to_end(maps_cache_key)
                    while len(self._d1_period_maps_cache) > 12:
                        self._d1_period_maps_cache.popitem(last=False)
            by_cid_dc, by_cid, by_name_dc = maps

        period_dates = sorted(
            {
                k[0]
                for mp in (by_cid_dc, by_cid, by_name_dc)
                for k in mp.keys()
                if p_start <= k[0] <= p_end
            }
        )
        if not period_dates:
            return target_agents

        date_pks = {
            d_iso: [pk for pk, (ps, pe) in period_defs.items() if ps <= d_iso <= pe]
            for d_iso in period_dates
        }
        claimed_cid_dc: Set[Tuple[str, str, str]] = set()
        claimed_cid: Set[Tuple[str, str]] = set()
        claimed_name_dc: Set[Tuple[str, str, str]] = set()
        exact_matched: Set[Tuple[str, int]] = set()

        # Pass 1: exact (d_iso, casper_fhr_id, dc.lower()) matches first
        for d_iso in period_dates:
            pks = date_pks[d_iso]
            if not pks:
                continue
            for idx, ag in enumerate(target_agents):
                cid = (_to_clean_str(ag.get("casper_fhr_id")) or "").strip()
                if not cid or cid.upper() == "NA":
                    continue
                dc_val = (_to_clean_str(ag.get(dc_field)) or "").strip()
                if (d_iso, cid, dc_val.lower()) not in by_cid_dc:
                    continue
                nm = (_to_clean_str(ag.get("agent_name")) or "").strip()
                ofd_v, ofp_v = self._match_agent_day_ofd_ofp(
                    d_iso,
                    cid,
                    nm,
                    dc_val,
                    by_cid_dc,
                    by_cid,
                    by_name_dc,
                    claimed_cid_dc,
                    claimed_cid,
                    claimed_name_dc,
                )
                exact_matched.add((d_iso, idx))
                if ofd_v or ofp_v:
                    p_ei = ag["period_ei"]
                    for pk in pks:
                        cell = p_ei[pk]
                        cell["ofd"] += int(ofd_v)
                        cell["ofp"] += int(ofp_v)

        # Pass 2: fallback (d_iso, casper_fhr_id) and (d_iso, agent_name.lower(), dc.lower())
        for d_iso in period_dates:
            pks = date_pks[d_iso]
            if not pks:
                continue
            for idx, ag in enumerate(target_agents):
                if (d_iso, idx) in exact_matched:
                    continue
                cid = (_to_clean_str(ag.get("casper_fhr_id")) or "").strip()
                nm = (_to_clean_str(ag.get("agent_name")) or "").strip()
                dc_val = (_to_clean_str(ag.get(dc_field)) or "").strip()
                ofd_v, ofp_v = self._match_agent_day_ofd_ofp(
                    d_iso,
                    cid,
                    nm,
                    dc_val,
                    by_cid_dc,
                    by_cid,
                    by_name_dc,
                    claimed_cid_dc,
                    claimed_cid,
                    claimed_name_dc,
                )
                if ofd_v or ofp_v:
                    p_ei = ag["period_ei"]
                    for pk in pks:
                        cell = p_ei[pk]
                        cell["ofd"] += int(ofd_v)
                        cell["ofp"] += int(ofp_v)

        return target_agents

    def _build_top_agents(
        self,
        start_date: Any = None,
        end_date: Any = None,
        dexter: Optional[str] = None,
        source_dc: Optional[str] = None,
        dexters: Optional[List[str]] = None,
        limit: int = 100,
        anchor_date: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Top agents by total escalation task count for a Dexter hub or Source DC (counts only, no individual EI)."""
        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        anchor_iso = self._resolve_anchor_iso(anchor_date)
        dx_key = tuple(sorted(dexters)) if dexters else None
        cache_key = (
            "_build_top_agents",
            s_iso,
            e_iso,
            dexter or "",
            source_dc or "",
            dx_key,
            int(limit),
            anchor_iso,
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        period_defs, p_start, p_end = self._period_defs_for_anchor(anchor_iso)
        fetch_start = min(s_iso, p_start) if s_iso else None
        fetch_end = max(e_iso, p_end) if e_iso else None

        db_filters: Dict[str, Any] = {}
        if dexter:
            db_filters["dc"] = f"eq.{_to_clean_str(dexter)}"
        elif dexters:
            db_filters["dc"] = self._postgrest_in_expr(dexters)
        elif source_dc:
            db_filters["source_dc"] = f"eq.{_to_clean_str(source_dc)}"
        rows = self._paginated_get(
            "e2e_agent_tasks",
            params=self._build_query_params(
                start_date=fetch_start,
                end_date=fetch_end,
                filters=db_filters or None,
                select_cols="report_date,casper_fhr_id,agent_name,source_dc,dc,forward_task,reverse_task,total_task,cat3_counts",
            ),
            order="report_date.asc,id.asc",
            limit=200000,
            offset=0,
        )

        def _empty_pcell() -> Dict[str, int]:
            return {
                "ofd": 0,
                "ofp": 0,
                "fwd": 0,
                "rev": 0,
                "total": 0,
                "imd_count": 0,
                "pndwh_count": 0,
                "delayed_3bd_count": 0,
            }

        buckets: Dict[Tuple[str, str], Dict[str, Any]] = {}
        period_ei_acc: Dict[Tuple[str, str], Dict[str, Dict[str, int]]] = {}
        grand_total = 0
        for r in rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            agent = _to_clean_str(r.get("agent_name"))
            if not agent or agent.upper() == "NA":
                continue
            casper = _to_clean_str(r.get("casper_fhr_id")) or "NA"
            dc_v = _to_clean_str(r.get("dc")) or ""
            fwd = _to_clean_int(r.get("forward_task")) or 0
            rev = _to_clean_int(r.get("reverse_task")) or 0
            tot = fwd + rev
            cats = _parse_cat3_counts(r.get("cat3_counts"))
            key = (casper, agent)

            pks = [pk for pk, (ps, pe) in period_defs.items() if ps <= d_iso <= pe]
            if pks:
                imd_v = 0
                pnd_v = 0
                d3b_v = 0
                for ck, cv in cats.items():
                    cnt = _to_clean_int(cv) or 0
                    if cnt <= 0:
                        continue
                    cf = _normalize_cat3_str(ck).casefold()
                    if cf == _IMD_CATEGORY_KEY:
                        imd_v += cnt
                    elif cf == _PNDWH_CATEGORY_KEY:
                        pnd_v += cnt
                    elif cf == _DELAYED_3BD_CATEGORY_KEY:
                        d3b_v += cnt
                pm = period_ei_acc.setdefault(key, {pk: _empty_pcell() for pk in period_defs})
                for pk in pks:
                    c = pm[pk]
                    c["fwd"] += fwd
                    c["rev"] += rev
                    c["total"] += tot
                    c["imd_count"] += imd_v
                    c["pndwh_count"] += pnd_v
                    c["delayed_3bd_count"] += d3b_v

            in_range = (s_iso is None or d_iso >= s_iso) and (e_iso is None or d_iso <= e_iso)
            if not in_range or tot <= 0:
                continue
            grand_total += tot
            b = buckets.get(key)
            if b is None:
                b = {
                    "casper_fhr_id": casper,
                    "agent_name": agent,
                    "source_dc": _to_clean_str(r.get("source_dc")) or "",
                    "dexter": dc_v,
                    "forward_task": 0,
                    "reverse_task": 0,
                    "total_task": 0,
                    "_cats": Counter(),
                }
                buckets[key] = b
            if not b["source_dc"]:
                b["source_dc"] = _to_clean_str(r.get("source_dc")) or ""
            if not b["dexter"]:
                b["dexter"] = dc_v
            b["forward_task"] += fwd
            b["reverse_task"] += rev
            b["total_task"] += tot
            for ck, cv in cats.items():
                nc = _normalize_cat3_str(ck)
                cnt = _to_clean_int(cv) or 0
                if nc and cnt > 0:
                    b["_cats"][nc] += cnt

        ranked = sorted(
            buckets.values(),
            key=lambda x: (-x["total_task"], -x["forward_task"], x["agent_name"]),
        )[: max(1, int(limit))]

        out: List[Dict[str, Any]] = []
        for idx, b in enumerate(ranked, start=1):
            top_cat, top_cnt = self._top_category_for(b["_cats"])
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(b["_cats"])
            delayed_3bd_cnt = _delayed_3bd_count_from_counter(b["_cats"])
            pm = period_ei_acc.get((b["casper_fhr_id"], b["agent_name"]))
            p_ei = (
                {pk: dict(pm[pk]) for pk in period_defs}
                if pm is not None
                else {pk: _empty_pcell() for pk in period_defs}
            )
            out.append(
                {
                    "rank": idx,
                    "casper_fhr_id": b["casper_fhr_id"],
                    "agent_name": b["agent_name"],
                    "source_dc": b["source_dc"],
                    "dexter": b["dexter"],
                    "ofd": 0,
                    "ofp": 0,
                    "forward_task": b["forward_task"],
                    "fwd_task_per_1k": None,
                    "reverse_task": b["reverse_task"],
                    "rev_task_per_1k": None,
                    "total_task": b["total_task"],
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                    "delayed_3bd_count": delayed_3bd_cnt,
                    "share_pct": round((b["total_task"] / grand_total) * 100.0, 2)
                    if grand_total > 0
                    else 0.0,
                    "top_category_3": top_cat,
                    "top_category_count": top_cnt,
                    "period_ei": p_ei,
                }
            )
        out = self._enrich_agents_period_ofd_ofp(
            out,
            anchor_iso=anchor_iso,
            period_defs=period_defs,
            p_start=p_start,
            p_end=p_end,
            dc_field="dexter",
            clone=False,
        )
        return self._cache_set(cache_key, out)

    def get_escalation_hub_detail(
        self,
        dexter: str,
        start_date: Any = None,
        end_date: Any = None,
        raw_limit: int = 500,
        anchor_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Fetch hub-level KPIs, daily/weekly trends, Category 3 breakdown (delayed
        categories count as FORWARD), top agents, and recent raw tickets for a single
        `dexter` hub.
        """
        dexter_clean = _to_clean_str(dexter)
        if not dexter_clean:
            raise ValueError("dexter is required")

        empty_summary = self._empty_escalation_summary_kpis()
        if not self.is_configured():
            return {
                "success": False,
                "dexter": dexter_clean,
                "hub": {"dexter": dexter_clean},
                "summary": empty_summary,
                "daily_trend": [],
                "weekly_trend": [],
                "by_category_3": [],
                "top_agents": [],
                "raw_rows": [],
                "raw_count": 0,
            }

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        a_iso = normalize_iso_date(anchor_date) if anchor_date else None
        cache_key = ("get_escalation_hub_detail", dexter_clean.casefold(), s_iso, e_iso, int(raw_limit), a_iso)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        eq_filter = {"dexter": f"eq.{dexter_clean}"}
        snap_hit = self._slice_hot_snapshot(start_date, end_date, need_cat3=True)
        if snap_hit is not None:
            raw_dex_snap, raw_cat_snap = snap_hit
            dex_cf = dexter_clean.casefold()
            dexter_rows = [r for r in raw_dex_snap if (_to_clean_str(r.get("dexter")) or "").casefold() == dex_cf]
            raw_cat3_rows = [r for r in raw_cat_snap if (_to_clean_str(r.get("dexter")) or "").casefold() == dex_cf]
            with ThreadPoolExecutor(max_workers=2) as executor:
                fut_raw = (
                    executor.submit(
                        self._paginated_get,
                        "e2e_raw_data",
                        params=self._build_query_params(
                            start_date=start_date,
                            end_date=end_date,
                            filters={"dexter": f"eq.{dexter_clean}"},
                        ),
                        order="report_date.desc,id.desc",
                        limit=raw_limit,
                        offset=0,
                    )
                    if int(raw_limit) > 0
                    else None
                )
                fut_ag = executor.submit(
                    self._build_top_agents,
                    start_date=start_date,
                    end_date=end_date,
                    dexter=dexter_clean,
                    limit=500,
                    anchor_date=a_iso,
                )
                raw_rows = fut_raw.result() if fut_raw is not None else []
                top_agents = fut_ag.result()
        else:
            with ThreadPoolExecutor(max_workers=4) as executor:
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=eq_filter,
                        select_cols="report_date,region,city,source_dc,dexter,ofd,forward_task,ofp,reverse_task,data_status",
                    ),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=eq_filter,
                        select_cols="report_date,region,city,source_dc,dexter,category_3,task_count",
                    ),
                    order="report_date.asc,dexter.asc,category_3.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_raw = (
                    executor.submit(
                        self._paginated_get,
                        "e2e_raw_data",
                        params=self._build_query_params(
                            start_date=start_date,
                            end_date=end_date,
                            filters={"dexter": f"eq.{dexter_clean}"},
                        ),
                        order="report_date.desc,id.desc",
                        limit=raw_limit,
                        offset=0,
                    )
                    if int(raw_limit) > 0
                    else None
                )
                fut_ag = executor.submit(
                    self._build_top_agents,
                    start_date=start_date,
                    end_date=end_date,
                    dexter=dexter_clean,
                    limit=500,
                    anchor_date=a_iso,
                )
                dexter_rows = fut_dex.result()
                raw_cat3_rows = fut_cat.result()
                raw_rows = fut_raw.result() if fut_raw is not None else []
                top_agents = fut_ag.result()

        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        dexter_rows = self._enrich_al_cl_rows(dexter_rows, by_dexter, by_source_dc, dexter_to_src)
        cat3_rows = self._prepare_cat3_rows(
            raw_cat3_rows, by_dexter, by_source_dc, {}, None
        )
        raw_rows = self._enrich_al_cl_rows(raw_rows, by_dexter, by_source_dc, dexter_to_src)

        first_row = (
            dexter_rows[0]
            if dexter_rows
            else (cat3_rows[0] if cat3_rows else (raw_rows[0] if raw_rows else {}))
        )
        canonical_src = dexter_to_src.get(dexter_clean.lower()) or _to_clean_str(first_row.get("source_dc")) or ""
        mapped_al, mapped_cl = self._resolve_al_cl(
            dexter_clean, canonical_src, by_dexter, by_source_dc
        )
        hub_meta = {
            "dexter": dexter_clean,
            "source_dc": canonical_src,
            "is_parent_dc": bool(canonical_src and dexter_clean.casefold() == canonical_src.casefold()),
            "region": _to_clean_str(first_row.get("region")) or "",
            "city": _to_clean_str(first_row.get("city")) or "",
            "al": _to_clean_str(first_row.get("al")) or mapped_al,
            "cl": _to_clean_str(first_row.get("cl")) or mapped_cl,
            "data_status": _to_clean_str(first_row.get("data_status")) or "",
        }

        summary = self._build_kpi_summary(dexter_rows, dexter_rows, cat3_rows, None)
        daily_trend = self._build_daily_trend(dexter_rows, cat3_rows, None)
        weekly_trend = self._build_weekly_trend(daily_trend)
        by_category_3 = self._build_by_category_3(cat3_rows, summary["total_cat3_tasks"])

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "dexter": dexter_clean,
                "hub": hub_meta,
                "summary": summary,
                "daily_trend": daily_trend,
                "weekly_trend": weekly_trend,
                "by_category_3": by_category_3,
                "top_agents": top_agents,
                "raw_rows": raw_rows,
                "raw_count": len(raw_rows),
            },
        )

    def get_source_dc_detail(
        self,
        source_dc: str,
        start_date: Any = None,
        end_date: Any = None,
        raw_limit: int = 500,
        anchor_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Full Source DC profile: KPIs, trends, cat3, child Dexters, top agents, raw tickets."""
        src_clean = _to_clean_str(source_dc)
        if not src_clean:
            raise ValueError("source_dc is required")

        empty_summary = self._empty_escalation_summary_kpis()
        empty_resp = {
            "success": False,
            "source_dc": src_clean,
            "meta": {"source_dc": src_clean},
            "summary": empty_summary,
            "daily_trend": [],
            "weekly_trend": [],
            "by_category_3": [],
            "dexters": [],
            "top_agents": [],
            "raw_rows": [],
            "raw_count": 0,
        }
        if not self.is_configured():
            return empty_resp

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        a_iso = normalize_iso_date(anchor_date) if anchor_date else None
        cache_key = ("get_source_dc_detail", src_clean.casefold(), s_iso, e_iso, int(raw_limit), a_iso)
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        canonical_dexters = self._get_canonical_dexters_for_source_dc(src_clean)
        # Strictly scope Source DC detail to its dc_mapping children (plus self if mapped).
        eq_filter = (
            {"dexter": self._postgrest_in_expr(canonical_dexters)}
            if canonical_dexters
            else {"source_dc": f"eq.{src_clean}"}
        )
        snap_hit = self._slice_hot_snapshot(start_date, end_date, need_cat3=True)
        if snap_hit is not None:
            raw_dex_snap, raw_cat_snap = snap_hit
            if canonical_dexters:
                dex_set = {d.casefold() for d in canonical_dexters}
                dexter_rows = [r for r in raw_dex_snap if (_to_clean_str(r.get("dexter")) or "").casefold() in dex_set]
                raw_cat3_rows = [r for r in raw_cat_snap if (_to_clean_str(r.get("dexter")) or "").casefold() in dex_set]
            else:
                src_cf = src_clean.casefold()
                dexter_rows = [r for r in raw_dex_snap if (_to_clean_str(r.get("source_dc")) or "").casefold() == src_cf]
                raw_cat3_rows = [r for r in raw_cat_snap if (_to_clean_str(r.get("source_dc")) or "").casefold() == src_cf]
            with ThreadPoolExecutor(max_workers=2) as executor:
                fut_raw = (
                    executor.submit(
                        self._paginated_get,
                        "e2e_raw_data",
                        params=self._build_query_params(
                            start_date=start_date,
                            end_date=end_date,
                            filters=eq_filter,
                        ),
                        order="report_date.desc,id.desc",
                        limit=raw_limit,
                        offset=0,
                    )
                    if int(raw_limit) > 0
                    else None
                )
                fut_ag = executor.submit(
                    self._build_top_agents,
                    start_date=start_date,
                    end_date=end_date,
                    source_dc=None if canonical_dexters else src_clean,
                    dexters=canonical_dexters or None,
                    limit=500,
                    anchor_date=a_iso,
                )
                raw_rows = fut_raw.result() if fut_raw is not None else []
                top_agents = fut_ag.result()
        else:
            with ThreadPoolExecutor(max_workers=4) as executor:
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=eq_filter,
                        select_cols="report_date,region,city,source_dc,dexter,ofd,forward_task,ofp,reverse_task,data_status",
                    ),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=self._build_query_params(
                        start_date=start_date,
                        end_date=end_date,
                        filters=eq_filter,
                        select_cols="report_date,region,city,source_dc,dexter,category_3,task_count",
                    ),
                    order="report_date.asc,dexter.asc,category_3.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_raw = (
                    executor.submit(
                        self._paginated_get,
                        "e2e_raw_data",
                        params=self._build_query_params(
                            start_date=start_date,
                            end_date=end_date,
                            filters=eq_filter,
                        ),
                        order="report_date.desc,id.desc",
                        limit=raw_limit,
                        offset=0,
                    )
                    if int(raw_limit) > 0
                    else None
                )
                fut_ag = executor.submit(
                    self._build_top_agents,
                    start_date=start_date,
                    end_date=end_date,
                    source_dc=None if canonical_dexters else src_clean,
                    dexters=canonical_dexters or None,
                    limit=500,
                    anchor_date=a_iso,
                )
                dexter_rows = fut_dex.result()
                raw_cat3_rows = fut_cat.result()
                raw_rows = fut_raw.result() if fut_raw is not None else []
                top_agents = fut_ag.result()

        dexter_rows = self._enrich_al_cl_rows(dexter_rows, by_dexter, by_source_dc, dexter_to_src)
        cat3_rows = self._prepare_cat3_rows(raw_cat3_rows, by_dexter, by_source_dc, {}, None)
        raw_rows = self._enrich_al_cl_rows(raw_rows, by_dexter, by_source_dc, dexter_to_src)
        dex_cats = self._build_cat_counters(cat3_rows, lambda r: _to_clean_str(r.get("dexter")) or "")

        first_row = (
            dexter_rows[0]
            if dexter_rows
            else (cat3_rows[0] if cat3_rows else (raw_rows[0] if raw_rows else {}))
        )
        mapped_al, mapped_cl = self._resolve_al_cl(
            None, src_clean, by_dexter, by_source_dc
        )
        meta = {
            "source_dc": src_clean,
            "region": _to_clean_str(first_row.get("region")) or "",
            "city": _to_clean_str(first_row.get("city")) or "",
            "al": _to_clean_str(first_row.get("al")) or mapped_al,
            "cl": _to_clean_str(first_row.get("cl")) or mapped_cl,
            "child_dexter_count": sum(
                1 for d in canonical_dexters if d.casefold() != src_clean.casefold()
            ),
        }

        dex_buckets: Dict[str, Dict[str, Any]] = {}
        for r in dexter_rows:
            dex = _to_clean_str(r.get("dexter"))
            if not dex:
                continue
            b = dex_buckets.setdefault(
                dex,
                {
                    "dexter": dex,
                    "source_dc": src_clean,
                    "is_parent_dc": dex.casefold() == src_clean.casefold(),
                    "region": _to_clean_str(r.get("region")) or "",
                    "city": _to_clean_str(r.get("city")) or "",
                    "data_status": _to_clean_str(r.get("data_status")) or "",
                    "ofd": 0,
                    "forward_task": 0,
                    "ofp": 0,
                    "reverse_task": 0,
                },
            )
            for fld in ("region", "city", "data_status"):
                if not b[fld] and _to_clean_str(r.get(fld)):
                    b[fld] = _to_clean_str(r.get(fld)) or ""
            ofd, fwd, ofp, rev = self._leg_task_counts(r, None)
            b["ofd"] += ofd
            b["forward_task"] += fwd
            b["ofp"] += ofp
            b["reverse_task"] += rev
        dexters = []
        for b in dex_buckets.values():
            imd_cnt, pndwh_cnt = _tracked_counts_from_counter(dex_cats.get(b["dexter"]))
            dexters.append(
                {
                    **b,
                    "fwd_task_per_1k": self._rate_1k(b["forward_task"], b["ofd"]),
                    "rev_task_per_1k": self._rate_1k(b["reverse_task"], b["ofp"]),
                    "total_tasks": b["forward_task"] + b["reverse_task"],
                    "imd_count": imd_cnt,
                    "pndwh_count": pndwh_cnt,
                }
            )
        dexters.sort(key=lambda x: (-x["total_tasks"], x["dexter"]))

        summary = self._build_kpi_summary(dexter_rows, dexter_rows, cat3_rows, None)
        daily_trend = self._build_daily_trend(dexter_rows, cat3_rows, None)
        weekly_trend = self._build_weekly_trend(daily_trend)
        by_category_3 = self._build_by_category_3(cat3_rows, summary["total_cat3_tasks"])

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "source_dc": src_clean,
                "meta": meta,
                "summary": summary,
                "daily_trend": daily_trend,
                "weekly_trend": weekly_trend,
                "by_category_3": by_category_3,
                "dexters": dexters,
                "top_agents": top_agents,
                "raw_rows": raw_rows,
                "raw_count": len(raw_rows),
            },
        )

    def get_category_3_detail(
        self,
        category_3: str,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        raw_limit: int = 500,
        anchor_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Detailed Category 3 profile across Pan-India, Region, CL, AL, Source DC (hub-wise),
        Dexter, individual Agents (top 50 with inline `period_ei`), daily trend, and recent tickets.
        """
        cat_clean = _normalize_cat3_str(category_3)
        if not cat_clean:
            raise ValueError("category_3 is required")

        cat_cf = cat_clean.casefold()
        leg_val = _resolve_category3_leg(cat_clean)
        is_delayed = _is_delayed_category3(cat_clean)
        a_iso = normalize_iso_date(anchor_date) if anchor_date else None
        empty_resp: Dict[str, Any] = {
            "success": False,
            "category_3": cat_clean,
            "leg": leg_val,
            "is_delayed": is_delayed,
            "summary": {
                "task_count": 0,
                "share_pct": 0.0,
                "total_all_tasks": 0,
                "total_ofd": 0,
                "total_ofp": 0,
                "ei_per_1k": None,
                "region_count": 0,
                "cl_count": 0,
                "al_count": 0,
                "source_dc_count": 0,
                "dexter_count": 0,
                "agent_count": 0,
                "dates_count": 0,
            },
            "daily_trend": [],
            "by_region": [],
            "by_cl": [],
            "by_al": [],
            "by_source_dc": [],
            "by_dexter": [],
            "top_agents": [],
            "raw_rows": [],
            "raw_count": 0,
        }
        if not self.is_configured():
            return empty_resp

        clean_filters = self._clean_filters_dict(filters)
        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        cache_key = (
            "get_category_3_detail",
            cat_cf,
            s_iso,
            e_iso,
            self._cache_filters_key(clean_filters),
            int(raw_limit),
            a_iso,
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        dex_vol_filters = {
            k: clean_filters[k]
            for k in ("region", "cl", "al", "source_dc", "dexter", "data_status")
            if k in clean_filters
        }
        dex_rows, all_cat3_rows, _, _ = self._load_scoped_dexter_and_cat3(
            start_date=start_date,
            end_date=end_date,
            clean_filters=dex_vol_filters,
            leg_filter=None,
            fetch_cat3=True,
        )

        # Total tasks across all non-excluded categories for share_pct
        total_all_tasks = sum(_to_clean_int(r.get("task_count")) or 0 for r in all_cat3_rows)
        matched_cat3 = [
            r for r in all_cat3_rows
            if (_normalize_cat3_str(r.get("category_3")) or "").casefold() == cat_cf
        ]
        # Keep display casing from actual data if available
        if matched_cat3:
            cat_clean = _to_clean_str(matched_cat3[0].get("category_3")) or cat_clean
            leg_val = _resolve_category3_leg(cat_clean)
            is_delayed = _is_delayed_category3(cat_clean)

        # Aggregate denominator volumes from dex_rows across all hierarchy dimensions
        pan_vol = [0, 0]
        reg_vol: Dict[str, List[int]] = {}
        cl_vol: Dict[str, List[int]] = {}
        al_vol: Dict[str, List[int]] = {}
        dc_vol: Dict[str, List[int]] = {}
        dex_vol: Dict[str, List[int]] = {}
        day_vol: Dict[str, List[int]] = {}
        for r in dex_rows:
            ofd_r, _, ofp_r, _ = self._leg_task_counts(r, None)
            pan_vol[0] += ofd_r
            pan_vol[1] += ofp_r
            rg_k = _to_clean_str(r.get("region")) or "Unassigned"
            cl_k = _to_clean_str(r.get("cl")) or "Unassigned"
            al_k = _to_clean_str(r.get("al")) or "Unassigned"
            dc_k = _to_clean_str(r.get("source_dc")) or "Unassigned"
            dx_k = _to_clean_str(r.get("dexter")) or ""
            dt_k = normalize_iso_date(r.get("report_date")) or ""
            for mp, kk in (
                (reg_vol, rg_k),
                (cl_vol, cl_k),
                (al_vol, al_k),
                (dc_vol, dc_k),
                (dex_vol, dx_k),
                (day_vol, dt_k),
            ):
                if not kk:
                    continue
                acc = mp.setdefault(kk, [0, 0])
                acc[0] += ofd_r
                acc[1] += ofp_r

        # Aggregate matched Category 3 counts across every hierarchy level
        city_by_dex: Dict[str, str] = {}
        for dr in dex_rows:
            dx_l = (_to_clean_str(dr.get("dexter")) or "").lower()
            ct_v = _to_clean_str(dr.get("city"))
            if dx_l and ct_v and dx_l not in city_by_dex:
                city_by_dex[dx_l] = ct_v
        hier_by_src = self._load_dc_hierarchy_map()

        reg_b: Dict[str, Dict[str, Any]] = {}
        cl_b: Dict[str, Dict[str, Any]] = {}
        al_b: Dict[str, Dict[str, Any]] = {}
        dc_b: Dict[str, Dict[str, Any]] = {}
        dex_b: Dict[str, Dict[str, Any]] = {}
        day_b: Dict[str, int] = {}
        cat_total = 0

        for r in matched_cat3:
            cnt = _to_clean_int(r.get("task_count")) or 0
            if cnt <= 0:
                continue
            cat_total += cnt
            rg_k = _to_clean_str(r.get("region")) or "Unassigned"
            cl_k = _to_clean_str(r.get("cl")) or "Unassigned"
            al_k = _to_clean_str(r.get("al")) or "Unassigned"
            dc_k = _to_clean_str(r.get("source_dc")) or "Unassigned"
            dx_k = _to_clean_str(r.get("dexter")) or dc_k
            city_k = (
                _to_clean_str(r.get("city"))
                or city_by_dex.get(dx_k.lower())
                or (hier_by_src.get(dc_k.lower()) or hier_by_src.get(normalize_dc_code(dc_k).lower()) or {}).get("city", "")
            )
            dt_k = normalize_iso_date(r.get("report_date")) or ""

            rb = reg_b.setdefault(rg_k, {"region": rg_k, "task_count": 0, "_cls": set(), "_als": set(), "_dcs": set(), "_dexters": set()})
            rb["task_count"] += cnt
            rb["_cls"].add(cl_k); rb["_als"].add(al_k); rb["_dcs"].add(dc_k); rb["_dexters"].add(dx_k)

            cb = cl_b.setdefault(cl_k, {"cl": cl_k, "task_count": 0, "_regions": set(), "_als": set(), "_dcs": set(), "_dexters": set()})
            cb["task_count"] += cnt
            cb["_regions"].add(rg_k); cb["_als"].add(al_k); cb["_dcs"].add(dc_k); cb["_dexters"].add(dx_k)

            ab = al_b.setdefault(al_k, {"al": al_k, "cl": cl_k, "task_count": 0, "_regions": set(), "_dcs": set(), "_dexters": set()})
            if ab["cl"] == "Unassigned" and cl_k != "Unassigned":
                ab["cl"] = cl_k
            ab["task_count"] += cnt
            ab["_regions"].add(rg_k); ab["_dcs"].add(dc_k); ab["_dexters"].add(dx_k)

            sb = dc_b.setdefault(dc_k, {"source_dc": dc_k, "region": rg_k, "al": al_k, "cl": cl_k, "task_count": 0, "_dexters": set()})
            sb["task_count"] += cnt
            sb["_dexters"].add(dx_k)

            xb = dex_b.setdefault(dx_k, {"dexter": dx_k, "source_dc": dc_k, "region": rg_k, "city": city_k, "al": al_k, "cl": cl_k, "task_count": 0})
            xb["task_count"] += cnt

            if dt_k:
                day_b[dt_k] = day_b.get(dt_k, 0) + cnt

        def _denom_for(vp: Tuple[int, int] | List[int]) -> int:
            return int(vp[1]) if leg_val == "REVERSE" else int(vp[0])

        def _build_dim_rows(buckets: Dict[str, Dict[str, Any]], vol_map: Dict[str, List[int]], key_field: str) -> List[Dict[str, Any]]:
            out = []
            for k, b in buckets.items():
                vp = vol_map.get(k, [0, 0])
                ofd_v, ofp_v = int(vp[0]), int(vp[1])
                den = _denom_for(vp)
                row: Dict[str, Any] = {
                    **{fk: fv for fk, fv in b.items() if not fk.startswith("_")},
                    "ofd": ofd_v,
                    "ofp": ofp_v,
                    "ei_per_1k": self._rate_1k(b["task_count"], den) if den > 0 else None,
                    "share_pct": round((b["task_count"] / cat_total) * 100.0, 2) if cat_total > 0 else 0.0,
                }
                if "_regions" in b:
                    row["regions"] = sorted(x for x in b["_regions"] if x and x != "Unassigned")
                if "_cls" in b:
                    row["cl_count"] = len(b["_cls"])
                if "_als" in b:
                    row["al_count"] = len(b["_als"])
                if "_dcs" in b:
                    row["source_dc_count"] = len(b["_dcs"])
                if "_dexters" in b:
                    row["dexter_count"] = len(b["_dexters"])
                out.append(row)
            out.sort(key=lambda x: (-x["task_count"], str(x.get(key_field) or "")))
            return out

        by_region = _build_dim_rows(reg_b, reg_vol, "region")
        by_cl = _build_dim_rows(cl_b, cl_vol, "cl")
        by_al = _build_dim_rows(al_b, al_vol, "al")
        by_source_dc = _build_dim_rows(dc_b, dc_vol, "source_dc")
        by_dexter = _build_dim_rows(dex_b, dex_vol, "dexter")

        daily_trend = []
        for dt_k in sorted(set(day_vol.keys()) | set(day_b.keys())):
            vp = day_vol.get(dt_k, [0, 0])
            tc = day_b.get(dt_k, 0)
            den = _denom_for(vp)
            daily_trend.append(
                {
                    "report_date": dt_k,
                    "task_count": tc,
                    "ofd": int(vp[0]),
                    "ofp": int(vp[1]),
                    "ei_per_1k": self._rate_1k(tc, den) if den > 0 else None,
                }
            )

        # Agent breakdown for this Category 3 (lean top 50 with inline period_ei; reuses preloaded dex_rows)
        agent_filters = {**dex_vol_filters, "category_3": cat_clean}
        agent_data = self.get_agent_analytics(
            start_date=start_date,
            end_date=end_date,
            granularity="daily",
            filters=agent_filters,
            limit=50,
            offset=0,
            include_period_ei=True,
            anchor_date=a_iso,
            lean=True,
            _preloaded_dex_rows=dex_rows,
        )
        ag_total = (
            int((agent_data.get("summary") or {}).get("total_tasks") or 0)
            or sum(a.get("total_task", 0) for a in agent_data.get("agents", []))
            or cat_total
        )
        top_agents = []
        for idx, ag in enumerate(agent_data.get("agents", []), start=1):
            tot_a = int(ag.get("total_task") or 0)
            ag_item: Dict[str, Any] = {
                "rank": idx,
                "casper_fhr_id": ag.get("casper_fhr_id") or "NA",
                "agent_name": ag.get("agent_name") or "Unknown",
                "source_dc": ag.get("source_dc") or "",
                "dexter": ag.get("dc") or "",
                "ofd": int(ag.get("ofd") or 0),
                "ofp": int(ag.get("ofp") or 0),
                "forward_task": int(ag.get("forward_task") or 0),
                "fwd_task_per_1k": ag.get("fwd_task_per_1k"),
                "reverse_task": int(ag.get("reverse_task") or 0),
                "rev_task_per_1k": ag.get("rev_task_per_1k"),
                "total_task": tot_a,
                "share_pct": round((tot_a / ag_total) * 100.0, 2) if ag_total > 0 else 0.0,
                "top_category_3": cat_clean,
                "top_category_count": tot_a,
            }
            if ag.get("period_ei") is not None:
                ag_item["period_ei"] = ag["period_ei"]
            top_agents.append(ag_item)

        # Recent raw tickets for this Category 3 (push source_dc/dexter filters into PostgREST)
        if int(raw_limit) > 0:
            raw_db_filters: Dict[str, Any] = {"category_3": f"eq.{cat_clean}"}
            for push_key in ("dexter", "source_dc"):
                if push_key in dex_vol_filters:
                    vals = sorted(self._parse_filter_values(dex_vol_filters[push_key]) or set())
                    if len(vals) == 1:
                        raw_db_filters[push_key] = f"eq.{vals[0]}"
                    elif len(vals) > 1:
                        raw_db_filters[push_key] = self._postgrest_in_expr(vals)
            raw_rows = self._paginated_get(
                "e2e_raw_data",
                params=self._build_query_params(
                    start_date=start_date,
                    end_date=end_date,
                    filters=raw_db_filters,
                ),
                order="report_date.desc,id.desc",
                limit=max(1, min(int(raw_limit), 2000)),
                offset=0,
            )
            by_dexter_map, by_source_dc_map = self._load_dc_mapping_al_cl()
            dexter_to_src = self._get_dc_mapping_code_maps()[2]
            raw_rows = self._enrich_al_cl_rows(raw_rows, by_dexter_map, by_source_dc_map, dexter_to_src)
            raw_rows = self._filter_rows_by_cf(
                raw_rows,
                dex_vol_filters,
                ("region", "cl", "al", "source_dc", "dexter"),
            )
        else:
            raw_rows = []

        pan_den = _denom_for(pan_vol)
        summary = {
            "task_count": cat_total,
            "share_pct": round((cat_total / total_all_tasks) * 100.0, 2) if total_all_tasks > 0 else 0.0,
            "total_all_tasks": total_all_tasks,
            "total_ofd": pan_vol[0],
            "total_ofp": pan_vol[1],
            "ei_per_1k": self._rate_1k(cat_total, pan_den) if pan_den > 0 else None,
            "region_count": len(by_region),
            "cl_count": len(by_cl),
            "al_count": len(by_al),
            "source_dc_count": len(by_source_dc),
            "dexter_count": len(by_dexter),
            "agent_count": int(
                agent_data.get("total_count")
                or (agent_data.get("summary") or {}).get("total_unique_agents")
                or len(top_agents)
            ),
            "dates_count": len(daily_trend),
        }

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "category_3": cat_clean,
                "leg": leg_val,
                "is_delayed": is_delayed,
                "summary": summary,
                "daily_trend": daily_trend,
                "by_region": by_region,
                "by_cl": by_cl,
                "by_al": by_al,
                "by_source_dc": by_source_dc,
                "by_dexter": by_dexter,
                "top_agents": top_agents,
                "raw_rows": raw_rows,
                "raw_count": len(raw_rows),
            },
        )

    def get_escalation_trend(
        self,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        include_cat3: bool = True,
    ) -> Dict[str, Any]:
        """
        Return scoped Daily/Weekly/Monthly weighted trends and optional Category-3 breakdown
        from `e2e_dexter_task_per_1k` (and `e2e_dexter_category_3` when `include_cat3=True`,
        excluding `DELAYED_DELIVERY`), enriched with `al`/`cl` from `dc_mapping`.
        """
        clean_filters = self._clean_filters_dict(filters)
        empty_summary = self._empty_escalation_summary_kpis()
        if not self.is_configured():
            return {
                "success": False,
                "filters": clean_filters,
                "summary": empty_summary,
                "daily_trend": [],
                "weekly_trend": [],
                "monthly_trend": [],
                "by_category_3": [],
                "cat3_daily_trend": [],
            }

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        cache_key = (
            "get_escalation_trend",
            s_iso,
            e_iso,
            self._cache_filters_key(clean_filters),
            bool(include_cat3),
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        leg_raw = (_to_clean_str(clean_filters.get("leg")) or "").upper()
        leg_filter = leg_raw if leg_raw in ("FORWARD", "REVERSE") else None

        dexter_rows, cat3_rows, _, _ = self._load_scoped_dexter_and_cat3(
            start_date=start_date,
            end_date=end_date,
            clean_filters=clean_filters,
            leg_filter=leg_filter,
            fetch_cat3=include_cat3,
        )

        summary = self._build_kpi_summary(dexter_rows, dexter_rows, cat3_rows, leg_filter)
        daily_trend = self._build_daily_trend(dexter_rows, cat3_rows, leg_filter)
        weekly_trend = self._build_weekly_trend(daily_trend)
        monthly_trend = self._build_monthly_trend(daily_trend, dexter_rows, dexter_rows)
        by_category_3 = (
            self._build_by_category_3(cat3_rows, summary["total_cat3_tasks"])
            if include_cat3
            else []
        )
        cat3_daily_trend = (
            self._build_cat3_daily_trend(daily_trend, cat3_rows, by_category_3)
            if include_cat3
            else []
        )

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "filters": clean_filters,
                "summary": summary,
                "daily_trend": daily_trend,
                "weekly_trend": weekly_trend,
                "monthly_trend": monthly_trend,
                "by_category_3": by_category_3,
                "cat3_daily_trend": cat3_daily_trend,
            },
        )

    def get_escalation_hub_weekly(
        self,
        dimension: str = "dexter",
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
        fwd_threshold: float = 2.49,
        rev_threshold: float = 6.1,
        limit: Optional[int] = None,
        offset: int = 0,
        q: Optional[str] = None,
        anchor_date: Any = None,
        breach_status: Optional[str] = None,
        min_vol: int = 0,
        vol_metric: str = "fwd_ei",
        mode: str = "daily",
    ) -> Dict[str, Any]:
        """
        Build either:
        - `mode="daily"` (default): current Sun–Sat week day-by-day hub matrix
          (`days` metadata + `row["days"]` keyed by ISO date), served from the
          7-day hot snapshot when warm.
        - `mode="weekly"`: multi-week Sun–Sat weighted EI breakdown (`weeks`
          metadata + `row["weeks"]` keyed by week key).

        Caches the full sorted cohort in RAM before applying optional `q` search,
        `min_vol`/`vol_metric`, `breach_status` filter, exact `chip_counts`, and
        `offset`/`limit` slicing.
        """
        valid_dims = ("dexter", "source_dc", "al", "cl")
        dim = (dimension or "dexter").strip().lower()
        if dim not in valid_dims:
            raise ValueError(
                f"Unsupported weekly dimension {dimension!r}; expected one of {valid_dims}"
            )

        valid_modes = ("daily", "weekly")
        mode_norm = (mode or "daily").strip().lower()
        if mode_norm not in valid_modes:
            raise ValueError(
                f"Unsupported mode {mode!r}; expected one of {valid_modes}"
            )

        valid_breach_statuses = (
            "all",
            "chronic",
            "new_breach",
            "recovered",
            "watch",
            "ok",
            "worsening",
            "high_fwd",
            "high_rev",
        )
        breach_norm = (_to_clean_str(breach_status) or "").lower()
        if breach_norm and breach_norm not in valid_breach_statuses:
            raise ValueError(
                f"Unsupported breach_status {breach_status!r}; expected one of {valid_breach_statuses}"
            )

        safe_min_vol = max(0, int(min_vol or 0))
        vol_metric_norm = (vol_metric or "fwd_ei").strip().lower()
        safe_offset = max(0, int(offset or 0))
        safe_limit = max(1, min(int(limit), 50000)) if limit is not None else None
        q_norm = (_to_clean_str(q) or "").casefold()

        clean_filters = self._clean_filters_dict(filters)
        leg_raw = (_to_clean_str(clean_filters.get("leg")) or "").upper()
        leg_filter = leg_raw if leg_raw in ("FORWARD", "REVERSE") else None

        empty_chips = {
            "all": 0,
            "chronic": 0,
            "new_breach": 0,
            "recovered": 0,
            "worsening": 0,
            "high_fwd": 0,
            "high_rev": 0,
        }

        if not self.is_configured():
            empty_summary = {**self._empty_escalation_summary_kpis(), "chip_counts": dict(empty_chips)}
            return {
                "success": False,
                "mode": mode_norm,
                "dimension": dim,
                "anchor_date": None,
                "start_date": None,
                "end_date": None,
                "filters": clean_filters,
                "days": [],
                "weeks": [],
                "summary": empty_summary,
                "rows": [],
                "total_count": 0,
                "offset": safe_offset,
                "limit": safe_limit,
                "has_more": False,
            }

        def _matches_min_vol(r: Dict[str, Any]) -> bool:
            if safe_min_vol <= 0:
                return True
            if vol_metric_norm == "fwd_ei":
                return int(r.get("total_ofd") or 0) >= safe_min_vol
            if vol_metric_norm == "rev_ei":
                return int(r.get("total_ofp") or 0) >= safe_min_vol
            return max(int(r.get("total_ofd") or 0), int(r.get("total_ofp") or 0)) >= safe_min_vol

        def _matches_breach_chip(r: Dict[str, Any], chip: str) -> bool:
            if chip in ("", "all"):
                return True
            if chip == "worsening":
                return r.get("trend_dir") == "worsening"
            if chip == "high_fwd":
                ei = r.get("total_fwd_ei")
                return bool(ei is not None and ei > fwd_threshold and leg_filter != "REVERSE")
            if chip == "high_rev":
                ei = r.get("total_rev_ei")
                return bool(ei is not None and ei > rev_threshold and leg_filter != "FORWARD")
            return r.get("breach_status") == chip

        def _filter_and_slice(base_payload: Dict[str, Any]) -> Dict[str, Any]:
            all_rows = base_payload["rows"]
            base_rows = []
            for r in all_rows:
                if q_norm:
                    haystack = f"{r.get('entity') or ''} {r.get('region') or ''} {r.get('al') or ''} {r.get('cl') or ''} {r.get('source_dc') or ''} {r.get('dexter') or ''}".casefold()
                    if q_norm not in haystack:
                        continue
                if not _matches_min_vol(r):
                    continue
                base_rows.append(r)

            chip_counts = {
                "all": len(base_rows),
                "chronic": sum(1 for r in base_rows if r.get("breach_status") == "chronic"),
                "new_breach": sum(1 for r in base_rows if r.get("breach_status") == "new_breach"),
                "recovered": sum(1 for r in base_rows if r.get("breach_status") == "recovered"),
                "worsening": sum(1 for r in base_rows if r.get("trend_dir") == "worsening"),
                "high_fwd": sum(1 for r in base_rows if _matches_breach_chip(r, "high_fwd")),
                "high_rev": sum(1 for r in base_rows if _matches_breach_chip(r, "high_rev")),
            }

            if breach_norm and breach_norm != "all":
                matched = [r for r in base_rows if _matches_breach_chip(r, breach_norm)]
            else:
                matched = base_rows

            total_count = len(matched)
            if safe_limit is not None:
                page_rows = matched[safe_offset : safe_offset + safe_limit]
                has_more = (safe_offset + len(page_rows)) < total_count
            else:
                page_rows = matched[safe_offset:] if safe_offset > 0 else matched
                has_more = False

            summary_out = {**base_payload["summary"], "chip_counts": chip_counts}
            return {
                "success": True,
                "mode": base_payload.get("mode", mode_norm),
                "dimension": dim,
                "anchor_date": base_payload.get("anchor_date"),
                "start_date": base_payload.get("start_date"),
                "end_date": base_payload.get("end_date"),
                "filters": clean_filters,
                "days": base_payload.get("days", []),
                "weeks": base_payload.get("weeks", []),
                "summary": summary_out,
                "rows": page_rows,
                "total_count": total_count,
                "offset": safe_offset,
                "limit": safe_limit,
                "has_more": has_more,
            }

        def _ei_or_none(tasks: int, vol: int) -> Optional[float]:
            return round((tasks / vol) * 1000.0, 2) if vol > 0 else None

        if mode_norm == "daily":
            anchor_iso = (
                (normalize_iso_date(anchor_date) if anchor_date is not None else None)
                or (normalize_iso_date(end_date) if end_date is not None else None)
            )
            if not anchor_iso:
                latest_runs = self.list_ingested_dates(limit=1)
                if latest_runs:
                    anchor_iso = normalize_iso_date(latest_runs[0].get("report_date"))

            if not anchor_iso:
                empty_summary = {**self._empty_escalation_summary_kpis(), "chip_counts": dict(empty_chips)}
                return {
                    "success": True,
                    "mode": "daily",
                    "dimension": dim,
                    "anchor_date": None,
                    "start_date": None,
                    "end_date": None,
                    "filters": clean_filters,
                    "days": [],
                    "weeks": [],
                    "summary": empty_summary,
                    "rows": [],
                    "total_count": 0,
                    "offset": safe_offset,
                    "limit": safe_limit,
                    "has_more": False,
                }

            anchor_dt = date.fromisoformat(anchor_iso)
            this_sun = anchor_dt - timedelta(days=(anchor_dt.weekday() + 1) % 7)
            this_sat = this_sun + timedelta(days=6)
            eff_end_dt = min(anchor_dt, this_sat)
            fetch_start = this_sun.isoformat()
            fetch_end = eff_end_dt.isoformat()

            cache_key = (
                "daily_matrix",
                dim,
                fetch_start,
                fetch_end,
                self._cache_filters_key(clean_filters),
                round(float(fwd_threshold), 4),
                round(float(rev_threshold), 4),
            )
            hit, cached = self._cache_get(cache_key)
            if hit:
                return _filter_and_slice(cached)

            dexter_rows, _, _, _ = self._load_scoped_dexter_and_cat3(
                start_date=fetch_start,
                end_date=fetch_end,
                clean_filters=clean_filters,
                leg_filter=leg_filter,
                fetch_cat3=False,
            )

            dates_with_data: Set[str] = set()
            entity_buckets: Dict[str, Dict[str, Any]] = {}

            for r in dexter_rows:
                d_iso = normalize_iso_date(r.get("report_date"))
                if not d_iso or d_iso < fetch_start or d_iso > fetch_end:
                    continue
                dates_with_data.add(d_iso)

                reg = _to_clean_str(r.get("region")) or "Unassigned"
                city = _to_clean_str(r.get("city")) or ""
                src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
                al = _to_clean_str(r.get("al")) or "Unassigned"
                cl = _to_clean_str(r.get("cl")) or "Unassigned"
                dex = _to_clean_str(r.get("dexter")) or "Unassigned"
                data_status = _to_clean_str(r.get("data_status")) or ""

                if dim == "dexter":
                    entity = dex
                elif dim == "source_dc":
                    entity = src_dc
                elif dim == "al":
                    entity = al
                else:
                    entity = cl

                ofd, fwd, ofp, rev = self._leg_task_counts(r, leg_filter)
                eb = entity_buckets.setdefault(
                    entity,
                    {
                        "entity": entity,
                        "dexter": dex if dim == "dexter" else "",
                        "source_dc": src_dc if dim in ("dexter", "source_dc") else "",
                        "region": reg,
                        "city": city if dim == "dexter" else "",
                        "al": al if dim in ("dexter", "source_dc", "al") else "",
                        "cl": cl,
                        "data_status": data_status if dim == "dexter" else "",
                        "_regions": set(),
                        "_dexters": set(),
                        "_dcs": set(),
                        "total_ofd": 0,
                        "total_forward_task": 0,
                        "total_ofp": 0,
                        "total_reverse_task": 0,
                        "_days": {},
                    },
                )
                if reg and reg != "Unassigned":
                    eb["_regions"].add(reg)
                if eb["region"] == "Unassigned" and reg != "Unassigned":
                    eb["region"] = reg
                if eb["cl"] == "Unassigned" and cl != "Unassigned":
                    eb["cl"] = cl
                if dim in ("dexter", "source_dc", "al") and eb["al"] == "Unassigned" and al != "Unassigned":
                    eb["al"] = al
                if dim == "dexter":
                    if not eb["city"] and city:
                        eb["city"] = city
                    if not eb["data_status"] and data_status:
                        eb["data_status"] = data_status
                if dex and dex != "Unassigned":
                    eb["_dexters"].add(dex)
                if src_dc and src_dc != "Unassigned":
                    eb["_dcs"].add(src_dc)

                eb["total_ofd"] += ofd
                eb["total_forward_task"] += fwd
                eb["total_ofp"] += ofp
                eb["total_reverse_task"] += rev

                db = eb["_days"].setdefault(
                    d_iso,
                    {"ofd": 0, "forward_task": 0, "ofp": 0, "reverse_task": 0},
                )
                db["ofd"] += ofd
                db["forward_task"] += fwd
                db["ofp"] += ofp
                db["reverse_task"] += rev

            day_names = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
            days_meta: List[Dict[str, Any]] = []
            for i in range(7):
                d_obj = this_sun + timedelta(days=i)
                d_iso = d_obj.isoformat()
                day_name = day_names[d_obj.weekday()]
                days_meta.append(
                    {
                        "date": d_iso,
                        "day_name": day_name,
                        "short_label": f"{day_name} {d_obj.strftime('%d')}",
                        "has_data": d_iso in dates_with_data,
                    }
                )
            ordered_dates = [d["date"] for d in days_meta]

            rows: List[Dict[str, Any]] = []
            for eb in entity_buckets.values():
                days_out: Dict[str, Dict[str, Any]] = {}
                fwd_breach_days = 0
                rev_breach_days = 0
                any_breach_days = 0
                active_breach_flags: List[bool] = []
                active_fwd_series: List[Optional[float]] = []
                active_rev_series: List[Optional[float]] = []

                for d_iso in ordered_dates:
                    db = eb["_days"].get(d_iso)
                    if not db:
                        continue
                    f_ei = _ei_or_none(db["forward_task"], db["ofd"])
                    r_ei = _ei_or_none(db["reverse_task"], db["ofp"])
                    fb = bool(f_ei is not None and f_ei > fwd_threshold and leg_filter != "REVERSE")
                    rb = bool(r_ei is not None and r_ei > rev_threshold and leg_filter != "FORWARD")
                    tot = db["forward_task"] + db["reverse_task"]
                    days_out[d_iso] = {
                        "ofd": db["ofd"],
                        "forward_task": db["forward_task"],
                        "fwd_task_per_1k": f_ei,
                        "ofp": db["ofp"],
                        "reverse_task": db["reverse_task"],
                        "rev_task_per_1k": r_ei,
                        "total_tasks": tot,
                        "fwd_breach": fb,
                        "rev_breach": rb,
                    }
                    if fb:
                        fwd_breach_days += 1
                    if rb:
                        rev_breach_days += 1
                    if fb or rb:
                        any_breach_days += 1
                    active_breach_flags.append(fb or rb)
                    active_fwd_series.append(f_ei)
                    active_rev_series.append(r_ei)

                active_days = len(active_breach_flags)
                if active_days == 0:
                    row_breach_status = "ok"
                else:
                    last_b = active_breach_flags[-1]
                    prev_b = active_breach_flags[-2] if active_days >= 2 else False
                    if any_breach_days >= 2 and (last_b or any_breach_days >= 3):
                        row_breach_status = "chronic"
                    elif last_b and (active_days == 1 or not prev_b):
                        row_breach_status = "new_breach"
                    elif any_breach_days >= 1 and not last_b:
                        row_breach_status = "recovered"
                    else:
                        row_breach_status = "ok"

                wow_fwd_delta: Optional[float] = None
                wow_rev_delta: Optional[float] = None
                if active_days < 2:
                    trend_dir = "single_day"
                else:
                    prev_f, last_f = active_fwd_series[-2], active_fwd_series[-1]
                    prev_r, last_r = active_rev_series[-2], active_rev_series[-1]
                    if prev_f is not None and last_f is not None:
                        wow_fwd_delta = round(last_f - prev_f, 2)
                    if prev_r is not None and last_r is not None:
                        wow_rev_delta = round(last_r - prev_r, 2)

                    if leg_filter == "REVERSE":
                        active_delta = wow_rev_delta
                    elif leg_filter == "FORWARD":
                        active_delta = wow_fwd_delta
                    else:
                        active_delta = wow_fwd_delta if wow_fwd_delta is not None else wow_rev_delta

                    if active_delta is None:
                        trend_dir = "no_data"
                    elif active_delta > 0.25:
                        trend_dir = "worsening"
                    elif active_delta < -0.25:
                        trend_dir = "improving"
                    else:
                        trend_dir = "stable"

                tot_tasks = eb["total_forward_task"] + eb["total_reverse_task"]
                total_fwd_ei = _ei_or_none(eb["total_forward_task"], eb["total_ofd"])
                total_rev_ei = _ei_or_none(eb["total_reverse_task"], eb["total_ofp"])
                rows.append(
                    {
                        "entity": eb["entity"],
                        "dexter": eb["dexter"],
                        "source_dc": eb["source_dc"],
                        "region": eb["region"],
                        "regions": sorted(eb["_regions"]),
                        "city": eb["city"],
                        "al": eb["al"],
                        "cl": eb["cl"],
                        "data_status": eb["data_status"],
                        "source_dc_count": len(eb["_dcs"]),
                        "dexter_count": len(eb["_dexters"]),
                        "total_ofd": eb["total_ofd"],
                        "total_forward_task": eb["total_forward_task"],
                        "total_fwd_ei": total_fwd_ei,
                        "total_ofp": eb["total_ofp"],
                        "total_reverse_task": eb["total_reverse_task"],
                        "total_rev_ei": total_rev_ei,
                        "total_tasks": tot_tasks,
                        "active_days": active_days,
                        "fwd_breach_days": fwd_breach_days,
                        "rev_breach_days": rev_breach_days,
                        "breach_days": any_breach_days,
                        "wow_fwd_delta": wow_fwd_delta,
                        "wow_rev_delta": wow_rev_delta,
                        "trend_dir": trend_dir,
                        "breach_status": row_breach_status,
                        "days": days_out,
                    }
                )

            rows.sort(
                key=lambda x: (
                    -x["breach_days"],
                    -(x["total_fwd_ei"] if x["total_fwd_ei"] is not None else -1.0),
                    -x["total_tasks"],
                    x["entity"],
                )
            )
            summary = self._build_kpi_summary(dexter_rows, dexter_rows, [], leg_filter)

            base_payload = self._cache_set(
                cache_key,
                {
                    "success": True,
                    "mode": "daily",
                    "dimension": dim,
                    "anchor_date": anchor_iso,
                    "start_date": fetch_start,
                    "end_date": fetch_end,
                    "filters": clean_filters,
                    "days": days_meta,
                    "weeks": [],
                    "summary": summary,
                    "rows": rows,
                },
            )
            return _filter_and_slice(base_payload)

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        cache_key = (
            "get_escalation_hub_weekly",
            dim,
            s_iso,
            e_iso,
            self._cache_filters_key(clean_filters),
            round(float(fwd_threshold), 4),
            round(float(rev_threshold), 4),
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return _filter_and_slice(cached)

        dexter_rows, _, _, _ = self._load_scoped_dexter_and_cat3(
            start_date=start_date,
            end_date=end_date,
            clean_filters=clean_filters,
            leg_filter=leg_filter,
            fetch_cat3=False,
        )

        week_meta: Dict[str, Dict[str, Any]] = {}
        entity_buckets = {}

        for r in dexter_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            d_obj = date.fromisoformat(d_iso)
            week_key, week_label, short_label, sunday, saturday = self._sun_sat_week_info(d_obj)

            wm = week_meta.setdefault(
                week_key,
                {
                    "week_key": week_key,
                    "week_label": week_label,
                    "short_label": short_label,
                    "start_date": sunday.isoformat(),
                    "end_date": saturday.isoformat(),
                    "_dates": set(),
                    "calendar_days": 7,
                },
            )
            wm["_dates"].add(d_iso)

            reg = _to_clean_str(r.get("region")) or "Unassigned"
            city = _to_clean_str(r.get("city")) or ""
            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            al = _to_clean_str(r.get("al")) or "Unassigned"
            cl = _to_clean_str(r.get("cl")) or "Unassigned"
            dex = _to_clean_str(r.get("dexter")) or "Unassigned"
            data_status = _to_clean_str(r.get("data_status")) or ""

            if dim == "dexter":
                entity = dex
            elif dim == "source_dc":
                entity = src_dc
            elif dim == "al":
                entity = al
            else:
                entity = cl

            ofd, fwd, ofp, rev = self._leg_task_counts(r, leg_filter)
            eb = entity_buckets.setdefault(
                entity,
                {
                    "entity": entity,
                    "dexter": dex if dim == "dexter" else "",
                    "source_dc": src_dc if dim in ("dexter", "source_dc") else "",
                    "region": reg,
                    "city": city if dim == "dexter" else "",
                    "al": al if dim in ("dexter", "source_dc", "al") else "",
                    "cl": cl,
                    "data_status": data_status if dim == "dexter" else "",
                    "_regions": set(),
                    "_dexters": set(),
                    "_dcs": set(),
                    "total_ofd": 0,
                    "total_forward_task": 0,
                    "total_ofp": 0,
                    "total_reverse_task": 0,
                    "_weeks": {},
                },
            )
            if reg and reg != "Unassigned":
                eb["_regions"].add(reg)
            if eb["region"] == "Unassigned" and reg != "Unassigned":
                eb["region"] = reg
            if eb["cl"] == "Unassigned" and cl != "Unassigned":
                eb["cl"] = cl
            if dim in ("dexter", "source_dc", "al") and eb["al"] == "Unassigned" and al != "Unassigned":
                eb["al"] = al
            if dim == "dexter":
                if not eb["city"] and city:
                    eb["city"] = city
                if not eb["data_status"] and data_status:
                    eb["data_status"] = data_status
            if dex and dex != "Unassigned":
                eb["_dexters"].add(dex)
            if src_dc and src_dc != "Unassigned":
                eb["_dcs"].add(src_dc)

            eb["total_ofd"] += ofd
            eb["total_forward_task"] += fwd
            eb["total_ofp"] += ofp
            eb["total_reverse_task"] += rev

            wb = eb["_weeks"].setdefault(
                week_key,
                {"ofd": 0, "forward_task": 0, "ofp": 0, "reverse_task": 0},
            )
            wb["ofd"] += ofd
            wb["forward_task"] += fwd
            wb["ofp"] += ofp
            wb["reverse_task"] += rev

        weeks = []
        for wk in sorted(week_meta.keys()):
            wm = week_meta[wk]
            weeks.append(
                {
                    "week_key": wm["week_key"],
                    "week_label": wm["week_label"],
                    "short_label": wm["short_label"],
                    "start_date": wm["start_date"],
                    "end_date": wm["end_date"],
                    "days_count": len(wm["_dates"]),
                    "calendar_days": 7,
                }
            )
        week_keys = [w["week_key"] for w in weeks]

        rows = []
        for eb in entity_buckets.values():
            weeks_out: Dict[str, Dict[str, Any]] = {}
            fwd_breach_weeks = 0
            rev_breach_weeks = 0
            any_breach_weeks = 0
            breach_flags: List[bool] = []
            fwd_series: List[Optional[float]] = []
            rev_series: List[Optional[float]] = []

            for wk in week_keys:
                wb = eb["_weeks"].get(wk)
                if wb:
                    f_ei = _ei_or_none(wb["forward_task"], wb["ofd"])
                    r_ei = _ei_or_none(wb["reverse_task"], wb["ofp"])
                    fb = bool(f_ei is not None and f_ei > fwd_threshold and leg_filter != "REVERSE")
                    rb = bool(r_ei is not None and r_ei > rev_threshold and leg_filter != "FORWARD")
                    tot = wb["forward_task"] + wb["reverse_task"]
                    weeks_out[wk] = {
                        "ofd": wb["ofd"],
                        "forward_task": wb["forward_task"],
                        "fwd_task_per_1k": f_ei,
                        "ofp": wb["ofp"],
                        "reverse_task": wb["reverse_task"],
                        "rev_task_per_1k": r_ei,
                        "total_tasks": tot,
                        "fwd_breach": fb,
                        "rev_breach": rb,
                    }
                    if fb:
                        fwd_breach_weeks += 1
                    if rb:
                        rev_breach_weeks += 1
                    if fb or rb:
                        any_breach_weeks += 1
                    breach_flags.append(fb or rb)
                    fwd_series.append(f_ei)
                    rev_series.append(r_ei)
                else:
                    breach_flags.append(False)
                    fwd_series.append(None)
                    rev_series.append(None)

            wow_fwd_delta = None
            wow_rev_delta = None
            trend_dir = "single_week"
            row_breach_status = "ok"

            if len(week_keys) >= 2:
                prev_f, last_f = fwd_series[-2], fwd_series[-1]
                prev_r, last_r = rev_series[-2], rev_series[-1]
                if prev_f is not None and last_f is not None:
                    wow_fwd_delta = round(last_f - prev_f, 2)
                if prev_r is not None and last_r is not None:
                    wow_rev_delta = round(last_r - prev_r, 2)

                active_delta = (
                    wow_rev_delta
                    if leg_filter == "REVERSE"
                    else (
                        wow_fwd_delta
                        if leg_filter == "FORWARD"
                        else (wow_fwd_delta if wow_fwd_delta is not None else wow_rev_delta)
                    )
                )
                if active_delta is None:
                    trend_dir = "no_data"
                elif active_delta > 0.15 or (wow_rev_delta is not None and leg_filter != "FORWARD" and wow_rev_delta > 0.35):
                    trend_dir = "worsening"
                elif active_delta < -0.15 or (wow_rev_delta is not None and leg_filter != "FORWARD" and wow_rev_delta < -0.35):
                    trend_dir = "improving"
                else:
                    trend_dir = "stable"

                prev_b, last_b = breach_flags[-2], breach_flags[-1]
                if any_breach_weeks >= 2:
                    row_breach_status = "chronic"
                elif last_b and not prev_b:
                    row_breach_status = "new_breach"
                elif prev_b and not last_b:
                    row_breach_status = "recovered"
                elif any_breach_weeks == 1:
                    row_breach_status = "watch"
            elif any_breach_weeks >= 1:
                row_breach_status = "new_breach"

            tot_tasks = eb["total_forward_task"] + eb["total_reverse_task"]
            rows.append(
                {
                    "entity": eb["entity"],
                    "dexter": eb["dexter"],
                    "source_dc": eb["source_dc"],
                    "region": eb["region"],
                    "regions": sorted(eb["_regions"]),
                    "city": eb["city"],
                    "al": eb["al"],
                    "cl": eb["cl"],
                    "data_status": eb["data_status"],
                    "source_dc_count": len(eb["_dcs"]),
                    "dexter_count": len(eb["_dexters"]),
                    "total_ofd": eb["total_ofd"],
                    "total_forward_task": eb["total_forward_task"],
                    "total_fwd_ei": _ei_or_none(eb["total_forward_task"], eb["total_ofd"]),
                    "total_ofp": eb["total_ofp"],
                    "total_reverse_task": eb["total_reverse_task"],
                    "total_rev_ei": _ei_or_none(eb["total_reverse_task"], eb["total_ofp"]),
                    "total_tasks": tot_tasks,
                    "fwd_breach_weeks": fwd_breach_weeks,
                    "rev_breach_weeks": rev_breach_weeks,
                    "breach_weeks": any_breach_weeks,
                    "wow_fwd_delta": wow_fwd_delta,
                    "wow_rev_delta": wow_rev_delta,
                    "trend_dir": trend_dir,
                    "breach_status": row_breach_status,
                    "weeks": weeks_out,
                }
            )

        rows.sort(key=lambda x: (-x["breach_weeks"], -x["total_tasks"], x["entity"]))
        summary = self._build_kpi_summary(dexter_rows, dexter_rows, [], leg_filter)

        base_payload = self._cache_set(
            cache_key,
            {
                "success": True,
                "mode": "weekly",
                "dimension": dim,
                "anchor_date": e_iso,
                "start_date": s_iso,
                "end_date": e_iso,
                "filters": clean_filters,
                "days": [],
                "weeks": weeks,
                "summary": summary,
                "rows": rows,
            },
        )
        return _filter_and_slice(base_payload)

    _CLOSED_STATUS_KEYS: Set[str] = {"closed", "resolved"}
    _REOPENED_STATUS_KEYS: Set[str] = {"re-opened", "reopened", "re-open", "reopen"}
    _OPEN_LIKE_STATUS_KEYS: Set[str] = {
        "open",
        "re-opened",
        "reopened",
        "re-open",
        "reopen",
        "confirmation pending",
        "additional information required",
    }

    @classmethod
    def _classify_backlog_status(cls, raw_status: Any) -> Tuple[str, bool, bool, bool]:
        """Return `(display_status, is_open, is_reopened, is_closed)` for a raw ticket status."""
        status_str = _to_clean_str(raw_status) or "Unknown"
        st_cf = status_str.casefold()
        if st_cf in cls._CLOSED_STATUS_KEYS:
            return status_str, False, False, True
        is_reopened = st_cf in cls._REOPENED_STATUS_KEYS
        if is_reopened or st_cf in cls._OPEN_LIKE_STATUS_KEYS:
            return status_str, True, is_reopened, False
        is_open = bool(_to_clean_str(raw_status))
        return status_str, is_open, False, False

    def get_escalation_backlog(
        self,
        start_date: Any = None,
        end_date: Any = None,
        filters: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Compute on-demand Open / Re-opened backlog breakdown
        from lightweight columns of `e2e_raw_data` (DELAYED_DELIVERY rows included;
        a FORWARD leg filter covers FORWARD + DELAYED_DELIVERY).
        """
        empty_resp: Dict[str, Any] = {
            "success": False,
            "total_rows": 0,
            "total_open": 0,
            "total_reopened": 0,
            "total_closed": 0,
            "open_pct": 0.0,
            "by_status": [],
            "by_al_backlog": [],
            "by_source_dc_backlog": [],
            "by_category_3_backlog": [],
        }
        if not self.is_configured():
            return empty_resp

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        clean_filters = self._clean_filters_dict(filters)
        cache_key = (
            "get_escalation_backlog",
            s_iso,
            e_iso,
            self._cache_filters_key(clean_filters),
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        db_filters: Dict[str, Any] = {
            k: clean_filters[k]
            for k in ("region", "source_dc", "dexter")
            if k in clean_filters
        }

        params = self._build_query_params(
            start_date=start_date,
            end_date=end_date,
            filters=db_filters,
            select_cols="report_date,leg_flag,category_3,status_status,source_dc,dexter,region",
        )
        raw_rows = self._paginated_get(
            "e2e_raw_data",
            params=params,
            order="report_date.desc,id.desc",
            limit=120000,
            offset=0,
        )

        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        enriched = self._enrich_al_cl_rows(raw_rows, by_dexter, by_source_dc, dexter_to_src)
        filtered = self._filter_rows_by_cf(
            enriched, clean_filters, ("al", "cl", "category_3")
        )
        leg_vals = self._parse_filter_values_cf(
            clean_filters.get("leg_flag") or clean_filters.get("leg")
        )
        include_delayed_bl = bool(
            leg_vals and ("delayed_delivery" in leg_vals or "delayed delivery" in leg_vals)
        )
        if not include_delayed_bl:
            filtered = [
                r
                for r in filtered
                if (_to_clean_str(r.get("leg_flag")) or "").upper() not in ("DELAYED_DELIVERY", "DELAYED DELIVERY")
                and not _is_delayed_category3(r.get("category_3"))
            ]
        if leg_vals and leg_vals != {"all"}:
            def _matches_leg_filter(row: Dict[str, Any]) -> bool:
                eff = _effective_leg(row.get("leg_flag"), row.get("category_3"))
                raw_leg = (_to_clean_str(row.get("leg_flag")) or "").upper()
                if "forward" in leg_vals and eff == "FORWARD":
                    return True
                if "reverse" in leg_vals and eff == "REVERSE":
                    return True
                if ("delayed_delivery" in leg_vals or "delayed delivery" in leg_vals) and raw_leg in (
                    "DELAYED_DELIVERY",
                    "DELAYED DELIVERY",
                ):
                    return True
                return ("forward" not in leg_vals and "reverse" not in leg_vals
                        and "delayed_delivery" not in leg_vals and "delayed delivery" not in leg_vals)

            filtered = [r for r in filtered if _matches_leg_filter(r)]

        cat3_canon = _build_case_canonical_map((r.get("category_3"), 1) for r in filtered)

        total_rows = len(filtered)
        total_open = 0
        total_reopened = 0
        total_closed = 0

        status_buckets: Dict[str, Dict[str, Any]] = {}
        al_buckets: Dict[str, Dict[str, Any]] = {}
        dc_buckets: Dict[str, Dict[str, Any]] = {}
        cat_buckets: Dict[str, Dict[str, Any]] = {}

        for r in filtered:
            status_label, is_open, is_reopened, is_closed = self._classify_backlog_status(
                r.get("status_status")
            )

            if is_open:
                total_open += 1
            if is_reopened:
                total_reopened += 1
            if is_closed:
                total_closed += 1

            sb = status_buckets.setdefault(
                status_label,
                {"status_status": status_label, "count": 0},
            )
            sb["count"] += 1

            al = _to_clean_str(r.get("al")) or "Unassigned"
            cl = _to_clean_str(r.get("cl")) or "Unassigned"
            ab = al_buckets.setdefault(
                al,
                {
                    "al": al,
                    "cl": cl,
                    "total": 0,
                    "open_count": 0,
                    "reopened_count": 0,
                    "closed_count": 0,
                },
            )
            if ab["cl"] == "Unassigned" and cl != "Unassigned":
                ab["cl"] = cl
            ab["total"] += 1
            ab["open_count"] += int(is_open)
            ab["reopened_count"] += int(is_reopened)
            ab["closed_count"] += int(is_closed)

            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            reg = _to_clean_str(r.get("region")) or "Unassigned"
            db = dc_buckets.setdefault(
                src_dc,
                {
                    "source_dc": src_dc,
                    "region": reg,
                    "al": al,
                    "cl": cl,
                    "total": 0,
                    "open_count": 0,
                    "reopened_count": 0,
                    "closed_count": 0,
                },
            )
            if db["region"] == "Unassigned" and reg != "Unassigned":
                db["region"] = reg
            if db["al"] == "Unassigned" and al != "Unassigned":
                db["al"] = al
            if db["cl"] == "Unassigned" and cl != "Unassigned":
                db["cl"] = cl
            db["total"] += 1
            db["open_count"] += int(is_open)
            db["reopened_count"] += int(is_reopened)
            db["closed_count"] += int(is_closed)

            raw_cat = _to_clean_str(r.get("category_3"))
            canon_cat = (
                cat3_canon.get(raw_cat.casefold(), raw_cat) if raw_cat else "Uncategorized"
            )
            leg = _resolve_category3_leg(canon_cat) if raw_cat else (
                (_to_clean_str(r.get("leg_flag")) or "FORWARD").upper()
            )
            kb = cat_buckets.setdefault(
                canon_cat,
                {
                    "category_3": canon_cat,
                    "leg": leg,
                    "total": 0,
                    "open_count": 0,
                    "closed_count": 0,
                },
            )
            kb["total"] += 1
            kb["open_count"] += int(is_open)
            kb["closed_count"] += int(is_closed)

        def _pct(num: int, den: int) -> float:
            return round((num / den) * 100.0, 2) if den > 0 else 0.0

        by_status = [
            {
                "status_status": b["status_status"],
                "count": b["count"],
                "pct": _pct(b["count"], total_rows),
            }
            for b in status_buckets.values()
        ]
        by_status.sort(key=lambda x: (-x["count"], x["status_status"]))

        by_al_backlog = [
            {
                **b,
                "open_pct": _pct(b["open_count"], b["total"]),
            }
            for b in al_buckets.values()
        ]
        by_al_backlog.sort(key=lambda x: (-x["open_count"], -x["total"], x["al"]))
        by_al_backlog = by_al_backlog[:30]

        by_source_dc_backlog = [
            {
                **b,
                "open_pct": _pct(b["open_count"], b["total"]),
            }
            for b in dc_buckets.values()
        ]
        by_source_dc_backlog.sort(
            key=lambda x: (-x["open_count"], -x["total"], x["source_dc"])
        )
        by_source_dc_backlog = by_source_dc_backlog[:50]

        by_category_3_backlog = [
            {
                **b,
                "open_pct": _pct(b["open_count"], b["total"]),
            }
            for b in cat_buckets.values()
        ]
        by_category_3_backlog.sort(
            key=lambda x: (-x["open_count"], -x["total"], x["category_3"])
        )

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "total_rows": total_rows,
                "total_open": total_open,
                "total_reopened": total_reopened,
                "total_closed": total_closed,
                "open_pct": _pct(total_open, total_rows),
                "by_status": by_status,
                "by_al_backlog": by_al_backlog,
                "by_source_dc_backlog": by_source_dc_backlog,
                "by_category_3_backlog": by_category_3_backlog,
            },
        )

    _AGENT_ANALYTICS_SORT_FIELDS: Set[str] = {
        "this_week_total",
        "today_total",
        "yesterday_total",
        "total_task",
        "forward_task",
        "reverse_task",
        "active_days",
        "agent_name",
        "imd_count",
        "pndwh_count",
        "delayed_3bd_count",
    }

    @staticmethod
    def _sort_agent_analytics_rows(
        rows: List[Dict[str, Any]],
        sort_by: str,
        sort_dir: str,
    ) -> List[Dict[str, Any]]:
        is_desc = sort_dir == "desc"
        if sort_by == "agent_name":
            return sorted(
                rows,
                key=lambda x: (
                    (x.get("agent_name") or "").casefold(),
                    (x.get("casper_fhr_id") or "").casefold(),
                ),
                reverse=is_desc,
            )

        period_map = {
            "today_total": "today",
            "yesterday_total": "yesterday",
            "this_week_total": "this_week",
        }
        pk = period_map.get(sort_by)
        if pk is not None:
            def _val(x: Dict[str, Any]) -> int:
                pei = x.get("period_ei")
                if not isinstance(pei, dict):
                    return 0
                cell = pei.get(pk)
                return int(cell.get("total") or 0) if isinstance(cell, dict) else 0
        else:
            def _val(x: Dict[str, Any]) -> int:
                return int(x.get(sort_by) or 0)

        if is_desc:
            return sorted(
                rows,
                key=lambda x: (
                    -_val(x),
                    -(int(x.get("total_task") or 0)),
                    -(int(x.get("active_days") or 0)),
                    x.get("agent_name") or "",
                    x.get("casper_fhr_id") or "",
                ),
            )
        return sorted(
            rows,
            key=lambda x: (
                _val(x),
                int(x.get("total_task") or 0),
                x.get("agent_name") or "",
                x.get("casper_fhr_id") or "",
            ),
        )

    def get_agent_analytics(
        self,
        start_date: Any = None,
        end_date: Any = None,
        granularity: str = "daily",
        filters: Optional[Dict[str, Any]] = None,
        limit: int = 15000,
        offset: int = 0,
        sort_by: str = "total_task",
        sort_dir: str = "desc",
        include_period_ei: bool = False,
        anchor_date: Optional[str] = None,
        lean: bool = False,
        include_daily_rows: bool = False,
        _preloaded_dex_rows: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """
        Build hierarchical agent escalation analytics from `e2e_agent_tasks`
        across Pan-India, Region, CL, AL, Source_DC, Dexter, and individual Agents
        with Daily or Sun–Sat Weekly period columns + Category 3 breakdowns.

        Supports chunked/server-paginated mode via `offset`, `limit`, `sort_by`,
        `sort_dir`, `include_period_ei`, `anchor_date`, and `lean=True`.
        The full pre-slice agent list is cached in RAM so page flips and re-sorts
        complete without re-querying Supabase.
        """
        gran = (granularity or "daily").strip().lower()
        if gran not in ("daily", "weekly"):
            raise ValueError(f"Unsupported granularity {granularity!r}; expected 'daily' or 'weekly'")

        norm_sort_by = (sort_by or "total_task").strip().lower()
        if norm_sort_by not in self._AGENT_ANALYTICS_SORT_FIELDS:
            raise ValueError(
                f"Unsupported sort_by {sort_by!r}; expected one of {sorted(self._AGENT_ANALYTICS_SORT_FIELDS)}"
            )
        norm_sort_dir = (sort_dir or "desc").strip().lower()
        if norm_sort_dir not in ("asc", "desc"):
            raise ValueError(f"Unsupported sort_dir {sort_dir!r}; expected 'asc' or 'desc'")

        safe_limit = max(1, min(int(limit), 50000))
        safe_offset = max(0, int(offset))
        is_lean = bool(lean)
        want_period_ei = bool(include_period_ei)
        want_daily = bool(include_daily_rows)

        clean_filters = self._clean_filters_dict(filters)
        if not self.is_configured():
            empty_out: Dict[str, Any] = {
                "success": False,
                "granularity": gran,
                "filters": clean_filters,
                "summary": {
                    "total_agents": 0,
                    "total_forward_task": 0,
                    "total_reverse_task": 0,
                    "total_tasks": 0,
                    "imd_count": 0,
                    "pndwh_count": 0,
                    "delayed_3bd_count": 0,
                    "avg_tasks_per_agent": 0.0,
                    "unique_regions": 0,
                    "unique_cls": 0,
                    "unique_als": 0,
                    "unique_source_dcs": 0,
                    "unique_dexters": 0,
                    "dates_count": 0,
                    "start_date": None,
                    "end_date": None,
                    "total_unique_agents": 0,
                },
                "periods": [],
                "pan_india": None,
                "by_region": [],
                "by_cl": [],
                "by_al": [],
                "by_source_dc": [],
                "by_dexter": [],
                "by_category_3": [],
                "agents": [],
                "total_count": 0,
                "offset": safe_offset,
                "limit": safe_limit,
                "has_more": False,
            }
            if want_period_ei:
                empty_out["period_meta"] = {}
                empty_out["anchor_date"] = None
            return empty_out

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        anchor_iso = self._resolve_anchor_iso(anchor_date) if want_period_ei else None
        filters_key = self._cache_filters_key(clean_filters)
        base_cache_key = (
            "get_agent_analytics_base",
            gran,
            s_iso,
            e_iso,
            filters_key,
            want_period_ei,
            anchor_iso,
            is_lean,
            want_daily,
        )
        hit, base_data = (False, None) if want_daily else self._cache_get(base_cache_key)
        if not hit:
            period_defs: Dict[str, Tuple[str, str]] = {}
            fetch_start: Any = start_date
            fetch_end: Any = end_date
            if want_period_ei and anchor_iso:
                period_defs, p_start, p_end = self._period_defs_for_anchor(anchor_iso)
                fetch_start = min(s_iso, p_start) if s_iso else None
                fetch_end = max(e_iso, p_end) if e_iso else None

            db_filters: Dict[str, Any] = {}
            if "dexter" in clean_filters:
                db_filters["dc"] = clean_filters["dexter"]
            elif "source_dc" in clean_filters:
                src_vals = self._parse_filter_values(clean_filters["source_dc"]) or set()
                mapped_dexs: Set[str] = set()
                for sv in src_vals:
                    mapped_dexs.update(self._get_canonical_dexters_for_source_dc(sv))
                if mapped_dexs:
                    db_filters["dc"] = self._postgrest_in_expr(sorted(mapped_dexs))
                else:
                    db_filters["source_dc"] = clean_filters["source_dc"]
            if "casper_fhr_id" in clean_filters:
                db_filters["casper_fhr_id"] = clean_filters["casper_fhr_id"]

            with ThreadPoolExecutor(max_workers=3) as executor:
                fut_ag = executor.submit(
                    self._paginated_get,
                    "e2e_agent_tasks",
                    params=self._build_query_params(
                        start_date=fetch_start,
                        end_date=fetch_end,
                        filters=db_filters or None,
                        select_cols="report_date,casper_fhr_id,agent_name,source_dc,dc,forward_task,reverse_task,total_task,cat3_counts",
                    ),
                    order="report_date.asc,total_task.desc,id.asc",
                    limit=200000,
                    offset=0,
                )
                fut_map = executor.submit(self.get_dc_mapping)
                fut_hier = executor.submit(self._load_dc_hierarchy_map)
                raw_agent_rows = fut_ag.result()
                mapping_rows = fut_map.result()
                hier_by_src = fut_hier.result()

            # Build region / city / al / cl lookups consistently with Summary views
            by_dexter_cf, by_source_dc_cf = self._load_dc_mapping_al_cl()
            dexter_to_src = self._get_dc_mapping_code_maps()[2]
            zone_by_dex: Dict[str, str] = {}
            zone_by_src: Dict[str, str] = {}
            for m in mapping_rows:
                zn = _to_clean_str(m.get("zone"))
                if not zn or zn.casefold() == "unassigned":
                    continue
                dc_c = (_to_clean_str(m.get("dc_code")) or "").lower()
                sc_c = (_to_clean_str(m.get("source_dc")) or "").lower()
                if dc_c:
                    zone_by_dex[dc_c] = zn
                if sc_c:
                    zone_by_src.setdefault(sc_c, zn)
                    zone_by_src.setdefault(normalize_dc_code(sc_c).lower(), zn)

            leg_raw = (_to_clean_str(clean_filters.get("leg")) or "").upper()
            leg_filter = leg_raw if leg_raw in ("FORWARD", "REVERSE") else None
            cat3_allowed_cf = self._parse_filter_values_cf(clean_filters.get("category_3"))
            region_allowed_cf = self._parse_filter_values_cf(clean_filters.get("region"))
            cl_allowed_cf = self._parse_filter_values_cf(clean_filters.get("cl"))
            al_allowed_cf = self._parse_filter_values_cf(clean_filters.get("al"))
            q_term = (_to_clean_str(clean_filters.get("q")) or "").casefold()

            def _empty_pcell() -> Dict[str, int]:
                return {
                    "ofd": 0,
                    "ofp": 0,
                    "fwd": 0,
                    "rev": 0,
                    "total": 0,
                    "imd_count": 0,
                    "pndwh_count": 0,
                    "delayed_3bd_count": 0,
                }

            def _new_bucket(base: Dict[str, Any]) -> Dict[str, Any]:
                return {
                    **base,
                    "_agents": set(),
                    "_cls": set(),
                    "_als": set(),
                    "_dcs": set(),
                    "_dexters": set(),
                    "_regions": set(),
                    "forward_task": 0,
                    "reverse_task": 0,
                    "total_task": 0,
                    "_cats": Counter(),
                    "_periods": {},
                }

            def _add_to_bucket(
                b: Dict[str, Any],
                agent_key: Tuple[str, str],
                reg: str,
                cl_v: str,
                al_v: str,
                src_dc: str,
                dc_v: str,
                pkey: str,
                fwd: int,
                rev: int,
                row_cats: Dict[str, int],
            ) -> None:
                b["_agents"].add(agent_key)
                if reg and reg != "Unassigned":
                    b["_regions"].add(reg)
                if cl_v and cl_v != "Unassigned":
                    b["_cls"].add(cl_v)
                if al_v and al_v != "Unassigned":
                    b["_als"].add(al_v)
                if src_dc and src_dc != "Unassigned":
                    b["_dcs"].add(src_dc)
                if dc_v and dc_v != "Unassigned":
                    b["_dexters"].add(dc_v)
                b["forward_task"] += fwd
                b["reverse_task"] += rev
                b["total_task"] += fwd + rev
                for ck, cv in row_cats.items():
                    b["_cats"][ck] += cv
                pb = b["_periods"].setdefault(
                    pkey,
                    {"forward_task": 0, "reverse_task": 0, "total_task": 0},
                )
                pb["forward_task"] += fwd
                pb["reverse_task"] += rev
                pb["total_task"] += fwd + rev

            cat_freq: Counter = Counter()
            period_meta: Dict[str, Dict[str, Any]] = {}
            dates_seen: Set[str] = set()
            pan_agents: Set[Tuple[str, str]] = set()
            pan_regions: Set[str] = set()
            pan_cls: Set[str] = set()
            pan_als: Set[str] = set()
            pan_dcs: Set[str] = set()
            pan_dexters: Set[str] = set()
            pan_fwd = 0
            pan_rev = 0
            pan_tot = 0
            pan_imd = 0
            pan_pndwh = 0
            pan_d3b = 0

            pan_bucket = _new_bucket({"name": "Pan India"}) if not is_lean else None
            reg_buckets: Dict[str, Dict[str, Any]] = {}
            cl_buckets: Dict[str, Dict[str, Any]] = {}
            al_buckets: Dict[str, Dict[str, Any]] = {}
            dc_buckets: Dict[str, Dict[str, Any]] = {}
            dex_buckets: Dict[str, Dict[str, Any]] = {}
            agent_buckets: Dict[Tuple[str, str, str, str], Dict[str, Any]] = {}
            cat_totals: Dict[str, Dict[str, Any]] = {}
            daily_rows_out: List[Dict[str, Any]] = []
            period_ei_acc: Dict[Tuple[str, str, str], Dict[str, Dict[str, int]]] = {}

            for r in raw_agent_rows:
                d_iso = normalize_iso_date(r.get("report_date"))
                if not d_iso:
                    continue
                raw_src_dc = _to_clean_str(r.get("source_dc"))
                dc_v = _to_clean_str(r.get("dc")) or raw_src_dc or "Unassigned"
                canon_src = dexter_to_src.get(dc_v.lower()) if dc_v else None
                src_dc = canon_src or raw_src_dc or "Unassigned"
                casper = _to_clean_str(r.get("casper_fhr_id")) or "NA"
                agent = _to_clean_str(r.get("agent_name"))
                if not agent or agent.upper() == "NA":
                    continue

                hmeta = (
                    hier_by_src.get(src_dc.lower())
                    or hier_by_src.get(normalize_dc_code(src_dc).lower())
                    or {}
                )
                reg = hmeta.get("region") or zone_by_dex.get(dc_v.lower()) or zone_by_src.get(src_dc.lower()) or "Unassigned"
                if reg == "Unassigned":
                    reg = zone_by_dex.get(dc_v.lower()) or zone_by_src.get(src_dc.lower()) or "Unassigned"
                city = hmeta.get("city") or ""

                al_v, cl_v = self._resolve_al_cl(dc_v, src_dc, by_dexter_cf, by_source_dc_cf)
                if al_v == "Unassigned" and hmeta.get("al") and hmeta["al"] != "Unassigned":
                    al_v = hmeta["al"]
                if cl_v == "Unassigned" and hmeta.get("cl") and hmeta["cl"] != "Unassigned":
                    cl_v = hmeta["cl"]

                if region_allowed_cf is not None and reg.casefold() not in region_allowed_cf:
                    continue
                if cl_allowed_cf is not None and cl_v.casefold() not in cl_allowed_cf:
                    continue
                if al_allowed_cf is not None and al_v.casefold() not in al_allowed_cf:
                    continue
                if q_term:
                    hay = f"{agent} {casper} {src_dc} {dc_v} {reg} {cl_v} {al_v}".casefold()
                    if q_term not in hay:
                        continue

                raw_cats = _parse_cat3_counts(r.get("cat3_counts"))
                raw_fwd = _to_clean_int(r.get("forward_task")) or 0
                raw_rev = _to_clean_int(r.get("reverse_task")) or 0

                if want_period_ei and period_defs:
                    pks = [pk for pk, (ps, pe) in period_defs.items() if ps <= d_iso <= pe]
                    if pks:
                        p_imd = 0
                        p_pnd = 0
                        p_d3b = 0
                        for raw_ck, raw_cv in raw_cats.items():
                            nc = _normalize_cat3_str(raw_ck)
                            cnt = _to_clean_int(raw_cv) or 0
                            if not nc or cnt <= 0:
                                continue
                            cf = nc.casefold()
                            if cf == _IMD_CATEGORY_KEY:
                                p_imd += cnt
                            elif cf == _PNDWH_CATEGORY_KEY:
                                p_pnd += cnt
                            elif cf == _DELAYED_3BD_CATEGORY_KEY:
                                p_d3b += cnt
                        pm_ag = period_ei_acc.setdefault(
                            (casper, agent, dc_v),
                            {pk: _empty_pcell() for pk in period_defs},
                        )
                        raw_tot = raw_fwd + raw_rev
                        for pk in pks:
                            c = pm_ag[pk]
                            c["fwd"] += raw_fwd
                            c["rev"] += raw_rev
                            c["total"] += raw_tot
                            c["imd_count"] += p_imd
                            c["pndwh_count"] += p_pnd
                            c["delayed_3bd_count"] += p_d3b

                if (s_iso is not None and d_iso < s_iso) or (e_iso is not None and d_iso > e_iso):
                    continue

                row_cats_cf: Dict[str, int] = {}
                cat_fwd = 0
                cat_rev = 0
                row_imd = 0
                row_pndwh = 0
                row_d3b = 0
                for raw_ck, raw_cv in raw_cats.items():
                    nc = _normalize_cat3_str(raw_ck)
                    cnt = _to_clean_int(raw_cv) or 0
                    if not nc or cnt <= 0 or _is_delayed_category3(nc):
                        continue
                    cat_freq[nc] += cnt
                    cf = nc.casefold()
                    c_leg = _resolve_category3_leg(cf)
                    if leg_filter and c_leg != leg_filter:
                        continue
                    if cat3_allowed_cf is not None and cf not in cat3_allowed_cf:
                        continue
                    row_cats_cf[cf] = row_cats_cf.get(cf, 0) + cnt
                    if cf == _IMD_CATEGORY_KEY:
                        row_imd += cnt
                    elif cf == _PNDWH_CATEGORY_KEY:
                        row_pndwh += cnt
                    elif cf == _DELAYED_3BD_CATEGORY_KEY:
                        row_d3b += cnt
                    if c_leg == "REVERSE":
                        cat_rev += cnt
                    else:
                        cat_fwd += cnt

                if cat3_allowed_cf is not None:
                    fwd = cat_fwd
                    rev = cat_rev
                else:
                    fwd = raw_fwd
                    rev = raw_rev
                    if leg_filter == "FORWARD":
                        rev = 0
                    elif leg_filter == "REVERSE":
                        fwd = 0

                if fwd + rev <= 0:
                    continue

                dates_seen.add(d_iso)
                agent_key = (casper, agent)
                pan_agents.add(agent_key)
                if reg and reg != "Unassigned":
                    pan_regions.add(reg)
                if cl_v and cl_v != "Unassigned":
                    pan_cls.add(cl_v)
                if al_v and al_v != "Unassigned":
                    pan_als.add(al_v)
                if src_dc and src_dc != "Unassigned":
                    pan_dcs.add(src_dc)
                if dc_v and dc_v != "Unassigned":
                    pan_dexters.add(dc_v)
                pan_fwd += fwd
                pan_rev += rev
                pan_tot += fwd + rev
                pan_imd += row_imd
                pan_pndwh += row_pndwh
                pan_d3b += row_d3b

                pkey = d_iso
                if not is_lean and pan_bucket is not None:
                    d_obj = date.fromisoformat(d_iso)
                    if gran == "weekly":
                        pkey, plabel, slabel, pstart, pend = self._sun_sat_week_info(d_obj)
                        pm = period_meta.setdefault(
                            pkey,
                            {
                                "period_key": pkey,
                                "period_label": plabel,
                                "short_label": slabel,
                                "start_date": pstart.isoformat(),
                                "end_date": pend.isoformat(),
                                "_dates": set(),
                                "forward_task": 0,
                                "reverse_task": 0,
                                "total_task": 0,
                                "_agents": set(),
                            },
                        )
                    else:
                        pkey = d_iso
                        pm = period_meta.setdefault(
                            pkey,
                            {
                                "period_key": d_iso,
                                "period_label": d_obj.strftime("%d %b"),
                                "short_label": d_iso[5:],
                                "start_date": d_iso,
                                "end_date": d_iso,
                                "_dates": set(),
                                "forward_task": 0,
                                "reverse_task": 0,
                                "total_task": 0,
                                "_agents": set(),
                            },
                        )
                    pm["_dates"].add(d_iso)
                    pm["forward_task"] += fwd
                    pm["reverse_task"] += rev
                    pm["total_task"] += fwd + rev
                    pm["_agents"].add(agent_key)

                    _add_to_bucket(pan_bucket, agent_key, reg, cl_v, al_v, src_dc, dc_v, pkey, fwd, rev, row_cats_cf)
                    _add_to_bucket(
                        reg_buckets.setdefault(reg, _new_bucket({"region": reg})),
                        agent_key, reg, cl_v, al_v, src_dc, dc_v, pkey, fwd, rev, row_cats_cf,
                    )
                    _add_to_bucket(
                        cl_buckets.setdefault(cl_v, _new_bucket({"cl": cl_v})),
                        agent_key, reg, cl_v, al_v, src_dc, dc_v, pkey, fwd, rev, row_cats_cf,
                    )
                    _add_to_bucket(
                        al_buckets.setdefault(al_v, _new_bucket({"al": al_v, "cl": cl_v})),
                        agent_key, reg, cl_v, al_v, src_dc, dc_v, pkey, fwd, rev, row_cats_cf,
                    )
                    _add_to_bucket(
                        dc_buckets.setdefault(src_dc, _new_bucket({"source_dc": src_dc, "region": reg, "al": al_v, "cl": cl_v})),
                        agent_key, reg, cl_v, al_v, src_dc, dc_v, pkey, fwd, rev, row_cats_cf,
                    )
                    _add_to_bucket(
                        dex_buckets.setdefault(
                            dc_v,
                            _new_bucket({"dexter": dc_v, "source_dc": src_dc, "region": reg, "city": city, "al": al_v, "cl": cl_v}),
                        ),
                        agent_key, reg, cl_v, al_v, src_dc, dc_v, pkey, fwd, rev, row_cats_cf,
                    )

                ag_key4 = (casper, agent, src_dc, dc_v)
                ag_b = agent_buckets.get(ag_key4)
                if ag_b is None:
                    ag_b = {
                        "casper_fhr_id": casper,
                        "agent_name": agent,
                        "region": reg,
                        "cl": cl_v,
                        "al": al_v,
                        "source_dc": src_dc,
                        "dc": dc_v,
                        "_dates": set(),
                        "forward_task": 0,
                        "reverse_task": 0,
                        "total_task": 0,
                        "imd_count": 0,
                        "pndwh_count": 0,
                        "delayed_3bd_count": 0,
                        "_cats": Counter(),
                    }
                    if not is_lean:
                        ag_b["ofd"] = 0
                        ag_b["ofp"] = 0
                        ag_b["_periods"] = {}
                    agent_buckets[ag_key4] = ag_b
                ag_b["_dates"].add(d_iso)
                ag_b["forward_task"] += fwd
                ag_b["reverse_task"] += rev
                ag_b["total_task"] += fwd + rev
                ag_b["imd_count"] += row_imd
                ag_b["pndwh_count"] += row_pndwh
                ag_b["delayed_3bd_count"] += row_d3b
                for cf, cv in row_cats_cf.items():
                    ag_b["_cats"][cf] += cv
                    if not is_lean:
                        ct = cat_totals.setdefault(
                            cf,
                            {"_cf": cf, "leg": _resolve_category3_leg(cf), "task_count": 0, "_agents": set(), "_dexters": set(), "_dcs": set()},
                        )
                        ct["task_count"] += cv
                        ct["_agents"].add(agent_key)
                        ct["_dexters"].add(dc_v)
                        ct["_dcs"].add(src_dc)
                if not is_lean:
                    ap = ag_b["_periods"].setdefault(pkey, {"forward_task": 0, "reverse_task": 0, "total_task": 0})
                    ap["forward_task"] += fwd
                    ap["reverse_task"] += rev
                    ap["total_task"] += fwd + rev

                if want_daily:
                    daily_rows_out.append(
                        {
                            "report_date": d_iso,
                            "casper_fhr_id": casper,
                            "agent_name": agent,
                            "region": reg,
                            "cl": cl_v,
                            "al": al_v,
                            "source_dc": src_dc,
                            "dc": dc_v,
                            "forward_task": fwd,
                            "reverse_task": rev,
                            "total_task": fwd + rev,
                            "cat3_counts": row_cats_cf,
                        }
                    )

            cat3_canon = _build_case_canonical_map(cat_freq.items())

            def _canon_counter(raw_counter: Counter) -> Counter:
                remapped: Counter = Counter()
                for cf, cnt in raw_counter.items():
                    remapped[cat3_canon.get(cf, cf)] += cnt
                return remapped

            periods: List[Dict[str, Any]] = []
            pan_india: Optional[Dict[str, Any]] = None
            by_region: List[Dict[str, Any]] = []
            by_cl: List[Dict[str, Any]] = []
            by_al: List[Dict[str, Any]] = []
            by_source_dc: List[Dict[str, Any]] = []
            by_dexter: List[Dict[str, Any]] = []
            by_category_3: List[Dict[str, Any]] = []
            pan_vol = [0, 0]

            if not is_lean and pan_bucket is not None:
                periods = [
                    {
                        "period_key": pm["period_key"],
                        "period_label": pm["period_label"],
                        "short_label": pm["short_label"],
                        "start_date": pm["start_date"],
                        "end_date": pm["end_date"],
                        "days_count": len(pm["_dates"]),
                        "forward_task": pm["forward_task"],
                        "reverse_task": pm["reverse_task"],
                        "total_task": pm["total_task"],
                        "agent_count": len(pm["_agents"]),
                    }
                    for pm in (period_meta[k] for k in sorted(period_meta.keys()))
                ]

                def _finalize_bucket(b: Dict[str, Any], include_meta: Tuple[str, ...] = ()) -> Dict[str, Any]:
                    ag_cnt = len(b["_agents"])
                    tot = b["total_task"]
                    canon_cats = _canon_counter(b["_cats"])
                    top_c, top_cnt = self._top_category_for(canon_cats)
                    imd_cnt, pndwh_cnt = _tracked_counts_from_counter(canon_cats)
                    out: Dict[str, Any] = {k: b[k] for k in include_meta if k in b}
                    if "regions" in include_meta:
                        out["regions"] = sorted(b["_regions"])
                    out.update(
                        {
                            "cl_count": len(b["_cls"]),
                            "al_count": len(b["_als"]),
                            "source_dc_count": len(b["_dcs"]),
                            "dexter_count": len(b["_dexters"]),
                            "agent_count": ag_cnt,
                            "forward_task": b["forward_task"],
                            "reverse_task": b["reverse_task"],
                            "total_task": tot,
                            "imd_count": imd_cnt,
                            "pndwh_count": pndwh_cnt,
                            "avg_per_agent": round(tot / ag_cnt, 2) if ag_cnt > 0 else 0.0,
                            "top_category_3": top_c,
                            "top_category_count": top_cnt,
                            "cat3_counts": dict(canon_cats.most_common()),
                            "periods": b["_periods"],
                        }
                    )
                    return out

                # Enrich hierarchy nodes (e2e_dexter_task_per_1k) ONLY — individual agent EI is not computed.
                dex_vol_filters = {
                    k: clean_filters[k]
                    for k in ("region", "cl", "al", "source_dc", "dexter", "data_status")
                    if k in clean_filters
                }
                if _preloaded_dex_rows is not None:
                    dex_vol_rows = _preloaded_dex_rows
                else:
                    dex_vol_rows, _, _, _ = self._load_scoped_dexter_and_cat3(
                        start_date=start_date,
                        end_date=end_date,
                        clean_filters=dex_vol_filters,
                        leg_filter=leg_filter,
                        fetch_cat3=False,
                    )
                reg_vol: Dict[str, List[int]] = {}
                cl_vol: Dict[str, List[int]] = {}
                al_vol: Dict[str, List[int]] = {}
                dc_vol: Dict[str, List[int]] = {}
                dex_vol: Dict[str, List[int]] = {}
                for r in dex_vol_rows:
                    ofd_r, _, ofp_r, _ = self._leg_task_counts(r, None)
                    pan_vol[0] += ofd_r
                    pan_vol[1] += ofp_r
                    rg_k = _to_clean_str(r.get("region")) or "Unassigned"
                    cl_k = _to_clean_str(r.get("cl")) or "Unassigned"
                    al_k = _to_clean_str(r.get("al")) or "Unassigned"
                    dc_k = _to_clean_str(r.get("source_dc")) or "Unassigned"
                    dx_k = _to_clean_str(r.get("dexter")) or ""
                    for mp, kk in (
                        (reg_vol, rg_k),
                        (cl_vol, cl_k),
                        (al_vol, al_k),
                        (dc_vol, dc_k),
                        (dex_vol, dx_k),
                    ):
                        if not kk:
                            continue
                        acc = mp.setdefault(kk, [0, 0])
                        acc[0] += ofd_r
                        acc[1] += ofp_r

                def _attach_vol(node: Dict[str, Any], vol_pair: Tuple[int, int] | List[int]) -> Dict[str, Any]:
                    ofd_v = int(vol_pair[0])
                    ofp_v = int(vol_pair[1])
                    node["ofd"] = ofd_v
                    node["ofp"] = ofp_v
                    node["fwd_task_per_1k"] = self._rate_1k(node["forward_task"], ofd_v) if ofd_v > 0 else None
                    node["rev_task_per_1k"] = self._rate_1k(node["reverse_task"], ofp_v) if ofp_v > 0 else None
                    return node

                pan_india = _attach_vol(_finalize_bucket(pan_bucket, ("name",)), pan_vol)
                by_region = sorted(
                    (_attach_vol(_finalize_bucket(b, ("region",)), reg_vol.get(b["region"], (0, 0))) for b in reg_buckets.values()),
                    key=lambda x: (-x["total_task"], x["region"]),
                )
                by_cl = sorted(
                    (_attach_vol(_finalize_bucket(b, ("cl", "regions")), cl_vol.get(b["cl"], (0, 0))) for b in cl_buckets.values()),
                    key=lambda x: (-x["total_task"], x["cl"]),
                )
                by_al = sorted(
                    (_attach_vol(_finalize_bucket(b, ("al", "cl", "regions")), al_vol.get(b["al"], (0, 0))) for b in al_buckets.values()),
                    key=lambda x: (-x["total_task"], x["al"]),
                )
                by_source_dc = sorted(
                    (_attach_vol(_finalize_bucket(b, ("source_dc", "region", "al", "cl")), dc_vol.get(b["source_dc"], (0, 0))) for b in dc_buckets.values()),
                    key=lambda x: (-x["total_task"], x["source_dc"]),
                )
                by_dexter = sorted(
                    (_attach_vol(_finalize_bucket(b, ("dexter", "source_dc", "region", "city", "al", "cl")), dex_vol.get(b["dexter"], (0, 0))) for b in dex_buckets.values()),
                    key=lambda x: (-x["total_task"], x["dexter"]),
                )

                total_cat_tasks = sum(c["task_count"] for c in cat_totals.values())
                by_category_3 = sorted(
                    (
                        {
                            "category_3": cat3_canon.get(c["_cf"], c["_cf"]),
                            "leg": c["leg"],
                            "task_count": c["task_count"],
                            "share_pct": round((c["task_count"] / total_cat_tasks) * 100.0, 2) if total_cat_tasks > 0 else 0.0,
                            "agent_count": len(c["_agents"]),
                            "dexter_count": len(c["_dexters"]),
                            "source_dc_count": len(c["_dcs"]),
                        }
                        for c in cat_totals.values()
                    ),
                    key=lambda x: (-x["task_count"], x["category_3"]),
                )

            agents_all: List[Dict[str, Any]] = []
            matched_agent_ofd = 0
            matched_agent_ofp = 0
            for ag in agent_buckets.values():
                canon_cats = _canon_counter(ag["_cats"])
                top_c, top_cnt = self._top_category_for(canon_cats)
                item: Dict[str, Any] = {
                    "casper_fhr_id": ag["casper_fhr_id"],
                    "agent_name": ag["agent_name"],
                    "region": ag["region"],
                    "cl": ag["cl"],
                    "al": ag["al"],
                    "source_dc": ag["source_dc"],
                    "dc": ag["dc"],
                    "active_days": len(ag["_dates"]),
                    "forward_task": ag["forward_task"],
                    "reverse_task": ag["reverse_task"],
                    "total_task": ag["total_task"],
                    "imd_count": ag["imd_count"],
                    "pndwh_count": ag["pndwh_count"],
                    "delayed_3bd_count": ag["delayed_3bd_count"],
                    "top_category_3": top_c,
                    "top_category_count": top_cnt,
                }
                if not is_lean:
                    ofd_v = int(ag["ofd"])
                    ofp_v = int(ag["ofp"])
                    matched_agent_ofd += ofd_v
                    matched_agent_ofp += ofp_v
                    item["ofd"] = ofd_v
                    item["ofp"] = ofp_v
                    item["fwd_task_per_1k"] = self._rate_1k(ag["forward_task"], ofd_v) if ofd_v > 0 else None
                    item["rev_task_per_1k"] = self._rate_1k(ag["reverse_task"], ofp_v) if ofp_v > 0 else None
                    item["cat3_counts"] = dict(canon_cats.most_common())
                    item["periods"] = ag["_periods"]
                if want_period_ei:
                    pm_ag = period_ei_acc.get((ag["casper_fhr_id"], ag["agent_name"], ag["dc"]))
                    item["period_ei"] = (
                        {pk: dict(pm_ag[pk]) for pk in period_defs}
                        if pm_ag is not None
                        else {pk: _empty_pcell() for pk in period_defs}
                    )
                agents_all.append(item)

            agents_all.sort(
                key=lambda x: (-x["total_task"], -x["active_days"], x["agent_name"], x["casper_fhr_id"])
            )
            total_unique_agents = len(agents_all)
            sorted_dates = sorted(dates_seen)
            total_agents_cnt = len(pan_agents)
            summary: Dict[str, Any] = {
                "total_agents": total_agents_cnt,
                "total_unique_agents": total_unique_agents,
                "total_ofd": pan_vol[0],
                "total_ofp": pan_vol[1],
                "agent_matched_ofd": matched_agent_ofd,
                "agent_matched_ofp": matched_agent_ofp,
                "fwd_task_per_1k": self._rate_1k(pan_fwd, pan_vol[0]) if pan_vol[0] > 0 else None,
                "rev_task_per_1k": self._rate_1k(pan_rev, pan_vol[1]) if pan_vol[1] > 0 else None,
                "total_forward_task": pan_fwd,
                "total_reverse_task": pan_rev,
                "total_tasks": pan_tot,
                "imd_count": pan_india["imd_count"] if pan_india is not None else pan_imd,
                "pndwh_count": pan_india["pndwh_count"] if pan_india is not None else pan_pndwh,
                "delayed_3bd_count": pan_d3b,
                "avg_tasks_per_agent": round(pan_tot / total_agents_cnt, 2) if total_agents_cnt > 0 else 0.0,
                "unique_regions": len(by_region) if not is_lean else len(pan_regions),
                "unique_cls": len(by_cl) if not is_lean else len(pan_cls),
                "unique_als": len(by_al) if not is_lean else len(pan_als),
                "unique_source_dcs": len(by_source_dc) if not is_lean else len(pan_dcs),
                "unique_dexters": len(by_dexter) if not is_lean else len(pan_dexters),
                "dates_count": len(sorted_dates),
                "start_date": sorted_dates[0] if sorted_dates else s_iso,
                "end_date": sorted_dates[-1] if sorted_dates else e_iso,
            }

            if want_daily:
                for dr in daily_rows_out:
                    if dr["cat3_counts"]:
                        dr["cat3_counts"] = {
                            cat3_canon.get(k, k): v for k, v in dr["cat3_counts"].items()
                        }
                daily_rows_out.sort(key=lambda x: (x["report_date"], -x["total_task"], x["agent_name"]), reverse=False)
                daily_rows_out.sort(key=lambda x: x["report_date"], reverse=True)

            period_meta_out = (
                {pk: {"start": ps, "end": pe} for pk, (ps, pe) in period_defs.items()}
                if want_period_ei
                else None
            )

            base_data = {
                "summary": summary,
                "periods": periods,
                "pan_india": pan_india,
                "by_region": by_region,
                "by_cl": by_cl,
                "by_al": by_al,
                "by_source_dc": by_source_dc,
                "by_dexter": by_dexter,
                "by_category_3": by_category_3,
                "agents_all": agents_all,
                "period_meta": period_meta_out,
                "anchor_date": anchor_iso,
                "daily_rows": daily_rows_out if want_daily else None,
            }
            if not want_daily:
                self._cache_set(base_cache_key, base_data)

        agents_all = base_data["agents_all"]
        agents_sorted = self._sort_agent_analytics_rows(agents_all, norm_sort_by, norm_sort_dir)
        total_count = len(agents_sorted)
        agents_out = agents_sorted[safe_offset : safe_offset + safe_limit]
        has_more = (safe_offset + len(agents_out)) < total_count
        if want_period_ei and anchor_iso and agents_out:
            period_defs_out, p_start_out, p_end_out = self._period_defs_for_anchor(anchor_iso)
            agents_out = self._enrich_agents_period_ofd_ofp(
                agents_out,
                anchor_iso=anchor_iso,
                period_defs=period_defs_out,
                p_start=p_start_out,
                p_end=p_end_out,
                dc_field="dc",
                clone=True,
            )

        payload_out: Dict[str, Any] = {
            "success": True,
            "granularity": gran,
            "filters": clean_filters,
            "summary": base_data["summary"],
            "periods": base_data["periods"],
            "pan_india": base_data["pan_india"],
            "by_region": base_data["by_region"],
            "by_cl": base_data["by_cl"],
            "by_al": base_data["by_al"],
            "by_source_dc": base_data["by_source_dc"],
            "by_dexter": base_data["by_dexter"],
            "by_category_3": base_data["by_category_3"],
            "agents": agents_out,
            "total_count": total_count,
            "offset": safe_offset,
            "limit": safe_limit,
            "has_more": has_more,
        }
        if want_period_ei:
            payload_out["period_meta"] = base_data["period_meta"] or {}
            payload_out["anchor_date"] = base_data["anchor_date"]
        if want_daily and base_data["daily_rows"] is not None:
            payload_out["daily_rows"] = base_data["daily_rows"]

        return payload_out

    def get_agent_detail(
        self,
        casper_fhr_id: str = "",
        agent_name: str = "",
        dc: Optional[str] = None,
        start_date: Any = None,
        end_date: Any = None,
        raw_limit: int = 500,
    ) -> Dict[str, Any]:
        """
        Fetch complete agent profile: KPIs (with D-1 OFD/OFP EI when available),
        daily/weekly trend, non-delayed Category 3 breakdown (from 60d `e2e_agent_tasks`),
        and recent tracking numbers (from 10d `e2e_raw_data`).
        """
        casper_clean = _to_clean_str(casper_fhr_id)
        name_clean = _to_clean_str(agent_name)
        dc_clean = _to_clean_str(dc)
        if not casper_clean and not name_clean:
            raise ValueError("casper_fhr_id or agent_name is required")

        if not self.is_configured():
            return {
                "success": False,
                "agent": {
                    "casper_fhr_id": casper_clean or "NA",
                    "agent_name": name_clean or "Unknown",
                    "dexter": dc_clean or "",
                    "source_dc": "",
                    "region": "",
                    "city": "",
                    "al": "Unassigned",
                    "cl": "Unassigned",
                },
                "summary": {
                    "total_ofd": 0,
                    "total_forward_task": 0,
                    "fwd_task_per_1k": None,
                    "total_ofp": 0,
                    "total_reverse_task": 0,
                    "rev_task_per_1k": None,
                    "total_tasks": 0,
                    "total_cat3_tasks": 0,
                    "active_days": 0,
                    "dates_count": 0,
                },
                "daily_trend": [],
                "weekly_trend": [],
                "by_category_3": [],
                "raw_rows": [],
                "raw_count": 0,
            }

        s_iso = normalize_iso_date(start_date) if start_date is not None else None
        e_iso = normalize_iso_date(end_date) if end_date is not None else None
        cache_key = (
            "get_agent_detail",
            (casper_clean or "").casefold(),
            (name_clean or "").casefold(),
            (dc_clean or "").casefold(),
            s_iso,
            e_iso,
            int(raw_limit),
        )
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        at_filters: Dict[str, Any] = {}
        raw_filters: Dict[str, Any] = {}
        if casper_clean and casper_clean.upper() != "NA":
            at_filters["casper_fhr_id"] = f"eq.{casper_clean}"
            raw_filters["casper_fhr_id"] = f"eq.{casper_clean}"
        else:
            at_filters["agent_name"] = f"eq.{name_clean}"
            raw_filters["agent_name"] = f"eq.{name_clean}"
        if dc_clean:
            at_filters["dc"] = f"eq.{dc_clean}"
            raw_filters["dexter"] = f"eq.{dc_clean}"

        with ThreadPoolExecutor(max_workers=2) as executor:
            fut_at = executor.submit(
                self._paginated_get,
                "e2e_agent_tasks",
                params=self._build_query_params(
                    start_date=start_date,
                    end_date=end_date,
                    filters=at_filters,
                    select_cols="report_date,casper_fhr_id,agent_name,source_dc,dc,forward_task,reverse_task,total_task,cat3_counts",
                ),
                order="report_date.asc,dc.asc,id.asc",
                limit=5000,
                offset=0,
            )
            fut_raw = executor.submit(
                self._paginated_get,
                "e2e_raw_data",
                params=self._build_query_params(
                    start_date=start_date, end_date=end_date, filters=raw_filters
                ),
                order="report_date.desc,id.desc",
                limit=max(1, min(int(raw_limit), 5000)),
                offset=0,
            )
            agent_task_rows = fut_at.result()
            raw_rows = fut_raw.result()

        by_dexter, by_source_dc = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        raw_rows = self._enrich_al_cl_rows(raw_rows, by_dexter, by_source_dc, dexter_to_src)

        day_buckets: Dict[str, Dict[str, Any]] = {}
        cat_counter: Counter = Counter()
        total_fwd = 0
        total_rev = 0
        first_src = ""
        first_dc = dc_clean or ""
        resolved_name = name_clean
        resolved_casper = casper_clean

        for r in agent_task_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            if not first_src:
                first_src = _to_clean_str(r.get("source_dc")) or ""
            if not first_dc:
                first_dc = _to_clean_str(r.get("dc")) or ""
            if not resolved_name:
                resolved_name = _to_clean_str(r.get("agent_name")) or ""
            if not resolved_casper:
                resolved_casper = _to_clean_str(r.get("casper_fhr_id")) or ""

            fwd = _to_clean_int(r.get("forward_task")) or 0
            rev = _to_clean_int(r.get("reverse_task")) or 0
            total_fwd += fwd
            total_rev += rev

            db = day_buckets.setdefault(
                d_iso,
                {"forward_task": 0, "reverse_task": 0, "cat3_tasks": 0, "imd_count": 0, "pndwh_count": 0, "delayed_3bd_count": 0},
            )
            db["forward_task"] += fwd
            db["reverse_task"] += rev

            cc = _parse_cat3_counts(r.get("cat3_counts"))
            if cc:
                for ck, cv in cc.items():
                    nc = _normalize_cat3_str(ck)
                    cnt = _to_clean_int(cv) or 0
                    if nc and cnt > 0 and not _is_delayed_category3(nc):
                        cat_counter[nc] += cnt
                        db["cat3_tasks"] += cnt
                        cf = nc.casefold()
                        if cf == _IMD_CATEGORY_KEY:
                            db["imd_count"] += cnt
                        elif cf == _PNDWH_CATEGORY_KEY:
                            db["pndwh_count"] += cnt
                        elif cf == _DELAYED_3BD_CATEGORY_KEY:
                            db["delayed_3bd_count"] += cnt

        if not first_src and raw_rows:
            first_src = _to_clean_str(raw_rows[0].get("source_dc")) or ""
        if not first_dc and raw_rows:
            first_dc = _to_clean_str(raw_rows[0].get("dexter")) or ""
        if not resolved_name and raw_rows:
            resolved_name = _to_clean_str(raw_rows[0].get("agent_name")) or ""
        if not resolved_casper and raw_rows:
            resolved_casper = _to_clean_str(raw_rows[0].get("casper_fhr_id")) or ""

        if first_dc and dexter_to_src.get(first_dc.lower()):
            first_src = dexter_to_src[first_dc.lower()]

        hier_meta: Dict[str, Any] = {}
        if first_src:
            hier_map = self._load_dc_hierarchy_map()
            hier_meta = (
                hier_map.get(first_src.lower())
                or hier_map.get(normalize_dc_code(first_src).lower())
                or {}
            )

        mapped_al, mapped_cl = self._resolve_al_cl(first_dc, first_src, by_dexter, by_source_dc)
        if mapped_al == "Unassigned" and _to_clean_str(hier_meta.get("al")):
            mapped_al = _to_clean_str(hier_meta.get("al"))
        if mapped_cl == "Unassigned" and _to_clean_str(hier_meta.get("cl")):
            mapped_cl = _to_clean_str(hier_meta.get("cl"))

        agent_meta = {
            "casper_fhr_id": resolved_casper or "NA",
            "agent_name": resolved_name or "Unknown",
            "dexter": first_dc,
            "source_dc": first_src,
            "region": _to_clean_str(hier_meta.get("region"))
            or (_to_clean_str(raw_rows[0].get("region")) if raw_rows else "")
            or "",
            "city": _to_clean_str(hier_meta.get("city"))
            or (_to_clean_str(raw_rows[0].get("city")) if raw_rows else "")
            or "",
            "al": mapped_al,
            "cl": mapped_cl,
        }

        all_days = sorted(day_buckets.keys())
        daily_trend: List[Dict[str, Any]] = []
        for d_iso in all_days:
            tb = day_buckets[d_iso]
            fwd = tb["forward_task"]
            rev = tb["reverse_task"]
            daily_trend.append(
                {
                    "report_date": d_iso,
                    "ofd": 0,
                    "forward_task": fwd,
                    "ofp": 0,
                    "reverse_task": rev,
                    "cat3_tasks": tb["cat3_tasks"],
                    "imd_count": tb["imd_count"],
                    "pndwh_count": tb["pndwh_count"],
                    "delayed_3bd_count": tb["delayed_3bd_count"],
                    "fwd_task_per_1k": None,
                    "rev_task_per_1k": None,
                    "total_tasks": fwd + rev,
                }
            )
        weekly_trend = self._build_weekly_trend(daily_trend)

        total_tasks = total_fwd + total_rev
        total_cat3_tasks = sum(cat_counter.values())
        imd_total, pndwh_total = _tracked_counts_from_counter(cat_counter)
        delayed_3bd_total = _delayed_3bd_count_from_counter(cat_counter)
        by_category_3 = sorted(
            (
                {
                    "category_3": cat,
                    "leg": _resolve_category3_leg(cat),
                    "task_count": cnt,
                    "share_pct": round((cnt / total_cat3_tasks) * 100.0, 2) if total_cat3_tasks > 0 else 0.0,
                }
                for cat, cnt in cat_counter.items()
            ),
            key=lambda x: (-x["task_count"], x["category_3"]),
        )

        summary = {
            "total_ofd": 0,
            "total_forward_task": total_fwd,
            "fwd_task_per_1k": None,
            "total_ofp": 0,
            "total_reverse_task": total_rev,
            "rev_task_per_1k": None,
            "total_tasks": total_tasks,
            "total_cat3_tasks": total_cat3_tasks,
            "imd_count": imd_total,
            "pndwh_count": pndwh_total,
            "delayed_3bd_count": delayed_3bd_total,
            "active_days": len(day_buckets),
            "dates_count": len(all_days),
        }

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "agent": agent_meta,
                "summary": summary,
                "daily_trend": daily_trend,
                "weekly_trend": weekly_trend,
                "by_category_3": by_category_3,
                "raw_rows": raw_rows,
                "raw_count": len(raw_rows),
            },
        )

    def get_period_ei_matrix(
        self,
        anchor_date: Any = None,
        include_agents: bool = False,
        source_dc: Optional[str] = None,
        dexter: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Compute rolling period EI + tracked Category 3 counts (`imd_count`, `pndwh_count`,
        `delayed_3bd_count`) anchored to `anchor_date` (defaults to latest ingested date) across:
          - today (`anchor_date`)
          - yesterday (`anchor_date - 1d`)
          - this_week (Sun–Sat containing `anchor_date`)
        Keyed by `network`, `by_region`, `by_cl`, `by_al`, `by_source_dc`, `by_dexter`
        (and optionally `by_agent` keyed by `"{casper_fhr_id}||{agent_name}||{dc}"` when `include_agents=True`).
        When `include_agents=True`, `d1_agent_view` is NOT scanned; agent cells contain only
        `{fwd, rev, total, imd_count, pndwh_count, delayed_3bd_count}` (no individual EI).
        Optional `source_dc` / `dexter` scope trims `e2e_agent_tasks` fetches when `include_agents=True`.
        """
        if not self.is_configured():
            return {
                "success": False,
                "anchor_date": None,
                "ingest_version": "unconfigured",
                "periods": {},
                "network": {},
                "by_region": {},
                "by_cl": {},
                "by_al": {},
                "by_source_dc": {},
                "by_dexter": {},
                "by_agent": {},
            }

        ingest_ver = self.get_ingest_version()

        anchor_iso = self._resolve_anchor_iso(anchor_date)
        src_filter = _to_clean_str(source_dc)
        dex_filter = _to_clean_str(dexter)
        cache_key = ("get_period_ei_matrix", anchor_iso, bool(include_agents), src_filter or "", dex_filter or "")
        hit, cached = self._cache_get(cache_key)
        if hit:
            return cached

        period_defs, fetch_start, fetch_end = self._period_defs_for_anchor(anchor_iso)

        tracked_keys = (_IMD_CATEGORY_KEY, _PNDWH_CATEGORY_KEY, _DELAYED_3BD_CATEGORY_KEY)

        def _empty_cell() -> Dict[str, Any]:
            return {
                "ofd": 0,
                "fwd": 0,
                "ofp": 0,
                "rev": 0,
                "total": 0,
                "imd_count": 0,
                "pndwh_count": 0,
                "delayed_3bd_count": 0,
                "fwd_ei": None,
                "rev_ei": None,
            }

        def _empty_agent_cell() -> Dict[str, Any]:
            return {
                "fwd": 0,
                "rev": 0,
                "total": 0,
                "imd_count": 0,
                "pndwh_count": 0,
                "delayed_3bd_count": 0,
            }

        def _empty_row() -> Dict[str, Dict[str, Any]]:
            return {pk: _empty_cell() for pk in period_defs}

        def _empty_agent_row() -> Dict[str, Dict[str, Any]]:
            return {pk: _empty_agent_cell() for pk in period_defs}

        def _matching_periods(d_iso: str) -> List[str]:
            return [pk for pk, (ps, pe) in period_defs.items() if ps <= d_iso <= pe]

        def _finalize_map(raw_map: Dict[str, Dict[str, Dict[str, Any]]]) -> Dict[str, Dict[str, Dict[str, Any]]]:
            out: Dict[str, Dict[str, Dict[str, Any]]] = {}
            for entity_key, pmap in raw_map.items():
                ep: Dict[str, Dict[str, Any]] = {}
                for pk, cell in pmap.items():
                    ep[pk] = {
                        **cell,
                        "total": cell["fwd"] + cell["rev"],
                        "fwd_ei": self._rate_1k(cell["fwd"], cell["ofd"]) if cell["ofd"] > 0 else None,
                        "rev_ei": self._rate_1k(cell["rev"], cell["ofp"]) if cell["ofp"] > 0 else None,
                    }
                out[entity_key] = ep
            return out

        def _finalize_row(pmap: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
            return {
                pk: {
                    **cell,
                    "total": cell["fwd"] + cell["rev"],
                    "fwd_ei": self._rate_1k(cell["fwd"], cell["ofd"]) if cell["ofd"] > 0 else None,
                    "rev_ei": self._rate_1k(cell["rev"], cell["ofp"]) if cell["ofp"] > 0 else None,
                }
                for pk, cell in pmap.items()
            }

        def _finalize_agent_map(raw_map: Dict[str, Dict[str, Dict[str, Any]]]) -> Dict[str, Dict[str, Dict[str, Any]]]:
            out: Dict[str, Dict[str, Dict[str, Any]]] = {}
            for entity_key, pmap in raw_map.items():
                out[entity_key] = {
                    pk: {
                        "fwd": cell["fwd"],
                        "rev": cell["rev"],
                        "total": cell["fwd"] + cell["rev"],
                        "imd_count": cell["imd_count"],
                        "pndwh_count": cell["pndwh_count"],
                        "delayed_3bd_count": cell["delayed_3bd_count"],
                    }
                    for pk, cell in pmap.items()
                }
            return out

        snap_hit = self._slice_hot_snapshot(fetch_start, fetch_end, need_cat3=True)
        if snap_hit is not None:
            dex_rows, all_cat_snap = snap_hit
            cat_rows = [
                r for r in all_cat_snap
                if _normalize_cat3_str(r.get("category_3")).casefold() in tracked_keys
            ]
        else:
            with ThreadPoolExecutor(max_workers=2) as executor:
                fut_dex = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_task_per_1k",
                    params=self._build_query_params(
                        start_date=fetch_start,
                        end_date=fetch_end,
                        select_cols="report_date,region,source_dc,dexter,ofd,forward_task,ofp,reverse_task",
                    ),
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                fut_cat = executor.submit(
                    self._paginated_get,
                    "e2e_dexter_category_3",
                    params=[
                        ("select", "report_date,region,source_dc,dexter,category_3,task_count"),
                        ("report_date", f"gte.{fetch_start}"),
                        ("report_date", f"lte.{fetch_end}"),
                        ("or", "(category_3.ilike.*Incorrectly Marked Delivered*,category_3.ilike.*Picked Up Not Delivered To WH*,category_3.ilike.*Delayed more than 3 Business days*)"),
                    ],
                    order="report_date.asc,dexter.asc,id.asc",
                    limit=100000,
                    offset=0,
                )
                dex_rows = fut_dex.result()
                cat_rows = fut_cat.result()

        by_dexter_alcl, by_src_alcl = self._load_dc_mapping_al_cl()
        dexter_to_src = self._get_dc_mapping_code_maps()[2]
        dex_rows = self._enrich_al_cl_rows(dex_rows, by_dexter_alcl, by_src_alcl, dexter_to_src)
        cat_rows = self._enrich_al_cl_rows(cat_rows, by_dexter_alcl, by_src_alcl, dexter_to_src)

        net_acc = _empty_row()
        reg_acc: Dict[str, Dict[str, Dict[str, Any]]] = {}
        cl_acc: Dict[str, Dict[str, Dict[str, Any]]] = {}
        al_acc: Dict[str, Dict[str, Dict[str, Any]]] = {}
        dc_acc: Dict[str, Dict[str, Dict[str, Any]]] = {}
        dex_acc: Dict[str, Dict[str, Dict[str, Any]]] = {}

        for r in dex_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            pks = _matching_periods(d_iso)
            if not pks:
                continue
            ofd, fwd, ofp, rev = self._leg_task_counts(r, None)
            reg = _to_clean_str(r.get("region")) or "Unassigned"
            cl = _to_clean_str(r.get("cl")) or "Unassigned"
            al = _to_clean_str(r.get("al")) or "Unassigned"
            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            dex = _to_clean_str(r.get("dexter")) or ""

            targets = [
                net_acc,
                reg_acc.setdefault(reg, _empty_row()),
                cl_acc.setdefault(cl, _empty_row()),
                al_acc.setdefault(al, _empty_row()),
                dc_acc.setdefault(src_dc, _empty_row()),
            ]
            if dex:
                targets.append(dex_acc.setdefault(dex, _empty_row()))
            for pk in pks:
                for t in targets:
                    c = t[pk]
                    c["ofd"] += ofd
                    c["fwd"] += fwd
                    c["ofp"] += ofp
                    c["rev"] += rev
                    c["total"] += fwd + rev

        for r in cat_rows:
            d_iso = normalize_iso_date(r.get("report_date"))
            if not d_iso:
                continue
            pks = _matching_periods(d_iso)
            if not pks:
                continue
            cf = _normalize_cat3_str(r.get("category_3")).casefold()
            is_imd = cf == _IMD_CATEGORY_KEY
            is_pnd = cf == _PNDWH_CATEGORY_KEY
            is_d3b = cf == _DELAYED_3BD_CATEGORY_KEY
            if not is_imd and not is_pnd and not is_d3b:
                continue
            cnt = _to_clean_int(r.get("task_count")) or 0
            if cnt <= 0:
                continue
            reg = _to_clean_str(r.get("region")) or "Unassigned"
            cl = _to_clean_str(r.get("cl")) or "Unassigned"
            al = _to_clean_str(r.get("al")) or "Unassigned"
            src_dc = _to_clean_str(r.get("source_dc")) or "Unassigned"
            dex = _to_clean_str(r.get("dexter")) or ""

            targets = [
                net_acc,
                reg_acc.setdefault(reg, _empty_row()),
                cl_acc.setdefault(cl, _empty_row()),
                al_acc.setdefault(al, _empty_row()),
                dc_acc.setdefault(src_dc, _empty_row()),
            ]
            if dex:
                targets.append(dex_acc.setdefault(dex, _empty_row()))
            for pk in pks:
                for t in targets:
                    c = t[pk]
                    if is_imd:
                        c["imd_count"] += cnt
                    elif is_pnd:
                        c["pndwh_count"] += cnt
                    elif is_d3b:
                        c["delayed_3bd_count"] += cnt

        ag_acc: Dict[str, Dict[str, Dict[str, Any]]] = {}
        if include_agents:
            ag_db_filters: Dict[str, Any] = {}
            if dex_filter:
                ag_db_filters["dc"] = f"eq.{dex_filter}"
            elif src_filter:
                canonical_dexters = self._get_canonical_dexters_for_source_dc(src_filter)
                if canonical_dexters:
                    ag_db_filters["dc"] = self._postgrest_in_expr(canonical_dexters)
                else:
                    ag_db_filters["source_dc"] = f"eq.{src_filter}"

            at_rows = self._paginated_get(
                "e2e_agent_tasks",
                params=self._build_query_params(
                    start_date=fetch_start,
                    end_date=fetch_end,
                    filters=ag_db_filters or None,
                    select_cols="report_date,casper_fhr_id,agent_name,source_dc,dc,forward_task,reverse_task,cat3_counts",
                ),
                order="report_date.asc,id.asc",
                limit=100000 if ag_db_filters else 200000,
                offset=0,
            )

            for r in at_rows:
                d_iso = normalize_iso_date(r.get("report_date"))
                if not d_iso:
                    continue
                pks = _matching_periods(d_iso)
                if not pks:
                    continue
                agent = _to_clean_str(r.get("agent_name"))
                if not agent or agent.upper() == "NA":
                    continue
                casper = _to_clean_str(r.get("casper_fhr_id")) or "NA"
                dc_v = _to_clean_str(r.get("dc")) or _to_clean_str(r.get("source_dc")) or ""
                fwd = _to_clean_int(r.get("forward_task")) or 0
                rev = _to_clean_int(r.get("reverse_task")) or 0
                imd_v = 0
                pnd_v = 0
                d3b_v = 0
                cc = _parse_cat3_counts(r.get("cat3_counts"))
                if cc:
                    for ck, cv in cc.items():
                        cf = _normalize_cat3_str(ck).casefold()
                        if cf == _IMD_CATEGORY_KEY:
                            imd_v += _to_clean_int(cv) or 0
                        elif cf == _PNDWH_CATEGORY_KEY:
                            pnd_v += _to_clean_int(cv) or 0
                        elif cf == _DELAYED_3BD_CATEGORY_KEY:
                            d3b_v += _to_clean_int(cv) or 0

                full_key = f"{casper}||{agent}||{dc_v}"
                t = ag_acc.setdefault(full_key, _empty_agent_row())
                for pk in pks:
                    c = t[pk]
                    c["fwd"] += fwd
                    c["rev"] += rev
                    c["total"] += fwd + rev
                    c["imd_count"] += imd_v
                    c["pndwh_count"] += pnd_v
                    c["delayed_3bd_count"] += d3b_v

        return self._cache_set(
            cache_key,
            {
                "success": True,
                "anchor_date": anchor_iso,
                "ingest_version": ingest_ver,
                "periods": {
                    pk: {"start": ps, "end": pe} for pk, (ps, pe) in period_defs.items()
                },
                "network": _finalize_row(net_acc),
                "by_region": _finalize_map(reg_acc),
                "by_cl": _finalize_map(cl_acc),
                "by_al": _finalize_map(al_acc),
                "by_source_dc": _finalize_map(dc_acc),
                "by_dexter": _finalize_map(dex_acc),
                "by_agent": _finalize_agent_map(ag_acc) if include_agents else {},
            },
        )

    # ------------------------------------------------------------------
    # Agent Disciplinary Actions CRUD (ultra-slim schema; permanent retention)
    # ------------------------------------------------------------------

    _AGENT_ACTIONS_SELECT = (
        "id,casper_fhr_id,fallback_name,action_type,action_step,"
        "week_key,action_date,remark,created_at"
    )

    @staticmethod
    def _agent_action_key(casper_fhr_id: Any, fallback_name: Any = "") -> str:
        casper = (_to_clean_str(casper_fhr_id) or "").strip()
        if not casper or casper.upper() == "NA":
            name = (_to_clean_str(fallback_name) or "").strip().upper()
            return f"NA||{name}"
        return casper

    @staticmethod
    def _decode_action_type(value: Any) -> str:
        if isinstance(value, bool):
            return ""
        if isinstance(value, int):
            return ACTION_CODE_TO_TYPE.get(value, "")
        text = (_to_clean_str(value) or "").strip().lower()
        if text in ACTION_TYPE_TO_CODE:
            return text
        if text.isdigit():
            return ACTION_CODE_TO_TYPE.get(int(text), "")
        return ""

    @staticmethod
    def _week_label_from_week_key(week_key: Any) -> str:
        iso = normalize_iso_date(week_key)
        if not iso:
            return ""
        try:
            sunday = date.fromisoformat(iso)
        except ValueError:
            return ""
        saturday = sunday + timedelta(days=6)
        return f"{sunday.strftime('%d %b')} \u2013 {saturday.strftime('%d %b')}"

    @classmethod
    def _serialize_agent_action_row(cls, row: Dict[str, Any]) -> Dict[str, Any]:
        casper = (_to_clean_str(row.get("casper_fhr_id")) or "NA").strip()
        if casper.upper() == "NA":
            casper = "NA"
        fallback_name = _to_clean_str(row.get("fallback_name")) or ""
        action_type_str = cls._decode_action_type(row.get("action_type"))
        week_key_iso = normalize_iso_date(row.get("week_key")) or (_to_clean_str(row.get("week_key")) or "")
        action_date_iso = normalize_iso_date(row.get("action_date")) or (_to_clean_str(row.get("action_date")) or "")
        serialized: Dict[str, Any] = {
            "id": row.get("id"),
            "casper_fhr_id": casper,
            "agent_name": fallback_name,
            "action_type": action_type_str,
            "action_step": int(_to_clean_int(row.get("action_step")) or 1),
            "week_key": week_key_iso,
            "week_label": cls._week_label_from_week_key(week_key_iso),
            "action_date": action_date_iso,
            "remark": row.get("remark") if isinstance(row.get("remark"), str) else (_to_clean_str(row.get("remark")) or ""),
            "created_at": row.get("created_at"),
        }
        return serialized

    @staticmethod
    def _empty_action_counts_by_type() -> Dict[str, int]:
        return {k: 0 for k in ACTION_CAPS}

    @classmethod
    def _ist_date_and_week(cls, now_dt: Optional[datetime] = None) -> Tuple[str, str, str]:
        """Return IST `(action_date_iso, week_sunday_iso, week_label)` for the Sun–Sat week containing today."""
        dt = now_dt.astimezone(_IST_TZ) if now_dt is not None else datetime.now(_IST_TZ)
        d_obj = dt.date()
        _, _, _, sunday, saturday = cls._sun_sat_week_info(d_obj)
        week_label = f"{sunday.strftime('%d %b')} \u2013 {saturday.strftime('%d %b')}"
        return d_obj.isoformat(), sunday.isoformat(), week_label

    @classmethod
    def _summarize_action_rows(cls, rows: List[Dict[str, Any]]) -> Dict[str, Any]:
        counts_by_type = cls._empty_action_counts_by_type()
        for r in rows:
            at = cls._decode_action_type(r.get("action_type"))
            if at in counts_by_type:
                counts_by_type[at] += 1
        latest = rows[0] if rows else None
        previous = rows[1] if len(rows) > 1 else None
        return {
            "count": len(rows),
            "counts_by_type": counts_by_type,
            "latest": latest,
            "previous": previous,
        }

    def get_agent_actions_summary(
        self,
        source_dc: Optional[str] = None,
        dexter: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Return a lightweight cached map of disciplinary actions keyed by
        `_agent_action_key(casper_fhr_id, fallback_name)` (`casper` for normal IDs,
        `"NA||UPPER_NAME"` when Casper ID is empty/NA) so actions persist across DC moves.
        Gracefully returns `{"success": True, "by_agent": {}, "table_missing": True}` if
        the `agent_actions` table has not been created yet.
        """
        del source_dc, dexter  # ultra-slim table has no DC columns; keep args for API compat
        if not self.is_configured():
            return {"success": True, "by_agent": {}}

        cache_key = ("", "")
        if not self._is_cache_bypassed() and self._analytics_cache_ttl > 0:
            now = time.monotonic()
            with self._cache_lock:
                entry = self._agent_actions_summary_cache.get(cache_key)
                if entry is not None and now < entry[0]:
                    return entry[1]

        try:
            rows = self._paginated_get(
                "agent_actions",
                params=self._build_query_params(
                    select_cols=self._AGENT_ACTIONS_SELECT,
                ),
                order="created_at.desc,id.desc",
                limit=50000,
                offset=0,
            )
        except Exception as exc:
            if _is_missing_table_error(exc):
                log.warning(
                    "agent_actions table not found in Supabase; run supabase_schema.sql to enable Agent Actions."
                )
                return {"success": True, "by_agent": {}, "table_missing": True}
            raise

        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for r in rows:
            k = self._agent_action_key(r.get("casper_fhr_id"), r.get("fallback_name") or "")
            grouped.setdefault(k, []).append(self._serialize_agent_action_row(r))

        by_agent = {k: self._summarize_action_rows(v) for k, v in grouped.items()}
        result = {"success": True, "by_agent": by_agent}
        if self._analytics_cache_ttl > 0:
            with self._cache_lock:
                self._agent_actions_summary_cache[cache_key] = (
                    time.monotonic() + self._analytics_cache_ttl,
                    result,
                )
        return result

    def _fetch_weekly_task_counts_for_actions(
        self,
        casper: str,
        agent_name: str,
        week_keys: Sequence[str],
    ) -> Dict[str, Dict[str, int]]:
        """
        Dynamically aggregate weekly `e2e_agent_tasks` counts for the min..max
        Sun–Sat `week_key` span present in `week_keys`.
        Safely returns `{}` if `e2e_agent_tasks` is unavailable or pruned (>60d).
        """
        valid_sundays: List[date] = []
        for wk in week_keys:
            iso = normalize_iso_date(wk)
            if not iso:
                continue
            try:
                valid_sundays.append(date.fromisoformat(iso))
            except ValueError:
                continue
        if not valid_sundays:
            return {}

        span_start = min(valid_sundays).isoformat()
        span_end = (max(valid_sundays) + timedelta(days=6)).isoformat()

        task_filters: Dict[str, Any] = {}
        if casper and casper.upper() != "NA":
            task_filters["casper_fhr_id"] = f"eq.{casper}"
        elif agent_name:
            task_filters["agent_name"] = f"eq.{agent_name}"
        else:
            return {}

        try:
            task_rows = self._paginated_get(
                "e2e_agent_tasks",
                params=self._build_query_params(
                    start_date=span_start,
                    end_date=span_end,
                    filters=task_filters,
                    select_cols="report_date,forward_task,reverse_task,cat3_counts",
                ),
                order="report_date.asc,id.asc",
                limit=5000,
                offset=0,
            )
        except Exception as exc:
            log.warning(
                "Unable to dynamically join e2e_agent_tasks weekly counts for agent_actions timeline: %s",
                exc,
            )
            return {}

        buckets: Dict[str, Dict[str, int]] = {}
        for tr in task_rows:
            r_iso = normalize_iso_date(tr.get("report_date"))
            if not r_iso:
                continue
            try:
                r_date = date.fromisoformat(r_iso)
            except ValueError:
                continue
            _, _, _, sunday, _ = self._sun_sat_week_info(r_date)
            wk_key = sunday.isoformat()
            b = buckets.setdefault(
                wk_key,
                {
                    "week_fwd_tasks": 0,
                    "week_rev_tasks": 0,
                    "week_imd_count": 0,
                    "week_pndwh_count": 0,
                    "week_delayed_3bd_count": 0,
                },
            )
            b["week_fwd_tasks"] += max(0, _to_clean_int(tr.get("forward_task")) or 0)
            b["week_rev_tasks"] += max(0, _to_clean_int(tr.get("reverse_task")) or 0)

            raw_cat3 = tr.get("cat3_counts")
            if isinstance(raw_cat3, str):
                try:
                    raw_cat3 = json.loads(raw_cat3)
                except ValueError:
                    raw_cat3 = None
            if isinstance(raw_cat3, dict):
                for cat_name, cnt in raw_cat3.items():
                    c_int = _to_clean_int(cnt) or 0
                    if c_int <= 0:
                        continue
                    cf = _normalize_cat3_str(cat_name).casefold()
                    if cf == _IMD_CATEGORY_KEY:
                        b["week_imd_count"] += c_int
                    elif cf == _PNDWH_CATEGORY_KEY:
                        b["week_pndwh_count"] += c_int
                    elif cf == _DELAYED_3BD_CATEGORY_KEY:
                        b["week_delayed_3bd_count"] += c_int
        return buckets

    def get_agent_action_timeline(
        self,
        casper_fhr_id: Any,
        agent_name: Any = "",
        dc: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Return newest-first disciplinary action timeline for one agent with dynamic weekly task counts."""
        del dc  # actions follow the agent across DCs
        casper = (_to_clean_str(casper_fhr_id) or "NA").strip()
        if casper.upper() == "NA":
            casper = "NA"
        agent = (_to_clean_str(agent_name) or "").strip()
        if casper == "NA" and not agent:
            raise ValueError("agent_name is required when casper_fhr_id is NA")

        if not self.is_configured():
            return {
                "success": True,
                "count": 0,
                "counts_by_type": self._empty_action_counts_by_type(),
                "actions": [],
            }

        filters: Dict[str, Any] = {"casper_fhr_id": f"eq.{casper}"}
        if casper == "NA":
            filters["fallback_name"] = f"eq.{agent}"

        try:
            rows = self._paginated_get(
                "agent_actions",
                params=self._build_query_params(
                    filters=filters,
                    select_cols=self._AGENT_ACTIONS_SELECT,
                ),
                order="created_at.desc,id.desc",
                limit=500,
                offset=0,
            )
        except Exception as exc:
            if _is_missing_table_error(exc):
                log.warning(
                    "agent_actions table not found in Supabase; run supabase_schema.sql to enable Agent Actions."
                )
                return {
                    "success": True,
                    "count": 0,
                    "counts_by_type": self._empty_action_counts_by_type(),
                    "actions": [],
                    "table_missing": True,
                }
            raise

        serialized_rows = [self._serialize_agent_action_row(r) for r in rows]
        weekly_counts = self._fetch_weekly_task_counts_for_actions(
            casper=casper,
            agent_name=agent,
            week_keys=[a["week_key"] for a in serialized_rows if a.get("week_key")],
        )
        for act in serialized_rows:
            wk_stats = weekly_counts.get(act.get("week_key") or "")
            act["week_fwd_tasks"] = wk_stats["week_fwd_tasks"] if wk_stats else 0
            act["week_rev_tasks"] = wk_stats["week_rev_tasks"] if wk_stats else 0
            act["week_imd_count"] = wk_stats["week_imd_count"] if wk_stats else 0
            act["week_pndwh_count"] = wk_stats["week_pndwh_count"] if wk_stats else 0
            act["week_delayed_3bd_count"] = wk_stats["week_delayed_3bd_count"] if wk_stats else 0

        summary = self._summarize_action_rows(serialized_rows)
        return {
            "success": True,
            "count": summary["count"],
            "counts_by_type": summary["counts_by_type"],
            "actions": serialized_rows,
        }

    def create_agent_action(
        self,
        payload: Dict[str, Any],
        now_dt: Optional[datetime] = None,
    ) -> Dict[str, Any]:
        """
        Persist an ultra-slim disciplinary action row (7 columns) after validating
        `action_type` and enforcing per-type maximum caps (`ACTION_CAPS`; no strict
        sequence lock). Invalidates cached agent action summaries on success.
        """
        self._require_configured()
        data = dict(payload or {})
        action_type = self._decode_action_type(data.get("action_type"))
        if action_type not in ACTION_TYPE_TO_CODE:
            valid = ", ".join(ACTION_CAPS.keys())
            raise ValueError(f"Invalid action_type {data.get('action_type')!r}; expected one of: {valid}")

        casper = (_to_clean_str(data.get("casper_fhr_id")) or "NA").strip()
        if casper.upper() == "NA":
            casper = "NA"
        agent_name = (_to_clean_str(data.get("agent_name")) or "").strip()
        if casper == "NA" and not agent_name:
            raise ValueError("agent_name is required when casper_fhr_id is NA")

        remark = _to_clean_str(data.get("remark")) or ""

        check_filters: Dict[str, Any] = {"casper_fhr_id": f"eq.{casper}"}
        if casper == "NA":
            check_filters["fallback_name"] = f"eq.{agent_name}"

        try:
            existing_rows = self._paginated_get(
                "agent_actions",
                params=self._build_query_params(
                    filters=check_filters,
                    select_cols=self._AGENT_ACTIONS_SELECT,
                ),
                order="created_at.desc,id.desc",
                limit=500,
                offset=0,
            )
        except Exception as exc:
            if _is_missing_table_error(exc):
                raise MissingTableError(
                    "Table 'agent_actions' does not exist in Supabase. Run supabase_schema.sql first."
                ) from exc
            raise

        existing_of_type = sum(
            1 for r in existing_rows if self._decode_action_type(r.get("action_type")) == action_type
        )
        max_cap = ACTION_CAPS[action_type]
        if existing_of_type >= max_cap:
            label = agent_name or casper
            raise ActionCapExceededError(
                f"Maximum cap ({max_cap}) reached for action '{action_type}' on agent '{label}' ({casper})."
            )

        action_date_iso, week_sunday_iso, _ = self._ist_date_and_week(now_dt=now_dt)
        action_step = existing_of_type + 1

        record: Dict[str, Any] = {
            "casper_fhr_id": casper,
            "fallback_name": agent_name if casper == "NA" else None,
            "action_type": ACTION_TYPE_TO_CODE[action_type],
            "action_step": action_step,
            "week_key": week_sunday_iso,
            "action_date": action_date_iso,
            "remark": remark,
        }

        try:
            resp = self._request(
                "POST",
                "/rest/v1/agent_actions",
                json_body=record,
                extra_headers={"Prefer": "return=representation"},
                context="create_agent_action",
            )
        except Exception as exc:
            if _is_missing_table_error(exc):
                raise MissingTableError(
                    "Table 'agent_actions' does not exist in Supabase. Run supabase_schema.sql first."
                ) from exc
            raise

        created_data = resp.json() if getattr(resp, "text", None) else None
        if isinstance(created_data, list) and created_data:
            created_row = created_data[0]
        elif isinstance(created_data, dict):
            created_row = created_data
        else:
            created_row = dict(record)

        self.clear_agent_actions_cache()

        created_serialized = self._serialize_agent_action_row(created_row)
        existing_serialized = [self._serialize_agent_action_row(r) for r in existing_rows]
        updated_summary = self._summarize_action_rows([created_serialized] + existing_serialized)
        return {
            "success": True,
            "action": created_serialized,
            "summary": updated_summary,
        }


_SHARED_STORE_LOCK = threading.Lock()
_SHARED_STORE: Optional[SupabaseStore] = None
_SHARED_STORE_CREDS: Optional[Tuple[str, str]] = None


def _effective_supabase_credentials() -> Tuple[str, str]:
    raw_url = SUPABASE_URL or os.environ.get("SUPABASE_URL", "")
    raw_key = SUPABASE_SERVICE_ROLE_KEY or os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
    return normalize_supabase_url(raw_url), normalize_supabase_key(raw_key)


def get_supabase_store() -> SupabaseStore:
    """Return a thread-safe singleton SupabaseStore, recreating cleanly if credentials change."""
    global _SHARED_STORE, _SHARED_STORE_CREDS
    creds = _effective_supabase_credentials()
    with _SHARED_STORE_LOCK:
        if _SHARED_STORE is None or _SHARED_STORE_CREDS != creds:
            _SHARED_STORE = SupabaseStore(url=creds[0], service_role_key=creds[1])
            _SHARED_STORE_CREDS = creds
        return _SHARED_STORE


def clear_shared_analytics_cache() -> None:
    """Clear the TTL analytics cache on the shared SupabaseStore singleton if initialized."""
    with _SHARED_STORE_LOCK:
        if _SHARED_STORE is not None:
            _SHARED_STORE.clear_analytics_cache()


def reset_shared_supabase_store() -> None:
    """Drop the shared SupabaseStore singleton (for clean test isolation)."""
    global _SHARED_STORE, _SHARED_STORE_CREDS
    with _SHARED_STORE_LOCK:
        if _SHARED_STORE is not None:
            _SHARED_STORE.clear_analytics_cache()
        _SHARED_STORE = None
        _SHARED_STORE_CREDS = None
