"""Exclude 'Promise date crossed Not Reached DC' delayed tickets from Forward counts.

Raw-backed dates are recomputed exactly from `e2e_raw_data` using the updated
effective-leg rule. Older dates without raw rows subtract the Not Reached DC
category counts from `e2e_dexter_category_3` (tracked in a state file so the
subtraction is applied once per date).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Set

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.backfill_delayed_forward import (  # noqa: E402
    _backfill_date_from_raw,
    _patch_table_rows,
)
from core.supabase_store import (  # noqa: E402
    SupabaseStore,
    _is_delayed_not_reached_category3,
    _to_clean_int,
    _to_clean_str,
    normalize_iso_date,
)

STATE_PATH = Path(__file__).resolve().parent / ".not_reached_exclusion_state.json"


def _load_state() -> Set[str]:
    try:
        return set(json.loads(STATE_PATH.read_text(encoding="utf-8")).get("applied_dates", []))
    except Exception:
        return set()


def _save_state(dates: Set[str]) -> None:
    STATE_PATH.write_text(json.dumps({"applied_dates": sorted(dates)}, indent=2), encoding="utf-8")


def _subtract_date_from_cat3(store: SupabaseStore, iso_date: str, dry_run: bool) -> Dict[str, Any]:
    cat_rows = store._paginated_get(
        "e2e_dexter_category_3",
        params=[("select", "category_3,task_count,dexter,source_dc"), ("report_date", f"eq.{iso_date}")],
        order="id.asc",
        limit=200000,
        offset=0,
    )
    by_dex: Counter = Counter()
    by_src: Counter = Counter()
    for r in cat_rows:
        if not _is_delayed_not_reached_category3(r.get("category_3")):
            continue
        cnt = _to_clean_int(r.get("task_count")) or 0
        dex = (_to_clean_str(r.get("dexter")) or "").upper()
        src = (_to_clean_str(r.get("source_dc")) or "").upper()
        if dex:
            by_dex[dex] += cnt
        if src:
            by_src[src] += cnt

    dex_rows = store._paginated_get(
        "e2e_dexter_task_per_1k",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}")],
        order="dexter.asc",
        limit=100000,
        offset=0,
    )
    dex_payload: List[Dict[str, Any]] = []
    for row in dex_rows:
        dex_key = (_to_clean_str(row.get("dexter")) or "").upper()
        sub = int(by_dex.get(dex_key, 0))
        if sub <= 0:
            continue
        fwd = max(0, int(_to_clean_int(row.get("forward_task")) or 0) - sub)
        ofd = _to_clean_int(row.get("ofd")) or 0
        new_row = dict(row)
        new_row["forward_task"] = fwd
        if ofd > 0:
            new_row["fwd_task_per_1k"] = round((fwd / ofd) * 1000.0, 2)
        dex_payload.append(new_row)

    src_rows = store._paginated_get(
        "e2e_task_per_1k",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}")],
        order="source_dc.asc",
        limit=10000,
        offset=0,
    )
    src_payload: List[Dict[str, Any]] = []
    for row in src_rows:
        src_key = (_to_clean_str(row.get("source_dc")) or "").upper()
        sub = int(by_src.get(src_key, 0))
        if sub <= 0:
            continue
        fwd = max(0, int(_to_clean_int(row.get("forward_task")) or 0) - sub)
        ofd = _to_clean_int(row.get("ofd")) or 0
        new_row = dict(row)
        new_row["forward_task"] = fwd
        if ofd > 0:
            new_row["fwd_task_per_1k"] = round((fwd / ofd) * 1000.0, 2)
        src_payload.append(new_row)

    n_dex = _patch_table_rows(store, "e2e_dexter_task_per_1k", "report_date,dexter", dex_payload, dry_run)
    n_src = _patch_table_rows(store, "e2e_task_per_1k", "report_date,source_dc", src_payload, dry_run)
    return {
        "date": iso_date,
        "mode": "cat3-subtract",
        "not_reached_dexter": sum(by_dex.values()),
        "dexter_updated": n_dex,
        "source_dc_updated": n_src,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dates", default="")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    store = SupabaseStore(timeout=90)
    if not store.is_configured():
        print("SupabaseStore is not configured")
        return 1

    raw_rows = store._paginated_get(
        "e2e_raw_data",
        params=[("select", "report_date")],
        order="report_date.asc",
        limit=200000,
        offset=0,
    )
    raw_dates = sorted({d for d in (normalize_iso_date(r.get("report_date")) for r in raw_rows) if d})
    if args.dates.strip():
        target = sorted({d for d in (normalize_iso_date(x) for x in args.dates.split(",")) if d})
    else:
        # Every date present in the summary tables (raw-backed or cat3-only)
        sum_rows = store._paginated_get(
            "e2e_dexter_task_per_1k",
            params=[("select", "report_date")],
            order="report_date.asc",
            limit=200000,
            offset=0,
        )
        target = sorted({d for d in (normalize_iso_date(r.get("report_date")) for r in sum_rows) if d})

    state = _load_state()
    for iso in target:
        if iso in raw_dates:
            res = _backfill_date_from_raw(store, iso, args.dry_run)
            res["mode"] = "raw-exact"
            print(res, flush=True)
        else:
            if iso in state and not args.dry_run:
                print("skip approx", iso, flush=True)
                continue
            res = _subtract_date_from_cat3(store, iso, args.dry_run)
            if not args.dry_run:
                state.add(iso)
            print(res, flush=True)

    if not args.dry_run:
        _save_state(state)
        # Rebuild agent tasks for raw-backed dates under the new exclusion rule
        for d in [x for x in target if x in raw_dates]:
            try:
                r = store.sync_agent_tasks_from_raw([d])
                print("sync", d, r, flush=True)
            except Exception as exc:
                print("sync failed", d, exc, flush=True)
    store.clear_analytics_cache()
    print("done", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
