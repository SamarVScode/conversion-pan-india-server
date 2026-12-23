"""Backfill Forward counts to include DELAYED_DELIVERY for existing Supabase dates.

Exact mode (default): recomputes `forward_task` / `fwd_task_per_1k` for dates that
still have rows in `e2e_raw_data` (FORWARD + DELAYED_DELIVERY), and rebuilds
`e2e_agent_tasks` after matching Delayed Delivery tracking IDs to agents.

Approximate mode (`--approx-from-cat3`): for dates whose raw rows were pruned,
adds delayed-delivery category counts from `e2e_dexter_category_3` to the
Dexter-level summary table and aggregates the Source DC delta from those rows.

Usage:
    python scripts/backfill_delayed_forward.py --dry-run
    python scripts/backfill_delayed_forward.py
    python scripts/backfill_delayed_forward.py --dates 2026-12-07,2026-12-08 --approx-from-cat3
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Set

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.supabase_store import (  # noqa: E402
    SupabaseStore,
    _effective_leg,
    _is_delayed_category3,
    _is_delayed_not_reached_category3,
    _to_clean_int,
    _to_clean_str,
    normalize_iso_date,
)

STATE_PATH = Path(__file__).resolve().parent / ".delayed_forward_backfill_state.json"


def _fetch_all_dates(store: SupabaseStore) -> List[str]:
    rows = store._paginated_get(
        "e2e_raw_data",
        params=[("select", "report_date")],
        order="report_date.asc",
        limit=200000,
        offset=0,
    )
    return sorted({d for d in (normalize_iso_date(r.get("report_date")) for r in rows) if d})


def _patch_table_rows(
    store: SupabaseStore,
    table: str,
    conflict_cols: str,
    rows: List[Dict[str, Any]],
    dry_run: bool,
) -> int:
    if dry_run or not rows:
        return len(rows)
    for r in rows:
        r.pop("id", None)
    return store._post_chunks(table, rows, conflict_cols=conflict_cols)


def _backfill_date_from_raw(store: SupabaseStore, iso_date: str, dry_run: bool) -> Dict[str, int]:
    raw_rows = store._paginated_get(
        "e2e_raw_data",
        params=[
            ("select", "leg_flag,category_3,source_dc,dexter"),
            ("report_date", f"eq.{iso_date}"),
        ],
        order="id.asc",
        limit=200000,
        offset=0,
    )
    fwd_by_dex: Counter = Counter()
    fwd_by_src: Counter = Counter()
    for r in raw_rows:
        if _effective_leg(r.get("leg_flag"), r.get("category_3")) != "FORWARD":
            continue
        dex = (_to_clean_str(r.get("dexter")) or "").upper()
        src = (_to_clean_str(r.get("source_dc")) or "").upper()
        if dex:
            fwd_by_dex[dex] += 1
        if src:
            fwd_by_src[src] += 1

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
        if dex_key not in fwd_by_dex:
            continue
        fwd = int(fwd_by_dex[dex_key])
        ofd = _to_clean_int(row.get("ofd")) or 0
        new_row = dict(row)
        new_row["forward_task"] = fwd
        if ofd > 0:
            new_row["fwd_task_per_1k"] = round((fwd / ofd) * 1000.0, 2)
        if new_row != row:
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
        if src_key not in fwd_by_src:
            continue
        fwd = int(fwd_by_src[src_key])
        ofd = _to_clean_int(row.get("ofd")) or 0
        new_row = dict(row)
        new_row["forward_task"] = fwd
        if ofd > 0:
            new_row["fwd_task_per_1k"] = round((fwd / ofd) * 1000.0, 2)
        if new_row != row:
            src_payload.append(new_row)

    n_dex = _patch_table_rows(store, "e2e_dexter_task_per_1k", "report_date,dexter", dex_payload, dry_run)
    n_src = _patch_table_rows(store, "e2e_task_per_1k", "report_date,source_dc", src_payload, dry_run)
    return {"date": iso_date, "raw_rows": len(raw_rows), "dexter_updated": n_dex, "source_dc_updated": n_src}


def _backfill_date_from_cat3(store: SupabaseStore, iso_date: str, dry_run: bool) -> Dict[str, int]:
    cat_rows = store._paginated_get(
        "e2e_dexter_category_3",
        params=[("select", "category_3,task_count,dexter,source_dc"), ("report_date", f"eq.{iso_date}")],
        order="id.asc",
        limit=200000,
        offset=0,
    )
    delayed_by_dex: Counter = Counter()
    delayed_by_src: Counter = Counter()
    for r in cat_rows:
        if not _is_delayed_category3(r.get("category_3")):
            continue
        if _is_delayed_not_reached_category3(r.get("category_3")):
            continue
        cnt = _to_clean_int(r.get("task_count")) or 0
        dex = (_to_clean_str(r.get("dexter")) or "").upper()
        src = (_to_clean_str(r.get("source_dc")) or "").upper()
        if dex:
            delayed_by_dex[dex] += cnt
        if src:
            delayed_by_src[src] += cnt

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
        add = int(delayed_by_dex.get(dex_key, 0))
        if add <= 0:
            continue
        fwd = int(_to_clean_int(row.get("forward_task")) or 0) + add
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
        add = int(delayed_by_src.get(src_key, 0))
        if add <= 0:
            continue
        fwd = int(_to_clean_int(row.get("forward_task")) or 0) + add
        ofd = _to_clean_int(row.get("ofd")) or 0
        new_row = dict(row)
        new_row["forward_task"] = fwd
        if ofd > 0:
            new_row["fwd_task_per_1k"] = round((fwd / ofd) * 1000.0, 2)
        src_payload.append(new_row)

    n_dex = _patch_table_rows(store, "e2e_dexter_task_per_1k", "report_date,dexter", dex_payload, dry_run)
    n_src = _patch_table_rows(store, "e2e_task_per_1k", "report_date,source_dc", src_payload, dry_run)
    return {"date": iso_date, "approx": True, "dexter_updated": n_dex, "source_dc_updated": n_src}


def _load_state() -> Set[str]:
    try:
        data = json.loads(STATE_PATH.read_text(encoding="utf-8"))
        return set(data.get("approx_dates", []))
    except Exception:
        return set()


def _save_state(dates: Set[str]) -> None:
    STATE_PATH.write_text(json.dumps({"approx_dates": sorted(dates)}, indent=2), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dates", default="", help="Comma-separated YYYY-MM-DD dates (default: all raw dates)")
    parser.add_argument("--approx-from-cat3", action="store_true", help="Use category_3 delayed counts when raw is unavailable")
    parser.add_argument("--skip-agents", action="store_true", help="Skip agent re-matching and e2e_agent_tasks rebuild")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    store = SupabaseStore()
    if not store.is_configured():
        print("SupabaseStore is not configured")
        return 1

    raw_dates = _fetch_all_dates(store)
    if args.dates.strip():
        target_dates = sorted({d for d in (normalize_iso_date(x) for x in args.dates.split(",")) if d})
    else:
        target_dates = raw_dates

    print(f"Raw dates: {raw_dates}")
    print(f"Target dates: {target_dates}")

    state = _load_state()
    results: List[Dict[str, Any]] = []
    exact_dates: List[str] = []
    for iso in target_dates:
        if iso in raw_dates:
            res = _backfill_date_from_raw(store, iso, args.dry_run)
            exact_dates.append(iso)
        elif args.approx_from_cat3:
            if iso in state and not args.dry_run:
                print(f"skip {iso}: approx already applied")
                continue
            res = _backfill_date_from_cat3(store, iso, args.dry_run)
            if not args.dry_run:
                state.add(iso)
        else:
            print(f"skip {iso}: no raw rows (use --approx-from-cat3)")
            continue
        results.append(res)
        print(res)

    if not args.skip_agents and not args.dry_run:
        try:
            from core.tracker_snapshots import TrackerSnapshotStore

            snap_store = TrackerSnapshotStore()
            if snap_store.is_configured() and raw_dates:
                span_days = max(1, len(raw_dates))
                bf = store.backfill_raw_agents(
                    snap_store,
                    days=span_days,
                    overwrite=False,
                    mark_older_na=True,
                )
                print("agent backfill:", bf)
            if exact_dates:
                sync_res = store.sync_agent_tasks_from_raw(exact_dates)
                print("agent tasks sync:", sync_res)
        except Exception as exc:
            print(f"agent backfill warning: {exc}")

    if not args.dry_run:
        _save_state(state)
    store.clear_analytics_cache()
    print(f"Done. {len(results)} date(s) processed. dry_run={args.dry_run}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
