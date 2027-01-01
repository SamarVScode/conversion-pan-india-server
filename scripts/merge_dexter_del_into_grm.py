"""Safely merge a mistakenly ingested Dexter code (default: DEL) into its real code (default: GRM).

Defaults to --dry-run so you can inspect every affected row & before/after total before mutating Supabase.

Tables merged for the target `report_date` (default: latest ingested date):
  1. e2e_dexter_task_per_1k  (sum ofd/forward_task/ofp/reverse_task, recompute task/1k rates)
  2. e2e_dexter_category_3   (sum task_count per category_3)
  3. e2e_agent_tasks         (sum forward_task/reverse_task/total_task, merge cat3_counts)
  4. e2e_raw_data            (patch dexter = target_code)
  5. d1_dexter_view          (sum ofd/ofp if present)
  6. d1_agent_view           (sum ofd/ofp if present)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any, Dict, List, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.supabase_store import (  # noqa: E402
    SupabaseStore,
    _to_clean_int,
    _to_clean_str,
    get_supabase_store,
    normalize_iso_date,
)


def _rate_1k(tasks: int, vol: int) -> float | None:
    if vol <= 0:
        return None
    return round((tasks / vol) * 1000.0, 2)


def _merge_cat3_dicts(a: Any, b: Any) -> Dict[str, int]:
    out: Dict[str, int] = {}
    for src in (a, b):
        if isinstance(src, dict):
            for k, v in src.items():
                ks = str(k).strip()
                if not ks:
                    continue
                out[ks] = out.get(ks, 0) + (_to_clean_int(v) or 0)
    return out


def _delete_ids(store: SupabaseStore, table: str, ids: List[int]) -> None:
    for i in range(0, len(ids), 200):
        chunk = ids[i : i + 200]
        expr = f"in.({','.join(str(x) for x in chunk)})"
        store._delete_where(table, [("id", expr)])


def _merge_dexter_task_per_1k(store: SupabaseStore, iso_date: str, src: str, dst: str, apply: bool) -> Dict[str, Any]:
    rows = store._paginated_get(
        "e2e_dexter_task_per_1k",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}"), ("dexter", f"in.({src},{dst})")],
        order="id.asc",
        limit=100,
    )
    src_rows = [r for r in rows if (_to_clean_str(r.get("dexter")) or "").upper() == src.upper()]
    dst_rows = [r for r in rows if (_to_clean_str(r.get("dexter")) or "").upper() == dst.upper()]
    if not src_rows:
        return {"table": "e2e_dexter_task_per_1k", "src_rows": 0, "dst_rows": len(dst_rows), "status": "noop"}

    base = dict(dst_rows[0] if dst_rows else src_rows[0])
    ofd = sum(_to_clean_int(r.get("ofd")) or 0 for r in src_rows + dst_rows)
    fwd = sum(_to_clean_int(r.get("forward_task")) or 0 for r in src_rows + dst_rows)
    ofp = sum(_to_clean_int(r.get("ofp")) or 0 for r in src_rows + dst_rows)
    rev = sum(_to_clean_int(r.get("reverse_task")) or 0 for r in src_rows + dst_rows)
    base.pop("id", None)
    base["dexter"] = dst
    base["ofd"] = ofd
    base["forward_task"] = fwd
    base["ofp"] = ofp
    base["reverse_task"] = rev
    if "fwd_task_per_1k" in base:
        base["fwd_task_per_1k"] = _rate_1k(fwd, ofd)
    if "rev_task_per_1k" in base:
        base["rev_task_per_1k"] = _rate_1k(rev, ofp)
    if "total_tasks" in base:
        base["total_tasks"] = fwd + rev
    if "data_status" in base:
        base["data_status"] = "OK" if (ofd > 0 or ofp > 0) else base.get("data_status", "OK")

    if apply:
        _delete_ids(store, "e2e_dexter_task_per_1k", [r["id"] for r in src_rows if r.get("id") is not None])
        store._post_chunks("e2e_dexter_task_per_1k", [base], conflict_cols="report_date,dexter")
    return {
        "table": "e2e_dexter_task_per_1k",
        "src_rows": len(src_rows),
        "dst_rows": len(dst_rows),
        "merged": {"ofd": ofd, "fwd": fwd, "ofp": ofp, "rev": rev, "fwd_ei": _rate_1k(fwd, ofd), "rev_ei": _rate_1k(rev, ofp)},
        "status": "applied" if apply else "dry_run",
    }


def _merge_dexter_cat3(store: SupabaseStore, iso_date: str, src: str, dst: str, apply: bool) -> Dict[str, Any]:
    rows = store._paginated_get(
        "e2e_dexter_category_3",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}"), ("dexter", f"in.({src},{dst})")],
        order="id.asc",
        limit=5000,
    )
    src_rows = [r for r in rows if (_to_clean_str(r.get("dexter")) or "").upper() == src.upper()]
    dst_rows = [r for r in rows if (_to_clean_str(r.get("dexter")) or "").upper() == dst.upper()]
    if not src_rows:
        return {"table": "e2e_dexter_category_3", "src_rows": 0, "dst_rows": len(dst_rows), "status": "noop"}

    merged: Dict[str, Dict[str, Any]] = {}
    for r in dst_rows + src_rows:
        cat = _to_clean_str(r.get("category_3")) or ""
        if not cat:
            continue
        rec = merged.get(cat)
        if rec is None:
            rec = dict(r)
            rec.pop("id", None)
            rec["dexter"] = dst
            rec["task_count"] = _to_clean_int(r.get("task_count")) or 0
            merged[cat] = rec
        else:
            rec["task_count"] = (rec.get("task_count") or 0) + (_to_clean_int(r.get("task_count")) or 0)

    if apply:
        _delete_ids(store, "e2e_dexter_category_3", [r["id"] for r in src_rows if r.get("id") is not None])
        store._post_chunks("e2e_dexter_category_3", list(merged.values()), conflict_cols="report_date,dexter,category_3")
    return {
        "table": "e2e_dexter_category_3",
        "src_rows": len(src_rows),
        "dst_rows": len(dst_rows),
        "merged_categories": len(merged),
        "merged_task_sum": sum(v["task_count"] for v in merged.values()),
        "status": "applied" if apply else "dry_run",
    }


def _merge_agent_tasks(store: SupabaseStore, iso_date: str, src: str, dst: str, apply: bool) -> Dict[str, Any]:
    rows = store._paginated_get(
        "e2e_agent_tasks",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}"), ("dc", f"in.({src},{dst})")],
        order="id.asc",
        limit=20000,
    )
    src_rows = [r for r in rows if (_to_clean_str(r.get("dc")) or "").upper() == src.upper()]
    dst_rows = [r for r in rows if (_to_clean_str(r.get("dc")) or "").upper() == dst.upper()]
    if not src_rows:
        return {"table": "e2e_agent_tasks", "src_rows": 0, "dst_rows": len(dst_rows), "status": "noop"}

    merged: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    for r in dst_rows + src_rows:
        key = (
            _to_clean_str(r.get("casper_fhr_id")) or "NA",
            _to_clean_str(r.get("agent_name")) or "",
            _to_clean_str(r.get("source_dc")) or "Unassigned",
        )
        rec = merged.get(key)
        if rec is None:
            rec = dict(r)
            rec.pop("id", None)
            rec["dc"] = dst
            rec["forward_task"] = _to_clean_int(r.get("forward_task")) or 0
            rec["reverse_task"] = _to_clean_int(r.get("reverse_task")) or 0
            rec["total_task"] = rec["forward_task"] + rec["reverse_task"]
            rec["cat3_counts"] = _merge_cat3_dicts(r.get("cat3_counts"), None)
            merged[key] = rec
        else:
            rec["forward_task"] += _to_clean_int(r.get("forward_task")) or 0
            rec["reverse_task"] += _to_clean_int(r.get("reverse_task")) or 0
            rec["total_task"] = rec["forward_task"] + rec["reverse_task"]
            rec["cat3_counts"] = _merge_cat3_dicts(rec.get("cat3_counts"), r.get("cat3_counts"))

    if apply:
        _delete_ids(store, "e2e_agent_tasks", [r["id"] for r in src_rows if r.get("id") is not None])
        store._post_chunks(
            "e2e_agent_tasks",
            list(merged.values()),
            conflict_cols="report_date,casper_fhr_id,agent_name,source_dc,dc",
        )
    return {
        "table": "e2e_agent_tasks",
        "src_rows": len(src_rows),
        "dst_rows": len(dst_rows),
        "merged_agents": len(merged),
        "status": "applied" if apply else "dry_run",
    }


def _merge_raw_data(store: SupabaseStore, iso_date: str, src: str, dst: str, apply: bool) -> Dict[str, Any]:
    rows = store._paginated_get(
        "e2e_raw_data",
        params=[("select", "id,dexter"), ("report_date", f"eq.{iso_date}"), ("dexter", f"eq.{src}")],
        order="id.asc",
        limit=50000,
    )
    if not rows:
        return {"table": "e2e_raw_data", "src_rows": 0, "status": "noop"}
    ids = [r["id"] for r in rows if r.get("id") is not None]
    if apply:
        for i in range(0, len(ids), 200):
            chunk = ids[i : i + 200]
            r = store._request(
                "PATCH",
                "/rest/v1/e2e_raw_data",
                params=[("id", f"in.({','.join(str(x) for x in chunk)})")],
                json_body={"dexter": dst},
                extra_headers={"Prefer": "return=minimal"},
                context="merge_raw_dexter",
            )
            if r.status_code not in (200, 204):
                raise RuntimeError(f"PATCH e2e_raw_data failed HTTP {r.status_code}: {r.text[:250]}")
    return {
        "table": "e2e_raw_data",
        "src_rows": len(ids),
        "status": "applied" if apply else "dry_run",
    }


def _merge_d1_dexter_view(store: SupabaseStore, iso_date: str, src: str, dst: str, apply: bool) -> Dict[str, Any]:
    rows = store._paginated_get(
        "d1_dexter_view",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}"), ("dc", f"in.({src},{dst})")],
        order="id.asc",
        limit=100,
    )
    src_rows = [r for r in rows if (_to_clean_str(r.get("dc")) or "").upper() == src.upper()]
    dst_rows = [r for r in rows if (_to_clean_str(r.get("dc")) or "").upper() == dst.upper()]
    if not src_rows:
        return {"table": "d1_dexter_view", "src_rows": 0, "dst_rows": len(dst_rows), "status": "noop"}
    base = dict(dst_rows[0] if dst_rows else src_rows[0])
    base.pop("id", None)
    base["dc"] = dst
    for col in ("ofd", "ofp"):
        if col in base:
            base[col] = sum(_to_clean_int(r.get(col)) or 0 for r in src_rows + dst_rows)
    if apply:
        _delete_ids(store, "d1_dexter_view", [r["id"] for r in src_rows if r.get("id") is not None])
        store._post_chunks("d1_dexter_view", [base], conflict_cols="report_date,dc")
    return {"table": "d1_dexter_view", "src_rows": len(src_rows), "dst_rows": len(dst_rows), "status": "applied" if apply else "dry_run"}


def _merge_d1_agent_view(store: SupabaseStore, iso_date: str, src: str, dst: str, apply: bool) -> Dict[str, Any]:
    rows = store._paginated_get(
        "d1_agent_view",
        params=[("select", "*"), ("report_date", f"eq.{iso_date}"), ("dc", f"in.({src},{dst})")],
        order="id.asc",
        limit=20000,
    )
    src_rows = [r for r in rows if (_to_clean_str(r.get("dc")) or "").upper() == src.upper()]
    dst_rows = [r for r in rows if (_to_clean_str(r.get("dc")) or "").upper() == dst.upper()]
    if not src_rows:
        return {"table": "d1_agent_view", "src_rows": 0, "dst_rows": len(dst_rows), "status": "noop"}
    merged: Dict[str, Dict[str, Any]] = {}
    for r in dst_rows + src_rows:
        cid = _to_clean_str(r.get("casper_fhr_id")) or "NA"
        rec = merged.get(cid)
        if rec is None:
            rec = dict(r)
            rec.pop("id", None)
            rec["dc"] = dst
            rec["ofd"] = _to_clean_int(r.get("ofd")) or 0
            rec["ofp"] = _to_clean_int(r.get("ofp")) or 0
            merged[cid] = rec
        else:
            rec["ofd"] += _to_clean_int(r.get("ofd")) or 0
            rec["ofp"] += _to_clean_int(r.get("ofp")) or 0
    if apply:
        _delete_ids(store, "d1_agent_view", [r["id"] for r in src_rows if r.get("id") is not None])
        store._post_chunks("d1_agent_view", list(merged.values()), conflict_cols="report_date,casper_fhr_id,dc")
    return {"table": "d1_agent_view", "src_rows": len(src_rows), "dst_rows": len(dst_rows), "merged_agents": len(merged), "status": "applied" if apply else "dry_run"}


def main() -> None:
    parser = argparse.ArgumentParser(description="Merge mistakenly ingested dexter DEL into GRM.")
    parser.add_argument("--date", default=None, help="ISO report_date YYYY-MM-DD (defaults to latest ingested date)")
    parser.add_argument("--from-dex", default="DEL", help="Mistaken dexter code to merge away (default: DEL)")
    parser.add_argument("--to-dex", default="GRM", help="Target dexter code to merge into (default: GRM)")
    parser.add_argument("--apply", action="store_true", help="Actually mutate Supabase (default is --dry-run)")
    args = parser.parse_args()

    store = get_supabase_store()
    if not store.is_configured():
        raise SystemExit("Supabase credentials not configured.")

    iso_date = normalize_iso_date(args.date) if args.date else None
    if not iso_date:
        ingested = store.list_ingested_dates(limit=10)
        done = [r for r in ingested if str(r.get("status") or "done").lower() == "done"]
        usable = done or ingested
        if not usable:
            raise SystemExit("No ingested dates found.")
        iso_date = normalize_iso_date(usable[0].get("report_date"))

    src = args.from_dex.strip().upper()
    dst = args.to_dex.strip().upper()
    print(f"Target date: {iso_date} | Merge {src} -> {dst} | Mode: {'APPLY' if args.apply else 'DRY RUN'}")

    results = [
        _merge_dexter_task_per_1k(store, iso_date, src, dst, args.apply),
        _merge_dexter_cat3(store, iso_date, src, dst, args.apply),
        _merge_agent_tasks(store, iso_date, src, dst, args.apply),
        _merge_raw_data(store, iso_date, src, dst, args.apply),
        _merge_d1_dexter_view(store, iso_date, src, dst, args.apply),
        _merge_d1_agent_view(store, iso_date, src, dst, args.apply),
    ]
    for res in results:
        print(res)

    if args.apply:
        store.clear_analytics_cache()
        print("Cleared server analytics cache. Trigger POST /cache/warm on Render after deploy/run.")


if __name__ == "__main__":
    main()
