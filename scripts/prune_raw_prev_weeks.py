"""Prune `e2e_raw_data` rows strictly older than the current Sun–Sat week's Sunday.

Safety defaults:
- Defaults to `--dry-run` (prints exact cutoff Sunday and row counts grouped by report_date).
- Deletes ONLY when `--apply` is explicitly passed.
- NEVER touches summary tables (`e2e_agent_tasks`, `e2e_dexter_task_per_1k`, etc.)
  or `agent_actions`.

Usage:
    python scripts/prune_raw_prev_weeks.py
    python scripts/prune_raw_prev_weeks.py --reference-date 2027-01-01 --dry-run
    python scripts/prune_raw_prev_weeks.py --apply
"""

from __future__ import annotations

import argparse
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.supabase_store import (  # noqa: E402
    SupabaseStore,
    _IST_TZ,
    normalize_iso_date,
)


def _parse_content_range_total(header_value: str) -> Optional[int]:
    """Parse exact row total from PostgREST `Content-Range` header (e.g. `0-0/123` or `*/0`)."""
    if not header_value or "/" not in header_value:
        return None
    total_part = header_value.rsplit("/", 1)[-1].strip()
    if total_part.isdigit():
        return int(total_part)
    return None


def _fetch_boundary_date(
    store: SupabaseStore,
    cutoff_iso: str,
    order: str,
) -> Optional[date]:
    resp = store._request(
        "GET",
        "/rest/v1/e2e_raw_data",
        params=[
            ("select", "report_date"),
            ("report_date", f"lt.{cutoff_iso}"),
            ("order", order),
            ("limit", "1"),
        ],
        context="prune_raw_boundary",
    )
    rows = resp.json() if getattr(resp, "text", None) else []
    if not isinstance(rows, list) or not rows:
        return None
    iso = normalize_iso_date(rows[0].get("report_date"))
    return date.fromisoformat(iso) if iso else None


def _count_rows_for_date(store: SupabaseStore, iso_date: str) -> int:
    resp = store._request(
        "GET",
        "/rest/v1/e2e_raw_data",
        params=[
            ("select", "id"),
            ("report_date", f"eq.{iso_date}"),
            ("limit", "1"),
        ],
        extra_headers={"Prefer": "count=exact"},
        context="prune_raw_count",
    )
    total = _parse_content_range_total(resp.headers.get("Content-Range", ""))
    if total is not None:
        return total
    rows = resp.json() if getattr(resp, "text", None) else []
    return len(rows) if isinstance(rows, list) else 0


def collect_old_raw_counts(
    store: SupabaseStore,
    cutoff_sunday: date,
) -> List[Tuple[str, int]]:
    cutoff_iso = cutoff_sunday.isoformat()
    min_date = _fetch_boundary_date(store, cutoff_iso, order="report_date.asc")
    if min_date is None:
        return []
    max_date = _fetch_boundary_date(store, cutoff_iso, order="report_date.desc")
    if max_date is None or max_date < min_date:
        return []

    counts: List[Tuple[str, int]] = []
    cursor = min_date
    while cursor <= max_date:
        iso = cursor.isoformat()
        cnt = _count_rows_for_date(store, iso)
        if cnt > 0:
            counts.append((iso, cnt))
        cursor += timedelta(days=1)
    return counts


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Prune e2e_raw_data rows older than the current Sun–Sat week's Sunday."
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview cutoff Sunday and row counts grouped by report_date (default).",
    )
    mode.add_argument(
        "--apply",
        action="store_true",
        help="Actually delete e2e_raw_data rows with report_date < current_week_sunday.",
    )
    parser.add_argument(
        "--reference-date",
        default=None,
        help="Optional reference date (YYYY-MM-DD); defaults to current IST date.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    apply_delete = bool(args.apply)

    if args.reference_date:
        ref_iso = normalize_iso_date(args.reference_date)
        if not ref_iso:
            print(f"ERROR: invalid --reference-date: {args.reference_date!r}", file=sys.stderr)
            return 2
        ref_date = date.fromisoformat(ref_iso)
    else:
        ref_date = datetime.now(_IST_TZ).date()

    _, week_label, _, cutoff_sunday, week_sat = SupabaseStore._sun_sat_week_info(ref_date)
    cutoff_iso = cutoff_sunday.isoformat()

    print(f"Mode: {'APPLY (DELETE)' if apply_delete else 'DRY-RUN (no rows deleted)'}")
    print(f"Reference date (IST): {ref_date.isoformat()}")
    print(
        f"Current Sun-Sat week: {week_label} ({cutoff_iso} .. {week_sat.isoformat()})"
    )
    print(f"Cutoff rule: DELETE FROM e2e_raw_data WHERE report_date < '{cutoff_iso}'")
    print("Note: summary tables (incl. e2e_agent_tasks) and agent_actions are NEVER touched.")

    store = SupabaseStore(timeout=90)
    if not store.is_configured():
        print("ERROR: Supabase credentials not configured.", file=sys.stderr)
        return 1

    date_counts = collect_old_raw_counts(store, cutoff_sunday)
    total_rows = sum(cnt for _, cnt in date_counts)

    if not date_counts:
        print(f"No e2e_raw_data rows found with report_date < {cutoff_iso}.")
        return 0

    print("\ne2e_raw_data rows older than cutoff, grouped by report_date:")
    for d_iso, cnt in date_counts:
        print(f"  {d_iso}: {cnt:,} rows")
    print(f"TOTAL candidate rows: {total_rows:,} across {len(date_counts)} date(s)")

    if not apply_delete:
        print("\nDry-run complete. Re-run with --apply to delete these rows.")
        return 0

    print("\nApplying deletes per report_date...")
    deleted_by_date: Dict[str, Optional[int]] = {}
    deleted_total = 0
    for d_iso, expected in date_counts:
        del_cnt = store._delete_where("e2e_raw_data", [("report_date", f"eq.{d_iso}")])
        deleted_by_date[d_iso] = del_cnt
        counted = del_cnt if del_cnt is not None else expected
        deleted_total += counted
        print(f"  Deleted {d_iso}: {del_cnt if del_cnt is not None else 'ok'} (expected {expected:,})")

    store.clear_analytics_cache()
    print(f"\nDone. Total deleted from e2e_raw_data: {deleted_total:,}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
