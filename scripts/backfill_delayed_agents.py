"""Match DELAYED_DELIVERY raw rows to agents and rebuild e2e_agent_tasks.

Targets delayed rows whose agent_name is missing/NA, matches their
final_tracking_no against tracker snapshots, PATCHes in small retryable chunks,
then rebuilds e2e_agent_tasks for each affected date.
"""

from __future__ import annotations

import sys
import threading
import time
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Dict, List, Tuple

import requests

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.supabase_store import SupabaseStore, _to_clean_str, normalize_iso_date  # noqa: E402
from core.tracker_snapshots import TrackerSnapshotStore  # noqa: E402


def main() -> int:
    store = SupabaseStore(timeout=90)
    if not store.is_configured():
        print("Supabase not configured")
        return 1

    rows: List[Dict[str, Any]] = store._paginated_get(
        "e2e_raw_data",
        params=[
            ("select", "id,report_date,final_tracking_no,leg_flag,agent_name"),
            ("leg_flag", "in.(DELAYED_DELIVERY)"),
            ("or", "(agent_name.is.null,agent_name.eq.,agent_name.eq.NA)"),
        ],
        order="id.asc",
        limit=200000,
        offset=0,
    )
    print(f"delayed rows needing agent: {len(rows)}", flush=True)
    if not rows:
        return 0

    trks = sorted({_to_clean_str(r.get("final_tracking_no")) for r in rows if _to_clean_str(r.get("final_tracking_no"))})
    print(f"unique tracking ids: {len(trks)}", flush=True)
    snap = TrackerSnapshotStore()
    t0 = time.time()
    agent_map = snap.match_tracking_ids(trks) if snap.is_configured() else {}
    print(f"matched tracking ids: {len(agent_map)} in {round(time.time()-t0,1)}s", flush=True)

    grouped: Dict[Tuple[str, str], List[int]] = defaultdict(list)
    dates_touched = set()
    for r in rows:
        if r.get("id") is None:
            continue
        trk = _to_clean_str(r.get("final_tracking_no"))
        hit = agent_map.get(trk) if trk else None
        if not hit:
            continue
        agent = (hit[0] or "").strip()
        fhr = (hit[1] or "").strip()
        if not agent:
            continue
        grouped[(agent, fhr or "NA")].append(int(r["id"]))
        d = normalize_iso_date(r.get("report_date"))
        if d:
            dates_touched.add(d)

    total_ids = sum(len(v) for v in grouped.values())
    print(f"rows matched: {total_ids} across {len(grouped)} agent buckets", flush=True)

    base_headers = dict(store._session.headers)
    url = store._rest_url("/rest/v1/e2e_raw_data")
    thread_local = threading.local()

    def _session() -> requests.Session:
        s = getattr(thread_local, "session", None)
        if s is None:
            s = requests.Session()
            s.headers.update(base_headers)
            thread_local.session = s
        return s

    tasks: List[Tuple[str, str, List[int]]] = []
    chunk_size = 100
    for (agent_v, fhr_v), id_list in grouped.items():
        for i in range(0, len(id_list), chunk_size):
            tasks.append((agent_v, fhr_v, id_list[i : i + chunk_size]))

    def _patch(task: Tuple[str, str, List[int]]) -> Tuple[int, int]:
        agent_v, fhr_v, chunk = task
        id_filter = "in.(" + ",".join(str(x) for x in chunk) + ")"
        for attempt in range(4):
            try:
                resp = _session().patch(
                    url,
                    params={"id": id_filter},
                    json={"agent_name": agent_v, "casper_fhr_id": fhr_v},
                    headers={"Prefer": "return=minimal"},
                    timeout=60,
                )
                if resp.ok:
                    return len(chunk), 0
            except Exception as exc:
                print(f"patch retry {attempt+1} ({len(chunk)} ids): {type(exc).__name__}", flush=True)
                time.sleep(1.5 * (attempt + 1))
        return 0, len(chunk)

    updated = 0
    failed = 0
    started = time.time()
    with ThreadPoolExecutor(max_workers=12) as pool:
        futures = [pool.submit(_patch, t) for t in tasks]
        for idx, fut in enumerate(as_completed(futures), start=1):
            ok, bad = fut.result()
            updated += ok
            failed += bad
            if idx % 200 == 0 or idx == len(tasks):
                print(f"patched {idx}/{len(tasks)} chunks · rows {updated} · failed {failed} · {round(time.time()-started,1)}s", flush=True)
    print(f"raw rows updated: {updated}, failed: {failed}", flush=True)

    # Rebuild e2e_agent_tasks for all raw-backed dates so delayed rows are included
    all_dates = sorted(
        {
            d
            for d in (normalize_iso_date(r.get("report_date")) for r in rows)
            if d
        }
    )
    for d in all_dates:
        try:
            res = store.sync_agent_tasks_from_raw([d])
            print("sync", d, res, flush=True)
        except Exception as exc:
            print("sync failed", d, exc, flush=True)

    store.clear_analytics_cache()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
