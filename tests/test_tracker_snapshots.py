import sys
from pathlib import Path
from typing import Any, Dict, List

import openpyxl
import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.supabase_store import SupabaseStore
from core.tracker_snapshots import TrackerSnapshotStore, has_regional_tracker_tabs
from generators.e2e_task_generator import RAW_REQUIRED_COLUMNS, generate_e2e_task_report


class _FakeResp:
    def __init__(self, status_code: int, json_data: Any = None, content: bytes = b""):
        self.status_code = status_code
        self.ok = 200 <= status_code < 400
        self._json = json_data
        self.content = content
        self.text = "" if json_data is None else str(json_data)
        self.headers = {}

    def json(self):
        return self._json

    def iter_content(self, chunk_size=65536):
        if self.content:
            for i in range(0, len(self.content), chunk_size):
                yield self.content[i : i + chunk_size]

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def _write_xlsx(path: Path, sheets: Dict[str, List[List[Any]]]) -> Path:
    wb = openpyxl.Workbook()
    first = True
    for name, rows in sheets.items():
        ws = wb.active if first else wb.create_sheet(title=name)
        ws.title = name
        first = False
        for r in rows:
            ws.append(r)
    wb.save(path)
    wb.close()
    return path


def test_tracker_snapshot_extract_upload_and_newest_wins_lookup(tmp_path, monkeypatch):
    remote_objects: Dict[str, bytes] = {}

    def fake_request(self, method, url, params=None, json=None, data=None, headers=None, stream=False, timeout=None, **kwargs):
        if method == "GET" and "/storage/v1/bucket/" in url:
            return _FakeResp(200, {"id": "tracker-agent-map"})
        if method == "POST" and "/storage/v1/object/list/" in url:
            return _FakeResp(200, [{"name": k} for k in sorted(remote_objects.keys(), reverse=True)])
        if method == "POST" and "/storage/v1/object/tracker-agent-map/" in url:
            fname = url.rsplit("/", 1)[-1]
            remote_objects[fname] = data.read() if hasattr(data, "read") else bytes(data or b"")
            return _FakeResp(200, {"Key": fname})
        if method == "GET" and "/storage/v1/object/tracker-agent-map/" in url:
            fname = url.rsplit("/", 1)[-1]
            if fname in remote_objects:
                return _FakeResp(200, content=remote_objects[fname])
            return _FakeResp(404, {"error": "not found"})
        if method == "DELETE" and "/storage/v1/object/tracker-agent-map/" in url:
            fname = url.rsplit("/", 1)[-1]
            remote_objects.pop(fname, None)
            return _FakeResp(200, {})
        return _FakeResp(404, {})

    monkeypatch.setattr(requests.Session, "request", fake_request)

    wb_17 = _write_xlsx(
        tmp_path / "tracker_17.xlsx",
        {
            "E2E_DC": [["Source_DC", "OFD"], ["GUR", 100]],
            "North": [
                ["ShipmentId", "LatestShipmentStatus", "AgentName", "CasperFHRID", "DC", "Source_DC"],
                ["TRK_REPEAT", "Undelivered", "Older Agent", 11111, "GUR-A", "GUR"],
                ["TRK_DAY17_ONLY", "Undelivered", "Only 17 Agent", 22222, "GUR-B", "GUR"],
            ],
            "South": [
                ["ShipmentId", "AgentName", "CasperFHRID", "DC", "Source_DC"],
                ["TRK_SOUTH", "South Agent", 33333, "BLR-1", "BLR"],
            ],
        },
    )
    wb_19 = _write_xlsx(
        tmp_path / "tracker_19.xlsx",
        {
            "North": [
                ["ShipmentId", "AgentName", "CasperFHRID", "DC", "Source_DC"],
                ["TRK_REPEAT", "Newest Agent 19", 99999, "GUR-A", "GUR"],
            ],
        },
    )

    assert has_regional_tracker_tabs(wb_17) is True
    store = TrackerSnapshotStore(
        url="https://demo.supabase.co",
        service_role_key="service-key",
        cache_dir=tmp_path / "snap_cache",
    )

    res17 = store.extract_and_upload_from_workbook(wb_17, "2026-12-17", prune_old=False)
    res19 = store.extract_and_upload_from_workbook(wb_19, "2026-12-19", prune_old=False)
    assert res17["rows_written"] == 3 and res17["uploaded"] is True
    assert res19["rows_written"] == 1 and res19["uploaded"] is True
    assert "2026-12-17.tsv.gz" in remote_objects and "2026-12-19.tsv.gz" in remote_objects

    # Delete local cache for 2026-12-17 to verify transparent download + local caching from remote
    (tmp_path / "snap_cache" / "2026-12-17.tsv.gz").unlink()

    matched = store.match_tracking_ids(["TRK_REPEAT", "TRK_DAY17_ONLY", "TRK_SOUTH", "TRK_MISSING"])
    assert matched["TRK_REPEAT"] == ("Newest Agent 19", "99999")
    assert matched["TRK_DAY17_ONLY"] == ("Only 17 Agent", "22222")
    assert matched["TRK_SOUTH"] == ("South Agent", "33333")
    assert "TRK_MISSING" not in matched
    assert (tmp_path / "snap_cache" / "2026-12-17.tsv.gz").exists()


def test_generate_e2e_task_enriches_raw_sheet_and_table_sink_with_na_fallback(tmp_path):
    raw_headers = list(RAW_REQUIRED_COLUMNS)
    task_wb = _write_xlsx(
        tmp_path / "task.xlsx",
        {
            "raw_data": [
                raw_headers,
                ["Incorrectly Marked Delivered", "2026-12-20 09:00:00", "FORWARD", None, "TRK_HIT", "OPEN", "GUR", "North", "Gurgaon", "AL1", "CL1", "D0", 499, "TRK_HIT", "GRM-BDS"],
                ["Disputing pick up attempt", "2026-12-20 10:00:00", "REVERSE", "TRK_REV_OTHER", "TRK_FWD_OTHER", "OPEN", "GUR", "North", "Gurgaon", "AL1", "CL1", "D0", 299, "TRK_MISS", "GRM-BDS"],
                ["Promise date crossed Reached DC", "2026-12-20 11:00:00", "DELAYED_DELIVERY", None, "TRK_DELAYED", "OPEN", "GUR", "North", "Gurgaon", "AL1", "CL1", "D0", 199, "TRK_DELAYED", "GRM-BDS"],
            ],
        },
    )
    conv_wb = _write_xlsx(
        tmp_path / "conv.xlsx",
        {
            "E2E_DC": [["Source_DC", "OFD", "OFP", "Succ_del%"], ["GUR", 1000, 200, 0.9]],
            "Agent_view": [["Date", "CasperFHRID", "AgentName", "Source_DC", "OFP", "OFD", "del_update", "Picked-up", "DC", "REV %", "FWD %"], ["20-12-2026", "555", "Ramesh", "GUR", 200, 1000, 900, 180, "GRM-BDS", 0.9, 0.9]],
        },
    )

    queried_ids: List[str] = []

    def _lookup(ids: List[str]) -> Dict[str, Any]:
        queried_ids.extend(ids)
        return {
            "TRK_HIT": ("Aman Singh", "778899"),
            "TRK_REV_OTHER": ("Wrong Rev Agent", "111"),
            "TRK_FWD_OTHER": ("Wrong Fwd Agent", "222"),
            "TRK_DELAYED": ("Should Not Match", "333"),
        }

    sunk: Dict[str, pd.DataFrame] = {}
    out_path = tmp_path / "out.xlsx"
    generate_e2e_task_report(
        task_wb,
        out_path,
        conversion_file=conv_wb,
        sub_type="d-1",
        table_sink=lambda k, df: sunk.__setitem__(k, df.copy()),
        agent_lookup_fn=_lookup,
    )

    assert "TRK_DELAYED" in queried_ids

    wb = openpyxl.load_workbook(out_path)
    ws_raw = wb["raw_data"]
    hdrs = [c.value for c in ws_raw[1]]
    assert hdrs == list(RAW_REQUIRED_COLUMNS) + [
        "Agent_Name", "Casper_FHR_ID", "Fwd_Agent_Name", "Fwd_Agent_No"
    ]
    assert ws_raw.cell(2, hdrs.index("Agent_Name") + 1).value == "Aman Singh"
    assert ws_raw.cell(2, hdrs.index("Casper_FHR_ID") + 1).value == "778899"
    assert ws_raw.cell(3, hdrs.index("Agent_Name") + 1).value == "NA"
    assert ws_raw.cell(3, hdrs.index("Casper_FHR_ID") + 1).value == "NA"
    assert ws_raw.cell(4, hdrs.index("Agent_Name") + 1).value == "Should Not Match"
    assert ws_raw.cell(4, hdrs.index("Casper_FHR_ID") + 1).value == "333"
    wb.close()

    assert list(sunk["raw_data"]["Agent_Name"]) == ["Aman Singh", "NA", "Should Not Match"]
    assert list(sunk["raw_data"]["Casper_FHR_ID"]) == ["778899", "NA", "333"]


def test_backfill_raw_agents_last_7_days_and_marks_older_na(monkeypatch):
    rows_db = [
        # Older than 7 days (anchor=2026-12-20, cutoff=2026-12-14)
        {"id": 10, "report_date": "2026-12-10", "leg_flag": "FORWARD", "final_tracking_no": "T_OLD", "fwd_tracking_no": "T_OLD", "rev_tracking_no": "", "agent_name": None, "casper_fhr_id": None},
        # Within last 7 days - matches snapshot
        {"id": 11, "report_date": "2026-12-18", "leg_flag": "FORWARD", "final_tracking_no": "T_MATCH", "fwd_tracking_no": "T_MATCH", "rev_tracking_no": "", "agent_name": None, "casper_fhr_id": None},
        # Within last 7 days - DELAYED_DELIVERY -> never matched even if tracking matches
        {"id": 13, "report_date": "2026-12-19", "leg_flag": "DELAYED_DELIVERY", "final_tracking_no": "T_MATCH", "fwd_tracking_no": "T_MATCH", "rev_tracking_no": "", "agent_name": None, "casper_fhr_id": None},
        # Within last 7 days - unmatched -> NA
        {"id": 12, "report_date": "2026-12-20", "leg_flag": "REVERSE", "final_tracking_no": "T_NONE", "fwd_tracking_no": "T_NONE", "rev_tracking_no": "", "agent_name": None, "casper_fhr_id": None},
    ]
    patches: List[Any] = []

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=None, **kwargs):
        p_dict = dict(params or [])
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            if p_dict.get("limit") == "0":
                return _FakeResp(200, [])
            if p_dict.get("limit") == "1" and p_dict.get("order") == "report_date.desc":
                return _FakeResp(200, [{"report_date": "2026-12-20"}])
            # Filter >= cutoff and respect leg_flag=in.(FORWARD,REVERSE) if requested
            cutoff = [v[4:] for k, v in (params or []) if k == "report_date" and v.startswith("gte.")]
            only_fwd_rev = any(k == "leg_flag" and v == "in.(FORWARD,REVERSE)" for k, v in (params or []))
            filtered = [
                r for r in rows_db
                if (not cutoff or r["report_date"] >= cutoff[0])
                and (not only_fwd_rev or r.get("leg_flag") in ("FORWARD", "REVERSE"))
            ]
            return _FakeResp(200, filtered)
        if method == "PATCH" and url.endswith("/rest/v1/e2e_raw_data"):
            patches.append((params, json))
            return _FakeResp(200, [{"id": 10}] if any(v.startswith("lt.") for _, v in (params or [])) else [])
        return _FakeResp(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_request)

    class _FakeSnapStore:
        def match_tracking_ids(self, ids, only_dates=None):
            return {"T_MATCH": ("Karan", "4242")}

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    res = store.backfill_raw_agents(_FakeSnapStore(), days=7)
    assert res["success"] is True
    assert res["anchor_date"] == "2026-12-20"
    assert res["cutoff_date"] == "2026-12-14"
    assert res["older_marked_na"] == 1
    assert res["matched_rows"] == 2
    assert res["updated_rows"] == 3
    assert any(j == {"agent_name": "Karan", "casper_fhr_id": "4242"} for _, j in patches)
    assert any(j == {"agent_name": "NA", "casper_fhr_id": "NA"} for _, j in patches)
    assert any(
        any(k == "leg_flag" and v == "not.in.(FORWARD,REVERSE,DELAYED_DELIVERY)" for k, v in (p or []))
        and j == {"agent_name": "NA", "casper_fhr_id": "NA"}
        for p, j in patches
    )


def test_agent_tasks_rollup_excludes_na_and_delayed_and_uses_10d_snapshot_retention(monkeypatch):
    from core import tracker_snapshots

    assert tracker_snapshots.TRACKER_SNAPSHOT_RETENTION_DAYS == 10

    raw_rows = [
        # Two FORWARD tasks (same cat3) + one REVERSE task (different cat3) for Aman
        {"leg_flag": "FORWARD", "agent_name": "Aman", "casper_fhr_id": "101", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing delivery attempt"},
        {"leg_flag": "FORWARD", "agent_name": "Aman", "casper_fhr_id": "101", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing delivery attempt"},
        {"leg_flag": "REVERSE", "agent_name": "Aman", "casper_fhr_id": "101", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing pick up attempt"},
        # Same agent under a second DC gets its own row
        {"leg_flag": "REVERSE", "agent_name": "Aman", "casper_fhr_id": "101", "source_dc": "GUR", "dexter": "GUR-SNC", "category_3": "Picked up not delivered to WH"},
        # DELAYED_DELIVERY counts as forward in e2e_agent_tasks
        {"leg_flag": "DELAYED_DELIVERY", "agent_name": "Aman", "casper_fhr_id": "101", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Promise date crossed Reached DC"},
        {"leg_flag": "FORWARD", "agent_name": "NA", "casper_fhr_id": "NA", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing delivery attempt"},
    ]

    agg: Dict[Any, Dict[str, Any]] = {}
    for row in raw_rows:
        SupabaseStore._accumulate_agent_task_row(
            agg,
            "2026-12-20",
            row["leg_flag"],
            row["agent_name"],
            row["casper_fhr_id"],
            row["source_dc"],
            row["dexter"],
            row["category_3"],
        )

    assert len(agg) == 2
    bds = agg[("101", "Aman", "GUR", "GRM-BDS")]
    assert bds["forward_task"] == 3
    assert bds["reverse_task"] == 1
    assert bds["total_task"] == 4
    assert bds["cat3_counts"] == {
        "Disputing delivery attempt": 2,
        "Disputing pick up attempt": 1,
        "Promise date crossed Reached DC": 1,
    }
    snc = agg[("101", "Aman", "GUR", "GUR-SNC")]
    assert snc["forward_task"] == 0
    assert snc["reverse_task"] == 1
    assert snc["total_task"] == 1
    assert snc["cat3_counts"] == {"Picked up not delivered to WH": 1}

    # Verify sync_agent_tasks_from_raw replaces date rows and writes aggregated counts
    posted: List[Any] = []
    deleted_dates: List[Any] = []

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=None, **kwargs):
        if method == "GET" and url.endswith("/rest/v1/e2e_agent_tasks"):
            return _FakeResp(200, [])
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            p = dict(params or [])
            if p.get("offset") == "0" or "offset" in p:
                return _FakeResp(200, raw_rows)
            return _FakeResp(200, [])
        if method == "DELETE" and url.endswith("/rest/v1/e2e_agent_tasks"):
            deleted_dates.append(params)
            return _FakeResp(200, [])
        if method == "POST" and url.endswith("/rest/v1/e2e_agent_tasks"):
            posted.extend(json or [])
            return _FakeResp(200, [])
        return _FakeResp(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_request)

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    res = store.sync_agent_tasks_from_raw(dates_iso=["2026-12-20"])
    assert res["success"] is True
    assert res["synced_dates"] == {"2026-12-20": 2}
    assert len(deleted_dates) == 1
    assert len(posted) == 2
    assert posted[0]["agent_name"] == "Aman"
    assert posted[0]["total_task"] == 4


def test_get_agent_analytics_hierarchy_daily_weekly_and_cat3(monkeypatch):
    agent_tasks_rows = [
        {
            "id": 1,
            "report_date": "2026-12-18",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "source_dc": "GUR",
            "dc": "GRM-BDS",
            "forward_task": 2,
            "reverse_task": 1,
            "total_task": 3,
            "cat3_counts": {"Disputing delivery attempt": 2, "Disputing pick up attempt": 1},
        },
        {
            "id": 2,
            "report_date": "2026-12-20",
            "casper_fhr_id": "202",
            "agent_name": "Ravi",
            "source_dc": "BLR",
            "dc": "BLR-1",
            "forward_task": 1,
            "reverse_task": 0,
            "total_task": 1,
            "cat3_counts": {"Incorrectly Marked Delivered": 1},
        },
    ]
    dc_map_rows = [
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"},
        {"dc_code": "BLR-1", "source_dc": "BLR", "mensa_al": "AL_S", "mensa_cl": "CL_S", "zone": "South"},
    ]
    hier_rows = [
        {"source_dc": "GUR", "region": "North", "city": "Gurgaon", "al": "AL_N", "cl": "CL_N"},
        {"source_dc": "BLR", "region": "South", "city": "Bengaluru", "al": "AL_S", "cl": "CL_S"},
    ]

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=None, **kwargs):
        if method == "GET" and url.endswith("/rest/v1/e2e_agent_tasks"):
            return _FakeResp(200, agent_tasks_rows)
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResp(200, dc_map_rows)
        if method == "GET" and url.endswith("/rest/v1/dc_hierarchy"):
            return _FakeResp(200, hier_rows)
        return _FakeResp(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_request)

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    daily = store.get_agent_analytics(start_date="2026-12-14", end_date="2026-12-20", granularity="daily")
    assert daily["summary"]["total_agents"] == 2
    assert daily["summary"]["total_tasks"] == 4
    assert [p["period_key"] for p in daily["periods"]] == ["2026-12-18", "2026-12-20"]
    assert daily["pan_india"]["total_task"] == 4
    assert [r["region"] for r in daily["by_region"]] == ["North", "South"]
    assert [c["cl"] for c in daily["by_cl"]] == ["CL_N", "CL_S"]
    assert [a["al"] for a in daily["by_al"]] == ["AL_N", "AL_S"]
    assert [d["source_dc"] for d in daily["by_source_dc"]] == ["GUR", "BLR"]
    assert [x["dexter"] for x in daily["by_dexter"]] == ["GRM-BDS", "BLR-1"]
    assert len(daily["by_category_3"]) == 3
    assert daily["agents"][0]["agent_name"] == "Aman"

    weekly_north = store.get_agent_analytics(
        start_date="2026-12-14",
        end_date="2026-12-20",
        granularity="weekly",
        filters={"region": "North"},
    )
    assert weekly_north["summary"]["total_tasks"] == 3
    assert [p["short_label"] for p in weekly_north["periods"]] == ["W51"]
    assert weekly_north["agents"][0]["periods"]["2026-W51"]["total_task"] == 3

    # Verify agents XLSX export includes date-wise & numeric Category 3 sheets
    import io
    from generators.escalation_xlsx_exporter import build_escalation_xlsx

    xlsx_bytes, fname = build_escalation_xlsx(
        store, view="agents", start_date="2026-12-14", end_date="2026-12-20", dimension="daily"
    )
    assert "agents" in fname.lower()
    wb = openpyxl.load_workbook(io.BytesIO(xlsx_bytes))
    assert "Pan_India" in wb.sheetnames
    assert "By_Region" in wb.sheetnames
    assert "Agents_Summary" in wb.sheetnames
    assert "Agents_Date_Cat3" in wb.sheetnames
    assert "Agent_Category_3" in wb.sheetnames
    ws_dc = wb["Agents_Date_Cat3"]
    hdr_vals = [c.value for c in ws_dc[3]]
    assert "Disputing delivery attempt" in hdr_vals
    assert ws_dc.cell(4, hdr_vals.index("Incorrectly Marked Delivered") + 1).value == 1
    wb.close()


def test_get_agent_detail_profile_with_ei_cat3_and_tracking_rows(monkeypatch):
    seen_d1_params = []

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=None, **kwargs):
        if method == "GET" and url.endswith("/rest/v1/e2e_agent_tasks"):
            return _FakeResp(
                200,
                [
                    {
                        "report_date": "2026-12-18",
                        "casper_fhr_id": "101",
                        "agent_name": "Aman",
                        "source_dc": "GUR",
                        "dc": "GRM-BDS",
                        "forward_task": 2,
                        "reverse_task": 1,
                        "total_task": 3,
                        "cat3_counts": {"Disputing delivery attempt": 2, "Disputing pick up attempt": 1},
                    }
                ],
            )
        if method == "GET" and url.endswith("/rest/v1/d1_agent_view"):
            seen_d1_params.append(params)
            return _FakeResp(200, [{"report_date": "2026-12-18", "casper_fhr_id": "101", "agent_name": "Aman", "source_dc": "GUR", "dc": "GUR-SNC", "ofd": 500, "ofp": 100}])
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            return _FakeResp(
                200,
                [
                    {"report_date": "2026-12-18", "final_tracking_no": "MYSP1", "leg_flag": "FORWARD", "category_3": "Disputing delivery attempt", "status_status": "Open", "source_dc": "GUR", "dexter": "GRM-BDS", "agent_name": "Aman", "casper_fhr_id": "101", "item_mrp_value": 499},
                    {"report_date": "2026-12-18", "final_tracking_no": "MYSR1", "leg_flag": "REVERSE", "category_3": "Disputing pick up attempt", "status_status": "Closed", "source_dc": "GUR", "dexter": "GRM-BDS", "agent_name": "Aman", "casper_fhr_id": "101", "item_mrp_value": 299},
                ],
            )
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResp(200, [{"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"}])
        if method == "GET" and url.endswith("/rest/v1/dc_hierarchy"):
            return _FakeResp(200, [{"source_dc": "GUR", "region": "North", "city": "Gurgaon", "al": "AL_N", "cl": "CL_N"}])
        return _FakeResp(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_request)

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    prof = store.get_agent_detail(casper_fhr_id="101", agent_name="Aman", dc="GRM-BDS", start_date="2026-12-14", end_date="2026-12-20")
    assert prof["success"] is True
    assert prof["agent"]["agent_name"] == "Aman"
    assert prof["agent"]["al"] == "AL_N"
    assert prof["summary"]["total_tasks"] == 3
    assert prof["summary"]["fwd_task_per_1k"] == 4.0
    assert prof["summary"]["rev_task_per_1k"] == 10.0
    assert len(prof["by_category_3"]) == 2
    assert [r["final_tracking_no"] for r in prof["raw_rows"]] == ["MYSP1", "MYSR1"]
    assert seen_d1_params
    assert all(k != "dc" for k, _ in (seen_d1_params[0] or []))
