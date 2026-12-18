import json
import os
import sys
import time
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytest

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from core.supabase_store import SupabaseStore
from generators import compute_l4d_dashboard
from generators.l4d_dashboard_engine import (
    analyze_retention_and_inactivity,
    build_mapping_index,
    cleanup_expired_l4d_sessions,
    compute_fake_activation_audit,
    export_session_agents,
    normalize_source_dc,
    process_l4d_data,
    query_session_agents,
    query_session_fake_agents,
    resolve_dc_meta,
    resolve_source_dc,
)


class _FakeResponse:
    def __init__(
        self,
        status_code: int = 200,
        json_data: Any = None,
        text: str = "",
        headers: Optional[Dict[str, str]] = None,
    ) -> None:
        self.status_code = status_code
        self._json_data = json_data
        self.text = text or (json.dumps(json_data) if json_data is not None else "")
        self.headers = headers or {}

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300

    def json(self) -> Any:
        return self._json_data


def test_mapping_index_and_resolution():
    assert normalize_source_dc("car-khr") == "CAR"
    assert normalize_source_dc("CAR_KHR") == "CAR"
    assert normalize_source_dc("CARKHR") == "CAR"
    assert normalize_source_dc("unknown") == "UNKNOWN"
    assert normalize_source_dc(None) == ""

    rows = [
        {"dc_code": "BLD-SJP", "source_dc": "HSR", "mensa_al": "AL_HSR", "mensa_cl": "CL_S", "zone": "south"},
        {"dc_code": "BLD-SJP", "source_dc": "DUP", "mensa_al": "AL_DUP", "mensa_cl": "CL_DUP", "zone": "north"},
        {"dc_code": "HSR-MAIN", "source_dc": "HSR-1", "mensa_al": "AL_2", "mensa_cl": "CL_2", "zone": "South"},
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_GUR", "mensa_cl": "", "zone": "north"},
    ]
    mapping_list, dc_lookup_map, mini_dc_map = build_mapping_index(rows)

    # First row wins per normalized 3-letter source_dc & per dc_code.lower()
    assert len(mapping_list) == 3
    hsr_entry = next(m for m in mapping_list if m["sourceDC"] == "HSR")
    assert hsr_entry["mensaAL"] == "AL_HSR"
    assert hsr_entry["zone"] == "South"
    assert hsr_entry["miniDCs"] == ["BLD-SJP", "HSR-MAIN"]

    assert dc_lookup_map["hsr"]["mensaAL"] == "AL_HSR"
    assert mini_dc_map["bld-sjp"]["sourceDC"] == "HSR"

    assert resolve_source_dc("BLD-SJP", "", mini_dc_map) == "HSR"
    assert resolve_source_dc("", "BLD-SJP", mini_dc_map) == "HSR"
    assert resolve_source_dc("CAR-KHR", "", mini_dc_map) == "CAR"
    assert resolve_source_dc("", "", mini_dc_map) == "UNKNOWN"

    meta_mini = resolve_dc_meta("HSR", "HSR-MAIN", dc_lookup_map, mini_dc_map)
    assert meta_mini == {"mensaAL": "AL_2", "mensaCL": "CL_2", "zone": "South"}

    meta_fallback = resolve_dc_meta("GUR", "GUR-NEW", dc_lookup_map, mini_dc_map)
    assert meta_fallback == {"mensaAL": "AL_GUR", "mensaCL": "Unassigned", "zone": "North"}

    meta_unknown = resolve_dc_meta("UNKNOWN", "UNKNOWN", dc_lookup_map, mini_dc_map)
    assert meta_unknown == {"mensaAL": "Unassigned", "mensaCL": "Unassigned", "zone": "Unassigned"}


def test_analyze_retention_and_inactivity_all_branches():
    today = date(2026, 12, 18)

    assert analyze_retention_and_inactivity(today, 0, None, True)["reactivationType"] == "NEW_AGENT"
    assert analyze_retention_and_inactivity(today, 0, 1, True)["reactivationType"] == "ACTIVE"

    r1 = analyze_retention_and_inactivity(today, 0, 2, True)
    assert r1["reactivationType"] == "REACTIVATED_1D"
    assert r1["inactiveRange"] == "17-Dec"

    r2 = analyze_retention_and_inactivity(today, 0, 3, True)
    assert r2["reactivationType"] == "REACTIVATED_2D"
    assert r2["inactiveRange"] == "16-Dec to 17-Dec"

    r3 = analyze_retention_and_inactivity(today, 0, 4, True)
    assert r3["reactivationType"] == "REACTIVATED_DAY4_SAVED"
    assert r3["inactiveRange"] == "15-Dec to 17-Dec"

    r4 = analyze_retention_and_inactivity(today, 0, 6, True)
    assert r4["reactivationType"] == "INCREMENTAL"
    assert r4["isNew"] is True
    assert r4["inactiveRange"] == "13-Dec to 17-Dec"

    # DAY_1
    d1_sd = analyze_retention_and_inactivity(today, 1, None, True)
    assert d1_sd["code"] == "DAY_1" and d1_sd["idleDays"] == 1
    d1_d1 = analyze_retention_and_inactivity(today, 1, None, False)
    assert d1_d1["code"] == "DAY_1" and d1_d1["idleDays"] == 0 and d1_d1["label"] == "Active (17-Dec)"

    # DAY_2
    d2_sd = analyze_retention_and_inactivity(today, 2, None, True)
    assert d2_sd["code"] == "DAY_2" and d2_sd["idleDays"] == 2
    d2_d1 = analyze_retention_and_inactivity(today, 2, None, False)
    assert d2_d1["code"] == "DAY_2" and d2_d1["idleDays"] == 1

    # DUE_TOMORROW
    dt_sd = analyze_retention_and_inactivity(today, 3, None, True)
    assert dt_sd["code"] == "DUE_TOMORROW" and dt_sd["idleDays"] == 3
    dt_d1 = analyze_retention_and_inactivity(today, 3, None, False)
    assert dt_d1["code"] == "DUE_TOMORROW" and dt_d1["idleDays"] == 2

    # DUE_TODAY
    dd_sd = analyze_retention_and_inactivity(today, 4, None, True)
    assert dd_sd["code"] == "DUE_TODAY" and dd_sd["idleDays"] == 4
    dd_d1 = analyze_retention_and_inactivity(today, 4, None, False)
    assert dd_d1["code"] == "DUE_TODAY" and dd_d1["idleDays"] == 3

    # INACTIVE (>=5 or <0)
    inact = analyze_retention_and_inactivity(today, 5, None, True)
    assert inact["code"] == "INACTIVE" and inact["isL4D"] is False
    neg = analyze_retention_and_inactivity(today, -1, None, True)
    assert neg["code"] == "INACTIVE" and neg["isL4D"] is False


def test_process_l4d_data_metadata_selection_and_hub_seeding():
    mapping_rows = [
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"},
        {"dc_code": "BLR-EMPTY", "source_dc": "BLR", "mensa_al": "AL_S", "mensa_cl": "CL_S", "zone": "South"},
    ]
    raw_entries = [
        # Same date: placeholder name + generic DC first, then real name + specific miniDC
        {"casperId": "1001", "name": "Agent (1001)", "sourceDC": "GUR", "miniDC": "GUR", "activityDate": "2026-12-18"},
        {"casperId": "1001", "name": "Rahul", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-18"},
        {"casperId": "1001", "name": "Old Name", "sourceDC": "GUR", "miniDC": "GUR", "activityDate": "2026-12-17"},
        # Unknown hub agent: should NOT create dcMetrics["UNKNOWN"]
        {"casperId": "2002", "name": "Mystery", "sourceDC": "", "miniDC": "", "activityDate": "2026-12-14"},
        # Inactive (>4d)
        {"casperId": "3003", "name": "Old Rider", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-10"},
    ]

    res = process_l4d_data(
        raw_entries,
        mapping_rows=mapping_rows,
        has_same_day=True,
        dates_processed=["2026-12-18", "2026-12-17", "2026-12-14", "2026-12-10"],
        reference_date="2026-12-18",
    )
    assert res["success"] is True

    by_cid = {a["casperId"]: a for a in res["agents"]}
    assert by_cid["1001"]["name"] == "Rahul"
    assert by_cid["1001"]["miniDC"] == "GRM-BDS"
    assert by_cid["1001"]["statusCode"] == "ACTIVE_TODAY"
    assert by_cid["1001"]["reactivationType"] == "ACTIVE"

    assert by_cid["2002"]["sourceDC"] == "UNKNOWN"
    assert by_cid["2002"]["statusCode"] == "DUE_TODAY"
    assert by_cid["2002"]["isL4D"] is True

    assert by_cid["3003"]["statusCode"] == "INACTIVE"
    assert by_cid["3003"]["isL4D"] is False

    # Phantom UNKNOWN hub prevented, while zero-agent seeded BLR exists
    dc_names = {d["sourceDC"] for d in res["dcMetrics"]}
    assert dc_names == {"GUR", "BLR"}
    assert res["globalStats"]["totalAgents"] == 3
    assert res["globalStats"]["totalL4D"] == 2
    assert res["globalStats"]["totalInactive"] == 1
    assert res["globalStats"]["totalDueToday"] == 1


def test_fake_activation_audit_transition_and_frozen_snapshot(monkeypatch):
    saved_calls: List[Tuple[str, Any, Optional[str]]] = []
    fake_db_rows: List[Dict[str, Any]] = []

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    def fake_save(snapshot_date_iso, agents, saved_at=None):
        saved_calls.append((snapshot_date_iso, agents, saved_at))
        fake_db_rows.clear()
        for a in agents:
            fake_db_rows.append({"snapshot_date": snapshot_date_iso, **a})
        return len(agents)

    def fake_get(snapshot_date_iso=None):
        return {
            "success": True,
            "snapshot_date": fake_db_rows[0]["snapshot_date"] if fake_db_rows else None,
            "count": len(fake_db_rows),
            "rows": list(fake_db_rows),
        }

    monkeypatch.setattr(store, "save_fake_activations_audit", fake_save)
    monkeypatch.setattr(store, "get_fake_activations_audit", fake_get)

    _, dc_lookup_map, mini_dc_map = build_mapping_index(
        [{"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"}]
    )

    historical_by_date = {
        "2026-12-17": [{"casperId": "D1_OK", "name": "Legit", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"}],
        "2026-12-14": [{"casperId": "IDLE_3D", "name": "Idle3", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-14"}],
        "2026-12-13": [{"casperId": "CUT_4D", "name": "Cut4", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-13"}],
        "2026-12-10": [{"casperId": "ESC_7D", "name": "Esc7", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-10"}],
        "2026-12-16": [{"casperId": "SAFE_1D", "name": "Safe1", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-16"}],
    }
    same_day_rows = [
        {"casperId": "D1_OK", "name": "Legit", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
        {"casperId": "NEW_1", "name": "Newbie", "sourceDC": "", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
        {"casperId": "IDLE_3D", "name": "Idle3", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
        {"casperId": "CUT_4D", "name": "Cut4", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
        {"casperId": "ESC_7D", "name": "Esc7", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
        {"casperId": "SAFE_1D", "name": "Safe1", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
    ]

    # 1. Transition window: sameDayDateStr == latestHistDateStr (2026-12-17)
    res_live = compute_fake_activation_audit(
        historical_by_date,
        same_day_report={"dateStr": "2026-12-17", "rows": same_day_rows},
        store=store,
        dc_lookup_map=dc_lookup_map,
        mini_dc_map=mini_dc_map,
    )
    assert res_live["isSnapshot"] is False
    assert res_live["snapshotDate"] == "2026-12-17"
    assert res_live["total"] == 5
    assert len(saved_calls) == 1
    assert saved_calls[0][0] == "2026-12-17"

    by_cid = {a["casperId"]: a for a in res_live["agents"]}
    assert "D1_OK" not in by_cid
    assert by_cid["NEW_1"]["catCode"] == "NEW"
    assert by_cid["NEW_1"]["sourceDC"] == "GUR"
    assert by_cid["IDLE_3D"]["catCode"] == "IDLE"
    assert "Due Tomorrow" in by_cid["IDLE_3D"]["catLabel"]
    assert by_cid["SAFE_1D"]["catCode"] == "IDLE"
    assert "Safe Idle 2d" in by_cid["SAFE_1D"]["catLabel"]
    assert by_cid["CUT_4D"]["catCode"] == "CUTOFF"
    assert by_cid["ESC_7D"]["catCode"] == "INACTIVE"

    # 2. Frozen snapshot: sameDayDateStr transitioned to 2026-12-18 while latestHistDateStr == 2026-12-17
    res_snap = compute_fake_activation_audit(
        historical_by_date,
        same_day_report={"dateStr": "2026-12-18", "rows": same_day_rows},
        store=store,
        dc_lookup_map=dc_lookup_map,
        mini_dc_map=mini_dc_map,
    )
    assert res_snap["isSnapshot"] is True
    assert res_snap["snapshotDate"] == "2026-12-17"
    assert res_snap["total"] == 5
    assert len(saved_calls) == 1  # Did NOT overwrite frozen snapshot


def test_compute_l4d_dashboard_session_queries_export_and_cleanup(tmp_path, monkeypatch):
    # Create an expired L4D_SESSION file to test automatic cleanup
    expired_file = tmp_path / "L4D_SESSION_old123.json"
    expired_file.write_text("{}", encoding="utf-8")
    old_mtime = time.time() - 99999
    os.utime(expired_file, (old_mtime, old_mtime))

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(
                200,
                [
                    {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"},
                ],
            )
        if method == "POST" and url.endswith("/rest/v1/rpc/get_l4d_baseline"):
            return _FakeResponse(
                200,
                [
                    {
                        "casper_id": "1001",
                        "agent_name": "Rahul",
                        "source_dc": "GUR",
                        "mini_dc": "GRM-BDS",
                        "last_active_date": "2026-12-17",
                        "prev_active_date": "2026-12-16",
                        "active_dates_csv": "2026-12-17,2026-12-16",
                    },
                    {
                        "casper_id": "1002",
                        "agent_name": "Priya",
                        "source_dc": "GUR",
                        "mini_dc": "GRM-BDS",
                        "last_active_date": "2026-12-14",
                        "prev_active_date": "",
                        "active_dates_csv": "2026-12-14",
                    },
                ],
            )
        if method == "DELETE" and url.endswith("/rest/v1/fake_activations_audit"):
            return _FakeResponse(200, [], headers={"Content-Range": "*/0"})
        if method == "POST" and url.endswith("/rest/v1/fake_activations_audit"):
            return _FakeResponse(200, [])
        return _FakeResponse(200, [])

    monkeypatch.setattr(store._session, "request", fake_request)

    same_day_rows = [
        {"casperId": "1002", "name": "Priya", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
        {"casperId": "1003", "name": "Amit", "sourceDC": "GUR", "miniDC": "GRM-BDS", "activityDate": "2026-12-17"},
    ]

    summary = compute_l4d_dashboard(
        same_day_rows=same_day_rows,
        same_day_report={"dateStr": "2026-12-17", "lastUpdatedOn": "2026-12-17 12:00:00", "cronTime": "12:00"},
        days=14,
        session_id="sess01",
        store=store,
        cache_dir=tmp_path,
    )

    assert not expired_file.exists()
    session_file = tmp_path / "L4D_SESSION_sess01.json"
    assert session_file.exists()

    expected_keys = {
        "success",
        "summaryMode",
        "session_id",
        "mapping",
        "globalStats",
        "alMetrics",
        "clMetrics",
        "zoneMetrics",
        "dcMetrics",
        "miniDcMetrics",
        "fakeSummary",
        "sameDayReport",
        "referenceDateStr",
        "hasSameDay",
        "manifest",
        "warnings",
    }
    assert expected_keys.issubset(summary.keys())
    assert summary["success"] is True
    assert summary["summaryMode"] is True
    assert summary["session_id"] == "sess01"
    assert summary["hasSameDay"] is True
    assert summary["globalStats"]["totalAgents"] == 3
    assert summary["fakeSummary"]["total"] == 2

    # Paginated modal agents query
    page_res = query_session_agents(
        "sess01", scope="AL", value="AL_N", filter="ALL", page=1, page_size=2, search="", cache_dir=tmp_path
    )
    assert page_res["success"] is True
    assert page_res["total"] == 3
    assert page_res["page"] == 1
    assert page_res["pageSize"] == 2
    assert page_res["totalPages"] == 2
    assert len(page_res["rows"]) == 2

    search_res = query_session_agents(
        "sess01", scope="GLOBAL", value="", filter="ACTIVE_TODAY", page=1, page_size=50, search="amit", cache_dir=tmp_path
    )
    assert search_res["total"] == 1
    assert search_res["rows"][0]["casperId"] == "1003"

    # Paginated fake activation query
    fake_page = query_session_fake_agents(
        "sess01", category="NEW", page=1, page_size=10, search="", cache_dir=tmp_path
    )
    assert fake_page["success"] is True
    assert fake_page["total"] == 1
    assert fake_page["rows"][0]["casperId"] == "1003"

    # Export helpers
    exp_regular = export_session_agents("sess01", scope="DC", value="GUR", filter="L4D", cache_dir=tmp_path)
    assert exp_regular == {"success": True, "total": exp_regular["total"], "rows": exp_regular["rows"]}
    assert exp_regular["total"] == 3

    exp_fake = export_session_agents("sess01", scope="FAKE", value="", filter="ALL", cache_dir=tmp_path)
    assert exp_fake["success"] is True
    assert exp_fake["total"] == 2

    # Explicit cleanup check
    assert cleanup_expired_l4d_sessions(tmp_path, max_age_seconds=999999) == 0
