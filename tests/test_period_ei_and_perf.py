import json
from unittest.mock import MagicMock

import pytest

from core.supabase_store import SupabaseStore


def _make_resp(rows, status=200, content_range=None):
    resp = MagicMock()
    resp.ok = status < 400
    resp.status_code = status
    resp.json.return_value = rows
    resp.text = json.dumps(rows)
    resp.headers = {"Content-Range": content_range} if content_range else {}
    return resp


def _make_store():
    return SupabaseStore(
        url="https://example.supabase.co",
        service_role_key="test-service-key",
        analytics_cache_ttl=300.0,
    )


def test_paginated_get_skips_count_exact():
    store = _make_store()
    seen_headers = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        seen_headers.append(headers or {})
        return _make_resp([{"report_date": "2026-12-26"}])

    store._session.request = fake_request
    rows = store._paginated_get("e2e_ingest_runs", params=[("select", "*")], limit=10)
    assert len(rows) == 1
    assert all("count=exact" not in (h.get("Prefer") or "") for h in seen_headers)


def test_period_ei_matrix_and_tracked_counts_with_agents():
    store = _make_store()
    store._session.request = MagicMock()

    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "BLR-HSR", "source_dc": "BLR", "mensa_al": "AL2", "mensa_cl": "CL2", "zone": "South"},
    ]
    # Anchor = 2026-12-26 (Saturday). Sun-Sat this_week = 2026-12-20..2026-12-26, prev_week = 2026-12-13..2026-12-19
    dex_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 4, "ofp": 500, "reverse_task": 5},
        {"report_date": "2026-12-25", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 2, "ofp": 500, "reverse_task": 3},
        {"report_date": "2026-12-18", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 1, "ofp": 1000, "reverse_task": 2},
    ]
    cat_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 3},
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Picked Up Not Delivered To WH", "task_count": 2},
        {"report_date": "2026-12-25", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 1},
        {"report_date": "2026-12-18", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Picked up not delivered to WH", "task_count": 4},
    ]
    at_rows = [
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "source_dc": "GUR",
            "dc": "GRM-UBL",
            "forward_task": 2,
            "reverse_task": 1,
            "cat3_counts": {"Incorrectly Marked Delivered": 2, "Picked Up Not Delivered To WH": 1},
        },
    ]
    d1_rows = [
        {"report_date": "2026-12-26", "casper_fhr_id": "101", "agent_name": "Aman", "dc": "GRM-UBL", "ofd": 200, "ofp": 100},
    ]

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/e2e_dexter_task_per_1k"):
            return _make_resp(dex_rows)
        if url.endswith("/e2e_dexter_category_3"):
            return _make_resp(cat_rows)
        if url.endswith("/e2e_agent_tasks"):
            return _make_resp(at_rows)
        if url.endswith("/d1_agent_view"):
            return _make_resp(d1_rows)
        return _make_resp([])

    store._session.request = fake_request

    res = store.get_period_ei_matrix(anchor_date="2026-12-26", include_agents=True)
    assert res["success"] is True
    assert res["anchor_date"] == "2026-12-26"
    north = res["by_region"]["North"]
    assert north["today"]["fwd_ei"] == 4.0
    assert north["today"]["rev_ei"] == 10.0
    assert north["today"]["imd_count"] == 3
    assert north["today"]["pndwh_count"] == 2
    assert north["yesterday"]["fwd_ei"] == 2.0
    assert north["yesterday"]["imd_count"] == 1
    assert north["this_week"]["fwd_ei"] == 3.0  # (4+2)/(1000+1000)*1000
    assert north["this_week"]["imd_count"] == 4
    assert north["this_week"]["pndwh_count"] == 2
    assert north["prev_week"]["fwd_ei"] == 1.0
    assert north["prev_week"]["pndwh_count"] == 4

    assert res["by_cl"]["CL1"]["today"]["imd_count"] == 3
    assert res["by_al"]["AL1"]["today"]["pndwh_count"] == 2
    assert res["by_source_dc"]["GUR"]["today"]["fwd_ei"] == 4.0
    assert res["by_dexter"]["GRM-UBL"]["today"]["rev_ei"] == 10.0

    assert "101||Aman" not in res["by_agent"]
    ag = res["by_agent"]["101||Aman||GRM-UBL"]
    assert ag["today"]["fwd_ei"] == 10.0  # 2/200*1000
    assert ag["today"]["rev_ei"] == 10.0  # 1/100*1000
    assert ag["today"]["imd_count"] == 2
    assert ag["today"]["pndwh_count"] == 1

    # Scoped hub fetch filters e2e_agent_tasks & d1_agent_view by hub/casper
    seen_agent_params = []
    seen_d1_params = []

    def fake_scoped(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/e2e_dexter_task_per_1k"):
            return _make_resp(dex_rows)
        if url.endswith("/e2e_dexter_category_3"):
            return _make_resp(cat_rows)
        if url.endswith("/e2e_agent_tasks"):
            seen_agent_params.append(params)
            return _make_resp(at_rows)
        if url.endswith("/d1_agent_view"):
            seen_d1_params.append(params)
            return _make_resp(d1_rows)
        return _make_resp([])

    store._session.request = fake_scoped
    scoped = store.get_period_ei_matrix(anchor_date="2026-12-26", include_agents=True, dexter="GRM-UBL")
    assert scoped["by_agent"]["101||Aman||GRM-UBL"]["today"]["fwd_ei"] == 10.0
    assert any(k == "dc" and v == "eq.GRM-UBL" for k, v in (seen_agent_params[0] or []))
    assert any(k == "casper_fhr_id" and "101" in v for k, v in (seen_d1_params[0] or []))


def test_escalation_summary_and_fresh_cache_bypass():
    store = _make_store()
    calls = {"dex": 0}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/dc_mapping"):
            return _make_resp([
                {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
            ])
        if url.endswith("/e2e_dexter_task_per_1k"):
            calls["dex"] += 1
            return _make_resp([
                {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 3, "ofp": 500, "reverse_task": 2, "data_status": "OK"},
            ])
        if url.endswith("/e2e_dexter_category_3"):
            return _make_resp([
                {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 3},
                {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Picked Up Not Delivered To WH", "task_count": 2},
            ])
        return _make_resp([])

    store._session.request = fake_request

    s1 = store.get_escalation_summary(start_date="2026-12-26", end_date="2026-12-26")
    assert s1["summary"]["imd_count"] == 3
    assert s1["summary"]["pndwh_count"] == 2
    assert s1["by_region"][0]["imd_count"] == 3
    assert s1["by_region"][0]["pndwh_count"] == 2
    assert s1["by_cl"][0]["imd_count"] == 3
    assert s1["by_al"][0]["pndwh_count"] == 2
    assert s1["by_source_dc"][0]["imd_count"] == 3
    assert s1["by_dexter"][0]["pndwh_count"] == 2
    assert s1["daily_trend"][0]["imd_count"] == 3
    assert s1["daily_trend"][0]["pndwh_count"] == 2
    assert calls["dex"] == 1

    # Second call hits cache
    store.get_escalation_summary(start_date="2026-12-26", end_date="2026-12-26")
    assert calls["dex"] == 1

    # fresh=True bypasses cache
    store._with_fresh(True, store.get_escalation_summary, start_date="2026-12-26", end_date="2026-12-26")
    assert calls["dex"] == 2


def test_hot_snapshot_serves_summary_and_period_matrix_without_supabase():
    store = _make_store()
    calls = {"dex": 0, "cat": 0}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp([
                {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
            ])
        if url.endswith("/dc_hierarchy"):
            return _make_resp([
                {"source_dc": "GUR", "region": "North", "city": "Gurgaon", "al": "AL1", "cl": "CL1"},
            ])
        if url.endswith("/e2e_dexter_task_per_1k"):
            calls["dex"] += 1
            return _make_resp([
                {"report_date": "2026-12-26", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 4, "ofp": 500, "reverse_task": 3, "data_status": "OK"},
            ])
        if url.endswith("/e2e_dexter_category_3"):
            calls["cat"] += 1
            return _make_resp([
                {"report_date": "2026-12-26", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 2},
                {"report_date": "2026-12-26", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Picked Up Not Delivered To WH", "task_count": 1},
            ])
        return _make_resp([])

    store._session.request = fake_request

    warm = store.warm_hot_snapshot(days=14, force=True)
    assert warm["hot_snapshot_warm"] is True
    assert calls == {"dex": 1, "cat": 1}

    # Unseen date range inside snapshot must NOT hit Supabase at all
    trend = store.get_escalation_trend(start_date="2026-12-25", end_date="2026-12-26", include_cat3=True)
    assert trend["summary"]["imd_count"] == 2
    assert trend["summary"]["pndwh_count"] == 1
    assert calls == {"dex": 1, "cat": 1}
