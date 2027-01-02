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


def test_period_ei_matrix_3_periods_tracked_counts_and_no_agent_d1():
    store = _make_store()
    store._session.request = MagicMock()

    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "BLR-HSR", "source_dc": "BLR", "mensa_al": "AL2", "mensa_cl": "CL2", "zone": "South"},
    ]
    # Anchor = 2026-12-26 (Saturday). Sun-Sat this_week = 2026-12-20..2026-12-26 (NO prev_week!)
    dex_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 4, "ofp": 500, "reverse_task": 5},
        {"report_date": "2026-12-25", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 2, "ofp": 500, "reverse_task": 3},
        {"report_date": "2026-12-18", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 1, "ofp": 1000, "reverse_task": 2},
    ]
    cat_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 3},
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Picked Up Not Delivered To WH", "task_count": 2},
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Delayed more than 3 Business days", "task_count": 4},
        {"report_date": "2026-12-25", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 1},
        {"report_date": "2026-12-25", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Delayed More Than 3 Business Days", "task_count": 2},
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
            "cat3_counts": {
                "Incorrectly Marked Delivered": 2,
                "Picked Up Not Delivered To WH": 1,
                "Delayed more than 3 Business days": 3,
            },
        },
    ]

    d1_calls = []
    seen_cat_params = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/e2e_dexter_task_per_1k"):
            return _make_resp(dex_rows)
        if url.endswith("/e2e_dexter_category_3"):
            seen_cat_params.append(params)
            return _make_resp(cat_rows)
        if url.endswith("/e2e_agent_tasks"):
            return _make_resp(at_rows)
        if url.endswith("/d1_agent_view"):
            d1_calls.append(params)
            return _make_resp([{"report_date": "2026-12-26", "casper_fhr_id": "101", "agent_name": "Aman", "dc": "GRM-UBL", "ofd": 200, "ofp": 100}])
        return _make_resp([])

    store._session.request = fake_request

    res = store.get_period_ei_matrix(anchor_date="2026-12-26", include_agents=True)
    assert res["success"] is True
    assert res["anchor_date"] == "2026-12-26"
    assert res["ingest_version"] == "2026-12-26:2026-12-27T01:00:00Z:e0"
    assert set(res["periods"].keys()) == {"today", "yesterday", "this_week"}
    assert "prev_week" not in res["periods"]
    # MUST NOT scan d1_agent_view when include_agents=True
    assert d1_calls == []
    # Fallback category_3 ilike filter must include Delayed more than 3 Business days
    assert any("Delayed more than 3 Business days" in str(v) for _, v in (seen_cat_params[0] or []))

    north = res["by_region"]["North"]
    assert "prev_week" not in north
    assert north["today"]["total"] == 9
    assert north["today"]["fwd_ei"] == 4.0
    assert north["today"]["rev_ei"] == 10.0
    assert north["today"]["imd_count"] == 3
    assert north["today"]["pndwh_count"] == 2
    assert north["today"]["delayed_3bd_count"] == 4
    assert north["yesterday"]["total"] == 5
    assert north["yesterday"]["fwd_ei"] == 2.0
    assert north["yesterday"]["imd_count"] == 1
    assert north["yesterday"]["delayed_3bd_count"] == 2
    assert north["this_week"]["total"] == 14
    assert north["this_week"]["fwd_ei"] == 3.0  # (4+2)/(1000+1000)*1000
    assert north["this_week"]["imd_count"] == 4
    assert north["this_week"]["pndwh_count"] == 2
    assert north["this_week"]["delayed_3bd_count"] == 6

    assert res["by_cl"]["CL1"]["today"]["imd_count"] == 3
    assert res["by_al"]["AL1"]["today"]["pndwh_count"] == 2
    assert res["by_source_dc"]["GUR"]["today"]["delayed_3bd_count"] == 4
    assert res["by_dexter"]["GRM-UBL"]["today"]["rev_ei"] == 10.0

    assert "101||Aman" not in res["by_agent"]
    ag = res["by_agent"]["101||Aman||GRM-UBL"]
    assert set(ag["today"].keys()) == {"fwd", "rev", "total", "imd_count", "pndwh_count", "delayed_3bd_count"}
    assert ag["today"] == {
        "fwd": 2,
        "rev": 1,
        "total": 3,
        "imd_count": 2,
        "pndwh_count": 1,
        "delayed_3bd_count": 3,
    }

    # Scoped hub fetch filters e2e_agent_tasks by hub and still never touches d1_agent_view
    seen_agent_params = []

    def fake_scoped(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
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
            d1_calls.append(params)
            return _make_resp([])
        return _make_resp([])

    store._session.request = fake_scoped
    scoped = store.get_period_ei_matrix(anchor_date="2026-12-26", include_agents=True, dexter="GRM-UBL")
    assert scoped["by_agent"]["101||Aman||GRM-UBL"]["today"]["total"] == 3
    assert any(k == "dc" and v == "eq.GRM-UBL" for k, v in (seen_agent_params[0] or []))
    assert d1_calls == []


def test_d1_agent_ofd_ofp_maps_cap_800_chunked_by_100():
    store = _make_store()
    seen_params = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        seen_params.append(params or [])
        return _make_resp([])

    store._session.request = fake_request
    cids = [f"C{i:04d}" for i in range(250)]
    store._load_d1_agent_ofd_ofp_maps(
        start_date="2026-12-20",
        end_date="2026-12-26",
        casper_ids=cids,
    )
    # 250 IDs <= 800 must use chunked in.(...) queries of size 100 (3 chunks, NOT 1 full scan!)
    assert len(seen_params) == 3
    for p in seen_params:
        assert any(k == "casper_fhr_id" and v.startswith("in.(") for k, v in p)


def test_ingest_version_memo_and_auto_invalidation():
    store = _make_store()
    calls = {"runs": 0}
    state = {"ts": "2026-12-27T01:00:00Z", "date": "2026-12-26"}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            calls["runs"] += 1
            return _make_resp([{"report_date": state["date"], "created_at": state["ts"], "status": "done"}])
        return _make_resp([])

    store._session.request = fake_request
    v1 = store.get_ingest_version()
    assert v1 == "2026-12-26:2026-12-27T01:00:00Z:e0"
    assert calls["runs"] == 1

    # Memoized hit does NOT call Supabase again
    v1_cached = store.get_ingest_version()
    assert v1_cached == v1
    assert calls["runs"] == 1

    # Seed analytics cache entry
    store._cache_set(("dummy_key",), {"ok": True})
    assert store._cache_get(("dummy_key",))[0] is True

    # Simulate new ingest version when memo expires / forced check
    state["date"] = "2026-12-27"
    state["ts"] = "2026-12-28T01:00:00Z"
    v2 = store.get_ingest_version(force=True)
    assert v2.startswith("2026-12-27:2026-12-28T01:00:00Z:e")
    assert v2 != v1
    assert store._cache_get(("dummy_key",))[0] is False

    # clear_analytics_cache() bumps _cache_epoch even when DB timestamp is unchanged
    epoch_before = store._cache_epoch
    store.clear_analytics_cache()
    assert store._cache_epoch == epoch_before + 1
    v3 = store.get_ingest_version()
    assert v3 == f"2026-12-27:2026-12-28T01:00:00Z:e{store._cache_epoch}"
    assert v3 != v2


def test_http_etag_304_and_fresh_bypass(monkeypatch):
    import requests
    from fastapi.testclient import TestClient
    from app import create_app
    from config.settings import REQUIRED_API_KEY
    from core.supabase_store import reset_shared_supabase_store

    reset_shared_supabase_store()
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=30, **kw):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        return _make_resp([])

    monkeypatch.setattr(requests.Session, "request", fake_request)
    client = TestClient(create_app())
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    try:
        r1 = client.get("/e2e-task/dates?limit=5", headers=headers)
        assert r1.status_code == 200
        etag = r1.headers.get("etag")
        assert etag
        assert r1.headers.get("cache-control") == "no-cache"

        r2 = client.get("/e2e-task/dates?limit=5", headers={**headers, "If-None-Match": etag})
        assert r2.status_code == 304
        assert r2.headers.get("etag") == etag
        assert r2.headers.get("cache-control") == "no-cache"

        r3 = client.get("/e2e-task/dates?limit=5&fresh=1", headers={**headers, "If-None-Match": etag})
        assert r3.status_code == 200
        assert r3.headers.get("cache-control") == "no-store"

        # Daily endpoint retains ETag + 304 with private, no-cache, must-revalidate
        d1 = client.get("/e2e-task/period-ei-matrix?anchor_date=2026-12-26", headers=headers)
        assert d1.status_code == 200
        d_etag = d1.headers.get("etag")
        assert d_etag
        assert d1.headers.get("cache-control") == "private, no-cache, must-revalidate"

        d2 = client.get(
            "/e2e-task/period-ei-matrix?anchor_date=2026-12-26",
            headers={**headers, "If-None-Match": d_etag},
        )
        assert d2.status_code == 304
        assert d2.headers.get("etag") == d_etag
        assert d2.headers.get("cache-control") == "private, no-cache, must-revalidate"
    finally:
        reset_shared_supabase_store()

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
                {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Delayed more than 3 Business days", "task_count": 4},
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
    assert s1["daily_trend"][0]["delayed_3bd_count"] == 4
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


def test_source_dc_canonical_remapping_in_period_ei_and_agent_analytics():
    store = _make_store()
    # Hub DEL-HUB1 was remapped from raw source_dc "DEL" -> canonical "GRM"
    mapping = [
        {"dc_code": "DEL-HUB1", "source_dc": "GRM", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "GRM-UBL", "source_dc": "GRM", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
    ]
    at_rows = [
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "301",
            "agent_name": "Karan",
            "source_dc": "DEL",  # stale raw source_dc before remapping
            "dc": "DEL-HUB1",
            "forward_task": 2,
            "reverse_task": 1,
            "total_task": 3,
            "cat3_counts": json.dumps(
                {
                    "Incorrectly Marked Delivered": 1,
                    "Delayed more than 3 Business days": 2,
                }
            ),
        },
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "302",
            "agent_name": "Meera",
            "source_dc": "DEL",
            "dc": "DEL-HUB1",
            "forward_task": 1,
            "reverse_task": 0,
            "total_task": 1,
            "cat3_counts": "{not-valid-json",
        },
    ]
    seen_agent_params = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/dc_hierarchy"):
            return _make_resp([{"source_dc": "GRM", "region": "North", "city": "Gurgaon", "al": "AL1", "cl": "CL1"}])
        if url.endswith("/e2e_agent_tasks"):
            seen_agent_params.append(params or [])
            return _make_resp(at_rows)
        return _make_resp([])

    store._session.request = fake_request

    # 1. get_period_ei_matrix resolves source_dc=GRM -> dc=in.(DEL-HUB1,GRM-UBL)
    #    and safely parses JSON string cat3_counts (ignoring malformed JSON)
    pm = store.get_period_ei_matrix(anchor_date="2026-12-26", include_agents=True, source_dc="GRM")
    p_first = dict(seen_agent_params[-1])
    assert p_first.get("dc") == "in.(DEL-HUB1,GRM-UBL)"
    assert "source_dc" not in p_first
    assert pm["by_agent"]["301||Karan||DEL-HUB1"]["today"] == {
        "fwd": 2,
        "rev": 1,
        "total": 3,
        "imd_count": 1,
        "pndwh_count": 0,
        "delayed_3bd_count": 2,
    }
    assert pm["by_agent"]["302||Meera||DEL-HUB1"]["today"]["total"] == 1
    assert pm["by_agent"]["302||Meera||DEL-HUB1"]["today"]["imd_count"] == 0

    # Fallback to source_dc=eq.<src> when source_dc has no canonical children in dc_mapping
    store.get_period_ei_matrix(anchor_date="2026-12-26", include_agents=True, source_dc="UNMAPPED")
    p_fallback = dict(seen_agent_params[-1])
    assert p_fallback.get("source_dc") == "eq.UNMAPPED"
    assert "dc" not in p_fallback

    # 2. get_agent_analytics resolves source_dc=GRM -> dc=in.(DEL-HUB1,GRM-UBL)
    aa = store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        filters={"source_dc": "GRM"},
    )
    aa_params = dict(seen_agent_params[-1])
    assert aa_params.get("dc") == "in.(DEL-HUB1,GRM-UBL)"
    assert "source_dc" not in aa_params
    assert aa["summary"]["total_agents"] == 2
    assert aa["summary"]["total_tasks"] == 4


def test_warm_hot_snapshot_orders_cat3_newest_first():
    store = _make_store()
    cat_orders = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "status": "done"}])
        if url.endswith("/e2e_dexter_category_3"):
            cat_orders.append(dict(params or []).get("order"))
            return _make_resp([])
        return _make_resp([])

    store._session.request = fake_request
    store.warm_hot_snapshot(days=14, force=True)
    assert cat_orders == ["report_date.desc,dexter.asc,category_3.asc,id.desc"]


def test_warm_hot_snapshot_defaults_to_7_days_and_1d_prewarm():
    from config.settings import HOT_SNAPSHOT_DAYS

    assert HOT_SNAPSHOT_DAYS == 7

    store = _make_store()

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "status": "done"}])
        return _make_resp([])

    store._session.request = fake_request

    matrix_calls = []
    summary_calls = []
    orig_matrix = store.get_period_ei_matrix
    orig_summary = store.get_escalation_summary

    def spy_matrix(*args, **kwargs):
        matrix_calls.append(kwargs)
        return orig_matrix(*args, **kwargs)

    def spy_summary(*args, **kwargs):
        summary_calls.append(kwargs)
        return orig_summary(*args, **kwargs)

    store.get_period_ei_matrix = spy_matrix
    store.get_escalation_summary = spy_summary

    status = store.warm_hot_snapshot(force=True)
    assert status["snapshot_start_date"] == "2026-12-20"
    assert status["snapshot_end_date"] == "2026-12-26"
    assert matrix_calls == [{"anchor_date": "2026-12-26", "include_agents": False}]
    assert summary_calls == [
        {"start_date": "2026-12-26", "end_date": "2026-12-26", "compact": True}
    ]

    # Explicit days override is respected without clamping to 14
    override_status = store.warm_hot_snapshot(days=3, force=True)
    assert override_status["snapshot_start_date"] == "2026-12-24"
    assert override_status["snapshot_end_date"] == "2026-12-26"


def test_agent_analytics_lean_chunked_period_ei_and_ram_cache(monkeypatch):
    import requests
    from fastapi.testclient import TestClient
    from app import create_app
    from config.settings import REQUIRED_API_KEY
    from core.supabase_store import reset_shared_supabase_store

    store = _make_store()
    calls = {"at": 0, "dex": 0}
    seen_at_params = []

    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GRM", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
    ]
    # Anchor = 2026-12-26 (Saturday). Sun-Sat this_week = 2026-12-20..2026-12-26, yesterday = 2026-12-25.
    at_rows = [
        # Agent A (Ankit): 2026-12-26 (1+0=1), 2026-12-21 (4+2=6) -> range total=1, this_week=7
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "101",
            "agent_name": "Ankit",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 1,
            "reverse_task": 0,
            "total_task": 1,
            "cat3_counts": json.dumps({
                "Incorrectly Marked Delivered": 1,
                "Delayed more than 3 Business days": 2,
            }),
        },
        {
            "report_date": "2026-12-21",
            "casper_fhr_id": "101",
            "agent_name": "Ankit",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 4,
            "reverse_task": 2,
            "total_task": 6,
            "cat3_counts": {
                "Picked Up Not Delivered To WH": 1,
                "Delayed more than 3 Business days": 3,
            },
        },
        # Agent B (Bina): 2026-12-26 (3+2=5), 2026-12-25 (2+2=4) -> range total=5, this_week=9
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "102",
            "agent_name": "Bina",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 3,
            "reverse_task": 2,
            "total_task": 5,
            "cat3_counts": {
                "Incorrectly Marked Delivered": 2,
                "Picked Up Not Delivered To WH": 1,
            },
        },
        {
            "report_date": "2026-12-25",
            "casper_fhr_id": "102",
            "agent_name": "Bina",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 2,
            "reverse_task": 2,
            "total_task": 4,
            "cat3_counts": {
                "Incorrectly Marked Delivered": 1,
            },
        },
        # Agent C (Charu): 2026-12-26 (2+1=3) -> range total=3, this_week=3
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "103",
            "agent_name": "Charu",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 2,
            "reverse_task": 1,
            "total_task": 3,
            "cat3_counts": {
                "Delayed more than 3 Business days": 1,
            },
        },
        # Agent D (Dev): ONLY on 2026-12-25 (not in requested range 2026-12-26..2026-12-26)
        {
            "report_date": "2026-12-25",
            "casper_fhr_id": "104",
            "agent_name": "Dev",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 10,
            "reverse_task": 0,
            "total_task": 10,
            "cat3_counts": {"Incorrectly Marked Delivered": 10},
        },
    ]

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/dc_hierarchy"):
            return _make_resp([{"source_dc": "GRM", "region": "North", "city": "Gurgaon", "al": "AL1", "cl": "CL1"}])
        if url.endswith("/e2e_agent_tasks"):
            calls["at"] += 1
            seen_at_params.append(params or [])
            return _make_resp(at_rows)
        if url.endswith("/e2e_dexter_task_per_1k"):
            calls["dex"] += 1
            return _make_resp([])
        return _make_resp([])

    store._session.request = fake_request

    # Page 2 (offset=1, limit=1) sorted by this_week_total desc -> Bina(9), [Ankit(7)], Charu(3)
    res1 = store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        lean=True,
        include_period_ei=True,
        anchor_date="2026-12-26",
        offset=1,
        limit=1,
        sort_by="this_week_total",
        sort_dir="desc",
    )
    assert res1["success"] is True
    assert res1["total_count"] == 3
    assert res1["offset"] == 1
    assert res1["limit"] == 1
    assert res1["has_more"] is True
    assert res1["anchor_date"] == "2026-12-26"
    assert res1["period_meta"] == {
        "today": {"start": "2026-12-26", "end": "2026-12-26"},
        "yesterday": {"start": "2026-12-25", "end": "2026-12-25"},
        "this_week": {"start": "2026-12-20", "end": "2026-12-26"},
    }
    # Lean response omits heavy hierarchy collections and does not scan e2e_dexter_task_per_1k
    assert res1["by_region"] == []
    assert res1["by_cl"] == []
    assert res1["by_al"] == []
    assert res1["by_source_dc"] == []
    assert res1["by_dexter"] == []
    assert res1["by_category_3"] == []
    assert res1["periods"] == []
    assert res1["pan_india"] is None
    assert calls["dex"] == 0
    assert calls["at"] == 1
    # Single scan fetched widened window 2026-12-20..2026-12-26
    assert ("report_date", "gte.2026-12-20") in seen_at_params[0]
    assert ("report_date", "lte.2026-12-26") in seen_at_params[0]

    assert res1["summary"]["total_agents"] == 3
    assert res1["summary"]["total_tasks"] == 9
    assert res1["summary"]["imd_count"] == 3
    assert res1["summary"]["pndwh_count"] == 1
    assert res1["summary"]["delayed_3bd_count"] == 3

    assert len(res1["agents"]) == 1
    ag = res1["agents"][0]
    assert ag["agent_name"] == "Ankit"
    assert ag["total_task"] == 1
    assert ag["imd_count"] == 1
    assert ag["delayed_3bd_count"] == 2
    for omitted in ("cat3_counts", "periods", "ofd", "ofp", "fwd_task_per_1k", "rev_task_per_1k"):
        assert omitted not in ag
    assert ag["period_ei"] == {
        "today": {"ofd": 0, "ofp": 0, "fwd": 1, "rev": 0, "total": 1, "imd_count": 1, "pndwh_count": 0, "delayed_3bd_count": 2},
        "yesterday": {"ofd": 0, "ofp": 0, "fwd": 0, "rev": 0, "total": 0, "imd_count": 0, "pndwh_count": 0, "delayed_3bd_count": 0},
        "this_week": {"ofd": 0, "ofp": 0, "fwd": 5, "rev": 2, "total": 7, "imd_count": 1, "pndwh_count": 1, "delayed_3bd_count": 5},
    }

    # Re-sort and slice page from RAM cache -> MUST NOT hit Supabase again!
    res2 = store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        lean=True,
        include_period_ei=True,
        anchor_date="2026-12-26",
        offset=0,
        limit=2,
        sort_by="delayed_3bd_count",
        sort_dir="desc",
    )
    assert calls["at"] == 1
    assert [a["agent_name"] for a in res2["agents"]] == ["Ankit", "Charu"]
    assert res2["has_more"] is True

    # Verify sort_by=agent_name asc & last page has_more=False
    res3 = store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        lean=True,
        include_period_ei=True,
        anchor_date="2026-12-26",
        offset=2,
        limit=2,
        sort_by="agent_name",
        sort_dir="asc",
    )
    assert calls["at"] == 1
    assert [a["agent_name"] for a in res3["agents"]] == ["Charu"]
    assert res3["has_more"] is False

    # Verify FastAPI route wires all new query params cleanly
    reset_shared_supabase_store()
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(
        requests.Session,
        "request",
        lambda self, method, url, params=None, json=None, headers=None, timeout=30, **kw: fake_request(
            method, url, params=params, json=json, headers=headers, timeout=timeout
        ),
    )
    client = TestClient(create_app())
    try:
        resp = client.get(
            "/e2e-task/agent-analytics?start_date=2026-12-26&end_date=2026-12-26&lean=true&include_period_ei=true&anchor_date=2026-12-26&offset=0&limit=1&sort_by=this_week_total&sort_dir=desc",
            headers={"X-API-KEY": REQUIRED_API_KEY},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total_count"] == 3
        assert body["offset"] == 0
        assert body["limit"] == 1
        assert body["has_more"] is True
        assert body["agents"][0]["agent_name"] == "Bina"
        assert body["agents"][0]["period_ei"]["this_week"]["total"] == 9
    finally:
        reset_shared_supabase_store()

def test_build_top_agents_attaches_period_ei_and_fresh_preserves_code_maps():
    store = _make_store()
    mapping = [
        {"dc_code": "DEL-HUB1", "source_dc": "GRM", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "GRM-UBL", "source_dc": "GRM", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
    ]
    at_rows = [
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "501",
            "agent_name": "Ravi",
            "source_dc": "DEL",  # raw source_dc -> canonical GRM via DEL-HUB1
            "dc": "DEL-HUB1",
            "forward_task": 2,
            "reverse_task": 1,
            "total_task": 3,
            "cat3_counts": json.dumps({
                "Incorrectly Marked Delivered": 2,
                "Delayed more than 3 Business days": 1,
            }),
        },
        {
            "report_date": "2026-12-25",
            "casper_fhr_id": "501",
            "agent_name": "Ravi",
            "source_dc": "DEL",
            "dc": "DEL-HUB1",
            "forward_task": 1,
            "reverse_task": 2,
            "total_task": 3,
            "cat3_counts": {
                "Picked Up Not Delivered To WH": 2,
            },
        },
    ]
    seen_agent_params = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/dc_hierarchy"):
            return _make_resp([{"source_dc": "GRM", "region": "North", "city": "Gurgaon", "al": "AL1", "cl": "CL1"}])
        if url.endswith("/e2e_agent_tasks"):
            seen_agent_params.append(params or [])
            return _make_resp(at_rows)
        return _make_resp([])

    store._session.request = fake_request

    top = store._build_top_agents(
        start_date="2026-12-26",
        end_date="2026-12-26",
        dexter="DEL-HUB1",
        anchor_date="2026-12-26",
    )
    assert len(top) == 1
    assert top[0]["agent_name"] == "Ravi"
    assert top[0]["total_task"] == 3
    assert top[0]["imd_count"] == 2
    assert top[0]["delayed_3bd_count"] == 1
    assert top[0]["period_ei"] == {
        "today": {"ofd": 0, "ofp": 0, "fwd": 2, "rev": 1, "total": 3, "imd_count": 2, "pndwh_count": 0, "delayed_3bd_count": 1},
        "yesterday": {"ofd": 0, "ofp": 0, "fwd": 1, "rev": 2, "total": 3, "imd_count": 0, "pndwh_count": 2, "delayed_3bd_count": 0},
        "this_week": {"ofd": 0, "ofp": 0, "fwd": 3, "rev": 3, "total": 6, "imd_count": 2, "pndwh_count": 2, "delayed_3bd_count": 1},
    }

    # fresh=1 MUST preserve _get_dc_mapping_code_maps() canonical remapping (DEL -> GRM)
    # and parse JSON-string cat3_counts cleanly in get_agent_analytics.
    fresh_aa = store._with_fresh(
        True,
        store.get_agent_analytics,
        start_date="2026-12-26",
        end_date="2026-12-26",
        filters={"source_dc": "GRM"},
    )
    aa_params = dict(seen_agent_params[-1])
    assert aa_params.get("dc") == "in.(DEL-HUB1,GRM-UBL)"
    assert "source_dc" not in aa_params
    assert fresh_aa["summary"]["total_agents"] == 1
    assert fresh_aa["summary"]["imd_count"] == 2
    assert fresh_aa["summary"]["delayed_3bd_count"] == 1
    assert fresh_aa["agents"][0]["cat3_counts"]["Incorrectly Marked Delivered"] == 2
    assert store._get_dc_mapping_code_maps()[2].get("del-hub1") == "GRM"


def test_escalation_hub_weekly_chunked_search_and_ram_cache(monkeypatch):
    import requests
    from fastapi.testclient import TestClient
    from app import create_app
    from config.settings import REQUIRED_API_KEY
    from core.supabase_store import reset_shared_supabase_store

    store = _make_store()
    calls = {"dex": 0}
    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL_NORTH", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "DEL-HUB", "source_dc": "DEL", "mensa_al": "AL_NORTH", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "BLR-HSR", "source_dc": "BLR", "mensa_al": "AL_SOUTH", "mensa_cl": "CL2", "zone": "South"},
        {"dc_code": "MAA-OMR", "source_dc": "MAA", "mensa_al": "AL_SOUTH", "mensa_cl": "CL2", "zone": "South"},
    ]
    dex_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 1000, "forward_task": 5, "ofp": 500, "reverse_task": 2, "data_status": "OK"},
        {"report_date": "2026-12-26", "region": "North", "source_dc": "DEL", "dexter": "DEL-HUB", "ofd": 1000, "forward_task": 4, "ofp": 500, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-26", "region": "South", "source_dc": "BLR", "dexter": "BLR-HSR", "ofd": 1000, "forward_task": 1, "ofp": 500, "reverse_task": 4, "data_status": "OK"},
        {"report_date": "2026-12-26", "region": "South", "source_dc": "MAA", "dexter": "MAA-OMR", "ofd": 1000, "forward_task": 2, "ofp": 500, "reverse_task": 0, "data_status": "OK"},
    ]

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/e2e_dexter_task_per_1k"):
            calls["dex"] += 1
            return _make_resp(dex_rows)
        return _make_resp([])

    store._session.request = fake_request

    # Default limit=None returns all 4 rows for backwards compatibility
    full = store.get_escalation_hub_weekly(dimension="dexter", start_date="2026-12-26", end_date="2026-12-26")
    assert calls["dex"] == 1
    assert full["total_count"] == 4
    assert full["offset"] == 0
    assert full["limit"] is None
    assert full["has_more"] is False
    assert len(full["rows"]) == 4

    # Page 1 (limit=2, offset=0) reuses RAM cache
    p1 = store.get_escalation_hub_weekly(dimension="dexter", start_date="2026-12-26", end_date="2026-12-26", limit=2, offset=0)
    assert calls["dex"] == 1
    assert p1["total_count"] == 4
    assert p1["offset"] == 0
    assert p1["limit"] == 2
    assert p1["has_more"] is True
    assert len(p1["rows"]) == 2

    # Page 2 (limit=2, offset=2) reuses RAM cache
    p2 = store.get_escalation_hub_weekly(dimension="dexter", start_date="2026-12-26", end_date="2026-12-26", limit=2, offset=2)
    assert calls["dex"] == 1
    assert p2["total_count"] == 4
    assert p2["offset"] == 2
    assert p2["limit"] == 2
    assert p2["has_more"] is False
    assert len(p2["rows"]) == 2
    assert {r["entity"] for r in p1["rows"]} | {r["entity"] for r in p2["rows"]} == {
        "GRM-UBL",
        "DEL-HUB",
        "BLR-HSR",
        "MAA-OMR",
    }

    # Case-insensitive search across region/al/cl/source_dc/dexter/entity reuses RAM cache
    q_al = store.get_escalation_hub_weekly(
        dimension="dexter", start_date="2026-12-26", end_date="2026-12-26", q="al_south", limit=1, offset=0
    )
    assert calls["dex"] == 1
    assert q_al["total_count"] == 2
    assert q_al["has_more"] is True
    assert len(q_al["rows"]) == 1

    q_src = store.get_escalation_hub_weekly(
        dimension="dexter", start_date="2026-12-26", end_date="2026-12-26", q="gur"
    )
    assert calls["dex"] == 1
    assert [r["entity"] for r in q_src["rows"]] == ["GRM-UBL"]
    assert q_src["total_count"] == 1
    assert q_src["has_more"] is False

    # FastAPI route wires limit, offset, q
    reset_shared_supabase_store()
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(
        requests.Session,
        "request",
        lambda self, method, url, params=None, json=None, headers=None, timeout=30, **kw: fake_request(
            method, url, params=params, json=json, headers=headers, timeout=timeout
        ),
    )
    client = TestClient(create_app())
    try:
        resp = client.get(
            "/e2e-task/escalation-hub-weekly?dimension=dexter&start_date=2026-12-26&end_date=2026-12-26&limit=1&offset=1&q=north",
            headers={"X-API-KEY": REQUIRED_API_KEY},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total_count"] == 2
        assert body["offset"] == 1
        assert body["limit"] == 1
        assert body["has_more"] is False
        assert len(body["rows"]) == 1
    finally:
        reset_shared_supabase_store()

def test_category_3_detail_lean_top_agents_capped_50_with_period_ei(monkeypatch):
    import requests
    from fastapi.testclient import TestClient
    from app import create_app
    from config.settings import REQUIRED_API_KEY
    from core.supabase_store import reset_shared_supabase_store

    store = _make_store()
    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
    ]
    dex_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 2000, "forward_task": 65, "ofp": 500, "reverse_task": 0},
    ]
    cat_rows = [
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 65},
    ]
    # 60 unique agents in range + yesterday activity for Agent 001
    at_rows = [
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": f"A{i:03d}",
            "agent_name": f"Agent {i:03d}",
            "source_dc": "GUR",
            "dc": "GRM-UBL",
            "forward_task": 100 - i,
            "reverse_task": 0,
            "total_task": 100 - i,
            "cat3_counts": {"Incorrectly Marked Delivered": 100 - i},
        }
        for i in range(60)
    ]
    at_rows.append(
        {
            "report_date": "2026-12-25",
            "casper_fhr_id": "A000",
            "agent_name": "Agent 000",
            "source_dc": "GUR",
            "dc": "GRM-UBL",
            "forward_task": 3,
            "reverse_task": 1,
            "total_task": 4,
            "cat3_counts": {"Incorrectly Marked Delivered": 2},
        }
    )

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/dc_hierarchy"):
            return _make_resp([{"source_dc": "GUR", "region": "North", "city": "Gurgaon", "al": "AL1", "cl": "CL1"}])
        if url.endswith("/e2e_dexter_task_per_1k"):
            return _make_resp(dex_rows)
        if url.endswith("/e2e_dexter_category_3"):
            return _make_resp(cat_rows)
        if url.endswith("/e2e_agent_tasks"):
            return _make_resp(at_rows)
        return _make_resp([])

    store._session.request = fake_request

    orig_aa = store.get_agent_analytics
    aa_kwargs = []

    def spy_aa(*args, **kwargs):
        aa_kwargs.append(kwargs)
        return orig_aa(*args, **kwargs)

    store.get_agent_analytics = spy_aa

    res = store.get_category_3_detail(
        category_3="Incorrectly Marked Delivered",
        start_date="2026-12-26",
        end_date="2026-12-26",
        raw_limit=0,
        anchor_date="2026-12-26",
    )
    assert res["success"] is True
    assert len(aa_kwargs) == 1
    assert aa_kwargs[0]["lean"] is True
    assert aa_kwargs[0]["include_period_ei"] is True
    assert aa_kwargs[0]["limit"] == 50
    assert aa_kwargs[0]["offset"] == 0
    assert aa_kwargs[0]["anchor_date"] == "2026-12-26"
    assert aa_kwargs[0]["_preloaded_dex_rows"] is not None

    assert len(res["top_agents"]) == 50
    assert res["summary"]["agent_count"] == 60
    top0 = res["top_agents"][0]
    assert top0["casper_fhr_id"] == "A000"
    assert top0["period_ei"]["today"]["fwd"] == 100
    assert top0["period_ei"]["yesterday"]["total"] == 4
    assert top0["period_ei"]["this_week"]["imd_count"] == 102

    # Route wires optional anchor_date
    reset_shared_supabase_store()
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(
        requests.Session,
        "request",
        lambda self, method, url, params=None, json=None, headers=None, timeout=30, **kw: fake_request(
            method, url, params=params, json=json, headers=headers, timeout=timeout
        ),
    )
    client = TestClient(create_app())
    try:
        resp = client.get(
            "/e2e-task/category-3-detail?category_3=Incorrectly%20Marked%20Delivered&start_date=2026-12-26&end_date=2026-12-26&raw_limit=0&anchor_date=2026-12-26",
            headers={"X-API-KEY": REQUIRED_API_KEY},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert len(body["top_agents"]) == 50
        assert body["summary"]["agent_count"] == 60
        assert body["top_agents"][0]["period_ei"]["yesterday"]["total"] == 4
    finally:
        reset_shared_supabase_store()

def test_escalation_summary_compact_trims_zero_noise_and_keeps_required_fields(monkeypatch):
    import requests
    from fastapi.testclient import TestClient
    from app import create_app
    from config.settings import REQUIRED_API_KEY
    from core.supabase_store import reset_shared_supabase_store

    store = _make_store()
    calls = {"dex": 0}
    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "DEL-HUB", "source_dc": "DEL", "mensa_al": "AL2", "mensa_cl": "CL2", "zone": "North"},
    ]
    dex_rows = [
        {"report_date": "2026-12-26", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 300, "forward_task": 1, "ofp": 150, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-26", "region": "North", "city": "Delhi", "source_dc": "DEL", "dexter": "DEL-HUB", "ofd": 700, "forward_task": 0, "ofp": 300, "reverse_task": 0, "data_status": "OK"},
    ]
    cat_rows = [
        {"report_date": "2026-12-26", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 2},
    ]

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/e2e_dexter_task_per_1k"):
            calls["dex"] += 1
            return _make_resp(dex_rows)
        if url.endswith("/e2e_dexter_category_3"):
            return _make_resp(cat_rows)
        return _make_resp([])

    store._session.request = fake_request

    full = store.get_escalation_summary(start_date="2026-12-26", end_date="2026-12-26")
    assert calls["dex"] == 1
    assert "city" in full["by_dexter"][0]
    assert "pndwh_count" in full["by_dexter"][0]
    assert "imd_count" in full["by_dexter"][1]

    # compact=True reuses cached full payload without hitting Supabase again
    slim = store.get_escalation_summary(start_date="2026-12-26", end_date="2026-12-26", compact=True)
    assert calls["dex"] == 1
    assert len(slim["by_dexter"]) == 2

    required_fields = {
        "region", "cl", "al", "source_dc", "dexter", "data_status", "is_parent_dc",
        "ofd", "forward_task", "ofp", "reverse_task", "fwd_task_per_1k", "rev_task_per_1k",
        "total_tasks", "top_category_3",
    }
    by_dex = {r["dexter"]: r for r in slim["by_dexter"]}
    r_grm = by_dex["GRM-UBL"]
    r_del = by_dex["DEL-HUB"]

    assert required_fields.issubset(r_grm.keys())
    assert required_fields.issubset(r_del.keys())
    assert "city" not in r_grm
    assert "city" not in r_del
    assert r_grm["imd_count"] == 2
    assert r_grm["top_category_count"] == 2
    assert "pndwh_count" not in r_grm  # omitted when 0
    assert "imd_count" not in r_del  # omitted when 0
    assert "pndwh_count" not in r_del  # omitted when 0
    assert "top_category_count" not in r_del  # omitted when 0
    assert r_grm["fwd_task_per_1k"] == 3.33
    assert r_grm["rev_task_per_1k"] == 6.67

    # Full cached payload must NOT have been mutated
    assert "city" in full["by_dexter"][0]
    assert "pndwh_count" in full["by_dexter"][0]

    # FastAPI route wires compact query param
    reset_shared_supabase_store()
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(
        requests.Session,
        "request",
        lambda self, method, url, params=None, json=None, headers=None, timeout=30, **kw: fake_request(
            method, url, params=params, json=json, headers=headers, timeout=timeout
        ),
    )
    client = TestClient(create_app())
    try:
        resp = client.get(
            "/e2e-task/escalation-summary?start_date=2026-12-26&end_date=2026-12-26&compact=true",
            headers={"X-API-KEY": REQUIRED_API_KEY},
        )
        assert resp.status_code == 200
        body = resp.json()
        d_map = {r["dexter"]: r for r in body["by_dexter"]}
        assert "city" not in d_map["DEL-HUB"]
        assert "imd_count" not in d_map["DEL-HUB"]
        assert d_map["GRM-UBL"]["imd_count"] == 2
    finally:
        reset_shared_supabase_store()


def test_agent_period_ei_d1_ofd_ofp_scoped_no_double_count_no_ei():
    store = _make_store()
    mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GRM", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
    ]
    # Anchor = 2026-12-26 (Saturday). Sun-Sat this_week = 2026-12-20..2026-12-26, yesterday = 2026-12-25.
    at_rows = [
        # Agent 1 (101, Aman): TWO task rows on 2026-12-26 (must NOT double-count d1_agent_view!)
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 3,
            "reverse_task": 1,
            "total_task": 4,
            "cat3_counts": {"Incorrectly Marked Delivered": 2},
        },
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 2,
            "reverse_task": 1,
            "total_task": 3,
            "cat3_counts": {"Picked Up Not Delivered To WH": 1},
        },
        # Agent 2 (NA, Ramesh): NA casper_fhr_id matched by agent_name + dc
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "NA",
            "agent_name": "Ramesh",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 5,
            "reverse_task": 0,
            "total_task": 5,
            "cat3_counts": {"Incorrectly Marked Delivered": 3},
        },
        # Agent 3 (103, Excluded): lower task count, must NOT be queried when limit=2
        {
            "report_date": "2026-12-26",
            "casper_fhr_id": "103",
            "agent_name": "Excluded",
            "source_dc": "GRM",
            "dc": "GRM-UBL",
            "forward_task": 1,
            "reverse_task": 0,
            "total_task": 1,
            "cat3_counts": {"Incorrectly Marked Delivered": 1},
        },
    ]
    d1_rows = [
        # Duplicate row for Aman on 2026-12-26 must be deduped inside _load_d1_agent_ofd_ofp_maps
        {"report_date": "2026-12-26", "casper_fhr_id": "101", "agent_name": "Aman", "dc": "GRM-UBL", "ofd": 120, "ofp": 25},
        {"report_date": "2026-12-26", "casper_fhr_id": "101", "agent_name": "Aman", "dc": "GRM-UBL", "ofd": 120, "ofp": 25},
        # Aman delivered yesterday even with 0 escalation tasks -> included in yesterday & this_week
        {"report_date": "2026-12-25", "casper_fhr_id": "101", "agent_name": "Aman", "dc": "GRM-UBL", "ofd": 80, "ofp": 15},
        # Aman delivered earlier this week (Mon 2026-12-21)
        {"report_date": "2026-12-21", "casper_fhr_id": "101", "agent_name": "Aman", "dc": "GRM-UBL", "ofd": 200, "ofp": 40},
        # NA agent Ramesh matched by name+dc on today
        {"report_date": "2026-12-26", "casper_fhr_id": "NA", "agent_name": "Ramesh", "dc": "GRM-UBL", "ofd": 90, "ofp": 10},
        # Excluded agent 103
        {"report_date": "2026-12-26", "casper_fhr_id": "103", "agent_name": "Excluded", "dc": "GRM-UBL", "ofd": 999, "ofp": 999},
    ]
    d1_calls = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2026-12-26", "created_at": "2026-12-27T01:00:00Z", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/dc_hierarchy"):
            return _make_resp([{"source_dc": "GRM", "region": "North", "city": "Gurgaon", "al": "AL1", "cl": "CL1"}])
        if url.endswith("/e2e_agent_tasks"):
            return _make_resp(at_rows)
        if url.endswith("/d1_agent_view"):
            d1_calls.append(dict(params or []))
            return _make_resp(d1_rows)
        return _make_resp([])

    store._session.request = fake_request

    # 1. get_agent_analytics sliced to top 2 agents -> ONLY cid=101 and agent_name=Ramesh queried (NOT 103!)
    res = store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        lean=True,
        include_period_ei=True,
        anchor_date="2026-12-26",
        offset=0,
        limit=2,
        sort_by="total_task",
        sort_dir="desc",
    )
    assert [a["agent_name"] for a in res["agents"]] == ["Aman", "Ramesh"]
    assert len(d1_calls) == 2
    cid_queries = [p.get("casper_fhr_id") for p in d1_calls if "casper_fhr_id" in p]
    name_queries = [p.get("agent_name") for p in d1_calls if "agent_name" in p]
    assert cid_queries == ["in.(101)"]
    assert name_queries == ["in.(Ramesh)"]
    for p in d1_calls:
        assert p.get("report_date") in (None, "gte.2026-12-20", "lte.2026-12-26")

    aman = res["agents"][0]
    assert aman["period_ei"] == {
        "today": {"ofd": 120, "ofp": 25, "fwd": 5, "rev": 2, "total": 7, "imd_count": 2, "pndwh_count": 1, "delayed_3bd_count": 0},
        "yesterday": {"ofd": 80, "ofp": 15, "fwd": 0, "rev": 0, "total": 0, "imd_count": 0, "pndwh_count": 0, "delayed_3bd_count": 0},
        "this_week": {"ofd": 400, "ofp": 80, "fwd": 5, "rev": 2, "total": 7, "imd_count": 2, "pndwh_count": 1, "delayed_3bd_count": 0},
    }
    ramesh = res["agents"][1]
    assert ramesh["period_ei"]["today"]["ofd"] == 90
    assert ramesh["period_ei"]["today"]["ofp"] == 10
    assert ramesh["period_ei"]["yesterday"]["ofd"] == 0
    assert ramesh["period_ei"]["yesterday"]["ofp"] == 0
    assert ramesh["period_ei"]["this_week"]["ofd"] == 90
    assert ramesh["period_ei"]["this_week"]["ofp"] == 10

    # STRICT: No individual agent EI anywhere!
    for ag in res["agents"]:
        assert ag.get("fwd_task_per_1k") is None
        assert ag.get("rev_task_per_1k") is None
        for pk in ("today", "yesterday", "this_week"):
            cell = ag["period_ei"][pk]
            assert isinstance(cell["ofd"], int)
            assert isinstance(cell["ofp"], int)
            assert "fwd_ei" not in cell
            assert "rev_ei" not in cell

    # Repeat same page -> hits bounded RAM cache (no new d1_agent_view calls!)
    store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        lean=True,
        include_period_ei=True,
        anchor_date="2026-12-26",
        offset=0,
        limit=2,
        sort_by="total_task",
        sort_dir="desc",
    )
    assert len(d1_calls) == 2

    # Cached base_data["agents_all"] must NOT have been mutated in place
    base_hit = next(
        v[1] for k, v in store._analytics_cache.items() if k[0] == "get_agent_analytics_base"
    )
    for raw_ag in base_hit["agents_all"]:
        for pk in ("today", "yesterday", "this_week"):
            assert raw_ag["period_ei"][pk]["ofd"] == 0
            assert raw_ag["period_ei"][pk]["ofp"] == 0

    # 2. _build_top_agents also enriches ONLY the returned slice and never emits EI
    d1_calls.clear()
    store.clear_analytics_cache()
    top = store._build_top_agents(
        start_date="2026-12-26",
        end_date="2026-12-26",
        dexter="GRM-UBL",
        limit=1,
        anchor_date="2026-12-26",
    )
    assert len(top) == 1
    assert top[0]["agent_name"] == "Aman"
    assert len(d1_calls) == 1
    assert d1_calls[0].get("casper_fhr_id") == "in.(101)"
    assert top[0]["period_ei"]["today"]["ofd"] == 120
    assert top[0]["period_ei"]["yesterday"]["ofd"] == 80
    assert top[0]["period_ei"]["this_week"]["ofd"] == 400
    assert top[0]["period_ei"]["this_week"]["ofp"] == 80
    assert top[0]["fwd_task_per_1k"] is None
    assert top[0]["rev_task_per_1k"] is None
    for pk in ("today", "yesterday", "this_week"):
        assert "fwd_ei" not in top[0]["period_ei"][pk]
        assert "rev_ei" not in top[0]["period_ei"][pk]

    # 3. NA-only page must scope by agent_name=in.(...) — NEVER full-table scan!
    d1_calls.clear()
    store.clear_analytics_cache()
    na_only_res = store.get_agent_analytics(
        start_date="2026-12-26",
        end_date="2026-12-26",
        lean=True,
        include_period_ei=True,
        anchor_date="2026-12-26",
        filters={"q": "Ramesh"},
        offset=0,
        limit=10,
    )
    assert [a["agent_name"] for a in na_only_res["agents"]] == ["Ramesh"]
    assert len(d1_calls) == 1
    assert "casper_fhr_id" not in d1_calls[0]
    assert d1_calls[0].get("agent_name") == "in.(Ramesh)"
    assert na_only_res["agents"][0]["period_ei"]["today"]["ofd"] == 90
    assert na_only_res["agents"][0]["period_ei"]["today"]["ofp"] == 10

    # 4. warm_hot_snapshot must NOT touch d1_agent_view
    d1_calls.clear()
    store.warm_hot_snapshot(days=7, force=True)
    assert d1_calls == []


def test_period_ei_matrix_uses_id_tiebreaker_in_order_params():
    store = _make_store()
    seen_orders = {}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        table = url.rstrip("/").split("/")[-1]
        order_vals = [v for k, v in (params or []) if k == "order"]
        if order_vals:
            seen_orders.setdefault(table, []).extend(order_vals)
        if table == "e2e_ingest_runs":
            return _make_resp([{"report_date": "2026-12-31", "created_at": "2027-01-01T01:00:00Z", "status": "done"}])
        if table == "dc_mapping":
            return _make_resp([])
        return _make_resp([])

    store._session.request = fake_request
    res = store.get_period_ei_matrix(anchor_date="2026-12-31", include_agents=False)
    assert res["success"] is True
    assert seen_orders.get("e2e_dexter_task_per_1k"), "expected order param for e2e_dexter_task_per_1k"
    assert seen_orders.get("e2e_dexter_category_3"), "expected order param for e2e_dexter_category_3"
    for order_val in seen_orders["e2e_dexter_task_per_1k"]:
        assert order_val.endswith("id.asc"), f"missing id.asc tiebreaker: {order_val}"
    for order_val in seen_orders["e2e_dexter_category_3"]:
        assert order_val.endswith("id.asc"), f"missing id.asc tiebreaker: {order_val}"


def test_raw_search_agent_name_uses_case_insensitive_ilike_with_casper_id():
    store = _make_store()
    seen_params = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_raw_data"):
            seen_params.append(params or [])
        return _make_resp([])

    store._session.request = fake_request
    store._execute_raw_search(
        start_date="2026-12-27",
        end_date="2027-01-01",
        filters={"casper_fhr_id": "100001000000", "agent_name": "John_Doe"},
        limit=50,
    )
    assert len(seen_params) == 1
    p = seen_params[0]
    assert ("casper_fhr_id", "eq.100001000000") in p
    assert ("agent_name", "ilike.John\\_Doe") in p


def test_escalation_hub_daily_matrix_sun_sat_classifications_and_chips(monkeypatch):
    import requests
    from fastapi.testclient import TestClient
    from app import create_app
    from config.settings import REQUIRED_API_KEY
    from core.supabase_store import reset_shared_supabase_store

    store = _make_store()
    calls = {"dex": 0}
    mapping = [
        {"dc_code": "H-CHRON", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "H-NEW", "source_dc": "GUR", "mensa_al": "AL1", "mensa_cl": "CL1", "zone": "North"},
        {"dc_code": "H-REC", "source_dc": "BLR", "mensa_al": "AL2", "mensa_cl": "CL2", "zone": "South"},
        {"dc_code": "H-OK", "source_dc": "BLR", "mensa_al": "AL2", "mensa_cl": "CL2", "zone": "South"},
        {"dc_code": "H-LOWVOL", "source_dc": "MAA", "mensa_al": "AL3", "mensa_cl": "CL3", "zone": "South"},
    ]
    # Anchor = 2027-01-01 (Fri) -> Sun-Sat week 2026-12-27..2027-01-02
    # Ingested days: Sun 27, Mon 28, Wed 30, Fri 01 (Tue 29, Thu 31, Sat 02 have no data)
    dex_rows = [
        # H-CHRON: Sun 3.0 (B), Mon 4.0 (B), Fri 5.0 (B) -> chronic, worsening (+1.0), high_fwd
        {"report_date": "2026-12-27", "region": "North", "source_dc": "GUR", "dexter": "H-CHRON", "ofd": 1000, "forward_task": 3, "ofp": 500, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-28", "region": "North", "source_dc": "GUR", "dexter": "H-CHRON", "ofd": 1000, "forward_task": 4, "ofp": 500, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2027-01-01", "region": "North", "source_dc": "GUR", "dexter": "H-CHRON", "ofd": 1000, "forward_task": 5, "ofp": 500, "reverse_task": 1, "data_status": "OK"},
        # H-NEW: Mon 1.0 fwd / 6.0 rev (ok), Fri 3.0 fwd / 7.0 rev (B) -> new_breach, worsening (+2.0), total fwd EI = 2.0, total rev EI = 6.5 (high_rev)
        {"report_date": "2026-12-28", "region": "North", "source_dc": "GUR", "dexter": "H-NEW", "ofd": 1000, "forward_task": 1, "ofp": 1000, "reverse_task": 6, "data_status": "OK"},
        {"report_date": "2027-01-01", "region": "North", "source_dc": "GUR", "dexter": "H-NEW", "ofd": 1000, "forward_task": 3, "ofp": 1000, "reverse_task": 7, "data_status": "OK"},
        # H-REC: Sun 4.0 (B), Wed 1.0 (ok) -> recovered, improving (-3.0), total fwd EI = 2.5 (high_fwd)
        {"report_date": "2026-12-27", "region": "South", "source_dc": "BLR", "dexter": "H-REC", "ofd": 1000, "forward_task": 4, "ofp": 500, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-30", "region": "South", "source_dc": "BLR", "dexter": "H-REC", "ofd": 1000, "forward_task": 1, "ofp": 500, "reverse_task": 1, "data_status": "OK"},
        # H-OK: Mon 1.0 (ok), Fri 1.1 (ok) -> ok, stable (+0.1)
        {"report_date": "2026-12-28", "region": "South", "source_dc": "BLR", "dexter": "H-OK", "ofd": 1000, "forward_task": 1, "ofp": 2000, "reverse_task": 2, "data_status": "OK"},
        {"report_date": "2027-01-01", "region": "South", "source_dc": "BLR", "dexter": "H-OK", "ofd": 1000, "forward_task": 1, "ofp": 2000, "reverse_task": 2, "data_status": "OK"},
        # H-LOWVOL: single day Fri, low OFD (100), high fwd EI (10.0) -> new_breach, single_day
        {"report_date": "2027-01-01", "region": "South", "source_dc": "MAA", "dexter": "H-LOWVOL", "ofd": 100, "forward_task": 1, "ofp": 200, "reverse_task": 2, "data_status": "OK"},
        # Out-of-week row (previous Saturday 2026-12-26) should be ignored even if returned
        {"report_date": "2026-12-26", "region": "North", "source_dc": "GUR", "dexter": "H-OLD", "ofd": 5000, "forward_task": 50, "ofp": 5000, "reverse_task": 50, "data_status": "OK"},
    ]

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if url.endswith("/e2e_ingest_runs"):
            return _make_resp([{"report_date": "2027-01-01", "status": "done"}])
        if url.endswith("/dc_mapping"):
            return _make_resp(mapping)
        if url.endswith("/e2e_dexter_task_per_1k"):
            calls["dex"] += 1
            return _make_resp(dex_rows)
        return _make_resp([])

    store._session.request = fake_request

    # Default anchor_date falls back to list_ingested_dates()[0]
    res = store.get_escalation_hub_weekly(dimension="dexter")
    assert res["success"] is True
    assert res["mode"] == "daily"
    assert res["anchor_date"] == "2027-01-01"
    assert res["start_date"] == "2026-12-27"
    assert res["end_date"] == "2027-01-01"
    assert res["weeks"] == []
    assert calls["dex"] == 1

    # 7 ordered Sun..Sat days with exact metadata & has_data
    assert len(res["days"]) == 7
    assert [d["date"] for d in res["days"]] == [
        "2026-12-27",
        "2026-12-28",
        "2026-12-29",
        "2026-12-30",
        "2026-12-31",
        "2027-01-01",
        "2027-01-02",
    ]
    assert [d["day_name"] for d in res["days"]] == ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"]
    assert [d["short_label"] for d in res["days"]] == [
        "Sun 27",
        "Mon 28",
        "Tue 29",
        "Wed 30",
        "Thu 31",
        "Fri 01",
        "Sat 02",
    ]
    assert [d["has_data"] for d in res["days"]] == [True, True, False, True, False, True, False]

    # Out-of-week row excluded
    by_hub = {r["entity"]: r for r in res["rows"]}
    assert "H-OLD" not in by_hub

    assert by_hub["H-CHRON"]["breach_status"] == "chronic"
    assert by_hub["H-CHRON"]["breach_days"] == 3
    assert by_hub["H-CHRON"]["active_days"] == 3
    assert by_hub["H-CHRON"]["trend_dir"] == "worsening"
    assert by_hub["H-CHRON"]["wow_fwd_delta"] == 1.0
    assert by_hub["H-CHRON"]["days"]["2027-01-01"]["fwd_task_per_1k"] == 5.0
    assert by_hub["H-CHRON"]["days"]["2027-01-01"]["fwd_breach"] is True

    assert by_hub["H-NEW"]["breach_status"] == "new_breach"
    assert by_hub["H-NEW"]["breach_days"] == 1
    assert by_hub["H-NEW"]["trend_dir"] == "worsening"
    assert by_hub["H-NEW"]["wow_fwd_delta"] == 2.0
    assert by_hub["H-NEW"]["total_rev_ei"] == 6.5

    assert by_hub["H-REC"]["breach_status"] == "recovered"
    assert by_hub["H-REC"]["breach_days"] == 1
    assert by_hub["H-REC"]["trend_dir"] == "improving"
    assert by_hub["H-REC"]["wow_fwd_delta"] == -3.0

    assert by_hub["H-OK"]["breach_status"] == "ok"
    assert by_hub["H-OK"]["breach_days"] == 0
    assert by_hub["H-OK"]["trend_dir"] == "stable"

    assert by_hub["H-LOWVOL"]["breach_status"] == "new_breach"
    assert by_hub["H-LOWVOL"]["active_days"] == 1
    assert by_hub["H-LOWVOL"]["trend_dir"] == "single_day"

    # Exact chip_counts across all 5 hubs
    assert res["summary"]["chip_counts"] == {
        "all": 5,
        "chronic": 1,
        "new_breach": 2,
        "recovered": 1,
        "worsening": 2,
        "high_fwd": 3,  # H-CHRON (4.0), H-REC (2.5), H-LOWVOL (10.0)
        "high_rev": 2,  # H-NEW (8.0), H-LOWVOL (10.0)
    }

    # min_vol + vol_metric="fwd_ei" excludes H-LOWVOL (total_ofd=100) BEFORE chip_counts,
    # and breach_status="worsening" filters rows AFTER chip_counts (all cached!)
    filt_fwd = store.get_escalation_hub_weekly(
        dimension="dexter",
        anchor_date="2027-01-01",
        min_vol=500,
        vol_metric="fwd_ei",
        breach_status="worsening",
    )
    assert calls["dex"] == 1
    assert [r["entity"] for r in filt_fwd["rows"]] == ["H-CHRON", "H-NEW"]
    assert filt_fwd["total_count"] == 2
    assert filt_fwd["summary"]["chip_counts"] == {
        "all": 4,
        "chronic": 1,
        "new_breach": 1,
        "recovered": 1,
        "worsening": 2,
        "high_fwd": 2,
        "high_rev": 1,
    }

    # vol_metric="rev_ei" uses total_ofp (only H-OK has 4000 >= 3000)
    filt_rev = store.get_escalation_hub_weekly(
        dimension="dexter",
        anchor_date="2027-01-01",
        min_vol=3000,
        vol_metric="rev_ei",
    )
    assert calls["dex"] == 1
    assert [r["entity"] for r in filt_rev["rows"]] == ["H-OK"]
    assert filt_rev["summary"]["chip_counts"]["all"] == 1

    # vol_metric="max" uses max(total_ofd, total_ofp)
    filt_max = store.get_escalation_hub_weekly(
        dimension="dexter",
        anchor_date="2027-01-01",
        min_vol=2500,
        vol_metric="max",
    )
    assert calls["dex"] == 1
    assert {r["entity"] for r in filt_max["rows"]} == {"H-CHRON", "H-OK"}

    # Route wires new query params and validates breach_status / mode
    reset_shared_supabase_store()
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(
        requests.Session,
        "request",
        lambda self, method, url, params=None, json=None, headers=None, timeout=30, **kw: fake_request(
            method, url, params=params, json=json, headers=headers, timeout=timeout
        ),
    )
    client = TestClient(create_app())
    headers = {"X-API-KEY": REQUIRED_API_KEY}
    try:
        r_bad_status = client.get(
            "/e2e-task/escalation-hub-weekly?breach_status=bogus", headers=headers
        )
        assert r_bad_status.status_code == 400

        r_bad_mode = client.get(
            "/e2e-task/escalation-hub-weekly?mode=yearly", headers=headers
        )
        assert r_bad_mode.status_code == 400

        r_ok = client.get(
            "/e2e-task/escalation-hub-weekly?dimension=dexter&anchor_date=2027-01-01&min_vol=500&vol_metric=fwd_ei&breach_status=recovered",
            headers=headers,
        )
        assert r_ok.status_code == 200
        body = r_ok.json()
        assert body["mode"] == "daily"
        assert len(body["days"]) == 7
        assert [r["entity"] for r in body["rows"]] == ["H-REC"]
        assert body["summary"]["chip_counts"]["recovered"] == 1
        assert body["summary"]["chip_counts"]["all"] == 4
    finally:
        reset_shared_supabase_store()



