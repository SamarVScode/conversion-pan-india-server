import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
import requests
from fastapi.testclient import TestClient

from app import create_app
from config.settings import REQUIRED_API_KEY
from core.supabase_store import (
    ACTION_CAPS,
    ActionCapExceededError,
    MissingTableError,
    SupabaseStore,
)


def _make_resp(payload, status=200):
    resp = MagicMock()
    resp.ok = status < 400
    resp.status_code = status
    resp.json.return_value = payload
    resp.text = json.dumps(payload) if payload is not None else ""
    resp.headers = {}
    return resp


def _make_store():
    return SupabaseStore(
        url="https://example.supabase.co",
        service_role_key="test-service-key",
        analytics_cache_ttl=3600.0,
    )


def test_action_caps_out_of_order_allowed_and_step_increment():
    store = _make_store()
    db_rows = []
    next_id = {"v": 1}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        assert url.endswith("/agent_actions")
        if method == "GET":
            p = dict(params or [])
            out = list(db_rows)
            if "casper_fhr_id" in p:
                val = p["casper_fhr_id"].removeprefix("eq.")
                out = [r for r in out if r["casper_fhr_id"] == val]
            if "agent_name" in p:
                val = p["agent_name"].removeprefix("eq.")
                out = [r for r in out if r["agent_name"] == val]
            if "dc" in p:
                val = p["dc"].removeprefix("eq.")
                out = [r for r in out if r["dc"] == val]
            out.sort(key=lambda r: (r["created_at"], r["id"]), reverse=True)
            return _make_resp(out)
        if method == "POST":
            rec = dict(json)
            rec["id"] = next_id["v"]
            rec["created_at"] = f"2026-12-27T10:0{next_id['v']}:00Z"
            next_id["v"] += 1
            db_rows.append(rec)
            return _make_resp([rec], status=201)
        return _make_resp([])

    store._session.request = fake_request
    # 2026-12-27 UTC 19:00 -> 2026-12-28 IST 00:30 (Sun 2026-12-27 .. Sat 2027-01-02)
    fixed_dt = datetime(2026, 12, 27, 19, 0, tzinfo=timezone.utc)

    base = {
        "casper_fhr_id": "101",
        "agent_name": "Aman",
        "source_dc": "GUR",
        "dc": "GRM-UBL",
        "remark": "test",
        "week_fwd_tasks": 3,
        "week_rev_tasks": 2,
        "week_imd_count": 1,
        "week_pndwh_count": 1,
        "week_delayed_3bd_count": 2,
    }

    # Out-of-order allowed: jump straight to written_warning (max 1)
    r_ww = store.create_agent_action({**base, "action_type": "written_warning"}, now_dt=fixed_dt)
    assert r_ww["success"] is True
    assert r_ww["action"]["action_step"] == 1
    assert r_ww["action"]["action_date"] == "2026-12-28"
    assert r_ww["action"]["week_label"] == "27 Dec \u2013 02 Jan"

    # Second written_warning exceeds cap (1)
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "written_warning"}, now_dt=fixed_dt)

    # trained max 1
    r_tr = store.create_agent_action({**base, "action_type": "trained"}, now_dt=fixed_dt)
    assert r_tr["action"]["action_step"] == 1
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "trained"}, now_dt=fixed_dt)

    # verbal_warning max 3 with incrementing action_step
    for expected_step in (1, 2, 3):
        rv = store.create_agent_action({**base, "action_type": "verbal_warning"}, now_dt=fixed_dt)
        assert rv["action"]["action_step"] == expected_step
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "verbal_warning"}, now_dt=fixed_dt)

    # termination max 1
    r_term = store.create_agent_action({**base, "action_type": "termination"}, now_dt=fixed_dt)
    assert r_term["action"]["action_step"] == 1
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "termination"}, now_dt=fixed_dt)

    # Timeline ordered newest first
    tl = store.get_agent_action_timeline("101", "Aman", dc="GRM-UBL")
    assert tl["count"] == sum(ACTION_CAPS.values())
    assert tl["counts_by_type"] == ACTION_CAPS
    assert tl["actions"][0]["action_type"] == "termination"
    assert tl["actions"][-1]["action_type"] == "written_warning"

    # Invalid action_type raises ValueError
    with pytest.raises(ValueError):
        store.create_agent_action({**base, "action_type": "bogus"}, now_dt=fixed_dt)


def test_summary_cache_invalidation_on_create():
    store = _make_store()
    db_rows = []
    gets = {"count": 0}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        if method == "GET":
            gets["count"] += 1
            return _make_resp(list(reversed(db_rows)))
        if method == "POST":
            rec = {**json, "id": len(db_rows) + 1, "created_at": f"2026-12-27T10:0{len(db_rows)+1}:00Z"}
            db_rows.append(rec)
            return _make_resp([rec], status=201)
        return _make_resp([])

    store._session.request = fake_request

    s1 = store.get_agent_actions_summary()
    assert s1["by_agent"] == {}
    assert gets["count"] == 1

    # Second read hits summary cache
    store.get_agent_actions_summary()
    assert gets["count"] == 1

    # Create invalidates summary cache
    store.create_agent_action({"casper_fhr_id": "202", "agent_name": "Priya", "dc": "BLR-HSR", "action_type": "trained"})
    s2 = store.get_agent_actions_summary()
    assert "202||Priya||BLR-HSR" in s2["by_agent"]
    assert s2["by_agent"]["202||Priya||BLR-HSR"]["count"] == 1
    assert s2["by_agent"]["202||Priya||BLR-HSR"]["latest"]["action_type"] == "trained"


def test_missing_table_handled_gracefully_and_route_status_codes(monkeypatch):
    store = _make_store()

    def fake_404(method, url, params=None, json=None, headers=None, timeout=30):
        return _make_resp({"code": "42P01", "message": 'relation "agent_actions" does not exist'}, status=404)

    store._session.request = fake_404
    assert store.get_agent_actions_summary() == {"success": True, "by_agent": {}, "table_missing": True}
    assert store.get_agent_action_timeline("101", "Aman")["actions"] == []
    with pytest.raises(MissingTableError):
        store.create_agent_action({"casper_fhr_id": "101", "agent_name": "Aman", "action_type": "trained"})

    # Route-level checks
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(requests.Session, "request", lambda self, *a, **kw: fake_404(*a, **kw))

    client = TestClient(create_app())
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    # Auth required
    assert client.get("/e2e-task/agent-actions/summary").status_code == 403
    assert client.get("/e2e-task/agent-actions?agent_name=Aman").status_code == 403
    assert client.post("/e2e-task/agent-actions", json={"agent_name": "Aman", "action_type": "trained"}).status_code == 403

    # Missing table -> graceful 200 on GET, 503 on POST
    r_sum = client.get("/e2e-task/agent-actions/summary", headers=headers)
    assert r_sum.status_code == 200
    assert r_sum.json()["by_agent"] == {}
    r_tl = client.get("/e2e-task/agent-actions?agent_name=Aman", headers=headers)
    assert r_tl.status_code == 200
    assert r_tl.json()["actions"] == []
    r_post = client.post(
        "/e2e-task/agent-actions",
        headers=headers,
        json={"casper_fhr_id": "101", "agent_name": "Aman", "action_type": "trained"},
    )
    assert r_post.status_code == 503
    assert "supabase_schema.sql" in r_post.json()["detail"]

    # Bad action_type -> 400
    r_bad = client.post(
        "/e2e-task/agent-actions",
        headers=headers,
        json={"casper_fhr_id": "101", "agent_name": "Aman", "action_type": "invalid"},
    )
    assert r_bad.status_code == 400
