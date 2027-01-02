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
    ACTION_CODE_TO_TYPE,
    ACTION_TYPE_TO_CODE,
    ActionCapExceededError,
    MissingTableError,
    SupabaseStore,
)


_EXPECTED_SLIM_COLS = {
    "casper_fhr_id",
    "fallback_name",
    "action_type",
    "action_step",
    "week_key",
    "action_date",
    "remark",
}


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


def test_action_code_mappings_and_key_helper():
    assert ACTION_TYPE_TO_CODE == {
        "trained": 1,
        "verbal_warning": 2,
        "written_warning": 3,
        "termination": 4,
    }
    assert ACTION_CODE_TO_TYPE == {
        1: "trained",
        2: "verbal_warning",
        3: "written_warning",
        4: "termination",
    }
    assert SupabaseStore._agent_action_key(" 101 ", "Aman") == "101"
    assert SupabaseStore._agent_action_key("NA", "  raju kumar ") == "NA||RAJU KUMAR"
    assert SupabaseStore._agent_action_key("", "Priya") == "NA||PRIYA"


def test_slim_writes_caps_previous_and_dynamic_timeline_join():
    store = _make_store()
    db_rows = []
    agent_task_rows = [
        # Week 2026-12-27 .. 2027-01-02
        {
            "report_date": "2026-12-28",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "forward_task": 4,
            "reverse_task": 1,
            "cat3_counts": {
                "Incorrectly Marked Delivered": 2,
                "Picked up not delivered to WH": 1,
                "Delayed more than 3 business days": 3,
            },
        },
        {
            "report_date": "2026-12-30",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "forward_task": 2,
            "reverse_task": 3,
            "cat3_counts": {
                "Incorrectly Marked Delivered": 1,
            },
        },
        # Different week (should not pollute 2026-12-27)
        {
            "report_date": "2026-12-20",
            "casper_fhr_id": "101",
            "agent_name": "Aman",
            "forward_task": 99,
            "reverse_task": 99,
            "cat3_counts": {"Incorrectly Marked Delivered": 99},
        },
    ]
    next_id = {"v": 1}
    posted_records = []
    last_task_params = {}
    last_action_get_params = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=30):
        p = dict(params or [])
        if url.endswith("/e2e_agent_tasks") and method == "GET":
            last_task_params.clear()
            last_task_params.update(p)
            # Simulate PostgREST date bounds
            out = list(agent_task_rows)
            for k, v in params or []:
                if k == "report_date" and v.startswith("gte."):
                    lo = v.removeprefix("gte.")
                    out = [r for r in out if r["report_date"] >= lo]
                elif k == "report_date" and v.startswith("lte."):
                    hi = v.removeprefix("lte.")
                    out = [r for r in out if r["report_date"] <= hi]
            if "casper_fhr_id" in p:
                val = p["casper_fhr_id"].removeprefix("eq.")
                out = [r for r in out if r["casper_fhr_id"] == val]
            return _make_resp(out)

        assert url.endswith("/agent_actions")
        if method == "GET":
            last_action_get_params.append(p)
            out = list(db_rows)
            if "casper_fhr_id" in p:
                val = p["casper_fhr_id"].removeprefix("eq.")
                out = [r for r in out if r["casper_fhr_id"] == val]
            if "fallback_name" in p:
                val = p["fallback_name"].removeprefix("eq.")
                out = [r for r in out if r.get("fallback_name") == val]
            out.sort(key=lambda r: (r["created_at"], r["id"]), reverse=True)
            return _make_resp(out)
        if method == "POST":
            posted_records.append(dict(json))
            assert set(json.keys()) == _EXPECTED_SLIM_COLS
            assert isinstance(json["action_type"], int)
            assert json["action_type"] in (1, 2, 3, 4)
            assert "rca" not in json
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
        "remark": "test remark",
        "rca": "should_be_ignored",
    }

    # Out-of-order allowed: jump straight to written_warning (code 3, max 1)
    r_ww = store.create_agent_action({**base, "action_type": "written_warning"}, now_dt=fixed_dt)
    assert r_ww["success"] is True
    assert posted_records[-1]["casper_fhr_id"] == "101"
    assert posted_records[-1]["fallback_name"] is None
    assert posted_records[-1]["action_type"] == 3
    assert posted_records[-1]["action_step"] == 1
    assert posted_records[-1]["week_key"] == "2026-12-27"
    assert posted_records[-1]["action_date"] == "2026-12-28"
    assert r_ww["action"]["action_type"] == "written_warning"
    assert r_ww["action"]["agent_name"] == ""
    assert r_ww["action"]["week_key"] == "2026-12-27"
    assert r_ww["action"]["week_label"] == "27 Dec \u2013 02 Jan"
    assert r_ww["summary"]["count"] == 1
    assert r_ww["summary"]["latest"]["action_type"] == "written_warning"
    assert r_ww["summary"]["previous"] is None

    # Second written_warning exceeds cap (1)
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "written_warning"}, now_dt=fixed_dt)

    # trained max 1 (code 1)
    r_tr = store.create_agent_action({**base, "action_type": "trained"}, now_dt=fixed_dt)
    assert posted_records[-1]["action_type"] == 1
    assert r_tr["action"]["action_step"] == 1
    assert r_tr["summary"]["count"] == 2
    assert r_tr["summary"]["latest"]["action_type"] == "trained"
    assert r_tr["summary"]["previous"]["action_type"] == "written_warning"
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "trained"}, now_dt=fixed_dt)

    # verbal_warning max 3 (code 2) with incrementing action_step
    for expected_step in (1, 2, 3):
        rv = store.create_agent_action({**base, "action_type": "verbal_warning"}, now_dt=fixed_dt)
        assert posted_records[-1]["action_type"] == 2
        assert rv["action"]["action_step"] == expected_step
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "verbal_warning"}, now_dt=fixed_dt)

    # termination max 1 (code 4)
    r_term = store.create_agent_action({**base, "action_type": "termination"}, now_dt=fixed_dt)
    assert posted_records[-1]["action_type"] == 4
    assert r_term["action"]["action_step"] == 1
    assert r_term["summary"]["latest"]["action_type"] == "termination"
    assert r_term["summary"]["previous"]["action_type"] == "verbal_warning"
    assert r_term["summary"]["previous"]["action_step"] == 3
    with pytest.raises(ActionCapExceededError):
        store.create_agent_action({**base, "action_type": "termination"}, now_dt=fixed_dt)

    # Insert an older action (>60d pruned week) to confirm graceful 0 weekly counts
    db_rows.append(
        {
            "id": 999,
            "casper_fhr_id": "101",
            "fallback_name": None,
            "action_type": 2,
            "action_step": 1,
            "week_key": "2026-09-06",
            "action_date": "2026-09-08",
            "remark": "old pruned week",
            "created_at": "2026-09-08T08:00:00Z",
        }
    )

    # Timeline ordered newest first with dynamic e2e_agent_tasks join
    tl = store.get_agent_action_timeline("101", dc="GRM-UBL")
    assert tl["count"] == sum(ACTION_CAPS.values()) + 1
    assert tl["actions"][0]["action_type"] == "termination"
    assert tl["actions"][0]["week_fwd_tasks"] == 6
    assert tl["actions"][0]["week_rev_tasks"] == 4
    assert tl["actions"][0]["week_imd_count"] == 3
    assert tl["actions"][0]["week_pndwh_count"] == 1
    assert tl["actions"][0]["week_delayed_3bd_count"] == 3
    # Old week (no e2e_agent_tasks rows) safely gets 0
    old_act = tl["actions"][-1]
    assert old_act["week_key"] == "2026-09-06"
    assert old_act["week_label"] == "06 Sep \u2013 12 Sep"
    assert old_act["week_fwd_tasks"] == 0
    assert old_act["week_rev_tasks"] == 0
    assert old_act["week_imd_count"] == 0
    assert old_act["week_pndwh_count"] == 0
    assert old_act["week_delayed_3bd_count"] == 0
    # Verify timeline did NOT filter agent_actions by dc
    assert "dc" not in last_action_get_params[-1]
    assert last_task_params.get("casper_fhr_id") == "eq.101"

    # NA casper populates fallback_name and queries by fallback_name
    r_na = store.create_agent_action(
        {"casper_fhr_id": "NA", "agent_name": "Raju", "action_type": "trained", "remark": "no id"},
        now_dt=fixed_dt,
    )
    assert posted_records[-1]["casper_fhr_id"] == "NA"
    assert posted_records[-1]["fallback_name"] == "Raju"
    assert r_na["action"]["agent_name"] == "Raju"
    tl_na = store.get_agent_action_timeline("NA", "Raju")
    assert tl_na["count"] == 1
    assert last_action_get_params[-1]["fallback_name"] == "eq.Raju"

    # Invalid action_type raises ValueError
    with pytest.raises(ValueError):
        store.create_agent_action({**base, "action_type": "bogus"}, now_dt=fixed_dt)

    # NA without agent_name raises ValueError
    with pytest.raises(ValueError):
        store.create_agent_action({"casper_fhr_id": "NA", "agent_name": "", "action_type": "trained"}, now_dt=fixed_dt)


def test_summary_cache_invalidation_and_previous_field():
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

    s1 = store.get_agent_actions_summary(source_dc="GUR")
    assert s1["by_agent"] == {}
    assert gets["count"] == 1

    # Second read hits summary cache even with different DC scope (slim table has no DC cols)
    store.get_agent_actions_summary(dexter="GRM-UBL")
    assert gets["count"] == 1

    # Create 2 actions for casper 202 (invalidates summary cache each time)
    store.create_agent_action({"casper_fhr_id": "202", "agent_name": "Priya", "action_type": "trained"})
    s2 = store.get_agent_actions_summary()
    assert "202" in s2["by_agent"]
    assert s2["by_agent"]["202"]["count"] == 1
    assert s2["by_agent"]["202"]["latest"]["action_type"] == "trained"
    assert s2["by_agent"]["202"]["previous"] is None

    store.create_agent_action({"casper_fhr_id": "202", "agent_name": "Priya", "action_type": "verbal_warning"})
    s3 = store.get_agent_actions_summary()
    assert s3["by_agent"]["202"]["count"] == 2
    assert s3["by_agent"]["202"]["latest"]["action_type"] == "verbal_warning"
    assert s3["by_agent"]["202"]["previous"]["action_type"] == "trained"


def test_missing_table_handled_gracefully_and_route_status_codes(monkeypatch):
    store = _make_store()

    def fake_404(method, url, params=None, json=None, headers=None, timeout=30):
        return _make_resp({"code": "42P01", "message": 'relation "agent_actions" does not exist'}, status=404)

    store._session.request = fake_404
    assert store.get_agent_actions_summary() == {"success": True, "by_agent": {}, "table_missing": True}
    assert store.get_agent_action_timeline("101")["actions"] == []
    with pytest.raises(MissingTableError):
        store.create_agent_action({"casper_fhr_id": "101", "action_type": "trained"})

    # Route-level checks
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://example.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "test-service-key")
    monkeypatch.setattr(requests.Session, "request", lambda self, *a, **kw: fake_404(*a, **kw))

    client = TestClient(create_app())
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    # Auth required
    assert client.get("/e2e-task/agent-actions/summary").status_code == 403
    assert client.get("/e2e-task/agent-actions?casper_fhr_id=101").status_code == 403
    assert client.post("/e2e-task/agent-actions", json={"casper_fhr_id": "101", "action_type": "trained"}).status_code == 403

    # Missing table -> graceful 200 on GET, 503 on POST
    r_sum = client.get("/e2e-task/agent-actions/summary", headers=headers)
    assert r_sum.status_code == 200
    assert r_sum.json()["by_agent"] == {}
    r_tl = client.get("/e2e-task/agent-actions?casper_fhr_id=101", headers=headers)
    assert r_tl.status_code == 200
    assert r_tl.json()["actions"] == []
    r_post = client.post(
        "/e2e-task/agent-actions",
        headers=headers,
        json={"casper_fhr_id": "101", "action_type": "trained"},
    )
    assert r_post.status_code == 503
    assert "supabase_schema.sql" in r_post.json()["detail"]

    # Bad action_type -> 400
    r_bad = client.post(
        "/e2e-task/agent-actions",
        headers=headers,
        json={"casper_fhr_id": "101", "action_type": "invalid"},
    )
    assert r_bad.status_code == 400
