import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytest
import requests
from fastapi.testclient import TestClient

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from app import create_app
from config.settings import CACHE_DIR, REQUIRED_API_KEY
from core.supabase_store import SupabaseStore
from generators import compute_l4d_dashboard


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


def test_compute_l4d_dashboard_uses_15d_agent_cache_without_rpc(tmp_path, monkeypatch):
    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    seen: List[Tuple[str, str]] = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        seen.append((method, url))
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(
                200,
                [
                    {
                        "dc_code": "GRM-BDS",
                        "source_dc": "GUR",
                        "mensa_al": "AL_N",
                        "mensa_cl": "CL_N",
                        "zone": "North",
                    }
                ],
            )
        if method == "GET" and url.endswith("/rest/v1/l4d_agent_cache"):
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
                        "latest_d1_date": "2026-12-17",
                        "window_days": 15,
                    }
                ],
            )
        if method == "GET" and url.endswith("/rest/v1/fake_activations_audit"):
            return _FakeResponse(200, [])
        raise AssertionError(f"Unexpected Supabase call: {method} {url}")

    monkeypatch.setattr(store._session, "request", fake_request)

    res = compute_l4d_dashboard(
        same_day_rows=[],
        same_day_report={"dateStr": "2026-12-18"},
        session_id="cachehit01",
        store=store,
        cache_dir=tmp_path,
    )
    assert res["success"] is True
    assert res["globalStats"]["totalAgents"] == 1
    assert not any("rpc/get_l4d_baseline" in u or "d1_agent_view" in u for _, u in seen)


def test_section_b_routes_auth_unconfigured_session_404_and_happy_paths(monkeypatch):
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    try:
        # 1. Auth checks (403 without key and with invalid key)
        get_routes = [
            "/e2e-task/filters",
            "/e2e-task/escalation-summary",
            "/l4d/mapping",
            "/l4d/fake-audit",
            "/l4d/session/missing_sess/agents",
            "/l4d/session/missing_sess/fake-agents",
            "/l4d/session/missing_sess/export",
        ]
        post_routes = [
            ("/e2e-task/gsheet-url", {"report_date": "2026-12-16", "gsheet_url": "https://example.com"}),
            ("/l4d/mapping/sync", {"rows": [], "replace_all": True}),
            ("/l4d/fake-audit", {"snapshot_date": "2026-12-17", "agents": []}),
            ("/l4d/cache/refresh", None),
            ("/l4d/dashboard/compute", {"days": 15}),
        ]

        for ep in get_routes:
            assert client.get(ep).status_code == 403, ep
            assert client.get(ep, headers={"X-API-KEY": "bad"}).status_code == 403, ep
        for ep, body in post_routes:
            assert client.post(ep, json=body).status_code == 403, ep
            assert client.post(ep, headers={"X-API-KEY": "bad"}, json=body).status_code == 403, ep

        # 2. Unconfigured Supabase -> 503 on all Supabase-backed routes
        monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "")
        monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "")
        for ep in get_routes[:4]:
            assert client.get(ep, headers=headers).status_code == 503, ep
        for ep, body in post_routes:
            assert client.post(ep, headers=headers, json=body).status_code == 503, ep

        # 3. Expired / missing session -> 404
        for ep in get_routes[4:]:
            r_miss = client.get(ep, headers=headers)
            assert r_miss.status_code == 404, ep

        # 4. Configured Supabase -> 200 happy paths
        monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
        monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")

        state: Dict[str, Any] = {
            "calls": [],
            "mapping": [
                {
                    "dc_code": "GRM-BDS",
                    "source_dc": "GUR",
                    "mensa_al": "AL_N",
                    "mensa_cl": "CL_N",
                    "zone": "North",
                }
            ],
            "cache": [
                {
                    "casper_id": "1001",
                    "agent_name": "Rahul",
                    "source_dc": "GUR",
                    "mini_dc": "GRM-BDS",
                    "last_active_date": "2026-12-17",
                    "prev_active_date": "2026-12-16",
                    "active_dates_csv": "2026-12-17,2026-12-16",
                    "latest_d1_date": "2026-12-17",
                    "window_days": 15,
                },
                {
                    "casper_id": "1002",
                    "agent_name": "Priya",
                    "source_dc": "GUR",
                    "mini_dc": "GRM-BDS",
                    "last_active_date": "2026-12-14",
                    "prev_active_date": "",
                    "active_dates_csv": "2026-12-14",
                    "latest_d1_date": "2026-12-17",
                    "window_days": 15,
                },
            ],
            "fake_audit": [],
        }

        def fake_session_request(self, method, url, params=None, json=None, headers=None, timeout=None):
            state["calls"].append((method, url, params, json))
            if method == "PATCH" and url.endswith("/rest/v1/e2e_ingest_runs"):
                return _FakeResponse(
                    200,
                    [{"report_date": "2026-12-16", "gsheet_url": json.get("gsheet_url")}],
                )
            if method == "GET" and url.endswith("/rest/v1/e2e_task_per_1k"):
                return _FakeResponse(
                    200,
                    [
                        {
                            "report_date": "2026-12-16",
                            "source_dc": "GUR",
                            "ofd": 1000,
                            "forward_task": 2,
                            "ofp": 200,
                            "reverse_task": 1,
                        }
                    ],
                )
            if method == "GET" and url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
                return _FakeResponse(
                    200,
                    [
                        {
                            "report_date": "2026-12-16",
                            "region": "North",
                            "city": "Gurgaon",
                            "al": "AL_N",
                            "cl": "CL_N",
                            "source_dc": "GUR",
                            "dexter": "GRM-BDS",
                            "ofd": 1000,
                            "forward_task": 2,
                            "ofp": 200,
                            "reverse_task": 1,
                            "data_status": "OK",
                        }
                    ],
                )
            if method == "GET" and url.endswith("/rest/v1/e2e_dexter_category_3"):
                return _FakeResponse(
                    200,
                    [
                        {
                            "report_date": "2026-12-16",
                            "region": "North",
                            "city": "Gurgaon",
                            "al": "AL_N",
                            "cl": "CL_N",
                            "source_dc": "GUR",
                            "dexter": "GRM-BDS",
                            "category_3": "FWD_Alpha",
                            "task_count": 2,
                        }
                    ],
                )
            if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
                p_dict = dict(params or [])
                if p_dict.get("select") == "dc_code":
                    return _FakeResponse(
                        200, [{"dc_code": r["dc_code"]} for r in state["mapping"]]
                    )
                return _FakeResponse(200, list(state["mapping"]))
            if method == "POST" and url.endswith("/rest/v1/dc_mapping"):
                state["mapping"] = list(json or [])
                return _FakeResponse(200, [], headers={"Content-Range": f"*/{len(json or [])}"})
            if method == "DELETE" and url.endswith("/rest/v1/dc_mapping"):
                return _FakeResponse(200, [], headers={"Content-Range": "*/0"})
            if method == "GET" and url.endswith("/rest/v1/fake_activations_audit"):
                p_dict = dict(params or [])
                if p_dict.get("select") == "snapshot_date":
                    if not state["fake_audit"]:
                        return _FakeResponse(200, [])
                    return _FakeResponse(
                        200, [{"snapshot_date": state["fake_audit"][0]["snapshot_date"]}]
                    )
                return _FakeResponse(200, list(state["fake_audit"]))
            if method == "DELETE" and url.endswith("/rest/v1/fake_activations_audit"):
                state["fake_audit"] = []
                return _FakeResponse(200, [], headers={"Content-Range": "*/0"})
            if method == "POST" and url.endswith("/rest/v1/fake_activations_audit"):
                state["fake_audit"] = list(json or [])
                return _FakeResponse(200, [], headers={"Content-Range": f"*/{len(json or [])}"})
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
            if method == "GET" and url.endswith("/rest/v1/l4d_agent_cache"):
                p_dict = dict(params or [])
                if p_dict.get("select") == "casper_id":
                    return _FakeResponse(
                        200, [{"casper_id": r["casper_id"]} for r in state["cache"]]
                    )
                return _FakeResponse(200, list(state["cache"]))
            if method == "POST" and url.endswith("/rest/v1/l4d_agent_cache"):
                state["cache"] = list(json or [])
                return _FakeResponse(200, [], headers={"Content-Range": f"*/{len(json or [])}"})
            if method == "DELETE" and url.endswith("/rest/v1/l4d_agent_cache"):
                return _FakeResponse(200, [], headers={"Content-Range": "*/0"})
            return _FakeResponse(200, [])

        monkeypatch.setattr(requests.Session, "request", fake_session_request)

        # POST /e2e-task/gsheet-url
        r_gs = client.post(
            "/e2e-task/gsheet-url",
            headers=headers,
            json={"report_date": "16-12-2026", "gsheet_url": "https://docs.google.com/spreadsheets/d/abc"},
        )
        assert r_gs.status_code == 200
        assert r_gs.json()["updated"] == 1
        assert client.post(
            "/e2e-task/gsheet-url",
            headers=headers,
            json={"report_date": "bad-date", "gsheet_url": "https://x"},
        ).status_code == 400

        # GET /e2e-task/filters
        r_flt = client.get("/e2e-task/filters?start_date=2026-12-16&end_date=2026-12-16", headers=headers)
        assert r_flt.status_code == 200
        assert r_flt.json()["success"] is True
        assert r_flt.json()["regions"] == ["North"]
        assert r_flt.json()["categories"] == ["FWD_Alpha"]

        # GET /e2e-task/escalation-summary
        r_sum = client.get(
            "/e2e-task/escalation-summary?start_date=2026-12-16&end_date=2026-12-16&region=North&al=AL_N&cl=CL_N&source_dc=GUR&dexter=GRM-BDS&data_status=OK",
            headers=headers,
        )
        assert r_sum.status_code == 200
        assert r_sum.json()["success"] is True
        assert r_sum.json()["summary"]["total_ofd"] == 1000

        # GET /l4d/mapping & POST /l4d/mapping/sync
        r_map = client.get("/l4d/mapping", headers=headers)
        assert r_map.status_code == 200
        map_body = r_map.json()
        assert map_body["count"] == 1
        assert map_body["rows"] == state["mapping"]
        assert map_body["mapping"] == [
            {
                "mensaAL": "AL_N",
                "mensaCL": "CL_N",
                "zone": "North",
                "sourceDC": "GUR",
                "miniDCs": ["GRM-BDS"],
            }
        ]

        r_sync = client.post(
            "/l4d/mapping/sync",
            headers=headers,
            json={
                "rows": [
                    {
                        "dc_code": "GRM-BDS",
                        "source_dc": "GUR",
                        "mensa_al": "AL_N",
                        "mensa_cl": "CL_N",
                        "zone": "North",
                    }
                ],
                "replace_all": True,
            },
        )
        assert r_sync.status_code == 200
        assert r_sync.json() == {"success": True, "upserted": 1, "deleted": 0}

        # POST /l4d/fake-audit & GET /l4d/fake-audit
        r_fa_post = client.post(
            "/l4d/fake-audit",
            headers=headers,
            json={
                "snapshot_date": "17-12-2026",
                "agents": [
                    {
                        "casper_id": "1003",
                        "agent_name": "Amit",
                        "source_dc": "GUR",
                        "mini_dc": "GRM-BDS",
                        "idle_days": 0,
                        "cat_code": "NEW",
                        "cat_label": "Fake Activation (New Joinee)",
                    }
                ],
                "saved_at": "2026-12-17 12:00:00",
            },
        )
        assert r_fa_post.status_code == 200
        assert r_fa_post.json() == {
            "success": True,
            "snapshot_date": "2026-12-17",
            "count": 1,
        }

        r_fa_get = client.get("/l4d/fake-audit?snapshot_date=2026-12-17", headers=headers)
        assert r_fa_get.status_code == 200
        assert r_fa_get.json()["count"] == 1
        assert r_fa_get.json()["rows"][0]["casper_id"] == "1003"

        # POST /l4d/cache/refresh
        r_ref = client.post("/l4d/cache/refresh?days=15", headers=headers)
        assert r_ref.status_code == 200
        assert r_ref.json()["success"] is True
        assert r_ref.json()["upserted"] == 2
        assert r_ref.json()["window_days"] == 15
        assert "rows" not in r_ref.json()

        # POST /l4d/dashboard/compute (uses l4d_agent_cache without RPC)
        state["calls"].clear()
        r_dash = client.post(
            "/l4d/dashboard/compute",
            headers=headers,
            json={
                "same_day_rows": [
                    {
                        "casperId": "1002",
                        "name": "Priya",
                        "sourceDC": "GUR",
                        "miniDC": "GRM-BDS",
                        "activityDate": "2026-12-17",
                    },
                    {
                        "casperId": "1003",
                        "name": "Amit",
                        "sourceDC": "GUR",
                        "miniDC": "GRM-BDS",
                        "activityDate": "2026-12-17",
                    },
                ],
                "same_day_meta": {
                    "dateStr": "2026-12-17",
                    "lastUpdatedOn": "2026-12-17 12:00:00",
                    "cronTime": "12:00",
                },
                "days": 15,
                "force_refresh": False,
            },
        )
        assert r_dash.status_code == 200
        dash_body = r_dash.json()
        assert dash_body["success"] is True
        assert dash_body["globalStats"]["totalAgents"] == 3
        assert not any("rpc/get_l4d_baseline" in u for _, u, _, _ in state["calls"])
        sid = dash_body["session_id"]
        assert (CACHE_DIR / f"L4D_SESSION_{sid}.json").is_file()

        # POST /l4d/dashboard/compute with force_refresh=True triggers RPC refresh
        state["calls"].clear()
        r_dash_force = client.post(
            "/l4d/dashboard/compute",
            headers=headers,
            json={"days": 15, "force_refresh": True},
        )
        assert r_dash_force.status_code == 200
        assert any("rpc/get_l4d_baseline" in u for _, u, _, _ in state["calls"])

        # Session drilldown routes (200 happy paths)
        r_agents = client.get(
            f"/l4d/session/{sid}/agents?scope=AL&value=AL_N&filter=ALL&page=1&page_size=2&search=rahul",
            headers=headers,
        )
        assert r_agents.status_code == 200
        assert r_agents.json()["total"] == 1
        assert r_agents.json()["rows"][0]["casperId"] == "1001"

        r_fake = client.get(
            f"/l4d/session/{sid}/fake-agents?category=NEW&page=1&page_size=10&search=amit",
            headers=headers,
        )
        assert r_fake.status_code == 200
        assert r_fake.json()["total"] == 1
        assert r_fake.json()["rows"][0]["casperId"] == "1003"

        r_exp = client.get(
            f"/l4d/session/{sid}/export?scope=DC&value=GUR&filter=L4D",
            headers=headers,
        )
        assert r_exp.status_code == 200
        assert r_exp.json()["total"] == 3

        # /clear-cache unlinks L4D_SESSION_*.json
        r_clear = client.post("/clear-cache", headers=headers)
        assert r_clear.status_code == 200
        assert list(CACHE_DIR.glob("L4D_SESSION_*.json")) == []
        assert client.get(f"/l4d/session/{sid}/agents", headers=headers).status_code == 404
    finally:
        client.post("/clear-cache", headers=headers)
