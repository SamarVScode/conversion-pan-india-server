import io
import requests
from fastapi.testclient import TestClient
from openpyxl import load_workbook

from app import create_app
from core.auth import REQUIRED_API_KEY
from core.supabase_store import SupabaseStore, reset_shared_supabase_store


class _FakeResp:
    def __init__(self, status_code, payload, headers=None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}
        self.ok = 200 <= status_code < 300
        self.text = ""

    def json(self):
        return self._payload


def _patch_store(monkeypatch):
    reset_shared_supabase_store()
    dc_mapping = [
        {"dc_code": "GRM-UBL", "source_dc": "GUR", "mensa_al": "Hargyan", "mensa_cl": "Mohit Yadav", "zone": "North"},
        {"dc_code": "BLR-1", "source_dc": "BLR", "mensa_al": "AL_S", "mensa_cl": "CL_S", "zone": "South"},
    ]
    dexter_rows = [
        {"report_date": "2026-12-10", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 500, "forward_task": 2, "ofp": 100, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-18", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "ofd": 674, "forward_task": 24, "ofp": 338, "reverse_task": 33, "data_status": "OK"},
        {"report_date": "2026-12-18", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-1", "ofd": 100, "forward_task": 1, "ofp": 50, "reverse_task": 0, "data_status": "OK"},
    ]
    cat3_rows = [
        {"report_date": "2026-12-18", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Incorrectly Marked Delivered", "task_count": 4},
        {"report_date": "2026-12-18", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "Disputing pick up attempt", "task_count": 1},
        {"report_date": "2026-12-18", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-UBL", "category_3": "SDA misbehaviour against children", "task_count": 1},
    ]
    raw_rows = [
        {"id": 1, "report_date": "2026-12-18", "final_tracking_no": "MYS1", "fwd_tracking_no": "MYS1", "rev_tracking_no": "", "agent_name": "Rahul Kumar", "casper_fhr_id": "1001", "leg_flag": "FORWARD", "category_3": "Incorrectly Marked Delivered", "status_status": "Open", "source_dc": "GUR", "dexter": "GRM-UBL", "region": "North", "city": "Gurgaon"},
        {"id": 2, "report_date": "2026-12-18", "final_tracking_no": "MYS2", "fwd_tracking_no": "", "rev_tracking_no": "MYS2", "agent_name": "NA", "casper_fhr_id": "NA", "leg_flag": "REVERSE", "category_3": "Disputing pick up attempt", "status_status": "Closed", "source_dc": "GUR", "dexter": "GRM-UBL", "region": "North", "city": "Gurgaon"},
        {"id": 3, "report_date": "2026-12-18", "final_tracking_no": "MYS3", "fwd_tracking_no": "MYS3", "rev_tracking_no": "", "agent_name": "Amit", "casper_fhr_id": "1002", "leg_flag": "DELAYED_DELIVERY", "category_3": "Promise date crossed Not Reached DC", "status_status": "Open", "source_dc": "GUR", "dexter": "GRM-UBL", "region": "North", "city": "Gurgaon"},
    ]

    agent_rows = [
        {"id": 1, "report_date": "2026-12-18", "casper_fhr_id": "1001", "agent_name": "Rahul Kumar", "source_dc": "GUR", "dc": "GRM-UBL", "forward_task": 2, "reverse_task": 1, "total_task": 3, "cat3_counts": {"Incorrectly Marked Delivered": 2, "Disputing pick up attempt": 1}},
    ]
    d1_agent_rows = [
        {"id": 1, "report_date": "2026-12-18", "casper_fhr_id": "1001", "agent_name": "Rahul Kumar", "source_dc": "GUR", "dc": "GRM-UBL", "ofd": 40, "ofp": 12},
    ]

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResp(200, list(dc_mapping))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
            return _FakeResp(200, list(dexter_rows))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_category_3"):
            return _FakeResp(200, list(cat3_rows))
        if method == "GET" and url.endswith("/rest/v1/e2e_agent_tasks"):
            return _FakeResp(200, list(agent_rows))
        if method == "GET" and url.endswith("/rest/v1/d1_agent_view"):
            return _FakeResp(200, list(d1_agent_rows))
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            resp_headers = {}
            if headers and "count=exact" in headers.get("Prefer", ""):
                resp_headers["Content-Range"] = f"0-{len(raw_rows)-1}/{len(raw_rows)}"
            return _FakeResp(200, list(raw_rows), headers=resp_headers)
        return _FakeResp(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_request)


def test_export_xlsx_all_views_auth_and_formulas(monkeypatch):
    _patch_store(monkeypatch)
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    # Auth & validation checks
    assert client.get("/e2e-task/export-xlsx").status_code == 403
    assert client.get("/e2e-task/export-xlsx?view=invalid", headers=headers).status_code == 400
    assert client.get("/e2e-task/export-xlsx?view=hub_detail", headers=headers).status_code == 400

    # hub_detail: exact verification format with live formulas & delayed isolation
    r_hub = client.get(
        "/e2e-task/export-xlsx?view=hub_detail&dexter=GRM-UBL&start_date=2026-12-18&end_date=2026-12-18",
        headers=headers,
    )
    assert r_hub.status_code == 200
    assert r_hub.content[:4] == b"PK\x03\x04"
    assert "GRM-UBL" in r_hub.headers.get("Content-Disposition", "")
    wb = load_workbook(io.BytesIO(r_hub.content), data_only=False)
    assert wb.sheetnames == ["Summary", "Daily_Trend", "Weekly_Trend", "Agent_Defaulters", "Tickets"]
    assert "Tickets_Delayed_Excluded" not in wb.sheetnames
    assert wb["Daily_Trend"].max_row >= 5
    assert wb["Weekly_Trend"].max_row >= 5
    assert wb["Tickets"].max_row == 4  # header + all 3 rows (FORWARD + REVERSE + DELAYED_DELIVERY)
    ticket_hdrs = [cell.value for cell in wb["Tickets"][1]]
    assert "Manager" not in ticket_hdrs
    assert "MRP (INR)" not in ticket_hdrs
    assert "Agent Name" in ticket_hdrs
    assert "Casper FHR ID" in ticket_hdrs
    agent_names_in_sheet = {wb["Tickets"].cell(r, ticket_hdrs.index("Agent Name") + 1).value for r in range(2, 5)}
    assert {"Rahul Kumar", "Amit"}.issubset(agent_names_in_sheet)
    casper_ids_in_sheet = {wb["Tickets"].cell(r, ticket_hdrs.index("Casper FHR ID") + 1).value for r in range(2, 5)}
    assert {"1001", "1002"}.issubset(casper_ids_in_sheet)
    ag_hdrs = next(
        ([c.value for c in wb["Agent_Defaulters"][r]] for r in range(1, 6) if "Agent Name" in [c.value for c in wb["Agent_Defaulters"][r]]),
        [],
    )
    assert "Source DC" in ag_hdrs
    assert "Dexter" in ag_hdrs
    assert "OFD" not in ag_hdrs
    assert "OFP" not in ag_hdrs
    assert "Fwd EI (/1k)" not in ag_hdrs
    assert "Rev EI (/1k)" not in ag_hdrs
    assert "IMD" in ag_hdrs
    assert "PNDWH" in ag_hdrs
    assert "Delayed >3BD" in ag_hdrs
    assert "Top Category 3" in ag_hdrs
    ws = wb["Summary"]
    formulas = [
        ws.cell(r, c).value
        for r in range(1, ws.max_row + 1)
        for c in range(1, ws.max_column + 1)
        if isinstance(ws.cell(r, c).value, str) and ws.cell(r, c).value.startswith("=")
    ]
    assert "CTS Cohort" not in ticket_hdrs
    assert any("COUNTIF(Tickets!" in f for f in formulas)
    assert all("Excluded" not in f for f in formulas)
    assert all("#REF!" not in f for f in formulas)

    # All other views build cleanly without error and NEVER contain Tickets_Delayed_Excluded
    expected_tabs = {
        "overview": "By_Hub_Dexter",
        "hierarchy": "By_CL",
        "al": "AL_Hubs",
        "al_detail": "Agent_Defaulters",
        "cl_detail": "Agent_Defaulters",
        "source_dc_detail": "Agent_Defaulters",
        "source_dc": "Source_DC_Summary",
        "hubs": "Hub_Ledger",
        "weekly": "Weekly_Matrix",
        "cat3": "All_Category_3",
        "audit": "Backlog_By_Cat3",
        "pivot": "Cross_Pivot_Matrix",
    }
    for v, must_tab in expected_tabs.items():
        extra = (
            "&al=Hargyan" if v in ("al", "al_detail")
            else ("&cl=Mohit%20Yadav" if v == "cl_detail" else ("&source_dc=GUR" if v in ("source_dc", "source_dc_detail") else ""))
        )
        r = client.get(
            f"/e2e-task/export-xlsx?view={v}&start_date=2026-12-10&end_date=2026-12-18{extra}",
            headers=headers,
        )
        assert r.status_code == 200, f"view={v} failed: {r.text}"
        wbi = load_workbook(io.BytesIO(r.content), data_only=False)
        assert "Summary" in wbi.sheetnames
        assert "Tickets_Delayed_Excluded" not in wbi.sheetnames, f"view={v} still has excluded tab!"
        assert must_tab in wbi.sheetnames, f"view={v} missing {must_tab}: {wbi.sheetnames}"
        if v in ("al_detail", "cl_detail", "source_dc_detail"):
            hdrs_i = next(
                ([c.value for c in wbi["Agent_Defaulters"][r]] for r in range(1, 6) if "Agent Name" in [c.value for c in wbi["Agent_Defaulters"][r]]),
                [],
            )
            for req_col in ("Agent Name", "Source DC", "Dexter", "Fwd Tasks", "Rev Tasks", "Total Tasks", "IMD", "PNDWH", "Delayed >3BD", "Top Category 3"):
                assert req_col in hdrs_i, f"view={v} Agent_Defaulters missing {req_col}: {hdrs_i}"
            assert "OFD" not in hdrs_i
            assert "OFP" not in hdrs_i
        if v == "cat3":
            # Verify Safety/Critical tagging
            cat_ws = wbi["All_Category_3"]
            severities = [cat_ws.cell(row, 4).value for row in range(2, cat_ws.max_row + 1)]
            assert "Safety / Critical" in severities
