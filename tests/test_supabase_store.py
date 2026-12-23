import io
import json
import re
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import openpyxl
import pandas as pd
import pytest
import requests
from fastapi.testclient import TestClient

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from app import create_app
from config import settings
from config.settings import REQUIRED_API_KEY
from core.supabase_store import SupabaseStore, normalize_iso_date
from generators.e2e_task_generator import (
    build_dexter_category_3,
    build_dexter_task_per_1k,
    generate_e2e_task_report,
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


def test_settings_and_schema_files():
    assert hasattr(settings, "SUPABASE_URL")
    assert hasattr(settings, "SUPABASE_SERVICE_ROLE_KEY")
    assert settings.MAX_QUEUED_JOBS == 5
    assert settings.RAW_RETENTION_DAYS == 10
    assert settings.SUMMARY_RETENTION_DAYS == 60
    assert settings.AGENT_RETENTION_DAYS == 30
    assert settings.SUPABASE_BATCH_SIZE == 1000

    render_text = (SERVER_ROOT / "render.yaml").read_text(encoding="utf-8")
    assert "MAX_QUEUED_JOBS" in render_text

    schema_path = SERVER_ROOT / "supabase_schema.sql"
    assert schema_path.exists()
    sql = schema_path.read_text(encoding="utf-8")
    for table in (
        "e2e_ingest_runs",
        "dc_hierarchy",
        "d1_dc_view",
        "d1_agent_view",
        "d1_dexter_view",
        "e2e_task_per_1k",
        "e2e_dexter_task_per_1k",
        "e2e_dexter_category_3",
        "e2e_raw_data",
        "e2e_agent_tasks",
        "dc_mapping",
        "fake_activations_audit",
        "l4d_agent_cache",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
        assert f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_dc_mapping_source_dc" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_fake_activations_audit_date_cat" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_l4d_agent_cache_source_dc" in sql
    assert "CREATE INDEX IF NOT EXISTS idx_l4d_agent_cache_last_active_date" in sql
    assert "CREATE OR REPLACE FUNCTION get_l4d_baseline(p_days INT DEFAULT 15)" in sql


def test_is_configured_and_normalize_iso_date():
    assert SupabaseStore(url="", service_role_key="").is_configured() is False
    assert SupabaseStore(url="https://x.supabase.co", service_role_key="").is_configured() is False
    assert SupabaseStore(url="", service_role_key="secret").is_configured() is False
    store = SupabaseStore(url="https://x.supabase.co/", service_role_key="secret")
    assert store.is_configured() is True
    assert store.url == "https://x.supabase.co"

    assert normalize_iso_date("16-12-2026") == "2026-12-16"
    assert normalize_iso_date("16-Dec-2026") == "2026-12-16"
    assert normalize_iso_date("2026-12-16") == "2026-12-16"
    assert normalize_iso_date("2026-12-16T10:30:00Z") == "2026-12-16"
    assert normalize_iso_date(pd.Timestamp("2026-12-16")) == "2026-12-16"
    assert normalize_iso_date(float("nan")) is None
    assert normalize_iso_date("") is None


def test_persist_all_tables_batching_dedup_unpivot_and_hierarchy(monkeypatch):
    calls: List[Tuple[str, str, Any, Any, Any]] = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        calls.append((method, url, params, json, headers))
        return _FakeResponse(status_code=200, json_data=[], headers={"Content-Range": "*/0"})

    store = SupabaseStore(
        url="https://demo.supabase.co",
        service_role_key="service-key",
        batch_size=2,
    )
    monkeypatch.setattr(store._session, "request", fake_request)

    # 1. dc_view (includes NaN -> None and float -> int)
    df_dc = pd.DataFrame(
        [
            {
                "Source_DC": "GUR",
                "L4D": 10.0,
                "#Stores": 2,
                "OFP": 200,
                "Picked-up": 180,
                "OFD": 500,
                "Success_Del": 460,
                "Productivity": 14,
                "OFD_COD": 250,
                "OFD_PP": 250,
                "cod_del_update": 230,
                "pp_del_update": 230,
                "Succ_pickup%": 0.9,
                "Succ_del%": 0.92,
                "COD_Succ_del%": 0.92,
                "PP_Succ_del%": float("nan"),
            }
        ]
    )
    assert store.persist_table("dc_view", df_dc, "16-12-2026") == 1
    assert calls[-1][3][0]["l4d"] == 10
    assert calls[-1][3][0]["productivity"] == "14"
    assert calls[-1][3][0]["pp_succ_del_pct"] is None
    assert calls[-1][2] == {"on_conflict": "report_date,source_dc"}

    # 2. agent_view (deduplicates by (casper_fhr_id, dc) and sums metrics)
    df_agent = pd.DataFrame(
        [
            {
                "Date": "16-12-2026",
                "CasperFHRID": 1001.0,
                "AgentName": "Rahul",
                "Source_DC": "GUR",
                "OFP": 10,
                "OFD": 20,
                "del_update": 18,
                "Picked-up": 9,
                "DC": "GRM-BDS",
                "REV %": 0.9,
                "FWD %": 0.9,
            },
            {
                "Date": "16-12-2026",
                "CasperFHRID": "1001",
                "AgentName": "Rahul",
                "Source_DC": "GUR",
                "OFP": 10,
                "OFD": 20,
                "del_update": 16,
                "Picked-up": 7,
                "DC": "GRM-BDS",
                "REV %": 0.7,
                "FWD %": 0.8,
            },
            {
                "Date": "16-12-2026",
                "CasperFHRID": "FHR102",
                "AgentName": "Priya",
                "Source_DC": "BLR",
                "OFP": 10,
                "OFD": 10,
                "del_update": 9,
                "Picked-up": 8,
                "DC": None,
                "REV %": 0.8,
                "FWD %": 0.9,
            },
        ]
    )
    assert store.persist_table("agent_view", df_agent, "2026-12-16") == 2
    agent_payload = calls[-1][3]
    by_id = {(r["casper_fhr_id"], r["dc"]): r for r in agent_payload}
    assert by_id[("1001", "GRM-BDS")]["ofp"] == 20
    assert by_id[("1001", "GRM-BDS")]["picked_up"] == 16
    assert by_id[("1001", "GRM-BDS")]["rev_pct"] == 0.8
    assert by_id[("1001", "GRM-BDS")]["fwd_pct"] == 0.85
    assert by_id[("FHR102", "")]["dc"] == ""

    # 3. dexter_view
    df_dexter = pd.DataFrame(
        [{"Source_DC": "GUR", "DC": "GRM-BDS", "L4D": 5, "#Stores": 1, "OFP": 50, "Picked-up": 45, "OFD": 100, "Success_Del": 92, "Productivity": 12.5}]
    )
    assert store.persist_table("dexter_view", df_dexter, "16-12-2026") == 1

    # 4. task_per_1k
    df_1k = pd.DataFrame(
        [{"Date": "16-12-2026", "Source_DC": "GUR", "OFD": 1000, "Forward_Task": 3, "Fwd_Task_per_1k": 3.0, "OFP": 200, "Reverse_Task": 1, "Rev_Task_per_1k": 5.0}]
    )
    assert store.persist_table("task_per_1k", df_1k, "16-12-2026") == 1

    # 5. dexter_task_per_1k (12-col table, no AL/CL)
    df_dex_1k = pd.DataFrame(
        [{"Date": "16-12-2026", "Region": "North", "City": "Gurgaon", "Source_DC": "GUR", "Dexter": "GRM-BDS", "OFD": 500, "Forward_Task": 2, "Fwd_Task_per_1k": 4.0, "OFP": 200, "Reverse_Task": 1, "Rev_Task_per_1k": 5.0, "Data_Status": "OK"}]
    )
    assert store.persist_table("dexter_task_per_1k", df_dex_1k, "16-12-2026") == 1
    assert "al" not in calls[-1][3][0]
    assert "cl" not in calls[-1][3][0]

    # 6. dexter_category_3 -> unpivoted to non-zero long rows (no AL/CL)
    df_cat3 = pd.DataFrame(
        [
            {
                "Date": "16-12-2026",
                "Region": "North",
                "City": "Gurgaon",
                "Source_DC": "GUR",
                "Dexter": "GRM-BDS",
                "FWD_Alpha": 2,
                "FWD_Beta": 0,
                "REV_Zeta": 1,
                "Grand Total": 3,
            }
        ]
    )
    assert store.persist_table("dexter_category_3", df_cat3, "16-12-2026") == 2
    cat3_rows = calls[-1][3]
    assert "al" not in cat3_rows[0]
    assert "cl" not in cat3_rows[0]
    assert {(r["category_3"], r["task_count"]) for r in cat3_rows} == {
        ("FWD_Alpha", 2),
        ("REV_Zeta", 1),
    }

    # 7. raw_data -> deletes prior rows for date, chunks inserts by batch_size=2, upserts dc_hierarchy
    calls.clear()
    df_raw = pd.DataFrame(
        [
            {"category_3": "FWD_Alpha", "t_created_date": "2026-12-16", "leg_flag": "FORWARD", "Source_DC": "GUR", "Region": "North", "City": "Gurgaon", "GM": "GM1", "AL": "AL_N", "CL": "CL_N", "Cluster": "C1", "item_mrp_value": 499.0, "Final_Tracking_No": "TRK1", "Dexter": "GRM-BDS"},
            {"category_3": "REV_Zeta", "t_created_date": "2026-12-16", "leg_flag": "REVERSE", "Source_DC": "GUR", "Region": "North", "City": "Gurgaon", "GM": "GM1", "AL": "AL_N", "CL": "CL_N", "Cluster": "C1", "item_mrp_value": float("nan"), "Final_Tracking_No": "TRK2", "Dexter": "GRM-BDS"},
            {"category_3": "FWD_Beta", "t_created_date": "2026-12-16", "leg_flag": "FORWARD", "Source_DC": "BLR", "Region": "South", "City": "Bangalore", "GM": "GM2", "AL": "AL_S", "CL": "CL_S", "Cluster": "C2", "item_mrp_value": 199.5, "Final_Tracking_No": "TRK3", "Dexter": "BLR-DEX"},
        ]
    )
    assert store.persist_table("raw_data", df_raw, "16-12-2026") == 3
    assert calls[0][0] == "DELETE"
    assert calls[0][1].endswith("/rest/v1/e2e_raw_data")
    assert calls[1][0] == "POST" and len(calls[1][3]) == 2  # batch 1
    assert calls[2][0] == "POST" and len(calls[2][3]) == 1  # batch 2
    assert calls[3][0] == "POST" and calls[3][1].endswith("/rest/v1/dc_hierarchy")
    assert {r["source_dc"] for r in calls[3][3]} == {"GUR", "BLR"}


def test_ingest_run_prune_and_queries(monkeypatch):
    captured: List[Tuple[str, str, Any, Any]] = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        captured.append((method, url, params, json))
        if url.endswith("/rest/v1/e2e_ingest_runs") and method == "GET":
            return _FakeResponse(200, [{"report_date": "2026-12-16", "status": "done"}])
        if url.endswith("/rest/v1/e2e_raw_data") and method == "GET":
            return _FakeResponse(200, [{"id": 1, "final_tracking_no": "TRK001"}])
        return _FakeResponse(200, [], headers={"Content-Range": "*/3"})

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    monkeypatch.setattr(store._session, "request", fake_request)

    assert store.is_date_ingested("16-12-2026") is True
    runs = store.list_ingested_dates(limit=30)
    assert len(runs) == 1

    rec = store.record_ingest_run(
        "16-12-2026",
        {"dc_view": 10, "agent_view": 50, "raw_data": 500},
        gsheet_url="https://docs.google.com/spreadsheets/d/abc",
    )
    assert rec["dc_view_rows"] == 10
    assert rec["raw_data_rows"] == 500

    prune_res = store.prune_expired_data("2026-12-16")
    assert prune_res["cutoffs"] == {
        "raw": "2026-12-06",
        "agent": "2026-11-16",
        "summary": "2026-10-17",
    }
    delete_calls = [c for c in captured if c[0] == "DELETE"]
    assert len(delete_calls) == 10  # raw + agent + 6 summary (incl e2e_agent_tasks) + ingest_runs + fake_activations_audit
    audit_deletes = [c for c in delete_calls if c[1].endswith("/rest/v1/fake_activations_audit")]
    assert len(audit_deletes) == 1
    assert audit_deletes[0][2] == [("snapshot_date", "lt.2026-10-17")]
    assert prune_res["deleted"]["fake_activations_audit"] == 3

    raw_hits = store.query_raw_search(
        start_date="15-12-2026",
        end_date="16-12-2026",
        tracking_no="TRK001",
        filters={"source_dc": "GUR"},
        limit=50,
    )
    assert len(raw_hits) == 1
    raw_params = dict(captured[-1][2])
    assert "or" in raw_params
    assert raw_params["source_dc"] == "eq.GUR"


def test_l4d_baseline_rpc_and_fallback(monkeypatch):
    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    # Case 1: RPC succeeds
    def fake_rpc_ok(method, url, params=None, json=None, headers=None, timeout=None):
        assert url.endswith("/rest/v1/rpc/get_l4d_baseline")
        assert json == {"p_days": 15}
        return _FakeResponse(
            200,
            [
                {
                    "casper_id": "1001",
                    "agent_name": "Rahul",
                    "source_dc": "CAR",
                    "mini_dc": "CAR-KHR",
                    "last_active_date": "2026-12-16",
                    "prev_active_date": "2026-12-14",
                    "active_dates_csv": "2026-12-16,2026-12-14",
                }
            ],
        )

    monkeypatch.setattr(store._session, "request", fake_rpc_ok)
    res_rpc = store.get_l4d_baseline_from_db(days=15)
    assert res_rpc == {
        "success": True,
        "total_agents": 1,
        "dates_processed": ["2026-12-16", "2026-12-14"],
        "rows": [["1001", "Rahul", "CAR", "CAR-KHR", "2026-12-16", "2026-12-14", "2026-12-16,2026-12-14"]],
    }

    # Case 2: RPC fails -> PostgREST fallback
    def fake_rpc_fail_fallback(method, url, params=None, json=None, headers=None, timeout=None):
        if url.endswith("/rest/v1/rpc/get_l4d_baseline"):
            return _FakeResponse(404, {"message": "not found"}, text="not found")
        assert url.endswith("/rest/v1/d1_agent_view")
        return _FakeResponse(
            200,
            [
                {"report_date": "2026-12-16", "casper_fhr_id": "1001.0", "agent_name": "Rahul New", "source_dc": "car-khr", "dc": "car-khr"},
                {"report_date": "2026-12-15", "casper_fhr_id": "FHR200", "agent_name": "Priya", "source_dc": "BLR", "dc": "BLR"},
                {"report_date": "2026-12-14", "casper_fhr_id": "1001", "agent_name": "Rahul Old", "source_dc": "BLR", "dc": "BLR"},
                {"report_date": "2026-12-14", "casper_fhr_id": "N/A", "agent_name": "Invalid", "source_dc": "BLR", "dc": "BLR"},
                # 3rd distinct date already reached when days=2? No, here days=2 stops at 2026-12-14!
            ],
        )

    monkeypatch.setattr(store._session, "request", fake_rpc_fail_fallback)
    res_fb = store.get_l4d_baseline_from_db(days=2)
    assert res_fb["dates_processed"] == ["2026-12-16", "2026-12-15"]
    assert res_fb["rows"] == [
        ["1001", "Rahul New", "CAR", "CAR-KHR", "2026-12-16", "", "2026-12-16"],
        ["FHR200", "Priya", "BLR", "BLR", "2026-12-15", "", "2026-12-15"],
    ]


def test_recover_date_payload_accepts_2d_gsheet_and_dicts(monkeypatch):
    posted: List[Tuple[str, Any]] = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        posted.append((url, json))
        return _FakeResponse(200, [], headers={"Content-Range": "*/1"})

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    monkeypatch.setattr(store._session, "request", fake_request)

    res = store.recover_date_payload(
        "15-12-2026",
        {
            "dc_view": [
                ["Source_DC", "OFP", "Picked-up", "OFD", "Success_Del"],
                ["GUR", 100, 90, 200, 180],
            ],
            "task_per_1k": [
                {"Source_DC": "GUR", "OFD": 200, "Forward_Task": 1, "Fwd_Task_per_1k": 5.0, "OFP": 100, "Reverse_Task": 0, "Rev_Task_per_1k": 0.0}
            ],
        },
        gsheet_url="https://docs.google.com/spreadsheets/d/xyz",
    )
    assert res["success"] is True
    assert res["report_date"] == "2026-12-15"
    assert res["counts"] == {"d1_dc_view": 1, "e2e_task_per_1k": 1}
    assert posted[-1][0].endswith("/rest/v1/e2e_ingest_runs")
    assert posted[-1][1][0]["dc_view_rows"] == 1
    assert posted[-1][1][0]["task_per_1k_rows"] == 1


def _build_xlsx_bytes(sheets: Dict[str, List[List[Any]]]) -> bytes:
    wb = openpyxl.Workbook()
    first = True
    for name, rows in sheets.items():
        if first:
            ws = wb.active
            ws.title = name
            first = False
        else:
            ws = wb.create_sheet(title=name)
        for row in rows:
            ws.append(row)
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _sample_task_and_tracker_bytes() -> Tuple[bytes, bytes]:
    task_sheets = {
        "task_per_1k": [
            ["Date", "Region", "Source_DC", "OFD", "Forward_Task", "Fwd_Task_per_1k", "OFP", "Reverse_Task", "Rev_Task_per_1k"],
            ["16-12-2026", "North", "GUR", 1000, 2, 2.0, 200, 1, 5.0],
        ],
        "raw_data": [
            [
                "category_3", "t_created_date", "leg_flag", "rev_tracking_no", "fwd_tracking_no",
                "status_status", "Source_DC", "Region", "Manager", "City", "GM", "AL", "CL",
                "Cluster", "cts_cohort", "item_mrp_value", "Final_Tracking_No", "Dexter", "city_name_fk",
            ],
            [
                "FWD_Alpha", "2026-12-16", "FORWARD", None, "TRK1",
                "OPEN", "GUR", "North", "MGR1", "Gurgaon", "GM1", "AL_N", "CL_N",
                "C1", "D-1", 499, "TRK1", "GRM-BDS", "Gurgaon",
            ],
            [
                "REV_Zeta", "2026-12-16", "REVERSE", "TRK2", None,
                "OPEN", "GUR", "North", "MGR1", "Gurgaon", "GM1", "AL_N", "CL_N",
                "C1", "D-1", 299, "TRK2", "GRM-BDS", "Gurgaon",
            ],
        ],
    }
    tracker_sheets = {
        "E2E_DC": [
            ["Source_DC", "L4D", "#Stores", "OFP", "Picked-up", "OFD", "Success_Del", "Productivity", "OFD_COD", "OFD_PP", "cod_del_update", "pp_del_update", "Succ_pickup%", "Succ_del%", "COD_Succ_del%", "PP_Succ_del%"],
            ["GUR", 10, 2, 200, 180, 1000, 920, 15, 500, 500, 460, 460, 0.9, 0.92, 0.92, 0.92],
            ["JAI", 4, 1, 50, 45, 120, 110, 12, 60, 60, 55, 55, 0.9, 0.92, 0.92, 0.92],
        ],
        "Agent_view": [
            ["Date", "CasperFHRID", "AgentName", "Source_DC", "OFP", "OFD", "del_update", "Picked-up", "DC", "REV %", "FWD %"],
            ["16-12-2026", "1001", "Rahul", "GUR", 100, 500, 460, 90, "GRM-BDS", 0.9, 0.92],
            ["16-12-2026", "1002", "Amit", "JAI", 50, 120, 110, 45, "JAI-DEX", 0.9, 0.92],
        ],
        "E2E_Dexter": [
            ["DC", "L4D", "#Stores", "OFP", "Picked-up", "OFD", "Success_Del", "Productivity", "Succ_del%"],
            ["GRM-BDS", 5, 1, 200, 180, 1000, 920, 15, 0.92],
            ["JAI-DEX", 4, 1, 50, 45, 120, 110, 12, 0.92],
        ],
    }
    return _build_xlsx_bytes(task_sheets), _build_xlsx_bytes(tracker_sheets)


def test_dc_hierarchy_fallback_and_table_sink(tmp_path):
    raw_df = pd.DataFrame(
        [
            {
                "category_3": "FWD_Alpha",
                "t_created_date": "2026-12-16",
                "leg_flag": "FORWARD",
                "Source_DC": "GUR",
                "Region": "North",
                "City": "Gurgaon",
                "AL": "AL_N",
                "CL": "CL_N",
                "Dexter": "GRM-BDS",
            }
        ]
    )
    dexter_df = pd.DataFrame(
        [
            {"Source_DC": "GUR", "DC": "GRM-BDS", "OFD": 500, "OFP": 100},
            {"Source_DC": "JAI", "DC": "JAI-DEX", "OFD": 120, "OFP": 50},
        ]
    )
    fallback = {"JAI": ("North", "Jaipur", "AL_JAI", "CL_JAI")}

    df_1k = build_dexter_task_per_1k(
        raw_df, dexter_df, "16-12-2026", dc_hierarchy_fallback=fallback
    )
    assert "AL" not in df_1k.columns
    assert "CL" not in df_1k.columns
    jai_row = df_1k[df_1k["Dexter"] == "JAI-DEX"].iloc[0]
    assert jai_row["Region"] == "North"
    assert jai_row["City"] == "Jaipur"
    assert jai_row["Forward_Task"] == 0

    df_cat3 = build_dexter_category_3(
        raw_df, dexter_df, "16-12-2026", dc_hierarchy_fallback={"JAI": ("North", "Jaipur")}
    )
    assert "AL" not in df_cat3.columns
    assert "CL" not in df_cat3.columns
    assert len(df_cat3) == 1

    task_bytes, tracker_bytes = _sample_task_and_tracker_bytes()
    task_file = tmp_path / "task.xlsx"
    conv_file = tmp_path / "tracker.xlsx"
    out_file = tmp_path / "out.xlsx"
    task_file.write_bytes(task_bytes)
    conv_file.write_bytes(tracker_bytes)

    seen: List[Tuple[str, int]] = []

    def _sink(table_key: str, df: pd.DataFrame) -> None:
        seen.append((table_key, len(df)))
        if table_key == "dexter_task_per_1k":
            jai_rows = df[df["Dexter"] == "JAI-DEX"]
            assert len(jai_rows) == 1
            assert jai_rows.iloc[0]["City"] == "Jaipur"

    generate_e2e_task_report(
        task_file,
        out_file,
        conversion_file=conv_file,
        sub_type="d-1",
        table_sink=_sink,
        dc_hierarchy_fallback=fallback,
    )
    assert [k for k, _ in seen] == [
        "dc_view",
        "agent_view",
        "dexter_view",
        "task_per_1k",
        "dexter_task_per_1k",
        "dexter_category_3",
        "raw_data",
    ]


def test_e2e_task_job_supabase_wiring_duplicate_skip_and_force(monkeypatch, tmp_path):
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr("core.tracker_snapshots.CACHE_DIR", tmp_path)

    state = {"ingested": False, "requests": []}

    def fake_session_request(self, method, url, params=None, json=None, data=None, headers=None, timeout=None, **kwargs):
        state["requests"].append((method, url, params, json))
        if method == "GET" and url.endswith("/rest/v1/e2e_ingest_runs"):
            data = [{"report_date": "2026-12-16", "status": "done"}] if state["ingested"] else []
            return _FakeResponse(200, data)
        if method == "GET" and url.endswith("/rest/v1/dc_hierarchy"):
            return _FakeResponse(
                200,
                [{"source_dc": "JAI", "region": "North", "city": "Jaipur", "al": "AL_JAI", "cl": "CL_JAI"}],
            )
        return _FakeResponse(200, [], headers={"Content-Range": "*/2"})

    monkeypatch.setattr(requests.Session, "request", fake_session_request)

    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}
    client.post("/clear-cache", headers=headers)

    task_bytes, tracker_bytes = _sample_task_and_tracker_bytes()
    xlsx_mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

    def _poll(job_id: str) -> Dict[str, Any]:
        for _ in range(60):
            r = client.get(f"/job/{job_id}", headers=headers)
            assert r.status_code == 200
            data = r.json()
            if data["status"] in ("done", "error"):
                assert data["status"] == "done", data
                return data
            time.sleep(0.1)
        raise AssertionError(f"Job {job_id} timed out")

    try:
        # 1. Initial upload with gsheet_url -> persists all 7 tabs, records run, prunes
        r1 = client.post(
            "/reports/e2e-task?sub_type=d-1",
            headers=headers,
            files={
                "file": ("E2E_Task_16-Dec-2026.xlsx", task_bytes, xlsx_mime),
                "conversion_file": ("E2E_Tracker.xlsx", tracker_bytes, xlsx_mime),
            },
            data={"gsheet_url": "https://docs.google.com/spreadsheets/d/archive1"},
        )
        assert r1.status_code == 200
        job1 = _poll(r1.json()["job_id"])
        assert job1["supabase_status"] == "saved"
        assert job1["supabase_counts"] == {
            "dc_view": 2,
            "agent_view": 2,
            "dexter_view": 2,
            "task_per_1k": 2,
            "dexter_task_per_1k": 2,
            "dexter_category_3": 2,
            "raw_data": 2,
        }
        # Verify dc_hierarchy fallback applied to 0-task JAI DC inside persisted dexter_task_per_1k
        dex1k_posts = [
            j for m, u, _, j in state["requests"]
            if m == "POST" and u.endswith("/rest/v1/e2e_dexter_task_per_1k")
        ]
        assert len(dex1k_posts) == 1
        jai_persisted = [row for row in dex1k_posts[0] if row["dexter"] == "JAI-DEX"][0]
        assert jai_persisted["city"] == "Jaipur"

        raw_posts = [
            j for m, u, _, j in state["requests"]
            if m == "POST" and u.endswith("/rest/v1/e2e_raw_data")
        ]
        assert len(raw_posts) == 1
        for row in raw_posts[0]:
            for removed_col in ("manager", "gm", "cluster", "city_name_fk"):
                assert removed_col not in row

        hier_posts = [
            j for m, u, _, j in state["requests"]
            if m == "POST" and u.endswith("/rest/v1/dc_hierarchy")
        ]
        assert len(hier_posts) == 1
        for row in hier_posts[0]:
            assert "gm" not in row
            assert "cluster" not in row

        ingest_posts = [
            j for m, u, _, j in state["requests"]
            if m == "POST" and u.endswith("/rest/v1/e2e_ingest_runs")
        ]
        assert len(ingest_posts) == 1
        assert ingest_posts[0][0]["gsheet_url"] == "https://docs.google.com/spreadsheets/d/archive1"

        # Verify background_e2e_task_job triggered l4d_agent_cache refresh (days=15)
        rpc_posts = [
            j for m, u, _, j in state["requests"]
            if m == "POST" and u.endswith("/rest/v1/rpc/get_l4d_baseline")
        ]
        assert rpc_posts == [{"p_days": 15}]

        dl1 = client.get(f"/job/{r1.json()['job_id']}/result", headers=headers)
        assert dl1.status_code == 200

        # 2. Duplicate date with force_supabase=false -> skipped_duplicate, no POSTs, xlsx still built
        state["ingested"] = True
        state["requests"].clear()
        r2 = client.post(
            "/reports/e2e-task?sub_type=d-1",
            headers=headers,
            files={"file": ("E2E_Task_16-Dec-2026.xlsx", task_bytes, xlsx_mime)},
        )
        assert r2.status_code == 200
        job2 = _poll(r2.json()["job_id"])
        assert job2["supabase_status"] == "skipped_duplicate"
        assert "supabase_counts" not in job2
        assert not any(m == "POST" and "/rest/v1/" in u for m, u, _, _ in state["requests"])
        assert client.get(f"/job/{r2.json()['job_id']}/result", headers=headers).status_code == 200

        # 3. Duplicate date with force_supabase=true -> persists again
        state["requests"].clear()
        r3 = client.post(
            "/reports/async/e2e_task?sub_type=d-1",
            headers=headers,
            files={"file": ("E2E_Task_16-Dec-2026.xlsx", task_bytes, xlsx_mime)},
            data={"force_supabase": "true"},
        )
        assert r3.status_code == 200
        job3 = _poll(r3.json()["job_id"])
        assert job3["supabase_status"] == "saved"
        assert job3["supabase_counts"]["raw_data"] == 2

        # 4. save_to_supabase=false -> disabled, zero Supabase calls
        state["requests"].clear()
        r4 = client.post(
            "/reports/e2e-task?sub_type=d-1",
            headers=headers,
            files={"file": ("E2E_Task_16-Dec-2026.xlsx", task_bytes, xlsx_mime)},
            data={"save_to_supabase": "false"},
        )
        assert r4.status_code == 200
        job4 = _poll(r4.json()["job_id"])
        assert job4["supabase_status"] == "disabled"
        assert not any("/rest/v1/" in u for _, u, _, _ in state["requests"])
    finally:
        client.post("/clear-cache", headers=headers)


def test_supabase_read_and_recover_endpoints_auth_unconfigured_and_ok(monkeypatch):
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    read_endpoints = [
        "/e2e-task/dates",
        "/e2e-task/dc-view?start_date=2026-12-15&end_date=2026-12-16&source_dc=GUR",
        "/e2e-task/dexter-view?date=2026-12-16&dc=GRM-BDS",
        "/e2e-task/task-per-1k?source_dc=GUR",
        "/e2e-task/dexter-task-per-1k?region=North&dexter=GRM-BDS",
        "/e2e-task/dexter-category-3?category_3=FWD_Alpha",
        "/e2e-task/raw-search?tracking_no=TRK1&source_dc=GUR",
        "/l4d-baseline-from-db?days=15",
    ]

    # 1. Auth check (403 without X-API-KEY)
    for ep in read_endpoints:
        assert client.get(ep).status_code == 403
        assert client.get(ep, headers={"X-API-KEY": "wrong-key"}).status_code == 403
    assert client.post("/e2e-task/recover", json={"report_date": "2026-12-16", "tables": {}}).status_code == 403

    # 2. Unconfigured Supabase -> 503
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "")
    for ep in read_endpoints:
        assert client.get(ep, headers=headers).status_code == 503
    assert (
        client.post(
            "/e2e-task/recover",
            headers=headers,
            json={"report_date": "2026-12-16", "tables": {"dc_view": []}},
        ).status_code
        == 503
    )

    # 3. Configured Supabase -> 200 with expected payloads
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")

    seen_calls: List[Tuple[str, str, Any]] = []

    def fake_session_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        seen_calls.append((method, url, params))
        if url.endswith("/rest/v1/rpc/get_l4d_baseline"):
            return _FakeResponse(
                200,
                [
                    {
                        "casper_id": "1001",
                        "agent_name": "Rahul",
                        "source_dc": "GUR",
                        "mini_dc": "GRM-BDS",
                        "last_active_date": "2026-12-16",
                        "prev_active_date": "2026-12-15",
                        "active_dates_csv": "2026-12-16,2026-12-15",
                    }
                ],
            )
        if url.endswith("/rest/v1/e2e_ingest_runs") and method == "GET":
            return _FakeResponse(200, [{"report_date": "2026-12-16", "status": "done"}])
        if method == "GET":
            return _FakeResponse(200, [{"id": 1, "report_date": "2026-12-16", "source_dc": "GUR"}])
        return _FakeResponse(200, [], headers={"Content-Range": "*/1"})

    monkeypatch.setattr(requests.Session, "request", fake_session_request)

    r_dates = client.get("/e2e-task/dates", headers=headers)
    assert r_dates.status_code == 200
    assert r_dates.json()["success"] is True
    assert r_dates.json()["count"] == 1
    assert r_dates.json()["dates"][0]["report_date"] == "2026-12-16"

    for ep in read_endpoints[1:-1]:
        resp = client.get(ep, headers=headers)
        assert resp.status_code == 200, ep
        body = resp.json()
        assert body["success"] is True
        assert body["count"] == 1
        assert len(body["rows"]) == 1

    r_l4d = client.get("/l4d-baseline-from-db?days=15", headers=headers)
    assert r_l4d.status_code == 200
    assert r_l4d.json() == {
        "success": True,
        "total_agents": 1,
        "dates_processed": ["2026-12-16", "2026-12-15"],
        "rows": [["1001", "Rahul", "GUR", "GRM-BDS", "2026-12-16", "2026-12-15", "2026-12-16,2026-12-15"]],
    }

    r_rec = client.post(
        "/e2e-task/recover",
        headers=headers,
        json={
            "report_date": "15-12-2026",
            "tables": {
                "dc_view": [
                    ["Source_DC", "OFP", "Picked-up", "OFD", "Success_Del"],
                    ["GUR", 100, 90, 200, 180],
                ]
            },
            "gsheet_url": "https://docs.google.com/spreadsheets/d/recover1",
        },
    )
    assert r_rec.status_code == 200
    assert r_rec.json() == {
        "success": True,
        "report_date": "2026-12-15",
        "counts": {"d1_dc_view": 1},
    }

    r_bad_rec = client.post(
        "/e2e-task/recover",
        headers=headers,
        json={"report_date": "invalid-date", "tables": {"dc_view": []}},
    )
    assert r_bad_rec.status_code == 400


def test_dc_mapping_sync_replace_all_and_get(monkeypatch):
    # Unconfigured store returns empty list on get_dc_mapping
    unconf = SupabaseStore(url="", service_role_key="")
    assert unconf.get_dc_mapping() == []

    calls: List[Tuple[str, str, Any, Any]] = []
    existing_codes = ["GRM-BDS", "OLD-DC-1", "OLD-DC-2"]

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        calls.append((method, url, params, json))
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            p_dict = dict(params or [])
            if p_dict.get("select") == "dc_code":
                return _FakeResponse(200, [{"dc_code": c} for c in existing_codes])
            return _FakeResponse(
                200,
                [
                    {
                        "dc_code": "CAR",
                        "source_dc": "CAR",
                        "mensa_al": "Unassigned",
                        "mensa_cl": "Unassigned",
                        "zone": "Unassigned",
                    },
                    {
                        "dc_code": "GRM-BDS",
                        "source_dc": "GUR",
                        "mensa_al": "AL_N",
                        "mensa_cl": "CL_N",
                        "zone": "North",
                    },
                ],
            )
        if method == "DELETE" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, [], headers={"Content-Range": "*/2"})
        return _FakeResponse(200, [], headers={"Content-Range": "*/2"})

    store = SupabaseStore(
        url="https://demo.supabase.co",
        service_role_key="service-key",
        batch_size=2,
    )
    monkeypatch.setattr(store._session, "request", fake_request)

    rows = [
        {"DC Code": "grm-bds", "Source DC": "gur", "Mensa AL": "AL_N", "Mensa CL": "CL_N", "Zone": "North"},
        {"DC Code": "car-khr", "Source DC": "car-khr", "Mensa AL": "", "Mensa CL": None, "Zone": "nan"},
        {"DC Code": "", "Source DC": "GUR"},  # skipped
        {"DC Code": "NO-SRC", "Source DC": ""},  # skipped
    ]

    # 1. replace_all=False: upserts only, no stale deletes
    res_no_replace = store.sync_dc_mapping(rows, replace_all=False)
    assert res_no_replace == {"upserted": 2, "deleted": 0}
    assert not any(m == "DELETE" for m, _, _, _ in calls)
    post_payload = calls[-1][3]
    by_code = {r["dc_code"]: r for r in post_payload}
    assert by_code["GRM-BDS"]["source_dc"] == "GUR"
    assert by_code["CAR-KHR"]["source_dc"] == "CAR"
    assert by_code["CAR-KHR"]["mensa_al"] == "Unassigned"
    assert by_code["CAR-KHR"]["mensa_cl"] == "Unassigned"
    assert by_code["CAR-KHR"]["zone"] == "Unassigned"
    assert calls[-1][2] == {"on_conflict": "dc_code"}

    # 2. replace_all=True: upserts and deletes stale dc_codes missing from synced set
    calls.clear()
    res_replace = store.sync_dc_mapping(
        [{"dc_code": "grm-bds", "source_dc": "gur", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"}],
        replace_all=True,
    )
    assert res_replace == {"upserted": 1, "deleted": 2}
    delete_calls = [c for c in calls if c[0] == "DELETE"]
    assert len(delete_calls) == 1
    assert delete_calls[0][2] == [("dc_code", "in.(OLD-DC-1,OLD-DC-2)")]

    # 3. get_dc_mapping: ordered by source_dc, dc_code
    calls.clear()
    mapped = store.get_dc_mapping()
    assert len(mapped) == 2
    get_params = dict(calls[-1][2])
    assert get_params["order"] == "source_dc.asc,dc_code.asc"


def test_fake_activations_audit_save_and_get(monkeypatch):
    unconf = SupabaseStore(url="", service_role_key="")
    assert unconf.get_fake_activations_audit() == {
        "success": False,
        "snapshot_date": None,
        "count": 0,
        "rows": [],
    }

    calls: List[Tuple[str, str, Any, Any]] = []
    state = {"has_rows": True}

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        calls.append((method, url, params, json))
        if method == "GET" and url.endswith("/rest/v1/fake_activations_audit"):
            p_dict = dict(params or [])
            if p_dict.get("select") == "snapshot_date":
                return _FakeResponse(
                    200, [{"snapshot_date": "2026-12-17"}] if state["has_rows"] else []
                )
            return _FakeResponse(
                200,
                [
                    {
                        "snapshot_date": "2026-12-17",
                        "casper_id": "1001",
                        "agent_name": "Rahul",
                        "idle_days": 5,
                        "cat_code": "C1",
                        "cat_label": "4-6 Days Idle",
                    }
                ],
            )
        return _FakeResponse(200, [], headers={"Content-Range": "*/1"})

    store = SupabaseStore(
        url="https://demo.supabase.co",
        service_role_key="service-key",
        batch_size=2,
    )
    monkeypatch.setattr(store._session, "request", fake_request)

    with pytest.raises(ValueError):
        store.save_fake_activations_audit("invalid-date", [])

    # 1. Save batches, deletes prior snapshot_date first, normalizes & deduplicates
    agents = [
        {
            "casper_id": 1001.0,
            "agent_name": "Rahul",
            "source_dc": "car-khr",
            "mini_dc": "car-khr",
            "mensa_al": "AL1",
            "mensa_cl": "CL1",
            "zone": "West",
            "last_active_date": "12-12-2026",
            "prev_active_date": "09-12-2026",
            "inactive_range": "4-6 Days",
            "idle_days": "5",
            "cat_code": "C1",
            "cat_label": "4-6 Days Idle",
        },
        {
            "casper_id": "1001",  # duplicate -> latest wins
            "agent_name": "Rahul Updated",
            "source_dc": "car-khr",
            "mini_dc": "car-khr",
            "mensa_al": "AL1",
            "mensa_cl": "CL1",
            "zone": "West",
            "last_active_date": "2026-12-12",
            "prev_active_date": "2026-12-09",
            "inactive_range": "4-6 Days",
            "idle_days": 5,
            "cat_code": "C1",
            "cat_label": "4-6 Days Idle",
        },
        {
            "casper_id": "FHR202",
            "agent_name": "Priya",
            "source_dc": "Unassigned",
            "mini_dc": "Unassigned",
            "idle_days": None,
            "cat_code": "C2",
            "cat_label": "7+ Days Idle",
        },
        {
            "casper_id": "FHR303",
            "agent_name": "Amit",
            "source_dc": "GUR",
            "mini_dc": "GRM-BDS",
            "idle_days": 2,
            "cat_code": "C0",
            "cat_label": "1-3 Days Idle",
        },
        {
            "casper_id": "",  # skipped
            "agent_name": "Blank",
        },
    ]

    saved_count = store.save_fake_activations_audit(
        "17-12-2026",
        agents,
        saved_at="2026-12-17T08:00:00Z",
    )
    assert saved_count == 3
    assert calls[0][0] == "DELETE"
    assert calls[0][1].endswith("/rest/v1/fake_activations_audit")
    assert calls[0][2] == [("snapshot_date", "eq.2026-12-17")]
    assert calls[1][0] == "POST" and len(calls[1][3]) == 2  # batch_size=2
    assert calls[2][0] == "POST" and len(calls[2][3]) == 1

    all_posted = calls[1][3] + calls[2][3]
    by_cid = {r["casper_id"]: r for r in all_posted}
    assert by_cid["1001"]["agent_name"] == "Rahul Updated"
    assert by_cid["1001"]["source_dc"] == "CAR"
    assert by_cid["1001"]["mini_dc"] == "CAR-KHR"
    assert by_cid["1001"]["last_active_date"] == "2026-12-12"
    assert by_cid["1001"]["saved_at"] == "2026-12-17T08:00:00Z"
    assert by_cid["FHR202"]["source_dc"] == "Unassigned"
    assert by_cid["FHR202"]["idle_days"] == 0

    # Empty agents still clears prior snapshot rows and returns 0
    calls.clear()
    assert store.save_fake_activations_audit("2026-12-17", []) == 0
    assert len(calls) == 1 and calls[0][0] == "DELETE"

    # 2. get_fake_activations_audit with explicit snapshot_date_iso
    calls.clear()
    res_explicit = store.get_fake_activations_audit("17-12-2026")
    assert res_explicit["success"] is True
    assert res_explicit["snapshot_date"] == "2026-12-17"
    assert res_explicit["count"] == 1
    assert len(calls) == 1
    assert ("snapshot_date", "eq.2026-12-17") in calls[0][2]

    # 3. get_fake_activations_audit(None) resolves latest snapshot_date
    calls.clear()
    res_latest = store.get_fake_activations_audit()
    assert res_latest["success"] is True
    assert res_latest["snapshot_date"] == "2026-12-17"
    assert res_latest["count"] == 1
    assert len(calls) == 2

    # 4. get_fake_activations_audit(None) when table is empty
    state["has_rows"] = False
    res_empty = store.get_fake_activations_audit()
    assert res_empty == {"success": True, "snapshot_date": None, "count": 0, "rows": []}


def test_update_ingest_gsheet_url_and_e2e_analytics(monkeypatch):
    unconf = SupabaseStore(url="", service_role_key="")
    assert unconf.get_e2e_filters() == {
        "regions": [],
        "als": [],
        "cls": [],
        "source_dcs": [],
        "dexters": [],
        "categories": [],
        "data_statuses": [],
        "statuses": [],
        "cts_cohorts": [],
    }
    unconf_sum = unconf.get_escalation_summary()
    assert unconf_sum["success"] is False
    assert unconf_sum["by_region"] == []

    calls: List[Tuple[str, str, Any, Any]] = []

    task_1k_data = [
        {"report_date": "2026-12-16", "source_dc": "GUR", "ofd": 1000, "forward_task": 3, "ofp": 200, "reverse_task": 1},
        {"report_date": "2026-12-17", "source_dc": "BLR", "ofd": 500, "forward_task": 1, "ofp": 100, "reverse_task": 1},
        {"report_date": "2026-12-17", "source_dc": "UNM", "ofd": 200, "forward_task": 1, "ofp": 50, "reverse_task": 0},
    ]
    dexter_1k_data = [
        {"report_date": "2026-12-16", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "ofd": 600, "forward_task": 2, "ofp": 200, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-17", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "ofd": 500, "forward_task": 1, "ofp": 0, "reverse_task": 0, "data_status": "Zero OFP"},
        {"report_date": "2026-12-17", "region": "East", "city": "Kolkata", "source_dc": "UNM", "dexter": "UNM-DEX", "ofd": 200, "forward_task": 1, "ofp": 50, "reverse_task": 0, "data_status": "OK"},
    ]
    cat3_data = [
        {"report_date": "2026-12-16", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "FWD_Alpha", "task_count": 2},
        {"report_date": "2026-12-16", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "REV_Zeta", "task_count": 1},
        {"report_date": "2026-12-17", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "category_3": "FWD_Alpha", "task_count": 1},
        {"report_date": "2026-12-17", "region": "East", "city": "Kolkata", "source_dc": "UNM", "dexter": "UNM-DEX", "category_3": "FWD_Alpha", "task_count": 1},
    ]
    dc_mapping_data = [
        # Exact dexter (dc_code) match
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_N", "mensa_cl": "CL_N", "zone": "North"},
        # Source_DC fallback match (BLR-DEX not listed as dc_code, falls back to source_dc="BLR")
        {"dc_code": "BLR-OTHER", "source_dc": "BLR", "mensa_al": "AL_S", "mensa_cl": "CL_S", "zone": "South"},
    ]

    def _filter_rows(rows: List[Dict[str, Any]], params: List[Tuple[str, str]]) -> List[Dict[str, Any]]:
        out = list(rows)
        for k, v in params:
            if k in ("select", "order", "limit", "offset"):
                continue
            if k == "report_date" and v.startswith("gte."):
                out = [r for r in out if r["report_date"] >= v[4:]]
            elif k == "report_date" and v.startswith("lte."):
                out = [r for r in out if r["report_date"] <= v[4:]]
            elif v.startswith("eq."):
                assert k not in ("al", "cl"), f"Unexpected PostgREST filter on dropped col {k}"
                out = [r for r in out if str(r.get(k) or "") == v[3:]]
            elif v.startswith("in.(") and v.endswith(")"):
                assert k not in ("al", "cl"), f"Unexpected PostgREST filter on dropped col {k}"
                items = set(v[4:-1].split(","))
                out = [r for r in out if str(r.get(k) or "") in items]
        return out

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        calls.append((method, url, params, json))
        if method == "PATCH" and url.endswith("/rest/v1/e2e_ingest_runs"):
            return _FakeResponse(200, [{"report_date": "2026-12-16", "gsheet_url": json.get("gsheet_url")}])
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, list(dc_mapping_data))
        if method == "GET" and url.endswith("/rest/v1/e2e_task_per_1k"):
            return _FakeResponse(200, _filter_rows(task_1k_data, params or []))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
            sel = dict(params or []).get("select", "")
            assert "al" not in sel.split(",") and "cl" not in sel.split(",")
            return _FakeResponse(200, _filter_rows(dexter_1k_data, params or []))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_category_3"):
            sel = dict(params or []).get("select", "")
            assert "al" not in sel.split(",") and "cl" not in sel.split(",")
            return _FakeResponse(200, _filter_rows(cat3_data, params or []))
        return _FakeResponse(200, [])

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    monkeypatch.setattr(store._session, "request", fake_request)

    # 1. update_ingest_gsheet_url
    with pytest.raises(ValueError):
        store.update_ingest_gsheet_url("bad-date", "https://example.com")

    patch_res = store.update_ingest_gsheet_url("16-12-2026", "https://docs.google.com/spreadsheets/d/abc")
    assert patch_res["success"] is True
    assert patch_res["report_date"] == "2026-12-16"
    assert patch_res["updated"] == 1
    assert calls[-1][0] == "PATCH"
    assert calls[-1][1].endswith("/rest/v1/e2e_ingest_runs")
    assert calls[-1][2] == [("report_date", "eq.2026-12-16")]

    # 2. get_e2e_filters (resolves al/cl from dc_mapping via dexter -> source_dc -> Unassigned)
    filters_res = store.get_e2e_filters(start_date="16-12-2026", end_date="17-12-2026")
    assert filters_res == {
        "regions": ["East", "North", "South"],
        "als": ["AL_N", "AL_S", "Unassigned"],
        "cls": ["CL_N", "CL_S", "Unassigned"],
        "source_dcs": ["BLR", "GUR", "UNM"],
        "dexters": ["BLR-DEX", "GRM-BDS", "UNM-DEX"],
        "categories": ["FWD_Alpha", "REV_Zeta"],
        "data_statuses": ["OK", "Zero OFP"],
        "statuses": [],
        "cts_cohorts": [],
    }

    # 3. get_escalation_summary (canonical e2e_dexter_task_per_1k across KPIs/by_region/by_source_dc/by_dexter/daily_trend)
    sum_all = store.get_escalation_summary(start_date="2026-12-16", end_date="2026-12-17")
    assert sum_all["success"] is True
    assert sum_all["summary"]["total_ofd"] == 1300
    assert sum_all["summary"]["total_forward_task"] == 4
    assert sum_all["summary"]["fwd_task_per_1k"] == pytest.approx(3.08)
    assert sum_all["summary"]["total_ofp"] == 250
    assert sum_all["summary"]["total_reverse_task"] == 1
    assert sum_all["summary"]["rev_task_per_1k"] == pytest.approx(4.0)
    assert sum_all["summary"]["total_tasks"] == 5
    assert sum_all["summary"]["total_cat3_tasks"] == 5
    assert sum(r["total_tasks"] for r in sum_all["by_region"]) == 5
    assert sum(r["total_tasks"] for r in sum_all["by_source_dc"]) == 5
    assert sum(r["total_tasks"] for r in sum_all["by_dexter"]) == 5
    assert len(sum_all["by_region"]) == 3
    assert len(sum_all["by_source_dc"]) == 3
    assert len(sum_all["by_dexter"]) == 3
    dc_by_name = {r["source_dc"]: r for r in sum_all["by_source_dc"]}
    assert dc_by_name["GUR"]["al"] == "AL_N" and dc_by_name["GUR"]["cl"] == "CL_N"
    assert dc_by_name["BLR"]["al"] == "AL_S" and dc_by_name["BLR"]["cl"] == "CL_S"
    assert dc_by_name["UNM"]["al"] == "Unassigned" and dc_by_name["UNM"]["cl"] == "Unassigned"
    assert sum_all["by_category_3"][0] == {
        "category_3": "FWD_Alpha",
        "leg": "FORWARD",
        "is_delayed": False,
        "task_count": 4,
        "share_pct": 80.0,
        "dexter_count": 3,
    }
    assert [d["report_date"] for d in sum_all["daily_trend"]] == ["2026-12-16", "2026-12-17"]

    # 4. get_escalation_summary (filtered by region & category_3)
    sum_north = store.get_escalation_summary(
        start_date="2026-12-16",
        end_date="2026-12-17",
        filters={"region": "North", "category_3": "REV_Zeta"},
    )
    assert sum_north["summary"]["total_ofd"] == 600
    assert sum_north["summary"]["total_cat3_tasks"] == 1
    assert len(sum_north["by_dexter"]) == 1
    assert sum_north["by_dexter"][0]["dexter"] == "GRM-BDS"
    assert sum_north["by_dexter"][0]["al"] == "AL_N"
    assert sum_north["by_dexter"][0]["cl"] == "CL_N"
    assert len(sum_north["by_category_3"]) == 1
    assert sum_north["by_category_3"][0]["category_3"] == "REV_Zeta"

    # 5. get_escalation_summary (filtered by al & cl resolved via dc_mapping)
    sum_al_s = store.get_escalation_summary(
        start_date="2026-12-16",
        end_date="2026-12-17",
        filters={"al": "AL_S", "cl": "CL_S"},
    )
    assert sum_al_s["summary"]["total_ofd"] == 500
    assert sum_al_s["summary"]["total_cat3_tasks"] == 1
    assert len(sum_al_s["by_dexter"]) == 1
    assert sum_al_s["by_dexter"][0]["dexter"] == "BLR-DEX"
    assert sum_al_s["by_dexter"][0]["al"] == "AL_S"
    assert sum_al_s["by_dexter"][0]["cl"] == "CL_S"

    sum_unassigned = store.get_escalation_summary(
        start_date="2026-12-16",
        end_date="2026-12-17",
        filters={"al": "Unassigned"},
    )
    assert sum_unassigned["summary"]["total_ofd"] == 200
    assert len(sum_unassigned["by_dexter"]) == 1
    assert sum_unassigned["by_dexter"][0]["dexter"] == "UNM-DEX"



def test_l4d_agent_cache_refresh_and_get(monkeypatch):
    unconf = SupabaseStore(url="", service_role_key="")
    with pytest.raises(RuntimeError):
        unconf.refresh_l4d_agent_cache()
    with pytest.raises(RuntimeError):
        unconf.get_l4d_agent_cache()

    calls: List[Tuple[str, str, Any, Any]] = []
    cache_state: Dict[str, Any] = {
        "rows": [
            {
                "casper_id": "1001",
                "agent_name": "Rahul",
                "source_dc": "GUR",
                "mini_dc": "GRM-BDS",
                "last_active_date": "2026-12-16",
                "prev_active_date": "2026-12-15",
                "active_dates_csv": "2026-12-16,2026-12-15",
                "latest_d1_date": "2026-12-16",
                "window_days": 15,
            },
            {
                "casper_id": "STALE99",
                "agent_name": "Old",
                "source_dc": "BLR",
                "mini_dc": "BLR",
                "last_active_date": "2026-12-01",
                "prev_active_date": "",
                "active_dates_csv": "2026-12-01",
                "latest_d1_date": "2026-12-16",
                "window_days": 15,
            },
        ],
        "rpc_rows": [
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
                "source_dc": "BLR",
                "mini_dc": "BLR-DEX",
                "last_active_date": "2026-12-17",
                "prev_active_date": "",
                "active_dates_csv": "2026-12-17",
            },
        ],
    }

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        calls.append((method, url, params, json))
        if method == "POST" and url.endswith("/rest/v1/rpc/get_l4d_baseline"):
            return _FakeResponse(200, list(cache_state["rpc_rows"]))
        if method == "GET" and url.endswith("/rest/v1/l4d_agent_cache"):
            p_dict = dict(params or [])
            if p_dict.get("select") == "casper_id":
                return _FakeResponse(
                    200, [{"casper_id": r["casper_id"]} for r in cache_state["rows"]]
                )
            return _FakeResponse(200, list(cache_state["rows"]))
        if method == "POST" and url.endswith("/rest/v1/l4d_agent_cache"):
            by_id = {r["casper_id"]: r for r in cache_state["rows"]}
            for rec in json or []:
                by_id[rec["casper_id"]] = rec
            cache_state["rows"] = list(by_id.values())
            return _FakeResponse(200, [], headers={"Content-Range": f"*/{len(json or [])}"})
        if method == "DELETE" and url.endswith("/rest/v1/l4d_agent_cache"):
            p_dict = dict(params or [])
            in_expr = p_dict.get("casper_id", "")
            stale_set = set(in_expr[4:-1].split(",")) if in_expr.startswith("in.(") else set()
            before = len(cache_state["rows"])
            cache_state["rows"] = [r for r in cache_state["rows"] if r["casper_id"] not in stale_set]
            removed = before - len(cache_state["rows"])
            return _FakeResponse(200, [], headers={"Content-Range": f"*/{removed}"})
        return _FakeResponse(200, [])

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    monkeypatch.setattr(store._session, "request", fake_request)

    # 1. refresh_l4d_agent_cache upserts fresh rows and deletes STALE99
    ref = store.refresh_l4d_agent_cache(days=15)
    assert ref["success"] is True
    assert ref["total_agents"] == 2
    assert ref["upserted"] == 2
    assert ref["deleted"] == 1
    assert ref["latest_d1_date"] == "2026-12-17"
    assert ref["window_days"] == 15
    assert {r["casper_id"] for r in cache_state["rows"]} == {"1001", "1002"}

    # 2. get_l4d_agent_cache(15) hits cache without calling RPC
    calls.clear()
    hit = store.get_l4d_agent_cache(days=15)
    assert hit == {
        "success": True,
        "total_agents": 2,
        "dates_processed": ["2026-12-17"],
        "rows": [
            ["1001", "Rahul", "GUR", "GRM-BDS", "2026-12-17", "2026-12-16", "2026-12-17,2026-12-16"],
            ["1002", "Priya", "BLR", "BLR-DEX", "2026-12-17", "", "2026-12-17"],
        ],
    }
    assert not any("rpc/get_l4d_baseline" in u for _, u, _, _ in calls)

    # 3. Empty cache falls back to refresh_l4d_agent_cache
    cache_state["rows"] = []
    calls.clear()
    miss_empty = store.get_l4d_agent_cache(days=15)
    assert miss_empty["total_agents"] == 2
    assert any("rpc/get_l4d_baseline" in u for _, u, _, _ in calls)

    # 4. Mismatched window_days (cached 15 vs requested 7) falls back to refresh
    calls.clear()
    miss_window = store.get_l4d_agent_cache(days=7)
    assert miss_window["total_agents"] == 2
    rpc_calls = [j for _, u, _, j in calls if u.endswith("/rest/v1/rpc/get_l4d_baseline")]
    assert rpc_calls == [{"p_days": 7}]
    assert all(r["window_days"] == 7 for r in cache_state["rows"])


def test_env_sanitization_quotes_and_rest_v1_stripping(tmp_path, monkeypatch):
    # 1. SupabaseStore.__init__ strips whitespace, surrounding quotes, trailing '/' and '/rest/v1'
    s1 = SupabaseStore(
        url='  "https://demo.supabase.co/rest/v1/"  ',
        service_role_key="  'secret-role-key'  ",
    )
    assert s1.url == "https://demo.supabase.co"
    assert s1.supabase_url == "https://demo.supabase.co"
    assert s1.service_role_key == "secret-role-key"
    assert s1._rest_url("/rest/v1/e2e_ingest_runs") == "https://demo.supabase.co/rest/v1/e2e_ingest_runs"
    assert s1._session.headers["apikey"] == "secret-role-key"
    assert s1._session.headers["Authorization"] == "Bearer secret-role-key"

    s2 = SupabaseStore(
        url="'https://demo2.supabase.co/rest/v1'",
        service_role_key='"sb_secret_abc123"',
    )
    assert s2.url == "https://demo2.supabase.co"
    assert s2.service_role_key == "sb_secret_abc123"
    assert "Authorization" not in s2._session.headers

    # Embedded \r\n, spaces, "Bearer " prefix, curly quotes, and zero-width chars (\u200b / \ufeff)
    s3 = SupabaseStore(
        url=" \u200b\u201chttps://demo3.supa\r\n base.co/rest/v1/\u201d\ufeff ",
        service_role_key=" \ufeff\u201cBearer  eyJhbGciOiJIUzI1NiJ9.\r\n\u200bpayload sig\u201d ",
    )
    assert s3.url == "https://demo3.supabase.co"
    assert s3.service_role_key == "eyJhbGciOiJIUzI1NiJ9.payloadsig"
    assert s3._session.headers["apikey"] == "eyJhbGciOiJIUzI1NiJ9.payloadsig"
    assert s3._session.headers["Authorization"] == "Bearer eyJhbGciOiJIUzI1NiJ9.payloadsig"
    prepared = requests.Request(
        "GET",
        s3._rest_url("/rest/v1/e2e_ingest_runs"),
        headers=s3._session.headers,
    ).prepare()
    assert prepared.headers["apikey"] == "eyJhbGciOiJIUzI1NiJ9.payloadsig"
    assert prepared.headers["Authorization"] == "Bearer eyJhbGciOiJIUzI1NiJ9.payloadsig"

    s4 = SupabaseStore(
        url="\u2018https://demo4.supabase.co/rest/v1/\u2019",
        service_role_key="\u2018bearer sb_secret_\r\n\u200bxyz 789\u2019",
    )
    assert s4.url == "https://demo4.supabase.co"
    assert s4.service_role_key == "sb_secret_xyz789"
    assert "Authorization" not in s4._session.headers
    prepared4 = requests.Request(
        "GET",
        s4._rest_url("/rest/v1/e2e_ingest_runs"),
        headers=s4._session.headers,
    ).prepare()
    assert prepared4.headers["apikey"] == "sb_secret_xyz789"

    # 2. settings._load_dotenv strips quotes/whitespace and /rest/v1 cleanly
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                'SUPABASE_URL = "https://envhost.supabase.co/rest/v1/"',
                "SUPABASE_SERVICE_ROLE_KEY = 'env-secret-key'",
                'OTHER_QUOTED="hello world"',
            ]
        ),
        encoding="utf-8",
    )
    monkeypatch.delenv("OTHER_QUOTED", raising=False)
    settings._load_dotenv(env_file)
    import os

    assert os.environ["SUPABASE_URL"] == "https://envhost.supabase.co"
    assert os.environ["SUPABASE_SERVICE_ROLE_KEY"] == "env-secret-key"
    assert os.environ["OTHER_QUOTED"] == "hello world"


def test_supabase_request_exception_and_routes_return_502_and_health(monkeypatch):
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    # 1. /health when Supabase is unconfigured (default via conftest)
    r_health_off = client.get("/health", headers=headers)
    assert r_health_off.status_code == 200
    body_off = r_health_off.json()
    assert body_off["supabase_configured"] is False
    assert body_off["supabase_host"] is None

    # 2. /health when Supabase is configured (never exposes keys!)
    monkeypatch.setattr(
        "core.supabase_store.SUPABASE_URL",
        '"https://demo.supabase.co/rest/v1/"',
    )
    monkeypatch.setattr(
        "core.supabase_store.SUPABASE_SERVICE_ROLE_KEY",
        "'super-secret-service-key'",
    )
    r_health_on = client.get("/health", headers=headers)
    assert r_health_on.status_code == 200
    body_on = r_health_on.json()
    assert body_on["supabase_configured"] is True
    assert body_on["supabase_host"] == "demo.supabase.co"
    assert "super-secret-service-key" not in r_health_on.text

    # 3. SupabaseStore._request wraps requests.RequestException into sanitized RuntimeError
    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="super-secret-key")

    def boom_request(method, url, params=None, json=None, headers=None, timeout=None):
        raise requests.ConnectionError("dial tcp https://demo.supabase.co/rest/v1/secret: failed")

    monkeypatch.setattr(store._session, "request", boom_request)
    with pytest.raises(RuntimeError) as exc_info:
        store.list_ingested_dates()
    msg = str(exc_info.value)
    assert msg == "Supabase query e2e_ingest_runs network/request error: ConnectionError"
    assert "https://demo.supabase.co" not in msg
    assert "super-secret-key" not in msg

    # 4. ALL Supabase routes return 502 JSON {"detail": ...} on requests.RequestException / RuntimeError
    def boom_session_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        raise requests.Timeout("timed out connecting to https://demo.supabase.co")

    monkeypatch.setattr(requests.Session, "request", boom_session_request)

    get_routes = [
        "/e2e-task/dates",
        "/e2e-task/dc-view",
        "/e2e-task/dexter-view",
        "/e2e-task/task-per-1k",
        "/e2e-task/dexter-task-per-1k",
        "/e2e-task/dexter-category-3",
        "/e2e-task/raw-search",
        "/e2e-task/filters",
        "/e2e-task/escalation-summary",
        "/e2e-task/escalation-matrix",
        "/e2e-task/escalation-hub-detail?dexter=GRM-BDS",
        "/e2e-task/escalation-trend",
        "/e2e-task/escalation-backlog",
        "/l4d/mapping",
        "/l4d/fake-audit",
        "/l4d-baseline-from-db",
    ]
    post_routes = [
        ("/e2e-task/recover", {"report_date": "2026-12-16", "tables": {"dc_view": []}}),
        ("/e2e-task/gsheet-url", {"report_date": "2026-12-16", "gsheet_url": "https://example.com"}),
        ("/l4d/mapping/sync", {"rows": [{"dc_code": "A", "source_dc": "A"}], "replace_all": False}),
        ("/l4d/fake-audit", {"snapshot_date": "2026-12-16", "agents": []}),
        ("/l4d/cache/refresh", None),
        ("/l4d/dashboard/compute", {"days": 15}),
    ]

    for ep in get_routes:
        resp = client.get(ep, headers=headers)
        assert resp.status_code == 502, (ep, resp.status_code, resp.text)
        data = resp.json()
        assert "detail" in data and "Timeout" in data["detail"]

    for ep, payload in post_routes:
        resp = client.post(ep, headers=headers, json=payload)
        assert resp.status_code == 502, (ep, resp.status_code, resp.text)
        data = resp.json()
        assert "detail" in data and "Timeout" in data["detail"]


def test_l4d_baseline_rpc_paginates_multiple_chunks(monkeypatch):
    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    all_rpc_rows = [
        {
            "casper_id": f"ID{i:04d}",
            "agent_name": f"Agent {i}",
            "source_dc": "GUR",
            "mini_dc": "GRM-BDS",
            "last_active_date": "2026-12-17",
            "prev_active_date": "2026-12-16" if i % 2 == 0 else "",
            "active_dates_csv": "2026-12-17,2026-12-16" if i % 2 == 0 else "2026-12-17",
        }
        for i in range(1250)
    ]

    rpc_calls: List[Tuple[Any, Any, Any]] = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        assert method == "POST"
        assert url.endswith("/rest/v1/rpc/get_l4d_baseline")
        assert json == {"p_days": 15}
        rpc_calls.append((params, headers, json))
        offset = int(params["offset"])
        limit = int(params["limit"])
        return _FakeResponse(200, all_rpc_rows[offset : offset + limit])

    monkeypatch.setattr(store._session, "request", fake_request)

    res = store.get_l4d_baseline_from_db(days=15)
    assert res["success"] is True
    assert res["total_agents"] == 1250
    assert len(res["rows"]) == 1250
    assert res["dates_processed"] == ["2026-12-17", "2026-12-16"]
    assert res["rows"][0][0] == "ID0000"
    assert res["rows"][999][0] == "ID0999"
    assert res["rows"][1000][0] == "ID1000"
    assert res["rows"][-1][0] == "ID1249"

    assert len(rpc_calls) == 2
    assert rpc_calls[0][0] == {"limit": "1000", "offset": "0"}
    assert rpc_calls[0][1] == {"Range-Unit": "items", "Range": "0-999"}
    assert rpc_calls[1][0] == {"limit": "1000", "offset": "1000"}
    assert rpc_calls[1][1] == {"Range-Unit": "items", "Range": "1000-1999"}


def test_sync_mapping_xlsx_script(tmp_path, monkeypatch, capsys):
    import openpyxl
    from scripts import sync_mapping_xlsx

    wb_path = tmp_path / "mapping.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "MAPPING"
    ws.append(["Source DC", "DC Code", "Mensa AL", "Mensa CL", "Zone", "Ignored"])
    ws.append(["gur", "grm-bds", "AL1", "CL1", "North", "extra"])
    ws.append(["car-khr", "car-khr", "", None, "West", "extra"])
    ws.append([None, None, None, None, None, None])
    wb.save(wb_path)
    wb.close()

    calls: List[Tuple[str, str, Any, Any]] = []

    def fake_session_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        calls.append((method, url, params, json))
        if method == "POST" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, [], headers={"Content-Range": f"*/{len(json)}"})
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, [{"dc_code": "GRM-BDS"}, {"dc_code": "CAR-KHR"}, {"dc_code": "STALE-1"}])
        if method == "DELETE" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, [], headers={"Content-Range": "*/1"})
        return _FakeResponse(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_session_request)

    exit_code = sync_mapping_xlsx.main([str(wb_path)])
    assert exit_code == 0

    out = capsys.readouterr().out
    assert "Rows read: 2" in out
    assert "Upserted:  2" in out
    assert "Deleted:   1" in out

    post_calls = [c for c in calls if c[0] == "POST" and c[1].endswith("/rest/v1/dc_mapping")]
    assert len(post_calls) == 1
    assert {r["dc_code"] for r in post_calls[0][3]} == {"GRM-BDS", "CAR-KHR"}
    delete_calls = [c for c in calls if c[0] == "DELETE" and c[1].endswith("/rest/v1/dc_mapping")]
    assert len(delete_calls) == 1
    assert delete_calls[0][2] == [("dc_code", "in.(STALE-1)")]


def test_escalation_intelligence_canonicalization_exclusion_trends_matrix_and_hub_detail(
    monkeypatch,
):
    from core.supabase_store import _resolve_category3_leg

    # 1. Helper & backward-compatible filter parsing checks
    assert SupabaseStore._parse_filter_values("eq.Foo") == {"Foo"}
    assert SupabaseStore._parse_filter_values("in.(A,B)") == {"A", "B"}
    assert _resolve_category3_leg("Disputing Pick Up Attempt") == "REVERSE"
    assert _resolve_category3_leg("Picked Up Not Delivered To WH") == "REVERSE"
    assert _resolve_category3_leg("delayed more than 3 business days") == "REVERSE"
    assert _resolve_category3_leg("Disputing Pick Up Attempt-RFR") == "REVERSE"
    assert _resolve_category3_leg("Promise Date Crossed Reached DC") == "FORWARD"
    assert _resolve_category3_leg("DELAYED_DELIVERY") == "FORWARD"
    assert _resolve_category3_leg("Prepaid Order/Tips/OCTRAI/Change not Ret") == "FORWARD"

    dc_mapping_data = [
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "Abdul Kuthush", "mensa_cl": "CL_North", "zone": "North"},
        {"dc_code": "GRM-DLF", "source_dc": "GUR", "mensa_al": "Abdul kuthush", "mensa_cl": "cl_north", "zone": "North"},
        {"dc_code": "BLR-DEX", "source_dc": "BLR", "mensa_al": "Abdul kuthush", "mensa_cl": "CL_South", "zone": "South"},
    ]
    # Dates span 2 ISO weeks: 2026-12-07 (Mon, W50) & 2026-12-14 (Mon, W51)
    task_1k_data = [
        {"report_date": "2026-12-07", "source_dc": "GUR", "ofd": 1000, "forward_task": 4, "ofp": 200, "reverse_task": 2},
        {"report_date": "2026-12-14", "source_dc": "GUR", "ofd": 3000, "forward_task": 6, "ofp": 300, "reverse_task": 0},
        {"report_date": "2026-12-14", "source_dc": "BLR", "ofd": 1000, "forward_task": 2, "ofp": 500, "reverse_task": 5},
    ]
    dexter_1k_data = [
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "ofd": 600, "forward_task": 3, "ofp": 100, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-DLF", "ofd": 400, "forward_task": 1, "ofp": 100, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "ofd": 3000, "forward_task": 6, "ofp": 300, "reverse_task": 0, "data_status": "OK"},
        {"report_date": "2026-12-14", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "ofd": 1000, "forward_task": 2, "ofp": 500, "reverse_task": 5, "data_status": "OK"},
    ]
    cat3_data = [
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret", "task_count": 3},
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-DLF", "category_3": "prepaid order/tips/octrai/change not ret", "task_count": 1},
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing Pick Up Attempt", "task_count": 2},
        # Delayed delivery rows -> MUST be strictly excluded everywhere
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Promise Date Crossed Reached DC", "task_count": 99},
        {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Delayed Delivery", "task_count": 50},
        {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "prepaid order/tips/octrai/change not ret", "task_count": 6},
        {"report_date": "2026-12-14", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "category_3": "Picked Up Not Delivered To WH", "task_count": 5},
    ]
    raw_data = [
        {"id": 101, "report_date": "2026-12-14", "region": "North", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret", "leg_flag": "FORWARD", "cts_cohort": "D0", "final_tracking_no": "TRK-101"},
        {"id": 102, "report_date": "2026-12-14", "region": "North", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Promise Date Crossed Reached DC", "leg_flag": "DELAYED_DELIVERY", "cts_cohort": "D1", "final_tracking_no": "TRK-102"},
        {"id": 103, "report_date": "2026-12-14", "region": "South", "source_dc": "BLR", "dexter": "BLR-DEX", "category_3": "Picked Up Not Delivered To WH", "leg_flag": "REVERSE", "cts_cohort": "D0", "final_tracking_no": "TRK-103"},
    ]

    def _filter_rows(rows: List[Dict[str, Any]], params: List[Tuple[str, str]]) -> List[Dict[str, Any]]:
        out = list(rows)
        for k, v in params:
            if k in ("select", "order", "limit", "offset"):
                continue
            if k == "report_date" and v.startswith("gte."):
                out = [r for r in out if r["report_date"] >= v[4:]]
            elif k == "report_date" and v.startswith("lte."):
                out = [r for r in out if r["report_date"] <= v[4:]]
            elif v.startswith("eq."):
                out = [r for r in out if str(r.get(k) or "") == v[3:]]
            elif v.startswith("neq."):
                out = [r for r in out if str(r.get(k) or "") != v[4:]]
            elif v.startswith("in.(") and v.endswith(")"):
                items = set(v[4:-1].split(","))
                out = [r for r in out if str(r.get(k) or "") in items]
        return out

    raw_calls: List[List[Tuple[str, str]]] = []

    def fake_session_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, list(dc_mapping_data))
        if method == "GET" and url.endswith("/rest/v1/e2e_task_per_1k"):
            return _FakeResponse(200, _filter_rows(task_1k_data, params or []))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
            return _FakeResponse(200, _filter_rows(dexter_1k_data, params or []))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_category_3"):
            return _FakeResponse(200, _filter_rows(cat3_data, params or []))
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            raw_calls.append(list(params or []))
            return _FakeResponse(200, _filter_rows(raw_data, params or []))
        return _FakeResponse(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_session_request)

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    # 2. Filters: canonicalized AL/CL, case-insensitive deduplicated categories, delayed excluded
    flt = store.get_e2e_filters(start_date="2026-12-07", end_date="2026-12-14")
    assert flt["als"] == ["Abdul Kuthush"]
    assert flt["cls"] == ["CL_North", "CL_South"]
    assert flt["categories"] == [
        "Delayed Delivery",
        "Disputing Pick Up Attempt",
        "Picked Up Not Delivered To WH",
        "Prepaid Order/Tips/OCTRAI/Change not Ret",
        "Promise Date Crossed Reached DC",
    ]

    # 3. Summary: weighted weekly/monthly trends, by_cl, by_al, top_category_3, delayed in cat3/forward
    res = store.get_escalation_summary(start_date="2026-12-07", end_date="2026-12-14")
    assert res["success"] is True
    assert res["summary"]["total_cat3_tasks"] == 166  # 17 + 99 + 50 delayed

    assert len(res["by_category_3"]) == 5
    assert res["by_category_3"][0] == {
        "category_3": "Promise Date Crossed Reached DC",
        "leg": "FORWARD",
        "is_delayed": True,
        "task_count": 99,
        "share_pct": 59.64,
        "dexter_count": 1,
    }
    assert {c["category_3"]: c["leg"] for c in res["by_category_3"]} == {
        "Prepaid Order/Tips/OCTRAI/Change not Ret": "FORWARD",
        "Delayed Delivery": "FORWARD",
        "Promise Date Crossed Reached DC": "FORWARD",
        "Picked Up Not Delivered To WH": "REVERSE",
        "Disputing Pick Up Attempt": "REVERSE",
    }

    assert len(res["weekly_trend"]) == 2
    w50, w51 = res["weekly_trend"]
    assert w50["week_key"] == "2026-W50"
    assert w50["week_label"] == "W50 (Dec 06–12)"
    assert w50["ofd"] == 1000 and w50["forward_task"] == 4
    assert w50["fwd_task_per_1k"] == 4.0
    assert w51["week_key"] == "2026-W51"
    assert w51["ofd"] == 4000 and w51["forward_task"] == 8
    # Exact weighted sum: (6 + 2) / (3000 + 1000) * 1000 = 2.0 (NOT average of 2.0 and 2.0 / unwt)
    assert w51["fwd_task_per_1k"] == 2.0
    assert w51["ofp"] == 800 and w51["reverse_task"] == 5
    assert w51["rev_task_per_1k"] == 6.25

    assert len(res["monthly_trend"]) == 1
    m = res["monthly_trend"][0]
    assert m["month_key"] == "2026-12"
    assert m["month_label"] == "Dec 2026"
    assert m["unique_source_dcs"] == 2
    assert m["unique_dexters"] == 3
    assert m["fwd_task_per_1k"] == 2.4  # 12 / 5000 * 1000

    assert len(res["by_al"]) == 1
    assert res["by_al"][0]["al"] == "Abdul Kuthush"
    assert res["by_al"][0]["regions"] == ["North", "South"]
    assert res["by_al"][0]["dexter_count"] == 3
    assert res["by_al"][0]["top_category_3"] == "Promise Date Crossed Reached DC"
    assert res["by_al"][0]["top_category_count"] == 99

    cl_map = {r["cl"]: r for r in res["by_cl"]}
    assert cl_map["CL_North"]["al_count"] == 1
    assert cl_map["CL_North"]["top_category_3"] == "Promise Date Crossed Reached DC"
    assert cl_map["CL_South"]["top_category_3"] == "Picked Up Not Delivered To WH"

    dc_map = {r["source_dc"]: r for r in res["by_source_dc"]}
    assert dc_map["GUR"]["dexter_count"] == 2
    assert dc_map["GUR"]["top_category_3"] == "Promise Date Crossed Reached DC"
    assert len(res["region_daily_trend"]) == 3
    assert len(res["cat3_daily_trend"]) == 2
    assert "Promise Date Crossed Reached DC" in str(res["cat3_daily_trend"])

    # 4. Case-insensitive AL & Category 3 + leg filtering
    res_rev = store.get_escalation_summary(
        start_date="2026-12-07",
        end_date="2026-12-14",
        filters={"al": "abdul kuthush", "leg": "REVERSE"},
    )
    assert res_rev["summary"]["total_forward_task"] == 0
    assert res_rev["summary"]["total_reverse_task"] == 7
    assert res_rev["summary"]["total_tasks"] == 7
    assert res_rev["summary"]["total_cat3_tasks"] == 7
    assert all(c["leg"] == "REVERSE" for c in res_rev["by_category_3"])

    res_cat_ci = store.get_escalation_summary(
        start_date="2026-12-07",
        end_date="2026-12-14",
        filters={"category_3": "prepaid order/tips/octrai/change not ret"},
    )
    assert res_cat_ci["summary"]["total_cat3_tasks"] == 10

    # 5. Matrix across dimensions & FastAPI routes
    mat_al = store.get_escalation_matrix(
        dimension="al", start_date="2026-12-07", end_date="2026-12-14"
    )
    assert mat_al["success"] is True
    assert mat_al["grand_total"] == 166
    assert mat_al["rows"][0]["entity"] == "Abdul Kuthush"
    assert "Promise Date Crossed Reached DC" in mat_al["columns"]

    hub = store.get_escalation_hub_detail(
        "GRM-BDS", start_date="2026-12-07", end_date="2026-12-14", raw_limit=50
    )
    assert hub["success"] is True
    assert hub["hub"]["al"] == "Abdul Kuthush"
    assert hub["hub"]["cl"] == "CL_North"
    assert hub["summary"]["total_ofd"] == 3600
    assert hub["summary"]["total_cat3_tasks"] == 160
    assert hub["raw_count"] == 2
    assert {r["final_tracking_no"] for r in hub["raw_rows"]} == {"TRK-101", "TRK-102"}
    assert "leg_flag" not in dict(raw_calls[-1])
    assert dict(raw_calls[-1])["order"] == "report_date.desc,id.desc"
    assert dict(raw_calls[-1])["limit"] == "50"

    # 6. Raw search with al/cl, cts_cohort (delayed rows included by default)
    raw_excl = store.query_raw_search(
        start_date="2026-12-14",
        end_date="2026-12-14",
        filters={"al": "abdul kuthush", "cts_cohort": "D0"},
    )
    assert [r["final_tracking_no"] for r in raw_excl] == ["TRK-101", "TRK-103"]
    assert raw_excl[0]["al"] == "Abdul Kuthush"

    raw_incl = store.query_raw_search(
        start_date="2026-12-14",
        end_date="2026-12-14",
        filters={"cl": "cl_north"},
        exclude_delayed=False,
    )
    assert {r["final_tracking_no"] for r in raw_incl} == {"TRK-101", "TRK-102"}

    # 7. FastAPI TestClient routes
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    assert client.get("/e2e-task/escalation-matrix").status_code == 403
    assert client.get("/e2e-task/escalation-hub-detail?dexter=GRM-BDS").status_code == 403

    r_sum_fwd = client.get(
        "/e2e-task/escalation-summary?start_date=2026-12-07&end_date=2026-12-14&leg=FORWARD",
        headers=headers,
    )
    assert r_sum_fwd.status_code == 200
    assert r_sum_fwd.json()["summary"]["total_forward_task"] == 12
    assert r_sum_fwd.json()["summary"]["total_reverse_task"] == 0

    r_mat = client.get(
        "/e2e-task/escalation-matrix?dimension=dexter&start_date=2026-12-07&end_date=2026-12-14&leg=REVERSE",
        headers=headers,
    )
    assert r_mat.status_code == 200
    assert r_mat.json()["grand_total"] == 7
    assert client.get("/e2e-task/escalation-matrix?dimension=invalid", headers=headers).status_code == 400

    r_hub = client.get(
        "/e2e-task/escalation-hub-detail?dexter=GRM-BDS&start_date=2026-12-07&end_date=2026-12-14&raw_limit=25",
        headers=headers,
    )
    assert r_hub.status_code == 200
    assert r_hub.json()["raw_count"] == 2
    assert client.get("/e2e-task/escalation-hub-detail", headers=headers).status_code == 422
    assert client.get("/e2e-task/escalation-hub-detail?dexter=%20", headers=headers).status_code == 400

    r_raw = client.get(
        "/e2e-task/raw-search?start_date=2026-12-14&end_date=2026-12-14&al=abdul%20kuthush&cts_cohort=D0&exclude_delayed=true",
        headers=headers,
    )
    assert r_raw.status_code == 200
    assert r_raw.json()["count"] == 2

    # Unconfigured -> 503 on new routes
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "")
    assert client.get("/e2e-task/escalation-matrix", headers=headers).status_code == 503
    assert client.get("/e2e-task/escalation-hub-detail?dexter=GRM-BDS", headers=headers).status_code == 503
    assert client.get("/e2e-task/escalation-trend", headers=headers).status_code == 503
    assert client.get("/e2e-task/escalation-backlog", headers=headers).status_code == 503


def test_escalation_trend_raw_search_upgrades_and_backlog(monkeypatch):
    unconf = SupabaseStore(url="", service_role_key="")
    assert unconf.get_escalation_trend()["success"] is False
    assert unconf.get_escalation_backlog()["success"] is False
    assert unconf.query_raw_search_with_count() == ([], 0)

    dc_mapping_data = [
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_North", "mensa_cl": "CL_North", "zone": "North"},
        {"dc_code": "BLR-DEX", "source_dc": "BLR", "mensa_al": "AL_South", "mensa_cl": "CL_South", "zone": "South"},
    ]
    dexter_1k_data = [
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "ofd": 1000, "forward_task": 4, "ofp": 200, "reverse_task": 2, "data_status": "OK"},
        {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "ofd": 3000, "forward_task": 6, "ofp": 300, "reverse_task": 3, "data_status": "OK"},
        {"report_date": "2026-12-14", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "ofd": 500, "forward_task": 1, "ofp": 100, "reverse_task": 1, "data_status": "Zero OFP"},
    ]
    cat3_data = [
        {"report_date": "2026-12-07", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret", "task_count": 4},
        {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing Pick Up Attempt", "task_count": 3},
        {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Promise Date Crossed Reached DC", "task_count": 99},
        {"report_date": "2026-12-14", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "category_3": "Picked Up Not Delivered To WH", "task_count": 2},
    ]
    raw_data = [
        {"id": 1, "report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret", "leg_flag": "FORWARD", "status_status": "Open", "cts_cohort": "High Friction", "item_mrp_value": 1500.0, "final_tracking_no": "TRK-A1", "fwd_tracking_no": "FWD-1", "rev_tracking_no": ""},
        {"id": 2, "report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Disputing Pick Up Attempt", "leg_flag": "REVERSE", "status_status": "Re-opened", "cts_cohort": "Trusted", "item_mrp_value": 3200.5, "final_tracking_no": "TRK-A2", "fwd_tracking_no": "", "rev_tracking_no": "REV-2"},
        {"id": 3, "report_date": "2026-12-13", "region": "North", "city": "Faridabad", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret", "leg_flag": "FORWARD", "status_status": "Confirmation Pending", "cts_cohort": "Fair", "item_mrp_value": None, "final_tracking_no": "TRK-A3", "fwd_tracking_no": "FWD-3", "rev_tracking_no": ""},
        {"id": 4, "report_date": "2026-12-13", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "BLR-DEX", "category_3": "Picked Up Not Delivered To WH", "leg_flag": "REVERSE", "status_status": "Closed", "cts_cohort": "Low Friction", "item_mrp_value": 900.0, "final_tracking_no": "TRK-B4", "fwd_tracking_no": "", "rev_tracking_no": "REV-4"},
        # Delayed row -> MUST be excluded everywhere
        {"id": 5, "report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "Promise Date Crossed Reached DC", "leg_flag": "DELAYED_DELIVERY", "status_status": "DelayedOnlyStatus", "cts_cohort": "Deboard", "item_mrp_value": 99999.0, "final_tracking_no": "TRK-DEL", "fwd_tracking_no": "", "rev_tracking_no": ""},
    ]

    def _apply_mock_postgrest(rows: List[Dict[str, Any]], params: List[Tuple[str, str]]) -> Tuple[List[Dict[str, Any]], int]:
        out = list(rows)
        order_val = None
        limit_val = None
        offset_val = 0
        for k, v in params:
            if k == "select":
                continue
            elif k == "order":
                order_val = v
            elif k == "limit":
                limit_val = int(v)
            elif k == "offset":
                offset_val = int(v)
            elif k == "report_date" and v.startswith("gte."):
                out = [r for r in out if r["report_date"] >= v[4:]]
            elif k == "report_date" and v.startswith("lte."):
                out = [r for r in out if r["report_date"] <= v[4:]]
            elif k == "or" and v.startswith("(") and v.endswith(")"):
                inner = v[1:-1]
                matched_rows = []
                clauses = inner.split(",")
                for r in out:
                    hit = False
                    for cl in clauses:
                        col, op_val = cl.split(".", 1)
                        if op_val.startswith("ilike.*") and op_val.endswith("*"):
                            needle = op_val[7:-1].casefold()
                            if needle in str(r.get(col) or "").casefold():
                                hit = True
                                break
                    if hit:
                        matched_rows.append(r)
                out = matched_rows
            elif v.startswith("eq."):
                out = [r for r in out if str(r.get(k) or "") == v[3:]]
            elif v.startswith("neq."):
                out = [r for r in out if str(r.get(k) or "") != v[4:]]
            elif v.startswith("in.(") and v.endswith(")"):
                items = set(v[4:-1].split(","))
                out = [r for r in out if str(r.get(k) or "") in items]

        if order_val == "item_mrp_value.desc.nullslast,report_date.desc":
            out.sort(
                key=lambda r: (
                    r.get("item_mrp_value") is None,
                    -(float(r["item_mrp_value"]) if r.get("item_mrp_value") is not None else 0.0),
                    r.get("report_date") or "",
                )
            )
        elif order_val == "report_date.desc,id.desc":
            out.sort(key=lambda r: (r.get("report_date") or "", r.get("id") or 0), reverse=True)

        total = len(out)
        if limit_val is not None:
            out = out[offset_val : offset_val + limit_val]
        return out, total

    raw_requests: List[Tuple[List[Tuple[str, str]], Optional[Dict[str, str]]]] = []
    cat3_requests: List[List[Tuple[str, str]]] = []

    def fake_session_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, list(dc_mapping_data))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
            rows, _ = _apply_mock_postgrest(dexter_1k_data, params or [])
            return _FakeResponse(200, rows)
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_category_3"):
            cat3_requests.append(list(params or []))
            rows, _ = _apply_mock_postgrest(cat3_data, params or [])
            return _FakeResponse(200, rows)
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            raw_requests.append((list(params or []), dict(headers or {}) if headers else None))
            rows, total = _apply_mock_postgrest(raw_data, params or [])
            resp_headers = {}
            if headers and "count=exact" in headers.get("Prefer", ""):
                resp_headers["Content-Range"] = f"0-{max(0, len(rows) - 1)}/{total}"
            return _FakeResponse(200, rows, headers=resp_headers)
        return _FakeResponse(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_session_request)

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    # 1. get_e2e_filters includes statuses & cts_cohorts from non-delayed rows (excludes DelayedOnlyStatus/Deboard)
    flt = store.get_e2e_filters(start_date="2026-12-07", end_date="2026-12-14")
    assert flt["statuses"] == ["Closed", "Confirmation Pending", "DelayedOnlyStatus", "Open", "Re-opened"]
    assert flt["cts_cohorts"] == ["Deboard", "Fair", "High Friction", "Low Friction", "Trusted"]
    raw_sel = dict(raw_requests[-1][0])["select"]
    assert raw_sel == "status_status,cts_cohort,leg_flag"
    assert dict(raw_requests[-1][0])["limit"] == "1000"  # first page of 2000 limit (<1000 returned)

    # 2. get_escalation_trend (scoped by AL, weighted sums, with and without cat3)
    trend = store.get_escalation_trend(
        start_date="2026-12-07",
        end_date="2026-12-14",
        filters={"al": "AL_North"},
        include_cat3=True,
    )
    assert trend["success"] is True
    assert trend["summary"]["total_ofd"] == 4000
    assert trend["summary"]["total_forward_task"] == 10
    assert trend["summary"]["fwd_task_per_1k"] == 2.5
    assert trend["summary"]["total_reverse_task"] == 5
    assert trend["summary"]["total_cat3_tasks"] == 106
    assert len(trend["daily_trend"]) == 2
    assert len(trend["weekly_trend"]) == 2
    assert len(trend["monthly_trend"]) == 1
    assert trend["monthly_trend"][0]["fwd_task_per_1k"] == 2.5
    assert [c["category_3"] for c in trend["by_category_3"]] == [
        "Promise Date Crossed Reached DC",
        "Prepaid Order/Tips/OCTRAI/Change not Ret",
        "Disputing Pick Up Attempt",
    ]
    assert len(trend["cat3_daily_trend"]) == 2
    assert dict(cat3_requests[-1])["order"] == "report_date.asc,dexter.asc,category_3.asc"

    trend_cat3 = store.get_escalation_trend(
        start_date="2026-12-07",
        end_date="2026-12-14",
        filters={"al": "AL_North", "category_3": "Disputing Pick Up Attempt"},
        include_cat3=True,
    )
    assert [c["category_3"] for c in trend_cat3["by_category_3"]] == ["Disputing Pick Up Attempt"]
    assert trend_cat3["summary"]["total_cat3_tasks"] == sum(
        c["task_count"] for c in trend_cat3["by_category_3"]
    )
    assert all(
        "Prepaid Order/Tips/OCTRAI/Change not Ret" not in d["counts"]
        for d in trend_cat3["cat3_daily_trend"]
    )

    cat3_calls_before = len(cat3_requests)
    trend_nocat = store.get_escalation_trend(
        start_date="2026-12-07",
        end_date="2026-12-14",
        filters={"al": "AL_North"},
        include_cat3=False,
    )
    assert len(cat3_requests) == cat3_calls_before
    assert trend_nocat["by_category_3"] == []
    assert trend_nocat["cat3_daily_trend"] == []
    assert trend_nocat["summary"]["total_cat3_tasks"] == 0

    # 3. query_raw_search upgrades: q, sort_by, total_count (DB exact & AL/CL fallback)
    rows_q, tot_q = store.query_raw_search_with_count(
        start_date="2026-12-13",
        end_date="2026-12-14",
        q="gur(gaon),",  # strips ,() -> gurgaon -> matches city Gurgaon
        sort_by="item_mrp_value",
        limit=1,
        offset=0,
    )
    assert tot_q == 3
    assert len(rows_q) == 1
    assert rows_q[0]["final_tracking_no"] == "TRK-DEL"  # delayed row included, 99999 > 3200.5
    assert raw_requests[-1][1] == {"Prefer": "count=exact"}
    assert dict(raw_requests[-1][0])["order"] == "item_mrp_value.desc.nullslast,report_date.desc"
    assert ("or", "(final_tracking_no.ilike.*gurgaon*,fwd_tracking_no.ilike.*gurgaon*,rev_tracking_no.ilike.*gurgaon*,category_3.ilike.*gurgaon*,dexter.ilike.*gurgaon*,source_dc.ilike.*gurgaon*,city.ilike.*gurgaon*,agent_name.ilike.*gurgaon*,casper_fhr_id.ilike.*gurgaon*)") in raw_requests[-1][0]

    # Nulls last when sorting by item_mrp_value
    rows_mrp = store.query_raw_search(
        start_date="2026-12-13",
        end_date="2026-12-14",
        sort_by="item_mrp_value",
        limit=10,
    )
    assert [r["final_tracking_no"] for r in rows_mrp] == ["TRK-DEL", "TRK-A2", "TRK-A1", "TRK-B4", "TRK-A3"]

    # AL filter path computes exact total_count = len(all_filtered)
    rows_al, tot_al = store.query_raw_search_with_count(
        start_date="2026-12-13",
        end_date="2026-12-14",
        filters={"al": "AL_North"},
        sort_by="item_mrp_value",
        limit=1,
        offset=1,
    )
    assert tot_al == 4
    assert [r["final_tracking_no"] for r in rows_al] == ["TRK-A2"]

    # 4. get_escalation_backlog
    backlog = store.get_escalation_backlog(start_date="2026-12-13", end_date="2026-12-14")
    assert backlog["success"] is True
    assert backlog["total_rows"] == 5
    assert backlog["total_open"] == 4  # Open + Re-opened + Confirmation Pending + DelayedOnlyStatus
    assert backlog["total_reopened"] == 1
    assert backlog["total_closed"] == 1
    assert backlog["open_pct"] == 80.0
    assert backlog["total_mrp_at_risk"] == pytest.approx(104699.5)  # 1500.0 + 3200.5 + 0.0 + 99999 (Closed 900 excluded)
    assert len(backlog["by_status"]) == 5
    assert len(backlog["by_cohort"]) == 5
    assert backlog["by_al_backlog"][0]["al"] == "AL_North"
    assert backlog["by_al_backlog"][0]["open_count"] == 4
    assert backlog["by_source_dc_backlog"][0]["source_dc"] == "GUR"
    assert backlog["by_category_3_backlog"][0]["category_3"] == "Prepaid Order/Tips/OCTRAI/Change not Ret"

    # Scoped backlog by region
    backlog_south = store.get_escalation_backlog(
        start_date="2026-12-13", end_date="2026-12-14", filters={"region": "South"}
    )
    assert backlog_south["total_rows"] == 1
    assert backlog_south["total_open"] == 0
    assert backlog_south["total_closed"] == 1
    assert backlog_south["total_mrp_at_risk"] == 0.0

    # 5. FastAPI TestClient routes for new endpoints
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    assert client.get("/e2e-task/escalation-trend").status_code == 403
    assert client.get("/e2e-task/escalation-backlog").status_code == 403

    r_trend = client.get(
        "/e2e-task/escalation-trend?start_date=2026-12-07&end_date=2026-12-14&al=AL_North&include_cat3=true",
        headers=headers,
    )
    assert r_trend.status_code == 200
    assert r_trend.json()["summary"]["total_ofd"] == 4000

    r_raw = client.get(
        "/e2e-task/raw-search?start_date=2026-12-13&end_date=2026-12-14&q=gurgaon&sort_by=item_mrp_value&limit=1",
        headers=headers,
    )
    assert r_raw.status_code == 200
    assert r_raw.json()["count"] == 1
    assert r_raw.json()["total_count"] == 3
    assert r_raw.json()["rows"][0]["final_tracking_no"] == "TRK-DEL"

    r_backlog = client.get(
        "/e2e-task/escalation-backlog?start_date=2026-12-13&end_date=2026-12-14",
        headers=headers,
    )
    assert r_backlog.status_code == 200
    assert r_backlog.json()["total_open"] == 4
    assert r_backlog.json()["total_mrp_at_risk"] == pytest.approx(104699.5)


def test_ttl_cache_hit_invalidation_and_singleton_store(monkeypatch):
    from core.supabase_store import get_supabase_store

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    assert store._analytics_cache_ttl == 300.0
    https_adapter = store._session.get_adapter("https://demo.supabase.co")
    assert https_adapter._pool_connections == 16
    assert https_adapter._pool_maxsize == 16

    state = {
        "mapping": [
            {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_One", "mensa_cl": "CL_One", "zone": "North"}
        ],
        "dexter": [
            {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "ofd": 1000, "forward_task": 2, "ofp": 200, "reverse_task": 1, "data_status": "OK"}
        ],
        "task_1k": [
            {"report_date": "2026-12-14", "source_dc": "GUR", "ofd": 1000, "forward_task": 2, "ofp": 200, "reverse_task": 1}
        ],
        "cat3": [
            {"report_date": "2026-12-14", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "FWD_Alpha", "task_count": 2}
        ],
        "raw": [
            {"id": 1, "report_date": "2026-12-14", "region": "North", "source_dc": "GUR", "dexter": "GRM-BDS", "category_3": "FWD_Alpha", "leg_flag": "FORWARD", "status_status": "Open", "cts_cohort": "D0", "item_mrp_value": 500.0, "final_tracking_no": "TRK-1"}
        ],
        "get_calls": 0,
    }

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET":
            state["get_calls"] += 1
            if url.endswith("/rest/v1/dc_mapping"):
                return _FakeResponse(200, list(state["mapping"]))
            if url.endswith("/rest/v1/e2e_task_per_1k"):
                return _FakeResponse(200, list(state["task_1k"]))
            if url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
                return _FakeResponse(200, list(state["dexter"]))
            if url.endswith("/rest/v1/e2e_dexter_category_3"):
                return _FakeResponse(200, list(state["cat3"]))
            if url.endswith("/rest/v1/e2e_raw_data"):
                return _FakeResponse(200, list(state["raw"]))
        return _FakeResponse(200, [], headers={"Content-Range": "*/1"})

    monkeypatch.setattr(store._session, "request", fake_request)

    # 1. Repeat calls hit 300s TTL cache (0 extra GETs), including normalized date aliases
    f1 = store.get_e2e_filters("14-12-2026", "14-12-2026")
    calls_after_first_filters = state["get_calls"]
    f2 = store.get_e2e_filters("2026-12-14", "2026-12-14")
    assert f1 == f2
    assert state["get_calls"] == calls_after_first_filters

    s1 = store.get_escalation_summary("2026-12-14", "2026-12-14")
    m1 = store.get_escalation_matrix("region", "2026-12-14", "2026-12-14")
    t1 = store.get_escalation_trend("2026-12-14", "2026-12-14")
    b1 = store.get_escalation_backlog("2026-12-14", "2026-12-14")
    calls_before_repeat = state["get_calls"]

    assert store.get_escalation_summary("14-12-2026", "14-12-2026") == s1
    assert store.get_escalation_matrix("region", "14-12-2026", "14-12-2026") == m1
    assert store.get_escalation_trend("14-12-2026", "14-12-2026") == t1
    assert store.get_escalation_backlog("14-12-2026", "14-12-2026") == b1
    assert state["get_calls"] == calls_before_repeat

    # 2. Mutating data + calling clear_analytics_cache() / sync_dc_mapping() / record_ingest_run() invalidates immediately
    state["dexter"][0]["forward_task"] = 9
    assert store.get_escalation_summary("2026-12-14", "2026-12-14")["summary"]["total_forward_task"] == 2
    store.clear_analytics_cache()
    assert store.get_escalation_summary("2026-12-14", "2026-12-14")["summary"]["total_forward_task"] == 9

    state["mapping"][0]["mensa_al"] = "AL_Updated"
    store.sync_dc_mapping(
        [{"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_Updated", "mensa_cl": "CL_One", "zone": "North"}],
        replace_all=False,
    )
    assert store.get_e2e_filters("2026-12-14", "2026-12-14")["als"] == ["AL_Updated"]

    state["dexter"][0]["forward_task"] = 12
    store.record_ingest_run("2026-12-14", {"task_per_1k": 1})
    assert store.get_escalation_summary("2026-12-14", "2026-12-14")["summary"]["total_forward_task"] == 12

    # 3. Routes singleton reuse, env-change invalidation, and /l4d/mapping/sync + /clear-cache invalidation
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", lambda self, *a, **kw: fake_request(*a, **kw))

    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}

    singleton_a = get_supabase_store()
    assert get_supabase_store() is singleton_a

    r1 = client.get("/e2e-task/escalation-summary?start_date=2026-12-14&end_date=2026-12-14", headers=headers)
    assert r1.status_code == 200
    assert r1.json()["summary"]["total_forward_task"] == 12
    route_calls_1 = state["get_calls"]

    state["dexter"][0]["forward_task"] = 15
    r2 = client.get("/e2e-task/escalation-summary?start_date=2026-12-14&end_date=2026-12-14", headers=headers)
    assert r2.status_code == 200
    assert r2.json()["summary"]["total_forward_task"] == 12  # served from singleton TTL cache
    assert state["get_calls"] == route_calls_1

    # POST /l4d/mapping/sync invalidates singleton cache
    r_sync = client.post(
        "/l4d/mapping/sync",
        headers=headers,
        json={"rows": [{"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_Updated", "mensa_cl": "CL_One"}], "replace_all": False},
    )
    assert r_sync.status_code == 200
    r3 = client.get("/e2e-task/escalation-summary?start_date=2026-12-14&end_date=2026-12-14", headers=headers)
    assert r3.json()["summary"]["total_forward_task"] == 15

    # POST /clear-cache invalidates singleton cache
    state["dexter"][0]["forward_task"] = 21
    assert client.post("/clear-cache", headers=headers).status_code == 200
    r4 = client.get("/e2e-task/escalation-summary?start_date=2026-12-14&end_date=2026-12-14", headers=headers)
    assert r4.json()["summary"]["total_forward_task"] == 21

    # Env change recreates singleton cleanly
    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://other.supabase.co")
    singleton_b = get_supabase_store()
    assert singleton_b is not singleton_a
    assert singleton_b.url == "https://other.supabase.co"


def test_parallel_paginated_get_ordering_and_wave_fallback(monkeypatch):
    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    all_rows = [{"id": i, "seq": i} for i in range(3250)]

    seen_offsets: List[Tuple[int, int, Optional[str]]] = []

    def fake_request_exact(method, url, params=None, json=None, headers=None, timeout=None):
        p = dict(params or [])
        off = int(p["offset"])
        lim = int(p["limit"])
        prefer = (headers or {}).get("Prefer")
        seen_offsets.append((off, lim, prefer))
        # Simulate slight out-of-order network latency for higher offsets
        if off == 1000:
            time.sleep(0.03)
        elif off == 2000:
            time.sleep(0.01)
        page = all_rows[off : off + lim]
        resp_headers = {}
        if prefer and "count=exact" in prefer:
            resp_headers["Content-Range"] = f"{off}-{off + len(page) - 1}/{len(all_rows)}"
        return _FakeResponse(200, page, headers=resp_headers)

    monkeypatch.setattr(store._session, "request", fake_request_exact)
    fetched = store._paginated_get("e2e_raw_data", params=[("select", "id,seq")], limit=10000, offset=0)
    assert len(fetched) == 3250
    assert [r["seq"] for r in fetched] == list(range(3250))
    assert seen_offsets[0] == (0, 1000, "count=exact")
    assert {off for off, _, _ in seen_offsets} == {0, 1000, 2000, 3000}

    # Without Content-Range total: parallel waves of 6 stop cleanly on partial page
    wave_rows = [{"id": i, "seq": i} for i in range(2400)]
    wave_offsets: List[int] = []

    def fake_request_no_count(method, url, params=None, json=None, headers=None, timeout=None):
        p = dict(params or [])
        off = int(p["offset"])
        lim = int(p["limit"])
        wave_offsets.append(off)
        if off == 1000:
            time.sleep(0.02)
        return _FakeResponse(200, wave_rows[off : off + lim])

    monkeypatch.setattr(store._session, "request", fake_request_no_count)
    fetched_wave = store._paginated_get("e2e_raw_data", params=[("select", "id,seq")], limit=10000, offset=0)
    assert [r["seq"] for r in fetched_wave] == list(range(2400))
    assert wave_offsets[0] == 0
    assert 1000 in wave_offsets and 2000 in wave_offsets


def test_raw_search_case_insensitive_category_3_and_al_cl_pushdown(monkeypatch):
    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")

    dc_mapping_data = [
        {"dc_code": "GRM-BDS", "source_dc": "GUR", "mensa_al": "AL_North", "mensa_cl": "CL_North", "zone": "North"},
        {"dc_code": "BLR-DEX", "source_dc": "BLR", "mensa_al": "AL_South", "mensa_cl": "CL_South", "zone": "South"},
    ]

    # 5,500 newer AL_South rows + 2 older AL_North rows (one with underscore category_3, one with slash category_3)
    raw_rows: List[Dict[str, Any]] = [
        {
            "id": 10000 - i,
            "report_date": "2026-12-16",
            "source_dc": "BLR",
            "dexter": "BLR-DEX",
            "category_3": "FWDXAlpha" if i == 0 else "Other Cat",
            "leg_flag": "FORWARD",
            "final_tracking_no": f"TRK-S-{i}",
        }
        for i in range(5500)
    ]
    raw_rows.extend(
        [
            {
                "id": 2,
                "report_date": "2026-12-10",
                "source_dc": "GUR",
                "dexter": "GRM-BDS",
                "category_3": "FWD_Alpha",
                "leg_flag": "FORWARD",
                "final_tracking_no": "TRK-N-2",
            },
            {
                "id": 1,
                "report_date": "2026-12-09",
                "source_dc": "GUR",
                "dexter": "GRM-BDS",
                "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret",
                "leg_flag": "FORWARD",
                "final_tracking_no": "TRK-N-1",
            },
        ]
    )

    def _ilike_to_regex(pattern: str) -> re.Pattern:
        # Simulate Postgres ILIKE with '\' escape and PostgREST '*' -> '%'
        p = pattern.replace("*", "%")
        regex_parts: List[str] = ["^"]
        idx = 0
        while idx < len(p):
            ch = p[idx]
            if ch == "\\" and idx + 1 < len(p):
                regex_parts.append(re.escape(p[idx + 1]))
                idx += 2
            elif ch == "%":
                regex_parts.append(".*")
                idx += 1
            elif ch == "_":
                regex_parts.append(".")
                idx += 1
            else:
                regex_parts.append(re.escape(ch))
                idx += 1
        regex_parts.append("$")
        return re.compile("".join(regex_parts), re.IGNORECASE)

    def _split_or_clauses(expr: str) -> List[str]:
        clauses: List[str] = []
        buf: List[str] = []
        in_quotes = False
        esc = False
        for ch in expr:
            if esc:
                buf.append(ch)
                esc = False
            elif in_quotes and ch == "\\":
                esc = True
            elif ch == '"':
                in_quotes = not in_quotes
            elif ch == "," and not in_quotes:
                clauses.append("".join(buf))
                buf = []
            else:
                buf.append(ch)
        if buf:
            clauses.append("".join(buf))
        return clauses

    raw_requests: List[List[Tuple[str, str]]] = []

    def fake_request(method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, list(dc_mapping_data))
        if method == "GET" and url.endswith("/rest/v1/e2e_raw_data"):
            p_list = list(params or [])
            raw_requests.append(p_list)
            out = list(raw_rows)
            limit_val = None
            offset_val = 0
            for k, v in p_list:
                if k == "select":
                    continue
                elif k == "order":
                    continue
                elif k == "limit":
                    limit_val = int(v)
                elif k == "offset":
                    offset_val = int(v)
                elif k == "or" and v.startswith("(") and v.endswith(")"):
                    clauses = _split_or_clauses(v[1:-1])
                    matched = []
                    for r in out:
                        hit = False
                        for cl in clauses:
                            col, op_val = cl.split(".", 1)
                            if op_val.startswith("ilike."):
                                rx = _ilike_to_regex(op_val[6:])
                                if rx.match(str(r.get(col) or "")):
                                    hit = True
                                    break
                        if hit:
                            matched.append(r)
                    out = matched
                elif v.startswith("ilike."):
                    rx = _ilike_to_regex(v[6:])
                    out = [r for r in out if rx.match(str(r.get(k) or ""))]
                elif v.startswith("eq."):
                    out = [r for r in out if str(r.get(k) or "") == v[3:]]
                elif v.startswith("neq."):
                    out = [r for r in out if str(r.get(k) or "") != v[4:]]
                elif v.startswith("in.(") and v.endswith(")"):
                    items = set(v[4:-1].split(","))
                    out = [r for r in out if str(r.get(k) or "") in items]
            total = len(out)
            if limit_val is not None:
                out = out[offset_val : offset_val + limit_val]
            resp_headers = {}
            if headers and "count=exact" in headers.get("Prefer", ""):
                resp_headers["Content-Range"] = f"0-{max(0, len(out) - 1)}/{total}"
            return _FakeResponse(200, out, headers=resp_headers)
        return _FakeResponse(200, [])

    monkeypatch.setattr(store._session, "request", fake_request)

    # 1. Case-insensitive single category_3 with '_' escaping (must match FWD_Alpha, NOT FWDXAlpha!)
    rows_cat_single, tot_cat_single = store.query_raw_search_with_count(
        filters={"category_3": "eq.fwd_alpha"}
    )
    assert tot_cat_single == 1
    assert [r["final_tracking_no"] for r in rows_cat_single] == ["TRK-N-2"]

    # 2. Case-insensitive multi-value category_3
    rows_cat_multi, tot_cat_multi = store.query_raw_search_with_count(
        filters={"category_3": ["fwd_alpha", "prepaid order/tips/octrai/change not ret"]}
    )
    assert tot_cat_multi == 2
    assert {r["final_tracking_no"] for r in rows_cat_multi} == {"TRK-N-2", "TRK-N-1"}

    # 3. AL pushdown finds older tickets beyond newest 5,000 rows & reports exact total_count
    raw_requests.clear()
    rows_al, tot_al = store.query_raw_search_with_count(filters={"al": "al_north"})
    assert tot_al == 2
    assert [r["final_tracking_no"] for r in rows_al] == ["TRK-N-2", "TRK-N-1"]
    assert ("source_dc", "in.(GUR)") in raw_requests[0]


def test_escalation_hub_weekly_dimensions_and_wow_deltas(monkeypatch):
    dc_mapping_data = [
        {"dc_code": "H-CHRON", "source_dc": "GUR", "mensa_al": "AL_A", "mensa_cl": "CL_1", "zone": "North"},
        {"dc_code": "H-NEW", "source_dc": "GUR", "mensa_al": "AL_A", "mensa_cl": "CL_1", "zone": "North"},
        {"dc_code": "H-REC", "source_dc": "BLR", "mensa_al": "AL_B", "mensa_cl": "CL_1", "zone": "South"},
        {"dc_code": "H-ZERO", "source_dc": "BLR", "mensa_al": "AL_B", "mensa_cl": "CL_1", "zone": "South"},
    ]
    dexter_rows = [
        # W50 (2026-12-07..13) — 2 days
        {"report_date": "2026-12-08", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "H-CHRON", "ofd": 1000, "forward_task": 3, "ofp": 200, "reverse_task": 2, "data_status": "OK"},
        {"report_date": "2026-12-09", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "H-CHRON", "ofd": 1000, "forward_task": 5, "ofp": 300, "reverse_task": 1, "data_status": "OK"},
        {"report_date": "2026-12-08", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "H-NEW", "ofd": 1000, "forward_task": 1, "ofp": 200, "reverse_task": 0, "data_status": "OK"},
        {"report_date": "2026-12-08", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "H-REC", "ofd": 1000, "forward_task": 4, "ofp": 200, "reverse_task": 0, "data_status": "OK"},
        {"report_date": "2026-12-08", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "H-ZERO", "ofd": 0, "forward_task": 0, "ofp": 0, "reverse_task": 0, "data_status": "Zero OFD & OFP"},
        # W51 (2026-12-14..20) — 1 day
        {"report_date": "2026-12-18", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "H-CHRON", "ofd": 1000, "forward_task": 5, "ofp": 200, "reverse_task": 2, "data_status": "OK"},
        {"report_date": "2026-12-18", "region": "North", "city": "Gurgaon", "source_dc": "GUR", "dexter": "H-NEW", "ofd": 1000, "forward_task": 4, "ofp": 200, "reverse_task": 0, "data_status": "OK"},
        {"report_date": "2026-12-18", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "H-REC", "ofd": 1000, "forward_task": 1, "ofp": 200, "reverse_task": 0, "data_status": "OK"},
        {"report_date": "2026-12-18", "region": "South", "city": "Bangalore", "source_dc": "BLR", "dexter": "H-ZERO", "ofd": 0, "forward_task": 0, "ofp": 0, "reverse_task": 0, "data_status": "Zero OFD & OFP"},
    ]

    def fake_request(self, method, url, params=None, json=None, headers=None, timeout=None):
        if method == "GET" and url.endswith("/rest/v1/dc_mapping"):
            return _FakeResponse(200, list(dc_mapping_data))
        if method == "GET" and url.endswith("/rest/v1/e2e_dexter_task_per_1k"):
            return _FakeResponse(200, list(dexter_rows))
        return _FakeResponse(200, [])

    monkeypatch.setattr("core.supabase_store.SUPABASE_URL", "https://demo.supabase.co")
    monkeypatch.setattr("core.supabase_store.SUPABASE_SERVICE_ROLE_KEY", "service-key")
    monkeypatch.setattr(requests.Session, "request", fake_request)

    store = SupabaseStore(url="https://demo.supabase.co", service_role_key="service-key")
    res = store.get_escalation_hub_weekly(
        dimension="dexter", start_date="2026-12-07", end_date="2026-12-20"
    )
    assert res["success"] is True
    assert [w["week_key"] for w in res["weeks"]] == ["2026-W50", "2026-W51"]
    assert res["weeks"][0]["start_date"] == "2026-12-06"
    assert res["weeks"][0]["end_date"] == "2026-12-12"
    assert res["weeks"][1]["start_date"] == "2026-12-13"
    assert res["weeks"][1]["end_date"] == "2026-12-19"
    # Verify Sunday 2026-12-13 rolls into Sun-Sat W51, NOT Mon-Sun W50
    from datetime import date as _date

    sun_w51 = store._sun_sat_week_info(_date(2026, 12, 13))
    assert sun_w51[0] == "2026-W51"
    assert sun_w51[3].isoformat() == "2026-12-13"
    assert sun_w51[4].isoformat() == "2026-12-19"
    assert res["weeks"][0]["days_count"] == 2
    assert res["weeks"][0]["calendar_days"] == 7
    assert res["weeks"][1]["days_count"] == 1

    by_hub = {r["entity"]: r for r in res["rows"]}
    chron = by_hub["H-CHRON"]
    # Weighted W50 Fwd EI = (3+5)/(1000+1000)*1000 = 4.0, W51 = 5.0 -> delta +1.0
    assert chron["weeks"]["2026-W50"]["fwd_task_per_1k"] == 4.0
    assert chron["weeks"]["2026-W51"]["fwd_task_per_1k"] == 5.0
    assert chron["wow_fwd_delta"] == 1.0
    assert chron["breach_status"] == "chronic"
    assert chron["trend_dir"] == "worsening"
    assert chron["breach_weeks"] == 2

    new_b = by_hub["H-NEW"]
    assert new_b["breach_status"] == "new_breach"
    assert new_b["wow_fwd_delta"] == 3.0

    rec = by_hub["H-REC"]
    assert rec["breach_status"] == "recovered"
    assert rec["trend_dir"] == "improving"
    assert rec["wow_fwd_delta"] == -3.0

    zero = by_hub["H-ZERO"]
    assert zero["total_fwd_ei"] is None
    assert zero["weeks"]["2026-W50"]["fwd_task_per_1k"] is None
    assert zero["wow_fwd_delta"] is None
    assert zero["trend_dir"] == "no_data"

    # AL rollup dimension
    res_al = store.get_escalation_hub_weekly(
        dimension="al", start_date="2026-12-07", end_date="2026-12-20"
    )
    assert {r["entity"] for r in res_al["rows"]} == {"AL_A", "AL_B"}
    al_a = {r["entity"]: r for r in res_al["rows"]}["AL_A"]
    assert al_a["source_dc_count"] == 1
    assert al_a["dexter_count"] == 2

    # FastAPI route auth + invalid dimension + happy path
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}
    assert client.get("/e2e-task/escalation-hub-weekly").status_code == 403
    assert client.get("/e2e-task/escalation-hub-weekly?dimension=bad", headers=headers).status_code == 400
    r_ok = client.get(
        "/e2e-task/escalation-hub-weekly?dimension=source_dc&start_date=2026-12-07&end_date=2026-12-20",
        headers=headers,
    )
    assert r_ok.status_code == 200
    assert {r["entity"] for r in r_ok.json()["rows"]} == {"GUR", "BLR"}




