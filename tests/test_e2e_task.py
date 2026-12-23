import io
import sys
import time
from pathlib import Path

import openpyxl
import pytest
from fastapi.testclient import TestClient

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from app import create_app
from config.settings import CACHE_DIR, REQUIRED_API_KEY
from generators.conversion_report_generator import generate_conversion_report
from generators.e2e_task_generator import (
    DC_TASK_PER_1K_COLUMNS,
    DEXTER_TASK_PER_1K_COLUMNS,
    RAW_REQUIRED_COLUMNS,
    build_dexter_category_3,
    build_dexter_task_per_1k,
    build_source_dc_task_per_1k,
    extract_e2e_task_report_date,
    extract_filtered_raw_data,
    generate_e2e_task_report,
)


def _make_workbook_bytes(sheets: dict) -> bytes:
    """Build an in-memory .xlsx workbook from {sheet_name: [row_lists]}."""
    wb = openpyxl.Workbook()
    first = True
    for name, rows in sheets.items():
        if first:
            ws = wb.active
            ws.title = name
            first = False
        else:
            ws = wb.create_sheet(title=name)
        for r in rows:
            ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _write_workbook(path: Path, sheets: dict) -> Path:
    path.write_bytes(_make_workbook_bytes(sheets))
    return path


def _poll_job_done(client: TestClient, job_id: str, headers: dict, timeout_iters: int = 60) -> dict:
    job_data = None
    for _ in range(timeout_iters):
        resp = client.get(f"/job/{job_id}", headers=headers)
        assert resp.status_code == 200
        job_data = resp.json()
        if job_data["status"] in ("done", "error"):
            break
        time.sleep(0.1)
    assert job_data is not None
    assert job_data["status"] == "done", f"Job {job_id} failed: {job_data}"
    return job_data


def _build_synthetic_task_sheets(raw_sheet_name: str = "Raw_Export_Dec16") -> dict:
    """
    Synthetic E2E Task workbook covering:
    - GUR-SNC raw Source_DC -> canonical GUR via D-1 Dexter_View (Dexter=GRM-BDS)
    - GUR self-delivery tasks without Dexter_View row -> No Self OFD/OFP
    - GUI / JPN with OFD > 0 and OFP == 0 -> Zero OFP
    - Category ordering across FORWARD, REVERSE, DELAYED_DELIVERY
    - Extra non-required columns to verify 19-column filtering
    """
    task_per_1k = [
        ["Date", "Region", "Source_DC", "OFD", "Forward_Task", "Fwd_Task_per_1k", "OFP", "Reverse_Task", "Rev_Task_per_1k"],
        ["16-12-2026", "North", "GUR", 1000, 3, 3.0, 200, 1, 5.0],
        ["16-12-2026", "West", "GUI", 500, 1, 2.0, 0, 0, 0.0],
    ]

    raw_headers = [
        "extra_col_before",
        "category_3",
        "t_created_date",
        "leg_flag",
        "rev_tracking_no",
        "fwd_tracking_no",
        "status_status",
        "Source_DC",
        "Region",
        "Manager",
        "City",
        "GM",
        "AL",
        "CL",
        "Cluster",
        "cts_cohort",
        "item_mrp_value",
        "Final_Tracking_No",
        "Dexter",
        "city_name_fk",
        "extra_col_after",
    ]

    def _raw_row(cat3, leg, src_dc, region, city, al, cl, dexter, trk):
        return [
            "DROP_ME",
            cat3,
            "2026-12-16 10:30:00",
            leg,
            trk if leg == "REVERSE" else None,
            trk if leg != "REVERSE" else None,
            "OPEN",
            src_dc,
            region,
            "MGR1",
            city,
            "GM1",
            al,
            cl,
            "CLST1",
            "D-1",
            499,
            trk,
            dexter,
            city,
            "DROP_TOO",
        ]

    raw_rows = [
        raw_headers,
        # GRM-BDS appears in raw with GUR-SNC; canonical Source_DC comes from Dexter_View ("GUR")
        _raw_row("FWD_Alpha", "FORWARD", "GUR", "North", "Gurgaon", "AL_N", "CL_N", "GRM-BDS", "TRK001"),
        _raw_row("FWD_Beta", "FORWARD", "GUR-SNC", "North", "Gurgaon", "AL_N", "CL_N", "GRM-BDS", "TRK002"),
        _raw_row("REV_Zeta", "REVERSE", "GUR-SNC", "North", "Gurgaon", "AL_N", "CL_N", "GRM-BDS", "TRK003"),
        _raw_row("DEL_Omega", "DELAYED_DELIVERY", "GUR-SNC", "North", "Gurgaon", "AL_N", "CL_N", "GRM-BDS", "TRK004"),
        # GUR self-delivery (not present in Dexter_View -> No Self OFD/OFP)
        _raw_row("FWD_Beta", "FORWARD", "GUR", "North", "Gurgaon", "AL_N", "CL_N", "GUR", "TRK005"),
        # GUI and JPN Dexter rows (in Dexter_View with OFP=0 -> Zero OFP)
        _raw_row("FWD_Alpha", "FORWARD", "GUI", "West", "Gandhidham", "AL_W", "CL_W", "GUI-DEX", "TRK006"),
        _raw_row("FWD_Alpha", "FORWARD", "JPN", "North", "Jaipur", "AL_N2", "CL_N2", "JPN-DEX", "TRK007"),
    ]

    return {
        "task_per_1k": task_per_1k,
        raw_sheet_name: raw_rows,
    }


def _build_synthetic_conversion_tracker_sheets() -> dict:
    """Raw Conversion Tracker with E2E_DC, Agent_view, and E2E_Dexter."""
    e2e_dc = [
        [
            "Source_DC", "L4D", "#Stores", "OFP", "Picked-up", "OFD", "Success_Del",
            "Succ_pickup%", "Succ_del%", "Productivity", "OFD_COD", "OFD_PP",
            "cod_del_update", "pp_del_update", "COD_Succ_del%", "PP_Succ_del%",
        ],
        ["GUR", 10, 2, 200, 180, 500, 460, 0.90, 0.92, 14, 250, 250, 230, 230, 0.92, 0.92],
        ["GUI", 5, 1, 0, 0, 250, 220, 0.0, 0.88, 11, 125, 125, 110, 110, 0.88, 0.88],
        ["JPN", 5, 1, 0, 0, 200, 170, 0.0, 0.85, 10, 100, 100, 85, 85, 0.85, 0.85],
        ["CAR-KHR", 4, 1, 100, 95, 100, 92, 0.95, 0.92, 12, 50, 50, 46, 46, 0.92, 0.92],
    ]
    agent_view = [
        ["Date", "CasperFHRID", "AgentName", "Source_DC", "OFP", "OFD", "del_update", "Picked-up", "DC"],
        ["16-12-2026", "FHR101", "Agent GRM", "GUR", 50, 100, 92, 46, "GRM-BDS"],
        ["16-12-2026", "FHR102", "Agent GUI", "GUI", 0, 100, 88, 0, "GUI-DEX"],
        ["16-12-2026", "FHR103", "Agent JPN", "JPN", 0, 100, 85, 0, "JPN-DEX"],
        ["16-12-2026", "FHR104", "Agent KHR", "CAR-KHR", 50, 100, 92, 46, "CAR-ZERO"],
    ]
    e2e_dexter = [
        ["DC", "L4D", "#Stores", "OFP", "Picked-up", "OFD", "Success_Del", "Productivity", "Succ_del%"],
        ["GRM-BDS", 10, 2, 200, 180, 500, 460, 14.0, 0.92],
        ["GUI-DEX", 5, 1, 0, 0, 250, 220, 11.0, 0.88],
        ["JPN-DEX", 5, 1, 0, 0, 200, 170, 10.0, 0.85],
        # 0-task row present in Dexter_View with OFD > 0 and OFP > 0 -> 0.00 rate
        ["CAR-ZERO", 4, 1, 100, 95, 400, 360, 12.0, 0.90],
    ]
    return {
        "E2E_DC": e2e_dc,
        "Agent_view": agent_view,
        "E2E_Dexter": e2e_dexter,
    }


def test_raw_keyword_sheet_discovery_and_15_col_filtering(tmp_path):
    task_path = _write_workbook(
        tmp_path / "task_raw_keyword.xlsx",
        _build_synthetic_task_sheets(raw_sheet_name="Raw_Export_Dec16"),
    )

    assert extract_e2e_task_report_date(task_path) == "16-12-2026"

    raw_df = extract_filtered_raw_data(task_path)
    assert list(raw_df.columns) == RAW_REQUIRED_COLUMNS
    assert len(raw_df.columns) == 15
    assert "extra_col_before" not in raw_df.columns
    assert "extra_col_after" not in raw_df.columns
    for removed_col in ("Manager", "GM", "Cluster", "city_name_fk"):
        assert removed_col not in raw_df.columns
    assert len(raw_df) == 7
    assert raw_df.iloc[0]["category_3"] == "FWD_Alpha"
    assert raw_df.iloc[0]["Dexter"] == "GRM-BDS"


def test_dexter_task_per_1k_full_outer_join_statuses_and_canonical_dc(tmp_path):
    task_path = _write_workbook(
        tmp_path / "task.xlsx",
        _build_synthetic_task_sheets(),
    )
    conv_path = _write_workbook(
        tmp_path / "conv_report.xlsx",
        {
            "D-1 Dexter_View": [
                ["Source_DC", "DC", "OFD", "OFP", "Succ_del%"],
                ["GUR", "GRM-BDS", 500, 200, 0.92],
                ["GUI", "GUI-DEX", 250, 0, 0.88],
                ["JPN", "JPN-DEX", 200, 0, 0.85],
                ["CAR-KHR", "CAR-ZERO", 400, 100, 0.90],
            ]
        },
    )

    raw_df = extract_filtered_raw_data(task_path)
    # Build dexter_df directly via openpyxl/pandas matching generated Dexter_View
    wb = openpyxl.load_workbook(conv_path)
    ws = wb["D-1 Dexter_View"]
    rows = list(ws.iter_rows(values_only=True))
    wb.close()

    import pandas as pd
    dexter_df = pd.DataFrame(rows[1:], columns=rows[0])

    df_out = build_dexter_task_per_1k(raw_df, dexter_df, "16-12-2026")
    assert len(DEXTER_TASK_PER_1K_COLUMNS) == 12
    assert list(df_out.columns) == DEXTER_TASK_PER_1K_COLUMNS
    assert "AL" not in df_out.columns
    assert "CL" not in df_out.columns

    by_dex = df_out.set_index("Dexter").to_dict(orient="index")
    assert set(by_dex.keys()) == {"GRM-BDS", "GUR", "GUI-DEX", "JPN-DEX", "CAR-ZERO"}

    # Canonical Source_DC from D-1 Dexter_View overrides raw GUR-SNC -> GUR
    grm = by_dex["GRM-BDS"]
    assert grm["Source_DC"] == "GUR"
    assert grm["Region"] == "North"
    assert grm["City"] == "Gurgaon"
    assert grm["OFD"] == 500
    assert grm["Forward_Task"] == 3
    assert grm["Fwd_Task_per_1k"] == pytest.approx(6.0)
    assert grm["OFP"] == 200
    assert grm["Reverse_Task"] == 1
    assert grm["Rev_Task_per_1k"] == pytest.approx(5.0)
    assert grm["Data_Status"] == "OK"

    # GUR self-delivery row not in Dexter_View -> No Self OFD/OFP with blank rates
    gur = by_dex["GUR"]
    assert gur["Source_DC"] == "GUR"
    assert gur["OFD"] == 0
    assert gur["OFP"] == 0
    assert gur["Forward_Task"] == 1
    assert gur["Reverse_Task"] == 0
    assert gur["Fwd_Task_per_1k"] is None
    assert gur["Rev_Task_per_1k"] is None
    assert gur["Data_Status"] == "No Self OFD/OFP"

    # GUI / JPN -> Zero OFP with blank Rev_Task_per_1k
    gui = by_dex["GUI-DEX"]
    assert gui["Source_DC"] == "GUI"
    assert gui["OFP"] == 0
    assert gui["Fwd_Task_per_1k"] == pytest.approx(4.0)
    assert gui["Rev_Task_per_1k"] is None
    assert gui["Data_Status"] == "Zero OFP"

    jpn = by_dex["JPN-DEX"]
    assert jpn["Source_DC"] == "JPN"
    assert jpn["OFP"] == 0
    assert jpn["Fwd_Task_per_1k"] == pytest.approx(5.0)
    assert jpn["Rev_Task_per_1k"] is None
    assert jpn["Data_Status"] == "Zero OFP"

    # 0-task D-1 Dexter_View row -> 0.00 rate and OK status
    car_zero = by_dex["CAR-ZERO"]
    assert car_zero["Source_DC"] == "CAR-KHR"
    assert car_zero["Forward_Task"] == 0
    assert car_zero["Reverse_Task"] == 0
    assert car_zero["Fwd_Task_per_1k"] == pytest.approx(0.0)
    assert car_zero["Rev_Task_per_1k"] == pytest.approx(0.0)
    assert car_zero["Data_Status"] == "OK"


def test_dexter_category_3_canonical_grouping_leg_order_and_grand_total(tmp_path):
    task_path = _write_workbook(tmp_path / "task_cat3.xlsx", _build_synthetic_task_sheets())
    raw_df = extract_filtered_raw_data(task_path)

    import pandas as pd
    dexter_df = pd.DataFrame(
        [
            {"Source_DC": "GUR", "DC": "GRM-BDS", "OFD": 500, "OFP": 200},
            {"Source_DC": "GUI", "DC": "GUI-DEX", "OFD": 250, "OFP": 0},
            {"Source_DC": "JPN", "DC": "JPN-DEX", "OFD": 200, "OFP": 0},
        ]
    )

    df_cat3 = build_dexter_category_3(raw_df, dexter_df, "16-12-2026")
    expected_cols = [
        "Date", "Region", "City", "Source_DC", "Dexter",
        "FWD_Alpha", "FWD_Beta", "REV_Zeta", "DEL_Omega", "Grand Total",
    ]
    assert list(df_cat3.columns) == expected_cols

    by_dex = df_cat3.set_index("Dexter").to_dict(orient="index")
    assert by_dex["GRM-BDS"]["Source_DC"] == "GUR"
    assert by_dex["GRM-BDS"]["FWD_Alpha"] == 1
    assert by_dex["GRM-BDS"]["FWD_Beta"] == 1
    assert by_dex["GRM-BDS"]["REV_Zeta"] == 1
    assert by_dex["GRM-BDS"]["DEL_Omega"] == 1
    assert by_dex["GRM-BDS"]["Grand Total"] == 4

    assert by_dex["GUR"]["FWD_Beta"] == 1
    assert by_dex["GUR"]["Grand Total"] == 1


def test_dexter_category_3_case_insensitive_merging():
    import pandas as pd

    raw_df = pd.DataFrame(
        [
            {
                "Source_DC": "GUR",
                "Region": "North",
                "City": "Gurgaon",
                "AL": "AL1",
                "CL": "CL1",
                "Dexter": "GRM-BDS",
                "leg_flag": "FORWARD",
                "category_3": "Prepaid Order/Tips/OCTRAI/Change not Ret",
            },
            {
                "Source_DC": "GUR",
                "Region": "North",
                "City": "Gurgaon",
                "AL": "AL1",
                "CL": "CL1",
                "Dexter": "GRM-BDS",
                "leg_flag": "FORWARD",
                "category_3": "Prepaid Order/Tips/OCTRAI/Change not ret",
            },
            {
                "Source_DC": "GUI",
                "Region": "North",
                "City": "Gurgaon",
                "AL": "AL1",
                "CL": "CL1",
                "Dexter": "GUI-DEX",
                "leg_flag": "FORWARD",
                "category_3": "  Prepaid   Order/Tips/OCTRAI/Change not ret  ",
            },
        ]
    )
    dexter_df = pd.DataFrame(
        [
            {"Source_DC": "GUR", "DC": "GRM-BDS", "OFD": 100, "OFP": 10},
            {"Source_DC": "GUI", "DC": "GUI-DEX", "OFD": 100, "OFP": 10},
        ]
    )

    df_cat3 = build_dexter_category_3(raw_df, dexter_df, "16-12-2026")
    # 'not ret' appears twice vs 'not Ret' once -> most frequent casing wins;
    # all three rows collapse into 1 canonical category_3 column.
    assert "AL" not in df_cat3.columns
    assert "CL" not in df_cat3.columns
    cat_cols = [
        c
        for c in df_cat3.columns
        if c not in {"Date", "Region", "City", "Source_DC", "Dexter", "Grand Total"}
    ]
    assert len(cat_cols) == 1
    canonical_col = cat_cols[0]
    assert canonical_col == "Prepaid Order/Tips/OCTRAI/Change not ret"

    by_dex = df_cat3.set_index("Dexter").to_dict(orient="index")
    assert by_dex["GRM-BDS"][canonical_col] == 2
    assert by_dex["GRM-BDS"]["Grand Total"] == 2
    assert by_dex["GUI-DEX"][canonical_col] == 1
    assert by_dex["GUI-DEX"]["Grand Total"] == 1
    assert int(df_cat3["Grand Total"].sum()) == 3

    # On an exact frequency tie, deterministic lexicographical tie-break prefers '...not Ret'
    tie_raw_df = raw_df.iloc[:2].copy()
    df_tie = build_dexter_category_3(tie_raw_df, dexter_df, "16-12-2026")
    assert "Prepaid Order/Tips/OCTRAI/Change not Ret" in df_tie.columns
    assert "Prepaid Order/Tips/OCTRAI/Change not ret" not in df_tie.columns
    assert int(df_tie.loc[df_tie["Dexter"] == "GRM-BDS", "Prepaid Order/Tips/OCTRAI/Change not Ret"].iloc[0]) == 2
    assert int(df_tie.loc[df_tie["Dexter"] == "GRM-BDS", "Grand Total"].iloc[0]) == 2


def test_combined_and_standalone_report_generation(tmp_path):
    task_path = _write_workbook(tmp_path / "task_input.xlsx", _build_synthetic_task_sheets())
    raw_tracker_path = _write_workbook(
        tmp_path / "raw_tracker.xlsx", _build_synthetic_conversion_tracker_sheets()
    )

    # 1. Combined 7-tab output from raw tracker (E2E_DC, Agent_view, E2E_Dexter)
    out_from_raw = tmp_path / "combined_from_raw.xlsx"
    generate_e2e_task_report(
        task_path, out_from_raw, conversion_file=raw_tracker_path, sub_type="d-1"
    )
    wb_raw = openpyxl.load_workbook(out_from_raw)
    expected_7_tabs = [
        "D-1 DC_View",
        "D-1 Agent_View",
        "D-1 Dexter_View",
        "task_per_1k",
        "dexter_task_per_1k",
        "dexter_category_3",
        "raw_data",
    ]
    assert wb_raw.sheetnames == expected_7_tabs
    ws_d1k = wb_raw["dexter_task_per_1k"]
    assert ws_d1k.freeze_panes == "A2"
    assert ws_d1k.auto_filter.ref is not None
    # Verify blank rate cells for GUR (No Self OFD/OFP)
    d1k_headers = [c.value for c in ws_d1k[1]]
    dex_col = d1k_headers.index("Dexter") + 1
    fwd_rate_col = d1k_headers.index("Fwd_Task_per_1k") + 1
    rev_rate_col = d1k_headers.index("Rev_Task_per_1k") + 1
    status_col = d1k_headers.index("Data_Status") + 1
    rows_by_dex = {
        ws_d1k.cell(row=r, column=dex_col).value: {
            "fwd_rate": ws_d1k.cell(row=r, column=fwd_rate_col).value,
            "rev_rate": ws_d1k.cell(row=r, column=rev_rate_col).value,
            "status": ws_d1k.cell(row=r, column=status_col).value,
        }
        for r in range(2, ws_d1k.max_row + 1)
    }
    assert rows_by_dex["GUR"]["status"] == "No Self OFD/OFP"
    assert rows_by_dex["GUR"]["fwd_rate"] is None
    assert rows_by_dex["GUR"]["rev_rate"] is None
    assert rows_by_dex["GUI-DEX"]["status"] == "Zero OFP"
    assert rows_by_dex["GUI-DEX"]["rev_rate"] is None
    assert rows_by_dex["CAR-ZERO"]["status"] == "OK"
    assert rows_by_dex["CAR-ZERO"]["fwd_rate"] == 0
    wb_raw.close()

    # 2. Combined 7-tab output from already-generated Conversion report
    generated_conv = tmp_path / "generated_conv.xlsx"
    generate_conversion_report(raw_tracker_path, generated_conv, sub_type="d-1")
    out_from_gen = tmp_path / "combined_from_gen.xlsx"
    generate_e2e_task_report(
        task_path, out_from_gen, conversion_file=generated_conv, sub_type="d-1"
    )
    wb_gen = openpyxl.load_workbook(out_from_gen)
    assert wb_gen.sheetnames == expected_7_tabs
    ws_raw_out = wb_gen["raw_data"]
    assert [c.value for c in ws_raw_out[1]] == RAW_REQUIRED_COLUMNS
    assert ws_raw_out.max_row == 8
    wb_gen.close()

    # 3. Standalone 4-tab output (conversion_file=None)
    out_standalone = tmp_path / "standalone.xlsx"
    generate_e2e_task_report(
        task_path, out_standalone, conversion_file=None, sub_type="d-1"
    )
    wb_st = openpyxl.load_workbook(out_standalone)
    assert wb_st.sheetnames == [
        "task_per_1k",
        "dexter_task_per_1k",
        "dexter_category_3",
        "raw_data",
    ]
    ws_st_d1k = wb_st["dexter_task_per_1k"]
    st_headers = [c.value for c in ws_st_d1k[1]]
    st_status_col = st_headers.index("Data_Status") + 1
    statuses = {
        ws_st_d1k.cell(row=r, column=st_status_col).value
        for r in range(2, ws_st_d1k.max_row + 1)
    }
    assert statuses == {"No Self OFD/OFP"}
    wb_st.close()


def test_e2e_task_api_auth_standalone_combined_and_chained_job_id():
    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}
    client.post("/clear-cache", headers=headers)

    task_bytes = _make_workbook_bytes(_build_synthetic_task_sheets())
    tracker_bytes = _make_workbook_bytes(_build_synthetic_conversion_tracker_sheets())
    xlsx_mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"

    try:
        # 1. Auth check (403 without X-API-KEY)
        r_unauth = client.post(
            "/reports/e2e-task",
            files={"file": ("E2E_Task.xlsx", task_bytes, xlsx_mime)},
        )
        assert r_unauth.status_code == 403

        # 2. Standalone 4-tab upload -> poll -> download -> verify 4 sheets
        r_standalone = client.post(
            "/reports/e2e-task?sub_type=d-1",
            headers=headers,
            files={"file": ("E2E_Task_Summary_16-Dec-2026.xlsx", task_bytes, xlsx_mime)},
        )
        assert r_standalone.status_code == 200
        standalone_job_id = r_standalone.json()["job_id"]

        st_data = _poll_job_done(client, standalone_job_id, headers)
        assert st_data["report_type"] == "e2e_task"
        assert st_data["report_date"] == "16-12-2026"
        assert st_data["tabs"] == [
            "task_per_1k",
            "dexter_task_per_1k",
            "dexter_category_3",
            "raw_data",
        ]

        r_st_dl = client.get(f"/job/{standalone_job_id}/result", headers=headers)
        assert r_st_dl.status_code == 200
        wb_st = openpyxl.load_workbook(io.BytesIO(r_st_dl.content))
        assert wb_st.sheetnames == [
            "task_per_1k",
            "dexter_task_per_1k",
            "dexter_category_3",
            "raw_data",
        ]
        wb_st.close()

        # 3. Combined 2-file upload (file + conversion_file) -> verify 7 sheets
        r_combined = client.post(
            "/reports/e2e-task?sub_type=d-1",
            headers=headers,
            files={
                "file": ("E2E_Task_Summary_16-Dec-2026.xlsx", task_bytes, xlsx_mime),
                "conversion_file": ("E2E_Tracker.xlsx", tracker_bytes, xlsx_mime),
            },
        )
        assert r_combined.status_code == 200
        combined_job_id = r_combined.json()["job_id"]

        comb_data = _poll_job_done(client, combined_job_id, headers)
        expected_7_tabs = [
            "D-1 DC_View",
            "D-1 Agent_View",
            "D-1 Dexter_View",
            "task_per_1k",
            "dexter_task_per_1k",
            "dexter_category_3",
            "raw_data",
        ]
        assert comb_data["tabs"] == expected_7_tabs

        r_comb_dl = client.get(f"/job/{combined_job_id}/result", headers=headers)
        assert r_comb_dl.status_code == 200
        wb_comb = openpyxl.load_workbook(io.BytesIO(r_comb_dl.content))
        assert wb_comb.sheetnames == expected_7_tabs
        wb_comb.close()

        # 4. Chained conversion_job_id upload:
        #    POST /reports/conversion -> POST /reports/e2e-task with conversion_job_id
        r_conv = client.post(
            "/reports/conversion?sub_type=d-1",
            headers=headers,
            files={"file": ("E2E_Tracker_Day1.xlsx", tracker_bytes, xlsx_mime)},
        )
        assert r_conv.status_code == 200
        conv_job_id = r_conv.json()["job_id"]
        conv_data = _poll_job_done(client, conv_job_id, headers)
        assert conv_data["tabs"] == ["D-1 DC_View", "D-1 Agent_View", "D-1 Dexter_View"]

        conv_report_path = CACHE_DIR / f"REPORT_{conv_job_id}.xlsx"
        assert conv_report_path.exists()

        r_chained = client.post(
            "/reports/e2e-task?sub_type=d-1",
            headers=headers,
            files={"file": ("E2E_Task_Summary_16-Dec-2026.xlsx", task_bytes, xlsx_mime)},
            data={"conversion_job_id": conv_job_id},
        )
        assert r_chained.status_code == 200
        chained_job_id = r_chained.json()["job_id"]
        chained_data = _poll_job_done(client, chained_job_id, headers)
        assert chained_data["tabs"] == expected_7_tabs

        r_chained_dl = client.get(f"/job/{chained_job_id}/result", headers=headers)
        assert r_chained_dl.status_code == 200
        wb_chained = openpyxl.load_workbook(io.BytesIO(r_chained_dl.content))
        assert wb_chained.sheetnames == expected_7_tabs
        wb_chained.close()

        # Original Conversion output must NOT be deleted by E2E cleanup
        assert conv_report_path.exists()
        r_conv_still_there = client.get(f"/job/{conv_job_id}/result", headers=headers)
        assert r_conv_still_there.status_code == 200
    finally:
        client.post("/clear-cache", headers=headers)


def test_e2e_task_upload_size_limit_cleanup(monkeypatch):
    import api.routes as routes_mod

    app = create_app()
    client = TestClient(app)
    headers = {"X-API-KEY": REQUIRED_API_KEY}
    client.post("/clear-cache", headers=headers)

    try:
        monkeypatch.setattr(routes_mod, "MAX_UPLOAD_BYTES", 50)
        monkeypatch.setattr(routes_mod, "UPLOAD_CHUNK_BYTES", 20)
        before_uploads = set(CACHE_DIR.glob("upload_*"))

        # Oversized primary file -> 413 + no staged files left behind
        r_big_task = client.post(
            "/reports/e2e-task",
            headers=headers,
            files={
                "file": (
                    "too_big_task.xlsx",
                    b"X" * 120,
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                )
            },
        )
        assert r_big_task.status_code == 413
        assert set(CACHE_DIR.glob("upload_*")) == before_uploads

        # Valid small task file + oversized conversion_file -> 413 + both staged files cleaned up
        r_big_conv = client.post(
            "/reports/e2e-task",
            headers=headers,
            files={
                "file": (
                    "small_task.xlsx",
                    b"OK" * 10,
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                ),
                "conversion_file": (
                    "too_big_conv.xlsx",
                    b"Y" * 120,
                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                ),
            },
        )
        assert r_big_conv.status_code == 413
        assert set(CACHE_DIR.glob("upload_*")) == before_uploads
    finally:
        client.post("/clear-cache", headers=headers)


def test_raw_only_sheet_synonyms_fuzzy_headers_and_source_dc_ei(tmp_path):
    """
    Verify:
    - Sheet names like 'raw data', 'RAW', and arbitrary 'Daily_Tickets' work with no 'task_per_1k' sheet.
    - Heterogeneous header variants ('source dc', 'SourceDC', 'category 3', 'created date', 'leg', 'mini dc', 'mrp', 'awb')
      map cleanly to the 19 RAW_REQUIRED_COLUMNS.
    - build_source_dc_task_per_1k builds Source_DC EI directly from raw_data + DC_View while strictly excluding
      both DELAYED_DELIVERY leg rows and 'Promise Date Crossed Reached DC' category_3 rows.
    """
    fuzzy_headers = [
        "cat 3",
        "Created Date",
        "leg",
        "rev_awb",
        "fwd_awb",
        "ticket status",
        "source dc",
        "Region",
        "mgr",
        "City",
        "GM",
        "area lead",
        "cluster lead",
        "Cluster",
        "cts cohort",
        "mrp",
        "awb",
        "mini dc",
        "city fk",
    ]
    fuzzy_rows = [
        fuzzy_headers,
        ["Incorrectly Marked Delivered", "2026-12-18 09:00:00", "FORWARD", None, "F1", "OPEN", "GUR", "North", "M1", "Gurgaon", "G1", "AL1", "CL1", "C1", "D0", 300, "F1", "GRM-BDS", "Gurgaon"],
        # Second Forward ticket on GUR
        ["Disputing delivery attempt", "2026-12-18 10:00:00", "FORWARD", None, "F2", "OPEN", "GUR", "North", "M1", "Gurgaon", "G1", "AL1", "CL1", "C1", "D0", 250, "F2", "GRM-BDS", "Gurgaon"],
        # Must be excluded because category_3 is delayed even though leg_flag says FORWARD
        ["Promise Date Crossed Reached DC", "2026-12-18 11:00:00", "FORWARD", None, "F3", "OPEN", "GUR", "North", "M1", "Gurgaon", "G1", "AL1", "CL1", "C1", "D0", 200, "F3", "GRM-BDS", "Gurgaon"],
        # Must be excluded because leg_flag is DELAYED_DELIVERY
        ["DEL_Omega", "2026-12-18 11:30:00", "DELAYED_DELIVERY", None, "F4", "OPEN", "GUR", "North", "M1", "Gurgaon", "G1", "AL1", "CL1", "C1", "D0", 100, "F4", "GRM-BDS", "Gurgaon"],
        # Reverse row on GUR
        ["Disputing pick up attempt", "2026-12-18 12:00:00", "REVERSE", "R1", None, "OPEN", "GUR", "North", "M1", "Gurgaon", "G1", "AL1", "CL1", "C1", "D0", 500, "R1", "GRM-BDS", "Gurgaon"],
        # GUI row with Zero OFP
        ["Incorrectly Marked Delivered", "2026-12-18 13:00:00", "FORWARD", None, "F5", "OPEN", "GUI", "West", "M2", "Gandhidham", "G2", "AL2", "CL2", "C2", "D0", 150, "F5", "GUI-DEX", "Gandhidham"],
        # CAR and CAR-KHR remain strictly separate Source DCs
        ["Incorrectly Marked Delivered", "2026-12-18 13:30:00", "FORWARD", None, "F5C", "OPEN", "CAR", "West", "M2", "Pune", "G2", "AL2", "CL2", "C2", "D0", 180, "F5C", "CAR", "Pune"],
        ["Disputing pick up attempt", "2026-12-18 13:45:00", "REVERSE", "R2", None, "OPEN", "CAR-KHR", "West", "M2", "Kharadi", "G2", "AL2", "CL2", "C2", "D0", 220, "R2", "CAR-KHR", "Pune"],
        # Missing in DC_View/Dexter_View -> 0 OFD/OFP with None rates
        ["Incorrectly Marked Delivered", "2026-12-18 14:00:00", "FORWARD", None, "F6", "OPEN", "ORPHAN-DC", "East", "M3", "Patna", "G3", "AL3", "CL3", "C3", "D0", 99, "F6", "ORPHAN-DEX", "Patna"],
    ]

    # 1. Test 'raw data' sheet name (space instead of underscore) & NO task_per_1k tab
    task_space_path = _write_workbook(tmp_path / "raw_space.xlsx", {"raw data": fuzzy_rows})
    assert extract_e2e_task_report_date(task_space_path) == "18-12-2026"
    raw_df = extract_filtered_raw_data(task_space_path)
    assert list(raw_df.columns) == RAW_REQUIRED_COLUMNS
    assert len(raw_df) == 9
    assert raw_df.iloc[0]["Source_DC"] == "GUR"
    assert raw_df.iloc[0]["Dexter"] == "GRM-BDS"
    assert raw_df.iloc[0]["Final_Tracking_No"] == "F1"

    # 2. Test arbitrary sheet name resolved by fuzzy raw headers
    task_hdr_path = _write_workbook(tmp_path / "custom_sheet.xlsx", {"Daily_Tickets": fuzzy_rows})
    raw_hdr_df = extract_filtered_raw_data(task_hdr_path)
    assert len(raw_hdr_df) == 9

    # 3. Direct build_source_dc_task_per_1k + build_dexter_task_per_1k (aligned 8 cols, CAR != CAR-KHR)
    import pandas as pd

    dc_df = pd.DataFrame(
        [
            {"Source_DC": "GUR", "OFD": 500, "OFP": 200},
            {"Source_DC": "GUI", "OFD": 250, "OFP": 0},
            {"Source_DC": "CAR", "OFD": 1100, "OFP": 400},
        ]
    )
    dexter_df = pd.DataFrame(
        [
            {"Source_DC": "GUR", "DC": "GRM-BDS", "OFD": 500, "OFP": 200},
            {"Source_DC": "GUI", "DC": "GUI-DEX", "OFD": 250, "OFP": 0},
            {"Source_DC": "CAR", "DC": "CAR", "OFD": 1000, "OFP": 350},
            {"Source_DC": "CAR-KHR", "DC": "CAR-KHR", "OFD": 100, "OFP": 50},
        ]
    )

    df_src_1k = build_source_dc_task_per_1k(raw_df, dc_df, dexter_df=dexter_df, report_date="18-12-2026")
    assert DC_TASK_PER_1K_COLUMNS == [
        "Date", "Source_DC", "OFD", "Forward_Task", "Fwd_Task_per_1k", "OFP", "Reverse_Task", "Rev_Task_per_1k"
    ]
    assert list(df_src_1k.columns) == DC_TASK_PER_1K_COLUMNS
    by_src = df_src_1k.set_index("Source_DC").to_dict(orient="index")
    assert set(by_src.keys()) == {"GUR", "GUI", "CAR", "CAR-KHR", "ORPHAN-DC"}

    # GUR gets 4 Forward (2 FORWARD + delayed-category row + DELAYED_DELIVERY row) and 1 Reverse
    assert by_src["GUR"]["Forward_Task"] == 4
    assert by_src["GUR"]["Reverse_Task"] == 1
    assert by_src["GUR"]["Fwd_Task_per_1k"] == pytest.approx(8.0)
    assert by_src["GUR"]["Rev_Task_per_1k"] == pytest.approx(5.0)

    assert by_src["GUI"]["Forward_Task"] == 1
    assert by_src["GUI"]["Rev_Task_per_1k"] is None

    # CAR and CAR-KHR remain unmerged with exact separate OFD/OFP/task counts
    assert by_src["CAR"]["OFD"] == 1000
    assert by_src["CAR"]["Forward_Task"] == 1
    assert by_src["CAR"]["Fwd_Task_per_1k"] == pytest.approx(1.0)
    assert by_src["CAR-KHR"]["OFD"] == 100
    assert by_src["CAR-KHR"]["Reverse_Task"] == 1
    assert by_src["CAR-KHR"]["Rev_Task_per_1k"] == pytest.approx(20.0)

    assert by_src["ORPHAN-DC"]["Forward_Task"] == 1
    assert by_src["ORPHAN-DC"]["Fwd_Task_per_1k"] is None

    # Dexter EI counts delayed-delivery rows (both delayed category and DELAYED_DELIVERY leg) in Forward
    df_dex_1k = build_dexter_task_per_1k(raw_df, dexter_df, "18-12-2026")
    by_dex = df_dex_1k.set_index("Dexter").to_dict(orient="index")
    assert by_dex["GRM-BDS"]["Forward_Task"] == 4
    assert by_dex["GRM-BDS"]["Reverse_Task"] == 1

    # 4. End-to-end raw-only workbook (NO task_per_1k sheet!) + conversion tracker
    conv_path = _write_workbook(tmp_path / "conv.xlsx", _build_synthetic_conversion_tracker_sheets())
    out_raw_only = tmp_path / "out_raw_only.xlsx"
    generate_e2e_task_report(task_space_path, out_raw_only, conversion_file=conv_path, sub_type="d-1")
    wb = openpyxl.load_workbook(out_raw_only)
    assert wb.sheetnames == [
        "D-1 DC_View",
        "D-1 Agent_View",
        "D-1 Dexter_View",
        "task_per_1k",
        "dexter_task_per_1k",
        "dexter_category_3",
        "raw_data",
    ]
    ws_t1k = wb["task_per_1k"]
    t1k_headers = [c.value for c in ws_t1k[1]]
    assert t1k_headers == DC_TASK_PER_1K_COLUMNS
    src_idx = t1k_headers.index("Source_DC") + 1
    fwd_idx = t1k_headers.index("Forward_Task") + 1
    t1k_map = {ws_t1k.cell(row=r, column=src_idx).value: ws_t1k.cell(row=r, column=fwd_idx).value for r in range(2, ws_t1k.max_row + 1)}
    assert t1k_map["GUR"] == 4
    assert t1k_map["GUI"] == 1
    wb.close()
