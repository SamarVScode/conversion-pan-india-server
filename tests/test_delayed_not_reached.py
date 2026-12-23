import sys
from pathlib import Path

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from core.supabase_store import (
    SupabaseStore,
    _effective_leg,
    _is_delayed_not_reached_category3,
    _resolve_category3_leg,
)
from generators.e2e_task_generator import _effective_leg as gen_effective_leg


def test_not_reached_dc_delayed_category_is_excluded_case_insensitively():
    variants = (
        "Promise date crossed Not Reached DC",
        "promise date crossed not reached dc",
        "  PROMISE DATE CROSSED NOT REACHED DC  ",
    )
    for cat in variants:
        assert _is_delayed_not_reached_category3(cat) is True
        assert _effective_leg("DELAYED_DELIVERY", cat) == ""
        assert _resolve_category3_leg(cat) == ""
        assert gen_effective_leg(cat, "DELAYED_DELIVERY") == ""

    # Reached-DC delayed tickets still count toward Forward
    reached = "Promise date crossed Reached DC"
    assert _is_delayed_not_reached_category3(reached) is False
    assert _effective_leg("DELAYED_DELIVERY", reached) == "FORWARD"
    assert _resolve_category3_leg(reached) == "FORWARD"
    assert gen_effective_leg(reached, "DELAYED_DELIVERY") == "FORWARD"


def test_agent_task_accumulation_drops_not_reached_dc_rows():
    agg = {}
    SupabaseStore._accumulate_agent_task_row(
        agg,
        "2026-12-21",
        "DELAYED_DELIVERY",
        "Agent A",
        "101",
        "GUR",
        "GRM-BDS",
        "Promise date crossed Not Reached DC",
    )
    assert agg == {}

    SupabaseStore._accumulate_agent_task_row(
        agg,
        "2026-12-21",
        "DELAYED_DELIVERY",
        "Agent A",
        "101",
        "GUR",
        "GRM-BDS",
        "Promise date crossed Reached DC",
    )
    entry = agg[("101", "Agent A", "GUR", "GRM-BDS")]
    assert entry["forward_task"] == 1
    assert entry["total_task"] == 1
