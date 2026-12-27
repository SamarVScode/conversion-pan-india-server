import sys
from pathlib import Path

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from core.supabase_store import (
    SupabaseStore,
    _effective_leg,
    _is_delayed_category3,
    _resolve_category3_leg,
)
from generators.e2e_task_generator import _effective_leg as gen_effective_leg


def test_delayed_delivery_is_excluded_from_ei_counts():
    delayed_cats = (
        "Promise date crossed Reached DC",
        "Promise date crossed Not Reached DC",
        "promise date crossed not reached dc",
    )
    for cat in delayed_cats:
        assert _is_delayed_category3(cat) is True
        assert _effective_leg("DELAYED_DELIVERY", cat) == ""
        assert _resolve_category3_leg(cat) == ""
        assert gen_effective_leg(cat, "DELAYED_DELIVERY") == ""

    assert _effective_leg("FORWARD", "Incorrectly Marked Delivered") == "FORWARD"
    assert _resolve_category3_leg("Incorrectly Marked Delivered") == "FORWARD"
    assert gen_effective_leg("Incorrectly Marked Delivered", "FORWARD") == "FORWARD"

    assert _effective_leg("REVERSE", "Disputing pick up attempt") == "REVERSE"
    assert _resolve_category3_leg("Disputing pick up attempt") == "REVERSE"
    assert gen_effective_leg("Disputing pick up attempt", "REVERSE") == "REVERSE"


def test_agent_task_accumulation_excludes_delayed_delivery():
    agg = {}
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
        "FORWARD",
        "Agent A",
        "101",
        "GUR",
        "GRM-BDS",
        "Incorrectly Marked Delivered",
    )
    entry = agg[("101", "Agent A", "GUR", "GRM-BDS")]
    assert entry["forward_task"] == 1
    assert entry["total_task"] == 1
