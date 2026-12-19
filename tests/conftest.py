import sys
from pathlib import Path

import pytest

SERVER_ROOT = Path(__file__).resolve().parent.parent
if str(SERVER_ROOT) not in sys.path:
    sys.path.insert(0, str(SERVER_ROOT))

from config import settings
from core import supabase_store as supabase_store_mod


@pytest.fixture(autouse=True)
def isolate_supabase_env(monkeypatch):
    """
    Save and clear live Supabase env vars and module defaults for every test so
    `pytest` never hits or writes to a live `.env` Supabase instance unless a test
    explicitly monkeypatches them.
    """
    for env_key in ("SUPABASE_URL", "SUPABASE_SERVICE_ROLE_KEY"):
        monkeypatch.delenv(env_key, raising=False)
    monkeypatch.setattr(settings, "SUPABASE_URL", "")
    monkeypatch.setattr(settings, "SUPABASE_SERVICE_ROLE_KEY", "")
    monkeypatch.setattr(supabase_store_mod, "SUPABASE_URL", "")
    monkeypatch.setattr(supabase_store_mod, "SUPABASE_SERVICE_ROLE_KEY", "")
    supabase_store_mod.reset_shared_supabase_store()
    yield
    supabase_store_mod.reset_shared_supabase_store()
