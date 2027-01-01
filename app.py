import os
import sys
import logging
import threading
from pathlib import Path
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] [%(name)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
    force=True,
)

SERVER_DIR = Path(__file__).resolve().parent
if str(SERVER_DIR) not in sys.path:
    sys.path.insert(0, str(SERVER_DIR))

from config.settings import PREWARM_ON_BOOT
from core.jobs import recover_jobs_from_disk
from core.supabase_store import get_supabase_store
from api.routes import router as api_router
from api.ui import router as ui_router

log = logging.getLogger("conversion_report_server.app")


def _background_prewarm() -> None:
    try:
        store = get_supabase_store()
        if store.is_configured():
            store.warm_hot_snapshot()
    except Exception as exc:
        log.warning(f"Background hot snapshot pre-warm skipped: {exc}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    log.info("Booting Conversion Report Stream Server: recovering job state from disk...")
    recover_jobs_from_disk()
    if PREWARM_ON_BOOT and not os.getenv("PYTEST_CURRENT_TEST"):
        log.info("Starting background hot-snapshot pre-warm thread...")
        threading.Thread(target=_background_prewarm, name="hot-snapshot-prewarm", daemon=True).start()
    yield
    log.info("Shutting down Conversion Report Stream Server.")


def create_app() -> FastAPI:
    app = FastAPI(
        title="Conversion Report Stream Server",
        description="Standalone low-memory streaming FastAPI server for Conversion Report (DC_View & Agent_View)",
        version="1.0.0",
        lifespan=lifespan,
    )

    app.add_middleware(GZipMiddleware, minimum_size=500)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["ETag"],
    )

    app.include_router(api_router)
    app.include_router(ui_router)

    return app
