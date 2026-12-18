import os
import tempfile
import logging
from pathlib import Path


from typing import Optional


def sanitize_env_value(value: Optional[str]) -> str:
    """Strip whitespace and surrounding single/double quotes from an environment value."""
    cleaned = str(value or "").strip()
    while cleaned and (cleaned[0] in ('"', "'") or cleaned[-1] in ('"', "'")):
        if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in ('"', "'"):
            cleaned = cleaned[1:-1].strip()
        else:
            cleaned = cleaned.strip("'\"").strip()
    return cleaned


def normalize_supabase_url(value: Optional[str]) -> str:
    """Normalize SUPABASE_URL by stripping whitespace, quotes, trailing '/', and '/rest/v1'."""
    cleaned = sanitize_env_value(value).rstrip("/")
    if cleaned.lower().endswith("/rest/v1"):
        cleaned = cleaned[:-len("/rest/v1")].rstrip("/")
    return cleaned


def _load_dotenv(env_path: Path) -> None:
    """Load key=value pairs from .env into os.environ without overriding existing vars."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export "):].strip()
        key, value = line.split("=", 1)
        key = key.strip()
        value = sanitize_env_value(value)
        if key == "SUPABASE_URL":
            value = normalize_supabase_url(value)
        if key:
            os.environ.setdefault(key, value)


_load_dotenv(Path(__file__).resolve().parent.parent / ".env")

log = logging.getLogger("conversion_report_server.config")

# Production API Key for client authentication (X-API-KEY header)
REQUIRED_API_KEY = os.getenv("API_KEY", "OoV81VZ6ugIQ5qu_JNKfDM0jEp0SQyhpuZMaPTv5BbQ")

# Cache Directory (defaults to OS temporary folder / conversion_report_cache)
env_cache = os.getenv("CACHE_DIR")
if env_cache:
    CACHE_DIR = Path(env_cache)
else:
    CACHE_DIR = Path(tempfile.gettempdir()) / "conversion_report_cache"

try:
    CACHE_DIR.mkdir(exist_ok=True, parents=True)
except Exception as e:
    log.warning(f"Could not create CACHE_DIR {CACHE_DIR}: {e}")

# Cache & Cleanup Timers
CACHE_TTL = int(os.getenv("CACHE_TTL", "1800"))          # 30 minutes output retention
CACHE_MAX_AGE = int(os.getenv("CACHE_MAX_AGE", "7200"))  # 2 hours job metadata eviction

# Concurrency Containment: Defaults to 1 for 512MB RAM free instances
MAX_CONCURRENT_JOBS = int(os.getenv("MAX_CONCURRENT_JOBS", "1"))
MAX_QUEUED_JOBS = int(os.getenv("MAX_QUEUED_JOBS", "5"))
MAX_UPLOAD_MB = int(os.getenv("MAX_UPLOAD_MB", "250"))
MAX_UPLOAD_BYTES = MAX_UPLOAD_MB * 1024 * 1024
UPLOAD_CHUNK_BYTES = 1024 * 1024  # 1 MB streaming chunks

log.info(f"CACHE_DIR: {CACHE_DIR}")
log.info(f"MAX_CONCURRENT_JOBS: {MAX_CONCURRENT_JOBS}, MAX_QUEUED_JOBS: {MAX_QUEUED_JOBS}, MAX_UPLOAD_MB: {MAX_UPLOAD_MB}")

# Supabase PostgREST Configuration
SUPABASE_URL = normalize_supabase_url(os.getenv("SUPABASE_URL", ""))
SUPABASE_SERVICE_ROLE_KEY = sanitize_env_value(os.getenv("SUPABASE_SERVICE_ROLE_KEY", ""))
RAW_RETENTION_DAYS = int(os.getenv("RAW_RETENTION_DAYS", "10"))
SUMMARY_RETENTION_DAYS = int(os.getenv("SUMMARY_RETENTION_DAYS", "60"))
AGENT_RETENTION_DAYS = int(os.getenv("AGENT_RETENTION_DAYS", "60"))
SUPABASE_BATCH_SIZE = int(os.getenv("SUPABASE_BATCH_SIZE", "1000"))
