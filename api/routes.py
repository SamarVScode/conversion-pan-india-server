import hashlib
import json
import logging
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse
from fastapi import APIRouter, Depends, Query, File, Form, Request, UploadFile, HTTPException
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from config.settings import CACHE_DIR, MAX_UPLOAD_BYTES, MAX_UPLOAD_MB, UPLOAD_CHUNK_BYTES
from core.auth import verify_api_key
from core.jobs import (
    create_report_job,
    create_upload_report_job,
    create_l4d_baseline_job,
    create_e2e_task_job,
    get_job,
    active_jobs,
)
from core.logger import get_job_log_lines
from core.supabase_store import (
    ActionCapExceededError,
    MissingTableError,
    SupabaseStore,
    clear_shared_analytics_cache,
    get_supabase_store,
)
from core.xlsx_queue import get_xlsx_queue
from generators.escalation_xlsx_exporter import build_escalation_xlsx
from generators.l4d_dashboard_engine import (
    build_mapping_index,
    compute_l4d_dashboard,
    export_session_agents,
    query_session_agents,
    query_session_fake_agents,
)

router = APIRouter()
log = logging.getLogger("conversion_report_server.routes")


class L4DBaselineRequest(BaseModel):
    file_ids: List[str] = Field(..., min_length=1, description="List of Google Drive file IDs or URLs")
    access_token: Optional[str] = Field(None, description="Optional Google OAuth access token")


class E2ERecoverRequest(BaseModel):
    report_date: str = Field(..., description="Report date (YYYY-MM-DD or DD-MM-YYYY)")
    tables: Dict[str, Any] = Field(
        ...,
        description="Mapping of table_key to list[dict], 2D header+rows matrix, or {headers, rows}",
    )
    gsheet_url: Optional[str] = Field(None, description="Optional archived Google Sheet URL")


class E2EGSheetUrlRequest(BaseModel):
    report_date: str = Field(..., description="Report date (YYYY-MM-DD or DD-MM-YYYY)")
    gsheet_url: str = Field(..., description="Archived Google Sheet URL")


class L4DMappingSyncRequest(BaseModel):
    rows: List[Dict[str, Any]] = Field(default_factory=list)
    replace_all: bool = True


class L4DFakeAuditSaveRequest(BaseModel):
    snapshot_date: str = Field(..., description="Snapshot date (YYYY-MM-DD or DD-MM-YYYY)")
    agents: List[Dict[str, Any]] = Field(default_factory=list)
    saved_at: Optional[str] = None


class L4DDashboardComputeRequest(BaseModel):
    same_day_rows: Optional[List[Dict[str, Any]]] = None
    same_day_meta: Optional[Dict[str, Any]] = None
    days: int = Field(15, ge=1, le=60)
    force_refresh: bool = False


class AgentActionCreateRequest(BaseModel):
    casper_fhr_id: str = Field("NA", description="Agent Casper FHR ID")
    agent_name: str = Field("", description="Agent Name (stored in fallback_name only when casper_fhr_id is NA)")
    action_type: str = Field(..., description="One of: trained, verbal_warning, written_warning, termination")
    remark: str = Field("")


def _compute_etag(request: Request, ingest_version: str) -> str:
    sorted_q = "&".join(f"{k}={v}" for k, v in sorted(request.query_params.multi_items()) if k != "fresh")
    raw = f"{ingest_version}|{request.url.path}|{sorted_q}".encode("utf-8")
    return f'"{hashlib.sha256(raw).hexdigest()[:16]}"'


def _etag_matches(if_none_match: Optional[str], etag: str) -> bool:
    if not if_none_match:
        return False
    target = etag.strip().removeprefix("W/").strip('"')
    for part in if_none_match.split(","):
        tok = part.strip()
        if tok == "*":
            return True
        if tok.removeprefix("W/").strip('"') == target:
            return True
    return False


async def _check_etag_not_modified(
    request: Request,
    store: SupabaseStore,
    fresh: bool,
    cache_control: str = "private, no-cache, must-revalidate",
) -> Optional[Response]:
    if fresh:
        return None
    if_none_match = request.headers.get("if-none-match")
    if not if_none_match:
        return None
    ingest_ver = await _run_supabase_async(store.get_ingest_version)
    etag = _compute_etag(request, ingest_ver)
    if _etag_matches(if_none_match, etag):
        return Response(
            status_code=304,
            headers={"ETag": etag, "Cache-Control": cache_control},
        )
    return None


async def _cached_json_response(
    request: Request,
    payload: Dict[str, Any],
    store: SupabaseStore,
    fresh: bool,
    cache_control: str = "private, no-cache, must-revalidate",
) -> Response:
    if fresh:
        return JSONResponse(content=payload, headers={"Cache-Control": "no-store"})
    ingest_ver = payload.get("ingest_version") or await _run_supabase_async(store.get_ingest_version)
    etag = _compute_etag(request, str(ingest_ver))
    if _etag_matches(request.headers.get("if-none-match"), etag):
        return Response(
            status_code=304,
            headers={"ETag": etag, "Cache-Control": cache_control},
        )
    return JSONResponse(
        content=payload,
        headers={"ETag": etag, "Cache-Control": cache_control},
    )


def _get_configured_supabase_store() -> SupabaseStore:
    store = get_supabase_store()
    if not store.is_configured():
        raise HTTPException(
            status_code=503,
            detail="Supabase is not configured on this server.",
        )
    return store


def _run_supabase(fn, *args, **kwargs):
    """Execute a Supabase call and map upstream RuntimeError to HTTP 502."""
    try:
        return fn(*args, **kwargs)
    except MissingTableError:
        raise
    except RuntimeError as exc:
        log.warning(f"Supabase upstream error: {exc}")
        raise HTTPException(status_code=502, detail=str(exc))


async def _run_supabase_async(fn, *args, **kwargs):
    """Execute a blocking Supabase call in a worker thread without blocking the event loop."""
    return await run_in_threadpool(_run_supabase, fn, *args, **kwargs)


async def _query_supabase_table(
    table_key: str,
    *,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    date: Optional[str] = None,
    filters: Optional[Dict[str, Optional[str]]] = None,
    order: Optional[str] = None,
    limit: int = 5000,
    offset: int = 0,
) -> Dict[str, Any]:
    store = _get_configured_supabase_store()
    eff_start = start_date or date
    eff_end = end_date or date
    clean_filters = {
        k: v for k, v in (filters or {}).items() if v is not None and str(v).strip() != ""
    }
    rows = await _run_supabase_async(
        store.query_rows,
        table_key,
        start_date=eff_start,
        end_date=eff_end,
        filters=clean_filters or None,
        order=order,
        limit=limit,
        offset=offset,
    )
    return {"success": True, "count": len(rows), "rows": rows}


def _default_conversion_tabs(sub_type: Optional[str]) -> List[str]:
    if sub_type and str(sub_type).strip():
        raw = str(sub_type).strip()
        clean = raw.lower()
        if clean in ("d1", "d-1", "d_1", "nextday"):
            prefix = "D-1"
        elif clean == "sameday":
            prefix = "Sameday"
        else:
            prefix = raw
        return [f"{prefix} DC_View", f"{prefix} Agent_View"]
    return ["DC_View", "Agent_View"]


def _default_e2e_task_tabs(sub_type: Optional[str], combined: bool = False) -> List[str]:
    base_tabs = ["task_per_1k", "dexter_task_per_1k", "dexter_category_3", "raw_data"]
    if not combined:
        return base_tabs
    if sub_type and str(sub_type).strip():
        raw = str(sub_type).strip()
        clean = raw.lower()
        if clean in ("d1", "d-1", "d_1", "nextday"):
            prefix = "D-1"
        elif clean == "sameday":
            prefix = "Sameday"
        else:
            prefix = raw
    else:
        prefix = "D-1"
    return [f"{prefix} DC_View", f"{prefix} Agent_View", f"{prefix} Dexter_View"] + base_tabs


async def _stream_upload_to_path(upload: UploadFile, dest_path: Path) -> int:
    total_bytes = 0
    try:
        CACHE_DIR.mkdir(exist_ok=True, parents=True)
        with open(dest_path, "wb") as out_f:
            while True:
                chunk = await upload.read(UPLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                total_bytes += len(chunk)
                if total_bytes > MAX_UPLOAD_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail=f"Uploaded file exceeds maximum allowed size of {MAX_UPLOAD_MB} MB.",
                    )
                out_f.write(chunk)
        return total_bytes
    except HTTPException:
        dest_path.unlink(missing_ok=True)
        raise
    except Exception as exc:
        dest_path.unlink(missing_ok=True)
        raise HTTPException(status_code=500, detail=f"Failed to stream uploaded file: {exc}")
    finally:
        await upload.close()


@router.get("/")
async def root():
    return {
        "server": "Conversion Report Stream Server",
        "status": "ready",
        "version": "1.0.0",
        "engine": "In-Flight Rust Calamine / XML Streaming",
    }


@router.get("/health")
async def health(x_api_key: Optional[str] = Depends(verify_api_key)):
    active_count = sum(1 for j in active_jobs.values() if j.get("status") == "processing")
    store = get_supabase_store()
    configured = store.is_configured()
    return {
        "status": "ok",
        "active_jobs": active_count,
        "total_tracked_jobs": len(active_jobs),
        "cache_dir": str(CACHE_DIR),
        "supabase_configured": configured,
        "supabase_host": urlparse(store.supabase_url).netloc if configured else None,
    }


@router.get("/convert-async")
async def convert_async(
    drive_url: str = Query(..., description="Google Drive URL or File ID"),
    sub_type: Optional[str] = Query(None, description="Report sub-type (e.g. sameday, d1)"),
    access_token: Optional[str] = Query(None, description="Optional Google OAuth access token"),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    if access_token and "access_token=" not in drive_url:
        sep = "&" if "?" in drive_url else "?"
        drive_url = f"{drive_url}{sep}access_token={access_token}"
    return create_report_job(drive_url, sub_type=sub_type)


@router.post("/convert-upload")
@router.post("/reports/conversion")
@router.post("/reports/async/conversion")
async def convert_upload(
    file: UploadFile = File(...),
    sub_type: Optional[str] = Query(None, description="Report sub-type (e.g. sameday, d1)"),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    from core.jobs import ensure_queue_capacity

    # Fail fast before writing upload bytes to disk if server queue is already full
    ensure_queue_capacity()

    job_id = str(uuid.uuid4())[:8]
    filename = file.filename or "upload.xlsx"
    ext = Path(filename).suffix.lower() if Path(filename).suffix else ".xlsx"
    staged_path = CACHE_DIR / f"upload_{job_id}{ext}"

    total_bytes = 0
    try:
        CACHE_DIR.mkdir(exist_ok=True, parents=True)
        with open(staged_path, "wb") as out_f:
            while True:
                chunk = await file.read(UPLOAD_CHUNK_BYTES)
                if not chunk:
                    break
                total_bytes += len(chunk)
                if total_bytes > MAX_UPLOAD_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail=f"Uploaded file exceeds maximum allowed size of {MAX_UPLOAD_MB} MB.",
                    )
                out_f.write(chunk)
    except HTTPException:
        staged_path.unlink(missing_ok=True)
        raise
    except Exception as exc:
        staged_path.unlink(missing_ok=True)
        raise HTTPException(status_code=500, detail=f"Failed to stream uploaded file: {exc}")
    finally:
        await file.close()

    try:
        return create_upload_report_job(
            filename=filename,
            sub_type=sub_type,
            staged_path=staged_path,
            job_id=job_id,
            file_size=total_bytes,
        )
    except Exception:
        staged_path.unlink(missing_ok=True)
        raise


@router.post("/reports/e2e-task")
@router.post("/reports/async/e2e_task")
async def e2e_task_upload(
    file: Optional[UploadFile] = File(None),
    task_drive_url: Optional[str] = Form(None),
    conversion_file: Optional[UploadFile] = File(None),
    conversion_drive_url: Optional[str] = Form(None),
    conversion_job_id: Optional[str] = Form(None),
    access_token: Optional[str] = Form(None),
    save_to_supabase: bool = Form(True),
    force_supabase: bool = Form(False),
    gsheet_url: Optional[str] = Form(None),
    sub_type: str = Query("d-1", description="Report sub-type (e.g. d-1, sameday)"),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    from core.jobs import ensure_queue_capacity

    ensure_queue_capacity()

    job_id = str(uuid.uuid4())[:8]
    has_task_url = bool(task_drive_url and str(task_drive_url).strip())
    has_task_upload = bool(
        file is not None and not (file.filename == "" and (file.size or 0) == 0)
    )
    if not has_task_url and not has_task_upload:
        if file is not None:
            await file.close()
        raise HTTPException(
            status_code=400,
            detail="Either a raw data 'file' upload or 'task_drive_url' is required.",
        )

    if has_task_upload:
        task_filename = file.filename or "e2e_task.xlsx"
    else:
        task_filename = "E2E_Task_Drive_Upload.xlsx"
    task_ext = Path(task_filename).suffix.lower() if Path(task_filename).suffix else ".xlsx"
    task_staged_path = CACHE_DIR / f"upload_{job_id}_task{task_ext}"
    conv_staged_path: Optional[Path] = None

    try:
        task_size = 0
        if has_task_upload:
            task_size = await _stream_upload_to_path(file, task_staged_path)
        elif file is not None:
            await file.close()

        if conversion_file is not None:
            if conversion_file.filename == "" and (conversion_file.size or 0) == 0:
                await conversion_file.close()
            else:
                conv_name = conversion_file.filename or "conversion.xlsx"
                conv_ext = Path(conv_name).suffix.lower() if Path(conv_name).suffix else ".xlsx"
                conv_staged_path = CACHE_DIR / f"upload_{job_id}_conv{conv_ext}"
                await _stream_upload_to_path(conversion_file, conv_staged_path)

        return create_e2e_task_job(
            task_staged_path=task_staged_path,
            filename=task_filename,
            sub_type=sub_type,
            conversion_staged_path=conv_staged_path,
            conversion_drive_url=conversion_drive_url,
            conversion_job_id=conversion_job_id,
            access_token=access_token,
            job_id=job_id,
            file_size=task_size,
            save_to_supabase=save_to_supabase,
            force_supabase=force_supabase,
            gsheet_url=gsheet_url,
            task_drive_url=task_drive_url if not has_task_upload else None,
        )
    except Exception:
        task_staged_path.unlink(missing_ok=True)
        if conv_staged_path is not None:
            conv_staged_path.unlink(missing_ok=True)
        raise


@router.get("/job/{job_id}")
@router.get("/jobs/{job_id}")
async def get_job_status_route(
    job_id: str,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    job = get_job(job_id)
    logs = get_job_log_lines(job_id)
    tabs = job.get("tabs")
    if not tabs:
        if job.get("report_type") == "e2e_task":
            tabs = _default_e2e_task_tabs(job.get("sub_type"), bool(job.get("combined")))
        else:
            tabs = _default_conversion_tabs(job.get("sub_type"))

    resp = {
        "job_id": job_id,
        "status": job.get("status"),
        "progress": job.get("progress"),
        "error": job.get("error"),
        "report_type": job.get("report_type", "conversion"),
        "sub_type": job.get("sub_type"),
        "report_date": job.get("report_date"),
        "file_name": job.get("file_name"),
        "tabs": tabs,
        "created_at": job.get("created_at"),
        "completed_at": job.get("completed_at"),
        "logs": logs,
    }
    if "supabase_status" in job:
        resp["supabase_status"] = job["supabase_status"]
    if "supabase_counts" in job:
        resp["supabase_counts"] = job["supabase_counts"]
    if "supabase_dates" in job:
        resp["supabase_dates"] = job["supabase_dates"]
    if "report_dates" in job:
        resp["report_dates"] = job["report_dates"]
    return resp


@router.get("/job/{job_id}/logs")
@router.get("/jobs/{job_id}/logs")
async def get_job_logs_route(
    job_id: str,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    logs = get_job_log_lines(job_id)
    return {
        "job_id": job_id,
        "logs": logs,
    }


@router.get("/job/{job_id}/result")
@router.get("/jobs/{job_id}/result")
@router.get("/reports/download/{job_id}")
async def get_job_result(
    job_id: str,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    job = get_job(job_id)
    if job.get("status") != "done":
        raise HTTPException(
            status_code=400,
            detail=f"Job is not ready yet (status: {job.get('status')})",
        )

    out_path = Path(job.get("output_path", ""))
    if not out_path.exists():
        raise HTTPException(
            status_code=404,
            detail="Generated report file has expired or was removed from cache.",
        )

    if out_path.stat().st_size < 1000:
        raise HTTPException(
            status_code=500,
            detail=f"Generated report file is incomplete or empty ({out_path.stat().st_size} bytes).",
        )

    download_name = job.get("file_name") or f"Conversion_Summary_Report_{job_id}.xlsx"
    return FileResponse(
        path=str(out_path),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        filename=download_name,
    )


@router.post("/l4d-historical-baseline")
async def l4d_historical_baseline(
    payload: L4DBaselineRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    return create_l4d_baseline_job(payload.file_ids, access_token=payload.access_token)


@router.get("/l4d-job/{job_id}/result")
async def get_l4d_job_result(
    job_id: str,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    job = get_job(job_id)
    if job.get("status") != "done":
        raise HTTPException(
            status_code=400,
            detail=f"Job is not ready yet (status: {job.get('status')})",
        )

    out_path = Path(job.get("output_path") or (CACHE_DIR / f"L4D_BASELINE_{job_id}.json"))
    if not out_path.exists():
        raise HTTPException(
            status_code=404,
            detail="Generated L4D baseline JSON file has expired or was removed from cache.",
        )

    with open(out_path, "r", encoding="utf-8") as f:
        return json.load(f)


@router.get("/l4d-baseline-from-db")
async def get_l4d_baseline_from_db_route(
    days: int = Query(15, ge=1, le=90),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    return await _run_supabase_async(store.get_l4d_baseline_from_db, days=days)


@router.get("/e2e-task/dates")
async def get_e2e_task_dates(
    request: Request,
    limit: int = Query(60, ge=1, le=365),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh, cache_control="no-cache")
    if not_mod is not None:
        return not_mod
    dates = await _run_supabase_async(store._with_fresh, fresh, store.list_ingested_dates, limit=limit)
    return await _cached_json_response(
        request,
        {"success": True, "count": len(dates), "dates": dates},
        store,
        fresh,
        cache_control="no-cache",
    )


@router.get("/e2e-task/dc-view")
async def get_e2e_task_dc_view(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    date: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    limit: int = Query(5000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    return await _query_supabase_table(
        "dc_view",
        start_date=start_date,
        end_date=end_date,
        date=date,
        filters={"source_dc": source_dc},
        order="report_date.desc,source_dc.asc",
        limit=limit,
        offset=offset,
    )


@router.get("/e2e-task/dexter-view")
async def get_e2e_task_dexter_view(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    date: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dc: Optional[str] = Query(None),
    limit: int = Query(5000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    return await _query_supabase_table(
        "dexter_view",
        start_date=start_date,
        end_date=end_date,
        date=date,
        filters={"source_dc": source_dc, "dc": dc},
        order="report_date.desc,dc.asc",
        limit=limit,
        offset=offset,
    )


@router.get("/e2e-task/task-per-1k")
async def get_e2e_task_per_1k(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    date: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    limit: int = Query(5000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    return await _query_supabase_table(
        "task_per_1k",
        start_date=start_date,
        end_date=end_date,
        date=date,
        filters={"source_dc": source_dc},
        order="report_date.desc,source_dc.asc",
        limit=limit,
        offset=offset,
    )


@router.get("/e2e-task/dexter-task-per-1k")
async def get_e2e_dexter_task_per_1k(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    date: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    limit: int = Query(5000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    return await _query_supabase_table(
        "dexter_task_per_1k",
        start_date=start_date,
        end_date=end_date,
        date=date,
        filters={
            "source_dc": source_dc,
            "dexter": dexter,
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "data_status": data_status,
        },
        order="report_date.desc,source_dc.asc,dexter.asc",
        limit=limit,
        offset=offset,
    )


@router.get("/e2e-task/dexter-category-3")
async def get_e2e_dexter_category_3(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    date: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    limit: int = Query(5000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    return await _query_supabase_table(
        "dexter_category_3",
        start_date=start_date,
        end_date=end_date,
        date=date,
        filters={
            "source_dc": source_dc,
            "dexter": dexter,
            "category_3": category_3,
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
        },
        order="report_date.desc,source_dc.asc,dexter.asc,category_3.asc",
        limit=limit,
        offset=offset,
    )


def _clean_route_filters(raw_filters: Dict[str, Optional[str]]) -> Optional[Dict[str, str]]:
    clean = {
        k: v for k, v in raw_filters.items() if v is not None and str(v).strip() != ""
    }
    return clean or None


@router.get("/e2e-task/raw-search")
async def search_e2e_raw_data(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    date: Optional[str] = Query(None),
    tracking_no: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
    sort_by: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg_flag: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    status_status: Optional[str] = Query(None),
    casper_fhr_id: Optional[str] = Query(None),
    agent_name: Optional[str] = Query(None),
    exclude_delayed: bool = Query(False),
    limit: int = Query(200, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    eff_start = start_date or date
    eff_end = end_date or date
    clean_filters = _clean_route_filters(
        {
            "source_dc": source_dc,
            "dexter": dexter,
            "category_3": category_3,
            "leg_flag": leg_flag,
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "status_status": status_status,
            "casper_fhr_id": casper_fhr_id,
            "agent_name": agent_name,
        }
    )
    rows, total_count = await _run_supabase_async(
        store.query_raw_search_with_count,
        start_date=eff_start,
        end_date=eff_end,
        tracking_no=tracking_no,
        filters=clean_filters,
        limit=limit,
        offset=offset,
        exclude_delayed=exclude_delayed,
        q=q,
        sort_by=sort_by,
    )
    return {
        "success": True,
        "count": len(rows),
        "total_count": total_count,
        "rows": rows,
    }


def _require_session_result(res: Dict[str, Any]) -> Dict[str, Any]:
    if not res.get("success"):
        raise HTTPException(
            status_code=404,
            detail=res.get("error") or "Session cache not found. Please refresh dashboard.",
        )
    return res


@router.post("/e2e-task/recover")
async def recover_e2e_task_date(
    payload: E2ERecoverRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(
            store.recover_date_payload,
            payload.report_date,
            payload.tables,
            gsheet_url=payload.gsheet_url,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.post("/e2e-task/gsheet-url")
async def update_e2e_gsheet_url(
    payload: E2EGSheetUrlRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(
            store.update_ingest_gsheet_url,
            payload.report_date,
            payload.gsheet_url,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/e2e-task/filters")
async def get_e2e_task_filters(
    request: Request,
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh)
    if not_mod is not None:
        return not_mod
    filters_data = await _run_supabase_async(
        store._with_fresh,
        fresh,
        store.get_e2e_filters,
        start_date=start_date,
        end_date=end_date,
    )
    return await _cached_json_response(
        request, {"success": True, **filters_data}, store, fresh
    )


@router.get("/e2e-task/period-ei-matrix")
async def get_e2e_period_ei_matrix(
    request: Request,
    anchor_date: Optional[str] = Query(None),
    include_agents: bool = Query(False),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh)
    if not_mod is not None:
        return not_mod
    payload = await _run_supabase_async(
        store._with_fresh,
        fresh,
        store.get_period_ei_matrix,
        anchor_date=anchor_date,
        include_agents=include_agents,
        source_dc=source_dc,
        dexter=dexter,
    )
    return await _cached_json_response(request, payload, store, fresh)


@router.get("/e2e-task/escalation-summary")
async def get_e2e_escalation_summary(
    request: Request,
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    compact: bool = Query(False),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh)
    if not_mod is not None:
        return not_mod
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "source_dc": source_dc,
            "dexter": dexter,
            "data_status": data_status,
            "category_3": category_3,
            "leg": leg,
        }
    )
    payload = await _run_supabase_async(
        store._with_fresh,
        fresh,
        store.get_escalation_summary,
        start_date=start_date,
        end_date=end_date,
        filters=clean_filters,
        compact=compact,
    )
    return await _cached_json_response(request, payload, store, fresh)


@router.get("/e2e-task/escalation-matrix")
async def get_e2e_escalation_matrix(
    dimension: str = Query("region"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "source_dc": source_dc,
            "dexter": dexter,
            "data_status": data_status,
            "category_3": category_3,
            "leg": leg,
        }
    )
    try:
        return await _run_supabase_async(
            store.get_escalation_matrix,
            dimension=dimension,
            start_date=start_date,
            end_date=end_date,
            filters=clean_filters,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/e2e-task/escalation-hub-detail")
async def get_e2e_escalation_hub_detail(
    dexter: str = Query(...),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    raw_limit: int = Query(500, ge=0, le=2000),
    anchor_date: Optional[str] = Query(None),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(
            store._with_fresh,
            fresh,
            store.get_escalation_hub_detail,
            dexter=dexter,
            start_date=start_date,
            end_date=end_date,
            raw_limit=raw_limit,
            anchor_date=anchor_date,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/e2e-task/source-dc-detail")
async def get_e2e_source_dc_detail(
    source_dc: str = Query(...),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    raw_limit: int = Query(500, ge=0, le=2000),
    anchor_date: Optional[str] = Query(None),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(
            store._with_fresh,
            fresh,
            store.get_source_dc_detail,
            source_dc=source_dc,
            start_date=start_date,
            end_date=end_date,
            raw_limit=raw_limit,
            anchor_date=anchor_date,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/e2e-task/top-agents")
async def get_e2e_top_agents(
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=500),
    anchor_date: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        rows = await _run_supabase_async(
            store._build_top_agents,
            start_date=start_date,
            end_date=end_date,
            dexter=dexter,
            source_dc=source_dc,
            limit=limit,
            anchor_date=anchor_date,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {"success": True, "count": len(rows), "rows": rows}


@router.get("/e2e-task/escalation-trend")
async def get_e2e_escalation_trend(
    request: Request,
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    include_cat3: bool = Query(True),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh)
    if not_mod is not None:
        return not_mod
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "source_dc": source_dc,
            "dexter": dexter,
            "data_status": data_status,
            "category_3": category_3,
            "leg": leg,
        }
    )
    payload = await _run_supabase_async(
        store._with_fresh,
        fresh,
        store.get_escalation_trend,
        start_date=start_date,
        end_date=end_date,
        filters=clean_filters,
        include_cat3=include_cat3,
    )
    return await _cached_json_response(request, payload, store, fresh)


@router.get("/e2e-task/escalation-hub-weekly")
async def get_e2e_escalation_hub_weekly(
    dimension: str = Query("dexter"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    anchor_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    breach_status: Optional[str] = Query(None),
    min_vol: int = Query(0, ge=0),
    vol_metric: str = Query("fwd_ei"),
    mode: str = Query("daily"),
    limit: Optional[int] = Query(None, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    q: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "source_dc": source_dc,
            "dexter": dexter,
            "data_status": data_status,
            "leg": leg,
        }
    )
    try:
        return await _run_supabase_async(
            store.get_escalation_hub_weekly,
            dimension=dimension,
            start_date=start_date,
            end_date=end_date,
            filters=clean_filters,
            limit=limit,
            offset=offset,
            q=q,
            anchor_date=anchor_date,
            breach_status=breach_status,
            min_vol=min_vol,
            vol_metric=vol_metric,
            mode=mode,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/e2e-task/export-xlsx")
async def export_e2e_escalation_xlsx(
    view: str = Query("overview"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    status_status: Optional[str] = Query(None),
    casper_fhr_id: Optional[str] = Query(None),
    agent_name: Optional[str] = Query(None),
    dc: Optional[str] = Query(None),
    dimension: str = Query("dexter"),
    matrix_dimension: str = Query("region"),
    min_vol: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "source_dc": source_dc,
            "dexter": dexter,
            "data_status": data_status,
            "category_3": category_3,
            "leg": leg,
            "status_status": status_status,
            "casper_fhr_id": casper_fhr_id,
            "agent_name": agent_name,
            "dc": dc,
        }
    )
    def _run_build_locked():
        with get_xlsx_queue().execution_lock:
            return build_escalation_xlsx(
                store,
                view=view,
                start_date=start_date,
                end_date=end_date,
                filters=clean_filters,
                dimension=dimension,
                min_vol=min_vol,
                matrix_dimension=matrix_dimension,
            )

    try:
        xlsx_bytes, filename = await _run_supabase_async(_run_build_locked)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return Response(
        content=xlsx_bytes,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/e2e-task/export-xlsx/queue")
async def get_e2e_xlsx_queue_status(x_api_key: Optional[str] = Depends(verify_api_key)):
    """Current active/queued XLSX export counts."""
    return get_xlsx_queue().snapshot()


@router.post("/e2e-task/export-xlsx/enqueue")
async def enqueue_e2e_escalation_xlsx(
    view: str = Query("overview"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    city: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    data_status: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    status_status: Optional[str] = Query(None),
    casper_fhr_id: Optional[str] = Query(None),
    agent_name: Optional[str] = Query(None),
    dc: Optional[str] = Query(None),
    dimension: str = Query("dexter"),
    matrix_dimension: str = Query("region"),
    min_vol: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Queue an XLSX export in FIFO order (1 worker) and return live queue position."""
    store = _get_configured_supabase_store()
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "city": city,
            "al": al,
            "cl": cl,
            "source_dc": source_dc,
            "dexter": dexter,
            "data_status": data_status,
            "category_3": category_3,
            "leg": leg,
            "status_status": status_status,
            "casper_fhr_id": casper_fhr_id,
            "agent_name": agent_name,
            "dc": dc,
        }
    )

    def _job():
        return build_escalation_xlsx(
            store,
            view=view,
            start_date=start_date,
            end_date=end_date,
            filters=clean_filters,
            dimension=dimension,
            min_vol=min_vol,
            matrix_dimension=matrix_dimension,
        )

    return get_xlsx_queue().enqueue(_job)


@router.get("/e2e-task/export-xlsx/status/{job_id}")
async def get_e2e_xlsx_job_status(job_id: str, x_api_key: Optional[str] = Depends(verify_api_key)):
    """Poll live status and queue position of a queued XLSX export job."""
    st = get_xlsx_queue().get_status(job_id)
    if st is None:
        raise HTTPException(status_code=404, detail="Export job not found or expired")
    return st


@router.get("/e2e-task/export-xlsx/download/{job_id}")
async def download_e2e_xlsx_job_result(job_id: str, x_api_key: Optional[str] = Depends(verify_api_key)):
    """Download the generated `.xlsx` bytes for a finished queued export job."""
    status, payload, filename, error = get_xlsx_queue().get_result(job_id)
    if status == "missing":
        raise HTTPException(status_code=404, detail=error or "Export job not found or expired")
    if status == "error":
        raise HTTPException(status_code=500, detail=error or "Export failed")
    if status != "done" or payload is None:
        raise HTTPException(status_code=202, detail=f"Export still {status}")
    return Response(
        content=payload,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename or "Escalation_Export.xlsx"}"'},
    )


@router.get("/e2e-task/escalation-backlog")
async def get_e2e_escalation_backlog(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg_flag: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "cl": cl,
            "al": al,
            "source_dc": source_dc,
            "dexter": dexter,
            "category_3": category_3,
            "leg_flag": leg_flag,
        }
    )
    return await _run_supabase_async(
        store.get_escalation_backlog,
        start_date=start_date,
        end_date=end_date,
        filters=clean_filters,
    )


@router.get("/l4d/mapping")
async def get_l4d_mapping(
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    rows = await _run_supabase_async(store.get_dc_mapping)
    mapping_list, _, _ = await run_in_threadpool(build_mapping_index, rows)
    return {"success": True, "count": len(rows), "mapping": mapping_list, "rows": rows}


@router.post("/l4d/mapping/sync")
async def sync_l4d_mapping(
    payload: L4DMappingSyncRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    res = await _run_supabase_async(store.sync_dc_mapping, payload.rows, replace_all=payload.replace_all)
    store.clear_analytics_cache()
    return {"success": True, **res}


@router.get("/l4d/fake-audit")
async def get_l4d_fake_audit(
    snapshot_date: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(store.get_fake_activations_audit, snapshot_date_iso=snapshot_date)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.post("/l4d/fake-audit")
async def save_l4d_fake_audit(
    payload: L4DFakeAuditSaveRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    try:
        saved = await _run_supabase_async(
            store.save_fake_activations_audit,
            payload.snapshot_date,
            payload.agents,
            saved_at=payload.saved_at,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return {
        "success": True,
        "snapshot_date": SupabaseStore.normalize_iso_date(payload.snapshot_date)
        or payload.snapshot_date,
        "count": saved,
    }


@router.post("/l4d/cache/refresh")
async def refresh_l4d_cache(
    days: int = Query(15, ge=1, le=60),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    res = await _run_supabase_async(store.refresh_l4d_agent_cache, days=days)
    return {k: v for k, v in res.items() if k != "rows"}


@router.post("/l4d/dashboard/compute")
async def compute_l4d_dashboard_route(
    payload: L4DDashboardComputeRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    store = _get_configured_supabase_store()
    res = await _run_supabase_async(
        compute_l4d_dashboard,
        same_day_rows=payload.same_day_rows,
        same_day_report=payload.same_day_meta,
        days=payload.days,
        store=store,
        force_refresh=payload.force_refresh,
    )
    if not res.get("success") and res.get("error"):
        raise HTTPException(status_code=502, detail=res["error"])
    return res


@router.get("/l4d/session/{session_id}/agents")
async def get_l4d_session_agents(
    session_id: str,
    scope: str = Query("GLOBAL"),
    value: str = Query(""),
    filter: str = Query("ALL"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    search: str = Query(""),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    res = await run_in_threadpool(
        query_session_agents,
        session_id,
        scope=scope,
        value=value,
        filter=filter,
        page=page,
        page_size=page_size,
        search=search,
    )
    return _require_session_result(res)


@router.get("/l4d/session/{session_id}/fake-agents")
async def get_l4d_session_fake_agents(
    session_id: str,
    category: str = Query("ALL"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    search: str = Query(""),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    res = await run_in_threadpool(
        query_session_fake_agents,
        session_id,
        category=category,
        page=page,
        page_size=page_size,
        search=search,
    )
    return _require_session_result(res)


@router.get("/l4d/session/{session_id}/export")
async def export_l4d_session_agents(
    session_id: str,
    scope: str = Query("GLOBAL"),
    value: str = Query(""),
    filter: str = Query("ALL"),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    res = await run_in_threadpool(
        export_session_agents,
        session_id,
        scope=scope,
        value=value,
        filter=filter,
    )
    return _require_session_result(res)


@router.post("/e2e-task/sync-agent-tasks")
async def sync_e2e_agent_tasks(
    dates: Optional[str] = Query(None, description="Optional comma-separated YYYY-MM-DD dates; omit to sync latest raw window"),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Rebuild 60-day `e2e_agent_tasks` daily task & cat3 counts from matched rows in `e2e_raw_data`."""
    store = _get_configured_supabase_store()
    date_list = [d.strip() for d in dates.split(",") if d.strip()] if dates else None
    return await _run_supabase_async(store.sync_agent_tasks_from_raw, date_list)


@router.get("/e2e-task/agent-tasks")
async def get_e2e_agent_tasks(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dc: Optional[str] = Query(None),
    casper_fhr_id: Optional[str] = Query(None),
    agent_name: Optional[str] = Query(None),
    limit: int = Query(5000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Query the 60-day agent daily task count and category_3 summary table."""
    store = _get_configured_supabase_store()
    filters: Dict[str, Any] = {}
    if source_dc:
        filters["source_dc"] = source_dc.strip()
    if dc:
        filters["dc"] = dc.strip()
    if casper_fhr_id:
        filters["casper_fhr_id"] = casper_fhr_id.strip()
    if agent_name:
        filters["agent_name"] = f"ilike.*{agent_name.strip()}*"
    rows = await _run_supabase_async(
        store.query_agent_tasks,
        start_date=start_date,
        end_date=end_date,
        filters=filters or None,
        limit=limit,
        offset=offset,
    )
    return {"count": len(rows), "rows": rows}


@router.get("/e2e-task/agent-analytics")
async def get_e2e_agent_analytics(
    request: Request,
    granularity: str = Query("daily"),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    category_3: Optional[str] = Query(None),
    leg: Optional[str] = Query(None),
    q: Optional[str] = Query(None),
    limit: int = Query(15000, ge=1, le=50000),
    offset: int = Query(0, ge=0),
    sort_by: str = Query("total_task"),
    sort_dir: str = Query("desc"),
    include_period_ei: bool = Query(False),
    anchor_date: Optional[str] = Query(None),
    lean: bool = Query(False),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Return hierarchical Pan-India -> Region -> CL -> AL -> Source DC -> Dexter -> Agent analytics."""
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh)
    if not_mod is not None:
        return not_mod
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "cl": cl,
            "al": al,
            "source_dc": source_dc,
            "dexter": dexter,
            "category_3": category_3,
            "leg": leg,
            "q": q,
        }
    )
    try:
        payload = await _run_supabase_async(
            store._with_fresh,
            fresh,
            store.get_agent_analytics,
            start_date=start_date,
            end_date=end_date,
            granularity=granularity,
            filters=clean_filters,
            limit=limit,
            offset=offset,
            sort_by=sort_by,
            sort_dir=sort_dir,
            include_period_ei=include_period_ei,
            anchor_date=anchor_date,
            lean=lean,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return await _cached_json_response(request, payload, store, fresh)


@router.get("/e2e-task/category-3-detail")
async def get_e2e_category_3_detail(
    request: Request,
    category_3: str = Query(..., min_length=1),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    region: Optional[str] = Query(None),
    cl: Optional[str] = Query(None),
    al: Optional[str] = Query(None),
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    raw_limit: int = Query(500, ge=0, le=2000),
    anchor_date: Optional[str] = Query(None),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Return full hierarchical breakdown (Region/CL/AL/Source DC/Dexter/Agents/Tickets) for one Category 3."""
    store = _get_configured_supabase_store()
    not_mod = await _check_etag_not_modified(request, store, fresh)
    if not_mod is not None:
        return not_mod
    clean_filters = _clean_route_filters(
        {
            "region": region,
            "cl": cl,
            "al": al,
            "source_dc": source_dc,
            "dexter": dexter,
        }
    )
    try:
        payload = await _run_supabase_async(
            store._with_fresh,
            fresh,
            store.get_category_3_detail,
            category_3=category_3,
            start_date=start_date,
            end_date=end_date,
            filters=clean_filters,
            raw_limit=raw_limit,
            anchor_date=anchor_date,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    return await _cached_json_response(request, payload, store, fresh)


@router.get("/e2e-task/agent-actions/summary")
async def get_e2e_agent_actions_summary(
    response: Response,
    source_dc: Optional[str] = Query(None),
    dexter: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Return cached disciplinary action counts & latest action per agent."""
    store = _get_configured_supabase_store()
    response.headers["Cache-Control"] = "no-store"
    return await _run_supabase_async(
        store.get_agent_actions_summary,
        source_dc=source_dc,
        dexter=dexter,
    )


@router.get("/e2e-task/agent-actions")
async def get_e2e_agent_action_timeline(
    casper_fhr_id: str = Query("NA"),
    agent_name: str = Query(""),
    dc: Optional[str] = Query(None),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Return newest-first disciplinary action timeline for one agent."""
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(
            store.get_agent_action_timeline,
            casper_fhr_id=casper_fhr_id,
            agent_name=agent_name,
            dc=dc,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.post("/e2e-task/agent-actions")
async def create_e2e_agent_action(
    payload: AgentActionCreateRequest,
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Create a disciplinary action for an agent (max count caps enforced; no strict sequence lock)."""
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(store.create_agent_action, payload.model_dump())
    except ActionCapExceededError as exc:
        raise HTTPException(status_code=409, detail=str(exc))
    except MissingTableError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/e2e-task/agent-detail")
async def get_e2e_agent_detail(
    casper_fhr_id: str = Query(""),
    agent_name: str = Query(""),
    dc: Optional[str] = Query(None),
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    raw_limit: int = Query(500, ge=1, le=5000),
    fresh: bool = Query(False),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Return complete agent profile (EI, trends, Cat 3 breakdown, and raw tracking numbers)."""
    store = _get_configured_supabase_store()
    try:
        return await _run_supabase_async(
            store._with_fresh,
            fresh,
            store.get_agent_detail,
            casper_fhr_id=casper_fhr_id,
            agent_name=agent_name,
            dc=dc,
            start_date=start_date,
            end_date=end_date,
            raw_limit=raw_limit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@router.get("/cache/status")
async def cache_status_endpoint(x_api_key: Optional[str] = Depends(verify_api_key)):
    """Diagnostic status for the in-memory hot snapshot & analytics cache."""
    store = get_supabase_store()
    return {"success": True, **store.get_cache_status()}


@router.post("/cache/warm")
async def cache_warm_endpoint(
    days: Optional[int] = Query(None, ge=1, le=60),
    force: bool = Query(True),
    x_api_key: Optional[str] = Depends(verify_api_key),
):
    """Force-refresh the in-memory hot snapshot from Supabase."""
    store = _get_configured_supabase_store()
    return await _run_supabase_async(store.warm_hot_snapshot, days=days, force=force)


@router.post("/clear-cache")
@router.get("/clear-cache")
async def clear_cache_endpoint(x_api_key: Optional[str] = Depends(verify_api_key)):
    """Wipes all cached jobs, analytics TTL cache, and temporary report files from disk."""
    patterns = [
        "JOB_*.json",
        "L4D_BASELINE_*.json",
        "L4D_SESSION_*.json",
        "REPORT_*.xlsx",
        "*.xlsx",
        "*.xlsb",
        "*.ods",
        "*.csv",
        "*.tsv",
        "*.xls",
        "*.xlsm",
    ]
    deleted = 0
    for pattern in patterns:
        for f in CACHE_DIR.glob(pattern):
            try:
                f.unlink(missing_ok=True)
                deleted += 1
            except Exception:
                pass
    active_jobs.clear()
    clear_shared_analytics_cache()
    log.info(f"Full cache wipe executed: deleted {deleted} files.")
    return {"status": "ok", "deleted_files": deleted, "cache_dir": str(CACHE_DIR)}
