import uuid
import time
import json
import hashlib
import logging
import threading
import re
import gc
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple
from fastapi import HTTPException

from config.settings import (
    CACHE_DIR,
    CACHE_TTL,
    CACHE_MAX_AGE,
    MAX_CONCURRENT_JOBS,
    MAX_QUEUED_JOBS,
)
from core.downloader import extract_file_id, download_from_url
from core.logger import (
    print_job_start,
    print_job_step,
    print_job_success,
    print_job_error,
    log_job_message,
)
from core.supabase_store import (
    SupabaseStore,
    clear_shared_analytics_cache,
    get_supabase_store,
)
from generators import (
    generate_conversion_report,
    extract_report_date_from_agent_view,
    aggregate_l4d_baseline,
)
from generators.e2e_task_generator import (
    extract_e2e_task_report_date,
    generate_e2e_task_report,
)

log = logging.getLogger("conversion_report_server.jobs")

active_jobs: Dict[str, Dict[str, Any]] = {}
conversion_semaphore = threading.Semaphore(MAX_CONCURRENT_JOBS)
_jobs_lock = threading.Lock()


def _spawn_hot_snapshot_warm() -> None:
    def _warm() -> None:
        try:
            get_supabase_store().warm_hot_snapshot()
        except Exception as warm_err:
            log.warning(f"Post-ingest hot snapshot warm failed (non-fatal): {warm_err}")

    threading.Thread(target=_warm, name="hot-snapshot-warm", daemon=True).start()


def _job_meta_path(job_id: str) -> Path:
    return CACHE_DIR / f"JOB_{job_id}.json"


def _save_job(job_id: str, job: Dict[str, Any]) -> None:
    try:
        meta_path = _job_meta_path(job_id)
        with open(meta_path, "w") as f:
            json.dump({"job_id": job_id, **job}, f)
    except Exception as e:
        log.warning(f"Could not persist job {job_id} to disk: {e}")


def _set_job(job_id: str, job: Dict[str, Any]) -> None:
    with _jobs_lock:
        active_jobs[job_id] = job
    _save_job(job_id, job)


def recover_jobs_from_disk() -> None:
    recovered = 0
    now = time.time()
    try:
        for meta_file in CACHE_DIR.glob("JOB_*.json"):
            try:
                with open(meta_file, "r") as f:
                    data = json.load(f)
                jid = data.get("job_id")
                created_at = data.get("created_at", 0)
                if not jid:
                    continue

                if now - created_at > CACHE_MAX_AGE:
                    meta_file.unlink(missing_ok=True)
                    out_p = data.get("output_path")
                    if out_p:
                        Path(out_p).unlink(missing_ok=True)
                    continue

                if data.get("status") == "processing":
                    data["status"] = "error"
                    data["error"] = "Job interrupted by server restart."
                    data["progress"] = "Failed (server restarted)"
                    _save_job(jid, data)

                active_jobs[jid] = data
                recovered += 1
            except Exception as e:
                log.warning(f"Could not recover {meta_file.name}: {e}")
        if recovered:
            log.info(f"Recovered {recovered} jobs from disk on boot.")
    except Exception as e:
        log.warning(f"Error during job recovery: {e}")


def get_job(job_id: str) -> Dict[str, Any]:
    if job_id in active_jobs:
        return active_jobs[job_id]

    meta_file = _job_meta_path(job_id)
    if meta_file.exists():
        try:
            with open(meta_file, "r") as f:
                data = json.load(f)
            active_jobs[job_id] = data
            return data
        except Exception:
            pass

    raise HTTPException(status_code=404, detail="Job not found")


def cleanup_old_jobs() -> None:
    evict_old_jobs()


def evict_old_jobs() -> None:
    now = time.time()
    to_delete = []
    for jid, job in list(active_jobs.items()):
        created_at = job.get("created_at", 0)
        if now - created_at > CACHE_MAX_AGE:
            to_delete.append(jid)
    for jid in to_delete:
        meta_file = _job_meta_path(jid)
        meta_file.unlink(missing_ok=True)
        job = active_jobs.get(jid, {})
        out = job.get("output_path")
        if out:
            Path(out).unlink(missing_ok=True)
        del active_jobs[jid]
        log.info(f"Evicted expired job {jid} from cache")


def generate_proper_report_filename(
    original_filename: Optional[str] = None,
    sub_type: Optional[str] = None,
    report_date: Optional[str] = None,
) -> str:
    if sub_type and str(sub_type).strip():
        clean_sub = str(sub_type).strip().lower()
        if clean_sub in ("d1", "d-1", "d_1", "nextday"):
            prefix = "Conversion_Summary_D-1_Report"
        elif clean_sub == "sameday":
            prefix = "Conversion_Summary_Sameday_Report"
        else:
            prefix = f"Conversion_Summary_{str(sub_type).strip().replace(' ', '_')}_Report"
    else:
        prefix = "Conversion_Summary_Report"

    gen_date_str = datetime.now().strftime("%d-%b-%Y")
    if report_date and str(report_date).strip():
        clean_report_date = str(report_date).strip().replace("/", "-").replace("_", "-")
        return f"{prefix}_{clean_report_date}_{gen_date_str}.xlsx"
    elif original_filename:
        date_match = re.search(
            r"(\d{1,2}[-_][a-zA-Z]{3}[-_]\d{4}|\d{4}[-_]\d{2}[-_]\d{2}|\d{1,2}[-_]\d{1,2}[-_]\d{4})",
            original_filename,
        )
        if date_match:
            extracted_date = date_match.group(1).replace("_", "-")
            return f"{prefix}_{extracted_date}_{gen_date_str}.xlsx"
    return f"{prefix}_{gen_date_str}.xlsx"


def _cleanup_upload_inputs(file_id: str) -> None:
    if not str(file_id).startswith("upload_"):
        return
    for path in CACHE_DIR.glob(f"{file_id}.*"):
        if path.suffix.lower() not in (".json", ".log") and not path.name.startswith("REPORT_"):
            try:
                path.unlink(missing_ok=True)
            except Exception:
                pass


def ensure_queue_capacity() -> None:
    """Rejects new heavy jobs with HTTP 429 once in-flight + queued jobs hit MAX_CONCURRENT_JOBS + MAX_QUEUED_JOBS."""
    max_total = max(1, MAX_CONCURRENT_JOBS + max(0, MAX_QUEUED_JOBS))
    with _jobs_lock:
        in_flight = sum(1 for j in active_jobs.values() if j.get("status") in ("processing", "queued"))
    if in_flight >= max_total:
        raise HTTPException(
            status_code=429,
            detail=(
                f"Server busy: {in_flight} jobs already active/queued (limit {max_total}). "
                "Please retry in a moment."
            ),
        )


def background_report_job(job_id: str, file_id: str, output_path: Path) -> None:
    log_job_message(job_id, f"Waiting for execution lock (Max concurrent: {MAX_CONCURRENT_JOBS})...")
    acquired = conversion_semaphore.acquire(timeout=600)
    if not acquired:
        _cleanup_upload_inputs(file_id)
        job = active_jobs.get(job_id, {})
        job["status"] = "error"
        job["error"] = "Server busy: concurrent limit reached."
        job["progress"] = "Failed: server busy"
        _set_job(job_id, job)
        print_job_error(job_id, "Server busy: concurrent limit reached")
        return

    if output_path.exists() and output_path.stat().st_size > 0:
        conversion_semaphore.release()
        job = active_jobs.get(job_id, {})
        job["status"] = "done"
        job["progress"] = "Complete (cached)"
        job["completed_at"] = output_path.stat().st_mtime
        _set_job(job_id, job)
        log_job_message(job_id, f"Report already cached ({output_path.name}). Returning instant result.")
        return

    t_start = time.time()
    source_desc = "Direct Upload" if str(file_id).startswith("upload_") else f"Google Drive ({file_id})"
    print_job_start(job_id, "conversion", source_desc)

    tmp_input = None
    try:
        job = active_jobs.get(job_id, {})
        job["status"] = "processing"
        job["progress"] = "Locating input file..."
        _set_job(job_id, job)

        for path in CACHE_DIR.glob(f"{file_id}.*"):
            if path.suffix.lower() not in (".json", ".log") and not path.name.startswith("REPORT_"):
                tmp_input = path
                break

        if tmp_input is None:
            tmp_input = CACHE_DIR / f"{file_id}.xlsx"

        if not file_id.startswith("upload_"):
            needs_download = not tmp_input.exists() or (time.time() - tmp_input.stat().st_mtime > CACHE_TTL)
            if needs_download:
                t0 = time.time()
                raw_url = active_jobs.get(job_id, {}).get("source_url", "")
                download_url = raw_url if raw_url else f"https://drive.google.com/uc?export=download&id={file_id}"
                print_job_step(job_id, 1, f"Downloading source file (ID: {file_id})...")
                download_from_url(download_url, tmp_input, job_id=job_id)
                print_job_step(
                    job_id,
                    1,
                    f"Source file downloaded ({tmp_input.stat().st_size / 1024 / 1024:.2f} MB in {time.time() - t0:.2f}s)",
                )
            else:
                print_job_step(job_id, 1, f"Using cached source file ({tmp_input.name})")

        job["progress"] = "Generating Conversion Stream Report..."
        _set_job(job_id, job)

        t_gen = time.time()
        print_job_step(job_id, 2, "Executing Conversion stream report generator...")

        sub_type = job.get("sub_type") or "sameday"
        generate_conversion_report(tmp_input, output_path, sub_type=sub_type)

        try:
            report_date = extract_report_date_from_agent_view(tmp_input)
            if not report_date and output_path.exists():
                report_date = extract_report_date_from_agent_view(output_path)
        except Exception as ex:
            log.warning(f"Could not extract report date from Agent_view: {ex}")
            report_date = None

        if report_date:
            job["report_date"] = report_date
            job["file_name"] = generate_proper_report_filename(
                original_filename=job.get("original_filename"),
                sub_type=job.get("sub_type"),
                report_date=report_date,
            )

        if not output_path.exists() or output_path.stat().st_size < 100:
            raise RuntimeError(
                f"Report generator failed to produce a valid file ({output_path.name}). Output size is 0 bytes."
            )

        out_size_kb = output_path.stat().st_size / 1024
        print_job_step(job_id, 2, f"Stream report generated ({out_size_kb:.1f} KB in {time.time() - t_gen:.2f}s)")

        tabs = []
        try:
            with zipfile.ZipFile(str(output_path), "r") as z:
                tree = ET.fromstring(z.read("xl/workbook.xml"))
                tabs = [elem.attrib.get("name") for elem in tree.findall(".//{*}sheet") if elem.attrib.get("name")]
            job["tabs"] = tabs
            log_job_message(job_id, f"Output sheets created: {tabs}")
        except Exception as tab_err:
            log.warning(f"Could not inspect output tabs: {tab_err}")

        if report_date:
            try:
                conv_iso = SupabaseStore.normalize_iso_date(report_date)
                conv_store = get_supabase_store()
                if conv_iso and conv_store.is_configured():
                    from generators.e2e_task_generator import _load_conversion_views, _resolve_prefix
                    conv_prefix = _resolve_prefix(job.get("sub_type") or "sameday")
                    dc_df, agent_df, dexter_df = _load_conversion_views(output_path, conv_prefix)
                    conv_counts: Dict[str, int] = {}
                    for tbl_key, tbl_df in (
                        ("dc_view", dc_df),
                        ("agent_view", agent_df),
                        ("dexter_view", dexter_df),
                    ):
                        if tbl_df is not None:
                            conv_counts[tbl_key] = conv_store.persist_table(tbl_key, tbl_df, conv_iso)
                    if conv_counts:
                        job["supabase_counts"] = conv_counts
                        clear_shared_analytics_cache()
                        log_job_message(
                            job_id,
                            f"Conversion views persisted to Supabase ({conv_iso}): {conv_counts}",
                        )
            except Exception as conv_sb_err:
                log.warning(f"Conversion Supabase persist warning for {report_date}: {conv_sb_err}")

        if tmp_input and tmp_input.exists():
            try:
                tmp_input.unlink()
                log_job_message(job_id, f"Disk Reclaimed: Temporary raw input file deleted ({tmp_input.name})")
            except Exception as del_err:
                log.warning(f"Could not delete temporary input file {tmp_input.name}: {del_err}")

        job["status"] = "done"
        job["progress"] = "Complete"
        job["completed_at"] = time.time()
        _set_job(job_id, job)

        duration = time.time() - t_start
        print_job_success(job_id, duration, f"{output_path.name} ({out_size_kb:.1f} KB, tabs: {tabs})")

    except Exception as e:
        log.exception(f"Job {job_id} failed: {e}")
        job = active_jobs.get(job_id, {})
        job["status"] = "error"
        job["error"] = str(e)
        job["progress"] = f"Failed: {str(e)[:100]}"
        _set_job(job_id, job)
        print_job_error(job_id, str(e))

        if tmp_input and tmp_input.exists():
            try:
                tmp_input.unlink()
            except Exception:
                pass
    finally:
        gc.collect()
        conversion_semaphore.release()


def process_job_async(job_id: str, file_id: str, output_path: Path) -> None:
    thread = threading.Thread(
        target=background_report_job,
        args=(job_id, file_id, output_path),
        daemon=True,
    )
    thread.start()


def create_report_job(drive_url: str, sub_type: Optional[str] = None) -> Dict[str, str]:
    evict_old_jobs()
    file_id = extract_file_id(drive_url)
    cache_key = f"{file_id}_conversion_{sub_type}" if sub_type else f"{file_id}_conversion"
    output_path = CACHE_DIR / f"REPORT_{cache_key}.xlsx"
    formatted_name = generate_proper_report_filename(sub_type=sub_type)

    if output_path.exists() and (time.time() - output_path.stat().st_mtime <= CACHE_TTL):
        log_job_message(cache_key, "Instant cache hit for conversion report.")
        cached_report_date = None
        try:
            cached_report_date = extract_report_date_from_agent_view(output_path)
        except Exception:
            pass
        formatted_name = generate_proper_report_filename(sub_type=sub_type, report_date=cached_report_date)
        active_jobs[cache_key] = {
            "status": "done",
            "output_path": str(output_path),
            "error": None,
            "progress": "Complete (cached)",
            "created_at": output_path.stat().st_mtime,
            "report_type": "conversion",
            "sub_type": sub_type,
            "report_date": cached_report_date,
            "file_name": formatted_name,
        }
        return {"job_id": cache_key, "status": "done"}

    job_id = cache_key
    with _jobs_lock:
        existing = active_jobs.get(job_id)
        if existing and existing.get("status") in ("processing", "queued"):
            log_job_message(job_id, "Coalescing concurrent conversion request onto existing in-flight job.")
            return {"job_id": job_id, "status": existing.get("status", "processing"), "deduplicated": True}

    ensure_queue_capacity()

    job = {
        "status": "processing",
        "output_path": str(output_path),
        "error": None,
        "progress": "Job created, waiting to download...",
        "created_at": time.time(),
        "source_url": drive_url,
        "report_type": "conversion",
        "sub_type": sub_type,
        "file_name": formatted_name,
    }
    _set_job(job_id, job)
    log_job_message(job_id, f"Initialized async job for conversion (source: {drive_url[:80]}...)")

    process_job_async(job_id, file_id, output_path)
    return {"job_id": job_id, "status": "processing"}


def create_upload_report_job(
    file_bytes: Optional[bytes] = None,
    filename: str = "upload.xlsx",
    sub_type: Optional[str] = None,
    staged_path: Optional[Path] = None,
    job_id: Optional[str] = None,
    file_size: Optional[int] = None,
) -> Dict[str, str]:
    evict_old_jobs()
    ensure_queue_capacity()

    job_id = job_id or str(uuid.uuid4())[:8]
    file_id = f"upload_{job_id}"

    if staged_path is not None:
        tmp_input = Path(staged_path)
        size_bytes = file_size if file_size is not None else (tmp_input.stat().st_size if tmp_input.exists() else 0)
    else:
        payload = file_bytes or b""
        size_bytes = len(payload)
        ext = Path(filename).suffix.lower() if filename and Path(filename).suffix else ".xlsx"
        tmp_input = CACHE_DIR / f"{file_id}{ext}"
        with open(tmp_input, "wb") as f:
            f.write(payload)

    log.info(f"Creating upload stream job {job_id} (filename={filename}, size={size_bytes} bytes)")

    output_path = CACHE_DIR / f"REPORT_{job_id}.xlsx"
    formatted_name = generate_proper_report_filename(original_filename=filename, sub_type=sub_type)
    job = {
        "status": "processing",
        "output_path": str(output_path),
        "error": None,
        "progress": "Uploaded, starting generation...",
        "created_at": time.time(),
        "report_type": "conversion",
        "sub_type": sub_type,
        "original_filename": filename,
        "file_name": formatted_name,
    }
    _set_job(job_id, job)
    log_job_message(job_id, f"Upload received: {filename} ({size_bytes} bytes). Starting generator...")

    process_job_async(job_id, file_id, output_path)
    return {"job_id": job_id, "status": "processing"}


def background_l4d_baseline_job(
    job_id: str,
    file_ids: List[str],
    access_token: Optional[str],
    output_path: Path,
) -> None:
    log_job_message(job_id, f"Waiting for execution lock (Max concurrent: {MAX_CONCURRENT_JOBS})...")
    acquired = conversion_semaphore.acquire(timeout=600)
    if not acquired:
        job = active_jobs.get(job_id, {})
        job["status"] = "error"
        job["error"] = "Server busy: concurrent limit reached."
        job["progress"] = "Failed: server busy"
        _set_job(job_id, job)
        print_job_error(job_id, "Server busy: concurrent limit reached")
        return

    t_start = time.time()
    print_job_start(job_id, "l4d_baseline", f"{len(file_ids)} file(s)")
    downloaded_paths: List[Path] = []

    try:
        total = len(file_ids)
        for idx, raw_id in enumerate(file_ids, 1):
            fid = extract_file_id(raw_id)
            raw_str = raw_id.strip()
            if raw_str.startswith("http"):
                download_url = raw_str
            else:
                download_url = f"https://drive.google.com/uc?export=download&id={fid}"

            if access_token and "access_token=" not in download_url:
                sep = "&" if "?" in download_url else "?"
                download_url = f"{download_url}{sep}access_token={access_token}"

            tmp_path = CACHE_DIR / f"L4D_RAW_{job_id}_{idx}_{fid}.xlsx"
            job = active_jobs.get(job_id, {})
            job["status"] = "processing"
            job["progress"] = f"Downloading file {idx}/{total}..."
            _set_job(job_id, job)

            print_job_step(job_id, 1, f"Downloading file {idx}/{total} (ID: {fid})...")
            download_from_url(download_url, tmp_path, job_id=job_id)
            downloaded_paths.append(tmp_path)

        job = active_jobs.get(job_id, {})
        job["progress"] = f"Aggregating {len(downloaded_paths)} Agent_view files..."
        _set_job(job_id, job)
        print_job_step(job_id, 2, f"Streaming & aggregating {len(downloaded_paths)} Agent_view files...")

        def _on_file_done(done_idx: int, total_cnt: int, p: Path) -> None:
            log_job_message(job_id, f"Processed file {done_idx}/{total_cnt}: {p.name}")

        result = aggregate_l4d_baseline(
            downloaded_paths,
            delete_after_read=True,
            progress_cb=_on_file_done,
        )

        output_path.parent.mkdir(parents=True, exist_ok=True)
        with open(output_path, "w", encoding="utf-8") as f:
            json.dump(result, f)

        job = active_jobs.get(job_id, {})
        job["status"] = "done"
        job["progress"] = "Complete"
        job["total_agents"] = result.get("total_agents", 0)
        job["dates_processed"] = result.get("dates_processed", [])
        job["completed_at"] = time.time()
        _set_job(job_id, job)

        duration = time.time() - t_start
        print_job_success(
            job_id,
            duration,
            f"{output_path.name} (agents={result.get('total_agents', 0)}, dates={len(result.get('dates_processed', []))})",
        )

    except Exception as e:
        log.exception(f"L4D baseline job {job_id} failed: {e}")
        job = active_jobs.get(job_id, {})
        job["status"] = "error"
        job["error"] = str(e)
        job["progress"] = f"Failed: {str(e)[:100]}"
        _set_job(job_id, job)
        print_job_error(job_id, str(e))
    finally:
        for p in downloaded_paths:
            if p.exists():
                try:
                    p.unlink(missing_ok=True)
                except Exception:
                    pass
        gc.collect()
        conversion_semaphore.release()


def create_l4d_baseline_job(
    file_ids: List[str],
    access_token: Optional[str] = None,
) -> Dict[str, Any]:
    evict_old_jobs()

    canonical_ids = sorted({extract_file_id(fid) for fid in file_ids if str(fid or "").strip()})
    baseline_key = hashlib.sha256("|".join(canonical_ids).encode("utf-8")).hexdigest()[:12]
    max_total = max(1, MAX_CONCURRENT_JOBS + max(0, MAX_QUEUED_JOBS))

    with _jobs_lock:
        # 1. Single-flight / Coalesce: if same file_ids set is already processing OR done within CACHE_TTL,
        # return the existing job_id without queuing a duplicate job on Render.
        for existing_id, existing_job in active_jobs.items():
            if existing_job.get("report_type") != "l4d_baseline":
                continue
            if existing_job.get("baseline_key") != baseline_key:
                continue

            status = existing_job.get("status")
            if status in ("processing", "queued"):
                log_job_message(existing_id, "Coalescing duplicate L4D baseline request onto active job.")
                return {
                    "job_id": existing_id,
                    "status": status,
                    "file_count": len(file_ids),
                    "deduplicated": True,
                }
            if status == "done":
                out_p = Path(existing_job.get("output_path", ""))
                age = time.time() - existing_job.get("completed_at", existing_job.get("created_at", 0))
                if out_p.exists() and age <= CACHE_TTL:
                    log_job_message(existing_id, "Serving fresh cached L4D baseline job (deduplicated).")
                    return {
                        "job_id": existing_id,
                        "status": "done",
                        "file_count": len(file_ids),
                        "deduplicated": True,
                    }

        in_flight = sum(1 for j in active_jobs.values() if j.get("status") in ("processing", "queued"))
        if in_flight >= max_total:
            raise HTTPException(
                status_code=429,
                detail=(
                    f"Server busy: {in_flight} jobs already active/queued (limit {max_total}). "
                    "Please retry in a moment."
                ),
            )

        job_id = str(uuid.uuid4())[:8]
        output_path = CACHE_DIR / f"L4D_BASELINE_{job_id}.json"

        job = {
            "status": "processing",
            "output_path": str(output_path),
            "error": None,
            "progress": "Job created, waiting to download files...",
            "created_at": time.time(),
            "report_type": "l4d_baseline",
            "baseline_key": baseline_key,
            "file_count": len(file_ids),
            "tabs": ["Agent_view"],
        }
        active_jobs[job_id] = job

    _save_job(job_id, job)
    log_job_message(job_id, f"Initialized L4D baseline job for {len(file_ids)} file(s).")

    thread = threading.Thread(
        target=background_l4d_baseline_job,
        args=(job_id, list(file_ids), access_token, output_path),
        daemon=True,
    )
    thread.start()
    return {"job_id": job_id, "status": "processing", "file_count": len(file_ids)}


def generate_e2e_task_filename(
    original_filename: Optional[str] = None,
    sub_type: str = "d-1",
    report_date: Optional[str] = None,
    combined: bool = True,
) -> str:
    if sub_type and str(sub_type).strip():
        clean_sub = str(sub_type).strip().lower()
        if clean_sub in ("d1", "d-1", "d_1", "nextday"):
            sub_label = "D-1"
        elif clean_sub == "sameday":
            sub_label = "Sameday"
        else:
            sub_label = str(sub_type).strip().replace(" ", "_")
    else:
        sub_label = "D-1"

    prefix = f"E2E_Task_{sub_label}_Combined_Report" if combined else f"E2E_Task_{sub_label}_Report"
    gen_date_str = datetime.now().strftime("%d-%b-%Y")

    if report_date and str(report_date).strip():
        clean_report_date = str(report_date).strip().replace("/", "-").replace("_", "-")
        return f"{prefix}_{clean_report_date}_{gen_date_str}.xlsx"
    elif original_filename:
        date_match = re.search(
            r"(\d{1,2}[-_][a-zA-Z]{3}[-_]\d{4}|\d{4}[-_]\d{2}[-_]\d{2}|\d{1,2}[-_]\d{1,2}[-_]\d{4})",
            original_filename,
        )
        if date_match:
            extracted_date = date_match.group(1).replace("_", "-")
            return f"{prefix}_{extracted_date}_{gen_date_str}.xlsx"
    return f"{prefix}_{gen_date_str}.xlsx"


def background_e2e_task_job(
    job_id: str,
    task_staged_path: Path,
    output_path: Path,
    sub_type: str = "d-1",
    conversion_staged_path: Optional[Path] = None,
    conversion_drive_url: Optional[str] = None,
    conversion_job_id: Optional[str] = None,
    access_token: Optional[str] = None,
    save_to_supabase: bool = True,
    force_supabase: bool = False,
    gsheet_url: Optional[str] = None,
    task_drive_url: Optional[str] = None,
) -> None:
    log_job_message(job_id, f"Waiting for execution lock (Max concurrent: {MAX_CONCURRENT_JOBS})...")
    acquired = conversion_semaphore.acquire(timeout=600)
    if not acquired:
        for p in (task_staged_path, conversion_staged_path):
            if p is not None:
                try:
                    Path(p).unlink(missing_ok=True)
                except Exception:
                    pass
        job = active_jobs.get(job_id, {})
        job["status"] = "error"
        job["error"] = "Server busy: concurrent limit reached."
        job["progress"] = "Failed: server busy"
        _set_job(job_id, job)
        print_job_error(job_id, "Server busy: concurrent limit reached")
        return

    t_start = time.time()
    print_job_start(job_id, "e2e_task", Path(task_staged_path).name)
    temp_downloaded_conv: Optional[Path] = None

    try:
        job = active_jobs.get(job_id, {})
        job["status"] = "processing"
        job["progress"] = "Preparing inputs..."
        _set_job(job_id, job)

        conv_path: Optional[Path] = None
        if conversion_staged_path is not None:
            conv_path = Path(conversion_staged_path)
        elif conversion_drive_url and str(conversion_drive_url).strip():
            raw_url = str(conversion_drive_url).strip()
            fid = extract_file_id(raw_url)
            download_url = (
                raw_url if raw_url.startswith("http") else f"https://drive.google.com/uc?export=download&id={fid}"
            )
            if access_token and "access_token=" not in download_url:
                sep = "&" if "?" in download_url else "?"
                download_url = f"{download_url}{sep}access_token={access_token}"

            temp_downloaded_conv = CACHE_DIR / f"upload_{job_id}_conv_dl.xlsx"
            job["progress"] = "Downloading Conversion file..."
            _set_job(job_id, job)

            t0 = time.time()
            print_job_step(job_id, 1, f"Downloading conversion file (ID: {fid})...")
            download_from_url(download_url, temp_downloaded_conv, job_id=job_id)
            print_job_step(
                job_id,
                1,
                f"Conversion file downloaded ({temp_downloaded_conv.stat().st_size / 1024 / 1024:.2f} MB in {time.time() - t0:.2f}s)",
            )
            conv_path = temp_downloaded_conv
        elif conversion_job_id and str(conversion_job_id).strip():
            conv_job = get_job(str(conversion_job_id).strip())
            if conv_job.get("status") != "done":
                raise RuntimeError(
                    f"Conversion job '{conversion_job_id}' is not ready (status: {conv_job.get('status')})."
                )
            conv_out_str = conv_job.get("output_path", "")
            conv_out = Path(conv_out_str) if conv_out_str else None
            if conv_out is None or not conv_out.exists():
                raise RuntimeError(
                    f"Conversion job '{conversion_job_id}' output file is missing from cache."
                )
            conv_path = conv_out
            log_job_message(job_id, f"Reusing completed conversion job '{conversion_job_id}' ({conv_out.name})")

        effective_sub = sub_type or "d-1"
        task_path = Path(task_staged_path)

        if task_drive_url and str(task_drive_url).strip() and not task_path.exists():
            raw_task_url = str(task_drive_url).strip()
            task_fid = extract_file_id(raw_task_url)
            task_download_url = (
                raw_task_url
                if raw_task_url.startswith("http")
                else f"https://drive.google.com/uc?export=download&id={task_fid}"
            )
            if access_token and "access_token=" not in task_download_url:
                sep = "&" if "?" in task_download_url else "?"
                task_download_url = f"{task_download_url}{sep}access_token={access_token}"
            job["progress"] = "Downloading EI raw data..."
            _set_job(job_id, job)
            t_dl = time.time()
            print_job_step(job_id, 1, f"Downloading EI raw data (ID: {task_fid})...")
            download_from_url(task_download_url, task_path, job_id=job_id)
            print_job_step(
                job_id,
                1,
                f"EI raw data downloaded ({task_path.stat().st_size / 1024 / 1024:.2f} MB in {time.time() - t_dl:.2f}s)",
            )

        report_date: Optional[str] = None
        try:
            report_date = extract_e2e_task_report_date(task_path)
        except Exception as ex:
            log.warning(f"Could not extract report date from E2E Task file: {ex}")
        if not report_date and conv_path is not None:
            try:
                report_date = extract_report_date_from_agent_view(conv_path)
            except Exception as ex:
                log.warning(f"Could not extract report date from conversion file: {ex}")
        if not report_date and conversion_job_id and str(conversion_job_id).strip():
            try:
                report_date = get_job(str(conversion_job_id).strip()).get("report_date")
            except Exception:
                pass
        report_date_iso = SupabaseStore.normalize_iso_date(report_date)

        store = get_supabase_store()
        table_sink = None
        dc_hierarchy_fallback: Optional[Dict[str, Tuple[str, ...]]] = None
        dc_view_fallback = None
        dexter_view_fallback = None
        supabase_counts: Dict[str, int] = {}
        supabase_counts_by_date: Dict[str, Dict[str, int]] = {}
        supabase_skipped_dates: List[str] = []
        seen_dates: List[str] = []
        date_allowed_cache: Dict[str, bool] = {}
        supabase_errors: List[str] = []
        should_persist_supabase = False

        if store.is_configured() and save_to_supabase:
            should_persist_supabase = True
            try:
                hier_rows = store.query_rows("dc_hierarchy", limit=5000)
                if hier_rows:
                    dc_hierarchy_fallback = {
                        str(r["source_dc"]).strip(): (
                            str(r.get("region") or ""),
                            str(r.get("city") or ""),
                        )
                        for r in hier_rows
                        if r.get("source_dc")
                    }
            except Exception as hier_err:
                log.warning(f"Could not load dc_hierarchy fallback from Supabase: {hier_err}")

            if conv_path is None and report_date_iso:
                try:
                    import pandas as pd
                    dc_rows = store.query_rows(
                        "d1_dc_view", start_date=report_date_iso, end_date=report_date_iso, limit=5000
                    )
                    if dc_rows:
                        dc_view_fallback = pd.DataFrame(dc_rows)
                    dex_rows = store.query_rows(
                        "d1_dexter_view", start_date=report_date_iso, end_date=report_date_iso, limit=5000
                    )
                    if dex_rows:
                        dexter_view_fallback = pd.DataFrame(dex_rows)
                except Exception as fb_err:
                    log.warning(f"Could not load cached DC/Dexter views for {report_date_iso}: {fb_err}")

            def _date_allowed(iso_date: str) -> bool:
                if iso_date in date_allowed_cache:
                    return date_allowed_cache[iso_date]
                allowed = True
                if not force_supabase:
                    try:
                        allowed = not store.is_date_ingested(iso_date)
                    except Exception as dup_err:
                        log.warning(f"Supabase duplicate check failed for {iso_date}: {dup_err}")
                date_allowed_cache[iso_date] = allowed
                if not allowed:
                    supabase_skipped_dates.append(iso_date)
                return allowed

            def _sink(table_key: str, df: Any, report_date_iso_arg: Optional[str] = None) -> None:
                iso = SupabaseStore.normalize_iso_date(report_date_iso_arg) or report_date_iso
                if not iso:
                    return
                if iso not in seen_dates:
                    seen_dates.append(iso)
                if not _date_allowed(iso):
                    return
                try:
                    count = store.persist_table(table_key, df, iso)
                    supabase_counts[table_key] = supabase_counts.get(table_key, 0) + count
                    bucket = supabase_counts_by_date.setdefault(iso, {})
                    bucket[table_key] = bucket.get(table_key, 0) + count
                except Exception as sink_err:
                    log.warning(f"Supabase persist_table failed for '{table_key}' ({iso}): {sink_err}")
                    supabase_errors.append(f"{table_key}: {sink_err}")

            table_sink = _sink
        else:
            job["supabase_status"] = "disabled" if not save_to_supabase else "not_configured"

        def _dexter_view_resolver(iso_date: str):
            if not should_persist_supabase or not iso_date:
                return None
            try:
                import pandas as pd
                dex_rows = store.query_rows(
                    "d1_dexter_view", start_date=iso_date, end_date=iso_date, limit=5000
                )
                return pd.DataFrame(dex_rows) if dex_rows else None
            except Exception as res_err:
                log.warning(f"Could not load d1_dexter_view for {iso_date}: {res_err}")
                return None

        dc_mapping_lookup: Dict[str, str] = {}
        if should_persist_supabase:
            try:
                for mr in store.get_dc_mapping():
                    dc_code = str(mr.get("dc_code") or "").strip().upper()
                    src_dc = str(mr.get("source_dc") or "").strip()
                    if dc_code and src_dc:
                        dc_mapping_lookup[dc_code] = src_dc
            except Exception as map_err:
                log.warning(f"Could not load dc_mapping for strict parent-child lookup: {map_err}")

        job["progress"] = "Generating E2E Task Report..."
        _set_job(job_id, job)

        t_gen = time.time()
        print_job_step(job_id, 2, "Executing E2E Task report generator...")
        report_meta: Dict[str, Any] = {}
        generate_e2e_task_report(
            task_path,
            output_path,
            conversion_file=conv_path,
            sub_type=effective_sub,
            table_sink=table_sink,
            dc_hierarchy_fallback=dc_hierarchy_fallback,
            dc_view_fallback=dc_view_fallback,
            dexter_view_fallback=dexter_view_fallback,
            dexter_view_resolver=_dexter_view_resolver if should_persist_supabase else None,
            report_meta=report_meta,
            dc_mapping_lookup=dc_mapping_lookup or None,
        )
        if report_meta.get("report_date"):
            report_date = report_meta["report_date"]
        if report_meta.get("dates_iso"):
            job["report_dates"] = report_meta["dates_iso"]

        if should_persist_supabase:
            if supabase_errors:
                job["supabase_status"] = "error"
                job["supabase_counts"] = supabase_counts
                log_job_message(job_id, f"Supabase sync encountered errors: {'; '.join(supabase_errors)}")
            elif not seen_dates:
                job["supabase_status"] = "skipped_no_date"
                job["supabase_dates"] = []
                log_job_message(job_id, "Supabase sync skipped: could not determine report_date.")
            elif not supabase_counts_by_date and supabase_skipped_dates:
                job["supabase_status"] = "skipped_duplicate"
                job["supabase_dates"] = sorted(seen_dates)
                log_job_message(
                    job_id,
                    f"Supabase sync skipped: report_date(s) {', '.join(sorted(supabase_skipped_dates))} already ingested (force_supabase=False).",
                )
            else:
                try:
                    persisted_dates = sorted(supabase_counts_by_date.keys())
                    for iso_date in persisted_dates:
                        store.record_ingest_run(
                            iso_date, supabase_counts_by_date[iso_date], gsheet_url=gsheet_url
                        )
                    anchor_date = persisted_dates[-1] if persisted_dates else report_date_iso
                    if anchor_date:
                        try:
                            store.prune_expired_data(anchor_date)
                        except Exception as prune_err:
                            log.warning(f"Supabase retention prune failed for {anchor_date}: {prune_err}")
                    if supabase_counts.get("agent_view", 0) > 0:
                        try:
                            cache_res = store.refresh_l4d_agent_cache(days=15)
                            log_job_message(
                                job_id,
                                f"Refreshed l4d_agent_cache ({cache_res.get('total_agents', 0)} agents).",
                            )
                        except Exception as cache_err:
                            log.warning(f"l4d_agent_cache refresh failed for {anchor_date}: {cache_err}")
                    job["supabase_status"] = "saved"
                    job["supabase_counts"] = supabase_counts
                    job["supabase_dates"] = persisted_dates
                    clear_shared_analytics_cache()
                    _spawn_hot_snapshot_warm()
                    log_job_message(
                        job_id,
                        f"Supabase sync saved ({', '.join(persisted_dates)}): {supabase_counts}",
                    )
                except Exception as rec_err:
                    log.warning(f"Supabase record_ingest_run failed for {report_date_iso}: {rec_err}")
                    job["supabase_status"] = "error"
                    job["supabase_counts"] = supabase_counts

        if report_date:
            job["report_date"] = report_date
            job["file_name"] = generate_e2e_task_filename(
                original_filename=job.get("original_filename"),
                sub_type=effective_sub,
                report_date=report_date,
                combined=(conv_path is not None),
            )

        if not output_path.exists() or output_path.stat().st_size < 100:
            raise RuntimeError(
                f"E2E Task report generator failed to produce a valid file ({output_path.name}). Output size is 0 bytes."
            )

        out_size_kb = output_path.stat().st_size / 1024
        print_job_step(job_id, 2, f"E2E Task report generated ({out_size_kb:.1f} KB in {time.time() - t_gen:.2f}s)")

        tabs = []
        try:
            with zipfile.ZipFile(str(output_path), "r") as z:
                tree = ET.fromstring(z.read("xl/workbook.xml"))
                tabs = [elem.attrib.get("name") for elem in tree.findall(".//{*}sheet") if elem.attrib.get("name")]
            job["tabs"] = tabs
            log_job_message(job_id, f"Output sheets created: {tabs}")
        except Exception as tab_err:
            log.warning(f"Could not inspect output tabs: {tab_err}")

        job["status"] = "done"
        job["progress"] = "Complete"
        job["completed_at"] = time.time()
        _set_job(job_id, job)

        duration = time.time() - t_start
        print_job_success(job_id, duration, f"{output_path.name} ({out_size_kb:.1f} KB, tabs: {tabs})")

    except Exception as e:
        log.exception(f"E2E Task job {job_id} failed: {e}")
        job = active_jobs.get(job_id, {})
        job["status"] = "error"
        job["error"] = str(e)
        job["progress"] = f"Failed: {str(e)[:100]}"
        _set_job(job_id, job)
        print_job_error(job_id, str(e))
    finally:
        for tmp_p in (task_staged_path, conversion_staged_path, temp_downloaded_conv):
            if tmp_p is not None:
                try:
                    p = Path(tmp_p)
                    if p.exists():
                        p.unlink(missing_ok=True)
                except Exception:
                    pass
        gc.collect()
        conversion_semaphore.release()


def create_e2e_task_job(
    task_staged_path: Path,
    filename: str = "e2e_task.xlsx",
    sub_type: Optional[str] = "d-1",
    conversion_staged_path: Optional[Path] = None,
    conversion_drive_url: Optional[str] = None,
    conversion_job_id: Optional[str] = None,
    access_token: Optional[str] = None,
    job_id: Optional[str] = None,
    file_size: Optional[int] = None,
    save_to_supabase: bool = True,
    force_supabase: bool = False,
    gsheet_url: Optional[str] = None,
    task_drive_url: Optional[str] = None,
) -> Dict[str, Any]:
    evict_old_jobs()
    ensure_queue_capacity()

    has_drive_url = bool(conversion_drive_url and str(conversion_drive_url).strip())
    has_conv_job_id = bool(conversion_job_id and str(conversion_job_id).strip())

    if conversion_staged_path is None:
        if has_drive_url:
            extract_file_id(str(conversion_drive_url).strip())
        elif has_conv_job_id:
            conv_job = get_job(str(conversion_job_id).strip())
            if conv_job.get("status") != "done":
                raise HTTPException(
                    status_code=400,
                    detail=f"Conversion job '{conversion_job_id}' is not ready yet (status: {conv_job.get('status')}).",
                )
            conv_out_str = conv_job.get("output_path", "")
            conv_out = Path(conv_out_str) if conv_out_str else None
            if conv_out is None or not conv_out.exists():
                raise HTTPException(
                    status_code=404,
                    detail=f"Conversion job '{conversion_job_id}' output file has expired or was removed from cache.",
                )

    job_id = job_id or str(uuid.uuid4())[:8]
    effective_sub = sub_type.strip() if sub_type and str(sub_type).strip() else "d-1"
    combined = bool(conversion_staged_path is not None or has_drive_url or has_conv_job_id)

    task_path = Path(task_staged_path)
    size_bytes = file_size if file_size is not None else (task_path.stat().st_size if task_path.exists() else 0)
    output_path = CACHE_DIR / f"REPORT_E2E_TASK_{job_id}.xlsx"
    formatted_name = generate_e2e_task_filename(
        original_filename=filename,
        sub_type=effective_sub,
        combined=combined,
    )

    log.info(
        f"Creating E2E Task job {job_id} (filename={filename}, size={size_bytes} bytes, combined={combined})"
    )

    job = {
        "status": "processing",
        "output_path": str(output_path),
        "error": None,
        "progress": "Uploaded, starting E2E Task generation...",
        "created_at": time.time(),
        "report_type": "e2e_task",
        "sub_type": effective_sub,
        "combined": combined,
        "original_filename": filename,
        "file_name": formatted_name,
    }
    _set_job(job_id, job)
    log_job_message(job_id, f"Upload received: {filename} ({size_bytes} bytes). Starting E2E Task generator...")

    thread = threading.Thread(
        target=background_e2e_task_job,
        args=(
            job_id,
            task_path,
            output_path,
            effective_sub,
            Path(conversion_staged_path) if conversion_staged_path is not None else None,
            conversion_drive_url,
            conversion_job_id,
            access_token,
            save_to_supabase,
            force_supabase,
            gsheet_url,
            task_drive_url,
        ),
        daemon=True,
    )
    thread.start()
    return {"job_id": job_id, "status": "processing"}
