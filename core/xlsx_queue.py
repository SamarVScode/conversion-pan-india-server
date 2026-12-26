"""
Thread-safe FIFO single-worker queue for Escalation BI `.xlsx` exports.

Prevents concurrent Excel builds from exhausting RAM/CPU on small instances
(e.g. Render Free 512 MB tier) while giving each waiting caller its live
queue position (`position`, `ahead`, `queue_length`).
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Callable, Deque, Dict, Optional, Tuple


_RESULT_TTL_SECONDS = 600.0  # keep finished blobs for 10 min max
_MAX_COMPLETED_BLOBS = 10    # cap retained .xlsx payloads to stay RAM-safe


@dataclass
class _ExportJob:
    job_id: str
    fn: Callable[[], Tuple[bytes, str]]
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    status: str = "queued"  # queued | running | done | error
    filename: Optional[str] = None
    payload: Optional[bytes] = None
    error: Optional[str] = None


class XlsxExportQueue:
    def __init__(self, result_ttl: float = _RESULT_TTL_SECONDS, max_completed: int = _MAX_COMPLETED_BLOBS) -> None:
        self._lock = threading.Lock()
        self._cond = threading.Condition(self._lock)
        self._queue: Deque[str] = deque()
        self._jobs: Dict[str, _ExportJob] = {}
        self._active_job_id: Optional[str] = None
        self._worker_started = False
        self._result_ttl = result_ttl
        self._max_completed = max_completed
        # Also lets legacy direct downloads acquire the same single-worker lock
        self.execution_lock = threading.Lock()

    def _ensure_worker(self) -> None:
        if not self._worker_started:
            self._worker_started = True
            t = threading.Thread(target=self._worker_loop, name="xlsx-export-worker", daemon=True)
            t.start()

    def _prune_locked(self) -> None:
        now = time.time()
        expired = [
            jid
            for jid, job in self._jobs.items()
            if job.status in ("done", "error")
            and job.finished_at is not None
            and (now - job.finished_at) > self._result_ttl
        ]
        for jid in expired:
            self._jobs.pop(jid, None)

        # Keep memory bounded if many finished exports pile up
        done_jobs = sorted(
            (j for j in self._jobs.values() if j.status == "done" and j.payload is not None),
            key=lambda j: j.finished_at or j.created_at,
        )
        while len(done_jobs) > self._max_completed:
            oldest = done_jobs.pop(0)
            oldest.payload = None
            self._jobs.pop(oldest.job_id, None)

    def _position_info_locked(self, job_id: str) -> Dict[str, int]:
        total_pending = (1 if self._active_job_id else 0) + len(self._queue)
        if self._active_job_id == job_id:
            return {"position": 0, "ahead": 0, "queue_length": total_pending}
        try:
            idx = list(self._queue).index(job_id)
        except ValueError:
            return {"position": 0, "ahead": 0, "queue_length": total_pending}
        ahead = idx + (1 if self._active_job_id else 0)
        return {"position": ahead + 1, "ahead": ahead, "queue_length": total_pending}

    def enqueue(self, fn: Callable[[], Tuple[bytes, str]]) -> Dict[str, Any]:
        job_id = f"xlsx_{uuid.uuid4().hex[:12]}"
        job = _ExportJob(job_id=job_id, fn=fn)
        with self._cond:
            self._prune_locked()
            self._jobs[job_id] = job
            self._queue.append(job_id)
            self._ensure_worker()
            pos = self._position_info_locked(job_id)
            self._cond.notify()
            return {
                "success": True,
                "job_id": job_id,
                "status": job.status,
                **pos,
            }

    def get_status(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            self._prune_locked()
            job = self._jobs.get(job_id)
            if job is None:
                return None
            pos = self._position_info_locked(job_id)
            return {
                "success": True,
                "job_id": job.job_id,
                "status": job.status,
                "filename": job.filename,
                "error": job.error,
                **pos,
            }

    def get_result(self, job_id: str) -> Tuple[str, Optional[bytes], Optional[str], Optional[str]]:
        """Return `(status, payload, filename, error)`."""
        with self._lock:
            self._prune_locked()
            job = self._jobs.get(job_id)
            if job is None:
                return "missing", None, None, "Export job not found or expired"
            return job.status, job.payload, job.filename, job.error

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            self._prune_locked()
            active = 1 if self._active_job_id else 0
            queued = len(self._queue)
            return {
                "success": True,
                "active": active,
                "queued": queued,
                "total_pending": active + queued,
            }

    def _worker_loop(self) -> None:
        while True:
            with self._cond:
                while not self._queue:
                    self._cond.wait()
                job_id = self._queue.popleft()
                job = self._jobs.get(job_id)
                if job is None:
                    continue
                self._active_job_id = job_id
                job.status = "running"
                job.started_at = time.time()

            try:
                with self.execution_lock:
                    data, fname = job.fn()
                with self._lock:
                    job.payload = data
                    job.filename = fname
                    job.status = "done"
                    job.finished_at = time.time()
                    self._active_job_id = None
                    self._prune_locked()
            except Exception as exc:
                with self._lock:
                    job.error = str(exc) or type(exc).__name__
                    job.status = "error"
                    job.finished_at = time.time()
                    self._active_job_id = None
                    self._prune_locked()


_GLOBAL_XLSX_QUEUE = XlsxExportQueue()


def get_xlsx_queue() -> XlsxExportQueue:
    return _GLOBAL_XLSX_QUEUE
