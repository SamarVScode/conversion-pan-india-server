import threading
import time

from core.xlsx_queue import XlsxExportQueue


def test_xlsx_queue_serializes_jobs_and_reports_positions():
    q = XlsxExportQueue(result_ttl=60.0, max_completed=5)
    lock = threading.Lock()
    active = 0
    max_active = 0
    first_started = threading.Event()
    allow_first_finish = threading.Event()

    def job_one():
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        first_started.set()
        allow_first_finish.wait(timeout=3.0)
        with lock:
            active -= 1
        return b"PK_ONE", "one.xlsx"

    def job_two():
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        time.sleep(0.05)
        with lock:
            active -= 1
        return b"PK_TWO", "two.xlsx"

    def job_three():
        return b"PK_THREE", "three.xlsx"

    e1 = q.enqueue(job_one)
    assert first_started.wait(timeout=2.0)

    e2 = q.enqueue(job_two)
    e3 = q.enqueue(job_three)

    assert e2["status"] == "queued"
    assert e2["position"] == 2
    assert e2["ahead"] == 1
    assert e3["position"] == 3
    assert e3["ahead"] == 2
    assert q.snapshot()["total_pending"] == 3

    allow_first_finish.set()
    for _ in range(100):
        s1 = q.get_status(e1["job_id"])
        s2 = q.get_status(e2["job_id"])
        s3 = q.get_status(e3["job_id"])
        if s1["status"] == "done" and s2["status"] == "done" and s3["status"] == "done":
            break
        time.sleep(0.05)

    assert max_active == 1
    assert q.get_result(e1["job_id"]) == ("done", b"PK_ONE", "one.xlsx", None)
    assert q.get_result(e2["job_id"]) == ("done", b"PK_TWO", "two.xlsx", None)
    assert q.get_result(e3["job_id"]) == ("done", b"PK_THREE", "three.xlsx", None)


def test_xlsx_queue_error_does_not_stall_next_job():
    q = XlsxExportQueue()

    def bad_job():
        raise RuntimeError("boom")

    def good_job():
        return b"PK_OK", "ok.xlsx"

    e1 = q.enqueue(bad_job)
    e2 = q.enqueue(good_job)
    for _ in range(60):
        if q.get_status(e2["job_id"])["status"] == "done":
            break
        time.sleep(0.05)

    assert q.get_result(e1["job_id"])[0] == "error"
    assert q.get_result(e1["job_id"])[3] == "boom"
    assert q.get_result(e2["job_id"]) == ("done", b"PK_OK", "ok.xlsx", None)
